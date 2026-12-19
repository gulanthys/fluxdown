//! 桌面模式 agent 的启动失败记录（[`fluxdown_protocol::local_service::AGENT_STARTUP_FAILURE_FILE`]，与 `agent.token` 同目录）。
//!
//! 取得状态锁后、UI Gateway 服务前失败，把失败环节与完整错误链写入记录后再退出；开始服务时
//! 删除上一次的记录。拉起 agent 的桌面界面发现 agent 反复退出时读取它，向用户展示具体原因，
//! 而不只是「正在连接」。server 模式（容器 / NAS）的失败由服务管理器与日志承担，不写记录。

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::state::StateStore;
use fluxdown_protocol::local_service::{AgentStartupFailure, AgentStartupFailureKind};

/// 某个启动环节的失败：Display 与 `source` 都透传原错误，只附加环节分类。
#[derive(Debug)]
pub(crate) struct StartupError {
    kind: AgentStartupFailureKind,
    source: Box<dyn std::error::Error + Send + Sync>,
}

impl StartupError {
    pub(crate) fn new(
        kind: AgentStartupFailureKind,
        source: impl Into<Box<dyn std::error::Error + Send + Sync>>,
    ) -> Self {
        Self {
            kind,
            source: source.into(),
        }
    }
}

impl std::fmt::Display for StartupError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.source.fmt(formatter)
    }
}

impl std::error::Error for StartupError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source.source()
    }
}

/// 启动失败记录的读写位置与「已开始服务」标记。
pub(crate) struct StartupReport<'a> {
    store: &'a StateStore,
    directory: PathBuf,
    serving: AtomicBool,
}

impl<'a> StartupReport<'a> {
    pub(crate) fn new(store: &'a StateStore, directory: PathBuf) -> Self {
        Self {
            store,
            directory,
            serving: AtomicBool::new(false),
        }
    }

    /// Gateway 即将开始服务：只清理本次启动已登记的端点目录。
    pub(crate) async fn mark_serving(&self) {
        self.serving.store(true, Ordering::Release);
        if let Err(error) = self
            .store
            .update_startup_failure(&self.directory, None)
            .await
        {
            tracing::warn!(directory = %self.directory.display(), %error, "could not remove the previous agent startup failure record");
        }
    }

    /// 未开始服务就失败时记录阶段与错误链；不向未登记的回退目录写入。
    pub(crate) async fn finish(&self, result: &crate::runtime::AgentResult) {
        let Err(error) = result else {
            return;
        };
        if self.serving.load(Ordering::Acquire) {
            return;
        }
        let kind = error
            .downcast_ref::<StartupError>()
            .map_or(AgentStartupFailureKind::Other, |startup| startup.kind);
        let record = AgentStartupFailure {
            kind,
            detail: crate::logging::error_chain(error.as_ref()),
            at_ms: unix_millis(),
            version: fluxdown_protocol::APP_VERSION.to_owned(),
        };
        let Err(error) = self
            .store
            .update_startup_failure(&self.directory, Some(&record))
            .await
        else {
            return;
        };
        tracing::warn!(
            directory = %self.directory.display(),
            error = %error,
            "could not write the agent startup failure record"
        );
    }
}

fn unix_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        })
}

#[cfg(test)]
mod tests {
    use super::{StartupError, StartupReport, StateStore};
    use fluxdown_protocol::local_service::{
        AGENT_STARTUP_FAILURE_FILE, AgentStartupFailure, AgentStartupFailureKind,
    };

    fn temp_dir(label: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "fluxdown-startup-failure-{label}-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    fn read_record(dir: &std::path::Path) -> Option<AgentStartupFailure> {
        let bytes = std::fs::read(dir.join(AGENT_STARTUP_FAILURE_FILE)).ok()?;
        Some(serde_json::from_slice(&bytes).expect("valid record"))
    }

    /// 开始服务之前的失败按环节记录完整错误链；未分类的错误记为「其它」。
    #[tokio::test]
    async fn failure_before_serving_records_stage_and_error_chain() {
        let dir = temp_dir("record");
        let store = StateStore::open(dir.clone()).await.unwrap();
        let report = StartupReport::new(&store, dir.clone());
        let bind = std::io::Error::new(
            std::io::ErrorKind::AddrInUse,
            "could not bind the UI gateway on 127.0.0.1:17800",
        );
        let result: crate::runtime::AgentResult = Err(Box::new(StartupError::new(
            AgentStartupFailureKind::GatewayBind,
            bind,
        )));
        report.finish(&result).await;
        let record = read_record(&dir).expect("record written");
        assert_eq!(record.kind, AgentStartupFailureKind::GatewayBind);
        assert!(
            record.detail.contains("127.0.0.1:17800"),
            "{}",
            record.detail
        );
        assert_eq!(record.version, fluxdown_protocol::APP_VERSION);

        let result: crate::runtime::AgentResult = Err("unclassified".into());
        report.finish(&result).await;
        assert_eq!(
            read_record(&dir).expect("record replaced").kind,
            AgentStartupFailureKind::Other
        );
        drop(store);
        std::fs::remove_dir_all(&dir).expect("cleanup");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn lost_process_lock_prevents_overwriting_or_clearing_failure() {
        let dir = temp_dir("lost-lock");
        let store = StateStore::open(dir.clone()).await.unwrap();
        let report = StartupReport::new(&store, dir.clone());
        report.finish(&Err("first".into())).await;
        std::fs::rename(dir.join("agent.lock"), dir.join("old")).unwrap();
        std::fs::write(dir.join("agent.lock"), b"replacement").unwrap();
        report.finish(&Err("second".into())).await;
        report.mark_serving().await;
        assert_eq!(read_record(&dir).unwrap().detail, "first");
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// 开始服务即清掉旧记录；之后的运行期错误不是启动失败，不再写记录。
    #[tokio::test]
    async fn serving_clears_previous_record_and_suppresses_later_failures() {
        let dir = temp_dir("serving");
        let store = StateStore::open(dir.clone()).await.unwrap();
        let stale = StartupReport::new(&store, dir.clone());
        stale.finish(&Err("previous run".into())).await;
        assert!(read_record(&dir).is_some());

        let report = StartupReport::new(&store, dir.clone());
        report.mark_serving().await;
        assert!(
            read_record(&dir).is_none(),
            "serving removes the stale record"
        );
        report.finish(&Err("runtime failure".into())).await;
        assert!(
            read_record(&dir).is_none(),
            "runtime failures are not recorded"
        );
        drop(store);
        std::fs::remove_dir_all(&dir).expect("cleanup");
    }
}
