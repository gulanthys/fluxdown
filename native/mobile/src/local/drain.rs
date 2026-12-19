//! 宿主排空。等候者可以超时，持有退出回执和本机入口的任务不能超时脱离。

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use fluxdown_agent::{EmbeddedAgent, LocalConnection};
use fluxdown_daemon::config::DaemonConfig;
use fluxdown_daemon::runtime::{DaemonReady, run_in_container};
use futures_util::{StreamExt, stream};
use tokio::sync::{mpsc, oneshot};
use tokio::task::{JoinError, JoinHandle};
use tokio::time::{Instant, timeout_at};
use tokio_util::sync::{CancellationToken, DropGuard};

use super::{Connector, FluxError, LocalConnector, LocalHostConfig, Phase};

/// 同进程的另一个 FluxCore 也不能在旧宿主启动或排空期间抢先初始化日志、agent。
/// 同时保留规范名和已存在目录的活句柄，避免换名后旧宿主仍在排空时重复启动。
/// 跨进程排他仍由 daemon 和 agent 的系统租约裁定。
static ACTIVE_ROOTS: Mutex<Vec<Arc<RootBinding>>> = Mutex::new(Vec::new());

struct RootBinding {
    path: PathBuf,
    directory: std::fs::File,
}

impl RootBinding {
    fn bind(path: &Path) -> std::io::Result<Self> {
        if !path.is_absolute()
            || path
                .components()
                .any(|part| part == std::path::Component::ParentDir)
        {
            return Err(std::io::Error::other(
                "expected an absolute local root without traversal",
            ));
        }
        let directory = fluxdown_storage_guard::open_directory(path)?;
        Ok(Self {
            path: path.canonicalize()?,
            directory,
        })
    }

    fn overlaps(&self, other: &Self) -> std::io::Result<bool> {
        if self.path.starts_with(&other.path) || other.path.starts_with(&self.path) {
            return Ok(true);
        }
        Ok(fluxdown_storage_guard::identity(&self.directory)?
            == fluxdown_storage_guard::identity(&other.directory)?)
    }
}

pub(super) struct RootClaim(Arc<RootBinding>);

impl RootClaim {
    fn verify(&self, path: &Path, expected: (u64, u64)) -> Result<(), FluxError> {
        let matches = || -> std::io::Result<bool> {
            Ok(
                fluxdown_storage_guard::identity(&self.0.directory)? == expected
                    && path.canonicalize()? == self.0.path
                    && fluxdown_storage_guard::identity(&fluxdown_storage_guard::open_directory(
                        path,
                    )?)? == expected,
            )
        };
        if !matches().map_err(|e| FluxError::transport(format!("directory verification: {e}")))? {
            return Err(FluxError::invalid_argument("platform directory changed"));
        }
        Ok(())
    }

    // Walk each component below the platform grant before log rotation or
    // host startup can follow a redirect in a pre-existing layout.
    fn check_children(&self, children: &[&str]) -> Result<(), FluxError> {
        for child in children {
            match fluxdown_storage_guard::open_directory(&self.0.path.join(child)) {
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => {
                    return Err(FluxError::transport(format!(
                        "private directory {child}: {e}"
                    )));
                }
            }
        }
        Ok(())
    }

    pub(super) fn acquire(path: &Path) -> Result<Self, FluxError> {
        let invalid = |error| FluxError::transport(format!("local data directory: {error}"));
        let binding = RootBinding::bind(path).map_err(invalid)?;
        let mut roots = ACTIVE_ROOTS.lock().unwrap_or_else(PoisonError::into_inner);
        for active in roots.iter() {
            if active.overlaps(&binding).map_err(invalid)? {
                return Err(FluxError::transport("local data directory is still in use"));
            }
        }
        let binding = Arc::new(binding);
        roots.push(Arc::clone(&binding));
        Ok(Self(binding))
    }
}

impl Drop for RootClaim {
    fn drop(&mut self) {
        ACTIVE_ROOTS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|active| !Arc::ptr_eq(active, &self.0));
    }
}

struct ExternalLogs {
    _root: RootClaim,
    agent: Option<PathBuf>,
    #[cfg(any(target_os = "android", test))]
    engine: Option<PathBuf>,
}

#[cfg(any(target_os = "android", test))]
impl ExternalLogs {
    fn acquire(path: &Path, expected: (u64, u64)) -> Result<Option<Self>, FluxError> {
        let root = RootClaim::acquire(path)?;
        root.verify(path, expected)?;
        let channel = |name: &str| match root.check_children(&[name]) {
            Ok(()) => Some(root.0.path.join(name)),
            Err(_) => {
                eprintln!("invalid external {name} log directory; using private logs");
                None
            }
        };
        let agent = channel("agent");
        let engine = channel("engine");
        // A root swap during the probes is not a channel failure.
        root.verify(path, expected)?;
        Ok((agent.is_some() || engine.is_some()).then_some(Self {
            _root: root,
            agent,
            engine,
        }))
    }
}

pub(super) struct HostRoots {
    data: RootClaim,
    logs: Option<ExternalLogs>,
}

impl HostRoots {
    pub(super) fn acquire(config: &LocalHostConfig) -> Result<Self, FluxError> {
        let data = RootClaim::acquire(Path::new(&config.data_dir))?;
        data.verify(
            Path::new(&config.data_dir),
            (config.data_device, config.data_object),
        )?;
        data.check_children(&["agent", "agent/logs", "logs", "daemon-blobs"])?;
        #[cfg(target_os = "android")]
        data.check_children(&[
            "diagnostic-logs",
            "diagnostic-logs/agent",
            "diagnostic-logs/engine",
        ])?;
        let logs = match (
            &config.external_log_dir,
            config.external_log_device,
            config.external_log_object,
        ) {
            (None, None, None) => None,
            #[cfg(target_os = "android")]
            (Some(path), Some(device), Some(object)) => {
                ExternalLogs::acquire(Path::new(path), (device, object))?
            }
            _ => {
                return Err(FluxError::invalid_argument(
                    "invalid external diagnostics grant",
                ));
            }
        };
        Ok(Self { data, logs })
    }

    pub(super) fn external_agent_logs(&self) -> Option<&Path> {
        self.logs.as_ref()?.agent.as_deref()
    }

    #[cfg(target_os = "android")]
    pub(super) fn external_engine_logs(&self) -> Option<PathBuf> {
        self.logs.as_ref()?.engine.clone()
    }
}

pub(super) struct Daemon {
    root: Arc<HostRoots>,
    cancel: DropGuard,
    exited: CancellationToken,
    task: JoinHandle<Result<(), String>>,
}

impl Daemon {
    pub(super) fn spawn(
        root: HostRoots,
        config: DaemonConfig,
        ready: oneshot::Sender<DaemonReady>,
    ) -> Self {
        let root = Arc::new(root);
        let running = Arc::clone(&root);
        let cancel = CancellationToken::new();
        let shutdown = cancel.clone().drop_guard();
        let exited = cancel.clone();
        let notify = exited.clone().drop_guard();
        let task = tokio::spawn(async move {
            let _notify = notify;
            run_in_container(config, cancel, ready, &running.data.0.directory)
                .await
                .map_err(|error| format!("{error:#}"))
        });
        Self {
            root,
            cancel: shutdown,
            exited,
            task,
        }
    }

    pub(super) fn verify_root(&self, config: &LocalHostConfig) -> Result<(), FluxError> {
        self.root.data.verify(
            Path::new(&config.data_dir),
            (config.data_device, config.data_object),
        )
    }

    pub(super) fn stopped(&self) -> bool {
        self.exited.is_cancelled()
    }

    pub(super) fn agent_token(&self) -> CancellationToken {
        self.exited.child_token()
    }

    pub(super) fn drain(self, sessions: Option<Sessions>) -> Phase {
        Phase::Draining(tokio::spawn(async move {
            let Self {
                root, cancel, task, ..
            } = self;
            let session_result = match sessions {
                Some(sessions) => sessions.shutdown().await,
                None => Ok(()),
            };
            drop(cancel);
            let daemon_result = match task.await {
                Ok(Ok(())) => Ok(()),
                Ok(Err(message)) => Err(FluxError::transport(format!(
                    "local daemon failed: {message}"
                ))),
                Err(error) => Err(FluxError::internal(format!(
                    "local daemon task failed: {error}"
                ))),
            };
            drop(root);
            if let Err(error) = session_result {
                if let Err(daemon_error) = daemon_result {
                    tracing::error!(%daemon_error, "local daemon also failed during shutdown");
                }
                return Err(error);
            }
            daemon_result
        }))
    }
}

/// 关闭驱动的宽限期按整组计算，过期后仍须 join 被中止的驱动。
const SESSION_STOP_TIMEOUT: Duration = Duration::from_secs(5);

pub(super) struct Sessions {
    agent: Arc<EmbeddedAgent>,
    cancel: CancellationToken,
    drivers: Vec<JoinHandle<()>>,
    closing: mpsc::UnboundedSender<LocalConnection>,
    connections: JoinHandle<()>,
}

impl Sessions {
    pub(super) fn new(agent: EmbeddedAgent) -> Self {
        let (closing, receiver) = mpsc::unbounded_channel();
        // 每条连接只交还一次。某个慢请求未完成时，其他会话仍可各自撤销 UI 计数。
        let connections = tokio::spawn(
            stream::unfold(receiver, |mut receiver| async move {
                receiver
                    .recv()
                    .await
                    .map(|connection| (connection, receiver))
            })
            .for_each_concurrent(None, LocalConnection::close),
        );
        Self {
            agent: Arc::new(agent),
            cancel: CancellationToken::new(),
            drivers: Vec::new(),
            closing,
            connections,
        }
    }

    pub(super) fn agent(&self) -> &EmbeddedAgent {
        &self.agent
    }

    pub(super) fn connector(&self) -> Arc<dyn Connector> {
        Arc::new(LocalConnector {
            agent: Arc::downgrade(&self.agent),
            closing: self.closing.clone(),
        })
    }

    pub(super) fn token(&self) -> CancellationToken {
        self.cancel.child_token()
    }

    pub(super) async fn track(&mut self, driver: JoinHandle<()>) {
        for index in (0..self.drivers.len()).rev() {
            if self.drivers[index].is_finished() {
                report_driver(self.drivers.swap_remove(index).await);
            }
        }
        self.drivers.push(driver);
    }

    async fn shutdown(self) -> Result<(), FluxError> {
        self.cancel.cancel();
        let deadline = Instant::now() + SESSION_STOP_TIMEOUT;
        for mut driver in self.drivers {
            match timeout_at(deadline, &mut driver).await {
                Ok(joined) => report_driver(joined),
                Err(_) => {
                    tracing::warn!("aborting unresponsive local session driver");
                    driver.abort();
                    report_driver(driver.await);
                }
            }
        }
        // 未完成的 connect 和在途调用也持有发送端。通道结束且所有 close 完成后
        // 才能取得独占 agent，避免 LocalConnection::drop 的异步收尾跨过重开。
        drop(self.closing);
        let closed = self.connections.await;
        let agent = Arc::try_unwrap(self.agent)
            .map_err(|_| FluxError::internal("local agent still shared after session drain"))?;
        agent.shutdown().await;
        closed
            .map_err(|error| FluxError::internal(format!("local connection drain failed: {error}")))
    }
}

fn report_driver(result: Result<(), JoinError>) {
    match result {
        Ok(()) => {}
        Err(error) if error.is_cancelled() => tracing::debug!("local session driver cancelled"),
        Err(error) => tracing::error!(%error, "local session driver panicked"),
    }
}

#[cfg(test)]
mod tests {
    use super::{Arc, CancellationToken, Daemon, HostRoots, RootClaim, oneshot};
    use crate::local::LocalHost;

    #[cfg(unix)]
    #[test]
    fn external_log_faults_are_isolated_but_root_identity_is_required() -> std::io::Result<()> {
        use super::ExternalLogs;
        use std::fs;

        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        fs::create_dir(&path)?;
        let identity =
            fluxdown_storage_guard::identity(&fluxdown_storage_guard::open_directory(&path)?)?;
        assert!(ExternalLogs::acquire(&path, (identity.0, !identity.1)).is_err());
        let agent = path.join("agent");
        let engine = path.join("engine");
        std::os::unix::fs::symlink(path.join("foreign"), &agent)?;
        let logs = ExternalLogs::acquire(&path, identity).unwrap().unwrap();
        assert!(logs.agent.is_none());
        assert_eq!(logs.engine, Some(path.canonicalize()?.join("engine")));
        assert!(RootClaim::acquire(&path).is_err());
        drop(logs);
        fs::write(&engine, b"not a directory")?;
        assert!(ExternalLogs::acquire(&path, identity).unwrap().is_none());
        fs::remove_file(&agent)?;
        let logs = ExternalLogs::acquire(&path, identity).unwrap().unwrap();
        assert_eq!(logs.agent, Some(path.canonicalize()?.join("agent")));
        assert!(logs.engine.is_none());
        drop(logs);
        assert!(!path.join("foreign").try_exists()?);
        fs::remove_dir_all(path)
    }

    #[tokio::test(start_paused = true)]
    async fn failed_start_cancels_but_does_not_detach_the_daemon_or_lose_its_error() {
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        std::fs::create_dir(&path).unwrap();
        let cancel = CancellationToken::new();
        let exited = cancel.clone();
        let (release, pending) = oneshot::channel();
        let daemon = Daemon {
            root: Arc::new(HostRoots {
                data: RootClaim::acquire(&path).expect("reserve startup"),
                logs: None,
            }),
            cancel: cancel.clone().drop_guard(),
            exited: exited.clone(),
            task: tokio::spawn(async move {
                cancel.cancelled().await;
                pending.await.expect("release failed startup");
                Err("startup rollback failed".to_owned())
            }),
        };
        let mut host = LocalHost::default();
        host.failed_start(daemon).await;
        assert!(exited.is_cancelled());
        assert!(RootClaim::acquire(&path).is_err());
        release.send(()).expect("daemon must still be draining");
        let error = host.shutdown().await.expect_err("preserve rollback error");
        assert!(error.to_string().contains("startup rollback failed"));
        drop(RootClaim::acquire(&path).expect("release after daemon exit"));
        std::fs::remove_dir(path).unwrap();
    }
}
