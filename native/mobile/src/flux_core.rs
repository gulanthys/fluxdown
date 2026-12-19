//! `FluxCore`：进程内唯一入口，拥有一个多线程 tokio runtime 与至多一个本机主机。
//!
//! 所有会话驱动、daemon、agent 都跑在这个 runtime 上；暴露给宿主语言的 async 方法只
//! `spawn` 到它并等待 `JoinHandle`，因此不依赖宿主侧 future 执行器的 tokio 上下文。

use std::sync::{Arc, OnceLock};

use tokio::runtime::{Builder, Handle, Runtime};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use crate::driver::Timing;
use crate::error::FluxError;
use crate::local::{LocalHost, LocalHostConfig};
use crate::remote::RemoteConnector;
use crate::session::{HostSession, open_session};
use crate::update::{AppUpdateConfig, AppUpdater};

#[derive(uniffi::Object)]
pub struct FluxCore {
    runtime: Option<Runtime>,
    local: Arc<Mutex<LocalHost>>,
    updater: OnceLock<Arc<AppUpdater>>,
}

impl FluxCore {
    fn handle(&self) -> Result<&Handle, FluxError> {
        self.runtime
            .as_ref()
            .map(Runtime::handle)
            .ok_or(FluxError::Closed)
    }
}

/// 最后一个引用可能在 Tokio 工作线程上释放。排空任务持有 runtime 本身，正常退出
/// 和任务展开都只做非阻塞关闭，不依赖另起线程或宿主语言的 future 执行器。
struct RuntimeOwner(Option<Runtime>);

impl Drop for RuntimeOwner {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}

impl Drop for FluxCore {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            let handle = runtime.handle().clone();
            let owner = RuntimeOwner(Some(runtime));
            let local = Arc::clone(&self.local);
            handle.spawn(async move {
                if let Err(error) = local.lock().await.close().await {
                    tracing::error!(%error, "local host failed to retire before runtime exit");
                }
                drop(owner);
            });
        }
    }
}

/// 在 `FluxCore` 的 runtime 上执行并等待结果。
async fn on_runtime<T, F>(handle: &Handle, future: F) -> Result<T, FluxError>
where
    T: Send + 'static,
    F: Future<Output = Result<T, FluxError>> + Send + 'static,
{
    handle
        .spawn(future)
        .await
        .map_err(|error| FluxError::internal(format!("core task failed: {error}")))?
}

#[uniffi::export]
impl FluxCore {
    #[uniffi::constructor]
    pub fn new() -> Result<Arc<Self>, FluxError> {
        let workers = std::thread::available_parallelism()
            .map_or(2, std::num::NonZero::get)
            .clamp(2, 4);
        let runtime = Builder::new_multi_thread()
            .worker_threads(workers)
            .thread_name("fluxdown-core")
            .enable_all()
            .build()
            .map_err(|error| FluxError::transport(format!("tokio runtime failed: {error}")))?;
        Ok(Arc::new(Self {
            runtime: Some(runtime),
            local: Arc::new(Mutex::new(LocalHost::default())),
            updater: OnceLock::new(),
        }))
    }

    /// 启动（仅一次）进程内 daemon + 嵌入式 agent，并返回连到它的会话。
    /// 复用运行中的主机前仍核对平台持有的数据目录身份。
    pub async fn open_local(&self, config: LocalHostConfig) -> Result<Arc<HostSession>, FluxError> {
        let local = Arc::clone(&self.local);
        on_runtime(self.handle()?, async move {
            local.lock().await.open(&config).await
        })
        .await
    }

    /// Android diagnostic sink directory, or `None` before the sink is initialized.
    /// The engine checks the current session without acquiring the async host lock.
    pub fn android_log_directory(&self, engine: bool) -> Option<String> {
        #[cfg(target_os = "android")]
        {
            if engine {
                fluxdown_daemon::active_android_log_dir()?
                    .into_os_string()
                    .into_string()
                    .ok()
            } else {
                fluxdown_agent::logging::active_android_log_dir()?
                    .to_str()
                    .map(str::to_owned)
            }
        }
        #[cfg(not(target_os = "android"))]
        {
            let _engine = engine;
            None
        }
    }

    /// `endpoint`：`http(s)://host:port` 或 `ws(s)://host:port`（规范化为 `ws(s)://…/rpc`）。
    /// 会完成连接、鉴权、握手与首个快照后才返回；密钥错误 / 主机不可达在此以错误返回。
    pub async fn open_remote(
        &self,
        endpoint: String,
        access_key: String,
    ) -> Result<Arc<HostSession>, FluxError> {
        let handle = self.handle()?.clone();
        let runtime = handle.clone();
        on_runtime(&handle, async move {
            let connector = Arc::new(RemoteConnector::new(&endpoint, &access_key)?);
            let (session, _driver) = open_session(
                &runtime,
                connector,
                CancellationToken::new(),
                Timing::default(),
            )
            .await?;
            Ok(session)
        })
        .await
    }

    /// App 自更新器（进程内唯一；首次调用的 `config` 生效）。与主机会话无关；本机主机运行时
    /// 更新下载走它的统一出口（全局代理）并带上它登录的会员凭据，否则按系统默认网络、不带凭据。
    pub fn app_updater(&self, config: AppUpdateConfig) -> Result<Arc<AppUpdater>, FluxError> {
        let handle = self.handle()?.clone();
        Ok(Arc::clone(self.updater.get_or_init(|| {
            // 主机启动 / 停止期间锁被占用：此刻视为没有本机出口与会员凭据。
            let local = Arc::clone(&self.local);
            let egress = fluxdown_agent::egress::Egress::dynamic(move || {
                local
                    .try_lock()
                    .ok()
                    .and_then(|host| host.agent().map(|agent| agent.egress_source()))
            });
            let local = Arc::clone(&self.local);
            let member = fluxdown_agent::update::MemberCredentials::dynamic(move || {
                local
                    .try_lock()
                    .ok()
                    .and_then(|host| host.agent().map(|agent| agent.member_tokens()))
            });
            Arc::new(AppUpdater::new(handle, config, egress, member))
        })))
    }

    /// 停止本机主机（若在运行）：先放开所有本机会话，再停 agent 与 daemon。
    pub async fn shutdown_local(&self) {
        let Ok(handle) = self.handle() else {
            return;
        };
        let local = Arc::clone(&self.local);
        let stopped = on_runtime(handle, async move { local.lock().await.shutdown().await }).await;
        if let Err(error) = stopped {
            tracing::warn!(%error, "shutting down the local host failed");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::FluxCore;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::time::timeout;

    #[tokio::test]
    async fn dropping_on_a_core_worker_keeps_the_runtime_until_local_handoff() {
        let core = FluxCore::new().expect("core");
        let handle = core.handle().expect("runtime").clone();
        let local = Arc::clone(&core.local);
        let in_flight = local.lock().await;
        let witness = handle.spawn(std::future::pending::<()>());
        handle
            .spawn(async move { drop(core) })
            .await
            .expect("drop must not block or panic on a runtime worker");
        handle
            .spawn(async { tokio::task::yield_now().await })
            .await
            .expect("runtime must remain available to the in-flight owner");
        drop(in_flight);
        let stopped = timeout(Duration::from_secs(5), witness)
            .await
            .expect("runtime still running after handoff")
            .expect_err("pending task should be cancelled by runtime exit");
        assert!(stopped.is_cancelled());
    }
}
