//! 本机主机：进程内 `fluxdownd`（`fluxdown_daemon::runtime::run_with`）+ 嵌入式 agent
//! （`fluxdown_agent::start_embedded`），UI 经 [`LocalConnection`] 直连网关服务，不走
//! WebSocket。生命周期由 [`crate::FluxCore`] 持有：启动一次，`shutdown_local` 统一停止。

use std::path::PathBuf;
use std::sync::{Arc, Weak};
use std::time::Duration;

use async_trait::async_trait;
use fluxdown_agent::{
    EmbeddedAgent, EmbeddedConfig, LocalConnection, LocalEventError, start_embedded,
};
use fluxdown_daemon::config::DaemonConfig;
use fluxdown_daemon::runtime::DaemonReady;
use fluxdown_protocol::{RequestId, RpcRequest};
use serde_json::Value;
use tokio::runtime::Handle;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;

use crate::driver::Timing;
use crate::error::{ErrorCodeDto, FluxError, HostErrorDto};
use crate::link::{
    Caller, CloseInfo, ConnectFailure, Connector, Established, EventSource, LinkEvent, call_result,
};
use crate::session::{HostSession, open_session};

mod drain;
use drain::{Daemon, Sessions};

#[cfg(test)]
mod tests;

/// daemon 首次启动（含数据库迁移）到开始监听的上限。
const DAEMON_START_TIMEOUT: Duration = Duration::from_secs(120);
/// 仅限制调用方等待，不中断实际排空。
const HOST_STOP_TIMEOUT: Duration = Duration::from_secs(30);

/// 本机主机启动参数（来自 Kotlin `LocalHostConfig`）。
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct LocalHostConfig {
    /// 应用私有数据目录（引擎 DB、agent 状态都在其下）。
    pub data_dir: String,
    /// Identity of the private directory pinned by the platform bridge during open.
    pub data_device: u64,
    /// Object number paired with `data_device`.
    pub data_object: u64,
    /// Android app-specific external diagnostics root; no effect on data or downloads.
    pub external_log_dir: Option<String>,
    /// Present only with a pinned app-specific diagnostics directory.
    pub external_log_device: Option<u64>,
    /// Object number paired with `external_log_device`.
    pub external_log_object: Option<u64>,
    /// 默认保存目录（仅在库里尚无 `default_save_dir` 时播种）。
    pub save_dir: String,
    /// 设备平台名：`android` / `ios`。
    pub platform: String,
    /// 系统设备名（Android「设备名称」或厂商 + 机型、iOS `UIDevice.name`），用于云端设备列表里的
    /// 默认名；`None` / 空白时回落主机名探测。只在本机设备名缺失或仍是占位名时生效，用户改过的不动。
    pub device_name: Option<String>,
}

/// 由 FluxCore 的互斥锁串行切换。超时后保留同一退出任务，不能把空槽当成退出确认。
#[derive(Default)]
enum Phase {
    #[default]
    Idle,
    Live {
        daemon: Daemon,
        sessions: Sessions,
    },
    Draining(JoinHandle<Result<(), FluxError>>),
    Closed,
}

#[derive(Default)]
pub(crate) struct LocalHost {
    phase: Phase,
}

impl LocalHost {
    pub(crate) async fn open(
        &mut self,
        config: &LocalHostConfig,
    ) -> Result<Arc<HostSession>, FluxError> {
        if let Phase::Draining(task) = &self.phase {
            if !task.is_finished() {
                return Err(FluxError::transport("local host shutdown is still pending"));
            }
            self.join().await?;
        }
        if let Phase::Live { daemon, .. } = &self.phase
            && daemon.stopped()
        {
            self.shutdown().await?;
            return Err(FluxError::transport("local daemon stopped unexpectedly"));
        }
        let starting = matches!(self.phase, Phase::Idle);
        if starting {
            self.start(config).await?;
        }
        let Phase::Live { daemon, sessions } = &mut self.phase else {
            return Err(FluxError::Closed);
        };
        if !starting {
            daemon.verify_root(config)?;
        }
        let opened = open_session(
            &Handle::current(),
            sessions.connector(),
            sessions.token(),
            Timing::default(),
        )
        .await;
        match opened {
            Ok((session, driver)) => {
                sessions.track(driver).await;
                if daemon.stopped() {
                    self.shutdown().await?;
                    return Err(FluxError::transport(
                        "local daemon exited during session startup",
                    ));
                }
                Ok(session)
            }
            Err(error) => {
                // 首个会话未能交接时回收本次启动；后来者失败不能停掉已有会话。
                if (starting || daemon.stopped())
                    && let Err(stop) = self.shutdown().await
                {
                    tracing::warn!(%stop, "local host cleanup after first session failure");
                }
                Err(error)
            }
        }
    }

    async fn start(&mut self, config: &LocalHostConfig) -> Result<(), FluxError> {
        if config.data_dir.trim().is_empty() {
            return Err(FluxError::invalid_argument("data_dir is empty"));
        }
        let data_dir = PathBuf::from(&config.data_dir);
        let root = drain::HostRoots::acquire(config)?;
        let agent_data_dir = data_dir.join("agent");
        // Install before starting the daemon and read logging.conf from the engine data root.
        #[cfg(target_os = "android")]
        let engine_sink: Option<fluxdown_agent::logging::EngineLogSink> =
            Some(fluxdown_daemon::write_android_engine_event);
        #[cfg(not(target_os = "android"))]
        let engine_sink = None;
        fluxdown_agent::logging::init_embedded(
            &agent_data_dir,
            &data_dir,
            root.external_agent_logs(),
            engine_sink,
        );

        let (ready_tx, ready_rx) = oneshot::channel::<DaemonReady>();
        let daemon_config = DaemonConfig::embedded(
            data_dir.clone(),
            Some(config.save_dir.clone()).filter(|dir| !dir.trim().is_empty()),
        );
        #[cfg(target_os = "android")]
        let daemon_config = DaemonConfig {
            log_dir_override: root.external_engine_logs(),
            ..daemon_config
        };
        let daemon = Daemon::spawn(root, daemon_config, ready_tx);
        let ready = match timeout(DAEMON_START_TIMEOUT, ready_rx).await {
            Ok(Ok(ready)) if !daemon.stopped() => ready,
            Ok(_) => {
                self.phase = daemon.drain(None);
                self.wait_for_stop().await?;
                return Err(FluxError::transport(
                    "local daemon exited before it was ready",
                ));
            }
            Err(_) => {
                self.failed_start(daemon).await;
                return Err(FluxError::transport("local daemon did not start in time"));
            }
        };

        let agent = match start_embedded(
            EmbeddedConfig {
                agent_data_dir,
                engine_data_dir: data_dir,
                daemon_url: format!("ws://{}/rpc", ready.addr),
                daemon_token: ready.token,
                client_platform: config.platform.clone(),
                client_device_name: config.device_name.clone(),
                // 只做出站（发现 + 发起配对）：局域网配对添加远程主机时本机会话调 `agent.link.*`。
                enable_link: true,
            },
            daemon.agent_token(),
        )
        .await
        {
            Ok(agent) => agent,
            Err(error) => {
                self.failed_start(daemon).await;
                return Err(FluxError::transport(format!(
                    "local agent failed to start: {error}"
                )));
            }
        };

        let stopped = daemon.stopped();
        self.phase = Phase::Live {
            daemon,
            sessions: Sessions::new(agent),
        };
        if stopped {
            self.shutdown().await?;
            return Err(FluxError::transport(
                "local daemon exited during agent startup",
            ));
        }
        Ok(())
    }

    async fn failed_start(&mut self, daemon: Daemon) {
        self.phase = daemon.drain(None);
        if let Err(error) = self.wait_for_stop().await {
            tracing::warn!(%error, "local daemon cleanup after failed startup");
        }
    }

    pub(crate) fn agent(&self) -> Option<&EmbeddedAgent> {
        match &self.phase {
            Phase::Live { daemon, sessions } if !daemon.stopped() => Some(sessions.agent()),
            _ => None,
        }
    }

    fn begin_stop(&mut self) {
        self.phase = match std::mem::take(&mut self.phase) {
            Phase::Live { daemon, sessions } => daemon.drain(Some(sessions)),
            phase => phase,
        };
    }

    async fn join(&mut self) -> Result<(), FluxError> {
        let Phase::Draining(task) = &mut self.phase else {
            return Ok(());
        };
        let joined = task.await;
        // 排空任务本身异常退出时无法证明交接完成，不能再次轮询同一个 JoinHandle。
        self.phase = if joined.is_ok() {
            Phase::Idle
        } else {
            Phase::Closed
        };
        joined.map_err(|error| FluxError::internal(format!("local host drain failed: {error}")))?
    }

    async fn wait_for_stop(&mut self) -> Result<(), FluxError> {
        timeout(HOST_STOP_TIMEOUT, self.join())
            .await
            .map_err(|_| FluxError::transport("local host shutdown is still pending"))?
    }

    pub(crate) async fn shutdown(&mut self) -> Result<(), FluxError> {
        self.begin_stop();
        self.wait_for_stop().await
    }

    /// runtime 最终所有者不受调用方等待上限约束。关门后拒绝尚在排队的 open。
    pub(crate) async fn close(&mut self) -> Result<(), FluxError> {
        self.begin_stop();
        let result = self.join().await;
        self.phase = Phase::Closed;
        result
    }
}

struct LocalConnector {
    agent: Weak<EmbeddedAgent>,
    closing: mpsc::UnboundedSender<LocalConnection>,
}

#[async_trait]
impl Connector for LocalConnector {
    async fn connect(&self, hello: RpcRequest) -> Result<Established, ConnectFailure> {
        let Some(agent) = self.agent.upgrade() else {
            return Err(ConnectFailure::Fatal(HostErrorDto::new(
                ErrorCodeDto::Unavailable,
                "local host stopped",
            )));
        };
        // 进程内握手只会因 hello 被拒或 agent 已停止而失败，二者都不可恢复。
        let connection = agent
            .connect(hello)
            .await
            .map_err(|error| ConnectFailure::Fatal(FluxError::from(error).into()))?;
        let hello = connection.hello().clone();
        let connection = Arc::new(Connection {
            inner: Some(connection),
            closing: self.closing.clone(),
        });
        Ok(Established {
            hello,
            caller: Arc::new(LocalCaller(Arc::downgrade(&connection))),
            events: Box::new(LocalEvents(connection)),
        })
    }
}

/// 事件驱动持有连接；已发请求等到答复，遗留的 caller 不延长会话寿命。
/// 最后一个使用者可能在任意 FFI 线程离开，显式 close 由宿主 runtime 执行并等待。
struct Connection {
    inner: Option<LocalConnection>,
    closing: mpsc::UnboundedSender<LocalConnection>,
}

impl Drop for Connection {
    fn drop(&mut self) {
        if let Some(connection) = self.inner.take()
            && self.closing.send(connection).is_err()
        {
            tracing::error!("local connection drain stopped before its last connection");
        }
    }
}

struct LocalCaller(Weak<Connection>);

#[async_trait]
impl Caller for LocalCaller {
    async fn call(&self, method: &str, params: Option<Value>) -> Result<Value, FluxError> {
        // 连接会改写请求 id 并在应答中还原，这里的 id 只是占位。
        let request = RpcRequest::new(RequestId::Integer(0), method, params);
        let connection = self.0.upgrade().ok_or(FluxError::Closed)?;
        let inner = connection.inner.as_ref().ok_or(FluxError::Closed)?;
        call_result(method, inner.call(request).await)
    }
}

struct LocalEvents(Arc<Connection>);

#[async_trait]
impl EventSource for LocalEvents {
    async fn next(&mut self) -> LinkEvent {
        let Some(connection) = &self.0.inner else {
            return LinkEvent::Closed(CloseInfo::ServiceQuit);
        };
        match connection.next_event().await {
            Ok(frame) => LinkEvent::Frame(Box::new(frame)),
            Err(LocalEventError::Lagged { .. }) => LinkEvent::Lagged,
            Err(LocalEventError::CapabilitiesChanged) => {
                LinkEvent::Closed(CloseInfo::CapabilitiesChanged)
            }
            // agent 已停止：不会再有事件，也无从重连。
            Err(LocalEventError::Closed) => LinkEvent::Closed(CloseInfo::ServiceQuit),
        }
    }
}
