//! agent 进程生命周期：完全退出（先关停 daemon，再退出 agent）与退出原因。
//!
//! 两种退出互不混淆：
//! - **完全退出**（`system.shutdown`、托盘「退出」、定时退出、非驻留模式闲置、系统注销）：停止监管
//!   → 请求 daemon 优雅关停 → 有界等待进程租约释放 → 取消 agent（超时不代表退租）；UI 连接以
//!   [`CLOSE_REASON_SERVICE_QUIT`](fluxdown_protocol::CLOSE_REASON_SERVICE_QUIT) 关闭，
//!   客户端据此停止重连与重拉。
//! - **仅 agent 退出**（SIGTERM / Ctrl-C）：只取消 agent，daemon 继续运行，UI 可重拉 agent。

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use serde_json::Value;
use tokio::time::{Instant, sleep_until, timeout_at};
use tokio_util::sync::CancellationToken;

use crate::daemon_client::{DaemonClient, DaemonClientConfig};
use crate::supervisor::DaemonSupervisor;
use fluxdown_protocol::{CLOSE_REASON_SERVICE_QUIT, CLOSE_REASON_SERVICE_RESTART};

/// 关停请求、握手前兜底和等待 `daemon.lock` 释放共用的上限。
const DAEMON_EXIT_BUDGET: Duration = Duration::from_secs(20);
/// daemon 未连接或无响应时，`system.shutdown` 调用本身的上限。
const DAEMON_SHUTDOWN_CALL_BUDGET: Duration = Duration::from_secs(5);

pub struct Lifecycle {
    cancel: CancellationToken,
    events: crate::event_hub::AgentEventHub,
    quit_requested: AtomicBool,
    restart_requested: AtomicBool,
    daemon: Arc<DaemonClient>,
    supervisor: Arc<DaemonSupervisor>,
    daemon_data_dir: PathBuf,
    shutdown_config: Option<DaemonClientConfig>,
}

impl Lifecycle {
    #[must_use]
    pub fn new(
        cancel: CancellationToken,
        daemon: Arc<DaemonClient>,
        supervisor: Arc<DaemonSupervisor>,
        daemon_data_dir: PathBuf,
        events: crate::event_hub::AgentEventHub,
    ) -> Self {
        Self {
            cancel,
            events,
            quit_requested: AtomicBool::new(false),
            restart_requested: AtomicBool::new(false),
            daemon,
            supervisor,
            daemon_data_dir,
            shutdown_config: None,
        }
    }

    /// 提供握手前关停所需的连接配置，启用退出时的兜底路径。
    #[must_use]
    pub fn with_shutdown_config(mut self, config: DaemonClientConfig) -> Self {
        self.shutdown_config = Some(config);
        self
    }

    /// 是否处于完全退出流程（决定 UI 连接的关闭原因）。
    #[must_use]
    pub fn quit_requested(&self) -> bool {
        self.quit_requested.load(Ordering::Acquire)
    }

    /// 发起完全退出；幂等，立即返回。
    pub fn request_quit(self: &Arc<Self>) {
        if self.quit_requested.swap(true, Ordering::AcqRel) {
            return;
        }
        let lifecycle = Arc::clone(self);
        tokio::spawn(async move {
            lifecycle.run_quit().await;
        });
    }

    /// 重启式完全退出（应用更新、托盘「重启」）：流程与 [`Self::request_quit`] 相同，另外标记为
    /// 重启——调用方须先经 `update::restart::schedule` 登记计划，agent 运行期结束后由
    /// `update::restart::run_pending` 重新拉起程序。幂等，立即返回。
    pub fn request_restart(self: &Arc<Self>) {
        self.restart_requested.store(true, Ordering::Release);
        self.request_quit();
    }

    /// UI 连接在 agent 退出时的 WebSocket 关闭原因。
    ///
    /// 完全退出为 `service-quit`（客户端停止重连）；headless 服务器为更新而重启时为
    /// `service-restart`（浏览器保持重连，服务版本变化后重新加载页面）——桌面形态的重启（更新或
    /// 托盘「重启」）仍是 `service-quit`，由 agent 退出后重新拉起的桌面程序接管界面；其余为
    /// `agent-shutdown`。
    #[must_use]
    pub fn close_reason(&self) -> &'static str {
        if !self.quit_requested() {
            "agent-shutdown"
        } else if self.restart_requested.load(Ordering::Acquire)
            && crate::update::restart::scheduled_server_restart()
        {
            CLOSE_REASON_SERVICE_RESTART
        } else {
            CLOSE_REASON_SERVICE_QUIT
        }
    }

    async fn run_quit(&self) {
        tracing::info!("full quit requested: stopping fluxdownd before fluxdown-agent");
        // Capture work has its own drain deadline, even if its receipt waiter disconnected.
        self.events.close_captures().await;
        self.supervisor.stop();
        let start = Instant::now();
        let deadline = start + DAEMON_EXIT_BUDGET;
        let call = self
            .daemon
            .call::<Value, Value>(fluxdown_protocol::method::SYSTEM_SHUTDOWN, None);
        match timeout_at(deadline.min(start + DAEMON_SHUTDOWN_CALL_BUDGET), call).await {
            Ok(Ok(_)) => {}
            Ok(Err(error)) => {
                tracing::warn!(code = ?error.code, "fluxdownd did not accept shutdown");
                self.shutdown_before_handshake(deadline).await;
            }
            Err(_) => {
                tracing::warn!("fluxdownd shutdown request timed out");
                self.shutdown_before_handshake(deadline).await;
            }
        }

        // 接单不等于退租，失答也不等于仍在运行。两条请求路径最终都看进程租约。
        match wait_daemon_released(&self.daemon_data_dir, deadline).await {
            Ok(()) => tracing::info!("fluxdownd process lease released"),
            Err(LeaseWaitError::TimedOut) => {
                tracing::warn!(
                    "agent exiting without confirmation of fluxdownd lease release: deadline elapsed"
                );
            }
            Err(LeaseWaitError::Unreadable(error)) => {
                tracing::warn!(%error, "agent exiting without confirmation of fluxdownd lease release: probe failed");
            }
        }
        self.cancel.cancel();
    }

    /// 重连窗口 / 冷启动期间客户端连接不可用：走握手前 `system.shutdown` 兜底，
    /// 否则退出后会留下无界面无托盘的孤儿 daemon。
    async fn shutdown_before_handshake(&self, deadline: Instant) {
        let Some(config) = &self.shutdown_config else {
            return;
        };
        let now = Instant::now();
        if now >= deadline {
            return;
        }
        let call = crate::daemon_client::request_shutdown(config);
        match timeout_at(deadline.min(now + DAEMON_SHUTDOWN_CALL_BUDGET), call).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                tracing::warn!(%error, "fallback fluxdownd shutdown was not accepted");
            }
            Err(_) => tracing::warn!("fallback fluxdownd shutdown request timed out"),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum LeaseWaitError {
    TimedOut,
    Unreadable(String),
}

/// 只确认 daemon 进程租约，不能据此推断数据库的持有状态。
/// 租约文件不存在或探测成功取得锁即为释放；读错可重试，但不能作为释放回执。
async fn wait_daemon_released(data_dir: &Path, deadline: Instant) -> Result<(), LeaseWaitError> {
    let lock_path = data_dir.join("daemon.lock");
    let mut last_error = None;
    while Instant::now() < deadline {
        last_error = match fluxdown_storage_guard::lock_held(&lock_path) {
            Ok(false) if Instant::now() < deadline => return Ok(()),
            Ok(_) => None,
            Err(error) => Some(error),
        };
        sleep_until(deadline.min(Instant::now() + Duration::from_millis(100))).await;
    }
    Err(match last_error {
        Some(error) => LeaseWaitError::Unreadable(error.to_string()),
        None => LeaseWaitError::TimedOut,
    })
}

#[cfg(test)]
mod tests {
    use super::{Duration, Instant, LeaseWaitError, PathBuf, wait_daemon_released};

    struct LeaseDir(PathBuf);

    impl LeaseDir {
        fn new() -> std::io::Result<Self> {
            let dir = std::env::temp_dir().join(format!("fluxdown-lease-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir(&dir)?;
            Ok(Self(dir))
        }
    }

    impl Drop for LeaseDir {
        fn drop(&mut self) {
            if let Err(error) = std::fs::remove_dir_all(&self.0) {
                tracing::warn!(path = %self.0.display(), %error, "lease test cleanup failed");
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn ambiguous_lease_is_not_a_shutdown_receipt() -> std::io::Result<()> {
        let dir = LeaseDir::new()?;
        std::fs::create_dir(dir.0.join("daemon.lock"))?;
        let deadline = Instant::now() + Duration::from_millis(253);
        assert!(matches!(
            wait_daemon_released(&dir.0, deadline).await,
            Err(LeaseWaitError::Unreadable(_))
        ));
        // Tokio 的定时器按毫秒取整，不应多等一个轮询周期。
        assert!((deadline..=deadline + Duration::from_millis(1)).contains(&Instant::now()));
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn lease_probe_tracks_holder_lifetime() -> std::io::Result<()> {
        let dir = LeaseDir::new()?;
        let start = Instant::now();
        let deadline = start + Duration::from_millis(350);
        assert_eq!(wait_daemon_released(&dir.0, deadline).await, Ok(()));
        assert_eq!(Instant::now(), start);

        let holder = std::fs::File::create_new(dir.0.join("daemon.lock"))?;
        holder.try_lock().expect("hold lease");
        // 请求已花掉大部分预算，剩余时间不足一次轮询周期。
        tokio::time::advance(Duration::from_millis(320)).await;
        assert_eq!(
            wait_daemon_released(&dir.0, deadline).await,
            Err(LeaseWaitError::TimedOut)
        );
        let expired = Instant::now();
        assert!((deadline..=deadline + Duration::from_millis(1)).contains(&expired));
        drop(holder);
        assert_eq!(
            wait_daemon_released(&dir.0, expired).await,
            Err(LeaseWaitError::TimedOut),
            "a release at the deadline must not retroactively confirm the previous quit"
        );
        assert_eq!(
            wait_daemon_released(&dir.0, expired + Duration::from_millis(1)).await,
            Ok(())
        );
        assert_eq!(Instant::now(), expired);
        Ok(())
    }
}
