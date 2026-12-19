//! 高负载自动限速游戏模式（agent 拥有状态机与系统负载采样，daemon 执行纯内存临时限速）。
//!
//! 仅在独立桌面宿主启用（`available = true`）；headless / 移动端不采样系统负载。
//! 空闲静默：当自动开关关闭、或没有活跃下载/做种传输且当前未处于自动限速时，完全挂起采样定时器，
//! 由 `PreferencesChanged` / `RuntimeStatsChanged` / `set_manual` 事件唤醒；全程零磁盘写入。

use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime};

use fluxdown_protocol::method;
use fluxdown_protocol::{
    AgentEvent, AgentPreferencesDto, DaemonEvent, DaemonRuntimeStatsDto,
    GAME_MODE_CPU_THRESHOLD_PREF, GAME_MODE_DEFAULT_CPU_THRESHOLD,
    GAME_MODE_DEFAULT_DOWNLOAD_LIMIT_BYTES, GAME_MODE_DEFAULT_UPLOAD_LIMIT_BYTES,
    GAME_MODE_DOWNLOAD_LIMIT_PREF, GAME_MODE_ENABLED_PREF, GAME_MODE_MAX_CPU_THRESHOLD,
    GAME_MODE_MAX_MEMORY_THRESHOLD, GAME_MODE_MEMORY_THRESHOLD_PREF, GAME_MODE_MIN_CPU_THRESHOLD,
    GAME_MODE_MIN_MEMORY_THRESHOLD, GAME_MODE_UPLOAD_LIMIT_PREF, GameModeReason, GameModeStatusDto,
    ServiceEvent, ThrottleOverrideParams,
};
use serde_json::Value;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{Notify, watch};
use tokio_util::sync::CancellationToken;

use crate::daemon_client::DaemonClient;
use crate::event_hub::AgentEventHub;
use crate::platform::system_load::{SystemLoadSample, SystemLoadSampler};

/// 系统负载采样间隔（纯内存/procfs，不碰磁盘）。
const SAMPLE_INTERVAL: Duration = Duration::from_secs(2);
const THROTTLE_TIMEOUT: Duration = Duration::from_secs(5);
const THROTTLE_RETRY: Duration = Duration::from_secs(2);
/// 连续超过进入阈值达到此时长后自动开启游戏模式。
const ENTER_DELAY: Duration = Duration::from_secs(10);
/// 连续低于退出阈值达到此时长后自动退出游戏模式（防止加载画面反复抖动）。
const EXIT_DELAY: Duration = Duration::from_secs(30);
/// CPU 退出迟滞带（退出阈值 = 进入阈值 - 15%，下限 10%）。
const CPU_HYSTERESIS: u8 = 15;
/// 内存退出迟滞带（退出阈值 = 进入阈值 - 10%，下限 10%）。
const MEMORY_HYSTERESIS: u8 = 10;
/// 判定系统曾挂起/休眠的墙钟跳变阈值。
const RESUME_GAP: Duration = Duration::from_secs(30);
const MONOTONIC_COUNTS_SLEEP: bool = cfg!(windows);

/// 从设备本地偏好解析的游戏模式配置。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GameModeConfig {
    pub enabled: bool,
    pub cpu_threshold: u8,
    pub memory_threshold: u8,
    pub download_limit_bytes: u64,
    pub upload_limit_bytes: u64,
}

impl Default for GameModeConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            cpu_threshold: GAME_MODE_DEFAULT_CPU_THRESHOLD,
            memory_threshold: 0,
            download_limit_bytes: GAME_MODE_DEFAULT_DOWNLOAD_LIMIT_BYTES,
            upload_limit_bytes: GAME_MODE_DEFAULT_UPLOAD_LIMIT_BYTES,
        }
    }
}

impl GameModeConfig {
    #[must_use]
    pub fn from_preferences(preferences: &AgentPreferencesDto) -> Self {
        let enabled = preferences
            .values
            .get(GAME_MODE_ENABLED_PREF)
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let cpu_threshold = parse_u8(preferences, GAME_MODE_CPU_THRESHOLD_PREF)
            .map(|v| v.clamp(GAME_MODE_MIN_CPU_THRESHOLD, GAME_MODE_MAX_CPU_THRESHOLD))
            .unwrap_or(GAME_MODE_DEFAULT_CPU_THRESHOLD);
        let memory_threshold = parse_u8(preferences, GAME_MODE_MEMORY_THRESHOLD_PREF)
            .map(|v| {
                if v == 0 {
                    0
                } else {
                    v.clamp(
                        GAME_MODE_MIN_MEMORY_THRESHOLD,
                        GAME_MODE_MAX_MEMORY_THRESHOLD,
                    )
                }
            })
            .unwrap_or(0);
        let download_limit_bytes = parse_u64(preferences, GAME_MODE_DOWNLOAD_LIMIT_PREF)
            .unwrap_or(GAME_MODE_DEFAULT_DOWNLOAD_LIMIT_BYTES);
        let upload_limit_bytes = parse_u64(preferences, GAME_MODE_UPLOAD_LIMIT_PREF)
            .unwrap_or(GAME_MODE_DEFAULT_UPLOAD_LIMIT_BYTES);
        Self {
            enabled,
            cpu_threshold,
            memory_threshold,
            download_limit_bytes,
            upload_limit_bytes,
        }
    }

    #[must_use]
    const fn cpu_exit_threshold(self) -> u8 {
        let low = self.cpu_threshold.saturating_sub(CPU_HYSTERESIS);
        if low < 10 { 10 } else { low }
    }

    #[must_use]
    const fn memory_exit_threshold(self) -> u8 {
        if self.memory_threshold == 0 {
            return 0;
        }
        let low = self.memory_threshold.saturating_sub(MEMORY_HYSTERESIS);
        if low < 10 { 10 } else { low }
    }
}

fn parse_u8(preferences: &AgentPreferencesDto, key: &str) -> Option<u8> {
    let value = preferences.values.get(key)?;
    if let Some(n) = value.as_u64() {
        return u8::try_from(n).ok();
    }
    if let Some(s) = value.as_str() {
        return s.trim().parse::<u8>().ok();
    }
    None
}

fn parse_u64(preferences: &AgentPreferencesDto, key: &str) -> Option<u64> {
    let value = preferences.values.get(key)?;
    if let Some(n) = value.as_u64() {
        return Some(n);
    }
    if let Some(s) = value.as_str() {
        return s.trim().parse::<u64>().ok();
    }
    None
}

/// 纯内存状态机（不依赖 OS 与 tokio，便于确定性测试）。
#[derive(Debug)]
struct GameModeEngine {
    available: bool,
    config: GameModeConfig,
    manual_override: Option<bool>,
    auto_reason: Option<GameModeReason>,
    high_since: Option<Instant>,
    low_since: Option<Instant>,
    last_sample: SystemLoadSample,
    has_transfer_activity: bool,
}

impl GameModeEngine {
    fn new(available: bool, config: GameModeConfig) -> Self {
        Self {
            available,
            config,
            manual_override: None,
            auto_reason: None,
            high_since: None,
            low_since: None,
            last_sample: SystemLoadSample::default(),
            has_transfer_activity: false,
        }
    }

    fn set_config(&mut self, config: GameModeConfig) {
        self.config = config;
        if !config.enabled {
            self.auto_reason = None;
            self.high_since = None;
            self.low_since = None;
            self.last_sample = SystemLoadSample::default();
        }
    }

    fn set_manual(&mut self, active: Option<bool>) {
        if !self.available {
            return;
        }
        self.manual_override = active;
        if active.is_some() {
            self.auto_reason = None;
            self.high_since = None;
            self.low_since = None;
        }
    }

    fn update_activity(&mut self, stats: &DaemonRuntimeStatsDto) {
        self.has_transfer_activity =
            stats.active_tasks > 0 || stats.total_download_bps > 0 || stats.total_upload_bps > 0;
        if !self.has_transfer_activity && self.auto_reason.is_none() {
            self.high_since = None;
            self.last_sample = SystemLoadSample::default();
        }
    }

    fn reset_observations(&mut self) {
        self.high_since = None;
        self.low_since = None;
        self.last_sample = SystemLoadSample::default();
    }

    /// 是否需要运行周期采样（空闲静默门控）。
    fn should_poll(&self) -> bool {
        self.available
            && self.config.enabled
            && self.manual_override.is_none()
            && (self.has_transfer_activity || self.auto_reason.is_some())
    }

    fn observe_sample(&mut self, sample: SystemLoadSample, now: Instant) {
        if !self.available || !self.config.enabled || self.manual_override.is_some() {
            return;
        }
        self.last_sample = sample;

        let cpu_high = sample
            .cpu_percent
            .is_some_and(|cpu| cpu >= self.config.cpu_threshold);
        let mem_high = self.config.memory_threshold > 0
            && sample
                .memory_percent
                .is_some_and(|mem| mem >= self.config.memory_threshold);

        if self.auto_reason.is_none() {
            if cpu_high || mem_high {
                let start = *self.high_since.get_or_insert(now);
                if now.saturating_duration_since(start) >= ENTER_DELAY {
                    self.auto_reason = Some(if cpu_high {
                        GameModeReason::AutoCpu
                    } else {
                        GameModeReason::AutoMemory
                    });
                    self.high_since = None;
                    self.low_since = None;
                }
            } else {
                self.high_since = None;
            }
        } else {
            let cpu_low = sample
                .cpu_percent
                .is_none_or(|cpu| cpu <= self.config.cpu_exit_threshold());
            let mem_low = self.config.memory_threshold == 0
                || sample
                    .memory_percent
                    .is_none_or(|mem| mem <= self.config.memory_exit_threshold());
            if cpu_low && mem_low && !cpu_high && !mem_high {
                let start = *self.low_since.get_or_insert(now);
                if now.saturating_duration_since(start) >= EXIT_DELAY {
                    self.auto_reason = None;
                    self.low_since = None;
                    self.high_since = None;
                }
            } else {
                self.low_since = None;
                if cpu_high {
                    self.auto_reason = Some(GameModeReason::AutoCpu);
                } else if mem_high {
                    self.auto_reason = Some(GameModeReason::AutoMemory);
                }
            }
        }
    }

    fn status(&self) -> GameModeStatusDto {
        if !self.available {
            return GameModeStatusDto::default();
        }
        let reason = match self.manual_override {
            Some(true) => GameModeReason::Manual,
            Some(false) => GameModeReason::Inactive,
            None => self.auto_reason.unwrap_or(GameModeReason::Inactive),
        };
        let active = reason != GameModeReason::Inactive;
        GameModeStatusDto {
            available: true,
            active,
            reason,
            manual_override: self.manual_override,
            effective_download_limit_bytes: if active {
                self.config.download_limit_bytes
            } else {
                0
            },
            effective_upload_limit_bytes: if active {
                self.config.upload_limit_bytes
            } else {
                0
            },
            current_cpu_percent: self.last_sample.cpu_percent,
            current_memory_percent: self.last_sample.memory_percent,
        }
    }
    fn desired_throttle(&self) -> ThrottleOverrideParams {
        let status = self.status();
        if !status.active {
            return ThrottleOverrideParams::default();
        }
        ThrottleOverrideParams {
            download_limit_bytes: (status.effective_download_limit_bytes > 0)
                .then_some(status.effective_download_limit_bytes),
            upload_limit_bytes: (status.effective_upload_limit_bytes > 0)
                .then_some(status.effective_upload_limit_bytes),
        }
    }
}

/// agent 游戏模式后台服务。
pub struct GameModeService {
    state: Mutex<GameModeEngine>,
    events: AgentEventHub,
    daemon: Option<Arc<DaemonClient>>,
    wake: Notify,
    sender: tokio::sync::Mutex<()>,
}

impl GameModeService {
    #[must_use]
    pub fn new(events: AgentEventHub, daemon: Option<Arc<DaemonClient>>, available: bool) -> Self {
        let initial_config = events.inspect(|s| GameModeConfig::from_preferences(&s.preferences));
        let mut engine = GameModeEngine::new(available, initial_config);
        events.inspect(|s| engine.update_activity(&s.daemon.runtime_stats));
        let initial_status = engine.status();
        if events.inspect(|s| s.game_mode) != initial_status {
            events.publish(AgentEvent::GameModeChanged(initial_status));
        }
        Self {
            state: Mutex::new(engine),
            events,
            daemon,
            wake: Notify::new(),
            sender: tokio::sync::Mutex::new(()),
        }
    }

    /// 无 daemon / 不支持的宿主占位实例（headless / 移动端 / 单元测试）。
    #[must_use]
    pub fn disabled(events: AgentEventHub) -> Self {
        Self::new(events, None, false)
    }

    #[must_use]
    pub fn status(&self) -> GameModeStatusDto {
        self.lock().status()
    }

    /// 设置或清除手动覆盖（`Some(true)` 强制开启，`Some(false)` 暂停自动，`None` 恢复自动）。
    pub fn set_manual(&self, active: Option<bool>) -> GameModeStatusDto {
        self.apply_manual(&mut self.lock(), active)
    }

    /// 托盘一键切换：当前激活则关闭（手动禁用/恢复），当前未激活则强制开启。
    pub fn toggle_manual(&self) -> GameModeStatusDto {
        let mut guard = self.lock();
        let next = if guard.status().active {
            // 自动模式处于激活时，手动切换为暂停自动（免得 10s 后又自动弹回）。
            guard.config.enabled.then_some(false)
        } else {
            Some(true)
        };
        self.apply_manual(&mut guard, next)
    }

    fn apply_manual(&self, engine: &mut GameModeEngine, active: Option<bool>) -> GameModeStatusDto {
        engine.set_manual(active);
        let status = engine.status();
        self.publish_status(status);
        self.wake.notify_one();
        status
    }

    pub async fn run(self: Arc<Self>, cancel: CancellationToken) {
        let Some(daemon) = self.daemon.as_deref().filter(|_| self.lock().available) else {
            cancel.cancelled().await;
            return;
        };
        self.run_with(cancel, |params| Self::push_throttle(daemon, params))
            .await;
    }

    async fn run_with<Fut: Future<Output = Option<Value>>>(
        &self,
        cancel: CancellationToken,
        push: impl FnMut(ThrottleOverrideParams) -> Fut,
    ) {
        let Ok(_sender) = self.sender.try_lock() else {
            tracing::warn!("game mode throttle sender already running");
            return;
        };
        // None 表示断连；Some(default) 是必须送达的清空指令。重连即使同值也推进 watch 版本。
        let (targets, pending) = watch::channel(None);
        tokio::join!(
            biased;
            self.watch_targets(targets, cancel),
            deliver_throttle(pending, push),
        );
    }

    async fn watch_targets(
        &self,
        targets: watch::Sender<Option<ThrottleOverrideParams>>,
        cancel: CancellationToken,
    ) {
        let mut events = self.events.subscribe();
        let mut sampler = SystemLoadSampler::new();
        let mut last_wall = SystemTime::now();
        let mut last_mono = Instant::now();
        let mut next_sample = None;
        let mut replay = true;
        let mut sample = None;

        while !cancel.is_cancelled() {
            // 事件只负责唤醒。失答期间积压的旧偏好、活动或连接事件不能覆盖最新快照。
            let (target, should_poll) = {
                let mut engine = self.lock();
                let connected = self.events.inspect(|snapshot| {
                    engine.set_config(GameModeConfig::from_preferences(&snapshot.preferences));
                    engine.update_activity(&snapshot.daemon.runtime_stats);
                    snapshot.daemon_connected
                });
                if !connected {
                    engine.reset_observations();
                }
                if let Some(observation) = sample.take()
                    && connected
                    && engine.should_poll()
                {
                    engine.observe_sample(observation, last_mono);
                }
                self.publish_status(engine.status());
                (
                    connected.then(|| engine.desired_throttle()),
                    connected && engine.should_poll(),
                )
            };
            targets.send_if_modified(|current| {
                if !replay && *current == target {
                    return false;
                }
                *current = target;
                true
            });

            if should_poll {
                next_sample.get_or_insert_with(|| tokio::time::Instant::now() + SAMPLE_INTERVAL);
            } else {
                next_sample = None;
                sampler.reset();
            }
            replay = false;
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => return,
                    _ = self.wake.notified() => break,
                    _ = async {
                        if let Some(deadline) = next_sample {
                            tokio::time::sleep_until(deadline).await;
                        }
                    }, if should_poll => {
                        next_sample = None;
                        let now_wall = SystemTime::now();
                        let now_mono = Instant::now();
                        if detect_system_resume(last_wall, now_wall, last_mono, now_mono) {
                            sampler.reset();
                            self.lock().reset_observations();
                        } else {
                            sample = Some(sampler.sample());
                        }
                        last_wall = now_wall;
                        last_mono = now_mono;
                        break;
                    }
                    recv = events.recv() => match recv {
                        Ok(frame) => match &frame.event {
                            ServiceEvent::Agent(AgentEvent::DaemonConnectionChanged(connected)) => {
                                replay = *connected;
                                break;
                            }
                            ServiceEvent::Agent(AgentEvent::DaemonSnapshotReplaced(_)) => {
                                replay = true;
                                break;
                            }
                            ServiceEvent::Agent(AgentEvent::PreferencesChanged(_)
                                | AgentEvent::Daemon(DaemonEvent::RuntimeStatsChanged(_))) => break,
                            _ => {}
                        },
                        Err(RecvError::Lagged(skipped)) => {
                            tracing::debug!(skipped, "game mode watcher lagged; resyncing from snapshot");
                            replay = true;
                            break;
                        }
                        Err(RecvError::Closed) => return,
                    }
                }
            }
        }
    }

    async fn push_throttle(daemon: &DaemonClient, params: ThrottleOverrideParams) -> Option<Value> {
        let payload = match serde_json::to_value(params) {
            Ok(v) => v,
            Err(error) => {
                tracing::warn!(%error, "failed to serialize throttle override params");
                return None;
            }
        };
        match daemon
            .call::<Value, Value>(method::DAEMON_THROTTLE_SET, Some(payload))
            .await
        {
            Ok(reply) => Some(reply),
            Err(error) => {
                tracing::debug!(code = ?error.code, "daemon.throttle.set failed");
                None
            }
        }
    }

    fn publish_status(&self, status: GameModeStatusDto) {
        if self.events.inspect(|snapshot| snapshot.game_mode) != status {
            self.events.publish(AgentEvent::GameModeChanged(status));
        }
    }

    fn lock(&self) -> MutexGuard<'_, GameModeEngine> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

async fn deliver_throttle<Fut: Future<Output = Option<Value>>>(
    mut targets: watch::Receiver<Option<ThrottleOverrideParams>>,
    mut push: impl FnMut(ThrottleOverrideParams) -> Fut,
) {
    let clear = ThrottleOverrideParams::default();
    let mut needs_clear = false;
    while targets.has_changed().is_ok() {
        // 发送前消费版本，而非回执后。RPC 期间即使发生 A → B → A 或同值重连，
        // 旧回执也不能消费新版本；下一轮只发最新目标。
        let target = *targets.borrow_and_update();
        if let Some(params) = target {
            let confirmed = throttle_confirmed(push(params), THROTTLE_TIMEOUT).await;
            needs_clear = !confirmed || params != clear;
            if !confirmed {
                // 不知道服务端是否已应用，不能退回旧确认值。新意图无需等重试定时器。
                if let Ok(Err(_)) = tokio::time::timeout(THROTTLE_RETRY, targets.changed()).await {
                    break;
                }
                continue;
            }
        }
        if targets.changed().await.is_err() {
            break;
        }
    }
    if needs_clear && !throttle_confirmed(push(clear), THROTTLE_TIMEOUT).await {
        tracing::warn!("game mode shutdown throttle clear was not acknowledged");
    }
}

async fn throttle_confirmed(
    request: impl Future<Output = Option<Value>>,
    timeout: Duration,
) -> bool {
    match tokio::time::timeout(timeout, request).await {
        Ok(Some(reply)) => reply.get("ok").and_then(Value::as_bool) == Some(true),
        Ok(None) => false,
        Err(_) => {
            tracing::debug!("daemon.throttle.set timed out");
            false
        }
    }
}

fn detect_system_resume(
    last_wall: SystemTime,
    now_wall: SystemTime,
    last_mono: Instant,
    now_mono: Instant,
) -> bool {
    let mono_elapsed = now_mono.saturating_duration_since(last_mono);
    if MONOTONIC_COUNTS_SLEEP {
        return mono_elapsed >= RESUME_GAP;
    }
    let wall_elapsed = now_wall.duration_since(last_wall).unwrap_or(Duration::ZERO);
    wall_elapsed.saturating_sub(mono_elapsed) >= RESUME_GAP
}

#[cfg(test)]
mod tests {
    use std::pin::{Pin, pin};
    use std::task::{Context, Poll, Waker};
    use std::time::{Duration, Instant};

    use fluxdown_protocol::{
        AgentEvent, AgentSnapshot, DaemonRuntimeStatsDto, GAME_MODE_DOWNLOAD_LIMIT_PREF,
        GameModeReason, ServiceEvent, ThrottleOverrideParams,
    };
    use serde_json::{Value, json};
    use tokio::sync::{mpsc, oneshot};
    use tokio_util::sync::CancellationToken;

    use super::{
        ENTER_DELAY, EXIT_DELAY, GameModeConfig, GameModeEngine, GameModeService,
        throttle_confirmed,
    };
    use crate::event_hub::AgentEventHub;
    use crate::platform::system_load::SystemLoadSample;

    fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
        future.poll(&mut Context::from_waker(Waker::noop()))
    }

    #[tokio::test]
    async fn only_positive_daemon_receipt_confirms_throttle() {
        for reply in [
            None,
            Some(Value::Null),
            Some(json!({})),
            Some(json!({"ok":false})),
            Some(json!({"ok":"true"})),
        ] {
            assert!(!throttle_confirmed(std::future::ready(reply), Duration::ZERO).await);
        }
        assert!(!throttle_confirmed(std::future::pending(), Duration::ZERO).await);
        assert!(
            throttle_confirmed(std::future::ready(Some(json!({"ok":true}))), Duration::ZERO).await
        );
    }

    #[tokio::test]
    async fn one_sender_replays_latest_limit_and_clear_despite_late_receipts() {
        let events = AgentEventHub::new(AgentSnapshot::default());
        events.publish(AgentEvent::DaemonConnectionChanged(true));
        let service = GameModeService::new(events, None, true);
        let cancel = CancellationToken::new();
        let (sent, mut requests) = mpsc::unbounded_channel();
        let send = |params| {
            let (reply, receipt) = oneshot::channel::<Option<Value>>();
            sent.send((params, reply)).expect("request observer");
            async move { receipt.await.expect("controlled receipt") }
        };
        let mut run = pin!(service.run_with(cancel.clone(), send));
        assert!(poll_once(run.as_mut()).is_pending());
        let mut duplicate = pin!(service.run_with(cancel.clone(), send));
        assert!(poll_once(duplicate.as_mut()).is_ready());
        let clear = ThrottleOverrideParams::default();
        let (initial, first) = requests.try_recv().expect("initial synchronization");
        assert_eq!(initial, clear);

        service.set_manual(Some(true));
        let mut updates = service.events.subscribe();
        for limit in [111_000, 222_000] {
            let mut prefs = service.events.inspect(|s| s.preferences.clone());
            prefs
                .values
                .insert(GAME_MODE_DOWNLOAD_LIMIT_PREF.to_owned(), json!(limit));
            service
                .events
                .publish(AgentEvent::PreferencesChanged(prefs));
        }
        assert!(poll_once(run.as_mut()).is_pending());
        assert_eq!(service.status().effective_download_limit_bytes, 222_000);
        while !updates.is_empty() {
            let frame = updates.try_recv().expect("queued game mode event");
            if let ServiceEvent::Agent(AgentEvent::GameModeChanged(status)) = &frame.event {
                assert_eq!(
                    status.effective_download_limit_bytes, 222_000,
                    "stale preference published"
                );
            }
        }
        assert!(requests.is_empty(), "only one RPC may be in flight");
        first
            .send(Some(json!({"ok":true})))
            .expect("initial receipt");
        assert!(poll_once(run.as_mut()).is_pending());
        let (active, old) = requests.try_recv().expect("latest preference");
        assert_eq!(active.download_limit_bytes, Some(222_000));

        service
            .events
            .publish(AgentEvent::DaemonConnectionChanged(false));
        assert!(poll_once(run.as_mut()).is_pending());
        service
            .events
            .publish(AgentEvent::DaemonConnectionChanged(true));
        assert!(poll_once(run.as_mut()).is_pending());
        assert!(requests.is_empty());
        old.send(Some(json!({"ok":true})))
            .expect("old connection receipt");
        assert!(poll_once(run.as_mut()).is_pending());
        let (replayed, lost) = requests.try_recv().expect("same limit after reconnect");
        assert_eq!(replayed, active);

        // 即使最后确认的是清空，未确认的限速仍可能已经生效，不能跳过新清空。
        lost.send(None).expect("lost receipt");
        assert!(poll_once(run.as_mut()).is_pending());
        service.set_manual(Some(false));
        assert!(poll_once(run.as_mut()).is_pending());
        let (off, reply) = requests.try_recv().expect("clear after uncertain limit");
        assert_eq!(off, clear);
        reply.send(Some(json!({"ok":true}))).expect("clear receipt");
        assert!(poll_once(run.as_mut()).is_pending());
        service
            .events
            .publish(AgentEvent::DaemonConnectionChanged(false));
        service
            .events
            .publish(AgentEvent::DaemonConnectionChanged(true));
        assert!(poll_once(run.as_mut()).is_pending());
        let (off, reply) = requests.try_recv().expect("same clear after reconnect");
        assert_eq!(off, clear);
        reply
            .send(Some(json!({"ok":true})))
            .expect("replay receipt");
        assert!(poll_once(run.as_mut()).is_pending());
        cancel.cancel();
        assert!(poll_once(run.as_mut()).is_ready());
        assert!(requests.is_empty());
    }

    #[tokio::test]
    async fn shutdown_clears_even_when_first_limit_receipt_was_lost() {
        let mut snapshot = AgentSnapshot::default();
        snapshot
            .preferences
            .values
            .insert(GAME_MODE_DOWNLOAD_LIMIT_PREF.to_owned(), json!(500_000));
        let events = AgentEventHub::new(snapshot);
        events.publish(AgentEvent::DaemonConnectionChanged(true));
        let service = GameModeService::new(events, None, true);
        service.set_manual(Some(true));
        let cancel = CancellationToken::new();
        let mut sent = Vec::new();
        service
            .run_with(cancel.clone(), |params| {
                sent.push(params);
                let reply = if sent.len() == 1 {
                    cancel.cancel();
                    None
                } else {
                    Some(json!({"ok":true}))
                };
                std::future::ready(reply)
            })
            .await;
        assert_eq!(sent.len(), 2);
        assert_ne!(sent[0], ThrottleOverrideParams::default());
        assert_eq!(sent[1], ThrottleOverrideParams::default());
    }

    fn active_stats() -> DaemonRuntimeStatsDto {
        DaemonRuntimeStatsDto {
            active_tasks: 1,
            total_download_bps: 1_000_000,
            ..Default::default()
        }
    }

    #[test]
    fn hysteresis_prevents_oscillation_and_exits_after_cooldown() {
        let cfg = GameModeConfig {
            enabled: true,
            cpu_threshold: 70,
            memory_threshold: 0,
            download_limit_bytes: 2_000_000,
            upload_limit_bytes: 200_000,
        };
        let mut engine = GameModeEngine::new(true, cfg);
        engine.update_activity(&active_stats());
        assert!(engine.should_poll());

        let t0 = Instant::now();
        // 首次高负载开始计时，尚未满 10s
        engine.observe_sample(
            SystemLoadSample {
                cpu_percent: Some(75),
                memory_percent: Some(40),
            },
            t0,
        );
        assert!(!engine.status().active);

        // 8s 时仍未进入
        engine.observe_sample(
            SystemLoadSample {
                cpu_percent: Some(80),
                memory_percent: Some(40),
            },
            t0 + Duration::from_secs(8),
        );
        assert!(!engine.status().active);

        // 满 10s 进入 AutoCpu
        engine.observe_sample(
            SystemLoadSample {
                cpu_percent: Some(82),
                memory_percent: Some(40),
            },
            t0 + ENTER_DELAY,
        );
        let status = engine.status();
        assert!(status.active);
        assert_eq!(status.reason, GameModeReason::AutoCpu);
        assert_eq!(
            engine.desired_throttle(),
            ThrottleOverrideParams {
                download_limit_bytes: Some(2_000_000),
                upload_limit_bytes: Some(200_000),
            }
        );

        // 跌到 60%（高于退出阈值 70-15=55%）不应开始退出计时
        let t1 = t0 + ENTER_DELAY + Duration::from_secs(2);
        engine.observe_sample(
            SystemLoadSample {
                cpu_percent: Some(60),
                memory_percent: Some(40),
            },
            t1,
        );
        assert!(engine.status().active);

        // 跌到 50%（≤ 55%）开始退出计时，20s 时仍保持激活
        let t2 = t1 + Duration::from_secs(2);
        engine.observe_sample(
            SystemLoadSample {
                cpu_percent: Some(50),
                memory_percent: Some(40),
            },
            t2,
        );
        engine.observe_sample(
            SystemLoadSample {
                cpu_percent: Some(45),
                memory_percent: Some(40),
            },
            t2 + Duration::from_secs(20),
        );
        assert!(engine.status().active);

        // 满 30s 退出回 Inactive
        engine.observe_sample(
            SystemLoadSample {
                cpu_percent: Some(40),
                memory_percent: Some(40),
            },
            t2 + EXIT_DELAY,
        );
        assert!(!engine.status().active);
        assert_eq!(engine.desired_throttle(), ThrottleOverrideParams::default());
    }

    #[test]
    fn manual_override_supersedes_auto_and_idle_gating_stops_polling() {
        let cfg = GameModeConfig {
            enabled: true,
            cpu_threshold: 70,
            memory_threshold: 85,
            download_limit_bytes: 1_500_000,
            upload_limit_bytes: 0,
        };
        let mut engine = GameModeEngine::new(true, cfg);
        // 无活跃传输时不应轮询（空闲静默）
        assert!(!engine.should_poll());

        // 手动强制开启不受活跃状态限制，也不需要轮询
        engine.set_manual(Some(true));
        assert!(!engine.should_poll());
        assert!(engine.status().active);
        assert_eq!(engine.status().reason, GameModeReason::Manual);
        assert_eq!(
            engine.desired_throttle(),
            ThrottleOverrideParams {
                download_limit_bytes: Some(1_500_000),
                upload_limit_bytes: None,
            }
        );

        // 恢复自动 + 有传输活动 → 开启轮询，内存超标可独立触发 AutoMemory
        engine.set_manual(None);
        engine.update_activity(&active_stats());
        assert!(engine.should_poll());
        let t0 = Instant::now();
        engine.observe_sample(
            SystemLoadSample {
                cpu_percent: Some(30),
                memory_percent: Some(90),
            },
            t0,
        );
        engine.observe_sample(
            SystemLoadSample {
                cpu_percent: Some(30),
                memory_percent: Some(90),
            },
            t0 + ENTER_DELAY,
        );
        assert!(engine.status().active);
        assert_eq!(engine.status().reason, GameModeReason::AutoMemory);
    }
}
