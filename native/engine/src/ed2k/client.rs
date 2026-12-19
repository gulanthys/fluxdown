//! eD2K 客户端核心 —— 进程级共享会话：持久服务器连接、HighID 监听、
//! LowID callback 中转、源发现聚合。
//!
//! 设计动机：HighID 监听 socket、LowID callback 的入站匹配、以及（后续）
//! Kad UDP 都是**进程级单例**资源，不能每个下载任务各建一份。本模块把这些
//! 资源收敛到一个 [`Ed2kClient`]，由 [`shared_client`] 惰性初始化、全局复用。
//!
//! ## 与旧 `find_sources` 的关系
//!
//! 旧路径 [`crate::ed2k::server::find_sources`] 是**一次性**的（连服务器→查一次
//! →断开），且**丢弃所有 LowID 源**。本模块的 [`Ed2kClient::find_sources`]：
//! - 维持**持久**服务器会话（登录一次，后续复用，掉线重连）；
//! - 用**真实监听端口**登录 → 争取 HighID（可被动接收入站连接）；
//! - **保留 LowID 源** —— 通过 [`Ed2kClient::connect_source`] 的 callback 中转
//!   建立连接，不再丢弃（这是「源稀少」的直接修复）。
//!
//! ## 源的两类
//!
//! [`Source::HighId`]：可直连（`TcpStream::connect`）。
//! [`Source::LowId`]：NAT 后 peer，需经服务器 `OP_CALLBACKREQUEST` 请求其回连；
//! 入站 HELLO 须匹配原服务器、会话代和仍有效的唯一等待者。

#[path = "../kernel/peer_ownership.rs"]
mod peer_ownership;
mod session;
pub use session::LowId;
use session::Sessions;

use std::collections::HashSet;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex as StdMutex, OnceLock};
use std::time::Duration;

use tokio::io::AsyncWriteExt;
use tokio::net::tcp::OwnedReadHalf;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex as AsyncMutex, Notify};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::downloader::DownloadError;
use crate::ed2k::proto::{
    self, Ed2kMessage, LOWID_THRESHOLD, MAX_SERVER_FRAME, OP_CALLBACK_FAIL, OP_CALLBACKREQUEST,
    OP_GETSOURCES, OP_HELLO, OP_HELLOANSWER, OP_LOGINREQUEST,
};
use crate::ed2k::server::{
    PeerAddr, build_getsources_payload, build_login_payload, id_to_ipv4, read_until_found_sources,
    read_until_id_change,
};
use crate::ed2k::status::{ClientNetwork, IdKind, UpnpState};
use crate::ed2k::upnp::{MappingOutcome, UpnpMapping};
use crate::logger::{log_error, log_info};

/// 单次服务器登录超时。
const SERVER_CONNECT_TIMEOUT: Duration = Duration::from_secs(8);
const RECONNECT_INITIAL_DELAY: Duration = Duration::from_secs(1);
const RECONNECT_MAX_DELAY: Duration = Duration::from_secs(30);

/// 入站 callback 等待超时。
const CALLBACK_TIMEOUT: Duration = Duration::from_secs(30);

/// 单个 GETSOURCES 查询超时。
const QUERY_TIMEOUT: Duration = Duration::from_secs(10);

/// 对 HighID 源直连的超时（住宅源大量下线是常态，必须快速轮转）。
const PEER_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// 并发找源时最多同时查询的服务器数（不同服务器索引不同文件，
/// 单服务器常常没有目标文件 → 必须多服务器并发聚合，见 goed2k
/// "多个 ED2K server 并发找源"）。
const MAX_QUERY_SERVERS: usize = 12;

/// HighID / LowID 检测等待映射结果的上限（SSDP 一轮搜索约 10s，之后才取设备描述并映射）。
const UPNP_SETTLE_TIMEOUT: Duration = Duration::from_secs(15);
const UPNP_SETTLE_POLL: Duration = Duration::from_millis(200);
/// 映射迟迟不成功时观察结果的间隔（映射器自身每 60s 重新发现、重试）。
const UPNP_WATCH_POLL: Duration = Duration::from_secs(30);

/// 一个已发现的源。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Source {
    /// 可直连的 HighID peer。
    HighId(PeerAddr),
    /// NAT 后 LowID peer：`client_id` 用于向服务器请求 callback 中转。
    LowId(LowId),
}

/// 单台服务器的原始应答：`(host:port, 服务器返回的 (client_id, port) 列表 | 失败)`。
type ServerAnswer = (String, Result<(SocketAddr, Vec<(u32, u16)>), DownloadError>);

/// [`Ed2kClient::check_id`] 的检测目标。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum IdCheckTarget {
    /// 已有服务器会话时报告它，否则同 [`IdCheckTarget::List`]。
    #[default]
    Auto,
    /// 只报告当前会话，不发起连接。
    Session,
    /// 本轮找源会查询的服务器（手填 + 订阅）。
    List,
    /// 指定的一台服务器 `host:port`。
    Server(String),
}

/// 一台服务器的找源结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerQuery {
    /// `host:port`。
    pub addr: String,
    /// 返回的源数（跨服务器去重前），或登录 / 查询失败的原因。
    pub result: Result<u32, String>,
}

/// [`Ed2kClient::find_sources`] 的结果：聚合去重后的源与各服务器的应答情况。
#[derive(Debug, Clone, Default)]
pub struct SourceQuery {
    pub sources: Vec<Source>,
    pub servers: Vec<ServerQuery>,
}

/// 客户端运行期配置（来自 DB config，由引擎宿主注入）。
#[derive(Clone, Default)]
pub struct ClientConfig {
    /// TCP 监听端口（0 = 让 OS 选，登录时报实际绑定端口争取 HighID）。
    pub listen_port: u16,
    /// 服务器地址列表（`host:port`，手填+订阅合并后，手填在前）。
    pub servers: Vec<String>,
    /// `servers` 开头有多少项来自手填列表（其余来自订阅）。
    pub manual_servers: usize,
    /// 是否启用 UPnP 端口映射（争取 NAT 后 HighID）。
    pub enable_upnp: bool,
    /// 是否启用 Kad DHT 找源。
    pub enable_kad: bool,
    /// eD2K 专用 SOCKS5 URL；空值维持旧直连行为，`direct://` 明确直连。
    pub proxy_protocol_ed2k: String,
}

/// 端口映射的句柄与启停代号。
#[derive(Default)]
struct UpnpSlot {
    /// 运行中的映射；`None` = 未启用或监听器尚未就绪。
    mapping: Option<UpnpMapping>,
    /// 关闭设置时停下的映射器的后台任务：下次启动等它删完旧映射。
    retired: Option<tokio::task::JoinHandle<()>>,
    /// 每次启停递增；上一代的观察任务据此退出。
    generation: u64,
}

impl UpnpSlot {
    fn outcome(&self) -> Option<MappingOutcome> {
        self.mapping.as_ref().map(UpnpMapping::outcome)
    }
}

/// 独立 ID 检测也可短暂使用监听器，但不启动持久登录。
pub(crate) struct ActiveTask {
    client: Arc<Ed2kClient>,
    download: bool,
}

impl Drop for ActiveTask {
    fn drop(&mut self) {
        let mut sessions = self.client.sessions();
        sessions.users -= 1;
        if self.download {
            sessions.downloads -= 1;
            if sessions.downloads == 0 {
                sessions.reconnect.cancel();
            }
        }
        let retired = if sessions.users == 0 {
            let retired = sessions.change_route();
            if let Some(listener) = sessions.listener.take() {
                listener.abort();
                sessions.retired_listener = Some(listener);
                self.client.listen_port.store(0, Ordering::Release);
            }
            let mut slot = self.client.upnp.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(mapping) = slot.mapping.take() {
                slot.retired = mapping.retire();
                slot.generation += 1;
            }
            Some(retired)
        } else if self.download && sessions.downloads == 0 {
            Some(sessions.retire())
        } else {
            None
        };
        drop(sessions);
        if let Some(retired) = retired {
            retired.close(&self.client);
        }
    }
}

fn next_reconnect_delay(delay: Duration) -> Duration {
    delay.saturating_mul(2).min(RECONNECT_MAX_DELAY)
}

/// 进程级共享 eD2K 客户端。
pub struct Ed2kClient {
    config: StdMutex<ClientConfig>,
    pub(super) config_refresh: AsyncMutex<()>,
    listen_port: AtomicU32,
    listener_bind: AsyncMutex<()>,
    sessions: StdMutex<Sessions>,
    server_connect: AsyncMutex<()>,
    session_changed: Notify,
    /// UPnP 映射状态与句柄；随 `enable_upnp` 设置启停。
    upnp: StdMutex<UpnpSlot>,
}

static SHARED: OnceLock<Arc<Ed2kClient>> = OnceLock::new();

/// 获取进程级共享客户端（惰性初始化，首次调用建监听器）。
pub fn shared_client() -> Arc<Ed2kClient> {
    SHARED.get_or_init(|| Arc::new(Ed2kClient::new())).clone()
}

impl Ed2kClient {
    fn new() -> Self {
        Self {
            config: StdMutex::new(ClientConfig::default()),
            config_refresh: AsyncMutex::new(()),
            listen_port: AtomicU32::new(0),
            listener_bind: AsyncMutex::new(()),
            sessions: StdMutex::new(Sessions::default()),
            server_connect: AsyncMutex::new(()),
            session_changed: Notify::new(),
            upnp: StdMutex::new(UpnpSlot::default()),
        }
    }

    fn sessions(&self) -> std::sync::MutexGuard<'_, Sessions> {
        self.sessions.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(super) fn route(&self) -> CancellationToken {
        self.sessions().route.clone()
    }

    pub(super) fn discovery_route(&self, config: &ClientConfig) -> Option<CancellationToken> {
        let current = self.config.lock().unwrap_or_else(|e| e.into_inner());
        (current.proxy_protocol_ed2k == config.proxy_protocol_ed2k
            && current.servers == config.servers)
            .then(|| self.route())
    }

    /// 注入/更新配置（任务起跑、每轮找源前与宿主改设置时调用）。UPnP 开关热生效：
    /// 监听器已就绪时立即建立 / 撤销映射。监听端口只在监听器首次绑定时读取。
    pub fn configure(self: &Arc<Self>, config: ClientConfig) {
        let mut guard = self.config.lock().unwrap_or_else(|poison| {
            log_error!(
                "[ed2k-client] recovering poisoned configuration: {}",
                poison
            );
            self.config.clear_poison();
            poison.into_inner()
        });
        let changed = guard.proxy_protocol_ed2k != config.proxy_protocol_ed2k
            || guard.servers != config.servers;
        let retired = changed.then(|| self.sessions().change_route());
        *guard = config;
        drop(guard);
        if let Some(retired) = retired {
            retired.close(self);
        }
        self.sync_upnp(false);
        if changed {
            self.session_changed.notify_one();
        }
    }

    /// 让端口映射与设置一致：启用且监听器已就绪 → 启动映射器（之后由它自己周期重试、续租）；
    /// 关闭 → 停止并删除映射。`retry_failed` 为真时把已失败的映射器换成新的，立即重新发现
    /// （仅用户主动检测时）。
    fn sync_upnp(self: &Arc<Self>, retry_failed: bool) {
        let port = u16::try_from(self.listen_port.load(Ordering::Relaxed)).unwrap_or(0);
        let enabled = match self.config.lock() {
            Ok(config) => {
                let proxy = config.proxy_protocol_ed2k.trim();
                config.enable_upnp
                    && (proxy.is_empty()
                        || proxy == crate::proxy_config::ProxyConfig::DIRECT_SENTINEL)
            }
            Err(error) => {
                log_error!("[ed2k-client] UPnP config lock poisoned: {}", error);
                return;
            }
        };
        let generation = {
            let Ok(mut slot) = self.upnp.lock() else {
                log_error!("[ed2k-client] UPnP state lock poisoned");
                return;
            };
            if !enabled {
                if let Some(mapping) = slot.mapping.take() {
                    slot.retired = mapping.retire();
                    slot.generation += 1;
                    log_info!("[ed2k-client] UPnP mapping disabled");
                }
                return;
            }
            let restart = match slot.outcome() {
                None => true,
                Some(MappingOutcome::Failed(_)) => retry_failed,
                Some(MappingOutcome::Pending | MappingOutcome::Mapped { .. }) => false,
            };
            if port == 0 || !restart {
                return;
            }
            let after = match slot.mapping.take() {
                Some(previous) => previous.retire(),
                None => slot.retired.take(),
            };
            slot.mapping = Some(UpnpMapping::start(port, after));
            slot.generation += 1;
            slot.generation
        };
        let this = Arc::clone(self);
        tokio::spawn(async move { this.watch_upnp(generation).await });
    }

    /// 观察一代映射直到成功：记录失败原因，映射建好后让 LowID 会话重新登录。
    async fn watch_upnp(&self, generation: u64) {
        let started = tokio::time::Instant::now();
        let mut reported = String::new();
        loop {
            let outcome = {
                let Ok(slot) = self.upnp.lock() else {
                    log_error!("[ed2k-client] UPnP state lock poisoned");
                    return;
                };
                if slot.generation != generation {
                    return;
                }
                slot.outcome()
            };
            match outcome {
                None => return,
                Some(MappingOutcome::Mapped { external_ip }) => {
                    log_info!(
                        "[ed2k-client] UPnP mapping active (external ip: {:?})",
                        external_ip
                    );
                    self.relogin_for_high_id(generation);
                    return;
                }
                Some(MappingOutcome::Failed(reason)) if reason != reported => {
                    log_info!("[ed2k-client] port mapping failed, will retry: {}", reason);
                    reported = reason;
                }
                Some(MappingOutcome::Failed(_) | MappingOutcome::Pending) => {}
            }
            let poll = if started.elapsed() < UPNP_SETTLE_TIMEOUT {
                UPNP_SETTLE_POLL
            } else {
                UPNP_WATCH_POLL
            };
            tokio::time::sleep(poll).await;
        }
    }

    /// UPnP 映射建好时会话若仍是 LowID（登录早于映射完成），断开会话让重连器用同一监听
    /// 端口重新登录。LowID 会话没有待决回调（LowID 源只在本机 HighID 时使用），在途的
    /// peer 连接不经过服务器，不受影响。
    fn relogin_for_high_id(&self, generation: u64) {
        let mut sessions = self.sessions();
        if !self
            .upnp
            .lock()
            .is_ok_and(|slot| slot.generation == generation)
            || !sessions
                .current
                .as_ref()
                .is_some_and(|s| s.client_id < LOWID_THRESHOLD)
        {
            return;
        }
        let retired = sessions.retire();
        drop(sessions);
        retired.close(self);
        self.session_changed.notify_one();
    }

    /// 运行期网络状态（不发起任何连接）。
    #[must_use]
    pub fn network(&self) -> ClientNetwork {
        let (client_id, server) = self
            .sessions()
            .current
            .as_ref()
            .map(|s| (s.client_id, s.addr.clone()))
            .unwrap_or_default();
        let (upnp, external_ip, upnp_error) = match self.upnp.lock() {
            Ok(slot) => match slot.outcome() {
                None => (UpnpState::Disabled, String::new(), String::new()),
                Some(MappingOutcome::Pending) => (UpnpState::Pending, String::new(), String::new()),
                Some(MappingOutcome::Failed(reason)) => (UpnpState::Failed, String::new(), reason),
                Some(MappingOutcome::Mapped { external_ip }) => (
                    UpnpState::Mapped,
                    external_ip.map(|ip| ip.to_string()).unwrap_or_default(),
                    String::new(),
                ),
            },
            Err(_) => (UpnpState::Disabled, String::new(), String::new()),
        };
        ClientNetwork {
            id: IdKind::from_client_id(client_id),
            client_id,
            server,
            listen_port: u16::try_from(self.listen_port.load(Ordering::Relaxed)).unwrap_or(0),
            upnp,
            external_ip,
            upnp_error,
        }
    }

    /// 当前配置的副本。
    pub(crate) fn config_snapshot(&self) -> ClientConfig {
        match self.config.lock() {
            Ok(config) => config.clone(),
            Err(poison) => poison.into_inner().clone(),
        }
    }

    fn proxy(&self) -> Result<Option<crate::ed2k::proxy::Socks5>, DownloadError> {
        let config = self.config.lock().map_err(|error| {
            DownloadError::Ed2k(format!("server config lock poisoned: {error}"))
        })?;
        crate::ed2k::proxy::Socks5::parse(&config.proxy_protocol_ed2k)
    }

    /// 本轮找源会查询的服务器（配置顺序的前 [`MAX_QUERY_SERVERS`] 台合法地址）。
    pub(crate) fn query_targets(&self) -> Vec<String> {
        let servers = match self.config.lock() {
            Ok(config) => config.servers.clone(),
            Err(_) => Vec::new(),
        };
        servers
            .into_iter()
            .filter(|server| parse_hostport(server).is_some())
            .take(MAX_QUERY_SERVERS)
            .collect()
    }

    /// 等 UPnP 映射出结果（成功 / 失败 / 未启用），最多 [`UPNP_SETTLE_TIMEOUT`]。
    async fn wait_upnp_settled(&self) {
        let deadline = tokio::time::Instant::now() + UPNP_SETTLE_TIMEOUT;
        while tokio::time::Instant::now() < deadline {
            let pending = self
                .upnp
                .lock()
                .is_ok_and(|slot| slot.outcome() == Some(MappingOutcome::Pending));
            if !pending {
                return;
            }
            tokio::time::sleep(UPNP_SETTLE_POLL).await;
        }
    }

    /// HighID / LowID 检测。[`IdCheckTarget::Session`] 只报告当前会话；其余目标在需要时用真实
    /// 监听端口（启用 UPnP 时先等映射结果，上次映射失败则重试一次）并发登录目标服务器，
    /// 取第一个应答分配的 ID 后全部断开——检测不建立也不改动任务共用的持久会话。
    ///
    /// # Errors
    ///
    /// 监听端口绑定失败、目标地址非法、没有配置服务器或全部服务器登录失败。
    pub async fn check_id(
        self: &Arc<Self>,
        target: IdCheckTarget,
    ) -> Result<ClientNetwork, DownloadError> {
        let _demand = self.lease(false);
        let route = self.route();
        let has_session = self.sessions().current.is_some();
        let servers = match target {
            IdCheckTarget::Session => return Ok(self.network()),
            IdCheckTarget::Auto if has_session => return Ok(self.network()),
            IdCheckTarget::Auto | IdCheckTarget::List => self.query_targets(),
            IdCheckTarget::Server(server) => {
                let server = server.trim().to_owned();
                if parse_hostport(&server).is_none() {
                    return Err(DownloadError::Ed2k(format!(
                        "invalid server address: {server}"
                    )));
                }
                vec![server]
            }
        };
        let listen_port = self.ensure_listener().await?;
        self.sync_upnp(true);
        self.wait_upnp_settled().await;

        let mut join: JoinSet<(String, Result<u32, DownloadError>)> = JoinSet::new();
        let proxy = self.proxy()?.map(Arc::new);
        for server in servers {
            let Some((host, port)) = parse_hostport(&server) else {
                continue;
            };
            let proxy = proxy.clone();
            let login_route = route.clone();
            join.spawn(async move {
                let login = tokio::select! {
                    biased;
                    () = login_route.cancelled() => return (server, Err(DownloadError::Ed2k("ID check route changed".into()))),
                    result = tokio::time::timeout(SERVER_CONNECT_TIMEOUT, login_server(&host, port, listen_port, proxy.as_deref())) => result,
                };
                let result = match login {
                    // 取到 ID 即可：流在这里 drop，连接随之关闭。
                    Ok(Ok((_stream, client_id))) => Ok(client_id),
                    Ok(Err(error)) => Err(error),
                    Err(_) => Err(DownloadError::Ed2k("login timed out".into())),
                };
                (server, result)
            });
        }
        let mut last_error = None;
        while let Some(joined) = tokio::select! {
            biased;
            () = route.cancelled() => return Err(DownloadError::Ed2k("ID check route changed".into())),
            result = join.join_next() => result,
        } {
            match joined {
                Ok((server, Ok(client_id))) => {
                    log_info!(
                        "[ed2k-client] id check via {}: client_id={:#x}",
                        server,
                        client_id
                    );
                    // 其余登录随 JoinSet drop 中止。
                    return Ok(ClientNetwork {
                        id: IdKind::from_client_id(client_id),
                        client_id,
                        server,
                        ..self.network()
                    });
                }
                Ok((server, Err(error))) => {
                    log_info!("[ed2k-client] id check login {} failed: {}", server, error);
                    last_error = Some(error);
                }
                Err(error) => {
                    last_error = Some(DownloadError::Ed2k(format!(
                        "id check login task failed: {error}"
                    )));
                }
            }
        }
        Err(last_error.unwrap_or_else(|| DownloadError::Ed2k("no ed2k servers configured".into())))
    }

    pub(crate) fn begin_task(self: &Arc<Self>) -> ActiveTask {
        self.lease(true)
    }

    fn lease(self: &Arc<Self>, download: bool) -> ActiveTask {
        let mut sessions = self.sessions();
        sessions.users += 1;
        if download {
            sessions.downloads += 1;
            if sessions.downloads == 1 {
                sessions.reconnect = CancellationToken::new();
                let stop = sessions.reconnect.clone();
                let this = Arc::clone(self);
                tokio::spawn(async move {
                    tokio::select! {
                        biased;
                        () = stop.cancelled() => {}
                        () = this.run_reconnector() => {}
                    }
                });
            }
        }
        ActiveTask {
            client: Arc::clone(self),
            download,
        }
    }

    async fn run_reconnector(self: Arc<Self>) {
        let mut delay = RECONNECT_INITIAL_DELAY;
        let mut retry_at = tokio::time::Instant::now();
        loop {
            let changed = self.session_changed.notified();
            if self.sessions().current.is_some() {
                delay = RECONNECT_INITIAL_DELAY;
                retry_at = tokio::time::Instant::now() + delay;
                changed.await;
                continue;
            }
            if tokio::time::Instant::now() < retry_at {
                tokio::select! {
                    () = changed => {},
                    () = tokio::time::sleep_until(retry_at) => {},
                }
                continue;
            }
            tokio::select! {
                biased;
                () = changed => {},
                result = self.ensure_server_session() => {
                    retry_at = tokio::time::Instant::now() + delay;
                    delay = if result.is_err() {
                        next_reconnect_delay(delay)
                    } else {
                        RECONNECT_INITIAL_DELAY
                    };
                }
            }
        }
    }

    async fn ensure_listener(self: &Arc<Self>) -> Result<u16, DownloadError> {
        let _binding = self.listener_bind.lock().await;
        let retired = self.sessions().retired_listener.take();
        if let Some(retired) = retired
            && let Err(error) = retired.await
            && !error.is_cancelled()
        {
            return Err(DownloadError::Ed2k(format!("listener failed: {error}")));
        }
        if self.proxy()?.is_some() {
            return Ok(0);
        }
        let route = self.route();
        let existing = self.listen_port.load(Ordering::Acquire);
        if existing != 0 {
            return Ok(existing as u16);
        }
        let want = self
            .config
            .lock()
            .map_err(|error| {
                DownloadError::Ed2k(format!("listener config lock poisoned: {error}"))
            })?
            .listen_port;
        let listener = TcpListener::bind((Ipv4Addr::UNSPECIFIED, want))
            .await
            .map_err(DownloadError::Io)?;
        let port = listener.local_addr().map_err(DownloadError::Io)?.port();
        {
            let mut sessions = self.sessions();
            if route.is_cancelled() || sessions.users == 0 {
                return Err(DownloadError::Ed2k("listener no longer needed".into()));
            }
            self.listen_port.store(u32::from(port), Ordering::Release);
            let this = Arc::clone(self);
            sessions.listener = Some(tokio::spawn(
                async move { this.run_listener(listener).await },
            ));
        }
        log_info!("[ed2k-client] listener bound on port {}", port);

        // UPnP：若启用，映射监听端口争取 HighID（best-effort，失败回退 LowID）。
        self.sync_upnp(false);
        Ok(port)
    }

    /// 入站连接接受循环：读对端 HELLO 取其 client_id，匹配待处理 callback。
    async fn run_listener(self: Arc<Self>, listener: TcpListener) {
        loop {
            let (stream, addr) = match listener.accept().await {
                Ok(v) => v,
                Err(e) => {
                    log_error!("[ed2k-client] listener accept error: {}", e);
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    continue;
                }
            };
            let (ingress, route) = {
                let sessions = self.sessions();
                (sessions.ingress(), sessions.route.clone())
            };
            let client = Arc::clone(&self);
            tokio::spawn(async move {
                tokio::select! {
                    biased;
                    () = route.cancelled() => {}
                    result = client.handle_inbound(stream, ingress) => {
                        if let Err(error) = result {
                            tracing::debug!(%addr, %error, "eD2K unmatched inbound");
                        }
                    }
                }
            });
        }
    }

    async fn handle_inbound(
        &self,
        mut stream: TcpStream,
        ingress: Option<(u64, u64)>,
    ) -> Result<(), DownloadError> {
        let (protocol, opcode, payload) = tokio::time::timeout(
            Duration::from_secs(10),
            proto::read_frame(&mut stream, MAX_SERVER_FRAME),
        )
        .await
        .map_err(|_| DownloadError::Ed2k("inbound hello timeout".into()))??;
        if protocol != proto::PROTO_EDONKEY || opcode != OP_HELLO {
            return Err(DownloadError::Ed2k("missing inbound HELLO".into()));
        }
        // Login port tests also send HELLO, before a HighID session or callback
        // exists. Answer the probe but never hand that socket to a block task.
        let Some((session, cutoff)) = ingress else {
            if self.proxy()?.is_none() {
                stream
                    .write_all(&proto::frame(OP_HELLOANSWER, &build_hello_answer()))
                    .await?;
            }
            return Ok(());
        };
        let (id, server) = super::peer::callback_identity(&payload)
            .ok_or_else(|| DownloadError::Ed2k("ambiguous inbound HELLO".into()))?;
        self.deliver_callback(
            stream,
            LowId {
                id,
                server,
                session,
            },
            cutoff,
        )
        .await
    }

    /// 建立到某个源的连接：HighID 直连（受 [`PEER_CONNECT_TIMEOUT`] 约束，
    /// 避免死源吃满 OS 默认 TCP 超时 ~21s 拖慢调度轮转）；LowID 经服务器
    /// callback 中转。
    ///
    /// # Errors
    ///
    /// 连接失败/超时 / callback 超时 → [`DownloadError`]。
    pub(super) async fn connect_source(
        &self,
        source: Source,
        route: &CancellationToken,
        cancel: &CancellationToken,
    ) -> Result<TcpStream, DownloadError> {
        tokio::select! {
            biased;
            () = route.cancelled() => Err(DownloadError::Ed2k("peer route changed".into())),
            result = self.connect_current(source, cancel) => result,
        }
    }

    async fn connect_current(
        &self,
        source: Source,
        cancel: &CancellationToken,
    ) -> Result<TcpStream, DownloadError> {
        match source {
            Source::HighId(peer) => {
                let proxy = self.proxy()?;
                match tokio::time::timeout(PEER_CONNECT_TIMEOUT, async {
                    match proxy {
                        Some(proxy) => {
                            proxy
                                .connect_ip(SocketAddr::new(peer.ip.into(), peer.port))
                                .await
                        }
                        None => TcpStream::connect((peer.ip, peer.port))
                            .await
                            .map_err(DownloadError::Io),
                    }
                })
                .await
                {
                    Ok(result) => result,
                    Err(_) => Err(DownloadError::Ed2k(format!("connect {peer} timed out"))),
                }
            }
            Source::LowId(low_id) => {
                if self.proxy()?.is_some() {
                    return Err(DownloadError::Ed2k(
                        "SOCKS5 does not forward eD2K callbacks".into(),
                    ));
                }
                self.request_callback(low_id, cancel).await
            }
        }
    }

    /// 确保持久服务器会话已建立（登录取得 client_id）。幂等。
    ///
    /// 用真实监听端口登录以争取 HighID。首个成功登录的服务器即固定为会话。
    ///
    /// # Errors
    ///
    /// 全部服务器登录失败 → [`DownloadError::Ed2k`]。
    async fn ensure_server_session(self: &Arc<Self>) -> Result<(), DownloadError> {
        let _connecting = self.server_connect.lock().await;
        let route = {
            let sessions = self.sessions();
            if sessions.current.is_some() {
                return Ok(());
            }
            sessions.route.clone()
        };
        let listen_port = self.ensure_listener().await?;
        let servers = self
            .config
            .lock()
            .map_err(|error| DownloadError::Ed2k(format!("server config lock poisoned: {error}")))?
            .servers
            .clone();
        if servers.is_empty() {
            return Err(DownloadError::Ed2k("no ed2k servers configured".into()));
        }

        let proxy = self.proxy()?;
        for server in &servers {
            let Some((host, port)) = parse_hostport(server) else {
                continue;
            };
            let login = tokio::select! {
                biased;
                () = route.cancelled() => return Err(DownloadError::Ed2k("server route changed".into())),
                result = tokio::time::timeout(SERVER_CONNECT_TIMEOUT, login_server(&host, port, listen_port, proxy.as_ref())) => result,
            };
            match login {
                Ok(Ok((stream, client_id))) => {
                    let endpoint = stream.peer_addr()?;
                    let (reader, writer) = stream.into_split();
                    let (session, stop) = {
                        let mut sessions = self.sessions();
                        if route.is_cancelled() || sessions.users == 0 || sessions.current.is_some()
                        {
                            return Err(DownloadError::Ed2k("obsolete eD2K login".into()));
                        }
                        sessions.install(server.clone(), endpoint, client_id, writer)?
                    };
                    log_info!(
                        "[ed2k-client] server session up: {} (client_id={:#x}, {})",
                        server,
                        client_id,
                        if client_id >= LOWID_THRESHOLD {
                            "HighID"
                        } else {
                            "LowID"
                        }
                    );
                    self.spawn_server_reader(reader, session, stop);
                    self.session_changed.notify_one();
                    return Ok(());
                }
                Ok(Err(e)) => log_info!("[ed2k-client] login {} failed: {}", server, e),
                Err(_) => log_info!("[ed2k-client] login {} timed out", server),
            }
        }
        Err(DownloadError::Ed2k("all ed2k server logins failed".into()))
    }

    /// 消费 IDCHANGE 与 CALLBACK_FAIL；断线时唤醒等待方和活跃任务重连器。
    fn spawn_server_reader(
        self: &Arc<Self>,
        mut reader: OwnedReadHalf,
        session: u64,
        stop: CancellationToken,
    ) {
        let this = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                let frame = tokio::select! {
                    biased;
                    () = stop.cancelled() => return,
                    frame = proto::read_frame(&mut reader, MAX_SERVER_FRAME) => frame,
                };
                let mut sessions = this.sessions();
                if !sessions
                    .current
                    .as_ref()
                    .is_some_and(|s| s.generation == session)
                {
                    return;
                }
                match frame {
                    Ok((proto::PROTO_EDONKEY, OP_CALLBACK_FAIL, _)) => {
                        let oldest = sessions.take_oldest();
                        drop(sessions);
                        if let Some(ticket) = oldest {
                            this.reject_callback(ticket);
                        }
                    }
                    Ok((protocol, opcode, payload)) => {
                        if let Ok(Ed2kMessage::IdChange { client_id }) =
                            proto::dispatch(protocol, opcode, &payload, false)
                            && let Some(retired) = sessions.update_id(client_id)
                        {
                            drop(sessions);
                            retired.close(&this);
                            this.session_changed.notify_one();
                            return;
                        }
                    }
                    Err(error) => {
                        tracing::debug!(%error, "eD2K server session closed");
                        let retired = sessions.retire();
                        drop(sessions);
                        retired.close(&this);
                        this.session_changed.notify_one();
                        return;
                    }
                }
            }
        });
    }

    /// 向多台服务器并发查询某文件的源，保留 HighID 与 LowID 两类，并报告各服务器的应答情况。
    /// 个别服务器失败只体现在 [`SourceQuery::servers`] 里；全部失败时 `sources` 为空。
    ///
    /// # Errors
    ///
    /// 没有配置服务器 / 查询被取消或查询任务 panic → [`DownloadError`]。
    pub async fn find_sources(
        self: &Arc<Self>,
        file_hash: &[u8; 16],
        total_bytes: u64,
        large_file: bool,
    ) -> Result<SourceQuery, DownloadError> {
        let _demand = self.lease(false);
        let route = self.route();
        // 保持持久会话（供 LowID callback 中转）+ 监听器就绪，best-effort。
        let listen_port = match self.ensure_listener().await {
            Ok(port) => port,
            Err(_) => {
                tracing::debug!("eD2K listener unavailable; querying without callbacks");
                0
            }
        };
        if self.ensure_server_session().await.is_err() {
            tracing::debug!("eD2K persistent session unavailable; using standalone queries");
        }

        let servers = self.query_targets();
        if servers.is_empty() {
            return Err(DownloadError::Ed2k("no ed2k servers configured".into()));
        }

        // 并发对多台服务器发 GETSOURCES 并聚合：不同服务器索引不同文件，
        // 单服务器常常没有目标文件（实测 45.82.80.155 无此文件而 77.42.68.79 有）。
        let mut join: JoinSet<ServerAnswer> = JoinSet::new();
        let proxy = self.proxy()?.map(Arc::new);
        for server in servers {
            let Some((host, port)) = parse_hostport(&server) else {
                continue;
            };
            let hash = *file_hash;
            let proxy = proxy.clone();
            let query_route = route.clone();
            join.spawn(async move {
                let result = tokio::select! {
                    biased;
                    () = query_route.cancelled() => Err(DownloadError::Ed2k("source query route changed".into())),
                    result = query_one_server(
                        &host, port, listen_port, &hash, total_bytes, large_file, proxy.as_deref(),
                    ) => result,
                };
                (server, result)
            });
        }

        let network = self.network();
        let my_id = network.client_id;
        let callback = self
            .sessions()
            .current
            .as_ref()
            .filter(|s| s.client_id >= LOWID_THRESHOLD && proxy.is_none())
            .map(|s| (s.generation, s.endpoint, s.addr.clone()));
        let mut seen: HashSet<Source> = HashSet::new();
        let mut query = SourceQuery::default();
        while let Some(res) = tokio::select! {
            biased;
            () = route.cancelled() => return Err(DownloadError::Ed2k("source query route changed".into())),
            result = join.join_next() => result,
        } {
            let (server, endpoint, raw) = match res {
                Ok((server, Ok((endpoint, sources)))) => (server, endpoint, sources),
                Ok((server, Err(error))) => {
                    tracing::debug!("eD2K standalone server source query failed");
                    query.servers.push(ServerQuery {
                        addr: server,
                        result: Err(error.to_string()),
                    });
                    continue;
                }
                Err(error) if error.is_cancelled() => {
                    tracing::debug!("ED2K source query cancelled during shutdown");
                    return Err(DownloadError::Cancelled);
                }
                Err(error) => {
                    return Err(DownloadError::Ed2k(format!(
                        "source query task panicked: {error}"
                    )));
                }
            };
            let session = callback
                .as_ref()
                .filter(|(_, addr, name)| *addr == endpoint && name == &server)
                .map(|(generation, _, _)| *generation);
            query.servers.push(ServerQuery {
                addr: server,
                result: Ok(u32::try_from(raw.len()).unwrap_or(u32::MAX)),
            });
            for (id, port) in raw {
                if id >= LOWID_THRESHOLD {
                    if port == 0 || id == my_id {
                        continue;
                    }
                    let src = Source::HighId(PeerAddr {
                        ip: id_to_ipv4(id),
                        port,
                    });
                    if seen.insert(src) {
                        query.sources.push(src);
                    }
                } else if let Some(session) = session
                    && self.sessions().available(endpoint, id)
                {
                    let src = Source::LowId(LowId {
                        id,
                        server: endpoint,
                        session,
                    });
                    if seen.insert(src) {
                        query.sources.push(src);
                    }
                }
            }
        }
        Ok(query)
    }
}

/// 构造 HELLOANSWER payload（user_hash + 本机 id/port/tag 计数=0）。
fn build_hello_answer() -> Vec<u8> {
    let mut p = Vec::with_capacity(26);
    p.extend_from_slice(&crate::ed2k::identity::user_hash());
    p.extend_from_slice(&0u32.to_le_bytes()); // client id
    p.extend_from_slice(&0u16.to_le_bytes()); // port
    p.extend_from_slice(&0u32.to_le_bytes()); // tag count
    p
}

/// 连接并登录一个服务器，返回 `(已登录流, 分配的 client_id)`。
async fn login_server(
    host: &str,
    port: u16,
    listen_port: u16,
    proxy: Option<&crate::ed2k::proxy::Socks5>,
) -> Result<(TcpStream, u32), DownloadError> {
    let advertised_port = if proxy.is_some() { 0 } else { listen_port };
    let mut stream = match proxy {
        Some(proxy) => proxy.connect(host, port).await?,
        None => TcpStream::connect((host, port))
            .await
            .map_err(DownloadError::Io)?,
    };
    let login = proto::frame(OP_LOGINREQUEST, &build_login_payload(advertised_port));
    stream.write_all(&login).await.map_err(DownloadError::Io)?;
    let client_id = read_until_id_change(&mut stream).await?;
    Ok((stream, client_id))
}

/// 连接+登录一台服务器并对 `file_hash` 发一次 GETSOURCES，返回原始
/// `(client_id, port)` 源列表。全程受超时约束；任何失败返回 `Err`
/// （调用方 `unwrap_or_default` 容错，不影响其它服务器）。
async fn query_one_server(
    host: &str,
    port: u16,
    listen_port: u16,
    file_hash: &[u8; 16],
    total_bytes: u64,
    large_file: bool,
    proxy: Option<&crate::ed2k::proxy::Socks5>,
) -> Result<(SocketAddr, Vec<(u32, u16)>), DownloadError> {
    let (mut stream, _client_id) = tokio::time::timeout(
        SERVER_CONNECT_TIMEOUT,
        login_server(host, port, listen_port, proxy),
    )
    .await
    .map_err(|_| DownloadError::Ed2k("login timed out".into()))??;
    let gs = proto::frame(
        OP_GETSOURCES,
        &build_getsources_payload(file_hash, total_bytes, large_file),
    );
    stream.write_all(&gs).await.map_err(DownloadError::Io)?;
    match tokio::time::timeout(
        QUERY_TIMEOUT,
        read_until_found_sources(&mut stream, file_hash),
    )
    .await
    {
        Ok(Ok(sources)) => Ok((stream.peer_addr()?, sources)),
        Ok(Err(e)) => Err(e),
        Err(_) => Err(DownloadError::Ed2k("getsources timed out".into())),
    }
}

/// 解析 `host:port`。
fn parse_hostport(s: &str) -> Option<(String, u16)> {
    let (host, port) = s.trim().rsplit_once(':')?;
    if host.is_empty() {
        return None;
    }
    let port: u16 = port.parse().ok()?;
    if port == 0 {
        return None;
    }
    Some((host.to_string(), port))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio_util::sync::CancellationToken;

    use super::{
        ClientConfig, Ed2kClient, IdCheckTarget, RECONNECT_INITIAL_DELAY, RECONNECT_MAX_DELAY,
        Source, next_reconnect_delay,
    };
    use crate::ed2k::proto::{
        self, MAX_SERVER_FRAME, OP_CALLBACK_FAIL, OP_CALLBACKREQUEST, OP_IDCHANGE, OP_LOGINREQUEST,
        OP_REJECT,
    };
    use crate::ed2k::server::PeerAddr;
    use crate::ed2k::status::IdKind;
    use crate::ed2k::testutil::MockServer;

    async fn read_opcode(stream: &mut TcpStream) -> u8 {
        let (_, opcode, _) = tokio::time::timeout(
            Duration::from_secs(2),
            proto::read_frame(stream, MAX_SERVER_FRAME),
        )
        .await
        .expect("read timeout")
        .expect("read frame");
        opcode
    }

    async fn wait_for_id(client: &Ed2kClient, expected: u32) {
        tokio::time::timeout(Duration::from_secs(2), async {
            while client.network().client_id != expected {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("client ID transition");
    }

    async fn install_session(client: &Arc<Ed2kClient>, id: u32) -> (TcpStream, super::LowId) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        install_session_at(client, id, &listener).await
    }

    async fn install_session_at(
        client: &Arc<Ed2kClient>,
        id: u32,
        listener: &TcpListener,
    ) -> (TcpStream, super::LowId) {
        let endpoint = listener.local_addr().expect("address");
        let connection = TcpStream::connect(endpoint).await.expect("connect");
        let (server, _) = listener.accept().await.expect("accept");
        let (reader, writer) = connection.into_split();
        let (session, stop) = client
            .sessions()
            .install(endpoint.to_string(), endpoint, id, writer)
            .expect("new session");
        client.spawn_server_reader(reader, session, stop);
        (
            server,
            super::LowId {
                session,
                server: endpoint,
                id: 7,
            },
        )
    }

    fn spawn_callback(
        client: &Arc<Ed2kClient>,
        source: super::LowId,
    ) -> tokio::task::JoinHandle<Result<TcpStream, crate::downloader::DownloadError>> {
        let client = Arc::clone(client);
        tokio::spawn(async move {
            client
                .request_callback(source, &CancellationToken::new())
                .await
        })
    }

    #[tokio::test]
    async fn callback_fail_wakes_oldest_request_without_client_id() {
        let client = Arc::new(Ed2kClient::new());
        let (mut server, source) = install_session(&client, 0x0100_0001).await;
        let first = spawn_callback(&client, source);
        assert_eq!(read_opcode(&mut server).await, OP_CALLBACKREQUEST);
        let cancel = CancellationToken::new();
        assert!(
            client.request_callback(source, &cancel).await.is_err(),
            "ambiguous duplicate"
        );
        let other = super::LowId { id: 8, ..source };
        let second = spawn_callback(&client, other);
        assert_eq!(read_opcode(&mut server).await, OP_CALLBACKREQUEST);
        server
            .write_all(&proto::frame(OP_CALLBACK_FAIL, &[]))
            .await
            .expect("failure");
        assert!(
            tokio::time::timeout(Duration::from_secs(1), first)
                .await
                .expect("immediate failure")
                .expect("join")
                .is_err()
        );
        assert!(!second.is_finished());
        second.abort();
        assert!(second.await.expect_err("cancelled").is_cancelled());
        assert!(
            client.request_callback(other, &cancel).await.is_err(),
            "old HELLO cannot be disambiguated"
        );
        let next = spawn_callback(&client, super::LowId { id: 9, ..source });
        assert_eq!(read_opcode(&mut server).await, OP_CALLBACKREQUEST);
        // Consume the cancelled slot synchronously so this assertion needs no sleeps.
        assert!(client.sessions().take_oldest().is_none());
        assert!(
            client.sessions().ingress().is_some(),
            "late rejection must not drain the successor"
        );
        server
            .write_all(&proto::frame(OP_CALLBACK_FAIL, &[]))
            .await
            .expect("next failure");
        assert!(
            tokio::time::timeout(Duration::from_secs(1), next)
                .await
                .expect("next wake")
                .expect("join")
                .is_err()
        );
        assert!(client.sessions().ingress().is_none());
    }

    async fn inbound(
        client: &Ed2kClient,
        source: super::LowId,
        cutoff: u64,
    ) -> Result<TcpStream, crate::downloader::DownloadError> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let mut remote = TcpStream::connect(listener.local_addr()?).await?;
        let (stream, _) = listener.accept().await?;
        let mut payload = vec![0; 27];
        payload[0] = 16;
        payload[17..21].copy_from_slice(&source.id.to_le_bytes());
        let std::net::IpAddr::V4(ip) = source.server.ip() else {
            panic!("expected IPv4")
        };
        payload.extend_from_slice(&ip.octets());
        payload.extend_from_slice(&source.server.port().to_le_bytes());
        remote
            .write_all(&proto::frame(proto::OP_HELLO, &payload))
            .await?;
        client
            .handle_inbound(stream, Some((source.session, cutoff)))
            .await?;
        Ok(remote)
    }

    #[tokio::test]
    async fn callback_requires_current_server_and_preexisting_request() {
        let client = Arc::new(Ed2kClient::new());
        let (mut server, source) = install_session(&client, 0x0100_0001).await;
        let callback = spawn_callback(&client, source);
        assert_eq!(read_opcode(&mut server).await, OP_CALLBACKREQUEST);
        let (_, cutoff) = client.sessions().ingress().expect("registered");
        let mut foreign = source;
        foreign.server.set_port(source.server.port() ^ 1);
        assert!(inbound(&client, foreign, cutoff).await.is_err());
        assert!(inbound(&client, source, cutoff - 1).await.is_err());
        assert!(
            inbound(
                &client,
                super::LowId {
                    session: source.session + 1,
                    ..source
                },
                cutoff
            )
            .await
            .is_err()
        );
        let mut remote = inbound(&client, source, cutoff)
            .await
            .expect("matching HELLO");
        assert_eq!(read_opcode(&mut remote).await, proto::OP_HELLOANSWER);
        let stream = callback.await.expect("join").expect("delivered");
        assert_eq!(
            stream.peer_addr().expect("peer"),
            remote.local_addr().expect("local")
        );
        assert!(client.sessions().ingress().is_none());
    }

    #[tokio::test]
    async fn stopping_one_task_rejects_late_hello_before_its_waiter_is_dropped() {
        let client = Arc::new(Ed2kClient::new());
        let (mut server, source) = install_session(&client, 0x0100_0001).await;
        let first = client.begin_task();
        let sibling = client.begin_task();
        let stop = CancellationToken::new();
        let route = client.route();
        let mut request = Box::pin(client.connect_source(Source::LowId(source), &route, &stop));
        tokio::select! {
            result = &mut request => panic!("unexpected callback: {result:?}"),
            opcode = read_opcode(&mut server) => assert_eq!(opcode, OP_CALLBACKREQUEST),
        }
        let other = super::LowId { id: 8, ..source };
        let callback = spawn_callback(&client, other);
        assert_eq!(read_opcode(&mut server).await, OP_CALLBACKREQUEST);
        let (_, cutoff) = client.sessions().ingress().expect("two waiters");

        // The task has stopped but its worker has not yet polled cancellation.
        stop.cancel();
        assert!(inbound(&client, source, cutoff).await.is_err());
        assert!(matches!(
            request.await,
            Err(crate::downloader::DownloadError::Cancelled)
        ));
        drop(first);
        assert!(!route.is_cancelled());
        server
            .write_all(&proto::frame(OP_CALLBACK_FAIL, &[]))
            .await
            .expect("late rejection");
        let remote = inbound(&client, other, cutoff)
            .await
            .expect("sibling HELLO");
        let stream = callback.await.expect("join").expect("sibling stream");
        assert_eq!(stream.peer_addr().unwrap(), remote.local_addr().unwrap());
        assert_eq!(client.network().client_id, 0x0100_0001);
        // Observe the server reader passing the delayed rejection before shutdown.
        let updated = 0x0100_0002u32;
        server
            .write_all(&proto::frame(OP_IDCHANGE, &updated.to_le_bytes()))
            .await
            .expect("ID change");
        wait_for_id(&client, updated).await;
        drop(sibling);
        expect_closed(&mut server).await;
    }

    #[tokio::test]
    async fn cancellation_before_handoff_closes_an_already_answered_callback() {
        let client = Arc::new(Ed2kClient::new());
        let (mut server, source) = install_session(&client, 0x0100_0001).await;
        let stop = CancellationToken::new();
        let mut request = Box::pin(client.request_callback(source, &stop));
        tokio::select! {
            result = &mut request => panic!("unexpected callback: {result:?}"),
            opcode = read_opcode(&mut server) => assert_eq!(opcode, OP_CALLBACKREQUEST),
        }
        let (_, cutoff) = client.sessions().ingress().expect("pending");
        let mut peer = inbound(&client, source, cutoff).await.expect("HELLO");
        assert_eq!(read_opcode(&mut peer).await, proto::OP_HELLOANSWER);
        stop.cancel();
        assert!(matches!(
            request.await,
            Err(crate::downloader::DownloadError::Cancelled)
        ));
        expect_closed(&mut peer).await;
        assert_eq!(client.network().client_id, 0x0100_0001);
    }

    #[tokio::test]
    async fn cancelled_before_writing_leaves_low_id_for_sibling() {
        let client = Arc::new(Ed2kClient::new());
        let (mut server, source) = install_session(&client, 0x0100_0001).await;
        let writer = Arc::clone(&client.sessions().current.as_ref().expect("session").writer);
        let locked = writer.lock().await;
        let stop = CancellationToken::new();
        let mut request = Box::pin(client.request_callback(source, &stop));
        tokio::select! {
            biased;
            result = &mut request => panic!("unexpected callback: {result:?}"),
            () = std::future::ready(()) => {}
        }
        stop.cancel();
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), request)
                .await
                .expect("cancel while queued"),
            Err(crate::downloader::DownloadError::Cancelled)
        ));
        drop(locked);
        let callback = spawn_callback(&client, source);
        assert_eq!(read_opcode(&mut server).await, OP_CALLBACKREQUEST);
        server
            .write_all(&proto::frame(OP_CALLBACK_FAIL, &[]))
            .await
            .expect("sibling rejection");
        let rejection = tokio::time::timeout(Duration::from_secs(1), callback)
            .await
            .expect("no phantom slot")
            .expect("join");
        assert!(matches!(
            rejection,
            Err(crate::downloader::DownloadError::Ed2k(_))
        ));
    }

    #[tokio::test]
    async fn same_endpoint_reconnect_rejects_spent_id_and_late_hello() {
        let client = Arc::new(Ed2kClient::new());
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let (mut old, original) = install_session_at(&client, 0x0100_0001, &listener).await;
        let cancel = CancellationToken::new();
        let mut previous = Box::pin(client.request_callback(original, &cancel));
        tokio::select! {
            result = &mut previous => panic!("unexpected callback: {result:?}"),
            opcode = read_opcode(&mut old) => assert_eq!(opcode, OP_CALLBACKREQUEST),
        }
        let (_, old_cutoff) = client.sessions().ingress().expect("old callback");
        drop(old);
        wait_for_id(&client, 0).await;

        let (mut new, reused) = install_session_at(&client, 0x0100_0002, &listener).await;
        assert!(client.request_callback(reused, &cancel).await.is_err());
        let next = super::LowId { id: 8, ..reused };
        let callback = spawn_callback(&client, next);
        assert_eq!(read_opcode(&mut new).await, OP_CALLBACKREQUEST);
        let (_, cutoff) = client.sessions().ingress().expect("new callback");
        // Poll/drop the previous waiter only after its successor is registered.
        assert!(
            tokio::time::timeout(Duration::from_secs(1), previous)
                .await
                .expect("old sender closed")
                .is_err()
        );
        assert!(inbound(&client, original, old_cutoff).await.is_err());
        assert!(inbound(&client, reused, cutoff).await.is_err());
        assert!(inbound(&client, next, old_cutoff).await.is_err());
        let remote = inbound(&client, next, cutoff).await.expect("fresh HELLO");
        let stream = callback.await.expect("join").expect("new peer");
        assert_eq!(stream.peer_addr().unwrap(), remote.local_addr().unwrap());
    }

    #[tokio::test]
    async fn route_change_revokes_old_callback_and_preserves_successor() {
        let client = Arc::new(Ed2kClient::new());
        let (mut old, source) = install_session(&client, 0x0100_0001).await;
        let callback = spawn_callback(&client, source);
        assert_eq!(read_opcode(&mut old).await, OP_CALLBACKREQUEST);
        let previous = client.route();
        client.configure(ClientConfig {
            proxy_protocol_ed2k: "socks5://127.0.0.1:1080".into(),
            ..ClientConfig::default()
        });
        assert!(previous.is_cancelled());
        assert!(callback.await.expect("join").is_err());
        assert_eq!(client.network().id, IdKind::None);
        client.configure(ClientConfig::default());
        let (mut new, successor) = install_session(&client, 0x0100_0002).await;
        drop(old);
        let cancel = CancellationToken::new();
        assert!(client.request_callback(source, &cancel).await.is_err());
        let next = spawn_callback(&client, successor);
        assert_eq!(read_opcode(&mut new).await, OP_CALLBACKREQUEST);
        let (_, cutoff) = client.sessions().ingress().expect("pending on new server");
        assert!(
            inbound(
                &client,
                super::LowId {
                    session: successor.session,
                    ..source
                },
                cutoff
            )
            .await
            .is_err()
        );
        let _remote = inbound(&client, successor, cutoff)
            .await
            .expect("new server callback");
        assert!(next.await.expect("join").is_ok());
        assert_eq!(client.network().client_id, 0x0100_0002);
    }

    #[tokio::test]
    async fn disconnected_session_reconnects_only_while_task_is_active() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let client = Arc::new(Ed2kClient::new());
        client.listen_port.store(4662, Ordering::Relaxed);
        client.configure(ClientConfig {
            servers: vec![listener.local_addr().expect("address").to_string()],
            ..ClientConfig::default()
        });
        let active = client.begin_task();
        let (mut first, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
            .await
            .expect("first login")
            .expect("accept");
        assert_eq!(read_opcode(&mut first).await, OP_LOGINREQUEST);
        let id = 0x0100_0001u32;
        first
            .write_all(&proto::frame(OP_IDCHANGE, &id.to_le_bytes()))
            .await
            .expect("ID frame");
        wait_for_id(&client, id).await;
        drop(first);

        let (mut second, _) = tokio::time::timeout(Duration::from_secs(3), listener.accept())
            .await
            .expect("automatic reconnect")
            .expect("accept");
        assert_eq!(read_opcode(&mut second).await, OP_LOGINREQUEST);
        second
            .write_all(&proto::frame(OP_IDCHANGE, &id.to_le_bytes()))
            .await
            .expect("ID frame");
        wait_for_id(&client, id).await;
        let other = client.begin_task();
        drop(active);
        assert_eq!(
            client.network().client_id,
            id,
            "one download cannot disconnect a sibling"
        );
        drop(other);
        expect_closed(&mut second).await;
        wait_for_id(&client, 0).await;
        assert!(
            tokio::time::timeout(
                RECONNECT_INITIAL_DELAY + Duration::from_millis(300),
                listener.accept()
            )
            .await
            .is_err(),
            "idle client must not reconnect"
        );
    }

    #[tokio::test]
    async fn route_change_cancels_inflight_login_before_installation() {
        let old = TcpListener::bind("127.0.0.1:0").await.expect("old");
        let new = TcpListener::bind("127.0.0.1:0").await.expect("new");
        let client = Arc::new(Ed2kClient::new());
        client.listen_port.store(4662, Ordering::Relaxed);
        let config = |listener: &TcpListener| ClientConfig {
            servers: vec![listener.local_addr().expect("address").to_string()],
            ..ClientConfig::default()
        };
        client.configure(config(&old));
        let active = client.begin_task();
        let (mut pending, _) = tokio::time::timeout(Duration::from_secs(2), old.accept())
            .await
            .expect("first login")
            .expect("accept");
        assert_eq!(read_opcode(&mut pending).await, OP_LOGINREQUEST);
        client.configure(config(&new));
        let mut connected = answer_login(&new, 0x0100_0002).await;
        wait_for_id(&client, 0x0100_0002).await;
        expect_closed(&mut pending).await;
        assert_eq!(
            client.network().server,
            new.local_addr().expect("address").to_string()
        );
        drop(active);
        expect_closed(&mut connected).await;
    }

    #[tokio::test]
    async fn failed_login_waits_before_background_retry() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let client = Arc::new(Ed2kClient::new());
        client.listen_port.store(4662, Ordering::Relaxed);
        client.configure(ClientConfig {
            servers: vec![listener.local_addr().expect("address").to_string()],
            ..ClientConfig::default()
        });
        let active = client.begin_task();
        let (mut first, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
            .await
            .expect("first login")
            .expect("accept");
        assert_eq!(read_opcode(&mut first).await, OP_LOGINREQUEST);
        first
            .write_all(&proto::frame(OP_REJECT, &[]))
            .await
            .expect("reject");
        drop(first);
        assert!(
            tokio::time::timeout(RECONNECT_INITIAL_DELAY / 2, listener.accept())
                .await
                .is_err(),
            "login failure must back off"
        );
        let (mut second, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
            .await
            .expect("retry login")
            .expect("accept");
        assert_eq!(read_opcode(&mut second).await, OP_LOGINREQUEST);
        drop(active);
        drop(second);
    }

    /// 接受一次登录并分配 `id`，返回这条连接。
    async fn answer_login(listener: &TcpListener, id: u32) -> TcpStream {
        let (mut stream, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
            .await
            .expect("login")
            .expect("accept");
        assert_eq!(read_opcode(&mut stream).await, OP_LOGINREQUEST);
        stream
            .write_all(&proto::frame(OP_IDCHANGE, &id.to_le_bytes()))
            .await
            .expect("ID frame");
        stream
    }

    async fn expect_closed(stream: &mut TcpStream) {
        let mut byte = [0u8; 1];
        let read = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut byte))
            .await
            .expect("connection must close");
        assert!(matches!(read, Ok(0)), "expected EOF, got {read:?}");
    }

    #[tokio::test]
    async fn id_check_reports_the_assigned_id_and_keeps_no_session_when_idle() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let server = listener.local_addr().expect("address").to_string();
        let client = Arc::new(Ed2kClient::new());
        client.listen_port.store(4662, Ordering::Relaxed);
        client.configure(ClientConfig {
            servers: vec![server.clone()],
            ..ClientConfig::default()
        });

        let check = tokio::spawn({
            let client = Arc::clone(&client);
            async move { client.check_id(IdCheckTarget::Auto).await }
        });
        let mut login = answer_login(&listener, 0x0100_0001).await;
        let network = check.await.expect("join").expect("id check");
        assert_eq!(network.id, IdKind::High);
        assert_eq!(network.client_id, 0x0100_0001);
        assert_eq!(network.server, server);
        assert_eq!(network.listen_port, 4662);
        // 没有活跃任务：检测用的连接已断开，客户端自身仍是未登录。
        expect_closed(&mut login).await;
        assert!(client.sessions().current.is_none());
        assert_eq!(client.network().id, IdKind::None);

        let check = tokio::spawn({
            let client = Arc::clone(&client);
            let target = IdCheckTarget::Server(server.clone());
            async move { client.check_id(target).await }
        });
        let _login = answer_login(&listener, 77).await;
        let network = check.await.expect("join").expect("id check");
        assert_eq!((network.id, network.client_id), (IdKind::Low, 77));
    }

    #[tokio::test]
    async fn id_check_fails_when_no_server_accepts_the_login() {
        let client = Arc::new(Ed2kClient::new());
        client.listen_port.store(4662, Ordering::Relaxed);
        assert!(
            client.check_id(IdCheckTarget::List).await.is_err(),
            "no servers configured"
        );
        assert!(
            client
                .check_id(IdCheckTarget::Server("not-an-address".to_owned()))
                .await
                .is_err()
        );
        // 只看当前会话：没有会话不是错误，也不发起任何连接。
        let idle = client
            .check_id(IdCheckTarget::Session)
            .await
            .expect("session report");
        assert_eq!(idle.id, IdKind::None);

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        client.configure(ClientConfig {
            servers: vec![listener.local_addr().expect("address").to_string()],
            ..ClientConfig::default()
        });
        let check = tokio::spawn({
            let client = Arc::clone(&client);
            async move { client.check_id(IdCheckTarget::List).await }
        });
        let (mut login, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
            .await
            .expect("login")
            .expect("accept");
        assert_eq!(read_opcode(&mut login).await, OP_LOGINREQUEST);
        login
            .write_all(&proto::frame(OP_REJECT, &[]))
            .await
            .expect("reject");
        assert!(check.await.expect("join").is_err());
    }

    #[tokio::test]
    async fn port_mapping_upgrade_drops_only_a_low_id_session() {
        let client = Arc::new(Ed2kClient::new());
        let (mut server, _) = install_session(&client, 0x0100_0001).await;
        client.relogin_for_high_id(0);
        assert!(
            client.sessions().current.is_some(),
            "a HighID session is kept"
        );
        client.sessions().current.as_mut().expect("live").client_id = 77;
        client.relogin_for_high_id(1);
        assert_eq!(
            client.network().client_id,
            77,
            "old mapping cannot retire another generation"
        );
        client.relogin_for_high_id(0);
        assert!(client.sessions().current.is_none());
        assert_eq!(client.network().id, IdKind::None);
        expect_closed(&mut server).await;
    }

    #[tokio::test]
    async fn find_sources_reports_every_server_outcome() {
        let peer = PeerAddr {
            ip: std::net::Ipv4Addr::new(10, 1, 2, 3),
            port: 4662,
        };
        let good = MockServer::spawn(vec![peer]).await.expect("mock server");
        // 端口 1 无人监听：登录立即失败。
        let dead = "127.0.0.1:1".to_owned();
        let client = Arc::new(Ed2kClient::new());
        client.listen_port.store(4662, Ordering::Relaxed);
        client.configure(ClientConfig {
            servers: vec![good.server_string(), dead.clone()],
            ..ClientConfig::default()
        });

        let query = client
            .find_sources(&[7u8; 16], 1_000_000, false)
            .await
            .expect("one server answering is enough");
        assert_eq!(query.sources, [Source::HighId(peer)]);
        let result_of = |addr: &str| {
            query
                .servers
                .iter()
                .find(|server| server.addr == addr)
                .map(|server| server.result.clone())
                .expect("server row")
        };
        assert_eq!(result_of(&good.server_string()), Ok(1));
        assert!(result_of(&dead).is_err());
    }

    #[test]
    fn reconnect_backoff_is_exponential_and_capped() {
        let mut delay = RECONNECT_INITIAL_DELAY;
        for expected in [2, 4, 8, 16, 30, 30] {
            delay = next_reconnect_delay(delay);
            assert_eq!(delay, Duration::from_secs(expected));
        }
        assert_eq!(next_reconnect_delay(Duration::MAX), RECONNECT_MAX_DELAY);
    }
}
