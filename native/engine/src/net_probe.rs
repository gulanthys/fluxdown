//! 按真实下载出口测量来源吞吐（`daemon.net.measureRoutes`，AI 助手 `fd_measure_routes`）。
//!
//! 每条路线用与真实下载相同的 HTTP client、请求头 / Cookie / 站点凭据与出口选择，多连接 Range
//! 拉取同一来源，数据读进内存即丢弃：不建任务、不写下载目录与数据库、不改设置。路线依次执行，
//! 互不争抢带宽；同一时刻只允许一次测量。计时拆分（DNS / 建连 / TLS）用独立的一次手工握手
//! 得出：reqwest 不暴露连接阶段耗时；经代理时计时对象是代理服务器。

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use futures_util::future::join_all;
use reqwest::header::{CONTENT_LENGTH, CONTENT_RANGE};
use reqwest::{Client, Method, StatusCode, Url};
use tokio_util::sync::CancellationToken;

use crate::download_manager::DownloadManager;
use crate::downloader::RequestSpec;
use crate::proxy_config::{ProxyConfig, ProxyMode, ProxyType};

/// 单次测量的路线数上限。
pub const MAX_ROUTES: usize = 4;
/// 并行连接数上限。
pub const MAX_CONNECTIONS: u32 = 32;
/// 未指定且任务为「自动线程数」时的连接数。
const DEFAULT_CONNECTIONS: u32 = 8;
/// 每条附加连接至少分到的来源跨度：来源太小时少开连接。
const MIN_SLICE_BYTES: u64 = 256 * 1024;
const DNS_TIMEOUT: Duration = Duration::from_secs(5);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const TLS_TIMEOUT: Duration = Duration::from_secs(10);
const HEADER_TIMEOUT: Duration = Duration::from_secs(20);
/// 单条路线在传输时长之外留给建连、握手与收尾的余量。
const ROUTE_OVERHEAD: Duration = Duration::from_secs(40);
const SAMPLE_INTERVAL: Duration = Duration::from_millis(200);
/// 峰值滑动窗口 = 5 × 200 ms。
const PEAK_WINDOW_SAMPLES: usize = 5;

static MEASURING: AtomicBool = AtomicBool::new(false);

#[cfg(test)]
pub(crate) static MEASUREMENT_TEST: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// [`DownloadManager::probe_egress`] 的结果：任务起跑时会用的出口。
pub(crate) struct ProbeEgress {
    pub(crate) client: Client,
    pub(crate) proxy: ProxyConfig,
    pub(crate) route_label: String,
    pub(crate) router: Option<Arc<crate::rule_route::EgressRouter>>,
}

/// 一次测量请求。`task_id` 与 `url` 恰好给一个。
#[derive(Debug, Clone, Default)]
pub struct MeasureRequest {
    pub task_id: Option<String>,
    pub url: Option<String>,
    /// `current` / `direct` / `system` / `manual` 或不含凭据的代理 URL；空 = `current` + `direct`。
    pub routes: Vec<String>,
    pub connections: Option<u32>,
    pub max_bytes: u64,
    pub max_duration: Duration,
}

/// 被测来源与计划。
#[derive(Debug, Clone, Default, PartialEq)]
pub struct MeasureReport {
    pub scheme: String,
    pub host: String,
    pub task_id: Option<String>,
    pub connections: u32,
    pub max_bytes: u64,
    pub max_seconds: u32,
    pub routes: Vec<RouteReport>,
}

/// 一条路线的结果（字段语义见 `fluxdown_protocol::NetRouteMeasureDto`）。
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RouteReport {
    pub route: String,
    pub egress: String,
    pub route_label: String,
    pub ok: bool,
    pub error: Option<String>,
    pub http_status: Option<u16>,
    pub timing_target: String,
    pub dns_ms: Option<u64>,
    pub connect_ms: Option<u64>,
    pub tls_ms: Option<u64>,
    pub first_byte_ms: Option<u64>,
    pub range_supported: Option<bool>,
    pub total_bytes: Option<u64>,
    pub bytes: u64,
    pub seconds: f64,
    pub avg_bytes_per_sec: u64,
    pub peak_bytes_per_sec: u64,
    pub connections_used: u32,
    pub per_connection_bytes_per_sec: Vec<u64>,
    pub stopped_by: String,
}

#[derive(Debug, thiserror::Error)]
pub enum MeasureError {
    #[error("task not found")]
    NotFound,
    #[error("{0}")]
    InvalidArgument(String),
    #[error("another network measurement is already running")]
    Busy,
    #[error("{0}")]
    Failed(String),
}

/// 测量期间占用全局「测量中」标记，结束（含取消）时释放。
struct MeasuringGuard;

impl MeasuringGuard {
    fn acquire() -> Result<Self, MeasureError> {
        MEASURING
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .map(|_| Self)
            .map_err(|_| MeasureError::Busy)
    }
}

impl Drop for MeasuringGuard {
    fn drop(&mut self) {
        MEASURING.store(false, Ordering::Release);
    }
}

/// 解析后的路线。
#[derive(Debug, Clone, PartialEq)]
enum RouteSpec {
    Current,
    Direct,
    System,
    Manual,
    /// 显式代理与其展示形态（`scheme://host:port`）。
    Proxy(String),
}

impl RouteSpec {
    fn parse(raw: &str) -> Result<Self, MeasureError> {
        let trimmed = raw.trim();
        match trimmed.to_ascii_lowercase().as_str() {
            "current" => return Ok(Self::Current),
            "direct" => return Ok(Self::Direct),
            "system" => return Ok(Self::System),
            "manual" => return Ok(Self::Manual),
            _ => {}
        }
        let url = Url::parse(trimmed)
            .map_err(|_| MeasureError::InvalidArgument(format!("unknown route `{trimmed}`")))?;
        let scheme = url.scheme().to_ascii_lowercase();
        if !matches!(scheme.as_str(), "http" | "https" | "socks5" | "socks5h") {
            return Err(MeasureError::InvalidArgument(format!(
                "unsupported proxy scheme `{scheme}` (http, https, socks5, socks5h)"
            )));
        }
        if !url.username().is_empty() || url.password().is_some() {
            return Err(MeasureError::InvalidArgument(
                "proxy URL must not contain credentials".to_owned(),
            ));
        }
        let host = url
            .host_str()
            .filter(|host| !host.is_empty())
            .ok_or_else(|| MeasureError::InvalidArgument("proxy URL has no host".to_owned()))?;
        let port = url.port_or_known_default().unwrap_or(1080);
        Ok(Self::Proxy(format!("{scheme}://{host}:{port}")))
    }

    fn name(&self) -> String {
        match self {
            Self::Current => "current".to_owned(),
            Self::Direct => "direct".to_owned(),
            Self::System => "system".to_owned(),
            Self::Manual => "manual".to_owned(),
            Self::Proxy(display) => display.clone(),
        }
    }
}

/// 被测来源：URL 与请求上下文（Cookie / Referer / 请求头只在本机使用）。
struct Source {
    url: Url,
    task_id: Option<String>,
    spec: RequestSpec,
    /// Reuse the worker's UA only for a source with the same origin; keep stored credentials.
    active_ua: Option<Arc<RequestSpec>>,
    proxy_url: String,
    task_user_agent: String,
    queue_id: String,
    ignore_tls_errors: bool,
    connections: u32,
}

/// 一条路线的执行计划。
enum Plan {
    /// 出口已确定（`current`）。
    Egress {
        route: String,
        egress: ProbeEgress,
    },
    /// 固定出口配置，client 在执行时取。
    Config {
        route: String,
        proxy: ProxyConfig,
        label: String,
    },
    /// 系统代理在执行时探测（可能起子进程，放阻塞线程池）。
    System,
    Failed {
        route: String,
        error: String,
    },
}

impl DownloadManager {
    /// 准备一次测量：校验参数、读取任务请求上下文并确定各路线出口（不发网络请求），返回
    /// 不借用 manager 的测量 future，供宿主在 actor 之外执行。另一测量进行中时返回
    /// [`MeasureError::Busy`]。
    pub async fn measure_routes_future(
        &self,
        request: MeasureRequest,
    ) -> Result<impl Future<Output = MeasureReport> + Send + use<>, MeasureError> {
        let mut source = self.measure_source(&request).await?;
        let active_client_ua = if let Some((spec, ua)) = source
            .task_id
            .as_deref()
            .and_then(|id| self.probe_active_identity(id))
            .and_then(|identity| identity.current_for(&source.url))
        {
            // A worker may have applied a method/body patch after creation. Reusing its
            // UA must not turn that transaction back into a plain range GET.
            if !spec.is_get_like() || spec.body.is_some() {
                return Err(non_replayable());
            }
            source.active_ua = Some(spec);
            Some(ua)
        } else {
            source.spec.explicit_user_agent = !source.task_user_agent.trim().is_empty();
            if !source.spec.explicit_user_agent {
                source.spec.site_user_agent_rules =
                    self.probe_site_user_agent_rules(source.task_id.as_deref());
            }
            None
        };
        let specs = if request.routes.is_empty() {
            vec![RouteSpec::Current, RouteSpec::Direct]
        } else {
            request
                .routes
                .iter()
                .map(|raw| RouteSpec::parse(raw))
                .collect::<Result<Vec<_>, _>>()?
        };
        if specs.len() > MAX_ROUTES {
            return Err(MeasureError::InvalidArgument(format!(
                "at most {MAX_ROUTES} routes per measurement"
            )));
        }
        let user_agent = active_client_ua.map_or_else(
            || self.probe_user_agent(&source.task_user_agent, &source.queue_id),
            str::to_owned,
        );
        let plans = specs
            .into_iter()
            .map(|spec| self.plan_route(spec, &source, active_client_ua))
            .collect::<Vec<_>>();
        let guard = MeasuringGuard::acquire()?;
        let limits = Limits {
            max_bytes: request.max_bytes.max(1),
            max_duration: request.max_duration,
        };
        Ok(async move {
            let _guard = guard;
            run(source, plans, user_agent, limits).await
        })
    }

    async fn measure_source(&self, request: &MeasureRequest) -> Result<Source, MeasureError> {
        let task_id = request
            .task_id
            .as_deref()
            .map(str::trim)
            .filter(|id| !id.is_empty());
        let url = request
            .url
            .as_deref()
            .map(str::trim)
            .filter(|url| !url.is_empty());
        let requested_connections = request
            .connections
            .map(|connections| connections.clamp(1, MAX_CONNECTIONS));
        match (task_id, url) {
            (Some(task_id), None) => {
                let db = self.database();
                let (task, restricted) = db
                    .load_task_for_probe(task_id)
                    .await
                    .map_err(|error| MeasureError::Failed(format!("{error:#}")))?
                    .ok_or(MeasureError::NotFound)?;
                let url = parse_source_url(&task.url)?;
                // Captured bodies are memory-only. The method survives completion and
                // file clearance; a browser-only original cannot be fetched by its alias.
                if restricted
                    || !task.request_method.is_empty()
                    || self.browser_owns_source(&task)
                    || task.html_only
                    || matches!(
                        task.error_message.as_str(),
                        crate::downloader::POST_ONLY_RESUME_MESSAGE
                            | crate::downloader::POST_ONLY_ENDPOINT_MESSAGE
                            | crate::downloader::BROWSER_ONLY_RESUME_MESSAGE
                    )
                    || crate::route_health::exit_pinned_active(
                        &url[url::Position::BeforeHost..url::Position::AfterPort],
                    )
                {
                    return Err(non_replayable());
                }
                let (cookies, referrer, headers) = crate::task_edit::request_context(db, &task)
                    .await
                    .map_err(|error| MeasureError::Failed(format!("{error:#}")))?;
                let delivery = db
                    .load_offline_delivery(task_id)
                    .await
                    .map_err(|error| MeasureError::Failed(format!("{error:#}")))?;
                let persisted_ua = headers
                    .iter()
                    .find(|(name, _)| name.eq_ignore_ascii_case("user-agent"))
                    .map(|(_, value)| value.clone())
                    .unwrap_or_else(|| task.properties.user_agent.clone());
                let task_connections = u32::try_from(task.segments)
                    .ok()
                    .filter(|segments| *segments > 0)
                    .unwrap_or(DEFAULT_CONNECTIONS);
                Ok(Source {
                    url,
                    task_id: Some(task.task_id.clone()),
                    spec: RequestSpec {
                        cookies,
                        referrer,
                        extra_headers: headers,
                        offline_delivery: (!delivery.is_empty()).then(|| Arc::from(delivery)),
                        ..RequestSpec::default()
                    },
                    active_ua: None,
                    proxy_url: task.proxy_url.clone(),
                    task_user_agent: persisted_ua,
                    queue_id: task.queue_id.clone(),
                    ignore_tls_errors: task.ignore_tls_errors,
                    connections: requested_connections
                        .unwrap_or(task_connections)
                        .clamp(1, MAX_CONNECTIONS),
                })
            }
            (None, Some(url)) => Ok(Source {
                url: parse_source_url(url)?,
                task_id: None,
                spec: RequestSpec::default(),
                active_ua: None,
                proxy_url: String::new(),
                task_user_agent: String::new(),
                queue_id: String::new(),
                ignore_tls_errors: false,
                connections: requested_connections.unwrap_or(DEFAULT_CONNECTIONS),
            }),
            _ => Err(MeasureError::InvalidArgument(
                "give exactly one of taskId / url".to_owned(),
            )),
        }
    }

    fn plan_route(&self, spec: RouteSpec, source: &Source, active_client_ua: Option<&str>) -> Plan {
        let route = spec.name();
        match spec {
            RouteSpec::Current => match self.probe_egress(
                source.url.as_str(),
                &source.proxy_url,
                active_client_ua.unwrap_or(&source.task_user_agent),
                &source.queue_id,
                source.ignore_tls_errors,
            ) {
                Ok(egress) => Plan::Egress { route, egress },
                Err(error) => Plan::Failed {
                    route,
                    error: format!("{error:#}"),
                },
            },
            RouteSpec::Direct => Plan::Config {
                route,
                proxy: ProxyConfig::default(),
                label: String::new(),
            },
            RouteSpec::System => Plan::System,
            RouteSpec::Manual => {
                let proxy = self.manual_proxy_config();
                if proxy.host.is_empty() || proxy.port == 0 {
                    Plan::Failed {
                        route,
                        error: "no manual proxy server is configured".to_owned(),
                    }
                } else {
                    Plan::Config {
                        route,
                        proxy,
                        label: String::new(),
                    }
                }
            }
            RouteSpec::Proxy(display) => Plan::Config {
                proxy: ProxyConfig::from_proxy_url(&display),
                route: display,
                label: String::new(),
            },
        }
    }
}

fn non_replayable() -> MeasureError {
    MeasureError::InvalidArgument("task source does not allow additional probe requests".to_owned())
}

fn parse_source_url(raw: &str) -> Result<Url, MeasureError> {
    let url = Url::parse(raw.trim())
        .map_err(|_| MeasureError::InvalidArgument("source is not a valid URL".to_owned()))?;
    if !matches!(url.scheme(), "http" | "https" | "ftp") {
        return Err(MeasureError::InvalidArgument(format!(
            "only http(s) and ftp sources can be measured (got `{}`)",
            url.scheme()
        )));
    }
    if url.host_str().is_none_or(str::is_empty) {
        return Err(MeasureError::InvalidArgument(
            "source URL has no host".to_owned(),
        ));
    }
    Ok(url)
}

#[derive(Clone, Copy)]
struct Limits {
    max_bytes: u64,
    max_duration: Duration,
}

async fn run(
    source: Source,
    plans: Vec<Plan>,
    user_agent: String,
    limits: Limits,
) -> MeasureReport {
    let mut report = MeasureReport {
        scheme: source.url.scheme().to_owned(),
        host: source.url.host_str().unwrap_or_default().to_owned(),
        task_id: source.task_id.clone(),
        connections: source.connections,
        max_bytes: limits.max_bytes,
        max_seconds: u32::try_from(limits.max_duration.as_secs()).unwrap_or(u32::MAX),
        routes: Vec::with_capacity(plans.len()),
    };
    for plan in plans {
        let route = match plan {
            Plan::Failed { route, error } => RouteReport {
                route,
                error: Some(error),
                stopped_by: "error".to_owned(),
                ..RouteReport::default()
            },
            Plan::Egress { route, egress } => {
                let spec = RequestSpec {
                    egress: egress.router.clone(),
                    ..source.spec.clone()
                };
                let prepared = Prepared {
                    route,
                    client: egress.client,
                    proxy: egress.proxy,
                    label: egress.route_label,
                    spec,
                };
                measure_bounded(&source, prepared, limits).await
            }
            Plan::Config {
                route,
                proxy,
                label,
            } => match prepare_config(&source, route, proxy, label, &user_agent) {
                Ok(prepared) => measure_bounded(&source, prepared, limits).await,
                Err(report) => *report,
            },
            Plan::System => {
                let detected = tokio::task::spawn_blocking(|| {
                    ProxyConfig {
                        mode: ProxyMode::System,
                        ..ProxyConfig::default()
                    }
                    .resolve()
                })
                .await;
                match detected {
                    Ok(proxy) => match prepare_config(
                        &source,
                        "system".to_owned(),
                        proxy,
                        "system".to_owned(),
                        &user_agent,
                    ) {
                        Ok(prepared) => measure_bounded(&source, prepared, limits).await,
                        Err(report) => *report,
                    },
                    Err(error) => RouteReport {
                        route: "system".to_owned(),
                        error: Some(format!("system proxy detection failed: {error}")),
                        stopped_by: "error".to_owned(),
                        ..RouteReport::default()
                    },
                }
            }
        };
        report.routes.push(route);
    }
    report
}

/// 一条可执行的路线。
struct Prepared {
    route: String,
    client: Client,
    proxy: ProxyConfig,
    label: String,
    spec: RequestSpec,
}

fn prepare_config(
    source: &Source,
    route: String,
    proxy: ProxyConfig,
    label: String,
    user_agent: &str,
) -> Result<Prepared, Box<RouteReport>> {
    match crate::client_cache::get(
        &proxy,
        user_agent,
        source.ignore_tls_errors,
        crate::tls::HttpVersion::Http1,
    ) {
        Ok(client) => Ok(Prepared {
            route,
            client,
            proxy,
            label,
            spec: source.spec.clone(),
        }),
        Err(error) => Err(Box::new(RouteReport {
            egress: proxy.log_endpoint(),
            route,
            route_label: label,
            error: Some(format!("build client: {error:#}")),
            stopped_by: "error".to_owned(),
            ..RouteReport::default()
        })),
    }
}

async fn measure_bounded(source: &Source, prepared: Prepared, limits: Limits) -> RouteReport {
    let route = prepared.route.clone();
    let egress = prepared.proxy.log_endpoint();
    let label = prepared.label.clone();
    match tokio::time::timeout(
        limits.max_duration.saturating_add(ROUTE_OVERHEAD),
        measure_route(source, prepared, limits),
    )
    .await
    {
        Ok(report) => report,
        Err(_) => RouteReport {
            route,
            egress,
            route_label: label,
            error: Some("route measurement timed out".to_owned()),
            stopped_by: "error".to_owned(),
            ..RouteReport::default()
        },
    }
}

async fn measure_route(source: &Source, prepared: Prepared, limits: Limits) -> RouteReport {
    let mut report = RouteReport {
        route: prepared.route.clone(),
        egress: prepared.proxy.log_endpoint(),
        route_label: prepared.label.clone(),
        ..RouteReport::default()
    };
    if source.url.scheme() == "ftp" {
        measure_ftp(source, &prepared.proxy, &mut report).await;
        return report;
    }
    let host = source.url.host_str().unwrap_or_default().to_owned();
    let port = source.url.port_or_known_default().unwrap_or(80);
    let via_proxy = prepared.proxy.mode == ProxyMode::Manual
        && !prepared.proxy.host.is_empty()
        && prepared.proxy.port != 0;
    let timing = if via_proxy {
        report.timing_target = "proxy".to_owned();
        let tls =
            (prepared.proxy.proxy_type == ProxyType::Https).then(|| prepared.proxy.host.clone());
        handshake_timing(
            &prepared.proxy.host,
            prepared.proxy.port,
            tls,
            source.ignore_tls_errors,
        )
        .await
    } else {
        report.timing_target = "origin".to_owned();
        let tls = (source.url.scheme() == "https").then(|| host.clone());
        handshake_timing(&host, port, tls, source.ignore_tls_errors).await
    };
    report.dns_ms = timing.dns_ms;
    report.connect_ms = timing.connect_ms;
    report.tls_ms = timing.tls_ms;
    transfer(source, &prepared, limits, &mut report).await;
    if report.error.is_none()
        && let Some(error) = timing.error
        && report.bytes == 0
    {
        report.error = Some(error);
    }
    report
}

async fn measure_ftp(source: &Source, proxy: &ProxyConfig, report: &mut RouteReport) {
    report.timing_target = "origin".to_owned();
    report.connections_used = 1;
    let started = Instant::now();
    match crate::ftp_downloader::probe_ftp_bandwidth(
        source.url.as_str(),
        &CancellationToken::new(),
        proxy,
    )
    .await
    {
        Some(rate) if rate.is_finite() && rate > 0.0 => {
            report.ok = true;
            report.seconds = started.elapsed().as_secs_f64();
            // FTP 只取单连接短样本（引擎带宽探针的固定样本量）。
            report.avg_bytes_per_sec = rate as u64;
            report.peak_bytes_per_sec = report.avg_bytes_per_sec;
            report.per_connection_bytes_per_sec = vec![report.avg_bytes_per_sec];
            report.stopped_by = "sample".to_owned();
        }
        _ => {
            report.error = Some("FTP sample transfer failed".to_owned());
            report.stopped_by = "error".to_owned();
        }
    }
}

#[derive(Default)]
struct Timing {
    dns_ms: Option<u64>,
    connect_ms: Option<u64>,
    tls_ms: Option<u64>,
    error: Option<String>,
}

fn millis(elapsed: Duration) -> u64 {
    u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
}

/// 一次独立的 DNS → TCP → TLS 握手计时（不发 HTTP 请求）。
async fn handshake_timing(
    host: &str,
    port: u16,
    tls_server_name: Option<String>,
    ignore_tls_errors: bool,
) -> Timing {
    let mut timing = Timing::default();
    let started = Instant::now();
    let addr: SocketAddr =
        match tokio::time::timeout(DNS_TIMEOUT, tokio::net::lookup_host((host, port))).await {
            Ok(Ok(mut addrs)) => match addrs.next() {
                Some(addr) => addr,
                None => {
                    timing.error = Some(format!("DNS returned no address for {host}"));
                    return timing;
                }
            },
            Ok(Err(error)) => {
                timing.error = Some(format!("DNS lookup failed for {host}: {error}"));
                return timing;
            }
            Err(_) => {
                timing.error = Some(format!("DNS lookup timed out for {host}"));
                return timing;
            }
        };
    timing.dns_ms = Some(millis(started.elapsed()));
    let started = Instant::now();
    let stream =
        match tokio::time::timeout(CONNECT_TIMEOUT, tokio::net::TcpStream::connect(addr)).await {
            Ok(Ok(stream)) => stream,
            Ok(Err(error)) => {
                timing.error = Some(format!("TCP connect failed: {error}"));
                return timing;
            }
            Err(_) => {
                timing.error = Some("TCP connect timed out".to_owned());
                return timing;
            }
        };
    timing.connect_ms = Some(millis(started.elapsed()));
    let Some(server_name) = tls_server_name else {
        return timing;
    };
    let handshake = tls_handshake(stream, server_name, ignore_tls_errors);
    match tokio::time::timeout(TLS_TIMEOUT, handshake).await {
        Ok(Ok(elapsed)) => timing.tls_ms = Some(millis(elapsed)),
        Ok(Err(error)) => timing.error = Some(format!("TLS handshake failed: {error}")),
        Err(_) => timing.error = Some("TLS handshake timed out".to_owned()),
    }
    timing
}

// rustls 直接读写非阻塞套接字。握手与测量 future 同寿命，不把连接移给不可取消的阻塞线程。
struct HandshakeSocket(tokio::net::TcpStream);

impl std::io::Read for HandshakeSocket {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.0.try_read(buf)
    }
}

impl std::io::Write for HandshakeSocket {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.try_write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        // try_write 没有用户态缓冲。
        Ok(())
    }
}

async fn tls_handshake(
    stream: tokio::net::TcpStream,
    server_name: String,
    ignore_tls_errors: bool,
) -> Result<Duration, String> {
    let config = crate::tls::client_config(crate::tls::HttpVersion::Http1, ignore_tls_errors)?;
    let name =
        rustls::pki_types::ServerName::try_from(server_name).map_err(|error| error.to_string())?;
    let mut connection =
        rustls::ClientConnection::new(Arc::new(config), name).map_err(|error| error.to_string())?;
    let mut socket = HandshakeSocket(stream);
    let started = Instant::now();
    while connection.is_handshaking() || connection.wants_write() {
        let ready = if connection.wants_write() {
            socket.0.writable().await
        } else {
            socket.0.readable().await
        };
        ready.map_err(|error| error.to_string())?;
        match connection.complete_io(&mut socket) {
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => continue,
            Err(error) => return Err(error.to_string()),
        }
    }
    Ok(started.elapsed())
}

/// 单条连接的读取结果。
struct ConnOutcome {
    bytes: u64,
    error: Option<String>,
    eof: bool,
}

/// 多连接共享的计数与停止信号。
struct Shared {
    total: AtomicU64,
    stop: CancellationToken,
    max_bytes: u64,
    deadline: tokio::time::Instant,
}

impl Shared {
    fn add(&self, bytes: u64) -> u64 {
        let before = self
            .total
            .update(Ordering::Relaxed, Ordering::Relaxed, |total| {
                total.saturating_add(bytes).min(self.max_bytes)
            });
        let remaining = self.max_bytes - before;
        if bytes >= remaining {
            self.stop.cancel();
        }
        bytes.min(remaining)
    }

    // Poll cancellation first: a ready body can exhaust the allowance before
    // join_all even polls the next range request. Wake blocked readers too.
    async fn until_stopped<T>(&self, operation: impl Future<Output = T>) -> Option<T> {
        if tokio::time::Instant::now() >= self.deadline {
            return None;
        }
        tokio::select! {
            biased;
            () = self.stop.cancelled() => None,
            () = tokio::time::sleep_until(self.deadline) => None,
            result = operation => (tokio::time::Instant::now() < self.deadline).then_some(result),
        }
    }
}

async fn read_body(mut response: reqwest::Response, shared: &Shared) -> ConnOutcome {
    let mut outcome = ConnOutcome {
        bytes: 0,
        error: None,
        eof: false,
    };
    while let Some(chunk) = shared.until_stopped(response.chunk()).await {
        match chunk {
            Ok(Some(chunk)) => {
                let len = u64::try_from(chunk.len()).unwrap_or(u64::MAX);
                outcome.bytes += shared.add(len);
            }
            Ok(None) => {
                outcome.eof = true;
                break;
            }
            Err(error) => {
                outcome.error = Some(format!("read failed: {error}"));
                break;
            }
        }
    }
    outcome
}

/// 只有合法的 `bytes a-b/*` 才返回未知总量；不能拿片段长度推算来源大小。
fn checked_range_total(
    response: &reqwest::Response,
    offset: u64,
) -> Result<Option<u64>, &'static str> {
    const INVALID: &str = "invalid Content-Range for requested bytes";
    fn decimal(value: &str) -> Result<u64, &'static str> {
        if !value.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(INVALID);
        }
        value.parse().map_err(|_| INVALID)
    }

    let mut ranges = response.headers().get_all(CONTENT_RANGE).into_iter();
    let (Some(range), None) = (ranges.next(), ranges.next()) else {
        return Err(INVALID);
    };
    let value = range.to_str().map_err(|_| INVALID)?;
    let (unit, range) = value.split_once(' ').ok_or(INVALID)?;
    let (span, total) = range.split_once('/').ok_or(INVALID)?;
    let (start, end) = span.split_once('-').ok_or(INVALID)?;
    let end = decimal(end)?;
    if !unit.eq_ignore_ascii_case("bytes") || decimal(start)? != offset || end < offset {
        return Err(INVALID);
    }
    if let Some(length) = content_length(response)
        && length.checked_sub(1) != Some(end - offset)
    {
        return Err(INVALID);
    }
    if total == "*" {
        return Ok(None);
    }
    let total = decimal(total)?;
    if total <= end {
        return Err(INVALID);
    }
    Ok(Some(total))
}

fn content_length(response: &reqwest::Response) -> Option<u64> {
    response
        .headers()
        .get(CONTENT_LENGTH)?
        .to_str()
        .ok()?
        .trim()
        .parse()
        .ok()
}

async fn open_range(
    prepared: &Prepared,
    source: &Source,
    offset: u64,
    deadline: tokio::time::Instant,
) -> Result<reqwest::Response, String> {
    let request = crate::downloader::build_request(
        &prepared.client,
        source.url.as_str(),
        Method::GET,
        &prepared.spec,
    )
    .with_user_agent_spec(source.active_ua.as_deref())
    .header("Range", format!("bytes={offset}-"))
    .header("Accept-Encoding", "identity");
    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    request
        .timeout(remaining.min(HEADER_TIMEOUT))
        .send()
        .await
        .map_err(|error| format!("{error:#}"))
}

async fn read_additional_range(
    prepared: &Prepared,
    source: &Source,
    offset: u64,
    total: u64,
    shared: &Shared,
) -> Option<ConnOutcome> {
    let error = match shared
        .until_stopped(open_range(prepared, source, offset, shared.deadline))
        .await?
    {
        Ok(response) if response.status() == StatusCode::PARTIAL_CONTENT => {
            match checked_range_total(&response, offset) {
                Ok(Some(size)) if size == total => return Some(read_body(response, shared).await),
                Ok(_) => "inconsistent Content-Range total".to_owned(),
                Err(error) => error.to_owned(),
            }
        }
        Ok(response) => format!("HTTP {}", response.status()),
        Err(error) => error,
    };
    Some(ConnOutcome {
        bytes: 0,
        error: Some(error),
        eof: false,
    })
}

async fn transfer(source: &Source, prepared: &Prepared, limits: Limits, report: &mut RouteReport) {
    let started = Instant::now();
    let Some(deadline) = tokio::time::Instant::now().checked_add(limits.max_duration) else {
        report.error = Some("measurement duration is too large".into());
        report.stopped_by = "error".into();
        return;
    };
    let shared = Shared {
        total: AtomicU64::new(0),
        stop: CancellationToken::new(),
        max_bytes: limits.max_bytes,
        deadline,
    };
    let first = match shared
        .until_stopped(open_range(prepared, source, 0, deadline))
        .await
    {
        None => {
            report.error = Some("no response headers within measurement budget".into());
            report.stopped_by = "time".into();
            return;
        }
        Some(Ok(response)) => response,
        Some(Err(error)) => {
            report.error = Some(error);
            report.stopped_by = "error".to_owned();
            return;
        }
    };
    report.first_byte_ms = Some(millis(started.elapsed()));
    let status = first.status();
    report.http_status = Some(status.as_u16());
    if !status.is_success() {
        report.error = Some(format!("HTTP {status}"));
        report.stopped_by = "error".to_owned();
        return;
    }
    let ranged = status == StatusCode::PARTIAL_CONTENT;
    report.total_bytes = if ranged {
        match checked_range_total(&first, 0) {
            Ok(total) => total,
            Err(error) => {
                report.error = Some(error.to_owned());
                report.stopped_by = "error".into();
                return;
            }
        }
    } else {
        content_length(&first)
    };
    report.range_supported = Some(ranged);
    let connections = match (ranged, report.total_bytes) {
        (true, Some(total)) if source.connections > 1 => {
            let by_size = (total / MIN_SLICE_BYTES).max(1);
            u32::try_from(by_size)
                .unwrap_or(u32::MAX)
                .min(source.connections)
        }
        _ => 1,
    };
    let transfer_started = Instant::now();
    let total_size = report.total_bytes.unwrap_or(0);
    let shared_ref = &shared;
    let mut readers = Vec::with_capacity(usize::try_from(connections).unwrap_or(1));
    readers.push(futures_util::future::Either::Left(async move {
        Some(read_body(first, shared_ref).await)
    }));
    for index in 1..connections {
        let offset = total_size / u64::from(connections) * u64::from(index);
        readers.push(futures_util::future::Either::Right(read_additional_range(
            prepared, source, offset, total_size, shared_ref,
        )));
    }
    let readers = async {
        let outcomes = join_all(readers).await;
        shared.stop.cancel();
        outcomes
    };
    let (peak, outcomes) = tokio::join!(sample_peak(&shared), readers);
    // A cancelled first-response wait never established a data connection.
    let outcomes = || outcomes.iter().flatten();
    let seconds = transfer_started.elapsed().as_secs_f64();
    let bytes = shared.total.load(Ordering::Relaxed);
    report.bytes = bytes;
    report.seconds = seconds;
    report.avg_bytes_per_sec = per_second(bytes, seconds);
    report.peak_bytes_per_sec = peak.max(report.avg_bytes_per_sec);
    report.connections_used = u32::try_from(
        outcomes()
            .filter(|outcome| outcome.bytes > 0 || outcome.error.is_none())
            .count(),
    )
    .unwrap_or(u32::MAX);
    report.per_connection_bytes_per_sec = outcomes()
        .map(|outcome| per_second(outcome.bytes, seconds))
        .collect();
    let first_error = outcomes().find_map(|outcome| outcome.error.clone());
    report.stopped_by = if bytes == limits.max_bytes {
        "bytes"
    } else if outcomes().any(|outcome| outcome.eof) && bytes > 0 {
        "eof"
    } else if bytes == 0 && first_error.is_some() {
        "error"
    } else {
        "time"
    }
    .to_owned();
    report.ok = bytes > 0;
    if !report.ok {
        report.error = first_error.or_else(|| Some("no data received".to_owned()));
    } else if let Some(error) = first_error {
        // 部分连接失败不否定整体结果，但要让解读者知道连接数不足的原因。
        report.error = Some(format!("some connections failed: {error}"));
    }
}

fn per_second(bytes: u64, seconds: f64) -> u64 {
    if seconds <= 0.0 {
        return 0;
    }
    (bytes as f64 / seconds) as u64
}

/// 每 200 ms 取一次累计字节，返回 1 秒滑动窗口内的峰值速率。
async fn sample_peak(shared: &Shared) -> u64 {
    let mut samples = std::collections::VecDeque::with_capacity(PEAK_WINDOW_SAMPLES + 1);
    samples.push_back(0_u64);
    let mut peak = 0_u64;
    let mut interval = tokio::time::interval_at(
        tokio::time::Instant::now() + SAMPLE_INTERVAL,
        SAMPLE_INTERVAL,
    );
    while shared.until_stopped(interval.tick()).await.is_some() {
        let total = shared.total.load(Ordering::Relaxed);
        samples.push_back(total);
        if samples.len() > PEAK_WINDOW_SAMPLES + 1 {
            samples.pop_front();
        }
        if samples.len() == PEAK_WINDOW_SAMPLES + 1
            && let Some(oldest) = samples.front()
        {
            peak = peak.max(total.saturating_sub(*oldest));
        }
    }
    peak
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{Db, NewTaskRow};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    fn manager(db: Db) -> DownloadManager {
        DownloadManager::new(
            db,
            crate::download_manager::DownloadManagerConfig {
                max_concurrent: 1,
                speed_limit_bps: 0,
                upload_limit_bps: 0,
                default_save_dir: "/tmp".into(),
                app_data_dir: String::new(),
                data_dir: std::env::temp_dir(),
                bt_config: Default::default(),
                proxy_config: ProxyConfig::default(),
                user_agent: String::new(),
            },
            Arc::new(crate::NoopSink),
            Arc::new(crate::NoopSelection),
        )
        .unwrap()
    }

    async fn request_headers(listener: &TcpListener) -> (TcpStream, String) {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(stream.read_u8().await.unwrap());
        }
        (
            stream,
            String::from_utf8(head).unwrap().to_ascii_lowercase(),
        )
    }

    async fn expect_closed(mut stream: TcpStream) {
        match stream.read(&mut [0]).await {
            Ok(0) => {}
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => {}
            result => panic!("expected peer to close: {result:?}"),
        }
    }

    fn task_request(id: &str) -> MeasureRequest {
        MeasureRequest {
            task_id: Some(id.into()),
            routes: vec!["direct".into()],
            connections: Some(3),
            max_bytes: 4,
            max_duration: Duration::from_secs(10),
            ..MeasureRequest::default()
        }
    }

    #[tokio::test]
    async fn non_replayable_tasks_are_rejected_before_dialing_or_spending_the_original_request() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let url = format!("http://{}/file", listener.local_addr().unwrap());
        let db = Db::connect("sqlite::memory:").await.unwrap();
        let browser = crate::task_edit::BrowserSource::from_urls(Some("https://page.test/"), None);
        let row = |id| NewTaskRow {
            id,
            url: &url,
            file_name: "file",
            save_dir: "/tmp",
            status: 2,
            ..Default::default()
        };
        db.insert_new_tasks(
            &[
                NewTaskRow {
                    request_method: "POST",
                    status: 3,
                    ..row("cleared")
                },
                NewTaskRow {
                    request_method: "PUT",
                    ..row("captured")
                },
                NewTaskRow {
                    origin_url: " BlOb:https://page.test/1",
                    ..row("blob")
                },
                NewTaskRow {
                    origin_url: "data:,captured",
                    ..row("data")
                },
                NewTaskRow {
                    browser_source: browser.as_ref(),
                    ..row("hint")
                },
                NewTaskRow {
                    resolver_plugin_id: "ephemeral",
                    ..row("resolved")
                },
                NewTaskRow {
                    resolver_item: "episode",
                    ..row("unresolved")
                },
                NewTaskRow {
                    status: 4,
                    error_message: crate::downloader::POST_ONLY_RESUME_MESSAGE,
                    ..row("lost")
                },
            ],
            None,
        )
        .await
        .unwrap();
        assert!(db.begin_task_file_clear("cleared").await.unwrap());
        db.finish_task_file_clear("cleared", true).await.unwrap();
        db.set_task_range_verified("hint", false).await.unwrap();
        let manager = manager(db.clone());
        let before = db.load_all_tasks().await.unwrap();
        for task in &before {
            assert!(
                matches!(
                    manager
                        .measure_routes_future(task_request(&task.task_id))
                        .await,
                    Err(MeasureError::InvalidArgument(_))
                ),
                "{}",
                task.task_id
            );
        }
        assert_eq!(db.load_all_tasks().await.unwrap(), before);
        assert!(manager.retry_pending_task_ids().is_empty());
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }

    #[tokio::test]
    async fn paused_queued_and_browser_sources_refuse_measurement_after_reopen() {
        use crate::download_manager::{BrowserDownloadStartSpec, NewTaskSpec};
        let dir = tempfile::tempdir().unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let save_dir = dir.path().to_str().unwrap().to_owned();
        let db = Db::open(dir.path()).await.unwrap();
        db.seed_builtin_queues().await.unwrap();
        let mut live = manager(db.clone());
        live.load_queues().await.unwrap();
        let mut ids = Vec::new();
        for (name, hint, paused) in [("paused", -1, true), ("queued", 42, false)] {
            let id = live
                .create_task(NewTaskSpec {
                    url: format!("{url}/{name}"),
                    save_dir: save_dir.clone(),
                    file_name: name.into(),
                    queue_id: crate::model::LATER_QUEUE_ID.into(),
                    hint_file_size: hint,
                    start_paused: paused,
                    ..Default::default()
                })
                .await
                .unwrap();
            assert_eq!(
                db.load_task_by_id(&id).await.unwrap().unwrap().status,
                if paused { 2 } else { 0 }
            );
            ids.push(id);
        }
        assert!(live.has_pending_downloads());
        ids.push(
            live.start_browser_download(BrowserDownloadStartSpec {
                url: format!("{url}/browser"),
                file_name: "browser".into(),
                save_dir,
                queue_id: crate::model::MAIN_QUEUE_ID.into(),
                referrer: String::new(),
                total_bytes: 42,
                request_method: String::new(),
                category_route: None,
            })
            .await
            .unwrap(),
        );
        async fn rejected(manager: &DownloadManager, ids: &[String]) {
            for id in ids {
                assert!(
                    matches!(
                        manager.measure_routes_future(task_request(id)).await,
                        Err(MeasureError::InvalidArgument(_))
                    ),
                    "{id}"
                );
            }
        }
        rejected(&live, &ids).await;
        drop(live);
        db.close().await;
        drop(db);
        let reopened = Db::open(dir.path()).await.unwrap();
        let next = manager(reopened.clone());
        rejected(&next, &ids).await;
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
        drop(next);
        reopened.close().await;
    }

    #[tokio::test]
    async fn rejected_probe_leaves_the_captured_body_for_the_original_task() {
        use crate::download_manager::{NewTaskSpec, TaskDonePhase};
        let dir = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let db = Db::connect("sqlite::memory:").await.unwrap();
        db.seed_builtin_queues().await.unwrap();
        let mut manager = manager(db.clone());
        manager.load_queues().await.unwrap();
        let mut done = manager.take_done_rx().unwrap();
        let id = manager
            .create_task(NewTaskSpec {
                url: format!("http://{}/form", listener.local_addr().unwrap()),
                save_dir: dir.path().to_str().unwrap().into(),
                file_name: "form.bin".into(),
                method: Some("POST".into()),
                body: Some(crate::downloader::CapturedRequestBody::Urlencoded {
                    raw: "k=v".into(),
                }),
                hint_file_size: -1,
                start_paused: true,
                ..Default::default()
            })
            .await
            .unwrap();
        let before = db.load_task_by_id(&id).await.unwrap().unwrap();
        assert!(matches!(
            manager.measure_routes_future(task_request(&id)).await,
            Err(MeasureError::InvalidArgument(_))
        ));
        assert_eq!(db.load_task_by_id(&id).await.unwrap().unwrap(), before);
        let server = async {
            let (mut stream, head) = request_headers(&listener).await;
            assert!(head.starts_with("post /form "), "{head}");
            assert!(!head.contains("range:"), "{head}");
            let mut body = [0; 3];
            stream.read_exact(&mut body).await.unwrap();
            assert_eq!(&body, b"k=v");
            stream.write_all(
                b"HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Length: 4\r\nConnection: close\r\n\r\ndata"
            ).await.unwrap();
        };
        let download = async {
            manager.resume_task(&id).await;
            loop {
                let event = done.recv().await.unwrap();
                assert_eq!(event.task_id, id);
                manager.on_task_done(&event).await;
                if matches!(event.phase, TaskDonePhase::Finished) {
                    break;
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(server, download);
        })
        .await
        .unwrap();
        let after = db.load_task_by_id(&id).await.unwrap().unwrap();
        assert_eq!(after.status, 3, "{}", after.error_message);
        assert_eq!(
            std::fs::read(dir.path().join(after.file_name)).unwrap(),
            b"data"
        );
    }

    #[tokio::test]
    async fn cancelling_a_live_measurement_releases_the_slot_and_preserves_task_accounting() {
        let _measurement = MEASUREMENT_TEST.lock().await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/file", listener.local_addr().unwrap());
        let db = Db::connect("sqlite::memory:").await.unwrap();
        let id = "plain";
        db.insert_task(id, &url, "file", "/tmp", 1, 64, "", "", "", 4)
            .await
            .unwrap();
        db.update_task_progress(id, 19).await.unwrap();
        db.set_task_range_verified(id, false).await.unwrap();
        let manager = manager(db.clone());
        #[cfg(feature = "plugins")]
        let manager = {
            let mut manager = manager;
            manager.set_max_auto_retries(1);
            manager.plugin_request_retry(id, 60_000).await;
            assert_eq!(manager.retry_pending_task_ids(), [id]);
            manager
        };
        let before = db.load_task_by_id(id).await.unwrap().unwrap();
        let retries = manager.retry_pending_task_ids();
        let accept = || async {
            // The independent handshake sends no HTTP.
            expect_closed(listener.accept().await.unwrap().0).await;
            let (stream, head) = request_headers(&listener).await;
            assert!(head.starts_with("get /file "), "{head}");
            stream
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            let mut first = Box::pin(
                manager
                    .measure_routes_future(task_request(id))
                    .await
                    .unwrap(),
            );
            let pending = tokio::select! {
                stream = accept() => stream,
                report = &mut first => panic!("unexpected early report: {report:?}"),
            };
            assert!(matches!(
                manager.measure_routes_future(task_request(id)).await,
                Err(MeasureError::Busy)
            ));
            drop(first);
            expect_closed(pending).await;
            let next = manager
                .measure_routes_future(task_request(id))
                .await
                .unwrap();
            let server =
                async {
                    accept().await.write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\ntest"
                ).await.unwrap();
                };
            let (report, ()) = tokio::join!(next, server);
            let route = &report.routes[0];
            assert!(route.ok, "{route:?}");
            assert_eq!((route.bytes, route.connections_used), (4, 1));
            assert_eq!(route.stopped_by, "bytes");
        })
        .await
        .unwrap();
        assert_eq!(manager.retry_pending_task_ids(), retries);
        assert_eq!(db.load_task_by_id(id).await.unwrap().unwrap(), before);
        assert!(!db.get_task_range_verified(id).await.unwrap());
    }

    #[tokio::test]
    async fn cancelling_during_tls_closes_the_handshake_before_the_next_measurement() {
        let _measurement = MEASUREMENT_TEST.lock().await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let manager = manager(Db::connect("sqlite::memory:").await.unwrap());
        let request = MeasureRequest {
            url: Some(format!("https://{}/file", listener.local_addr().unwrap())),
            routes: vec!["direct".into()],
            max_duration: Duration::from_secs(10),
            ..Default::default()
        };
        let mut measurement = Box::pin(
            manager
                .measure_routes_future(request.clone())
                .await
                .unwrap(),
        );
        tokio::time::timeout(Duration::from_secs(3), async {
            let client_hello = async {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut record = [0; 5];
                stream.read_exact(&mut record).await.unwrap();
                assert_eq!(record[0], 22, "expected TLS handshake record");
                let length = usize::from(u16::from_be_bytes([record[3], record[4]]));
                let mut payload = vec![0; length];
                stream.read_exact(&mut payload).await.unwrap();
                assert_eq!(payload.first(), Some(&1), "expected ClientHello");
                stream
            };
            let stream = tokio::select! {
                stream = client_hello => stream,
                report = &mut measurement => panic!("unexpected early report: {report:?}"),
            };
            drop(measurement);
            expect_closed(stream).await;
            drop(manager.measure_routes_future(request).await.unwrap());
        })
        .await
        .unwrap();
        assert_eq!(
            listener.into_std().unwrap().accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }

    async fn transfer_setup(connections: u32) -> (TcpListener, Source, Prepared) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let request = MeasureRequest {
            url: Some(format!("http://{}/file", listener.local_addr().unwrap())),
            connections: Some(connections),
            ..Default::default()
        };
        let manager = manager(Db::connect("sqlite::memory:").await.unwrap());
        let source = manager.measure_source(&request).await.unwrap();
        let prepared = prepare_config(
            &source,
            "direct".into(),
            ProxyConfig::default(),
            String::new(),
            "",
        )
        .unwrap();
        (listener, source, prepared)
    }

    async fn measure_responses(first: &str, second: Option<&str>) -> RouteReport {
        let (listener, source, prepared) = transfer_setup(2).await;
        let limits = Limits {
            max_bytes: 16,
            max_duration: Duration::from_secs(10),
        };
        let mut report = RouteReport::default();
        let server = async {
            for (index, headers) in std::iter::once(first).chain(second).enumerate() {
                let (mut stream, head) = request_headers(&listener).await;
                let offset = if index == 0 { 0 } else { MIN_SLICE_BYTES };
                let range = format!("range: bytes={offset}-");
                assert!(head.lines().any(|line| line == range), "{head}");
                let reply = format!(
                    "HTTP/1.1 {headers}\r\nContent-Length: 4\r\nConnection: close\r\n\r\ntest"
                );
                stream.write_all(reply.as_bytes()).await.unwrap();
            }
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(server, transfer(&source, &prepared, limits, &mut report));
        })
        .await
        .unwrap();
        assert_eq!(
            listener.into_std().unwrap().accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
        report
    }

    #[tokio::test]
    async fn invalid_first_range_neither_opens_more_connections_nor_counts_data() {
        for headers in [
            "206 Partial Content",
            "206 Partial Content\r\nContent-Range: items 0-3/524288",
            "206 Partial Content\r\nContent-Range: bytes 1-4/524288",
            "206 Partial Content\r\nContent-Range: bytes 0-3/3",
            "206 Partial Content\r\nContent-Range: bytes 0-2/524288",
            "206 Partial Content\r\nContent-Range: bytes +0-3/524288",
            "206 Partial Content\r\nContent-Range: bytes 0-+3/524288",
            "206 Partial Content\r\nContent-Range: bytes 0-3/+524288",
            "206 Partial Content\r\nContent-Range: bytes 0-3/18446744073709551616",
            "206 Partial Content\r\nContent-Range: bytes 0-3/*/524288",
            "206 Partial Content\r\nContent-Range: bytes 0-3/524288, bytes 0-3/524288",
            "206 Partial Content\r\nContent-Range: bytes 0-3/524288\r\nContent-Range: bytes 0-3/524288",
        ] {
            let report = measure_responses(headers, None).await;
            assert!(
                !report.ok && report.error.is_some(),
                "{headers}: {report:?}"
            );
            assert_eq!(report.http_status, Some(206));
            assert_eq!(report.stopped_by, "error");
            assert_eq!((report.range_supported, report.total_bytes), (None, None));
            assert_eq!((report.bytes, report.connections_used), (0, 0));
        }
    }

    #[tokio::test]
    async fn only_matching_additional_ranges_contribute_to_a_measurement() {
        let first = "206 Partial Content\r\nContent-Range: bytes 0-3/524288";
        for second in [
            "200 OK",
            "206 Partial Content\r\nContent-Range: bytes 0-3/524288",
            "206 Partial Content\r\nContent-Range: bytes 262144-262143/524288",
            "206 Partial Content\r\nContent-Range: bytes 262144-262147/524289",
            "206 Partial Content\r\nContent-Range: bytes 262144-262147/*",
        ] {
            let report = measure_responses(first, Some(second)).await;
            assert!(report.ok && report.error.is_some(), "{second}: {report:?}");
            assert_eq!(report.stopped_by, "eof");
            assert_eq!(report.total_bytes, Some(524288));
            assert_eq!((report.bytes, report.connections_used), (4, 1));
        }
        let second = "206 Partial Content\r\nContent-Range: bytes 262144-262147/524288";
        let report = measure_responses(first, Some(second)).await;
        assert!(report.ok && report.error.is_none(), "{report:?}");
        assert_eq!((report.bytes, report.connections_used), (8, 2));
    }

    #[tokio::test]
    async fn unknown_range_total_and_full_response_use_one_connection() {
        for (headers, ranged, total) in [
            (
                "206 Partial Content\r\nContent-Range: Bytes 0-3/*",
                true,
                None,
            ),
            ("200 OK", false, Some(4)),
        ] {
            let report = measure_responses(headers, None).await;
            assert!(report.ok && report.error.is_none(), "{report:?}");
            assert_eq!(report.range_supported, Some(ranged));
            assert_eq!(report.total_bytes, total);
            assert_eq!((report.bytes, report.connections_used), (4, 1));
        }
    }

    #[tokio::test]
    async fn byte_and_time_limits_interrupt_blocked_bodies_and_range_header_waits() {
        let (listener, source, prepared) = transfer_setup(3).await;
        // A ready first body can consume the entire budget before join_all polls
        // another reader. Its first poll must not even connect to the listener.
        let shared = Shared {
            total: AtomicU64::new(0),
            stop: CancellationToken::new(),
            max_bytes: 1,
            deadline: tokio::time::Instant::now() + Duration::from_secs(10),
        };
        let server = async {
            let (mut first, _) = request_headers(&listener).await;
            first.write_all(
                b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-3/786432\r\nContent-Length: 4\r\nConnection: close\r\n\r\ntest"
            ).await.unwrap();
        };
        let client = async {
            let first = open_range(&prepared, &source, 0, shared.deadline)
                .await
                .unwrap();
            assert_eq!(read_body(first, &shared).await.bytes, 1);
            tokio::select! {
                biased;
                result = listener.accept() => panic!("extra connection: {result:?}"),
                result = read_additional_range(
                    &prepared, &source, MIN_SLICE_BYTES, 3 * MIN_SLICE_BYTES, &shared,
                ) => {
                    assert!(result.is_none());
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(server, client);
        })
        .await
        .unwrap();

        for fill_budget in [true, false] {
            let limits = Limits {
                max_bytes: 4,
                max_duration: if fill_budget {
                    Duration::from_secs(10)
                } else {
                    Duration::from_millis(500)
                },
            };
            let mut report = RouteReport::default();
            let server = async {
                let (mut first, head) = request_headers(&listener).await;
                assert!(head.contains("range: bytes=0-"), "{head}");
                first.write_all(
                    b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-786431/786432\r\nContent-Length: 786432\r\nConnection: close\r\n\r\na"
                ).await.unwrap();
                let (mut second, head) = request_headers(&listener).await;
                let (pending, _) = request_headers(&listener).await;
                let offset = if head.contains("range: bytes=262144-") {
                    262144
                } else {
                    524288
                };
                let response = format!(
                    "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {offset}-786431/786432\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    786432 - offset,
                    if fill_budget { "bcd" } else { "b" },
                );
                second.write_all(response.as_bytes()).await.unwrap();
                tokio::join!(
                    expect_closed(first),
                    expect_closed(second),
                    expect_closed(pending)
                );
            };
            tokio::time::timeout(Duration::from_secs(3), async {
                tokio::join!(server, transfer(&source, &prepared, limits, &mut report));
            })
            .await
            .unwrap();
            assert!(report.ok && report.error.is_none(), "{report:?}");
            assert_eq!(
                report.stopped_by,
                if fill_budget { "bytes" } else { "time" }
            );
            assert_eq!(report.bytes, if fill_budget { 4 } else { 2 });
            assert_eq!(report.connections_used, 2);
            assert_eq!(report.per_connection_bytes_per_sec.len(), 2);
        }
    }

    #[tokio::test]
    async fn task_route_probe_keeps_issued_headers_only_on_the_issuing_origin() {
        use std::collections::HashMap;

        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let foreign = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let issued_url = format!("http://{}/issued", origin.local_addr().unwrap());
        let audio_url = format!("http://{}/audio", foreign.local_addr().unwrap());
        let db = crate::db::Db::connect("sqlite::memory:").await.unwrap();
        let id = "offline-probe";
        db.insert_task(
            id,
            "https://example.test/expired",
            "track.bin",
            "/tmp",
            0,
            0,
            "",
            "",
            "",
            0,
        )
        .await
        .unwrap();
        db.set_task_unattended(id).await.unwrap();
        db.update_task_status(id, 4, "HTTP 403").await.unwrap();
        let delivery = serde_json::to_string(&[
            crate::downloader::OfflineDeliverySource {
                url: issued_url.clone(),
                headers: HashMap::from([("X-Fd-Key".into(), "video".into())]),
                domain: None,
            },
            crate::downloader::OfflineDeliverySource {
                url: audio_url.clone(),
                headers: HashMap::from([("X-Fd-Key".into(), "audio".into())]),
                domain: None,
            },
        ])
        .unwrap();
        assert!(
            db.reset_offline_delivery(id, 1, &issued_url, &audio_url, &delivery, None)
                .await
                .unwrap()
        );
        let manager = manager(db);
        let source = manager
            .measure_source(&MeasureRequest {
                task_id: Some(id.into()),
                ..MeasureRequest::default()
            })
            .await
            .unwrap();
        let prepared = prepare_config(
            &source,
            "direct".into(),
            ProxyConfig::default(),
            String::new(),
            "",
        )
        .unwrap();

        let server = async {
            for (path, target) in [("/issued", "/same"), ("/same", audio_url.as_str())] {
                let (mut stream, head) = request_headers(&origin).await;
                assert!(head.starts_with(&format!("get {path} ")), "{head}");
                assert!(head.lines().any(|line| line == "x-fd-key: video"), "{head}");
                let response = format!(
                    "HTTP/1.1 302 Found\r\nLocation: {target}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
                stream.write_all(response.as_bytes()).await.unwrap();
            }
            let (mut stream, head) = request_headers(&foreign).await;
            assert!(head.starts_with("get /audio "), "{head}");
            assert!(!head.contains("x-fd-key"), "{head}");
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\ntest")
                .await
                .unwrap();
        };
        let (_, result) = tokio::time::timeout(Duration::from_secs(3), async {
            let deadline = tokio::time::Instant::now() + HEADER_TIMEOUT;
            tokio::join!(server, open_range(&prepared, &source, 0, deadline))
        })
        .await
        .unwrap();
        assert_eq!(result.unwrap().text().await.unwrap(), "test");
    }

    #[test]
    fn routes_parse_keywords_and_credential_free_proxies() {
        assert_eq!(RouteSpec::parse(" Current ").unwrap(), RouteSpec::Current);
        assert_eq!(RouteSpec::parse("manual").unwrap(), RouteSpec::Manual);
        assert_eq!(
            RouteSpec::parse("socks5h://127.0.0.1:7890").unwrap(),
            RouteSpec::Proxy("socks5h://127.0.0.1:7890".to_owned())
        );
        assert_eq!(
            RouteSpec::parse("http://proxy.local").unwrap(),
            RouteSpec::Proxy("http://proxy.local:80".to_owned())
        );
        assert!(RouteSpec::parse("http://user:pw@proxy.local:8080").is_err());
        assert!(RouteSpec::parse("ftp://proxy.local:21").is_err());
        assert!(RouteSpec::parse("fastest").is_err());
    }

    #[test]
    fn sources_must_be_http_or_ftp() {
        assert!(parse_source_url("https://example.com/a.bin").is_ok());
        assert!(parse_source_url("ftp://example.com/a.bin").is_ok());
        assert!(parse_source_url("magnet:?xt=urn:btih:abc").is_err());
        assert!(parse_source_url("torrent-file://local").is_err());
    }

    #[test]
    fn final_chunk_cannot_overflow_or_exceed_the_remaining_budget() {
        let shared = Shared {
            total: AtomicU64::new(u64::MAX - 2),
            stop: CancellationToken::new(),
            max_bytes: u64::MAX,
            deadline: tokio::time::Instant::now(),
        };
        assert_eq!(shared.add(4), 2);
        assert_eq!(shared.total.load(Ordering::Relaxed), u64::MAX);
        assert!(shared.stop.is_cancelled());
    }
}
