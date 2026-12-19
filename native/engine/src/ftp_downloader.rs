//! FTP protocol download engine.
//!
//! Uses suppaftp's **synchronous** FTP API with `tokio::task::spawn_blocking`
//! to avoid async-runtime conflicts (suppaftp async depends on async-std).
//!
//! Architecture:
//! - Single-thread and multi-segment download modes
//! - REST command for breakpoint resume
//! - Each segment opens its own FTP connection (standard parallel FTP approach)
//! - Shared SpeedLimiter, DB persistence, progress reporting
//! - CancellationToken for pause/cancel

use std::io::Read;
use std::net::{Shutdown, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use futures_util::StreamExt;
use sha2::{Digest, Sha256};
use tokio::fs::File;
use tokio::io::{AsyncSeekExt, AsyncWriteExt, BufWriter};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::db::Db;
use crate::download_manager::Received;
use crate::download_manager::content_reuse::ReusePublication;
use crate::downloader::{
    BUF_WRITER_CAPACITY, DownloadError, DownloadParams, FileInfo, ProgressUpdate,
    SegmentProgressInfo, TEMP_EXT,
};
use crate::events::EventSink;
use crate::logger::log_info;
use crate::naming::{extract_from_url, sanitize_filename};
use crate::output;
use crate::proxy_config::{self, ProxyConfig, host_matches_no_proxy};
use crate::speed_limiter::SpeedLimiter;
use crate::temp_file_guard::{TempFileGuard, WriteMode};
use crate::transfer_activity::{TaskRuntime, TaskSegment, TransferTracker};

fn ftp_progress(db: &Db, task_id: &str, downloaded_bytes: i64, total_bytes: i64) -> ProgressUpdate {
    let meter = db.received_meter();
    ProgressUpdate {
        task_id: task_id.to_owned(),
        downloaded_bytes,
        total_bytes,
        status: 1,
        transfer_bytes: meter.map(Received::total),
        receipt: meter.map(Received::sample),
        ..Default::default()
    }
}

// The blocking reader owns all received bytes, including rejected, discarded
// and quarantined input. Only the first two variants consume bandwidth tokens.
enum FtpChunk {
    Stream(Vec<u8>),
    Account(usize),
    Verified(Vec<u8>),
}

fn queue_chunk(
    tx: &mpsc::Sender<FtpChunk>,
    meter: Option<&Received>,
    chunk: FtpChunk,
) -> Result<(), DownloadError> {
    if let Some(meter) = meter {
        match &chunk {
            FtpChunk::Stream(bytes) => meter.record(bytes.len()),
            FtpChunk::Account(n) => meter.record(*n),
            FtpChunk::Verified(_) => {}
        }
    }
    tx.blocking_send(chunk)
        .map_err(|_| DownloadError::Cancelled)
}

fn ftp_runtime(
    task_id: &str,
    total_bytes: i64,
    limit: u32,
    tracker: &TransferTracker,
    segments: &[SegmentProgressInfo],
    sample_sequence: u64,
) -> TaskRuntime {
    TaskRuntime {
        task_id: task_id.to_owned(),
        sampled_at_ms: chrono::Utc::now().timestamp_millis(),
        sample_sequence,
        active_transfers: Some(tracker.active()),
        connected_peers: None,
        parallelism_limit: Some(limit),
        total_bytes,
        segments: segments
            .iter()
            .map(|s| TaskSegment {
                index: s.index,
                start_byte: s.start_byte,
                end_byte: s.end_byte,
                downloaded_bytes: s.downloaded_bytes,
                active: s.active,
            })
            .collect(),
        source_bytes: None,
        hls_fragments: None,
    }
}

// ---------------------------------------------------------------------------
// FTP URL parsing
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub struct FtpUrl {
    pub host: String,
    pub port: u16,
    pub username: String,
    pub password: String,
    pub path: String,
}

impl FtpUrl {
    pub(crate) fn file_name(&self) -> String {
        self.path
            .rsplit('/')
            .next()
            .filter(|s| !s.is_empty())
            .map(sanitize_filename)
            .or_else(|| extract_from_url(&format!("ftp://{}{}", self.host, self.path)))
            .unwrap_or_else(|| "download".to_string())
    }
}

pub fn parse_ftp_url(url: &str) -> Result<FtpUrl, DownloadError> {
    let lower = url.to_ascii_lowercase();
    let stripped = if lower.starts_with("ftp://") {
        &url[6..]
    } else {
        return Err(DownloadError::Other("not an FTP URL".to_string()));
    };

    // authority 以第一个 '/' 为界：路径/文件名里的 '@'（如 icon@2x.png）不属于 userinfo。
    // authority 内用 rfind 兼容密码里的裸 '@'（ftp://user:p@ss@host/file）。
    let (authority, path_part) = match stripped.find('/') {
        Some(slash) => (&stripped[..slash], &stripped[slash..]),
        None => (stripped, "/"),
    };
    let (userinfo, hostport) = if let Some(at_pos) = authority.rfind('@') {
        (&authority[..at_pos], &authority[at_pos + 1..])
    } else {
        ("", authority)
    };

    let (username, password) = if userinfo.is_empty() {
        ("anonymous".to_string(), "anonymous@".to_string())
    } else if let Some(colon) = userinfo.find(':') {
        (
            url_decode(&userinfo[..colon]),
            url_decode(&userinfo[colon + 1..]),
        )
    } else {
        (url_decode(userinfo), String::new())
    };
    let path = url_decode(path_part);

    // 解码结果会原样拼进 FTP 命令行；CR/LF/NUL 会切断命令边界，一律拒绝。
    if [&username, &password, &path]
        .iter()
        .any(|s| s.contains(['\r', '\n', '\0']))
    {
        return Err(DownloadError::Other(
            "FTP URL contains control characters".to_string(),
        ));
    }

    let (host, port) = if let Some(colon) = hostport.rfind(':') {
        let port_str = &hostport[colon + 1..];
        match port_str.parse::<u16>() {
            Ok(p) => (hostport[..colon].to_string(), p),
            Err(_) => (hostport.to_string(), 21),
        }
    } else {
        (hostport.to_string(), 21)
    };

    if host.is_empty() {
        return Err(DownloadError::Other("empty FTP host".to_string()));
    }

    Ok(FtpUrl {
        host,
        port,
        username,
        password,
        path,
    })
}

/// 将单个十六进制字符（ASCII）转换为 0..=15 的 nibble 值。
///
/// 仅接受 `0-9` / `a-f` / `A-F`；其它字节返回 `None`。按字节解析可避免对
/// `&str` 做切片，从而消除 `%` 后紧跟多字节 UTF-8 字符时的 char-boundary panic。
fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn url_decode(s: &str) -> String {
    let mut result = Vec::new();
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        // 命中 `%` 且后面还有两个字节时，按字节解析两位十六进制。
        // 不再用 `&s[i+1..i+3]` 切片，避免切点落在多字节 UTF-8 字符内部时 panic。
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Some(hi) = hex_nibble(bytes[i + 1])
            && let Some(lo) = hex_nibble(bytes[i + 2])
        {
            result.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        result.push(bytes[i]);
        i += 1;
    }
    // 优先 UTF-8，否则旧式字节打分解码（老旧中文 FTP 服务器常用 GBK），恒成功。
    crate::naming::decode_legacy_bytes(&result, crate::naming::NameHints::default())
}

// ---------------------------------------------------------------------------
// Sync FTP helper: connect + login + binary mode
// ---------------------------------------------------------------------------

use suppaftp::FtpStream;
use suppaftp::types::FileType;

/// Timeout for FTP data-connection reads.  Prevents blocking threads from
/// hanging indefinitely when the server stops sending data (e.g. on cancel).
/// Applied to the data stream TCP socket after `retr_as_stream`.
/// 30 seconds balances between handling slow servers and avoiding indefinite
/// hangs.  Combined with MAX_CONSECUTIVE_TIMEOUTS, the maximum blocking time
/// before error is 30s × 3 = 90s.
const FTP_DATA_READ_TIMEOUT: Duration = Duration::from_secs(30);

/// BUG-FTP-CONTROL-IDLE-421 修复：在调用 finalize_retr_stream 读取 226 响应前，
/// 先给控制连接套接字设置读超时，防止服务器因长传输期间控制连接空闲而发 421
/// 断开后，finalize_retr_stream 永久阻塞等待永不到来的响应。
/// 60 秒足够覆盖正常的 226 延迟，同时保证控制连接掉线时表现为可重试错误而非
/// 无限挂起。
const FTP_CONTROL_READ_TIMEOUT: Duration = Duration::from_secs(60);

fn set_control_timeouts(tcp: &std::net::TcpStream) -> std::io::Result<()> {
    tcp.set_read_timeout(Some(FTP_CONTROL_READ_TIMEOUT))?;
    tcp.set_write_timeout(Some(FTP_CONTROL_READ_TIMEOUT))?;
    Ok(())
}

// A cancelled future must not leave a live blocking reader behind. Keep handles
// to both sockets, including the replacement control connection on EPSV retry.
#[derive(Clone, Default)]
struct FtpInterrupt {
    token: CancellationToken,
    sockets: Arc<StdMutex<[Option<TcpStream>; 2]>>,
}

impl FtpInterrupt {
    fn check(&self) -> Result<(), DownloadError> {
        if self.token.is_cancelled() {
            Err(DownloadError::Cancelled)
        } else {
            Ok(())
        }
    }

    fn watch(&self, slot: usize, socket: &TcpStream) -> Result<(), DownloadError> {
        let mut sockets = self.sockets.lock().unwrap_or_else(|e| e.into_inner());
        self.check()?;
        sockets[slot] = Some(socket.try_clone()?);
        Ok(())
    }

    fn finish_data(&self) {
        self.sockets.lock().unwrap_or_else(|e| e.into_inner())[1] = None;
    }

    fn interrupt(&self) {
        let sockets = self.sockets.lock().unwrap_or_else(|e| e.into_inner());
        for socket in sockets.iter().flatten() {
            if let Err(error) = socket.shutdown(Shutdown::Both)
                && error.kind() != std::io::ErrorKind::NotConnected
            {
                tracing::debug!(%error, "FTP socket shutdown failed");
            }
        }
    }
}

async fn ftp_blocking<T: Send + 'static>(
    token: &CancellationToken,
    run: impl FnOnce(&FtpInterrupt) -> Result<T, DownloadError> + Send + 'static,
) -> Result<T, DownloadError> {
    let stop = FtpInterrupt {
        token: token.clone(),
        ..Default::default()
    };
    stop.check()?;
    let interrupt = stop.clone();
    let mut worker = tokio::task::spawn_blocking(move || run(&interrupt));
    let result = tokio::select! {
        result = &mut worker => result,
        _ = token.cancelled() => {
            stop.interrupt();
            worker.await
        }
    }
    .map_err(|error| DownloadError::Other(format!("FTP reader join failed: {error}")))?;
    if token.is_cancelled() {
        if let Err(error) = result {
            tracing::debug!(%error, "FTP reader stopped after cancellation");
        }
        return Err(DownloadError::Cancelled);
    }
    result
}

/// Connect to an FTP server, optionally through a proxy.
///
/// Proxy modes:
/// - `None` / `ProxyMode::None` → direct connection
/// - SOCKS4/SOCKS5 → tunnel control connection through SOCKS proxy, also sets
///   `passive_stream_builder` so data connections go through the same proxy
/// - HTTP/HTTPS → tunnel via HTTP CONNECT (control only; data connections
///   in passive mode also go through HTTP CONNECT)
fn ftp_connect_sync_with_proxy(
    ftp_url: &FtpUrl,
    proxy: Option<&ProxyConfig>,
    stop: &FtpInterrupt,
) -> Result<FtpStream, DownloadError> {
    ftp_connect_sync(ftp_url, proxy, false, stop)
}

/// 本次连接是否经代理隧道（命中 no_proxy 的主机直连，不算）。
fn connects_via_proxy(ftp_url: &FtpUrl, proxy: Option<&ProxyConfig>) -> bool {
    proxy
        .map(|p| {
            p.is_active()
                && !p.host.is_empty()
                && p.port > 0
                && !host_matches_no_proxy(&ftp_url.host, &p.no_proxy_list)
        })
        .unwrap_or(false)
}

/// [`ftp_connect_sync_with_proxy`] 的完整版：`prefer_epsv` 让直连的数据通道从
/// 一开始就走 EPSV（IPv6 控制连接本就强制 EPSV；代理路径不受影响）。
fn ftp_connect_sync(
    ftp_url: &FtpUrl,
    proxy: Option<&ProxyConfig>,
    prefer_epsv: bool,
    stop: &FtpInterrupt,
) -> Result<FtpStream, DownloadError> {
    stop.check()?;
    let timeout = Duration::from_secs(30);

    // 与 HTTP 路径一致：命中 no_proxy 的主机直连。
    let should_proxy = connects_via_proxy(ftp_url, proxy);

    let default_proxy = ProxyConfig::default();
    let mut stream = if should_proxy {
        let proxy = proxy.unwrap_or(&default_proxy);
        log_info!(
            "[ftp-connect] using {} proxy {}:{} for {}:{}",
            proxy.proxy_type.as_str(),
            proxy.host,
            proxy.port,
            ftp_url.host,
            ftp_url.port,
        );

        // Establish a TCP connection through the proxy
        let tcp = proxy_config::proxy_connect_sync(proxy, &ftp_url.host, ftp_url.port, timeout)?;
        // 代理握手完成后超时会被清除，这里重新设置，保证欢迎语/登录可超时。
        stop.watch(0, &tcp)?;
        set_control_timeouts(&tcp)?;

        // Build FtpStream from the pre-established (proxied) TCP connection
        let mut ftp = FtpStream::connect_with_stream(tcp)
            .map_err(|e| DownloadError::Other(format!("FTP connect_with_stream error: {}", e)))?;

        // Set passive_stream_builder so data connections also go through the proxy.
        // In passive mode, the FTP server tells us the data endpoint address.
        // We need to connect to that address through the proxy too.
        //
        // NAT 容忍：很多 NAT 后的 FTP 服务器在 PASV/EPSV 227 响应里报告的是
        // 私网/不可路由 IP（如 192.168.x.x）。标准客户端的做法是忽略 PASV 报告
        // 的 IP，复用控制连接的主机名，只采用 PASV 报告的端口。经代理隧道时若
        // 直接连服务器自报的 IP，代理往往无法到达，导致数据连接失败。这里改为
        // 复用控制主机 + PASV 端口，对齐标准 NAT 容忍行为。
        let proxy_clone = proxy.clone();
        let control_host = ftp_url.host.clone();
        ftp = ftp.passive_stream_builder(move |data_addr: std::net::SocketAddr| {
            let port = data_addr.port();
            proxy_config::proxy_connect_sync(
                &proxy_clone,
                &control_host,
                port,
                Duration::from_secs(30),
            )
            .map_err(|e| suppaftp::FtpError::ConnectionError(std::io::Error::other(e.to_string())))
        });

        ftp
    } else {
        // Direct connection (no proxy)
        // 依次尝试所有解析出的地址（双栈下首选地址不通时回落到另一族），并在读
        // 220 欢迎语之前就设好控制连接超时，避免静默服务器无限阻塞登录/探测。
        let addrs: Vec<std::net::SocketAddr> = {
            use std::net::ToSocketAddrs;
            (ftp_url.host.as_str(), ftp_url.port)
                .to_socket_addrs()
                .map_err(|e| DownloadError::Other(format!("DNS resolve error: {}", e)))?
                .collect()
        };
        if addrs.is_empty() {
            return Err(DownloadError::Other(
                "DNS returned no addresses".to_string(),
            ));
        }
        let mut last_err = None;
        let mut tcp = None;
        for sock_addr in addrs {
            stop.check()?;
            match std::net::TcpStream::connect_timeout(&sock_addr, timeout) {
                Ok(s) => {
                    tcp = Some(s);
                    break;
                }
                Err(e) => last_err = Some(e),
            }
        }
        let tcp = tcp.ok_or_else(|| {
            DownloadError::Other(format!(
                "FTP connect error: {}",
                last_err.map(|e| e.to_string()).unwrap_or_default()
            ))
        })?;
        stop.watch(0, &tcp)?;
        set_control_timeouts(&tcp)?;
        let mut ftp = FtpStream::connect_with_stream(tcp)
            .map_err(|e| DownloadError::Other(format!("FTP connect error: {}", e)))?;
        // IPv6 控制连接上 PASV 只能返回 IPv4 地址，服务器通常直接拒绝；RFC 2428 的
        // EPSV 只返回端口，与下面的 NAT 容忍（复用控制主机）天然契合。
        if prefer_epsv
            || ftp
                .get_ref()
                .peer_addr()
                .map(|a| a.is_ipv6())
                .unwrap_or(false)
        {
            ftp.set_mode(suppaftp::Mode::ExtendedPassive);
        }
        // NAT 容忍：很多 NAT 后的 FTP 服务器在 PASV 227 响应里报告私网/不可路由
        // IP（如 192.168.x.x）。开启该开关后 suppaftp 忽略 PASV 自报 IP，复用控制
        // 连接的主机 + PASV 端口建立数据连接，对齐标准客户端行为（代理路径已在
        // 上面的 passive_stream_builder 中做了等价处理；此处覆盖直连路径）。
        ftp.set_passive_nat_workaround(true);
        // 默认 builder 用无超时的 TcpStream::connect；换成带连接超时的版本，防止数据
        // 连接被防火墙静默丢包时线程长时间卡在 connect。
        ftp = ftp.passive_stream_builder(move |data_addr: std::net::SocketAddr| {
            std::net::TcpStream::connect_timeout(&data_addr, timeout)
                .map_err(suppaftp::FtpError::ConnectionError)
        });
        ftp
    };

    stream
        .login(&ftp_url.username, &ftp_url.password)
        .map_err(|e| DownloadError::Other(format!("FTP login error: {}", e)))?;

    stream
        .transfer_type(FileType::Binary)
        .map_err(|e| DownloadError::Other(format!("FTP set binary mode error: {}", e)))?;

    Ok(stream)
}

/// 被动模式建立阶段的失败（PASV 应答错误 / 数据连接建立失败），而非 RETR 本身被拒
/// （450/550 等）。只有前者值得换 EPSV 再试。
fn is_passive_setup_failure(e: &suppaftp::FtpError) -> bool {
    match e {
        suppaftp::FtpError::ConnectionError(_) | suppaftp::FtpError::BadResponse => true,
        suppaftp::FtpError::UnexpectedResponse(r) => {
            matches!(r.status.code(), 425 | 500..=504 | 522)
        }
        _ => false,
    }
}

/// 打开一条数据通道（`open` 通常是 `retr_as_stream`）。
///
/// IPv4 控制连接上的 PASV 路径失败（应答错误或数据连接建立失败）时，丢弃这条
/// 控制连接（数据命令可能已发出，应答流已不同步），重连后改用 EPSV 再试一次，
/// 成功则 `ftp` 替换为新连接。`rest_offset` 在新连接上重新发 REST。
///
/// 代理路径保持原样不回退：数据连接经代理隧道由 `passive_stream_builder` 建立，
/// EPSV 只换应答格式，解决不了隧道本身的可达性。IPv6 控制连接本就强制 EPSV。
fn open_data_with_epsv_fallback<R>(
    ftp: &mut FtpStream,
    ftp_url: &FtpUrl,
    proxy: Option<&ProxyConfig>,
    rest_offset: Option<usize>,
    stop: &FtpInterrupt,
    open: impl Fn(&mut FtpStream) -> suppaftp::FtpResult<R>,
) -> suppaftp::FtpResult<R> {
    let first = match open(ftp) {
        Ok(stream) => return Ok(stream),
        Err(e) => e,
    };
    let ipv4_control = ftp
        .get_ref()
        .peer_addr()
        .map(|a| a.is_ipv4())
        .unwrap_or(false);
    if connects_via_proxy(ftp_url, proxy) || !ipv4_control || !is_passive_setup_failure(&first) {
        return Err(first);
    }
    log_info!(
        "[ftp-connect] PASV data channel failed ({}), retrying with EPSV on a fresh control connection",
        first
    );
    let mut fresh = match ftp_connect_sync(ftp_url, proxy, true, stop) {
        Ok(f) => f,
        Err(e) => {
            log_info!("[ftp-connect] EPSV reconnect failed: {}", e);
            return Err(first);
        }
    };
    if let Some(offset) = rest_offset {
        fresh.resume_transfer(offset)?;
    }
    let stream = open(&mut fresh)?;
    *ftp = fresh;
    Ok(stream)
}

// ---------------------------------------------------------------------------
// Resolve FTP file info
// ---------------------------------------------------------------------------

const PROBE_MAX_RETRIES: u32 = 2;
const PROBE_RETRY_BASE_DELAY: Duration = Duration::from_secs(1);

/// 探测 FTP 文件信息（SIZE；`query_mtime` 为真时另发 `MDTM` 取服务器修改时间，
/// 结果以 IMF-fixdate 写入 `FileInfo::last_modified`，供「使用服务器文件时间」）。
pub async fn resolve_ftp_file_info(
    url: &str,
    proxy: &ProxyConfig,
    query_mtime: bool,
) -> Result<FileInfo, DownloadError> {
    resolve_ftp_with_cancel(url, proxy, query_mtime, &CancellationToken::new()).await
}

async fn resolve_ftp_with_cancel(
    url: &str,
    proxy: &ProxyConfig,
    query_mtime: bool,
    cancel: &CancellationToken,
) -> Result<FileInfo, DownloadError> {
    let ftp_url = parse_ftp_url(url)?;
    let mut last_err = None;
    for attempt in 0..PROBE_MAX_RETRIES {
        let fu = ftp_url.clone();
        let px = proxy.clone();
        let result = ftp_blocking(cancel, move |stop| {
            resolve_ftp_info_sync(&fu, &px, query_mtime, stop)
        })
        .await;

        match result {
            Ok(info) => return Ok(info),
            Err(DownloadError::Cancelled) => return Err(DownloadError::Cancelled),
            Err(e) => {
                log_info!(
                    "[ftp-resolve] attempt {}/{} failed: {}",
                    attempt + 1,
                    PROBE_MAX_RETRIES,
                    e
                );
                last_err = Some(e);
                if attempt + 1 < PROBE_MAX_RETRIES {
                    let delay = PROBE_RETRY_BASE_DELAY * 2u32.saturating_pow(attempt);
                    tokio::select! {
                        _ = cancel.cancelled() => return Err(DownloadError::Cancelled),
                        _ = tokio::time::sleep(delay) => {}
                    }
                }
            }
        }
    }
    Err(last_err.unwrap_or_else(|| DownloadError::Other("FTP probe failed".to_string())))
}

fn resolve_ftp_info_sync(
    ftp_url: &FtpUrl,
    proxy: &ProxyConfig,
    query_mtime: bool,
    stop: &FtpInterrupt,
) -> Result<FileInfo, DownloadError> {
    let proxy_opt = if proxy.is_active() { Some(proxy) } else { None };
    let mut ftp = ftp_connect_sync_with_proxy(ftp_url, proxy_opt, stop)?;

    let total_bytes = match ftp.size(&ftp_url.path) {
        Ok(size) => i64::try_from(size).map_err(std::io::Error::other)?,
        Err(e) => {
            log_info!("[ftp-resolve] SIZE failed: {}, assuming unknown", e);
            0
        }
    };

    // MDTM（RFC 3659）返回 UTC 时间。服务器不支持 / 拒绝时只记日志、留空，
    // 由完成期按「无服务器时间」处理，绝不影响下载本身。
    let last_modified = if query_mtime {
        match ftp.mdtm(&ftp_url.path) {
            Ok(time) => crate::downloader::format_http_date(time),
            Err(e) => {
                log_info!(
                    "[ftp-resolve] MDTM failed: {}, server file time unavailable",
                    e
                );
                String::new()
            }
        }
    } else {
        String::new()
    };

    let file_name = ftp_url.file_name();

    let supports_range = total_bytes > 0;

    if let Err(error) = ftp.quit() {
        tracing::debug!(%error, "FTP session shutdown did not receive QUIT acknowledgement");
    }

    log_info!(
        "[ftp-resolve] path={}, name={}, size={}, range={}, mtime={}",
        ftp_url.path,
        file_name,
        total_bytes,
        supports_range,
        last_modified
    );

    Ok(FileInfo {
        file_name,
        name_source: crate::naming::NameSource::UrlPath,
        html_attachment: false,
        total_bytes,
        supports_range,
        content_type: String::new(),
        etag: String::new(),
        last_modified,
        // FTP has no Content-Encoding concept.
        content_encoding_compressed: false,
        sha256: None,
    })
}

// ---------------------------------------------------------------------------
// FTP bandwidth probe
// ---------------------------------------------------------------------------

pub async fn probe_ftp_bandwidth(
    url: &str,
    cancel_token: &CancellationToken,
    proxy: &ProxyConfig,
) -> Option<f64> {
    sample_ftp_bandwidth(url, cancel_token, proxy, None).await
}

async fn sample_ftp_bandwidth(
    url: &str,
    cancel_token: &CancellationToken,
    proxy: &ProxyConfig,
    meter: Option<Received>,
) -> Option<f64> {
    const PROBE_BYTES: usize = 512 * 1024;
    let ftp_url = parse_ftp_url(url).ok()?;
    let proxy = proxy.clone();
    let result = ftp_blocking(cancel_token, move |stop| {
        let proxy = proxy.is_active().then_some(&proxy);
        let mut ftp = ftp_connect_sync_with_proxy(&ftp_url, proxy, stop)?;
        let start = std::time::Instant::now();
        let mut data = open_data_with_epsv_fallback(&mut ftp, &ftp_url, proxy, None, stop, |f| {
            f.retr_as_stream(&ftp_url.path)
        })
        .map_err(|error| DownloadError::Other(format!("FTP bandwidth RETR: {error}")))?;
        stop.watch(1, data.get_ref())?;
        data.get_ref()
            .set_read_timeout(Some(FTP_DATA_READ_TIMEOUT))?;
        let mut buf = [0; 64 * 1024];
        let mut total = 0;
        while total < PROBE_BYTES {
            stop.check()?;
            let limit = buf.len().min(PROBE_BYTES - total);
            let n = data.read(&mut buf[..limit])?;
            if n == 0 {
                break;
            }
            if let Some(meter) = &meter {
                meter.record(n);
            }
            total += n;
        }
        // This intentionally short sample never authorizes a file write.
        // Close both sockets rather than awaiting a reply to an aborted RETR.
        let elapsed = start.elapsed();
        Ok((elapsed.as_millis() >= 50 && total >= 1024)
            .then(|| total as f64 / elapsed.as_secs_f64()))
    })
    .await;
    match result {
        Ok(sample) => sample,
        Err(error) => {
            tracing::debug!(%error, "FTP bandwidth sample unavailable");
            None
        }
    }
}

// ---------------------------------------------------------------------------
// REST honouring verification (guards multi-segment correctness)
// ---------------------------------------------------------------------------

/// Only an exact one-byte suffix, EOF and a positive completion reply prove
/// the probe. They do not authorize a different RETR. A failed probe may
/// disable segmentation on a new output, never erase an existing checkpoint.
fn verify_ftp_rest_honoured_sync(
    ftp_url: &FtpUrl,
    proxy: Option<&ProxyConfig>,
    total_bytes: i64,
    stop: &FtpInterrupt,
    meter: Option<&Received>,
) -> Result<bool, DownloadError> {
    if total_bytes < 2 {
        return Ok(false);
    }
    let offset = usize::try_from(total_bytes - 1).map_err(std::io::Error::other)?;
    let mut ftp = ftp_connect_sync_with_proxy(ftp_url, proxy, stop)?;
    ftp.resume_transfer(offset)
        .map_err(|error| DownloadError::Other(format!("FTP REST probe: {error}")))?;
    let mut data =
        open_data_with_epsv_fallback(&mut ftp, ftp_url, proxy, Some(offset), stop, |f| {
            f.retr_as_stream(&ftp_url.path)
        })
        .map_err(|error| DownloadError::Other(format!("FTP RETR probe: {error}")))?;
    stop.watch(1, data.get_ref())?;
    data.get_ref()
        .set_read_timeout(Some(FTP_DATA_READ_TIMEOUT))?;
    let mut buf = [0; 2];
    let mut got = 0;
    while got < buf.len() {
        stop.check()?;
        let n = data.read(&mut buf[got..])?;
        if n == 0 {
            break;
        }
        if let Some(meter) = meter {
            meter.record(n);
        }
        got += n;
    }
    if got != 1 {
        return Ok(false);
    }
    stop.finish_data();
    ftp.finalize_retr_stream(data)
        .map_err(|error| DownloadError::Other(format!("FTP REST probe completion: {error}")))?;
    Ok(true)
}

async fn verify_ftp_rest_honoured(
    ftp_url: &FtpUrl,
    proxy: &ProxyConfig,
    total_bytes: i64,
    cancel: &CancellationToken,
    meter: Option<Received>,
) -> Result<bool, DownloadError> {
    let url = ftp_url.clone();
    let proxy = proxy.clone();
    ftp_blocking(cancel, move |stop| {
        let proxy = proxy.is_active().then_some(&proxy);
        verify_ftp_rest_honoured_sync(&url, proxy, total_bytes, stop, meter.as_ref())
    })
    .await
}

// ---------------------------------------------------------------------------
// Entry point
// ---------------------------------------------------------------------------

pub async fn run_ftp_download(params: DownloadParams) {
    let task_id_log = params.task_id.clone();
    let result = match run_ftp_download_inner(&params).await {
        Ok((total, file_name, landed, version)) => {
            match crate::downloader::finalize_landed(
                &params,
                crate::intercept::ProtocolKind::Ftp,
                Some(landed),
                Some(version),
            )
            .await
            {
                Ok(replaced) => {
                    let (file_name, total) = replaced.unwrap_or((file_name, total));
                    params
                        .db
                        .complete_transfer(&params.task_id, total)
                        .await
                        .map(|bytes| (bytes, file_name))
                        .map_err(DownloadError::Db)
                }
                Err(e) => Err(e),
            }
        }
        Err(error) => Err(error),
    };

    match result {
        Ok((total, file_name)) => {
            log_info!(
                "[ftp-download] task {} completed, total={} bytes",
                task_id_log,
                total
            );
            if params
                .progress_tx
                .send(ProgressUpdate {
                    task_id: params.task_id,
                    downloaded_bytes: total,
                    total_bytes: total,
                    status: 3,
                    error_message: String::new(),
                    file_name,
                    segment_details: None,
                    ..Default::default()
                })
                .await
                .is_err()
            {
                tracing::debug!("FTP progress receiver closed");
            }
        }
        Err(DownloadError::Cancelled) => {
            log_info!("[ftp-download] task {} cancelled", task_id_log);
        }
        Err(e) => {
            let msg = e.to_string();
            crate::logger::report_error("ftp-download", "run task", &e);
            if let Err(db_error) = params.db.update_task_status(&params.task_id, 4, &msg).await {
                crate::logger::report_error(
                    "ftp-download",
                    "persist terminal error status",
                    &db_error,
                );
                return;
            }

            // Preserve actual progress from DB so the UI doesn't jump back to 0%.
            let (dl, total) = match params.db.load_task_by_id(&params.task_id).await {
                Ok(Some(t)) => (t.downloaded_bytes, t.total_bytes),
                other => {
                    crate::log_warn!(
                        "[ftp-download] task {} warning: failed to read progress from DB: {:?}",
                        task_id_log,
                        other.err()
                    );
                    (0, 0)
                }
            };
            if params
                .progress_tx
                .send(ProgressUpdate {
                    task_id: params.task_id,
                    downloaded_bytes: dl,
                    total_bytes: total,
                    status: 4,
                    error_message: msg,
                    file_name: String::new(),
                    segment_details: None,
                    ..Default::default()
                })
                .await
                .is_err()
            {
                tracing::debug!("FTP progress receiver closed");
            }
        }
    }
}

async fn compute_ftp_segments(p: &DownloadParams, info: &FileInfo) -> i32 {
    use crate::segment_advisor::{AdvisorInput, advise_static, advise_with_bandwidth};

    let advisor_input = AdvisorInput {
        total_bytes: info.total_bytes,
        supports_range: info.supports_range,
    };

    let static_advice = advise_static(&advisor_input);
    log_info!(
        "[ftp-download] task {} static advice: segments={}, reason={}",
        p.task_id,
        static_advice.segments,
        static_advice.reason
    );

    let result = if static_advice.segments > 1 {
        match sample_ftp_bandwidth(
            &p.url,
            &p.cancel_token,
            &p.proxy_config,
            p.db.received_meter().cloned(),
        )
        .await
        {
            Some(bw) => {
                let bw_advice = advise_with_bandwidth(&advisor_input, bw);
                log_info!(
                    "[ftp-download] task {} bandwidth: {:.1} KB/s → segments={}",
                    p.task_id,
                    bw / 1024.0,
                    bw_advice.segments
                );
                bw_advice.segments
            }
            None => static_advice.segments,
        }
    } else {
        static_advice.segments
    };

    // Auto 模式最大连接数上限（与 HTTP 一致的全局语义，<=0 = 不限）。
    let result = if p.auto_max_connections > 0 {
        result.min(p.auto_max_connections)
    } else {
        result
    };

    if let Err(e) = p.db.update_task_segments(&p.task_id, result).await {
        log_info!(
            "[ftp-download] task {} failed to persist segment count: {}",
            p.task_id,
            e
        );
    }

    result
}

async fn ftp_stage_len(path: &Path) -> std::io::Result<Option<i64>> {
    match tokio::fs::symlink_metadata(path).await {
        Ok(metadata) if metadata.is_file() => Ok(Some(
            i64::try_from(metadata.len()).map_err(std::io::Error::other)?,
        )),
        Ok(_) => Err(std::io::Error::other("FTP stage is not a regular file")),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

struct FtpPrior {
    downloaded: i64,
    segments: usize,
    single: bool,
    complete_layout: bool,
}

struct FtpStage {
    path: PathBuf,
    guard: TempFileGuard,
}

impl FtpStage {
    async fn acquire(path: PathBuf, task: &str) -> Result<Self, DownloadError> {
        let guard = TempFileGuard::acquire(&path, task).await?;
        Ok(Self { path, guard })
    }

    async fn independent(base: &Path, task: &str) -> Result<Self, DownloadError> {
        let name = format!(".ftp-{}{TEMP_EXT}", uuid::Uuid::new_v4());
        Self::acquire(base.with_file_name(name), task).await
    }
}

type FtpIdentity = (u64, u64);

#[derive(serde::Serialize, serde::Deserialize)]
struct FtpReceipt {
    base: String,
    member: String,
    directory: FtpIdentity,
    object: FtpIdentity,
    total: i64,
    committed: i64,
    digest: [u8; 32],
}

impl FtpReceipt {
    async fn load(
        db: &Db,
        task: &str,
        base: &Path,
        total: i64,
        committed: i64,
    ) -> Result<Option<Self>, DownloadError> {
        let Some(raw) = db.ftp_checkpoint(task).await? else {
            return Ok(None);
        };
        let receipt: Self = raw
            .strip_prefix("ftp-v1:")
            .and_then(|json| serde_json::from_str(json).ok())
            .ok_or(DownloadError::UnverifiedSource)?;
        if receipt.base != output::file_name(base)?
            || receipt.total != total
            || receipt.committed != committed
            || !(1..=total).contains(&committed)
            || (receipt.member != receipt.base
                && !receipt
                    .member
                    .strip_prefix(".ftp-")
                    .and_then(|s| s.strip_suffix(TEMP_EXT))
                    .is_some_and(|id| uuid::Uuid::parse_str(id).is_ok()))
        {
            return Err(DownloadError::UnverifiedSource);
        }
        Ok(Some(receipt))
    }

    fn identity(path: &Path, file: &std::fs::File) -> std::io::Result<(FtpIdentity, FtpIdentity)> {
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let dir = fluxdown_storage_guard::open_directory(parent)?;
        Ok((
            fluxdown_storage_guard::identity(&dir)?,
            fluxdown_storage_guard::single_identity(file)?,
        ))
    }

    fn matches(&self, path: &Path, file: &std::fs::File) -> Result<(), DownloadError> {
        if Self::identity(path, file)? != (self.directory, self.object) {
            return Err(DownloadError::UnverifiedSource);
        }
        Ok(())
    }
}

async fn ftp_member(
    db: &Db,
    task: &str,
    base: &Path,
    total: i64,
    committed: i64,
) -> Result<(PathBuf, Option<i64>, Option<FtpReceipt>), DownloadError> {
    let receipt = FtpReceipt::load(db, task, base, total, committed).await?;
    let path = match &receipt {
        Some(proof) => base.with_file_name(&proof.member),
        None => base.to_owned(),
    };
    let len = ftp_stage_len(&path).await?;
    if receipt.is_some() && len.is_none_or(|n| n < committed) {
        return Err(DownloadError::UnverifiedSource);
    }
    Ok((path, len, receipt))
}

// SIZE and MDTM are not representation identifiers. Check before replacing
// the old total or choosing a mode, including on a restart without is_resume.
async fn ftp_prior(
    db: &Db,
    task_id: &str,
    stage: &Path,
    total: i64,
) -> Result<FtpPrior, DownloadError> {
    let changed = db.task_source_changed(task_id).await?;
    let task = db
        .load_task_by_id(task_id)
        .await?
        .ok_or(DownloadError::UnverifiedSource)?;
    let segments = db.load_segments(task_id).await?;
    let (_, len, receipt) = ftp_member(db, task_id, stage, total, task.downloaded_bytes).await?;
    if db.staging().is_some()
        && len.is_none()
        && (task.downloaded_bytes != 0 || !segments.is_empty())
    {
        return Err(DownloadError::UnverifiedSource);
    }
    if changed {
        if len.is_some() || task.downloaded_bytes != 0 || !segments.is_empty() {
            return Err(DownloadError::UnverifiedSource);
        }
        db.accept_fresh_ftp_source(task_id, total).await?;
    } else if (len.is_some() || !segments.is_empty()) && (total <= 0 || task.total_bytes != total) {
        return Err(DownloadError::UnverifiedSource);
    }
    let single = len.is_some() && segments.is_empty();
    if single
        && receipt.is_none()
        && (task.downloaded_bytes <= 0 || len != Some(task.downloaded_bytes))
    {
        return Err(DownloadError::UnverifiedSource);
    }
    Ok(FtpPrior {
        downloaded: task.downloaded_bytes,
        segments: segments.len(),
        single,
        complete_layout: !segments.is_empty()
            && segments.iter().all(|s| {
                s.end_byte
                    .checked_sub(s.start_byte)
                    .and_then(|n| n.checked_add(1))
                    == Some(s.downloaded_bytes)
            }),
    })
}

async fn run_ftp_download_inner(
    p: &DownloadParams,
) -> Result<
    (
        i64,
        String,
        Arc<Path>,
        crate::file_hash::PersistentFileVersion,
    ),
    DownloadError,
> {
    log_info!("[ftp-download] task {} starting", p.task_id);

    // Transition to status=5 (preparing) — probing FTP server, resolving file info
    p.db.update_task_status(&p.task_id, 5, "").await?;
    if p.progress_tx
        .send(ProgressUpdate {
            task_id: p.task_id.clone(),
            downloaded_bytes: 0,
            total_bytes: 0,
            status: 5,
            error_message: String::new(),
            file_name: p.file_name.clone(),
            segment_details: None,
            ..Default::default()
        })
        .await
        .is_err()
    {
        tracing::debug!("FTP progress receiver closed");
    }

    let info = resolve_ftp_with_cancel(&p.url, &p.proxy_config, p.use_server_time, &p.cancel_token)
        .await?;
    log_info!(
        "[ftp-download] task {} resolved: name={}, size={}, range={}",
        p.task_id,
        info.file_name,
        info.total_bytes,
        info.supports_range
    );

    let mut requested_segments = p.segment_count;
    let mut connection_cap = p.connection_cap;
    if crate::intercept::wants(
        p.interceptor.as_ref(),
        crate::intercept::InterceptStage::Probed,
    ) {
        let task_ctx = crate::intercept::ctx::task_ctx(p, crate::intercept::ProtocolKind::Ftp);
        let notes = crate::intercept::ActivityNotes::of(p);
        let decision = crate::intercept::drive::run_probed(
            p.interceptor.as_ref(),
            &notes,
            &p.cancel_token,
            &task_ctx,
            crate::intercept::patch::request_snapshot(&p.url, &p.spec, &p.run_meta),
            crate::intercept::ctx::ConnectionsCtx {
                segments: p.segment_count,
                max_connections: p.connection_cap,
                auto_max_connections: p.auto_max_connections,
            },
            crate::intercept::ctx::ProbeCtx {
                total_bytes: info.total_bytes,
                supports_range: info.supports_range,
                file_name: info.file_name.clone(),
                content_type: String::new(),
                etag: String::new(),
                last_modified: info.last_modified.clone(),
            },
        )
        .await?;
        requested_segments = decision.segments.unwrap_or(requested_segments);
        connection_cap = decision.max_connections.unwrap_or(connection_cap);
    }

    // p.file_name 来自外部（aria2 out、云端下发、接管请求等），与 HTTP/HLS 一致地清洗，
    // 否则 save_dir.join 可被 `..`/绝对路径带出保存目录。
    let auto_name = if p.file_name.is_empty() {
        info.file_name.clone()
    } else {
        sanitize_filename(&p.file_name)
    };

    let save_dir = PathBuf::from(&p.save_dir);
    // 文件名由 DownloadManager 在 do_start_task 同步段统一决策（含 dedup 和
    // 兄弟任务预订协调），FTP downloader 内不再做名称变更——保留
    // p.file_name 即可，仅当为空时（兜底）使用 probe 结果。
    let actual_name = auto_name.clone();

    if p.cancel_token.is_cancelled() {
        return Err(DownloadError::Cancelled);
    }
    let dest_path = save_dir.join(&actual_name);
    let temp_path = p.db.stage_path(
        &p.task_id,
        PathBuf::from(format!("{}{}", dest_path.display(), TEMP_EXT)),
    )?;
    let prior = ftp_prior(&p.db, &p.task_id, &temp_path, info.total_bytes).await?;

    p.db.update_task_file_info(&p.task_id, &actual_name, info.total_bytes)
        .await?;

    // 早期取消检查：probe 完成后、创建文件之前检测 pause/delete，
    // 防止已取消的任务仍然在磁盘上创建临时文件。
    if p.cancel_token.is_cancelled() {
        return Err(DownloadError::Cancelled);
    }

    p.db.update_task_status(&p.task_id, 1, "").await?;

    // For resume tasks, send persisted downloaded bytes as baseline so speed
    // smoothing won't misinterpret resumed bytes as fresh transfer rate.
    let initial_downloaded = if p.is_resume {
        prior.downloaded.max(0)
    } else {
        0
    };

    if p.progress_tx
        .send(ProgressUpdate {
            download_baseline: Some(initial_downloaded),
            file_name: actual_name.clone(),
            ..ftp_progress(&p.db, &p.task_id, initial_downloaded, info.total_bytes)
        })
        .await
        .is_err()
    {
        tracing::debug!("FTP progress receiver closed");
    }

    // A connection cap changes concurrency, not ownership of a saved layout.
    let parallelism =
        crate::intercept::cap_connections(MAX_CONCURRENT_FTP_CONNECTIONS, connection_cap);
    let segments = if prior.segments > 0 {
        i32::try_from(prior.segments).map_err(std::io::Error::other)?
    } else if prior.single || info.total_bytes > MAX_FTP_RESTART_WINDOW * parallelism as i64 {
        1
    } else {
        let requested = if requested_segments <= 0 {
            compute_ftp_segments(p, &info).await
        } else {
            requested_segments
        };
        fresh_ftp_segments(info.total_bytes, requested, parallelism)
    };
    let ftp_url = parse_ftp_url(&p.url)?;
    let mut use_segments =
        prior.segments > 0 || (info.supports_range && info.total_bytes > 1_048_576 && segments > 1);
    let needs_restart = prior.single
        && prior.downloaded < info.total_bytes
        && info.total_bytes - prior.downloaded <= MAX_FTP_RESTART_WINDOW;
    let merged = prior.segments > 0 && info.total_bytes > MAX_FTP_RESTART_WINDOW;
    if (use_segments && !merged && !prior.complete_layout) || needs_restart {
        let verified = verify_ftp_rest_honoured(
            &ftp_url,
            &p.proxy_config,
            info.total_bytes,
            &p.cancel_token,
            p.db.received_meter().cloned(),
        )
        .await;
        let honoured = match verified {
            Ok(honoured) => honoured,
            Err(DownloadError::Cancelled) => return Err(DownloadError::Cancelled),
            Err(error) => {
                tracing::debug!(%error, "FTP REST verification unavailable");
                false
            }
        };
        if !honoured {
            if prior.single || prior.segments > 0 {
                return Err(DownloadError::UnverifiedSource);
            }
            use_segments = false;
        }
    }

    log_info!(
        "[ftp-download] task {} mode={}, segments={}",
        p.task_id,
        if use_segments {
            "multi-segment"
        } else {
            "single"
        },
        segments,
    );

    let tracker = TransferTracker::new();

    let writer = if use_segments {
        let outcome = ftp_download_multi_segment(
            &p.task_id,
            &ftp_url,
            &temp_path,
            info.total_bytes,
            segments,
            &p.db,
            &p.progress_tx,
            &p.cancel_token,
            &p.speed_limiter,
            &p.proxy_config,
            &tracker,
            &p.sink,
            p.spawn_gen,
            parallelism,
        )
        .await;
        // 暂停终态帧读 tasks.downloaded_bytes：退出前按已落库分段对齐（同 HTTP 多段）。
        if matches!(outcome, Err(DownloadError::Cancelled))
            && let Err(error) =
                p.db.sync_task_progress_from_segments(&p.task_id, p.spawn_gen)
                    .await
        {
            crate::logger::report_warning("ftp-download", "sync paused progress", &error);
        }
        outcome?
    } else {
        // A retry must reacquire the same persisted boundary, never file length.
        let mut attempts = 0u32;
        loop {
            match ftp_download_single(
                &p.task_id,
                &ftp_url,
                &temp_path,
                info.total_bytes,
                prior.single,
                &p.db,
                &p.progress_tx,
                &p.cancel_token,
                &p.speed_limiter,
                &p.proxy_config,
                &tracker,
            )
            .await
            {
                Ok(guard) => break guard,
                Err(
                    error @ (DownloadError::Cancelled
                    | DownloadError::UnverifiedSource
                    | DownloadError::Db(_)),
                ) => return Err(error),
                Err(e) => {
                    attempts += 1;
                    if attempts >= MAX_RETRIES {
                        return Err(e);
                    }
                    log_info!(
                        "[ftp-download] task {} single-thread attempt {}/{} failed: {}",
                        p.task_id,
                        attempts,
                        MAX_RETRIES,
                        e
                    );
                    if let Err(journal_error) = crate::task_activity::record(
                        &p.db,
                        p.sink.as_ref(),
                        &p.task_id,
                        "retry",
                        format!("FTP 单流第 {attempts}/{MAX_RETRIES} 次尝试失败，即将重试：{e}"),
                        None,
                    )
                    .await
                    {
                        crate::log_error!(
                            "[task-activity] failed to persist retry: {}",
                            journal_error
                        );
                    }
                    let delay = RETRY_BASE_DELAY * 2u32.saturating_pow(attempts - 1);
                    tokio::select! {
                        _ = p.cancel_token.cancelled() => return Err(DownloadError::Cancelled),
                        _ = tokio::time::sleep(delay) => {}
                    }
                }
            }
        }
    };

    if p.cancel_token.is_cancelled() {
        return Err(DownloadError::Cancelled);
    }
    // Keep the actual writer reservation through publication. Identity failure
    // here must not be retried as a new transfer against the replacement.
    let _local_work = crate::transfer_activity::LocalWorkGuard::new(p.sink.clone());
    let stage = pin_ftp_stage(&writer.guard, &writer.path).await?;
    let actual_total = i64::try_from(stage.len()).map_err(std::io::Error::other)?;
    if info.total_bytes > 0 {
        if use_segments {
            let segs = p.db.load_segments(&p.task_id).await?;
            let seg_total: i64 = segs.iter().map(|s| s.downloaded_bytes).sum();
            if seg_total != info.total_bytes {
                return Err(DownloadError::Other(format!(
                    "FTP segment integrity failed: DB sum={} bytes, expected {} bytes",
                    seg_total, info.total_bytes
                )));
            }
        }
        if actual_total != info.total_bytes {
            return Err(DownloadError::Other(format!(
                "FTP size mismatch: expected {} bytes, got {} bytes",
                info.total_bytes, actual_total
            )));
        }
    }

    let publication = ReusePublication::lock(&p.db).await;
    let (chosen, version) = crate::downloader::install_output(
        p,
        &publication,
        &writer.path,
        (&actual_name, &actual_name),
        stage,
        p.use_server_time.then_some(info.last_modified.as_str()),
        (false, None),
    )
    .await?;
    let landed = publication.protect_intermediate(save_dir.join(&chosen));
    Ok((actual_total, chosen, landed, version))
}

// ---------------------------------------------------------------------------
// Single-thread FTP download
// ---------------------------------------------------------------------------

async fn pin_ftp_stage(
    writer: &TempFileGuard,
    path: &Path,
) -> std::io::Result<crate::file_hash::VerifiedFile> {
    let writer = writer.clone();
    let path = path.to_owned();
    tokio::task::spawn_blocking(move || {
        let stage =
            crate::file_hash::VerifiedFile::capture(&path).map_err(std::io::Error::other)?;
        writer.verify_file(&path, stage.handle())?;
        Ok(stage)
    })
    .await?
}

const MAX_RETRIES: u32 = 3;
const RETRY_BASE_DELAY: Duration = Duration::from_secs(2);
// Nonzero REST has no equivalent of Content-Range. Quarantine no more than
// this per connection; larger windows count from byte zero instead.
const MAX_FTP_RESTART_WINDOW: i64 = 8 * 1024 * 1024;

/// Maximum consecutive read timeouts before aborting the FTP reader.
/// Prevents infinite retry loops when set_read_timeout silently fails
/// or the server stops sending data without closing the connection.
const MAX_CONSECUTIVE_TIMEOUTS: u32 = 3;

/// Maximum simultaneous FTP connections for multi-segment downloads.
/// Most FTP servers limit 5-10 connections per IP; exceeding this causes
/// connection refusals and potential IP bans.
const MAX_CONCURRENT_FTP_CONNECTIONS: usize = 4;

// An unbounded restart would have to count from zero. Never create a layout
// that turns one large download into several full reads of the same object.
fn fresh_ftp_segments(total: i64, requested: i32, parallelism: usize) -> i32 {
    let count = i64::from(requested).clamp(
        1,
        total
            .max(1)
            .min(parallelism.clamp(1, MAX_CONCURRENT_FTP_CONNECTIONS) as i64),
    );
    let largest_window = total / count + total % count;
    if largest_window > MAX_FTP_RESTART_WINDOW {
        1
    } else {
        count as i32
    }
}

#[derive(Clone, Copy)]
struct FtpWindow {
    index: i32,
    start: i64,
    end: i64, // exclusive; end == total == 0 only for unknown-size single streams
    total: i64,
}

#[allow(clippy::too_many_arguments)]
fn read_ftp_window(
    url: &FtpUrl,
    proxy: &ProxyConfig,
    window: FtpWindow,
    tracker: &TransferTracker,
    meter: Option<&Received>,
    tx: &mpsc::Sender<FtpChunk>,
    stop: &FtpInterrupt,
) -> Result<(), DownloadError> {
    let FtpWindow {
        index,
        start,
        end,
        total,
    } = window;
    if start < 0 || end > total || (start >= end && (start != 0 || total != 0)) {
        return Err(DownloadError::UnverifiedSource);
    }
    let proxy = proxy.is_active().then_some(proxy);
    let mut ftp = ftp_connect_sync_with_proxy(url, proxy, stop)?;
    let restart = start != 0 && end - start <= MAX_FTP_RESTART_WINDOW;
    let offset = if restart {
        let offset = usize::try_from(start).map_err(std::io::Error::other)?;
        stop.check()?;
        match ftp.resume_transfer(offset) {
            Ok(()) => Some(offset),
            Err(suppaftp::FtpError::UnexpectedResponse(reply))
                if (500..=504).contains(&reply.status.code()) =>
            {
                return Err(DownloadError::UnverifiedSource);
            }
            Err(error) => return Err(DownloadError::Other(format!("FTP REST error: {error}"))),
        }
    } else {
        None
    };
    stop.check()?;
    let mut data = open_data_with_epsv_fallback(&mut ftp, url, proxy, offset, stop, |f| {
        f.retr_as_stream(&url.path)
    })
    .map_err(|error| DownloadError::Other(format!("FTP RETR error: {error}")))?;
    stop.watch(1, data.get_ref())?;
    data.get_ref()
        .set_read_timeout(Some(FTP_DATA_READ_TIMEOUT))?;

    let mut held = restart.then(|| Vec::with_capacity((end - start) as usize));
    let mut at = if restart { start } else { 0 };
    let mut buf = [0; 64 * 1024];
    let mut timeouts = 0;
    loop {
        stop.check()?;
        // Split reads at every window boundary. A REST for a middle member
        // still owes the *whole suffix*, followed by EOF, not just this span.
        let remaining = if total == 0 {
            buf.len() as i64
        } else if at < start {
            start - at
        } else if at < end {
            end - at
        } else {
            (total - at).max(1)
        };
        let limit = remaining.min(buf.len() as i64) as usize;
        let read = {
            let _transfer = tracker.start(index);
            data.read(&mut buf[..limit])
        };
        let n = match read {
            Ok(0) => break,
            Ok(n) => n,
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock
                ) =>
            {
                timeouts += 1;
                if timeouts >= MAX_CONSECUTIVE_TIMEOUTS {
                    return Err(error.into());
                }
                continue;
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error.into()),
        };
        timeouts = 0;
        let chunk = if at < start || (total != 0 && at >= end) {
            FtpChunk::Account(n)
        } else if let Some(held) = &mut held {
            held.extend_from_slice(&buf[..n]);
            FtpChunk::Account(n)
        } else {
            FtpChunk::Stream(buf[..n].to_vec())
        };
        queue_chunk(tx, meter, chunk)?;
        if total != 0 && at == total {
            return Err(DownloadError::UnverifiedSource);
        }
        at = at
            .checked_add(n as i64)
            .ok_or(DownloadError::UnverifiedSource)?;
    }
    stop.check()?;
    if total != 0 && at != total {
        return Err(DownloadError::Other(if at == 0 {
            format!("FTP server sent no data for a file declared as {total} bytes")
        } else {
            format!("FTP RETR ended at {at}, expected EOF at {total}")
        }));
    }
    stop.finish_data();
    ftp.finalize_retr_stream(data).map_err(|error| {
        DownloadError::Other(format!("FTP transfer did not complete cleanly: {error}"))
    })?;
    stop.check()?;
    if let Some(bytes) = held {
        queue_chunk(tx, meter, FtpChunk::Verified(bytes))?;
    }
    Ok(())
}

async fn send_ftp_progress(
    tx: &mpsc::Sender<ProgressUpdate>,
    cancel: &CancellationToken,
    update: ProgressUpdate,
) -> Result<(), DownloadError> {
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(DownloadError::Cancelled),
        sent = tx.send(update) => sent.map_err(|_| DownloadError::Cancelled),
    }
}

type FtpRow = (i32, i64, i64, i64); // index, first, last, committed

struct FtpPrefix<'a> {
    db: &'a Db,
    task: &'a str,
    base: &'a Path,
    total: i64,
    committed: i64,
    hash: Sha256,
}

impl FtpPrefix<'_> {
    async fn persist(
        &mut self,
        writer: &mut BufWriter<File>,
        guard: &TempFileGuard,
        path: &Path,
        downloaded: i64,
        layout: Option<(i64, &[FtpRow])>,
        cancel: Option<&CancellationToken>,
    ) -> Result<(), DownloadError> {
        sync_ftp_writer(writer, guard, path, downloaded).await?;
        if self.total == 0 {
            self.db.update_task_progress(self.task, downloaded).await?;
            return Ok(());
        }
        let pinned = pin_ftp_stage(guard, path).await?;
        if pinned.len() != downloaded as u64 {
            return Err(DownloadError::UnverifiedSource);
        }
        let (directory, object) = FtpReceipt::identity(path, pinned.handle())?;
        let proof = FtpReceipt {
            base: output::file_name(self.base)?.to_owned(),
            member: output::file_name(path)?.to_owned(),
            directory,
            object,
            total: self.total,
            committed: downloaded,
            digest: self.hash.clone().finalize().into(),
        };
        let json = serde_json::to_string(&proof).map_err(std::io::Error::other)?;
        if cancel.is_some_and(CancellationToken::is_cancelled) {
            return Err(DownloadError::Cancelled);
        }
        self.db
            .commit_ftp_checkpoint(
                self.task,
                downloaded,
                self.total,
                &format!("ftp-v1:{json}"),
                layout,
            )
            .await?;
        self.committed = downloaded;
        Ok(())
    }
}

// The legacy member is read-only. Overlay each of its committed intervals
// onto the incoming block; only holes in the new member take network bytes.
struct FtpMerge<'a> {
    rows: &'a [FtpRow],
    row: usize,
    source: Option<File>,
    source_at: i64,
    added: i64,
}

impl FtpMerge<'_> {
    async fn overlay(&mut self, at: i64, bytes: &mut [u8]) -> Result<(), DownloadError> {
        use tokio::io::AsyncReadExt;
        let until = at + bytes.len() as i64;
        self.added += bytes.len() as i64;
        while let Some(&(_, start, end, saved)) = self.rows.get(self.row) {
            let left = at.max(start);
            let right = until.min(start + saved);
            if left < right {
                let source = self
                    .source
                    .as_mut()
                    .ok_or(DownloadError::UnverifiedSource)?;
                if self.source_at != left {
                    source.seek(std::io::SeekFrom::Start(left as u64)).await?;
                }
                source
                    .read_exact(&mut bytes[(left - at) as usize..(right - at) as usize])
                    .await?;
                self.source_at = right;
                self.added -= right - left;
            }
            if end >= until {
                break;
            }
            self.row += 1;
        }
        Ok(())
    }
}

// Every exit closes the bounded queue and joins the real reader. Only the
// counted-from-zero single stream may commit strict prefixes before the join.
#[allow(clippy::too_many_arguments)]
async fn receive_ftp_window(
    guard: &TempFileGuard,
    dest: &Path,
    file: &mut Option<BufWriter<File>>,
    written: &mut i64,
    mut prefix: Option<&mut FtpPrefix<'_>>,
    mut merge: Option<&mut FtpMerge<'_>>,
    window: FtpWindow,
    url: &FtpUrl,
    proxy: &ProxyConfig,
    tracker: &TransferTracker,
    meter: Option<Received>,
    limiter: &SpeedLimiter,
    cancel: &CancellationToken,
    progress_tx: &mpsc::Sender<ProgressUpdate>,
    mut progress: impl FnMut(i64) -> ProgressUpdate,
) -> Result<(), DownloadError> {
    let (tx, mut rx) = mpsc::channel(4);
    let reader_stop = cancel.child_token();
    let url = url.clone();
    let proxy = proxy.clone();
    let tracker = tracker.clone();
    let reader = ftp_blocking(&reader_stop, move |stop| {
        read_ftp_window(&url, &proxy, window, &tracker, meter.as_ref(), &tx, stop)
    });
    let writer = async {
        let mut last_report = std::time::Instant::now();
        let mut last_sync = tokio::time::Instant::now();
        let result = async {
            loop {
                let downloaded = window.start + *written;
                let dirty = prefix.as_ref().is_some_and(|p| {
                    merge.is_none() && downloaded > p.committed && downloaded < p.total
                });
                let deadline = last_sync + Duration::from_secs(2);
                let chunk = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Err(DownloadError::Cancelled),
                    _ = tokio::time::sleep_until(deadline), if dirty => {
                        let state = prefix.as_deref_mut().ok_or(DownloadError::UnverifiedSource)?;
                        let writer = file.as_mut().ok_or(DownloadError::UnverifiedSource)?;
                        state.persist(writer, guard, dest, downloaded, None, Some(cancel)).await?;
                        last_sync = tokio::time::Instant::now();
                        continue;
                    }
                    chunk = rx.recv() => match chunk { Some(chunk) => chunk, None => break },
                };
                let (bytes, mut charge) = match chunk {
                    FtpChunk::Account(n) => (None, n as u64),
                    FtpChunk::Stream(bytes) => {
                        let n = bytes.len();
                        (Some(bytes), n as u64)
                    }
                    FtpChunk::Verified(bytes) => (Some(bytes), 0),
                };
                while charge != 0 {
                    charge -= tokio::select! {
                        biased;
                        _ = cancel.cancelled() => return Err(DownloadError::Cancelled),
                        allowed = limiter.consume(charge) => allowed,
                    };
                }
                if let Some(mut bytes) = bytes {
                    if let Some(layout) = merge.as_deref_mut() {
                        layout.overlay(*written, &mut bytes).await?;
                    }
                    let writer = match file {
                        Some(writer) => writer,
                        None => file.insert(BufWriter::with_capacity(
                            BUF_WRITER_CAPACITY,
                            guard.open_writer(dest, WriteMode::Create).await?,
                        )),
                    };
                    writer.write_all(&bytes).await?;
                    *written += bytes.len() as i64;
                    if let Some(state) = prefix.as_deref_mut() {
                        state.hash.update(&bytes);
                        let downloaded = window.start + *written;
                        if merge.is_none()
                            && downloaded < state.total
                            && downloaded - state.committed >= 1024 * 1024
                        {
                            state
                                .persist(writer, guard, dest, downloaded, None, Some(cancel))
                                .await?;
                            last_sync = tokio::time::Instant::now();
                        }
                    }
                }
                if last_report.elapsed().as_millis() >= 200 {
                    let added = merge.as_ref().map_or(*written, |layout| layout.added);
                    send_ftp_progress(progress_tx, cancel, progress(added)).await?;
                    last_report = std::time::Instant::now();
                }
            }
            Ok::<(), DownloadError>(())
        }
        .await;
        rx.close();
        if result.is_err() {
            reader_stop.cancel();
        }
        result
    };
    let (reader, writer) = tokio::join!(reader, writer);
    if let Err(error) = writer {
        if let Err(reader_error) = reader
            && !matches!(reader_error, DownloadError::Cancelled)
        {
            crate::logger::report_warning(
                "ftp-download",
                "stop reader after writer failure",
                &reader_error,
            );
        }
        return Err(error);
    }
    reader?;
    if cancel.is_cancelled() {
        return Err(DownloadError::Cancelled);
    }
    if window.total != 0 && *written != window.end - window.start {
        return Err(DownloadError::UnverifiedSource);
    }
    Ok(())
}

async fn sync_ftp_writer(
    writer: &mut BufWriter<File>,
    guard: &TempFileGuard,
    path: &Path,
    expected_len: i64,
) -> Result<(), DownloadError> {
    writer.flush().await?;
    writer.get_ref().sync_data().await?;
    // Siblings may still be writing disjoint ranges. Recheck the guarded
    // object and length here; pin its immutable version only after all exit.
    let current = guard.open_writer(path, WriteMode::Existing).await?;
    if current.metadata().await?.len() != expected_len as u64 {
        return Err(DownloadError::UnverifiedSource);
    }
    Ok(())
}

async fn resume_ftp_prefix(
    stage: FtpStage,
    prefix: &mut FtpPrefix<'_>,
    proof: Option<&FtpReceipt>,
    cancel: &CancellationToken,
) -> Result<(FtpStage, BufWriter<File>), DownloadError> {
    use tokio::io::AsyncReadExt;
    let pinned = pin_ftp_stage(&stage.guard, &stage.path).await?;
    let n = prefix.committed as u64;
    if let Some(receipt) = proof {
        receipt.matches(&stage.path, pinned.handle())?;
    } else if pinned.len() != n {
        return Err(DownloadError::UnverifiedSource);
    }
    fluxdown_storage_guard::single_identity(pinned.handle())?;
    let mut source = File::from_std(pinned.handle().try_clone()?);
    let mut buf = vec![0; 128 * 1024];
    let mut remaining = n;
    while remaining > 0 {
        if cancel.is_cancelled() {
            return Err(DownloadError::Cancelled);
        }
        let count = remaining.min(buf.len() as u64) as usize;
        source.read_exact(&mut buf[..count]).await?;
        prefix.hash.update(&buf[..count]);
        remaining -= count as u64;
    }
    if let Some(receipt) = proof
        && receipt.digest != <[u8; 32]>::from(prefix.hash.clone().finalize())
    {
        return Err(DownloadError::UnverifiedSource);
    }
    pinned.recheck_stage(&stage.path)?;
    if pinned.len() == n {
        let mut existing = stage
            .guard
            .open_writer(&stage.path, WriteMode::Existing)
            .await?;
        existing.seek(std::io::SeekFrom::Start(n)).await?;
        pinned.recheck_stage(&stage.path)?;
        let mut writer = BufWriter::with_capacity(BUF_WRITER_CAPACITY, existing);
        if proof.is_none() && prefix.committed < prefix.total {
            prefix
                .persist(
                    &mut writer,
                    &stage.guard,
                    &stage.path,
                    prefix.committed,
                    None,
                    Some(cancel),
                )
                .await?;
        }
        return Ok((stage, writer));
    }

    // The receipt authenticates only the prefix, never ownership of a crash
    // tail. Switch to a separately created member without mutating the old one.
    let next = FtpStage::independent(prefix.base, prefix.task).await?;
    let raw = next
        .guard
        .open_writer(&next.path, WriteMode::Create)
        .await?;
    let mut writer = BufWriter::with_capacity(BUF_WRITER_CAPACITY, raw);
    source.seek(std::io::SeekFrom::Start(0)).await?;
    let mut limited = source.take(n);
    let copied = tokio::select! {
        _ = cancel.cancelled() => return Err(DownloadError::Cancelled),
        result = tokio::io::copy(&mut limited, &mut writer) => result?,
    };
    if copied != n {
        return Err(DownloadError::UnverifiedSource);
    }
    pinned.recheck_stage(&stage.path)?;
    prefix
        .persist(
            &mut writer,
            &next.guard,
            &next.path,
            prefix.committed,
            None,
            Some(cancel),
        )
        .await?;
    Ok((next, writer))
}

#[allow(clippy::too_many_arguments)]
async fn ftp_download_single(
    task_id: &str,
    ftp_url: &FtpUrl,
    dest: &Path,
    total_bytes: i64,
    supports_range: bool,
    db: &Db,
    progress_tx: &mpsc::Sender<ProgressUpdate>,
    cancel_token: &CancellationToken,
    speed_limiter: &SpeedLimiter,
    proxy_config: &ProxyConfig,
    tracker: &TransferTracker,
) -> Result<FtpStage, DownloadError> {
    output::ensure_parent(dest).await?;
    if cancel_token.is_cancelled() {
        return Err(DownloadError::Cancelled);
    }
    if !db.load_segments(task_id).await?.is_empty() {
        return Err(DownloadError::UnverifiedSource);
    }
    let task = db
        .load_task_by_id(task_id)
        .await?
        .ok_or(DownloadError::UnverifiedSource)?;
    if db.task_source_changed(task_id).await? {
        return Err(DownloadError::UnverifiedSource);
    }
    let (path, len, receipt) =
        ftp_member(db, task_id, dest, total_bytes, task.downloaded_bytes).await?;
    let stage = FtpStage::acquire(path, task_id).await?;
    let mut prefix = FtpPrefix {
        db,
        task: task_id,
        base: dest,
        total: total_bytes,
        committed: task.downloaded_bytes,
        hash: Sha256::new(),
    };
    let (stage, mut file) = match len {
        Some(_) => {
            if (!supports_range && receipt.is_none())
                || !(1..=total_bytes).contains(&prefix.committed)
                || task.total_bytes != total_bytes
            {
                return Err(DownloadError::UnverifiedSource);
            }
            let (stage, writer) =
                resume_ftp_prefix(stage, &mut prefix, receipt.as_ref(), cancel_token).await?;
            (stage, Some(writer))
        }
        None => {
            if task.downloaded_bytes != 0 {
                if db.staging().is_some() {
                    return Err(DownloadError::UnverifiedSource);
                }
                db.update_task_progress(task_id, 0).await?;
                prefix.committed = 0;
            }
            (stage, None)
        }
    };
    let start = prefix.committed;
    send_ftp_progress(
        progress_tx,
        cancel_token,
        ProgressUpdate {
            download_baseline: Some(start),
            ..ftp_progress(db, task_id, start, total_bytes)
        },
    )
    .await?;
    if start > 0 && start == total_bytes {
        return Ok(stage);
    }
    let guard = &stage.guard;
    let dest = &stage.path;
    let mut written = 0;
    let result = receive_ftp_window(
        guard,
        dest,
        &mut file,
        &mut written,
        Some(&mut prefix),
        None,
        FtpWindow {
            index: 0,
            start,
            end: total_bytes,
            total: total_bytes,
        },
        ftp_url,
        proxy_config,
        tracker,
        db.received_meter().cloned(),
        speed_limiter,
        cancel_token,
        progress_tx,
        |received| {
            let downloaded = start + received;
            let segment = SegmentProgressInfo {
                index: 0,
                start_byte: 0,
                end_byte: (total_bytes - 1).max(0),
                downloaded_bytes: downloaded,
                active: Some(tracker.is_active(0)),
            };
            let runtime = ftp_runtime(
                task_id,
                total_bytes,
                1,
                tracker,
                std::slice::from_ref(&segment),
                crate::transfer_activity::next_sample_sequence(),
            );
            ProgressUpdate {
                segment_details: Some(vec![segment]),
                runtime: Some(runtime),
                ..ftp_progress(db, task_id, downloaded, total_bytes)
            }
        },
    )
    .await;
    if let Err(error) = result {
        if let Some(mut writer) = file {
            let downloaded = start + written;
            if matches!(error, DownloadError::Cancelled)
                && downloaded > prefix.committed
                && downloaded < total_bytes
            {
                prefix
                    .persist(&mut writer, guard, dest, downloaded, None, None)
                    .await?;
            } else {
                // Never truncate an unproved tail, or remove the member of
                // a possibly committed transaction after a lost DB reply.
                let mut raw = writer.into_inner();
                raw.flush().await?;
                drop(raw);
                if prefix.committed == 0 && !matches!(error, DownloadError::Db(_)) {
                    let pinned = pin_ftp_stage(guard, dest).await?;
                    crate::download_manager::content_reuse::remove_staged_file(dest, pinned)
                        .await?;
                }
            }
        }
        return Err(error);
    }
    let mut writer = match file {
        Some(writer) => writer,
        None => BufWriter::new(guard.open_writer(dest, WriteMode::Create).await?),
    };
    prefix
        .persist(
            &mut writer,
            guard,
            dest,
            start + written,
            None,
            Some(cancel_token),
        )
        .await?;
    Ok(stage)
}

// ---------------------------------------------------------------------------
// Multi-segment FTP download
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
async fn ftp_download_multi_segment(
    task_id: &str,
    ftp_url: &FtpUrl,
    dest: &Path,
    total_bytes: i64,
    segment_count: i32,
    db: &Db,
    progress_tx: &mpsc::Sender<ProgressUpdate>,
    cancel_token: &CancellationToken,
    speed_limiter: &SpeedLimiter,
    proxy_config: &ProxyConfig,
    tracker: &TransferTracker,
    sink: &Arc<dyn EventSink>,
    spawn_gen: i64,
    max_connections: usize,
) -> Result<FtpStage, DownloadError> {
    output::ensure_parent(dest).await?;
    if cancel_token.is_cancelled() {
        return Err(DownloadError::Cancelled);
    }
    if total_bytes <= 0 {
        return Err(DownloadError::UnverifiedSource);
    }
    db.set_segments_epoch(task_id, spawn_gen).await?;
    let layout = db.segment_writer(task_id, spawn_gen);
    let mut rows = db.load_segments(task_id).await?;
    let merged = !rows.is_empty() && total_bytes > MAX_FTP_RESTART_WINDOW;
    let task = db
        .load_task_by_id(task_id)
        .await?
        .ok_or(DownloadError::UnverifiedSource)?;
    let (path, file_len, receipt) =
        ftp_member(db, task_id, dest, total_bytes, task.downloaded_bytes).await?;
    if (receipt.is_some() && !merged)
        || (db.staging().is_some()
            && file_len.is_none()
            && (!rows.is_empty() || task.downloaded_bytes != 0))
        || db.task_source_changed(task_id).await?
    {
        return Err(DownloadError::UnverifiedSource);
    }
    let stage = FtpStage::acquire(path, task_id).await?;
    let guard = &stage.guard;
    let parallelism = max_connections.clamp(1, MAX_CONCURRENT_FTP_CONNECTIONS);
    let seg_defs: Vec<(i32, i64, i64, i64)> = if rows.is_empty() {
        if file_len.is_some() {
            return Err(DownloadError::UnverifiedSource);
        }
        // Each RETR must reach the real EOF. Do not multiply that work by
        // an arbitrary user-supplied segment count or spawn unbounded tasks.
        let count = fresh_ftp_segments(total_bytes, segment_count, parallelism);
        let chunk_size = total_bytes / i64::from(count);
        let mut defs = Vec::with_capacity(count as usize);
        for i in 0..count {
            let start = i64::from(i) * chunk_size;
            let end = if i == count - 1 {
                total_bytes - 1
            } else {
                start + chunk_size - 1
            };
            defs.push((i, start, end, 0));
        }
        let db_segs: Vec<_> = defs
            .iter()
            .map(|&(i, start, end, _)| (i, start, end))
            .collect();
        layout.initialize(&db_segs).await?;
        defs
    } else {
        // Validate coverage, each durable prefix and its actual high offset.
        // A sparse allocation's length alone never supplies a checkpoint.
        rows.sort_unstable_by_key(|row| row.start_byte);
        let mut next = 0;
        let mut defs = Vec::with_capacity(rows.len());
        for (index, row) in rows.into_iter().enumerate() {
            if row.index as usize != index
                || row.start_byte != next
                || row.end_byte < next
                || row.end_byte >= total_bytes
                || !(0..=row.end_byte - next + 1).contains(&row.downloaded_bytes)
                || (row.downloaded_bytes > 0 && file_len.unwrap_or(0) < next + row.downloaded_bytes)
            {
                return Err(DownloadError::UnverifiedSource);
            }
            defs.push((row.index, next, row.end_byte, row.downloaded_bytes));
            next = row.end_byte + 1;
        }
        if next != total_bytes || file_len.is_some_and(|len| len > total_bytes) {
            return Err(DownloadError::UnverifiedSource);
        }
        defs
    };
    if merged {
        let baseline: i64 = seg_defs.iter().map(|row| row.3).sum();
        send_ftp_progress(
            progress_tx,
            cancel_token,
            ProgressUpdate {
                download_baseline: Some(baseline),
                ..ftp_progress(db, task_id, baseline, total_bytes)
            },
        )
        .await?;
        let mut prefix = FtpPrefix {
            db,
            task: task_id,
            base: dest,
            total: total_bytes,
            committed: baseline,
            hash: Sha256::new(),
        };
        if let Some(receipt) = receipt {
            if receipt.committed != total_bytes || baseline != total_bytes {
                return Err(DownloadError::UnverifiedSource);
            }
            let (ready, _) =
                resume_ftp_prefix(stage, &mut prefix, Some(&receipt), cancel_token).await?;
            return Ok(ready);
        }

        let original = if let Some(len) = file_len {
            let file = pin_ftp_stage(guard, dest).await?;
            if file.len() != len as u64 {
                return Err(DownloadError::UnverifiedSource);
            }
            fluxdown_storage_guard::single_identity(file.handle())?;
            Some(file)
        } else {
            None
        };
        if baseline == total_bytes {
            return Ok(stage);
        }
        let mut merge = FtpMerge {
            rows: &seg_defs,
            row: 0,
            source: original
                .as_ref()
                .map(|p| p.handle().try_clone())
                .transpose()?
                .map(File::from_std),
            source_at: 0,
            added: 0,
        };
        let rebuilt = FtpStage::independent(dest, task_id).await?;
        let mut file = None;
        let mut written = 0;
        let result = receive_ftp_window(
            &rebuilt.guard,
            &rebuilt.path,
            &mut file,
            &mut written,
            Some(&mut prefix),
            Some(&mut merge),
            FtpWindow {
                index: 0,
                start: 0,
                end: total_bytes,
                total: total_bytes,
            },
            ftp_url,
            proxy_config,
            tracker,
            db.received_meter().cloned(),
            speed_limiter,
            cancel_token,
            progress_tx,
            |added| {
                let mut left = added;
                let mut active = tracker.is_active(0);
                let snapshot: Vec<_> = seg_defs
                    .iter()
                    .map(|&(index, start, end, done)| {
                        let count = (end - start + 1 - done).min(left);
                        left -= count;
                        let here = active && start + done + count <= end;
                        active &= !here;
                        SegmentProgressInfo {
                            index,
                            start_byte: start,
                            end_byte: end,
                            downloaded_bytes: done + count,
                            active: Some(here),
                        }
                    })
                    .collect();
                let runtime = ftp_runtime(
                    task_id,
                    total_bytes,
                    1,
                    tracker,
                    &snapshot,
                    crate::transfer_activity::next_sample_sequence(),
                );
                ProgressUpdate {
                    runtime: Some(runtime),
                    segment_details: Some(snapshot),
                    ..ftp_progress(db, task_id, baseline + added, total_bytes)
                }
            },
        )
        .await;
        if let Err(error) = result {
            if let Some(writer) = file {
                let mut raw = writer.into_inner();
                raw.flush().await?;
                drop(raw);
                let pinned = pin_ftp_stage(&rebuilt.guard, &rebuilt.path).await?;
                crate::download_manager::content_reuse::remove_staged_file(&rebuilt.path, pinned)
                    .await?;
            }
            return Err(error);
        }
        if let Some(original) = original {
            original.recheck_stage(dest)?;
        }
        if merge.added != total_bytes - baseline {
            return Err(DownloadError::UnverifiedSource);
        }
        let writer = file.as_mut().ok_or(DownloadError::UnverifiedSource)?;
        prefix
            .persist(
                writer,
                &rebuilt.guard,
                &rebuilt.path,
                total_bytes,
                Some((spawn_gen, &seg_defs)),
                Some(cancel_token),
            )
            .await?;
        return Ok(rebuilt);
    }
    let mode = if file_len.is_some() {
        WriteMode::Existing
    } else {
        WriteMode::Create
    };
    let file = guard.open_writer(dest, mode).await?;
    if file.metadata().await?.len() != file_len.unwrap_or(0) as u64 {
        return Err(DownloadError::UnverifiedSource);
    }
    if file_len != Some(total_bytes) {
        file.set_len(total_bytes as u64).await?;
    }
    drop(file);

    let states = StdMutex::new(
        seg_defs
            .iter()
            .map(
                |&(index, start_byte, end_byte, downloaded_bytes)| SegmentProgressInfo {
                    index,
                    start_byte,
                    end_byte,
                    downloaded_bytes,
                    active: Some(false),
                },
            )
            .collect::<Vec<_>>(),
    );
    let baseline = seg_defs
        .iter()
        .map(|&(_, _, _, downloaded)| downloaded)
        .sum();
    send_ftp_progress(
        progress_tx,
        cancel_token,
        ProgressUpdate {
            download_baseline: Some(baseline),
            ..ftp_progress(db, task_id, baseline, total_bytes)
        },
    )
    .await?;

    let stop = cancel_token.child_token();
    let mut final_error = None;
    {
        // Poll completed members in completion order. A failed later member
        // immediately wakes its siblings; still drain every real reader.
        let pending = seg_defs
            .into_iter()
            .filter(|&(_, start, end, done)| start + done <= end);
        let mut workers = futures_util::stream::iter(pending)
            .map(|(index, start, end, done)| {
                ftp_do_segment_with_retry(
                    guard,
                    task_id,
                    index,
                    ftp_url,
                    dest,
                    start,
                    start + done,
                    end,
                    &stop,
                    total_bytes,
                    db,
                    progress_tx,
                    &states,
                    speed_limiter,
                    proxy_config,
                    tracker,
                    sink.as_ref(),
                    spawn_gen,
                    parallelism as u32,
                )
            })
            .buffer_unordered(parallelism);
        while let Some(result) = workers.next().await {
            if let Err(error) = result {
                stop.cancel();
                if final_error.is_none() || matches!(final_error, Some(DownloadError::Cancelled)) {
                    final_error = Some(error);
                } else if !matches!(error, DownloadError::Cancelled) {
                    crate::logger::report_warning(
                        "ftp-download",
                        "stop another segment after failure",
                        &error,
                    );
                }
            }
        }
    }
    if let Some(error) = final_error {
        return Err(error);
    }
    if cancel_token.is_cancelled() {
        return Err(DownloadError::Cancelled);
    }
    Ok(stage)
}

// ---------------------------------------------------------------------------
// Per-segment download with retry
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
async fn ftp_do_segment_with_retry(
    guard: &crate::temp_file_guard::TempFileGuard,
    task_id: &str,
    seg_idx: i32,
    ftp_url: &FtpUrl,
    dest: &Path,
    seg_start: i64,
    actual_start: i64,
    seg_end: i64,
    cancel: &CancellationToken,
    total_bytes: i64,
    db: &Db,
    progress_tx: &mpsc::Sender<ProgressUpdate>,
    seg_states: &StdMutex<Vec<SegmentProgressInfo>>,
    speed_limiter: &SpeedLimiter,
    proxy_config: &ProxyConfig,
    tracker: &TransferTracker,
    sink: &dyn EventSink,
    spawn_gen: i64,
    parallelism: u32,
) -> Result<(), DownloadError> {
    let mut attempts = 0u32;

    loop {
        match ftp_do_segment(
            guard,
            task_id,
            seg_idx,
            ftp_url,
            dest,
            seg_start,
            actual_start,
            seg_end,
            cancel,
            total_bytes,
            db,
            progress_tx,
            seg_states,
            speed_limiter,
            proxy_config,
            tracker,
            spawn_gen,
            parallelism,
        )
        .await
        {
            Ok(()) => return Ok(()),
            Err(
                error @ (DownloadError::Cancelled
                | DownloadError::UnverifiedSource
                | DownloadError::Db(_)),
            ) => return Err(error),
            Err(e) => {
                if cancel.is_cancelled() {
                    return Err(e);
                }
                attempts += 1;
                if attempts >= MAX_RETRIES {
                    return Err(e);
                }
                // A failed RETR never committed a new boundary. A changed
                // layout belongs to someone else, not to this retry.
                let segs = db.load_segments(task_id).await?;
                if !segs.iter().any(|seg| {
                    seg.index == seg_idx
                        && seg.start_byte == seg_start
                        && seg.end_byte == seg_end
                        && seg.downloaded_bytes == actual_start - seg_start
                }) {
                    return Err(DownloadError::UnverifiedSource);
                }
                if let Err(journal_error) = crate::task_activity::record(
                    db,
                    sink,
                    task_id,
                    "retry",
                    format!(
                        "FTP 段 {seg_idx} 第 {attempts}/{MAX_RETRIES} 次尝试失败，即将重试：{e}"
                    ),
                    None,
                )
                .await
                {
                    crate::log_error!("[task-activity] failed to persist retry: {}", journal_error);
                }
                let delay = RETRY_BASE_DELAY * 2u32.saturating_pow(attempts - 1);
                tokio::select! {
                    _ = cancel.cancelled() => return Err(DownloadError::Cancelled),
                    _ = tokio::time::sleep(delay) => {}
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Single segment download (blocking FTP reader + async file writer)
// ---------------------------------------------------------------------------

/// Each FTP segment: blocking thread reads from FTP, sends chunks via channel;
/// async side handles file seek/write, speed limiting, and progress reporting.
#[allow(clippy::too_many_arguments)]
async fn ftp_do_segment(
    guard: &crate::temp_file_guard::TempFileGuard,
    task_id: &str,
    seg_idx: i32,
    ftp_url: &FtpUrl,
    dest: &Path,
    seg_start: i64,
    actual_start: i64,
    seg_end: i64,
    cancel: &CancellationToken,
    total_bytes: i64,
    db: &Db,
    progress_tx: &mpsc::Sender<ProgressUpdate>,
    seg_states: &StdMutex<Vec<SegmentProgressInfo>>,
    speed_limiter: &SpeedLimiter,
    proxy_config: &ProxyConfig,
    tracker: &TransferTracker,
    spawn_gen: i64,
    parallelism: u32,
) -> Result<(), DownloadError> {
    if cancel.is_cancelled() {
        return Err(DownloadError::Cancelled);
    }
    if seg_start < 0 || actual_start < seg_start || actual_start > seg_end || seg_end >= total_bytes
    {
        return Err(DownloadError::UnverifiedSource);
    }
    let mut raw = guard.open_writer(dest, WriteMode::Existing).await?;
    raw.seek(std::io::SeekFrom::Start(actual_start as u64))
        .await?;
    let mut file = Some(BufWriter::with_capacity(BUF_WRITER_CAPACITY, raw));
    let mut written = 0;
    let before = actual_start - seg_start;
    let window = FtpWindow {
        index: seg_idx,
        start: actual_start,
        end: seg_end + 1,
        total: total_bytes,
    };
    let result = async {
        receive_ftp_window(
            guard,
            dest,
            &mut file,
            &mut written,
            None,
            None,
            window,
            ftp_url,
            proxy_config,
            tracker,
            db.received_meter().cloned(),
            speed_limiter,
            cancel,
            progress_tx,
            |received| {
                let (mut snapshot, sequence) = {
                    let mut states = seg_states.lock().unwrap_or_else(|e| e.into_inner());
                    states[seg_idx as usize].downloaded_bytes = before + received;
                    (
                        states.clone(),
                        crate::transfer_activity::next_sample_sequence(),
                    )
                };
                let downloaded = snapshot.iter().map(|s| s.downloaded_bytes).sum();
                for segment in &mut snapshot {
                    segment.active = Some(tracker.is_active(segment.index));
                }
                let runtime = ftp_runtime(
                    task_id,
                    total_bytes,
                    parallelism,
                    tracker,
                    &snapshot,
                    sequence,
                );
                ProgressUpdate {
                    segment_details: Some(snapshot),
                    runtime: Some(runtime),
                    ..ftp_progress(db, task_id, downloaded, total_bytes)
                }
            },
        )
        .await?;
        let writer = file.as_mut().ok_or(DownloadError::UnverifiedSource)?;
        sync_ftp_writer(writer, guard, dest, total_bytes).await?;
        if cancel.is_cancelled() {
            return Err(DownloadError::Cancelled);
        }
        db.segment_writer(task_id, spawn_gen)
            .checkpoint(seg_idx, before + written, seg_start, seg_end)
            .await?;
        Ok::<(), DownloadError>(())
    }
    .await;
    let mut states = seg_states.lock().unwrap_or_else(|e| e.into_inner());
    states[seg_idx as usize].downloaded_bytes = if result.is_ok() {
        before + written
    } else {
        before
    };
    result
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::{hex_nibble, parse_ftp_url, url_decode};
    use std::io::Read;
    use std::path::{Path, PathBuf};
    use std::time::Duration;

    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    // -----------------------------------------------------------------------
    // Bug #9: url_decode — custom implementation unsafe on invalid sequences
    // -----------------------------------------------------------------------

    #[test]
    fn url_decode_basic_ascii() {
        assert_eq!(url_decode("hello"), "hello");
    }

    #[test]
    fn url_decode_percent_encoded_space() {
        assert_eq!(url_decode("hello%20world"), "hello world");
    }

    #[test]
    fn url_decode_chinese_utf8() {
        // "文件" in UTF-8 = E6 96 87 E4 BB B6
        assert_eq!(url_decode("%E6%96%87%E4%BB%B6"), "文件");
    }

    #[test]
    fn url_decode_invalid_percent_sequence_passthrough() {
        // "%ZZ" is not valid hex — should pass through literally
        assert_eq!(url_decode("%ZZtest"), "%ZZtest");
    }

    #[test]
    fn url_decode_truncated_percent_at_end() {
        // "%" at end of string with fewer than 2 chars following
        assert_eq!(url_decode("test%"), "test%");
        assert_eq!(url_decode("test%2"), "test%2");
    }

    #[test]
    fn url_decode_undecodable_bytes_fall_back_to_windows_1252() {
        // 0xFF 0xFE 既不是合法 UTF-8 也不是合法 GBK/Big5/Shift_JIS 序列：旧式字节解码恒成功，
        // 末位兜底按 windows-1252 解码，不再回退成原始 `%FF%FE` 字符串。
        let result = url_decode("%FF%FE");
        assert_eq!(result, "ÿþ");
    }

    #[test]
    fn url_decode_gbk_chinese_path() {
        // GBK 编码的 “文件.txt”。UTF-8 解码必然失败，必须回退 GBK。
        let result = url_decode("/pub/%CE%C4%BC%FE.txt");
        assert_eq!(result, "/pub/文件.txt");
    }

    #[test]
    fn url_decode_mixed_encoded_and_plain() {
        assert_eq!(url_decode("my%20file%28copy%29.txt"), "my file(copy).txt");
    }

    // -----------------------------------------------------------------------
    // FX01: url_decode 不得在非 char 边界处 panic
    // -----------------------------------------------------------------------

    #[test]
    fn hex_nibble_parses_valid_and_rejects_invalid() {
        assert_eq!(hex_nibble(b'0'), Some(0));
        assert_eq!(hex_nibble(b'9'), Some(9));
        assert_eq!(hex_nibble(b'a'), Some(10));
        assert_eq!(hex_nibble(b'f'), Some(15));
        assert_eq!(hex_nibble(b'A'), Some(10));
        assert_eq!(hex_nibble(b'F'), Some(15));
        assert_eq!(hex_nibble(b'g'), None);
        assert_eq!(hex_nibble(b'%'), None);
        // 多字节 UTF-8 字符的首字节绝不能被当作合法 nibble。
        assert_eq!(hex_nibble("折".as_bytes()[0]), None);
    }

    #[test]
    fn url_decode_percent_followed_by_literal_multibyte_no_panic() {
        // `%` 后紧跟字面多字节 UTF-8 字符（如 "50%折扣.txt"）。旧实现用
        // &s[i+1..i+3] 切片会落在 "折" 字符内部触发 char-boundary panic。
        // 字节级解析下：`%` 后的字节不是合法 hex nibble，应原样保留。
        let input = "50%折扣.txt";
        let decoded = url_decode(input);
        assert_eq!(decoded, input);
    }

    #[test]
    fn url_decode_percent_one_hex_then_multibyte_no_panic() {
        // `%a折`：`%` 后第一个字节 'a' 是合法 nibble，但第二个字节是 "折" 的
        // 首字节（非 hex）。必须不 panic 且原样保留 '%'。
        let input = "x%a折y";
        let decoded = url_decode(input);
        assert_eq!(decoded, input);
    }

    #[test]
    fn url_decode_valid_encoding_still_works_after_byte_rewrite() {
        // 确认字节级重写后合法编码仍正确解码（回归保护）。
        assert_eq!(url_decode("%2F"), "/");
        assert_eq!(url_decode("a%2Bb"), "a+b");
    }

    // -----------------------------------------------------------------------
    // FTP URL parsing: parse_ftp_url
    // -----------------------------------------------------------------------

    #[test]
    fn parse_ftp_url_basic() {
        let u = parse_ftp_url("ftp://example.com/pub/file.iso");
        assert!(u.is_ok());
        let u = u.unwrap_or_else(|_| unreachable!());
        assert_eq!(u.host, "example.com");
        assert_eq!(u.port, 21);
        assert_eq!(u.username, "anonymous");
        assert_eq!(u.password, "anonymous@");
        assert_eq!(u.path, "/pub/file.iso");
    }

    #[test]
    fn parse_ftp_url_with_credentials() {
        let u = parse_ftp_url("ftp://user:pass@host.com/dir/file.txt");
        assert!(u.is_ok());
        let u = u.unwrap_or_else(|_| unreachable!());
        assert_eq!(u.username, "user");
        assert_eq!(u.password, "pass");
        assert_eq!(u.host, "host.com");
        assert_eq!(u.path, "/dir/file.txt");
    }

    #[test]
    fn parse_ftp_url_password_with_at_sign() {
        // password contains '@' — rfind('@') should handle this
        let u = parse_ftp_url("ftp://user:p%40ss@host.com/file.bin");
        assert!(u.is_ok());
        let u = u.unwrap_or_else(|_| unreachable!());
        assert_eq!(u.username, "user");
        assert_eq!(u.password, "p@ss"); // %40 decoded to @
        assert_eq!(u.host, "host.com");
    }

    #[test]
    fn parse_ftp_url_with_port() {
        let u = parse_ftp_url("ftp://host.com:2121/file.zip");
        assert!(u.is_ok());
        let u = u.unwrap_or_else(|_| unreachable!());
        assert_eq!(u.port, 2121);
    }

    #[test]
    fn parse_ftp_url_not_ftp_scheme() {
        let u = parse_ftp_url("http://example.com/file");
        assert!(u.is_err());
    }

    #[test]
    fn parse_ftp_url_empty_host() {
        let u = parse_ftp_url("ftp:///path/file");
        assert!(u.is_err());
    }

    #[test]
    fn parse_ftp_url_no_path() {
        let u = parse_ftp_url("ftp://host.com");
        assert!(u.is_ok());
        let u = u.unwrap_or_else(|_| unreachable!());
        assert_eq!(u.path, "/");
    }

    #[test]
    fn parse_ftp_url_encoded_path() {
        let u = parse_ftp_url("ftp://host.com/%E6%96%87%E4%BB%B6.txt");
        assert!(u.is_ok());
        let u = u.unwrap_or_else(|_| unreachable!());
        assert_eq!(u.path, "/文件.txt");
    }

    #[test]
    fn parse_ftp_url_at_in_path_is_not_userinfo() {
        let u = parse_ftp_url("ftp://ftp.example.com/pub/icon@2x.png")
            .unwrap_or_else(|_| unreachable!());
        assert_eq!(u.host, "ftp.example.com");
        assert_eq!(u.username, "anonymous");
        assert_eq!(u.path, "/pub/icon@2x.png");

        let u =
            parse_ftp_url("ftp://u:p@ss@host:2121/dir/a@b.txt").unwrap_or_else(|_| unreachable!());
        assert_eq!(u.host, "host");
        assert_eq!(u.port, 2121);
        assert_eq!(u.username, "u");
        assert_eq!(u.password, "p@ss");
        assert_eq!(u.path, "/dir/a@b.txt");
    }

    #[test]
    fn parse_ftp_url_rejects_control_chars() {
        assert!(parse_ftp_url("ftp://h/%0D%0ADELE%20x").is_err());
        assert!(parse_ftp_url("ftp://h/a%00b").is_err());
        assert!(parse_ftp_url("ftp://u%0D%0ASITE:p@h/f").is_err());
        assert!(parse_ftp_url("ftp://u:p%0Aq@h/f").is_err());
        assert!(parse_ftp_url("ftp://u:p@h/f%20g").is_ok());
    }

    #[test]
    fn no_proxy_matching() {
        use super::host_matches_no_proxy as m;
        assert!(m("nas.local", "*.local"));
        assert!(m("nas.local", ".local, other"));
        assert!(m("192.168.1.5", "192.168.0.0/16"));
        assert!(m("localhost", "localhost;x"));
        assert!(m("anything", "*"));
        assert!(!m("example.com", "*.local,192.168.0.0/16"));
        assert!(!m("notlocal", ".local"));
        assert!(!m("10.0.0.1", "192.168.0.0/16"));
    }

    #[test]
    fn passive_setup_failures_are_distinguished_from_rejected_retr() {
        use suppaftp::{FtpError, Status, types::Response};
        let reply =
            |code: u32| FtpError::UnexpectedResponse(Response::new(Status::from(code), vec![]));
        assert!(super::is_passive_setup_failure(&reply(502)));
        assert!(super::is_passive_setup_failure(&reply(500)));
        assert!(super::is_passive_setup_failure(&reply(425)));
        assert!(super::is_passive_setup_failure(&FtpError::ConnectionError(
            std::io::Error::from(std::io::ErrorKind::TimedOut)
        )));
        assert!(super::is_passive_setup_failure(&FtpError::BadResponse));
        // RETR 本身被拒（文件不存在/无权限）换 EPSV 也无济于事。
        assert!(!super::is_passive_setup_failure(&reply(550)));
        assert!(!super::is_passive_setup_failure(&reply(450)));
    }

    #[test]
    fn no_proxy_hit_counts_as_direct_connection() {
        use crate::proxy_config::{ProxyConfig, ProxyMode, ProxyType};
        let url = super::FtpUrl {
            host: "nas.local".to_string(),
            port: 21,
            username: String::new(),
            password: String::new(),
            path: "/f".to_string(),
        };
        let proxy = ProxyConfig {
            mode: ProxyMode::Manual,
            proxy_type: ProxyType::Socks5,
            host: "127.0.0.1".to_string(),
            port: 1080,
            username: String::new(),
            password: String::new(),
            no_proxy_list: "*.local".to_string(),
            rules: None,
        };
        assert!(!super::connects_via_proxy(&url, Some(&proxy)));
        let remote = super::FtpUrl {
            host: "ftp.example.com".to_string(),
            ..url
        };
        assert!(super::connects_via_proxy(&remote, Some(&proxy)));
        assert!(!super::connects_via_proxy(&remote, None));
    }

    /// 最小 FTP 服务器:`refuse_pasv` 时 PASV 回 502(只支持 EPSV);`reject_retr` 时
    /// RETR 回 550。返回 `(控制端口, 控制连接数, 收到的命令)`。
    #[allow(clippy::type_complexity)]
    fn spawn_fake_ftp(
        refuse_pasv: bool,
        reject_retr: bool,
        payload: &'static [u8],
    ) -> std::io::Result<(
        u16,
        Arc<std::sync::atomic::AtomicUsize>,
        Arc<std::sync::Mutex<Vec<String>>>,
    )> {
        spawn_fake_ftp_with_mdtm(refuse_pasv, reject_retr, payload, None)
    }

    /// 同 [`spawn_fake_ftp`]；`mdtm = Some("YYYYMMDDhhmmss")` 时 MDTM 回 213，否则 502。
    #[allow(clippy::type_complexity)]
    fn spawn_fake_ftp_with_mdtm(
        refuse_pasv: bool,
        reject_retr: bool,
        payload: &'static [u8],
        mdtm: Option<&'static str>,
    ) -> std::io::Result<(
        u16,
        Arc<std::sync::atomic::AtomicUsize>,
        Arc<std::sync::Mutex<Vec<String>>>,
    )> {
        spawn_fake_ftp_with_options(refuse_pasv, reject_retr, false, payload, mdtm, None)
    }

    /// 同 [`spawn_fake_ftp_with_mdtm`]；`reject_rest` 时 REST 回 502（服务器不支持断点续传）。
    #[allow(clippy::type_complexity)]
    fn spawn_fake_ftp_with_options(
        refuse_pasv: bool,
        reject_retr: bool,
        reject_rest: bool,
        payload: &'static [u8],
        mdtm: Option<&'static str>,
        late_collision: Option<PathBuf>,
    ) -> std::io::Result<(
        u16,
        Arc<std::sync::atomic::AtomicUsize>,
        Arc<std::sync::Mutex<Vec<String>>>,
    )> {
        use std::io::{BufRead, BufReader, Write};
        use std::net::TcpListener;
        let listener = TcpListener::bind(("127.0.0.1", 0))?;
        let port = listener.local_addr()?.port();
        let connections = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let commands = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let (conn_count, seen) = (Arc::clone(&connections), Arc::clone(&commands));
        std::thread::spawn(move || {
            for control in listener.incoming() {
                let Ok(control) = control else { return };
                conn_count.fetch_add(1, Ordering::SeqCst);
                let seen = Arc::clone(&seen);
                let late_collision = late_collision.clone();
                std::thread::spawn(move || {
                    let Ok(reader_half) = control.try_clone() else {
                        return;
                    };
                    let mut reader = BufReader::new(reader_half);
                    let mut control = control;
                    let mut data_listener: Option<TcpListener> = None;
                    if let Err(error) = control.write_all(b"220 ready\r\n") {
                        tracing::debug!(%error, "test FTP client closed connection");
                        return;
                    }
                    let mut line = String::new();
                    loop {
                        line.clear();
                        match reader.read_line(&mut line) {
                            Ok(0) => return,
                            Ok(_) => {}
                            Err(error) => {
                                tracing::debug!(%error, "test FTP control connection closed");
                                return;
                            }
                        }
                        let command = line.trim().to_string();
                        if let Ok(mut seen) = seen.lock() {
                            seen.push(command.clone());
                        }
                        let verb = command.split_whitespace().next().unwrap_or("");
                        let reply: String = match verb {
                            "USER" => "331 need password\r\n".to_string(),
                            "PASS" => "230 logged in\r\n".to_string(),
                            "TYPE" => "200 binary\r\n".to_string(),
                            "SIZE" => format!("213 {}\r\n", payload.len()),
                            "REST" if reject_rest => "502 REST not supported\r\n".to_string(),
                            "REST" => "350 restarting\r\n".to_string(),
                            "MDTM" => match mdtm {
                                Some(time) => format!("213 {time}\r\n"),
                                None => "502 MDTM not implemented\r\n".to_string(),
                            },
                            "PASV" if refuse_pasv => "502 PASV not implemented\r\n".to_string(),
                            "PASV" | "EPSV" => {
                                let Ok(data) = TcpListener::bind(("127.0.0.1", 0)) else {
                                    return;
                                };
                                let data_port =
                                    data.local_addr().map(|a| a.port()).unwrap_or_default();
                                data_listener = Some(data);
                                if verb == "PASV" {
                                    format!(
                                        "227 Entering Passive Mode (127,0,0,1,{},{})\r\n",
                                        data_port >> 8,
                                        data_port & 0xff
                                    )
                                } else {
                                    format!(
                                        "229 Entering Extended Passive Mode (|||{data_port}|)\r\n"
                                    )
                                }
                            }
                            "RETR" if reject_retr => "550 no such file\r\n".to_string(),
                            "RETR" => {
                                if let Some(path) = &late_collision
                                    && let Err(error) = std::fs::write(path, b"existing output")
                                {
                                    tracing::error!(%error, "creating the late FTP name collision");
                                    return;
                                }
                                if let Err(error) =
                                    control.write_all(b"150 opening data connection\r\n")
                                {
                                    tracing::debug!(%error, "test FTP client closed connection");
                                    return;
                                }
                                if let Some(data) = data_listener.take()
                                    && let Ok((mut stream, _)) = data.accept()
                                    && let Err(error) = stream.write_all(payload)
                                {
                                    tracing::debug!(%error, "test FTP client closed connection");
                                    return;
                                }
                                "226 transfer complete\r\n".to_string()
                            }
                            "QUIT" => {
                                if let Err(error) = control.write_all(b"221 bye\r\n") {
                                    tracing::debug!(%error, "test FTP client closed connection");
                                    return;
                                }
                                return;
                            }
                            _ => "502 not implemented\r\n".to_string(),
                        };
                        if let Err(error) = control.write_all(reply.as_bytes()) {
                            tracing::debug!(%error, "test FTP client closed connection");
                            return;
                        }
                    }
                });
            }
        });
        Ok((port, connections, commands))
    }

    #[tokio::test]
    async fn completion_persistence_failure_publishes_error()
    -> Result<(), Box<dyn std::error::Error>> {
        assert_ftp_persistence_failure(false).await
    }

    #[tokio::test]
    async fn ftp_late_rename_persistence_failure_restores_resumable_partial()
    -> Result<(), Box<dyn std::error::Error>> {
        assert_ftp_persistence_failure(true).await
    }

    async fn assert_ftp_persistence_failure(
        late_rename: bool,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let dir = std::env::temp_dir().join(format!(
            "fluxdown_ftp_completion_failure_{}",
            uuid::Uuid::new_v4()
        ));
        tokio::fs::create_dir_all(&dir).await?;
        let db_url = crate::db::sqlite_url(&dir.join("completion.db"));
        let occupied = dir.join("file.bin");
        let (port, _, _) = spawn_fake_ftp_with_options(
            false,
            false,
            false,
            b"completed-file",
            None,
            late_rename.then(|| occupied.clone()),
        )?;
        let mut engine = crate::Engine::new(
            crate::EngineConfig {
                max_concurrent: 1,
                speed_limit_bps: 0,
                upload_limit_bps: 0,
                default_save_dir: dir.to_string_lossy().into_owned(),
                app_data_dir: dir.to_string_lossy().into_owned(),
                bt_config: crate::bt_config::BtConfig::default(),
                proxy_config: crate::proxy_config::ProxyConfig::default(),
                user_agent: String::new(),
                data_dir_override: Some(dir.clone()),
                database_url: Some(db_url.clone()),
            },
            Arc::new(crate::NoopSink),
            Arc::new(crate::NoopSelection),
        )
        .await?;
        let injector = sqlx::AnyPool::connect(&db_url).await?;
        let trigger = if late_rename {
            "CREATE TRIGGER reject_completion BEFORE UPDATE OF file_name ON tasks
             WHEN NEW.file_name <> OLD.file_name
             BEGIN SELECT RAISE(FAIL, 'completion write rejected'); END"
        } else {
            "CREATE TRIGGER reject_completion BEFORE UPDATE OF status ON tasks
             WHEN NEW.status = 3 BEGIN SELECT RAISE(FAIL, 'completion write rejected'); END"
        };
        sqlx::query(trigger).execute(&injector).await?;
        let mut done_rx = engine.manager.take_done_rx().expect("done receiver");
        let mut progress_rx = engine
            .manager
            .take_progress_rx()
            .expect("progress receiver");
        let id = engine
            .manager
            .create_task(crate::download_manager::NewTaskSpec {
                url: format!("ftp://u:p@127.0.0.1:{port}/file.bin"),
                save_dir: dir.to_string_lossy().into_owned(),
                file_name: "file.bin".to_owned(),
                segments: 1,
                ..Default::default()
            })
            .await
            .expect("create FTP task");
        let done = tokio::time::timeout(std::time::Duration::from_secs(10), done_rx.recv())
            .await?
            .expect("worker reports completion");
        assert_eq!(done.task_id, id);
        engine.manager.on_task_done(&done).await;
        let task = engine.db.load_task_by_id(&id).await?.expect("task remains");
        assert_eq!(task.status, 4, "worker exit must not leave a running row");
        assert!(task.error_message.contains("completion write rejected"));
        assert_eq!(task.file_name, "file.bin");
        if late_rename {
            assert_eq!(tokio::fs::read(&occupied).await?, b"existing output");
            let partial = dir.join(format!("file.bin{}", super::TEMP_EXT));
            assert_eq!(tokio::fs::read(partial).await?, b"completed-file");
            let mut outputs = tokio::fs::read_dir(&dir).await?;
            while let Some(output) = outputs.next_entry().await? {
                let path = output.path();
                assert!(
                    path == occupied || path.extension().is_none_or(|ext| ext != "bin"),
                    "download must not be stranded at {}",
                    path.display()
                );
            }
        } else {
            assert_eq!(tokio::fs::read(occupied).await?, b"completed-file");
        }
        let mut terminal_error = None;
        while let Ok(progress) = progress_rx.try_recv() {
            assert_ne!(
                progress.status, 3,
                "failed persistence must not publish success"
            );
            if progress.status == 4 {
                terminal_error = Some(progress);
            }
        }
        let terminal_error = terminal_error.expect("terminal error reaches the consumer");
        assert_eq!(terminal_error.task_id, id);
        assert!(
            terminal_error
                .error_message
                .contains("completion write rejected")
        );
        engine.manager.shutdown().await;
        injector.close().await;
        drop(engine);
        if let Err(error) = tokio::fs::remove_dir_all(&dir).await
            && error.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(%error, "test directory cleanup failed");
        }
        Ok(())
    }

    /// 经完整引擎跑一个 FTP 任务，返回 `(临时目录, 下载文件, 服务器收到的命令)`。
    async fn run_ftp_task_with_server_time(
        use_server_time: bool,
        mdtm: Option<&'static str>,
        payload: &'static [u8],
        collide: bool,
    ) -> Result<(PathBuf, PathBuf, Vec<String>), Box<dyn std::error::Error>> {
        let dir =
            std::env::temp_dir().join(format!("fluxdown_ftp_server_time_{}", uuid::Uuid::new_v4()));
        tokio::fs::create_dir_all(&dir).await?;
        let db_url = crate::db::sqlite_url(&dir.join("server_time.db"));
        let occupied = dir.join("file.bin");
        let (port, _, commands) = spawn_fake_ftp_with_options(
            false,
            false,
            false,
            payload,
            mdtm,
            collide.then(|| occupied.clone()),
        )?;
        let mut engine = crate::Engine::new(
            crate::EngineConfig {
                max_concurrent: 1,
                speed_limit_bps: 0,
                upload_limit_bps: 0,
                default_save_dir: dir.to_string_lossy().into_owned(),
                app_data_dir: dir.to_string_lossy().into_owned(),
                bt_config: crate::bt_config::BtConfig::default(),
                proxy_config: crate::proxy_config::ProxyConfig::default(),
                user_agent: String::new(),
                data_dir_override: Some(dir.clone()),
                database_url: Some(db_url),
            },
            Arc::new(crate::NoopSink),
            Arc::new(crate::NoopSelection),
        )
        .await?;
        engine.manager.set_use_server_time(use_server_time);
        let mut done_rx = engine.manager.take_done_rx().expect("done receiver");
        let mut progress_rx = engine
            .manager
            .take_progress_rx()
            .expect("progress receiver");
        let id = engine
            .manager
            .create_task(crate::download_manager::NewTaskSpec {
                url: format!("ftp://u:p@127.0.0.1:{port}/file.bin"),
                save_dir: dir.to_string_lossy().into_owned(),
                file_name: "file.bin".to_owned(),
                segments: 1,
                ..Default::default()
            })
            .await
            .expect("create FTP task");
        let done = tokio::time::timeout(std::time::Duration::from_secs(10), done_rx.recv())
            .await?
            .expect("worker reports completion");
        engine.manager.on_task_done(&done).await;
        let task = engine.db.load_task_by_id(&id).await?.expect("task remains");
        assert_eq!(
            task.status, 3,
            "download must succeed: {}",
            task.error_message
        );
        engine.manager.shutdown().await;
        drop(engine);
        let seen = commands.lock().map(|c| c.clone()).unwrap_or_default();
        let file = dir.join(&task.file_name);
        if collide {
            assert_ne!(file, occupied, "a late collision must choose a new name");
            assert_eq!(tokio::fs::read(&occupied).await?, b"existing output");
            let terminal = std::iter::from_fn(|| progress_rx.try_recv().ok())
                .find(|progress| progress.status == 3)
                .expect("completion event");
            assert_eq!(terminal.file_name, task.file_name);
        }
        assert_eq!(tokio::fs::read(&file).await?, payload);
        Ok((dir, file, seen))
    }

    #[tokio::test]
    async fn ftp_completion_reports_final_name_after_late_collision()
    -> Result<(), Box<dyn std::error::Error>> {
        let (dir, _, _) = run_ftp_task_with_server_time(false, None, b"new payload", true).await?;
        remove_test_dir(&dir).await;
        Ok(())
    }

    async fn remove_test_dir(dir: &Path) {
        if let Err(error) = tokio::fs::remove_dir_all(dir).await
            && error.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(%error, "test directory cleanup failed");
        }
    }

    #[tokio::test]
    async fn server_time_applies_mdtm_to_completed_file() -> Result<(), Box<dyn std::error::Error>>
    {
        let (dir, file, seen) =
            run_ftp_task_with_server_time(true, Some("20260318122819"), b"mdtm-payload", false)
                .await?;
        let mtime = std::fs::metadata(&file)?.modified()?;
        assert_eq!(
            mtime,
            std::time::UNIX_EPOCH + Duration::from_secs(1_773_836_899),
            "file mtime must equal the server MDTM time (UTC)"
        );
        assert!(seen.iter().any(|c| c == "MDTM /file.bin"), "{seen:?}");
        remove_test_dir(&dir).await;
        Ok(())
    }

    #[tokio::test]
    async fn server_time_without_mdtm_support_keeps_local_time()
    -> Result<(), Box<dyn std::error::Error>> {
        let before = std::time::SystemTime::now() - Duration::from_secs(5);
        let (dir, file, seen) =
            run_ftp_task_with_server_time(true, None, b"no-mdtm", false).await?;
        assert!(std::fs::metadata(&file)?.modified()? >= before);
        assert!(seen.iter().any(|c| c.starts_with("MDTM")), "{seen:?}");
        remove_test_dir(&dir).await;
        Ok(())
    }

    #[tokio::test]
    async fn server_time_disabled_skips_mdtm_and_keeps_local_time()
    -> Result<(), Box<dyn std::error::Error>> {
        let before = std::time::SystemTime::now() - Duration::from_secs(5);
        let (dir, file, seen) =
            run_ftp_task_with_server_time(false, Some("20260318122819"), b"disabled", false)
                .await?;
        assert!(std::fs::metadata(&file)?.modified()? >= before);
        assert!(!seen.iter().any(|c| c.starts_with("MDTM")), "{seen:?}");
        remove_test_dir(&dir).await;
        Ok(())
    }

    fn fake_ftp_url(port: u16) -> super::FtpUrl {
        super::FtpUrl {
            host: "127.0.0.1".to_string(),
            port,
            username: "u".to_string(),
            password: "p".to_string(),
            path: "/file.bin".to_string(),
        }
    }

    #[tokio::test]
    async fn failed_checkpoint_flush_does_not_advance_resume_progress()
    -> Result<(), Box<dyn std::error::Error>> {
        use tokio::io::AsyncWriteExt;
        let db = crate::db::Db::connect("sqlite::memory:").await?;
        db.insert_task(
            "checkpoint",
            "ftp://localhost/f",
            "f",
            "",
            1,
            6,
            "",
            "",
            "",
            1,
        )
        .await?;
        let path =
            std::env::temp_dir().join(format!("fluxdown_ftp_checkpoint_{}", uuid::Uuid::new_v4()));
        tokio::fs::write(&path, b"old").await?;
        let guard = super::TempFileGuard::acquire(&path, "checkpoint").await?;
        let file = tokio::fs::File::open(&path).await?;
        let mut writer = tokio::io::BufWriter::with_capacity(1024, file);
        writer.write_all(b"new").await?;
        assert!(matches!(
            super::FtpPrefix {
                db: &db,
                task: "checkpoint",
                base: &path,
                total: 6,
                committed: 0,
                hash: Default::default(),
            }
            .persist(&mut writer, &guard, &path, 6, None, None)
            .await,
            Err(super::DownloadError::Io(_))
        ));
        assert_eq!(
            db.load_task_by_id("checkpoint")
                .await?
                .ok_or("missing task")?
                .downloaded_bytes,
            0
        );
        assert_eq!(tokio::fs::read(&path).await?, b"old");
        drop(writer);
        tokio::fs::remove_file(path).await?;
        Ok(())
    }

    #[tokio::test]
    async fn missing_ftp_partial_file_emits_zero_baseline_before_new_bytes()
    -> Result<(), Box<dyn std::error::Error>> {
        const PAYLOAD: &[u8] = b"ftp-baseline-payload";
        let db = crate::db::Db::connect("sqlite::memory:").await?;
        db.insert_task(
            "baseline-reset",
            "ftp://localhost/f",
            "f",
            "",
            1,
            PAYLOAD.len() as i64,
            "",
            "",
            "",
            1,
        )
        .await?;
        db.update_task_progress("baseline-reset", 8).await?;
        let dir =
            std::env::temp_dir().join(format!("fluxdown_ftp_baseline_{}", uuid::Uuid::new_v4()));
        tokio::fs::create_dir_all(&dir).await?;
        let dest = dir.join("missing-partial");
        let (port, _, _) = spawn_fake_ftp(false, false, PAYLOAD)?;
        let (tx, mut rx) = tokio::sync::mpsc::channel(8);
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            super::ftp_download_single(
                "baseline-reset",
                &fake_ftp_url(port),
                &dest,
                PAYLOAD.len() as i64,
                true,
                &db,
                &tx,
                &tokio_util::sync::CancellationToken::new(),
                &crate::speed_limiter::SpeedLimiter::new(0),
                &crate::proxy_config::ProxyConfig::default(),
                &crate::transfer_activity::TransferTracker::new(),
            ),
        )
        .await??;
        let baseline = rx
            .try_recv()
            .expect("actual baseline precedes body progress");
        assert_eq!(baseline.download_baseline, Some(0));
        assert_eq!(baseline.downloaded_bytes, 0);
        assert_eq!(baseline.transfer_bytes, None);
        assert!(baseline.receipt.is_none());
        assert_eq!(tokio::fs::read(&dest).await?, PAYLOAD);
        remove_test_dir(&dir).await;
        Ok(())
    }

    #[test]
    fn ftp_input_survives_queued_and_rejected_chunks() {
        let (progress, _rx) = tokio::sync::mpsc::channel(1);
        let meter = super::Received::new("ftp-queue", progress.downgrade());
        let (tx, mut writer) = tokio::sync::mpsc::channel(1);
        super::queue_chunk(
            &tx,
            Some(&meter),
            super::FtpChunk::Stream(b"queued".to_vec()),
        )
        .expect("writer open");
        writer.close();
        assert!(super::queue_chunk(&tx, Some(&meter), super::FtpChunk::Account(4)).is_err());
        drop(writer);
        assert_eq!(meter.total(), 10);
    }

    #[tokio::test]
    async fn ftp_resume_meters_only_new_input() -> Result<(), Box<dyn std::error::Error>> {
        let (port, _, _) = spawn_fake_ftp(false, false, b"-tail")?;
        let url = fake_ftp_url(port);
        let sink: Arc<dyn super::EventSink> = Arc::new(crate::NoopSink);
        for segmented in [false, true] {
            let dir = tempfile::tempdir()?;
            let dest = dir.path().join("file.bin.fdownloading");
            tokio::fs::write(&dest, b"abc").await?;
            let id = "ftp-meter";
            let db = single_stream_db(id, 8, 3).await?;
            let run = db.claim_run(id, 1).await?;
            let (tx, mut rx) = tokio::sync::mpsc::channel(16);
            run.bind_run_progress(tx.downgrade())?;
            let cancel = tokio_util::sync::CancellationToken::new();
            let limiter = crate::speed_limiter::SpeedLimiter::new(0);
            let proxy = crate::proxy_config::ProxyConfig::default();
            let tracker = crate::transfer_activity::TransferTracker::new();
            tokio::time::timeout(Duration::from_secs(5), async {
                if segmented {
                    run.set_segments_epoch(id, 1).await?;
                    let layout = run.segment_writer(id, 1);
                    layout.initialize(&[(0, 0, 2), (1, 3, 7)]).await?;
                    layout.checkpoint(0, 3, 0, 2).await?;
                    super::ftp_download_multi_segment(
                        id, &url, &dest, 8, 2, &run, &tx, &cancel, &limiter, &proxy, &tracker,
                        &sink, 1, 2,
                    )
                    .await
                } else {
                    super::ftp_download_single(
                        id, &url, &dest, 8, true, &run, &tx, &cancel, &limiter, &proxy, &tracker,
                    )
                    .await
                }
            })
            .await??;
            let baseline = rx.try_recv()?;
            assert_eq!(baseline.download_baseline, Some(3));
            assert!(baseline.receipt.is_some());
            assert_eq!(baseline.transfer_bytes, Some(0));
            assert_eq!(run.received_meter().ok_or("missing meter")?.total(), 5);
            assert_eq!(tokio::fs::read(&dest).await?, b"abc-tail");
            let reporter = tokio::spawn(
                crate::download_manager::OrderedProgress::new(rx).report(db.clone(), sink.clone()),
            );
            run.release_run().await?;
            drop(tx);
            reporter.await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn writer_failure_joins_reader_and_preserves_first_error()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::downloader::DownloadError;
        let db = crate::db::Db::connect("sqlite::memory:").await?;
        db.insert_task(
            "writer-error",
            "ftp://localhost/f",
            "f",
            "",
            1,
            7,
            "",
            "",
            "",
            1,
        )
        .await?;
        let dest = std::env::temp_dir().join(format!(
            "fluxdown_ftp_writer_error_{}",
            uuid::Uuid::new_v4()
        ));
        tokio::fs::create_dir_all(&dest).await?;
        // The local directory cannot be opened as an output file; the first body
        // chunk makes the writer fail while the reader is still streaming.
        let (port, _, _) = spawn_fake_ftp(false, false, b"payload")?;
        let (tx, _rx) = tokio::sync::mpsc::channel(8);
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            super::ftp_download_single(
                "writer-error",
                &fake_ftp_url(port),
                &dest,
                7,
                false,
                &db,
                &tx,
                &tokio_util::sync::CancellationToken::new(),
                &crate::speed_limiter::SpeedLimiter::new(0),
                &crate::proxy_config::ProxyConfig::default(),
                &crate::transfer_activity::TransferTracker::new(),
            ),
        )
        .await?;
        assert!(
            matches!(result, Err(DownloadError::Io(_))),
            "writer I/O error must survive reader RETR failure: {:?}",
            result.err()
        );
        assert_eq!(
            db.load_task_by_id("writer-error")
                .await?
                .ok_or("missing task")?
                .downloaded_bytes,
            0
        );
        tokio::fs::remove_dir(dest).await?;
        Ok(())
    }

    async fn new_test_dir(tag: &str) -> Result<PathBuf, Box<dyn std::error::Error>> {
        let dir = std::env::temp_dir().join(format!("fluxdown_ftp_{tag}_{}", uuid::Uuid::new_v4()));
        tokio::fs::create_dir_all(&dir).await?;
        Ok(dir)
    }

    async fn single_stream_db(
        task_id: &str,
        total: i64,
        downloaded: i64,
    ) -> Result<crate::db::Db, Box<dyn std::error::Error>> {
        let db = crate::db::Db::connect("sqlite::memory:").await?;
        db.insert_task(
            task_id,
            "ftp://localhost/f",
            "f",
            "",
            1,
            total,
            "",
            "",
            "",
            1,
        )
        .await?;
        db.update_task_progress(task_id, downloaded).await?;
        Ok(db)
    }

    async fn stored_progress(
        db: &crate::db::Db,
        task_id: &str,
    ) -> Result<i64, Box<dyn std::error::Error>> {
        Ok(db
            .load_task_by_id(task_id)
            .await?
            .ok_or("missing task")?
            .downloaded_bytes)
    }

    async fn run_single_stream(
        port: u16,
        task_id: &str,
        dest: &Path,
        total_bytes: i64,
        supports_range: bool,
        db: &crate::db::Db,
        cancel: &tokio_util::sync::CancellationToken,
    ) -> Result<(), crate::downloader::DownloadError> {
        let (tx, _rx) = tokio::sync::mpsc::channel(8);
        match tokio::time::timeout(
            Duration::from_secs(5),
            super::ftp_download_single(
                task_id,
                &fake_ftp_url(port),
                dest,
                total_bytes,
                supports_range,
                db,
                &tx,
                cancel,
                &crate::speed_limiter::SpeedLimiter::new(0),
                &crate::proxy_config::ProxyConfig::default(),
                &crate::transfer_activity::TransferTracker::new(),
            ),
        )
        .await
        {
            Ok(result) => result.map(drop),
            Err(_) => Err(crate::downloader::DownloadError::Other(
                "single-stream FTP download timed out".to_string(),
            )),
        }
    }

    #[tokio::test]
    async fn ftp_writer_rejects_swapped_partial_before_publication_or_cleanup() -> anyhow::Result<()>
    {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("file.fdownloading");
        let writer = super::TempFileGuard::acquire(&path, "handoff").await?;
        let file = writer.open_writer(&path, super::WriteMode::Create).await?;
        file.set_len(5).await?;
        drop(file);
        let original = super::pin_ftp_stage(&writer, &path).await?;
        assert_eq!(original.len(), 5);
        std::fs::rename(&path, dir.path().join("owned"))?;
        std::fs::write(&path, b"other")?;
        assert!(super::pin_ftp_stage(&writer, &path).await.is_err());
        assert!(
            crate::download_manager::content_reuse::remove_staged_file(&path, original)
                .await
                .is_err()
        );
        assert_eq!(std::fs::read(&path)?, b"other");
        Ok(())
    }

    #[tokio::test]
    async fn refused_retr_leaves_no_temp_file() -> Result<(), Box<dyn std::error::Error>> {
        use crate::downloader::DownloadError;
        let dir = new_test_dir("refused_retr").await?;
        let dest = dir.join("file.bin.fdownloading");
        let db = single_stream_db("refused", 10, 0).await?;
        let (port, _, _) = spawn_fake_ftp(false, true, b"")?;
        let result = run_single_stream(
            port,
            "refused",
            &dest,
            10,
            true,
            &db,
            &tokio_util::sync::CancellationToken::new(),
        )
        .await;
        assert!(
            matches!(&result, Err(DownloadError::Other(m)) if m.contains("RETR")),
            "{result:?}"
        );
        assert!(
            !tokio::fs::try_exists(&dest).await?,
            "a refused RETR must not leave a temp file behind"
        );
        assert_eq!(stored_progress(&db, "refused").await?, 0);
        remove_test_dir(&dir).await;
        Ok(())
    }

    #[tokio::test]
    async fn refused_retr_never_touches_existing_files() -> Result<(), Box<dyn std::error::Error>> {
        let dir = new_test_dir("refused_existing").await?;
        let db = single_stream_db("existing", 10, 0).await?;
        let (port, _, commands) = spawn_fake_ftp(false, true, b"")?;

        // No range support: the old file is not ours to resume, but it must survive.
        let stale = dir.join("stale.fdownloading");
        tokio::fs::write(&stale, b"stale-content").await?;
        let result = run_single_stream(
            port,
            "existing",
            &stale,
            10,
            false,
            &db,
            &tokio_util::sync::CancellationToken::new(),
        )
        .await;
        assert!(result.is_err());
        assert_eq!(tokio::fs::read(&stale).await?, b"stale-content");

        // Resumable partial: REST is accepted, RETR is refused; the partial stays.
        let partial = dir.join("partial.fdownloading");
        tokio::fs::write(&partial, b"abc").await?;
        db.update_task_progress("existing", 3).await?;
        let result = run_single_stream(
            port,
            "existing",
            &partial,
            10,
            true,
            &db,
            &tokio_util::sync::CancellationToken::new(),
        )
        .await;
        assert!(result.is_err());
        assert_eq!(tokio::fs::read(&partial).await?, b"abc");
        assert_eq!(stored_progress(&db, "existing").await?, 3);
        let seen = commands.lock().map(|c| c.clone()).unwrap_or_default();
        assert!(seen.iter().any(|c| c == "REST 3"), "{seen:?}");
        remove_test_dir(&dir).await;
        Ok(())
    }

    #[tokio::test]
    async fn empty_body_with_declared_length_is_an_error_and_leaves_no_file()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::downloader::DownloadError;
        let dir = new_test_dir("empty_declared").await?;
        let db = single_stream_db("declared", 9, 0).await?;
        let (port, _, _) = spawn_fake_ftp(false, false, b"")?;

        let fresh = dir.join("fresh.fdownloading");
        let result = run_single_stream(
            port,
            "declared",
            &fresh,
            9,
            true,
            &db,
            &tokio_util::sync::CancellationToken::new(),
        )
        .await;
        assert!(
            matches!(&result, Err(DownloadError::Other(m)) if m.contains("no data")),
            "{result:?}"
        );
        assert!(!tokio::fs::try_exists(&fresh).await?);

        // An old file whose length equals the declared size must not be mistaken
        // for a finished download when the server sent nothing.
        let stale = dir.join("stale.fdownloading");
        tokio::fs::write(&stale, b"123456789").await?;
        let result = run_single_stream(
            port,
            "declared",
            &stale,
            9,
            false,
            &db,
            &tokio_util::sync::CancellationToken::new(),
        )
        .await;
        assert!(result.is_err());
        assert_eq!(tokio::fs::read(&stale).await?, b"123456789");
        remove_test_dir(&dir).await;
        Ok(())
    }

    #[tokio::test]
    async fn legitimate_empty_file_is_materialised() -> Result<(), Box<dyn std::error::Error>> {
        let dir = new_test_dir("empty_file").await?;
        let db = single_stream_db("empty", 0, 0).await?;
        let (port, _, _) = spawn_fake_ftp(false, false, b"")?;

        for supports_range in [false, true] {
            let dest = dir.join(format!("empty-{supports_range}.fdownloading"));
            run_single_stream(
                port,
                "empty",
                &dest,
                0,
                supports_range,
                &db,
                &tokio_util::sync::CancellationToken::new(),
            )
            .await?;
            assert_eq!(tokio::fs::metadata(&dest).await?.len(), 0);
        }

        // No SIZE or checkpoint proves that this is the server's empty file.
        let partial = dir.join("partial.fdownloading");
        tokio::fs::write(&partial, b"abc").await?;
        let result = run_single_stream(
            port,
            "empty",
            &partial,
            0,
            true,
            &db,
            &tokio_util::sync::CancellationToken::new(),
        )
        .await;
        assert!(matches!(
            result,
            Err(super::DownloadError::UnverifiedSource)
        ));
        assert_eq!(tokio::fs::read(&partial).await?, b"abc");
        remove_test_dir(&dir).await;
        Ok(())
    }

    #[tokio::test]
    async fn resume_appends_to_existing_partial() -> Result<(), Box<dyn std::error::Error>> {
        let dir = new_test_dir("resume_append").await?;
        let dest = dir.join("file.bin.fdownloading");
        tokio::fs::write(&dest, b"abc").await?;
        let db = single_stream_db("resume", 8, 3).await?;
        let (port, _, commands) = spawn_fake_ftp(false, false, b"-tail")?;
        run_single_stream(
            port,
            "resume",
            &dest,
            8,
            true,
            &db,
            &tokio_util::sync::CancellationToken::new(),
        )
        .await?;
        assert_eq!(tokio::fs::read(&dest).await?, b"abc-tail");
        assert_eq!(stored_progress(&db, "resume").await?, 8);
        let seen = commands.lock().map(|c| c.clone()).unwrap_or_default();
        assert!(seen.iter().any(|c| c == "REST 3"), "{seen:?}");
        remove_test_dir(&dir).await;
        Ok(())
    }

    // A finite, joined session. The caller controls the final reply separately
    // from data EOF, including intentionally withholding it until cancellation.
    async fn serve_window(
        listener: &tokio::net::TcpListener,
        restart: Option<usize>,
        body: &[u8],
    ) -> std::io::Result<tokio::net::TcpStream> {
        use tokio::io::AsyncWriteExt;
        let (control, mut stream) = open_window(listener, restart).await?;
        stream.write_all(body).await?;
        stream.shutdown().await?;
        Ok(control)
    }

    async fn open_window(
        listener: &tokio::net::TcpListener,
        restart: Option<usize>,
    ) -> std::io::Result<(tokio::net::TcpStream, tokio::net::TcpStream)> {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        let (control, _) = listener.accept().await?;
        let mut control = BufReader::new(control);
        control.get_mut().write_all(b"220 ready\r\n").await?;
        let mut line = String::new();
        for (command, reply) in [
            ("USER u", "331 password"),
            ("PASS p", "230 ready"),
            ("TYPE I", "200 binary"),
        ] {
            line.clear();
            control.read_line(&mut line).await?;
            assert_eq!(line.trim_end(), command);
            control
                .get_mut()
                .write_all(format!("{reply}\r\n").as_bytes())
                .await?;
        }
        if let Some(offset) = restart {
            line.clear();
            control.read_line(&mut line).await?;
            assert_eq!(line.trim_end(), format!("REST {offset}"));
            control.get_mut().write_all(b"350 restarting\r\n").await?;
        }
        line.clear();
        control.read_line(&mut line).await?;
        assert_eq!(line.trim_end(), "PASV");
        let data = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let port = data.local_addr()?.port();
        let reply = format!(
            "227 Entering Passive Mode (127,0,0,1,{},{})\r\n",
            port >> 8,
            port & 255
        );
        control.get_mut().write_all(reply.as_bytes()).await?;
        line.clear();
        control.read_line(&mut line).await?;
        assert_eq!(line.trim_end(), "RETR /file.bin");
        control.get_mut().write_all(b"150 opening data\r\n").await?;
        let (stream, _) = data.accept().await?;
        Ok((control.into_inner(), stream))
    }

    #[tokio::test]
    async fn periodic_prefix_survives_failed_completion_and_reopen()
    -> Result<(), Box<dyn std::error::Error>> {
        use tokio::io::AsyncWriteExt;
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("file.bin.fdownloading");
        let db = crate::db::Db::open(dir.path()).await?;
        let id = "periodic";
        let threshold = 1024 * 1024;
        let body = vec![b'a'; threshold + 3];
        let saved = body.len() as i64;
        let total = saved + 4;
        db.insert_task(id, "ftp://localhost/f", "f", "", 1, total, "", "", "", 1)
            .await?;
        let cancel = super::CancellationToken::new();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let server = async {
            let (mut control, mut data) = open_window(&listener, None).await?;
            data.write_all(&body[..threshold]).await?;
            while stored_progress(&db, id).await? != threshold as i64 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            data.write_all(&body[threshold..]).await?;
            // No EOF, next block, or cancellation to force the timed checkpoint.
            while stored_progress(&db, id).await? != saved {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(tokio::fs::read(&path).await?, body);
            data.write_all(b"tail").await?;
            data.shutdown().await?;
            control.write_all(b"426 failed\r\n").await?;
            Ok::<_, Box<dyn std::error::Error>>(())
        };
        let client = run_single_stream(port, id, &path, total, false, &db, &cancel);
        let (served, result) = tokio::time::timeout(Duration::from_secs(6), async {
            tokio::join!(server, client)
        })
        .await?;
        served?;
        assert!(matches!(result, Err(super::DownloadError::Other(_))));
        assert_eq!(stored_progress(&db, id).await?, saved);
        db.close().await;
        drop(db);

        // Simulate a crash after an uncommitted write reached disk.
        let mut original = body;
        original.extend_from_slice(b"junk");
        tokio::fs::write(&path, &original).await?;
        let db = crate::db::Db::open(dir.path()).await?;
        original[0] = b'x';
        tokio::fs::write(&path, &original).await?;
        assert!(matches!(
            run_single_stream(port, id, &path, total, true, &db, &cancel).await,
            Err(super::DownloadError::UnverifiedSource)
        ));
        assert_eq!(tokio::fs::read(&path).await?, original);
        original[0] = b'a';
        tokio::fs::write(&path, &original).await?;
        let server = async {
            let mut control = serve_window(&listener, Some(saved as usize), b"tail").await?;
            assert_eq!(stored_progress(&db, id).await?, saved);
            control.write_all(b"226 done\r\n").await?;
            Ok::<_, Box<dyn std::error::Error>>(())
        };
        // The first attempt was fresh: a retry cannot rely on a fixed
        // supports_range flag from before that attempt made its first receipt.
        let client = run_single_stream(port, id, &path, total, false, &db, &cancel);
        let (served, result) = tokio::time::timeout(Duration::from_secs(6), async {
            tokio::join!(server, client)
        })
        .await?;
        served?;
        result?;
        assert_eq!(stored_progress(&db, id).await?, total);
        assert_eq!(tokio::fs::read(&path).await?, original);
        let (member, _, _) = super::ftp_member(&db, id, &path, total, total).await?;
        original[saved as usize..].copy_from_slice(b"tail");
        assert_eq!(tokio::fs::read(&member).await?, original);
        db.close().await;
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn missing_private_ftp_member_never_adopts_or_resets_external_progress()
    -> anyhow::Result<()> {
        let data = tempfile::tempdir()?;
        let save = tempfile::tempdir()?;
        let container = std::fs::File::open(data.path())?;
        let workspace = fluxdown_storage_guard::Workspace::bind(data.path(), &container)?;
        let (db, _guard) = crate::db::Db::open_in_container(data.path(), workspace).await?;
        let id = "private-ftp";
        let external = save.path().join("f.fdownloading");
        tokio::fs::write(&external, b"old").await?;
        db.insert_task(
            id,
            "ftp://localhost/f",
            "f",
            save.path().to_str().unwrap(),
            1,
            8,
            "",
            "",
            "",
            1,
        )
        .await?;
        let stage = db.stage_path(id, external.clone())?;
        db.update_task_progress(id, 3).await?;
        assert!(matches!(
            super::ftp_prior(&db, id, &stage, 8).await,
            Err(super::DownloadError::UnverifiedSource)
        ));
        assert_eq!(db.load_task_by_id(id).await?.unwrap().downloaded_bytes, 3);
        db.update_task_progress(id, 0).await?;
        db.set_segments_epoch(id, 1).await?;
        db.segment_writer(id, 1)
            .initialize(&[(0, 0, 3), (1, 4, 7)])
            .await?;
        assert!(matches!(
            super::ftp_prior(&db, id, &stage, 8).await,
            Err(super::DownloadError::UnverifiedSource)
        ));
        assert_eq!(tokio::fs::read(external).await?, b"old");
        assert!(!stage.try_exists()?);
        db.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn ftp_receipt_and_progress_roll_back_together_on_revocation_or_storage_failure()
    -> Result<(), Box<dyn std::error::Error>> {
        use tokio::io::AsyncWriteExt;
        let id = "fenced";
        let db = single_stream_db(id, 12, 0).await?;
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("file.bin.fdownloading");
        let stage = super::FtpStage::acquire(path.clone(), id).await?;
        let raw = stage
            .guard
            .open_writer(&path, super::WriteMode::Create)
            .await?;
        let mut writer = tokio::io::BufWriter::new(raw);
        let run = db.claim_run(id, 1).await?;
        let mut prefix = super::FtpPrefix {
            db: &run,
            task: id,
            base: &path,
            total: 12,
            committed: 0,
            hash: Default::default(),
        };
        writer.write_all(b"abc").await?;
        super::Digest::update(&mut prefix.hash, b"abc");
        prefix
            .persist(&mut writer, &stage.guard, &path, 3, None, None)
            .await?;
        let saved = db.ftp_checkpoint(id).await?.ok_or("missing receipt")?;
        sqlx::query(
            "CREATE TRIGGER fail_ftp BEFORE UPDATE ON config WHEN NEW.key='ftp_resume_fenced'
             BEGIN SELECT RAISE(ABORT, 'injected FTP receipt failure'); END",
        )
        .execute(db.pool())
        .await?;
        writer.write_all(b"def").await?;
        super::Digest::update(&mut prefix.hash, b"def");
        assert!(matches!(
            prefix
                .persist(&mut writer, &stage.guard, &path, 6, None, None)
                .await,
            Err(super::DownloadError::Db(_))
        ));
        assert_eq!(stored_progress(&db, id).await?, 3);
        assert_eq!(db.ftp_checkpoint(id).await?.as_ref(), Some(&saved));
        sqlx::query("DROP TRIGGER fail_ftp")
            .execute(db.pool())
            .await?;
        run.release_run().await?;
        let successor = db.claim_run(id, 2).await?;
        assert!(matches!(
            prefix
                .persist(&mut writer, &stage.guard, &path, 6, None, None)
                .await,
            Err(super::DownloadError::Db(_))
        ));
        assert_eq!(stored_progress(&db, id).await?, 3);
        assert_eq!(db.ftp_checkpoint(id).await?.as_ref(), Some(&saved));
        successor.release_run().await?;
        Ok(())
    }

    #[tokio::test]
    async fn large_layout_uses_one_retr_and_commits_only_after_positive_reply()
    -> Result<(), Box<dyn std::error::Error>> {
        use tokio::io::AsyncWriteExt;
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("file.bin.fdownloading");
        let total = super::MAX_FTP_RESTART_WINDOW + 1;
        let id = "merged";
        let db = single_stream_db(id, total, 9).await?;
        db.set_segments_epoch(id, 1).await?;
        let layout = db.segment_writer(id, 1);
        layout
            .initialize(&[
                (0, 0, 2),
                (1, 3, 7),
                (2, 8, total - 4),
                (3, total - 3, total - 1),
            ])
            .await?;
        layout
            .checkpoint_batch(&[
                (0, 3, 0, 2),
                (1, 1, 3, 7),
                (2, 2, 8, total - 4),
                (3, 3, total - 3, total - 1),
            ])
            .await?;
        let mut original = vec![b'_'; total as usize];
        original[..4].copy_from_slice(b"head");
        original[8..10].copy_from_slice(b"ok");
        original[total as usize - 3..].copy_from_slice(b"end");
        tokio::fs::write(&path, &original).await?;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = fake_ftp_url(listener.local_addr()?.port());
        let (tx, _rx) = tokio::sync::mpsc::channel(64);
        let cancel = super::CancellationToken::new();
        let sink: Arc<dyn super::EventSink> = Arc::new(crate::NoopSink);
        let limiter = super::SpeedLimiter::new(0);
        let proxy = super::ProxyConfig::default();
        let tracker = super::TransferTracker::new();
        let mut network = vec![b'x'; total as usize];
        for attempt in 0..3 {
            let server = async {
                if attempt != 2 {
                    let mut control = serve_window(&listener, None, &network).await?;
                    assert_eq!(layout.committed(1, 3, 7).await?, 1);
                    let reply = if attempt == 0 {
                        b"426 stop\r\n"
                    } else {
                        b"226 done\r\n"
                    };
                    control.write_all(reply).await?;
                }
                Ok::<_, Box<dyn std::error::Error>>(())
            };
            let client = super::ftp_download_multi_segment(
                id, &url, &path, total, 4, &db, &tx, &cancel, &limiter, &proxy, &tracker, &sink, 1,
                4,
            );
            let (served, result) = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(server, client)
            })
            .await?;
            served?;
            assert_eq!(tokio::fs::read(&path).await?, original);
            if attempt == 0 {
                assert!(matches!(result, Err(super::DownloadError::Other(_))));
                assert_eq!(layout.committed(1, 3, 7).await?, 1);
                assert_eq!(stored_progress(&db, id).await?, 9);
                assert!(db.ftp_checkpoint(id).await?.is_none());
                continue;
            }
            let stage = result?;
            assert_eq!(stored_progress(&db, id).await?, total);
            assert_eq!(layout.committed(1, 3, 7).await?, 5);
            network[..4].copy_from_slice(b"head");
            network[8..10].copy_from_slice(b"ok");
            network[total as usize - 3..].copy_from_slice(b"end");
            assert_eq!(tokio::fs::read(&stage.path).await?, network);
        }
        Ok(())
    }

    #[test]
    fn large_fresh_layout_does_not_repeat_full_retr_per_connection() {
        let limit = super::MAX_FTP_RESTART_WINDOW;
        assert_eq!(super::fresh_ftp_segments(4 * limit, 8, 4), 4);
        assert_eq!(super::fresh_ftp_segments(4 * limit + 1, 8, 4), 1);
        assert_eq!(super::fresh_ftp_segments(3 * limit - 1, 3, 4), 1);
        assert_eq!(super::fresh_ftp_segments(3 * limit, 3, 2), 1);
    }

    #[tokio::test]
    async fn rest_probe_requires_one_byte_eof_and_positive_completion()
    -> Result<(), Box<dyn std::error::Error>> {
        use tokio::io::AsyncWriteExt;
        for (body, reply, expected) in [
            (b"".as_slice(), None, false),
            (b"abcdefgh", None, false),
            (b"h", Some("426 failed\r\n"), false),
            (b"h", Some("226 complete\r\n"), true),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let url = fake_ftp_url(listener.local_addr()?.port());
            let proxy = super::ProxyConfig::default();
            let cancel = super::CancellationToken::new();
            let server = async {
                let mut control = serve_window(&listener, Some(7), body).await?;
                if let Some(reply) = reply {
                    control.write_all(reply.as_bytes()).await?;
                }
                Ok::<_, std::io::Error>(())
            };
            let client = super::verify_ftp_rest_honoured(&url, &proxy, 8, &cancel, None);
            let (served, result) = tokio::time::timeout(Duration::from_secs(3), async {
                tokio::join!(server, client)
            })
            .await?;
            served?;
            if reply.is_some_and(|reply| reply.starts_with("426")) {
                assert!(matches!(result, Err(super::DownloadError::Other(_))));
            } else {
                assert_eq!(result?, expected);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn probed_rest_does_not_authorize_a_different_retr_or_an_unconfirmed_window()
    -> Result<(), Box<dyn std::error::Error>> {
        use tokio::io::AsyncWriteExt;
        for (body, reply, accepted) in [
            (b"abcdefgh".as_slice(), None, false), // ignored REST, enough bytes to fill the member
            (b"def", None, false),                 // exact member, incomplete suffix
            (b"defgh", Some("426 aborted\r\n"), false),
            (b"defgh", Some("226 complete\r\n"), true),
        ] {
            let dir = tempfile::tempdir()?;
            let path = dir.path().join("member.fdownloading");
            tokio::fs::write(&path, b"abc*****").await?;
            let id = "actual-retr";
            let db = single_stream_db(id, 8, 3).await?;
            let run = db.claim_run(id, 1).await?;
            run.set_segments_epoch(id, 1).await?;
            let layout = run.segment_writer(id, 1);
            layout
                .initialize(&[(0, 0, 2), (1, 3, 5), (2, 6, 7)])
                .await?;
            layout.checkpoint(0, 3, 0, 2).await?;
            let states = std::sync::Mutex::new(
                run.load_segments(id)
                    .await?
                    .into_iter()
                    .map(|row| super::SegmentProgressInfo {
                        index: row.index,
                        start_byte: row.start_byte,
                        end_byte: row.end_byte,
                        downloaded_bytes: row.downloaded_bytes,
                        active: Some(false),
                    })
                    .collect(),
            );
            let guard = super::TempFileGuard::acquire(&path, id).await?;
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let url = fake_ftp_url(listener.local_addr()?.port());
            let proxy = super::ProxyConfig::default();
            let cancel = super::CancellationToken::new();
            let (tx, _rx) = tokio::sync::mpsc::channel(8);
            let client = async {
                assert!(super::verify_ftp_rest_honoured(&url, &proxy, 8, &cancel, None).await?);
                super::ftp_do_segment(
                    &guard,
                    id,
                    1,
                    &url,
                    &path,
                    3,
                    3,
                    5,
                    &cancel,
                    8,
                    &run,
                    &tx,
                    &states,
                    &super::SpeedLimiter::new(0),
                    &proxy,
                    &super::TransferTracker::new(),
                    1,
                    2,
                )
                .await
            };
            let server = async {
                serve_window(&listener, Some(7), b"h")
                    .await?
                    .write_all(b"226 complete\r\n")
                    .await?;
                let mut control = serve_window(&listener, Some(3), body).await?;
                assert_eq!(tokio::fs::read(&path).await?, b"abc*****");
                assert_eq!(run.load_segments(id).await?[1].downloaded_bytes, 0);
                if let Some(reply) = reply {
                    control.write_all(reply.as_bytes()).await?;
                }
                Ok::<_, Box<dyn std::error::Error>>(())
            };
            let (served, result) = tokio::time::timeout(Duration::from_secs(3), async {
                tokio::join!(server, client)
            })
            .await?;
            served?;
            assert_eq!(result.is_ok(), accepted, "{result:?}");
            let expected = if accepted { b"abcdef**" } else { b"abc*****" };
            assert_eq!(tokio::fs::read(&path).await?, expected);
            let rows = run.load_segments(id).await?;
            assert_eq!(rows[0].downloaded_bytes, 3);
            assert_eq!(rows[1].downloaded_bytes, if accepted { 3 } else { 0 });
            assert_eq!(rows[2].downloaded_bytes, 0);
            run.release_run().await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn single_retr_joins_before_checkpoint_and_interrupts_stalled_completion()
    -> Result<(), Box<dyn std::error::Error>> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        for (resume, cancel_after_eof) in [(false, false), (true, false), (true, true)] {
            let dir = tempfile::tempdir()?;
            let path = dir.path().join("rest.fdownloading");
            let before = if resume { 3 } else { 0 };
            if resume {
                tokio::fs::write(&path, b"abc").await?;
            }
            let id = "single-retr";
            let db = single_stream_db(id, 8, before).await?;
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let port = listener.local_addr()?.port();
            let cancel = super::CancellationToken::new();
            let server = async {
                let body = &b"abcdefgh"[before as usize..];
                let mut control = serve_window(&listener, resume.then_some(3), body).await?;
                assert_eq!(stored_progress(&db, id).await?, before);
                if cancel_after_eof {
                    cancel.cancel();
                    assert_eq!(
                        control.read(&mut [0]).await?,
                        0,
                        "reader must close the control socket"
                    );
                } else {
                    control.write_all(b"426 aborted\r\n").await?;
                }
                Ok::<_, Box<dyn std::error::Error>>(())
            };
            let client = run_single_stream(port, id, &path, 8, true, &db, &cancel);
            let (served, result) = tokio::time::timeout(Duration::from_secs(3), async {
                tokio::join!(server, client)
            })
            .await?;
            served?;
            if cancel_after_eof {
                assert!(matches!(result, Err(super::DownloadError::Cancelled)));
            } else {
                assert!(
                    matches!(result, Err(super::DownloadError::Other(m)) if m.contains("did not complete cleanly"))
                );
            }
            assert_eq!(stored_progress(&db, id).await?, before);
            if resume {
                assert_eq!(tokio::fs::read(&path).await?, b"abc");
            } else {
                assert!(!tokio::fs::try_exists(&path).await?);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn ftp_source_change_and_unproved_length_preserve_old_evidence()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("old.fdownloading");
        let id = "changed";
        let db = single_stream_db(id, 8, 3).await?;
        db.update_task_url(id, "ftp://localhost/other").await?;
        for total in [8, 9] {
            // A missing object cannot erase an outstanding watermark either.
            assert!(matches!(
                super::ftp_prior(&db, id, &path, total).await,
                Err(super::DownloadError::UnverifiedSource)
            ));
            tokio::fs::write(&path, b"abc").await?;
            assert!(matches!(
                super::ftp_prior(&db, id, &path, total).await,
                Err(super::DownloadError::UnverifiedSource)
            ));
            assert!(db.task_source_changed(id).await?);
            assert_eq!(stored_progress(&db, id).await?, 3);
            assert_eq!(tokio::fs::read(&path).await?, b"abc");
            tokio::fs::remove_file(&path).await?;
        }
        let unproved = single_stream_db(id, 8, 0).await?;
        for bytes in [b"abc".as_slice(), b"abcdefgh"] {
            tokio::fs::write(&path, bytes).await?;
            assert!(matches!(
                super::ftp_prior(&unproved, id, &path, 8).await,
                Err(super::DownloadError::UnverifiedSource)
            ));
            assert_eq!(tokio::fs::read(&path).await?, bytes);
            assert_eq!(stored_progress(&unproved, id).await?, 0);
        }
        Ok(())
    }

    #[tokio::test]
    async fn rejected_rest_preserves_partial_and_checkpoint_across_attempts()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::downloader::DownloadError;
        const PAYLOAD: &[u8] = b"reset-payload";
        let dir = new_test_dir("rest_rejected").await?;
        let dest = dir.join("file.bin.fdownloading");
        tokio::fs::write(&dest, b"abc").await?;
        let db = single_stream_db("rest", PAYLOAD.len() as i64, 3).await?;
        let (port, _, _) = spawn_fake_ftp_with_options(false, false, true, PAYLOAD, None, None)?;
        let cancel = tokio_util::sync::CancellationToken::new();

        for _ in 0..2 {
            let result = run_single_stream(
                port,
                "rest",
                &dest,
                PAYLOAD.len() as i64,
                true,
                &db,
                &cancel,
            )
            .await;
            assert!(
                matches!(result, Err(DownloadError::UnverifiedSource)),
                "{result:?}"
            );
            assert_eq!(tokio::fs::read(&dest).await?, b"abc");
            assert_eq!(stored_progress(&db, "rest").await?, 3);
        }
        remove_test_dir(&dir).await;
        Ok(())
    }

    #[tokio::test]
    async fn cancel_before_first_byte_creates_no_file_and_keeps_partial()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::downloader::DownloadError;
        const PAYLOAD: &[u8] = b"cancel-payload";
        let dir = new_test_dir("cancel_first_byte").await?;
        let db = single_stream_db("cancel", PAYLOAD.len() as i64, 0).await?;
        let (port, _, _) = spawn_fake_ftp(false, false, PAYLOAD)?;
        let cancel = tokio_util::sync::CancellationToken::new();
        cancel.cancel();

        let fresh = dir.join("fresh.fdownloading");
        let result = run_single_stream(
            port,
            "cancel",
            &fresh,
            PAYLOAD.len() as i64,
            true,
            &db,
            &cancel,
        )
        .await;
        assert!(
            matches!(result, Err(DownloadError::Cancelled)),
            "{result:?}"
        );
        assert!(!tokio::fs::try_exists(&fresh).await?);

        let partial = dir.join("partial.fdownloading");
        tokio::fs::write(&partial, b"abc").await?;
        let result = run_single_stream(
            port,
            "cancel",
            &partial,
            PAYLOAD.len() as i64,
            true,
            &db,
            &cancel,
        )
        .await;
        assert!(
            matches!(result, Err(DownloadError::Cancelled)),
            "{result:?}"
        );
        assert_eq!(tokio::fs::read(&partial).await?, b"abc");
        assert_eq!(stored_progress(&db, "cancel").await?, 0);
        remove_test_dir(&dir).await;
        Ok(())
    }

    #[test]
    fn retr_falls_back_to_epsv_when_pasv_is_refused() -> Result<(), Box<dyn std::error::Error>> {
        const PAYLOAD: &[u8] = b"epsv-fallback-payload";
        let (port, connections, commands) = spawn_fake_ftp(true, false, PAYLOAD)?;
        let url = fake_ftp_url(port);
        let stop = super::FtpInterrupt::default();
        let mut ftp = super::ftp_connect_sync_with_proxy(&url, None, &stop)?;

        let mut stream =
            super::open_data_with_epsv_fallback(&mut ftp, &url, None, Some(5), &stop, |f| {
                f.retr_as_stream(&url.path)
            })?;
        let mut received = Vec::new();
        stream.read_to_end(&mut received)?;

        assert_eq!(received, PAYLOAD);
        assert_eq!(connections.load(Ordering::SeqCst), 2);
        let seen = commands.lock().map(|c| c.clone()).unwrap_or_default();
        assert!(seen.iter().any(|c| c == "PASV"), "{seen:?}");
        assert!(seen.iter().any(|c| c == "EPSV"), "{seen:?}");
        // 新连接上要重新发 REST，断点偏移不能丢。
        assert!(seen.iter().any(|c| c == "REST 5"), "{seen:?}");
        Ok(())
    }

    #[test]
    fn retr_rejection_does_not_trigger_epsv_fallback() -> Result<(), Box<dyn std::error::Error>> {
        let (port, connections, commands) = spawn_fake_ftp(false, true, b"")?;
        let url = fake_ftp_url(port);
        let stop = super::FtpInterrupt::default();
        let mut ftp = super::ftp_connect_sync_with_proxy(&url, None, &stop)?;

        let result = super::open_data_with_epsv_fallback(&mut ftp, &url, None, None, &stop, |f| {
            f.retr_as_stream(&url.path)
        });

        assert!(result.is_err());
        assert_eq!(connections.load(Ordering::SeqCst), 1);
        let seen = commands.lock().map(|c| c.clone()).unwrap_or_default();
        assert!(!seen.iter().any(|c| c == "EPSV"), "{seen:?}");
        Ok(())
    }
}
