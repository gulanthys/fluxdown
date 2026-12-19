//! 插件 `maxRangeBytes`（`RequestSpec::max_range_bytes`）的确定性 e2e。
//!
//! 本地 raw-tokio HTTP/1.1 服务器模拟「网盘 CDN 直链」：HEAD、无 Range、开放式
//! `bytes=N-`、跨度超过上限的 Range 一律 403，只有跨度 ≤ 上限的有界 Range 才回 206。
//! 声明了上限的任务必须在多段 / 单流 / hint 跳过探测 / 回退单流各条路径上都完整下完，
//! 且服务器从未见到违规请求；同一服务器上不声明上限的单流任务则被拒绝（对照组）。

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fluxdown_engine::db::Db;
use fluxdown_engine::downloader::{
    DownloadParams, ProgressUpdate, RequestSpec, build_client, run_download,
};
use fluxdown_engine::events::{EngineEvent, EventSink};
use fluxdown_engine::proxy_config::ProxyConfig;
use fluxdown_engine::speed_limiter::SpeedLimiter;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

const KIB: usize = 1024;
/// 服务器接受的最大 Range 跨度，也是任务声明的 `maxRangeBytes`。
const CAP: usize = 256 * KIB;
const TEST_UA: &str = "FluxDownMaxRangeTest/1.0";
const LAST_MODIFIED: &str = "Wed, 01 Jan 2025 00:00:00 GMT";

struct NoopTestSink;
impl EventSink for NoopTestSink {
    fn emit(&self, _event: EngineEvent) {}
}

/// 确定性伪随机 body（LCG）。
fn gen_body(len: usize, seed: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(len);
    let mut x = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
    while out.len() < len {
        x = x
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        out.extend_from_slice(&x.to_le_bytes());
    }
    out.truncate(len);
    out
}

// ===========================================================================
// 严格服务器
// ===========================================================================

#[derive(Clone, Copy, Debug)]
struct Served {
    start: usize,
    span: usize,
    /// ETag 版本（1 / 2）。
    version: u8,
}

struct ServerState {
    body: Arc<Vec<u8>>,
    /// 第 N 个数据请求（跨度 > 1）之后换成新版本，同时替换 ETag 和正文。
    previous: Option<(usize, Vec<u8>)>,
    /// 违规请求数：无 Range、开放式 Range、跨度超过 [`CAP`]。
    violations: AtomicUsize,
    data_gets: AtomicUsize,
    served: Mutex<Vec<Served>>,
}

struct TestServer {
    port: u16,
    state: Arc<ServerState>,
    accept_task: tokio::task::JoinHandle<()>,
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.accept_task.abort();
    }
}

impl TestServer {
    fn violations(&self) -> usize {
        self.state.violations.load(Ordering::SeqCst)
    }

    fn served(&self) -> Vec<Served> {
        self.state.served.lock().expect("served").clone()
    }

    /// 已回 206 的最大跨度。
    fn max_span(&self) -> usize {
        self.served().iter().map(|s| s.span).max().unwrap_or(0)
    }
}

async fn start_server(body: &Arc<Vec<u8>>, flip_after: Option<usize>) -> TestServer {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("local_addr").port();
    let state = Arc::new(ServerState {
        body: body.clone(),
        previous: flip_after.map(|n| (n, gen_body(body.len(), 0xA1))),
        violations: AtomicUsize::new(0),
        data_gets: AtomicUsize::new(0),
        served: Mutex::new(Vec::new()),
    });
    let shared = state.clone();
    let accept_task = tokio::spawn(async move {
        let mut conns = tokio::task::JoinSet::new();
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let state = shared.clone();
            conns.spawn(async move {
                if let Err(error) = serve_conn(stream, state).await {
                    assert!(
                        matches!(
                            error.kind(),
                            std::io::ErrorKind::BrokenPipe
                                | std::io::ErrorKind::ConnectionReset
                                | std::io::ErrorKind::ConnectionAborted
                                | std::io::ErrorKind::UnexpectedEof
                        ),
                        "test server connection failed: {error}"
                    );
                }
            });
            while conns.try_join_next().is_some() {}
        }
    });
    TestServer {
        port,
        state,
        accept_task,
    }
}

async fn reject(stream: &mut TcpStream) -> std::io::Result<()> {
    stream
        .write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
        .await?;
    stream.shutdown().await
}

#[derive(Debug, PartialEq, Eq)]
enum Request {
    Head,
    Invalid,
    Range(usize, usize),
}

async fn read_range(stream: &mut TcpStream) -> std::io::Result<Request> {
    let mut buf = Vec::with_capacity(1024);
    let mut tmp = [0u8; 1024];
    loop {
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            return Ok(Request::Invalid);
        }
        buf.extend_from_slice(&tmp[..n]);
        if buf.windows(4).any(|w| w == b"\r\n\r\n") {
            break;
        }
        if buf.len() > 64 * 1024 {
            return Ok(Request::Invalid);
        }
    }
    let text = String::from_utf8_lossy(&buf);
    let mut is_head = false;
    // (起点, 终点)；终点缺省 = 开放式。
    let mut range: Option<(usize, Option<usize>)> = None;
    for (i, line) in text.split("\r\n").enumerate() {
        if i == 0 {
            is_head = line.starts_with("HEAD ");
            continue;
        }
        if let Some((name, value)) = line.split_once(':')
            && name.trim().eq_ignore_ascii_case("range")
            && let Some(v) = value.trim().strip_prefix("bytes=")
            && let Some((s, e)) = v.split_once('-')
            && let Ok(start) = s.trim().parse::<usize>()
        {
            range = Some((start, e.trim().parse::<usize>().ok()));
        }
    }

    Ok(match range {
        _ if is_head => Request::Head,
        Some((start, Some(end))) if start <= end => Request::Range(start, end),
        _ => Request::Invalid,
    })
}

async fn serve_conn(mut stream: TcpStream, state: Arc<ServerState>) -> std::io::Result<()> {
    let total = state.body.len();
    let (start, end) = match read_range(&mut stream).await? {
        Request::Head => return reject(&mut stream).await,
        Request::Invalid => {
            state.violations.fetch_add(1, Ordering::SeqCst);
            return reject(&mut stream).await;
        }
        Request::Range(start, end) => (start, end),
    };
    if start >= total {
        let head = format!(
            "HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */{total}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
        stream.write_all(head.as_bytes()).await?;
        return stream.shutdown().await;
    }
    let span = end.saturating_sub(start) + 1;
    if span > CAP {
        state.violations.fetch_add(1, Ordering::SeqCst);
        return reject(&mut stream).await;
    }
    let end = end.min(total - 1);
    let len = end - start + 1;
    let (version, body) = match &state.previous {
        Some((n, _)) if span > 1 && state.data_gets.fetch_add(1, Ordering::SeqCst) >= *n => {
            (2, state.body.as_slice())
        }
        Some((_, old)) => (1, old.as_slice()),
        None => (1, state.body.as_slice()),
    };
    state.served.lock().expect("served").push(Served {
        start,
        span: len,
        version,
    });
    let head = format!(
        "HTTP/1.1 206 Partial Content\r\nContent-Length: {len}\r\nContent-Range: bytes {start}-{end}/{total}\r\nAccept-Ranges: bytes\r\nETag: \"max-range-v{version}\"\r\nLast-Modified: {LAST_MODIFIED}\r\nContent-Type: application/octet-stream\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(&body[start..=end]).await?;
    stream.flush().await?;
    stream.shutdown().await
}

// ===========================================================================
// run_download 驱动
// ===========================================================================

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Restart {
    Unsatisfiable,
    Changed,
    ChangedAgain,
    MissingEtag,
    WrongTotal,
    DuplicateRange,
    ShortBody,
    LongBody,
    Repeated416,
    Cancel,
    BadChecksum,
}

struct Script<'a> {
    listener: TcpListener,
    body: &'a [u8],
    case: Restart,
}

#[derive(Clone, Copy)]
struct Scenario {
    segments: i32,
    /// 跳过探测（插件 ephemeral + totalBytes）。
    hint: bool,
    cap: Option<i64>,
}

struct RunOutcome {
    status: i32,
    staged_bytes: i64,
    dest: PathBuf,
    _temp: tempfile::TempDir,
}

async fn run(tag: &str, server: &TestServer, sc: Scenario) -> RunOutcome {
    run_at(tag, server.port, server.state.body.len(), sc, None).await
}

async fn run_at(
    tag: &str,
    port: u16,
    total: usize,
    sc: Scenario,
    script: Option<Script<'_>>,
) -> RunOutcome {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    #[cfg(windows)]
    let base = PathBuf::from(base.to_str().unwrap().trim_start_matches(r"\\?\"));
    let dir = base.join("out");
    std::fs::create_dir(&dir).unwrap();
    let index = super::realtest::restart_registry(&base, &dir).await;
    let data = base.join("data");
    let scope = index
        .acquire(&data, fluxdown_storage_guard::Role::Engine)
        .unwrap();
    let (db, _owner) = Db::open_registered(&data, None, scope).await.unwrap();
    let task_id = format!("maxrange-{tag}");
    let url = format!("http://127.0.0.1:{port}/file.bin");
    let file_name = "file.bin";
    let total = total as i64;
    db.insert_task(
        &task_id,
        &url,
        file_name,
        &dir.to_string_lossy(),
        sc.segments,
        total,
        "",
        "",
        "",
        0,
    )
    .await
    .expect("insert_task");

    let (tx, mut rx) = mpsc::channel::<ProgressUpdate>(256);
    let collector = tokio::spawn(async move {
        let mut status = 0;
        let mut staged_bytes = 0;
        while let Some(u) = rx.recv().await {
            if matches!(u.status, 3 | 4) {
                status = u.status;
            }
            if u.staged_download {
                staged_bytes = staged_bytes.max(u.downloaded_bytes);
            }
        }
        (status, staged_bytes)
    });

    let params = DownloadParams {
        spawn_gen: 1,
        unattended: false,
        preprobed: None,
        interceptor: fluxdown_engine::intercept::noop(),
        connection_cap: 0,
        run_meta: fluxdown_engine::intercept::RunMeta::default(),
        auto_proxy: None,
        multi_nic: None,
        auto_max_connections: 0,
        task_id: task_id.clone(),
        url,
        save_dir: dir.to_string_lossy().to_string(),
        file_name: file_name.to_string(),
        segment_count: sc.segments,
        is_resume: false,
        range_verified: !sc.hint,
        db: db.clone(),
        client: build_client(&ProxyConfig::default(), TEST_UA).expect("build_client"),
        progress_tx: tx,
        cancel_token: CancellationToken::new(),
        speed_limiter: SpeedLimiter::new(0),
        cookies: String::new(),
        referrer: String::new(),
        hint_file_size: if sc.hint { total } else { 0 },
        proxy_config: ProxyConfig::default(),
        sink: Arc::new(NoopTestSink),
        selector: Arc::new(fluxdown_engine::NoopSelection),
        checksum: if script
            .as_ref()
            .is_some_and(|s| s.case == Restart::BadChecksum)
        {
            format!("sha256={}", "0".repeat(64))
        } else {
            String::new()
        },
        extra_headers: std::collections::HashMap::new(),
        spec: RequestSpec {
            max_range_bytes: sc.cap,
            ..RequestSpec::empty_get()
        },
        audio_url: None,
        use_server_time: false,
        overwrite: fluxdown_engine::file_exists::OverwritePolicy::Never,
        ffmpeg_path: None,
        cdn: fluxdown_engine::cdn::CdnTaskInput::default(),
    };

    tokio::time::timeout(Duration::from_secs(60), async {
        if let Some(script) = script {
            script.drive(params, &dir, &data).await;
        } else {
            run_download(params).await;
        }
    })
    .await
    .expect("run_download must finish within 60s");
    let (status, staged_bytes) = collector
        .await
        .expect("test background task must not panic");

    db.close().await;
    RunOutcome {
        status,
        staged_bytes,
        dest: dir.join(file_name),
        _temp: temp,
    }
}

impl Script<'_> {
    async fn drive(&self, params: DownloadParams, dir: &Path, data: &Path) {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .connect_with(
                sqlx::sqlite::SqliteConnectOptions::new()
                    .filename(data.join("flux_down.db"))
                    .read_only(true),
            )
            .await
            .unwrap();
        let old = gen_body(CAP, 0xA7);
        let checkpoint = dir.join("file.bin.fdownloading");
        let cancel = params.cancel_token.clone();
        let total = self.body.len();
        let assert_original = async || {
            assert!(tokio::fs::read(&checkpoint).await.unwrap() == old);
            let row: (i64, i64, i64, String, String, String) = sqlx::query_as(
                "SELECT http_single_resume_bytes, downloaded_bytes, total_bytes,
                        orig_etag, orig_last_modified, http_partial_name FROM tasks",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(
                row,
                (
                    CAP as i64,
                    CAP as i64,
                    total as i64,
                    "\"v1\"".into(),
                    LAST_MODIFIED.into(),
                    "file.bin.fdownloading".into()
                )
            );
        };
        // Every request is a barrier: the previous window must already be durable.
        // The first v2 response is deliberately shorter than the requested range.
        let starts = [0, CAP, 0, CAP / 2, CAP + CAP / 2];
        let mut seen = 0;
        let serve = async {
            loop {
                let (mut stream, _) = self.listener.accept().await.unwrap();
                let i = seen;
                seen += 1;
                let start = starts[i];
                let end = (start + CAP).min(total) - 1;
                assert_eq!(
                    read_range(&mut stream).await.unwrap(),
                    Request::Range(start, end),
                    "{:?} request {i}",
                    self.case
                );
                if i > 0 {
                    assert_original().await;
                }
                if i >= 3 {
                    let mut stages = restart_dirs(dir);
                    let stage = stages.next().expect("missing independent restart");
                    assert!(stages.next().is_none());
                    assert!(
                        tokio::fs::read(stage.join("download")).await.unwrap()
                            == self.body[..start]
                    );
                }
                if i == 3 && self.case == Restart::Cancel {
                    cancel.cancel();
                    std::future::pending::<()>().await;
                }
                let reply = self.reply(&mut stream, i, start, end, &old).await;
                if let Err(error) = reply {
                    // The rejected response may be dropped immediately after its headers.
                    assert!(
                        matches!(
                            error.kind(),
                            std::io::ErrorKind::BrokenPipe
                                | std::io::ErrorKind::ConnectionReset
                                | std::io::ErrorKind::ConnectionAborted
                        ),
                        "{error}"
                    );
                }
            }
        };
        tokio::select! {
            () = run_download(params) => {}
            _ = serve => unreachable!(),
        }
        let success = matches!(self.case, Restart::Changed | Restart::Unsatisfiable);
        let complete_body = success || self.case == Restart::BadChecksum;
        assert_eq!(seen, if complete_body { 5 } else { 4 }, "{:?}", self.case);
        if success {
            assert!(!checkpoint.try_exists().unwrap());
        } else {
            assert_original().await;
        }
        assert!(restart_dirs(dir).next().is_none(), "{:?}", self.case);
        pool.close().await;
    }

    async fn reply(
        &self,
        stream: &mut TcpStream,
        i: usize,
        start: usize,
        end: usize,
        old: &[u8],
    ) -> std::io::Result<()> {
        let mut total = self.body.len();
        if (i == 1 && self.case != Restart::Changed)
            || (i == 3 && self.case == Restart::Repeated416)
        {
            let head = format!(
                "HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */{total}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
            stream.write_all(head.as_bytes()).await?;
            return stream.shutdown().await;
        }
        let end = if i == 2 { CAP / 2 - 1 } else { end };
        let mut etag = if i == 0 {
            "ETag: \"v1\"\r\n"
        } else {
            "ETag: \"v2\"\r\n"
        };
        let mut last = end;
        if i == 3 {
            match self.case {
                Restart::ChangedAgain => etag = "ETag: \"v3\"\r\n",
                Restart::MissingEtag => etag = "",
                Restart::WrongTotal => total += 1,
                Restart::ShortBody => last -= 1,
                Restart::LongBody => last += 1,
                _ => {}
            }
        }
        let range = format!("Content-Range: bytes {start}-{end}/{total}\r\n");
        let extra = if i == 3 && self.case == Restart::DuplicateRange {
            range.as_str()
        } else {
            ""
        };
        // EOF-delimited malformed bodies test actual bytes, not just Content-Length.
        let length = if last == end {
            format!("Content-Length: {}\r\n", end - start + 1)
        } else {
            String::new()
        };
        let head = format!(
            "HTTP/1.1 206 Partial Content\r\n{range}{extra}{length}{etag}Last-Modified: {LAST_MODIFIED}\r\nContent-Type: application/octet-stream\r\nConnection: close\r\n\r\n"
        );
        stream.write_all(head.as_bytes()).await?;
        let bytes = if i == 0 { old } else { self.body };
        stream.write_all(&bytes[start..=last]).await?;
        stream.shutdown().await
    }
}

fn restart_dirs(dir: &Path) -> impl Iterator<Item = PathBuf> {
    std::fs::read_dir(dir).unwrap().filter_map(|entry| {
        let entry = entry.unwrap();
        entry
            .file_name()
            .to_string_lossy()
            .starts_with(".fluxdown-restart-")
            .then(|| entry.path())
    })
}

async fn exercise_restart(case: Restart) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let body = gen_body(2 * CAP + 777, 0xB7);
    let script = Script {
        listener,
        body: &body,
        case,
    };
    let out = run_at("restart", port, body.len(), capped(1, true), Some(script)).await;
    assert!(out.staged_bytes >= (CAP / 2) as i64, "{case:?}");
    match case {
        Restart::Unsatisfiable | Restart::Changed => {
            assert_eq!(out.status, 3, "{case:?}");
            assert_eq!(out.staged_bytes, body.len() as i64);
            assert!(tokio::fs::read(out.dest).await.unwrap() == body);
        }
        _ => {
            assert_eq!(
                out.status,
                if case == Restart::Cancel { 0 } else { 4 },
                "{case:?}"
            );
            assert!(!out.dest.try_exists().unwrap());
        }
    }
}

#[tokio::test]
async fn capped_416_stages_contiguous_windows_without_repeating_the_first() {
    exercise_restart(Restart::Unsatisfiable).await;
}

#[tokio::test]
async fn capped_validator_change_stages_only_the_new_version() {
    exercise_restart(Restart::Changed).await;
}

#[tokio::test]
async fn capped_restart_preserves_the_checkpoint_on_failure() {
    for case in [
        Restart::ChangedAgain,
        Restart::MissingEtag,
        Restart::WrongTotal,
        Restart::DuplicateRange,
        Restart::ShortBody,
        Restart::LongBody,
        Restart::Repeated416,
        Restart::Cancel,
        Restart::BadChecksum,
    ] {
        exercise_restart(case).await;
    }
}

async fn assert_complete_and_capped(out: &RunOutcome, server: &TestServer, body: &[u8]) {
    assert_eq!(out.status, 3, "task must complete");
    let got = tokio::fs::read(&out.dest).await.expect("read dest");
    assert_eq!(got.len(), body.len(), "dest length mismatch");
    assert!(got == body, "dest bytes differ from origin body");
    assert_eq!(
        server.violations(),
        0,
        "engine sent requests the capped endpoint rejects"
    );
    assert!(
        server.max_span() <= CAP,
        "served span {} exceeds the cap {CAP}",
        server.max_span()
    );
    // 整个文件只能由 ≤ CAP 的窗口拼成：数据请求数不少于 ceil(len / CAP)。
    let windows = server.served().iter().filter(|s| s.span > 1).count();
    assert!(
        windows >= body.len().div_ceil(CAP),
        "expected at least {} windowed requests, got {windows}",
        body.len().div_ceil(CAP)
    );
}

fn capped(segments: i32, hint: bool) -> Scenario {
    Scenario {
        segments,
        hint,
        cap: Some(CAP as i64),
    }
}

// ===========================================================================
// 场景
// ===========================================================================

/// 探测路径 + 多段：HEAD 403、`bytes=0-0` 206 的探测照常通过；每个分段 worker 在自己的
/// 区间内逐窗口请求直到段完成。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn capped_multi_segment_probe_downloads_complete_file() {
    let body = Arc::new(gen_body(3 * 1024 * KIB + 12_345, 0xB1));
    let server = start_server(&body, None).await;
    let out = run("multi_probe", &server, capped(4, false)).await;
    assert_complete_and_capped(&out, &server, &body).await;
}

/// 探测路径 + 单流：全新下载也必须是有界 Range 窗口，窗口间由外层循环衔接。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn capped_single_stream_probe_downloads_complete_file() {
    let body = Arc::new(gen_body(1024 * KIB + 777, 0xB2));
    let server = start_server(&body, None).await;
    let out = run("single_probe", &server, capped(1, false)).await;
    assert_complete_and_capped(&out, &server, &body).await;
}

/// hint（跳过探测）+ 多段：首连接不再是无 Range 的 plain GET。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn capped_hint_multi_segment_never_sends_plain_first_connection() {
    let body = Arc::new(gen_body(3 * 1024 * KIB + 4_321, 0xB3));
    let server = start_server(&body, None).await;
    let out = run("multi_hint", &server, capped(4, true)).await;
    assert_complete_and_capped(&out, &server, &body).await;
}

/// hint + 单流：Range 能力未经验证（`range_verified = false`），声明上限的任务仍必须带 Range。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn capped_hint_single_stream_sends_bounded_ranges() {
    let body = Arc::new(gen_body(1024 * KIB + 999, 0xB4));
    let server = start_server(&body, None).await;
    let out = run("single_hint", &server, capped(1, true)).await;
    assert_complete_and_capped(&out, &server, &body).await;
}

/// 文件在多段下载中途被替换（ETag 变化）→ 独立暂存并回退单流；回退单流同样只发有界 Range，
/// 并以新版本完整下完。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn capped_version_change_fallback_single_keeps_window_limit() {
    let body = Arc::new(gen_body(3 * 1024 * KIB + 2_468, 0xB5));
    let server = start_server(&body, Some(5)).await;
    let out = run("fallback", &server, capped(4, false)).await;
    assert_complete_and_capped(&out, &server, &body).await;
    let restarted = server
        .served()
        .iter()
        .any(|s| s.start == 0 && s.span == CAP && s.version == 2);
    assert!(
        restarted,
        "expected the single-stream fallback to restart from byte 0 under the new version: {:?}",
        server.served()
    );
}

/// 对照：同一服务器上不声明上限的单流任务发无 Range 的 GET，被拒绝，任务失败。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn uncapped_single_stream_is_rejected_by_the_strict_server() {
    let body = Arc::new(gen_body(1024 * KIB + 111, 0xB6));
    let server = start_server(&body, None).await;
    let out = run(
        "uncapped",
        &server,
        Scenario {
            segments: 1,
            hint: false,
            cap: None,
        },
    )
    .await;
    assert_eq!(
        out.status, 4,
        "uncapped task must fail against the cap-only endpoint"
    );
    assert!(server.violations() >= 1, "expected a rejected request");
}
