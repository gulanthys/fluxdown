//! HLS 直播录制端到端回归(本地 mock HTTP,经 `run_hls_download` 全链路):
//!   1. 播放列表无 EXT-X-ENDLIST 时不再报错,按轮询追加新分片,出现 ENDLIST 后以
//!      已录内容定稿并完成;
//!   2. 直播中途用户暂停/取消(任务令牌取消)不丢弃已录内容,而是定稿为完成文件。
//!
//! 分片载荷不是合法 TS,remux 必然失败并按既有降级保留 `.ts`,因此输出文件内容
//! 应恰好等于各分片按序拼接。
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use fluxdown_engine::db::Db;
use fluxdown_engine::download_manager::{DownloadManager, DownloadManagerConfig, NewTaskSpec};
use fluxdown_engine::downloader::{DownloadParams, ProgressUpdate, RequestSpec, build_client};
use fluxdown_engine::events::{EngineEvent, EventSink};
use fluxdown_engine::proxy_config::ProxyConfig;
use fluxdown_engine::speed_limiter::SpeedLimiter;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::managed_store::Work;

struct NoopTestSink;
impl EventSink for NoopTestSink {
    fn emit(&self, _event: EngineEvent) {}
}

fn segment_body(sequence: u64) -> Vec<u8> {
    let mut packet = vec![0xff; 188];
    packet[..13].copy_from_slice(&[0x47, 0x41, 0, 0x10, 0, 0, 1, 0xe0, 0, 178, 0x80, 0, 0]);
    packet[13..21].copy_from_slice(&sequence.to_be_bytes());
    packet
}

fn concat_segments(sequences: &[u64]) -> Vec<u8> {
    sequences.iter().flat_map(|n| segment_body(*n)).collect()
}

fn playlist(media_sequence: u64, count: u64, end: bool) -> Vec<u8> {
    let mut text = format!(
        "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:1\n#EXT-X-MEDIA-SEQUENCE:{media_sequence}\n"
    );
    for n in media_sequence..media_sequence + count {
        text.push_str(&format!("#EXTINF:1.0,\nseg{n}.ts\n"));
    }
    if end {
        text.push_str("#EXT-X-ENDLIST\n");
    }
    text.into_bytes()
}

/// 播放列表按请求次序依次返回 `playlists`(用尽后沿用最后一份);`/segN.ts` 返回固定载荷。
async fn start_live_server(playlists: Vec<Vec<u8>>) -> String {
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let address = listener.local_addr().unwrap();
    let playlists = Arc::new(playlists);
    let playlist_hits = Arc::new(Mutex::new(0usize));
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let playlists = Arc::clone(&playlists);
            let playlist_hits = Arc::clone(&playlist_hits);
            tokio::spawn(async move {
                let mut buf = [0u8; 2048];
                let Ok(n) = socket.read(&mut buf).await else {
                    return;
                };
                let request = String::from_utf8_lossy(&buf[..n]).into_owned();
                let path = request.split_whitespace().nth(1).unwrap_or_default();
                let body = if path == "/live/index.m3u8" {
                    let mut hits = playlist_hits.lock().unwrap();
                    let body = playlists[(*hits).min(playlists.len() - 1)].clone();
                    *hits += 1;
                    Some(body)
                } else {
                    path.strip_prefix("/live/seg")
                        .and_then(|rest| rest.strip_suffix(".ts"))
                        .and_then(|n| n.parse::<u64>().ok())
                        .map(segment_body)
                };
                let response = match body {
                    Some(body) => {
                        let mut response = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        )
                        .into_bytes();
                        response.extend(body);
                        response
                    }
                    None => {
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            .to_vec()
                    }
                };
                socket.write_all(&response).await.unwrap_or_else(|error| {
                    assert!(
                        matches!(
                            error.kind(),
                            std::io::ErrorKind::BrokenPipe
                                | std::io::ErrorKind::ConnectionReset
                                | std::io::ErrorKind::ConnectionAborted
                        ),
                        "test server response failed: {error}"
                    );
                });
            });
        }
    });
    format!("http://{address}/live/index.m3u8")
}

fn make_params(
    url: &str,
    work_dir: &std::path::Path,
    db: &Db,
    tx: mpsc::Sender<ProgressUpdate>,
    cancel: CancellationToken,
) -> DownloadParams {
    DownloadParams {
        spawn_gen: 1,
        unattended: true,
        preprobed: None,
        interceptor: fluxdown_engine::intercept::noop(),
        connection_cap: 0,
        run_meta: fluxdown_engine::intercept::RunMeta::default(),
        auto_proxy: None,
        multi_nic: None,
        task_id: "tlive".to_string(),
        url: url.to_string(),
        save_dir: work_dir.to_string_lossy().to_string(),
        file_name: "live.ts".to_string(),
        segment_count: 0,
        is_resume: false,
        range_verified: true,
        db: db.clone(),
        client: build_client(&ProxyConfig::default(), "FluxDownRealTest/1.0").expect("client"),
        progress_tx: tx,
        cancel_token: cancel,
        sink: Arc::new(NoopTestSink),
        cookies: String::new(),
        referrer: String::new(),
        speed_limiter: {
            let limiter = SpeedLimiter::new(0);
            limiter.spawn_refill_task();
            limiter
        },
        hint_file_size: 0,
        proxy_config: ProxyConfig::default(),
        selector: Arc::new(fluxdown_engine::NoopSelection),
        checksum: String::new(),
        extra_headers: HashMap::new(),
        spec: RequestSpec::empty_get(),
        audio_url: None,
        auto_max_connections: 0,
        use_server_time: false,
        overwrite: fluxdown_engine::file_exists::OverwritePolicy::Never,
        ffmpeg_path: None,
        cdn: fluxdown_engine::cdn::CdnTaskInput::default(),
    }
}

async fn setup(url: &str) -> (Work, std::path::PathBuf, Db) {
    let work = Work::new();
    let (db, _guard) = work.open(["out"]).await;
    let work_dir = work.0.join("out");
    db.insert_task(
        "tlive",
        url,
        "live.ts",
        &work_dir.to_string_lossy(),
        0,
        0,
        "",
        "",
        "",
        0,
    )
    .await
    .expect("insert_task");
    (work, work_dir, db)
}

/// 断言任务以"完成"收尾,返回输出文件字节。
async fn completed_output(db: &Db, work_dir: &std::path::Path) -> Vec<u8> {
    let task = db.load_task_by_id("tlive").await.unwrap().unwrap();
    assert_eq!(task.status, 3, "task must complete, got {task:?}");
    assert!(task.file_name.ends_with(".ts"), "{}", task.file_name);
    assert!(
        db.get_config("hls_resume_tlive").await.unwrap().is_none(),
        "completed recording must clear its resume checkpoint"
    );
    tokio::fs::read(work_dir.join(&task.file_name))
        .await
        .unwrap()
}

#[tokio::test]
async fn hls_live_recording_runs_until_endlist() {
    // 首个快照 0,1;随后窗口滑到 1,2、再到 2,3 并出现 ENDLIST。
    let url = start_live_server(vec![
        playlist(0, 2, false),
        playlist(1, 2, false),
        playlist(2, 2, true),
    ])
    .await;
    let (_store, work_dir, db) = setup(&url).await;
    let (tx, mut rx) = mpsc::channel::<ProgressUpdate>(1024);
    let statuses = Arc::new(Mutex::new(Vec::<(i32, i64)>::new()));
    let seen = Arc::clone(&statuses);
    let collector = tokio::spawn(async move {
        while let Some(update) = rx.recv().await {
            if let Some(runtime) = update.runtime {
                assert_eq!(
                    runtime.hls_fragments, None,
                    "live recordings have no fixed segment total"
                );
            }
            seen.lock()
                .unwrap()
                .push((update.status, update.total_bytes));
        }
    });

    let fallback = fluxdown_engine::hls_downloader::run_hls_download(
        make_params(&url, &work_dir, &db, tx, CancellationToken::new()),
        &CancellationToken::new(),
    )
    .await;
    collector.await.unwrap();

    assert!(
        fallback.is_none(),
        "live playlist is not a plain-HTTP fallback"
    );
    assert_eq!(
        completed_output(&db, &work_dir).await,
        concat_segments(&[0, 1, 2, 3])
    );
    {
        let statuses = statuses.lock().unwrap();
        assert!(
            statuses.iter().any(|(status, _)| *status == 3),
            "a completed frame must be reported: {statuses:?}"
        );
        assert!(
            statuses
                .iter()
                .filter(|(status, _)| *status == 1)
                .all(|(_, total)| *total == 0),
            "live progress must report an unknown total: {statuses:?}"
        );
    }
    tokio::fs::remove_dir_all(&work_dir).await.unwrap();
}

#[tokio::test]
async fn hls_live_user_stop_finalizes_recorded_content() {
    // 播放列表永不结束;录到两个分片后用户暂停/取消(令牌取消)。
    let url = start_live_server(vec![playlist(0, 2, false)]).await;
    let (_store, work_dir, db) = setup(&url).await;
    let (tx, mut rx) = mpsc::channel::<ProgressUpdate>(1024);
    let cancel = CancellationToken::new();
    let watcher_cancel = cancel.clone();
    let recorded = concat_segments(&[0, 1]).len() as i64;
    let collector = tokio::spawn(async move {
        while let Some(update) = rx.recv().await {
            if update.status == 1 && update.downloaded_bytes >= recorded {
                watcher_cancel.cancel();
            }
        }
    });

    let fallback = fluxdown_engine::hls_downloader::run_hls_download(
        make_params(&url, &work_dir, &db, tx, cancel),
        &CancellationToken::new(),
    )
    .await;
    collector.await.unwrap();

    assert!(fallback.is_none());
    assert_eq!(
        completed_output(&db, &work_dir).await,
        concat_segments(&[0, 1])
    );
    tokio::fs::remove_dir_all(&work_dir).await.unwrap();
}

#[tokio::test]
async fn hls_live_delete_discards_recording_without_output() {
    assert_live_delete(false, Refusal::None).await;
    assert_live_delete(true, Refusal::None).await;
}

#[tokio::test]
async fn hls_live_batch_delete_plan_failure_preserves_recording() {
    assert_live_delete(true, Refusal::Plan).await;
}

#[derive(Clone, Copy, PartialEq)]
enum Refusal {
    None,
    Plan,
    Single,
    All,
    Partial,
    Commit,
}

#[tokio::test]
async fn hls_live_retirement_publishes_only_kept_rows_after_cleanup_refusal() {
    for fault in [
        Refusal::Single,
        Refusal::All,
        Refusal::Partial,
        Refusal::Commit,
    ] {
        assert_live_delete(true, fault).await;
    }
}

#[derive(Default)]
struct RecordingSink(Mutex<Vec<EngineEvent>>);

impl EventSink for RecordingSink {
    fn emit(&self, event: EngineEvent) {
        self.0.lock().unwrap().push(event);
    }
}

async fn assert_live_delete(delete_files: bool, fault: Refusal) {
    let url = start_live_server(vec![playlist(0, 2, false)]).await;
    let store = Work::new();
    let (db, guard) = store.open(["out"]).await;
    let work_dir = store.0.join("out");
    let data = store.data();
    let config = DownloadManagerConfig {
        max_concurrent: 1,
        speed_limit_bps: 0,
        upload_limit_bps: 0,
        default_save_dir: work_dir.to_string_lossy().into_owned(),
        app_data_dir: data.to_string_lossy().into_owned(),
        data_dir: data.clone(),
        bt_config: Default::default(),
        proxy_config: ProxyConfig::default(),
        user_agent: String::new(),
    };
    let sink = Arc::new(RecordingSink::default());
    let mut manager = DownloadManager::new(
        db.clone(),
        config,
        sink.clone(),
        Arc::new(fluxdown_engine::NoopSelection),
    )
    .expect("download manager");
    let mut progress = manager.take_progress_rx().expect("progress receiver");
    let mut done = manager.take_done_rx().expect("terminal receiver");
    let (tx, rx) = mpsc::channel(64);
    let reporter = tokio::spawn(fluxdown_engine::download_manager::progress_reporter(
        rx,
        db.clone(),
        sink.clone(),
    ));
    let has_artifact = matches!(fault, Refusal::Single | Refusal::Partial | Refusal::All);
    let id = manager
        .create_task(NewTaskSpec {
            url,
            file_name: "live.ts".into(),
            save_dir: work_dir.to_string_lossy().into_owned(),
            start_paused: has_artifact,
            ..Default::default()
        })
        .await
        .expect("create recording");
    if has_artifact {
        db.add_task_artifact(&id, "blocked.bin").await.unwrap();
        manager.resume_task(&id).await;
    }
    let recorded = concat_segments(&[0, 1]);
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while let Some(update) = progress.recv().await {
            let ready = update.status == 1 && update.downloaded_bytes == recorded.len() as i64;
            tx.send(update).await.unwrap();
            if ready {
                return;
            }
        }
        panic!("progress channel closed before recording any content");
    })
    .await
    .expect("recorded both segments");

    let kept = fault != Refusal::None;
    if matches!(fault, Refusal::Plan | Refusal::Commit) {
        let raw = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                sqlx::sqlite::SqliteConnectOptions::new().filename(data.join("flux_down.db")),
            )
            .await
            .expect("fault injection connection");
        let (inject, restore) = if fault == Refusal::Plan {
            (
                "ALTER TABLE task_artifacts RENAME TO unavailable_artifacts",
                "ALTER TABLE unavailable_artifacts RENAME TO task_artifacts",
            )
        } else {
            (
                "CREATE TRIGGER reject_delete BEFORE DELETE ON tasks BEGIN SELECT RAISE(ABORT, 'refused'); END",
                "DROP TRIGGER reject_delete",
            )
        };
        sqlx::query(inject).execute(&raw).await.unwrap();
        assert!(
            manager
                .delete_tasks_batch(std::slice::from_ref(&id), true)
                .await
                .is_err()
        );
        sqlx::query(restore).execute(&raw).await.unwrap();
        raw.close().await;
    } else if kept {
        let blocked = work_dir.join("blocked.bin");
        tokio::fs::create_dir(&blocked).await.unwrap();
        tokio::fs::write(blocked.join("keep"), b"other")
            .await
            .unwrap();
        if fault == Refusal::Single {
            assert!(manager.delete_task(&id, true).await.is_err());
        } else {
            let mut ids = vec![id.clone()];
            if fault == Refusal::Partial {
                db.insert_task(
                    "other",
                    "https://example.org/other",
                    "other.bin",
                    &work_dir.to_string_lossy(),
                    1,
                    0,
                    "",
                    "",
                    "",
                    2,
                )
                .await
                .unwrap();
                ids.push("other".into());
            }
            let outcome = manager.delete_tasks_batch(&ids, true).await.unwrap();
            assert_eq!(
                (outcome.deleted, outcome.failed),
                (usize::from(fault == Refusal::Partial), 1)
            );
        }
        assert_eq!(
            tokio::fs::read(blocked.join("keep")).await.unwrap(),
            b"other"
        );
    } else {
        let outcome = manager
            .delete_tasks_batch(std::slice::from_ref(&id), delete_files)
            .await
            .expect("delete recording");
        assert_eq!(outcome.deleted, 1);
        assert!(db.load_task_by_id(&id).await.expect("read task").is_none());
    }

    for name in ["live.ts", "live.mp4"] {
        assert!(
            !work_dir.join(name).exists(),
            "{name} must not be finalized"
        );
    }
    let partial = work_dir.join("live.ts.fdownloading");
    if fault == Refusal::Plan {
        assert_eq!(
            tokio::fs::read(partial).await.expect("retained recording"),
            recorded
        );
    } else if !kept {
        assert!(
            !partial.exists(),
            "successful deletion must clean the owned recording"
        );
    }
    assert_eq!(
        db.get_config(&format!("hls_resume_{id}"))
            .await
            .expect("read checkpoint")
            .is_some(),
        kept,
    );
    let late = tokio::time::timeout(std::time::Duration::from_secs(3), done.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(manager.redownload_worker_generation(&id).is_none());
    manager.on_task_done(&late).await;
    manager.on_task_done(&late).await;
    while let Ok(update) = progress.try_recv() {
        tx.send(update).await.unwrap();
    }
    drop(tx);
    reporter.await.unwrap();
    manager.send_tasks_snapshot().await;
    let row = db.load_task_by_id(&id).await.unwrap();
    {
        let events = sink.0.lock().unwrap();
        let snapshot = events
            .iter()
            .rev()
            .find_map(|event| match event {
                EngineEvent::TasksSnapshot(rows) => Some(rows),
                _ => None,
            })
            .unwrap();
        assert_eq!(snapshot.iter().find(|t| t.task_id == id), row.as_ref());
        assert!(!snapshot.iter().any(|t| t.task_id == "other"));
        let deleted: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                EngineEvent::TasksDeleted(ids) => Some(ids.as_slice()),
                _ => None,
            })
            .flatten()
            .map(String::as_str)
            .collect();
        let expected = match fault {
            Refusal::None => vec![id.as_str()],
            Refusal::Partial => vec!["other"],
            _ => vec![],
        };
        assert_eq!(deleted, expected);
        if kept {
            let row = row.as_ref().unwrap();
            assert_eq!(
                (row.status, row.downloaded_bytes),
                (2, recorded.len() as i64)
            );
            let terminal: Vec<_> = events
                .iter()
                .filter_map(|event| match event {
                    EngineEvent::TaskProgress {
                        task_id,
                        status,
                        downloaded_bytes,
                        total_bytes,
                        speed,
                        ..
                    } if task_id == &id && matches!(*status, 2..=4) => {
                        Some((*status, *downloaded_bytes, *total_bytes, *speed))
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(
                terminal,
                [(row.status, row.downloaded_bytes, row.total_bytes, 0)]
            );
            assert_eq!(
                events
                    .iter()
                    .filter(|event| matches!(event,
                EngineEvent::TaskChanged(task) if task.as_ref() == row))
                    .count(),
                1
            );
        }
    }
    manager.shutdown().await;
    drop(manager);
    db.close().await;
    drop(db);
    drop(guard);
    store.remove().await;
}
