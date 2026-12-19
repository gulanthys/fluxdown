//! B 模式：内嵌 [`fluxdown_engine::Engine`] 的一次性独立下载（`fluxdown add --local`）。
//!
//! 不连接运行中的 App/headless server，在本进程内构造引擎、创建任务、阻塞等待至
//! 终态后退出。与 A 模式共享同一数据目录/SQLite（安装模式），任务对 App/server 可见。
//!
//! 结构照 `native/engine/examples/headless_download.rs`：直接 `&mut Engine` 顺序调用，
//! 不搭 actor（一次性进程仅单一调用方）。HLS/BT 走 [`NoopSelection`]（HLS 取最高码率、
//! BT 下全部文件）；按序排空进度并写入数据库，避免通道背压阻塞下载。

use std::collections::HashSet;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use fluxdown_cli::client::ClientError;
use fluxdown_cli::exit::ExitCode;
use fluxdown_engine::bt_config::BtConfig;
use fluxdown_engine::db::{Db, DbError};
use fluxdown_engine::download_manager::{NewTaskSpec, TaskDone, TaskDonePhase};
use fluxdown_engine::proxy_config::ProxyConfig;
use fluxdown_engine::{Engine, EngineConfig, NoopSelection, NoopSink};
use fluxdown_storage_guard::{Registry, Role};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout_at};

use crate::AddArgs;

mod directories;

use directories::{Destination, Invocation};

type HostResult = Result<(), ClientError>;

/// 在本进程内嵌引擎完成 `add --local` 下载：收集 URL → 解析数据目录/落盘目录 →
/// 构造 [`Engine`] → 排空进度通道 → 逐 URL `create_task` → 等待全部终态或 Ctrl-C →
/// 按终态 DB 状态映射 aria2 退出码。返回的 [`ClientError`] 携带退出码，由 `run()` 打印。
pub async fn run_add_local(args: AddArgs, json: bool, data_dir: &Path) -> Result<(), ClientError> {
    run_local(
        args,
        json,
        data_dir,
        tokio::signal::ctrl_c(),
        Registry::managed,
    )
    .await
}

async fn run_local(
    mut args: AddArgs,
    json: bool,
    data_dir: &Path,
    interrupt: impl Future<Output = std::io::Result<()>>,
    registry: impl FnOnce() -> std::io::Result<Arc<Registry>>,
) -> Result<(), ClientError> {
    // `--pause` 建的是暂停任务，永远到不了终态；与「阻塞至完成」的
    // B 模式语义矛盾，显式拒绝而非静默挂死。
    if args.pause {
        return Err(ClientError::new(
            "--pause conflicts with --local (a paused task never finishes); \
             use --pause against a running App/server instead",
            ExitCode::BadRequest,
        ));
    }
    // 在读 stdin 和首次 await 之前固定本次调用的锚点。绝对目标不必依赖 cwd。
    let invocation = Invocation::capture();
    // 1) 收集 URL（复用 A 模式约定：命令行 URL + -i 文件；空列表 → BadRequest）。
    if let Some(f) = &args.input_file {
        let extra =
            crate::read_url_file(f).map_err(|e| ClientError::new(e, ExitCode::BadRequest))?;
        args.urls.extend(extra);
    }
    if args.urls.is_empty() {
        return Err(ClientError::new(
            "no URLs given (pass URLs or -i <file>)",
            ExitCode::BadRequest,
        ));
    }

    // 2) 数据目录 + 写入者租约 + 落盘目录（优先级：-d > 共享库 default_save_dir 配置 > 当前工作目录）。
    //    先持有登记范围，再由注册入口取得写租约并初始化库。
    let data_dir = invocation.data_dir(data_dir)?;
    let scope = registry()
        .and_then(|registry| registry.acquire(Path::new(&data_dir), Role::Engine))
        .map_err(|error| {
            if error.kind() == std::io::ErrorKind::WouldBlock {
                ClientError::new("data dir is in use by another FluxDown engine; quit the running app or drop --local", ExitCode::BadRequest)
            } else {
                host_error(error)
            }
        })?;
    let (db, write_guard) = Db::open_registered(Path::new(&data_dir), None, scope).await.map_err(|e| match e {
        DbError::WriterLeaseHeld(lock_path) => ClientError::new(
            format!(
                "data dir is in use by another FluxDown engine (lock: {lock_path}). \
                 Quit the running app / daemon / server first, or drop --local to talk to it over HTTP."
            ),
            ExitCode::BadRequest,
        ),
        other => ClientError::new(other.to_string(), ExitCode::Unknown),
    })?;
    write_guard.verify_lease().await.map_err(host_error)?;
    // Do not attach a process-global sink to a transient test host.
    #[cfg(not(test))]
    let _log_session = match write_guard.start_logging() {
        Ok(session) => Some(session),
        Err(error) => {
            eprintln!("could not initialize local engine log: {error}");
            None
        }
    };
    let configured = db
        .get_config("default_save_dir")
        .await
        .map_err(host_error)?;
    let (save_dir, default_save_dir) = invocation.resolve(args.dir.take(), configured)?;

    // 3) 构造引擎（NoopSink/NoopSelection：无 UI 交互，HLS 取最高码率、BT 全下）。
    let cfg = EngineConfig {
        max_concurrent: 4,
        speed_limit_bps: 0,
        upload_limit_bps: 0,
        default_save_dir,
        app_data_dir: data_dir.clone(),
        bt_config: BtConfig::default(),
        proxy_config: ProxyConfig::default(),
        user_agent: args.user_agent.clone().unwrap_or_default(),
        data_dir_override: Some(data_dir.into()),
        database_url: None,
    };
    let mut engine = Engine::from_db(
        cfg,
        db,
        write_guard,
        Arc::new(NoopSink),
        Arc::new(NoopSelection),
    )
    .await
    .map_err(host_error)?;
    // This one-shot host exits after the first finished attempt and has no
    // task retry consumer. Do not schedule recovery that cannot run.
    engine.manager.set_max_auto_retries(0);

    // 引擎构造成功后只有一个退出口。报告器持有写租约，必须让它与 shutdown
    // 并行工作：manager 丢弃最后一个 sender 才有 EOF，引擎则等待最后一个写者。
    let mut reporter = JoinSet::new();
    let mut done = engine.manager.take_done_rx();
    let mut to_pause = Vec::new();
    let outcome = match (engine.manager.take_ordered_progress(), done.as_mut()) {
        (Some(progress), Some(done)) => {
            let db = engine.db.clone();
            let journal = engine.activity_journal();
            reporter.spawn(async move {
                progress.report(db.clone(), journal.clone()).await;
                // 引擎自己的活动屏障可能早于最后一帧。EOF 后才可结算尾部。
                let activity = journal.flush().await.map_err(host_error);
                let history = db.flush_speed_history().await.map_err(host_error);
                let checkpoint = db.wal_checkpoint().await.map_err(host_error);
                combine(combine(activity, history), checkpoint)
            });
            tokio::select! {
                result = run_tasks(
                    &mut engine, done, args, json, save_dir, interrupt, &mut to_pause,
                ) => result,
                result = reporter.join_next() => match reporter_result(result) {
                    Ok(()) => Err(host_error("progress reporter stopped early")),
                    Err(error) => Err(error),
                }
            }
        }
        (None, _) => Err(host_error("engine progress channel unavailable")),
        (_, None) => Err(host_error("engine done channel unavailable")),
    };
    // manager 的 8s 停写、活动屏障和 writer 的 10s 交还共用宿主截止时间。
    let shutdown = stop_host(engine, done, reporter, &to_pause, Duration::from_secs(25)).await;
    combine(outcome, shutdown)
}

async fn run_tasks(
    engine: &mut Engine,
    done_rx: &mut mpsc::Receiver<TaskDone>,
    args: AddArgs,
    json: bool,
    save_dir: Destination,
    interrupt: impl Future<Output = std::io::Result<()>>,
    to_pause: &mut Vec<String>,
) -> HostResult {
    // 4) 去重可能命中历史任务；本宿主没有派发权，也不会收到它的完成回执。
    let multi = args.urls.len() > 1;
    let mut created_ids = Vec::with_capacity(args.urls.len());
    let mut first_err = None;
    for (index, url) in args.urls.into_iter().enumerate() {
        let receipt = engine
            .manager
            .create_task_with_receipt(NewTaskSpec {
                url,
                save_dir: save_dir.checked_path()?.to_owned(),
                file_name: if multi {
                    String::new()
                } else {
                    args.out.clone().unwrap_or_default()
                },
                segments: args.segments.unwrap_or(0),
                cookies: args.cookies.clone().unwrap_or_default(),
                referrer: args.referrer.clone().unwrap_or_default(),
                proxy_url: args.proxy.clone().unwrap_or_default(),
                user_agent: args.user_agent.clone().unwrap_or_default(),
                queue_id: args.queue.clone().unwrap_or_default(),
                checksum: args.checksum.clone().unwrap_or_default(),
                http_user: args.http_user.clone().unwrap_or_default(),
                http_password: args.http_passwd.clone().unwrap_or_default(),
                save_site_auth: args.save_auth,
                ..Default::default()
            })
            .await;
        match receipt {
            Some((id, true)) => created_ids.push(id),
            Some((id, false)) => {
                if !created_ids.contains(&id) {
                    first_err.get_or_insert_with(|| {
                        ClientError::new(
                            format!("existing task {id} is not running in this local session"),
                            ExitCode::Unfinished,
                        )
                    });
                }
            }
            None => {
                let error = host_error(format!("failed to create task for URL #{}", index + 1));
                if first_err.is_none() {
                    first_err = Some(error);
                } else {
                    eprintln!("fluxdown: {error}");
                }
            }
        }
    }
    if created_ids.is_empty() {
        return Err(
            first_err.unwrap_or_else(|| ClientError::new("no task created", ExitCode::Unknown))
        );
    }
    {
        // A closed output pipe must not panic past the writer handoff.
        let mut out = std::io::stdout().lock();
        if json {
            serde_json::to_writer_pretty(&mut out, &created_ids).map_err(host_error)?;
            writeln!(out).map_err(host_error)?;
        } else {
            for id in &created_ids {
                writeln!(out, "added {id}").map_err(host_error)?;
            }
        }
    }

    // 5) 等待全部终态或 Ctrl-C（无墙钟超时：跑到完成/中断，引擎内部超时处理卡顿）。
    let mut remaining: HashSet<_> = created_ids.iter().map(String::as_str).collect();
    tokio::pin!(interrupt);
    while !remaining.is_empty() {
        tokio::select! {
            maybe_done = done_rx.recv() => {
                let done = maybe_done.ok_or_else(|| host_error("engine done channel closed early"))?;
                engine.manager.on_task_done(&done).await;
                if matches!(done.phase, TaskDonePhase::Finished) {
                    remaining.remove(done.task_id.as_str());
                }
            }
            signal = &mut interrupt => {
                to_pause.extend(remaining.into_iter().map(str::to_owned));
                return Err(match signal {
                    Ok(()) => ClientError::new("interrupted; downloads unfinished", ExitCode::Unfinished),
                    Err(error) => ClientError::new(format!("failed to listen for interruption: {error}"), ExitCode::Unknown),
                });
            }
        }
    }

    // 6) 按终态 DB 状态映射退出码；取首个非成功（若创建阶段已有错误则沿用）。
    if let Some(error) = first_err {
        return Err(error);
    }
    for id in &created_ids {
        let task = engine
            .db
            .load_task_by_id(id)
            .await
            .map_err(host_error)?
            .ok_or_else(|| host_error(format!("task {id} disappeared before completion")))?;
        match task.status {
            3 => {}
            4 => {
                let exit = classify_error(&task.error_message);
                return Err(ClientError::new(task.error_message, exit));
            }
            status => {
                return Err(ClientError::new(
                    format!("task {id} did not finish (status {status})"),
                    ExitCode::Unfinished,
                ));
            }
        }
    }
    Ok(())
}

fn host_error(error: impl std::fmt::Display) -> ClientError {
    ClientError::new(error.to_string(), ExitCode::Unknown)
}

fn combine(outcome: HostResult, cleanup: HostResult) -> HostResult {
    match (outcome, cleanup) {
        (Err(mut first), Err(next)) => {
            first.message.push_str("; ");
            first.message.push_str(&next.message);
            Err(first)
        }
        (Ok(()), result) | (result, Ok(())) => result,
    }
}

fn reporter_result(result: Option<Result<HostResult, tokio::task::JoinError>>) -> HostResult {
    match result {
        None => Ok(()),
        Some(Ok(result)) => result,
        Some(Err(error)) => Err(host_error(format!("progress reporter failed: {error}"))),
    }
}

// 先给已满的回执通道腾位置，再开始暂停；直到 shutdown 释放最后一个 sender。
// 这里只排空，不调用会派发下一项的 on_task_done。
async fn drain_during_stop<T, R>(
    done: Option<mpsc::Receiver<T>>,
    stop: impl Future<Output = R>,
) -> R {
    let drain = async move {
        if let Some(mut rx) = done {
            while rx.recv().await.is_some() {}
        }
    };
    let ((), result) = tokio::join!(biased; drain, stop);
    result
}

async fn stop_host(
    mut engine: Engine,
    done: Option<mpsc::Receiver<TaskDone>>,
    mut reporter: JoinSet<HostResult>,
    to_pause: &[String],
    budget: Duration,
) -> HostResult {
    let deadline = Instant::now() + budget;
    let mut paused = Ok(());
    let stop = async {
        // 只暂停本次创建且未完成的任务；暂停超时也必须进入引擎关停。
        paused = timeout_at(deadline, engine.manager.pause_host_tasks(to_pause))
            .await
            .map_err(|_| ClientError::new("pausing downloads timed out", ExitCode::Timeout));
        engine
            .shutdown()
            .await
            .map_err(|error| host_error(format!("engine shutdown failed: {error}")))
    };
    let stopped = timeout_at(deadline, drain_during_stop(done, stop))
        .await
        .unwrap_or_else(|_| {
            Err(ClientError::new(
                "engine shutdown timed out",
                ExitCode::Timeout,
            ))
        });

    let drained = match timeout_at(deadline, reporter.join_next()).await {
        Ok(result) => reporter_result(result),
        Err(_) => {
            reporter.abort_all();
            let failure = Err(ClientError::new(
                "progress drain timed out",
                ExitCode::Timeout,
            ));
            match reporter.join_next().await {
                Some(Err(error)) if error.is_cancelled() => failure,
                result => combine(failure, reporter_result(result)),
            }
        }
    };
    combine(paused, combine(stopped, drained))
}

/// status=4 的最佳努力退出码。引擎 `error_message` 是非稳定的人类可读串，故只识别
/// 最鲁棒的超时信号，其余归 [`ExitCode::Unknown`]（脚本靠非零判失败即可；细分待
/// 引擎暴露结构化错误枚举）。
fn classify_error(msg: &str) -> ExitCode {
    let m = msg.to_ascii_lowercase();
    if m.contains("timed out") || m.contains("timeout") {
        ExitCode::Timeout
    } else {
        ExitCode::Unknown
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use clap::Parser;
    use fluxdown_engine::download_manager::progress_reporter;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;

    use super::*;
    use crate::{Cli, Command, storage_fixture};

    static NEXT_TEST_DIR: AtomicUsize = AtomicUsize::new(0);

    async fn commissioned(control: &Path, data: &Path, destinations: &[&Path]) -> Arc<Registry> {
        let index = storage_fixture::provision(control, &[(data, &["engine"])]).unwrap();
        let scope = index.acquire(data, Role::Engine).unwrap();
        let (db, guard) = Db::open_registered(data, None, scope).await.unwrap();
        db.close().await;
        drop((db, guard, index));
        let ledger = std::fs::read_to_string(control.join("libraries")).unwrap();
        let claim: serde_json::Value =
            serde_json::from_str(ledger.lines().last().unwrap()).unwrap();
        assert_eq!(claim["confirmed"], true);
        let library = serde_json::from_value(claim["library"].clone()).unwrap();
        let doc =
            serde_json::from_slice(&std::fs::read(control.join("scopes.json")).unwrap()).unwrap();
        let products: Vec<_> = destinations.iter().map(|dir| (*dir, library)).collect();
        storage_fixture::publish(control, doc, &products).unwrap()
    }

    async fn registered(args: AddArgs, data_dir: &Path) -> HostResult {
        let control = TestDir::new();
        run_local(args, false, data_dir, tokio::signal::ctrl_c(), || {
            storage_fixture::provision(&control.0.join("control"), &[(data_dir, &["engine"])])
        })
        .await
    }

    #[tokio::test]
    async fn copied_database_cannot_take_over_another_registered_library() {
        let control = TestDir::new();
        let original = TestDir::new();
        let copy = TestDir::new();
        let (db, guard) = Db::open_exclusive(&original.0).await.unwrap();
        db.set_config("default_save_dir", "original").await.unwrap();
        db.close().await;
        drop((db, guard));
        std::fs::copy(original.0.join("flux_down.db"), copy.0.join("flux_down.db")).unwrap();
        let registry = storage_fixture::provision(
            &control.0.join("control"),
            &[(&original.0, &["engine"]), (&copy.0, &["engine"])],
        )
        .unwrap();
        for _ in 0..2 {
            let scope = registry.acquire(&original.0, Role::Engine).unwrap();
            let (db, guard) = Db::open_registered(&original.0, None, scope).await.unwrap();
            assert_eq!(
                db.get_config("default_save_dir").await.unwrap().as_deref(),
                Some("original")
            );
            drop(guard);
            assert!(registry.acquire(&original.0, Role::Engine).is_err());
            db.close().await;
            drop(db);
            let scope = registry.acquire(&copy.0, Role::Engine).unwrap();
            let error = Db::open_registered(&copy.0, None, scope)
                .await
                .err()
                .unwrap();
            assert!(
                error.to_string().contains("duplicate library ownership"),
                "{error}"
            );
        }
    }

    #[tokio::test]
    async fn confirmed_library_cannot_be_reinitialized_in_place() {
        let control = TestDir::new();
        let root = TestDir::new();
        let registry =
            storage_fixture::provision(&control.0.join("control"), &[(&root.0, &["engine"])])
                .unwrap();
        let acquire = || registry.acquire(&root.0, Role::Engine).unwrap();
        let (db, guard) = Db::open_registered(&root.0, None, acquire()).await.unwrap();
        db.close().await;
        drop((db, guard));
        let ledger = control.0.join("control/libraries");
        let before = std::fs::read(&ledger).unwrap();
        std::fs::write(root.0.join("flux_down.db"), b"").unwrap();
        for _ in 0..2 {
            assert!(Db::open_registered(&root.0, None, acquire()).await.is_err());
            assert_eq!(std::fs::read(&ledger).unwrap(), before);
        }
    }

    #[tokio::test]
    async fn occupied_scope_blocks_database_and_log_creation() {
        let root = TestDir::new();
        let data = root.0.join("data");
        std::fs::create_dir(&data).unwrap();
        let registry =
            storage_fixture::provision(&root.0.join("control"), &[(&data, &["engine"])]).unwrap();
        let lease = registry.acquire(&data, Role::Engine).unwrap();
        let result = run_local(
            local_args("http://127.0.0.1/conflict", &root.0),
            false,
            &data,
            std::future::pending(),
            || Ok(registry),
        )
        .await;
        assert_eq!(result.unwrap_err().exit, ExitCode::BadRequest);
        assert!(std::fs::read_dir(&data).unwrap().next().is_none());
        lease.verify().unwrap();
    }

    pub(super) struct TestDir(pub(super) PathBuf);

    impl TestDir {
        pub(super) fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "fluxdown-cli-local-{}-{}-{}",
                std::process::id(),
                NEXT_TEST_DIR.fetch_add(1, Ordering::Relaxed),
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
            std::fs::create_dir(&path).unwrap();
            Self(path)
        }
    }

    fn local_args(url: &str, dir: &Path) -> AddArgs {
        let cli = Cli::try_parse_from([
            "fluxdown",
            "add",
            "--local",
            "-d",
            dir.to_str().unwrap(),
            url,
        ])
        .unwrap();
        let Command::Add(args) = cli.command else {
            unreachable!();
        };
        *args
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            if let Err(error) = std::fs::remove_dir_all(&self.0) {
                eprintln!("CLI test directory cleanup failed: {error}");
            }
        }
    }

    #[tokio::test]
    async fn rejected_creation_releases_writer_without_a_download() {
        let root = TestDir::new();
        let mut args = local_args("http://127.0.0.1/rejected.bin", &root.0);
        args.checksum = Some("sha256=invalid".to_owned());
        let error = tokio::time::timeout(Duration::from_secs(5), registered(args, &root.0))
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(error.exit, ExitCode::Unknown);
        let (db, _lease) = Db::open_exclusive(&root.0).await.unwrap();
        assert!(db.load_all_tasks().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn unbound_default_releases_writer_without_creating_a_task() {
        let root = TestDir::new();
        {
            let (db, _lease) = Db::open_exclusive(&root.0).await.unwrap();
            db.set_config("default_save_dir", "old-relative")
                .await
                .unwrap();
        }
        let mut args = local_args("http://127.0.0.1/unbound.bin", &root.0);
        args.dir = None;
        let error = registered(args, &root.0).await.unwrap_err();
        assert_eq!(error.exit, ExitCode::BadRequest);
        let (db, _lease) = Db::open_exclusive(&root.0).await.unwrap();
        assert!(db.load_all_tasks().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn historical_dedup_hit_is_not_dispatched_or_awaited() {
        let root = TestDir::new();
        let url = "http://127.0.0.1/history.bin";
        {
            let (db, _lease) = Db::open_exclusive(&root.0).await.unwrap();
            db.set_config("dedup_same_url", "true").await.unwrap();
            db.insert_task(
                "history",
                url,
                "history.bin",
                root.0.to_str().unwrap(),
                1,
                0,
                "",
                "main",
                "",
                2,
            )
            .await
            .unwrap();
        }
        let error = tokio::time::timeout(
            Duration::from_secs(5),
            registered(local_args(url, &root.0), &root.0),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(error.exit, ExitCode::Unfinished);
        let (db, _lease) = Db::open_exclusive(&root.0).await.unwrap();
        let rows = db.load_all_tasks().await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].task_id, "history");
        assert_eq!(rows[0].status, 2);
    }

    #[tokio::test]
    async fn full_done_channel_drains_before_pause_and_through_shutdown() {
        let (tx, rx) = mpsc::channel(1);
        tx.try_send(()).unwrap();
        let stop = async move {
            tx.try_send(())
                .expect("no room for the first pause receipt");
            tx.send(()).await.unwrap();
            tx.send(()).await.expect("shutdown receipt was abandoned");
            Err::<(), _>(host_error("shutdown failed"))
        };
        let error = tokio::time::timeout(Duration::from_secs(1), drain_during_stop(Some(rx), stop))
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(error.message, "shutdown failed");
    }

    #[tokio::test]
    async fn interruption_pauses_in_flight_and_queued_tasks_before_reopen() {
        let control = TestDir::new();
        let root = TestDir::new();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let output = TestDir::new();
        let history = TcpListener::bind("127.0.0.1:0").await.unwrap();
        {
            let (db, _lease) = Db::open_exclusive(&root.0).await.unwrap();
            db.insert_task(
                "history",
                &format!("http://{}/history.bin", history.local_addr().unwrap()),
                "history.bin",
                output.0.to_str().unwrap(),
                1,
                0,
                "",
                "main",
                "",
                0,
            )
            .await
            .unwrap();
        }
        let index = commissioned(&control.0.join("control"), &root.0, &[&output.0]).await;
        let mut args = local_args(&format!("http://{address}/0.bin"), &output.0);
        args.urls
            .extend((1..5).map(|i| format!("http://{address}/{i}.bin")));
        let mut stalled = None;
        let interrupt = async {
            stalled = Some(listener.accept().await?.0);
            Ok(())
        };
        let error = tokio::select! {
            biased;
            request = history.accept() => panic!("historical task dispatched: {request:?}"),
            result = tokio::time::timeout(
                Duration::from_secs(10),
                run_local(args, false, &root.0, interrupt, || Ok(index)),
            ) => result.unwrap().unwrap_err(),
        };
        drop(stalled);
        assert_eq!(error.exit, ExitCode::Unfinished);
        let (db, _lease) = Db::open_exclusive(&root.0).await.unwrap();
        let rows = db.load_all_tasks().await.unwrap();
        assert_eq!(rows.len(), 6);
        assert_eq!(
            rows.iter()
                .find(|task| task.task_id == "history")
                .unwrap()
                .status,
            0
        );
        assert!(
            rows.iter()
                .filter(|task| task.task_id != "history")
                .all(|task| task.status == 2)
        );
    }

    #[tokio::test]
    async fn stalled_reporter_times_out_and_relinquishes_its_writer() {
        let root = TestDir::new();
        let config = EngineConfig {
            max_concurrent: 1,
            speed_limit_bps: 0,
            upload_limit_bps: 0,
            default_save_dir: root.0.to_string_lossy().into_owned(),
            app_data_dir: root.0.to_string_lossy().into_owned(),
            bt_config: BtConfig::default(),
            proxy_config: ProxyConfig::default(),
            user_agent: String::new(),
            data_dir_override: Some(root.0.clone()),
            database_url: None,
        };
        let engine = Engine::new(config, Arc::new(NoopSink), Arc::new(NoopSelection))
            .await
            .unwrap();
        // A producer retaining its sender prevents EOF even after the manager is gone.
        let (sender, rx) = mpsc::channel(1);
        let db = engine.db.clone();
        let mut reporter = JoinSet::new();
        reporter.spawn(async move {
            progress_reporter(rx, db, Arc::new(NoopSink)).await;
            Ok(())
        });
        let error = tokio::time::timeout(
            Duration::from_secs(3),
            stop_host(engine, None, reporter, &[], Duration::from_millis(200)),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(error.exit, ExitCode::Timeout);
        assert!(sender.is_closed());
        let (_db, _lease) = Db::open_exclusive(&root.0).await.unwrap();
    }

    #[tokio::test]
    async fn local_add_uses_configured_reuse_root_with_custom_destination() {
        // A deployed binary must refuse an arbitrary temporary data root.
        // Exercise the successful, registered downloader in a separate process
        // so removing its cwd cannot race other tests or affect the parent.
        #[cfg(unix)]
        if std::env::var_os("FLUXDOWN_TEST_NO_CWD_CHILD").is_none() {
            let parent = TestDir::new();
            let cwd = parent.0.join("cwd");
            std::fs::create_dir(&cwd).unwrap();
            let mut command = tokio::process::Command::new("/bin/sh");
            let child = command
                .current_dir(&cwd)
                .env("FLUXDOWN_TEST_NO_CWD_CHILD", "1")
                .kill_on_drop(true)
                .args(["-c", r#"rmdir "$1" || exit; shift; exec "$@""#, "sh"])
                .arg(&cwd)
                .arg(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "local::tests::local_add_uses_configured_reuse_root_with_custom_destination",
                ])
                .env("NO_PROXY", "127.0.0.1")
                .env("no_proxy", "127.0.0.1")
                .output();
            let output = tokio::time::timeout(Duration::from_secs(30), child)
                .await
                .unwrap()
                .unwrap();
            assert!(
                output.status.success(),
                "{} {}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
            return;
        }
        #[cfg(unix)]
        assert!(std::env::current_dir().is_err());
        let root = TestDir::new();
        let data_dir = root.0.join("data");
        let configured = root.0.join("configured");
        let destination = root.0.join("destination");
        for dir in [&data_dir, &configured, &destination] {
            std::fs::create_dir_all(dir).unwrap();
        }
        {
            let (db, _lease) = Db::open_exclusive(&data_dir).await.unwrap();
            db.set_config("default_save_dir", configured.to_str().unwrap())
                .await
                .unwrap();
        }
        let index = commissioned(
            &root.0.join("control"),
            &data_dir,
            &[&destination, &configured],
        )
        .await;
        let download = |args| {
            run_local(args, false, &data_dir, tokio::signal::ctrl_c(), || {
                Ok(index.clone())
            })
        };
        let original = configured.join("original.bin");
        std::fs::write(&original, b"abc").unwrap();
        std::fs::write(destination.join("untracked-cached.bin"), b"abc").unwrap();
        std::fs::write(destination.join("untracked-fresh.bin"), b"a").unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let mut socket = BufReader::new(socket);
                let mut line = String::new();
                if socket.read_line(&mut line).await.unwrap() == 0 {
                    continue;
                }
                let head = line.starts_with("HEAD ");
                let body: &[u8] = if line.contains("/cached.bin ") {
                    b"abc"
                } else {
                    b"a"
                };
                loop {
                    line.clear();
                    if socket.read_line(&mut line).await.unwrap() == 0 || line == "\r\n" {
                        break;
                    }
                }
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                if let Err(error) = socket.write_all(response.as_bytes()).await {
                    eprintln!("CLI fixture response headers could not be sent: {error}");
                    continue;
                }
                if !head && let Err(error) = socket.write_all(body).await {
                    eprintln!("CLI fixture response body could not be sent: {error}");
                }
            }
        });

        for (file, digest) in [
            (
                "cached.bin",
                "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
            ),
            (
                "fresh.bin",
                "ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb",
            ),
        ] {
            let url = format!("http://{address}/{file}");
            let checksum = format!("sha256={digest}");
            let cli = Cli::try_parse_from([
                "fluxdown",
                "add",
                "--local",
                "-d",
                destination.to_str().unwrap(),
                "-o",
                file,
                "-s",
                "1",
                "--checksum",
                &checksum,
                &url,
            ])
            .unwrap();
            let Command::Add(args) = cli.command else {
                unreachable!();
            };
            tokio::time::timeout(Duration::from_secs(10), download(*args))
                .await
                .unwrap()
                .unwrap();
        }
        let mut bad = local_args(&format!("http://{address}/bad.bin"), &destination);
        bad.checksum = Some(format!("sha256={}", "0".repeat(64)));
        let failed = tokio::time::timeout(Duration::from_secs(10), download(bad))
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(failed.exit, ExitCode::Unknown);
        server.abort();
        assert!(server.await.unwrap_err().is_cancelled());

        let (db, _lease) = Db::open_exclusive(&data_dir).await.unwrap();
        let tasks = db.load_all_tasks().await.unwrap();
        let failed = tasks
            .iter()
            .find(|task| task.url.ends_with("/bad.bin"))
            .unwrap();
        assert_eq!(failed.status, 4);
        let reused = tasks
            .iter()
            .find(|task| task.url.ends_with("/cached.bin"))
            .unwrap();
        assert!(reused.duplicate_download);
        assert_eq!(
            Path::new(&reused.save_dir).join(&reused.file_name),
            original
        );
        assert!(!destination.join("cached.bin").exists());
        let fresh = tasks
            .iter()
            .find(|task| task.url.ends_with("/fresh.bin"))
            .unwrap();
        assert!(!fresh.duplicate_download);
        let history = db
            .query_task_activity(&fluxdown_engine::task_activity::TaskActivityQuery {
                task_id: fresh.task_id.clone(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(
            history.entries.iter().rev().find_map(|entry| entry.status),
            Some(3)
        );
        assert_eq!(fresh.downloaded_bytes, 1);
        let path = Path::new(&fresh.save_dir).join(&fresh.file_name);
        assert_eq!(path, destination.join("fresh.bin"));
        assert_eq!(std::fs::read(path).unwrap(), b"a");
    }
}
