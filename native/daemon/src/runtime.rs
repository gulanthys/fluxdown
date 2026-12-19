//! daemon 进程装配、引擎启动顺序与控制面生命周期。

#[cfg(any(target_os = "macos", target_os = "linux"))]
mod webhook_ipc;

use std::collections::HashMap;
use std::fs::File;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use fluxdown_engine::db::{Db, DbError, EngineWriteGuard};
use fluxdown_engine::download_manager;
use fluxdown_engine::events::EventSink;
use fluxdown_engine::proxy_config::ProxyConfig;
use fluxdown_engine::selection::HostSelection;
use fluxdown_engine::{Engine, EngineConfig};
use fluxdown_protocol::{DaemonConfigSnapshot, DaemonSnapshot};
use fluxdown_storage_guard::ScopeLease;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use crate::actor::EngineReceivers;
#[cfg(feature = "plugins")]
use crate::actor::PluginEvent;
use crate::blob_store::BlobStore;
use crate::config::{DaemonConfig, bt_config_from_map};
use crate::event_hub::{DaemonEngineEventSink, DaemonEventHub};
use crate::http::{load_or_create_token, serve};
use crate::selection::DaemonSelection;
use crate::service::DaemonService;

/// 控制面绑定成功后报告给嵌入方的信息：真实监听地址（含临时端口）与控制 token。
#[derive(Clone, Debug)]
pub struct DaemonReady {
    pub addr: SocketAddr,
    pub token: String,
}

/// 控制面端点文件路径：与 daemon token 同目录。
fn endpoint_file_path(config: &DaemonConfig, data_dir: &Path) -> PathBuf {
    let dir = match config.token_file_override.as_deref() {
        Some(token) => match token.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent,
            _ => data_dir,
        },
        None => data_dir,
    };
    dir.join(fluxdown_protocol::local_service::DAEMON_ENDPOINT_FILE)
}

/// 删除端点文件；`NotFound` 忽略，其它错误只记录（后续原子写入会覆盖）。
fn remove_endpoint_file(path: &Path) {
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            tracing::warn!(path = %path.display(), %error, "failed to remove daemon endpoint file");
        }
    }
}

/// Retire only the object we actually published. A failed startup owns nothing.
struct EndpointGuard<'a> {
    path: PathBuf,
    published: File,
    process: &'a DaemonProcessLease,
}

impl Drop for EndpointGuard<'_> {
    fn drop(&mut self) {
        match self
            .process
            .verify()
            .and_then(|()| fluxdown_storage_guard::verify_lock(&self.published, &self.path))
        {
            Ok(()) => remove_endpoint_file(&self.path),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => tracing::warn!(%error, "daemon endpoint changed; preserving it"),
        }
    }
}

/// 原子发布控制面真实地址（临时文件 + rename，权限同 daemon.token）。
async fn publish_endpoint_file<'a>(
    process: &'a DaemonProcessLease,
    path: &Path,
    bound: SocketAddr,
) -> std::io::Result<EndpointGuard<'a>> {
    process.verify()?;
    let endpoint = fluxdown_protocol::local_service::LocalEndpoint {
        rpc_url: format!("ws://{bound}/rpc"),
        pipe: None,
    };
    let mut bytes = serde_json::to_vec(&endpoint).map_err(std::io::Error::other)?;
    bytes.push(b'\n');
    let temp = crate::http::temporary_path(path);
    let mut file = tokio::fs::File::create_new(&temp).await?;
    let written = async {
        use tokio::io::AsyncWriteExt;
        file.write_all(&bytes).await?;
        file.sync_all().await
    }
    .await;
    let published = file.into_std().await;
    let result = async {
        written?;
        process.verify()?;
        fluxdown_storage_guard::verify_lock(&published, &temp)?;
        crate::http::set_private_file_permissions(&temp).await?;
        process.verify()?;
        fluxdown_storage_guard::verify_lock(&published, &temp)?;
        tokio::fs::rename(&temp, path).await
    }
    .await;
    if let Err(error) = result {
        if let Err(cleanup) = process
            .verify()
            .and_then(|()| fluxdown_storage_guard::verify_lock(&published, &temp))
            .and_then(|()| std::fs::remove_file(&temp))
            && cleanup.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(path = %temp.display(), error = %cleanup, "could not retire temporary endpoint file");
        }
        return Err(error);
    }
    process.verify()?;
    fluxdown_storage_guard::verify_lock(&published, path)?;
    Ok(EndpointGuard {
        path: path.to_owned(),
        published,
        process,
    })
}

/// 绑定控制面。`fallback` 为真且地址被占用 / 被系统保留（Windows WSAEACCES）时，
/// 回退到同一 IP 的系统分配端口。
async fn bind_control_plane(addr: SocketAddr, fallback: bool) -> std::io::Result<TcpListener> {
    let error = match TcpListener::bind(addr).await {
        Ok(listener) => return Ok(listener),
        Err(error) => error,
    };
    let fallback_addr = SocketAddr::new(addr.ip(), 0);
    if !(fallback
        && matches!(
            error.kind(),
            std::io::ErrorKind::AddrInUse | std::io::ErrorKind::PermissionDenied
        ))
    {
        return Err(std::io::Error::new(
            error.kind(),
            format!("could not bind daemon control plane {addr}: {error}"),
        ));
    }
    tracing::warn!(%addr, %error, "default daemon control port unavailable; falling back to a system-assigned loopback port");
    TcpListener::bind(fallback_addr).await.map_err(|second| {
        std::io::Error::new(
            second.kind(),
            format!(
                "could not bind daemon control plane {addr} ({error}) or {fallback_addr}: {second}"
            ),
        )
    })
}

/// 运行 daemon 直到收到取消信号。
pub async fn run(
    cancel: CancellationToken,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    run_with(DaemonConfig::from_env()?, cancel, None).await
}

/// 与 [`run`] 相同，但使用显式配置；控制面开始监听后通过 `ready` 报告真实地址与 token。
///
/// 进程租约已被其它 daemon 持有时：`ready` 为 `None`（独立进程）按原语义静默返回 `Ok(())`；
/// `ready` 为 `Some`（嵌入方）返回错误，让嵌入方能够暴露该失败而不是永远等不到 ready。
pub async fn run_with(
    process_config: DaemonConfig,
    cancel: CancellationToken,
    ready: Option<oneshot::Sender<DaemonReady>>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if process_config.publish_endpoint {
        #[cfg(not(any(target_os = "ios", target_os = "android")))]
        return run_registered(
            process_config,
            cancel,
            ready,
            fluxdown_storage_guard::Registry::managed()?,
        )
        .await;
        #[cfg(any(target_os = "ios", target_os = "android"))]
        return Err("mobile hosts cannot publish standalone daemon endpoints".into());
    }
    if process_config.token_file_override.is_some() || process_config.database_url.is_some() {
        return Err("external storage requires a registered daemon".into());
    }
    let data_dir =
        fluxdown_engine::data_dir::resolve_data_dir(process_config.data_dir_override.as_deref())?;
    run_host(process_config, cancel, ready, data_dir, None, None).await
}

/// Run an embedded host with the native container handle retained through shutdown.
pub async fn run_in_container(
    config: DaemonConfig,
    cancel: CancellationToken,
    ready: oneshot::Sender<DaemonReady>,
    container: &std::fs::File,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if config.publish_endpoint
        || config.token_file_override.is_some()
        || config.database_url.is_some()
    {
        return Err("private container requires a local embedded store".into());
    }
    let data = config
        .data_dir_override
        .clone()
        .ok_or("missing private data root")?;
    let workspace = fluxdown_storage_guard::Workspace::bind(&data, container)?;
    run_host(config, cancel, Some(ready), data, None, Some(workspace)).await
}

/// Start a daemon with the deployment owner's pinned registry, held until shutdown.
///
/// ```no_run
/// # async fn start() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
/// let registry = fluxdown_storage_guard::Registry::managed()?;
/// let config = fluxdown_daemon::config::DaemonConfig::from_env()?;
/// fluxdown_daemon::runtime::run_registered(config, Default::default(), None, registry).await
/// # }
/// ```
pub async fn run_registered(
    config: DaemonConfig,
    cancel: CancellationToken,
    ready: Option<oneshot::Sender<DaemonReady>>,
    registry: Arc<fluxdown_storage_guard::Registry>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    use fluxdown_storage_guard::Role;
    let data = fluxdown_engine::data_dir::data_dir_candidate(config.data_dir_override.as_deref());
    let daemon = match registry.acquire(&data, Role::Daemon) {
        Ok(lease) => lease,
        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock && ready.is_none() => {
            return Ok(());
        }
        Err(error) => return Err(error.into()),
    };
    let engine = registry.acquire(&data, Role::Engine)?;
    let (workspace, database) = match config
        .database_url
        .as_deref()
        .map(Db::database_file)
        .transpose()?
        .flatten()
    {
        Some(file) => {
            let parent = file.parent().ok_or("missing database directory")?;
            if parent.canonicalize()? == data.canonicalize()? {
                engine.check_member(&file)?;
                (None, engine)
            } else {
                let external = registry.acquire(parent, Role::Engine)?;
                external.check_member(&file)?;
                (Some(engine), external)
            }
        }
        None if config.database_url.is_none() => {
            engine.check_member(&data.join("flux_down.db"))?;
            (None, engine)
        }
        None => {
            engine.postgres_target()?;
            (None, engine)
        }
    };
    let endpoint = match config.token_file_override.as_deref() {
        None => None,
        Some(path) if path == data.join("daemon.token") => None,
        Some(path) => {
            let parent = path
                .parent()
                .filter(|_| path.is_absolute() && path.file_name().is_some())
                .ok_or("daemon token requires an absolute path")?;
            if path == endpoint_file_path(&config, &data) {
                return Err("daemon token collides with endpoint".into());
            }
            Some(registry.acquire(parent, Role::DaemonEndpoint)?)
        }
    };
    let scopes = HostScopes {
        daemon,
        endpoint,
        database: DatabaseScopes {
            workspace,
            member: database,
        },
    };
    run_host(config, cancel, ready, data, Some(scopes), None).await
}

struct HostScopes {
    daemon: ScopeLease,
    endpoint: Option<ScopeLease>,
    database: DatabaseScopes,
}

struct DatabaseScopes {
    workspace: Option<ScopeLease>,
    member: ScopeLease,
}

async fn run_host(
    process_config: DaemonConfig,
    cancel: CancellationToken,
    ready: Option<oneshot::Sender<DaemonReady>>,
    data_dir: PathBuf,
    scopes: Option<HostScopes>,
    workspace: Option<fluxdown_storage_guard::Workspace>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if let Some(scopes) = &scopes {
        scopes.daemon.verify()?;
        scopes.database.member.verify()?;
        for scope in scopes.database.workspace.iter().chain(&scopes.endpoint) {
            scope.verify()?;
        }
    }
    let mut process = match DaemonProcessLease::acquire(&data_dir)? {
        Some(lease) => lease,
        None => {
            tracing::info!(
                data_dir = %data_dir.display(),
                "another fluxdownd owns the daemon process lease"
            );
            if ready.is_some() {
                return Err(std::io::Error::other(format!(
                    "another fluxdownd owns the daemon process lease for {}",
                    data_dir.display()
                ))
                .into());
            }
            return Ok(());
        }
    };
    let database = if let Some(scopes) = scopes {
        process.scopes = Some((scopes.daemon, scopes.endpoint));
        Some(scopes.database)
    } else {
        process.verify()?;
        crate::private_fs::secure_data_dir(&data_dir).await?;
        None
    };
    let owner = Arc::new(process);
    let process = owner.as_ref();
    process.verify()?;
    let log_owner = Arc::downgrade(&owner);
    let verify_log = move || {
        log_owner
            .upgrade()
            .ok_or_else(|| std::io::Error::other("daemon stopped"))?
            .verify()
    };
    #[cfg(target_os = "android")]
    let log = fluxdown_engine::logger::init_android(
        &data_dir,
        process_config.log_dir_override.as_deref(),
        verify_log,
    );
    #[cfg(not(target_os = "android"))]
    let log = fluxdown_engine::logger::init_guarded(&data_dir, verify_log);
    let _log_session = match log {
        Ok(session) => Some(session),
        Err(error) => {
            eprintln!("engine file diagnostics unavailable: {error}");
            None
        }
    };

    let endpoint_path = process_config
        .publish_endpoint
        .then(|| endpoint_file_path(&process_config, &data_dir));
    // Retain the receipt through actor shutdown, not merely through serve().
    let endpoint_guard = std::sync::OnceLock::new();
    let publication = &endpoint_guard;

    // Resolve fallible host resources before spawning any engine writers.
    let listener =
        bind_control_plane(process_config.bind_addr, process_config.bind_fallback).await?;
    let bound_addr = listener.local_addr()?;
    process.verify()?;
    let token = load_or_create_token(
        &data_dir,
        process_config.token_file_override.as_deref(),
        || process.verify(),
    )
    .await?;
    process.verify()?;
    let blobs = Arc::new(BlobStore::open(data_dir.join("daemon-blobs")).await?);
    process.verify()?;
    let (boot_db, write_guard) = match workspace {
        Some(workspace) => Db::open_in_container(&data_dir, workspace).await?,
        None => open_database(&process_config, &data_dir, database).await?,
    };
    // `FLUXDOWN_SAVE_DIR` 只作为首次播种值：库中已有 `default_save_dir` 时以库为准。
    let default_save_dir = process_config
        .save_dir_seed
        .clone()
        .unwrap_or_else(fluxdown_engine::user_dirs::download_dir_or_cwd);
    let (all_config, snapshot) = bootstrap_database(&boot_db, &default_save_dir).await?;
    let events = DaemonEventHub::new(snapshot, 1024);
    let selections = DaemonSelection::new(events.clone());
    let sink: Arc<dyn EventSink> = Arc::new(DaemonEngineEventSink(events.clone()));
    let selector: Arc<dyn HostSelection> = Arc::new(selections.clone());

    let save_dir = configured_save_dir(&all_config, default_save_dir);
    let mut engine = Engine::from_db(
        EngineConfig {
            max_concurrent: usize_config(&all_config, "max_concurrent_tasks", 5),
            speed_limit_bps: u64_config(&all_config, "speed_limit_bytes", 0),
            upload_limit_bps: u64_config(&all_config, "upload_limit_bytes", 0),
            default_save_dir: save_dir.clone(),
            app_data_dir: data_dir.to_string_lossy().into_owned(),
            bt_config: bt_config_from_map(&all_config),
            proxy_config: ProxyConfig::from_config_map(&all_config),
            user_agent: all_config
                .get("global_user_agent")
                .cloned()
                .unwrap_or_default(),
            data_dir_override: Some(data_dir.clone()),
            database_url: process_config.database_url.clone(),
        },
        boot_db,
        write_guard,
        sink.clone(),
        selector,
    )
    .await?;
    apply_manager_settings(&mut engine, &all_config);
    // 引擎随后被 actor 独占：先取走租约句柄，供下面的心跳在引擎之外校验。
    let retirement = engine.writer_retirement();
    let lease_guard = engine.write_guard();

    let receivers = take_engine_receivers(&mut engine)?;
    let _cancel_on_exit = cancel.clone().drop_guard();
    let activity_journal = engine.activity_journal();
    let history_db = engine.db.clone();
    let progress = engine
        .manager
        .take_ordered_progress()
        .ok_or_else(|| std::io::Error::other("progress receiver already taken"))?;
    let mut progress_task =
        tokio::spawn(progress.report(engine.db.clone(), engine.activity_sink.clone()));
    let service_db = engine.db.clone();
    #[cfg(feature = "bt")]
    let service_bt_guard = engine.manager.bt_guard().clone();
    let service_data_dir = data_dir.clone();
    #[cfg(feature = "plugins")]
    let service_plugin_manager = engine.manager.plugin_manager();
    #[cfg(feature = "plugins")]
    let host_plugin_manager = service_plugin_manager.clone();
    let mut lease_task = spawn_lease_monitor(lease_guard.clone(), cancel.clone());
    let (actor, mut actor_task, startup) = crate::actor::spawn_actor(
        engine,
        receivers,
        selections.clone(),
        events.clone(),
        cancel.clone(),
    );
    let maintenance_actor = actor.clone();
    let startup_config = all_config.clone();
    let (start_maintenance, recovered) = oneshot::channel::<()>();
    let startup_maintenance_task = tokio::spawn(async move {
        if recovered.await.is_err() {
            return;
        }
        if config_enabled(&startup_config, "bt_enabled", true)
            && config_enabled(&startup_config, "bt_tracker_sub_enabled", true)
        {
            match maintenance_actor
                .execute(crate::actor::ActorOperation::RefreshTrackerSubscription)
                .await
            {
                Ok(_) => {}
                Err(crate::actor::ActorCallError::Unavailable) => {
                    tracing::debug!("daemon actor closed before startup tracker refresh");
                }
                Err(error) => tracing::warn!(%error, "startup tracker refresh failed"),
            }
        }
        if config_enabled(&startup_config, "ed2k_server_sub_enabled", true) {
            match maintenance_actor
                .execute(crate::actor::ActorOperation::RefreshEd2kServerSubscription)
                .await
            {
                Ok(_) => {}
                Err(crate::actor::ActorCallError::Unavailable) => {
                    tracing::debug!("daemon actor closed before startup ED2K server refresh");
                }
                Err(error) => tracing::warn!(%error, "startup ED2K server refresh failed"),
            }
        }
        if config_enabled(&startup_config, "ed2k_enable_kad", true) {
            match maintenance_actor
                .execute(crate::actor::ActorOperation::RefreshEd2kNodes)
                .await
            {
                Ok(_) => {}
                Err(crate::actor::ActorCallError::Unavailable) => {
                    tracing::debug!("daemon actor closed before startup ED2K nodes refresh");
                }
                Err(error) => tracing::warn!(%error, "startup ED2K nodes refresh failed"),
            }
        }
    });

    let hello = crate::service_hello(uuid::Uuid::new_v4().to_string(), runtime_capabilities(true));
    let service = DaemonService::new(
        hello,
        events,
        selections,
        blobs.clone(),
        actor.clone(),
        service_db,
        service_data_dir,
        #[cfg(feature = "plugins")]
        service_plugin_manager,
    )
    .with_demo_url(process_config.demo_url.clone());
    #[cfg(feature = "bt")]
    let service = service.with_bt_guard(service_bt_guard);
    #[cfg(feature = "bt")]
    let seed_jobs = service.seed_jobs.clone();
    let service = Arc::new(service);
    // Startup errors after actor handoff must follow the same join path as serve errors.
    let sweep_task = spawn_blob_sweeper(blobs.clone(), cancel.clone());
    let serve_cancel = cancel.clone();
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    let history_actor = actor.clone();
    let serve_fut = async move {
        startup
            .await
            .map_err(std::io::Error::other)?
            .map_err(std::io::Error::other)?;
        service
            .initialize_dynamic_projection()
            .await
            .map_err(|error| std::io::Error::other(error.message))?;
        tokio::time::timeout(Duration::from_secs(5), lease_guard.verify_lease())
            .await
            .map_err(std::io::Error::other)?
            .map_err(std::io::Error::other)?;
        if serve_cancel.is_cancelled() {
            return Ok(());
        }
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        let history = endpoint_path
            .as_deref()
            .and_then(|path| webhook_ipc::Listener::bind(path, &service.hello().instance_id));
        if let Some(path) = &endpoint_path {
            let guard = publish_endpoint_file(process, path, bound_addr).await?;
            publication
                .set(guard)
                .map_err(|_| std::io::Error::other("duplicate endpoint publication"))?;
        }
        start_maintenance
            .send(())
            .map_err(|()| std::io::Error::other("startup maintenance stopped before recovery"))?;
        crate::disk_free::spawn_watcher(service.events().clone(), serve_cancel.clone());
        // 常驻插件宿主：先装好 `flux.tasks` 出口，再启动 background 宿主。宿主启动不阻塞
        // 控制面就绪（单个插件的 main 初始化最长 30 s）。
        #[cfg(feature = "plugins")]
        if let Some(plugin_manager) = host_plugin_manager {
            plugin_manager.set_task_port(Arc::new(crate::plugin_port::DaemonPluginPort::new(
                Arc::downgrade(&service),
            )));
            tokio::spawn(async move {
                plugin_manager.start_background_hosts().await;
            });
        }
        process.verify()?;
        tracing::info!(address = %bound_addr, "fluxdownd control plane listening");
        if let Some(ready) = ready
            && ready
                .send(DaemonReady {
                    addr: bound_addr,
                    token: token.clone(),
                })
                .is_err()
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "daemon embedder dropped startup",
            ));
        }
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        if let Some(history) = history {
            return tokio::select! {
                result = serve(listener, service, token, serve_cancel.clone()) => result,
                () = history.serve_history(history_actor, serve_cancel.clone()) => Ok(()),
            };
        }
        serve(listener, service, token, serve_cancel).await
    };
    tokio::pin!(serve_fut);
    // actor 任务一旦意外结束，daemon 只剩只读快照可用（写操作全部 Unavailable）；
    // 此时主动退出，交给上层 supervisor 重拉进程。
    let mut actor_finished = false;
    let mut lease_finished = false;
    let mut lease_lost = false;
    let mut result = tokio::select! {
        result = &mut serve_fut => result,
        joined = &mut actor_task => {
            actor_finished = true;
            let error = match joined {
                Ok(()) if cancel.is_cancelled() => None,
                Ok(()) => Some(std::io::Error::other("daemon actor stopped unexpectedly")),
                Err(error) if error.is_cancelled() && cancel.is_cancelled() => {
                    tracing::debug!("daemon actor task cancelled during shutdown");
                    None
                }
                Err(error) => {
                    tracing::error!(%error, "daemon actor task failed");
                    Some(std::io::Error::other(error))
                }
            };
            if let Some(error) = error {
                cancel.cancel();
                if let Err(serve_error) = serve_fut.await {
                    tracing::error!(%serve_error, "daemon control plane shutdown failed after actor exit");
                }
                Err(error)
            } else {
                serve_fut.await
            }
        }
        // 监控只会在取消或租约确认丢失时结束；取消不能掩盖 panic 或租约失败。
        lease = &mut lease_task => {
            lease_finished = true;
            let error = match lease {
                Ok(Ok(())) if cancel.is_cancelled() => None,
                Ok(Ok(())) => Some(std::io::Error::other("engine writer lease monitor stopped unexpectedly")),
                Ok(Err(error)) => {
                    tracing::error!(%error, "engine writer lease lost; shutting down");
                    Some(std::io::Error::other(error))
                }
                Err(error) if error.is_cancelled() && cancel.is_cancelled() => {
                    tracing::debug!("engine writer lease monitor cancelled during shutdown");
                    None
                }
                Err(error) => {
                    tracing::error!(%error, "engine writer lease monitor failed; shutting down");
                    Some(std::io::Error::other(error))
                }
            };
            if let Some(error) = error {
                lease_lost = true;
                // Do not let normal cancellation run write-side cleanup after
                // lease loss. Dropping the actor also releases startup waiters.
                actor_task.abort();
                progress_task.abort();
                startup_maintenance_task.abort();
                cancel.cancel();
                // Revoke admission before waiting on callers that may themselves
                // be waiting for a seed job. Neither path writes shutdown state.
                #[cfg(feature = "bt")]
                let ((), served) = tokio::join!(biased; seed_jobs.shutdown(), serve_fut);
                #[cfg(not(feature = "bt"))]
                let served = serve_fut.await;
                if let Err(serve_error) = served {
                    tracing::error!(%serve_error, "daemon control plane shutdown failed after lease loss");
                }
                Err(error)
            } else {
                serve_fut.await
            }
        }
    };
    let shutdown_deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    // Close admission before waiting for any individual producer to retire.
    cancel.cancel();
    if lease_lost {
        // 租约已丢失，不再执行会写库的常规收尾；仍回收任务，区分主动取消和 panic。
        sweep_task.abort();
        if !actor_finished {
            match actor_task.await {
                Ok(()) => {}
                Err(error) if error.is_cancelled() => {
                    tracing::debug!("daemon actor aborted after lease loss")
                }
                Err(error) => tracing::error!(%error, "daemon actor failed after lease loss"),
            }
        }
        match progress_task.await {
            Ok(()) => {}
            Err(error) if error.is_cancelled() => {
                tracing::debug!("progress reporter aborted after lease loss")
            }
            Err(error) => tracing::error!(%error, "progress reporter failed after lease loss"),
        }
        match startup_maintenance_task.await {
            Ok(()) => {}
            Err(error) if error.is_cancelled() => {
                tracing::debug!("startup maintenance aborted after lease loss")
            }
            Err(error) => tracing::error!(%error, "startup maintenance failed after lease loss"),
        }
        match sweep_task.await {
            Ok(()) => {}
            Err(error) if error.is_cancelled() => {
                tracing::debug!("blob sweeper aborted after lease loss")
            }
            Err(error) => tracing::error!(%error, "blob sweeper failed after lease loss"),
        }
        return result.map_err(Into::into);
    }
    #[cfg(feature = "bt")]
    {
        let retirement = seed_jobs.shutdown();
        tokio::pin!(retirement);
        if let Err(error) = tokio::time::timeout_at(shutdown_deadline, &mut retirement).await {
            tracing::error!(%error, "seed jobs still active at shutdown deadline");
            if result.is_ok() {
                result = Err(std::io::Error::new(std::io::ErrorKind::TimedOut, error));
            }
            // A deadline is not proof that the blocking writer stopped.
            retirement.await;
        }
    }
    if !actor_finished {
        match tokio::time::timeout_at(shutdown_deadline, actor.shutdown()).await {
            Ok(Ok(())) => {}
            Ok(Err(crate::actor::ActorCallError::Unavailable)) => {
                // actor 可能已响应外部取消而关闭；下面仍 join，不能把 panic 当正常关闭。
                tracing::debug!("daemon actor closed before shutdown acknowledgement");
            }
            Ok(Err(error)) => {
                tracing::error!(%error, "daemon actor shutdown failed");
                if result.is_ok() {
                    result = Err(std::io::Error::other(error));
                }
            }
            Err(error) => {
                tracing::error!(%error, "daemon actor shutdown acknowledgement timed out");
                if result.is_ok() {
                    result = Err(std::io::Error::new(std::io::ErrorKind::TimedOut, error));
                }
            }
        }
    }
    match sweep_task.await {
        Ok(()) => {}
        Err(error) if error.is_cancelled() => {
            tracing::debug!("daemon blob sweeper cancelled during shutdown")
        }
        Err(error) => {
            tracing::error!(%error, "daemon blob sweeper failed");
            if result.is_ok() {
                result = Err(std::io::Error::other(error));
            }
        }
    }
    if !lease_finished {
        match lease_task.await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                tracing::error!(%error, "engine writer lease monitor failed during shutdown");
                if result.is_ok() {
                    result = Err(std::io::Error::other(error));
                }
            }
            Err(error) if error.is_cancelled() => {
                tracing::debug!("engine writer lease monitor cancelled during shutdown")
            }
            Err(error) => {
                tracing::error!(%error, "engine writer lease monitor task failed during shutdown");
                if result.is_ok() {
                    result = Err(std::io::Error::other(error));
                }
            }
        }
    }
    if !actor_finished {
        match tokio::time::timeout_at(shutdown_deadline, &mut actor_task).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) if error.is_cancelled() => {
                tracing::debug!("daemon actor cancelled during shutdown")
            }
            Ok(Err(error)) => {
                tracing::error!(%error, "daemon actor failed during shutdown");
                if result.is_ok() {
                    result = Err(std::io::Error::other(error));
                }
            }
            Err(error) => {
                tracing::error!(%error, "daemon actor shutdown timed out");
                if result.is_ok() {
                    result = Err(std::io::Error::new(std::io::ErrorKind::TimedOut, error));
                }
                actor_task.abort();
                match actor_task.await {
                    Ok(()) => {}
                    Err(error) if error.is_cancelled() => {
                        tracing::debug!("daemon actor aborted after shutdown timeout")
                    }
                    Err(error) => {
                        tracing::error!(%error, "daemon actor failed after shutdown timeout")
                    }
                }
            }
        }
    }
    if let Some(error) = actor.retirement_error()
        && result.is_ok()
    {
        result = Err(std::io::Error::other(error.to_owned()));
    }
    match tokio::time::timeout_at(shutdown_deadline, &mut progress_task).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) if error.is_cancelled() => {
            tracing::debug!("progress reporter cancelled before journal flush")
        }
        Ok(Err(error)) => {
            tracing::error!(%error, "progress reporter stopped before journal flush");
            if result.is_ok() {
                result = Err(std::io::Error::other(error));
            }
        }
        Err(error) => {
            tracing::error!(%error, "progress reporter did not drain before journal flush");
            if result.is_ok() {
                result = Err(std::io::Error::new(std::io::ErrorKind::TimedOut, error));
            }
            progress_task.abort();
            match progress_task.await {
                Ok(()) => {}
                Err(error) if error.is_cancelled() => {
                    tracing::debug!("progress reporter aborted after shutdown timeout")
                }
                Err(error) => {
                    tracing::error!(%error, "progress reporter failed after shutdown timeout")
                }
            }
        }
    }
    // The reporter can still accept queued samples after the actor stops.
    match tokio::time::timeout_at(shutdown_deadline, history_db.flush_speed_history()).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => {
            tracing::error!(%error, "daemon speed history final flush failed");
            if result.is_ok() {
                result = Err(std::io::Error::other(error));
            }
        }
        Err(error) => {
            tracing::error!(%error, "daemon speed history final flush timed out");
            if result.is_ok() {
                result = Err(std::io::Error::new(std::io::ErrorKind::TimedOut, error));
            }
        }
    }
    match tokio::time::timeout_at(shutdown_deadline, activity_journal.flush()).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => {
            tracing::error!(%error, "task activity journal final flush failed");
            if result.is_ok() {
                result = Err(std::io::Error::other(error));
            }
        }
        Err(error) => {
            tracing::error!(%error, "task activity journal final flush timed out");
            if result.is_ok() {
                result = Err(std::io::Error::new(std::io::ErrorKind::TimedOut, error));
            }
        }
    }
    if !startup_maintenance_task.is_finished() {
        startup_maintenance_task.abort();
    }
    match startup_maintenance_task.await {
        Ok(()) => {}
        Err(error) if error.is_cancelled() => {
            tracing::debug!("startup maintenance cancelled during shutdown")
        }
        Err(error) => {
            tracing::error!(%error, "startup maintenance task failed");
            if result.is_ok() {
                result = Err(std::io::Error::other(error));
            }
        }
    }
    if let Err(error) = blobs.cleanup_all().await {
        tracing::warn!(%error, "daemon temporary cleanup failed");
        if result.is_ok() {
            result = Err(std::io::Error::other(error));
        }
    }
    // The server future and reporter have exited. Release our last database
    // handles but retain the process lock while observing detached writers.
    drop(history_db);
    drop(activity_journal);
    #[cfg(feature = "bt")]
    drop(seed_jobs);
    if tokio::time::timeout_at(shutdown_deadline, retirement)
        .await
        .is_err()
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "engine writer retirement unconfirmed",
        )
        .into());
    }
    result.map_err(Into::into)
}

/// An OS-backed process lease that identifies an already-running fluxdownd for this data dir.
/// It is intentionally distinct from the engine writer lease: another host may legitimately hold
/// the latter, which remains a startup error for this daemon.
struct DaemonProcessLease {
    file: File,
    path: PathBuf,
    scopes: Option<(ScopeLease, Option<ScopeLease>)>,
}

impl DaemonProcessLease {
    fn verify(&self) -> std::io::Result<()> {
        if let Some((daemon, endpoint)) = &self.scopes {
            daemon.verify()?;
            if let Some(endpoint) = endpoint {
                endpoint.verify()?;
            }
        }
        fluxdown_storage_guard::verify_lock(&self.file, &self.path)
    }

    fn acquire(data_dir: &Path) -> Result<Option<Self>, std::io::Error> {
        use fluxdown_storage_guard::{identity, open_directory, try_lock};

        let directory = open_directory(data_dir)?;
        let path = data_dir.join("daemon.lock");
        let lock = try_lock(&path)?;
        if identity(&directory)? != identity(&open_directory(data_dir)?)? {
            return Err(std::io::Error::other("daemon directory changed"));
        }
        Ok(lock.map(|file| Self {
            file,
            path,
            scopes: None,
        }))
    }
}
async fn open_database(
    config: &DaemonConfig,
    data_dir: &std::path::Path,
    database: Option<DatabaseScopes>,
) -> Result<(Db, EngineWriteGuard), fluxdown_engine::db::DbError> {
    if let Some(DatabaseScopes { workspace, member }) = database {
        if let Some(workspace) = workspace {
            let url = config
                .database_url
                .as_deref()
                .ok_or_else(|| DbError::InvalidConfig("missing external SQLite URL".into()))?;
            return Db::open_registered_external(data_dir, url, workspace, member).await;
        }
        return Db::open_registered(data_dir, config.database_url.as_deref(), member).await;
    }
    match &config.database_url {
        Some(url) => Db::connect_exclusive(url, data_dir).await,
        None => Db::open_exclusive(data_dir).await,
    }
}

/// 播种默认配置与内置队列后读取配置与初始快照。
///
/// 初始快照只在此处从库读取一次，后续靠引擎事件增量更新；而引擎启动时不会
/// 广播队列列表，所以 `main` / `later` 必须在读快照**之前**播种，否则全新
/// 数据目录的首次启动会给客户端一个空队列列表（`default_queue_id` 同理）。
/// `Engine::from_db` 内的二次播种由 `builtin_queues_seeded` 守卫为空操作。
///
/// 旧版本删除队列时不清 `default_queue_id`，库里可能留着悬空值：读快照前改回主队列。
/// 修不了只记日志——新建任务本就对悬空值回退主队列，不值得为它拒绝启动。
async fn bootstrap_database(
    db: &Db,
    default_save_dir: &str,
) -> Result<(HashMap<String, String>, DaemonSnapshot), fluxdown_engine::db::DbError> {
    db.init_default_config(default_save_dir).await?;
    db.seed_builtin_queues().await?;
    if let Err(error) = db.repair_default_queue().await {
        tracing::warn!(%error, "default queue repair failed at startup");
    }
    let config = db.get_all_config().await?;
    let snapshot = initial_snapshot(db, &config).await?;
    Ok((config, snapshot))
}

async fn initial_snapshot(
    db: &Db,
    config: &HashMap<String, String>,
) -> Result<DaemonSnapshot, fluxdown_engine::db::DbError> {
    Ok(DaemonSnapshot {
        task_runtime: Default::default(),
        tasks: db
            .load_all_tasks()
            .await?
            .into_iter()
            .map(fluxdown_engine_protocol::task_info_to_dto)
            .collect(),
        queues: db
            .load_all_queues()
            .await?
            .into_iter()
            .map(fluxdown_engine_protocol::queue_info_to_dto)
            .collect(),
        groups: db
            .load_all_groups()
            .await?
            .into_iter()
            .map(fluxdown_engine_protocol::group_info_to_dto)
            .collect(),
        config: DaemonConfigSnapshot {
            revision: config
                .get("daemon_config_revision")
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(0),
            values: crate::config::public_config_values(config),
        },
        rss_sources: db
            .load_all_rss_sources()
            .await?
            .into_iter()
            .map(fluxdown_engine_protocol::rss_source_info_to_dto)
            .collect(),
        ..DaemonSnapshot::default()
    })
}

pub(crate) fn take_engine_receivers(
    engine: &mut Engine,
) -> Result<EngineReceivers, std::io::Error> {
    let done = engine
        .manager
        .take_done_rx()
        .ok_or_else(|| std::io::Error::other("done receiver already taken"))?;
    let retry = engine
        .manager
        .take_retry_rx()
        .ok_or_else(|| std::io::Error::other("retry receiver already taken"))?;
    let missing_cleanup = engine
        .manager
        .take_missing_cleanup_rx()
        .ok_or_else(|| std::io::Error::other("missing cleanup receiver already taken"))?;
    let retention_purge = engine
        .manager
        .take_retention_purge_rx()
        .ok_or_else(|| std::io::Error::other("retention purge receiver already taken"))?;
    let file_hash = engine
        .manager
        .take_file_hash_rx()
        .ok_or_else(|| std::io::Error::other("file hash receiver already taken"))?;
    let (plugin_tx, plugin) = tokio::sync::mpsc::unbounded_channel();
    #[cfg(feature = "plugins")]
    {
        let mut resolve = engine
            .manager
            .take_resolve_rx()
            .ok_or_else(|| std::io::Error::other("resolve receiver already taken"))?;
        let resolve_tx = plugin_tx.clone();
        tokio::spawn(async move {
            while let Some(outcome) = resolve.recv().await {
                if resolve_tx
                    .send(PluginEvent::Resolve(Box::new(outcome)))
                    .is_err()
                {
                    break;
                }
            }
        });
        let mut retry_events = engine
            .manager
            .take_plugin_retry_rx()
            .ok_or_else(|| std::io::Error::other("plugin retry receiver already taken"))?;
        let retry_tx = plugin_tx.clone();
        tokio::spawn(async move {
            while let Some(event) = retry_events.recv().await {
                if retry_tx.send(PluginEvent::Retry(event)).is_err() {
                    break;
                }
            }
        });
    }
    drop(plugin_tx);
    Ok(EngineReceivers {
        done,
        retry,
        plugin,
        missing_cleanup,
        retention_purge,
        file_hash,
    })
}

fn apply_manager_settings(engine: &mut Engine, config: &HashMap<String, String>) {
    engine
        .manager
        .set_default_segments(i32_config(config, "default_segments", 0));
    engine
        .manager
        .set_auto_max_connections(i32_config(config, "auto_max_connections", 16));
    engine
        .manager
        .set_cdn_multi_enabled(bool_config(config, "cdn_multi_enabled", false));
    engine
        .manager
        .set_cdn_crowd_enabled(bool_config(config, "cdn_crowd_enabled", true));
    engine
        .manager
        .set_cdn_max_nodes(i32_config(config, "cdn_max_nodes", 0).clamp(0, 8));
    engine
        .manager
        .set_multi_nic_enabled(bool_config(config, "multi_nic_enabled", false));
    engine
        .manager
        .set_max_auto_retries(i32_config(config, "max_auto_retries", 3));
    engine
        .manager
        .set_auto_retry_delay_secs(u64_config(config, "auto_retry_delay_secs", 2));
    engine
        .manager
        .set_use_server_time(bool_config(config, "use_server_time", false));
    engine.manager.set_file_exists_behavior(
        config
            .get("file_exists_behavior")
            .map(|value| download_manager::FileExistsBehavior::from_config_str(value))
            .unwrap_or(download_manager::FileExistsBehavior::Rename),
    );
    engine.manager.set_missing_file_auto_delete(
        config
            .get("file_missing_action")
            .is_some_and(|value| value == "delete"),
    );
    engine
        .manager
        .set_idle_file_scan(bool_config(config, "idle_file_scan", false));
    engine
        .manager
        .set_hash_after_download(hash_after_download(config));
    engine
        .manager
        .set_completed_record_retention_days(completed_record_retention_days(
            config
                .get("completed_record_retention_days")
                .map(String::as_str),
        ));
    #[cfg(feature = "bt")]
    engine
        .manager
        .set_bt_guard_config(crate::config::bt_guard_config_from_map(config));
}

fn configured_save_dir(config: &HashMap<String, String>, fallback: String) -> String {
    config
        .get("default_save_dir")
        .filter(|value| !value.trim().is_empty())
        .cloned()
        .unwrap_or(fallback)
}

/// 「下载完成后计算哈希」开关与算法 → 引擎设置；关闭或算法无法识别时为 `None`。
pub(crate) fn hash_after_download(
    config: &HashMap<String, String>,
) -> Option<fluxdown_engine::file_hash::HashAlgorithm> {
    if !bool_config(config, "hash_after_download", false) {
        return None;
    }
    let algorithm = config.get("hash_algorithm").map_or(
        fluxdown_protocol::daemon_config_default("hash_algorithm"),
        String::as_str,
    );
    fluxdown_engine::file_hash::HashAlgorithm::parse(algorithm)
}

fn bool_config(config: &HashMap<String, String>, key: &str, fallback: bool) -> bool {
    config
        .get(key)
        .map_or(fallback, |value| value == "true" || value == "1")
}

fn i32_config(config: &HashMap<String, String>, key: &str, fallback: i32) -> i32 {
    config
        .get(key)
        .and_then(|value| value.parse::<i32>().ok())
        .unwrap_or(fallback)
}

/// `completed_record_retention_days`：`-1` = 立即，`0` = 永不，`1..=3650` = 天数。
/// 负值一律收成 `-1`，避免旧的 `clamp(0, 3650)` 把「立即」变成「从不」。
pub(crate) fn completed_record_retention_days(value: Option<&str>) -> i32 {
    let parsed = value
        .and_then(|value| value.parse::<i32>().ok())
        .unwrap_or(0);
    if parsed < 0 {
        -1
    } else {
        parsed.clamp(0, 3650)
    }
}

fn u64_config(config: &HashMap<String, String>, key: &str, fallback: u64) -> u64 {
    config
        .get(key)
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(fallback)
}

fn usize_config(config: &HashMap<String, String>, key: &str, fallback: usize) -> usize {
    config
        .get(key)
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(fallback)
}

fn spawn_blob_sweeper(
    blobs: Arc<BlobStore>,
    cancel: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(60));
        loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = interval.tick() => {
                    if let Err(error) = blobs.sweep().await {
                        tracing::warn!(error = %error, "daemon blob sweep failed");
                    }
                }
            }
        }
    })
}

/// 引擎写入者租约的心跳间隔：PostgreSQL advisory lock 的寿命等于持锁连接的寿命，
/// 连接被中间设备静默断开后必须在有限时间内发现。
const LEASE_CHECK_INTERVAL: Duration = Duration::from_secs(30);
/// 单次校验失败（多半是网络抖动）后的重试间隔与总尝试次数。
const LEASE_RETRY_DELAY: Duration = Duration::from_secs(3);
const LEASE_CHECK_ATTEMPTS: u32 = 3;

fn spawn_lease_monitor(
    guard: Arc<EngineWriteGuard>,
    cancel: CancellationToken,
) -> tokio::task::JoinHandle<Result<(), DbError>> {
    tokio::spawn(monitor_writer_lease(
        move || {
            let guard = guard.clone();
            async move { guard.verify_lease().await }
        },
        cancel,
        LEASE_CHECK_INTERVAL,
        LEASE_RETRY_DELAY,
        LEASE_CHECK_ATTEMPTS,
    ))
}

/// 每隔 `interval` 调用一次 `verify`，直到取消。
///
/// 租约被别的会话确认夺走（`WriterLeaseHeld`）立即返回错误；其它失败先按 `retry_delay`
/// 重试，连续 `attempts` 次都失败才视为租约已丢失——持锁连接已断时每次都会失败，
/// 而网络抖动不应该让整个 daemon 退出。
async fn monitor_writer_lease<F, Fut>(
    verify: F,
    cancel: CancellationToken,
    interval: Duration,
    retry_delay: Duration,
    attempts: u32,
) -> Result<(), DbError>
where
    F: Fn() -> Fut,
    Fut: Future<Output = Result<(), DbError>>,
{
    loop {
        tokio::select! {
            () = cancel.cancelled() => return Ok(()),
            () = tokio::time::sleep(interval) => {}
        }
        let mut attempt = 1;
        loop {
            let checked = tokio::select! {
                () = cancel.cancelled() => return Ok(()),
                checked = verify() => checked,
            };
            match checked {
                Ok(()) => break,
                Err(error @ DbError::WriterLeaseHeld(_)) => return Err(error),
                Err(error) if attempt >= attempts => return Err(error),
                Err(error) => {
                    tracing::warn!(attempt, error = %error, "engine writer lease check failed; retrying");
                    attempt += 1;
                    tokio::select! {
                        () = cancel.cancelled() => return Ok(()),
                        () = tokio::time::sleep(retry_delay) => {}
                    }
                }
            }
        }
    }
}

/// 只宣称已完成初始化的能力。
#[must_use]
pub fn runtime_capabilities(engine_initialized: bool) -> Vec<String> {
    if !engine_initialized {
        return Vec::new();
    }
    let capabilities = vec![
        fluxdown_protocol::method::CAPABILITY_DAEMON_TASKS.to_owned(),
        fluxdown_protocol::method::CAPABILITY_DAEMON_QUEUES.to_owned(),
        fluxdown_protocol::method::CAPABILITY_DAEMON_GROUPS.to_owned(),
        fluxdown_protocol::method::CAPABILITY_DAEMON_CONFIG.to_owned(),
        fluxdown_protocol::method::CAPABILITY_DAEMON_RSS.to_owned(),
        fluxdown_protocol::method::CAPABILITY_DAEMON_WEBHOOKS.to_owned(),
        fluxdown_protocol::method::CAPABILITY_DAEMON_SELECTIONS.to_owned(),
        fluxdown_protocol::method::CAPABILITY_DAEMON_FILES.to_owned(),
        #[cfg(feature = "bt")]
        fluxdown_protocol::method::CAPABILITY_DAEMON_CREATE_FROM_TORRENT.to_owned(),
    ];
    #[cfg(feature = "plugins")]
    let capabilities = {
        let mut enabled = capabilities;
        enabled.push(fluxdown_protocol::method::CAPABILITY_DAEMON_PLUGINS.to_owned());
        enabled
    };
    #[cfg(feature = "components")]
    let capabilities = {
        let mut enabled = capabilities;
        enabled.push(fluxdown_protocol::method::CAPABILITY_DAEMON_COMPONENTS.to_owned());
        enabled
    };
    capabilities
}

fn config_enabled(config: &HashMap<String, String>, key: &str, default: bool) -> bool {
    config
        .get(key)
        .map(|value| matches!(value.as_str(), "true" | "1"))
        .unwrap_or(default)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use fluxdown_engine::db::DbError;
    use tokio_util::sync::CancellationToken;

    use super::{
        bind_control_plane, bootstrap_database, completed_record_retention_days,
        endpoint_file_path, monitor_writer_lease, publish_endpoint_file,
    };

    fn temp_dir(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("fluxdown-{name}-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    #[tokio::test]
    async fn process_lease_contention_preserves_owner_and_rejects_aliases() -> std::io::Result<()> {
        let dir = temp_dir("process-lease");
        let name = dir.join("daemon.lock");
        let config = || crate::config::DaemonConfig::embedded(dir.clone(), None);
        let lease = super::DaemonProcessLease::acquire(&dir)?.unwrap();
        super::run_with(config(), CancellationToken::new(), None)
            .await
            .unwrap();
        let (ready, rx) = tokio::sync::oneshot::channel();
        assert!(
            super::run_with(config(), CancellationToken::new(), Some(ready))
                .await
                .is_err()
        );
        assert!(rx.await.is_err());
        assert!(fluxdown_storage_guard::lock_held(&name)?);
        assert_eq!(std::fs::read_dir(&dir)?.count(), 1);
        drop(lease);
        assert!(super::DaemonProcessLease::acquire(&dir)?.is_some());

        let other = dir.join("private");
        std::fs::remove_file(&name)?;
        std::fs::write(&other, b"keep")?;
        std::fs::hard_link(&other, &name)?;
        assert!(super::DaemonProcessLease::acquire(&dir).is_err());
        assert_eq!(std::fs::read(&other)?, b"keep");
        std::fs::remove_dir_all(dir)
    }

    #[tokio::test]
    async fn bind_falls_back_only_when_allowed() {
        let occupied = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("occupy port");
        let addr = occupied.local_addr().expect("occupied addr");

        let fallback = bind_control_plane(addr, true)
            .await
            .expect("fallback bind succeeds");
        let bound = fallback.local_addr().expect("fallback addr");
        assert_ne!(bound.port(), addr.port());
        assert!(bound.ip().is_loopback());

        let error = bind_control_plane(addr, false)
            .await
            .expect_err("strict bind must fail");
        assert_eq!(error.kind(), std::io::ErrorKind::AddrInUse);
        assert!(error.to_string().contains(&addr.to_string()), "{error}");
    }

    #[test]
    fn retention_sentinel_stays_immediate_and_zero_stays_never() {
        assert_eq!(completed_record_retention_days(Some("-1")), -1);
        assert_eq!(completed_record_retention_days(Some("-9")), -1);
        assert_eq!(completed_record_retention_days(Some("0")), 0);
        assert_eq!(completed_record_retention_days(Some("7")), 7);
        assert_eq!(completed_record_retention_days(Some("99999")), 3650);
        assert_eq!(completed_record_retention_days(None), 0);
        assert_eq!(completed_record_retention_days(Some("nope")), 0);
    }

    #[tokio::test]
    async fn endpoint_file_replaces_stale_content_and_guard_removes_it() {
        let dir = temp_dir("endpoint");
        let path = dir.join("daemon-endpoint.json");
        std::fs::write(&path, "stale").expect("write stale file");
        let bound: std::net::SocketAddr = "127.0.0.1:4321".parse().expect("addr");

        let process = super::DaemonProcessLease::acquire(&dir).unwrap().unwrap();
        let guard = publish_endpoint_file(&process, &path, bound)
            .await
            .expect("publish");
        let endpoint: fluxdown_protocol::local_service::LocalEndpoint =
            serde_json::from_slice(&std::fs::read(&path).expect("read endpoint"))
                .expect("parse endpoint");
        assert_eq!(endpoint.rpc_url, "ws://127.0.0.1:4321/rpc");

        drop(guard);
        assert!(!path.exists());
        let guard = publish_endpoint_file(&process, &path, bound)
            .await
            .expect("republish");
        std::fs::rename(&path, dir.join("old")).unwrap();
        std::fs::write(&path, "replacement").unwrap();
        drop(guard);
        assert_eq!(std::fs::read(&path).unwrap(), b"replacement");
        drop(process);
        std::fs::remove_dir_all(&dir).expect("cleanup");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn lost_process_lease_cannot_publish_or_retire_endpoint() -> std::io::Result<()> {
        let dir = temp_dir("lost-process-lock");
        let path = dir.join("daemon-endpoint.json");
        let process = super::DaemonProcessLease::acquire(&dir)?.unwrap();
        let bound = "127.0.0.1:4321".parse().unwrap();
        let receipt = publish_endpoint_file(&process, &path, bound).await?;
        let original = std::fs::read(&path)?;
        std::fs::rename(dir.join("daemon.lock"), dir.join("old"))?;
        std::fs::write(dir.join("daemon.lock"), b"replacement")?;
        drop(receipt);
        assert!(
            publish_endpoint_file(&process, &path, "127.0.0.1:4322".parse().unwrap())
                .await
                .is_err()
        );
        assert_eq!(std::fs::read(&path)?, original);
        drop(process);
        std::fs::remove_dir_all(dir)
    }

    #[test]
    fn endpoint_file_sits_next_to_the_token() {
        let data = std::path::Path::new("data");
        let mut config = crate::config::DaemonConfig::embedded(data.to_path_buf(), None);
        assert_eq!(
            endpoint_file_path(&config, data),
            data.join("daemon-endpoint.json")
        );
        config.token_file_override = Some(std::path::PathBuf::from("tokens/daemon.token"));
        assert_eq!(
            endpoint_file_path(&config, data),
            std::path::Path::new("tokens").join("daemon-endpoint.json")
        );
        config.token_file_override = Some(std::path::PathBuf::from("daemon.token"));
        assert_eq!(
            endpoint_file_path(&config, data),
            data.join("daemon-endpoint.json")
        );
    }

    #[tokio::test]
    async fn fresh_database_snapshot_contains_builtin_queues() {
        let dir = std::env::temp_dir().join(format!(
            "fluxdown_daemon_runtime_{}_{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        tokio::fs::create_dir_all(&dir)
            .await
            .expect("create runtime test dir");
        let db = fluxdown_engine::db::Db::open(&dir)
            .await
            .expect("open runtime test db");

        let (_config, snapshot) = bootstrap_database(&db, "/tmp")
            .await
            .expect("bootstrap fresh db");

        let ids: Vec<&str> = snapshot
            .queues
            .iter()
            .map(|queue| queue.queue_id.as_str())
            .collect();
        assert_eq!(
            ids,
            [
                fluxdown_protocol::MAIN_QUEUE_ID,
                fluxdown_protocol::LATER_QUEUE_ID
            ]
        );
        assert_eq!(
            snapshot
                .config
                .values
                .get("default_queue_id")
                .map(String::as_str),
            Some(fluxdown_protocol::MAIN_QUEUE_ID)
        );
        drop(db);
        if let Err(error) = tokio::fs::remove_dir_all(&dir).await {
            eprintln!("runtime test directory removal failed: {error}");
        }
    }

    /// 租约校验探针：按脚本依次返回结果，脚本耗尽后恒成功；同时记录被调用次数。
    fn scripted(
        script: Vec<Result<(), DbError>>,
    ) -> (
        impl Fn() -> std::future::Ready<Result<(), DbError>>,
        Arc<AtomicUsize>,
    ) {
        let calls = Arc::new(AtomicUsize::new(0));
        let script = Arc::new(std::sync::Mutex::new(std::collections::VecDeque::from(
            script,
        )));
        let counter = calls.clone();
        let verify = move || {
            counter.fetch_add(1, Ordering::SeqCst);
            let next = script
                .lock()
                .ok()
                .and_then(|mut script| script.pop_front())
                .unwrap_or(Ok(()));
            std::future::ready(next)
        };
        (verify, calls)
    }

    fn transient() -> DbError {
        DbError::Io(std::io::Error::other("connection reset"))
    }

    const TICK: Duration = Duration::from_millis(5);

    #[tokio::test(start_paused = true)]
    async fn lease_monitor_keeps_running_until_cancelled_while_the_lease_holds() {
        let (verify, calls) = scripted(Vec::new());
        let cancel = CancellationToken::new();
        let monitor = tokio::spawn(monitor_writer_lease(verify, cancel.clone(), TICK, TICK, 3));
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert!(!monitor.is_finished());
        assert!(
            calls.load(Ordering::SeqCst) >= 2,
            "lease is checked periodically"
        );
        cancel.cancel();
        let result = tokio::time::timeout(Duration::from_secs(2), monitor)
            .await
            .expect("monitor stops on cancel")
            .expect("monitor task");
        assert!(result.is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn lease_monitor_cancellation_interrupts_pending_check() {
        let cancel = CancellationToken::new();
        let (started, mut checks) = tokio::sync::mpsc::unbounded_channel();
        let monitor = tokio::spawn(monitor_writer_lease(
            move || {
                started.send(()).unwrap();
                std::future::pending()
            },
            cancel.clone(),
            TICK,
            TICK,
            3,
        ));
        checks.recv().await.unwrap();
        cancel.cancel();
        tokio::time::timeout(TICK, monitor)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn lease_held_by_another_session_is_fatal_without_retrying() {
        let (verify, calls) = scripted(vec![Err(DbError::WriterLeaseHeld("pg".to_owned()))]);
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            monitor_writer_lease(verify, CancellationToken::new(), TICK, TICK, 3),
        )
        .await
        .expect("monitor reports the loss");
        assert!(matches!(result, Err(DbError::WriterLeaseHeld(_))));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn transient_check_failures_recover_but_persistent_ones_are_fatal() {
        // 两次瞬时失败后恢复：不误杀。
        let (verify, calls) = scripted(vec![Err(transient()), Err(transient())]);
        let cancel = CancellationToken::new();
        let monitor = tokio::spawn(monitor_writer_lease(verify, cancel.clone(), TICK, TICK, 3));
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(!monitor.is_finished(), "recovered monitor keeps running");
        assert!(calls.load(Ordering::SeqCst) >= 3);
        cancel.cancel();
        monitor
            .await
            .expect("lease monitor task")
            .expect("recovered lease monitor stops cleanly on cancel");

        // 连续 `attempts` 次都失败：连接已不可用，租约视为丢失。
        let (verify, calls) = scripted(vec![
            Err(transient()),
            Err(transient()),
            Err(transient()),
            Err(transient()),
        ]);
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            monitor_writer_lease(verify, CancellationToken::new(), TICK, TICK, 3),
        )
        .await
        .expect("monitor gives up");
        assert!(matches!(result, Err(DbError::Io(_))));
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }
}
