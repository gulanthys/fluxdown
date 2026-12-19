//! ED2K（eDonkey2000）leech-only 下载支持。
//!
//! 分层：
//! - [`hash`] —— 分块 MD4 / root hash 数学（纯函数，可离线全测）。
//! - [`link`] —— `ed2k://` 链接解析（纯字符串）。
//!
//! 后续阶段扩充：`proto`（帧编解码）、`server`（找源）、`peer`（块下载）、
//! 编排入口 `run_ed2k_download` 与 `storage` 的固定对象、检查点及终验。

pub mod client;
pub mod hash;
pub(crate) mod identity;
pub mod kad;
pub mod link;
pub mod peer;
pub mod proto;
mod proxy;
pub mod server;
pub mod server_subscription;
pub mod status;
mod storage;
pub mod upnp;

#[cfg(test)]
pub mod testutil;

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use tokio::sync::OnceCell;
use tokio::task::JoinSet;

use crate::download_manager::content_reuse::ReusePublication;
use crate::downloader::{DownloadError, DownloadParams, ProgressUpdate, SegmentProgressInfo};
use crate::ed2k::client::{ClientConfig, Ed2kClient, Source, shared_client};
use crate::ed2k::link::parse_ed2k_link;
use crate::ed2k::peer::PeerSession;
use crate::ed2k::server::{PeerAddr, parse_server_list};
use crate::ed2k::status::{
    NetworkView, PeerCoarse, PeerLive, PeerOrigin, PeerSlot, ServerOrigin, TaskPhase,
};
use crate::logger::log_info;
use crate::output;
use crate::transfer_activity::{TaskRuntime, TaskSegment, TransferTracker};

/// 块下载失败时携带失败 peer 身份的错误，供调度层区分"投毒/越界 → 拉黑"
/// 与"纯网络失败 → 退避"。`download_block_from_peer` 的所有 `Err` 路径一律
/// 回填此结构（成功路径按值交回已校验块）。
#[derive(Debug)]
pub struct Ed2kBlockError {
    /// 失败所属的 peer。
    pub peer: PeerAddr,
    /// 底层错误（`Ed2kIntegrity` → 拉黑；其余 → 退避）。
    pub source: DownloadError,
}

/// 单个块下载任务的 join 结果：`(block_index, 源, 仍可复用的连接, 本次是否向对端
/// 申请过上传槽, 已校验块 | 失败 DownloadError)`。源随结果回传，供调度层按失败类型
/// 对该源退避或拉黑。
type BlockJoinResult = (
    u64,
    Source,
    Option<PeerSession>,
    bool,
    Result<Vec<u8>, DownloadError>,
);

/// 无用户设置时的默认并发 peer 数（`segment_count <= 0` → 此值）。
pub const DEFAULT_ED2K_CONCURRENCY: usize = 4;

/// 并发 peer 数上限。每个并发块持一条独立 TCP 连接，封顶避免连接风暴。
pub const MAX_ED2K_CONCURRENCY: usize = 8;

/// 由用户 `segment_count` 与剩余块数推导实际并发 peer 数。
///
/// 镜像 `hls_downloader::hls_concurrency` 的**纯函数计算逻辑**：`<= 0` 取
/// [`DEFAULT_ED2K_CONCURRENCY`]，clamp 到 `[1, MAX_ED2K_CONCURRENCY]`，且不
/// 超过 `remaining` 块数。
///
/// 注：仅计算逻辑镜像 HLS；ed2k 运行时消费模型是"队列 pop + 动态重试入队"，
/// 非 HLS 的"一次性 spawn + Semaphore"。
///
/// # Examples
///
/// ```
/// use fluxdown_engine::ed2k::{ed2k_concurrency, DEFAULT_ED2K_CONCURRENCY, MAX_ED2K_CONCURRENCY};
/// assert_eq!(ed2k_concurrency(0, 100), DEFAULT_ED2K_CONCURRENCY);
/// assert_eq!(ed2k_concurrency(999, 100), MAX_ED2K_CONCURRENCY);
/// assert_eq!(ed2k_concurrency(16, 3), 3); // capped by remaining
/// ```
#[must_use]
pub fn ed2k_concurrency(segment_count: i32, remaining: usize) -> usize {
    let requested = if segment_count <= 0 {
        DEFAULT_ED2K_CONCURRENCY
    } else {
        segment_count as usize
    };
    requested
        .clamp(1, MAX_ED2K_CONCURRENCY)
        .min(remaining.max(1))
}

// ---------------------------------------------------------------------------
// 块状态码（ed2k_blocks.state）
// ---------------------------------------------------------------------------

const BLOCK_MISSING: i64 = 0;
const BLOCK_VERIFIED: i64 = 3;

// ---------------------------------------------------------------------------
// 调度/终态阈值（工程默认，见计划 §5 待澄清）
// ---------------------------------------------------------------------------

/// 单块内容校验失败（块 MD4 不匹配）最大重试次数，超过判永久失败。
const BLOCK_MAX_RETRIES: u32 = 5;
/// find_sources 连续返回空的最大次数，超过转用户可见 error 终态。
const MAX_SOURCE_RETRIES: u32 = 3;
/// 终验发现坏块后回外层重下的最大轮数。
const FINALIZE_MAX_RETRIES: u32 = 2;
/// 无源时的重试间隔基值。
const SOURCE_RETRY_DELAY: Duration = Duration::from_secs(60);
/// 无源重试的抖动上界（避免多任务同时触发登录突发）。
const SOURCE_RETRY_JITTER: Duration = Duration::from_secs(5);
/// Kad 单次找源的整体超时（bootstrap + 迭代 FindNode + SearchSources）。
/// 实测真实网络全程 ~18s（bootstrap 3s + FindNode 收敛 + SearchSources），
/// 20s 会截断 SearchSources 阶段；各阶段空闲即提前退出，上限放宽无额外代价。
const KAD_FIND_TIMEOUT: Duration = Duration::from_secs(45);
/// 对同一源两次申请上传槽（`OP_STARTUPLOADREQ`）的最小间隔。eMule 把 10 分钟内
/// 的重复申请记为坏请求，累计 4 次封 IP 2 小时；留 1 分钟余量。
const REASK_INTERVAL: Duration = Duration::from_secs(11 * 60);
/// 旁路进度上报周期。
const PROGRESS_TICK: Duration = Duration::from_millis(200);

/// 块完成标记在数据同步并提交数据库之后发布给内存快照。
struct BlockSnapshot {
    verified: Vec<bool>,
    verified_bytes: i64,
}

impl BlockSnapshot {
    fn from_rows(total: u64, part_size: u64, rows: &[(u64, i64, i64, i64)]) -> Self {
        let mut snapshot = Self {
            verified: vec![false; hash::part_count(total, part_size) as usize],
            verified_bytes: 0,
        };
        for &(index, state, _, _) in rows {
            if state == BLOCK_VERIFIED {
                snapshot.set_verified(index, true, total, part_size);
            }
        }
        snapshot
    }

    fn set_verified(&mut self, index: u64, verified: bool, total: u64, part_size: u64) {
        if let Some(old) = self.verified.get_mut(index as usize)
            && *old != verified
        {
            let (start, end) = hash::part_span(index, total, part_size);
            let bytes = (end - start) as i64;
            self.verified_bytes += if verified { bytes } else { -bytes };
            *old = verified;
        }
    }

    fn pending(&self) -> VecDeque<u64> {
        self.verified
            .iter()
            .enumerate()
            .filter_map(|(index, verified)| (!*verified).then_some(index as u64))
            .collect()
    }

    fn verified_count(&self) -> u32 {
        let count = self.verified.iter().filter(|verified| **verified).count();
        u32::try_from(count).unwrap_or(u32::MAX)
    }
}

fn check_download_space(available: Option<u64>, required: u64) -> Result<(), DownloadError> {
    if required != 0
        && let Some(available) = available
        && available < required.saturating_add(crate::disk_space::PRECHECK_MARGIN)
    {
        return Err(DownloadError::Ed2k(format!(
            "insufficient disk space for ED2K download: need {required}B + {}B safety margin, have {available}B",
            crate::disk_space::PRECHECK_MARGIN
        )));
    }
    Ok(())
}

fn remaining_disk_bytes(total: u64, verified: u64, allocated: Option<u64>) -> u64 {
    total.saturating_sub(verified.max(allocated.unwrap_or(0)))
}

/// 读取 eD2K 客户端配置：监听端口、UPnP / Kad 开关，以及手填列表与订阅缓存合并去重后的
/// 服务器（手填在前）。
///
/// # Errors
///
/// 读库失败。
pub async fn load_client_config(db: &crate::db::Db) -> Result<ClientConfig, crate::db::DbError> {
    let flag = |value: Option<String>| value.is_none_or(|value| value == "true");
    let mut servers =
        parse_server_list(&db.get_config("ed2k_server_list").await?.unwrap_or_default());
    let manual_servers = servers.len();
    let mut seen: HashSet<String> = servers.iter().cloned().collect();
    for server in parse_server_list(
        &db.get_config("ed2k_server_sub_cache")
            .await?
            .unwrap_or_default(),
    ) {
        if seen.insert(server.clone()) {
            servers.push(server);
        }
    }
    Ok(ClientConfig {
        listen_port: db
            .get_config("ed2k_listen_port")
            .await?
            .and_then(|value| value.parse::<u16>().ok())
            .unwrap_or(0),
        servers,
        manual_servers,
        enable_upnp: flag(db.get_config("ed2k_enable_upnp").await?),
        enable_kad: flag(db.get_config("ed2k_enable_kad").await?),
        proxy_protocol_ed2k: db
            .get_config(crate::protocol_proxy::ED2K_KEY)
            .await?
            .unwrap_or_default(),
    })
}

/// 把库里的最新配置交给共享客户端并返回它。服务器列表暂时为空（订阅缓存失效重取期间）
/// 时沿用客户端现有列表，只更新开关。
async fn refresh_client_config(
    db: &crate::db::Db,
    client: &Arc<Ed2kClient>,
) -> Result<ClientConfig, crate::db::DbError> {
    // Serialize the read *and* install, so an earlier task read cannot undo a host update.
    let _refresh = client.config_refresh.lock().await;
    let mut config = load_client_config(db).await?;
    if config.servers.is_empty() {
        let current = client.config_snapshot();
        config.servers = current.servers;
        config.manual_servers = current.manual_servers;
    }
    client.configure(config.clone());
    Ok(config)
}

/// Kad 引导节点缓存（base64 的 `nodes.dat`，由宿主刷新订阅 / 引导时写入）；未缓存或内容损坏返回空。
///
/// # Errors
///
/// 读库失败。
pub async fn load_nodes_dat(db: &crate::db::Db) -> Result<Vec<u8>, crate::db::DbError> {
    use base64::Engine as _;
    let Some(cached) = db
        .get_config("ed2k_nodes_dat_cache")
        .await?
        .filter(|value| !value.is_empty())
    else {
        return Ok(Vec::new());
    };
    match base64::engine::general_purpose::STANDARD.decode(&cached) {
        Ok(bytes) => Ok(bytes),
        Err(error) => {
            crate::log_warn!("[ed2k] invalid cached Kad bootstrap data: {}", error);
            Ok(Vec::new())
        }
    }
}

/// 缓存里的 Kad 引导节点数（宿主刷新订阅时写入 `ed2k_nodes_dat_count`）。
async fn cached_node_count(db: &crate::db::Db) -> Result<u32, crate::db::DbError> {
    Ok(db
        .get_config("ed2k_nodes_dat_count")
        .await?
        .and_then(|value| value.parse::<u32>().ok())
        .unwrap_or(0))
}

/// 本机 eD2K 网络状态：共享客户端的运行期状态（ID 类型、会话服务器、监听端口、UPnP）加上
/// 相关设置。不发起任何连接。
///
/// # Errors
///
/// 读库失败。
pub async fn network_view(db: &crate::db::Db) -> Result<NetworkView, crate::db::DbError> {
    let config = load_client_config(db).await?;
    let kad_nodes = cached_node_count(db).await?;
    Ok(NetworkView::compose(
        shared_client().network(),
        &config,
        kad_nodes,
    ))
}

/// HighID / LowID 检测（见 [`Ed2kClient::check_id`]）。会连接网络，耗时可达数十秒：持有引擎的
/// actor 必须在 actor 之外等待它。检测失败（地址非法、全部登录失败）时结果的 `error` 非空、
/// ID 类型为 [`status::IdKind::None`]——即使此刻另有任务会话，也不拿它冒充这次检测的结果。
///
/// # Errors
///
/// 读写库失败。
pub async fn check_id(
    db: crate::db::Db,
    target: client::IdCheckTarget,
) -> Result<NetworkView, DownloadError> {
    crate::ed2k::identity::ensure_user_hash(&db).await?;
    let client = shared_client();
    let config = refresh_client_config(&db, &client).await?;
    let kad_nodes = cached_node_count(&db).await?;
    let (network, error) = match client.check_id(target).await {
        Ok(network) => (network, String::new()),
        Err(error) => (
            status::ClientNetwork {
                id: status::IdKind::None,
                client_id: 0,
                server: String::new(),
                ..client.network()
            },
            error.to_string(),
        ),
    };
    let mut view = NetworkView::compose(network, &config, kad_nodes);
    view.error = error;
    Ok(view)
}

/// 宿主改了 eD2K 设置后调用：把最新配置交给共享客户端。UPnP 开关立即生效；服务器列表、
/// Kad 开关与引导节点缓存由各任务在下一轮找源前重读。
///
/// # Errors
///
/// 读库失败。
pub async fn apply_live_settings(db: &crate::db::Db) -> Result<(), crate::db::DbError> {
    refresh_client_config(db, &shared_client()).await?;
    Ok(())
}

/// eD2K 任务实况：源、查询过的服务器、Kad 节点、块进度与本机网络状态。任务未在运行时
/// 列表为空，块进度取自库里的块状态，网络状态仍给出。
///
/// # Errors
///
/// `task` 不是 eD2K 任务 → [`status::StatusError::InvalidArgument`]；读库失败 →
/// [`status::StatusError::Operation`]。
pub async fn task_status(
    db: &crate::db::Db,
    task: &crate::model::TaskInfo,
) -> Result<status::Ed2kStatusView, status::StatusError> {
    use status::StatusError;
    let db_error = |error: crate::db::DbError| StatusError::Operation(format!("{error:#}"));
    if !link::is_ed2k_url(&task.url) {
        return Err(StatusError::InvalidArgument("not an eD2K task".to_owned()));
    }
    let link = parse_ed2k_link(&task.url)
        .map_err(|error| StatusError::InvalidArgument(error.to_string()))?;
    let parts_total =
        u32::try_from(hash::part_count(link.total_bytes, hash::PART_SIZE)).unwrap_or(u32::MAX);
    let network = network_view(db).await.map_err(db_error)?;
    let task_view = match status::task_view(&task.task_id, &network.client.server) {
        Some(view) => view,
        None => {
            let parts_done = if task.status == 3 {
                parts_total
            } else {
                let rows = db.load_ed2k_blocks(&task.task_id).await.map_err(db_error)?;
                let verified = rows
                    .iter()
                    .filter(|(_, state, _, _)| *state == BLOCK_VERIFIED)
                    .count();
                u32::try_from(verified).unwrap_or(u32::MAX)
            };
            status::TaskView {
                parts_done,
                max_sources: u32::try_from(ed2k_concurrency(task.segments, usize::MAX))
                    .unwrap_or(u32::MAX),
                ..status::TaskView::default()
            }
        }
    };
    Ok(status::Ed2kStatusView {
        file_hash: hex::encode(link.root_hash),
        parts_total,
        segments: task.segments.max(0),
        task: task_view,
        network,
    })
}

/// 调度循环当前的源状态（只读借用），用于发布详情页快照。
struct SourceBoard<'a> {
    sources: &'a [Source],
    origins: &'a HashMap<Source, PeerOrigin>,
    busy: &'a HashSet<Source>,
    idle: &'a HashMap<Source, PeerSession>,
    backoff: &'a HashSet<Source>,
    banned: &'a HashSet<Source>,
    asked_at: &'a HashMap<Source, tokio::time::Instant>,
    live: &'a HashMap<Source, Arc<PeerLive>>,
    errors: &'a HashMap<Source, String>,
}

impl SourceBoard<'_> {
    fn slots(&self) -> Vec<PeerSlot> {
        let now = tokio::time::Instant::now();
        let unix_now = status::unix_now();
        // 被拉黑的源在下一轮找源后不再出现在 `sources` 里，仍要列出。
        let dropped_banned = self
            .banned
            .iter()
            .filter(|source| !self.sources.contains(source));
        self.sources
            .iter()
            .chain(dropped_banned)
            .map(|source| {
                let coarse = if self.banned.contains(source) {
                    PeerCoarse::Banned
                } else if self.busy.contains(source) {
                    PeerCoarse::Busy
                } else if self.idle.contains_key(source) {
                    PeerCoarse::Connected
                } else if self.backoff.contains(source) {
                    PeerCoarse::Failed
                } else {
                    match self.asked_at.get(source) {
                        Some(at) if now.duration_since(*at) < REASK_INTERVAL => {
                            let left = REASK_INTERVAL - now.duration_since(*at);
                            PeerCoarse::Cooldown(
                                unix_now.saturating_add(i64::try_from(left.as_secs()).unwrap_or(0)),
                            )
                        }
                        _ => PeerCoarse::Known,
                    }
                };
                PeerSlot {
                    source: *source,
                    origin: self.origins.get(source).copied().unwrap_or_default(),
                    coarse,
                    live: self.live.get(source).cloned(),
                    message: match coarse {
                        PeerCoarse::Failed | PeerCoarse::Banned => {
                            self.errors.get(source).cloned().unwrap_or_default()
                        }
                        _ => String::new(),
                    },
                }
            })
            .collect()
    }
}

/// ED2K 下载编排入口（签名同 `run_ftp_download`：接受 [`DownloadParams`] 单参）。
///
/// 流程：解析链接 → 磁盘余量预检 → 恢复/初始化块快照 → 起旁路进度任务 →
/// 外层调度状态机（找源 / 并发拉块 / 逐块 MD4 / 完整性拉黑）→ 终验读盘
/// 重算锚定 root → `sync_all`+`rename`。旁路进度任务在任一退出路径 `abort()`。
pub async fn run_ed2k_download(params: DownloadParams) {
    let task_id_log = params.task_id.clone();
    let result = async {
        let (total, final_name, _landed) = run_ed2k_download_inner(&params).await?;
        let total = params.db.complete_transfer(&params.task_id, total).await?;
        Ok::<_, DownloadError>((total, final_name))
    }
    .await;
    match result {
        Ok((total, final_name)) => {
            log_info!(
                "[ed2k-download] task {} completed, total={}",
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
                    file_name: final_name,
                    segment_details: None,
                    ..Default::default()
                })
                .await
                .is_err()
            {
                tracing::debug!("ED2K completion receiver closed during shutdown");
            }
        }
        Err(DownloadError::Cancelled) => {
            log_info!("[ed2k-download] task {} cancelled", task_id_log);
        }
        Err(e) => {
            let msg = e.to_string();
            crate::logger::report_error("ed2k-download", "run task", &e);
            if let Err(db_error) = params.db.update_task_status(&params.task_id, 4, &msg).await {
                crate::logger::report_error(
                    "ed2k-download",
                    "persist terminal error status",
                    &db_error,
                );
            }
            let (dl, total) = match params.db.load_task_by_id(&params.task_id).await {
                Ok(Some(t)) => (t.downloaded_bytes, t.total_bytes),
                _ => (0, 0),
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
                tracing::debug!("ED2K error receiver closed during shutdown");
            }
        }
    }
}

async fn temp_paths(
    db: &crate::db::Db,
    task: &str,
    directory: &str,
    name: &str,
    link_name: &str,
    resume: bool,
) -> Result<(PathBuf, Option<PathBuf>), DownloadError> {
    let stage = |leaf: &str| {
        db.stage_path(
            task,
            Path::new(directory).join(format!("{leaf}{}", crate::downloader::TEMP_EXT)),
        )
    };
    let temp = stage(name)?;
    let legacy = if resume && name != link_name {
        let old = resolve_file_name("", link_name);
        // Private workspaces are already task-scoped. Only shared directories
        // need to exclude a sibling's reservation before legacy migration.
        let reserved = db.staging().is_none()
            && db
                .list_active_sibling_file_names(directory, task)
                .await?
                .iter()
                .any(|sibling| sibling.eq_ignore_ascii_case(&old));
        (!reserved && old != name)
            .then(|| stage(&old))
            .transpose()?
    } else {
        None
    };
    Ok((temp, legacy))
}

/// 内层实现：返回下载总字节数或错误。
async fn run_ed2k_download_inner(
    params: &DownloadParams,
) -> Result<(i64, String, Arc<Path>), DownloadError> {
    if params.cancel_token.is_cancelled() {
        return Err(DownloadError::Cancelled);
    }
    let link = parse_ed2k_link(&params.url)?;
    let total_bytes = link.total_bytes;
    let part_size = hash::PART_SIZE;
    let large_file = total_bytes > hash::OLD_MAX_FILE_SIZE;
    let task_id = params.task_id.clone();

    params.db.update_task_status(&task_id, 5, "").await?;

    // manager 传入的名字已做 dedup / 用户自定义 / 预订临时路径，必须沿用，
    // 否则同名文件会被覆盖且 DB 名与落盘名不一致。
    let file_name = resolve_file_name(&params.file_name, &link.file_name);
    let (temp_path, legacy) = temp_paths(
        &params.db,
        &task_id,
        &params.save_dir,
        &file_name,
        &link.file_name,
        params.is_resume,
    )
    .await?;
    output::ensure_parent(&temp_path).await?;
    let parent = temp_path
        .parent()
        .ok_or_else(|| std::io::Error::from(std::io::ErrorKind::InvalidInput))?;
    let available = crate::disk_space::available_space_checked(parent.to_owned()).await;
    let layout = storage::Layout {
        root: link.root_hash,
        total: total_bytes,
        part_size,
    };
    let storage::Prepared {
        mut storage,
        snapshot,
        hashes,
    } = storage::prepare_temp_and_blocks(
        &params.db,
        &task_id,
        &temp_path,
        layout,
        available,
        legacy,
        &params.cancel_token,
    )
    .await?;

    if total_bytes == 0 {
        let verified = storage
            .verify_for_publication(&params.db, &task_id, &params.cancel_token)
            .await?;
        let (final_name, landed) =
            publish_output(params, &temp_path, &file_name, 0, &storage, verified).await?;
        return Ok((0, final_name, landed));
    }

    let meter = params.db.received_meter();
    let initial = ProgressUpdate {
        task_id: task_id.clone(),
        downloaded_bytes: snapshot.verified_bytes,
        download_baseline: Some(snapshot.verified_bytes),
        transfer_bytes: meter.map(|input| input.total()),
        receipt: meter.map(|input| input.sample()),
        total_bytes: total_bytes as i64,
        status: 1,
        file_name: file_name.clone(),
        ..Default::default()
    };
    tokio::select! {
        biased;
        () = params.cancel_token.cancelled() => return Err(DownloadError::Cancelled),
        result = params.progress_tx.send(initial) => {
            if result.is_err() {
                tracing::debug!("ED2K progress receiver closed during shutdown");
                return Err(DownloadError::Cancelled);
            }
        }
    }

    let blocks = Arc::new(StdMutex::new(snapshot));
    let hashset_cache = Arc::new(OnceCell::new_with(hashes));
    crate::ed2k::identity::ensure_user_hash(&params.db).await?;
    let client = shared_client();
    refresh_client_config(&params.db, &client).await?;
    let _active_task = client.begin_task();
    let progress: Arc<StdMutex<HashMap<u64, i64>>> = Arc::new(StdMutex::new(HashMap::new()));
    let tracker = TransferTracker::new();
    let connected = TransferTracker::new();
    let concurrency_limit = Arc::new(AtomicU32::new(0));
    let mut progress_guard = AbortOnDrop(spawn_progress_reporter(ProgressReporterContext {
        input: meter.cloned(),
        blocks: Arc::clone(&blocks),
        progress_tx: params.progress_tx.clone(),
        task_id: task_id.clone(),
        total_bytes,
        part_size,
        progress: Arc::clone(&progress),
        tracker: tracker.clone(),
        connected: connected.clone(),
        concurrency_limit: Arc::clone(&concurrency_limit),
    }));

    // 详情页实况：任务退出（任何路径）时随 `registration` drop 撤销。
    let registration = status::register(&task_id, params.segment_count, Arc::clone(&progress));
    let live = Arc::clone(registration.live());
    let parts_total = hash::part_count(total_bytes, part_size);
    if let Ok(snapshot) = blocks.lock() {
        live.set_parts_done(snapshot.verified_count());
    }
    let mut sources: Vec<Source> = Vec::new();
    let mut source_route = client.route();
    let mut source_retries: u32 = 0;
    let mut backoff: HashSet<Source> = HashSet::new();
    let mut lacks: HashSet<(Source, u64)> = HashSet::new();
    let mut integrity_bl: HashSet<Source> = HashSet::new();
    let mut strikes: HashMap<u64, u32> = HashMap::new();
    let mut finalize_retries: u32 = 0;
    let mut round_robin: usize = 0;
    // 各源空闲中的已握手连接：一个块下完后放回，下一个块直接复用，不重新申请槽位。
    let mut idle: HashMap<Source, PeerSession> = HashMap::new();
    // 各源最近一次申请上传槽的时刻（见 [`REASK_INTERVAL`]）。
    let mut asked_at: HashMap<Source, tokio::time::Instant> = HashMap::new();
    // 详情页用：各源的发现途径、连接实况与最近一次失败原因（不参与调度判定）。
    let mut origins: HashMap<Source, PeerOrigin> = HashMap::new();
    let mut peer_live: HashMap<Source, Arc<PeerLive>> = HashMap::new();
    let mut last_error: HashMap<Source, String> = HashMap::new();

    let outcome: Result<crate::file_hash::VerifiedFile, DownloadError> = async {
    'outer: loop {
        if params.cancel_token.is_cancelled() {
            break Err(DownloadError::Cancelled);
        }
        let mut pending = match blocks.lock() {
            Ok(snapshot) => snapshot.pending(),
            Err(_) => break 'outer Err(DownloadError::Ed2k("block snapshot lock poisoned".into())),
        };
        if pending.is_empty() {
            live.set_phase(TaskPhase::Verifying, 0);
            let _local_work = crate::transfer_activity::LocalWorkGuard::new(params.sink.clone());
            let started = tokio::time::Instant::now();
            let verification = storage.verify_for_publication(&params.db, &task_id, &params.cancel_token).await;
            tracing::info!(
                %task_id,
                total_bytes,
                parts = hash::part_count(total_bytes, part_size),
                outcome = match &verification {
                    Ok(_) => "verified",
                    Err(DownloadError::Ed2kIntegrity(_)) => "integrity_failure",
                    Err(_) => "verification_error",
                },
                elapsed_ms = started.elapsed().as_millis() as u64,
                "eD2K disk verification finished"
            );
            match verification {
                Ok(verified) => break 'outer Ok(verified),
                Err(DownloadError::Ed2kIntegrity(_)) if finalize_retries < FINALIZE_MAX_RETRIES => {
                    let rows = params.db.load_ed2k_blocks(&task_id).await?;
                    *blocks.lock().map_err(|_| {
                        DownloadError::Ed2k("block snapshot lock poisoned".into())
                    })? = BlockSnapshot::from_rows(total_bytes, part_size, &rows);
                    if let Ok(snapshot) = blocks.lock() {
                        live.set_parts_done(snapshot.verified_count());
                    }
                    finalize_retries += 1;
                    if let Err(journal_error) = crate::task_activity::record(&params.db, params.sink.as_ref(), &task_id, "retry", format!("ED2K 完整性校验失败，重下坏块（第 {finalize_retries}/{FINALIZE_MAX_RETRIES} 轮）"), None).await {
                        crate::log_error!("[task-activity] failed to persist retry: {}", journal_error);
                    }
                    log_info!(
                        "[ed2k-download] task {} finalize found bad block, re-downloading (round {})",
                        task_id,
                        finalize_retries
                    );
                    continue 'outer;
                }
                Err(e) => break 'outer Err(e),
            }
        }
        let mut join: JoinSet<BlockJoinResult> = JoinSet::new();
        let mut ready = Vec::with_capacity(MAX_ED2K_CONCURRENCY);
        // 正在连接 / 传输中的源：每个源同时只占一条连接。eMule 按 user hash + IP
        // 认客户端，同一客户端的第二条连接会顶掉前一条，并发多连只会全部被断开。
        let mut busy: HashSet<Source> = HashSet::new();

        let inner: Result<(), DownloadError> = 'download: loop {
            if params.cancel_token.is_cancelled() {
                break Err(DownloadError::Cancelled);
            }
            if source_route.is_cancelled() {
                // Already handed-off connections may finish; never redial an old candidate.
                sources.retain(|source| idle.contains_key(source));
            }
            // 线程数设置可在运行中改动：每个调度点重算上限。调小时不打断在途连接，
            // 只是不再补新的；调大时下面的派发循环立即补足。
            let concurrency = ed2k_concurrency(live.segment_count(), pending.len() + join.len());
            let source_limit = u32::try_from(concurrency).unwrap_or(u32::MAX);
            concurrency_limit.store(source_limit, Ordering::Relaxed);
            live.set_max_sources(source_limit);
            // 不可选的源 = 在途 ∪（无空闲连接且仍在重询冷却期内）。
            let now = tokio::time::Instant::now();
            let mut unavailable = busy.clone();
            unavailable.extend(
                asked_at
                    .iter()
                    .filter(|(src, at)| {
                        !idle.contains_key(*src) && now.duration_since(**at) < REASK_INTERVAL
                    })
                    .map(|(src, _)| *src),
            );
            while join.len() < concurrency && !pending.is_empty() {
                // 在队列头部窗口内找第一个存在可用源的块：队首块可能只有被
                // 声明缺该块的源，不应阻塞后面的块。
                let picked =
                    pending
                        .iter()
                        .take(PICK_WINDOW)
                        .enumerate()
                        .find_map(|(pos, &block)| {
                            pick_source(
                                &sources,
                                &backoff,
                                &integrity_bl,
                                &unavailable,
                                &lacks,
                                block,
                                &mut round_robin,
                            )
                            .map(|src| (pos, src))
                        });
                let Some((pos, src)) = picked else { break };
                let Some(bi) = pending.remove(pos) else { break };
                busy.insert(src);
                unavailable.insert(src);
                let session = idle.remove(&src);
                let file_hash = link.root_hash;
                let cancel = params.cancel_token.clone();
                let lim = params.speed_limiter.clone();
                let hc = Arc::clone(&hashset_cache);
                let pg = Arc::clone(&progress);
                let client = Arc::clone(&client);
                let route = source_route.clone();
                let tracker = tracker.clone();
                let connected = connected.clone();
                let peer = Arc::clone(peer_live.entry(src).or_default());
                peer.begin(bi, session.is_some());
                let input = meter.cloned();
                join.spawn(async move {
                    // 连接/握手/排队可能阻塞数十秒且不看 cancel，整体与 cancel 竞速，
                    // 使暂停/删除立即生效（drop 会关闭 socket）。
                    let work = async {
                        let (mut session, asked) = match session {
                            Some(session) => (session, false),
                            None => {
                                // HighID 直连 / LowID 经服务器 callback 中转。
                                let stream = match client.connect_source(src, &route, &cancel).await {
                                    Ok(stream) => stream,
                                    Err(error) => return (None, false, Err(error)),
                                };
                                match PeerSession::open(
                                    stream,
                                    &file_hash,
                                    &cancel,
                                    Arc::clone(&peer),
                                )
                                .await
                                {
                                    Ok(session) => {
                                        peer.set_parts(session.held_parts(parts_total));
                                        (session, true)
                                    }
                                    Err(error) => return (None, error.asked, Err(error.source)),
                                }
                            }
                        };
                        let _connection = connected.start(bi as i32);
                        let result = session
                            .download_block(
                                &file_hash,
                                bi,
                                total_bytes,
                                part_size,
                                large_file,
                                &cancel,
                                &lim,
                                &hc,
                                &pg,
                                &tracker,
                            )
                            .await;
                        // PeerSession exposes verified payload, not compressed wire
                        // bytes or rejected fragments. Count before queueing a write.
                        if let (Some(input), Ok(bytes)) = (&input, &result) {
                            input.record(bytes.len());
                        }
                        (Some(session), asked, result)
                    };
                    let (session, asked, r) = tokio::select! {
                        biased;
                        () = cancel.cancelled() => (None, false, Err(DownloadError::Cancelled)),
                        out = work => out,
                    };
                    (bi, src, session, asked, r)
                });
            }
            live.publish_peers(
                SourceBoard {
                    sources: &sources,
                    origins: &origins,
                    busy: &busy,
                    idle: &idle,
                    backoff: &backoff,
                    banned: &integrity_bl,
                    asked_at: &asked_at,
                    live: &peer_live,
                    errors: &last_error,
                }
                .slots(),
            );
            if !join.is_empty() {
                live.set_phase(TaskPhase::Downloading, 0);
            }

            if join.is_empty() {
                if pending.is_empty() {
                    break Ok(());
                }
                live.set_phase(TaskPhase::Searching, 0);
                // 重读配置并重配客户端：宿主后台刷新订阅（含缓存版本失效重取）或用户改了
                // 服务器列表 / UPnP / Kad 开关后，本轮即可用上，无需重启任务。
                let config = refresh_client_config(&params.db, &client).await?;
                let Some(route) = client.discovery_route(&config) else { continue };
                source_route = route;
                let targets: Vec<(String, ServerOrigin)> = client
                    .query_targets()
                    .into_iter()
                    .map(|addr| {
                        let manual = config
                            .servers
                            .iter()
                            .position(|server| server == &addr)
                            .is_some_and(|index| index < config.manual_servers);
                        let origin = if manual {
                            ServerOrigin::Manual
                        } else {
                            ServerOrigin::Subscription
                        };
                        (addr, origin)
                    })
                    .collect();
                live.servers_querying(&targets);
                // 服务器找源（可能空/失败），Kad 作为去中心化补充。
                // 竞速 cancel_token：删除/暂停任务时立即中止 ~96s 的服务器扫描，
                // 避免 handle wait 超时 → 文件被占 → 僵尸任务复活。
                let started = tokio::time::Instant::now();
                let server_res = tokio::select! {
                    biased;
                    () = params.cancel_token.cancelled() => break 'outer Err(DownloadError::Cancelled),
                    () = source_route.cancelled() => continue,
                    r = client.find_sources(&link.root_hash, total_bytes, large_file) => r,
                };
                tracing::info!(
                    %task_id,
                    targets = targets.len(),
                    reported = server_res.as_ref().map_or(0, |q| q.servers.len()),
                    answered = server_res.as_ref().map_or(0, |q| {
                        q.servers.iter().filter(|server| server.result.is_ok()).count()
                    }),
                    sources = server_res.as_ref().map_or(0, |q| q.sources.len()),
                    query_completed = server_res.is_ok(),
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    "eD2K server discovery finished"
                );
                let mut merged: Vec<Source> = match server_res {
                    Ok(query) => {
                        live.servers_answered(&query.servers);
                        query.sources
                    }
                    Err(_) => {
                        live.servers_answered(&[]);
                        Vec::new()
                    }
                };
                origins.clear();
                origins.extend(merged.iter().map(|source| (*source, PeerOrigin::Server)));
                let nodes_dat = if config.enable_kad {
                    load_nodes_dat(&params.db).await?
                } else {
                    Vec::new()
                };
                if !nodes_dat.is_empty() {
                    let started = tokio::time::Instant::now();
                    let kad = crate::ed2k::kad::node::find_sources_kad(
                        &link.root_hash,
                        total_bytes,
                        0,
                        config.listen_port,
                        &nodes_dat,
                        KAD_FIND_TIMEOUT,
                        &params.cancel_token,
                        Some(live.kad()),
                        &config.proxy_protocol_ed2k,
                    );
                    let kad_res = tokio::select! {
                        biased;
                        () = source_route.cancelled() => continue,
                        result = kad => result,
                    };
                    tracing::info!(
                        %task_id,
                        outcome = match &kad_res {
                            Ok(_) => "completed",
                            Err(DownloadError::Cancelled) => "cancelled",
                            Err(_) => "failed",
                        },
                        sources = kad_res.as_ref().map_or(0, Vec::len),
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        "eD2K Kad discovery finished"
                    );
                    match kad_res {
                        Ok(peers) => {
                            let mut seen: HashSet<Source> = merged.iter().copied().collect();
                            for peer in peers {
                                let src = Source::HighId(peer);
                                if seen.insert(src) {
                                    merged.push(src);
                                    origins.insert(src, PeerOrigin::Kad);
                                }
                            }
                        }
                        Err(DownloadError::Cancelled) => {
                            break 'outer Err(DownloadError::Cancelled);
                        }
                        Err(_) => {} // Discovery failure is summarized above.
                    }
                } else {
                    tracing::debug!(
                        %task_id,
                        enabled = config.enable_kad,
                        "eD2K Kad discovery skipped"
                    );
                }
                // 已被 integrity 拉黑的源不算可用源：否则每轮找源都会拿回同一批
                // 坏源、重置重试计数并立刻再找，任务永不收敛也无任何错误提示。
                let before = merged.len();
                merged.retain(|s| !integrity_bl.contains(s));
                let had_blacklisted = merged.len() < before;
                tracing::info!(
                    %task_id,
                    usable_sources = merged.len(),
                    integrity_banned = before - merged.len(),
                    idle_connections = idle.len(),
                    pending_parts = pending.len(),
                    elapsed_ms = now.elapsed().as_millis() as u64,
                    "eD2K source discovery round finished"
                );
                if !merged.is_empty() {
                    sources = merged;
                    backoff.clear();
                    lacks.clear();
                    source_retries = 0;
                    last_error.retain(|source, _| integrity_bl.contains(source));
                    live.publish_peers(
                        SourceBoard {
                            sources: &sources,
                            origins: &origins,
                            busy: &busy,
                            idle: &idle,
                            backoff: &backoff,
                            banned: &integrity_bl,
                            asked_at: &asked_at,
                            live: &peer_live,
                            errors: &last_error,
                        }
                        .slots(),
                    );
                    // 所有源都在重询冷却期内：等到最早一个到期再继续，不反复
                    // 登录服务器 / 查 Kad 空转。
                    let now = tokio::time::Instant::now();
                    let wake = sources
                        .iter()
                        .map(|src| match asked_at.get(src) {
                            Some(at) if !idle.contains_key(src) => *at + REASK_INTERVAL,
                            _ => now,
                        })
                        .min();
                    if let Some(wake) = wake
                        && wake > now
                    {
                        log_info!(
                            "[ed2k] task {} all {} sources asked recently; next slot request in {}s",
                            task_id,
                            sources.len(),
                            (wake - now).as_secs()
                        );
                        live.set_phase(
                            TaskPhase::Waiting,
                            status::unix_now()
                                .saturating_add(i64::try_from((wake - now).as_secs()).unwrap_or(0)),
                        );
                        tokio::select! {
                            biased;
                            () = params.cancel_token.cancelled() => {
                                break 'outer Err(DownloadError::Cancelled)
                            }
                            () = source_route.cancelled() => continue,
                            () = tokio::time::sleep_until(wake) => {}
                        }
                    }
                } else {
                    source_retries += 1;
                    if source_retries < MAX_SOURCE_RETRIES
                        && let Err(journal_error) = crate::task_activity::record(
                            &params.db,
                            params.sink.as_ref(),
                            &task_id,
                            "retry",
                            format!(
                                "ED2K 找源为空，准备第 {}/{MAX_SOURCE_RETRIES} 次找源",
                                source_retries + 1
                            ),
                            None,
                        )
                        .await
                    {
                        crate::log_error!(
                            "[task-activity] failed to persist retry: {}",
                            journal_error
                        );
                    }
                    if source_retries >= MAX_SOURCE_RETRIES {
                        break Err(if had_blacklisted {
                            DownloadError::Ed2kIntegrity(
                                "all available sources served corrupt data".into(),
                            )
                        } else {
                            DownloadError::Ed2k("no sources found for this ed2k file".into())
                        });
                    }
                    if let Err(error) = params.db.update_task_status(&task_id, 5, "").await {
                        break 'outer Err(error.into());
                    }
                    let jitter_ms = (u64::from(source_retries) * 137)
                        % (SOURCE_RETRY_JITTER.as_millis() as u64).max(1);
                    let retry_delay = SOURCE_RETRY_DELAY + Duration::from_millis(jitter_ms);
                    live.set_phase(
                        TaskPhase::Waiting,
                        status::unix_now()
                            .saturating_add(i64::try_from(retry_delay.as_secs()).unwrap_or(0)),
                    );
                    // 竞速 cancel：重试等待期间被删除/暂停应立即响应，不空等 60s。
                    tokio::select! {
                        biased;
                        () = params.cancel_token.cancelled() => {
                            break 'outer Err(DownloadError::Cancelled)
                        }
                        () = source_route.cancelled() => continue,
                        () = tokio::time::sleep(retry_delay) => {}
                    }
                }
                continue;
            }

            // 取消后统一在循环尾部收回全部块作业。
            let joined_next = tokio::select! {
                biased;
                () = params.cancel_token.cancelled() => break Err(DownloadError::Cancelled),
                j = join.join_next() => j,
            };
            let Some(joined) = joined_next else { continue };
            // 不额外等待时间窗：合并此刻已完成的块，立即同步数据并提交。
            let mut writes = Vec::new();
            for result in std::iter::once(joined).chain(std::iter::from_fn(|| join.try_join_next())) {
                let (index, source, session, asked, result) = match result {
                    Ok(value) => value,
                    Err(error) => break 'download Err(DownloadError::Ed2k(format!("block task failed: {error}"))),
                };
                let checked = match result {
                    Ok(bytes) => {
                        writes.push((index, bytes));
                        Ok(true)
                    }
                    Err(DownloadError::Ed2kIntegrity(message)) if message == peer::BAD_BLOCK => Ok(false),
                    Err(error) => Err(error),
                };
                ready.push((index, source, session, asked, checked));
            }
            if !writes.is_empty() {
                let hashset = hashset_cache.get().map(Vec::as_slice);
                let updates = match storage.persist_verified_blocks(
                    &params.db, &task_id, writes, hashset, &params.cancel_token,
                ).await {
                    Ok(updates) => updates,
                    Err(error) => break Err(error),
                };
                match blocks.lock() {
                    Ok(mut snapshot) => {
                        for &(index, _, _, _) in &updates {
                            snapshot.set_verified(index, true, total_bytes, part_size);
                        }
                        live.set_parts_done(snapshot.verified_count());
                    }
                    Err(_) => {
                        break Err(DownloadError::Ed2k("block snapshot lock poisoned".into()));
                    }
                }
            }
            for (bi, src, session, asked, res) in ready.drain(..) {
                busy.remove(&src);
                if asked {
                    asked_at.insert(src, tokio::time::Instant::now());
                }
                if let Some(peer) = peer_live.get(&src) {
                    let verified = if matches!(res, Ok(true)) {
                        let (start, end) = hash::part_span(bi, total_bytes, part_size);
                        end - start
                    } else {
                        0
                    };
                    peer.finish(verified);
                }
                // 块校验通过或对端只是缺这一块：连接仍持有上传槽，留给下一个块。
                let reusable = match &res {
                    Ok(verified) => *verified,
                    Err(DownloadError::Ed2k(message)) => message == peer::PEER_LACKS_BLOCK,
                    Err(_) => false,
                };
                if reusable && let Some(session) = session {
                    idle.insert(src, session);
                }
                // 未校验的部分字节不作为恢复状态。
                if let Ok(mut map) = progress.lock() {
                    map.remove(&bi);
                }
                match res {
                    Ok(ok) => {
                        if !ok {
                            // 块 MD4 不匹配 = 投毒/损坏 → 拉黑该源，块重下。
                            if let Err(error) = storage
                                .invalidate(&params.db, &task_id, &[(bi, BLOCK_MISSING, 0, true)])
                                .await
                            {
                                break 'download Err(error);
                            }
                            pending.push_back(bi);
                            if strikes.get(&bi).copied().unwrap_or(0) + 1 < BLOCK_MAX_RETRIES
                                && let Err(journal_error) = crate::task_activity::record(
                                    &params.db,
                                    params.sink.as_ref(),
                                    &task_id,
                                    "retry",
                                    format!("ED2K 块 {bi} 校验失败，将更换源重试"),
                                    None,
                                )
                                .await
                            {
                                crate::log_error!(
                                    "[task-activity] failed to persist retry: {}",
                                    journal_error
                                );
                            }
                            *strikes.entry(bi).or_insert(0) += 1;
                            integrity_bl.insert(src);
                            last_error.insert(src, format!("block {bi} failed MD4 verification"));
                            if strikes.get(&bi).copied().unwrap_or(0) >= BLOCK_MAX_RETRIES {
                                break 'download Err(DownloadError::Ed2kIntegrity(format!(
                                    "block {bi} irrecoverable after {BLOCK_MAX_RETRIES} tries"
                                )));
                            }
                        }
                    }
                    Err(source) => {
                        if matches!(source, DownloadError::Cancelled) {
                            break 'download Err(DownloadError::Cancelled);
                        }
                        // 未校验的部分数据不作为恢复状态，不重复写入 missing。
                        pending.push_back(bi);
                        // 对端位图声明缺该块：只对（源, 块）退避，不牵连其它块，
                        // 也不刷重试日志。
                        if matches!(&source, DownloadError::Ed2k(m) if m == peer::PEER_LACKS_BLOCK)
                        {
                            lacks.insert((src, bi));
                            continue;
                        }
                        if let Err(journal_error) = crate::task_activity::record(
                            &params.db,
                            params.sink.as_ref(),
                            &task_id,
                            "retry",
                            format!("ED2K 块 {bi} 从 {src:?} 读取失败，将重试：{source}"),
                            None,
                        )
                        .await
                        {
                            crate::log_error!(
                                "[task-activity] failed to persist retry: {}",
                                journal_error
                            );
                        }
                        // 完整性违规 → 拉黑该源；纯网络失败 → 退避。
                        last_error.insert(src, source.to_string());
                        if matches!(source, DownloadError::Ed2kIntegrity(_)) {
                            tracing::debug!(%task_id, part = bi, "eD2K integrity violation; source banned");
                            integrity_bl.insert(src);
                        } else {
                            tracing::debug!(%task_id, part = bi, "eD2K part transfer failed; source in backoff");
                            backoff.insert(src);
                        }
                    }
                }
            }
        };

        join.abort_all();
        let mut panic = None;
        while let Some(result) = join.join_next().await {
            if let Err(error) = result && !error.is_cancelled() {
                panic.get_or_insert(error);
            }
        }
        if let Some(error) = panic {
            return Err(DownloadError::Ed2k(format!("block task panicked: {error}")));
        }
        inner?;
    }
    }.await;

    progress_guard.0.abort();
    if let Err(error) = (&mut progress_guard.0).await
        && !error.is_cancelled()
    {
        return Err(DownloadError::Ed2k(format!(
            "progress task panicked: {error}"
        )));
    }
    let verified = outcome?;
    let total = total_bytes as i64;
    let (final_name, landed) =
        publish_output(params, &temp_path, &file_name, total, &storage, verified).await?;
    Ok((total, final_name, landed))
}

/// Register a collision-selected name before releasing the publication guard.
async fn publish_output(
    params: &DownloadParams,
    temp: &Path,
    planned: &str,
    total_bytes: i64,
    storage: &storage::Storage,
    verified: crate::file_hash::VerifiedFile,
) -> Result<(String, Arc<Path>), DownloadError> {
    let save_dir = Path::new(&params.save_dir);
    let publication = ReusePublication::lock(&params.db).await;
    storage.check_owner(&params.db, &params.task_id).await?;
    if params.cancel_token.is_cancelled() {
        return Err(DownloadError::Cancelled);
    }
    if u64::try_from(total_bytes).ok() != Some(verified.len()) {
        return Err(DownloadError::Ed2k("verified eD2K length changed".into()));
    }
    // eD2K has no finalize plugin or category stage. Its binding is already
    // the complete delivery; never roll it back on a lost acknowledgement.
    let (final_name, _) = crate::downloader::install_output(
        params,
        &publication,
        temp,
        (&params.file_name, planned),
        verified,
        None,
        (true, None),
    )
    .await?;
    let landed = save_dir.join(&final_name);
    Ok((final_name, publication.protect_intermediate(landed)))
}

/// 进度旁路任务的 RAII 守卫：任何退出路径都终止内存快照上报。
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// 单次选源时在待下载队列头部检视的块数上限。
const PICK_WINDOW: usize = 64;

/// 轮转为块 `block` 选取一个不在 `backoff ∪ integrity_bl ∪ busy` 且未声明缺该块的源；
/// 无可用源返回 `None`。
fn pick_source(
    sources: &[Source],
    backoff: &HashSet<Source>,
    integrity_bl: &HashSet<Source>,
    busy: &HashSet<Source>,
    lacks: &HashSet<(Source, u64)>,
    block: u64,
    round_robin: &mut usize,
) -> Option<Source> {
    if sources.is_empty() {
        return None;
    }
    for _ in 0..sources.len() {
        let idx = *round_robin % sources.len();
        *round_robin = round_robin.wrapping_add(1);
        let src = sources[idx];
        if !backoff.contains(&src)
            && !integrity_bl.contains(&src)
            && !busy.contains(&src)
            && !lacks.contains(&(src, block))
        {
            return Some(src);
        }
    }
    None
}

/// 旁路进度任务：只读内存快照，保留完整分段 wire 以兼容现有客户端。
/// 锁释放后再发送，Future 保持 Send。
/// 已校验块优先于残留的实时字节，避免完成交接时重复计数。
fn snapshot_progress(
    blocks: &BlockSnapshot,
    live: &HashMap<u64, i64>,
    total_bytes: u64,
    part_size: u64,
    tracker: &TransferTracker,
) -> (i64, Vec<SegmentProgressInfo>) {
    let mut downloaded = blocks.verified_bytes;
    let mut details = Vec::with_capacity(blocks.verified.len());
    for (index, verified) in blocks.verified.iter().enumerate() {
        let (start, end) = hash::part_span(index as u64, total_bytes, part_size);
        let bytes = if *verified {
            (end - start) as i64
        } else {
            let bytes = live.get(&(index as u64)).copied().unwrap_or(0);
            downloaded += bytes;
            bytes
        };
        details.push(SegmentProgressInfo {
            index: index as i32,
            start_byte: start as i64,
            end_byte: end as i64 - 1,
            downloaded_bytes: bytes,
            active: Some(tracker.is_active(index as i32)),
        });
    }
    (downloaded, details)
}

struct ProgressReporterContext {
    input: Option<crate::download_manager::Received>,
    blocks: Arc<StdMutex<BlockSnapshot>>,
    progress_tx: tokio::sync::mpsc::Sender<ProgressUpdate>,
    task_id: String,
    total_bytes: u64,
    part_size: u64,
    progress: Arc<StdMutex<HashMap<u64, i64>>>,
    tracker: TransferTracker,
    connected: TransferTracker,
    concurrency_limit: Arc<AtomicU32>,
}

fn spawn_progress_reporter(context: ProgressReporterContext) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let ProgressReporterContext {
            input,
            blocks,
            progress_tx,
            task_id,
            total_bytes,
            part_size,
            progress,
            tracker,
            connected,
            concurrency_limit,
        } = context;
        loop {
            tokio::time::sleep(PROGRESS_TICK).await;
            let sample_sequence = crate::transfer_activity::next_sample_sequence();
            let sampled_at_ms = chrono::Utc::now().timestamp_millis();
            let (downloaded, segment_details) = {
                let Ok(snapshot) = blocks.lock() else {
                    continue;
                };
                let Ok(live) = progress.lock() else { continue };
                snapshot_progress(&snapshot, &live, total_bytes, part_size, &tracker)
            };
            let runtime = TaskRuntime {
                task_id: task_id.clone(),
                sampled_at_ms,
                sample_sequence,
                active_transfers: Some(tracker.active()),
                connected_peers: Some(connected.active()),
                parallelism_limit: match concurrency_limit.load(Ordering::Relaxed) {
                    0 => None,
                    n => Some(n),
                },
                total_bytes: total_bytes as i64,
                segments: segment_details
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
            };
            if progress_tx
                .send(ProgressUpdate {
                    task_id: task_id.clone(),
                    downloaded_bytes: downloaded,
                    total_bytes: total_bytes as i64,
                    status: 1,
                    transfer_bytes: input.as_ref().map(|meter| meter.total()),
                    receipt: input.as_ref().map(|meter| meter.sample()),
                    error_message: String::new(),
                    file_name: String::new(),
                    segment_details: Some(segment_details),
                    runtime: Some(runtime),
                    ..Default::default()
                })
                .await
                .is_err()
            {
                tracing::debug!("ED2K progress receiver closed during shutdown");
                break;
            }
        }
    })
}

/// 确定本任务使用的文件名：manager 传入的名字（已 dedup / 用户自定义 / 已预订临时路径）
/// 优先，为空才回退链接内的名字。
fn resolve_file_name(param_name: &str, link_name: &str) -> String {
    let name = if param_name.trim().is_empty() {
        link_name
    } else {
        param_name
    };
    crate::naming::sanitize_filename(name)
}

#[cfg(test)]
mod tests {
    use super::storage::finalize_and_verify;
    use super::{
        BLOCK_MISSING, BLOCK_VERIFIED, DEFAULT_ED2K_CONCURRENCY, MAX_ED2K_CONCURRENCY,
        ed2k_concurrency,
        storage::{Layout, prepare_temp_and_blocks},
    };

    #[test]
    fn auto_uses_default() {
        assert_eq!(ed2k_concurrency(0, 100), DEFAULT_ED2K_CONCURRENCY);
        assert_eq!(ed2k_concurrency(-1, 100), DEFAULT_ED2K_CONCURRENCY);
    }

    #[test]
    fn respects_user_value() {
        assert_eq!(ed2k_concurrency(2, 100), 2);
        assert_eq!(ed2k_concurrency(1, 100), 1);
    }

    #[test]
    fn clamped_to_max() {
        assert_eq!(ed2k_concurrency(999, 100), MAX_ED2K_CONCURRENCY);
        assert_eq!(ed2k_concurrency(i32::MAX, 100), MAX_ED2K_CONCURRENCY);
    }

    #[test]
    fn never_below_one() {
        assert_eq!(ed2k_concurrency(4, 0), 1);
        assert_eq!(ed2k_concurrency(0, 1), 1);
    }

    #[test]
    fn capped_by_remaining() {
        assert_eq!(ed2k_concurrency(8, 3), 3);
        assert_eq!(ed2k_concurrency(8, 2), 2);
    }

    #[test]
    fn file_name_prefers_manager_name() {
        assert_eq!(
            super::resolve_file_name("movie (1).iso", "movie.iso"),
            "movie (1).iso"
        );
        assert_eq!(super::resolve_file_name("", "movie.iso"), "movie.iso");
    }

    #[test]
    fn pick_source_skips_blacklisted_and_block_lacking_sources() {
        use std::collections::HashSet;
        let [a, b, c] = [1, 2, 3].map(|id| super::Source::LowId(super::client::LowId::fixture(id)));
        let sources = [a, b, c];
        let backoff: HashSet<_> = [a].into_iter().collect();
        let bl: HashSet<_> = [b].into_iter().collect();
        let mut rr = 0;
        let none = HashSet::new();
        let none_busy = HashSet::new();
        assert_eq!(
            super::pick_source(&sources, &backoff, &bl, &none_busy, &none, 0, &mut rr),
            Some(c)
        );
        // c 声明缺块 0：块 0 无源可用，块 1 仍可用 c。
        let lacks: HashSet<_> = [(c, 0u64)].into_iter().collect();
        assert_eq!(
            super::pick_source(&sources, &backoff, &bl, &none_busy, &lacks, 0, &mut rr),
            None
        );
        assert_eq!(
            super::pick_source(&sources, &backoff, &bl, &none_busy, &lacks, 1, &mut rr),
            Some(c)
        );
        // c 正在传输：不再为其它块选它。
        let busy = HashSet::from([c]);
        assert_eq!(
            super::pick_source(&sources, &backoff, &bl, &busy, &none, 1, &mut rr),
            None
        );
    }

    #[tokio::test]
    async fn finalize_rename_never_overwrites_existing_file() {
        use std::collections::HashSet;
        let (_root, db, dir) = crate::db::Db::isolated_output().await;
        tokio::fs::write(dir.join("movie.iso"), b"user data")
            .await
            .unwrap_or_else(|error| panic!("test fixture write failed: {error}"));
        let temp = dir.join(format!("movie.iso{}", crate::downloader::TEMP_EXT));
        tokio::fs::write(&temp, b"downloaded")
            .await
            .unwrap_or_else(|error| panic!("test fixture write failed: {error}"));

        let publication = super::ReusePublication::lock(&db).await;
        let Ok(chosen) = crate::downloader::claim_verified_output_name_locked(
            &publication,
            &temp,
            &dir,
            "movie.iso",
            &crate::file_exists::OverwritePolicy::Never,
            &HashSet::new(),
            crate::file_hash::VerifiedFile::capture(&temp).expect("verified source"),
        )
        .await
        else {
            panic!("finalize failed");
        };
        assert_ne!(chosen, "movie.iso");
        assert_eq!(
            tokio::fs::read(dir.join("movie.iso"))
                .await
                .unwrap_or_default(),
            b"user data"
        );
        assert_eq!(
            tokio::fs::read(dir.join(&chosen)).await.unwrap_or_default(),
            b"downloaded"
        );

        // overwrite 模式：原名被替换。
        let temp2 = dir.join(format!("movie.iso{}", crate::downloader::TEMP_EXT));
        tokio::fs::write(&temp2, b"second")
            .await
            .unwrap_or_else(|error| panic!("test fixture write failed: {error}"));
        let Ok(chosen2) = crate::downloader::claim_verified_output_name_locked(
            &publication,
            &temp2,
            &dir,
            "movie.iso",
            &crate::file_exists::OverwritePolicy::Any,
            &HashSet::new(),
            crate::file_hash::VerifiedFile::capture(&temp2).expect("verified source"),
        )
        .await
        else {
            panic!("overwrite finalize failed");
        };
        assert_eq!(chosen2, "movie.iso");
        assert_eq!(
            tokio::fs::read(dir.join("movie.iso"))
                .await
                .unwrap_or_default(),
            b"second"
        );
        if let Err(error) = tokio::fs::remove_dir_all(&dir).await
            && error.kind() != std::io::ErrorKind::NotFound
        {
            crate::log_warn!("[ED2K tests] fixture cleanup failed: {}", error);
        }
    }

    // -----------------------------------------------------------------------
    // ED2K mock-TCP 集成测试（peer 块下载 / server 找源 / 终验落盘）。
    //
    // 覆盖 15 条必测场景：peer 层 1-8、server 层 9-11、终验层 12-15。
    //
    use std::collections::HashMap;
    use std::net::Ipv4Addr;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::{Arc, Mutex as StdMutex};

    use tokio::sync::OnceCell;
    use tokio_util::sync::CancellationToken;

    use crate::db::Db;
    use crate::downloader::DownloadError;
    use crate::ed2k::hash;
    use crate::ed2k::link::parse_ed2k_link;
    use crate::ed2k::peer::download_block_from_peer;
    use crate::ed2k::server::{PeerAddr, find_sources};
    use crate::ed2k::testutil::{MockPeer, MockServer, PeerFault, ed2k_link, root_hash};
    use crate::speed_limiter::SpeedLimiter;

    static IT_COUNTER: AtomicU32 = AtomicU32::new(0);

    /// 分配一个唯一的临时目录（tag 便于失败定位）。
    fn it_scratch_dir(tag: &str) -> PathBuf {
        let n = IT_COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("ed2k_it_{}_{tag}_{n}", std::process::id()));
        if let Err(e) = std::fs::create_dir_all(&dir) {
            panic!("create scratch dir failed: {e}");
        }
        dir
    }

    fn new_cancel() -> CancellationToken {
        CancellationToken::new()
    }

    fn no_limit() -> SpeedLimiter {
        SpeedLimiter::new(0)
    }

    fn fresh_hashset_cache() -> Arc<OnceCell<Vec<[u8; 16]>>> {
        Arc::new(OnceCell::new())
    }

    fn empty_progress() -> Arc<StdMutex<HashMap<u64, i64>>> {
        Arc::new(StdMutex::new(HashMap::new()))
    }

    /// 开一个全新的测试 DB（独立临时目录）。
    async fn open_it_db(tag: &str) -> (Db, PathBuf) {
        let dir = it_scratch_dir(tag);
        let db = match Db::open(&dir).await {
            Ok(db) => db,
            Err(e) => panic!("open db failed: {e}"),
        };
        (db, dir)
    }

    async fn insert_it_task(db: &Db, task_id: &str, total_bytes: u64) {
        let res = db
            .insert_task(
                task_id,
                "ed2k://it",
                "it.bin",
                ".",
                1,
                total_bytes as i64,
                "",
                "",
                "",
                0,
            )
            .await;
        if let Err(e) = res {
            panic!("insert_task failed: {e}");
        }
    }

    // --- peer 层：1. happy 单块（小数据 + 超大 part_size 两种配置） ---
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn peer_happy_single_block_small_and_large_part_size() {
        let configs: [(&str, u64); 2] =
            [("default_ps", hash::PART_SIZE), ("huge_ps", 50_000_000_000)];
        for (tag, part_size) in configs {
            let data: Vec<u8> = (0..321u32).map(|i| (i % 256) as u8).collect();
            let total = data.len() as u64;
            let root = root_hash(&data, part_size);
            assert_eq!(
                hash::part_count(total, part_size),
                1,
                "config {tag} must be single-block"
            );

            let peer = match MockPeer::spawn(data.clone(), part_size, PeerFault::None).await {
                Ok(p) => p,
                Err(e) => panic!("spawn mock peer failed ({tag}): {e}"),
            };

            let result = download_block_from_peer(
                peer.peer_addr(),
                &root,
                0,
                total,
                part_size,
                false,
                &new_cancel(),
                &no_limit(),
                fresh_hashset_cache(),
                empty_progress(),
            )
            .await;

            let (returned_peer, bytes) = result.expect("valid peer response");
            assert_eq!(returned_peer, peer.peer_addr());
            assert_eq!(bytes, data, "block bytes for {tag}");
            assert_eq!(hash::hash_part(&bytes), root);
        }
    }

    // --- peer 层：>4GB 文件的 I64 请求必须走 eMule 扩展协议头，否则对端不发数据 ---
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn peer_large_file_requests_use_emule_protocol() {
        let data: Vec<u8> = (0..321u32).map(|i| (i % 256) as u8).collect();
        let total = data.len() as u64;
        let root = root_hash(&data, hash::PART_SIZE);
        let peer = match MockPeer::spawn(data.clone(), hash::PART_SIZE, PeerFault::None).await {
            Ok(p) => p,
            Err(e) => panic!("spawn mock peer failed: {e}"),
        };
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            download_block_from_peer(
                peer.peer_addr(),
                &root,
                0,
                total,
                hash::PART_SIZE,
                true,
                &new_cancel(),
                &no_limit(),
                fresh_hashset_cache(),
                empty_progress(),
            ),
        )
        .await;
        match result {
            Ok(Ok((_, bytes))) => assert_eq!(bytes, data),
            Ok(Err(e)) => panic!("large-file download failed: {e:?}"),
            Err(_) => panic!("peer never answered I64 part request"),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn peer_body_activity_starts_after_negotiation_and_stops_at_eof() {
        let data = b"actual peer body".to_vec();
        let total = data.len() as u64;
        let part_size = hash::PART_SIZE;
        let root = root_hash(&data, part_size);
        let peer = match MockPeer::spawn(data.clone(), part_size, PeerFault::DelayBody).await {
            Ok(peer) => peer,
            Err(e) => panic!("mock peer: {e}"),
        };
        let tracker = crate::transfer_activity::TransferTracker::new();
        let observe = tracker.clone();
        let task = tokio::spawn(async move {
            let stream = tokio::net::TcpStream::connect(peer.addr)
                .await
                .map_err(DownloadError::Io)?;
            let cache = fresh_hashset_cache();
            let progress = empty_progress();
            let cancel = new_cancel();
            let limiter = no_limit();
            crate::ed2k::peer::download_block_on_stream(
                stream, &root, 0, total, part_size, false, &cancel, &limiter, &cache, &progress,
                &tracker,
            )
            .await
        });
        let observed = tokio::time::timeout(std::time::Duration::from_secs(3), async {
            loop {
                if observe.is_active(0) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert!(observed.is_ok(), "peer body read never became active");
        assert_eq!(observe.active(), 1);
        let result = match task.await {
            Ok(result) => result,
            Err(e) => panic!("peer task panicked: {e}"),
        };
        assert_eq!(result.expect("peer body"), data);
        assert_eq!(observe.active(), 0);
    }

    // --- peer 层：2. happy 多块，hashset_cache 跨块复用 ---
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn peer_happy_multi_block_reuses_hashset_cache() {
        let part_size: u64 = 256;
        let data: Vec<u8> = (0..800u32).map(|i| (i % 251) as u8).collect();
        let total = data.len() as u64;
        let root = root_hash(&data, part_size);
        let part_count = hash::part_count(total, part_size);
        assert_eq!(part_count, 4, "800B / 256 part_size must yield 4 blocks");

        // peer_a：正常应答，首块下载触发 hashset 拉取并填充共享缓存。
        let peer_a = match MockPeer::spawn(data.clone(), part_size, PeerFault::None).await {
            Ok(p) => p,
            Err(e) => panic!("spawn peer_a failed: {e}"),
        };
        // peer_b：hashset 投毒。若缓存未被复用、后续块重新拉取 hashset 会在
        // 自验时失败暴露；缓存正确复用时 `ensure_hashset` 命中 cache 直接返回，
        // 永远不会向 peer_b 发送 HASHSETREQUEST。
        let peer_b = match MockPeer::spawn(data.clone(), part_size, PeerFault::PoisonHashset).await
        {
            Ok(p) => p,
            Err(e) => panic!("spawn peer_b failed: {e}"),
        };

        let cache = fresh_hashset_cache();
        let progress = empty_progress();

        for block_index in 0..part_count {
            let peer = if block_index == 0 {
                peer_a.peer_addr()
            } else {
                peer_b.peer_addr()
            };
            let result = download_block_from_peer(
                peer,
                &root,
                block_index,
                total,
                part_size,
                false,
                &new_cancel(),
                &no_limit(),
                Arc::clone(&cache),
                Arc::clone(&progress),
            )
            .await;
            let (_, bytes) = result.expect("verified block");
            let (s, e) = hash::part_span(block_index, total, part_size);
            assert_eq!(bytes, data[s as usize..e as usize]);
        }
        assert!(cache.get().is_some(), "hashset must be cached");
    }

    // --- peer 层：一条连接连续下多个块，只向对端申请一次上传槽 ---
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn peer_session_downloads_all_blocks_with_one_slot_request() {
        let part_size: u64 = 256;
        let data: Vec<u8> = (0..800u32).map(|i| (i % 251) as u8).collect();
        let total = data.len() as u64;
        let root = root_hash(&data, part_size);
        let peer = match MockPeer::spawn(data.clone(), part_size, PeerFault::None).await {
            Ok(p) => p,
            Err(e) => panic!("spawn mock peer failed: {e}"),
        };
        let stream = match tokio::net::TcpStream::connect(peer.addr).await {
            Ok(stream) => stream,
            Err(e) => panic!("connect mock peer failed: {e}"),
        };
        let cancel = new_cancel();
        let mut session =
            match super::PeerSession::open(stream, &root, &cancel, Arc::default()).await {
                Ok(session) => session,
                Err(e) => panic!("open session failed: {:?}", e.source),
            };
        let cache = fresh_hashset_cache();
        let progress = empty_progress();
        let limiter = no_limit();
        let tracker = super::TransferTracker::new();
        for block_index in 0..hash::part_count(total, part_size) {
            let bytes = match session
                .download_block(
                    &root,
                    block_index,
                    total,
                    part_size,
                    false,
                    &cancel,
                    &limiter,
                    &cache,
                    &progress,
                    &tracker,
                )
                .await
            {
                Ok(bytes) => bytes,
                Err(e) => panic!("block {block_index} failed: {e:?}"),
            };
            let (s, e) = hash::part_span(block_index, total, part_size);
            assert_eq!(bytes, data[s as usize..e as usize]);
        }
        assert_eq!(peer.slot_requests.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn peer_happy_compressed_frame_single_block() {
        let data: Vec<u8> = (0..2000u32).map(|i| (i % 200) as u8).collect();
        let (_, bytes) = peer_response(&data, hash::PART_SIZE, PeerFault::Compressed)
            .await
            .expect("compressed block");
        assert_eq!(bytes, data);
    }

    async fn peer_response(
        data: &[u8],
        part_size: u64,
        fault: PeerFault,
    ) -> Result<(PeerAddr, Vec<u8>), super::Ed2kBlockError> {
        let peer = MockPeer::spawn(data.to_vec(), part_size, fault)
            .await
            .expect("mock peer");
        download_block_from_peer(
            peer.peer_addr(),
            &root_hash(data, part_size),
            0,
            data.len() as u64,
            part_size,
            false,
            &new_cancel(),
            &no_limit(),
            fresh_hashset_cache(),
            empty_progress(),
        )
        .await
    }

    #[tokio::test]
    async fn peer_rejects_other_file_and_unrequested_bytes() {
        let data = vec![7; 4 * hash::BLOCK_SIZE as usize];
        for fault in [PeerFault::WrongFile, PeerFault::Unrequested] {
            let error = peer_response(&data, hash::PART_SIZE, fault)
                .await
                .expect_err("foreign bytes");
            assert!(matches!(error.source, DownloadError::Ed2kIntegrity(_)));
        }
    }

    // --- peer 层：4. 投毒 hashset → Ed2kIntegrity ---
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn peer_poisoned_hashset_rejected_as_integrity() {
        let data: Vec<u8> = (0..800u32).map(|i| (i % 250) as u8).collect();
        let error = peer_response(&data, 256, PeerFault::PoisonHashset)
            .await
            .expect_err("poisoned hashset");
        assert!(matches!(error.source, DownloadError::Ed2kIntegrity(_)));
    }

    #[tokio::test]
    async fn peer_out_of_bounds_part_rejected_as_integrity() {
        let error = peer_response(&[1; 500], hash::PART_SIZE, PeerFault::OutOfBounds)
            .await
            .expect_err("bounds");
        assert!(matches!(error.source, DownloadError::Ed2kIntegrity(_)));
    }

    #[tokio::test]
    async fn peer_length_mismatch_rejected_as_integrity() {
        let error = peer_response(&[1; 500], hash::PART_SIZE, PeerFault::LengthMismatch)
            .await
            .expect_err("length");
        assert!(matches!(error.source, DownloadError::Ed2kIntegrity(_)));
    }

    #[tokio::test]
    async fn peer_connection_failure_is_not_integrity_violation() {
        let dead_peer = PeerAddr {
            ip: Ipv4Addr::LOCALHOST,
            port: 1,
        };
        let error = download_block_from_peer(
            dead_peer,
            &[0; 16],
            0,
            300,
            hash::PART_SIZE,
            false,
            &new_cancel(),
            &no_limit(),
            fresh_hashset_cache(),
            empty_progress(),
        )
        .await
        .expect_err("connection refused");
        assert!(!matches!(error.source, DownloadError::Ed2kIntegrity(_)));
    }

    #[tokio::test]
    async fn peer_cancelled_before_read_returns_cancelled() {
        let data = vec![7; 300];
        let root = root_hash(&data, hash::PART_SIZE);
        let peer = MockPeer::spawn(data, hash::PART_SIZE, PeerFault::None)
            .await
            .expect("mock peer");
        let cancel = new_cancel();
        cancel.cancel();
        let error = download_block_from_peer(
            peer.peer_addr(),
            &root,
            0,
            300,
            hash::PART_SIZE,
            false,
            &cancel,
            &no_limit(),
            fresh_hashset_cache(),
            empty_progress(),
        )
        .await
        .expect_err("pre-cancelled");
        assert!(matches!(error.source, DownloadError::Cancelled));
    }

    // --- server 层：9. happy 找源，HighID 还原正确 ---
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn server_find_sources_happy_reconstructs_highid_peer() {
        let target = PeerAddr {
            ip: Ipv4Addr::LOCALHOST,
            port: 12345,
        };
        let server = match MockServer::spawn(vec![target]).await {
            Ok(s) => s,
            Err(e) => panic!("spawn mock server failed: {e}"),
        };

        let file_hash = [0x11u8; 16];
        let result = find_sources(
            &[server.server_string()],
            &file_hash,
            1_000_000,
            false,
            &new_cancel(),
        )
        .await;

        let peers = match result {
            Ok(p) => p,
            Err(e) => panic!("find_sources failed: {e}"),
        };
        assert_eq!(peers, vec![target], "must reconstruct exact HighID peer");
    }

    // --- server 层：10. 空源列表 → Ed2k ---
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn server_find_sources_empty_list_is_ed2k_error() {
        let server = match MockServer::spawn(vec![]).await {
            Ok(s) => s,
            Err(e) => panic!("spawn mock server failed: {e}"),
        };

        let file_hash = [0x22u8; 16];
        let result = find_sources(
            &[server.server_string()],
            &file_hash,
            1_000_000,
            false,
            &new_cancel(),
        )
        .await;

        let Err(err) = result else {
            panic!("empty source list must yield an error");
        };
        assert!(
            matches!(err, DownloadError::Ed2k(_)),
            "expected Ed2k, got {err:?}"
        );
    }

    // --- server 层：11. 无可达服务器 → Err ---
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn server_find_sources_unreachable_server_is_error() {
        let file_hash = [0x33u8; 16];
        // 端口 1 未监听，连接立即失败；服务器列表遍历完毕后应归为 Ed2k。
        let result = find_sources(
            &["127.0.0.1:1".to_string()],
            &file_hash,
            1_000_000,
            false,
            &new_cancel(),
        )
        .await;

        let Err(err) = result else {
            panic!("unreachable server must yield an error");
        };
        assert!(
            matches!(err, DownloadError::Ed2k(_)),
            "expected Ed2k, got {err:?}"
        );
    }

    // --- 终验层：12. happy 多块 ---
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn finalize_happy_multi_block_verifies() {
        let part_size: u64 = 256;
        let data: Vec<u8> = (0..800u32).map(|i| (i % 253) as u8).collect();
        let total = data.len() as u64;
        let part_count = hash::part_count(total, part_size);
        assert_eq!(part_count, 4);

        let link_url = ed2k_link("movie.bin", &data, part_size);
        let link = match parse_ed2k_link(&link_url) {
            Ok(l) => l,
            Err(e) => panic!("parse generated ed2k link failed: {e:?}"),
        };

        let (db, dir) = open_it_db("fin12").await;
        let task_id = "fin12-task";
        insert_it_task(&db, task_id, total).await;
        if let Err(e) = db.init_ed2k_blocks(task_id, part_count).await {
            panic!("init_ed2k_blocks failed: {e}");
        }
        for i in 0..part_count {
            if let Err(e) = db
                .update_ed2k_block(task_id, i, BLOCK_VERIFIED, part_size as i64, false)
                .await
            {
                panic!("update_ed2k_block failed: {e}");
            }
        }

        let mut hashset_blob = Vec::with_capacity(part_count as usize * 16);
        for i in 0..part_count {
            let (s, e) = hash::part_span(i, total, part_size);
            hashset_blob.extend_from_slice(&hash::hash_part(&data[s as usize..e as usize]));
        }
        if let Err(e) = db.save_ed2k_hashset(task_id, &hashset_blob).await {
            panic!("save_ed2k_hashset failed: {e}");
        }

        let temp = dir.join("movie.bin.part");
        if let Err(e) = tokio::fs::write(&temp, &data).await {
            panic!("write temp failed: {e}");
        }

        let result = finalize_and_verify(&db, task_id, &temp, &link, part_size).await;
        if let Err(e) = result {
            panic!("finalize_and_verify must succeed on clean data: {e:?}");
        }

        if let Err(error) = std::fs::remove_dir_all(&dir)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            crate::log_warn!("[ED2K tests] fixture cleanup failed: {}", error);
        }
    }

    // --- 终验层：13. 磁盘坏块 → Ed2kIntegrity + 该块重置 missing ---
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn finalize_disk_corruption_resets_bad_block_to_missing() {
        let part_size: u64 = 256;
        let data: Vec<u8> = (0..800u32).map(|i| (i % 253) as u8).collect();
        let total = data.len() as u64;
        let part_count = hash::part_count(total, part_size);
        assert_eq!(part_count, 4);

        let link_url = ed2k_link("movie2.bin", &data, part_size);
        let link = match parse_ed2k_link(&link_url) {
            Ok(l) => l,
            Err(e) => panic!("parse generated ed2k link failed: {e:?}"),
        };

        let (db, dir) = open_it_db("fin13").await;
        let task_id = "fin13-task";
        insert_it_task(&db, task_id, total).await;
        if let Err(e) = db.init_ed2k_blocks(task_id, part_count).await {
            panic!("init_ed2k_blocks failed: {e}");
        }
        for i in 0..part_count {
            if let Err(e) = db
                .update_ed2k_block(task_id, i, BLOCK_VERIFIED, part_size as i64, false)
                .await
            {
                panic!("update_ed2k_block failed: {e}");
            }
        }

        let mut hashset_blob = Vec::with_capacity(part_count as usize * 16);
        for i in 0..part_count {
            let (s, e) = hash::part_span(i, total, part_size);
            hashset_blob.extend_from_slice(&hash::hash_part(&data[s as usize..e as usize]));
        }
        if let Err(e) = db.save_ed2k_hashset(task_id, &hashset_blob).await {
            panic!("save_ed2k_hashset failed: {e}");
        }

        // 破坏落在块 1 范围内的字节（[256,512)），其余块保持正确。
        let mut corrupted = data.clone();
        corrupted[300] ^= 0xFF;
        let temp = dir.join("movie2.bin.part");
        if let Err(e) = tokio::fs::write(&temp, &corrupted).await {
            panic!("write temp failed: {e}");
        }

        let result = finalize_and_verify(&db, task_id, &temp, &link, part_size).await;
        let Err(err) = result else {
            panic!("corrupted disk block must fail finalize");
        };
        assert!(
            matches!(err, DownloadError::Ed2kIntegrity(_)),
            "expected Ed2kIntegrity, got {err:?}"
        );

        let blocks = match db.load_ed2k_blocks(task_id).await {
            Ok(b) => b,
            Err(e) => panic!("load_ed2k_blocks failed: {e}"),
        };
        for (idx, state, _, _) in &blocks {
            if *idx == 1 {
                assert_eq!(
                    *state, BLOCK_MISSING,
                    "corrupted block 1 must be reset to missing"
                );
            } else {
                assert_eq!(
                    *state, BLOCK_VERIFIED,
                    "untouched block {idx} must remain verified"
                );
            }
        }

        if let Err(error) = std::fs::remove_dir_all(&dir)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            crate::log_warn!("[ED2K tests] fixture cleanup failed: {}", error);
        }
    }

    // --- 终验层：14. hashset 缺失 → Ed2k（非 Integrity） ---
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn finalize_missing_hashset_is_ed2k_not_integrity() {
        let part_size: u64 = 256;
        let data: Vec<u8> = (0..800u32).map(|i| (i % 253) as u8).collect();
        let total = data.len() as u64;
        let part_count = hash::part_count(total, part_size);
        assert_eq!(part_count, 4);

        let link_url = ed2k_link("movie3.bin", &data, part_size);
        let link = match parse_ed2k_link(&link_url) {
            Ok(l) => l,
            Err(e) => panic!("parse generated ed2k link failed: {e:?}"),
        };

        let (db, dir) = open_it_db("fin14").await;
        let task_id = "fin14-task";
        insert_it_task(&db, task_id, total).await;
        if let Err(e) = db.init_ed2k_blocks(task_id, part_count).await {
            panic!("init_ed2k_blocks failed: {e}");
        }
        for i in 0..part_count {
            if let Err(e) = db
                .update_ed2k_block(task_id, i, BLOCK_VERIFIED, part_size as i64, false)
                .await
            {
                panic!("update_ed2k_block failed: {e}");
            }
        }
        // 有意不调用 save_ed2k_hashset。

        let temp = dir.join("movie3.bin.part");
        if let Err(e) = tokio::fs::write(&temp, &data).await {
            panic!("write temp failed: {e}");
        }

        let result = finalize_and_verify(&db, task_id, &temp, &link, part_size).await;
        let Err(err) = result else {
            panic!("missing hashset must fail finalize");
        };
        assert!(
            matches!(err, DownloadError::Ed2k(_)),
            "expected Ed2k, got {err:?}"
        );

        if let Err(error) = std::fs::remove_dir_all(&dir)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            crate::log_warn!("[ED2K tests] fixture cleanup failed: {}", error);
        }
    }

    // --- 终验层：15. happy 单块 + 单块坏字节 ---
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn finalize_single_block_happy_then_corrupted_byte() {
        let part_size: u64 = 300;
        let data: Vec<u8> = (0..100u32).map(|i| (i % 200) as u8).collect();
        let total = data.len() as u64;
        assert_eq!(hash::part_count(total, part_size), 1);

        let link_url = ed2k_link("single.bin", &data, part_size);
        let link = match parse_ed2k_link(&link_url) {
            Ok(l) => l,
            Err(e) => panic!("parse generated ed2k link failed: {e:?}"),
        };

        let (db, dir) = open_it_db("fin15").await;
        let task_id = "fin15-task";
        insert_it_task(&db, task_id, total).await;
        if let Err(e) = db.init_ed2k_blocks(task_id, 1).await {
            panic!("init_ed2k_blocks failed: {e}");
        }
        if let Err(e) = db
            .update_ed2k_block(task_id, 0, BLOCK_VERIFIED, total as i64, false)
            .await
        {
            panic!("update_ed2k_block failed: {e}");
        }

        let temp = dir.join("single.bin.part");
        if let Err(e) = tokio::fs::write(&temp, &data).await {
            panic!("write temp failed: {e}");
        }

        // 单块 happy：正确字节 → Ok。
        if let Err(e) = finalize_and_verify(&db, task_id, &temp, &link, part_size).await {
            panic!("finalize_and_verify must succeed on clean single block: {e:?}");
        }

        // 显式恢复为 verified，隔离下一步坏字节场景的前置状态。
        if let Err(e) = db
            .update_ed2k_block(task_id, 0, BLOCK_VERIFIED, total as i64, false)
            .await
        {
            panic!("update_ed2k_block failed: {e}");
        }

        // 坏字节：单块内容损坏 → Ed2kIntegrity 且块重置 missing。
        let mut corrupted = data.clone();
        corrupted[42] ^= 0xFF;
        if let Err(e) = tokio::fs::write(&temp, &corrupted).await {
            panic!("write corrupted temp failed: {e}");
        }

        let result = finalize_and_verify(&db, task_id, &temp, &link, part_size).await;
        let Err(err) = result else {
            panic!("corrupted single block must fail finalize");
        };
        assert!(
            matches!(err, DownloadError::Ed2kIntegrity(_)),
            "expected Ed2kIntegrity, got {err:?}"
        );

        let blocks = match db.load_ed2k_blocks(task_id).await {
            Ok(b) => b,
            Err(e) => panic!("load_ed2k_blocks failed: {e}"),
        };
        let Some((_, state, _, _)) = blocks.first() else {
            panic!("expected exactly one block row");
        };
        assert_eq!(
            *state, BLOCK_MISSING,
            "corrupted single block must be reset to missing"
        );

        if let Err(error) = std::fs::remove_dir_all(&dir)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            crate::log_warn!("[ED2K tests] fixture cleanup failed: {}", error);
        }
    }

    #[test]
    fn ed2k_space_reservation_reuses_allocated_temp_bytes() {
        assert_eq!(super::remaining_disk_bytes(100, 30, None), 70);
        assert_eq!(super::remaining_disk_bytes(100, 30, Some(80)), 20);
        assert_eq!(super::remaining_disk_bytes(100, 30, Some(100)), 0);
        assert_eq!(super::remaining_disk_bytes(100, 80, Some(30)), 20);
        assert_eq!(super::remaining_disk_bytes(100, 30, Some(128)), 0);
    }

    #[test]
    fn ed2k_disk_precheck_covers_margin_and_unknown_space() {
        let required = 1024;
        let threshold = required + crate::disk_space::PRECHECK_MARGIN;
        assert!(super::check_download_space(Some(threshold - 1), required).is_err());
        assert!(super::check_download_space(Some(threshold), required).is_ok());
        assert!(super::check_download_space(None, required).is_ok());
        assert!(super::check_download_space(Some(0), 0).is_ok());
    }

    #[tokio::test]
    async fn ed2k_disk_shortage_creates_neither_temp_nor_block_rows() {
        let (db, dir) = open_it_db("space_gate").await;
        let task_id = "space-gate";
        let total = hash::MAX_FILE_SIZE;
        insert_it_task(&db, task_id, total).await;
        let temp = dir.join("large.part");
        let layout = Layout {
            root: [0; 16],
            total,
            part_size: hash::PART_SIZE,
        };
        let result =
            prepare_temp_and_blocks(&db, task_id, &temp, layout, Some(0), None, &new_cancel())
                .await;
        assert!(matches!(result, Err(DownloadError::Ed2k(_))));
        assert_eq!(
            tokio::fs::metadata(&temp)
                .await
                .expect_err("no temp file")
                .kind(),
            std::io::ErrorKind::NotFound
        );
        assert!(
            db.load_ed2k_blocks(task_id)
                .await
                .expect("load blocks")
                .is_empty()
        );
        drop(db);
        if let Err(error) = tokio::fs::remove_dir_all(dir).await
            && error.kind() != std::io::ErrorKind::NotFound
        {
            crate::log_warn!("[ED2K tests] fixture cleanup failed: {}", error);
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn ed2k_private_resume_never_adopts_external_legacy() -> anyhow::Result<()> {
        let base = tempfile::tempdir()?;
        let data = base.path().join("private");
        std::fs::create_dir(&data)?;
        let workspace =
            fluxdown_storage_guard::Workspace::bind(&data, &std::fs::File::open(&data)?)?;
        let (db, _guard) = Db::open_in_container(&data, workspace).await?;
        let id = "private-resume";
        let layout = Layout {
            root: hash::hash_part(b"test"),
            total: 4,
            part_size: 8,
        };
        insert_it_task(&db, id, 4).await;
        db.init_ed2k_blocks(id, 1).await?;
        db.update_ed2k_block(id, 0, BLOCK_VERIFIED, 4, false)
            .await?;
        let external = base
            .path()
            .join(format!("old{}", crate::downloader::TEMP_EXT));
        std::fs::write(&external, b"test")?;
        let (temp, legacy) = super::temp_paths(
            &db,
            id,
            base.path().to_str().expect("directory"),
            "new",
            "old",
            true,
        )
        .await?;
        let legacy = legacy.expect("private legacy path");
        let cancel = new_cancel();
        assert!(
            prepare_temp_and_blocks(&db, id, &temp, layout, None, Some(legacy.clone()), &cancel)
                .await
                .is_err()
        );
        assert_eq!(std::fs::read(&external)?, b"test");
        assert!(!temp.exists());
        assert!(db.ed2k_binding(id).await?.is_none());
        std::fs::write(&legacy, b"test")?;
        let restored =
            prepare_temp_and_blocks(&db, id, &temp, layout, None, Some(legacy), &cancel).await?;
        assert_eq!(restored.snapshot.verified_bytes, 4);
        assert!(db.staging().expect("workspace").contains(&temp)?);
        assert_eq!(std::fs::read(&external)?, b"test");
        Ok(())
    }

    #[tokio::test]
    async fn ed2k_first_batch_requires_durable_intent_before_writing() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let db = Db::open(root.path()).await?;
        let id = "intent";
        let temp = root.path().join("intent.part");
        let layout = Layout {
            root: root_hash(b"abcdef", 4),
            total: 6,
            part_size: 4,
        };
        insert_it_task(&db, id, layout.total).await;
        let cancel = new_cancel();
        let mut prepared =
            prepare_temp_and_blocks(&db, id, &temp, layout, None, None, &cancel).await?;
        let saved = db.ed2k_binding(id).await?;
        let hashes = [hash::hash_part(b"abcd"), hash::hash_part(b"ef")];
        let writes = || vec![(1, b"ef".to_vec())];
        for bad in [None, Some(&[[0; 16]; 2][..])] {
            assert!(
                prepared
                    .storage
                    .persist_verified_blocks(&db, id, writes(), bad, &cancel)
                    .await
                    .is_err()
            );
        }
        sqlx::query(
            "CREATE TRIGGER reject_intent BEFORE INSERT ON ed2k_hashset
             BEGIN SELECT RAISE(ABORT, 'reject intent'); END",
        )
        .execute(db.pool())
        .await?;
        assert!(
            prepared
                .storage
                .persist_verified_blocks(&db, id, writes(), Some(&hashes), &cancel)
                .await
                .is_err()
        );
        assert_eq!(std::fs::read(&temp)?, [0; 6]);
        assert_eq!(db.ed2k_binding(id).await?, saved);
        assert!(db.load_ed2k_hashset(id).await?.is_none());
        drop(prepared);
        std::fs::write(&temp, b"abcdef")?;
        std::fs::File::options()
            .write(true)
            .open(&temp)?
            .set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_000_000_000))?;
        assert!(
            prepare_temp_and_blocks(&db, id, &temp, layout, None, None, &cancel)
                .await
                .is_err()
        );
        assert_eq!(std::fs::read(&temp)?, b"abcdef");
        assert_eq!(db.ed2k_binding(id).await?, saved);
        db.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn ed2k_first_sync_reopens_missing_and_rejects_replacement() -> anyhow::Result<()> {
        for part_size in [16, 4] {
            let root = tempfile::tempdir()?;
            let db = Db::open(root.path()).await?;
            let id = "first-sync";
            let temp = root.path().join("first.part");
            let bytes = b"abcdefghij";
            let layout = Layout {
                root: root_hash(bytes, part_size),
                total: bytes.len() as u64,
                part_size,
            };
            let multi = part_size == 4;
            let hashes = multi.then(|| bytes.chunks(4).map(hash::hash_part).collect::<Vec<_>>());
            let writes = || {
                if multi {
                    vec![(2, b"ij".to_vec()), (0, b"abcd".to_vec())]
                } else {
                    vec![(0, bytes.to_vec())]
                }
            };
            let synced = if multi { b"abcd\0\0\0\0ij" } else { bytes };
            let cancel = new_cancel();
            insert_it_task(&db, id, layout.total).await;
            let mut prepared =
                prepare_temp_and_blocks(&db, id, &temp, layout, None, None, &cancel).await?;
            sqlx::query(
                "CREATE TRIGGER reject_checkpoint BEFORE UPDATE ON ed2k_blocks
                 WHEN NEW.state = 3 BEGIN SELECT RAISE(ABORT, 'reject checkpoint'); END",
            )
            .execute(db.pool())
            .await?;
            assert!(
                prepared
                    .storage
                    .persist_verified_blocks(&db, id, writes(), hashes.as_deref(), &cancel)
                    .await
                    .is_err()
            );
            drop(prepared);
            assert_eq!(std::fs::read(&temp)?, synced);
            db.close().await;
            drop(db);

            let db = Db::open(root.path()).await?;
            let mut first =
                prepare_temp_and_blocks(&db, id, &temp, layout, None, None, &cancel).await?;
            assert_eq!(first.snapshot.verified_bytes, 0);
            assert_eq!(first.snapshot.pending().len(), if multi { 3 } else { 1 });
            assert_eq!(first.hashes, hashes);
            // Leave a second synced intent outstanding for the rejection cases.
            assert!(
                first
                    .storage
                    .persist_verified_blocks(&db, id, writes(), first.hashes.as_deref(), &cancel)
                    .await
                    .is_err()
            );
            drop(first);
            sqlx::query("DROP TRIGGER reject_checkpoint")
                .execute(db.pool())
                .await?;
            let saved = db.ed2k_binding(id).await?;
            let rows = db.load_ed2k_blocks(id).await?;
            assert!(
                rows.iter()
                    .all(|&(_, state, count, _)| state == BLOCK_MISSING && count == 0)
            );
            assert_eq!(
                db.load_task_by_id(id)
                    .await?
                    .expect("task")
                    .downloaded_bytes,
                0
            );
            let original = root.path().join("original");
            std::fs::rename(&temp, &original)?;
            std::fs::write(&temp, synced)?;
            assert!(
                prepare_temp_and_blocks(&db, id, &temp, layout, None, None, &cancel)
                    .await
                    .is_err()
            );
            assert_eq!(std::fs::read(&temp)?, synced);
            std::fs::remove_file(&temp)?;
            std::fs::rename(&original, &temp)?;
            let mut torn = *synced;
            torn[0] = 0;
            std::fs::write(&temp, torn)?;
            std::fs::File::options()
                .write(true)
                .open(&temp)?
                .set_modified(
                    std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_000_000_000),
                )?;
            assert!(
                prepare_temp_and_blocks(&db, id, &temp, layout, None, None, &cancel)
                    .await
                    .is_err()
            );
            assert_eq!(std::fs::read(&temp)?, torn);
            std::fs::write(&temp, synced)?;
            if let Some(hashes) = &hashes {
                assert_eq!(
                    db.load_ed2k_hashset(id).await?.as_deref(),
                    Some(hashes.as_flattened())
                );
                db.save_ed2k_hashset(id, &[0; 48]).await?;
                assert!(
                    prepare_temp_and_blocks(&db, id, &temp, layout, None, None, &cancel)
                        .await
                        .is_err()
                );
                db.save_ed2k_hashset(id, hashes.as_flattened()).await?;
            }
            assert_eq!(db.ed2k_binding(id).await?, saved);
            assert_eq!(db.load_ed2k_blocks(id).await?, rows);
            let mut restored =
                prepare_temp_and_blocks(&db, id, &temp, layout, None, None, &cancel).await?;
            assert_eq!(restored.snapshot.verified_bytes, 0);
            assert_eq!(restored.snapshot.pending().len(), if multi { 3 } else { 1 });
            assert_eq!(restored.hashes, hashes);
            assert_eq!(db.load_ed2k_blocks(id).await?, rows);
            assert_eq!(
                db.load_task_by_id(id)
                    .await?
                    .expect("task")
                    .downloaded_bytes,
                0
            );
            restored
                .storage
                .persist_verified_blocks(&db, id, writes(), restored.hashes.as_deref(), &cancel)
                .await?;
            assert_eq!(
                db.load_task_by_id(id)
                    .await?
                    .expect("task")
                    .downloaded_bytes,
                if multi { 6 } else { 10 }
            );
            drop(restored);
            db.close().await;
        }
        Ok(())
    }

    #[tokio::test]
    async fn ed2k_resume_rechecks_durable_blocks_and_preserves_replacements() {
        let (db, dir) = open_it_db("resume_snapshot").await;
        let id = "resume-snapshot";
        let data = [7u8; 65];
        let layout = Layout {
            root: root_hash(&data, 32),
            total: 65,
            part_size: 32,
        };
        let hashes: Vec<_> = data.chunks(32).map(hash::hash_part).collect();
        let cancel = new_cancel();
        insert_it_task(&db, id, layout.total).await;
        let temp = dir.join("resume.part");
        let mut prepared = prepare_temp_and_blocks(&db, id, &temp, layout, None, None, &cancel)
            .await
            .expect("create");
        prepared
            .storage
            .persist_verified_blocks(
                &db,
                id,
                vec![(0, data[..32].to_vec()), (2, data[64..].to_vec())],
                Some(&hashes),
                &cancel,
            )
            .await
            .expect("sync verified blocks");
        drop(prepared);
        // A crash between sync and the DB commit leaves extra bytes but no checkpoint.
        tokio::fs::write(&temp, data)
            .await
            .expect("uncommitted part 1");
        let restored = prepare_temp_and_blocks(
            &db,
            id,
            &temp,
            layout,
            Some(32 + crate::disk_space::PRECHECK_MARGIN),
            None,
            &cancel,
        )
        .await
        .expect("resume using remaining space");
        assert_eq!(restored.snapshot.verified_bytes, 33);
        assert_eq!(restored.snapshot.pending(), [1]);
        assert_eq!(restored.hashes.as_deref(), Some(hashes.as_slice()));
        assert_eq!(
            db.load_task_by_id(id)
                .await
                .expect("read")
                .expect("task")
                .downloaded_bytes,
            33
        );
        drop(restored);
        let saved = db.load_ed2k_blocks(id).await.expect("rows");
        let binding = db.ed2k_binding(id).await.expect("binding");
        let mut corrupt = data;
        corrupt[0] ^= 1;
        tokio::fs::write(&temp, corrupt)
            .await
            .expect("corrupt confirmed part");
        assert!(
            prepare_temp_and_blocks(&db, id, &temp, layout, None, None, &cancel)
                .await
                .is_err()
        );
        assert_eq!(db.load_ed2k_blocks(id).await.expect("still bound"), saved);
        tokio::fs::rename(&temp, dir.join("original"))
            .await
            .expect("move");
        for replacement in [&data[..], b"wrong size".as_slice()] {
            tokio::fs::write(&temp, replacement).await.expect("replace");
            assert!(
                prepare_temp_and_blocks(&db, id, &temp, layout, None, None, &cancel)
                    .await
                    .is_err()
            );
            assert_eq!(
                tokio::fs::read(&temp).await.expect("unchanged"),
                replacement
            );
            assert_eq!(db.load_ed2k_blocks(id).await.expect("rows"), saved);
            assert_eq!(db.ed2k_binding(id).await.expect("binding"), binding);
        }
        tokio::fs::remove_file(&temp)
            .await
            .expect("remove replacement");
        tokio::fs::create_dir(&temp).await.expect("non-file");
        assert!(
            prepare_temp_and_blocks(&db, id, &temp, layout, None, None, &cancel)
                .await
                .is_err()
        );
        assert_eq!(db.load_ed2k_blocks(id).await.expect("rows"), saved);
        drop(db);
        tokio::fs::remove_dir_all(dir).await.expect("cleanup");
    }

    #[tokio::test]
    async fn ed2k_sync_failure_never_persists_verified_markers() {
        let (db, dir) = open_it_db("sync_order").await;
        let id = "sync-order";
        let temp = dir.join("missing.part");
        let layout = Layout {
            root: hash::hash_part(&[7; 32]),
            total: 32,
            part_size: 64,
        };
        insert_it_task(&db, id, 32).await;
        let cancel = new_cancel();
        let mut prepared = prepare_temp_and_blocks(&db, id, &temp, layout, None, None, &cancel)
            .await
            .expect("create");
        let binding = db.ed2k_binding(id).await.expect("binding");
        tokio::fs::rename(&temp, dir.join("moved"))
            .await
            .expect("move");
        let result = prepared
            .storage
            .persist_verified_blocks(&db, id, vec![(0, vec![7; 32])], None, &cancel)
            .await;
        assert!(matches!(result, Err(DownloadError::Io(_))));
        assert_eq!(
            db.load_ed2k_blocks(id).await.expect("rows"),
            [(0, BLOCK_MISSING, 0, 0)]
        );
        assert_eq!(db.ed2k_binding(id).await.expect("binding"), binding);
        assert!(db.load_ed2k_hashset(id).await.expect("hashset").is_none());
        drop(prepared);
        drop(db);
        tokio::fs::remove_dir_all(dir).await.expect("cleanup");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn ed2k_symlink_and_hardlink_cannot_supply_an_unbound_checkpoint() {
        let (db, dir) = open_it_db("aliased").await;
        let id = "aliased";
        let temp = dir.join("temp");
        let other = dir.join("other");
        let layout = Layout {
            root: hash::hash_part(b"test"),
            total: 4,
            part_size: 8,
        };
        insert_it_task(&db, id, 4).await;
        db.init_ed2k_blocks(id, 1).await.expect("init");
        db.update_ed2k_block(id, 0, BLOCK_VERIFIED, 4, false)
            .await
            .expect("legacy marker");
        std::fs::write(&other, b"test").expect("other output");
        for hard in [false, true] {
            if hard {
                std::fs::hard_link(&other, &temp).expect("hardlink");
            } else {
                std::os::unix::fs::symlink(&other, &temp).expect("symlink");
            }
            assert!(
                prepare_temp_and_blocks(&db, id, &temp, layout, None, None, &new_cancel())
                    .await
                    .is_err()
            );
            assert_eq!(
                db.load_ed2k_blocks(id).await.expect("rows"),
                [(0, BLOCK_VERIFIED, 4, 0)]
            );
            assert!(db.ed2k_binding(id).await.expect("binding").is_none());
            std::fs::remove_file(&temp).expect("remove alias");
        }
        assert_eq!(std::fs::read(other).expect("other output"), b"test");
        drop(db);
        tokio::fs::remove_dir_all(dir).await.expect("cleanup");
    }

    #[tokio::test]
    async fn ed2k_revoked_checkpoint_cannot_write_even_the_same_path() {
        let (db, dir) = open_it_db("revoked").await;
        let id = "revoked";
        let temp = dir.join("download.part");
        let layout = Layout {
            root: hash::hash_part(b"test"),
            total: 4,
            part_size: 8,
        };
        insert_it_task(&db, id, 4).await;
        let cancel = new_cancel();
        let mut old = prepare_temp_and_blocks(&db, id, &temp, layout, None, None, &cancel)
            .await
            .expect("first binding");
        db.reset_ed2k_blocks(id)
            .await
            .expect("revoke former binding");
        assert!(
            old.storage
                .persist_verified_blocks(&db, id, vec![(0, b"test".to_vec())], None, &cancel,)
                .await
                .is_err()
        );
        assert_eq!(tokio::fs::read(&temp).await.expect("preserved"), [0; 4]);
        assert_eq!(
            db.load_ed2k_blocks(id).await.expect("rows"),
            [(0, BLOCK_MISSING, 0, 0)]
        );
        drop(old);
        drop(db);
        tokio::fs::remove_dir_all(dir).await.expect("cleanup");
    }

    #[tokio::test]
    async fn ed2k_cancellation_and_replacement_cannot_publish_or_write() {
        let (_root, db, dir) = Db::isolated_output().await;
        let url = ed2k_link("out", b"test", 8);
        let mut params = crate::downloader::test_support::params_with_interceptor(
            &url,
            crate::intercept::noop(),
        )
        .await
        .expect("download parameters");
        params.db = db.clone();
        params.save_dir = dir.to_str().expect("output directory").to_owned();
        params.file_name = "out".into();
        let id = params.task_id.as_str();
        let temp = dir.join(format!("out{}", crate::downloader::TEMP_EXT));
        let layout = Layout {
            root: hash::hash_part(b"test"),
            total: 4,
            part_size: 8,
        };
        db.insert_task(id, &url, "out", &params.save_dir, 1, 4, "", "", "", 0)
            .await
            .expect("task");
        let cancel = params.cancel_token.clone();
        let mut prepared = prepare_temp_and_blocks(&db, id, &temp, layout, None, None, &cancel)
            .await
            .expect("create");
        let stopped = new_cancel();
        stopped.cancel();
        assert!(matches!(
            prepared
                .storage
                .persist_verified_blocks(&db, id, vec![(0, b"test".to_vec())], None, &stopped,)
                .await,
            Err(DownloadError::Cancelled)
        ));
        assert_eq!(tokio::fs::read(&temp).await.expect("preallocation"), [0; 4]);
        prepared
            .storage
            .persist_verified_blocks(&db, id, vec![(0, b"test".to_vec())], None, &cancel)
            .await
            .expect("sync");
        let verified = prepared
            .storage
            .verify_for_publication(&db, id, &cancel)
            .await
            .expect("verify");
        tokio::fs::rename(&temp, dir.join("verified"))
            .await
            .expect("move");
        tokio::fs::write(&temp, b"evil").await.expect("replace");
        let result =
            super::publish_output(&params, &temp, "out", 4, &prepared.storage, verified).await;
        let Err(DownloadError::Io(error)) = &result else {
            panic!("unexpected publication result: {result:?}");
        };
        assert!(matches!(
            error
                .get_ref()
                .and_then(|e| e.downcast_ref::<crate::file_hash::FileHashError>()),
            Some(crate::file_hash::FileHashError::Stale)
        ));
        assert!(!dir.join("out").exists());
        assert_eq!(tokio::fs::read(&temp).await.expect("replacement"), b"evil");
        assert_eq!(
            tokio::fs::read(dir.join("verified"))
                .await
                .expect("original"),
            b"test"
        );
    }

    #[tokio::test]
    async fn ed2k_unbound_resume_requires_revalidated_hashes_before_legacy_adoption() {
        let (db, dir) = open_it_db("legacy").await;
        let id = "legacy";
        let legacy = dir.join("old.part");
        let temp = dir.join("new.part");
        let layout = Layout {
            root: hash::hash_part(b"test"),
            total: 4,
            part_size: 8,
        };
        insert_it_task(&db, id, 4).await;
        db.init_ed2k_blocks(id, 1).await.expect("init");
        db.update_ed2k_block(id, 0, BLOCK_VERIFIED, 4, false)
            .await
            .expect("legacy marker");
        tokio::fs::write(&legacy, b"evil").await.expect("unrelated");
        let cancel = new_cancel();
        assert!(
            prepare_temp_and_blocks(&db, id, &temp, layout, None, Some(legacy.clone()), &cancel)
                .await
                .is_err()
        );
        assert!(!temp.exists());
        assert_eq!(tokio::fs::read(&legacy).await.expect("preserved"), b"evil");
        tokio::fs::write(&legacy, b"test").await.expect("restore");
        let prepared =
            prepare_temp_and_blocks(&db, id, &temp, layout, None, Some(legacy.clone()), &cancel)
                .await
                .expect("verified legacy migration");
        assert_eq!(prepared.snapshot.verified_bytes, 4);
        assert_eq!(tokio::fs::read(&temp).await.expect("migrated"), b"test");
        assert!(!legacy.exists());
        drop(prepared);
        drop(db);
        tokio::fs::remove_dir_all(dir).await.expect("cleanup");
    }

    #[tokio::test]
    async fn ed2k_reporter_samples_memory_through_completion_and_invalidation() {
        let total_bytes = 35;
        let part_size = 32;
        let blocks = Arc::new(StdMutex::new(super::BlockSnapshot::from_rows(
            total_bytes,
            part_size,
            &[(0, BLOCK_VERIFIED, 32, 0), (1, BLOCK_MISSING, 2, 0)],
        )));
        let progress = empty_progress();
        progress.lock().expect("progress").insert(1, 2);
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let input = crate::download_manager::Received::new("memory-only", tx.downgrade());
        let guard = super::AbortOnDrop(super::spawn_progress_reporter(
            super::ProgressReporterContext {
                input: Some(input.clone()),
                blocks: Arc::clone(&blocks),
                progress_tx: tx,
                task_id: "memory-only".into(),
                total_bytes,
                part_size,
                progress: Arc::clone(&progress),
                tracker: crate::transfer_activity::TransferTracker::new(),
                connected: crate::transfer_activity::TransferTracker::new(),
                concurrency_limit: Arc::new(AtomicU32::new(2)),
            },
        ));
        let sample = tokio::time::timeout(std::time::Duration::from_secs(2), rx.recv())
            .await
            .expect("first sample")
            .expect("sample");
        assert_eq!(sample.downloaded_bytes, 34);
        assert_eq!(
            sample.transfer_bytes,
            Some(0),
            "restored and in-flight bytes are not verified input"
        );
        input.record(3);
        let details = sample.segment_details.expect("segments");
        assert_eq!(
            (
                details[1].start_byte,
                details[1].end_byte,
                details[1].downloaded_bytes
            ),
            (32, 34, 2)
        );
        blocks
            .lock()
            .expect("blocks")
            .set_verified(1, true, total_bytes, part_size);
        let sample = tokio::time::timeout(std::time::Duration::from_secs(2), rx.recv())
            .await
            .expect("complete sample")
            .expect("sample");
        assert_eq!(
            sample.downloaded_bytes, 35,
            "live bytes must not double-count completed blocks"
        );
        blocks
            .lock()
            .expect("blocks")
            .set_verified(0, false, total_bytes, part_size);
        let sample = tokio::time::timeout(std::time::Duration::from_secs(2), rx.recv())
            .await
            .expect("invalidated sample")
            .expect("sample");
        assert_eq!(sample.downloaded_bytes, 3);
        assert_eq!(
            sample.transfer_bytes,
            Some(3),
            "invalidation must not debit accepted payload"
        );
        assert_eq!(
            blocks
                .lock()
                .expect("blocks")
                .pending()
                .into_iter()
                .collect::<Vec<_>>(),
            vec![0]
        );
        drop(guard);
    }
}
