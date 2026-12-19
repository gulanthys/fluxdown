//! BT 任务的存储操作：重命名文件（`daemon.task.renameBtFile`）、强制重新校验
//! （`daemon.task.recheck`）与移动数据（`daemon.task.moveStorage`）。
//!
//! 重新校验由 librqbit 处理。改名和移动一律在会话之外进行：先把任务摘出会话
//! （释放文件句柄，保留快速恢复位图），再按 [`crate::bt_move`] 挪动保存目录下属于任务的
//! 顶层条目，落库新位置后恢复原来的运行状态。

use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;

use super::content_reuse::{canonicalize_lenient, protection::References};
use super::{
    DownloadManager, ReseedStart, SEEDING_STATUS_ACTIVE, SEEDING_STATUS_QUEUED, is_bt_url,
    is_magnet, is_safe_file_name,
};
use crate::bt_downloader::{self, BtHandle, SharedBtSession, TorrentSource};
use crate::bt_move::{self, MoveError, MoveJournal};
use crate::bt_seeding::SeedingStopReason;
use crate::bt_task_files::{
    BtTaskOpError, format_rename_table, normalize_rename, parse_rename_table, with_renames,
};
use crate::db::Db;
use crate::logger::{log_info, log_warn};
use crate::model::TaskInfo;
use crate::task_edit::storage::{SyncDir, prepare_move_destination};
use crate::task_jobs::TaskJobGuard;

/// 移动期间做种任务显示的说明。
const MOVING_MESSAGE: &str = "moving data";

// This journal is never an active move and does not block retry or deletion.
const MOVE_CLEANUP_PREFIX: &str = "bt_flat_move_cleanup_";

#[derive(serde::Deserialize, serde::Serialize)]
struct MoveMarkerCleanup<'a> {
    token: [u8; 16],
    from: std::borrow::Cow<'a, str>,
    to: std::borrow::Cow<'a, str>,
    #[serde(default)]
    directories: [Option<bt_downloader::FlatMoveDir>; 2],
    #[serde(default)]
    removed: [bool; 2],
}

impl MoveMarkerCleanup<'_> {
    fn clean(&mut self, save: impl Fn(&Self, bool) -> std::io::Result<()>) -> std::io::Result<()> {
        for (index, (dir, role)) in [(&self.from, "from"), (&self.to, "to")]
            .into_iter()
            .enumerate()
        {
            if self.removed[index] {
                continue;
            }
            let dir = Path::new(dir.as_ref());
            let observed = bt_downloader::FlatMoveDir::verify_marker_cleanup(
                dir,
                &self.token,
                role,
                self.directories[index].as_ref(),
            )?;
            if self.directories[index].as_ref() != Some(&observed) {
                // A surviving marker proves a remount. Persist the current
                // directory's identity before removing that last evidence.
                self.directories[index] = Some(observed);
                save(self, true)?;
            }
            self.directories[index]
                .as_ref()
                .ok_or(std::io::ErrorKind::InvalidData)?
                .clean_marker(dir, &self.token, role)?;
            self.removed[index] = true;
            save(self, false)?;
        }
        Ok(())
    }
}

/// [`DownloadManager::begin_bt_move`] 的结果。
pub enum BtMoveStart {
    /// 目标就是当前保存目录：无事可做。
    Unchanged,
    /// 任务刚被暂停、下载循环还在退出：稍后以同样的参数（`resume_after` 原样带回）再调一次。
    Wait { resume_after: bool },
    /// 已开始：在 actor 之外 `await` 它，结果交回 [`DownloadManager::finish_bt_move`]。
    Started(BtMoveJob),
}

/// 在 actor 之外执行的搬移作业。
pub type BtMoveJob = Pin<Box<dyn Future<Output = BtMoveOutcome> + Send>>;

/// 搬移作业的结果，交回 actor 落库并恢复任务状态。
pub struct BtMoveOutcome {
    task_id: String,
    journal: MoveJournal,
    resume_after: bool,
    result: Result<(usize, Vec<Arc<Path>>), MoveError>,
    guard: Arc<TaskJobGuard>,
}

impl DownloadManager {
    /// 任务的数据是否正在搬移（搬移期间拒绝恢复 / 删除 / 改文件等操作）。
    pub(super) fn bt_move_running(&self, task_id: &str) -> bool {
        self.bt_moves.is_running(task_id) || self.edit_jobs.is_running(task_id)
    }

    /// 读出可做存储操作的 BT 任务：不存在 / 不是 BT 任务为 `NotFound`，数据搬移中为
    /// `StateConflict`。
    async fn load_bt_task_for_op(&self, task_id: &str) -> Result<TaskInfo, BtTaskOpError> {
        let task = self
            .db
            .load_task_by_id(task_id)
            .await?
            .ok_or(BtTaskOpError::NotFound)?;
        if !is_bt_url(&task.url) {
            return Err(BtTaskOpError::NotFound);
        }
        if self.bt_move_running(task_id) {
            return Err(BtTaskOpError::StateConflict(
                "the task's data is being moved".to_owned(),
            ));
        }
        Ok(task)
    }

    /// 按种子原索引改名。运行中的任务先交回写权，提交布局后再按新表挂载。
    ///
    /// # Errors
    /// 任务不存在 / 不是 BT 任务（`NotFound`）；已完成、正在收尾 / 搬移、文件选择尚未确认或
    /// 还没有元数据（`StateConflict`）；路径无效或与其他文件冲突（`InvalidArgument`）；staging
    /// 里新路径已被别的文件占用（`Conflict`）。
    pub async fn rename_bt_file(
        &mut self,
        task_id: &str,
        index: u32,
        path: &str,
    ) -> Result<(), BtTaskOpError> {
        let task = self.load_bt_task_for_op(task_id).await?;
        if task.status == 3 {
            return Err(BtTaskOpError::StateConflict(
                "the download has already completed".to_owned(),
            ));
        }
        if self.db.load_bt_selected_files(task_id).await?.is_none() {
            return Err(BtTaskOpError::StateConflict(
                "the files to download have not been chosen yet".to_owned(),
            ));
        }
        let (_levels, renames_text) = self
            .db
            .get_task_bt_file_state(task_id)
            .await?
            .unwrap_or_default();
        let (from, to, next_table) = self
            .rename_layout(&task, index, path, &renames_text)
            .await?;
        if from == to {
            return Ok(());
        }
        if self.runs.flushing(task_id)
            || self.integrity_checks.is_running(task_id)
            || self.file_hash_jobs.is_running(task_id)
            || self.edit_jobs.is_running(task_id)
            || self
                .db
                .get_config(&bt_move::journal_key(task_id))
                .await?
                .is_some()
        {
            return Err(BtTaskOpError::StateConflict("the file is busy".into()));
        }
        self.db
            .replacement_guard()
            .await
            .map_err(|e| BtTaskOpError::StateConflict(e.to_string()))?;
        let restart = self.runs.active(task_id);
        if restart {
            self.pause_task_for_reconnect(task_id).await;
            let deadline = tokio::time::Instant::now() + super::DELETE_HANDLE_WAIT;
            match self.runs.join_for_deletion(task_id, deadline).await {
                Ok(Some(_)) => {
                    self.task_limiters.remove(task_id);
                }
                _ => {
                    return Err(BtTaskOpError::StateConflict(
                        "waiting for the BT writer to stop".into(),
                    ));
                }
            }
        }
        let result = self
            .rename_stopped(&task, index, from, to, renames_text, next_table)
            .await;
        if restart {
            if self
                .db
                .get_config(&bt_move::journal_key(task_id))
                .await?
                .is_none()
            {
                self.resume_task_inner(task_id).await;
            } else {
                self.abandon_reconnect_resume(task_id).await;
            }
        }
        result
    }

    async fn rename_layout(
        &self,
        task: &TaskInfo,
        index: u32,
        path: &str,
        raw: &str,
    ) -> Result<(String, String, String), BtTaskOpError> {
        let mut table = parse_rename_table(raw);
        if format_rename_table(&table) != raw {
            return Err(BtTaskOpError::StateConflict(
                "invalid stored torrent layout".into(),
            ));
        }
        let layout = self.stored_bt_layout(task).await?.ok_or_else(|| {
            BtTaskOpError::StateConflict("the torrent metadata is not known yet".into())
        })?;
        let current = with_renames(&layout.files, &table);
        let to = normalize_rename(&current, index, path, cfg!(windows))?;
        let slot = usize::try_from(index)
            .map_err(|_| BtTaskOpError::InvalidArgument("invalid index".into()))?;
        let from = current
            .get(slot)
            .ok_or(BtTaskOpError::NotFound)?
            .path
            .clone();
        if layout.files.get(slot).is_some_and(|f| f.path == to) {
            table.remove(&index);
        } else {
            table.insert(index, to.clone());
        }
        Ok((from, to, format_rename_table(&table)))
    }

    async fn rename_stopped(
        &self,
        task: &TaskInfo,
        index: u32,
        from: String,
        to: String,
        old: String,
        next: String,
    ) -> Result<(), BtTaskOpError> {
        let id = &task.task_id;
        let _publication = self
            .db
            .try_lock_reuse_publication()
            .ok_or_else(|| BtTaskOpError::StateConflict("file operations are busy".into()))?;
        let stage = bt_downloader::bt_stage_dir(&task.save_dir, id);
        if self.db.is_bt_move_path(&stage).await {
            return Err(BtTaskOpError::StateConflict(
                "the file is being moved".into(),
            ));
        }
        if let Some(bt) = &self.bt_session {
            bt.detach_for_rename(id).await?;
        }
        let fence = self.db.bt_move_fence(id).await?;
        if fence.completed || fence.renames != old || fence.directory != task.save_dir {
            return Err(BtTaskOpError::StateConflict(
                "torrent layout changed".into(),
            ));
        }
        let guard = self
            .db
            .replacement_guard()
            .await
            .map_err(|e| BtTaskOpError::StateConflict(e.to_string()))?;
        let unstarted = task.downloaded_bytes == 0 && fence.run.is_empty();
        let intent = tokio::task::spawn_blocking(move || {
            guard.check_replacement(&stage, &stage)?;
            bt_move::RenameIntent::prepare(fence, index, from, to, next, unstarted)
        })
        .await
        .map_err(|e| BtTaskOpError::Operation(e.to_string()))?
        .map_err(|e| {
            if e.kind() == std::io::ErrorKind::AlreadyExists {
                BtTaskOpError::Conflict(e.to_string())
            } else {
                BtTaskOpError::Operation(e.to_string())
            }
        })?;
        let text =
            serde_json::to_string(&intent).map_err(|e| BtTaskOpError::Operation(e.to_string()))?;
        self.db
            .advance_bt_move(&intent.fence, None, None, Some(&text))
            .await?;
        self.finish_rename(intent, &text).await
    }

    async fn finish_rename(
        &self,
        intent: bt_move::RenameIntent,
        raw: &str,
    ) -> Result<(), BtTaskOpError> {
        let guard = self
            .db
            .replacement_guard()
            .await
            .map_err(|e| BtTaskOpError::StateConflict(e.to_string()))?;
        let intent = tokio::task::spawn_blocking(move || -> std::io::Result<_> {
            let root = bt_downloader::bt_stage_dir(&intent.fence.directory, &intent.fence.task);
            guard.check_replacement(&root, &root)?;
            intent.install()?;
            Ok(intent)
        })
        .await
        .map_err(|e| BtTaskOpError::Operation(e.to_string()))?
        .map_err(|e| BtTaskOpError::Operation(e.to_string()))?;
        let mut after = intent.fence.clone();
        after.renames = intent.next_table;
        after.revision = after
            .revision
            .checked_add(1)
            .ok_or_else(|| BtTaskOpError::StateConflict("revision exhausted".into()))?;
        if let Err(error) = self
            .db
            .advance_bt_move(&intent.fence, Some(&after), Some(raw), None)
            .await
            && self.db.bt_move_fence(&after.task).await? != after
        {
            return Err(error.into());
        }
        if let Some(bt) = &self.bt_session {
            bt.register_file_renames(
                &after.task,
                session_renames(&parse_rename_table(&after.renames)),
            )
            .await;
        }
        Ok(())
    }

    async fn replay_rename(&self, task: &TaskInfo, raw: &str) -> Result<(), BtTaskOpError> {
        let intent: bt_move::RenameIntent =
            serde_json::from_str(raw).map_err(|e| BtTaskOpError::StateConflict(e.to_string()))?;
        if self.db.bt_move_fence(&task.task_id).await? != intent.fence || intent.fence.completed {
            return Err(BtTaskOpError::StateConflict("stale rename intent".into()));
        }
        let (from, to, next) = self
            .rename_layout(task, intent.index, &intent.to_member, &intent.fence.renames)
            .await?;
        if from != intent.from_member || to != intent.to_member || next != intent.next_table {
            return Err(BtTaskOpError::StateConflict(
                "rename intent no longer matches layout".into(),
            ));
        }
        self.finish_rename(intent, raw).await
    }

    /// 强制重新校验未完成的 BT 任务：丢弃已有进度记录，按 staging 里的数据全量重新校验，
    /// 之后回到原状态。下载中的任务在会话里当场校验（随后继续下载缺的部分）；暂停 / 出错的
    /// 任务以暂停态校验，结束后把新进度落库并广播，仍停在暂停。
    ///
    /// # Errors
    /// 任务不存在 / 不是 BT 任务（`NotFound`）；已完成（改用完整性校验）、尚未开始、正在
    /// 收尾 / 搬移、文件选择未确认或还没有元数据（`StateConflict`）；同一种子已由别的任务加入
    /// 会话（`Conflict`）；加入会话失败（`Operation`）。
    pub async fn recheck_bt_task(&mut self, task_id: &str) -> Result<(), BtTaskOpError> {
        let task = self.load_bt_task_for_op(task_id).await?;
        if self
            .db
            .get_config(&bt_move::journal_key(task_id))
            .await?
            .is_some()
        {
            return Err(BtTaskOpError::StateConflict(
                "pending BT storage operation".into(),
            ));
        }
        match task.status {
            1 | 2 | 4 => {}
            3 => {
                return Err(BtTaskOpError::StateConflict(
                    "the download has already completed; use the integrity check instead"
                        .to_owned(),
                ));
            }
            _ => {
                return Err(BtTaskOpError::StateConflict(
                    "the download has not started yet".to_owned(),
                ));
            }
        }
        let selection = self
            .db
            .load_bt_selected_files(task_id)
            .await?
            .ok_or_else(|| {
                BtTaskOpError::StateConflict(
                    "the files to download have not been chosen yet".to_owned(),
                )
            })?;
        if self.bt_session.is_none() {
            self.ensure_bt_session()
                .await
                .map_err(|error| BtTaskOpError::Operation(error.to_string()))?;
        }
        let bt = self.bt_session.clone().ok_or_else(|| {
            BtTaskOpError::Operation("the BitTorrent session is not available".to_owned())
        })?;
        let running = self.runs.active(task_id);
        if let Some(handle) = bt.cached_handle(task_id).await {
            let in_error = matches!(handle.stats().state, librqbit::TorrentStatsState::Error);
            if running && !in_error && !handle.is_paused() {
                // 下载循环继续上报校验与之后的下载进度。
                bt.force_recheck(task_id).await?;
                log_info!("[manager] BT task {} rechecking while running", task_id);
                return Ok(());
            }
            if running {
                return Err(BtTaskOpError::StateConflict(
                    "the task is starting; try again in a moment".to_owned(),
                ));
            }
            if handle.is_paused() && !in_error {
                let handle = bt.force_recheck(task_id).await?;
                self.watch_offline_check(&bt, handle, task_id);
                log_info!("[manager] BT task {} rechecking while paused", task_id);
                return Ok(());
            }
            // 出错的句柄：摘掉后按下面的离线路径以暂停态重新加入并校验。
            bt.evict(task_id, false)
                .await
                .map_err(|error| BtTaskOpError::Operation(error.to_string()))?;
        } else if running {
            return Err(BtTaskOpError::StateConflict(
                "the torrent metadata is not known yet".to_owned(),
            ));
        }
        let source = self.bt_check_source(&task, &bt).await?;
        let only_files = (!selection.is_empty()).then(|| {
            selection
                .iter()
                .filter_map(|index| usize::try_from(*index).ok())
                .collect::<Vec<_>>()
        });
        let options = self.register_bt_download(&bt, &task).await;
        bt_downloader::recover_flat_completion(&self.db, task_id, &task.save_dir)
            .await
            .map_err(|error| BtTaskOpError::Operation(error.to_string()))?;
        let stage = bt_downloader::bt_stage_dir(&task.save_dir, task_id);
        let handle = bt
            .add_paused_for_check(
                task_id,
                &source,
                &stage,
                only_files,
                options.upload_limit_bps,
            )
            .await?;
        // 校验中的暂停任务也算 BT 活动：不让空闲回收把会话连同校验一起释放。
        self.bt_paused_idle_since = None;
        self.watch_offline_check(&bt, handle, task_id);
        log_info!("[manager] BT task {} rechecking offline", task_id);
        Ok(())
    }

    /// 不在会话里的任务的种子字节（离线校验要靠它加入会话）：.torrent 建的任务取库里的，
    /// 磁力任务取会话目录缓存的 `{info_hash}.torrent`（须与任务一致）。
    async fn bt_check_source(
        &self,
        task: &TaskInfo,
        bt: &SharedBtSession,
    ) -> Result<TorrentSource, BtTaskOpError> {
        let not_known =
            || BtTaskOpError::StateConflict("the torrent metadata is not known yet".to_owned());
        if !is_magnet(&task.url) {
            let bytes = self
                .db
                .load_torrent_file_bytes(&task.task_id)
                .await?
                .filter(|bytes| !bytes.is_empty())
                .ok_or_else(not_known)?;
            return Ok(TorrentSource::TorrentFileBytes(bytes));
        }
        let expected = TorrentSource::Magnet(task.url.clone())
            .info_hash_hex()
            .ok_or_else(not_known)?;
        let bytes = match tokio::fs::read(bt.torrent_path(&expected)).await {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Err(not_known());
            }
            Err(error) => {
                return Err(BtTaskOpError::Operation(format!(
                    "failed to read the cached torrent: {error}"
                )));
            }
        };
        let matches = librqbit::torrent_from_bytes(&bytes)
            .is_ok_and(|parsed| parsed.info_hash.as_string().eq_ignore_ascii_case(&expected));
        if !matches {
            return Err(not_known());
        }
        Ok(TorrentSource::TorrentFileBytes(bytes))
    }

    /// 等暂停态的校验结束，把校验出的进度落库并广播任务行（暂停的任务没有下载循环替它上报）。
    fn watch_offline_check(&self, bt: &Arc<SharedBtSession>, handle: BtHandle, task_id: &str) {
        let db = self.db.clone();
        let sink = self.sink.clone();
        let task_id = task_id.to_owned();
        bt.runtime_handle().spawn(async move {
            if let Err(error) = handle.wait_until_initialized().await {
                log_warn!(
                    "[BT] task={} recheck ended with an error: {error:#}",
                    task_id
                );
            }
            let stats = handle.stats();
            let checked = i64::try_from(stats.progress_bytes).unwrap_or(i64::MAX);
            if let Err(error) = db.update_task_progress(&task_id, checked).await {
                crate::logger::report_error("BT", "persist recheck progress", &error);
            }
            log_info!(
                "[BT] task={} recheck finished: {} / {} bytes",
                task_id,
                stats.progress_bytes,
                stats.total_bytes
            );
            bt_downloader::publish_bt_location(&db, sink.as_ref(), &task_id).await;
        });
    }

    /// 开始把 BT 任务的数据移动到 `save_dir`（`daemon.task.moveStorage`）。`resume_after` 首次
    /// 调用传 `false`，收到 [`BtMoveStart::Wait`] 后原样带回。
    ///
    /// 下载中的任务先暂停，等下载循环退出（返回 `Wait`）；做种中的先停止做种。随后把任务摘出
    /// BT 会话、写下搬移日志，返回在 actor 之外执行的作业。目标与当前目录相同为 `Unchanged`。
    ///
    /// # Errors
    /// 任务不存在 / 不是 BT 任务（`NotFound`）；尚未开始、正在收尾 / 校验 / 搬移，或上一次搬移
    /// 到别处还没完成（`StateConflict`）；目标为空、不是绝对路径或落在任务自己的数据里面
    /// （`InvalidArgument`）；目标目录里已有同名条目（`Conflict`）；建目录 / 摘出会话失败
    /// （`Operation`）。
    pub async fn begin_bt_move(
        &mut self,
        task_id: &str,
        save_dir: &str,
        resume_after: bool,
    ) -> Result<BtMoveStart, BtTaskOpError> {
        let started = self
            .begin_bt_move_inner(task_id, save_dir, resume_after, |to| {
                prepare_move_destination(
                    to,
                    #[cfg(not(windows))]
                    crate::bt_durability::sync_dir,
                )
            })
            .await;
        // 为这次搬移暂停的下载，搬移没开始就恢复原状。
        if resume_after && matches!(started, Ok(BtMoveStart::Unchanged) | Err(_)) {
            self.resume_task_inner(task_id).await;
        }
        started
    }

    async fn begin_bt_move_inner(
        &mut self,
        task_id: &str,
        save_dir: &str,
        resume_after: bool,
        prepare_destination: SyncDir,
    ) -> Result<BtMoveStart, BtTaskOpError> {
        let task = self.load_bt_task_for_op(task_id).await?;
        let to = bt_downloader::normalize_save_dir(save_dir);
        if to.is_empty() {
            return Err(BtTaskOpError::InvalidArgument(
                "the destination folder is empty".to_owned(),
            ));
        }
        if !Path::new(&to).is_absolute() {
            return Err(BtTaskOpError::InvalidArgument(
                "the destination folder must be an absolute path".to_owned(),
            ));
        }
        if self
            .db
            .get_config(&crate::task_edit::storage::MovePlan::journal_key(task_id))
            .await?
            .is_some()
        {
            return Err(BtTaskOpError::StateConflict(
                "a previous Properties relocation has not finished".to_owned(),
            ));
        }
        let key = bt_move::journal_key(task_id);
        if let Some(text) = self.db.get_config(&key).await? {
            let journal =
                bound_journal(&text, &task.save_dir).map_err(BtTaskOpError::StateConflict)?;
            // 上一次搬移没做完（数据分散在两处）：只能接着搬到原定的目标。
            if bt_downloader::save_dirs_differ(&journal.to, &to).await {
                return Err(BtTaskOpError::StateConflict(format!(
                    "a previous move to '{}' has not finished; move the task there first",
                    journal.to
                )));
            }
            let guard = self.begin_move_guard(task_id)?;
            log_info!(
                "[manager] BT task {} finishing an interrupted move to {}",
                task_id,
                journal.to
            );
            return Ok(BtMoveStart::Started(move_job(
                self.db.clone(),
                task_id.to_owned(),
                journal,
                resume_after,
                guard,
                true,
            )));
        }
        if !bt_downloader::save_dirs_differ(&task.save_dir, &to).await {
            return Ok(BtMoveStart::Unchanged);
        }
        if !matches!(task.status, 1..=4) {
            return Err(BtTaskOpError::StateConflict(
                "the download has not started yet".to_owned(),
            ));
        }
        if let Some(bt) = &self.bt_session
            && (bt.is_finishing(task_id) || bt.is_reseeding(task_id))
        {
            return Err(BtTaskOpError::StateConflict(
                "the task is busy finishing or checking its data".to_owned(),
            ));
        }
        if self.integrity_checks.is_running(task_id) || self.file_hash_jobs.is_running(task_id) {
            return Err(BtTaskOpError::StateConflict(
                "a check of the task's files is running".to_owned(),
            ));
        }
        // 目标检查在暂停之前：被拒的搬移不打断下载。
        self.db
            .hold_destinations([task.save_dir.as_str(), to.as_str()])
            .await?;
        let from = PathBuf::from(&task.save_dir);
        let to_path = PathBuf::from(&to);
        let (names, _) = self.bt_move_names(&task, false).await?;
        check_linked_sources(&self.db, &from, &names).await?;
        self.check_bt_move_target(&from, &to_path, &names).await?;
        if !names.is_empty() {
            self.db
                .replacement_guard()
                .await
                .map_err(|e| BtTaskOpError::StateConflict(e.to_string()))?;
        }
        // 下载中 / 排队中：先静默暂停，等下载循环退出（它的 TaskDone 结束暂停流程）。
        let queued = self.pending_queue.iter().any(|q| q.task_id == task_id);
        if self.runs.active(task_id) || queued {
            self.pause_task_silent(task_id).await;
            return Ok(BtMoveStart::Wait { resume_after: true });
        }
        if self.runs.flushing(task_id) {
            return Ok(BtMoveStart::Wait { resume_after });
        }

        // 下载循环已退出：此刻的条目才是最终要搬的，再查一遍后建目标目录。
        let (names, track_flat) = self.bt_move_names(&task, true).await?;
        check_linked_sources(&self.db, &from, &names).await?;
        self.check_bt_move_target(&from, &to_path, &names).await?;
        self.db
            .hold_destinations([task.save_dir.as_str(), to.as_str()])
            .await?;
        tokio::task::spawn_blocking(move || {
            #[cfg(windows)]
            if !track_flat {
                // The legacy mover does not use NTFS flat-publication
                // receipts. Keep ordinary folder creation on its path.
                return std::fs::create_dir_all(&to_path);
            }
            prepare_destination(&to_path)
        })
        .await
        .map_err(|error| {
            BtTaskOpError::Operation(format!("cannot prepare destination folder '{to}': {error}"))
        })?
        .map_err(|error| {
            BtTaskOpError::Operation(format!("cannot prepare destination folder '{to}': {error}"))
        })?;

        let guard = self.begin_move_guard(task_id)?;
        let reseed = task.status == 3
            && (task.seeding_status == SEEDING_STATUS_ACTIVE
                || task.seeding_status == SEEDING_STATUS_QUEUED);
        if let Some(bt) = self.bt_session.clone() {
            // 先摘出会话（失败时做种照旧），再注销做种者。
            bt.evict(task_id, true)
                .await
                .map_err(|error| BtTaskOpError::Operation(error.to_string()))?;
            if reseed {
                if let Some(seed) = bt.unregister_seeder(task_id).await
                    && let Err(error) = self
                        .db
                        .set_task_seeding_time(task_id, seed.seed_time_secs)
                        .await
                {
                    crate::logger::report_error("download-manager", "persist seeding time", &error);
                }
                // 让出的做种槽位立即给排队中的下一个。
                self.reconcile_seeding_slots().await;
            }
        }
        if reseed {
            self.db
                .update_task_seeding_status(task_id, SEEDING_STATUS_QUEUED, MOVING_MESSAGE)
                .await?;
            self.emit_progress_from_db(task_id, 3, SEEDING_STATUS_QUEUED, MOVING_MESSAGE, 0)
                .await;
        }
        let journal = MoveJournal {
            from: task.save_dir.clone(),
            to,
            names,
            reseed,
            track_flat: Some(track_flat),
        };
        let stage = format!("{}{task_id}", bt_downloader::BT_STAGE_PREFIX);
        if !journal.names.is_empty() && (!track_flat || journal.names.contains(&stage)) {
            let fence = self.db.bt_move_fence(task_id).await?;
            let staged = if fence.completed {
                Vec::new()
            } else if track_flat {
                let flat =
                    bt_downloader::FlatCompletionPaths::decode(task_id, fence.flat.as_deref())?
                        .ok_or_else(|| {
                            BtTaskOpError::StateConflict("missing flat completion journal".into())
                        })?;
                let mut paths = flat
                    .staged_names(Path::new(&stage))
                    .map_err(|e| BtTaskOpError::Operation(e.to_string()))?;
                paths.extend(
                    journal
                        .names
                        .iter()
                        .filter(|name| **name != stage)
                        .map(PathBuf::from),
                );
                paths
            } else {
                let layout = self.stored_bt_layout(&task).await?.ok_or_else(|| {
                    BtTaskOpError::StateConflict("missing torrent metadata".into())
                })?;
                let renamed = with_renames(&layout.files, &parse_rename_table(&fence.renames));
                let selected = self
                    .db
                    .load_bt_selected_files(task_id)
                    .await?
                    .ok_or_else(|| {
                        BtTaskOpError::StateConflict("unconfirmed torrent selection".into())
                    })?;
                renamed
                    .into_iter()
                    .enumerate()
                    .filter(|(i, file)| {
                        !file.padding
                            && (selected.is_empty()
                                || i32::try_from(*i)
                                    .is_ok_and(|index| selected.binary_search(&index).is_ok()))
                    })
                    .map(|(_, file)| Path::new(&stage).join(file.path))
                    .collect()
            };
            prepare_members(&self.db, &journal, fence, staged)
                .await
                .map_err(BtTaskOpError::Operation)?;
        } else {
            self.db.set_config_durable(&key, &journal.encode()).await?;
        }
        log_info!(
            "[manager] BT task {} moving {:?} from {} to {}",
            task_id,
            journal.names,
            journal.from,
            journal.to
        );
        Ok(BtMoveStart::Started(move_job(
            self.db.clone(),
            task_id.to_owned(),
            journal,
            resume_after,
            guard,
            false,
        )))
    }

    async fn check_bt_move_target(
        &self,
        from: &Path,
        to: &Path,
        names: &[String],
    ) -> Result<(), BtTaskOpError> {
        let (from, to, names) = (from.to_path_buf(), to.to_path_buf(), names.to_vec());
        tokio::task::spawn_blocking(move || check_move_target(&from, &to, &names))
            .await
            .map_err(|error| {
                BtTaskOpError::Operation(format!("destination check failed: {error}"))
            })?
    }

    fn begin_move_guard(&self, task_id: &str) -> Result<TaskJobGuard, BtTaskOpError> {
        self.bt_moves.begin(task_id).ok_or_else(|| {
            BtTaskOpError::StateConflict("the task's data is already being moved".to_owned())
        })
    }

    /// 保存目录下属于任务、需要随任务搬走的顶层条目：未完成任务的 staging 目录与完成收尾
    /// 中途已落下的顶层名，已完成任务的落盘名与登记的其余产物（以及残留的 staging）。
    pub(super) async fn bt_move_names(
        &self,
        task: &TaskInfo,
        settled: bool,
    ) -> Result<(Vec<String>, bool), BtTaskOpError> {
        let stage_name = format!("{}{}", bt_downloader::BT_STAGE_PREFIX, task.task_id);
        let mut names = vec![stage_name];
        let flat = bt_downloader::FlatCompletionPaths::load(&self.db, &task.task_id).await?;
        if flat
            .as_ref()
            .is_some_and(bt_downloader::FlatCompletionPaths::deletion_pending)
        {
            return Err(BtTaskOpError::StateConflict(
                "finish the interrupted file deletion before changing the save directory"
                    .to_owned(),
            ));
        }
        let flat_paths = if task.status == 3 {
            names.push(task.file_name.clone());
            names.extend(self.db.load_task_artifacts(&task.task_id).await?);
            None
        } else {
            if flat
                .as_ref()
                .is_some_and(bt_downloader::FlatCompletionPaths::relocation_pending)
            {
                return Err(BtTaskOpError::StateConflict(
                    "finish the interrupted flat move before changing the save directory"
                        .to_owned(),
                ));
            }
            if flat.is_none()
                && let Some(top) = self
                    .db
                    .get_config(&format!("bt_completion_top_{}", task.task_id))
                    .await?
            {
                names.push(top);
            }
            flat
        };
        let from = PathBuf::from(&task.save_dir);
        let stage = from.join(&names[0]);
        let flat_paths = match flat_paths {
            Some(paths) if settled => Some(
                paths
                    .recover(&self.db, &task.task_id, from.clone(), stage.clone())
                    .await
                    .map_err(|error| BtTaskOpError::Operation(error.to_string()))?,
            ),
            paths => paths,
        };
        tokio::task::spawn_blocking(move || {
            let track_flat = flat_paths.is_some();
            if let Some(mut paths) = flat_paths {
                if !settled {
                    paths.reconcile(&from, &stage)?;
                }
                names.extend(paths.moved_names(&from)?);
            }
            let mut seen = std::collections::HashSet::new();
            names.retain(|name| {
                is_safe_file_name(name)
                    && seen.insert(name.clone())
                    && std::fs::symlink_metadata(from.join(name)).is_ok()
            });
            Ok::<_, std::io::Error>((names, track_flat))
        })
        .await
        .map_err(|error| BtTaskOpError::Operation(format!("listing task data failed: {error}")))?
        .map_err(|error| BtTaskOpError::Operation(format!("checking task data failed: {error}")))
    }

    /// 把搬移作业的结果落库，并恢复任务原来的运行状态：成功则在新位置，失败（已回滚）则在
    /// 旧位置。数据分散在两处（回滚也失败）时任务标为出错，日志保留到下次启动接着搬。
    ///
    /// # Errors
    /// 搬移失败（`Operation`），或新位置落库失败（`Operation`，日志保留，下次启动补齐）。
    pub async fn finish_bt_move(&mut self, outcome: BtMoveOutcome) -> Result<(), BtTaskOpError> {
        let BtMoveOutcome {
            task_id,
            journal,
            resume_after,
            result,
            guard,
        } = outcome;
        let key = bt_move::journal_key(&task_id);
        let Some(task) = self.db.load_task_by_id(&task_id).await? else {
            if let Err(error) = self.db.delete_config(&key).await {
                crate::logger::report_warning("download-manager", "drop move journal", &error);
            }
            return Ok(());
        };
        let (result, restore) = match result {
            Ok((moved, _paths)) => {
                if let Err(error) = commit_move_journal(&self.db, &task_id, &journal, true).await {
                    drop(guard);
                    return Err(BtTaskOpError::Operation(format!(
                        "the data was moved but the new location could not be saved ({error:#}); it is saved on the next start"
                    )));
                }
                log_info!(
                    "[manager] BT task {} moved {} item(s) to {}",
                    task_id,
                    moved,
                    journal.to
                );
                (Ok(()), true)
            }
            Err(MoveError::RolledBack(message)) => {
                log_warn!(
                    "[manager] BT task {} move rolled back: {}",
                    task_id,
                    message
                );
                commit_move_journal(&self.db, &task_id, &journal, false).await?;
                (Err(BtTaskOpError::Operation(message)), true)
            }
            Err(MoveError::Conflict(name)) => {
                commit_move_journal(&self.db, &task_id, &journal, false).await?;
                (
                    Err(BtTaskOpError::Conflict(format!(
                        "'{name}' already exists in the destination folder"
                    ))),
                    true,
                )
            }
            Err(MoveError::Split(message)) => {
                crate::log_error!(
                    "[manager] BT task {} move left data split: {}",
                    task_id,
                    message
                );
                let marked = record_move_error(&self.db, &task_id, task.status, &message).await;
                if let Err(error) = marked {
                    crate::logger::report_error("download-manager", "persist task state", &error);
                }
                (Err(BtTaskOpError::Operation(message)), false)
            }
        };
        drop(guard);
        bt_downloader::publish_bt_location(&self.db, self.sink.as_ref(), &task_id).await;
        if restore {
            self.restore_after_move(&task_id, journal.reseed, resume_after)
                .await;
        }
        result
    }

    /// 搬移结束后回到原状态：做种中的重新挂载做种，下载中的继续下载。
    pub(super) async fn restore_after_move(
        &mut self,
        task_id: &str,
        reseed: bool,
        resume_after: bool,
    ) {
        if reseed {
            let mut task = match self.db.load_task_by_id(task_id).await {
                Ok(Some(task)) => task,
                Ok(None) => return,
                Err(error) => {
                    crate::logger::report_error("download-manager", "reload moved task", &error);
                    return;
                }
            };
            // 挂载失败时回落到「已停止」并附原因，而不是停在「移动中」。
            let stopped = SeedingStopReason::UserStopped;
            task.seeding_status = stopped.as_i32();
            task.seeding_message = stopped.message().to_owned();
            if self.bt_session.is_none()
                && let Err(error) = self.ensure_bt_session().await
            {
                log_warn!(
                    "[manager] BT task {} cannot seed after the move: {}",
                    task_id,
                    error
                );
                if let Err(error) = self
                    .db
                    .update_task_seeding_status(task_id, stopped.as_i32(), stopped.message())
                    .await
                {
                    crate::logger::report_error("download-manager", "persist task state", &error);
                }
                self.emit_progress_from_db(task_id, 3, stopped.as_i32(), stopped.message(), 0)
                    .await;
                // 停止原因已落库：进宽限后清理，立即模式不必等下一次完成或重扫。
                self.hold_retention_grace([task_id]);
                self.purge_after_seeding_stopped().await;
                return;
            }
            if let Some(bt) = self.bt_session.clone()
                && matches!(
                    self.spawn_reseed_from_disk(bt, &task).await,
                    ReseedStart::DecidedStop
                )
            {
                // 没有种子字节，不再做种：同样进宽限后清理。
                self.hold_retention_grace([task_id]);
                self.purge_after_seeding_stopped().await;
            }
        } else if resume_after {
            self.resume_task_inner(task_id).await;
        }
    }

    /// 启动时把上次中断的 BT 数据搬移做完（见 [`crate::bt_move`]），须在扫描 staging 与续种
    /// 之前调用。做不完的保留日志，任务标为出错。
    pub(super) async fn recover_bt_moves(&self) -> Result<(), crate::db::DbError> {
        let journals = self
            .db
            .list_config_with_prefix(bt_move::JOURNAL_PREFIX)
            .await?;
        for (key, text) in journals {
            let Some(task_id) = key.strip_prefix(bt_move::JOURNAL_PREFIX) else {
                continue;
            };
            let Some(task) = self.db.load_task_by_id(task_id).await? else {
                log_warn!("[manager] retaining orphan BT move journal for {task_id}");
                continue;
            };
            if bt_move::CompletionBatch::recognizes(&text) {
                if let Err(error) =
                    bt_move::CompletionBatch::settle(&self.db, task_id, &task.save_dir, &text).await
                {
                    log_warn!(
                        "[manager] retaining unresolved BT completion for {task_id}: {error}"
                    );
                }
                continue;
            }
            if is_rename_intent(&text) {
                if let Err(error) = self.replay_rename(&task, &text).await {
                    log_warn!("[manager] retaining unresolved BT rename for {task_id}: {error}");
                }
                continue;
            }
            let journal =
                bound_journal(&text, &task.save_dir).map_err(crate::db::DbError::InvalidConfig)?;
            let result = execute_move(&self.db, task_id, &journal, true, None).await;
            match result {
                Ok((moved, _paths)) => {
                    if let Err(error) = commit_move_journal(&self.db, task_id, &journal, true).await
                    {
                        crate::logger::report_error("download-manager", "save moved task", &error);
                        continue;
                    }
                    log_info!(
                        "[manager] startup: finished moving BT task {} to {} ({} item(s))",
                        task_id,
                        journal.to,
                        moved
                    );
                }
                Err(error) => {
                    let message = format!(
                        "moving the data to '{}' did not finish: {error}",
                        journal.to
                    );
                    log_warn!("[manager] startup: BT task {} {}", task_id, message);
                    if task.status != 3
                        && let Err(error) =
                            record_move_error(&self.db, task_id, task.status, &message).await
                    {
                        crate::logger::report_error(
                            "download-manager",
                            "persist task state",
                            &error,
                        );
                    }
                }
            }
        }
        recover_move_marker_cleanups(&self.db).await;
        #[cfg(windows)]
        bt_downloader::recover_flat_output_cleanups(&self.db).await;
        Ok(())
    }
}

/// librqbit 的重命名表：落库表的下标与 `/` 分隔路径转成 `usize` 与 `PathBuf`。
pub(super) fn session_renames(
    table: &std::collections::BTreeMap<u32, String>,
) -> std::collections::BTreeMap<usize, PathBuf> {
    table
        .iter()
        .filter_map(|(index, path)| Some((usize::try_from(*index).ok()?, PathBuf::from(path))))
        .collect()
}

// The original envelope stays readable by no-BT builds for both path reservations.
#[derive(serde::Serialize, serde::Deserialize)]
struct MemberLedger<T> {
    #[serde(flatten)]
    journal: MoveJournal,
    fence: crate::db::BtMoveFence,
    committed: bool,
    transfer: T,
}

type Ledger = MemberLedger<bt_move::MemberMove>;

async fn record_move_error(
    db: &Db,
    id: &str,
    status: i32,
    message: &str,
) -> Result<(), crate::db::DbError> {
    let Some(raw) = db.get_config(&bt_move::journal_key(id)).await? else {
        return Ok(());
    };
    if let Some(mut ledger) = decode_members(&raw).map_err(crate::db::DbError::InvalidConfig)? {
        if ledger.fence.task != id {
            return Err(crate::db::DbError::InvalidConfig("foreign BT move".into()));
        }
        let before = ledger.fence.clone();
        return db
            .record_bt_move_failure(&before, &raw, message, |after| {
                ledger.fence = after;
                serde_json::to_string(&ledger)
            })
            .await;
    }
    if status == 3 {
        db.update_task_seeding_status(id, SeedingStopReason::UserStopped.as_i32(), message)
            .await
    } else {
        db.update_task_status(id, 4, message).await
    }
}

fn decode_members(text: &str) -> Result<Option<Ledger>, String> {
    #[derive(serde::Deserialize)]
    struct Format {
        transfer: Option<serde::de::IgnoredAny>,
    }
    if serde_json::from_str::<Format>(text)
        .map_err(|e| e.to_string())?
        .transfer
        .is_none()
    {
        return Ok(None);
    }
    let ledger: Ledger = serde_json::from_str(text).map_err(|e| e.to_string())?;
    let j = &ledger.journal;
    if ledger.transfer.roots() != (Path::new(&j.from), Path::new(&j.to))
        || &ledger.fence.directory != (if ledger.committed { &j.to } else { &j.from })
        || ledger
            .transfer
            .sources()
            .any(|(path, _)| !j.names.iter().any(|name| path.starts_with(name)))
    {
        return Err("invalid BT member roots".into());
    }
    Ok(Some(ledger))
}

async fn prepare_members(
    db: &Db,
    journal: &MoveJournal,
    fence: crate::db::BtMoveFence,
    staged: Vec<PathBuf>,
) -> Result<(), String> {
    let journal = journal.clone();
    let guard = db.replacement_guard().await.map_err(|e| e.to_string())?;
    let (fence, text) = tokio::task::spawn_blocking(move || -> std::io::Result<_> {
        let from = Path::new(&journal.from);
        let to = Path::new(&journal.to);
        if fence.directory != journal.from || journal.names.iter().any(|n| !is_safe_file_name(n)) {
            return Err(std::io::Error::other("invalid BT member roots"));
        }
        for name in &journal.names {
            guard.check_replacement(&from.join(name), &to.join(name))?;
        }
        let delivered = if fence.completed {
            fence.delivered_files()?
        } else {
            Vec::new()
        };
        let paths = if fence.completed {
            delivered.iter().map(|(_, p, _)| p.clone()).collect()
        } else {
            let mut present = Vec::new();
            for path in staged {
                if path
                    .components()
                    .any(|c| !matches!(c, std::path::Component::Normal(_)))
                {
                    return Err(std::io::ErrorKind::InvalidInput.into());
                }
                if from.join(&path).try_exists()? {
                    present.push(path);
                }
            }
            present
        };
        if paths.is_empty()
            || paths
                .iter()
                .any(|path| !journal.names.iter().any(|n| path.starts_with(n)))
        {
            return Err(std::io::Error::other("no verified torrent members"));
        }
        let transfer = bt_move::MemberMove::prepare(from, to, paths)?;
        if fence.completed
            && !transfer
                .sources()
                .eq(delivered.iter().map(|(_, p, v)| (p.as_path(), v)))
        {
            return Err(std::io::Error::other("published torrent member changed"));
        }
        let text = serde_json::to_string(&MemberLedger {
            journal,
            fence: fence.clone(),
            committed: false,
            transfer,
        })?;
        Ok((fence, text))
    })
    .await
    .map_err(|e| e.to_string())?
    .map_err(|e| e.to_string())?;
    db.advance_bt_move(&fence, None, None, Some(&text))
        .await
        .map_err(|e| e.to_string())
}

async fn drive_members(
    db: &Db,
    task: &str,
    journal: &MoveJournal,
    mut ledger: Ledger,
    mut raw: String,
    job: Option<Arc<TaskJobGuard>>,
) -> Result<usize, String> {
    if ledger.fence.task != task
        || ledger.journal != *journal
        || db.bt_move_fence(task).await.map_err(|e| e.to_string())? != ledger.fence
    {
        return Err("BT layout changed".into());
    }
    let guard = db.replacement_guard().await.map_err(|e| e.to_string())?;
    let runtime = tokio::runtime::Handle::current();
    let db = db.clone();
    tokio::task::spawn_blocking(move || -> std::io::Result<usize> {
        let _job = job;
        let check = || {
            let j = &ledger.journal;
            for name in &j.names {
                guard.check_replacement(
                    &Path::new(&j.from).join(name),
                    &Path::new(&j.to).join(name),
                )?;
            }
            Ok::<_, std::io::Error>(())
        };
        check()?;
        if !ledger.committed {
            let mut flat = if ledger.journal.track_flat == Some(true) {
                let flat = bt_downloader::FlatCompletionPaths::decode(
                    &ledger.fence.task,
                    ledger.fence.flat.as_deref(),
                )
                .map_err(std::io::Error::other)?
                .ok_or_else(|| std::io::Error::other("missing flat move binding"))?;
                let owned = flat.moved_names(Path::new(&ledger.journal.from))?;
                ledger.transfer.retain_publications(&owned)?;
                Some(flat)
            } else {
                None
            };
            let mut save = |transfer: &bt_move::MemberMove| {
                check()?;
                let next = serde_json::to_string(&MemberLedger {
                    journal: ledger.journal.clone(),
                    fence: ledger.fence.clone(),
                    committed: false,
                    transfer,
                })?;
                runtime
                    .block_on(db.advance_bt_move(&ledger.fence, None, Some(&raw), Some(&next)))
                    .map_err(std::io::Error::other)?;
                raw = next;
                Ok(())
            };
            ledger.transfer.install(&mut save)?;
            check()?;
            ledger.transfer.verify()?;
            let destinations = ledger.transfer.destinations()?;
            if let Some(flat) = &mut flat {
                flat.rebind_moved_files(Path::new(&ledger.journal.to), &destinations)?;
            }
            let mut next = ledger.fence.relocated(&ledger.journal.to, destinations)?;
            if let Some(flat) = flat {
                next.flat = Some(flat.encode()?);
            }
            let decided = serde_json::to_string(&MemberLedger {
                journal: ledger.journal.clone(),
                fence: next.clone(),
                committed: true,
                transfer: &ledger.transfer,
            })?;
            runtime
                .block_on(db.advance_bt_move(
                    &ledger.fence,
                    Some(&next),
                    Some(&raw),
                    Some(&decided),
                ))
                .map_err(std::io::Error::other)?;
            raw = decided;
            ledger.fence = next;
        }
        check()?;
        ledger.transfer.retire()?;
        runtime
            .block_on(db.advance_bt_move(&ledger.fence, None, Some(&raw), None))
            .map_err(std::io::Error::other)?;
        Ok(ledger.transfer.sources().count())
    })
    .await
    .map_err(|e| e.to_string())?
    .map_err(|e| e.to_string())
}

fn is_rename_intent(text: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(text).is_ok_and(|value| value.get("rename").is_some())
}

fn bound_journal(text: &str, original: &str) -> Result<MoveJournal, String> {
    if is_rename_intent(text) || bt_move::CompletionBatch::recognizes(text) {
        return Err("a BT file operation is awaiting recovery".into());
    }
    let journal = MoveJournal::parse(text).ok_or("invalid BT move journal")?;
    crate::category_route::validate_directory(&journal.from)?;
    crate::category_route::validate_directory(&journal.to)?;
    let decided = decode_members(text)?.is_some_and(|m| m.committed);
    if (if decided { &journal.to } else { &journal.from }) != original {
        return Err("BT move journal no longer matches the task directory".into());
    }
    Ok(journal)
}

fn move_job(
    db: Db,
    task_id: String,
    journal: MoveJournal,
    resume_after: bool,
    guard: TaskJobGuard,
    resume: bool,
) -> BtMoveJob {
    Box::pin(async move {
        let guard = Arc::new(guard);
        let result = execute_move(&db, &task_id, &journal, resume, Some(Arc::clone(&guard))).await;
        BtMoveOutcome {
            task_id,
            journal,
            resume_after,
            result,
            guard,
        }
    })
}

async fn commit_move_journal(
    db: &Db,
    task_id: &str,
    journal: &MoveJournal,
    moved: bool,
) -> Result<(), BtTaskOpError> {
    let key = bt_move::journal_key(task_id);
    let new_save_dir = moved.then_some(journal.to.as_str());
    if !journal.names.is_empty()
        && (journal.track_flat == Some(false)
            || journal
                .names
                .contains(&format!("{}{task_id}", bt_downloader::BT_STAGE_PREFIX)))
    {
        // Member moves have already committed and retired in the guarded worker.
        if !moved
            || db.get_config(&key).await?.is_some()
            || db
                .load_task_by_id(task_id)
                .await?
                .is_none_or(|task| task.save_dir != journal.to)
        {
            return Err(BtTaskOpError::StateConflict("unconfirmed BT move".into()));
        }
        return Ok(());
    }
    if journal.track_flat != Some(false)
        && let Some(mut flat) = bt_downloader::FlatCompletionPaths::load(db, task_id).await?
        && let Some((token, directories)) = flat.take_move_batch()
    {
        let cleanup_key = format!("{MOVE_CLEANUP_PREFIX}{}", uuid::Uuid::from_bytes(token));
        let cleanup = MoveMarkerCleanup {
            token,
            from: journal.from.as_str().into(),
            to: journal.to.as_str().into(),
            directories: directories.map(Some),
            removed: [false; 2],
        };
        let flat_json = flat
            .encode()
            .map_err(|error| BtTaskOpError::Operation(error.to_string()))?;
        let cleanup_json = serde_json::to_string(&cleanup)
            .map_err(|error| BtTaskOpError::Operation(error.to_string()))?;
        // The location, removal of active proof and registration for cleanup
        // must commit together. Cleanup can then stop between removals without
        // making a subsequent startup re-verify the completed move.
        db.commit_bt_move_journal(
            task_id,
            new_save_dir,
            &key,
            &[
                (
                    &bt_downloader::FlatCompletionPaths::config_key(task_id),
                    &flat_json,
                ),
                (&cleanup_key, &cleanup_json),
            ],
        )
        .await?;
        clean_move_markers(db, &cleanup_key, cleanup).await;
    } else {
        db.commit_bt_move_journal(task_id, new_save_dir, &key, &[])
            .await?;
    }
    Ok(())
}

async fn clean_move_markers(db: &Db, key: &str, cleanup: MoveMarkerCleanup<'_>) {
    if let Err(error) = db
        .hold_destinations([cleanup.from.as_ref(), cleanup.to.as_ref()])
        .await
    {
        crate::logger::report_warning("download-manager", "retain unbound move markers", &error);
        return;
    }
    let mut cleanup = MoveMarkerCleanup {
        from: cleanup.from.into_owned().into(),
        to: cleanup.to.into_owned().into(),
        token: cleanup.token,
        directories: cleanup.directories,
        removed: cleanup.removed,
    };
    let db_handle = db.clone();
    let cleanup_key = key.to_owned();
    let runtime = tokio::runtime::Handle::current();
    match tokio::task::spawn_blocking(move || {
        cleanup.clean(|cleanup, durable| {
            let text = serde_json::to_string(cleanup).map_err(std::io::Error::other)?;
            runtime
                .block_on(async {
                    if durable {
                        db_handle.set_config_durable(&cleanup_key, &text).await
                    } else {
                        db_handle.set_config(&cleanup_key, &text).await
                    }
                })
                .map_err(std::io::Error::other)
        })
    })
    .await
    {
        Ok(Ok(())) => {
            if let Err(error) = db.delete_config(key).await {
                crate::logger::report_warning(
                    "download-manager",
                    "drop move marker cleanup",
                    &error,
                );
            }
        }
        Ok(Err(error)) => {
            crate::logger::report_warning("download-manager", "clean move markers", &error);
        }
        Err(error) => {
            crate::logger::report_warning("download-manager", "join move marker cleanup", &error);
        }
    }
}

async fn recover_move_marker_cleanups(db: &Db) {
    match db.list_config_with_prefix(MOVE_CLEANUP_PREFIX).await {
        Ok(cleanups) => {
            for (key, text) in cleanups {
                match serde_json::from_str(&text) {
                    Ok(cleanup) => clean_move_markers(db, &key, cleanup).await,
                    Err(error) => crate::logger::report_warning(
                        "download-manager",
                        "read move marker cleanup",
                        &error,
                    ),
                }
            }
        }
        Err(error) => {
            crate::logger::report_warning("download-manager", "load move marker cleanups", &error);
        }
    }
}

async fn execute_move(
    db: &Db,
    task_id: &str,
    journal: &MoveJournal,
    resume: bool,
    job: Option<Arc<TaskJobGuard>>,
) -> Result<(usize, Vec<Arc<Path>>), MoveError> {
    db.hold_destinations([journal.from.as_str(), journal.to.as_str()])
        .await
        .map_err(|error| MoveError::Split(format!("BT move root unavailable: {error}")))?;
    let flat = if journal.track_flat != Some(false) || journal.names.is_empty() {
        bt_downloader::FlatCompletionPaths::load(db, task_id)
            .await
            .map_err(|error| MoveError::Split(format!("load flat completion identity: {error}")))?
    } else {
        None
    };
    if journal.track_flat == Some(true) && flat.is_none() {
        return Err(MoveError::Split(
            "the flat move's file ownership journal is missing".to_owned(),
        ));
    }
    if journal.names.is_empty() {
        if flat
            .as_ref()
            .is_none_or(|paths| !paths.relocation_pending())
        {
            return Ok((0, Vec::new()));
        }
        if journal.track_flat == Some(false) {
            return Err(MoveError::Split(
                "an interrupted flat relocation is not covered by this move journal".to_owned(),
            ));
        }
    }
    let from = PathBuf::from(&journal.from);
    let to = PathBuf::from(&journal.to);
    let paths = acquire_move_paths(db, &from, &to, &journal.names)
        .await
        .map_err(|message| {
            if resume {
                MoveError::Split(message)
            } else {
                MoveError::RolledBack(message)
            }
        })?;
    let flat = flat.filter(|_| {
        !journal
            .names
            .contains(&format!("{}{task_id}", bt_downloader::BT_STAGE_PREFIX))
    });
    let Some(mut flat) = flat else {
        let raw = db
            .get_config(&bt_move::journal_key(task_id))
            .await
            .map_err(|e| MoveError::Split(e.to_string()))?
            .ok_or_else(|| MoveError::Split("missing BT move journal".into()))?;
        let ledger = decode_members(&raw)
            .map_err(MoveError::Split)?
            .ok_or_else(|| MoveError::Split("legacy move lacks member evidence".into()))?;
        let moved = drive_members(db, task_id, journal, ledger, raw, job)
            .await
            .map_err(MoveError::Split)?;
        return Ok((moved, paths));
    };
    let stage = bt_downloader::bt_stage_dir(&journal.from, task_id);
    let names = journal.names.clone();
    let db = db.clone();
    let task_id = task_id.to_owned();
    let runtime = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || {
        // The disk worker can outlive the awaiting future. Keep the task guard
        // here, and return the path leases to guard the durable location commit.
        let _job = job;
        let directories = bt_downloader::FlatMoveDirs::read(&from, &to)
            .map_err(|error| MoveError::Split(format!("check storage directories: {error}")))?;
        let save = |paths: &bt_downloader::FlatCompletionPaths| {
            runtime
                .block_on(paths.save_durable(&db, &task_id))
                .map_err(std::io::Error::other)
        };
        let moved = bt_move::move_entries_with_flat_journal(
            &from,
            &to,
            &names,
            resume,
            bt_move::FlatMove {
                paths: &mut flat,
                stage: &stage,
                save: &save,
                #[cfg(test)]
                force_copy: false,
            },
        )?;
        if bt_downloader::FlatMoveDirs::read(&from, &to)
            .map_err(|error| MoveError::Split(format!("check storage directories: {error}")))?
            != directories
        {
            return Err(MoveError::Split(
                "the storage directories changed during the flat move".to_owned(),
            ));
        }
        Ok((moved, paths))
    })
    .await
    .map_err(|error| MoveError::Split(format!("move worker failed: {error}")))?
}

async fn acquire_move_paths(
    db: &Db,
    from: &Path,
    to: &Path,
    names: &[String],
) -> Result<Vec<Arc<Path>>, String> {
    // Lease both endpoints atomically against reuse and other mutators.
    // Unrelated paths can still publish during the disk move.
    let _publication = db
        .lock_bt_publication()
        .await
        .map_err(|error| format!("cannot check BT move aliases: {error}"))?;
    let links = References::load(db)
        .await
        .map_err(|error| format!("cannot check BT move references: {error:#}"))?;
    let paths: Vec<_> = if names.is_empty() {
        // Older journals can omit the name of a pending flat relocation.
        vec![from.to_owned(), to.to_owned()]
    } else {
        [from, to]
            .into_iter()
            .flat_map(|dir| names.iter().map(move |name| dir.join(name)))
            .collect()
    };
    db.ensure_no_path_edits(paths.iter().map(PathBuf::as_path))
        .await?;
    for path in &paths {
        if db.is_bt_move_path(path).await || db.intermediate_outputs.overlaps(path).await {
            return Err(format!("file operations are busy at {}", path.display()));
        }
        #[cfg(feature = "plugins")]
        if db.completion_hook_outputs.overlaps(path).await {
            return Err(format!("file operations are busy at {}", path.display()));
        }
        if links.protects(path, &[]).await {
            return Err(linked_move_message(path));
        }
    }
    Ok(db.moving_outputs.protect_many(paths))
}

async fn check_linked_sources(db: &Db, from: &Path, names: &[String]) -> Result<(), BtTaskOpError> {
    let links = References::load(db).await?;
    if !links.is_empty() {
        for name in names {
            let path = from.join(name);
            if links.protects(&path, &[]).await {
                return Err(BtTaskOpError::StateConflict(linked_move_message(&path)));
            }
        }
    }
    Ok(())
}

fn linked_move_message(path: &Path) -> String {
    format!("a completed download references {}", path.display())
}

/// 目标目录不能落在要搬的条目里面（按规范化路径比较，挡住符号链接 / 大小写别名），也不能是
/// 当前目录的另一种写法；已存在时不能已有同名条目。目标不必存在。阻塞调用。
fn check_move_target(from: &Path, to: &Path, names: &[String]) -> Result<(), BtTaskOpError> {
    let target = canonicalize_lenient(to).map_err(|error| {
        BtTaskOpError::Operation(format!(
            "cannot resolve the destination folder '{}': {error}",
            to.display()
        ))
    })?;
    if std::fs::canonicalize(from).is_ok_and(|source| source == target) {
        // 换了一种写法的同一个目录：条目都在原处，按冲突报出，不做任何改动。
        return Err(BtTaskOpError::Conflict(
            "the destination is the task's current folder".to_owned(),
        ));
    }
    for name in names {
        if let Ok(entry) = std::fs::canonicalize(from.join(name))
            && target.starts_with(&entry)
        {
            return Err(BtTaskOpError::InvalidArgument(format!(
                "the destination is inside the task's own data ('{name}')"
            )));
        }
    }
    if let Some(name) = bt_move::find_conflict(to, names) {
        return Err(BtTaskOpError::Conflict(format!(
            "'{name}' already exists in '{}'",
            to.display()
        )));
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn member_commit_failure_retains_both_sides_and_replays_only_owned_files()
    -> anyhow::Result<()> {
        let (_temp, db, from) = Db::isolated_output().await;
        let to = from.join("target");
        let stage = ".bt_stage_moving";
        let leaf = Path::new(stage).join("sub/part");
        std::fs::create_dir_all(from.join(stage).join("sub"))?;
        std::fs::create_dir(&to)?;
        std::fs::write(from.join(&leaf), b"data")?;
        let foreign = from.join(stage).join("neighbor");
        std::fs::write(&foreign, b"keep")?;
        let journal = MoveJournal {
            from: from.to_str().unwrap().into(),
            to: to.to_str().unwrap().into(),
            names: vec![stage.into()],
            reseed: false,
            track_flat: Some(false),
        };
        let task = "moving";
        db.insert_task(
            task,
            "torrent-file://fixture",
            "raw",
            &journal.from,
            1,
            4,
            "",
            "",
            "",
            0,
        )
        .await?;
        db.save_bt_selected_files(task, &[2], false).await?;
        let fence = db.bt_move_fence(task).await?;
        prepare_members(&db, &journal, fence, vec![leaf.clone()])
            .await
            .map_err(anyhow::Error::msg)?;
        sqlx::query("CREATE TRIGGER reject_location BEFORE UPDATE OF save_dir ON tasks BEGIN SELECT RAISE(ABORT,'reject location'); END")
            .execute(db.pool()).await?;
        for _ in 0..2 {
            assert!(matches!(
                execute_move(&db, task, &journal, true, None).await,
                Err(MoveError::Split(_))
            ));
            assert_eq!(std::fs::read(from.join(&leaf))?, b"data");
            assert_eq!(std::fs::read(to.join(&leaf))?, b"data");
            record_move_error(&db, task, 4, "retry after failed commit").await?;
            assert_eq!(
                db.load_task_by_id(task).await?.unwrap().save_dir,
                journal.from
            );
        }
        sqlx::query("DROP TRIGGER reject_location")
            .execute(db.pool())
            .await?;
        let (count, _paths) = execute_move(&db, task, &journal, true, None).await?;
        assert_eq!(count, 1);
        assert_eq!(
            db.load_task_by_id(task).await?.unwrap().save_dir,
            journal.to
        );
        assert_eq!(db.get_config(&bt_move::journal_key(task)).await?, None);
        assert!(!from.join(&leaf).try_exists()?);
        assert_eq!(std::fs::read(to.join(&leaf))?, b"data");
        assert_eq!(std::fs::read(foreign)?, b"keep");
        assert!(!to.join(stage).join("neighbor").try_exists()?);
        Ok(())
    }

    #[tokio::test]
    async fn recovery_retains_bt_move_when_either_root_is_foreign() -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path().canonicalize()?;
        #[cfg(windows)]
        let root = PathBuf::from(root.to_str().unwrap().trim_start_matches(r"\\?\"));
        let db = Db::with_test_products(&root).await?;
        let key = bt_move::journal_key("moving");
        for (from, to) in [("out", "foreign"), ("foreign", "out")] {
            let source = root.join(from).join("part");
            std::fs::write(&source, b"content")?;
            let journal = MoveJournal {
                from: root.join(from).to_str().unwrap().into(),
                to: root.join(to).to_str().unwrap().into(),
                names: vec!["part".into()],
                reseed: false,
                track_flat: Some(false),
            };
            db.set_config(&key, &journal.encode()).await?;
            assert!(matches!(
                execute_move(&db, "moving", &journal, true, None).await,
                Err(MoveError::Split(message)) if message.contains("BT move root unavailable")
            ));
            assert_eq!(db.get_config(&key).await?, Some(journal.encode()));
            assert_eq!(std::fs::read(&source)?, b"content");
            assert!(!root.join(to).join("part").try_exists()?);
            std::fs::remove_file(source)?;
        }
        db.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn resumed_bt_move_preserves_reused_file_and_its_journal() {
        let root = tempfile::tempdir().unwrap();
        let from = root.path().join("from");
        let to = root.path().join("to");
        let name = "tree";
        std::fs::create_dir_all(from.join(name)).unwrap();
        std::fs::create_dir(&to).unwrap();
        let file = from.join(name).join("content.bin");
        std::fs::write(&file, b"already reused").unwrap();

        let db = Db::connect("sqlite::memory:").await.unwrap();
        db.seed_builtin_queues().await.unwrap();
        db.insert_task(
            "reuse",
            "https://example.com/content.bin",
            "content.bin",
            file.parent().unwrap().to_str().unwrap(),
            1,
            14,
            "",
            crate::model::MAIN_QUEUE_ID,
            "",
            3,
        )
        .await
        .unwrap();
        db.set_exists_decision("reuse", crate::file_exists::ExistsDecision::Reuse.as_db())
            .await
            .unwrap();
        let journal = MoveJournal {
            from: from.to_str().unwrap().into(),
            to: to.to_str().unwrap().into(),
            names: vec![name.into()],
            reseed: false,
            track_flat: Some(false),
        };
        let key = bt_move::journal_key("moving");
        db.set_config(&key, &journal.encode()).await.unwrap();

        assert!(matches!(
            execute_move(&db, "moving", &journal, true, None).await,
            Err(MoveError::Split(message)) if message.contains("completed download references")
        ));
        assert_eq!(std::fs::read(&file).unwrap(), b"already reused");
        assert!(!to.join(name).exists());
        assert_eq!(db.get_config(&key).await.unwrap(), Some(journal.encode()));
    }

    #[cfg(feature = "plugins")]
    #[tokio::test]
    async fn bt_move_rejects_hook_writers_on_either_endpoint() {
        let root = tempfile::tempdir().unwrap();
        let from = root.path().join("from");
        let to = root.path().join("to");
        std::fs::create_dir_all(from.join("tree")).unwrap();
        std::fs::create_dir(&to).unwrap();
        let db = Db::connect("sqlite::memory:").await.unwrap();
        let names = ["tree".into()];
        // A source subtree and a destination ancestor both overlap the move.
        // The destination leaf need not exist for the check to block it.
        for hook_path in [from.join("tree/working"), to.clone()] {
            let hook = {
                let _publication = db.lock_reuse_publication().await;
                db.completion_hook_outputs.protect(hook_path)
            };
            assert!(matches!(
                acquire_move_paths(&db, &from, &to, &names).await,
                Err(error) if error.contains("file operations are busy")
            ));
            let unrelated =
                acquire_move_paths(&db, &from, &root.path().join("other"), &["sibling".into()])
                    .await;
            assert!(unrelated.is_ok(), "an unrelated move must not be blocked");
            drop(hook);
            assert!(acquire_move_paths(&db, &from, &to, &names).await.is_ok());
        }
    }

    #[tokio::test]
    async fn bt_move_leases_allow_unrelated_publication_but_protect_both_trees() {
        use crate::download_manager::content_reuse::ReusePublication;

        let root = tempfile::tempdir().unwrap();
        let from = root.path().join("from");
        let to = root.path().join("to");
        std::fs::create_dir_all(from.join("tree")).unwrap();
        std::fs::create_dir_all(to.join("tree")).unwrap();
        let db = Db::connect("sqlite::memory:").await.unwrap();
        let _paths = acquire_move_paths(&db, &from, &to, &["tree".into()])
            .await
            .unwrap();
        let staged = root.path().join("incoming.part");
        std::fs::write(&staged, b"worker output").unwrap();
        let publication = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            ReusePublication::lock(&db),
        )
        .await
        .expect("unrelated publisher must not wait for the disk copy");
        let overwrite = crate::file_exists::OverwritePolicy::Any;
        let avoid = std::collections::HashSet::new();
        for dir in [&from, &to] {
            assert!(matches!(
                crate::downloader::claim_output_name_locked(
                    &publication,
                    &staged,
                    &dir.join("tree"),
                    "result",
                    &overwrite,
                    &avoid,
                    false,
                )
                .await,
                Err(crate::downloader::DownloadError::Io(error))
                    if error.kind() == std::io::ErrorKind::WouldBlock
            ));
        }
        #[cfg(unix)]
        {
            let alias = root.path().join("alias");
            std::os::unix::fs::symlink(&to, &alias).unwrap();
            assert!(matches!(
                crate::downloader::claim_output_name_locked(
                    &publication,
                    &staged,
                    &alias.join("tree"),
                    "result",
                    &overwrite,
                    &avoid,
                    false,
                )
                .await,
                Err(crate::downloader::DownloadError::Io(error))
                    if error.kind() == std::io::ErrorKind::WouldBlock
            ));
        }
        let name = crate::downloader::claim_output_name_locked(
            &publication,
            &staged,
            &to,
            "unrelated",
            &overwrite,
            &avoid,
            false,
        )
        .await
        .unwrap();
        assert_eq!(std::fs::read(to.join(name)).unwrap(), b"worker output");
    }

    #[tokio::test]
    async fn interrupted_flat_marker_cleanup_does_not_reopen_committed_move() {
        let root = tempfile::tempdir().unwrap();
        let from = root.path().join("from");
        let to = root.path().join("to");
        std::fs::create_dir(&from).unwrap();
        std::fs::create_dir(&to).unwrap();
        let name = "owned.bin";
        let from_file = from.join(name);
        std::fs::write(&from_file, b"torrent").unwrap();
        let from_path = from.to_str().unwrap();
        let to_path = to.to_str().unwrap();
        let task_id = "marker-cleanup";
        let db = Db::connect("sqlite::memory:").await.unwrap();
        db.seed_builtin_queues().await.unwrap();
        db.insert_task(
            task_id,
            "torrent-file://fixture.torrent",
            name,
            from_path,
            1,
            7,
            "",
            crate::model::MAIN_QUEUE_ID,
            "",
            0,
        )
        .await
        .unwrap();
        let key = bt_move::journal_key(task_id);
        let flat_key = bt_downloader::FlatCompletionPaths::config_key(task_id);
        let stamp = bt_downloader::FlatFileStamp::read(&from_file)
            .unwrap()
            .unwrap();
        let flat = serde_json::json!({
            "info_hash": "fixture",
            "names": {},
            "published_files": { (name): stamp },
        });
        db.set_config(&flat_key, &flat.to_string()).await.unwrap();
        let journal = MoveJournal {
            from: from_path.to_owned(),
            to: to_path.to_owned(),
            names: vec![name.to_owned()],
            reseed: false,
            track_flat: Some(true),
        };
        db.set_config(&key, &journal.encode()).await.unwrap();
        sqlx::query(
            "CREATE TRIGGER reject_file_move_intent BEFORE UPDATE OF value ON config \
             WHEN NEW.key = 'bt_completion_flat_marker-cleanup' \
             AND json_type(NEW.value, '$.relocation.private') = 'object' \
             BEGIN SELECT RAISE(ABORT, 'injected per-file intent failure'); END",
        )
        .execute(db.pool())
        .await
        .unwrap();
        assert!(matches!(
            execute_move(&db, task_id, &journal, false, None).await,
            Err(MoveError::Split(message)) if message.contains("injected per-file intent failure")
        ));
        assert_eq!(std::fs::read(&from_file).unwrap(), b"torrent");
        assert!(!to.join(name).exists());
        sqlx::query("DROP TRIGGER reject_file_move_intent")
            .execute(db.pool())
            .await
            .unwrap();
        let (moved, paths) = execute_move(&db, task_id, &journal, true, None)
            .await
            .unwrap();
        assert_eq!(moved, 1);
        let marker = |dir: &Path| {
            std::fs::read_dir(dir)
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .find(|path| path.is_dir())
                .unwrap()
        };
        let from_marker = marker(&from);
        let to_marker = marker(&to);
        sqlx::query(
            "CREATE TRIGGER reject_marker_cleanup BEFORE INSERT ON config \
             WHEN NEW.key GLOB 'bt_flat_move_cleanup_*' \
             BEGIN SELECT RAISE(ABORT, 'injected marker cleanup handoff failure'); END",
        )
        .execute(db.pool())
        .await
        .unwrap();
        assert!(
            commit_move_journal(&db, task_id, &journal, true)
                .await
                .unwrap_err()
                .to_string()
                .contains("injected marker cleanup handoff failure")
        );
        assert!(from_marker.is_dir());
        assert!(to_marker.is_dir());
        assert!(db.get_config(&key).await.unwrap().is_some());
        assert_eq!(
            db.load_task_by_id(task_id).await.unwrap().unwrap().save_dir,
            from_path
        );
        sqlx::query("DROP TRIGGER reject_marker_cleanup")
            .execute(db.pool())
            .await
            .unwrap();

        let foreign = to_marker.join("foreign");
        std::fs::write(&foreign, b"do not delete").unwrap();
        // Cleanup removes the first marker but cannot remove the second.
        commit_move_journal(&db, task_id, &journal, true)
            .await
            .unwrap();
        drop(paths);
        assert!(!from_marker.exists());
        assert_eq!(std::fs::read(&foreign).unwrap(), b"do not delete");
        assert_eq!(db.get_config(&key).await.unwrap(), None);
        assert_eq!(
            db.load_task_by_id(task_id).await.unwrap().unwrap().save_dir,
            to_path
        );
        assert!(
            bt_downloader::FlatCompletionPaths::load(&db, task_id)
                .await
                .unwrap()
                .unwrap()
                .owns_move_source(name, &to.join(name))
        );

        let detached_from = root.path().join("unmounted-from");
        let detached_to = root.path().join("unmounted-to");
        std::fs::rename(&from, &detached_from).unwrap();
        std::fs::rename(&to, &detached_to).unwrap();
        recover_move_marker_cleanups(&db).await;
        assert_eq!(
            db.list_config_with_prefix(MOVE_CLEANUP_PREFIX)
                .await
                .unwrap()
                .len(),
            1
        );
        std::fs::create_dir(&to).unwrap();
        recover_move_marker_cleanups(&db).await;
        let cleanups = db
            .list_config_with_prefix(MOVE_CLEANUP_PREFIX)
            .await
            .unwrap();
        assert_eq!(cleanups.len(), 1);
        let mut cleanup: MoveMarkerCleanup<'_> = serde_json::from_str(&cleanups[0].1).unwrap();
        assert_eq!(cleanup.removed, [true, false]);
        assert!(detached_to.join(to_marker.file_name().unwrap()).is_dir());
        std::fs::remove_dir(&to).unwrap();
        std::fs::rename(&detached_to, &to).unwrap();

        std::fs::remove_file(&foreign).unwrap();
        // Simulate new directory IDs and a stop after unlink but before
        // recording completion. The last durable state must already know
        // the current directory, so retry can accept the absent marker.
        cleanup.directories.swap(0, 1);
        let mut rejected: MoveMarkerCleanup<'_> = serde_json::from_str(&cleanups[0].1).unwrap();
        rejected.directories.swap(0, 1);
        assert!(
            rejected
                .clean(|state, durable| {
                    assert!(durable);
                    assert!(!state.removed[1]);
                    assert!(to_marker.is_dir());
                    Err(std::io::Error::other("injected directory rebind failure"))
                })
                .is_err()
        );
        assert!(to_marker.is_dir());
        let proof = std::cell::RefCell::new(String::new());
        assert!(
            cleanup
                .clean(|state, durable| {
                    if state.removed[1] {
                        assert!(!durable);
                        return Err(std::io::Error::other("interrupted after unlink"));
                    }
                    assert!(durable);
                    assert!(to_marker.is_dir());
                    *proof.borrow_mut() = serde_json::to_string(state).unwrap();
                    Ok(())
                })
                .is_err()
        );
        assert!(!to_marker.exists());
        db.set_config_durable(&cleanups[0].0, &proof.into_inner())
            .await
            .unwrap();
        recover_move_marker_cleanups(&db).await;
        assert!(!to_marker.exists());
        assert!(
            db.list_config_with_prefix(MOVE_CLEANUP_PREFIX)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(std::fs::read(to.join(name)).unwrap(), b"torrent");
    }

    #[tokio::test]
    async fn empty_bt_move_changes_missing_old_save_directory() {
        let root = tempfile::tempdir().unwrap();
        let from = root.path().join("removed");
        let to = root.path().join("new-parent/new");
        let from_path = from.to_str().unwrap();
        let to_path = to.to_str().unwrap();
        let task_id = "empty-flat-move";
        let db = Db::connect("sqlite::memory:").await.unwrap();
        db.seed_builtin_queues().await.unwrap();
        db.insert_task(
            task_id,
            "torrent-file://test.torrent",
            "main.bin",
            from_path,
            1,
            0,
            "",
            crate::model::MAIN_QUEUE_ID,
            "",
            0,
        )
        .await
        .unwrap();
        db.update_task_status(task_id, 2, "").await.unwrap();
        db.set_config(
            &format!("bt_completion_flat_{task_id}"),
            r#"{"info_hash":"fixture","names":{}}"#,
        )
        .await
        .unwrap();
        let mut manager = DownloadManager::new(
            db.clone(),
            super::super::DownloadManagerConfig {
                max_concurrent: 1,
                speed_limit_bps: 0,
                upload_limit_bps: 0,
                default_save_dir: from_path.to_owned(),
                app_data_dir: String::new(),
                data_dir: root.path().to_path_buf(),
                bt_config: crate::bt_config::BtConfig {
                    enabled: false,
                    ..Default::default()
                },
                proxy_config: Default::default(),
                user_agent: String::new(),
            },
            Arc::new(crate::NoopSink),
            Arc::new(crate::NoopSelection),
        )
        .unwrap();
        #[cfg(unix)]
        {
            fn reject_parent(dir: &Path) -> std::io::Result<()> {
                if dir.ends_with("new-parent") {
                    return Err(std::io::Error::other(
                        "injected destination barrier failure",
                    ));
                }
                crate::bt_durability::sync_dir(dir)
            }

            let key = bt_move::journal_key(task_id);
            // The first attempt creates the whole chain. The second must
            // still require the ancestor barrier despite the existing leaf.
            for _ in 0..2 {
                let result = manager
                    .begin_bt_move_inner(task_id, to_path, false, |to| {
                        prepare_move_destination(to, reject_parent)
                    })
                    .await;
                assert!(matches!(result, Err(BtTaskOpError::Operation(message))
                        if message.contains("injected destination barrier failure")));
                assert!(to.is_dir());
                assert!(db.get_config(&key).await.unwrap().is_none());
                assert!(!manager.bt_moves.is_running(task_id));
                assert_eq!(
                    db.load_task_by_id(task_id).await.unwrap().unwrap().save_dir,
                    from_path
                );
            }
        }
        let BtMoveStart::Started(job) = manager
            .begin_bt_move(task_id, to_path, false)
            .await
            .unwrap()
        else {
            panic!("the paused task should allow changing its save directory");
        };
        manager.finish_bt_move(job.await).await.unwrap();
        let task = db.load_task_by_id(task_id).await.unwrap().unwrap();
        assert_eq!(Path::new(&task.save_dir), to.as_path());
        assert_eq!(task.status, 2);
        assert!(to.is_dir());
        assert!(!from.exists());
        assert!(!manager.bt_move_pending(task_id).await);
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn untracked_bt_move_requires_product_authority_before_preparation() {
        for existing in [true, false] {
            let root = tempfile::tempdir().unwrap();
            let from = root.path().join("old");
            let to = root.path().join("existing");
            std::fs::create_dir(&from).unwrap();
            if existing {
                std::fs::create_dir(&to).unwrap();
            }
            std::fs::write(from.join("main.bin"), b"torrent data").unwrap();
            let from_path = from.to_str().unwrap();
            let to_path = to.to_str().unwrap();
            let task_id = "completed-untracked-move";
            let db = Db::connect("sqlite::memory:").await.unwrap();
            db.seed_builtin_queues().await.unwrap();
            db.insert_task(
                task_id,
                "torrent-file://test.torrent",
                "main.bin",
                from_path,
                1,
                0,
                "",
                crate::model::MAIN_QUEUE_ID,
                "",
                0,
            )
            .await
            .unwrap();
            db.update_task_status(task_id, 3, "").await.unwrap();
            let mut manager = DownloadManager::new(
                db.clone(),
                super::super::DownloadManagerConfig {
                    max_concurrent: 1,
                    speed_limit_bps: 0,
                    upload_limit_bps: 0,
                    default_save_dir: from_path.to_owned(),
                    app_data_dir: String::new(),
                    data_dir: root.path().to_path_buf(),
                    bt_config: crate::bt_config::BtConfig {
                        enabled: false,
                        ..Default::default()
                    },
                    proxy_config: Default::default(),
                    user_agent: String::new(),
                },
                Arc::new(crate::NoopSink),
                Arc::new(crate::NoopSelection),
            )
            .unwrap();
            assert!(matches!(
                manager
                    .begin_bt_move_inner(task_id, to_path, false, |_| {
                        Err(std::io::ErrorKind::Unsupported.into())
                    })
                    .await,
                Err(BtTaskOpError::StateConflict(_))
            ));
            assert_eq!(
                std::fs::read(from.join("main.bin")).unwrap(),
                b"torrent data"
            );
            assert!(!to.join("main.bin").exists());
            assert_eq!(
                db.load_task_by_id(task_id).await.unwrap().unwrap().save_dir,
                from_path
            );
        }
    }

    #[tokio::test]
    async fn empty_bt_move_does_not_skip_an_in_flight_relocation() {
        let root = tempfile::tempdir().unwrap();
        let to = root.path().join("to");
        std::fs::create_dir(&to).unwrap();
        let mut journal = MoveJournal {
            from: root.path().join("offline").to_str().unwrap().to_owned(),
            to: to.to_str().unwrap().to_owned(),
            names: Vec::new(),
            reseed: false,
            track_flat: Some(true),
        };
        let db = Db::connect("sqlite::memory:").await.unwrap();
        let flat = r#"{
            "info_hash":"fixture",
            "names":{},
            "relocation":{
                "name":"extra.bin",
                "reverse":false,
                "source":{"identity":[3,7],"len":4},
                "private":null
            }
        }"#;
        db.set_config("bt_completion_flat_pending", flat)
            .await
            .unwrap();

        for track_flat in [Some(true), None, Some(false)] {
            journal.track_flat = track_flat;
            assert!(matches!(
                execute_move(&db, "pending", &journal, true, None).await,
                Err(MoveError::Split(_))
            ));
        }
        assert_eq!(
            db.get_config("bt_completion_flat_pending")
                .await
                .unwrap()
                .as_deref(),
            Some(flat)
        );
    }

    #[tokio::test]
    async fn unfinished_flat_move_blocks_retry_and_keeps_its_protection_after_status_change() {
        use super::super::DownloadManagerConfig;

        let (root, db, output) = Db::isolated_output().await;
        let from = output.join("from");
        let to = output.join("to");
        std::fs::create_dir(&from).unwrap();
        let src = from.join("extra.bin");
        let dst = to.join("extra.bin");
        std::fs::write(&src, b"torrent").unwrap();
        let file = std::fs::File::open(&src).unwrap();
        let meta = file.metadata().unwrap();
        let ownership = serde_json::json!({
            "info_hash": "fixture",
            "names": {},
            "published_files": {
                "extra.bin": {
                    "identity": crate::file_hash::handle_file_identity(&file).unwrap(),
                    "len": meta.len(),
                    "created": meta.created().ok(),
                    "modified": meta.modified().ok()
                }
            }
        })
        .to_string();
        drop(file);

        db.seed_builtin_queues().await.unwrap();
        let task_id = "split-flat-move";
        let from_path = from.to_str().unwrap();
        let to_path = to.to_str().unwrap();
        db.insert_task(
            task_id,
            "torrent-file://test.torrent",
            "main.bin",
            from_path,
            1,
            7,
            "",
            crate::model::MAIN_QUEUE_ID,
            "",
            0,
        )
        .await
        .unwrap();
        db.update_task_status(task_id, 2, "").await.unwrap();
        let ownership_key = format!("bt_completion_flat_{task_id}");
        db.set_config(&ownership_key, &ownership).await.unwrap();
        let mut manager = DownloadManager::new(
            db.clone(),
            DownloadManagerConfig {
                max_concurrent: 1,
                speed_limit_bps: 0,
                upload_limit_bps: 0,
                default_save_dir: from_path.to_owned(),
                app_data_dir: String::new(),
                data_dir: root.path().to_path_buf(),
                bt_config: crate::bt_config::BtConfig {
                    enabled: false,
                    ..Default::default()
                },
                proxy_config: Default::default(),
                user_agent: String::new(),
            },
            Arc::new(crate::NoopSink),
            Arc::new(crate::NoopSelection),
        )
        .unwrap();

        sqlx::query(
            "CREATE TRIGGER reject_move_intent BEFORE INSERT ON config \
             WHEN NEW.key = 'bt_move_split-flat-move' \
             BEGIN SELECT RAISE(ABORT, 'injected move intent failure'); END",
        )
        .execute(db.pool())
        .await
        .unwrap();
        let failure = manager.begin_bt_move(task_id, to_path, false).await;
        assert!(
            matches!(failure, Err(error) if error.to_string().contains("injected move intent failure"))
        );
        assert_eq!(std::fs::read(&src).unwrap(), b"torrent");
        assert!(!dst.exists());
        sqlx::query("DROP TRIGGER reject_move_intent")
            .execute(db.pool())
            .await
            .unwrap();

        let BtMoveStart::Started(job) = manager
            .begin_bt_move(task_id, to_path, false)
            .await
            .unwrap()
        else {
            panic!("the paused task should record a move immediately");
        };
        drop(job); // Interrupted before the worker touches the data.
        std::fs::write(&dst, b"foreign").unwrap();
        manager.recover_bt_moves().await.unwrap();
        let blocked = db.load_task_by_id(task_id).await.unwrap().unwrap();
        assert_eq!(blocked.status, 4);
        assert!(blocked.error_message.contains("extra.bin"));
        let generation = manager.runs.generation();
        manager.resume_task(task_id).await;
        let ticket = manager.retries.register(task_id, String::new());
        manager.resume_task_auto(ticket).await;
        assert!(manager.retry_pending_task_ids().is_empty());
        manager.batch_resume(&[task_id.to_owned()]).await;
        assert_eq!(
            manager.runs.generation(),
            generation,
            "retry started despite the move"
        );

        db.update_task_status(task_id, 3, "").await.unwrap();
        for ownership_remains in [true, false] {
            if !ownership_remains {
                db.delete_config(&ownership_key).await.unwrap();
            }
            manager.recover_bt_moves().await.unwrap();
            assert_eq!(std::fs::read(&src).unwrap(), b"torrent");
            assert_eq!(std::fs::read(&dst).unwrap(), b"foreign");
            let task = db.load_task_by_id(task_id).await.unwrap().unwrap();
            assert_eq!(task.save_dir, from_path);
            assert!(
                db.get_config(&bt_move::journal_key(task_id))
                    .await
                    .unwrap()
                    .is_some()
            );
        }
        db.set_config(&ownership_key, &ownership).await.unwrap();
        std::fs::remove_file(&dst).unwrap();
        manager.recover_bt_moves().await.unwrap();
        assert!(!src.exists());
        assert_eq!(std::fs::read(&dst).unwrap(), b"torrent");
        let task = db.load_task_by_id(task_id).await.unwrap().unwrap();
        assert_eq!(task.save_dir, to_path);
        assert_eq!(
            db.get_config(&bt_move::journal_key(task_id)).await.unwrap(),
            None
        );
    }

    #[test]
    fn move_target_rejects_own_data_aliases_and_taken_names() {
        let root =
            std::env::temp_dir().join(format!("fluxdown-move-target-{}", uuid::Uuid::new_v4()));
        let from = root.join("from");
        let to = root.join("to");
        std::fs::create_dir_all(from.join("Show/Season 1")).unwrap();
        std::fs::create_dir_all(&to).unwrap();
        let names = vec!["Show".to_owned()];

        assert!(check_move_target(&from, &to, &names).is_ok());
        // 目标还不存在也能判断，且判断本身不建目录。
        assert!(check_move_target(&from, &to.join("new/deeper"), &names).is_ok());
        assert!(!to.join("new").exists());
        // 搬进自己的数据里（已存在 / 还不存在的目录）。
        for inside in [from.join("Show/Season 1"), from.join("Show/not yet/here")] {
            assert!(
                matches!(
                    check_move_target(&from, &inside, &names),
                    Err(BtTaskOpError::InvalidArgument(_))
                ),
                "{inside:?}"
            );
        }
        assert!(!from.join("Show/not yet").exists());
        // 当前目录的另一种写法。
        assert!(matches!(
            check_move_target(&from, &root.join("to/../from"), &names),
            Err(BtTaskOpError::Conflict(_))
        ));
        // 目标里已有同名条目。
        std::fs::create_dir_all(to.join("Show")).unwrap();
        assert!(matches!(
            check_move_target(&from, &to, &names),
            Err(BtTaskOpError::Conflict(_))
        ));
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn move_target_sees_through_symlinked_folders() {
        let root =
            std::env::temp_dir().join(format!("fluxdown-move-link-{}", uuid::Uuid::new_v4()));
        let from = root.join("from");
        std::fs::create_dir_all(from.join("Show/inner")).unwrap();
        let link = root.join("link");
        std::os::unix::fs::symlink(&from, &link).unwrap();
        let names = vec!["Show".to_owned()];
        assert!(matches!(
            check_move_target(&from, &link, &names),
            Err(BtTaskOpError::Conflict(_))
        ));
        assert!(matches!(
            check_move_target(&from, &link.join("Show/inner"), &names),
            Err(BtTaskOpError::InvalidArgument(_))
        ));
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn session_renames_convert_indices_and_paths() {
        let table = std::collections::BTreeMap::from([
            (0u32, "a/b.mkv".to_owned()),
            (7, "c.srt".to_owned()),
        ]);
        let converted = session_renames(&table);
        assert_eq!(converted.get(&0), Some(&PathBuf::from("a/b.mkv")));
        assert_eq!(converted.get(&7), Some(&PathBuf::from("c.srt")));
        assert_eq!(converted.len(), 2);
    }
}
