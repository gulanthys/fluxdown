//! Unified task edit coordinator. Writer shutdown and file copies never block actor dispatch.
use super::{DownloadManager, is_safe_file_name};
use crate::{
    task_edit::{self, EditTask, PreparedEdit, storage::MovePlan},
    task_jobs::TaskJobGuard,
};
use std::{path::PathBuf, pin::Pin};

/// A pending edit owns its task until the save commits or fails.
pub struct TaskEditSession {
    edit: PreparedEdit,
    guard: TaskJobGuard,
    interrupted: bool,
    stopping: Option<u64>,
    #[cfg(feature = "bt")]
    reseed: bool,
}

/// Work which the host must await outside the download actor.
pub type TaskEditJob = Pin<Box<dyn Future<Output = TaskEditOutcome> + Send>>;

/// Next step in one task save.
#[allow(
    clippy::large_enum_variant,
    reason = "The host already boxes pending work; keep inline sessions to avoid a second allocation for writer shutdown."
)]
pub enum TaskEditStep {
    /// Wait for the existing writer's normal completion notification, then continue.
    Waiting(TaskEditSession),
    /// Copy/publish the files outside the actor, then call `finish_task_edit`.
    Started(TaskEditJob),
    /// Settings were committed without moving files.
    Applied,
}

/// Relocation outcome; metadata has not yet changed.
pub struct TaskEditOutcome {
    session: TaskEditSession,
    plan: MovePlan,
    result: Result<(), String>,
}

/// A completed or rejected relocation awaiting actor-side scheduling and notification.
pub struct SettledTaskEdit {
    session: TaskEditSession,
    result: Result<task_edit::EditFence, String>,
    recovery_pending: bool,
}

impl DownloadManager {
    /// Validate a complete save before cancelling a writer or touching files.
    pub async fn begin_task_edit(&mut self, patch: EditTask) -> Result<TaskEditStep, String> {
        let id = patch.task_id.clone();
        if self.bt_move_running(&id) || self.browser_hosted_tasks.contains_key(&id) {
            return Err("edit-busy".into());
        }
        let guard = self.edit_jobs.begin(&id).ok_or("edit-busy")?;
        if self
            .db
            .removal_pending(&id)
            .await
            .map_err(|error| format!("db: {error:#}"))?
            || task_edit::storage::pending(&self.db, &id)
                .await
                .map_err(|error| format!("db: {error:#}"))?
        {
            return Err("edit-busy".into());
        }
        let edit = task_edit::prepare(&self.db, patch).await?;
        #[cfg(feature = "bt")]
        if edit.relocate && super::is_bt_url(&edit.original.url) && self.bt_move_pending(&id).await
        {
            return Err("edit-busy".into());
        }
        if edit.original.file_name != edit.updated.file_name
            || edit.original.save_dir != edit.updated.save_dir
        {
            self.check_file_clear_path_edit(&edit.original)?;
            if edit.relocate
                && self.db.staging().is_some()
                && edit.original.status == 3
                && !edit.original.file_clear_state.retains_path_only()
            {
                return Err(super::PRODUCT_AUTHORITY_REQUIRED.into());
            }
            super::recover_offline_audio(&self.db, &id)
                .await
                .map_err(|e| e.to_string())?;
        }
        #[cfg(feature = "bt")]
        if edit.relocate
            && super::is_bt_url(&edit.original.url)
            && (self.integrity_checks.is_running(&id)
                || self.file_hash_jobs.is_running(&id)
                || self
                    .bt_session
                    .as_ref()
                    .is_some_and(|bt| bt.is_finishing(&id) || bt.is_reseeding(&id)))
        {
            return Err("edit-busy".into());
        }
        if edit.relocate {
            // A pending discard can leave a registered partial already unlinked.
            // Wait for the writer to stop before reconciling it at the old path.
            let discard_pending = !edit.original.checksum.is_empty()
                && self
                    .db
                    .http_checksum_discard(&id)
                    .await
                    .map_err(|error| format!("move: {error}"))?
                    .is_some();
            if !discard_pending {
                self.edit_move_plan(&edit, false).await?;
            }
        }
        let future = edit.updated.properties.scheduled_at > crate::auth::now_unix();
        let stop = edit.reconnect || edit.relocate || future;
        let active = self.runs.active_generation(&id);
        if stop
            && active.is_none()
            && !self.runs.flushing(&id)
            && matches!(edit.original.status, 1 | 5)
        {
            return Err("edit-busy".into());
        }
        let mut interrupted = stop && active.is_some();
        if interrupted {
            self.pause_task_for_edit(&id, &guard).await;
        }
        // A pause requested before the edit is not an interruption by this edit.
        // Only take over a previously promised restart, never invent one from status.
        let stopping = if let Some((generation, resume)) = self.runs.withdraw_resume(&id) {
            interrupted |= resume;
            Some(generation)
        } else {
            active.filter(|_| stop)
        };
        let session = TaskEditSession {
            edit,
            guard,
            interrupted,
            stopping,
            #[cfg(feature = "bt")]
            reseed: false,
        };
        self.continue_task_edit(session).await
    }

    /// Continue only after the previous writer has stopped flushing its files.
    pub async fn continue_task_edit(
        &mut self,
        session: TaskEditSession,
    ) -> Result<TaskEditStep, String> {
        if !self
            .edit_jobs
            .owns(&session.edit.original.task_id, &session.guard)
        {
            return Err("edit-conflict".into());
        }
        let mut session = session;
        let id = session.edit.original.task_id.clone();
        if session.guard.token().is_cancelled() {
            self.abandon_task_edit(session).await;
            return Err("edit-cancelled".into());
        }
        if let Some(generation) = session.stopping {
            if self.runs.stopping(&id, generation) || self.runs.current(&id, generation) {
                return Ok(TaskEditStep::Waiting(session));
            }
            if self.runs.flushing(&id) || self.runs.active(&id) {
                return Err("edit-conflict".into());
            }
        }
        let current = match self.db.load_task_by_id(&id).await {
            Ok(Some(task)) => task,
            Ok(None) => {
                self.abandon_task_edit(session).await;
                return Err("not-found".into());
            }
            Err(error) => {
                self.abandon_task_edit(session).await;
                return Err(format!("db: {error:#}"));
            }
        };
        // Completion may win the stop race. Replan a storage-only change from
        // the finished layout; a reconnect or schedule cannot apply to a delivery.
        let old = &session.edit.original;
        let completed = current.status == 3 && old.status != 3;
        if current.status != old.status
            && !(current.status == 2 && session.stopping.is_some())
            && !(completed
                && session.stopping.is_some()
                && session.edit.relocate
                && !session.edit.reconnect
                && session.edit.updated.properties.scheduled_at == old.properties.scheduled_at)
        {
            return Err("edit-conflict".into());
        }
        if current.status == 3 {
            session.interrupted = false;
        }
        if let Err(error) = session
            .edit
            .freeze_layout(&self.db, current, session.stopping.is_some())
            .await
        {
            self.abandon_task_edit(session).await;
            return Err(error);
        }
        if session.edit.relocate {
            #[cfg(feature = "bt")]
            if super::is_bt_url(&session.edit.original.url)
                && let Err(error) = self.detach_bt_for_task_edit(&mut session).await
            {
                self.abandon_task_edit(session).await;
                return Err(error);
            }
            let current = &session.edit.original;
            if !current.checksum.is_empty() {
                match crate::downloader::recover_http_checksum_discard(
                    &self.db,
                    &id,
                    &current.save_dir,
                    &current.file_name,
                )
                .await
                {
                    Ok(true) => {
                        self.checksum_preludes.remove(&id);
                        if let Err(error) = session.edit.refresh_discarded_layout(&self.db).await {
                            self.abandon_task_edit(session).await;
                            return Err(error);
                        }
                    }
                    Ok(false) => {}
                    Err(error) => {
                        self.abandon_task_edit(session).await;
                        return Err(format!("move: {error}"));
                    }
                }
            }
            match self.edit_move_plan(&session.edit, true).await {
                Ok(mut plan) => {
                    let db = self.db.clone();
                    Ok(TaskEditStep::Started(Box::pin(async move {
                        let result = async {
                            plan.publish_edit(&db, &session.edit, &session.guard.token())
                                .await?;
                            #[cfg(feature = "bt")]
                            plan.flat
                                .prepare_replacement(
                                    &db,
                                    &plan.task_id,
                                    &plan.old_dir,
                                    &plan.new_dir,
                                )
                                .await?;
                            Ok(())
                        }
                        .await;
                        TaskEditOutcome {
                            session,
                            plan,
                            result,
                        }
                    })))
                }
                Err(error) => {
                    self.abandon_task_edit(session).await;
                    Err(error)
                }
            }
        } else {
            if session.guard.token().is_cancelled() {
                self.abandon_task_edit(session).await;
                return Err("edit-cancelled".into());
            }
            let result = match self.db.commit_task_edit(&session.edit, None).await {
                Err(error @ task_edit::TaskEditCommitError::Unconfirmed(_)) => {
                    return Err(error.message());
                }
                result => result.map_err(|error| error.message()),
            };
            self.complete_task_edit(SettledTaskEdit {
                session,
                result,
                recovery_pending: false,
            })
            .await?;
            Ok(TaskEditStep::Applied)
        }
    }

    /// Roll back published targets on failure; old files remain intact throughout.
    pub async fn finish_task_edit(&mut self, outcome: TaskEditOutcome) -> Result<(), String> {
        let cleanup = self.commit_task_relocation(outcome).await?;
        self.complete_task_edit(cleanup.await).await
    }

    /// Commit the task and its journal in the actor, then run the returned cleanup off-actor.
    pub async fn commit_task_relocation(
        &mut self,
        outcome: TaskEditOutcome,
    ) -> Result<impl Future<Output = SettledTaskEdit> + Send + 'static + use<>, String> {
        let TaskEditOutcome {
            session,
            mut plan,
            result,
        } = outcome;
        if !self
            .edit_jobs
            .owns(&session.edit.original.task_id, &session.guard)
        {
            return Err("edit-conflict".into());
        }
        if self.db.move_prepare_pending(&session.edit.original.task_id) {
            // No cleanup or automatic resume while the first commit is undecided.
            return Err(result
                .err()
                .unwrap_or_else(|| "move preparation unconfirmed".into()));
        }
        let mut result = if session.guard.token().is_cancelled() {
            Err("edit-cancelled".into())
        } else if let Err(error) = result {
            Err(error)
        } else if self.runs.active(&session.edit.original.task_id)
            || self.runs.flushing(&session.edit.original.task_id)
        {
            Err("edit-conflict".into())
        } else {
            match self
                .db
                .commit_task_edit(&session.edit, Some(&mut plan))
                .await
            {
                Err(error @ task_edit::TaskEditCommitError::Unconfirmed(_)) => {
                    // Recovery needs both copies until it can read the committed location.
                    return Err(error.message());
                }
                result => result.map_err(|error| error.message()),
            }
        };
        let db = self.db.clone();
        Ok(async move {
            let recovery_pending = if let Err(error) = &mut result {
                match plan.rollback(&db).await {
                    Ok(()) => false,
                    Err(rollback) => {
                        crate::log_warn!(
                            "[task-edit] rollback failed (journal retained): {rollback}"
                        );
                        error.push_str(&format!("; {rollback}"));
                        true
                    }
                }
            } else {
                match plan.clean_sources(&db).await {
                    Ok(()) => false,
                    Err(error) => {
                        crate::log_warn!(
                            "[task-edit] source cleanup failed (journal retained): {error}"
                        );
                        true
                    }
                }
            };
            SettledTaskEdit {
                session,
                result,
                recovery_pending,
            }
        })
    }

    /// Cancel an unfinished save, restoring only the state interrupted by this save.
    pub async fn abandon_task_edit(&mut self, session: TaskEditSession) {
        if !self
            .edit_jobs
            .owns(&session.edit.original.task_id, &session.guard)
        {
            return;
        }
        let id = session.edit.original.task_id.clone();
        let cancelled = session.guard.token().is_cancelled();
        let resume = session.interrupted && !cancelled;
        #[cfg(feature = "bt")]
        let reseed = session.reseed && !cancelled;
        if self.runs.active(&id)
            || self
                .runs
                .writer_generation(&id)
                .is_some_and(|generation| Some(generation) != session.stopping)
        {
            return;
        }
        match session
            .edit
            .can_restore(&self.db, session.interrupted)
            .await
        {
            Ok(true) => {}
            Ok(false) => return,
            Err(error) => {
                crate::log_warn!("[task-edit] cannot confirm interrupted task: {error}");
                return;
            }
        }
        drop(session);
        if cancelled {
            self.pause_task(&id).await;
            return;
        }
        #[cfg(feature = "bt")]
        if reseed {
            self.restore_after_move(&id, true, false).await;
        }
        if resume {
            self.resume_task_inner(&id).await;
        }
    }

    /// Release the edit guard and apply the result once storage work has finished.
    pub async fn complete_task_edit(&mut self, settled: SettledTaskEdit) -> Result<(), String> {
        let SettledTaskEdit {
            session,
            result,
            recovery_pending,
        } = settled;
        if !self
            .edit_jobs
            .owns(&session.edit.original.task_id, &session.guard)
        {
            return Err("edit-conflict".into());
        }
        let committed = match result {
            Ok(committed) => committed,
            Err(error) => {
                if recovery_pending && !session.guard.token().is_cancelled() {
                    drop(session);
                    self.send_tasks_snapshot().await;
                } else {
                    self.abandon_task_edit(session).await;
                }
                return Err(error);
            }
        };
        if session.edit.relocate
            && (self.runs.active(&session.edit.original.task_id)
                || self.runs.flushing(&session.edit.original.task_id))
            || !committed.matches(&self.db, &session.edit.updated).await?
        {
            return Err("edit-conflict".into());
        }
        let TaskEditSession {
            edit,
            guard,
            interrupted,
            stopping: _,
            #[cfg(feature = "bt")]
            reseed,
        } = session;
        let id = edit.updated.task_id.clone();
        let cancelled = guard.token().is_cancelled();
        if let Some(limiter) = self.task_limiters.get(&id) {
            limiter.set_task_override(edit.updated.properties.download_limit_bps as u64);
        }
        #[cfg(feature = "bt")]
        if super::is_bt_url(&edit.updated.url) {
            self.apply_task_bt_limits(&edit.updated).await;
        }
        self.pending_queue.apply_edit(&edit.updated);
        let scheduled = edit.updated.properties.scheduled_at;
        if scheduled > 0 {
            self.scheduled_tasks.insert(id.clone(), scheduled);
        } else {
            self.scheduled_tasks.remove(&id);
        }
        self.auto_failover_pending.remove(&id);
        self.auto_failover_attempts.remove(&id);
        drop(guard);
        if cancelled || scheduled > crate::auth::now_unix() {
            self.pause_task_silent(&id).await;
        } else if !recovery_pending
            && (interrupted || (edit.original.status == 4 && edit.reconnect))
        {
            self.resume_task(&id).await;
        }
        #[cfg(feature = "bt")]
        if reseed && !cancelled && !recovery_pending && scheduled <= crate::auth::now_unix() {
            self.restore_after_move(&id, true, false).await;
        }
        self.send_tasks_snapshot().await;
        Ok(())
    }

    async fn edit_move_plan(
        &self,
        edit: &PreparedEdit,
        _settled: bool,
    ) -> Result<MovePlan, String> {
        let old = &edit.original;
        let new = &edit.updated;
        if old.status == 3 && self.has_unowned_existing_path(&old.task_id).await {
            return Err("shared-source-file".into());
        }
        if !old.file_name.is_empty() && !is_safe_file_name(&old.file_name) {
            return Err("invalid-original-name".into());
        }
        let old_dir = PathBuf::from(&old.save_dir);
        let new_dir = PathBuf::from(&new.save_dir);
        if !old_dir.is_absolute() || !new_dir.is_absolute() {
            return Err("invalid-directory".into());
        }
        let old_path = old_dir.join(&old.file_name);
        let new_path = new_dir.join(&new.file_name);
        let is_bt = super::is_bt_url(&old.url);
        let owned = if is_bt {
            None
        } else {
            Some(
                self.db
                    .load_cleanup_task(&old.task_id)
                    .await
                    .map_err(|e| format!("db: {e:#}"))?
                    .ok_or("not-found")?,
            )
        };
        // A registered audio track starts after the primary video was published.
        // Its segment progress never establishes ownership of a video partial.
        let require_primary = old.status == 3
            || owned.as_ref().is_some_and(|task| {
                !task.audio_partial_name.is_empty() || !task.audio_output_name.is_empty()
            });
        // A direct pair may pause after recording its raw video but before
        // registering an audio partial. The file version proves ownership.
        let require_primary = require_primary
            || (owned.as_ref().is_some_and(|task| task.has_checkpoint)
                && !old.file_name.is_empty()
                && self
                    .db
                    .dash_pair_video_checkpoint(&old.task_id)
                    .await
                    .map_err(|error| format!("move: {error}"))?
                    .validated(&old_path)
                    .await
                    .map_err(|error| format!("move: {error}"))?
                    .is_some());
        let mut candidates = Vec::new();
        if require_primary {
            if old.file_name.is_empty() {
                return Err("missing-source-file".into());
            }
            candidates.push((old_path, new_path.clone()));
        }
        #[cfg(feature = "bt")]
        let mut flat_names = std::collections::HashSet::new();
        #[cfg(feature = "bt")]
        if is_bt {
            let (names, track_flat) = self
                .bt_move_names(old, _settled)
                .await
                .map_err(|e| format!("move: {e:#}"))?;
            let stage = format!("{}{}", crate::bt_downloader::BT_STAGE_PREFIX, old.task_id);
            for name in names {
                // The staging directory is not a published flat file.
                if track_flat && name != stage {
                    flat_names.insert(name.clone());
                }
                if !require_primary || name != old.file_name {
                    // bt_move_names already observed this entry on disk.
                    candidates.push((old_dir.join(&name), new_dir.join(name)));
                }
            }
        }
        if let Some(owned) = &owned
            && !require_primary
            && !old.file_name.is_empty()
        {
            let partial = &owned.http_partial_name;
            if !partial.is_empty() && !is_safe_file_name(partial) {
                return Err("invalid-artifact-name".into());
            }
            if !partial.is_empty() || super::owns_main_partial(owned, None) {
                let source = if partial.is_empty() {
                    super::download_temp_path(&old.save_dir, &old.file_name)
                } else {
                    old_dir.join(partial)
                };
                let target = if partial.is_empty() || old.file_name != new.file_name {
                    super::download_temp_path(&new.save_dir, &new.file_name)
                } else {
                    new_dir.join(partial)
                };
                candidates.push((source, target));
            }
        }
        // Registrations are relative to save_dir. Skipping a missing source would
        // transfer ownership to an unrelated file in the destination directory.
        let mut register = |(source, target)| {
            if !candidates.iter().any(|(path, _)| *path == source) {
                candidates.push((source, target));
            }
        };
        if !is_bt {
            for pair in self
                .registered_audio_moves(old, &new_dir, &new.file_name)
                .await?
                .into_iter()
                .flatten()
            {
                register(pair);
            }
        }
        for name in self
            .db
            .load_task_artifacts(&old.task_id)
            .await
            .map_err(|e| format!("db: {e:#}"))?
        {
            if !is_safe_file_name(&name) {
                return Err("invalid-artifact-name".into());
            }
            register((old_dir.join(&name), new_dir.join(&name)));
        }
        let mut pairs = Vec::new();
        let resolved_target = resolve_directory(&new_dir).await?;
        if super::file_name_claimed_by_others(
            &self.db,
            &new.save_dir,
            &new.file_name,
            std::slice::from_ref(&new.task_id),
        )
        .await
        {
            return Err("target-exists".into());
        }
        for (source, target) in candidates {
            if source == target {
                continue;
            }
            match tokio::fs::symlink_metadata(&source).await {
                Ok(meta) if !(meta.is_file() || is_bt && meta.is_dir()) => {
                    return Err("unsupported-task-file-type".into());
                }
                Ok(meta) => {
                    let name =
                        crate::output::file_name(&source).map_err(|_| "invalid-original-name")?;
                    let excluded = std::slice::from_ref(&old.task_id);
                    if super::file_name_claimed_by_others(&self.db, &old.save_dir, name, excluded)
                        .await
                    {
                        return Err("shared-source-file".into());
                    }
                    if meta.is_dir() {
                        let canonical = tokio::fs::canonicalize(&source)
                            .await
                            .map_err(task_edit::storage::source_error)?;
                        if resolved_target.starts_with(canonical) {
                            return Err("destination-inside-source".into());
                        }
                    }
                    if target != new_path
                        && super::file_name_claimed_by_others(
                            &self.db,
                            &new.save_dir,
                            crate::output::file_name(&target).map_err(|_| "invalid-name")?,
                            excluded,
                        )
                        .await
                    {
                        return Err("target-exists".into());
                    }
                    if tokio::fs::try_exists(&target)
                        .await
                        .map_err(|e| format!("move: {e}"))?
                    {
                        return Err("target-exists".into());
                    }
                    pairs.push((source, target));
                }
                Err(e) => return Err(task_edit::storage::source_error(e)),
            }
        }
        let mut plan = MovePlan::new(
            old,
            new,
            pairs,
            #[cfg(feature = "bt")]
            task_edit::storage::FlatEditCopies::new(flat_names),
        );
        if _settled {
            plan.bind_inputs().await?;
        }
        Ok(plan)
    }

    /// Reuse the host's existing scheduler tick, with no filesystem reads while unscheduled.
    pub async fn tick_task_schedules(&mut self) {
        let now = crate::auth::now_unix();
        let due: Vec<_> = self
            .scheduled_tasks
            .iter()
            .filter(|(_, at)| **at <= now)
            .map(|(id, _)| id.clone())
            .collect();
        for id in due {
            if self.host_stopping() {
                break;
            }
            if self.edit_jobs.is_running(&id) {
                continue;
            }
            let task = match self.db.load_task_by_id(&id).await {
                Ok(Some(task)) => task,
                Ok(None) => {
                    self.scheduled_tasks.remove(&id);
                    continue;
                }
                Err(error) => {
                    crate::logger::report_error("task-edit", "load scheduled task", &error);
                    continue;
                }
            };
            if self
                .queues
                .get(&task.queue_id)
                .is_some_and(|q| !q.is_running)
            {
                continue;
            }
            match task_edit::storage::pending(&self.db, &id).await {
                Ok(false) => {}
                Ok(true) => continue,
                Err(error) => {
                    crate::logger::report_error(
                        "task-edit",
                        "check scheduled task relocation",
                        &error,
                    );
                    continue;
                }
            }
            if self.host_stopping() {
                break;
            }
            match self.consume_task_schedule(&id, Some(&task.queue_id)).await {
                Ok(true) => self.resume_task(&id).await,
                Ok(false) => {}
                Err(error) => {
                    crate::logger::report_error("task-edit", "consume one-shot schedule", &error);
                }
            }
        }
    }

    pub(super) async fn clear_task_schedule(
        &mut self,
        task_id: &str,
    ) -> Result<(), crate::db::DbError> {
        if !self.scheduled_tasks.contains_key(task_id)
            || self.consume_task_schedule(task_id, None).await?
        {
            Ok(())
        } else {
            Err(crate::db::DbError::InvalidConfig(
                "task schedule changed".into(),
            ))
        }
    }

    async fn consume_task_schedule(
        &mut self,
        task_id: &str,
        due_queue: Option<&str>,
    ) -> Result<bool, crate::db::DbError> {
        let (previous, queue): (String, String) =
            sqlx::query_as("SELECT edit_properties, queue_id FROM tasks WHERE id = $1")
                .bind(task_id)
                .fetch_one(self.db.pool())
                .await?;
        let mut properties: task_edit::TaskProperties = serde_json::from_str(&previous)
            .map_err(|_| crate::db::DbError::InvalidConfig("invalid task schedule".into()))?;
        let at = properties.scheduled_at;
        if due_queue.is_some_and(|expected| expected != queue)
            || self.scheduled_tasks.get(task_id) != Some(&at)
        {
            if at > 0 {
                self.scheduled_tasks.insert(task_id.to_owned(), at);
            } else {
                self.scheduled_tasks.remove(task_id);
            }
            return Ok(false);
        }
        properties.scheduled_at = 0;
        properties.edit_id = Some(*uuid::Uuid::new_v4().as_bytes());
        let raw = serde_json::to_string(&properties)
            .map_err(|_| crate::db::DbError::InvalidConfig("schedule encoding failed".into()))?;
        let result = sqlx::query(
            "UPDATE tasks SET edit_properties = $1
             WHERE id = $2 AND edit_properties = $3 AND queue_id = $4
             AND NOT EXISTS (SELECT 1 FROM config WHERE key = $5)",
        )
        .bind(raw)
        .bind(task_id)
        .bind(previous)
        .bind(queue)
        .bind(MovePlan::journal_key(task_id))
        .execute(self.db.pool())
        .await?;
        if result.rows_affected() != 1 {
            return Ok(false);
        }
        self.scheduled_tasks.remove(task_id);
        Ok(true)
    }

    pub(super) fn limiter_for_task(
        &mut self,
        task_id: &str,
        queue_id: &str,
        limit: i64,
    ) -> crate::speed_limiter::SpeedLimiter {
        let limiter = self
            .queue_limiter_for(queue_id)
            .with_task_override(limit.max(0) as u64);
        self.task_limiters
            .insert(task_id.to_owned(), limiter.clone());
        limiter
    }
}

#[cfg(feature = "bt")]
impl DownloadManager {
    async fn detach_bt_for_task_edit(
        &mut self,
        session: &mut TaskEditSession,
    ) -> Result<(), String> {
        let task = &session.edit.original;
        if let Some(bt) = self.bt_session.clone() {
            bt.evict(&task.task_id, true)
                .await
                .map_err(|e| format!("move: {e:#}"))?;
            session.reseed = task.status == 3
                && matches!(
                    task.seeding_status,
                    super::SEEDING_STATUS_ACTIVE | super::SEEDING_STATUS_QUEUED
                );
            if let Some(seed) = bt.unregister_seeder(&task.task_id).await {
                self.db
                    .set_task_seeding_time(&task.task_id, seed.seed_time_secs)
                    .await
                    .map_err(|e| format!("db: {e:#}"))?;
            }
        }
        Ok(())
    }
}

async fn resolve_directory(path: &std::path::Path) -> Result<PathBuf, String> {
    let mut ancestor = path;
    let mut suffix = Vec::new();
    loop {
        match tokio::fs::canonicalize(ancestor).await {
            Ok(mut resolved) => {
                if !tokio::fs::metadata(&resolved)
                    .await
                    .map_err(|e| format!("move: {e}"))?
                    .is_dir()
                {
                    return Err("invalid-directory".into());
                }
                for name in suffix.into_iter().rev() {
                    resolved.push(name);
                }
                return Ok(resolved);
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                suffix.push(ancestor.file_name().ok_or("invalid-directory")?.to_owned());
                ancestor = ancestor.parent().ok_or("invalid-directory")?;
            }
            Err(error) => return Err(format!("move: {error}")),
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod ownership_tests {
    use super::*;
    use crate::{db::Db, download_manager::DownloadManagerConfig};
    use std::{path::Path, sync::Arc};

    const ID: &str = "edit-owner";

    async fn fixture(root: &Path, status: i32) -> DownloadManager {
        let db = Db::connect("sqlite::memory:").await.unwrap();
        db.seed_builtin_queues().await.unwrap();
        db.insert_task(
            ID,
            "https://example.org/input",
            "input.bin",
            root.to_str().unwrap(),
            1,
            7,
            "",
            crate::model::MAIN_QUEUE_ID,
            "",
            2,
        )
        .await
        .unwrap();
        if status != 2 {
            db.update_task_status(ID, status, "").await.unwrap();
        }
        DownloadManager::new(
            db,
            DownloadManagerConfig {
                max_concurrent: 1,
                speed_limit_bps: 0,
                upload_limit_bps: 0,
                default_save_dir: root.to_string_lossy().into_owned(),
                app_data_dir: String::new(),
                data_dir: root.to_path_buf(),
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
        .unwrap()
    }

    async fn patch(manager: &DownloadManager) -> EditTask {
        EditTask {
            task_id: ID.into(),
            expected_revision: task_edit::snapshot(&manager.db, ID).await.unwrap().revision,
            file_name: Some("moved.bin".into()),
            ..Default::default()
        }
    }

    async fn start(manager: &mut DownloadManager, patch: EditTask) -> TaskEditJob {
        let TaskEditStep::Started(job) = manager.begin_task_edit(patch).await.unwrap() else {
            panic!("relocation must leave the actor");
        };
        job
    }

    #[tokio::test]
    async fn standalone_rename_rejects_an_old_request_even_after_name_round_trip() {
        let root = tempfile::tempdir().unwrap();
        let mut manager = fixture(root.path(), 3).await;
        let input = root.path().join("input.bin");
        std::fs::write(&input, b"original").unwrap();
        let task = manager.db.load_task_by_id(ID).await.unwrap().unwrap();
        let stale = PreparedEdit::rename(&manager.db, task, "obsolete.bin")
            .await
            .unwrap();
        manager.rename_task(ID, "round-trip.bin").await.unwrap();
        manager.rename_task(ID, "input.bin").await.unwrap();
        assert_eq!(
            manager.rename_task_files(&stale).await,
            Err("edit-conflict".into())
        );
        assert_eq!(std::fs::read(input).unwrap(), b"original");
        assert!(!root.path().join("obsolete.bin").exists());
        assert!(!task_edit::storage::pending(&manager.db, ID).await.unwrap());
    }

    #[tokio::test]
    async fn standalone_rename_recovery_uses_the_durable_decision() {
        for committed in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let manager = fixture(root.path(), 3).await;
            let db = &manager.db;
            let old = root.path().join("input.bin");
            let new = root.path().join("moved.bin");
            std::fs::write(&old, b"original").unwrap();
            let task = db.load_task_by_id(ID).await.unwrap().unwrap();
            let edit = PreparedEdit::rename(db, task, "moved.bin").await.unwrap();
            let mut plan = MovePlan::new(
                &edit.original,
                &edit.updated,
                vec![(old.clone(), new.clone())],
                #[cfg(feature = "bt")]
                task_edit::storage::FlatEditCopies::new(Default::default()),
            );
            plan.bind_inputs().await.unwrap();
            plan.publish_edit(db, &edit, &tokio_util::sync::CancellationToken::new())
                .await
                .unwrap();
            if committed {
                db.commit_task_edit(&edit, Some(&mut plan)).await.unwrap();
            }
            drop(plan);
            for _ in 0..2 {
                task_edit::storage::recover(db).await.unwrap();
                let (kept, retired) = if committed {
                    (&new, &old)
                } else {
                    (&old, &new)
                };
                assert_eq!(std::fs::read(kept).unwrap(), b"original");
                assert!(!retired.exists());
                assert_eq!(
                    db.load_task_by_id(ID).await.unwrap().unwrap().file_name,
                    kept.file_name().unwrap().to_str().unwrap()
                );
                assert!(!task_edit::storage::pending(db, ID).await.unwrap());
            }
        }
    }

    #[tokio::test]
    async fn published_edit_cannot_replace_a_newer_request_or_move_its_files() {
        let root = tempfile::tempdir().unwrap();
        let mut manager = fixture(root.path(), 3).await;
        std::fs::write(root.path().join("input.bin"), b"payload").unwrap();
        let p = patch(&manager).await;
        let outcome = start(&mut manager, p).await.await;
        sqlx::query("UPDATE tasks SET extra_headers = $1 WHERE id = $2")
            .bind(r#"{"User-Agent":"newer"}"#)
            .bind(ID)
            .execute(manager.db.pool())
            .await
            .unwrap();
        assert_eq!(
            manager.finish_task_edit(outcome).await,
            Err("edit-conflict".into())
        );
        let after = task_edit::snapshot(&manager.db, ID).await.unwrap();
        assert_eq!(after.file_name, "input.bin");
        assert_eq!(after.headers["User-Agent"], "newer");
        assert_eq!(
            std::fs::read(root.path().join("input.bin")).unwrap(),
            b"payload"
        );
        assert!(!root.path().join("moved.bin").exists());
    }

    #[tokio::test]
    async fn other_manager_cannot_commit_an_outcome_for_the_same_task_id() {
        let root = tempfile::tempdir().unwrap();
        let mut first = fixture(root.path(), 2).await;
        let mut second = fixture(root.path(), 2).await;
        let p = patch(&first).await;
        let outcome = start(&mut first, p).await.await;
        let other = second.edit_jobs.begin(ID).unwrap();
        assert_eq!(
            second.finish_task_edit(outcome).await,
            Err("edit-conflict".into())
        );
        assert_eq!(
            task_edit::snapshot(&second.db, ID).await.unwrap().file_name,
            "input.bin"
        );
        assert!(!other.token().is_cancelled());
    }

    #[tokio::test]
    async fn rejected_reconnect_does_not_retry_a_previously_failed_input() {
        let root = tempfile::tempdir().unwrap();
        let mut manager = fixture(root.path(), 4).await;
        let mut p = patch(&manager).await;
        p.segments = Some(2);
        let outcome = start(&mut manager, p).await.await;
        sqlx::query(
            "CREATE TRIGGER reject_edit BEFORE UPDATE OF edit_properties ON tasks
                     BEGIN SELECT RAISE(ABORT, 'rejected edit'); END",
        )
        .execute(manager.db.pool())
        .await
        .unwrap();
        assert!(
            manager
                .finish_task_edit(outcome)
                .await
                .unwrap_err()
                .contains("rejected edit")
        );
        assert_eq!(
            manager
                .db
                .load_task_by_id(ID)
                .await
                .unwrap()
                .unwrap()
                .status,
            4
        );
        assert!(!manager.runs.active(ID));
        assert!(manager.pending_queue.is_empty());
    }

    #[tokio::test]
    async fn pause_after_publication_rolls_back_without_installing_the_edit() {
        let root = tempfile::tempdir().unwrap();
        let mut manager = fixture(root.path(), 3).await;
        std::fs::write(root.path().join("input.bin"), b"payload").unwrap();
        let p = patch(&manager).await;
        let outcome = start(&mut manager, p).await.await;
        assert!(root.path().join("moved.bin").exists());
        manager.pause_task(ID).await;
        assert_eq!(
            manager.finish_task_edit(outcome).await,
            Err("edit-cancelled".into())
        );
        assert_eq!(
            std::fs::read(root.path().join("input.bin")).unwrap(),
            b"payload"
        );
        assert!(!root.path().join("moved.bin").exists());
        assert_eq!(
            manager
                .db
                .load_task_by_id(ID)
                .await
                .unwrap()
                .unwrap()
                .status,
            3
        );
        assert!(
            manager
                .db
                .get_config(&MovePlan::journal_key(ID))
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn replaced_root_cannot_supply_the_source_to_a_delayed_job() {
        let root = tempfile::tempdir().unwrap();
        let original = root.path().join("original");
        let parked = root.path().join("parked");
        std::fs::create_dir(&original).unwrap();
        std::fs::write(original.join("input.bin"), b"payload").unwrap();
        let mut manager = fixture(&original, 3).await;
        let p = patch(&manager).await;
        let job = start(&mut manager, p).await;
        std::fs::rename(&original, &parked).unwrap();
        std::fs::create_dir(&original).unwrap();
        std::fs::write(original.join("input.bin"), b"foreign").unwrap();
        assert!(manager.finish_task_edit(job.await).await.is_err());
        assert_eq!(std::fs::read(parked.join("input.bin")).unwrap(), b"payload");
        assert_eq!(
            std::fs::read(original.join("input.bin")).unwrap(),
            b"foreign"
        );
        assert!(!original.join("moved.bin").exists());
    }

    #[tokio::test]
    async fn late_cleanup_cannot_install_an_old_schedule_or_pause_a_successor() {
        let root = tempfile::tempdir().unwrap();
        let mut manager = fixture(root.path(), 2).await;
        let mut p = patch(&manager).await;
        p.scheduled_at = Some(crate::auth::now_unix() + 600);
        let outcome = start(&mut manager, p).await.await;
        let cleanup = manager.commit_task_relocation(outcome).await.unwrap();
        let settled = cleanup.await;
        sqlx::query("UPDATE tasks SET edit_properties = '{}', status = 0 WHERE id = $1")
            .bind(ID)
            .execute(manager.db.pool())
            .await
            .unwrap();
        manager.pause_task(ID).await;
        assert_eq!(
            manager.complete_task_edit(settled).await,
            Err("edit-conflict".into())
        );
        assert!(!manager.scheduled_tasks.contains_key(ID));
        assert_eq!(
            manager
                .db
                .load_task_by_id(ID)
                .await
                .unwrap()
                .unwrap()
                .status,
            0
        );
    }

    #[tokio::test]
    async fn stale_due_tick_cannot_erase_a_later_schedule() {
        let root = tempfile::tempdir().unwrap();
        let mut manager = fixture(root.path(), 2).await;
        let later = crate::auth::now_unix() + 600;
        let mut p = patch(&manager).await;
        p.file_name = None;
        p.scheduled_at = Some(later);
        manager.begin_task_edit(p).await.unwrap();
        manager.scheduled_tasks.insert(ID.into(), 1);
        manager.tick_task_schedules().await;
        assert_eq!(manager.scheduled_tasks.get(ID), Some(&later));
        let task = manager.db.load_task_by_id(ID).await.unwrap().unwrap();
        assert_eq!(task.properties.scheduled_at, later);
        assert_eq!(task.status, 2);
    }

    #[tokio::test]
    async fn returning_to_the_same_values_does_not_revalidate_a_prior_editor() {
        let root = tempfile::tempdir().unwrap();
        let mut manager = fixture(root.path(), 2).await;
        let stale = patch(&manager).await;
        for category in ["next", ""] {
            let mut p = patch(&manager).await;
            p.file_name = None;
            p.category = Some(category.into());
            manager.begin_task_edit(p).await.unwrap();
        }
        assert!(matches!(manager.begin_task_edit(stale).await, Err(e) if e == "edit-conflict"));
    }
}

#[cfg(all(test, feature = "bt"))]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::{
        bt_downloader::FlatFileStamp,
        bt_durability::sync_dir,
        db::Db,
        download_manager::{BtMoveStart, DownloadManagerConfig},
    };
    use std::{path::Path, sync::Arc};

    const TASK_ID: &str = "flat-properties";
    const OWNERSHIP_KEY: &str = "bt_completion_flat_flat-properties";

    async fn publish_flat(
        manager: &DownloadManager,
        patch: EditTask,
        force_copy: bool,
        sync: task_edit::storage::SyncDir,
    ) -> TaskEditOutcome {
        let edit = task_edit::prepare(&manager.db, patch).await.unwrap();
        let mut plan = manager.edit_move_plan(&edit, true).await.unwrap();
        let guard = manager.edit_jobs.begin(&edit.original.task_id).unwrap();
        let result = plan
            .publish_with(
                &manager.db,
                task_edit::storage::Preparation::Edit(&edit),
                &guard.token(),
                force_copy,
                sync,
            )
            .await;
        TaskEditOutcome {
            session: TaskEditSession {
                edit,
                guard,
                interrupted: false,
                stopping: None,
                reseed: false,
            },
            plan,
            result,
        }
    }

    async fn flat_properties_fixture(root: &Path, from: &Path) -> (DownloadManager, String) {
        let db = Db::connect("sqlite::memory:").await.unwrap();
        flat_properties_in(db, root, from).await
    }

    async fn flat_properties_in(db: Db, root: &Path, from: &Path) -> (DownloadManager, String) {
        let source = from.join("extra.bin");
        std::fs::create_dir(from).unwrap();
        std::fs::write(&source, b"torrent").unwrap();
        let original = FlatFileStamp::read(&source).unwrap().unwrap();
        let ownership = serde_json::json!({
            "info_hash": "fixture",
            "names": {},
            "published_files": {"extra.bin": &original},
        })
        .to_string();

        db.seed_builtin_queues().await.unwrap();
        let id = TASK_ID;
        let from_path = from.to_str().unwrap();
        db.insert_task(
            id,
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
        db.update_task_status(id, 2, "").await.unwrap();
        db.set_config(OWNERSHIP_KEY, &ownership).await.unwrap();
        let manager = DownloadManager::new(
            db,
            DownloadManagerConfig {
                max_concurrent: 1,
                speed_limit_bps: 0,
                upload_limit_bps: 0,
                default_save_dir: from_path.to_owned(),
                app_data_dir: String::new(),
                data_dir: root.to_path_buf(),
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
        (manager, ownership)
    }

    async fn publish_flat_copy(manager: &DownloadManager, patch: EditTask) -> TaskEditOutcome {
        let outcome = publish_flat(manager, patch, true, sync_dir).await;
        assert!(outcome.result.is_ok(), "{:?}", outcome.result);
        outcome
    }

    async fn save_dir_patch(db: &Db, edited: &Path) -> EditTask {
        EditTask {
            task_id: TASK_ID.to_owned(),
            expected_revision: task_edit::snapshot(db, TASK_ID).await.unwrap().revision,
            save_dir: Some(edited.to_str().unwrap().to_owned()),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn flat_properties_changed_copy_never_retires_original() {
        for committed in [false, true] {
            for bytes in [&b"bad"[..], &b"changed"[..]] {
                let root = tempfile::tempdir().unwrap();
                let from = root.path().join("from");
                let edited = root.path().join("edited");
                let (mut manager, _) = flat_properties_fixture(root.path(), &from).await;
                let db = manager.db.clone();
                let mut outcome =
                    publish_flat_copy(&manager, save_dir_patch(&db, &edited).await).await;
                let key = outcome.plan.key();
                if committed {
                    db.commit_task_edit(&outcome.session.edit, Some(&mut outcome.plan))
                        .await
                        .unwrap();
                }
                let target = edited.join("extra.bin");
                let modified = target.metadata().unwrap().modified().unwrap();
                std::fs::write(&target, bytes).unwrap();
                std::fs::File::options()
                    .write(true)
                    .open(&target)
                    .unwrap()
                    .set_modified(modified)
                    .unwrap();
                if committed {
                    drop(outcome);
                    assert!(task_edit::storage::recover(&db).await.is_err());
                    assert!(db.get_config(&key).await.unwrap().is_some());
                } else {
                    assert!(manager.finish_task_edit(outcome).await.is_err());
                    assert_eq!(
                        db.load_task_by_id(TASK_ID).await.unwrap().unwrap().save_dir,
                        from.to_string_lossy()
                    );
                }
                assert_eq!(std::fs::read(from.join("extra.bin")).unwrap(), b"torrent");
            }
        }
    }

    #[tokio::test]
    async fn flat_properties_offline_destination_isolates_startup_and_deletion() {
        let root = tempfile::tempdir().unwrap();
        let from = root.path().join("from");
        let edited = root.path().join("edited");
        let (mut manager, _) = flat_properties_fixture(root.path(), &from).await;
        let db = manager.db.clone();
        let mut outcome = publish_flat_copy(&manager, save_dir_patch(&db, &edited).await).await;
        let key = outcome.plan.key();
        db.commit_task_edit(&outcome.session.edit, Some(&mut outcome.plan))
            .await
            .unwrap();
        drop(outcome);
        std::fs::rename(&edited, root.path().join("offline")).unwrap();
        db.insert_task(
            "other",
            "https://example.org/other",
            "other",
            from.to_str().unwrap(),
            1,
            1,
            "",
            "",
            "",
            2,
        )
        .await
        .unwrap();
        manager
            .load_and_send_all_tasks()
            .await
            .expect("load startup state");
        assert!(manager.startup_reset_done);
        assert!(manager.delete_task(TASK_ID, false).await.is_err());
        let result = manager
            .delete_tasks_batch(&[TASK_ID.to_owned(), "other".to_owned()], true)
            .await
            .unwrap();
        assert_eq!((result.deleted, result.failed), (1, 1));
        assert!(db.load_task_by_id("other").await.unwrap().is_none());
        assert!(db.get_config(&key).await.unwrap().is_some());
        assert_eq!(std::fs::read(from.join("extra.bin")).unwrap(), b"torrent");
        std::fs::rename(root.path().join("offline"), &edited).unwrap();
        task_edit::storage::recover(&db).await.unwrap();
        assert!(db.get_config(&key).await.unwrap().is_none());
        assert_eq!(std::fs::read(edited.join("extra.bin")).unwrap(), b"torrent");
        assert!(!from.join("extra.bin").exists());
    }

    #[tokio::test]
    async fn flat_properties_copy_preserves_ownership_for_move_storage() {
        let (root, db, output) = Db::isolated_output().await;
        let from = output.join("from");
        let edited = output.join("edited");
        let moved = output.join("moved");
        let source = from.join("extra.bin");
        let target = edited.join("extra.bin");
        let (mut manager, ownership) = flat_properties_in(db, root.path(), &from).await;
        std::fs::create_dir(&edited).unwrap();
        std::fs::create_dir(&moved).unwrap();
        let original = FlatFileStamp::read(&source).unwrap().unwrap();
        let db = manager.db.clone();
        let id = TASK_ID;
        let key = OWNERSHIP_KEY;
        let from_path = from.to_str().unwrap();
        let patch = save_dir_patch(&db, &edited).await;

        let interrupted = publish_flat_copy(&manager, patch.clone()).await;
        assert!(!original.same_owner(&FlatFileStamp::read(&target).unwrap().unwrap()));
        drop(interrupted);
        task_edit::storage::recover(&db).await.unwrap();
        assert_eq!(std::fs::read(&source).unwrap(), b"torrent");
        assert!(!target.exists());
        assert_eq!(
            db.get_config(key).await.unwrap().as_deref(),
            Some(ownership.as_str())
        );

        let replaced = publish_flat_copy(&manager, patch.clone()).await;
        std::fs::rename(&target, edited.join("displaced")).unwrap();
        std::fs::write(&target, b"foreign").unwrap();
        assert!(
            manager
                .finish_task_edit(replaced)
                .await
                .unwrap_err()
                .contains("target changed")
        );
        assert_eq!(std::fs::read(&target).unwrap(), b"foreign");
        assert_eq!(std::fs::read(&source).unwrap(), b"torrent");
        std::fs::remove_file(&target).unwrap();

        sqlx::query(
            "CREATE TRIGGER reject_flat_edit BEFORE UPDATE OF value ON config \
             WHEN NEW.key = 'bt_completion_flat_flat-properties' \
             BEGIN SELECT RAISE(ABORT, 'injected flat journal failure'); END",
        )
        .execute(db.pool())
        .await
        .unwrap();
        let failed = publish_flat_copy(&manager, patch.clone()).await;
        assert!(
            manager
                .finish_task_edit(failed)
                .await
                .unwrap_err()
                .contains("injected flat journal failure")
        );
        assert_eq!(
            db.load_task_by_id(id).await.unwrap().unwrap().save_dir,
            from_path
        );
        assert_eq!(
            db.get_config(key).await.unwrap().as_deref(),
            Some(ownership.as_str())
        );
        assert_eq!(std::fs::read(&source).unwrap(), b"torrent");
        assert!(!target.exists());
        sqlx::query("DROP TRIGGER reject_flat_edit")
            .execute(db.pool())
            .await
            .unwrap();

        sqlx::query(
            "CREATE TRIGGER reject_flat_cleanup_arm BEFORE UPDATE OF value ON config \
             WHEN NEW.key = 'task_edit_move_flat-properties' \
             AND json_extract(NEW.value, '$.flat.cleanup_armed') = 1 \
             BEGIN SELECT RAISE(ABORT, 'injected cleanup arm failure'); END",
        )
        .execute(db.pool())
        .await
        .unwrap();
        let failed = publish_flat_copy(&manager, patch.clone()).await;
        assert!(
            manager
                .finish_task_edit(failed)
                .await
                .unwrap_err()
                .contains("injected cleanup arm failure")
        );
        assert_eq!(
            db.load_task_by_id(id).await.unwrap().unwrap().save_dir,
            from_path
        );
        assert_eq!(
            db.get_config(key).await.unwrap().as_deref(),
            Some(ownership.as_str())
        );
        assert_eq!(std::fs::read(&source).unwrap(), b"torrent");
        assert!(!target.exists());
        sqlx::query("DROP TRIGGER reject_flat_cleanup_arm")
            .execute(db.pool())
            .await
            .unwrap();

        let mut successful = publish_flat_copy(&manager, patch).await;
        let plan = &mut successful.plan;
        plan.flat
            .prepare_replacement(&db, id, &plan.old_dir, &plan.new_dir)
            .await
            .unwrap();
        let cleanup = manager.commit_task_relocation(successful).await.unwrap();
        assert!(source.exists());
        assert!(manager.edit_jobs.is_running(id));
        db.insert_task(
            "unrelated",
            "https://example.org/other",
            "other",
            from_path,
            1,
            1,
            "",
            "",
            "",
            2,
        )
        .await
        .unwrap();
        manager
            .set_task_proxy("unrelated", "http://localhost:8080")
            .await
            .unwrap();
        assert_eq!(
            db.load_task_by_id("unrelated")
                .await
                .unwrap()
                .unwrap()
                .proxy_url,
            "http://localhost:8080"
        );
        manager.complete_task_edit(cleanup.await).await.unwrap();
        assert!(!manager.edit_jobs.is_running(id));
        assert!(!source.exists());
        assert_eq!(std::fs::read(&target).unwrap(), b"torrent");
        let BtMoveStart::Started(job) = manager
            .begin_bt_move(id, moved.to_str().unwrap(), false)
            .await
            .unwrap()
        else {
            panic!("paused torrent should start a storage move");
        };
        manager.finish_bt_move(job.await).await.unwrap();
        assert!(!target.exists());
        assert_eq!(std::fs::read(moved.join("extra.bin")).unwrap(), b"torrent");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn flat_properties_destination_ancestor_sync_failure_prevents_metadata_commit() {
        fn reject_new_parent(dir: &Path) -> std::io::Result<()> {
            if dir.ends_with("new-parent") {
                return Err(std::io::Error::other(
                    "injected destination ancestor sync failure",
                ));
            }
            sync_dir(dir)
        }

        let root = tempfile::tempdir().unwrap();
        let from = root.path().join("from");
        let edited = root.path().join("new-parent/nested");
        let source = from.join("extra.bin");
        let target = edited.join("extra.bin");
        let (mut manager, ownership) = flat_properties_fixture(root.path(), &from).await;
        let db = manager.db.clone();
        let patch = save_dir_patch(&db, &edited).await;
        let outcome = publish_flat(&manager, patch, false, reject_new_parent).await;
        let move_key = outcome.plan.key();
        assert_eq!(std::fs::read(&target).unwrap(), b"torrent");
        assert!(
            manager
                .finish_task_edit(outcome)
                .await
                .unwrap_err()
                .contains("injected destination ancestor sync failure")
        );
        assert_eq!(
            db.load_task_by_id(TASK_ID).await.unwrap().unwrap().save_dir,
            from.to_str().unwrap()
        );
        assert_eq!(
            db.get_config(OWNERSHIP_KEY).await.unwrap().as_deref(),
            Some(ownership.as_str())
        );
        assert_eq!(std::fs::read(source).unwrap(), b"torrent");
        assert!(!target.exists());
        assert!(db.get_config(&move_key).await.unwrap().is_none());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn flat_properties_cleanup_replays_absent_unlink_after_source_sync_failure() {
        use task_edit::storage::{recover, recover_with};

        fn reject_target(dir: &Path) -> std::io::Result<()> {
            if dir.ends_with("edited") {
                return Err(std::io::Error::other(
                    "injected cleanup destination sync failure",
                ));
            }
            sync_dir(dir)
        }

        fn reject_source(dir: &Path) -> std::io::Result<()> {
            if dir.ends_with("from") {
                return Err(std::io::Error::other(
                    "injected cleanup source sync failure",
                ));
            }
            sync_dir(dir)
        }

        let root = tempfile::tempdir().unwrap();
        let from = root.path().join("from");
        let edited = root.path().join("edited");
        let source = from.join("extra.bin");
        let target = edited.join("extra.bin");
        let (manager, _) = flat_properties_fixture(root.path(), &from).await;
        let db = &manager.db;
        let patch = save_dir_patch(db, &edited).await;
        let mut outcome = publish_flat_copy(&manager, patch).await;
        let move_key = outcome.plan.key();
        db.commit_task_edit(&outcome.session.edit, Some(&mut outcome.plan))
            .await
            .unwrap();
        drop(outcome);

        // Simulate an older publisher that did not record directory proofs.
        let raw = db.get_config(&move_key).await.unwrap().unwrap();
        let mut legacy: serde_json::Value = serde_json::from_str(&raw).unwrap();
        let flat = legacy["flat"].as_object_mut().unwrap();
        flat.remove("directories");
        flat.remove("cleanup_armed");
        db.set_config(&move_key, &legacy.to_string()).await.unwrap();
        assert!(
            recover_with(db, reject_target)
                .await
                .unwrap_err()
                .contains("injected cleanup destination sync failure")
        );
        assert_eq!(std::fs::read(&source).unwrap(), b"torrent");
        assert!(db.get_config(&move_key).await.unwrap().is_some());

        sqlx::query(
            "CREATE TRIGGER reject_legacy_cleanup_arm BEFORE UPDATE OF value ON config \
             WHEN NEW.key = 'task_edit_move_flat-properties' \
             AND json_extract(NEW.value, '$.flat.cleanup_armed') = 1 \
             BEGIN SELECT RAISE(ABORT, 'injected legacy cleanup arm failure'); END",
        )
        .execute(db.pool())
        .await
        .unwrap();
        assert!(
            recover(db)
                .await
                .unwrap_err()
                .contains("injected legacy cleanup arm failure")
        );
        assert_eq!(std::fs::read(&source).unwrap(), b"torrent");
        sqlx::query("DROP TRIGGER reject_legacy_cleanup_arm")
            .execute(db.pool())
            .await
            .unwrap();

        assert!(
            recover_with(db, reject_source)
                .await
                .unwrap_err()
                .contains("injected cleanup source sync failure")
        );
        assert!(!source.exists());
        assert!(db.get_config(&move_key).await.unwrap().is_some());

        let offline = root.path().join("offline");
        std::fs::rename(&from, &offline).unwrap();
        std::fs::create_dir(&from).unwrap();
        assert!(recover(db).await.unwrap_err().contains("original storage"));
        assert!(db.get_config(&move_key).await.unwrap().is_some());
        std::fs::remove_dir(&from).unwrap();
        std::fs::rename(offline, from).unwrap();

        assert!(
            recover_with(db, reject_source)
                .await
                .unwrap_err()
                .contains("injected cleanup source sync failure")
        );
        assert!(db.get_config(&move_key).await.unwrap().is_some());
        recover(db).await.unwrap();
        assert!(db.get_config(&move_key).await.unwrap().is_none());
        assert_eq!(std::fs::read(target).unwrap(), b"torrent");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn flat_properties_windows_rollback_recovers_tunneled_copy() {
        use std::{fs::FileTimes, os::windows::fs::FileTimesExt as _, time::SystemTime};

        let root = tempfile::tempdir().unwrap();
        let from = root.path().join("from");
        let source = from.join("extra.bin");
        let (manager, ownership) = flat_properties_fixture(root.path(), &from).await;
        let db = &manager.db;
        for replace_target in [false, true] {
            let edited = root.path().join(if replace_target {
                "foreign"
            } else {
                "tunneled"
            });
            let target = edited.join("extra.bin");
            let patch = save_dir_patch(db, &edited).await;
            let outcome = publish_flat_copy(&manager, patch).await;
            let move_key = outcome.plan.key();
            drop(outcome);
            let published = FlatFileStamp::read(&target).unwrap().unwrap();
            if replace_target {
                // Keep the published incarnation alive so the new file must
                // have a different file ID, even though its bytes are identical.
                std::fs::rename(&target, edited.join("displaced")).unwrap();
                std::fs::write(&target, b"torrent").unwrap();
            }
            let file = std::fs::File::options().write(true).open(&target).unwrap();
            // Reproduce the timestamp difference deterministically, without
            // relying on the size or timing of the NTFS tunneling cache.
            file.set_times(FileTimes::new().set_created(SystemTime::UNIX_EPOCH))
                .unwrap();
            drop(file);
            assert!(!published.same_owner(&FlatFileStamp::read(&target).unwrap().unwrap()));

            task_edit::storage::recover(db).await.unwrap();
            assert_eq!(std::fs::read(&source).unwrap(), b"torrent");
            if replace_target {
                assert_eq!(std::fs::read(&target).unwrap(), b"torrent");
                assert_eq!(std::fs::read(edited.join("displaced")).unwrap(), b"torrent");
            } else {
                assert!(!target.exists());
                let retry = save_dir_patch(db, &edited).await;
                let retry = publish_flat_copy(&manager, retry).await;
                drop(retry);
                task_edit::storage::recover(db).await.unwrap();
                assert!(!target.exists());
            }
            assert!(db.get_config(&move_key).await.unwrap().is_none());
            assert_eq!(
                db.get_config(OWNERSHIP_KEY).await.unwrap().as_deref(),
                Some(ownership.as_str())
            );
        }
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn flat_properties_windows_failed_publication_arm_leaves_public_name_untouched() {
        let root = tempfile::tempdir().unwrap();
        let from = root.path().join("from");
        let edited = root.path().join("edited");
        let target = edited.join("extra.bin");
        let (manager, _) = flat_properties_fixture(root.path(), &from).await;
        let db = &manager.db;
        sqlx::query(
            "CREATE TRIGGER reject_publication_arm BEFORE UPDATE OF value ON config \
             WHEN NEW.key = 'task_edit_move_flat-properties' \
             AND json_type(OLD.value, '$.flat.files') = 'object' \
             BEGIN SELECT RAISE(ABORT, 'injected Windows publication arm failure'); END",
        )
        .execute(db.pool())
        .await
        .unwrap();
        let patch = save_dir_patch(db, &edited).await;
        let outcome = publish_flat(&manager, patch, true, sync_dir).await;
        assert!(
            outcome
                .result
                .as_ref()
                .unwrap_err()
                .contains("injected Windows publication arm failure")
        );
        let move_key = outcome.plan.key();
        drop(outcome);
        assert!(!target.exists());
        // Simulate another process filling the public name before replay.
        std::fs::write(&target, b"foreign").unwrap();
        task_edit::storage::recover(db).await.unwrap();
        assert_eq!(std::fs::read(from.join("extra.bin")).unwrap(), b"torrent");
        assert_eq!(std::fs::read(&target).unwrap(), b"foreign");
        assert_eq!(
            std::fs::read_dir(&edited)
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .collect::<Vec<_>>(),
            [target]
        );
        assert!(db.get_config(&move_key).await.unwrap().is_none());
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn flat_properties_windows_existing_storage_retires_without_volume_flush() {
        use std::{fs::FileTimes, os::windows::fs::FileTimesExt as _, time::SystemTime};

        use task_edit::storage::recover_with;

        fn reject_volume_flush(_: &Path) -> std::io::Result<()> {
            Err(std::io::Error::other("injected unavailable volume flush"))
        }

        let root = tempfile::tempdir().unwrap();
        let from = root.path().join("from");
        let edited = root.path().join("edited");
        let source = from.join("extra.bin");
        let target = edited.join("extra.bin");
        let (manager, _) = flat_properties_fixture(root.path(), &from).await;
        std::fs::create_dir(&edited).unwrap();
        let db = &manager.db;
        let patch = save_dir_patch(db, &edited).await;
        let mut outcome = publish_flat(&manager, patch, false, reject_volume_flush).await;
        assert!(outcome.result.is_ok(), "{:?}", outcome.result);
        let move_key = outcome.plan.key();
        db.commit_task_edit(&outcome.session.edit, Some(&mut outcome.plan))
            .await
            .unwrap();
        drop(outcome);

        let raw = db.get_config(&move_key).await.unwrap().unwrap();
        let journal: serde_json::Value = serde_json::from_str(&raw).unwrap();
        let token = journal["flat"]["files"][target.to_str().unwrap()]["windows"]["token"].clone();
        let id = uuid::Uuid::from_bytes(serde_json::from_value(token).unwrap());
        let tombstone = from.join(format!(".fluxdown-flat-edit-{id}-retired"));

        let source_stamp = FlatFileStamp::read(&source).unwrap().unwrap();
        std::fs::write(&tombstone, b"foreign").unwrap();
        assert!(recover_with(db, reject_volume_flush).await.is_err());
        assert_eq!(std::fs::read(&tombstone).unwrap(), b"foreign");
        assert_eq!(std::fs::read(&source).unwrap(), b"torrent");
        std::fs::remove_file(&tombstone).unwrap();

        sqlx::query(
            "CREATE TRIGGER reject_flat_retired BEFORE UPDATE OF value ON config \
             WHEN NEW.key = 'task_edit_move_flat-properties' \
             BEGIN SELECT RAISE(ABORT, 'injected retirement receipt failure'); END",
        )
        .execute(db.pool())
        .await
        .unwrap();
        assert!(
            recover_with(db, reject_volume_flush)
                .await
                .unwrap_err()
                .contains("injected retirement receipt failure")
        );
        assert!(!source.exists());
        assert_eq!(std::fs::read(&tombstone).unwrap(), b"torrent");
        assert_eq!(
            db.get_config(&move_key).await.unwrap().as_deref(),
            Some(raw.as_str())
        );
        // Force the creation time mismatch even when timestamp tunneling is disabled.
        let retired = std::fs::File::options()
            .write(true)
            .open(&tombstone)
            .unwrap();
        retired
            .set_times(FileTimes::new().set_created(SystemTime::UNIX_EPOCH))
            .unwrap();
        drop(retired);
        assert!(!source_stamp.same_owner(&FlatFileStamp::read(&tombstone).unwrap().unwrap()));

        sqlx::query("DROP TRIGGER reject_flat_retired")
            .execute(db.pool())
            .await
            .unwrap();

        recover_with(db, reject_volume_flush).await.unwrap();
        assert!(!source.exists());
        assert!(!tombstone.exists());
        assert_eq!(std::fs::read(target).unwrap(), b"torrent");
        assert!(db.get_config(&move_key).await.unwrap().is_none());
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn flat_properties_windows_publishes_missing_ancestors_without_volume_flush() {
        use task_edit::storage::recover_with;

        fn reject_volume_flush(_: &Path) -> std::io::Result<()> {
            Err(std::io::Error::other("injected unavailable volume flush"))
        }

        let root = tempfile::tempdir().unwrap();
        let from = root.path().join("from");
        let missing = root.path().join("new-parent");
        let edited = missing.join("nested").join("edited");
        let moved = root.path().join("moved");
        let source = from.join("extra.bin");
        let target = edited.join("extra.bin");
        let (mut manager, _) = flat_properties_fixture(root.path(), &from).await;
        std::fs::create_dir(&moved).unwrap();
        let db = manager.db.clone();

        let patch = save_dir_patch(&db, &edited).await;
        let mut outcome = publish_flat(&manager, patch, false, reject_volume_flush).await;
        assert!(outcome.result.is_ok(), "{:?}", outcome.result);
        assert_eq!(std::fs::read(&source).unwrap(), b"torrent");
        assert_eq!(std::fs::read(&target).unwrap(), b"torrent");
        let move_key = outcome.plan.key();
        db.commit_task_edit(&outcome.session.edit, Some(&mut outcome.plan))
            .await
            .unwrap();
        drop(outcome);

        let raw = db.get_config(&move_key).await.unwrap().unwrap();
        let journal: serde_json::Value = serde_json::from_str(&raw).unwrap();
        let token = journal["flat"]["files"][target.to_str().unwrap()]["windows"]["token"].clone();
        let id = uuid::Uuid::from_bytes(serde_json::from_value(token).unwrap());
        let tombstone = from.join(format!(".fluxdown-flat-edit-{id}-retired"));
        // Simulate an interruption after moving the source to its tombstone
        // but before saving the result of the namespace barrier.
        std::fs::rename(&source, &tombstone).unwrap();
        recover_with(&db, reject_volume_flush).await.unwrap();
        assert!(!source.exists());
        assert!(!tombstone.exists());
        assert!(db.get_config(&move_key).await.unwrap().is_none());
        assert_eq!(std::fs::read(&target).unwrap(), b"torrent");

        let BtMoveStart::Started(job) = manager
            .begin_bt_move(TASK_ID, moved.to_str().unwrap(), false)
            .await
            .unwrap()
        else {
            panic!("paused torrent should start a storage move");
        };
        manager.finish_bt_move(job.await).await.unwrap();
        assert!(!target.exists());
        assert_eq!(std::fs::read(moved.join("extra.bin")).unwrap(), b"torrent");
    }
}
