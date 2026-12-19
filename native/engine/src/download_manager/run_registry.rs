//! Actor-owned run identities, stop barriers and occupancy facts.
use super::{ActiveTaskEntry, PendingPause, TaskDone, TaskDonePhase, admission};
use crate::db::RunExit;
use std::collections::HashMap;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

#[derive(Default)]
pub(super) struct Registry {
    pub(super) host_stop: Option<CancellationToken>,
    progress: Option<tokio::sync::mpsc::WeakSender<super::ProgressUpdate>>,
    // Generation is unique across this registry. A stop moves the slot to
    // pending_pauses but keeps this same writer through the last flush.
    writers: HashMap<u64, super::Db>,
    unconfirmed: HashMap<u64, PendingExit>,
    active_tasks: HashMap<String, ActiveTaskEntry>,
    pending_pauses: HashMap<String, PendingPause>,
    awaiting_decision: HashMap<String, u64>,
    generation: u64,
}

struct PendingExit {
    choice: Option<crate::selection::FileExistsChoice>,
    attempts: u8,
    timer: Option<JoinHandle<()>>,
}

impl Drop for PendingExit {
    fn drop(&mut self) {
        if let Some(timer) = self.timer.take() {
            timer.abort();
        }
    }
}

pub(super) struct Stopped {
    pub(super) flushing: bool,
    #[cfg(feature = "bt")]
    pub(super) is_bt: bool,
}

impl Registry {
    pub(super) fn bind_progress(
        &mut self,
        tx: tokio::sync::mpsc::WeakSender<super::ProgressUpdate>,
    ) {
        self.progress = Some(tx);
    }

    pub(super) async fn claim_writer(
        &mut self,
        db: &super::Db,
        id: &str,
        generation: u64,
    ) -> Result<super::Db, super::DbError> {
        self.claim_scoped_writer(db, id, generation, None).await
    }

    pub(super) async fn claim_scoped_writer(
        &mut self,
        db: &super::Db,
        id: &str,
        generation: u64,
        installation: Option<(&str, &crate::intercept::drive::LocalHooks)>,
    ) -> Result<super::Db, super::DbError> {
        if !self.current(id, generation) || self.writers.contains_key(&generation) {
            return Err(sqlx::Error::RowNotFound.into());
        }
        let writer = match installation {
            None => db.claim_run(id, generation).await?,
            Some(plan) => db.claim_scoped_run(id, generation, Some(plan)).await?,
        };
        if let Some(tx) = &self.progress {
            writer.bind_run_progress(tx.clone())?;
        }
        self.writers.insert(generation, writer.clone());
        Ok(writer)
    }

    // Resolver-only entries have no transfer writer. Their control writes
    // still require the database row to be idle.
    pub(super) fn control_db<'a>(&'a self, idle: &'a super::Db, id: &str) -> &'a super::Db {
        self.writer_generation(id)
            .and_then(|g| self.writers.get(&g))
            .unwrap_or(idle)
    }

    async fn retire_writer(
        &mut self,
        id: &str,
        generation: u64,
        exit: RunExit,
    ) -> Result<Option<super::TaskInfo>, super::DbError> {
        if self.writer_generation(id) != Some(generation) {
            return Err(sqlx::Error::RowNotFound.into());
        }
        let Some(db) = self.writers.get(&generation) else {
            return Ok(None);
        };
        let task = if self.unconfirmed.contains_key(&generation)
            && let Some(task) = db.confirmed_retirement().await?
        {
            task
        } else {
            db.retire_run(exit).await?
        };
        self.unconfirmed.remove(&generation);
        self.writers.remove(&generation);
        Ok(Some(task))
    }

    // A transfer sends its terminal permit as its last operation. A message
    // alone does not prove that it has dropped its files or stopped writing.
    pub(super) async fn finish_transfer(
        &mut self,
        done: &TaskDone,
    ) -> Result<Option<super::TaskInfo>, super::DbError> {
        let id = done.task_id.as_str();
        if self.writer_generation(id) != Some(done.generation) {
            return Err(sqlx::Error::RowNotFound.into());
        }
        if self.writers.contains_key(&done.generation) {
            let slot = self
                .active_tasks
                .get_mut(id)
                .map(|entry| &mut entry.handle)
                .or_else(|| {
                    self.pending_pauses
                        .get_mut(id)
                        .map(|entry| &mut entry.handle)
                });
            if let Some(slot) = slot
                && let Some(handle) = slot.as_mut()
            {
                if let Err(error) = handle.await {
                    crate::logger::report_error("download-manager", "join terminal worker", &error);
                }
                *slot = None;
            }
        }
        let exit = match done.phase {
            TaskDonePhase::DecisionReady(choice) if !self.stopping(id, done.generation) => {
                crate::file_exists::ExistsDecision::from_choice(choice)
                    .map_or(RunExit::Park, RunExit::Decide)
            }
            _ => RunExit::Park,
        };
        self.retire_writer(id, done.generation, exit).await
    }

    // Keep the receipt, not a second worker. A blocked mailbox may delay the
    // retry, but never blocks the actor or lets admission cross the barrier.
    pub(super) fn defer_exit(&mut self, done: &TaskDone, tx: &tokio::sync::mpsc::Sender<TaskDone>) {
        let generation = done.generation;
        let pending = self
            .unconfirmed
            .entry(generation)
            .or_insert_with(|| PendingExit {
                choice: match done.phase {
                    TaskDonePhase::DecisionReady(choice) => Some(choice),
                    _ => None,
                },
                attempts: 0,
                timer: None,
            });
        if pending.attempts >= 3 {
            tracing::error!(
                generation,
                "retirement remains fenced until explicit recovery"
            );
            return;
        }
        if let Some(timer) = pending.timer.take() {
            timer.abort();
        }
        let delay = std::time::Duration::from_secs(2 << pending.attempts);
        pending.attempts += 1;
        let retry = TaskDone {
            task_id: done.task_id.clone(),
            generation,
            phase: pending
                .choice
                .map_or(TaskDonePhase::Finished, TaskDonePhase::DecisionReady),
        };
        let tx = tx.clone();
        pending.timer = Some(tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            super::send_task_done(&tx, retry).await;
        }));
    }

    pub(super) async fn abort_dispatch(
        &mut self,
        id: &str,
        generation: u64,
        tx: &tokio::sync::mpsc::Sender<TaskDone>,
    ) {
        match self.retire_writer(id, generation, RunExit::Park).await {
            Ok(_) => {
                self.retire_active(id, generation);
            }
            Err(error) => {
                tracing::error!(task_id = id, generation, %error, "dispatch retirement not confirmed; retaining barrier");
                self.defer_exit(&TaskDone::finished(id.to_owned(), generation), tx);
            }
        }
    }

    async fn revoke_shutdown_writers(&mut self) -> bool {
        let mut retired = true;
        for (generation, db) in self.writers.drain() {
            if let Err(error) = db.release_run().await {
                retired = false;
                tracing::error!(generation, %error, "writer needs recovery on next exclusive open");
            }
        }
        retired
    }

    pub(super) fn active(&self, id: &str) -> bool {
        self.active_tasks.contains_key(id)
    }

    pub(super) fn flushing(&self, id: &str) -> bool {
        self.pending_pauses.contains_key(id)
    }

    pub(super) fn active_count(&self) -> usize {
        self.active_tasks.len()
    }

    pub(super) fn active_ids(&self) -> impl Iterator<Item = &String> {
        self.active_tasks.keys()
    }

    pub(super) fn active_generation(&self, id: &str) -> Option<u64> {
        Some(self.active_tasks.get(id)?.generation)
    }

    pub(super) fn writer_generation(&self, id: &str) -> Option<u64> {
        self.active_generation(id)
            .or_else(|| self.pending_pauses.get(id).map(|p| p.generation))
    }

    pub(super) fn has_worker(&self, id: &str) -> bool {
        self.active_tasks
            .get(id)
            .is_some_and(|entry| entry.handle.is_some())
    }

    pub(super) fn is_waiting(&self, id: &str, generation: u64) -> bool {
        self.awaiting_decision.get(id) == Some(&generation)
    }

    pub(super) fn can_publish(&self, id: &str, generation: u64) -> bool {
        self.active_tasks.get(id).is_some_and(|entry| {
            entry.generation == generation
                && !entry.token.is_cancelled()
                && !self.is_waiting(id, generation)
        })
    }

    pub(super) fn proxy_workers(&self) -> impl Iterator<Item = &String> {
        self.active_tasks
            .iter()
            .filter_map(|(id, entry)| (entry.handle.is_some() && !entry.is_bt).then_some(id))
    }

    #[cfg(feature = "bt")]
    pub(super) fn bt_ids(&self) -> impl Iterator<Item = &String> {
        self.active_tasks
            .iter()
            .filter_map(|(id, entry)| entry.is_bt.then_some(id))
    }

    pub(super) fn queue_members(&self) -> impl Iterator<Item = (&String, &String)> {
        self.active_tasks
            .iter()
            .map(|(id, entry)| (id, &entry.queue_id))
            .chain(self.pending_pauses.iter().filter_map(|(id, pending)| {
                pending
                    .intent
                    .resume_requested()
                    .then_some((id, &pending.queue_id))
            }))
    }

    pub(super) fn resuming_ids(&self) -> impl Iterator<Item = &String> {
        self.pending_pauses
            .iter()
            .filter_map(|(id, pending)| pending.intent.resume_requested().then_some(id))
    }

    pub(super) fn resuming(&self, id: &str) -> bool {
        self.pending_pauses
            .get(id)
            .is_some_and(|pending| pending.intent.resume_requested())
    }

    pub(super) fn request_resume(&mut self, id: &str) -> bool {
        let Some(pending) = self.pending_pauses.get_mut(id) else {
            return false;
        };
        pending.intent.request_resume();
        true
    }

    pub(super) fn withdraw_resume(&mut self, id: &str) -> Option<(u64, bool)> {
        let pending = self.pending_pauses.get_mut(id)?;
        let requested = pending.intent.resume_requested();
        pending.intent.withdraw_resume();
        Some((pending.generation, requested))
    }

    pub(super) fn repeat_pause(&mut self, id: &str, notify: bool) -> Option<bool> {
        Some(self.pending_pauses.get_mut(id)?.intent.pause(notify))
    }

    pub(super) fn park_after_cancel(&mut self, id: &str) {
        if let Some(pending) = self.pending_pauses.get_mut(id) {
            pending.intent.park_after_cancel();
        }
    }

    // Persisting a failure does not retire the worker. An explicit retry
    // replaces automatic retry only after that generation sends its receipt.
    pub(super) fn defer_failed_retry(&mut self, id: &str) -> bool {
        let mut intent = super::StopIntent::cancelled();
        intent.request_resume();
        self.stop(id, intent)
            .is_some_and(|stopped| stopped.flushing)
    }

    pub(super) fn cancel(&mut self, id: &str) -> Option<Stopped> {
        if let Some(pending) = self.pending_pauses.get_mut(id) {
            pending.intent = super::StopIntent::cancelled();
            return None;
        }
        self.stop(id, super::StopIntent::cancelled())
    }

    pub(super) fn move_to_queue(&mut self, id: &str, queue: &str) {
        if let Some(entry) = self.active_tasks.get_mut(id) {
            queue.clone_into(&mut entry.queue_id);
        } else if let Some(pending) = self.pending_pauses.get_mut(id) {
            queue.clone_into(&mut pending.queue_id);
        }
    }

    pub(super) fn reassign_queue(&mut self, from: &str, to: &str) {
        for queue in self
            .active_tasks
            .values_mut()
            .map(|e| &mut e.queue_id)
            .chain(self.pending_pauses.values_mut().map(|p| &mut p.queue_id))
        {
            if queue == from {
                to.clone_into(queue);
            }
        }
    }

    pub(super) fn request_deletion(&mut self, id: &str) {
        if let Some(entry) = self.active_tasks.get(id) {
            if let Some(discard) = &entry.hls_discard {
                discard.cancel();
            }
            entry.token.cancel();
        } else if let Some(pending) = self.pending_pauses.get_mut(id) {
            if let Some(discard) = &pending.hls_discard {
                discard.cancel();
            }
            pending.intent.withdraw_resume();
        }
    }

    // Keep the handle registered across await, including cancellation of the
    // deleting future. Consume the completed handle exactly once.
    pub(super) async fn join_for_deletion(
        &mut self,
        id: &str,
        deadline: tokio::time::Instant,
    ) -> Result<Option<super::TaskInfo>, ()> {
        let slot = if let Some(entry) = self.active_tasks.get_mut(id) {
            &mut entry.handle
        } else if let Some(pending) = self.pending_pauses.get_mut(id) {
            &mut pending.handle
        } else {
            return Ok(None);
        };
        if let Some(handle) = slot {
            if super::wait_for_download_exit(handle, deadline, "wait for deleted download").await {
                return Err(());
            }
            *slot = None;
        }
        let Some(generation) = self.writer_generation(id) else {
            return Ok(None);
        };
        let task = self.retire_writer(id, generation, RunExit::Park).await.map_err(|error| {
            tracing::error!(task_id = id, generation, %error, "deletion retirement not confirmed; retaining barrier");
        })?;
        if task.is_some() {
            self.retire_deleted(id);
        }
        Ok(task)
    }

    pub(super) fn retire_deleted(&mut self, id: &str) {
        if self
            .active_tasks
            .get(id)
            .is_some_and(|e| e.handle.is_none() && e.token.is_cancelled())
        {
            self.active_tasks.remove(id);
            self.awaiting_decision.remove(id);
        }
        if self
            .pending_pauses
            .get(id)
            .is_some_and(|p| p.handle.is_none())
        {
            self.pending_pauses.remove(id);
        }
    }

    pub(super) fn probe(
        &self,
        id: &str,
    ) -> Option<(
        &super::SiteUserAgentRules,
        Option<&super::ActiveRequestIdentity>,
    )> {
        let entry = self.active_tasks.get(id)?;
        (!self.is_waiting(id, entry.generation)).then_some((
            &entry.site_user_agent_rules,
            entry.active_identity.as_deref(),
        ))
    }

    pub(super) fn set_rules(
        &mut self,
        id: &str,
        generation: u64,
        rules: &super::SiteUserAgentRules,
    ) {
        if let Some(entry) = self
            .active_tasks
            .get_mut(id)
            .filter(|e| e.generation == generation)
        {
            entry.site_user_agent_rules.clone_from(rules);
        }
    }

    pub(super) fn track_identity(
        &mut self,
        params: &super::DownloadParams,
    ) -> Option<std::sync::Arc<super::ActiveRequestIdentity>> {
        let entry = self.active_tasks.get_mut(&params.task_id)?;
        if entry.generation != params.spawn_gen as u64 {
            return None;
        }
        let identity = std::sync::Arc::new(super::ActiveRequestIdentity::new(
            &params.url,
            &params.run_meta.user_agent,
            &params.spec,
        ));
        entry.active_identity = Some(std::sync::Arc::clone(&identity));
        Some(identity)
    }

    pub(super) fn cancel_all(&self) {
        for entry in self.active_tasks.values() {
            entry.token.cancel();
        }
    }

    pub(super) fn begin(
        &mut self,
        id: &str,
        queue: &str,
        is_bt: bool,
        rules: super::SiteUserAgentRules,
    ) -> Option<(u64, CancellationToken)> {
        if self.active_tasks.contains_key(id) || self.pending_pauses.contains_key(id) {
            tracing::warn!(task_id = id, "refusing second writer before retirement");
            return None;
        }
        let token = match &self.host_stop {
            Some(stop) => {
                let token = stop.child_token();
                if token.is_cancelled() {
                    return None;
                }
                token
            }
            None => CancellationToken::new(),
        };
        let generation = self.next_generation();
        self.active_tasks.insert(
            id.to_owned(),
            ActiveTaskEntry {
                generation,
                token: token.clone(),
                handle: None,
                queue_id: queue.to_owned(),
                is_bt,
                hls_discard: None,
                site_user_agent_rules: rules,
                active_identity: None,
            },
        );
        Some((generation, token))
    }

    pub(super) fn attach(
        &mut self,
        id: &str,
        generation: u64,
        handle: JoinHandle<()>,
        discard: Option<CancellationToken>,
    ) {
        if let Some(entry) = self.active_tasks.get_mut(id)
            && entry.generation == generation
            && entry.handle.is_none()
        {
            entry.handle = Some(handle);
            entry.hls_discard = discard;
        } else {
            handle.abort();
            tracing::error!(
                task_id = id,
                generation,
                "worker lost its registration before attachment"
            );
        }
    }

    pub(super) fn shutdown(&mut self) -> Vec<(u64, JoinHandle<()>)> {
        self.unconfirmed.clear();
        let mut handles = Vec::with_capacity(self.active_tasks.len() + self.pending_pauses.len());
        for (_, entry) in self.active_tasks.drain() {
            entry.token.cancel();
            if let Some(handle) = entry.handle {
                handles.push((entry.generation, handle));
            }
        }
        for (_, pending) in self.pending_pauses.drain() {
            if let Some(handle) = pending.handle {
                handles.push((pending.generation, handle));
            }
        }
        self.awaiting_decision.clear();
        handles
    }

    pub(super) async fn join_shutdown(
        &mut self,
        handles: Vec<(u64, JoinHandle<()>)>,
        deadline: tokio::time::Instant,
    ) -> bool {
        let mut joined = true;
        for (generation, mut handle) in handles {
            if super::wait_for_download_exit(&mut handle, deadline, "wait for download shutdown")
                .await
            {
                handle.abort();
                joined = false;
                // Cancellation is not a death certificate. Keep the persisted
                // nonce until the next exclusive open, never authorize takeover.
                self.writers.remove(&generation);
                tracing::warn!(
                    generation,
                    "unconfirmed shutdown; writer fenced until recovery"
                );
            }
        }
        self.revoke_shutdown_writers().await && joined
    }

    // Remove admission and retain the writer in one actor turn, before any await.
    pub(super) fn stop(&mut self, id: &str, intent: super::StopIntent) -> Option<Stopped> {
        let (key, entry) = self.active_tasks.remove_entry(id)?;
        self.awaiting_decision.remove(id);
        entry.token.cancel();
        let stopped = Stopped {
            flushing: entry.handle.is_some() || self.writers.contains_key(&entry.generation),
            #[cfg(feature = "bt")]
            is_bt: entry.is_bt,
        };
        if stopped.flushing {
            self.pending_pauses.insert(
                key,
                PendingPause {
                    intent,
                    generation: entry.generation,
                    handle: entry.handle,
                    hls_discard: entry.hls_discard,
                    queue_id: entry.queue_id,
                    is_bt: entry.is_bt,
                },
            );
        }
        Some(stopped)
    }

    pub(super) fn stopping(&self, id: &str, generation: u64) -> bool {
        self.pending_pauses
            .get(id)
            .is_some_and(|pending| pending.generation == generation)
    }

    pub(super) fn current(&self, id: &str, generation: u64) -> bool {
        self.active_tasks
            .get(id)
            .is_some_and(|entry| entry.generation == generation)
    }

    pub(super) fn park_decision(&mut self, id: &str, generation: u64) -> bool {
        if !self.current(id, generation) || self.awaiting_decision.get(id) == Some(&generation) {
            return false;
        }
        self.awaiting_decision.insert(id.to_owned(), generation);
        true
    }

    pub(super) fn take_decision(&mut self, id: &str, generation: u64) -> bool {
        if !self.current(id, generation) || self.awaiting_decision.get(id) != Some(&generation) {
            return false;
        }
        self.awaiting_decision.remove(id);
        self.active_tasks.remove(id);
        true
    }

    pub(super) fn retire_active(&mut self, id: &str, generation: u64) -> bool {
        if !self.current(id, generation) {
            return false;
        }
        self.awaiting_decision.remove(id);
        self.active_tasks.remove(id);
        true
    }

    pub(super) fn retire_pause(&mut self, id: &str, generation: u64) -> Option<PendingPause> {
        if self.pending_pauses.get(id)?.generation != generation {
            return None;
        }
        self.pending_pauses.remove(id)
    }

    pub(super) fn next_generation(&mut self) -> u64 {
        self.generation += 1;
        self.generation
    }

    #[cfg(test)]
    pub(super) fn generation(&self) -> u64 {
        self.generation
    }

    pub(super) fn reject_receipt(&mut self, done: &TaskDone) -> bool {
        let id = done.task_id.as_str();
        let generation = done.generation;
        let stopping = self.stopping(id, generation);
        match &done.phase {
            // Auxiliary jobs have their own ownership and response channels.
            TaskDonePhase::ReuseCandidate(_) => return false,
            #[cfg(all(feature = "bt", feature = "plugins"))]
            TaskDonePhase::BtArchiveWorkReady => return false,
            TaskDonePhase::AwaitingDecision => {
                return !self.current(id, generation) || self.is_waiting(id, generation);
            }
            TaskDonePhase::DecisionReady(_) if !stopping => {
                return !self.current(id, generation) || !self.is_waiting(id, generation);
            }
            TaskDonePhase::Finished | TaskDonePhase::DecisionReady(_) => {}
        }
        match self.active_generation(id) {
            Some(current) if current == generation => false,
            None => !stopping,
            Some(_) => {
                // Retire only the old barrier, never the successor's limiter or slot.
                if stopping {
                    self.pending_pauses.remove(id);
                }
                true
            }
        }
    }
}

#[cfg(test)]
impl Registry {
    pub(super) fn fixture_active(&mut self) -> &mut HashMap<String, ActiveTaskEntry> {
        &mut self.active_tasks
    }

    pub(super) fn fixture_pauses(&mut self) -> &mut HashMap<String, PendingPause> {
        &mut self.pending_pauses
    }

    pub(super) fn test_active(&self) -> &HashMap<String, ActiveTaskEntry> {
        &self.active_tasks
    }

    pub(super) fn test_pauses(&self) -> &HashMap<String, PendingPause> {
        &self.pending_pauses
    }
}

impl admission::Occupancy for Registry {
    fn occupied(&self, queue: Option<&str>) -> impl Iterator<Item = ()> {
        let matches = move |id: &str| queue.is_none_or(|wanted| wanted == id);
        let running = self.active_tasks.iter().filter_map(move |(id, entry)| {
            (!entry.is_bt
                && matches(&entry.queue_id)
                && self.awaiting_decision.get(id) != Some(&entry.generation))
            .then_some(())
        });
        // A reconnect retains its slot until the old writer finishes flushing.
        running.chain(self.pending_pauses.values().filter_map(move |pending| {
            (pending.intent.resume_requested() && !pending.is_bt && matches(&pending.queue_id))
                .then_some(())
        }))
    }
}
