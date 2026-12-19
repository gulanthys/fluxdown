//! The actor owns the old ticket through the SQL decision. Neither resolver
//! callbacks nor timer wakeups can run on the actor while it awaits that decision.
use super::{DbError, DownloadManager, DownloadProtocol, QueuedTask, requires_manual_resume};
use crate::db::resolver_retry::{Candidate, Decision};
use crate::downloader::{CapturedRequestBody, decode_captured_body, persisted_request_method};
use reqwest::header::{HeaderName, HeaderValue};

impl DownloadManager {
    // Check the request that ordinary resume will reconstruct *without* the
    // resolver. No plugin calls, probes, ticket claims or cached resolved URLs.
    async fn original_request_available(&self, candidate: &Candidate) -> Result<bool, DbError> {
        let task = &candidate.task;
        if crate::downloader::html_evidence(
            &candidate.response_mime,
            &candidate.response_name,
            crate::naming::NameSource::Disposition,
        )
        .is_some()
        {
            return Ok(false);
        }
        if !reqwest::Url::parse(&task.url).is_ok_and(|url| {
            matches!(url.scheme(), "http" | "https")
                && url.username().is_empty()
                && url.password().is_none()
        }) || (!task.origin_url.is_empty()
            && task.origin_url != task.url
            && !crate::thunder::decode_thunder_url(&task.origin_url)
                .is_ok_and(|original| original == task.url))
        {
            return Ok(false);
        }

        // A hint alone forbids speculative probes, not a user's first direct
        // request. After a prior writer we cannot establish that a guarded
        // root is still unused. Range support by itself grants no replay.
        let guarded = candidate.probe_restricted
            || candidate.initial_http_hint != 0
            || (task.properties.browser_source.is_some() && !candidate.range_verified);
        if guarded && !candidate.previous_run.is_empty() {
            return Ok(false);
        }
        let protocol = DownloadProtocol::for_source(&task.url, false, task.hls_hint);
        if (guarded || !task.request_method.is_empty()) && protocol != DownloadProtocol::Http {
            return Ok(false);
        }
        match self.replayable_requests.get(&task.task_id) {
            None if task.request_method.is_empty() => {}
            Some(request)
                if !task.request_method.is_empty()
                    && request.method == task.request_method
                    && persisted_request_method(Some(&request.method)) == task.request_method =>
            {
                let Some(body) = &request.body else {
                    return Ok(false);
                };
                if matches!(body, CapturedRequestBody::Raw { .. })
                    && decode_captured_body(body.clone()).is_err()
                {
                    return Ok(false);
                }
            }
            _ => return Ok(false),
        }

        // Resolve references using the same read-only boundary as startup.
        // Startup rechecks the live profiles; do not cache credentials here.
        match crate::task_edit::request_context(&self.db, task).await {
            Ok((cookies, referrer, headers)) => Ok(HeaderValue::from_str(&cookies).is_ok()
                && HeaderValue::from_str(&referrer).is_ok()
                && headers.iter().all(|(name, value)| {
                    HeaderName::from_bytes(name.as_bytes()).is_ok()
                        && HeaderValue::from_str(value).is_ok()
                })),
            Err(DbError::InvalidConfig(_)) => Ok(false),
            Err(error) => Err(error),
        }
    }

    fn resolver_retry_busy(&mut self, id: &str) -> bool {
        self.runs.writer_generation(id).is_some()
            || self.has_pending_resume(id)
            || self.has_pending_resolve(id)
            || self.resume_applied.contains_key(id)
            || self.browser_hosted_tasks.contains_key(id)
            || self.checksum_preludes.contains_key(id)
            || self.file_unlink_in_progress(id)
            || self.edit_jobs.is_running(id)
            || self.file_hash_jobs.is_running(id)
            || self.bt_move_running(id)
            || self.pending_queue.iter().any(|entry| entry.task_id == id)
    }

    fn resolver_queue_current(&self, candidate: &Candidate) -> bool {
        let queue_id = &candidate.task.queue_id;
        self.queues
            .get(queue_id)
            .is_some_and(|queue| queue.is_running)
            && self.queue_revisions.get(queue_id) == Some(&candidate.queue_revision)
    }

    /// Atomically transfer a failed, single-stage request to its original queue.
    /// An unresolved earlier command is settled instead of issuing a second one.
    /// `true` reports the transfer, not permission to start another download.
    ///
    /// ```no_run
    /// # async fn retry(manager: &mut fluxdown_engine::download_manager::DownloadManager) -> Result<bool, fluxdown_engine::db::DbError> {
    /// manager.ignore_plugin_retry("failed-task").await
    /// # }
    /// ```
    pub async fn ignore_plugin_retry(&mut self, id: &str) -> Result<bool, DbError> {
        let outcome = if let Some(candidate) = self.retries.frozen_decision(id) {
            // Do not look for a fresh failure, even if this one was deleted,
            // replaced or already admitted while the response was missing.
            Decision::Recorded(self.db.resolve_resolver_retry(candidate).await?)
        } else {
            if self.resolver_retry_busy(id) {
                return Ok(false);
            }
            let Some(candidate) = self.db.resolver_retry_candidate(id).await? else {
                return Ok(false);
            };
            let task = &candidate.task;
            if !self.resolver_queue_current(&candidate)
                || task.properties.scheduled_at != 0
                || requires_manual_resume(&task.error_message)
                || crate::category_route::validate_directory(&task.save_dir).is_err()
                || crate::task_edit::storage::pending(&self.db, id).await?
                || !self.original_request_available(&candidate).await?
            {
                return Ok(false);
            }
            // Store the full intent before awaiting SQL, including across cancellation.
            let candidate = self.retries.freeze_decision(candidate);
            match self.db.admit_resolver_retry(candidate).await {
                Ok(outcome) => outcome,
                Err(error) => {
                    drop(self.retries.finish_decision(id, false));
                    return Err(error);
                }
            }
        };
        let (admitted, current) = match outcome {
            Decision::Unknown(error) => return Err(error),
            Decision::Rejected => (false, true),
            Decision::Admitted => (true, true),
            Decision::Recorded(admitted) => {
                let busy = self.resolver_retry_busy(id);
                let Some(candidate) = self.retries.frozen_decision(id) else {
                    return Ok(admitted);
                };
                let current = !busy
                    && self.resolver_queue_current(candidate)
                    && self.db.resolver_retry_current(candidate, admitted).await?
                    && !crate::task_edit::storage::pending(&self.db, id).await?
                    && (!admitted || self.original_request_available(candidate).await?);
                (admitted, current)
            }
        };
        let Some(candidate) = self.retries.finish_decision(id, admitted || !current) else {
            return Ok(admitted);
        };
        if !current {
            self.sync_queue_occupancy();
            return Ok(admitted);
        }
        if !admitted {
            return Ok(false);
        }
        // Only a still-pending original intent can take this reserved queue slot.
        self.retries.reset_counts(id);
        self.pending_failure_diagnostics.remove(id);
        self.auto_failover_pending.remove(id);
        self.auto_failover_attempts.remove(id);
        self.resolved_egress.remove(id);
        self.retry_callbacks.remove(id);
        self.pending_queue
            .push_back(QueuedTask::for_resume(candidate.task));
        self.sync_queue_occupancy();
        self.emit_progress_from_db(id, 0, 0, "", 0).await;
        self.broadcast_queue_positions();
        self.drain_queue().await;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::super::{ReplayableRequest, tests::sched_manager};
    use super::{CapturedRequestBody, DbError};
    use crate::db::{Db, NewTaskRow, resolver_retry::Decision};
    use crate::model::MAIN_QUEUE_ID;
    use std::sync::Arc;
    use std::time::Duration;

    fn failed<'a>(id: &'a str, dir: &'a str) -> NewTaskRow<'a> {
        NewTaskRow {
            id,
            url: "https://example.org/file",
            file_name: id,
            save_dir: dir,
            queue_id: MAIN_QUEUE_ID,
            status: 4,
            resolver_plugin_id: "resolver",
            resolver_choice_pending: true,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn resolver_retry_failed_seal_holds_and_returns_one_expired_ticket() -> Result<(), DbError>
    {
        let root = tempfile::tempdir()?;
        let (db, _guard) = Db::open_exclusive(root.path()).await?;
        db.seed_builtin_queues().await?;
        let id = "expired";
        db.insert_new_tasks(&[failed(id, root.path().to_str().unwrap())], None)
            .await?;
        let mut manager = sched_manager(&db, 1);
        manager.load_queues().await?;
        let mut wakeups = manager.take_retry_rx().unwrap();
        assert_eq!(manager.retries.claim_auto(id, 2), Some(1));
        let ticket = manager.retries.register(id, MAIN_QUEUE_ID.into());
        manager
            .retries
            .freeze_decision(db.resolver_retry_candidate(id).await?.unwrap());
        sqlx::query(
            "CREATE TRIGGER refuse_seal BEFORE INSERT ON resolver_retry_decisions
             WHEN NEW.admitted=0 BEGIN SELECT RAISE(IGNORE); END",
        )
        .execute(db.pool())
        .await?;
        assert!(manager.ignore_plugin_retry(id).await.is_err());
        manager.resume_task_auto(ticket.clone()).await;
        manager.resume_task_auto(ticket.clone()).await;
        assert!(manager.retries.awaiting_decision(id));
        assert_eq!(manager.retries.claim_auto(id, 2), None);
        assert!(manager.retries.is_pending(id));
        assert!(wakeups.try_recv().is_err());
        assert_eq!(db.get_task_resolver(id).await?, "resolver");

        sqlx::query("DROP TRIGGER refuse_seal")
            .execute(db.pool())
            .await?;
        assert!(!manager.ignore_plugin_retry(id).await?);
        assert!(!manager.retries.awaiting_decision(id));
        assert_eq!(manager.retries.auto_attempt(id), Some(1));
        assert!(manager.pending_queue.is_empty());
        assert_eq!(db.get_task_resolver(id).await?, "resolver");
        assert_eq!(db.load_task_by_id(id).await?.unwrap().status, 4);
        let returned = tokio::time::timeout(Duration::from_secs(1), wakeups.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(&returned, &ticket));
        assert!(manager.retries.consume(&returned));
        assert!(!manager.retries.consume(&ticket));
        assert!(wakeups.try_recv().is_err());
        db.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn resolver_retry_reconciles_success_without_reissuing_after_pause() -> Result<(), DbError>
    {
        let db = Db::connect("sqlite::memory:").await?;
        db.seed_builtin_queues().await?;
        let root = tempfile::tempdir()?;
        let mut manager = sched_manager(&db, 1);
        manager.load_queues().await?;
        manager
            .runs
            .begin("occupant", MAIN_QUEUE_ID, false, None)
            .unwrap();
        for id in ["paused", "live"] {
            db.insert_new_tasks(&[failed(id, root.path().to_str().unwrap())], None)
                .await?;
            let ticket = manager.retries.register(id, MAIN_QUEUE_ID.into());
            let candidate = manager
                .retries
                .freeze_decision(db.resolver_retry_candidate(id).await?.unwrap());
            assert!(matches!(
                db.admit_resolver_retry(candidate).await?,
                Decision::Admitted
            ));
            manager.resume_task_auto(ticket.clone()).await;
            if id == "paused" {
                assert_eq!(db.reset_incomplete_tasks_to_paused().await?, [id]);
            }
            assert!(manager.ignore_plugin_retry(id).await?);
            assert!(!manager.retries.awaiting_decision(id));
            assert!(!manager.retries.consume(&ticket));
            assert!(!manager.ignore_plugin_retry(id).await?);
            assert_eq!(db.get_task_resolver(id).await?, "");
            if id == "paused" {
                assert_eq!(db.load_task_by_id(id).await?.unwrap().status, 2);
                assert!(manager.pending_queue.is_empty());
            } else {
                assert_eq!(manager.pending_queue.len(), 1);
                assert!(
                    manager
                        .pending_queue
                        .iter()
                        .any(|entry| entry.task_id == id)
                );
            }
        }
        db.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn resolver_retry_rejection_never_revives_a_replaced_failure() -> Result<(), DbError> {
        let db = Db::connect("sqlite::memory:").await?;
        db.seed_builtin_queues().await?;
        let root = tempfile::tempdir()?;
        let id = "changed";
        db.insert_new_tasks(&[failed(id, root.path().to_str().unwrap())], None)
            .await?;
        let mut manager = sched_manager(&db, 1);
        manager.load_queues().await?;
        let old = manager.retries.register(id, MAIN_QUEUE_ID.into());
        manager
            .retries
            .freeze_decision(db.resolver_retry_candidate(id).await?.unwrap());
        manager.resume_task_auto(old.clone()).await;
        db.set_task_resolver(id, "replacement").await?;
        db.set_task_resolver(id, "resolver").await?;
        assert!(!manager.ignore_plugin_retry(id).await?);
        assert!(!manager.retries.awaiting_decision(id));
        assert!(!manager.retries.is_pending(id));
        assert!(!manager.retries.consume(&old));
        assert_eq!(db.get_task_resolver(id).await?, "resolver");
        assert_eq!(db.load_task_by_id(id).await?.unwrap().status, 4);
        assert!(manager.pending_queue.is_empty());
        db.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn resolver_retry_retains_ticket_for_unavailable_originals() -> Result<(), DbError> {
        let db = Db::connect("sqlite::memory:").await?;
        db.seed_builtin_queues().await?;
        let dir = tempfile::tempdir()?;
        let dir = dir.path().to_str().unwrap();
        let mut manager = sched_manager(&db, 1);
        manager.load_queues().await?;
        manager
            .runs
            .begin("occupant", MAIN_QUEUE_ID, false, None)
            .unwrap();
        let mut page = failed("page", dir);
        page.origin_url = "https://example.org/share";
        let mut guarded = failed("guarded", dir);
        guarded.probe_restricted = true;
        let html = failed("html", dir);
        let mut legacy = failed("legacy", dir);
        let source =
            crate::task_edit::BrowserSource::from_urls(Some("https://example.org/source"), None);
        legacy.browser_source = source.as_ref();
        let mut missing = failed("missing", dir);
        missing.edit_properties = Some(r#"{"authRef":"absent::https://example.org"}"#);
        let mut malformed = failed("malformed", dir);
        malformed.extra_headers_json = r#"{"X-Task":"invalid\nvalue"}"#;
        let mut post = failed("post", dir);
        post.request_method = "POST";
        let rows = [page, guarded, legacy, html, missing, malformed, post];
        db.insert_new_tasks(&rows, None).await?;
        sqlx::query("UPDATE tasks SET resp_mime='text/html; charset=utf-8' WHERE id='html'")
            .execute(db.pool())
            .await?;
        for id in ["guarded", "legacy"] {
            let prior = db.claim_run(id, 1).await?;
            prior.set_task_range_verified(id, id == "guarded").await?;
            prior.release_run().await?;
        }
        manager.replayable_requests.insert(
            "post".into(),
            ReplayableRequest {
                method: "POST".into(),
                body: Some(CapturedRequestBody::Raw {
                    bytes_b64: "!!!".into(),
                    content_type: None,
                }),
            },
        );
        for task in rows {
            let id = task.id;
            assert_eq!(manager.retries.claim_auto(id, 1), Some(1));
            let ticket = manager.retries.register(id, MAIN_QUEUE_ID.into());
            assert!(!manager.ignore_plugin_retry(id).await?, "{id}");
            assert_eq!(manager.retries.auto_attempt(id), Some(1));
            assert!(manager.retries.consume(&ticket), "{id}");
            assert_eq!(db.get_task_resolver(id).await?, "resolver");
            assert!(db.is_task_resolver_choice_pending(id).await?);
            assert_eq!(db.load_task_by_id(id).await?.unwrap().status, 4);
        }
        assert!(manager.pending_queue.is_empty());
        db.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn resolver_retry_allows_unissued_hint_and_intact_manual_capture() -> Result<(), DbError>
    {
        let db = Db::connect("sqlite::memory:").await?;
        db.seed_builtin_queues().await?;
        let dir = tempfile::tempdir()?;
        let dir = dir.path().to_str().unwrap();
        let mut manager = sched_manager(&db, 1);
        manager.load_queues().await?;
        manager
            .runs
            .begin("occupant", MAIN_QUEUE_ID, false, None)
            .unwrap();
        let mut hint = failed("hint", dir);
        hint.probe_restricted = true;
        let mut post = failed("post", dir);
        post.request_method = "POST";
        db.insert_new_tasks(&[hint, post], None).await?;
        manager.replayable_requests.insert(
            "post".into(),
            ReplayableRequest {
                method: "POST".into(),
                body: Some(CapturedRequestBody::Urlencoded { raw: "a=b".into() }),
            },
        );
        for id in ["hint", "post"] {
            assert!(manager.ignore_plugin_retry(id).await?);
            assert_eq!(db.get_task_resolver(id).await?, "");
            assert!(!db.is_task_resolver_choice_pending(id).await?);
        }
        assert!(!db.get_task_range_verified("hint").await?);
        assert!(db.load_task_for_probe("hint").await?.unwrap().1);
        assert_eq!(db.load_task_request_method("post").await?, "POST");
        assert_eq!(manager.pending_queue.len(), 2);
        db.close().await;
        Ok(())
    }
}
