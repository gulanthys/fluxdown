//! A resolver escape is one conditional transfer of a failed task to the queue.
//! The operation ID becomes the pending run nonce, fencing the failed worker.
use super::retry_cycle::{Budget, Key};
use super::{Backend, Db, DbError, EngineWriteGuard, TASK_COLUMNS, TaskInfo, task_from_row};
use sqlx::{Any, AssertSqlSafe, Row, Transaction};

pub(crate) struct Candidate {
    pub(crate) task: TaskInfo,
    operation: String,
    budget: Budget,
    pub(crate) queue_revision: i64,
    revision: i64,
    request_revision: i64,
    pub(crate) previous_run: String,
    pub(crate) probe_restricted: bool,
    pub(crate) range_verified: bool,
    pub(crate) initial_http_hint: i64,
    pub(crate) response_name: String,
    pub(crate) response_mime: String,
    resolver: String,
    choice: i32,
}

pub(crate) enum Decision {
    Admitted,
    Rejected,
    /// The original transaction is settled. This is not a new queue permit.
    Recorded(bool),
    Unknown(DbError),
}

// An RSS backlink can outlive a lost item marker on the task. Only the
// matching direct enclosure is independent of the feed's resolver.
const DIRECT: &str =
    "status=4 AND worker_nonce='' AND TRIM(resolver_plugin_id)<>'' AND resolver_choice_pending IN (0,1)
    AND resolver_item='' AND group_id='' AND manifest_singleton=0 AND html_only=0
    AND offline_delivery='' AND offline_audio_cleanup='' AND finalize_receipt=''
    AND probe_restricted IN (0,1) AND range_verified IN (0,1) AND initial_http_hint>=-1
    AND (rss_source_id='' OR EXISTS (SELECT 1 FROM rss_items
        WHERE task_id=tasks.id AND source_id=tasks.rss_source_id AND enclosure_url=tasks.url))
    AND NOT EXISTS (SELECT 1 FROM rss_items WHERE task_id=tasks.id
        AND (source_id<>tasks.rss_source_id OR resolver_item<>'' OR enclosure_url<>tasks.url))
    AND file_missing=0 AND downloaded_bytes=0 AND http_single_resume_bytes=0
    AND http_resume_identity='' AND http_partial_name='' AND http_checksum_discard=''
    AND orig_etag='' AND orig_last_modified=''
    AND audio_partial_name='' AND audio_output_name='' AND audio_url='' AND source_changed=0
    AND NOT EXISTS (SELECT 1 FROM removal_plans WHERE task_id=tasks.id)
    AND NOT EXISTS (SELECT 1 FROM output_publications WHERE task_id=tasks.id)
    AND NOT EXISTS (SELECT 1 FROM task_segments WHERE task_id=tasks.id AND downloaded_bytes<>0)
    AND NOT EXISTS (SELECT 1 FROM task_artifacts WHERE task_id=tasks.id)";

impl Db {
    pub(crate) async fn resolver_retry_candidate(
        &self,
        id: &str,
    ) -> Result<Option<Candidate>, DbError> {
        let sql = format!("SELECT {TASK_COLUMNS}, result_revision, request_revision, run_nonce,
            probe_restricted, range_verified, initial_http_hint, resp_name, resp_mime, resolver_plugin_id,
            resolver_choice_pending, (SELECT control_revision FROM queues WHERE id=tasks.queue_id) AS q_revision
            FROM tasks WHERE id=$1 AND {DIRECT} AND EXISTS
            (SELECT 1 FROM queues WHERE id=tasks.queue_id AND is_running=1 AND control_pending='')");
        let Some(row) = sqlx::query(AssertSqlSafe(sql))
            .bind(id)
            .fetch_optional(self.pool())
            .await?
        else {
            return Ok(None);
        };
        let budget = self.retry_budget(id).await?;
        let revision = row.try_get("result_revision")?;
        let request_revision = row.try_get("request_revision")?;
        if budget.failure != revision || budget.request != request_revision {
            return Ok(None);
        }
        Ok(Some(Candidate {
            task: task_from_row(&row)?,
            operation: uuid::Uuid::new_v4().to_string(),
            budget,
            queue_revision: row.try_get("q_revision")?,
            revision,
            request_revision,
            previous_run: row.try_get("run_nonce")?,
            probe_restricted: row.try_get::<i32, _>("probe_restricted")? != 0,
            range_verified: row.try_get::<i32, _>("range_verified")? != 0,
            initial_http_hint: row.try_get("initial_http_hint")?,
            response_name: row.try_get("resp_name")?,
            response_mime: row.try_get("resp_mime")?,
            resolver: row.try_get("resolver_plugin_id")?,
            choice: row.try_get("resolver_choice_pending")?,
        }))
    }

    pub(crate) async fn admit_resolver_retry(
        &self,
        candidate: &Candidate,
    ) -> Result<Decision, DbError> {
        if self.run.is_some() {
            return Ok(Decision::Rejected);
        }
        let mut write = self.durable_storage_write().await?;
        let mut tx = write.begin().await?;
        match candidate.apply(self, &mut tx).await {
            Ok(Decision::Admitted) => {}
            outcome => {
                let rollback = tx.rollback().await;
                if let Err(error) = write.finish(rollback).await {
                    return Ok(Decision::Unknown(error));
                }
                return outcome;
            }
        }
        match tx.commit().await {
            Ok(()) => write.finish(Ok(Decision::Admitted)).await,
            Err(source) => {
                write.connection.close_on_drop();
                drop(write);
                tracing::warn!(%source, operation = %candidate.operation, "resolver retry commit unconfirmed");
                Ok(match self.resolve_resolver_retry(candidate).await {
                    Ok(admitted) => Decision::Recorded(admitted),
                    Err(error) => Decision::Unknown(error),
                })
            }
        }
    }

    /// Settle only the frozen operation, never replay its business write. A
    /// private in-memory database has no external lease or competing owner.
    pub(crate) async fn resolve_resolver_retry(
        &self,
        candidate: &Candidate,
    ) -> Result<bool, DbError> {
        if self.run.is_some() {
            return Err(DbError::InvalidConfig(
                "a worker cannot settle a resolver retry".into(),
            ));
        }
        let guard = self.writer.as_ref().map(|lease| EngineWriteGuard {
            lease: lease.clone(),
        });
        if let Some(guard) = &guard {
            guard.verify_lease().await?;
        }
        let admitted = candidate.reconcile(self).await?;
        if let Some(guard) = &guard {
            guard.verify_lease().await?;
        }
        Ok(admitted)
    }

    /// Historical success survives a pause, a new run and even deletion. Only
    /// the still-unclaimed intent (or original failure) can be handed back.
    pub(crate) async fn resolver_retry_current(
        &self,
        candidate: &Candidate,
        admitted: bool,
    ) -> Result<bool, DbError> {
        if admitted {
            let mut connection = self.pool().acquire().await?;
            return candidate.pending(&mut connection).await;
        }
        let sql = format!(
            "SELECT 1 FROM tasks WHERE id=$1 AND result_revision=$2 AND request_revision=$3
             AND run_nonce=$4 AND resolver_plugin_id=$5 AND resolver_choice_pending=$6
             AND queue_id=$7 AND created_at=$8 AND url=$9 AND {DIRECT}
             AND EXISTS (SELECT 1 FROM queues WHERE id=$7 AND control_revision=$10
                 AND is_running=1 AND control_pending='')
             AND COALESCE((SELECT cycle FROM task_retry_cycles WHERE task_id=$1),'')=$11
             AND COALESCE((SELECT revision FROM task_retry_cycles WHERE task_id=$1),0)=$12"
        );
        Ok(sqlx::query(AssertSqlSafe(sql))
            .bind(&candidate.task.task_id)
            .bind(candidate.revision)
            .bind(candidate.request_revision)
            .bind(&candidate.previous_run)
            .bind(&candidate.resolver)
            .bind(candidate.choice)
            .bind(&candidate.task.queue_id)
            .bind(&candidate.task.created_at)
            .bind(&candidate.task.url)
            .bind(candidate.queue_revision)
            .bind(&candidate.budget.cycle)
            .bind(candidate.budget.revision)
            .fetch_optional(self.pool())
            .await?
            .is_some())
    }
}

impl Candidate {
    fn cycle_key(&self) -> Key<'_> {
        Key {
            number: &self.operation,
            task: &self.task.task_id,
            expected: &self.budget,
            intent: "resolver",
        }
    }

    async fn reserve(
        &self,
        tx: &mut Transaction<'_, Any>,
        admitted: bool,
    ) -> Result<bool, DbError> {
        let inserted = sqlx::query(
            "INSERT INTO resolver_retry_decisions(operation_id,task_id,result_revision,
             previous_run,resolver,queue_id,queue_revision,admitted) VALUES($1,$2,$3,$4,$5,$6,$7,$8)
             ON CONFLICT(operation_id) DO NOTHING RETURNING operation_id",
        )
        .bind(&self.operation)
        .bind(&self.task.task_id)
        .bind(self.revision)
        .bind(&self.previous_run)
        .bind(&self.resolver)
        .bind(&self.task.queue_id)
        .bind(self.queue_revision)
        .bind(i32::from(admitted))
        .fetch_optional(&mut **tx)
        .await?
        .is_some();
        if inserted && !self.cycle_key().reserve(tx, admitted).await? {
            return Err(DbError::InvalidConfig(
                "conflicting resolver cycle receipt".into(),
            ));
        }
        Ok(inserted)
    }

    async fn decision(&self, tx: &mut Transaction<'_, Any>) -> Result<Option<bool>, DbError> {
        let recorded: Option<i32> = sqlx::query_scalar(
            "SELECT CASE WHEN operation_id=$1 AND task_id=$2 AND result_revision=$3 AND previous_run=$4
            AND resolver=$5 AND queue_id=$6 AND queue_revision=$7 THEN admitted ELSE -1 END
            FROM resolver_retry_decisions WHERE operation_id=$1",
        )
        .bind(&self.operation)
        .bind(&self.task.task_id)
        .bind(self.revision)
        .bind(&self.previous_run)
        .bind(&self.resolver)
        .bind(&self.task.queue_id)
        .bind(self.queue_revision)
        .fetch_optional(&mut **tx)
        .await?;
        match recorded {
            None => Ok(None),
            Some(value @ (0 | 1)) if self.cycle_key().decision(tx).await? == (value == 1) => {
                Ok(Some(value == 1))
            }
            _ => Err(DbError::InvalidConfig(
                "invalid resolver retry decision".into(),
            )),
        }
    }

    async fn pending(&self, connection: &mut sqlx::AnyConnection) -> Result<bool, DbError> {
        let next = self
            .revision
            .checked_add(1)
            .ok_or_else(|| DbError::InvalidConfig("failure revision exhausted".into()))?;
        let next_request = self
            .request_revision
            .checked_add(1)
            .ok_or_else(|| DbError::InvalidConfig("request revision exhausted".into()))?;
        Ok(sqlx::query(
            "SELECT 1 FROM tasks t JOIN queues q ON t.queue_id=q.id WHERE t.id=$1
            AND t.run_nonce=$2 AND t.worker_nonce='' AND t.status=0 AND t.result_revision=$3 AND t.error_message=''
            AND t.resolver_plugin_id='' AND t.resolver_choice_pending=0 AND t.resolver_item=''
            AND t.queue_id=$4 AND q.control_revision=$5 AND q.is_running=1 AND q.control_pending=''
            AND t.url=$6 AND t.created_at=$7 AND t.request_method=$8 AND t.downloaded_bytes=0
            AND t.request_revision=$9 AND t.probe_restricted=$10 AND t.range_verified=$11
            AND t.initial_http_hint=$12 AND t.rss_source_id=$13
            AND EXISTS (SELECT 1 FROM task_retry_cycles c WHERE c.task_id=t.id
                AND c.cycle=$2 AND c.revision=$14 AND c.blocked=0)",
        )
        .bind(&self.task.task_id)
        .bind(&self.operation)
        .bind(next)
        .bind(&self.task.queue_id)
        .bind(self.queue_revision)
        .bind(&self.task.url)
        .bind(&self.task.created_at)
        .bind(&self.task.request_method)
        .bind(next_request)
        .bind(i32::from(self.probe_restricted))
        .bind(i32::from(self.range_verified && !self.probe_restricted))
        .bind(self.initial_http_hint)
        .bind(&self.task.rss_source_id)
        .bind(self.budget.revision.checked_add(1).ok_or_else(|| {
            DbError::InvalidConfig("retry revision exhausted".into())
        })?)
        .fetch_optional(connection)
        .await?
        .is_some())
    }

    async fn apply(&self, db: &Db, tx: &mut Transaction<'_, Any>) -> Result<Decision, DbError> {
        if !self.reserve(tx, true).await? {
            return Ok(match self.decision(tx).await {
                Ok(Some(admitted)) => Decision::Recorded(admitted),
                Ok(None) => Decision::Rejected,
                Err(error) => Decision::Unknown(error),
            });
        }
        if db.backend == Backend::Postgres {
            sqlx::query("SELECT 1 FROM queues WHERE id=$1 FOR UPDATE")
                .bind(&self.task.queue_id)
                .fetch_one(&mut **tx)
                .await?;
        }
        if !db
            .retry_matches(tx, &self.task.task_id, &self.budget)
            .await?
        {
            return Ok(Decision::Rejected);
        }
        // A restricted original must start with the normal unverified plain
        // request, not a speculative Range probe of the resolver's old target.
        let sql = format!("UPDATE tasks SET status=0, error_message='', completed_at='', file_hash='',
            offline_failure_audio=0, resolver_plugin_id='', resolver_choice_pending=0, run_nonce=$1,
            range_verified=CASE WHEN probe_restricted=1 THEN 0 ELSE range_verified END
            WHERE id=$2 AND result_revision=$3 AND run_nonce=$4 AND resolver_plugin_id=$5
            AND resolver_choice_pending=$6 AND queue_id=$7 AND url=$8 AND created_at=$9 AND {DIRECT}
            AND EXISTS (SELECT 1 FROM queues WHERE id=$7 AND is_running=1 AND control_revision=$10 AND control_pending='')
            AND NOT EXISTS (SELECT 1 FROM config WHERE key IN ($11,$12))
            AND request_revision=$13 AND request_method=$14 AND probe_restricted=$15
            AND range_verified=$16 AND initial_http_hint=$17 AND rss_source_id=$18
            AND hls_hint=$19 AND total_bytes=$20 AND resp_name=$21 AND resp_mime=$22
            AND ignore_tls_errors=$23 RETURNING id");
        let updated = sqlx::query(AssertSqlSafe(sql))
            .bind(&self.operation)
            .bind(&self.task.task_id)
            .bind(self.revision)
            .bind(&self.previous_run)
            .bind(&self.resolver)
            .bind(self.choice)
            .bind(&self.task.queue_id)
            .bind(&self.task.url)
            .bind(&self.task.created_at)
            .bind(self.queue_revision)
            .bind(crate::task_edit::storage::MovePlan::journal_key(
                &self.task.task_id,
            ))
            .bind(format!(
                "{}{}",
                super::BT_MOVE_JOURNAL_PREFIX,
                self.task.task_id
            ))
            .bind(self.request_revision)
            .bind(&self.task.request_method)
            .bind(i32::from(self.probe_restricted))
            .bind(i32::from(self.range_verified))
            .bind(self.initial_http_hint)
            .bind(&self.task.rss_source_id)
            .bind(i32::from(self.task.hls_hint))
            .bind(self.task.total_bytes)
            .bind(&self.response_name)
            .bind(&self.response_mime)
            .bind(i32::from(self.task.ignore_tls_errors))
            .fetch_optional(&mut **tx)
            .await?;
        if updated.is_none() {
            return Ok(Decision::Rejected);
        }
        self.cycle_key().transfer(tx).await?;
        if self.decision(tx).await? != Some(true) || !self.pending(tx).await? {
            return Ok(Decision::Rejected);
        }
        Ok(Decision::Admitted)
    }

    async fn reconcile(&self, db: &Db) -> Result<bool, DbError> {
        let mut write = db.durable_storage_write().await?;
        let mut tx = write.begin().await?;
        if db.backend == Backend::Postgres {
            sqlx::query("LOCK TABLE resolver_retry_decisions IN SHARE ROW EXCLUSIVE MODE")
                .execute(&mut *tx)
                .await?;
        }
        let admitted = match self.decision(&mut tx).await? {
            Some(admitted) => admitted,
            None => {
                let sealed = self.reserve(&mut tx, false).await?;
                let admitted = self
                    .decision(&mut tx)
                    .await?
                    .ok_or(sqlx::Error::RowNotFound)?;
                if sealed && admitted {
                    return Err(DbError::InvalidConfig(
                        "resolver retry rejection changed".into(),
                    ));
                }
                admitted
            }
        };
        if !admitted
            && sqlx::query("SELECT 1 FROM tasks WHERE id=$1 AND run_nonce=$2")
                .bind(&self.task.task_id)
                .bind(&self.operation)
                .fetch_optional(&mut *tx)
                .await?
                .is_some()
        {
            return Err(DbError::InvalidConfig(
                "resolver retry decision conflicts with task".into(),
            ));
        }
        let committed = tx.commit().await;
        write.finish(committed).await?;
        Ok(admitted)
    }
}

#[cfg(test)]
mod tests {
    use super::{Candidate, Db, DbError, Decision};
    use crate::db::retry_cycle::Charge;
    use crate::model::MAIN_QUEUE_ID;
    const TASK: &str = "retry-source";
    const PLUGIN: &str = "bound@site";

    async fn candidate(db: &Db) -> Result<Candidate, DbError> {
        db.resolver_retry_candidate(TASK)
            .await?
            .ok_or_else(|| sqlx::Error::RowNotFound.into())
    }

    async fn exercise(db: &Db, pg: bool) -> Result<Candidate, DbError> {
        db.seed_builtin_queues().await?;
        db.insert_task(
            TASK,
            "https://example.org/download",
            "file",
            "/tmp",
            1,
            0,
            "",
            MAIN_QUEUE_ID,
            "",
            4,
        )
        .await?;
        db.set_task_resolver(TASK, PLUGIN).await?;
        let failed = db.claim_run(TASK, 5).await?;
        assert!(db.resolver_retry_candidate(TASK).await?.is_none());
        failed.release_run().await?;
        let old = candidate(db).await?;
        assert!(matches!(
            failed.admit_resolver_retry(&old).await?,
            Decision::Rejected
        ));
        assert!(failed.resolve_resolver_retry(&old).await.is_err());
        db.set_task_resolver(TASK, "other").await?;
        db.set_task_resolver(TASK, PLUGIN).await?;
        assert!(matches!(
            db.admit_resolver_retry(&old).await?,
            Decision::Rejected
        ));
        let old = candidate(db).await?;
        db.update_task_status(TASK, 1, "").await?;
        db.update_task_status(TASK, 4, "").await?;
        assert!(matches!(
            db.admit_resolver_retry(&old).await?,
            Decision::Rejected
        ));
        let before_charge = candidate(db).await?;
        let spent = db
            .charge_retry(TASK, &before_charge.budget, Charge::Auto)
            .await?;
        assert!(matches!(
            db.admit_resolver_retry(&before_charge).await?,
            Decision::Rejected
        ));
        assert!(!db.resolver_retry_current(&before_charge, false).await?);
        assert_eq!(db.get_task_resolver(TASK).await?, PLUGIN);
        let mut injector = db.pool().acquire().await?;
        let install = if pg {
            "CREATE FUNCTION refuse_retry() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$;
             CREATE TRIGGER refuse_retry BEFORE INSERT ON resolver_retry_decisions FOR EACH ROW EXECUTE FUNCTION refuse_retry()"
        } else {
            "CREATE TRIGGER refuse_retry BEFORE INSERT ON resolver_retry_decisions BEGIN SELECT RAISE(IGNORE); END"
        };
        sqlx::raw_sql(install).execute(&mut *injector).await?;
        let refused = candidate(db).await?;
        assert!(matches!(
            db.admit_resolver_retry(&refused).await?,
            Decision::Rejected
        ));
        assert!(refused.reconcile(db).await.is_err());
        sqlx::query(if pg {
            "DROP TRIGGER refuse_retry ON resolver_retry_decisions"
        } else {
            "DROP TRIGGER refuse_retry"
        })
        .execute(&mut *injector)
        .await?;
        drop(injector);
        let rolled_back = candidate(db).await?;
        let mut tx = db.begin_write().await?;
        assert!(matches!(
            rolled_back.apply(db, &mut tx).await?,
            Decision::Admitted
        ));
        tx.rollback().await?;
        assert!(!db.resolve_resolver_retry(&rolled_back).await?);
        assert!(!db.resolve_resolver_retry(&rolled_back).await?);
        assert_eq!(db.retry_budget(TASK).await?, spent);
        assert!(matches!(
            db.admit_resolver_retry(&rolled_back).await?,
            Decision::Recorded(false)
        ));
        assert_eq!(db.get_task_resolver(TASK).await?, PLUGIN);
        assert_eq!(db.load_task_by_id(TASK).await?.unwrap().status, 4);
        let mut mismatched = candidate(db).await?;
        mismatched.operation.clone_from(&rolled_back.operation);
        mismatched.queue_revision += 1;
        assert!(db.resolve_resolver_retry(&mismatched).await.is_err());
        assert!(matches!(
            db.admit_resolver_retry(&mismatched).await?,
            Decision::Unknown(_)
        ));
        assert!(!db.resolve_resolver_retry(&rolled_back).await?);
        let admitted = candidate(db).await?;
        let mut tx = db.begin_write().await?;
        assert!(matches!(
            admitted.apply(db, &mut tx).await?,
            Decision::Admitted
        ));
        {
            let decision = db.resolve_resolver_retry(&admitted);
            tokio::pin!(decision);
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(50), &mut decision)
                    .await
                    .is_err()
            );
            assert_eq!(db.get_task_resolver(TASK).await?, PLUGIN);
            tx.commit().await?;
            assert!(decision.await?);
        }
        assert_eq!(db.get_task_resolver(TASK).await?, "");
        assert!(db.set_task_resolver(TASK, PLUGIN).await.is_err());
        assert!(failed.update_task_status(TASK, 4, "late").await.is_err());
        assert_eq!(db.load_task_by_id(TASK).await?.unwrap().status, 0);
        let fresh = db.retry_budget(TASK).await?;
        assert_eq!(fresh.cycle, admitted.operation);
        assert_eq!(fresh.auto, 0);
        assert_ne!(fresh.cycle, spent.cycle);
        Ok(admitted)
    }

    async fn replay(db: &Db, admitted: &Candidate) -> Result<(), DbError> {
        assert!(db.resolve_resolver_retry(admitted).await?);
        assert!(db.resolver_retry_current(admitted, true).await?);
        assert_eq!(db.retry_budget(TASK).await?.cycle, admitted.operation);
        assert!(matches!(
            db.admit_resolver_retry(admitted).await?,
            Decision::Recorded(true)
        ));
        assert_eq!(db.reset_incomplete_tasks_to_paused().await?, [TASK]);
        assert!(db.reset_incomplete_tasks_to_paused().await?.is_empty());
        assert!(db.resolve_resolver_retry(admitted).await?);
        assert!(!db.resolver_retry_current(admitted, true).await?);
        assert_eq!(db.load_task_by_id(TASK).await?.unwrap().status, 2);
        assert_eq!(db.get_task_resolver(TASK).await?, "");
        Ok(())
    }

    #[tokio::test]
    async fn resolver_retry_rechecks_request_and_subscription_at_commit() -> Result<(), DbError> {
        let db = Db::connect("sqlite::memory:").await?;
        db.seed_builtin_queues().await?;
        db.insert_task(
            TASK,
            "https://example.org/download",
            "file",
            "/tmp",
            1,
            0,
            "",
            MAIN_QUEUE_ID,
            "",
            4,
        )
        .await?;
        db.set_task_resolver(TASK, PLUGIN).await?;
        for change in [
            "UPDATE tasks SET proxy_url='direct://'; UPDATE tasks SET proxy_url=''",
            "UPDATE tasks SET probe_restricted=1",
            "UPDATE tasks SET range_verified=0",
            "UPDATE tasks SET initial_http_hint=-1",
            "INSERT INTO rss_sources(id,url) VALUES('feed','https://example.org/feed');
             UPDATE tasks SET rss_source_id='feed';
             INSERT INTO rss_items(source_id,guid,enclosure_url,task_id)
             SELECT 'feed','item',url,id FROM tasks",
            "UPDATE rss_items SET resolver_item='second-stage'",
        ] {
            let old = candidate(&db).await?;
            sqlx::raw_sql(change).execute(db.pool()).await?;
            assert!(matches!(
                db.admit_resolver_retry(&old).await?,
                Decision::Rejected
            ));
            assert_eq!(db.get_task_resolver(TASK).await?, PLUGIN);
        }
        assert!(db.resolver_retry_candidate(TASK).await?.is_none());
        sqlx::query("UPDATE rss_items SET resolver_item='', link=enclosure_url, enclosure_url=''")
            .execute(db.pool())
            .await?;
        assert!(db.resolver_retry_candidate(TASK).await?.is_none());
        assert_eq!(db.load_task_by_id(TASK).await?.unwrap().status, 4);
        db.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn resolver_retry_sqlite() -> Result<(), DbError> {
        let temp = tempfile::tempdir()?;
        let admitted = {
            let (db, _guard) = Db::open_exclusive(temp.path()).await?;
            let admitted = exercise(&db, false).await?;
            db.close().await;
            admitted
        };
        {
            let (db, _guard) = Db::open_exclusive(temp.path()).await?;
            replay(&db, &admitted).await?;
            db.close().await;
        }
        let (db, _guard) = Db::open_exclusive(temp.path()).await?;
        assert!(db.reset_incomplete_tasks_to_paused().await?.is_empty());
        assert_eq!(db.get_task_resolver(TASK).await?, "");
        assert!(db.resolve_resolver_retry(&admitted).await?);
        assert!(!db.resolver_retry_current(&admitted, true).await?);
        db.close().await;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires isolated empty PG_TEST_URL"]
    async fn resolver_retry_postgres() -> Result<(), DbError> {
        let url = std::env::var("PG_TEST_URL").unwrap();
        let db = Db::postgres_fixture(&url).await?;
        let admitted = exercise(&db, true).await?;
        db.close().await;
        let db = Db::postgres_fixture(&url).await?;
        replay(&db, &admitted).await?;
        db.close().await;
        Ok(())
    }
}
