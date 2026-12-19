//! The actor claims a run before dispatch. Worker clones carry that claim through
//! progress, final status and panic recovery. Retirement revokes all clones even
//! if there is never a successor. `run_nonce` retains the last handoff identity;
//! only `worker_nonce` grants write access.
use super::{Backend, Db, DbError, EngineWriteGuard, TASK_COLUMNS, TaskInfo, task_from_row};
use std::sync::Arc;

#[derive(Clone, Copy)]
pub(crate) enum RunExit {
    Shutdown,
    Park,
    Decide(crate::file_exists::ExistsDecision),
}

#[derive(Debug)]
pub(super) struct Claim {
    progress: std::sync::OnceLock<tokio::sync::mpsc::WeakSender<crate::downloader::ProgressUpdate>>,
    received: std::sync::OnceLock<crate::download_manager::Received>,
    task: String,
    nonce: String,
    pub(super) requests: tokio::sync::Mutex<super::request_adaptation::Cursor>,
    // Shared only with this run's worker and retained through an uncertain retirement.
    overwrite: std::sync::OnceLock<String>,
    automatic: i32,
}

impl Db {
    pub(crate) async fn claim_run(&self, task: &str, generation: u64) -> Result<Self, DbError> {
        self.claim_scoped_run(task, generation, None).await
    }

    pub(crate) async fn claim_scoped_run(
        &self,
        task: &str,
        generation: u64,
        installation: Option<(&str, &crate::intercept::drive::LocalHooks)>,
    ) -> Result<Self, DbError> {
        if self.run.is_some() {
            return Err(sqlx::Error::RowNotFound.into());
        }
        let epoch = i64::try_from(generation)
            .map_err(|_| DbError::InvalidConfig("run generation exhausted".into()))?;
        let (previous, result, revision): (String, i64, i64) = sqlx::query_as(
            "SELECT run_nonce, result_revision, request_revision FROM tasks
             WHERE id=$1 AND worker_nonce=''",
        )
        .bind(task)
        .fetch_one(&self.pool)
        .await?;
        let nonce = format!("{generation}:{}", uuid::Uuid::new_v4());
        let (prior, rebound) = match installation {
            None => ("", String::new()),
            Some((raw, hooks)) => (
                raw,
                self.rebind_installation(task, raw, &nonce, hooks).await?,
            ),
        };
        let mut write = self.durable_storage_write().await?;
        let mut tx = write.begin().await?;
        let updated = sqlx::query(
            "UPDATE tasks SET run_nonce=$1, worker_nonce=$1, segments_epoch=$2, download_upload_mark=0, source_mark_receipt='',finalize_receipt=$8
             WHERE id=$3 AND worker_nonce='' AND run_nonce=$4 AND result_revision=$5 AND request_revision=$6
             AND finalize_receipt=$7 AND NOT EXISTS (SELECT 1 FROM output_publications WHERE task_id=$3)",
        )
        .bind(&nonce)
        .bind(epoch)
        .bind(task)
        .bind(previous)
        .bind(result)
        .bind(revision)
        .bind(prior)
        .bind(&rebound)
        .execute(&mut *tx)
        .await;
        let verified = match updated {
            Ok(row) if row.rows_affected() == 1 => {
                sqlx::query_scalar::<_,i32>(
                    "SELECT request_automatic FROM tasks WHERE id=$1 AND run_nonce=$2 AND worker_nonce=$2
                     AND segments_epoch=$3 AND request_revision=$4 AND download_upload_mark=0 AND finalize_receipt=$5",
                )
                .bind(task).bind(&nonce).bind(epoch).bind(revision).bind(&rebound)
                .fetch_one(&mut *tx).await
            }
            Ok(_) => Err(sqlx::Error::RowNotFound),
            Err(error) => Err(error),
        };
        let automatic = match verified {
            Ok(value) => value,
            Err(error) => {
                let rollback = tx.rollback().await;
                write.finish(rollback).await?;
                return Err(error.into());
            }
        };
        let commit = tx.commit().await;
        if let Err(error) = write.finish(commit).await {
            self.confirm_handoff(task, &nonce, &nonce, error).await?;
        }
        let mut scoped = self.clone();
        scoped.run = Some(Arc::new(Claim {
            progress: std::sync::OnceLock::new(),
            received: std::sync::OnceLock::new(),
            task: task.to_owned(),
            nonce,
            requests: tokio::sync::Mutex::new(super::request_adaptation::Cursor::new(revision)),
            overwrite: std::sync::OnceLock::new(),
            automatic,
        }));
        Ok(scoped)
    }

    pub(crate) fn stage_overwrite(
        &self,
        task: &str,
        target: &crate::file_exists::OverwriteTarget,
    ) -> Result<(), DbError> {
        let claim = self
            .run
            .as_ref()
            .filter(|claim| claim.task == task)
            .ok_or(sqlx::Error::RowNotFound)?;
        claim
            .overwrite
            .set(target.encode()?)
            .map_err(|_| DbError::InvalidConfig("duplicate overwrite question".into()))
    }

    pub(crate) fn bind_run_progress(
        &self,
        tx: tokio::sync::mpsc::WeakSender<crate::downloader::ProgressUpdate>,
    ) -> Result<(), DbError> {
        let claim = self.run.as_ref().ok_or(sqlx::Error::RowNotFound)?;
        claim
            .progress
            .set(tx)
            .map_err(|_| DbError::InvalidConfig("duplicate run progress binding".into()))
    }

    pub(crate) fn received_meter(&self) -> Option<&crate::download_manager::Received> {
        let claim = self.run.as_ref()?;
        let tx = claim.progress.get()?;
        Some(
            claim
                .received
                .get_or_init(|| crate::download_manager::Received::new(&claim.task, tx.clone())),
        )
    }

    pub(crate) async fn drain_received(&self) -> Result<(), DbError> {
        if let Some(received) = self.run.as_ref().and_then(|claim| claim.received.get()) {
            received.drain().await?;
        }
        Ok(())
    }

    pub(crate) async fn release_run(&self) -> Result<(), DbError> {
        self.retire_run(RunExit::Shutdown).await.map(|_| ())
    }

    // Freeze the terminal fact before allowing a successor to change the row.
    // An exited transfer without a terminal commit is resumable, not completed.
    // A decision handoff is different: the actor still owns the pending choice.
    pub(crate) async fn retire_run(&self, exit: RunExit) -> Result<TaskInfo, DbError> {
        let claim = self.run.as_ref().ok_or(sqlx::Error::RowNotFound)?;
        // Also covers a panic before the transport's normal final sample.
        self.drain_received().await?;
        let mut write = self.durable_storage_write().await?;
        let mut tx = write.begin().await?;
        let verified = async {
            if !matches!(exit, RunExit::Shutdown) {
                self.lock_publication_task(&mut tx, &claim.task).await?;
                sqlx::query(
                    "SELECT id FROM tasks WHERE id=$1 AND worker_nonce=$2
                     AND NOT EXISTS (SELECT 1 FROM output_publications WHERE task_id=$1)",
                )
                .bind(&claim.task)
                .bind(&claim.nonce)
                .fetch_one(&mut *tx)
                .await?;
            }
            if let RunExit::Decide(decision) = exit {
                let record = if decision == crate::file_exists::ExistsDecision::Overwrite {
                    claim.overwrite.get().map_or(crate::file_exists::ExistsDecision::Rename.as_db(), String::as_str)
                } else {
                    decision.as_db()
                };
                let result = sqlx::query(
                    "UPDATE tasks SET exists_decision=$1 WHERE id=$2 AND worker_nonce=$3 AND status IN (0,1,5)",
                )
                .bind(record)
                .bind(&claim.task)
                .bind(&claim.nonce)
                .execute(&mut *tx)
                .await?;
                if result.rows_affected() != 1 {
                    return Err(sqlx::Error::RowNotFound);
                }
            } else if matches!(exit, RunExit::Park) {
                sqlx::query(
                    "UPDATE tasks SET status=2, error_message='', offline_failure_audio=0
                     WHERE id=$1 AND worker_nonce=$2 AND status IN (0,1,5)",
                )
                .bind(&claim.task)
                .bind(&claim.nonce)
                .execute(&mut *tx)
                .await?;
            }
            let released = sqlx::query(
                "UPDATE tasks SET worker_nonce='' WHERE id=$1 AND run_nonce=$2 AND worker_nonce=$2",
            )
            .bind(&claim.task)
            .bind(&claim.nonce)
            .execute(&mut *tx)
            .await?;
            if released.rows_affected() != 1 {
                return Err(sqlx::Error::RowNotFound);
            }
            let sql = format!(
                "SELECT {TASK_COLUMNS} FROM tasks WHERE id=$1 AND run_nonce=$2 AND worker_nonce=''"
            );
            let row = sqlx::query(sqlx::AssertSqlSafe(sql))
                .bind(&claim.task)
                .bind(&claim.nonce)
                .fetch_one(&mut *tx)
                .await?;
            let task = task_from_row(&row)?;
            if matches!(exit, RunExit::Park) && !matches!(task.status, 2..=4) {
                return Err(sqlx::Error::RowNotFound);
            }
            Ok(task)
        }
        .await;
        let task = match verified {
            Ok(task) => task,
            Err(error) => {
                let rollback = tx.rollback().await;
                write.finish(rollback).await?;
                return Err(error.into());
            }
        };
        let commit = tx.commit().await;
        if let Err(error) = write.finish(commit).await {
            self.confirm_handoff(&claim.task, &claim.nonce, "", error)
                .await?;
        }
        Ok(task)
    }

    // Called only by the registry while it still owns an unconfirmed receipt.
    // A normal duplicate release must fail, even if no successor has started.
    pub(crate) async fn confirmed_retirement(&self) -> Result<Option<TaskInfo>, DbError> {
        let claim = self.run.as_ref().ok_or(sqlx::Error::RowNotFound)?;
        let mut write = self.durable_storage_write().await?;
        let mut tx = write.begin().await?;
        let lock = match self.backend {
            Backend::Postgres => " FOR UPDATE",
            Backend::Sqlite => "",
        };
        let sql = format!(
            "SELECT {TASK_COLUMNS} FROM tasks WHERE id=$1 AND run_nonce=$2 AND worker_nonce=''{lock}"
        );
        let row = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(&claim.task)
            .bind(&claim.nonce)
            .fetch_optional(&mut *tx)
            .await?;
        let commit = tx.commit().await;
        write.finish(commit).await?;
        Ok(row.as_ref().map(task_from_row).transpose()?)
    }

    pub(super) fn media_task(key: &str) -> Option<&str> {
        [
            "hls_resume_",
            "hls_audio_resume_",
            "hls_filter_",
            "hls_audio_filter_",
        ]
        .into_iter()
        .find_map(|prefix| key.strip_prefix(prefix))
    }

    // Config rows have no FK to tasks. Serialize a delegated journal mutation
    // with retirement, including on PostgreSQL where a snapshot is not a lock.
    pub(super) async fn lock_run_config(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Any>,
        key: &str,
    ) -> Result<(), sqlx::Error> {
        let media = Self::media_task(key);
        let Some(claim) = self.run.as_ref() else {
            if let Some(id) = media {
                let sql = match self.backend {
                    Backend::Sqlite => "SELECT worker_nonce FROM tasks WHERE id=$1",
                    Backend::Postgres => "SELECT worker_nonce FROM tasks WHERE id=$1 FOR SHARE",
                };
                let current: Option<String> = sqlx::query_scalar(sql)
                    .bind(id)
                    .fetch_optional(&mut **tx)
                    .await?;
                if current.is_some_and(|nonce| !nonce.is_empty()) {
                    return Err(sqlx::Error::RowNotFound);
                }
            }
            return Ok(());
        };
        if media.is_some_and(|id| id != claim.task) {
            return Err(sqlx::Error::RowNotFound);
        }
        let sql = match self.backend {
            Backend::Sqlite => "SELECT 1 FROM tasks WHERE id=$1 AND worker_nonce=$2",
            Backend::Postgres => "SELECT 1 FROM tasks WHERE id=$1 AND worker_nonce=$2 FOR SHARE",
        };
        sqlx::query(sql)
            .bind(&claim.task)
            .bind(&claim.nonce)
            .fetch_one(&mut **tx)
            .await?;
        Ok(())
    }

    // Serialize behind the uncertain write. An idle row alone does not prove
    // that this run retired; the row must still carry the same handoff ID.
    async fn confirm_handoff(
        &self,
        task: &str,
        nonce: &str,
        worker: &str,
        error: DbError,
    ) -> Result<(), DbError> {
        let Some(lease) = &self.writer else {
            return Err(error);
        };
        let guard = EngineWriteGuard {
            lease: lease.clone(),
        };
        guard.verify_lease().await?;
        let mut tx = self.begin_write().await?;
        let sql = match self.backend {
            Backend::Sqlite => "SELECT run_nonce, worker_nonce FROM tasks WHERE id=$1",
            Backend::Postgres => "SELECT run_nonce, worker_nonce FROM tasks WHERE id=$1 FOR UPDATE",
        };
        let (last, active): (String, String) =
            sqlx::query_as(sql).bind(task).fetch_one(&mut *tx).await?;
        tx.commit().await?;
        guard.verify_lease().await?;
        if last != nonce || active != worker {
            return Err(error);
        }
        Ok(())
    }

    pub(crate) fn automatic_request_fields(&self) -> (bool, bool) {
        let bits = self.run.as_ref().map_or(0, |claim| claim.automatic);
        (bits & 1 != 0, bits & 2 != 0)
    }

    #[cfg(feature = "bt")]
    pub(crate) async fn checkpoint_download_upload(
        &self,
        id: &str,
        mark: i64,
    ) -> Result<i64, DbError> {
        let total = sqlx::query_scalar("UPDATE tasks SET uploaded_bytes = uploaded_bytes + ($1 - download_upload_mark), download_upload_mark = $1
            WHERE id = $2 AND worker_nonce = $3 AND download_upload_mark <= $1 RETURNING uploaded_bytes")
            .bind(mark).bind(id).bind(self.run_nonce(id)?).fetch_one(&self.pool).await?;
        Ok(total)
    }

    pub(super) fn run_nonce(&self, id: &str) -> Result<&str, DbError> {
        match self.run.as_deref() {
            None => Ok(""),
            Some(claim) if claim.task == id => Ok(&claim.nonce),
            Some(_) => Err(sqlx::Error::RowNotFound.into()),
        }
    }

    pub(super) fn require_run_write(&self, rows: u64) -> Result<(), DbError> {
        if rows != 1 {
            return Err(sqlx::Error::RowNotFound.into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{Db, DbError, RunExit};

    const ID: &str = "writer-handoff";

    async fn exercise_handoff(db: &Db) -> Result<(), DbError> {
        db.insert_task(ID, "https://example.org", "a", "", 1, 100, "", "", "", 1)
            .await?;
        let (left, right) = tokio::join!(db.claim_run(ID, 8), db.claim_run(ID, 9));
        let writer = match (left, right) {
            (Ok(writer), Err(DbError::Sqlx(sqlx::Error::RowNotFound))) => (writer, 8),
            (Err(DbError::Sqlx(sqlx::Error::RowNotFound)), Ok(writer)) => (writer, 9),
            _ => {
                return Err(DbError::InvalidConfig(
                    "expected one successful claim".into(),
                ));
            }
        };
        let (old, epoch) = writer;
        let layout = old.segment_writer(ID, epoch);
        layout.initialize(&[(0, 0, 99)]).await?;
        layout.checkpoint(0, 17, 0, 99).await?;
        old.update_task_progress(ID, 17).await?;
        assert!(db.update_task_progress(ID, 61).await.is_err());
        assert!(db.complete_transfer(ID, 61).await.is_err());
        assert!(db.update_segment_progress(ID, 0, 61).await.is_err());
        assert!(db.delete_segments(ID).await.is_err());
        assert!(db.release_run().await.is_err());
        assert!(db.claim_run(ID, 10).await.is_err());
        assert!(db.reset_incomplete_tasks_to_paused().await?.is_empty());
        let key = format!("hls_resume_{ID}");
        old.set_config(&key, "1:17:1").await?;
        assert!(db.set_config(&key, "foreign").await.is_err());
        assert!(db.delete_config(&key).await.is_err());
        assert!(old.set_config("hls_resume_other", "wrong").await.is_err());
        layout.checkpoint_batch(&[(0, 23, 0, 99)]).await?;
        assert!(layout.checkpoint(0, 24, 0, 98).await.is_err());
        assert!(
            layout
                .checkpoint_batch(&[(0, 30, 0, 99), (1, 1, 100, 110)])
                .await
                .is_err()
        );
        assert_eq!(db.load_segments(ID).await?[0].downloaded_bytes, 23);
        old.update_task_progress(ID, 23).await?;
        old.set_exists_decision(ID, "rename").await?;
        old.save_audio_url(ID, "audio").await?;
        old.save_bt_selected_files(ID, &[1], false).await?;
        old.save_bt_custom_name(ID, "custom").await?;
        old.add_task_artifact(ID, "image").await?;
        old.update_task_uploaded_at_completion(ID, 3).await?;
        old.update_task_directory(ID, true).await?;
        old.record_task_response_naming(ID, "test", "video/mp4")
            .await?;
        old.set_task_seeding_queued(ID).await?;
        old.set_task_seed_limits_exempt(ID, false).await?;
        old.set_task_seeding_active(ID, 8).await?;
        old.update_task_seeding_status(ID, 0, "").await?;
        assert!(db.set_exists_decision(ID, "overwrite").await.is_err());
        let retired = old.retire_run(RunExit::Park).await?;
        assert_eq!(old.confirmed_retirement().await?.unwrap().status, 2);
        assert_eq!((retired.status, retired.downloaded_bytes), (2, 23));
        assert!(old.delete_config(&key).await.is_err());
        assert!(old.release_run().await.is_err());
        assert!(old.update_task_progress(ID, 77).await.is_err());
        assert!(old.update_task_status(ID, 4, "late").await.is_err());
        assert!(old.delete_segments(ID).await.is_err());
        assert!(layout.reset_progress().await.is_err());
        assert!(layout.checkpoint(0, 77, 0, 99).await.is_err());
        let row = db
            .load_task_by_id(ID)
            .await?
            .ok_or(sqlx::Error::RowNotFound)?;
        assert_eq!((row.downloaded_bytes, row.status), (23, 2));
        assert_eq!(db.load_segments(ID).await?[0].downloaded_bytes, 23);

        let next = db.claim_run(ID, epoch as u64).await?;
        assert!(old.confirmed_retirement().await?.is_none());
        assert!(old.save_bt_selected_files(ID, &[], true).await.is_err());
        assert!(old.save_bt_custom_name(ID, "late").await.is_err());
        assert!(old.save_audio_url(ID, "late").await.is_err());
        assert!(old.update_task_directory(ID, false).await.is_err());
        assert!(old.update_task_uploaded_at_completion(ID, 5).await.is_err());
        assert!(
            old.record_task_response_naming(ID, "late", "")
                .await
                .is_err()
        );
        assert!(old.set_task_seeding_queued(ID).await.is_err());
        assert!(old.set_task_seed_limits_exempt(ID, true).await.is_err());
        assert!(old.update_task_seeding_status(ID, 2, "").await.is_err());
        assert!(old.set_task_seeding_active(ID, 12).await.is_err());
        assert!(old.set_exists_decision(ID, "overwrite").await.is_err());
        assert!(old.add_task_artifact(ID, "foreign").await.is_err());
        assert_eq!(db.load_task_artifacts(ID).await?, ["image"]);
        assert_eq!(db.get_exists_decision(ID).await?, "rename");
        assert!(old.release_run().await.is_err());
        // A stale writer cannot attach its observed target to a successor's answer.
        let dir = std::env::temp_dir().join(format!("overwrite-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir)?;
        let path = dir.join("victim");
        std::fs::write(&path, b"old")?;
        let (target, _) = crate::file_exists::OverwriteTarget::capture(&path).await?;
        old.stage_overwrite(ID, &target)?;
        assert!(
            old.retire_run(RunExit::Decide(
                crate::file_exists::ExistsDecision::Overwrite
            ))
            .await
            .is_err()
        );
        assert_eq!(db.get_exists_decision(ID).await?, "rename");
        next.update_task_status(ID, 1, "").await?;
        next.stage_overwrite(ID, &target)?;
        next.retire_run(RunExit::Decide(
            crate::file_exists::ExistsDecision::Overwrite,
        ))
        .await?;
        let record = db.exists_record(ID).await?;
        assert_eq!(db.get_exists_decision(ID).await?, "overwrite");
        let bound = crate::file_exists::OverwritePolicy::from_record(&record)
            .bind(&path)
            .await?;
        bound.recheck(&path)?;
        std::fs::rename(&path, dir.join("old"))?;
        std::fs::write(&path, b"new")?;
        assert!(bound.recheck(&path).is_err());
        std::fs::remove_dir_all(dir)?;
        let next = db.claim_run(ID, epoch as u64).await?;
        next.set_config(&key, "2:23:2").await?;
        assert!(old.set_config(&key, "1:17:1").await.is_err());
        assert!(
            old.record_dash_video_output(ID, "old", "old")
                .await
                .is_err()
        );
        assert!(old.delete_config(&key).await.is_err());
        assert_eq!(db.get_config(&key).await?.as_deref(), Some("2:23:2"));
        next.delete_config(&key).await?;
        assert!(layout.checkpoint_batch(&[(0, 88, 0, 99)]).await.is_err());
        assert_eq!(db.load_segments(ID).await?[0].downloaded_bytes, 23);
        next.update_task_status(ID, 1, "").await?;
        next.update_task_progress(ID, 45).await?;
        assert_eq!((retired.status, retired.downloaded_bytes), (2, 23));
        // No receipt: simulate abrupt process loss before exclusive reopen.
        Ok(())
    }

    async fn recover(db: &Db) -> Result<(), DbError> {
        assert_eq!(db.reset_incomplete_tasks_to_paused().await?, [ID]);
        let next = db.claim_run(ID, 1).await?;
        let row = db
            .load_task_by_id(ID)
            .await?
            .ok_or(sqlx::Error::RowNotFound)?;
        assert_eq!((row.status, row.downloaded_bytes), (2, 45));
        next.complete_transfer(ID, 100).await?;
        assert!(next.update_task_status(ID, 2, "").await.is_err());
        assert!(next.update_task_status(ID, 4, "cancelled").await.is_err());
        next.release_run().await?;
        assert!(next.update_task_status(ID, 4, "late").await.is_err());
        assert_eq!(db.load_task_by_id(ID).await?.unwrap().status, 3);
        Ok(())
    }

    #[tokio::test]
    async fn writer_handoff_sqlite() -> Result<(), DbError> {
        let temp = tempfile::tempdir()?;
        {
            let db = Db::open(temp.path()).await?;
            exercise_handoff(&db).await?;
            db.close().await;
        }
        let db = Db::open(temp.path()).await?;
        recover(&db).await?;
        db.close().await;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires isolated empty PG_TEST_URL"]
    async fn writer_handoff_postgres() -> Result<(), DbError> {
        let url = std::env::var("PG_TEST_URL").unwrap();
        let db = Db::postgres_fixture(&url).await?;
        exercise_handoff(&db).await?;
        db.close().await;
        let db = Db::postgres_fixture(&url).await?;
        recover(&db).await?;
        db.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn rejected_release_preserves_writer_until_explicit_handoff() -> Result<(), DbError> {
        let db = Db::connect("sqlite::memory:").await?;
        db.insert_task(ID, "https://example.org", "a", "", 1, 100, "", "", "", 1)
            .await?;
        let writer = db.claim_run(ID, 7).await?;
        sqlx::query(
            "CREATE TRIGGER reject_release BEFORE UPDATE OF worker_nonce ON tasks
            WHEN NEW.worker_nonce='' BEGIN SELECT RAISE(IGNORE); END",
        )
        .execute(db.pool())
        .await?;
        assert!(writer.retire_run(RunExit::Park).await.is_err());
        assert_eq!(db.load_task_by_id(ID).await?.unwrap().status, 1);
        assert!(db.claim_run(ID, 8).await.is_err());
        writer.update_task_progress(ID, 33).await?;
        sqlx::query("DROP TRIGGER reject_release")
            .execute(db.pool())
            .await?;
        writer.release_run().await?;
        assert!(writer.update_task_progress(ID, 88).await.is_err());
        let next = db.claim_run(ID, 8).await?;
        assert_eq!(
            next.load_task_by_id(ID).await?.unwrap().downloaded_bytes,
            33
        );
        Ok(())
    }

    #[cfg(feature = "ed2k")]
    #[tokio::test]
    async fn block_receipt_rejects_replaced_object_and_retired_writer() -> Result<(), DbError> {
        let db = Db::connect("sqlite::memory:").await?;
        db.insert_task("a", "ed2k://file", "a", "", 1, 20, "", "", "", 0)
            .await?;
        let first = db.claim_run("a", 1).await?;
        first.init_ed2k_blocks("a", 2).await?;
        first
            .checkpoint_ed2k("a", None, "v1", &[(0, 3, 10, false)], Some(&[1]))
            .await?;
        first.release_run().await?;
        let second = db.claim_run("a", 2).await?;
        for (writer, expected) in [(&first, "v1"), (&second, "wrong")] {
            assert!(
                writer
                    .checkpoint_ed2k("a", Some(expected), "v2", &[(1, 3, 10, false)], Some(&[2]))
                    .await
                    .is_err()
            );
        }
        assert_eq!(second.ed2k_binding("a").await?.as_deref(), Some("v1"));
        assert_eq!(db.load_ed2k_hashset("a").await?, Some(vec![1]));
        assert_eq!(db.load_ed2k_blocks("a").await?[1].1, 0);
        assert_eq!(
            db.load_task_by_id("a")
                .await?
                .ok_or(sqlx::Error::RowNotFound)?
                .downloaded_bytes,
            10
        );
        Ok(())
    }

    #[tokio::test]
    async fn replacement_rejects_previous_checkpoint_and_terminal_even_after_generation_reuse()
    -> Result<(), DbError> {
        let db = Db::connect("sqlite::memory:").await?;
        for id in ["first", "other"] {
            db.insert_task(id, "https://example.org", "a", "", 1, 100, "", "", "", 1)
                .await?;
        }
        let old = db.claim_run("first", 1).await?;
        old.commit_http_single_progress("first", 5).await?;
        #[cfg(feature = "bt")]
        for _ in 0..2 {
            assert_eq!(old.checkpoint_download_upload("first", 7).await?, 7);
        }
        old.release_run().await?;
        let current = db.claim_run("first", 1).await?;
        #[cfg(feature = "bt")]
        {
            assert!(old.checkpoint_download_upload("first", 12).await.is_err());
            assert_eq!(current.checkpoint_download_upload("first", 2).await?, 9);
        }
        current.update_task_progress("first", 10).await?;
        assert!(old.commit_http_single_progress("first", 30).await.is_err());
        assert!(old.update_task_status("first", 4, "late").await.is_err());
        assert!(old.set_segments_epoch("first", 2).await.is_err());
        assert!(
            old.update_task_file_info_resume("first", "stale", 200)
                .await
                .is_err()
        );
        assert!(
            old.decide_plugin_output(&crate::db::PublicationId::new(), "first", "stale", 200)
                .await
                .is_err()
        );
        assert!(old.set_task_file_hash("first", "stale").await.is_err());
        assert!(
            old.set_task_request_context("first", "", "stale", "")
                .await
                .is_err()
        );
        assert!(current.update_task_progress("other", 50).await.is_err());
        let task = db
            .load_task_by_id("first")
            .await?
            .ok_or(sqlx::Error::RowNotFound)?;
        assert_eq!((task.downloaded_bytes, task.status), (10, 1));
        current.complete_transfer("first", 7).await?;
        assert!(old.complete_transfer("first", 30).await.is_err());
        let task = db
            .load_task_by_id("first")
            .await?
            .ok_or(sqlx::Error::RowNotFound)?;
        assert_eq!(
            (task.downloaded_bytes, task.total_bytes, task.status),
            (7, 7, 3)
        );
        Ok(())
    }
}
