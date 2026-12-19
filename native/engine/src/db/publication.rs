use super::{Db, DbError};
use sqlx::{Any, Transaction};

struct FinalCompletion<'a> {
    task: &'a str,
    worker: &'a str,
    run: &'a str,
    directory: &'a str,
    name: &'a str,
    revision: i64,
    total: i64,
    receipt: &'a str,
}

impl FinalCompletion<'_> {
    async fn verify(&self, tx: &mut Transaction<'_, Any>) -> Result<(), sqlx::Error> {
        sqlx::query(
            "SELECT id FROM tasks WHERE id=$1 AND worker_nonce=$2 AND run_nonce=$3
             AND save_dir=$4 AND file_name=$5 AND result_revision=$6 AND status=3
             AND total_bytes=$7 AND downloaded_bytes=$7 AND source_mark_receipt=$8
             AND finalize_receipt='' AND completed_at<>'' AND error_message='' AND offline_failure_audio=0",
        )
        .bind(self.task)
        .bind(self.worker)
        .bind(self.run)
        .bind(self.directory)
        .bind(self.name)
        .bind(self.revision)
        .bind(self.total)
        .bind(self.receipt)
        .fetch_one(&mut **tx)
        .await?;
        Ok(())
    }

    async fn finish(
        &self,
        db: &Db,
        mut write: super::DurableStorageWrite,
        commit: Result<(), sqlx::Error>,
    ) -> Result<(), DbError> {
        let Err(source) = commit else {
            return write.finish(Ok(())).await;
        };
        write.connection.close_on_drop();
        drop(write);
        self.confirm(db, source).await
    }

    async fn confirm(&self, db: &Db, source: sqlx::Error) -> Result<(), DbError> {
        // Only a matching, run-bound receipt proves a positive decision. A
        // missing receipt never authorizes compensation or a second delivery.
        let confirmation = async {
            let lease = db.writer.as_ref().ok_or(sqlx::Error::RowNotFound)?;
            if self.run.is_empty() || self.receipt.is_empty() {
                return Err(sqlx::Error::RowNotFound.into());
            }
            let guard = super::EngineWriteGuard {
                lease: lease.clone(),
            };
            guard.verify_lease().await?;
            let mut tx = db.begin_checkpoint_write(self.task).await?;
            self.verify(&mut tx).await?;
            tx.commit().await?;
            guard.verify_lease().await
        }
        .await;
        if let Err(error) = confirmation {
            tracing::warn!(%error, "could not confirm final delivery");
            return Err(DbError::CompletionUnknown {
                task: self.task.to_owned(),
                source,
            });
        }
        Ok(())
    }
}

#[cfg(feature = "bt")]
#[derive(serde::Serialize, serde::Deserialize)]
struct TorrentDelivery {
    task: String,
    run: String,
    directory: String,
    name: String,
    info_hash: String,
    selection: String,
    revision: i64,
    members: Vec<(
        usize,
        std::path::PathBuf,
        crate::file_hash::PersistentFileVersion,
    )>,
}

#[cfg(feature = "bt")]
impl super::BtMoveFence {
    fn delivery(&self) -> std::io::Result<TorrentDelivery> {
        let raw = self
            .receipt
            .strip_prefix("torrent:")
            .ok_or_else(|| std::io::Error::other("missing torrent delivery proof"))?;
        let delivery: TorrentDelivery = serde_json::from_str(raw)?;
        if delivery.run != self.run
            || self.run.is_empty()
            || delivery.task != self.task
            || delivery.directory != self.directory
            || delivery.name != self.name
            || !self.completed
            || delivery.selection != self.selection
            || delivery.members.is_empty()
            || delivery
                .members
                .windows(2)
                .any(|pair| pair[0].0 >= pair[1].0)
        {
            return Err(std::io::Error::other("stale torrent delivery proof"));
        }
        Ok(delivery)
    }

    pub(crate) fn delivered_files(
        &self,
    ) -> std::io::Result<
        Vec<(
            usize,
            std::path::PathBuf,
            crate::file_hash::PersistentFileVersion,
        )>,
    > {
        Ok(self.delivery()?.members)
    }

    pub(crate) fn relocated(
        &self,
        to: &str,
        objects: Vec<(std::path::PathBuf, crate::file_hash::PersistentFileVersion)>,
    ) -> std::io::Result<Self> {
        let mut next = self.clone();
        next.directory = to.to_owned();
        next.revision = self
            .revision
            .checked_add(1)
            .ok_or_else(|| std::io::Error::other("BT revision exhausted"))?;
        if self.completed {
            let mut proof = self.delivery()?;
            if objects.len() != proof.members.len() {
                return Err(std::io::Error::other("incomplete BT delivery"));
            }
            for ((path, version), (_, expected, previous)) in
                objects.into_iter().zip(&mut proof.members)
            {
                if path != *expected || version.len() != previous.len() {
                    return Err(std::io::Error::other("BT delivery changed"));
                }
                *previous = version;
            }
            proof.directory.clone_from(&next.directory);
            proof.revision = next.revision;
            next.receipt = format!("torrent:{}", serde_json::to_string(&proof)?);
        }
        Ok(next)
    }
}

#[cfg(feature = "bt")]
impl Db {
    pub(crate) async fn record_torrent_mark(
        &self,
        fence: &super::BtMoveFence,
        marked: Vec<(std::path::PathBuf, crate::file_hash::PersistentFileVersion)>,
    ) -> Result<(), DbError> {
        if marked.is_empty() {
            return Ok(());
        }
        let mut delivery = fence.delivery()?;
        if delivery.members.len() != marked.len() || delivery.revision != fence.revision {
            return Err(sqlx::Error::RowNotFound.into());
        }
        for ((path, version), (_, relative, original)) in
            marked.into_iter().zip(&mut delivery.members)
        {
            if path != std::path::Path::new(&fence.directory).join(relative)
                || !original.same_after_rename(&version)
            {
                return Err(sqlx::Error::RowNotFound.into());
            }
            *original = version;
        }
        let receipt = format!(
            "torrent:{}",
            serde_json::to_string(&delivery).map_err(std::io::Error::other)?
        );
        let mut tx = self.begin_checkpoint_write(&fence.task).await?;
        if super::BtMoveFence::locked(&mut tx, &fence.task).await? != *fence {
            return Err(sqlx::Error::RowNotFound.into());
        }
        sqlx::query("UPDATE tasks SET source_mark_receipt=$1 WHERE id=$2")
            .bind(&receipt)
            .bind(&fence.task)
            .execute(&mut *tx)
            .await?;
        if super::BtMoveFence::locked(&mut tx, &fence.task)
            .await?
            .receipt
            != receipt
        {
            return Err(sqlx::Error::RowNotFound.into());
        }
        tx.commit().await?;
        Ok(())
    }

    pub(crate) fn torrent_writer(&self, task: &str) -> Result<String, DbError> {
        Ok(self.run_nonce(task)?.to_owned())
    }

    pub(crate) async fn prepare_torrent_batch(
        &self,
        task: &str,
        directory: &str,
        revision: i64,
        text: &str,
    ) -> Result<(), DbError> {
        let nonce = self.run_nonce(task)?;
        let mut write = self.durable_storage_write().await?;
        let result = async {
            let mut tx = write.begin().await?;
            sqlx::query(
                "UPDATE tasks SET total_bytes=total_bytes WHERE id=$1 AND worker_nonce=$2
                AND save_dir=$3 AND result_revision=$4 AND status<>3 AND bt_selected_files<>''
                AND NOT EXISTS (SELECT 1 FROM output_publications WHERE task_id=$1) RETURNING id",
            )
            .bind(task)
            .bind(nonce)
            .bind(directory)
            .bind(revision)
            .fetch_one(&mut *tx)
            .await?;
            let key = crate::bt_move::journal_key(task);
            sqlx::query("INSERT INTO config(key,value) VALUES ($1,$2)")
                .bind(&key)
                .bind(text)
                .execute(&mut *tx)
                .await?;
            sqlx::query("SELECT key FROM config WHERE key=$1 AND value=$2")
                .bind(key)
                .bind(text)
                .fetch_one(&mut *tx)
                .await?;
            tx.commit().await
        }
        .await;
        write.finish(result).await
    }

    pub(crate) async fn require_torrent_batch(
        &self,
        task: &str,
        directory: &str,
        text: &str,
        committed: bool,
        run: &str,
    ) -> Result<(), DbError> {
        let mut tx = self.begin_checkpoint_write(task).await?;
        sqlx::query(
            "SELECT id FROM tasks WHERE id=$1 AND run_nonce=$2 AND save_dir=$3
            AND (status=3)=$4 AND EXISTS (SELECT 1 FROM config WHERE key=$5 AND value=$6)",
        )
        .bind(task)
        .bind(run)
        .bind(directory)
        .bind(committed)
        .bind(crate::bt_move::journal_key(task))
        .bind(text)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    pub(crate) async fn retire_torrent_batch(
        &self,
        task: &str,
        text: &str,
        committed: bool,
        run: &str,
    ) -> Result<(), DbError> {
        let mut tx = self.begin_checkpoint_write(task).await?;
        sqlx::query(
            "DELETE FROM config WHERE key=$1 AND value=$2 AND EXISTS
            (SELECT 1 FROM tasks WHERE id=$3 AND run_nonce=$4 AND (status=3)=$5) RETURNING key",
        )
        .bind(crate::bt_move::journal_key(task))
        .bind(text)
        .bind(task)
        .bind(run)
        .bind(committed)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    pub(crate) async fn complete_torrent(
        &self,
        task: &str,
        completion: crate::bt_downloader::TorrentCompletion<'_>,
    ) -> Result<Option<String>, DbError> {
        let crate::bt_downloader::TorrentCompletion {
            directory,
            name,
            info_hash,
            total,
            uploaded,
            revision: expected,
            artifacts,
            members,
            batch,
        } = completion;
        let committed = expected.checked_add(1).ok_or(sqlx::Error::RowNotFound)?;
        if total < 0 {
            return Err(DbError::InvalidConfig("negative completed size".into()));
        }
        let kind = tokio::fs::symlink_metadata(std::path::Path::new(directory).join(name)).await?;
        if !kind.is_file() && !kind.is_dir() {
            return Err(std::io::Error::from(std::io::ErrorKind::InvalidData).into());
        }
        let nonce = self.run_nonce(task)?;
        let mut write = self.durable_storage_write().await?;
        let result = async {
            let mut tx = write.begin().await?;
            let key = crate::bt_move::journal_key(task);
            if let Some((before, _)) = &batch {
                sqlx::query("DELETE FROM config WHERE key=$1 AND value=$2 RETURNING key")
                    .bind(&key)
                    .bind(before)
                    .fetch_one(&mut *tx)
                    .await?;
            }
            let selection: String = sqlx::query_scalar(
                "UPDATE tasks SET status=3,error_message='',offline_failure_audio=0,
                 completed_at=CASE WHEN completed_at='' THEN $1 ELSE completed_at END,
                 file_name=$5,total_bytes=$6,downloaded_bytes=$6,is_directory=$7,uploaded_at_completion=$8
                 WHERE id=$2 AND worker_nonce=$3 AND ($3='' OR run_nonce=$3)
                 AND save_dir=$4 AND result_revision=$9
                 AND status<>3 AND file_missing<>3 AND bt_selected_files<>'' AND finalize_receipt=''
                 AND NOT EXISTS (SELECT 1 FROM config WHERE key=$10)
                 AND NOT EXISTS (SELECT 1 FROM output_publications WHERE task_id=$2)
                 RETURNING bt_selected_files",
            )
            .bind(super::chrono_now())
            .bind(task)
            .bind(nonce)
            .bind(directory)
            .bind(name)
            .bind(total)
            .bind(i32::from(kind.is_dir()))
            .bind(uploaded)
            .bind(expected)
            .bind(crate::bt_move::journal_key(task))
            .fetch_one(&mut *tx)
            .await?;
            if let Some((_, Some(decision))) = batch {
                sqlx::query("INSERT INTO config(key,value) VALUES ($1,$2)")
                    .bind(&key)
                    .bind(&decision)
                    .execute(&mut *tx)
                    .await?;
                sqlx::query("SELECT key FROM config WHERE key=$1 AND value=$2")
                    .bind(&key)
                    .bind(decision)
                    .fetch_one(&mut *tx)
                    .await?;
            }
            for artifact in artifacts {
                sqlx::query(
                    "INSERT INTO task_artifacts(task_id,file_name) VALUES ($1,$2)
                    ON CONFLICT (task_id,file_name) DO NOTHING",
                )
                .bind(task)
                .bind(&artifact)
                .execute(&mut *tx)
                .await?;
                sqlx::query("SELECT task_id FROM task_artifacts WHERE task_id=$1 AND file_name=$2")
                    .bind(task)
                    .bind(artifact)
                    .fetch_one(&mut *tx)
                    .await?;
            }
            let mut receipt = String::new();
            if !nonce.is_empty() && !members.is_empty() {
                let delivery = TorrentDelivery {
                    task: task.to_owned(),
                    run: nonce.to_owned(),
                    directory: directory.to_owned(),
                    name: name.to_owned(),
                    info_hash,
                    selection: selection.clone(),
                    revision: committed,
                    members,
                };
                receipt = format!(
                    "torrent:{}",
                    serde_json::to_string(&delivery).map_err(|e| sqlx::Error::Encode(e.into()))?
                );
            }
            sqlx::query("UPDATE tasks SET source_mark_receipt=$1 WHERE id=$2 RETURNING id")
                .bind(&receipt)
                .bind(task)
                .fetch_one(&mut *tx)
                .await?;
            sqlx::query(
                "SELECT id FROM tasks WHERE id=$1 AND status=3 AND worker_nonce=$2
                 AND save_dir=$3 AND file_name=$4 AND result_revision=$5
                 AND bt_selected_files=$6 AND source_mark_receipt=$7 AND total_bytes=$8
                 AND downloaded_bytes=$8 AND is_directory=$9 AND uploaded_at_completion=$10
                 AND ($2='' OR run_nonce=$2) AND finalize_receipt='' AND completed_at<>''
                 AND error_message='' AND offline_failure_audio=0",
            )
            .bind(task)
            .bind(nonce)
            .bind(directory)
            .bind(name)
            .bind(committed)
            .bind(selection)
            .bind(&receipt)
            .bind(total)
            .bind(i32::from(kind.is_dir()))
            .bind(uploaded)
            .fetch_one(&mut *tx)
            .await?;
            Ok((receipt, tx.commit().await))
        }
        .await;
        let (receipt, commit) = match result {
            Ok(result) => result,
            Err(error) => return write.finish(Err(error)).await,
        };
        FinalCompletion {
            task,
            worker: nonce,
            run: nonce,
            directory,
            name,
            revision: committed,
            total,
            receipt: &receipt,
        }
        .finish(self, write, commit)
        .await?;
        Ok((!receipt.is_empty()).then_some(receipt))
    }

    // Only the completing writer can carry its own receipt across the seeding
    // status trigger. Never refresh an old receipt after a later user edit.
    pub(crate) async fn confirm_torrent_seeding(
        &self,
        task: &str,
        receipt: String,
        status: i32,
    ) -> Result<(), DbError> {
        let mut delivery: TorrentDelivery = serde_json::from_str(
            receipt
                .strip_prefix("torrent:")
                .ok_or(sqlx::Error::RowNotFound)?,
        )
        .map_err(std::io::Error::other)?;
        let mut tx = self.begin_checkpoint_write(task).await?;
        let revision: i64 = sqlx::query_scalar(
            "SELECT result_revision FROM tasks WHERE id=$1
            AND worker_nonce=$2 AND source_mark_receipt=$3 AND status=3 AND seeding_status=$4
            AND save_dir=$5 AND file_name=$6 AND bt_selected_files=$7",
        )
        .bind(task)
        .bind(self.run_nonce(task)?)
        .bind(&receipt)
        .bind(status)
        .bind(&delivery.directory)
        .bind(&delivery.name)
        .bind(&delivery.selection)
        .fetch_one(&mut *tx)
        .await?;
        if revision != delivery.revision {
            if delivery.revision.checked_add(1) != Some(revision) {
                return Err(sqlx::Error::RowNotFound.into());
            }
            delivery.revision = revision;
            let updated = format!(
                "torrent:{}",
                serde_json::to_string(&delivery).map_err(std::io::Error::other)?
            );
            sqlx::query(
                "UPDATE tasks SET source_mark_receipt=$1 WHERE id=$2 AND result_revision=$3
                AND source_mark_receipt=$4 RETURNING id",
            )
            .bind(updated)
            .bind(task)
            .bind(revision)
            .bind(receipt)
            .fetch_one(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{Db, PublicationId};

    async fn recording_cursor(db: &Db) -> anyhow::Result<()> {
        let task = "live-cursor";
        let key = "hls_resume_live-cursor";
        let directory = tempfile::tempdir()?;
        db.insert_task(
            task,
            "https://example.org",
            task,
            directory.path().to_str().unwrap(),
            1,
            0,
            "",
            "",
            "",
            1,
        )
        .await?;
        let run = db.claim_run(task, 1).await?;
        run.recording_checkpoint(key, None, "0:0:7").await?;
        run.recording_checkpoint(key, Some("0:0:7"), "1:12:8")
            .await?;
        assert!(
            run.recording_checkpoint(key, Some("0:0:7"), "1:10:9")
                .await
                .is_err()
        );
        assert!(
            run.recording_checkpoint("hls_resume_other", None, "0:0:1")
                .await
                .is_err()
        );
        run.release_run().await?;
        let next = db.claim_run(task, 2).await?;
        assert!(
            run.recording_checkpoint(key, Some("1:12:8"), "2:24:9")
                .await
                .is_err()
        );
        assert_eq!(db.get_config(key).await?.as_deref(), Some("1:12:8"));
        next.release_run().await?;
        Ok(())
    }

    #[tokio::test]
    async fn recording_cursor_rejects_stale_writer_and_silent_rewrite() -> anyhow::Result<()> {
        let db = Db::connect("sqlite::memory:").await?;
        recording_cursor(&db).await?;
        sqlx::query("CREATE TRIGGER rewrite_cursor AFTER UPDATE ON config WHEN NEW.key='hls_resume_live-cursor' BEGIN UPDATE config SET value='0:0:0' WHERE key=NEW.key; END")
            .execute(db.pool()).await?;
        let key = "hls_resume_live-cursor";
        assert!(
            db.recording_checkpoint(key, Some("1:12:8"), "2:24:9")
                .await
                .is_err()
        );
        assert_eq!(db.get_config(key).await?.as_deref(), Some("1:12:8"));
        Ok(())
    }

    async fn final_state(
        db: &Db,
        id: &str,
    ) -> anyhow::Result<(i32, i64, i64, i64, String, String)> {
        Ok(sqlx::query_as(
            "SELECT status,total_bytes,downloaded_bytes,result_revision,finalize_receipt,source_mark_receipt
             FROM tasks WHERE id=$1",
        )
        .bind(id)
        .fetch_one(db.pool())
        .await?)
    }

    async fn rewrite_completion(
        conn: &mut sqlx::AnyConnection,
        change: &str,
    ) -> anyhow::Result<()> {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE TRIGGER rewrite_completion AFTER UPDATE OF status ON tasks WHEN NEW.status=3
             BEGIN UPDATE tasks SET {change} WHERE id=NEW.id; END"
        )))
        .execute(conn)
        .await?;
        Ok(())
    }

    #[tokio::test]
    async fn finalize_delivery_rolls_back_rewrites_and_confirms_only_its_receipt()
    -> anyhow::Result<()> {
        let store = tempfile::tempdir()?;
        let db = Db::open(store.path()).await?;
        let output = tempfile::tempdir()?;
        let base = output.path().to_str().unwrap();
        let id = "delivery";
        std::fs::write(output.path().join(id), b"bytes")?;
        db.insert_task(id, "https://example.org", id, base, 1, 37, "", "", "", 1)
            .await?;
        sqlx::query("UPDATE tasks SET downloaded_bytes=2 WHERE id=$1")
            .bind(id)
            .execute(db.pool())
            .await?;
        let run = db.claim_run(id, 1).await?;
        let proof = run.delivery_members(id).await?;
        run.seal_delivery(id, &proof).await?;
        let before = final_state(&db, id).await?;
        let worker = run.run_nonce(id)?;
        let completion = super::FinalCompletion {
            task: id,
            worker,
            run: worker,
            directory: base,
            name: id,
            revision: before.3 + 1,
            total: 5,
            receipt: &before.4,
        };
        let lost = || sqlx::Error::Io(std::io::ErrorKind::ConnectionReset.into());
        assert!(matches!(
            completion.confirm(&run, lost()).await,
            Err(super::DbError::CompletionUnknown { .. })
        ));
        let mut injector = db.pool().acquire().await?;
        for change in [
            "downloaded_bytes=2",
            "total_bytes=37",
            "status=2",
            "source_mark_receipt=''",
        ] {
            rewrite_completion(&mut injector, change).await?;
            assert!(run.commit_delivery(id).await.is_err());
            assert_eq!(final_state(&db, id).await?, before);
            sqlx::query("DROP TRIGGER rewrite_completion")
                .execute(&mut *injector)
                .await?;
        }
        drop(injector);
        assert_eq!(run.commit_delivery(id).await?, Some(5));
        completion.confirm(&run, lost()).await?;
        let after = final_state(&db, id).await?;
        assert_eq!(
            (after.0, after.1, after.2, after.3),
            (3, 5, 5, before.3 + 1)
        );
        assert!(after.4.is_empty());
        assert_eq!(after.5, before.4);
        run.release_run().await?;
        assert!(matches!(
            completion.confirm(&run, lost()).await,
            Err(super::DbError::CompletionUnknown { .. })
        ));
        db.close().await;
        Ok(())
    }

    #[cfg(feature = "bt")]
    #[tokio::test]
    async fn finalize_torrent_replaces_checkpoint_and_rolls_back_silent_rewrites()
    -> anyhow::Result<()> {
        let db = Db::connect("sqlite::memory:").await?;
        let output = tempfile::tempdir()?;
        let directory = output.path().to_str().unwrap();
        let id = "torrent";
        std::fs::write(output.path().join(id), b"bytes")?;
        db.insert_task(id, "magnet:?xt=test", id, directory, 1, 37, "", "", "", 1)
            .await?;
        db.save_bt_selected_files(id, &[], true).await?;
        let run = db.claim_run(id, 1).await?;
        sqlx::query("UPDATE tasks SET downloaded_bytes=2 WHERE id=$1")
            .bind(id)
            .execute(db.pool())
            .await?;
        let before = final_state(&db, id).await?;
        let completion = || crate::bt_downloader::TorrentCompletion {
            directory,
            name: id,
            info_hash: "test".into(),
            total: 5,
            uploaded: 0,
            revision: before.3,
            artifacts: Vec::new(),
            members: Vec::new(),
            batch: None,
        };
        for change in ["downloaded_bytes=2", "total_bytes=37", "status=2"] {
            rewrite_completion(&mut *db.pool().acquire().await?, change).await?;
            assert!(run.complete_torrent(id, completion()).await.is_err());
            assert_eq!(final_state(&db, id).await?, before);
            sqlx::query("DROP TRIGGER rewrite_completion")
                .execute(db.pool())
                .await?;
        }
        sqlx::query(
            "CREATE TRIGGER undo_revision AFTER UPDATE OF result_revision ON tasks
             WHEN NEW.status=3 AND NEW.result_revision=OLD.result_revision+1
             BEGIN UPDATE tasks SET result_revision=OLD.result_revision WHERE id=NEW.id; END",
        )
        .execute(db.pool())
        .await?;
        assert!(run.complete_torrent(id, completion()).await.is_err());
        assert_eq!(final_state(&db, id).await?, before);
        sqlx::query("DROP TRIGGER undo_revision")
            .execute(db.pool())
            .await?;
        run.complete_torrent(id, completion()).await?;
        let after = final_state(&db, id).await?;
        assert_eq!(
            (after.0, after.1, after.2, after.3),
            (3, 5, 5, before.3 + 1)
        );
        run.release_run().await?;
        Ok(())
    }

    async fn live_delivery(db: &Db) -> anyhow::Result<()> {
        let output = tempfile::tempdir()?;
        let base = output.path().to_str().unwrap();
        for (id, checkpoint) in [("audio-track", None), ("video-track", Some("manifest"))] {
            db.insert_task(id, "https://example.org", id, base, 1, 37, "", "", "", 1)
                .await?;
            let run = db.claim_run(id, 1).await?;
            let op = PublicationId::new();
            if checkpoint.is_none() {
                run.record_audio_partial(id, "partial").await?;
            }
            let before = db.load_task_by_id(id).await?.unwrap().total_bytes;
            run.prepare_publication(&op, id, base, id, "track").await?;
            assert!(
                db.decide_track(&op, id, "track", "partial", checkpoint)
                    .await
                    .is_err()
            );
            assert!(
                !db.track_direction(&op, "track", checkpoint.is_some())
                    .await?
            );
            run.decide_track(&op, id, "track", "partial", checkpoint)
                .await?;
            assert!(
                db.track_direction(&op, "track", checkpoint.is_some())
                    .await?
            );
            assert!(
                db.track_direction(&op, "other", checkpoint.is_some())
                    .await
                    .is_err()
            );
            assert_eq!(db.load_task_by_id(id).await?.unwrap().total_bytes, before);
            db.retire_publication(&op, true).await?;
            run.release_run().await?;
        }
        for id in ["live", "replaced", "revised"] {
            let path = output.path().join(id);
            std::fs::write(&path, b"bytes")?;
            db.insert_task(id, "https://example.org", id, base, 1, 0, "", "", "", 1)
                .await?;
            let run = db.claim_run(id, 1).await?;
            let proof = run.delivery_members(id).await?;
            if id == "live" {
                let op = PublicationId::new();
                run.prepare_publication(&op, id, base, id, "{}").await?;
                assert!(run.complete_transfer(id, 99).await.is_err());
                assert!(run.seal_delivery(id, &proof).await.is_err());
                assert!(
                    run.transition_finalize(id, base, id, "", "calling")
                        .await
                        .is_err()
                );
                assert!(
                    run.commit_category_location(id, &path, base, "moved")
                        .await?
                        .is_some()
                );
                assert_eq!(db.load_task_by_id(id).await?.unwrap().file_name, id);
                run.retire_publication(&op, false).await?;
                let version = proof.primary.as_ref().unwrap();
                assert!(
                    run.bind_installed(id, base, id, id, version, (None, None, None))
                        .await?
                        .is_none()
                );
                assert!(db.has_finalize_receipt(id).await?);
                assert_ne!(db.load_task_by_id(id).await?.unwrap().status, 3);
            }
            run.seal_delivery(id, &proof).await?;
            assert!(run.update_task_status(id, 3, "").await.is_err());
            if id == "live" {
                assert_eq!(run.complete_transfer(id, 99).await?, 5);
                let row = db.load_task_by_id(id).await?.unwrap();
                assert_eq!(
                    (row.status, row.total_bytes, row.downloaded_bytes),
                    (3, 5, 5)
                );
                assert!(!db.has_finalize_receipt(id).await?);
            } else {
                if id == "replaced" {
                    std::fs::rename(&path, output.path().join("old"))?;
                    std::fs::write(&path, b"other")?;
                } else {
                    sqlx::query("UPDATE tasks SET url='https://example.org/edited' WHERE id=$1")
                        .bind(id)
                        .execute(db.pool())
                        .await?;
                }
                assert!(run.complete_transfer(id, 5).await.is_err());
                assert_ne!(db.load_task_by_id(id).await?.unwrap().status, 3);
                assert!(db.has_finalize_receipt(id).await?);
            }
            run.release_run().await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn finalize_installed_pointer_survives_restart_without_replaying_hooks()
    -> anyhow::Result<()> {
        let store = tempfile::tempdir()?;
        let root = tempfile::tempdir()?;
        let dir = root.path().to_str().unwrap();
        let db = Db::open(store.path()).await?;
        for task in ["direct", "hook", "changed", "unknown"] {
            let path = root.path().join(task);
            std::fs::write(&path, b"saved")?;
            db.insert_task(task, "https://example.org", "old", dir, 1, 0, "", "", "", 1)
                .await?;
            let run = db.claim_run(task, 1).await?;
            let version = super::ReadyDelivery::member(dir, task).await?;
            assert!(
                run.bind_installed(task, dir, "wrong", task, &version, (None, None, None))
                    .await
                    .is_err()
            );
            assert!(!db.has_finalize_receipt(task).await?);
            let hook = matches!(task, "hook" | "unknown").then(|| {
                let ic = crate::intercept::drive::tests::ScriptedInterceptor::new(vec![
                    crate::intercept::InterceptorEntry {
                        identity: "post".into(),
                        stages: vec![crate::intercept::InterceptStage::Finalize],
                        fail_task: true,
                        ffmpeg_permitted: false,
                    },
                ]);
                crate::intercept::drive::LocalHooks::capture(&ic)
            });
            assert!(
                run.bind_installed(task, dir, "old", task, &version, (hook, None, None))
                    .await?
                    .is_none()
            );
            assert_eq!(db.load_task_by_id(task).await?.unwrap().file_name, task);
            if task == "unknown" {
                let previous = run.prior_installation(task).await?;
                run.transition_finalize(task, dir, task, &previous, "calling")
                    .await?;
                assert!(run.prior_installation(task).await.is_err());
            }
            run.release_run().await?;
        }
        db.close().await;
        drop(db);
        let db = Db::open(store.path()).await?;
        db.seed_builtin_queues().await?;
        db.reset_incomplete_tasks_to_paused().await?;
        std::fs::write(root.path().join("changed"), b"other")?;
        assert!(db.recover_delivery("direct").await?);
        assert!(!db.recover_delivery("direct").await?);
        assert!(db.recover_delivery("changed").await.is_err());
        for task in ["hook", "unknown"] {
            assert!(!db.recover_delivery(task).await?);
            assert!(db.claim_run(task, 2).await.is_err());
            assert_ne!(db.load_task_by_id(task).await?.unwrap().status, 3);
        }
        db.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn finalize_live_rechecks_sealed_members_and_request() -> anyhow::Result<()> {
        live_delivery(&Db::connect("sqlite::memory:").await?).await
    }

    #[tokio::test]
    async fn finalize_reopen_recovers_only_the_sealed_delivery() -> anyhow::Result<()> {
        let store = tempfile::tempdir()?;
        let output = tempfile::tempdir()?;
        let base = output.path().to_str().unwrap();
        let db = Db::open(store.path()).await?;
        for id in ["ready", "unknown", "moved", "changed", "edited"] {
            std::fs::write(output.path().join(id), b"bytes")?;
            db.insert_task(id, "https://example.org", id, base, 1, 0, "", "", "", 1)
                .await?;
            let run = db.claim_run(id, 1).await?;
            run.transition_finalize(id, base, id, "", "calling").await?;
            if id != "unknown" {
                run.transition_finalize(id, base, id, "calling", "returned")
                    .await?;
                let proof = crate::intercept::drive::Finalized {
                    primary: Some(super::ReadyDelivery::member(base, id).await?),
                    ..Default::default()
                };
                if id == "changed" {
                    std::fs::rename(output.path().join(id), output.path().join("before-seal"))?;
                    std::fs::write(output.path().join(id), b"other")?;
                    assert!(run.seal_delivery(id, &proof).await.is_err());
                }
                let current = crate::intercept::drive::Finalized {
                    primary: Some(super::ReadyDelivery::member(base, id).await?),
                    ..Default::default()
                };
                run.seal_delivery(id, &current).await?;
            }
        }
        db.close().await;
        drop(db);
        let db = Db::open(store.path()).await?;
        db.reset_incomplete_tasks_to_paused().await?;
        db.set_task_location("moved", base, "ready").await?;
        sqlx::query("UPDATE tasks SET url='https://example.org/new' WHERE id='edited'")
            .execute(db.pool())
            .await?;
        assert!(db.recover_delivery("edited").await.is_err());
        std::fs::rename(
            output.path().join("changed"),
            output.path().join("original"),
        )?;
        std::fs::write(output.path().join("changed"), b"other")?;
        assert!(!db.recover_delivery("unknown").await?);
        assert!(db.recover_delivery("moved").await.is_err());
        assert!(db.recover_delivery("changed").await.is_err());
        for id in ["unknown", "moved", "changed", "edited"] {
            assert!(db.has_finalize_receipt(id).await?);
            assert!(db.claim_run(id, 2).await.is_err());
        }
        assert!(db.recover_delivery("ready").await?);
        assert!(!db.recover_delivery("ready").await?);
        assert_eq!(db.load_task_by_id("ready").await?.unwrap().status, 3);
        let members = db.source_mark_members("ready").await?;
        assert_eq!(members.len(), 1);
        assert!(members[0].open().is_ok());
        std::fs::rename(output.path().join("ready"), output.path().join("previous"))?;
        std::fs::write(output.path().join("ready"), b"other")?;
        assert!(db.source_mark_members("ready").await?[0].open().is_err());
        assert!(db.source_mark_members("unknown").await?.is_empty());
        db.close().await;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires dedicated PG_TEST_URL"]
    async fn output_publication_postgres() -> anyhow::Result<()> {
        let url = std::env::var("PG_TEST_URL")?;
        let db = Db::postgres_fixture(&url).await?;
        recording_cursor(&db).await?;
        live_delivery(&db).await?;
        let output = tempfile::tempdir()?;
        let base = output.path().to_str().unwrap();
        std::fs::write(output.path().join("ready"), b"bytes")?;
        db.insert_task(
            "ready",
            "https://example.org",
            "ready",
            base,
            1,
            0,
            "",
            "",
            "",
            1,
        )
        .await?;
        let worker = db.claim_run("ready", 1).await?;
        worker
            .transition_finalize("ready", base, "ready", "", "returned")
            .await?;
        let proof = crate::intercept::drive::Finalized {
            primary: Some(super::ReadyDelivery::member(base, "ready").await?),
            ..Default::default()
        };
        worker.seal_delivery("ready", &proof).await?;
        worker.release_run().await?;
        db.reset_incomplete_tasks_to_paused().await?;
        assert!(db.recover_delivery("ready").await?);
        db.insert_task(
            "route",
            "https://example.org",
            "raw",
            base,
            1,
            0,
            "",
            "",
            "",
            1,
        )
        .await?;
        let route = db.claim_run("route", 1).await?;
        let source = output.path().join("raw");
        assert!(
            db.commit_category_location("route", &source, base, "wrong")
                .await
                .is_err()
        );
        assert!(
            route
                .commit_category_location("route", &source, base, "new")
                .await?
                .is_none()
        );
        assert!(
            route
                .commit_category_location("route", &source, base, "stale")
                .await
                .is_err()
        );
        assert_eq!(db.load_task_by_id("route").await?.unwrap().file_name, "new");
        assert!(!db.has_finalize_receipt("ready").await?);
        publication_groups(&db).await?;
        db.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn recording_delivery_requires_exact_artifacts_at_commit_and_recovery()
    -> anyhow::Result<()> {
        let db = Db::connect("sqlite::memory:").await?;
        publication_groups(&db).await
    }

    async fn publication_groups(db: &Db) -> anyhow::Result<()> {
        for task in ["recording", "dash", "plugin"] {
            db.insert_task(
                task,
                "https://example.org",
                "raw",
                "/out",
                1,
                3,
                "",
                "",
                "",
                1,
            )
            .await?;
            let run = db.claim_run(task, 1).await?;
            run.transition_finalize(task, "/out", "raw", "", "calling")
                .await?;
            assert!(db.has_finalize_receipt(task).await?);
            assert!(
                run.transition_finalize(task, "/out", "raw", "", "duplicate")
                    .await
                    .is_err()
            );
            run.transition_finalize(task, "/out", "raw", "calling", "returned")
                .await?;
            let op = PublicationId::new();
            let key = format!("hls_resume_{task}");
            run.set_config(&key, "partial").await?;
            run.prepare_publication(&op, task, "/out", "raw", "group")
                .await?;
            assert!(
                run.update_task_status(task, 4, "transfer failed")
                    .await
                    .is_err()
            );
            assert!(run.retire_run(crate::db::RunExit::Park).await.is_err());
            assert!(!db.publication_direction(&op).await?);
            assert!(
                run.prepare_publication(&PublicationId::new(), task, "/out", "raw", "other")
                    .await
                    .is_err()
            );
            if task == "recording" {
                run.record_audio_partial(task, "audio.part").await?;
                sqlx::query("INSERT INTO task_artifacts (task_id,file_name) VALUES ($1,'foreign')")
                    .bind(task)
                    .execute(db.pool())
                    .await?;
                assert!(
                    run.decide_recording(
                        &op,
                        task,
                        "video",
                        5,
                        Some(("audio.part", "audio")),
                        Some("partial")
                    )
                    .await
                    .is_err()
                );
                assert!(!db.publication_direction(&op).await?);
                assert_eq!(db.load_task_artifacts(task).await?, ["foreign"]);
                assert_eq!(db.get_config(&key).await?.as_deref(), Some("partial"));
                sqlx::query("DELETE FROM task_artifacts WHERE task_id=$1 AND file_name='foreign'")
                    .bind(task)
                    .execute(db.pool())
                    .await?;
                assert!(
                    run.decide_recording(
                        &op,
                        task,
                        "video",
                        5,
                        Some(("audio.part", "audio")),
                        Some("stale")
                    )
                    .await
                    .is_err()
                );
                assert!(!db.publication_direction(&op).await?);
                run.decide_recording(
                    &op,
                    task,
                    "video",
                    5,
                    Some(("audio.part", "audio")),
                    Some("partial"),
                )
                .await?;
                assert_eq!(db.load_task_artifacts(task).await?, ["audio"]);
                assert_eq!(db.get_config(&key).await?, None);
            } else if task == "plugin" {
                run.decide_plugin_output(&op, task, "final", 5).await?;
                assert_eq!(db.get_config(&key).await?.as_deref(), Some("partial"));
            } else {
                run.decide_dash_output(task, "video", 5, &key, &op).await?;
                assert_eq!(
                    db.get_config(&key).await?.as_deref(),
                    Some(Db::DASH_FINALIZED_CHECKPOINT)
                );
            }
            assert!(db.publication_direction(&op).await?);
            let sidecar = (task == "recording").then_some("audio");
            let target = if task == "plugin" { "final" } else { "video" };
            assert!(
                run.update_task_status(task, 4, "retirement failed")
                    .await
                    .is_err()
            );
            assert!(run.update_task_status(task, 2, "").await.is_err());
            assert!(run.retire_run(crate::db::RunExit::Park).await.is_err());
            assert!(db.recovery_direction(&op, target, 5, sidecar).await?);
            if sidecar.is_some() {
                sqlx::query("INSERT INTO task_artifacts (task_id,file_name) VALUES ($1,'extra')")
                    .bind(task)
                    .execute(db.pool())
                    .await?;
                assert!(
                    db.recovery_direction(&op, target, 5, sidecar)
                        .await
                        .is_err()
                );
            }
            assert!(
                db.recovery_direction(&op, "other", 5, sidecar)
                    .await
                    .is_err()
            );
            assert!(db.retire_publication(&op, false).await.is_err());
            db.retire_publication(&op, true).await?;
            assert!(db.pending_publications().await?.is_empty());
            assert!(run.complete_transfer(task, 5).await.is_err());
            assert!(db.has_finalize_receipt(task).await?);
        }
        Ok(())
    }
}
pub(crate) struct PublicationId(String);

impl PublicationId {
    pub(crate) fn new() -> Self {
        Self(uuid::Uuid::new_v4().to_string())
    }

    pub(crate) fn key(&self) -> &str {
        &self.0
    }

    pub(super) async fn commit_direction(
        &self,
        tx: &mut Transaction<'_, Any>,
        task: &str,
        nonce: &str,
    ) -> Result<(), sqlx::Error> {
        sqlx::query(
            "UPDATE output_publications SET committed=1
            WHERE operation=$1 AND task_id=$2 AND worker_nonce=$3 AND committed=0
            AND EXISTS (SELECT 1 FROM tasks WHERE id=$2 AND worker_nonce=$3
                AND file_name=output_publications.old_name AND save_dir=output_publications.old_dir
                AND result_revision=output_publications.old_revision AND request_revision=output_publications.old_request)
            RETURNING operation",
        )
        .bind(self.key())
        .bind(task)
        .bind(nonce)
        .fetch_one(&mut **tx)
        .await?;
        Ok(())
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
struct ReadyDelivery {
    task: String,
    directory: String,
    name: String,
    audio_name: String,
    request: i64,
    status: i32,
    queue: String,
    run: String,
    primary: crate::file_hash::PersistentFileVersion,
    audio: Option<crate::file_hash::PersistentFileVersion>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    hooks: Option<crate::intercept::drive::LocalHooks>,
}

impl ReadyDelivery {
    async fn member(
        directory: &str,
        name: &str,
    ) -> Result<crate::file_hash::PersistentFileVersion, DbError> {
        if !crate::intercept::patch::valid_file_name(name) {
            return Err(DbError::InvalidConfig("invalid delivery member".into()));
        }
        crate::file_hash::PersistentFileVersion::capture(
            &std::path::Path::new(directory).join(name),
        )
        .await?
        .ok_or_else(|| std::io::Error::from(std::io::ErrorKind::NotFound).into())
    }

    async fn verify(&self) -> Result<i64, DbError> {
        if Self::member(&self.directory, &self.name).await? != self.primary
            || match &self.audio {
                Some(audio) => Self::member(&self.directory, &self.audio_name).await? != *audio,
                None => !self.audio_name.is_empty(),
            }
        {
            return Err(DbError::InvalidConfig("delivered file changed".into()));
        }
        self.primary
            .len()
            .checked_add(self.audio.as_ref().map_or(0, |audio| audio.len()))
            .and_then(|bytes| i64::try_from(bytes).ok())
            .ok_or_else(|| DbError::InvalidConfig("delivery too large".into()))
    }
}

impl Db {
    // Only a claimed run hands a local delivery to the manager. Standalone
    // downloads have no retirement callback and cannot authorize a source mark.
    pub(crate) async fn delivery_members(
        &self,
        task: &str,
    ) -> Result<crate::intercept::drive::Finalized, DbError> {
        if self.run.is_none() {
            return Ok(Default::default());
        }
        let (directory, name, audio): (String, String, String) = sqlx::query_as(
            "SELECT save_dir,file_name,audio_output_name FROM tasks WHERE id=$1 AND worker_nonce=$2")
            .bind(task).bind(self.run_nonce(task)?).fetch_one(self.pool()).await?;
        Ok(crate::intercept::drive::Finalized {
            primary: Some(ReadyDelivery::member(&directory, &name).await?),
            audio: if audio.is_empty() {
                None
            } else {
                Some(ReadyDelivery::member(&directory, &audio).await?)
            },
            replaced: None,
        })
    }

    pub(crate) fn has_run_claim(&self) -> bool {
        self.run.is_some()
    }

    pub(crate) async fn bind_installed(
        &self,
        task: &str,
        directory: &str,
        old_name: &str,
        name: &str,
        version: &crate::file_hash::PersistentFileVersion,
        (hooks, retirement, operation): (
            Option<crate::intercept::drive::LocalHooks>,
            Option<crate::downloader::RestartRetirement>,
            Option<&PublicationId>,
        ),
    ) -> Result<Option<DbError>, DbError> {
        let bytes = i64::try_from(version.len()).map_err(std::io::Error::other)?;
        let worker = self.run_nonce(task)?;
        if ReadyDelivery::member(directory, name).await? != *version {
            return Err(DbError::InvalidConfig("installed output changed".into()));
        }
        let mut write = self.durable_storage_write().await?;
        let mut tx = write.begin().await?;
        let result: Result<(), DbError> = async {
            if let Some(op) = operation {
                op.commit_direction(&mut tx, task, worker).await?;
            }
            let (request, status, queue, route): (i64, i32, String, String) = sqlx::query_as(
                "UPDATE tasks SET file_name=$1,total_bytes=$2,result_revision=result_revision+1
                 WHERE id=$3 AND worker_nonce=$4 AND run_nonce=$4 AND save_dir=$5 AND file_name=$6
                 AND audio_output_name='' AND finalize_receipt='' AND status<>3
                 AND NOT EXISTS (SELECT 1 FROM output_publications WHERE task_id=$3
                    AND (operation<>$7 OR committed<>1))
                 RETURNING request_revision,status,queue_id,category_route",
            )
            .bind(name)
            .bind(bytes)
            .bind(task)
            .bind(worker)
            .bind(directory)
            .bind(old_name)
            .bind(operation.map_or("", PublicationId::key))
            .fetch_one(&mut *tx)
            .await?;
            // Standalone protocol callers own no manager completion chain. Their
            // pointer still commits with the journal, never via a second write.
            if self.run.is_none() {
                return Ok(());
            }
            let pending = hooks
                .as_ref()
                .is_some_and(|h| h.has_finalize() || !route.is_empty());
            let delivery = ReadyDelivery {
                hooks: hooks.filter(|_| pending),
                task: task.to_owned(),
                directory: directory.to_owned(),
                name: name.to_owned(),
                audio_name: String::new(),
                request,
                status,
                queue,
                run: worker.to_owned(),
                primary: version.clone(),
                audio: None,
            };
            let phase = if pending { "installed" } else { "ready" };
            let raw = match retirement {
                None => {
                    let receipt =
                        serde_json::to_string(&delivery).map_err(std::io::Error::other)?;
                    format!("{phase}:{receipt}")
                }
                Some(plan) => {
                    let encoded = serde_json::to_string(&(plan, phase, &delivery))
                        .map_err(std::io::Error::other)?;
                    format!("restart:{encoded}")
                }
            };
            sqlx::query(
                "UPDATE tasks SET finalize_receipt=$1 WHERE id=$2 AND worker_nonce=$3
                AND save_dir=$4 AND file_name=$5 AND total_bytes=$6 AND request_revision=$7
                AND finalize_receipt='' RETURNING id",
            )
            .bind(&raw)
            .bind(task)
            .bind(worker)
            .bind(directory)
            .bind(name)
            .bind(bytes)
            .bind(request)
            .fetch_one(&mut *tx)
            .await?;
            sqlx::query(
                "SELECT 1 FROM tasks WHERE id=$1 AND worker_nonce=$2 AND finalize_receipt=$3
                AND save_dir=$4 AND file_name=$5 AND total_bytes=$6 AND request_revision=$7",
            )
            .bind(task)
            .bind(worker)
            .bind(&raw)
            .bind(directory)
            .bind(name)
            .bind(bytes)
            .bind(request)
            .fetch_one(&mut *tx)
            .await?;
            Ok(())
        }
        .await;
        if let Err(error) = result {
            let rollback = tx.rollback().await;
            write.finish(rollback).await?;
            if operation.is_none() {
                self.require_uncontested_output(task, directory, old_name)
                    .await?;
            }
            return Ok(Some(error));
        }
        let result = tx.commit().await;
        write.finish(result).await?;
        Ok(None)
    }

    pub(crate) async fn recover_restart_retirements(
        &self,
        gate: &crate::download_manager::content_reuse::ReusePublication<'_>,
    ) -> Result<(), DbError> {
        let tasks: Vec<String> =
            sqlx::query_scalar("SELECT id FROM tasks WHERE finalize_receipt LIKE 'restart:%'")
                .fetch_all(self.pool())
                .await?;
        for task in tasks {
            self.finish_restart_retirement(&task, Some(gate)).await?;
        }
        Ok(())
    }

    pub(crate) async fn finish_restart_retirement(
        &self,
        task: &str,
        recovery: Option<&crate::download_manager::content_reuse::ReusePublication<'_>>,
    ) -> Result<(), DbError> {
        if recovery.is_none() && self.run.is_none() {
            return self.delete_segments(task).await;
        }
        let raw: String = sqlx::query_scalar(
            "SELECT finalize_receipt FROM tasks WHERE id=$1 AND worker_nonce=$2",
        )
        .bind(task)
        .bind(self.run_nonce(task)?)
        .fetch_one(self.pool())
        .await?;
        let (plan, phase, delivery): (crate::downloader::RestartRetirement, String, ReadyDelivery) =
            serde_json::from_str(
                raw.strip_prefix("restart:")
                    .ok_or(sqlx::Error::RowNotFound)?,
            )
            .map_err(std::io::Error::other)?;
        if task != delivery.task || !matches!(phase.as_str(), "ready" | "installed") {
            return Err(DbError::InvalidConfig("invalid restart retirement".into()));
        }
        let bytes = delivery.verify().await?;
        let worker = self.run_nonce(task)?;
        sqlx::query(
            "SELECT 1 FROM tasks WHERE id=$1 AND worker_nonce=$2 AND run_nonce=$3
            AND save_dir=$4 AND file_name=$5 AND finalize_receipt=$6 AND request_revision=$7
            AND total_bytes=$8 AND status<>3",
        )
        .bind(task)
        .bind(worker)
        .bind(&delivery.run)
        .bind(&delivery.directory)
        .bind(&delivery.name)
        .bind(&raw)
        .bind(delivery.request)
        .bind(bytes)
        .fetch_one(self.pool())
        .await?;
        if let Some(gate) = recovery {
            let dest = std::path::Path::new(&delivery.directory).join(&delivery.name);
            plan.recover(self, gate, dest, delivery.primary.clone())
                .await?;
        }
        let encoded = serde_json::to_string(&delivery).map_err(std::io::Error::other)?;
        let next = format!("{phase}:{encoded}");
        let mut write = self.durable_storage_write().await?;
        let mut tx = write.begin().await?;
        let result: Result<(), DbError> = async {
            sqlx::query(
                "UPDATE tasks SET finalize_receipt=$1,downloaded_bytes=$2,
                http_single_resume_bytes=0,http_resume_identity='',src_cdn_bytes=0,
                src_proxy_bytes=0,src_nic_bytes=0 WHERE id=$3 AND worker_nonce=$4
                AND run_nonce=$5 AND finalize_receipt=$6 AND request_revision=$7
                AND save_dir=$8 AND file_name=$9 RETURNING id",
            )
            .bind(&next)
            .bind(bytes)
            .bind(task)
            .bind(worker)
            .bind(&delivery.run)
            .bind(&raw)
            .bind(delivery.request)
            .bind(&delivery.directory)
            .bind(&delivery.name)
            .fetch_one(&mut *tx)
            .await?;
            sqlx::query("DELETE FROM task_segments WHERE task_id=$1")
                .bind(task)
                .execute(&mut *tx)
                .await?;
            sqlx::query(
                "SELECT 1 FROM tasks WHERE id=$1 AND finalize_receipt=$2
                AND NOT EXISTS (SELECT 1 FROM task_segments WHERE task_id=$1)",
            )
            .bind(task)
            .bind(&next)
            .fetch_one(&mut *tx)
            .await?;
            Ok(())
        }
        .await;
        if let Err(error) = result {
            let rollback = tx.rollback().await;
            write.finish(rollback).await?;
            return Err(error);
        }
        let result = tx.commit().await;
        write.finish(result).await
    }

    pub(crate) async fn local_installation(&self, task: &str) -> Result<Option<String>, DbError> {
        Ok(sqlx::query_scalar(
            "SELECT finalize_receipt FROM tasks WHERE id=$1 AND worker_nonce='' AND finalize_receipt LIKE 'installed:%'"
        ).bind(task).fetch_optional(self.pool()).await?)
    }

    pub(super) async fn rebind_installation(
        &self,
        task: &str,
        raw: &str,
        nonce: &str,
        hooks: &crate::intercept::drive::LocalHooks,
    ) -> Result<String, DbError> {
        let mut delivery: ReadyDelivery = serde_json::from_str(
            raw.strip_prefix("installed:")
                .ok_or(sqlx::Error::RowNotFound)?,
        )
        .map_err(std::io::Error::other)?;
        if delivery.task != task || delivery.hooks.as_ref() != Some(hooks) {
            return Err(DbError::InvalidConfig(
                "installed output hook chain changed".into(),
            ));
        }
        let total = delivery.verify().await?;
        let (revision, status, queue): (i64, i32, String) = sqlx::query_as(
            "SELECT request_revision,status,queue_id FROM tasks WHERE id=$1 AND worker_nonce=''
             AND run_nonce=$2 AND finalize_receipt=$3 AND file_name=$4 AND save_dir=$5
             AND audio_output_name='' AND total_bytes=$6 AND status<>3
             AND (status=$7 OR (status=2 AND $7 IN (0,1,5)))
             AND (queue_id=$8 OR ($8='' AND queue_id=$9))
             AND request_revision=CAST($10 AS BIGINT)+CASE WHEN status<>$7 THEN 1 ELSE 0 END
                 + CASE WHEN queue_id<>$8 THEN 1 ELSE 0 END",
        )
        .bind(task)
        .bind(&delivery.run)
        .bind(raw)
        .bind(&delivery.name)
        .bind(&delivery.directory)
        .bind(total)
        .bind(delivery.status)
        .bind(&delivery.queue)
        .bind(super::MAIN_QUEUE_ID)
        .bind(delivery.request)
        .fetch_one(self.pool())
        .await?;
        delivery.request = revision;
        delivery.status = status;
        delivery.queue = queue;
        delivery.run = nonce.to_owned();
        Ok(format!(
            "installed:{}",
            serde_json::to_string(&delivery).map_err(std::io::Error::other)?
        ))
    }

    // An archive callback may have external effects too. Once it can run,
    // an installed pointer alone must no longer authorize another invocation.
    pub(crate) async fn begin_local_route(&self, task: &str) -> Result<(), DbError> {
        if !self.has_run_claim() {
            return Ok(());
        }
        let raw: String = sqlx::query_scalar(
            "SELECT finalize_receipt FROM tasks WHERE id=$1 AND worker_nonce=$2",
        )
        .bind(task)
        .bind(self.run_nonce(task)?)
        .fetch_one(self.pool())
        .await?;
        if let Some(encoded) = raw.strip_prefix("installed:") {
            let delivery: ReadyDelivery =
                serde_json::from_str(encoded).map_err(std::io::Error::other)?;
            if delivery.task != task || delivery.run != self.run_nonce(task)? {
                return Err(DbError::InvalidConfig("foreign route".into()));
            }
            delivery.verify().await?;
            self.transition_finalize(
                task,
                &delivery.directory,
                &delivery.name,
                &raw,
                &format!("routing:{encoded}"),
            )
            .await?;
        }
        Ok(())
    }

    pub(crate) async fn prior_installation(&self, task: &str) -> Result<String, DbError> {
        let raw: String = sqlx::query_scalar(
            "SELECT finalize_receipt FROM tasks WHERE id=$1 AND worker_nonce=$2",
        )
        .bind(task)
        .bind(self.run_nonce(task)?)
        .fetch_one(self.pool())
        .await?;
        if raw.is_empty() {
            return Ok(raw);
        }
        let encoded = raw
            .strip_prefix("installed:")
            .ok_or_else(|| DbError::InvalidConfig("finalize already started".into()))?;
        let delivery: ReadyDelivery =
            serde_json::from_str(encoded).map_err(std::io::Error::other)?;
        if delivery.task != task || delivery.run != self.run_nonce(task)? {
            return Err(DbError::InvalidConfig("foreign installation".into()));
        }
        delivery.verify().await?;
        Ok(raw)
    }

    // Only after the entire chain and the category route have returned. A hook result
    // by itself does not prove either that it was applied or that it was the last hook.
    pub(crate) async fn seal_delivery(
        &self,
        task: &str,
        proof: &crate::intercept::drive::Finalized,
    ) -> Result<(), DbError> {
        let (directory, name, audio_name, request, status, queue, run, previous): (String,String,String,i64,i32,String,String,String) = sqlx::query_as(
            "SELECT save_dir,file_name,audio_output_name,request_revision,status,queue_id,run_nonce,finalize_receipt
             FROM tasks WHERE id=$1 AND worker_nonce=$2")
            .bind(task).bind(self.run_nonce(task)?).fetch_one(self.pool()).await?;
        if previous.is_empty() && self.run.is_none() {
            return Ok(());
        }
        let primary = ReadyDelivery::member(&directory, &name).await?;
        let audio = if audio_name.is_empty() {
            None
        } else {
            Some(ReadyDelivery::member(&directory, &audio_name).await?)
        };
        if proof.primary.as_ref() != Some(&primary) || proof.audio != audio {
            return Err(std::io::Error::other("finalized output changed before delivery").into());
        }
        let delivery = ReadyDelivery {
            hooks: None,
            task: task.to_owned(),
            directory,
            name,
            audio_name,
            request,
            status,
            queue,
            run,
            primary,
            audio,
        };
        let encoded = serde_json::to_string(&delivery).map_err(std::io::Error::other)?;
        let ready = format!("ready:{encoded}");
        if previous.starts_with("ready:") {
            if previous != ready {
                return Err(DbError::InvalidConfig("sealed delivery changed".into()));
            }
            return Ok(());
        }
        self.transition_finalize(task, &delivery.directory, &delivery.name, &previous, &ready)
            .await
    }

    pub(super) async fn finish_source_mark(
        &self,
        task: &str,
        prior: &str,
        marked: &[crate::file_hash::PersistentFileVersion],
    ) -> Result<(), DbError> {
        let stale = || DbError::InvalidConfig("stale source marking receipt".into());
        let mut delivery: ReadyDelivery =
            serde_json::from_str(prior.strip_prefix("ready:").ok_or_else(stale)?)
                .map_err(std::io::Error::other)?;
        if delivery.task != task || marked.len() != 1 + usize::from(delivery.audio.is_some()) {
            return Err(stale());
        }
        for (before, after) in std::iter::once(&mut delivery.primary)
            .chain(delivery.audio.iter_mut())
            .zip(marked)
        {
            if !before.same_after_rename(after) {
                return Err(stale());
            }
            before.clone_from(after);
        }
        delivery.verify().await?;
        let next = serde_json::to_string(&delivery).map_err(std::io::Error::other)?;
        sqlx::query(
            "UPDATE tasks SET source_mark_receipt=$1 WHERE id=$2 AND status=3
            AND worker_nonce='' AND run_nonce=$3 AND source_mark_receipt=$4
            AND save_dir=$5 AND file_name=$6 AND audio_output_name=$7
            AND NOT EXISTS (SELECT 1 FROM removal_plans WHERE task_id=$2) RETURNING id",
        )
        .bind(format!("ready:{next}"))
        .bind(task)
        .bind(&delivery.run)
        .bind(prior)
        .bind(&delivery.directory)
        .bind(&delivery.name)
        .bind(&delivery.audio_name)
        .fetch_one(self.pool())
        .await?;
        Ok(())
    }

    pub(crate) async fn source_mark_members(
        &self,
        task: &str,
    ) -> Result<Vec<crate::mark_of_the_web::Candidate>, DbError> {
        let row: Option<(String, String, String, String, String)> = sqlx::query_as(
            "SELECT source_mark_receipt,run_nonce,save_dir,file_name,audio_output_name FROM tasks
             WHERE id=$1 AND status=3 AND worker_nonce='' AND source_mark_receipt<>''",
        )
        .bind(task)
        .fetch_optional(self.pool())
        .await?;
        let Some((raw, run, directory, name, audio_name)) = row else {
            return Ok(Vec::new());
        };
        if let Some(encoded) = raw.strip_prefix("torrent:") {
            #[cfg(not(feature = "bt"))]
            {
                let _ = encoded;
                return Ok(Vec::new());
            }
            #[cfg(feature = "bt")]
            {
                let delivery: TorrentDelivery =
                    serde_json::from_str(encoded).map_err(std::io::Error::other)?;
                if delivery.task != task
                    || delivery.run != run
                    || run.is_empty()
                    || delivery.directory != directory
                    || delivery.name != name
                    || delivery.info_hash.is_empty()
                    || delivery
                        .members
                        .windows(2)
                        .any(|pair| pair[0].0 >= pair[1].0)
                {
                    return Ok(Vec::new());
                }
                let valid=sqlx::query("SELECT id FROM tasks WHERE id=$1 AND source_mark_receipt=$2
                    AND result_revision=$3 AND bt_selected_files=$4 AND worker_nonce='' AND status=3")
                    .bind(task).bind(&raw).bind(delivery.revision).bind(&delivery.selection)
                    .fetch_optional(self.pool()).await?;
                if valid.is_none() {
                    return Ok(Vec::new());
                }
                let mut candidates = Vec::with_capacity(delivery.members.len());
                for (_, path, version) in delivery.members {
                    if path.as_os_str().is_empty()
                        || path
                            .components()
                            .any(|part| !matches!(part, std::path::Component::Normal(_)))
                    {
                        return Ok(Vec::new());
                    }
                    candidates.push(crate::mark_of_the_web::Candidate::new(
                        std::path::Path::new(&directory).join(path),
                        version,
                    ));
                }
                return Ok(candidates);
            }
        }
        let encoded = raw
            .strip_prefix("ready:")
            .ok_or_else(|| DbError::InvalidConfig("invalid source receipt".into()))?;
        let delivery: ReadyDelivery =
            serde_json::from_str(encoded).map_err(std::io::Error::other)?;
        if delivery.task != task
            || delivery.run != run
            || delivery.directory != directory
            || delivery.name != name
            || delivery.audio_name != audio_name
            || !crate::intercept::patch::valid_file_name(&name)
            || delivery.audio.is_some() == audio_name.is_empty()
            || (!audio_name.is_empty() && !crate::intercept::patch::valid_file_name(&audio_name))
        {
            return Err(DbError::InvalidConfig("stale source receipt".into()));
        }
        let root = std::path::Path::new(&directory);
        let mut members = Vec::with_capacity(1 + usize::from(delivery.audio.is_some()));
        members.push(crate::mark_of_the_web::Candidate::new(
            root.join(name),
            delivery.primary,
        ));
        if let Some(version) = delivery.audio {
            members.push(crate::mark_of_the_web::Candidate::new(
                root.join(audio_name),
                version,
            ));
        }
        Ok(members)
    }

    pub(crate) async fn recover_delivery(&self, task: &str) -> Result<bool, DbError> {
        if self.run.is_some() {
            return Err(sqlx::Error::RowNotFound.into());
        }
        Ok(self.commit_delivery(task).await?.is_some())
    }

    pub(super) async fn commit_delivery(&self, task: &str) -> Result<Option<i64>, DbError> {
        let worker = self.run_nonce(task)?;
        let (raw, revision): (String, i64) = sqlx::query_as(
            "SELECT finalize_receipt,result_revision FROM tasks WHERE id=$1 AND worker_nonce=$2",
        )
        .bind(task)
        .bind(worker)
        .fetch_one(self.pool())
        .await?;
        let Some(encoded) = raw.strip_prefix("ready:") else {
            return Ok(None);
        };
        let delivery: ReadyDelivery =
            serde_json::from_str(encoded).map_err(std::io::Error::other)?;
        if delivery.task != task {
            return Err(DbError::InvalidConfig("foreign delivery".into()));
        }
        let total = delivery.verify().await?;
        let completion = FinalCompletion {
            task,
            worker,
            run: &delivery.run,
            directory: &delivery.directory,
            name: &delivery.name,
            revision: revision.checked_add(1).ok_or(sqlx::Error::RowNotFound)?,
            total,
            receipt: &raw,
        };
        let mut write = self.durable_storage_write().await?;
        let result = async {
            let mut tx = write.begin().await?;
            // Startup may normalize implicit membership and park a running task. Each
            // observed transition consumes exactly one revision; edits consume another.
            sqlx::query("UPDATE tasks SET status=3,error_message='',completed_at=$1,downloaded_bytes=$2,total_bytes=$2,
            offline_failure_audio=0,source_mark_receipt=finalize_receipt,finalize_receipt='' WHERE id=$3 AND worker_nonce=$13 AND run_nonce=$4
            AND ($13='' OR run_nonce=$13) AND result_revision=$14
            AND (status=$10 OR ($13='' AND status=2 AND $10 IN (0,1,5)))
            AND (queue_id=$11 OR ($13='' AND $11='' AND queue_id=$12))
            AND request_revision=CAST($5 AS BIGINT) + CASE WHEN status<>$10 THEN 1 ELSE 0 END
                + CASE WHEN queue_id<>$11 THEN 1 ELSE 0 END
            AND save_dir=$6 AND file_name=$7 AND audio_output_name=$8
            AND finalize_receipt=$9 AND status<>3 AND NOT EXISTS (SELECT 1 FROM output_publications WHERE task_id=$3)
            RETURNING id")
            .bind(super::chrono_now()).bind(total).bind(task).bind(&delivery.run).bind(delivery.request)
            .bind(&delivery.directory).bind(&delivery.name).bind(&delivery.audio_name).bind(&raw)
            .bind(delivery.status).bind(&delivery.queue).bind(super::MAIN_QUEUE_ID).bind(worker)
            .bind(revision).fetch_one(&mut *tx).await?;
            completion.verify(&mut tx).await?;
            Ok(tx.commit().await)
        }
        .await;
        let commit = match result {
            Ok(commit) => commit,
            Err(error) => return write.finish(Err(error)).await,
        };
        completion.finish(self, write, commit).await?;
        Ok(Some(total))
    }
}
impl Db {
    pub(crate) async fn has_finalize_receipt(&self, task: &str) -> Result<bool, DbError> {
        let pending: i32 = sqlx::query_scalar(
            "SELECT CASE WHEN finalize_receipt='' THEN 0 ELSE 1 END FROM tasks WHERE id=$1",
        )
        .bind(task)
        .fetch_one(self.pool())
        .await?;
        Ok(pending != 0)
    }

    // A crash after this commit cannot authorize another execution of the same hook.
    pub(crate) async fn transition_finalize(
        &self,
        task: &str,
        dir: &str,
        name: &str,
        previous: &str,
        next: &str,
    ) -> Result<(), DbError> {
        let nonce = self.run_nonce(task)?;
        let mut write = self.durable_storage_write().await?;
        let mut tx = write.begin().await?;
        let result = sqlx::query(
            "UPDATE tasks SET finalize_receipt=$1 WHERE id=$2 AND worker_nonce=$3
            AND save_dir=$4 AND file_name=$5 AND finalize_receipt=$6
            AND NOT EXISTS (SELECT 1 FROM output_publications WHERE task_id=$2) RETURNING id",
        )
        .bind(next)
        .bind(task)
        .bind(nonce)
        .bind(dir)
        .bind(name)
        .bind(previous)
        .fetch_one(&mut *tx)
        .await;
        let result = match result {
            Ok(_) => {
                sqlx::query(
                    "SELECT 1 FROM tasks WHERE id=$1 AND worker_nonce=$2 AND save_dir=$3
                 AND file_name=$4 AND finalize_receipt=$5",
                )
                .bind(task)
                .bind(nonce)
                .bind(dir)
                .bind(name)
                .bind(next)
                .fetch_one(&mut *tx)
                .await
            }
            Err(error) => Err(error),
        };
        if let Err(error) = result {
            let rollback = tx.rollback().await;
            write.finish(rollback).await?;
            return Err(error.into());
        }
        let result = tx.commit().await;
        write.finish(result).await
    }

    // A rejected statement is not a commit failure: only the former allows rollback
    // on disk. Lost commit acknowledgement must leave the published path intact.
    pub(crate) async fn commit_category_location(
        &self,
        task: &str,
        source: &std::path::Path,
        dir: &str,
        name: &str,
    ) -> Result<Option<DbError>, DbError> {
        let nonce = self.run_nonce(task)?;
        let mut write = self.durable_storage_write().await?;
        let mut tx = write.begin().await?;
        let previous: Result<(String, String), _> =
            sqlx::query_as("SELECT save_dir,file_name FROM tasks WHERE id=$1 AND worker_nonce=$2")
                .bind(task)
                .bind(nonce)
                .fetch_one(&mut *tx)
                .await;
        let (old_dir, old_name) = match previous {
            Ok(binding) => binding,
            Err(error) => {
                let rollback = tx.rollback().await;
                write.finish(rollback).await?;
                return Err(error.into());
            }
        };
        // Browser handoffs originate outside the task's planned output directory.
        if !nonce.is_empty() && std::path::Path::new(&old_dir).join(&old_name) != source {
            let rollback = tx.rollback().await;
            write.finish(rollback).await?;
            return Err(sqlx::Error::RowNotFound.into());
        }
        let result: Result<(), sqlx::Error> = async {
            sqlx::query("UPDATE tasks SET save_dir=$1,file_name=$2 WHERE id=$3
                AND worker_nonce=$4 AND save_dir=$5 AND file_name=$6
                AND NOT EXISTS (SELECT 1 FROM output_publications WHERE task_id=$3) RETURNING id")
                .bind(dir).bind(name).bind(task).bind(nonce).bind(&old_dir).bind(&old_name)
                .fetch_one(&mut *tx).await?;
            sqlx::query("SELECT 1 FROM tasks WHERE id=$1 AND worker_nonce=$2 AND save_dir=$3 AND file_name=$4")
                .bind(task).bind(nonce).bind(dir).bind(name).fetch_one(&mut *tx).await?;
            Ok(())
        }.await;
        if let Err(error) = result {
            let rollback = tx.rollback().await;
            write.finish(rollback).await?;
            sqlx::query("SELECT 1 FROM tasks WHERE id=$1 AND worker_nonce=$2 AND save_dir=$3 AND file_name=$4")
                .bind(task).bind(nonce).bind(&old_dir).bind(&old_name).fetch_one(self.pool()).await?;
            return Ok(Some(error.into()));
        }
        let result = tx.commit().await;
        write.finish(result).await?;
        Ok(None)
    }

    // Ignoring a plugin error is safe only if the original binding is still authoritative.
    pub(crate) async fn require_uncontested_output(
        &self,
        task: &str,
        dir: &str,
        name: &str,
    ) -> Result<(), DbError> {
        sqlx::query("SELECT 1 FROM tasks WHERE id=$1 AND save_dir=$2 AND file_name=$3
            AND worker_nonce=$4 AND NOT EXISTS (SELECT 1 FROM output_publications WHERE task_id=$1)")
            .bind(task).bind(dir).bind(name).bind(self.run_nonce(task)?)
            .fetch_one(self.pool()).await?;
        Ok(())
    }

    pub(crate) async fn pending_publications(
        &self,
    ) -> Result<Vec<(PublicationId, String, String, String)>, DbError> {
        let rows: Vec<(String,String,String,String)> = sqlx::query_as(
            "SELECT operation, old_dir, old_name, manifest FROM output_publications ORDER BY operation"
        ).fetch_all(self.pool()).await?;
        Ok(rows
            .into_iter()
            .map(|(op, dir, name, manifest)| (PublicationId(op), dir, name, manifest))
            .collect())
    }

    // SQLite takes the writer lock at BEGIN IMMEDIATE. On PostgreSQL the
    // publication lookup must run in a fresh snapshot after acquiring the row.
    pub(super) async fn lock_publication_task(
        &self,
        tx: &mut Transaction<'_, Any>,
        task: &str,
    ) -> Result<(), sqlx::Error> {
        if self.backend == super::Backend::Postgres {
            sqlx::query("SELECT id FROM tasks WHERE id=$1 FOR UPDATE")
                .bind(task)
                .fetch_one(&mut **tx)
                .await?;
        }
        Ok(())
    }

    pub(crate) async fn advance_copy_manifest(
        &self,
        op: &PublicationId,
        task: &str,
        before: &str,
        after: &str,
    ) -> Result<(), DbError> {
        let nonce = self.run_nonce(task)?;
        let mut write = self.durable_storage_write().await?;
        let mut tx = write.begin().await?;
        let result = sqlx::query(
            "UPDATE output_publications SET manifest=$1
             WHERE operation=$2 AND task_id=$3 AND worker_nonce=$4 AND manifest=$5 AND committed=0
             AND EXISTS (SELECT 1 FROM tasks WHERE id=$3 AND worker_nonce=$4
                AND result_revision=output_publications.old_revision
                AND request_revision=output_publications.old_request)
             RETURNING operation",
        )
        .bind(after)
        .bind(op.key())
        .bind(task)
        .bind(nonce)
        .bind(before)
        .fetch_one(&mut *tx)
        .await;
        if let Err(error) = result {
            let rollback = tx.rollback().await;
            write.finish(rollback).await?;
            return Err(error.into());
        }
        let result = tx.commit().await;
        write.finish(result).await
    }

    pub(crate) async fn prepare_publication(
        &self,
        op: &PublicationId,
        task: &str,
        dir: &str,
        name: &str,
        manifest: &str,
    ) -> Result<(), DbError> {
        let nonce = self.run_nonce(task)?;
        let mut write = self.durable_storage_write().await?;
        let mut tx = write.begin().await?;
        if let Err(error) = self.lock_publication_task(&mut tx, task).await {
            let rollback = tx.rollback().await;
            write.finish(rollback).await?;
            return Err(error.into());
        }
        let result = sqlx::query(
            "INSERT INTO output_publications
            (operation, task_id, worker_nonce, old_dir, old_name, old_revision, old_request, manifest)
            SELECT $1,id,worker_nonce,save_dir,file_name,result_revision,request_revision,$2 FROM tasks
            WHERE id=$3 AND worker_nonce=$4 AND save_dir=$5 AND file_name=$6
            RETURNING operation",
        )
        .bind(op.key())
        .bind(manifest)
        .bind(task)
        .bind(nonce)
        .bind(dir)
        .bind(name)
        .fetch_one(&mut *tx)
        .await;
        if let Err(error) = result {
            let rollback = tx.rollback().await;
            write.finish(rollback).await?;
            return Err(error.into());
        }
        let result = tx.commit().await;
        write.finish(result).await
    }

    #[cfg(test)]
    pub(crate) async fn decide_plugin_output(
        &self,
        op: &PublicationId,
        task: &str,
        name: &str,
        bytes: i64,
    ) -> Result<(), DbError> {
        let receipt: String = sqlx::query_scalar("SELECT finalize_receipt FROM tasks WHERE id=$1")
            .bind(task)
            .fetch_one(&self.pool)
            .await?;
        let manifest: String =
            sqlx::query_scalar("SELECT manifest FROM output_publications WHERE operation=$1")
                .bind(op.key())
                .fetch_one(&self.pool)
                .await?;
        self.consume_plugin_return(op, task, name, bytes, &receipt, &manifest)
            .await
    }

    pub(crate) async fn plugin_origin(
        &self,
        op: &PublicationId,
        task: &str,
        receipt: &str,
        manifest: &str,
    ) -> Result<(String, i64), DbError> {
        Ok(sqlx::query_as(
            "SELECT p.worker_nonce,p.old_revision FROM output_publications p JOIN tasks t ON p.task_id=t.id
             WHERE p.operation=$1 AND t.id=$2 AND t.worker_nonce=$3 AND p.worker_nonce=t.worker_nonce
             AND t.finalize_receipt=$4 AND p.manifest=$5 AND p.committed=0 AND t.file_name=p.old_name
             AND t.save_dir=p.old_dir AND t.result_revision=p.old_revision AND t.request_revision=p.old_request
             AND t.exists_decision NOT IN ('skip','sha256-reuse')",
        ).bind(op.key()).bind(task).bind(self.run_nonce(task)?).bind(receipt).bind(manifest)
        .fetch_one(&self.pool).await?)
    }

    pub(crate) async fn consume_plugin_return(
        &self,
        op: &PublicationId,
        task: &str,
        name: &str,
        bytes: i64,
        receipt: &str,
        manifest: &str,
    ) -> Result<(), DbError> {
        let nonce = self.run_nonce(task)?;
        let mut write = self.durable_storage_write().await?;
        let mut tx = write.begin().await?;
        let result = async {
            op.commit_direction(&mut tx, task, nonce).await?;
            sqlx::query("UPDATE tasks SET file_name=$1, total_bytes=$2, file_hash='', name_inferred=0,
                result_revision=result_revision+1 WHERE id=$3 AND worker_nonce=$4 AND file_missing=0
                AND finalize_receipt=$6 AND exists_decision NOT IN ('skip','sha256-reuse')
                AND EXISTS (SELECT 1 FROM output_publications p WHERE p.operation=$5 AND p.committed=1 AND p.manifest=$7
                    AND p.task_id=tasks.id AND p.old_name=tasks.file_name AND p.old_dir=tasks.save_dir
                    AND p.old_revision=tasks.result_revision AND p.old_request=tasks.request_revision)
                AND NOT EXISTS (SELECT 1 FROM tasks other WHERE other.save_dir=tasks.save_dir
                    AND other.file_missing NOT IN (2,4) AND (other.file_name=$1 OR other.audio_output_name=$1
                    OR other.audio_partial_name=$1 OR other.http_partial_name=$1 OR EXISTS
                    (SELECT 1 FROM task_artifacts a WHERE a.task_id=other.id AND a.file_name=$1))) RETURNING id")
                .bind(name).bind(bytes).bind(task).bind(nonce).bind(op.key()).bind(receipt).bind(manifest).fetch_one(&mut *tx).await?;
            sqlx::query("SELECT 1 FROM tasks t JOIN output_publications p ON p.task_id=t.id
                WHERE t.id=$1 AND t.worker_nonce=$2 AND t.file_name=$3 AND t.total_bytes=$4
                AND t.file_hash='' AND t.name_inferred=0 AND t.save_dir=p.old_dir
                AND t.result_revision=p.old_revision+1 AND t.request_revision=p.old_request
                AND p.operation=$5 AND p.committed=1 AND t.finalize_receipt=$6 AND p.manifest=$7")
                .bind(task).bind(nonce).bind(name).bind(bytes).bind(op.key()).bind(receipt).bind(manifest).fetch_one(&mut *tx).await
        }.await;
        if let Err(error) = result {
            let rollback = tx.rollback().await;
            write.finish(rollback).await?;
            return Err(error.into());
        }
        let result = tx.commit().await;
        write.finish(result).await
    }

    // Raw tracks change a checkpoint, never the aggregate size or completion state.
    pub(crate) async fn decide_track(
        &self,
        op: &PublicationId,
        task: &str,
        name: &str,
        partial: &str,
        checkpoint: Option<&str>,
    ) -> Result<(), DbError> {
        let nonce = self.run_nonce(task)?;
        let mut write = self.durable_storage_write().await?;
        let mut tx = write.begin().await?;
        let result: Result<(), DbError> = async {
            op.commit_direction(&mut tx, task, nonce).await?;
            let video = checkpoint.is_some();
            sqlx::query("UPDATE tasks SET file_name=CASE WHEN $1 THEN $2 ELSE file_name END,
                audio_partial_name=CASE WHEN $1 THEN audio_partial_name ELSE '' END,
                audio_partial_version=CASE WHEN $1 THEN audio_partial_version ELSE '' END,
                audio_output_name=CASE WHEN $1 THEN audio_output_name ELSE $2 END,
                result_revision=result_revision+1
                WHERE id=$3 AND worker_nonce=$4 AND file_missing<>3
                AND ($1 OR (audio_partial_name=$5 AND audio_output_name=''))
                AND EXISTS (SELECT 1 FROM output_publications p WHERE p.operation=$6
                    AND p.task_id=tasks.id AND p.old_name=tasks.file_name AND p.old_dir=tasks.save_dir
                    AND p.old_revision=tasks.result_revision AND p.old_request=tasks.request_revision)
                RETURNING id")
                .bind(video).bind(name).bind(task).bind(nonce).bind(partial).bind(op.key())
                .fetch_one(&mut *tx).await?;
            if let Some(value) = checkpoint {
                Self::write_dash_video_checkpoint(&mut tx, task, value).await?;
            }
            Ok(())
        }.await;
        if let Err(error) = result {
            let rollback = tx.rollback().await;
            write.finish(rollback).await?;
            return Err(error);
        }
        let result = tx.commit().await;
        write.finish(result).await
    }

    pub(crate) async fn track_direction(
        &self,
        op: &PublicationId,
        name: &str,
        video: bool,
    ) -> Result<bool, DbError> {
        let committed = self.publication_direction(op).await?;
        sqlx::query("SELECT 1 FROM output_publications p JOIN tasks t ON t.id=p.task_id
            WHERE p.operation=$1 AND p.committed=$2 AND t.save_dir=p.old_dir
            AND t.request_revision=p.old_request AND t.result_revision=p.old_revision+p.committed
            AND ((p.committed=0 AND t.file_name=p.old_name) OR
                 (p.committed=1 AND (($3 AND t.file_name=$4 AND EXISTS
                   (SELECT 1 FROM config WHERE key='hls_resume_' || t.id))
                  OR (NOT $3 AND t.file_name=p.old_name AND t.audio_output_name=$4 AND t.audio_partial_name=''))))")
            .bind(op.key()).bind(i32::from(committed)).bind(video).bind(name)
            .fetch_one(self.pool()).await?;
        Ok(committed)
    }

    // A cursor belongs to the writer that flushed the packet. Neither a late
    // writer nor a stale track snapshot may replace its successor's watermark.
    pub(crate) async fn recording_checkpoint(
        &self,
        key: &str,
        previous: Option<&str>,
        value: &str,
    ) -> Result<(), DbError> {
        if !key.starts_with("hls_resume_") && !key.starts_with("hls_audio_resume_") {
            return Err(DbError::InvalidConfig("invalid recording cursor".into()));
        }
        let mut write = self.durable_storage_write().await?;
        let result = async {
            let mut tx = write.begin().await?;
            self.lock_run_config(&mut tx, key).await?;
            let query = match previous {
                Some(old) => sqlx::query(
                    "UPDATE config SET value=$2 WHERE key=$1 AND value=$3 RETURNING key",
                )
                .bind(key)
                .bind(value)
                .bind(old),
                None => sqlx::query(
                    "INSERT INTO config (key,value) VALUES ($1,$2) ON CONFLICT (key) DO NOTHING RETURNING key",
                )
                .bind(key)
                .bind(value),
            };
            query.fetch_one(&mut *tx).await?;
            sqlx::query("SELECT 1 FROM config WHERE key=$1 AND value=$2")
                .bind(key)
                .bind(value)
                .fetch_one(&mut *tx)
                .await?;
            tx.commit().await
        }
        .await;
        write.finish(result).await
    }

    pub(crate) async fn decide_recording(
        &self,
        op: &PublicationId,
        task: &str,
        video: &str,
        bytes: i64,
        audio: Option<(&str, &str)>,
        checkpoint: Option<&str>,
    ) -> Result<(), DbError> {
        let nonce = self.run_nonce(task)?;
        let mut write = self.durable_storage_write().await?;
        let mut tx = write.begin().await?;
        let result = async {
            op.commit_direction(&mut tx,task,nonce).await?;
            let (partial,sidecar) = audio.unwrap_or_default();
            sqlx::query("UPDATE tasks SET file_name=$1,total_bytes=$2,file_hash='',name_inferred=0,
                audio_partial_name='',audio_partial_version='',audio_output_name=$3,result_revision=result_revision+1
                WHERE id=$4 AND worker_nonce=$5 AND audio_partial_name=$6 AND audio_output_name='' AND file_missing<>3
                AND EXISTS (SELECT 1 FROM output_publications p WHERE p.operation=$7 AND p.task_id=tasks.id
                AND p.old_name=tasks.file_name AND p.old_dir=tasks.save_dir AND p.old_revision=tasks.result_revision
                AND p.old_request=tasks.request_revision AND p.committed=1) RETURNING id")
                .bind(video).bind(bytes).bind(sidecar).bind(task).bind(nonce).bind(partial).bind(op.key())
                .fetch_one(&mut *tx).await?;
            if !sidecar.is_empty() {
                sqlx::query("INSERT INTO task_artifacts (task_id,file_name) VALUES ($1,$2) RETURNING file_name")
                    .bind(task).bind(sidecar).fetch_one(&mut *tx).await?;
            }
            let primary = format!("hls_resume_{task}");
            let secondary = format!("hls_audio_resume_{task}");
            if let Some(expected)=checkpoint {
                sqlx::query("DELETE FROM config WHERE key=$1 AND value=$2 RETURNING key")
                    .bind(&primary).bind(expected).fetch_one(&mut *tx).await?;
            }
            sqlx::query("DELETE FROM config WHERE key=$1").bind(&secondary).execute(&mut *tx).await?;
            sqlx::query("SELECT 1 FROM tasks t JOIN output_publications p ON p.task_id=t.id
                WHERE t.id=$1 AND t.worker_nonce=$2 AND t.file_name=$3 AND t.total_bytes=$4
                AND t.audio_output_name=$5 AND t.audio_partial_name='' AND t.save_dir=p.old_dir
                AND p.operation=$6 AND p.committed=1 AND NOT EXISTS (SELECT 1 FROM config WHERE key IN ($7,$8))
                AND t.result_revision=p.old_revision+1 AND t.request_revision=p.old_request
                AND NOT EXISTS (SELECT 1 FROM task_artifacts WHERE task_id=$1 AND ($5='' OR file_name<>$5))
                AND ($5='' OR EXISTS (SELECT 1 FROM task_artifacts WHERE task_id=$1 AND file_name=$5))")
                .bind(task).bind(nonce).bind(video).bind(bytes).bind(sidecar).bind(op.key()).bind(primary).bind(secondary)
                .fetch_one(&mut *tx).await
        }.await;
        if let Err(error) = result {
            let rollback = tx.rollback().await;
            write.finish(rollback).await?;
            return Err(error.into());
        }
        let result = tx.commit().await;
        write.finish(result).await
    }
    pub(crate) async fn publication_direction(&self, op: &PublicationId) -> Result<bool, DbError> {
        // A plain snapshot can observe the old direction while a PostgreSQL commit is in flight.
        let direction: i32 = sqlx::query_scalar("UPDATE output_publications SET committed=committed WHERE operation=$1 RETURNING committed")
            .bind(op.key()).fetch_one(self.pool()).await?;
        match direction {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(DbError::InvalidConfig(
                "invalid publication direction".into(),
            )),
        }
    }

    pub(crate) async fn recovery_direction(
        &self,
        op: &PublicationId,
        name: &str,
        bytes: i64,
        sidecar: Option<&str>,
    ) -> Result<bool, DbError> {
        let committed = self.publication_direction(op).await?;
        // A valid journal and matching files do not establish that this is still
        // the task's binding. Never retire either side under a different revision.
        sqlx::query("SELECT 1 FROM output_publications p JOIN tasks t ON t.id=p.task_id
            WHERE p.operation=$1 AND p.committed=$2 AND t.save_dir=p.old_dir
            AND t.request_revision=p.old_request AND t.result_revision=p.old_revision+p.committed
            AND ((p.committed=0 AND t.file_name=p.old_name) OR
                 (p.committed=1 AND t.file_name=$3 AND t.total_bytes=$4
                  AND (CAST($5 AS TEXT) IS NULL OR (t.audio_output_name=$5 AND t.audio_partial_name=''
                       AND NOT EXISTS (SELECT 1 FROM task_artifacts a
                            WHERE a.task_id=t.id AND ($5='' OR a.file_name<>$5))
                       AND ($5='' OR EXISTS (SELECT 1 FROM task_artifacts a
                            WHERE a.task_id=t.id AND a.file_name=$5))))))")
            .bind(op.key()).bind(i32::from(committed)).bind(name).bind(bytes).bind(sidecar)
            .fetch_one(self.pool()).await?;
        Ok(committed)
    }

    pub(crate) async fn retire_publication(
        &self,
        op: &PublicationId,
        committed: bool,
    ) -> Result<(), DbError> {
        let mut write = self.durable_storage_write().await?;
        let mut tx = write.begin().await?;
        let result = sqlx::query("DELETE FROM output_publications WHERE operation=$1 AND committed=$2 RETURNING operation")
            .bind(op.key()).bind(i32::from(committed)).fetch_one(&mut *tx).await;
        if let Err(error) = result {
            let rollback = tx.rollback().await;
            write.finish(rollback).await?;
            return Err(error.into());
        }
        let result = tx.commit().await;
        write.finish(result).await
    }
}
