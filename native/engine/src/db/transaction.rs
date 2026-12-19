use super::{Backend, ConfigPatchError, Db, DbError, MAIN_QUEUE_ID, QueueOrderScope};
use sqlx::{Any, Row, Transaction};
use std::collections::{HashMap, HashSet};

pub(crate) struct QueueDeletion {
    pub(crate) members: Vec<String>,
    pub(crate) config: Option<HashMap<String, String>>,
}

struct Receipt<'a> {
    operation: String,
    queue: &'a str,
    members: String,
    revision: String,
}

impl Receipt<'_> {
    async fn verify(&self, tx: &mut Transaction<'_, Any>) -> Result<(), sqlx::Error> {
        sqlx::query("SELECT 1 FROM queue_deletion_receipts WHERE operation_id=$1 AND queue_id=$2 AND members=$3 AND config_revision=$4")
            .bind(&self.operation).bind(self.queue).bind(&self.members).bind(&self.revision)
            .fetch_one(&mut **tx).await?;
        Ok(())
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct HistoryRetention {
    pub(crate) dir: String,
    pub(crate) main: String,
    pub(crate) audio: String,
    pub(crate) checkpoints: Vec<(String, String)>,
    pub(crate) tracks: Vec<(String, String)>,
}

const TRACK_KEYS: &str = "SELECT key,value FROM config WHERE key IN (
    'hls_resume_' || $1, 'hls_audio_resume_' || $1, 'hls_filter_' || $1,
    'hls_audio_filter_' || $1) ORDER BY key";

impl HistoryRetention {
    async fn deposit(
        &self,
        tx: &mut Transaction<'_, Any>,
        task: &str,
        operation: &str,
    ) -> Result<(), DbError> {
        let snapshot: Vec<(String, String)> = sqlx::query_as(TRACK_KEYS)
            .bind(task)
            .fetch_all(&mut **tx)
            .await?;
        if snapshot != self.checkpoints || snapshot.is_empty() || self.tracks.is_empty() {
            return Err(DbError::InvalidConfig("history checkpoint changed".into()));
        }
        sqlx::query(
            "SELECT 1 FROM tasks WHERE id=$1 AND status=4 AND save_dir=$2 AND file_name=$3
            AND audio_partial_name=$4 AND audio_output_name='' AND http_partial_name=''
            AND audio_partial_version='' AND NOT EXISTS (SELECT 1 FROM config WHERE key=$5)",
        )
        .bind(task)
        .bind(&self.dir)
        .bind(&self.main)
        .bind(&self.audio)
        .bind(format!(
            "{}{task}",
            crate::media_output::SCRATCH_RECEIPT_PREFIX
        ))
        .fetch_one(&mut **tx)
        .await?;
        Db::invalidate_removal_view(tx).await?;
        sqlx::query(
            "INSERT INTO shared_cleanup_batches(operation_id,deleted_tasks,member_count)
            VALUES($1,$2,$3) RETURNING operation_id",
        )
        .bind(operation)
        .bind(serde_json::to_string(&[task]).map_err(std::io::Error::other)?)
        .bind(self.tracks.len() as i64)
        .fetch_one(&mut **tx)
        .await?;
        for (name, evidence) in &self.tracks {
            sqlx::query("INSERT INTO shared_cleanup_members(operation_id,member_id,save_dir,name,evidence,phase,revision)
                VALUES($1,$2,$3,$4,$5,'retained',0) RETURNING member_id")
                .bind(operation).bind(uuid::Uuid::new_v4().to_string()).bind(&self.dir).bind(name)
                .bind(evidence).fetch_one(&mut **tx).await?;
        }
        for (key, value) in &snapshot {
            sqlx::query("INSERT INTO history_retained_checkpoints(operation_id,key,value) VALUES($1,$2,$3) RETURNING key")
                .bind(operation).bind(key).bind(value).fetch_one(&mut **tx).await?;
            sqlx::query("DELETE FROM config WHERE key=$1 AND value=$2 RETURNING key")
                .bind(key)
                .bind(value)
                .fetch_one(&mut **tx)
                .await?;
        }
        Ok(())
    }
}

// A decision survives deletion of the task and is never keyed just by its ID.
// Only the transaction that acquired the key may turn its private rejection
// into a success. A reconciler can insert a rejection, never perform a delete.
struct HistoryRemoval<'a> {
    operation: String,
    missing: bool,
    intent: String,
    task: &'a str,
    status: i32,
    revision: i64,
}

impl HistoryRemoval<'_> {
    async fn reserve(&self, tx: &mut Transaction<'_, Any>) -> Result<bool, sqlx::Error> {
        Ok(sqlx::query("INSERT INTO history_removal_decisions(operation_id,task_id,status,result_revision,intent,decision)
            VALUES($1,$2,$3,$4,$5,'rejected') ON CONFLICT(operation_id) DO NOTHING RETURNING operation_id")
            .bind(&self.operation).bind(self.task).bind(self.status).bind(self.revision).bind(&self.intent)
            .fetch_optional(&mut **tx).await?.is_some())
    }

    async fn read(
        &self,
        tx: &mut Transaction<'_, Any>,
    ) -> Result<Option<Vec<String>>, sqlx::Error> {
        let value: String = sqlx::query_scalar(
            "SELECT decision FROM history_removal_decisions
            WHERE operation_id=$1 AND task_id=$2 AND status=$3 AND result_revision=$4 AND intent=$5",
        )
        .bind(&self.operation)
        .bind(self.task)
        .bind(self.status)
        .bind(self.revision)
        .bind(&self.intent)
        .fetch_one(&mut **tx)
        .await?;
        if value == "rejected" {
            return Ok(None);
        }
        serde_json::from_str(&value)
            .map(Some)
            .map_err(|e| sqlx::Error::Decode(Box::new(e)))
    }

    async fn apply(
        &self,
        db: &Db,
        tx: &mut Transaction<'_, Any>,
        retained: Option<&HistoryRetention>,
    ) -> Result<Vec<String>, DbError> {
        if !self.reserve(tx).await? {
            return self
                .read(tx)
                .await?
                .ok_or_else(|| sqlx::Error::RowNotFound.into());
        }
        if db.backend == Backend::Postgres {
            sqlx::query(
                "LOCK TABLE tasks, config, rss_items, task_segments, torrent_files, task_artifacts
                 IN SHARE ROW EXCLUSIVE MODE",
            )
            .execute(&mut **tx)
            .await?;
        }
        if self.missing {
            let artifacts: String = sqlx::query_scalar("SELECT o.artifacts FROM tasks t JOIN missing_candidates m ON t.id=m.task_id
                JOIN delivery_observations o ON o.task_id=t.id AND o.result_revision=t.result_revision
                AND o.request_revision=t.request_revision AND o.all_absent=1 AND o.evidence=m.parents
                AND o.audio=t.audio_output_name AND o.source=t.source_mark_receipt
                JOIN missing_policy p ON p.slot=1 AND p.revision=m.policy_revision
                WHERE t.id=$1 AND m.operation_id=$2 AND t.file_missing=1 AND t.file_clear_receipt=''
                AND t.request_revision=m.request_revision AND t.result_revision=m.result_revision
                AND t.save_dir=m.save_dir AND t.file_name=m.file_name
                AND t.is_directory=0 AND NOT EXISTS (SELECT 1 FROM removal_plans WHERE task_id=$1)
                AND EXISTS (SELECT 1 FROM config WHERE key='file_missing_action' AND value='delete')")
                .bind(self.task).bind(&self.operation).fetch_one(&mut **tx).await?;
            let mut current: Vec<String> =
                sqlx::query_scalar("SELECT file_name FROM task_artifacts WHERE task_id=$1")
                    .bind(self.task)
                    .fetch_all(&mut **tx)
                    .await?;
            current.sort_unstable();
            if serde_json::to_string(&current).map_err(std::io::Error::other)? != artifacts {
                return Err(sqlx::Error::RowNotFound.into());
            }
        }
        if let Some(plan) = retained {
            plan.deposit(tx, self.task, &self.operation).await?;
        }
        sqlx::query(
            "SELECT 1 FROM tasks WHERE id=$1 AND status=$2 AND status IN (3,4)
            AND result_revision=$3 AND seeding_status NOT IN (1,8) AND file_missing NOT IN (2,4)
            AND worker_nonce='' AND finalize_receipt='' AND adoption_receipt='' AND ($6=1 OR source_mark_receipt='')
            AND NOT EXISTS (SELECT 1 FROM output_publications WHERE task_id=$1)
            AND NOT EXISTS (SELECT 1 FROM ed2k_blocks WHERE task_id=$1)
            AND NOT EXISTS (SELECT 1 FROM ed2k_hashset WHERE task_id=$1)
            AND NOT EXISTS (SELECT 1 FROM task_segments WHERE task_id=$1)
            AND NOT EXISTS (SELECT 1 FROM torrent_files WHERE task_id=$1)
            AND ($6=1 OR NOT EXISTS (SELECT 1 FROM task_artifacts WHERE task_id=$1))
            AND NOT EXISTS (SELECT 1 FROM config WHERE key IN ($4,$5,
                'bt_completion_top_' || $1, 'bt_completion_flat_' || $1,
                'hls_resume_' || $1, 'hls_audio_resume_' || $1,
                'hls_filter_' || $1, 'hls_audio_filter_' || $1))",
        )
        .bind(self.task)
        .bind(self.status)
        .bind(self.revision)
        .bind(crate::task_edit::storage::MovePlan::journal_key(self.task))
        .bind(format!("{}{}", super::BT_MOVE_JOURNAL_PREFIX, self.task))
        .bind(i32::from(self.missing))
        .fetch_one(&mut **tx)
        .await?;
        Db::retain_record_scratch(tx, &[self.task], true).await?;
        if sqlx::query("SELECT 1 FROM config WHERE key=$1")
            .bind(format!(
                "{}{}",
                crate::media_output::SCRATCH_RECEIPT_PREFIX,
                self.task
            ))
            .fetch_optional(&mut **tx)
            .await?
            .is_some()
        {
            return Err(DbError::InvalidConfig(
                "scratch receipt still active".into(),
            ));
        }
        let sources = Db::delete_task_rows(
            tx,
            self.task,
            super::RSS_TASK_REMOVED,
            &self.operation,
            if self.missing { "missing" } else { "history" },
        )
        .await?;
        sqlx::query("UPDATE history_removal_decisions SET decision=$1 WHERE operation_id=$2 AND decision='rejected' RETURNING operation_id")
            .bind(serde_json::to_string(&sources).map_err(std::io::Error::other)?)
            .bind(&self.operation).fetch_one(&mut **tx).await?;
        if retained.is_some() {
            Db::verify_history_retention(tx, &self.operation).await?;
        }
        if self.read(tx).await?.as_ref() != Some(&sources) || sqlx::query(
            "SELECT 1 FROM tasks WHERE id=$1 UNION ALL SELECT 1 FROM rss_items WHERE task_id=$1
             UNION ALL SELECT 1 FROM task_segments WHERE task_id=$1
             UNION ALL SELECT 1 FROM torrent_files WHERE task_id=$1
             UNION ALL SELECT 1 FROM task_artifacts WHERE task_id=$1
             UNION ALL SELECT 1 FROM config WHERE key IN
                ('bt_completion_top_' || $1, 'bt_completion_flat_' || $1,
                 'hls_resume_' || $1, 'hls_audio_resume_' || $1, 'hls_filter_' || $1, 'hls_audio_filter_' || $1)
             LIMIT 1").bind(self.task).fetch_optional(&mut **tx).await?.is_some()
        {
            return Err(DbError::InvalidConfig("incomplete history removal".into()));
        }
        Ok(sources)
    }

    async fn reconcile(&self, db: &Db) -> Result<Option<Vec<String>>, DbError> {
        // The INSERT runs the connection's epoch fence even on conflicts.
        let mut write = db.durable_storage_write().await?;
        let result = async {
            let mut tx = write.begin().await?;
            // BEGIN IMMEDIATE is the SQLite barrier. On PG wait for the original
            // writer before reading from a fresh READ COMMITTED statement.
            if db.backend == Backend::Postgres {
                sqlx::query("LOCK TABLE history_removal_decisions IN SHARE ROW EXCLUSIVE MODE")
                    .execute(&mut *tx)
                    .await?;
            }
            let sealed = self.reserve(&mut tx).await?;
            let decision = self.read(&mut tx).await?;
            if sealed && decision.is_some() {
                return Err(sqlx::Error::Protocol(
                    "history rejection was overwritten".into(),
                ));
            }
            tx.commit().await?;
            Ok(decision)
        }
        .await;
        write.finish(result).await
    }
}

impl Db {
    pub(crate) async fn verify_history_retention(
        tx: &mut sqlx::AnyConnection,
        operation: &str,
    ) -> Result<(), DbError> {
        let intent: Option<String> = sqlx::query_scalar(
            "SELECT intent FROM history_removal_decisions WHERE operation_id=$1 AND decision<>'rejected'",
        )
        .bind(operation)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(intent) = intent else {
            // Non-history batches have no track checkpoints.
            if sqlx::query("SELECT 1 FROM history_retained_checkpoints WHERE operation_id=$1")
                .bind(operation)
                .fetch_optional(&mut *tx)
                .await?
                .is_some()
            {
                return Err(DbError::InvalidConfig(
                    "orphaned retained checkpoints".into(),
                ));
            }
            return Ok(());
        };
        let plan: HistoryRetention =
            serde_json::from_str(&intent).map_err(std::io::Error::other)?;
        let actual: Vec<(String, String)> = sqlx::query_as(
            "SELECT key,value FROM history_retained_checkpoints WHERE operation_id=$1 ORDER BY key",
        )
        .bind(operation)
        .fetch_all(&mut *tx)
        .await?;
        if actual != plan.checkpoints || actual.is_empty() {
            return Err(DbError::InvalidConfig(
                "retained history checkpoints changed".into(),
            ));
        }
        Ok(())
    }

    pub(crate) async fn history_tracks(
        &self,
        task: &str,
    ) -> Result<Vec<(String, String)>, DbError> {
        Ok(sqlx::query_as(TRACK_KEYS)
            .bind(task)
            .fetch_all(self.pool())
            .await?)
    }

    #[cfg(test)]
    pub(crate) async fn remove_task_result(
        &self,
        id: &str,
        status: i32,
        revision: i64,
        retained: Option<&HistoryRetention>,
    ) -> Result<Vec<String>, DbError> {
        self.remove_history_operation(
            uuid::Uuid::new_v4().to_string(),
            id,
            status,
            revision,
            retained,
        )
        .await
    }

    pub(crate) async fn remove_history_operation(
        &self,
        operation: String,
        id: &str,
        status: i32,
        revision: i64,
        retained: Option<&HistoryRetention>,
    ) -> Result<Vec<String>, DbError> {
        self.commit_history(
            HistoryRemoval {
                operation,
                missing: false,
                intent: serde_json::to_string(&retained).map_err(std::io::Error::other)?,
                task: id,
                status,
                revision,
            },
            retained,
        )
        .await
    }

    pub(crate) async fn resolve_history_result(
        &self,
        operation: &str,
        task: &str,
        status: i32,
        revision: i64,
        retained: Option<&HistoryRetention>,
    ) -> Result<Option<Vec<String>>, DbError> {
        HistoryRemoval {
            operation: operation.to_owned(),
            missing: false,
            intent: serde_json::to_string(&retained).map_err(std::io::Error::other)?,
            task,
            status,
            revision,
        }
        .reconcile(self)
        .await
    }

    pub(crate) async fn retire_missing(
        &self,
        task: &str,
        revision: i64,
        operation: String,
    ) -> Result<Vec<String>, DbError> {
        self.commit_history(
            HistoryRemoval {
                operation,
                missing: true,
                intent: "missing".into(),
                task,
                status: 3,
                revision,
            },
            None,
        )
        .await
    }

    async fn commit_history(
        &self,
        removal: HistoryRemoval<'_>,
        retained: Option<&HistoryRetention>,
    ) -> Result<Vec<String>, DbError> {
        let mut write = self.durable_storage_write().await?;
        let mut tx = write.begin().await?;
        let sources = match removal.apply(self, &mut tx, retained).await {
            Ok(result) => result,
            Err(error) => {
                let rollback = tx.rollback().await;
                write.finish(rollback).await?;
                return Err(error);
            }
        };
        let committed = tx.commit().await;
        write.finish(Ok(())).await?;
        if let Err(source) = committed {
            // Only the original pool and its still-live lease may arbitrate.
            let Some(lease) = &self.writer else {
                return Err(DbError::HistoryRemovalUnknown {
                    operation: removal.operation,
                    source,
                });
            };
            let guard = super::EngineWriteGuard {
                lease: lease.clone(),
            };
            let resolution = async {
                guard.verify_lease().await?;
                removal.reconcile(self).await
            }
            .await;
            match resolution {
                Ok(Some(recorded)) if recorded == sources => {}
                Ok(None) => return Err(source.into()),
                _ => {
                    tracing::warn!(%source, operation = %removal.operation, "history removal could not be confirmed");
                    return Err(DbError::HistoryRemovalUnknown {
                        operation: removal.operation,
                        source,
                    });
                }
            }
        }
        Ok(sources)
    }
}

type OrderSlot = (String, i32, i64);

async fn order_slots(
    tx: &mut Transaction<'_, Any>,
    queue: &str,
) -> Result<Vec<OrderSlot>, sqlx::Error> {
    sqlx::query_as("SELECT id, CAST(status AS INTEGER), CAST(queue_order AS BIGINT) FROM tasks WHERE queue_id=$1 ORDER BY queue_order, created_at, id")
        .bind(queue).fetch_all(&mut **tx).await
}

fn plan_order<'a>(
    slots: &'a [OrderSlot],
    ids: &'a [String],
    scope: QueueOrderScope,
) -> Result<Vec<(&'a str, i32, i64)>, DbError> {
    let invalid = || DbError::InvalidConfig("invalid or stale queue order".into());
    let selected: HashSet<_> = ids.iter().map(String::as_str).collect();
    if selected.len() != ids.len() || (scope == QueueOrderScope::Selected && ids.is_empty()) {
        return Err(invalid());
    }
    let mut incoming = ids.iter();
    let mut layout = Vec::with_capacity(slots.len());
    let mut changed = false;
    for (id, status, position) in slots {
        if !(0..=i64::from(i32::MAX)).contains(position) {
            return Err(invalid());
        }
        let next = if selected.contains(id.as_str()) {
            if *status != 0 {
                return Err(invalid());
            }
            incoming.next().ok_or_else(invalid)?
        } else {
            if *status == 0 && scope == QueueOrderScope::AllPending {
                return Err(invalid());
            }
            id
        };
        changed |= next != id;
        layout.push((next.as_str(), *status, *position));
    }
    if incoming.next().is_some() {
        return Err(invalid());
    }
    // Equal legacy ranks are ordered by creation time and ID, not by the
    // requested permutation. Only renumber when a real swap needs distinct ranks.
    if changed && slots.windows(2).any(|pair| pair[0].2 == pair[1].2) {
        for (index, slot) in layout.iter_mut().enumerate() {
            slot.2 = i64::from(i32::try_from(index + 1).map_err(|_| invalid())?);
        }
    }
    Ok(layout)
}

impl Db {
    pub(crate) async fn reorder_queue_tasks(
        &self,
        queue: &str,
        ids: &[String],
        scope: QueueOrderScope,
    ) -> Result<bool, DbError> {
        let mut tx = self.begin_write().await?;
        if self.backend == Backend::Postgres {
            sqlx::query("LOCK TABLE queues, tasks IN SHARE ROW EXCLUSIVE MODE")
                .execute(&mut *tx)
                .await?;
        }
        sqlx::query("SELECT 1 FROM queues WHERE id=$1")
            .bind(queue)
            .fetch_one(&mut *tx)
            .await?;
        let slots = order_slots(&mut tx, queue).await?;
        let layout = plan_order(&slots, ids, scope)?;
        let updates: Vec<_> = slots
            .iter()
            .zip(&layout)
            .filter(|(old, new)| old.0 != new.0 || old.2 != new.2)
            .map(|(_, new)| (new.0, new.2))
            .collect();
        if updates.is_empty() {
            tx.rollback().await?;
            return Ok(false);
        }
        let statement = match self.backend {
            Backend::Sqlite => "UPDATE tasks SET queue_order=plan.rank FROM
                (SELECT json_extract(value,'$[0]') AS member, json_extract(value,'$[1]') AS rank FROM json_each($1)) AS plan
                WHERE tasks.queue_id=$2 AND tasks.id=plan.member RETURNING id",
            Backend::Postgres => "UPDATE tasks SET queue_order=plan.rank FROM
                (SELECT value->>0 AS member, (value->>1)::integer AS rank FROM json_array_elements($1::text::json)) AS plan
                WHERE tasks.queue_id=$2 AND tasks.id=plan.member RETURNING tasks.id",
        };
        let written: Vec<String> = sqlx::query_scalar(statement)
            .bind(serde_json::to_string(&updates).map_err(std::io::Error::other)?)
            .bind(queue)
            .fetch_all(&mut *tx)
            .await?;
        let mut required: HashSet<_> = updates.iter().map(|(id, _)| *id).collect();
        if !written.iter().all(|id| required.remove(id.as_str()))
            || !required.is_empty()
            || !order_slots(&mut tx, queue)
                .await?
                .iter()
                .map(|(id, status, rank)| (id.as_str(), *status, *rank))
                .eq(layout)
        {
            return Err(DbError::InvalidConfig("incomplete queue reorder".into()));
        }
        tx.commit().await?;
        Ok(true)
    }

    pub(crate) async fn commit_queue_control(
        &self,
        queue: &str,
        revision: i64,
        start: bool,
        through: i64,
        members: &[String],
    ) -> Result<i64, DbError> {
        let next = revision
            .checked_add(1)
            .ok_or_else(|| DbError::InvalidConfig("queue revision overflow".into()))?;
        let pending = if start && !members.is_empty() {
            serde_json::to_string(members).map_err(std::io::Error::other)?
        } else {
            String::new()
        };
        let mut write = self.durable_storage_write().await?;
        let result = async {
            let mut tx = write.begin().await?;
            if self.backend == Backend::Postgres {
                sqlx::query("LOCK TABLE queues, tasks IN SHARE ROW EXCLUSIVE MODE").execute(&mut *tx).await?;
            }
            if start {
                let current: Vec<String> = sqlx::query_scalar("SELECT id FROM tasks WHERE queue_id=$1 AND status IN (0,2) ORDER BY queue_order, created_at, id")
                    .bind(queue).fetch_all(&mut *tx).await?;
                if current != members { return Err(sqlx::Error::RowNotFound); }
            }
            sqlx::query("UPDATE queues SET is_running=$1, schedule_through=$2, control_revision=$3, control_pending=$4
                WHERE id=$5 AND control_revision=$6 AND control_pending='' RETURNING id")
                .bind(i32::from(start)).bind(through).bind(next).bind(&pending).bind(queue).bind(revision)
                .fetch_one(&mut *tx).await?;
            sqlx::query("SELECT 1 FROM queues WHERE id=$1 AND is_running=$2 AND schedule_through=$3 AND control_revision=$4 AND control_pending=$5")
                .bind(queue).bind(i32::from(start)).bind(through).bind(next).bind(&pending).fetch_one(&mut *tx).await?;
            tx.commit().await
        }.await;
        write.finish(result).await?;
        Ok(next)
    }

    pub(crate) async fn finish_queue_control(
        &self,
        id: &str,
        revision: i64,
    ) -> Result<(), DbError> {
        let mut tx = self.begin_write().await?;
        sqlx::query(
            "UPDATE queues SET control_pending='' WHERE id=$1 AND control_revision=$2 AND control_pending<>'' RETURNING id",
        )
        .bind(id)
        .bind(revision)
        .fetch_one(&mut *tx)
        .await?;
        sqlx::query(
            "SELECT 1 FROM queues WHERE id=$1 AND control_revision=$2 AND control_pending=''",
        )
        .bind(id)
        .bind(revision)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    pub(crate) async fn install_queue_schedule(
        &self,
        queue: &crate::model::QueueInfo,
        revision: i64,
        through: i64,
    ) -> Result<i64, DbError> {
        let next = revision
            .checked_add(1)
            .ok_or_else(|| DbError::InvalidConfig("queue revision overflow".into()))?;
        let mut tx = self.begin_write().await?;
        sqlx::query("UPDATE queues SET schedule_enabled=$1, schedule_start=$2, schedule_stop=$3, schedule_days=$4,
            schedule_through=$5, control_revision=$6 WHERE id=$7 AND control_revision=$8 AND control_pending='' RETURNING id")
            .bind(i32::from(queue.schedule_enabled)).bind(&queue.schedule_start).bind(&queue.schedule_stop)
            .bind(queue.schedule_days).bind(through).bind(next).bind(&queue.queue_id).bind(revision)
            .fetch_one(&mut *tx).await?;
        sqlx::query("SELECT 1 FROM queues WHERE schedule_enabled=$1 AND schedule_start=$2 AND schedule_stop=$3 AND schedule_days=$4
            AND schedule_through=$5 AND control_revision=$6 AND id=$7 AND control_pending=''")
            .bind(i32::from(queue.schedule_enabled)).bind(&queue.schedule_start).bind(&queue.schedule_stop)
            .bind(queue.schedule_days).bind(through).bind(next).bind(&queue.queue_id)
            .fetch_one(&mut *tx).await?;
        tx.commit().await?;
        Ok(next)
    }

    // Lock even when the revision row has not been created yet.
    pub(super) async fn serialize_config(
        &self,
        tx: &mut Transaction<'_, Any>,
    ) -> Result<(), DbError> {
        if self.backend == Backend::Postgres {
            sqlx::query("LOCK TABLE config IN SHARE ROW EXCLUSIVE MODE")
                .execute(&mut **tx)
                .await?;
        }
        Ok(())
    }

    pub(crate) async fn delete_queue(&self, id: &str) -> Result<QueueDeletion, DbError> {
        if crate::model::is_builtin_queue(id) || id.is_empty() {
            return Err(DbError::InvalidConfig(
                "cannot delete built-in or unnamed queue".into(),
            ));
        }
        let mut write = self.durable_storage_write().await?;
        let mut tx = write.begin().await?;
        let prepared = self.prepare_queue_deletion(&mut tx, id).await;
        let (deletion, receipt) = match prepared {
            Ok(result) => result,
            Err(error) => {
                let rollback = tx.rollback().await;
                write.finish(rollback).await?;
                return Err(error);
            }
        };
        let committed = tx.commit().await;
        write.finish(Ok(())).await?;
        if let Err(error) = committed {
            tracing::warn!(%error, operation = %receipt.operation, "checking queue deletion outcome");
            self.confirm_queue_deletion(&receipt).await?;
        }
        Ok(deletion)
    }

    async fn confirm_queue_deletion(&self, receipt: &Receipt<'_>) -> Result<(), DbError> {
        let result = async {
            let mut tx = self.begin_write().await?;
            if self.backend == Backend::Postgres {
                sqlx::query("LOCK TABLE queue_deletion_receipts IN SHARE MODE")
                    .execute(&mut *tx)
                    .await?;
            }
            receipt.verify(&mut tx).await?;
            tx.rollback().await
        }
        .await;
        result.map_err(|source| DbError::QueueDeletionUnknown {
            operation: receipt.operation.clone(),
            source,
        })
    }

    async fn prepare_queue_deletion<'a>(
        &self,
        tx: &mut Transaction<'_, Any>,
        id: &'a str,
    ) -> Result<(QueueDeletion, Receipt<'a>), DbError> {
        if self.backend == Backend::Postgres {
            // Membership has no foreign key. Block concurrent inserts as well as updates.
            sqlx::query("LOCK TABLE queues, tasks IN SHARE ROW EXCLUSIVE MODE")
                .execute(&mut **tx)
                .await?;
        }
        self.serialize_config(tx).await?;
        sqlx::query("SELECT 1 FROM queues WHERE id=$1")
            .bind(MAIN_QUEUE_ID)
            .fetch_one(&mut **tx)
            .await?;
        let mut members: Vec<String> = sqlx::query_scalar("SELECT id FROM tasks WHERE queue_id=$1")
            .bind(id)
            .fetch_all(&mut **tx)
            .await?;
        let mut moved: Vec<String> = sqlx::query_scalar(
            "UPDATE tasks SET queue_id=$1, queue_order=0 WHERE queue_id=$2 RETURNING id",
        )
        .bind(MAIN_QUEUE_ID)
        .bind(id)
        .fetch_all(&mut **tx)
        .await?;
        members.sort_unstable();
        moved.sort_unstable();
        if moved != members {
            return Err(DbError::InvalidConfig("incomplete queue migration".into()));
        }
        sqlx::query("DELETE FROM queues WHERE id=$1 RETURNING id")
            .bind(id)
            .fetch_one(&mut **tx)
            .await?;
        let config = reset_default(tx, id).await?;
        let receipt = Receipt {
            operation: uuid::Uuid::new_v4().to_string(),
            queue: id,
            members: serde_json::to_string(&members).map_err(std::io::Error::other)?,
            revision: config
                .as_ref()
                .and_then(|c| c.get("daemon_config_revision"))
                .cloned()
                .unwrap_or_default(),
        };
        sqlx::query("INSERT INTO queue_deletion_receipts(operation_id,queue_id,members,config_revision) VALUES($1,$2,$3,$4)")
            .bind(&receipt.operation).bind(id).bind(&receipt.members).bind(&receipt.revision).execute(&mut **tx).await?;
        receipt.verify(tx).await?;
        let verify = match self.backend {
            Backend::Sqlite => {
                "SELECT 1 FROM json_each($1) m LEFT JOIN tasks t ON t.id=m.value WHERE t.id IS NULL OR t.queue_id<>$2 OR t.queue_order<>0 LIMIT 1"
            }
            Backend::Postgres => {
                "SELECT 1 FROM json_array_elements_text($1::text::json) m LEFT JOIN tasks t ON t.id=m.value WHERE t.id IS NULL OR t.queue_id<>$2 OR t.queue_order<>0 LIMIT 1"
            }
        };
        if sqlx::query(verify).bind(&receipt.members).bind(MAIN_QUEUE_ID).fetch_optional(&mut **tx).await?.is_some()
            || sqlx::query("SELECT 1 FROM tasks WHERE queue_id=$1 UNION ALL SELECT 1 FROM queues WHERE id=$1 LIMIT 1")
                .bind(id).fetch_optional(&mut **tx).await?.is_some() {
            return Err(DbError::InvalidConfig("queue deletion postcondition failed".into()));
        }
        Ok((QueueDeletion { members, config }, receipt))
    }
}

async fn reset_default(
    tx: &mut Transaction<'_, Any>,
    id: &str,
) -> Result<Option<HashMap<String, String>>, DbError> {
    if sqlx::query("SELECT 1 FROM config WHERE key='default_queue_id' AND value=$1")
        .bind(id)
        .fetch_optional(&mut **tx)
        .await?
        .is_none()
    {
        return Ok(None);
    }
    let invalid = |error: ConfigPatchError| DbError::InvalidConfig(error.to_string());
    let revision = Db::stored_config_revision(tx)
        .await
        .map_err(invalid)?
        .checked_add(1)
        .ok_or_else(|| invalid(ConfigPatchError::RevisionOverflow))?;
    sqlx::query(
        "UPDATE config SET value=$1 WHERE key='default_queue_id' AND value=$2 RETURNING key",
    )
    .bind(MAIN_QUEUE_ID)
    .bind(id)
    .fetch_one(&mut **tx)
    .await?;
    Db::store_config_revision(tx, revision)
        .await
        .map_err(invalid)?;
    let rows = sqlx::query("SELECT key,value FROM config")
        .fetch_all(&mut **tx)
        .await?;
    let mut config = HashMap::with_capacity(rows.len());
    for row in rows {
        config.insert(row.try_get::<String, _>(0)?, row.try_get::<String, _>(1)?);
    }
    if config.get("default_queue_id").map(String::as_str) != Some(MAIN_QUEUE_ID)
        || config.get("daemon_config_revision") != Some(&revision.to_string())
    {
        return Err(DbError::InvalidConfig(
            "default queue repair rejected".into(),
        ));
    }
    Ok(Some(config))
}

#[cfg(test)]
mod tests {
    use super::{Db, DbError, HistoryRemoval, MAIN_QUEUE_ID};

    async fn history_decisions(db: &Db, pg: bool) -> Result<[HistoryRemoval<'static>; 2], DbError> {
        db.insert_task(
            "shared",
            "https://example.org/f",
            "shared.bin",
            "/tmp",
            1,
            0,
            "",
            MAIN_QUEUE_ID,
            "",
            0,
        )
        .await?;
        let mut injector = db.pool().acquire().await?;
        for (table, action) in [
            ("shared_cleanup_batches", "INSERT"),
            ("shared_cleanup_members", "INSERT"),
            ("tasks", "DELETE"),
        ] {
            let install = if pg {
                format!("CREATE OR REPLACE FUNCTION refuse_shared() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$;
                    CREATE TRIGGER refuse_shared BEFORE {action} ON {table} FOR EACH ROW EXECUTE FUNCTION refuse_shared()")
            } else {
                format!(
                    "CREATE TRIGGER refuse_shared BEFORE {action} ON {table} BEGIN SELECT RAISE(IGNORE); END"
                )
            };
            sqlx::raw_sql(sqlx::AssertSqlSafe(install))
                .execute(&mut *injector)
                .await?;
            assert!(deposit_shared(db).await.is_err());
            assert!(db.load_task_by_id("shared").await?.is_some());
            assert!(
                sqlx::query("SELECT 1 FROM shared_cleanup_batches")
                    .fetch_optional(db.pool())
                    .await?
                    .is_none()
            );
            let remove = if pg {
                format!("DROP TRIGGER refuse_shared ON {table}")
            } else {
                "DROP TRIGGER refuse_shared".into()
            };
            sqlx::query(sqlx::AssertSqlSafe(remove))
                .execute(&mut *injector)
                .await?;
        }
        drop(injector);
        deposit_shared(db).await?;
        use crate::rss::model::{RssItemInfo, RssItemStatus, RssSourceInfo};
        let task = "history";
        db.insert_task(
            task,
            "https://example.org/item",
            "file",
            "/tmp",
            1,
            0,
            "",
            MAIN_QUEUE_ID,
            "",
            0,
        )
        .await?;
        db.update_task_status(task, 4, "failed").await?;
        let revision = sqlx::query_scalar("SELECT result_revision FROM tasks WHERE id=$1")
            .bind(task)
            .fetch_one(db.pool())
            .await?;
        db.update_task_status(task, 1, "").await?;
        db.update_task_status(task, 4, "failed").await?;
        assert!(
            db.remove_task_result(task, 4, revision, None)
                .await
                .is_err()
        );
        let revision = sqlx::query_scalar("SELECT result_revision FROM tasks WHERE id=$1")
            .bind(task)
            .fetch_one(db.pool())
            .await?;
        db.set_config("hls_resume_history", "retained").await?;
        assert!(
            db.remove_task_result(task, 4, revision, None)
                .await
                .is_err()
        );
        assert_eq!(
            db.get_config("hls_resume_history").await?.as_deref(),
            Some("retained")
        );
        assert!(db.load_task_by_id(task).await?.is_some());
        // Only the checkpoint owner may retire it. Exercise transaction
        // failures below with a candidate that can reach the delete.
        sqlx::query("DELETE FROM config WHERE key='hls_resume_history'")
            .execute(db.pool())
            .await?;
        db.insert_rss_source(&RssSourceInfo {
            source_id: "feed".into(),
            ..Default::default()
        })
        .await?;
        db.insert_rss_items(&[RssItemInfo {
            source_id: "feed".into(),
            guid: "item".into(),
            task_id: task.into(),
            status: RssItemStatus::Downloaded,
            ..Default::default()
        }])
        .await?;
        let scratch = format!("{}{task}", crate::media_output::SCRATCH_RECEIPT_PREFIX);
        db.set_config(&scratch, "original receipt").await?;
        let mut injector = db.pool().acquire().await?;
        for (table, action) in [
            ("config", "UPDATE"),
            ("tasks", "DELETE"),
            ("rss_items", "UPDATE"),
            ("task_removal_facts", "INSERT"),
            ("history_removal_decisions", "UPDATE"),
        ] {
            let install = if pg {
                format!("CREATE OR REPLACE FUNCTION refuse_history() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$;
                         CREATE TRIGGER refuse_history BEFORE {action} ON {table} FOR EACH ROW EXECUTE FUNCTION refuse_history()")
            } else {
                format!(
                    "CREATE TRIGGER refuse_history BEFORE {action} ON {table} BEGIN SELECT RAISE(IGNORE); END"
                )
            };
            sqlx::raw_sql(sqlx::AssertSqlSafe(install))
                .execute(&mut *injector)
                .await?;
            assert!(
                db.remove_task_result(task, 4, revision, None)
                    .await
                    .is_err()
            );
            assert!(db.load_task_by_id(task).await?.is_some());
            assert_eq!(
                db.get_config(&scratch).await?.as_deref(),
                Some("original receipt")
            );
            assert_eq!(db.rss_item("feed", "item").await?.unwrap().task_id, task);
            let drop_trigger = if pg {
                format!("DROP TRIGGER refuse_history ON {table}")
            } else {
                "DROP TRIGGER refuse_history".into()
            };
            sqlx::query(sqlx::AssertSqlSafe(drop_trigger))
                .execute(&mut *injector)
                .await?;
        }
        drop(injector);
        let attempt = || HistoryRemoval {
            missing: false,
            intent: "null".into(),
            operation: uuid::Uuid::new_v4().to_string(),
            task,
            status: 4,
            revision,
        };
        let rejected = attempt();
        let mut tx = db.begin_write().await?;
        rejected.apply(db, &mut tx, None).await?;
        tx.rollback().await?;
        assert_eq!(rejected.reconcile(db).await?, None);
        let mut late = db.begin_write().await?;
        assert!(rejected.apply(db, &mut late, None).await.is_err());
        late.rollback().await?;
        assert!(db.load_task_by_id(task).await?.is_some());

        let committed = attempt();
        let mut tx = db.begin_write().await?;
        assert_eq!(committed.apply(db, &mut tx, None).await?, ["feed"]);
        {
            let checking = committed.reconcile(db);
            tokio::pin!(checking);
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(50), &mut checking)
                    .await
                    .is_err()
            );
            tx.commit().await?;
            assert_eq!(checking.await?.unwrap(), ["feed"]);
        }
        assert!(db.load_task_by_id(task).await?.is_none());
        assert!(db.get_config(&scratch).await?.is_none());
        assert!(
            db.list_config_with_prefix("retained_")
                .await?
                .iter()
                .any(|(key, value)| key.ends_with(&scratch) && value == "original receipt")
        );
        assert_eq!(
            db.rss_item("feed", "item").await?.unwrap().status,
            RssItemStatus::Ignored
        );
        Ok([rejected, committed])
    }

    async fn deposit_shared(db: &Db) -> Result<Vec<String>, DbError> {
        db.delete_with_shared_outputs(
            &["shared".into()],
            "original",
            std::iter::once(("/tmp", "shared.bin", Ok("null".into()))),
        )
        .await
    }

    async fn replay_history(
        db: &Db,
        [rejected, committed]: &[HistoryRemoval<'_>; 2],
    ) -> Result<(), DbError> {
        assert!(db.load_task_by_id("shared").await?.is_none());
        let residuals = crate::download_manager::cleanup_permit::Residuals::load(db).await?;
        assert!(!residuals.is_empty());
        let row: (String, String, i64) = sqlx::query_as("SELECT deleted_tasks,phase,revision FROM shared_cleanup_batches JOIN shared_cleanup_members USING(operation_id) WHERE operation_id='original'")
            .fetch_one(db.pool()).await?;
        assert_eq!(row, (r#"["shared"]"#.into(), "pending".into(), 0));
        use crate::download_manager::SharedOutcome;
        db.settle_shared_output("original", "/tmp", "shared.bin", SharedOutcome::Retained)
            .await?;
        assert!(
            db.settle_shared_output("original", "/tmp", "shared.bin", SharedOutcome::Removed)
                .await
                .is_err()
        );
        assert!(
            !crate::download_manager::cleanup_permit::Residuals::load(db)
                .await?
                .is_empty()
        );
        db.insert_task(
            "race",
            "https://example.org/f",
            "race.bin",
            "/tmp",
            1,
            0,
            "",
            MAIN_QUEUE_ID,
            "",
            0,
        )
        .await?;
        db.delete_with_shared_outputs(
            &["race".into()],
            "race-op",
            std::iter::once(("/tmp", "race.bin", Ok("null".into()))),
        )
        .await?;
        let claim = || db.claim_shared_output("race-op", "/tmp", "race.bin");
        let (first, second) = tokio::join!(claim(), claim());
        assert!(
            matches!(
                (&first, &second),
                (Ok(()), Err(DbError::Sqlx(sqlx::Error::RowNotFound)))
                    | (Err(DbError::Sqlx(sqlx::Error::RowNotFound)), Ok(()))
            ),
            "{first:?} {second:?}"
        );
        assert!(
            db.settle_shared_output("race-op", "/tmp", "race.bin", SharedOutcome::Retained)
                .await
                .is_err()
        );
        let row: (String, i64) = sqlx::query_as(
            "SELECT phase,revision FROM shared_cleanup_members WHERE operation_id='race-op'",
        )
        .fetch_one(db.pool())
        .await?;
        assert_eq!(row, ("in_flight".into(), 1));
        db.insert_task(
            "planned",
            "https://example.org/f",
            "main",
            "/tmp",
            1,
            0,
            "",
            MAIN_QUEUE_ID,
            "",
            0,
        )
        .await?;
        db.prepare_removal(
            "first",
            "planned",
            "files",
            ("/tmp", "main"),
            &["companion", "main"],
            [("/tmp", "shared.bin", Ok("original-proof".into()))].into_iter(),
        )
        .await?;
        db.advance_removal("first", "planned", 0, false).await?;
        db.advance_removal("first", "planned", 0, true).await?;
        assert!(
            db.advance_removal("first", "planned", 0, false)
                .await
                .is_err()
        );
        assert!(db.commit_planned_removal("planned", "first").await.is_err());
        assert!(db.delete_task("planned").await.is_err());
        assert!(db.load_task_by_id("planned").await?.is_some());
        db.advance_removal("first", "planned", 1, false).await?;
        db.advance_removal("first", "planned", 1, true).await?;
        assert!(
            db.commit_planned_removal("planned", "second")
                .await
                .is_err()
        );
        let mut tx = db.begin_write().await?;
        Db::retire_completed_plan(&mut tx, "planned", "first", "child").await?;
        tx.rollback().await?;
        assert!(db.removal_pending("planned").await?);
        let mut tx = db.begin_write().await?;
        Db::retire_completed_plan(&mut tx, "planned", "first", "child").await?;
        tx.commit().await?;
        let proof: (String, String) = sqlx::query_as("SELECT evidence,phase FROM shared_cleanup_members WHERE operation_id='child' AND name='shared.bin'")
            .fetch_one(db.pool()).await?;
        assert_eq!(proof, ("original-proof".into(), "pending".into()));
        assert!(db.load_task_by_id("planned").await?.is_none());
        assert_eq!(rejected.reconcile(db).await?, None);
        assert_eq!(committed.reconcile(db).await?.unwrap(), ["feed"]);
        let fact: (String, i32, i64) = sqlx::query_as("SELECT reason,prior_status,result_revision FROM task_removal_facts WHERE operation_id=$1 AND task_id=$2")
            .bind(&committed.operation).bind(committed.task).fetch_one(db.pool()).await?;
        assert_eq!(fact, ("history".into(), 4, committed.revision));
        let ordinary: (String, i32) = sqlx::query_as("SELECT reason,prior_status FROM task_removal_facts WHERE operation_id='original' AND task_id='shared'")
            .fetch_one(db.pool()).await?;
        assert_eq!(ordinary, (super::super::RSS_TASK_REMOVED.into(), 0));
        db.insert_task(
            committed.task,
            "https://example.org/new",
            "replacement",
            "/tmp",
            1,
            0,
            "",
            MAIN_QUEUE_ID,
            "",
            0,
        )
        .await?;
        let mut tx = db.begin_write().await?;
        assert_eq!(committed.apply(db, &mut tx, None).await?, ["feed"]);
        tx.commit().await?;
        assert_eq!(
            db.load_task_by_id(committed.task).await?.unwrap().file_name,
            "replacement"
        );
        let mismatch = HistoryRemoval {
            missing: false,
            intent: "null".into(),
            operation: committed.operation.clone(),
            task: committed.task,
            status: 3,
            revision: committed.revision,
        };
        assert!(mismatch.reconcile(db).await.is_err());
        let other_direction = HistoryRemoval {
            missing: true,
            intent: "missing".into(),
            status: committed.status,
            ..mismatch
        };
        assert!(other_direction.reconcile(db).await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn queue_deletion_sqlite() -> Result<(), DbError> {
        let temp = tempfile::tempdir()?;
        let decisions = {
            let (db, _guard) = Db::open_exclusive(temp.path()).await?;
            exercise(&db, false).await?;
            let decisions = history_decisions(&db, false).await?;
            db.close().await;
            decisions
        };
        let (db, _guard) = Db::open_exclusive(temp.path()).await?;
        replay_history(&db, &decisions).await?;
        db.close().await;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires isolated empty PG_TEST_URL"]
    async fn queue_deletion_postgres() -> Result<(), DbError> {
        let url = std::env::var("PG_TEST_URL").unwrap();
        let db = Db::postgres_fixture(&url).await?;
        exercise(&db, true).await?;
        let decisions = history_decisions(&db, true).await?;
        db.close().await;
        let db = Db::postgres_fixture(&url).await?;
        replay_history(&db, &decisions).await?;
        db.close().await;
        Ok(())
    }

    async fn startup_membership(db: &Db, pg: bool) -> Result<(), DbError> {
        for (id, queue, status) in [
            ("paused", "", 2),
            ("active", "", 5),
            ("orphan", "missing", 2),
        ] {
            db.insert_task(
                id,
                "https://example.org/f",
                "file",
                "/tmp",
                1,
                0,
                "",
                queue,
                "",
                0,
            )
            .await?;
            db.update_task_status(id, status, "").await?;
        }
        // Keep DDL on one connection: another SQLite connection may still
        // have the dropped trigger in its local schema cache when preparing CREATE.
        let mut injector = db.pool().acquire().await?;
        let triggers = if pg {
            sqlx::raw_sql("CREATE FUNCTION reject_startup() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$")
                .execute(&mut *injector).await?;
            [
                "CREATE TRIGGER refuse BEFORE UPDATE OF queue_id ON tasks FOR EACH ROW WHEN (OLD.id='paused') EXECUTE FUNCTION reject_startup()",
                "CREATE TRIGGER refuse BEFORE UPDATE OF status ON tasks FOR EACH ROW WHEN (OLD.id='active') EXECUTE FUNCTION reject_startup()",
            ]
        } else {
            [
                "CREATE TRIGGER refuse BEFORE UPDATE OF queue_id ON tasks WHEN OLD.id='paused' BEGIN SELECT RAISE(IGNORE); END",
                "CREATE TRIGGER refuse BEFORE UPDATE OF status ON tasks WHEN OLD.id='active' BEGIN SELECT RAISE(IGNORE); END",
            ]
        };
        for trigger in triggers {
            sqlx::raw_sql(trigger).execute(&mut *injector).await?;
            assert!(matches!(
                db.reset_incomplete_tasks_to_paused().await,
                Err(DbError::InvalidConfig(_))
            ));
            let active = db.load_task_by_id("active").await?.unwrap();
            assert_eq!(active.status, 5);
            assert!(active.queue_id.is_empty());
            sqlx::query(if pg {
                "DROP TRIGGER refuse ON tasks"
            } else {
                "DROP TRIGGER refuse"
            })
            .execute(&mut *injector)
            .await?;
        }
        drop(injector);
        assert_eq!(db.reset_incomplete_tasks_to_paused().await?, ["active"]);
        assert!(db.reset_incomplete_tasks_to_paused().await?.is_empty());
        let paused = db.load_task_by_id("paused").await?.unwrap();
        assert_eq!(paused.queue_id, MAIN_QUEUE_ID);
        assert_eq!(paused.status, 2);
        assert_eq!(
            db.load_task_by_id("orphan").await?.unwrap().queue_id,
            "missing"
        );
        Ok(())
    }

    async fn ordering(db: &Db, pg: bool) -> Result<(), DbError> {
        use super::QueueOrderScope::{AllPending, Selected};
        let queue = "order";
        db.insert_queue(queue, queue, 0, 0, 1, "", 3, 0, "").await?;
        for (id, status) in [("o1", 0), ("o2", 2), ("o3", 0), ("o4", 0)] {
            db.insert_task(
                id,
                "https://example.org/f",
                id,
                "/tmp",
                1,
                0,
                "",
                queue,
                "",
                status,
            )
            .await?;
        }
        let pair = ["o3".into(), "o1".into()];
        assert!(
            db.reorder_queue_tasks(queue, &pair, AllPending)
                .await
                .is_err()
        );
        assert!(
            db.reorder_queue_tasks(queue, &[], AllPending)
                .await
                .is_err()
        );
        for id in ["o3", "o2", "missing", "orphan"] {
            assert!(
                db.reorder_queue_tasks(queue, &["o3".into(), id.into()], Selected)
                    .await
                    .is_err()
            );
        }
        assert!(db.reorder_queue_tasks(queue, &pair, Selected).await?);
        assert_eq!(
            db.queue_startable_task_ids(queue).await?,
            ["o3", "o2", "o1", "o4"]
        );
        assert!(!db.reorder_queue_tasks(queue, &pair, Selected).await?);
        sqlx::query("UPDATE tasks SET queue_order=0, created_at=42 WHERE queue_id=$1")
            .bind(queue)
            .execute(db.pool())
            .await?;
        let full = ["o4".into(), "o1".into(), "o3".into()];
        sqlx::raw_sql(if pg {
            "CREATE FUNCTION refuse_rank() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$;
             CREATE TRIGGER refuse_rank BEFORE UPDATE OF queue_order ON tasks FOR EACH ROW WHEN (OLD.id='o3') EXECUTE FUNCTION refuse_rank()"
        } else {
            "CREATE TRIGGER refuse_rank BEFORE UPDATE OF queue_order ON tasks WHEN OLD.id='o3' BEGIN SELECT RAISE(IGNORE); END"
        }).execute(db.pool()).await?;
        assert!(
            db.reorder_queue_tasks(queue, &full, AllPending)
                .await
                .is_err()
        );
        assert_eq!(
            db.queue_startable_task_ids(queue).await?,
            ["o1", "o2", "o3", "o4"]
        );
        assert_eq!(db.load_task_by_id("o4").await?.unwrap().queue_order, 0);
        sqlx::query(if pg {
            "DROP TRIGGER refuse_rank ON tasks"
        } else {
            "DROP TRIGGER refuse_rank"
        })
        .execute(db.pool())
        .await?;
        assert!(db.reorder_queue_tasks(queue, &full, AllPending).await?);
        assert_eq!(
            db.queue_startable_task_ids(queue).await?,
            ["o4", "o2", "o1", "o3"]
        );
        sqlx::query("UPDATE tasks SET queue_order=-1 WHERE id='o1'")
            .execute(db.pool())
            .await?;
        assert!(
            db.reorder_queue_tasks(queue, &pair, Selected)
                .await
                .is_err()
        );
        Ok(())
    }

    async fn exercise(db: &Db, pg: bool) -> Result<(), DbError> {
        db.seed_builtin_queues().await?;
        startup_membership(db, pg).await?;
        ordering(db, pg).await?;
        db.insert_queue("chosen", "Chosen", 0, 0, 0, "", 2, 0, "")
            .await?;
        db.set_config("default_queue_id", "chosen").await?;
        for id in ["a", "b", "c"] {
            db.insert_task(
                id,
                "https://example.org/f",
                "file",
                "/tmp",
                1,
                0,
                "",
                "chosen",
                "",
                0,
            )
            .await?;
        }
        let ids = db.queue_startable_task_ids("chosen").await?;
        assert!(
            db.commit_queue_control("chosen", 0, true, 100, &[])
                .await
                .is_err()
        );
        let first = db
            .commit_queue_control("chosen", 0, true, 100, &ids)
            .await?;
        assert!(
            db.commit_queue_control("chosen", first, false, 101, &[])
                .await
                .is_err()
        );
        db.finish_queue_control("chosen", first).await?;
        assert!(db.finish_queue_control("chosen", first).await.is_err());
        assert!(
            db.commit_queue_control("chosen", 0, false, 101, &[])
                .await
                .is_err()
        );
        db.commit_queue_control("chosen", first, false, 101, &[])
            .await?;
        let mut watermark = None;
        db.queue_snapshot(|id, stamp, rev, pending| {
            if id == "chosen" {
                watermark = Some((stamp, rev, pending.is_empty()));
            }
            Ok(())
        })
        .await?;
        assert_eq!(watermark, Some((101, 2, true)));
        assert!(db.delete_queue(MAIN_QUEUE_ID).await.is_err());
        assert!(db.delete_queue("missing").await.is_err());
        let reject = if pg {
            "CREATE FUNCTION reject_middle() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$;
             CREATE TRIGGER reject_middle BEFORE UPDATE OF queue_id ON tasks FOR EACH ROW WHEN (OLD.id='b') EXECUTE FUNCTION reject_middle()"
        } else {
            "CREATE TRIGGER reject_middle BEFORE UPDATE OF queue_id ON tasks WHEN OLD.id='b' BEGIN SELECT RAISE(IGNORE); END"
        };
        sqlx::raw_sql(reject).execute(db.pool()).await?;
        assert!(db.move_task_to_queue("b", MAIN_QUEUE_ID).await.is_err());
        assert!(db.delete_queue("chosen").await.is_err());
        for id in ["a", "b", "c"] {
            assert_eq!(db.load_task_by_id(id).await?.unwrap().queue_id, "chosen");
        }
        assert_eq!(
            db.get_config("default_queue_id").await?.as_deref(),
            Some("chosen")
        );
        assert!(db.get_config("daemon_config_revision").await?.is_none());
        sqlx::query(if pg {
            "DROP TRIGGER reject_middle ON tasks"
        } else {
            "DROP TRIGGER reject_middle"
        })
        .execute(db.pool())
        .await?;
        let reject_default = if pg {
            "CREATE TRIGGER reject_default BEFORE UPDATE OF value ON config FOR EACH ROW WHEN (OLD.key='default_queue_id') EXECUTE FUNCTION reject_middle()"
        } else {
            "CREATE TRIGGER reject_default BEFORE UPDATE OF value ON config WHEN OLD.key='default_queue_id' BEGIN SELECT RAISE(IGNORE); END"
        };
        sqlx::raw_sql(reject_default).execute(db.pool()).await?;
        assert!(db.delete_queue("chosen").await.is_err());
        assert_eq!(db.queue_startable_task_ids("chosen").await?, ids);
        assert_eq!(
            db.get_config("default_queue_id").await?.as_deref(),
            Some("chosen")
        );
        assert!(db.get_config("daemon_config_revision").await?.is_none());
        sqlx::query(if pg {
            "DROP TRIGGER reject_default ON config"
        } else {
            "DROP TRIGGER reject_default"
        })
        .execute(db.pool())
        .await?;
        let mut write = db.durable_storage_write().await?;
        let mut tx = write.begin().await?;
        let (deleted, mut receipt) = db.prepare_queue_deletion(&mut tx, "chosen").await?;
        let committed = tx.commit().await;
        write.finish(committed).await?;
        db.confirm_queue_deletion(&receipt).await?;
        receipt.members = "[]".into();
        assert!(matches!(
            db.confirm_queue_deletion(&receipt).await,
            Err(DbError::QueueDeletionUnknown { .. })
        ));
        assert_eq!(deleted.members, ["a", "b", "c"]);
        assert_eq!(
            db.get_config("default_queue_id").await?.as_deref(),
            Some(MAIN_QUEUE_ID)
        );
        assert_eq!(
            db.get_config("daemon_config_revision").await?.as_deref(),
            Some("1")
        );
        Ok(())
    }
}
