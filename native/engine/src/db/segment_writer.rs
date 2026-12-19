//! Transaction port for one coordinator and its claimed segment layout.
use super::{Backend, Db, DbError};

pub(crate) struct SegmentWriter<'a> {
    db: &'a Db,
    task_id: &'a str,
    epoch: i64,
}

impl Db {
    pub(crate) fn segment_writer<'a>(&'a self, task_id: &'a str, epoch: i64) -> SegmentWriter<'a> {
        SegmentWriter {
            db: self,
            task_id,
            epoch,
        }
    }
}

impl SegmentWriter<'_> {
    pub(crate) async fn committed(&self, index: i32, start: i64, end: i64) -> Result<i64, DbError> {
        Ok(sqlx::query_scalar(
            "SELECT s.downloaded_bytes FROM task_segments s JOIN tasks t ON t.id=s.task_id
             WHERE s.task_id=$1 AND s.segment_index=$2 AND s.start_byte=$3 AND s.end_byte=$4
               AND t.segments_epoch=$5 AND t.worker_nonce=$6",
        )
        .bind(self.task_id)
        .bind(index)
        .bind(start)
        .bind(end)
        .bind(self.epoch)
        .bind(self.db.run_nonce(self.task_id)?)
        .fetch_one(&self.db.pool)
        .await?)
    }

    /// A synced receipt belongs to the exact closed interval issued to its writer.
    pub(crate) async fn checkpoint(
        &self,
        index: i32,
        downloaded: i64,
        start: i64,
        end: i64,
    ) -> Result<(), DbError> {
        self.checkpoint_batch(&[(index, downloaded, start, end)])
            .await
    }

    /// A lost claim rejects the whole batch. An older flush of the same layout
    /// must not rewind a subsequent completion.
    pub(crate) async fn checkpoint_batch(
        &self,
        rows: &[(i32, i64, i64, i64)],
    ) -> Result<(), DbError> {
        if rows.is_empty() {
            return Ok(());
        }
        let mut tx = self.begin().await?;
        for &(index, downloaded, start, end) in rows {
            if start < 0
                || end < start
                || downloaded < 0
                || downloaded.saturating_sub(1) > end - start
            {
                return Err(sqlx::Error::RowNotFound.into());
            }
            let written = sqlx::query(
                "UPDATE task_segments SET downloaded_bytes =
                     CASE WHEN downloaded_bytes > $1 THEN downloaded_bytes ELSE $1 END
                 WHERE task_id=$2 AND segment_index=$3 AND start_byte=$4 AND end_byte=$5",
            )
            .bind(downloaded)
            .bind(self.task_id)
            .bind(index)
            .bind(start)
            .bind(end)
            .execute(&mut *tx)
            .await?;
            if written.rows_affected() != 1 {
                return Err(sqlx::Error::RowNotFound.into());
            }
        }
        tx.commit().await?;
        Ok(())
    }

    async fn begin(&self) -> Result<sqlx::Transaction<'static, sqlx::Any>, DbError> {
        let mut tx = self.db.begin_write().await?;
        let claim = match self.db.backend {
            Backend::Sqlite => {
                "SELECT 1 FROM tasks WHERE id = $1 AND segments_epoch = $2 AND worker_nonce = $3"
            }
            Backend::Postgres => {
                "SELECT 1 FROM tasks WHERE id = $1 AND segments_epoch = $2 AND worker_nonce = $3 FOR UPDATE"
            }
        };
        sqlx::query(claim)
            .bind(self.task_id)
            .bind(self.epoch)
            .bind(self.db.run_nonce(self.task_id)?)
            .fetch_one(&mut *tx)
            .await?;
        Ok(tx)
    }

    pub(crate) async fn initialize(&self, rows: &[(i32, i64, i64)]) -> Result<(), DbError> {
        let mut tx = self.begin().await?;
        Db::insert_segments_in(&mut tx, self.task_id, rows).await?;
        tx.commit().await?;
        Ok(())
    }

    pub(crate) async fn rebuild(
        &self,
        rows: &[(i32, i64, i64)],
        total: Option<i64>,
    ) -> Result<(), DbError> {
        let mut tx = self.begin().await?;
        Db::delete_segments_in(&mut tx, self.task_id).await?;
        Db::insert_segments_in(&mut tx, self.task_id, rows).await?;
        if let Some(total) = total {
            sqlx::query("UPDATE tasks SET total_bytes = $1 WHERE id = $2")
                .bind(total)
                .bind(self.task_id)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub(crate) async fn reset_progress(&self) -> Result<(), DbError> {
        let mut tx = self.begin().await?;
        Db::reset_segments_progress_in(&mut tx, self.task_id).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Commit the coordinator's final watermarks only for its exact layout.
    pub(crate) async fn finish_segments(
        &self,
        updates: impl ExactSizeIterator<Item = (i32, i64, i64, i64)>,
    ) -> Result<(), DbError> {
        let mut tx = self.begin().await?;
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM task_segments WHERE task_id = $1")
                .bind(self.task_id)
                .fetch_one(&mut *tx)
                .await?;
        if usize::try_from(count) != Ok(updates.len()) {
            return Err(sqlx::Error::RowNotFound.into());
        }
        // Coordinator projects its BTreeMap in key order; reject duplicate rows.
        let mut previous = None;
        for (index, start, end, downloaded) in updates {
            if previous.is_some_and(|last| index <= last)
                || start < 0
                || end < start
                || downloaded < 0
                || downloaded.saturating_sub(1) > end - start
            {
                return Err(sqlx::Error::RowNotFound.into());
            }
            previous = Some(index);
            let written = sqlx::query(
                "UPDATE task_segments SET downloaded_bytes = $1
                 WHERE task_id = $2 AND segment_index = $3 AND start_byte = $4 AND end_byte = $5",
            )
            .bind(downloaded)
            .bind(self.task_id)
            .bind(index)
            .bind(start)
            .bind(end)
            .execute(&mut *tx)
            .await?;
            if written.rows_affected() != 1 {
                return Err(sqlx::Error::RowNotFound.into());
            }
        }
        tx.commit().await?;
        Ok(())
    }

    /// Insert or replace a single segment row (used by dynamic segment coordinator).
    ///
    /// This is the upsert counterpart to `insert_segments` — it handles a single
    /// segment that may or may not already exist in the DB.
    pub(crate) async fn upsert_segment(
        &self,
        segment_index: i32,
        start_byte: i64,
        end_byte: i64,
        downloaded_bytes: i64,
    ) -> Result<(), DbError> {
        // Atomic DELETE + INSERT inside a transaction.
        let mut tx = self.begin().await?;
        sqlx::query("DELETE FROM task_segments WHERE task_id = $1 AND segment_index = $2")
            .bind(self.task_id)
            .bind(segment_index)
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "INSERT INTO task_segments (task_id, segment_index, start_byte, end_byte, downloaded_bytes)
             VALUES ($1, $2, $3, $4, $5)",
        )
        .bind(self.task_id)
        .bind(segment_index)
        .bind(start_byte)
        .bind(end_byte)
        .bind(downloaded_bytes)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Split only the original parent, without replacing another writer's child.
    pub(crate) async fn persist_split(
        &self,
        child_index: i32,
        child_start: i64,
        child_end: i64,
        parent_index: i32,
        parent_start: i64,
    ) -> Result<(), DbError> {
        if parent_start < 0 || child_start <= parent_start || child_end < child_start {
            return Err(sqlx::Error::RowNotFound.into());
        }
        let mut tx = self.begin().await?;
        let changed = sqlx::query(
            "UPDATE task_segments SET end_byte=$1
             WHERE task_id=$2 AND segment_index=$3 AND start_byte=$4 AND end_byte=$5
               AND downloaded_bytes <= $6",
        )
        .bind(child_start - 1)
        .bind(self.task_id)
        .bind(parent_index)
        .bind(parent_start)
        .bind(child_end)
        .bind(child_start - parent_start)
        .execute(&mut *tx)
        .await?;
        if changed.rows_affected() != 1 {
            return Err(sqlx::Error::RowNotFound.into());
        }
        sqlx::query(
            "INSERT INTO task_segments (task_id, segment_index, start_byte, end_byte, downloaded_bytes)
             VALUES ($1, $2, $3, $4, 0)",
        )
        .bind(self.task_id)
        .bind(child_index)
        .bind(child_start)
        .bind(child_end)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// 原子持久化【开放式首段合并】：延长父段 `end_byte` 并删除全部被吸收的
    /// Pending 段行，单事务提交（与 `persist_split` 对称——防止崩溃残留
    /// 重叠/缺口区间，否则 resume 时 `validate_coverage` 会整体重置进度）。
    pub(crate) async fn persist_merge(
        &self,
        parent_index: i32,
        parent_start: i64,
        parent_end: i64,
        absorbed: &[(i32, i64)],
    ) -> Result<(), DbError> {
        let mut tx = self.begin().await?;
        let mut end = parent_end;
        for &(idx, next_end) in absorbed {
            if next_end <= end {
                return Err(sqlx::Error::RowNotFound.into());
            }
            let removed = sqlx::query(
                "DELETE FROM task_segments WHERE task_id=$1 AND segment_index=$2
                 AND start_byte=$3 AND end_byte=$4 AND downloaded_bytes=0",
            )
            .bind(self.task_id)
            .bind(idx)
            .bind(end + 1)
            .bind(next_end)
            .execute(&mut *tx)
            .await?;
            if removed.rows_affected() != 1 {
                return Err(sqlx::Error::RowNotFound.into());
            }
            end = next_end;
        }
        let changed = sqlx::query(
            "UPDATE task_segments SET end_byte=$1
             WHERE task_id=$2 AND segment_index=$3 AND start_byte=$4 AND end_byte=$5",
        )
        .bind(end)
        .bind(self.task_id)
        .bind(parent_index)
        .bind(parent_start)
        .bind(parent_end)
        .execute(&mut *tx)
        .await?;
        if changed.rows_affected() != 1 {
            return Err(sqlx::Error::RowNotFound.into());
        }
        tx.commit().await?;
        Ok(())
    }
}
