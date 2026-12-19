//! A receipt points to the synced FTP member, not necessarily the legacy leaf.
use super::{CONFIG_UPSERT, Db, DbError};

type FtpLayout<'a> = (i64, &'a [(i32, i64, i64, i64)]);

impl Db {
    pub(crate) async fn ftp_checkpoint(&self, task: &str) -> Result<Option<String>, DbError> {
        self.get_config(&format!("ftp_resume_{task}")).await
    }

    // A rebuilt sparse layout changes member at the same instant as its last
    // holes become durable. A separate SegmentWriter commit would leave a
    // crash window in which the OLD sparse member appeared complete.
    pub(crate) async fn commit_ftp_checkpoint(
        &self,
        task: &str,
        downloaded: i64,
        total: i64,
        receipt: &str,
        layout: Option<FtpLayout<'_>>,
    ) -> Result<(), DbError> {
        let nonce = self.run_nonce(task)?;
        let key = format!("ftp_resume_{task}");
        let mut tx = self.begin_write().await?;
        let updated = sqlx::query(
            "UPDATE tasks SET downloaded_bytes=$1 WHERE id=$2 AND worker_nonce=$3
             AND run_nonce=$3 AND source_changed=0 AND total_bytes=$4
             AND downloaded_bytes <= $1",
        )
        .bind(downloaded)
        .bind(task)
        .bind(nonce)
        .bind(total)
        .execute(&mut *tx)
        .await?;
        self.require_run_write(updated.rows_affected())?;
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM task_segments WHERE task_id=$1")
            .bind(task)
            .fetch_one(&mut *tx)
            .await?;
        if usize::try_from(count) != Ok(layout.map_or(0, |(_, rows)| rows.len())) {
            return Err(sqlx::Error::RowNotFound.into());
        }
        if let Some((epoch, rows)) = layout {
            for &(index, start, end, before) in rows {
                let updated = sqlx::query(
                    "UPDATE task_segments SET downloaded_bytes=$1 WHERE task_id=$2
                     AND segment_index=$3 AND start_byte=$4 AND end_byte=$5 AND downloaded_bytes=$6
                     AND EXISTS (SELECT 1 FROM tasks WHERE id=$2 AND segments_epoch=$7)",
                )
                .bind(end - start + 1)
                .bind(task)
                .bind(index)
                .bind(start)
                .bind(end)
                .bind(before)
                .bind(epoch)
                .execute(&mut *tx)
                .await?;
                self.require_run_write(updated.rows_affected())?;
            }
        }
        sqlx::query(CONFIG_UPSERT)
            .bind(&key)
            .bind(receipt)
            .execute(&mut *tx)
            .await?;
        if let Err(error) = tx.commit().await {
            // The server may have committed before the connection failed.
            let stored = sqlx::query(
                "SELECT 1 FROM tasks JOIN config ON config.key=$1 WHERE tasks.id=$2
                 AND worker_nonce=$3 AND run_nonce=$3 AND downloaded_bytes=$4 AND config.value=$5",
            )
            .bind(key)
            .bind(task)
            .bind(nonce)
            .bind(downloaded)
            .bind(receipt)
            .fetch_optional(&self.pool)
            .await?;
            if stored.is_none() {
                return Err(error.into());
            }
        }
        Ok(())
    }
}
