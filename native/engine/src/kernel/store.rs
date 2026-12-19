use super::state::Record;
use crate::db::{Db, EngineWriteGuard};
use anyhow::{Result, ensure};
use std::path::Path;

pub(super) struct Store {
    db: Db,
    lease: EngineWriteGuard,
}

impl Store {
    pub async fn open(root: &Path) -> Result<Self> {
        let (db, lease) = Db::open_exclusive(root).await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS kernel_transfers (
            id TEXT PRIMARY KEY, revision BIGINT NOT NULL, snapshot TEXT NOT NULL)",
        )
        .execute(db.pool())
        .await?;
        Ok(Self { db, lease })
    }

    pub async fn close(self) {
        self.db.close().await;
    }

    pub async fn load(&self, id: &str) -> Result<Option<Record>> {
        let row: Option<(i64, String)> =
            sqlx::query_as("SELECT revision,snapshot FROM kernel_transfers WHERE id=$1")
                .bind(id)
                .fetch_optional(self.db.pool())
                .await?;
        let Some((revision, json)) = row else {
            return Ok(None);
        };
        let record: Record = serde_json::from_str(&json)?;
        ensure!(
            record.id == id && record.revision == revision,
            "inconsistent task revision"
        );
        Ok(Some(record))
    }

    pub async fn save(&self, record: &mut Record) -> Result<()> {
        self.lease.verify_lease().await?;
        let previous = record.revision;
        record.revision = previous
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("task revision exhausted"))?;
        let json = serde_json::to_string(record)?;
        let mut write = self.db.durable_storage_write().await?;
        let result = async {
            let mut tx = write.begin().await?;
            let update = if previous == 0 {
                sqlx::query("INSERT INTO kernel_transfers(id, revision, snapshot)
                    SELECT $1,$2,$3 WHERE NOT EXISTS (SELECT 1 FROM tasks WHERE id=$1) RETURNING id")
                    .bind(&record.id).bind(record.revision).bind(json)
            } else {
                sqlx::query("UPDATE kernel_transfers SET revision=$2,snapshot=$3 WHERE id=$1 AND revision=$4 RETURNING id")
                    .bind(&record.id).bind(record.revision).bind(json).bind(previous)
            };
            if let Err(error) = update.fetch_one(&mut *tx).await {
                tx.rollback().await?;
                return Err(error);
            }
            tx.commit().await
        }.await;
        // An ambiguous commit invalidates the caller's snapshot; commands always reload.
        write.finish(result).await?;
        Ok(())
    }
}
