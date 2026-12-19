//! A prepare receipt is not a file-operation permit. Only the original publisher
//! may continue after proving its exact, still-unadvanced journal and task fence.
use super::{Backend, Db, DbError, EngineWriteGuard};
use crate::task_edit::{PreparedEdit, TaskEditCommitError as Error, storage::MovePlan};
use sqlx::{Any, Transaction};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};

// If the publisher disappears across COMMIT, the engine retains the paths and
// task until restart. The next writer drains the old epoch before recovery.
#[derive(Default)]
pub(super) struct Reservations(Mutex<HashMap<String, Vec<Arc<Path>>>>);

struct Attempt<'a> {
    edit: &'a PreparedEdit,
    operation: String,
    intent: String,
    key: String,
    journal: &'a str,
}

impl<'a> Attempt<'a> {
    fn new(edit: &'a PreparedEdit, journal: &'a str) -> Result<Self, Error> {
        let operation = edit.updated.properties.edit_id.ok_or(Error::Conflict)?;
        Ok(Self {
            edit,
            operation: uuid::Uuid::from_bytes(operation).to_string(),
            intent: edit.move_intent(journal)?,
            key: MovePlan::journal_key(&edit.original.task_id),
            journal,
        })
    }

    async fn decide(&self, tx: &mut Transaction<'_, Any>, prepared: bool) -> Result<bool, DbError> {
        Ok(sqlx::query(
            "INSERT INTO move_prepare_decisions(operation_id,task_id,intent,prepared)
             VALUES($1,$2,$3,$4) ON CONFLICT(operation_id) DO NOTHING RETURNING operation_id",
        )
        .bind(&self.operation)
        .bind(&self.edit.original.task_id)
        .bind(&self.intent)
        .bind(i32::from(prepared))
        .fetch_optional(&mut **tx)
        .await?
        .is_some())
    }

    async fn decision(&self, tx: &mut Transaction<'_, Any>) -> Result<bool, DbError> {
        let prepared: i32 = sqlx::query_scalar(
            "SELECT prepared FROM move_prepare_decisions
             WHERE operation_id=$1 AND task_id=$2 AND intent=$3",
        )
        .bind(&self.operation)
        .bind(&self.edit.original.task_id)
        .bind(&self.intent)
        .fetch_one(&mut **tx)
        .await?;
        match prepared {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(DbError::InvalidConfig(
                "invalid move preparation decision".into(),
            )),
        }
    }

    async fn check(&self, tx: &mut Transaction<'_, Any>, prepared: bool) -> Result<(), Error> {
        self.edit.check_transaction(tx).await?;
        let rows = sqlx::query_as::<_, (String, String)>(
            "SELECT key,value FROM config WHERE key IN ($1,$2)",
        )
        .bind(&self.key)
        .bind(format!(
            "{}{}",
            super::BT_MOVE_JOURNAL_PREFIX,
            self.edit.original.task_id
        ))
        .fetch_all(&mut **tx)
        .await
        .map_err(DbError::from)?;
        match rows.as_slice() {
            [] if !prepared => Ok(()),
            [(key, value)] if prepared && key == &self.key && value == self.journal => Ok(()),
            _ => Err(Error::Conflict),
        }
    }

    async fn apply(&self, tx: &mut Transaction<'_, Any>) -> Result<(), Error> {
        // Never spend an earlier preparation twice, even after journal cleanup.
        if !self.decide(tx, true).await? {
            return Err(Error::Conflict);
        }
        let inserted = sqlx::query(
            "INSERT INTO config(key,value) VALUES($1,$2)
            ON CONFLICT(key) DO NOTHING RETURNING key",
        )
        .bind(&self.key)
        .bind(self.journal)
        .fetch_optional(&mut **tx)
        .await
        .map_err(DbError::from)?;
        if inserted.is_none() || !self.decision(tx).await? {
            return Err(Error::Conflict);
        }
        self.check(tx, true).await
    }

    async fn reconcile(&self, db: &Db) -> Result<bool, Error> {
        let mut write = db.durable_storage_write().await?;
        let mut tx = write.begin().await.map_err(DbError::from)?;
        if db.backend == Backend::Postgres {
            // Drain writes that took the epoch's shared lock. The next statement
            // gets a fresh view, including transactions that committed while waiting.
            if db.writer.is_some() {
                sqlx::query("SELECT 1 FROM fluxdown_writer WHERE slot=1 FOR UPDATE")
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(DbError::from)?;
            } else {
                sqlx::query("LOCK TABLE move_prepare_decisions IN SHARE ROW EXCLUSIVE MODE")
                    .execute(&mut *tx)
                    .await
                    .map_err(DbError::from)?;
            }
        }
        let sealed = self.decide(&mut tx, false).await?;
        let prepared = self.decision(&mut tx).await?;
        if sealed && prepared {
            return Err(Error::Conflict);
        }
        self.check(&mut tx, prepared).await?;
        let result = tx.commit().await;
        write.finish(result).await?;
        Ok(prepared)
    }
}

impl Db {
    pub(crate) fn move_prepare_pending(&self, id: &str) -> bool {
        self.move_prepares
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains_key(id)
    }

    pub(crate) fn pending_move_prepares(&self) -> HashSet<String> {
        self.move_prepares
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .keys()
            .cloned()
            .collect()
    }

    fn pin_prepare(&self, plan: &MovePlan) -> Result<(), Error> {
        let mut reservations = self
            .move_prepares
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if reservations.contains_key(&plan.task_id) {
            return Err(Error::Conflict);
        }
        let paths = plan
            .pairs
            .iter()
            .flat_map(|(from, to)| [from.clone(), to.clone()]);
        #[cfg(feature = "bt")]
        let pins = self.moving_outputs.protect_many(paths.collect());
        #[cfg(not(feature = "bt"))]
        let pins = paths
            .map(|path| self.moving_outputs.protect(path))
            .collect();
        reservations.insert(plan.task_id.clone(), pins);
        Ok(())
    }

    async fn resolve_prepare(
        &self,
        attempt: &Attempt<'_>,
        source: sqlx::Error,
    ) -> Result<(), Error> {
        let Some(lease) = &self.writer else {
            return Err(Error::Unconfirmed(source));
        };
        let guard = EngineWriteGuard {
            lease: lease.clone(),
        };
        let resolution = async {
            guard.verify_lease().await?;
            let prepared = attempt.reconcile(self).await?;
            guard.verify_lease().await?;
            Ok::<_, Error>(prepared)
        }
        .await;
        match resolution {
            Ok(true) => Ok(()),
            Ok(false) => Err(Error::Rejected(source.into())),
            Err(error) => {
                tracing::warn!(%error, operation = %attempt.operation, "move preparation unresolved");
                Err(Error::Unconfirmed(source))
            }
        }
    }

    pub(crate) async fn prepare_move(
        &self,
        edit: &PreparedEdit,
        plan: &MovePlan,
        raw: &str,
    ) -> Result<(), Error> {
        let attempt = Attempt::new(edit, raw)?;
        let mut write = self.durable_storage_write().await?;
        let mut tx = write.begin().await.map_err(DbError::from)?;
        if let Err(error) = attempt
            .apply(&mut tx)
            .await
            .and_then(|()| self.pin_prepare(plan))
        {
            let rollback = tx.rollback().await;
            write.finish(rollback).await?;
            return Err(error);
        }
        let commit = tx.commit().await;
        let result = match commit {
            Ok(()) => {
                write.finish(Ok(())).await?;
                Ok(())
            }
            Err(source) => {
                // Do not hand the failed connection back to the pool. No other
                // pool, lease or reconstructed intent may authorize this publisher.
                write.connection.close_on_drop();
                drop(write);
                self.resolve_prepare(&attempt, source).await
            }
        };
        if !matches!(result, Err(Error::Unconfirmed(_))) {
            self.move_prepares
                .0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&plan.task_id);
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::{Attempt, Db, Error, MovePlan, PreparedEdit};
    use crate::task_edit::{self, storage};
    use std::path::Path;

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;
    const TASK: &str = "move-prepare";
    const SOURCE: &str = "before.bin";
    const TARGET: &str = "after.bin";

    async fn proposal(db: &Db, root: &Path) -> TestResult<(PreparedEdit, MovePlan, String)> {
        let edit = task_edit::prepare(
            db,
            task_edit::EditTask {
                task_id: TASK.into(),
                expected_revision: task_edit::snapshot(db, TASK).await?.revision,
                file_name: Some(TARGET.into()),
                ..Default::default()
            },
        )
        .await?;
        let mut plan = MovePlan::new(
            &edit.original,
            &edit.updated,
            vec![(root.join(SOURCE), root.join(TARGET))],
            #[cfg(feature = "bt")]
            Default::default(),
        );
        plan.bind_inputs().await?;
        let journal = serde_json::to_string(&plan)?;
        Ok((edit, plan, journal))
    }

    async fn faults(db: &Db, root: &Path, pg: bool) -> TestResult {
        let (edit, mut plan, _) = proposal(db, root).await?;
        let key = plan.key();
        let mut injector = db.pool().acquire().await?;
        let cancel = tokio_util::sync::CancellationToken::new();
        let install = if pg {
            "CREATE FUNCTION change_move() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
                UPDATE config SET value='foreign' WHERE key=NEW.key; RETURN NEW; END $$;
             CREATE TRIGGER change_move AFTER INSERT ON config FOR EACH ROW EXECUTE FUNCTION change_move()"
        } else {
            "CREATE TRIGGER change_move AFTER INSERT ON config BEGIN
             UPDATE config SET value='foreign' WHERE key=NEW.key; END"
        };
        sqlx::raw_sql(install).execute(&mut *injector).await?;
        assert!(plan.publish_edit(db, &edit, &cancel).await.is_err());
        assert!(!root.join(TARGET).exists());
        assert_eq!(db.get_config(&key).await?, None);
        sqlx::query(if pg {
            "DROP TRIGGER change_move ON config"
        } else {
            "DROP TRIGGER change_move"
        })
        .execute(&mut *injector)
        .await?;
        let install = if pg {
            "CREATE FUNCTION refuse_move() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$;
             CREATE TRIGGER refuse_move BEFORE INSERT ON move_prepare_decisions FOR EACH ROW EXECUTE FUNCTION refuse_move()"
        } else {
            "CREATE TRIGGER refuse_move BEFORE INSERT ON move_prepare_decisions BEGIN SELECT RAISE(IGNORE); END"
        };
        sqlx::raw_sql(install).execute(&mut *injector).await?;
        assert!(plan.publish_edit(db, &edit, &cancel).await.is_err());
        assert_eq!(db.get_config(&key).await?, None);
        assert!(!root.join(TARGET).exists());
        sqlx::query(if pg {
            "DROP TRIGGER refuse_move ON move_prepare_decisions"
        } else {
            "DROP TRIGGER refuse_move"
        })
        .execute(&mut *injector)
        .await?;
        sqlx::query("UPDATE tasks SET extra_headers='{\"X-Changed\":\"1\"}' WHERE id=$1")
            .bind(TASK)
            .execute(&mut *injector)
            .await?;
        assert_eq!(
            plan.publish_edit(db, &edit, &cancel).await,
            Err("edit-conflict".into())
        );
        assert_eq!(db.get_config(&key).await?, None);
        assert!(!root.join(TARGET).exists());
        assert_eq!(std::fs::read(root.join(SOURCE))?, b"original");
        Ok(())
    }

    async fn exercise(db: &Db, root: &Path, pg: bool) -> TestResult<(PreparedEdit, String)> {
        db.seed_builtin_queues().await?;
        std::fs::write(root.join(SOURCE), b"original")?;
        db.insert_task(
            TASK,
            "https://example.org/input",
            SOURCE,
            root.to_str().unwrap(),
            1,
            8,
            "",
            crate::model::MAIN_QUEUE_ID,
            "",
            3,
        )
        .await?;
        faults(db, root, pg).await?;
        let (edit, mut plan, raw) = proposal(db, root).await?;
        let attempt = Attempt::new(&edit, &raw)?;
        let mut tx = db.begin_write().await?;
        attempt.apply(&mut tx).await?;
        tx.rollback().await?;
        assert!(!attempt.reconcile(db).await?);
        assert!(
            plan.publish_edit(db, &edit, &tokio_util::sync::CancellationToken::new())
                .await
                .is_err()
        );
        assert!(!root.join(TARGET).exists());
        assert_eq!(db.get_config(&plan.key()).await?, None);
        let (edit, plan, raw) = proposal(db, root).await?;
        let attempt = Attempt::new(&edit, &raw)?;
        let mut tx = db.begin_write().await?;
        attempt.apply(&mut tx).await?;
        db.pin_prepare(&plan)?;
        {
            let checking = attempt.reconcile(db);
            tokio::pin!(checking);
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(50), &mut checking)
                    .await
                    .is_err()
            );
            assert!(db.move_prepare_pending(TASK));
            for path in [SOURCE, TARGET] {
                assert!(db.is_bt_move_path(&root.join(path)).await);
            }
            assert!(!root.join(TARGET).exists());
            tx.commit().await?;
            assert!(checking.await?);
        }
        assert!(storage::pending(db, TASK).await?);
        assert!(storage::pending_ids(db).await?.contains(TASK));
        assert!(storage::recover(db).await.is_err());
        assert_eq!(
            db.get_config(&plan.key()).await?.as_deref(),
            Some(raw.as_str())
        );
        if !pg {
            db.resolve_prepare(&attempt, sqlx::Error::Protocol("lost reply".into()))
                .await?;
        }
        Ok((edit, raw))
    }

    async fn replay(db: &Db, root: &Path, edit: &PreparedEdit, raw: &str) -> TestResult {
        let attempt = Attempt::new(edit, raw)?;
        assert!(attempt.reconcile(db).await?);
        assert!(Attempt::new(edit, "changed")?.reconcile(db).await.is_err());
        storage::recover(db).await?;
        assert!(!storage::pending(db, TASK).await?);
        assert!(attempt.reconcile(db).await.is_err());
        let mut tx = db.begin_write().await?;
        assert!(matches!(attempt.apply(&mut tx).await, Err(Error::Conflict)));
        tx.rollback().await?;
        assert_eq!(std::fs::read(root.join(SOURCE))?, b"original");
        assert!(!root.join(TARGET).exists());
        let (next, mut plan, _) = proposal(db, root).await?;
        plan.publish_edit(db, &next, &tokio_util::sync::CancellationToken::new())
            .await?;
        assert_eq!(std::fs::read(root.join(TARGET))?, b"original");
        plan.rollback(db).await?;
        assert!(!root.join(TARGET).exists());
        Ok(())
    }

    #[tokio::test]
    async fn move_prepare_sqlite() -> TestResult {
        let temp = tempfile::tempdir()?;
        let root = temp.path().canonicalize()?;
        let (edit, raw) = {
            let (db, _guard) = Db::open_exclusive(&root).await?;
            let original = exercise(&db, &root, false).await?;
            db.close().await;
            original
        };
        {
            let (db, _guard) = Db::open_exclusive(&root).await?;
            replay(&db, &root, &edit, &raw).await?;
            db.close().await;
        }
        let (db, _guard) = Db::open_exclusive(&root).await?;
        assert!(Attempt::new(&edit, &raw)?.reconcile(&db).await.is_err());
        assert!(!storage::pending(&db, TASK).await?);
        assert_eq!(std::fs::read(root.join(SOURCE))?, b"original");
        db.close().await;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires isolated empty PG_TEST_URL"]
    async fn move_prepare_postgres() -> TestResult {
        let temp = tempfile::tempdir()?;
        let root = temp.path().canonicalize()?;
        let url = std::env::var("PG_TEST_URL")?;
        let db = Db::postgres_fixture(&url).await?;
        let (edit, raw) = exercise(&db, &root, true).await?;
        db.close().await;
        let db = Db::postgres_fixture(&url).await?;
        replay(&db, &root, &edit, &raw).await?;
        db.close().await;
        Ok(())
    }
}
