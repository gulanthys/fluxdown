//! Clear decisions are separate from display retention. The history row serializes
//! preparation, commit, and resolution, including across PostgreSQL connections.
use sqlx::{Any, Error, Transaction};
use uuid::Uuid;

use super::{Db, DbError};
use crate::webhook::{HistoryCommand as Command, HistoryIntent as Intent, HistoryReply as Reply};

type Tx<'a> = Transaction<'a, Any>;
const PREPARED: i32 = 0;
const COMMITTED: i32 = 1;
const REJECTED: i32 = 2;

fn require_one(count: u64) -> Result<(), Error> {
    if count != 1 {
        return Err(Error::RowNotFound);
    }
    Ok(())
}

pub(super) async fn advance(tx: &mut Tx<'_>, generation: i64) -> Result<i64, Error> {
    let next = generation.checked_add(1).ok_or(Error::RowNotFound)?;
    let changed =
        sqlx::query("UPDATE webhook_history SET generation=$1 WHERE slot=1 AND generation=$2")
            .bind(next)
            .bind(generation)
            .execute(&mut **tx)
            .await?;
    require_one(changed.rows_affected())?;
    sqlx::query("DELETE FROM webhook_deliveries")
        .execute(&mut **tx)
        .await?;
    sqlx::query(
        "SELECT 1 FROM webhook_history WHERE slot=1 AND generation=$1
                 AND NOT EXISTS(SELECT 1 FROM webhook_deliveries)",
    )
    .bind(next)
    .fetch_one(&mut **tx)
    .await?;
    Ok(next)
}

impl Db {
    pub(crate) async fn webhook_history_command(
        &self,
        subject: &str,
        generation: i64,
        command: &Command,
        visible_matches: bool,
    ) -> Result<Reply, DbError> {
        if subject.is_empty() {
            return Ok(Reply::Stale);
        }
        let mut write = self.durable_storage_write().await?;
        let result = async {
            let mut tx = write.begin().await?;
            let current = self.lock_webhook_history(&mut tx).await?;
            let library: String =
                sqlx::query_scalar("SELECT library_id FROM fluxdown_writer WHERE slot=1")
                    .fetch_one(&mut *tx)
                    .await?;
            let reply = match command {
                Command::Prepare { visible_ids } => {
                    prepare(
                        &mut tx,
                        subject,
                        library,
                        current,
                        generation == current && visible_matches && !visible_ids.is_empty(),
                    )
                    .await?
                }
                Command::Commit(intent)
                | Command::Resolve(intent)
                | Command::Acknowledge(intent) => {
                    if intent.library_id != library {
                        return Ok(Reply::Stale);
                    }
                    decide(&mut tx, subject, intent, command, current, generation).await?
                }
            };
            tx.commit().await?;
            Ok(reply)
        }
        .await;
        write.finish(result).await
    }
}

async fn prepare(
    tx: &mut Tx<'_>,
    subject: &str,
    library_id: String,
    generation: i64,
    matches: bool,
) -> Result<Reply, Error> {
    let existing: Option<String> = sqlx::query_scalar(
        "SELECT grant_id FROM webhook_grants WHERE subject=$1 AND library_id=$2",
    )
    .bind(subject)
    .bind(&library_id)
    .fetch_optional(&mut **tx)
    .await?;
    let grant_id = match existing {
        Some(grant) => grant,
        None if !matches => return Ok(Reply::Stale),
        None => {
            let grant = Uuid::new_v4().to_string();
            let created = sqlx::query(
                "INSERT INTO webhook_grants(subject,library_id,grant_id) VALUES($1,$2,$3)",
            )
            .bind(subject)
            .bind(&library_id)
            .bind(&grant)
            .execute(&mut **tx)
            .await?;
            require_one(created.rows_affected())?;
            grant
        }
    };
    let outstanding: Option<(String,i64)> = sqlx::query_as(
        "SELECT operation_id,generation FROM webhook_decisions WHERE grant_id=$1 AND acknowledged=0")
        .bind(&grant_id).fetch_optional(&mut **tx).await?;
    if let Some((operation_id, generation)) = outstanding {
        return Ok(Reply::Pending(Intent {
            library_id,
            grant_id,
            generation,
            operation_id,
        }));
    }
    if !matches || generation == i64::MAX {
        return Ok(Reply::Stale);
    }
    let operation_id = Uuid::new_v4().to_string();
    let created = sqlx::query(
        "INSERT INTO webhook_decisions(operation_id,grant_id,generation,decision)
        VALUES($1,$2,$3,0)",
    )
    .bind(&operation_id)
    .bind(&grant_id)
    .bind(generation)
    .execute(&mut **tx)
    .await?;
    require_one(created.rows_affected())?;
    let intent = Intent {
        library_id,
        grant_id,
        generation,
        operation_id,
    };
    if read(tx, subject, &intent).await? != Some((PREPARED, 0)) {
        return Err(Error::RowNotFound);
    }
    Ok(Reply::Prepared(intent))
}

async fn read(
    tx: &mut Tx<'_>,
    subject: &str,
    intent: &Intent,
) -> Result<Option<(i32, i32)>, Error> {
    sqlx::query_as("SELECT d.decision,d.acknowledged FROM webhook_decisions d
        JOIN webhook_grants g ON d.grant_id=g.grant_id
        WHERE g.subject=$1 AND g.library_id=$2 AND d.grant_id=$3 AND d.operation_id=$4 AND d.generation=$5")
        .bind(subject).bind(&intent.library_id).bind(&intent.grant_id).bind(&intent.operation_id)
        .bind(intent.generation).fetch_optional(&mut **tx).await
}

async fn decide(
    tx: &mut Tx<'_>,
    subject: &str,
    intent: &Intent,
    command: &Command,
    mut current: i64,
    cached: i64,
) -> Result<Reply, Error> {
    let Some((mut decision, ack)) = read(tx, subject, intent).await? else {
        return Ok(Reply::Stale);
    };
    if matches!(command, Command::Acknowledge(_)) {
        if decision == PREPARED {
            return Ok(Reply::Stale);
        }
        if ack == 0 {
            let row = sqlx::query("UPDATE webhook_decisions SET acknowledged=1 WHERE operation_id=$1 AND acknowledged=0")
                .bind(&intent.operation_id).execute(&mut **tx).await?;
            require_one(row.rows_affected())?;
            if read(tx, subject, intent).await? != Some((decision, 1)) {
                return Err(Error::RowNotFound);
            }
        }
        return Ok(Reply::Acknowledged(intent.clone()));
    }
    if decision == PREPARED {
        // Resolution takes the same lock as a late commit. If it wins, seal a
        // rejection; a delayed sender can never turn that decision into a cut.
        let apply = matches!(command, Command::Commit(_))
            && current == intent.generation
            && cached == current;
        decision = if apply { COMMITTED } else { REJECTED };
        let row = sqlx::query("UPDATE webhook_decisions SET decision=$1 WHERE operation_id=$2 AND decision=0 AND acknowledged=0")
            .bind(decision).bind(&intent.operation_id).execute(&mut **tx).await?;
        require_one(row.rows_affected())?;
        if apply {
            current = advance(tx, current).await?;
        }
        if read(tx, subject, intent).await? != Some((decision, 0)) {
            return Err(Error::RowNotFound);
        }
    }
    match decision {
        COMMITTED if current > intent.generation => Ok(Reply::Committed(intent.clone())),
        REJECTED => Ok(Reply::Rejected(intent.clone())),
        _ => Err(Error::RowNotFound),
    }
}

#[cfg(test)]
mod tests {
    use super::{Command, Db, Reply};
    use crate::db::WebhookDeliveryRow;

    async fn exercise(db: &Db) -> anyhow::Result<super::Intent> {
        let row = |id: &str| WebhookDeliveryRow {
            delivery_id: id.into(),
            ..Default::default()
        };
        let user = "uid:501";
        let (g, _) = db.load_webhook_history(10).await?;
        assert!(
            db.insert_webhook_delivery_at(g, &row("first"), 10, None)
                .await?
        );
        let prepare = Command::Prepare {
            visible_ids: vec!["first".into()],
        };
        let call = async |subject: &str, command: Command| {
            db.webhook_history_command(subject, g, &command, true).await
        };
        let Reply::Prepared(first) = call(user, prepare.clone()).await? else {
            anyhow::bail!("not prepared")
        };
        assert_eq!(
            call(user, prepare.clone()).await?,
            Reply::Pending(first.clone())
        );
        assert_eq!(
            call(user, Command::Resolve(first.clone())).await?,
            Reply::Rejected(first.clone())
        );
        assert_eq!(
            call(user, Command::Commit(first.clone())).await?,
            Reply::Rejected(first.clone())
        );
        assert_eq!(
            call(user, Command::Acknowledge(first.clone())).await?,
            Reply::Acknowledged(first)
        );
        let Reply::Prepared(next) = call(user, prepare).await? else {
            anyhow::bail!("no second operation")
        };
        let commit = Command::Commit(next.clone());
        assert_eq!(call("uid:502", commit.clone()).await?, Reply::Stale);
        let mut wrong = next.clone();
        wrong.library_id = uuid::Uuid::new_v4().to_string();
        assert_eq!(call(user, Command::Commit(wrong)).await?, Reply::Stale);
        let mut wrong = next.clone();
        wrong.grant_id = uuid::Uuid::new_v4().to_string();
        assert_eq!(call(user, Command::Commit(wrong)).await?, Reply::Stale);
        let mut wrong = next.clone();
        wrong.operation_id = uuid::Uuid::new_v4().to_string();
        assert_eq!(call(user, Command::Commit(wrong)).await?, Reply::Stale);
        let mut wrong = next.clone();
        wrong.generation += 1;
        assert_eq!(call(user, Command::Commit(wrong)).await?, Reply::Stale);
        assert_eq!(db.load_webhook_history(10).await?.1[0].delivery_id, "first");
        assert_eq!(
            call(user, commit.clone()).await?,
            Reply::Committed(next.clone())
        );
        assert!(
            db.insert_webhook_delivery_at(g + 1, &row("successor"), 10, None)
                .await?
        );
        assert_eq!(call(user, commit).await?, Reply::Committed(next.clone()));
        assert_eq!(
            db.load_webhook_history(10).await?.1[0].delivery_id,
            "successor"
        );
        Ok(next)
    }

    #[tokio::test]
    #[ignore = "requires isolated registered PG_TEST_URL and PG_TEST_SYSTEM"]
    async fn webhook_history_registered_postgres() -> anyhow::Result<()> {
        let (_temp, db, _output) = Db::isolated_pg_output().await?;
        let intent = exercise(&db).await?;
        assert_eq!(
            db.webhook_history_command(
                "uid:501",
                intent.generation + 1,
                &Command::Resolve(intent.clone()),
                false
            )
            .await?,
            Reply::Committed(intent)
        );
        db.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn webhook_history_original_decision_after_two_reopens() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let db = Db::open(dir.path()).await?;
        let intent = exercise(&db).await?;
        db.close().await;
        drop(db);
        for _ in 0..2 {
            let db = Db::open(dir.path()).await?;
            let call = async |command| {
                db.webhook_history_command("uid:501", 1, &command, false)
                    .await
            };
            assert_eq!(
                call(Command::Prepare {
                    visible_ids: vec![]
                })
                .await?,
                Reply::Pending(intent.clone())
            );
            assert_eq!(
                call(Command::Resolve(intent.clone())).await?,
                Reply::Committed(intent.clone())
            );
            assert_eq!(
                call(Command::Commit(intent.clone())).await?,
                Reply::Committed(intent.clone())
            );
            let (g, rows) = db.load_webhook_history(10).await?;
            assert_eq!(g, 1);
            assert_eq!(rows[0].delivery_id, "successor");
            db.close().await;
        }
        Ok(())
    }
}
