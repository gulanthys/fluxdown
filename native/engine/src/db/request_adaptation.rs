//! Run-scoped, conditional persistence of HTTP adaptations. A decision contains
//! only the action, never a URL, credential, header value or derived fingerprint.
use super::{Backend, Db, DbError, EngineWriteGuard};
use serde::de::{self, MapAccess, Visitor};
use sqlx::{Any, Transaction};
use std::collections::{HashMap, HashSet};

// A worker may see starting -> probing -> downloading without changing its
// request. An edit (even A -> B -> A) or leaving the run revokes its baseline.
pub(super) fn revision_trigger(backend: Backend) -> &'static str {
    match backend {
        Backend::Sqlite => "DROP TRIGGER IF EXISTS task_request_changed;
            CREATE TRIGGER task_request_changed
            AFTER UPDATE OF url, origin_url, cookies, referrer, extra_headers, request_method,
                edit_properties, resolver_plugin_id, resolver_item, proxy_url, queue_id ON tasks
            WHEN NEW.request_revision = OLD.request_revision
            BEGIN UPDATE tasks SET request_revision=OLD.request_revision+1
                WHERE id=NEW.id; END;
            CREATE TRIGGER IF NOT EXISTS task_request_retired AFTER UPDATE OF status ON tasks
            WHEN NEW.status IN (2,3,4) AND NEW.status <> OLD.status
            BEGIN UPDATE tasks SET request_revision=OLD.request_revision+1 WHERE id=NEW.id; END;",
        Backend::Postgres => "CREATE OR REPLACE FUNCTION bump_task_request() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN IF NEW.request_revision = OLD.request_revision THEN
                NEW.request_revision := OLD.request_revision+1;
            END IF; RETURN NEW; END; $$;
            DROP TRIGGER IF EXISTS task_request_changed ON tasks;
            CREATE TRIGGER task_request_changed BEFORE UPDATE OF url, origin_url, cookies, referrer,
                extra_headers, request_method, edit_properties, resolver_plugin_id, resolver_item, proxy_url, queue_id ON tasks
                FOR EACH ROW EXECUTE FUNCTION bump_task_request();
            DROP TRIGGER IF EXISTS task_request_retired ON tasks;
            CREATE TRIGGER task_request_retired BEFORE UPDATE OF status ON tasks
                FOR EACH ROW WHEN (NEW.status IN (2,3,4) AND NEW.status <> OLD.status) EXECUTE FUNCTION bump_task_request();",
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Agent {
    Keep = 0,
    Remove = 1,
    Neutral = 2,
    Browser = 3,
}

pub(crate) struct Patch<'a> {
    pub(crate) agent: Agent,
    pub(crate) inferred_origin: Option<&'a str>,
}

#[derive(Debug)]
pub(super) struct Cursor {
    revision: i64,
    pending: Option<Operation>,
}

impl Cursor {
    pub(super) fn new(revision: i64) -> Self {
        Self {
            revision,
            pending: None,
        }
    }
}

#[derive(Debug)]
struct Operation {
    id: String,
    revision: i64,
    action: i32,
}

impl Operation {
    fn new(revision: i64, patch: &Patch<'_>) -> Self {
        Self {
            id: uuid::Uuid::new_v4().to_string(),
            revision,
            action: patch.agent as i32 | (i32::from(patch.inferred_origin.is_some()) << 2),
        }
    }
}

pub(crate) enum Outcome {
    Saved,
    Unchanged,
    Rejected,
    Unknown,
}

impl Db {
    pub(crate) async fn save_request_patch(
        &self,
        task: &str,
        patch: Patch<'_>,
    ) -> Result<Outcome, DbError> {
        if patch.agent == Agent::Keep && patch.inferred_origin.is_none() {
            return Ok(Outcome::Unchanged);
        }
        let Some(claim) = self.run.as_ref() else {
            return Ok(Outcome::Rejected);
        };
        let nonce = self.run_nonce(task)?;
        let mut cursor = claim.requests.lock().await;
        if let Some(previous) = &cursor.pending {
            let Ok(saved) = previous.resolve(self, task, nonce).await else {
                return Ok(Outcome::Unknown);
            };
            if saved {
                cursor.revision += 1;
            }
            cursor.pending = None;
        }
        let op = Operation::new(cursor.revision, &patch);
        let mut write = self.durable_storage_write().await?;
        let mut tx = write.begin().await?;
        match op.apply(&mut tx, task, nonce, patch).await {
            Ok(Outcome::Saved) => {}
            other => {
                let rollback = tx.rollback().await;
                write.finish(rollback).await?;
                return other;
            }
        }
        // A dropped future during COMMIT leaves this exact key for the next
        // holder. Neither a late response nor a new worker can advance it.
        let pending = cursor.pending.insert(op);
        let saved = match tx.commit().await {
            Ok(()) => write.finish(Ok(true)).await?,
            Err(_) => {
                write.connection.close_on_drop();
                drop(write);
                let Ok(saved) = pending.resolve(self, task, nonce).await else {
                    return Ok(Outcome::Unknown);
                };
                saved
            }
        };
        cursor.pending = None;
        if saved {
            cursor.revision += 1;
            Ok(Outcome::Saved)
        } else {
            Ok(Outcome::Rejected)
        }
    }
}

impl Operation {
    async fn reserve(
        &self,
        tx: &mut Transaction<'_, Any>,
        task: &str,
        nonce: &str,
        saved: bool,
    ) -> Result<bool, DbError> {
        Ok(sqlx::query(
            "INSERT INTO request_adaptation_decisions
            (operation_id, task_id, run_nonce, request_revision, action, saved)
            VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT(operation_id) DO NOTHING RETURNING operation_id",
        )
        .bind(&self.id)
        .bind(task)
        .bind(nonce)
        .bind(self.revision)
        .bind(self.action)
        .bind(i32::from(saved))
        .fetch_optional(&mut **tx)
        .await?
        .is_some())
    }

    async fn recorded(
        &self,
        tx: &mut Transaction<'_, Any>,
        task: &str,
        nonce: &str,
    ) -> Result<bool, DbError> {
        let saved: i32 = sqlx::query_scalar("SELECT saved FROM request_adaptation_decisions
            WHERE operation_id=$1 AND task_id=$2 AND run_nonce=$3 AND request_revision=$4 AND action=$5")
            .bind(&self.id).bind(task).bind(nonce).bind(self.revision).bind(self.action)
            .fetch_one(&mut **tx).await?;
        match saved {
            1 => Ok(true),
            0 => Ok(false),
            _ => Err(DbError::InvalidConfig("invalid adaptation decision".into())),
        }
    }

    async fn apply(
        &self,
        tx: &mut Transaction<'_, Any>,
        task: &str,
        nonce: &str,
        patch: Patch<'_>,
    ) -> Result<Outcome, DbError> {
        let next = self
            .revision
            .checked_add(1)
            .ok_or_else(|| DbError::InvalidConfig("request revision exhausted".into()))?;
        if nonce.is_empty() || !self.reserve(tx, task, nonce, true).await? {
            return Ok(Outcome::Rejected);
        }
        let Some((raw, referrer, flags, source)): Option<(String,String,i32,String)> = sqlx::query_as(
            "SELECT extra_headers, referrer, request_automatic,
                CASE WHEN origin_url<>'' THEN origin_url WHEN resolver_plugin_id='' THEN url ELSE '' END
             FROM tasks WHERE id=$1 AND worker_nonce=$2 AND request_revision=$3 AND status IN (0,1,5)
                AND offline_delivery='' AND request_automatic BETWEEN 0 AND 3")
            .bind(task).bind(nonce).bind(self.revision).fetch_optional(&mut **tx).await? else {
                return Ok(Outcome::Rejected);
            };
        let Some((headers, referer, flags)) = patch.merge(raw, &referrer, flags, &source)? else {
            return Ok(Outcome::Unchanged);
        };
        let changed = sqlx::query("UPDATE tasks SET extra_headers=$1, referrer=$2, request_automatic=$3,
            request_revision=$4 WHERE id=$5 AND worker_nonce=$6 AND request_revision=$7 AND status IN (0,1,5) RETURNING id")
            .bind(&headers).bind(referer).bind(flags).bind(next).bind(task).bind(nonce).bind(self.revision)
            .fetch_optional(&mut **tx).await?;
        if changed.is_none() || !self.recorded(tx, task, nonce).await? {
            return Ok(Outcome::Rejected);
        }
        sqlx::query(
            "SELECT 1 FROM tasks WHERE id=$1 AND worker_nonce=$2 AND request_revision=$3
            AND request_automatic=$4 AND extra_headers=$5 AND referrer=$6",
        )
        .bind(task)
        .bind(nonce)
        .bind(next)
        .bind(flags)
        .bind(&headers)
        .bind(referer)
        .fetch_one(&mut **tx)
        .await?;
        Ok(Outcome::Saved)
    }

    async fn resolve(&self, db: &Db, task: &str, nonce: &str) -> Result<bool, DbError> {
        let guard = EngineWriteGuard {
            lease: db.writer.clone().ok_or(sqlx::Error::RowNotFound)?,
        };
        guard.verify_lease().await?;
        let saved = self.reconcile(db, task, nonce).await?;
        guard.verify_lease().await?;
        Ok(saved)
    }

    async fn reconcile(&self, db: &Db, task: &str, nonce: &str) -> Result<bool, DbError> {
        let mut write = db.durable_storage_write().await?;
        let mut tx = write.begin().await?;
        if db.backend == Backend::Postgres {
            sqlx::query("LOCK TABLE request_adaptation_decisions IN SHARE ROW EXCLUSIVE MODE")
                .execute(&mut *tx)
                .await?;
        }
        let sealed = self.reserve(&mut tx, task, nonce, false).await?;
        let saved = self.recorded(&mut tx, task, nonce).await?;
        if sealed && saved {
            return Err(DbError::InvalidConfig(
                "adaptation rejection changed".into(),
            ));
        }
        let commit = tx.commit().await;
        write.finish(commit).await?;
        Ok(saved)
    }
}

impl<'a> Patch<'a> {
    fn merge(
        self,
        raw: String,
        referrer: &'a str,
        mut flags: i32,
        source: &str,
    ) -> Result<Option<(String, &'a str, i32)>, DbError> {
        use crate::downloader::{DEFAULT_BROWSER_UA, DEFAULT_UA, infer_origin_referrer};
        let mut headers = if raw.is_empty() {
            HashMap::new()
        } else {
            let mut reader = serde_json::Deserializer::from_str(&raw);
            serde::Deserializer::deserialize_map(&mut reader, UniqueHeaders)
                .and_then(|map| reader.end().map(|()| map))
                .map_err(|_| {
                    DbError::InvalidConfig("ambiguous or malformed request headers".into())
                })?
        };
        let inferred = self.inferred_origin.filter(|candidate| {
            referrer.is_empty()
                && !headers.keys().any(|k| k.eq_ignore_ascii_case("referer"))
                && infer_origin_referrer(source).as_deref() == Some(*candidate)
        });
        let value = match self.agent {
            Agent::Keep | Agent::Remove => None,
            Agent::Browser => Some(DEFAULT_BROWSER_UA),
            Agent::Neutral => Some(DEFAULT_UA),
        };
        let old = headers.iter().find_map(|(name, value)| {
            name.eq_ignore_ascii_case("user-agent")
                .then_some(value.as_str())
        });
        let change = self.agent != Agent::Keep && value != old;
        if !change && inferred.is_none() {
            return Ok(None);
        }
        let json = if change {
            headers.retain(|name, _| !name.eq_ignore_ascii_case("user-agent"));
            flags &= !1;
            if let Some(value) = value {
                headers.insert("User-Agent".into(), value.into());
                flags |= 1;
            }
            serde_json::to_string(&headers)
                .map_err(|_| DbError::InvalidConfig("request header encoding failed".into()))?
        } else {
            raw
        };
        if inferred.is_some() {
            flags |= 2;
        }
        Ok(Some((json, inferred.unwrap_or(referrer), flags)))
    }
}

struct UniqueHeaders;
impl<'de> Visitor<'de> for UniqueHeaders {
    type Value = HashMap<String, String>;
    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("unique request headers")
    }
    fn visit_map<A: MapAccess<'de>>(self, mut entries: A) -> Result<Self::Value, A::Error> {
        let mut names = HashSet::new();
        let mut headers = HashMap::new();
        while let Some((key, value)) = entries.next_entry::<String, String>()? {
            if !names.insert(
                reqwest::header::HeaderName::from_bytes(key.as_bytes())
                    .map_err(de::Error::custom)?,
            ) {
                return Err(de::Error::custom("duplicate header"));
            }
            headers.insert(key, value);
        }
        Ok(headers)
    }
}

#[cfg(test)]
mod tests {
    use super::{Agent, Db, DbError, Operation, Outcome, Patch};

    const TASK: &str = "adaptive";
    const ORIGINAL: &str = r#"{"X-Keep":"first","user-agent":"captured"}"#;

    fn patch() -> Patch<'static> {
        Patch {
            agent: Agent::Neutral,
            inferred_origin: Some("https://example.org/"),
        }
    }

    async fn exercise(db: &Db) -> Result<(Operation, String), DbError> {
        db.insert_task(
            TASK,
            "https://example.org/download",
            "file",
            "",
            1,
            0,
            "",
            "",
            "",
            1,
        )
        .await?;
        db.set_task_request_context(TASK, "session", "", ORIGINAL)
            .await?;
        assert!(matches!(
            db.save_request_patch(TASK, patch()).await?,
            Outcome::Rejected
        ));
        let stale = db.claim_run(TASK, 1).await?;
        assert!(
            stale
                .set_task_request_context(TASK, "", "", "")
                .await
                .is_err()
        );
        db.set_task_request_context(TASK, "updated", "https://edited.example/", "{}")
            .await?;
        assert!(matches!(
            stale.save_request_patch(TASK, patch()).await?,
            Outcome::Rejected
        ));
        assert_eq!(
            db.load_task_request_context(TASK).await?.unwrap().0,
            "updated"
        );
        db.set_task_request_context(TASK, "session", "", ORIGINAL)
            .await?;
        assert!(matches!(
            stale.save_request_patch(TASK, patch()).await?,
            Outcome::Rejected
        ));
        stale.release_run().await?;
        let replaced = db.claim_run(TASK, 1).await?;
        replaced.release_run().await?;
        assert!(matches!(
            replaced.save_request_patch(TASK, patch()).await?,
            Outcome::Rejected
        ));
        let run = db.claim_run(TASK, 1).await?;
        assert!(matches!(
            replaced.save_request_patch(TASK, patch()).await?,
            Outcome::Rejected
        ));
        let nonce = run.run_nonce(TASK)?;
        let revision = run.run.as_ref().unwrap().requests.lock().await.revision;
        let rolled_back = Operation::new(revision, &patch());
        let mut tx = db.begin_write().await?;
        assert!(matches!(
            rolled_back.apply(&mut tx, TASK, nonce, patch()).await?,
            Outcome::Saved
        ));
        tx.rollback().await?;
        assert!(!rolled_back.reconcile(db, TASK, nonce).await?);
        assert!(!rolled_back.reconcile(db, TASK, nonce).await?);
        let mut tx = db.begin_write().await?;
        assert!(matches!(
            rolled_back.apply(&mut tx, TASK, nonce, patch()).await?,
            Outcome::Rejected
        ));
        tx.rollback().await?;
        let saved = Operation::new(revision, &patch());
        let mut tx = db.begin_write().await?;
        assert!(matches!(
            saved.apply(&mut tx, TASK, nonce, patch()).await?,
            Outcome::Saved
        ));
        {
            let decision = saved.reconcile(db, TASK, nonce);
            tokio::pin!(decision);
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(50), &mut decision)
                    .await
                    .is_err()
            );
            assert_eq!(
                db.load_task_request_context(TASK).await?.unwrap().2,
                ORIGINAL
            );
            tx.commit().await?;
            assert!(decision.await?);
        }
        assert!(matches!(
            run.save_request_patch(
                TASK,
                Patch {
                    agent: Agent::Remove,
                    inferred_origin: None
                }
            )
            .await?,
            Outcome::Rejected
        ));
        Ok((saved, nonce.into()))
    }

    async fn reopen(db: &Db, saved: &Operation, nonce: &str) -> Result<(), DbError> {
        assert!(saved.reconcile(db, TASK, nonce).await?);
        let (cookies, referer, raw) = db.load_task_request_context(TASK).await?.unwrap();
        assert_eq!(cookies, "session");
        assert_eq!(referer, "https://example.org/");
        let headers: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(headers["X-Keep"], "first");
        assert_eq!(headers["User-Agent"], crate::downloader::DEFAULT_UA);
        let run = db.claim_run(TASK, 2).await?;
        assert_eq!(run.automatic_request_fields(), (true, true));
        assert!(matches!(
            run.save_request_patch(TASK, patch()).await?,
            Outcome::Unchanged
        ));
        for agent in [Agent::Remove, Agent::Browser] {
            assert!(matches!(
                run.save_request_patch(
                    TASK,
                    Patch {
                        agent,
                        inferred_origin: None
                    }
                )
                .await?,
                Outcome::Saved
            ));
        }
        assert!(saved.reconcile(db, TASK, nonce).await?);
        assert!(
            db.load_task_request_context(TASK)
                .await?
                .unwrap()
                .2
                .contains(crate::downloader::DEFAULT_BROWSER_UA)
        );
        Ok(())
    }

    #[tokio::test]
    async fn lost_commit_response_reopens_without_a_caller_supplied_operation()
    -> Result<(), DbError> {
        let temp = tempfile::tempdir()?;
        {
            let (db, _guard) = Db::open_exclusive(temp.path()).await?;
            db.insert_task(
                TASK,
                "https://example.org/file",
                "file",
                "",
                1,
                0,
                "",
                "",
                "",
                1,
            )
            .await?;
            db.set_task_request_context(TASK, "session", "", ORIGINAL)
                .await?;
            let run = db.claim_run(TASK, 1).await?;
            let mut cursor = run.run.as_ref().unwrap().requests.lock().await;
            let operation = Operation::new(cursor.revision, &patch());
            let mut tx = db.begin_write().await?;
            assert!(matches!(
                operation
                    .apply(&mut tx, TASK, run.run_nonce(TASK)?, patch())
                    .await?,
                Outcome::Saved
            ));
            cursor.pending = Some(operation);
            tx.commit().await?;
            // The commit reached storage, but the worker never advanced its cursor.
            drop(cursor);
            run.release_run().await?;
            drop(run);
            db.close().await;
        }
        let (db, _guard) = Db::open_exclusive(temp.path()).await?;
        let next = db.claim_run(TASK, 2).await?;
        assert_eq!(next.automatic_request_fields(), (true, true));
        let (cookies, origin, headers) = db.load_task_request_context(TASK).await?.unwrap();
        assert_eq!(cookies, "session");
        assert_eq!(origin, "https://example.org/");
        assert!(headers.contains(crate::downloader::DEFAULT_UA));
        assert!(matches!(
            next.save_request_patch(TASK, patch()).await?,
            Outcome::Unchanged
        ));
        next.release_run().await?;
        db.close().await;
        Ok(())
    }
    #[tokio::test]
    async fn request_adaptation_sqlite() -> Result<(), DbError> {
        let temp = tempfile::tempdir()?;
        let (saved, nonce) = {
            let (db, _guard) = Db::open_exclusive(temp.path()).await?;
            let result = exercise(&db).await?;
            db.close().await;
            result
        };
        let (db, _guard) = Db::open_exclusive(temp.path()).await?;
        reopen(&db, &saved, &nonce).await?;
        db.close().await;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires isolated empty PG_TEST_URL"]
    async fn request_adaptation_postgres() -> Result<(), DbError> {
        let url = std::env::var("PG_TEST_URL").unwrap();
        let db = Db::postgres_fixture(&url).await?;
        let (saved, nonce) = exercise(&db).await?;
        db.close().await;
        let db = Db::postgres_fixture(&url).await?;
        reopen(&db, &saved, &nonce).await?;
        db.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn ambiguous_headers_cross_origin_and_ignored_writes_cannot_replace_context()
    -> Result<(), DbError> {
        let db = Db::connect("sqlite::memory:").await?;
        db.insert_task(
            TASK,
            "https://example.org/file",
            "file",
            "",
            1,
            0,
            "",
            "",
            "",
            1,
        )
        .await?;
        for raw in [r#"{"A":"1","a":"2"}"#, r#"{"A":"1","A":"2"}"#, r#"{"A":2}"#] {
            db.set_task_request_context(TASK, "", "", raw).await?;
            let run = db.claim_run(TASK, 1).await?;
            assert!(run.save_request_patch(TASK, patch()).await.is_err());
            assert_eq!(db.load_task_request_context(TASK).await?.unwrap().2, raw);
            run.release_run().await?;
        }
        db.set_task_request_context(TASK, "", "", ORIGINAL).await?;
        let run = db.claim_run(TASK, 1).await?;
        for candidate in [
            "https://cdn.example/",
            "https://example.org/private?token=secret",
        ] {
            assert!(matches!(
                run.save_request_patch(
                    TASK,
                    Patch {
                        agent: Agent::Keep,
                        inferred_origin: Some(candidate)
                    }
                )
                .await?,
                Outcome::Unchanged
            ));
        }
        sqlx::query("CREATE TRIGGER refuse BEFORE UPDATE OF extra_headers ON tasks BEGIN SELECT RAISE(IGNORE); END").execute(db.pool()).await?;
        assert!(matches!(
            run.save_request_patch(TASK, patch()).await?,
            Outcome::Rejected
        ));
        assert_eq!(
            db.load_task_request_context(TASK).await?.unwrap(),
            (String::new(), String::new(), ORIGINAL.into())
        );
        let rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM request_adaptation_decisions")
            .fetch_one(db.pool())
            .await?;
        assert_eq!(rows, 0);
        Ok(())
    }
}
