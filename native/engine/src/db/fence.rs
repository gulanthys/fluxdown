//! Bind pool connections to their original lease, never to the latest owner.
use super::{Backend, DbError, POSTGRES_ENGINE_ADVISORY_LOCK, Schema};
use fluxdown_storage_guard::{PostgresTarget, ScopeLease};
use sqlx::{AnyConnection, AssertSqlSafe, Connection};
use std::fmt::Write as _;
use std::sync::Arc;

const OWNER: &str = "CREATE TABLE IF NOT EXISTS fluxdown_writer (
    slot INTEGER PRIMARY KEY CHECK (slot = 1), library_id TEXT NOT NULL,
    epoch TEXT NOT NULL, holder INTEGER NOT NULL, lock_key BIGINT NOT NULL)";

pub(super) async fn require_full_sync(connection: &mut AnyConnection) -> Result<(), DbError> {
    sqlx::query("PRAGMA synchronous=FULL")
        .execute(&mut *connection)
        .await?;
    if sqlx::query_scalar::<_, i64>("PRAGMA synchronous")
        .fetch_one(connection)
        .await?
        != 2
    {
        return Err(DbError::InvalidConfig(
            "SQLite FULL synchronization unavailable".into(),
        ));
    }
    Ok(())
}

// Physical copies inherit system identifier and OIDs. Require a distinct
// administrator-provisioned node name outside the replicated data directory.
async fn verify_primary(conn: &mut AnyConnection, pg: &PostgresTarget) -> Result<(), sqlx::Error> {
    sqlx::query(
        "SELECT 1 FROM pg_catalog.pg_control_system() s
        JOIN pg_catalog.pg_database d ON d.datname=pg_catalog.current_database()
        JOIN pg_catalog.pg_namespace n ON n.nspname=pg_catalog.current_schema()
        WHERE s.system_identifier::text=$1 AND d.oid::bigint=$2 AND n.oid::bigint=$3
        AND NOT pg_catalog.pg_is_in_recovery()
        AND EXISTS (SELECT 1 FROM pg_catalog.pg_settings WHERE name='cluster_name'
            AND source='command line' AND setting=$4)",
    )
    .bind(pg.system.to_string())
    .bind(i64::from(pg.database))
    .bind(i64::from(pg.namespace))
    .bind(&pg.node)
    .fetch_one(conn)
    .await?;
    Ok(())
}

pub(super) struct Fence {
    library: uuid::Uuid,
    epoch: String,
    sqlite_hooks: String,
    postgres: Option<(Arc<ScopeLease>, PostgresTarget)>,
}

impl Fence {
    pub(super) async fn bootstrap(
        connection: &mut AnyConnection,
        backend: Backend,
        binding: Option<&mut fluxdown_storage_guard::LibraryBinding>,
        scope: Option<Arc<ScopeLease>>,
    ) -> Result<Self, DbError> {
        let postgres = if backend == Backend::Postgres {
            let scope = scope
                .ok_or_else(|| DbError::InvalidConfig("missing PostgreSQL assignment".into()))?;
            let target = scope.postgres_target()?.clone();
            Some((scope, target))
        } else {
            None
        };
        let epoch = uuid::Uuid::new_v4().to_string();
        let mut tx = match backend {
            Backend::Sqlite => {
                require_full_sync(connection).await?;
                connection.begin_with("BEGIN IMMEDIATE").await?
            }
            Backend::Postgres => {
                let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
                    .bind(POSTGRES_ENGINE_ADVISORY_LOCK)
                    .fetch_one(&mut *connection)
                    .await?;
                if !locked {
                    return Err(DbError::WriterLeaseHeld("PostgreSQL advisory lock".into()));
                }
                let mut tx = connection.begin().await?;
                sqlx::query("SET LOCAL synchronous_commit = on")
                    .execute(&mut *tx)
                    .await?;
                tx
            }
        };
        if let Some((scope, target)) = &postgres {
            scope.verify()?;
            verify_primary(&mut tx, target).await?;
            if !target.initialize {
                sqlx::query(
                    "SELECT 1 FROM fluxdown_writer WHERE slot=1 AND library_id=$1 FOR UPDATE",
                )
                .bind(uuid::Uuid::from_bytes(target.library).to_string())
                .fetch_one(&mut *tx)
                .await?;
            }
        }
        if let Some(bound) = binding.as_ref().filter(|b| b.requires_identity()) {
            let existing = sqlx::query_scalar::<_, String>(
                "SELECT library_id FROM fluxdown_writer WHERE slot=1",
            )
            .fetch_optional(&mut *tx)
            .await?;
            if existing
                .as_deref()
                .and_then(|id| uuid::Uuid::parse_str(id).ok())
                != Some(uuid::Uuid::from_bytes(bound.library()))
            {
                return Err(DbError::InvalidConfig(
                    "missing or changed library identity".into(),
                ));
            }
        } else {
            sqlx::query(OWNER).execute(&mut *tx).await?;
        }
        // The upsert serializes takeover with every admitted PostgreSQL transaction.
        let holder = match backend {
            Backend::Postgres => {
                sqlx::query_scalar::<_, i32>("SELECT pg_backend_pid()")
                    .fetch_one(&mut *tx)
                    .await?
            }
            Backend::Sqlite => 0,
        };
        let proposed = binding
            .as_ref()
            .map(|b| b.library())
            .or_else(|| postgres.as_ref().map(|(_, target)| target.library))
            .map_or_else(uuid::Uuid::new_v4, uuid::Uuid::from_bytes);
        let library = sqlx::query_scalar::<_, String>("INSERT INTO fluxdown_writer(slot,library_id,epoch,holder,lock_key) VALUES(1,$1,$2,$3,$4)
            ON CONFLICT(slot) DO UPDATE SET epoch=excluded.epoch,holder=excluded.holder,lock_key=excluded.lock_key RETURNING library_id")
            .bind(proposed.to_string()).bind(&epoch).bind(holder).bind(POSTGRES_ENGINE_ADVISORY_LOCK)
            .fetch_one(&mut *tx).await?;
        let library = uuid::Uuid::parse_str(&library)
            .map_err(|_| DbError::InvalidConfig("invalid library identity".into()))?;
        if postgres.is_some() && library != proposed {
            return Err(DbError::InvalidConfig(
                "PostgreSQL library identity changed".into(),
            ));
        }
        if let Some(binding) = binding {
            binding.bind(*library.as_bytes())?;
        }
        if backend == Backend::Postgres {
            // On reopen the previous schema's triggers already guard migration DML.
            sqlx::query("SELECT set_config('fluxdown.writer_epoch',$1,true), set_config('fluxdown.library_id',$2,true)")
                .bind(&epoch)
                .bind(library.to_string())
                .execute(&mut *tx)
                .await?;
        }
        Schema {
            backend,
            connection: &mut tx,
        }
        .migrate()
        .await?;
        let mut sqlite_hooks = String::new();
        match backend {
            Backend::Sqlite => {
                let tables = sqlx::query_scalar::<_,String>("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' AND name <> 'fluxdown_writer'")
                    .fetch_all(&mut *tx).await?;
                for (index, table) in tables.iter().enumerate() {
                    let name = table.replace('"', "\"\"");
                    for action in ["INSERT", "UPDATE", "DELETE"] {
                        writeln!(sqlite_hooks, "CREATE TEMP TRIGGER fd_{index}_{action} BEFORE {action} ON main.\"{name}\" WHEN NOT EXISTS (SELECT 1 FROM main.fluxdown_writer WHERE slot=1 AND library_id='{library}' AND epoch='{epoch}') BEGIN SELECT RAISE(ABORT,'expired engine writer'); END;")
                            .map_err(|_| DbError::InvalidConfig("cannot encode writer fence".into()))?;
                    }
                }
            }
            Backend::Postgres => {
                sqlx::raw_sql(PG_FUNCTION).execute(&mut *tx).await?;
                // Never install triggers on unrelated tables in a shared PostgreSQL schema.
                for table in super::POSTGRES_SCHEMA.lines().filter_map(|line| {
                    line.strip_prefix("CREATE TABLE IF NOT EXISTS ")
                        .and_then(|rest| rest.split_whitespace().next())
                }) {
                    let ddl = format!(
                        "DROP TRIGGER IF EXISTS fluxdown_check_writer ON {table}; CREATE TRIGGER fluxdown_check_writer BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE ON {table} FOR EACH STATEMENT EXECUTE FUNCTION fluxdown_require_writer()"
                    );
                    sqlx::raw_sql(AssertSqlSafe(ddl)).execute(&mut *tx).await?;
                    sqlx::query("SELECT 1 FROM pg_trigger WHERE tgrelid=to_regclass($1) AND tgname='fluxdown_check_writer' AND tgenabled='O' AND tgtype=62 AND tgfoid='fluxdown_require_writer()'::regprocedure")
                        .bind(table).fetch_one(&mut *tx).await?;
                }
            }
        }
        tx.commit().await?;
        Ok(Self {
            library,
            epoch,
            sqlite_hooks,
            postgres,
        })
    }

    pub(super) async fn attach(&self, connection: &mut AnyConnection) -> Result<(), sqlx::Error> {
        if let Some((scope, target)) = &self.postgres {
            scope.verify()?;
            verify_primary(connection, target).await?;
        }
        let library = self.library.to_string();
        sqlx::query("SELECT 1 FROM fluxdown_writer WHERE slot=1 AND library_id=$1 AND epoch=$2")
            .bind(&library)
            .bind(&self.epoch)
            .fetch_one(&mut *connection)
            .await?;
        if connection.backend_name() == "SQLite" {
            sqlx::raw_sql(AssertSqlSafe(self.sqlite_hooks.as_str()))
                .execute(&mut *connection)
                .await?;
        } else {
            sqlx::query("SELECT set_config('fluxdown.writer_epoch',$1,false), set_config('fluxdown.library_id',$2,false)")
                .bind(&self.epoch)
                .bind(library)
                .execute(connection)
                .await?;
        }
        Ok(())
    }
}

const PG_FUNCTION: &str = "CREATE OR REPLACE FUNCTION fluxdown_require_writer() RETURNS trigger LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
DECLARE owner fluxdown_writer%ROWTYPE;
BEGIN
    SELECT * INTO STRICT owner FROM fluxdown_writer WHERE slot=1 FOR SHARE;
    IF owner.library_id IS DISTINCT FROM current_setting('fluxdown.library_id', true)
        OR owner.epoch IS DISTINCT FROM current_setting('fluxdown.writer_epoch', true) OR NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_locks WHERE locktype='advisory' AND granted AND mode='ExclusiveLock'
        AND database=(SELECT oid FROM pg_catalog.pg_database WHERE datname=current_database())
        AND pid=owner.holder AND classid=(owner.lock_key >> 32)::oid
        AND objid=(owner.lock_key & 4294967295)::oid AND objsubid=1
    ) THEN RAISE EXCEPTION 'expired engine writer'; END IF;
    RETURN NULL;
END $$";

#[cfg(test)]
mod tests {
    use crate::db::{Db, DbError};

    #[tokio::test]
    async fn same_epoch_cannot_authorize_a_different_library() -> Result<(), DbError> {
        use sqlx::Connection;
        sqlx::any::install_default_drivers();
        let mut connection = sqlx::AnyConnection::connect("sqlite::memory:").await?;
        let fence =
            super::Fence::bootstrap(&mut connection, super::Backend::Sqlite, None, None).await?;
        fence.attach(&mut connection).await?;
        sqlx::query("UPDATE fluxdown_writer SET library_id=$1")
            .bind(uuid::Uuid::new_v4().to_string())
            .execute(&mut connection)
            .await?;
        assert!(
            sqlx::query("INSERT INTO config(key,value) VALUES('marker','wrong')")
                .execute(&mut connection)
                .await
                .is_err()
        );
        assert!(matches!(
            fence.attach(&mut connection).await,
            Err(sqlx::Error::RowNotFound)
        ));
        connection.close().await?;
        Ok(())
    }

    #[tokio::test]
    async fn sqlite_retired_pool_cannot_write_after_takeover() -> Result<(), DbError> {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        std::fs::create_dir(&dir)?;
        let (db, guard) = Db::open_exclusive(&dir).await?;
        db.set_config("test", "old").await?;
        let old = db.pool.clone();
        drop((db, guard));
        let (next, guard) = Db::open_exclusive(&dir).await?;
        next.set_config("test", "new").await?;
        assert!(
            sqlx::query("DELETE FROM config")
                .execute(&old)
                .await
                .is_err()
        );
        assert_eq!(next.get_config("test").await?.as_deref(), Some("new"));
        old.close().await;
        next.pool.close().await;
        drop((next, guard));
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }

    impl Db {
        pub(crate) async fn isolated_pg_output()
        -> Result<(tempfile::TempDir, Self, std::path::PathBuf), DbError> {
            let url = std::env::var("PG_TEST_URL").unwrap();
            let temp = tempfile::tempdir()?;
            let dir = temp.path().join("removal");
            std::fs::create_dir(&dir)?;
            let (db, _guard) =
                Self::open_registered(&dir, Some(&url), assignment(&dir, "primary-a", true)?)
                    .await?;
            let output = dir.with_extension("output").canonicalize()?;
            Ok((temp, db, output))
        }
    }

    fn assignment(
        dir: &std::path::Path,
        node: &str,
        initialize: bool,
    ) -> std::io::Result<super::ScopeLease> {
        use fluxdown_storage_guard::{Role, identity, open_directory};
        use std::fs::{self, File};
        let control = dir.with_extension("control");
        fs::create_dir(&control)?;
        let root = dir.canonicalize()?;
        let chain = root
            .ancestors()
            .map(|p| identity(&open_directory(p)?))
            .collect::<std::io::Result<Vec<_>>>()?;
        let temp = control.join("new");
        let fence = identity(&File::create_new(&temp)?)?;
        fs::rename(
            temp,
            control.join(format!("{:x}-{:x}.lock", fence.0, fence.1)),
        )?;
        let ledger = control.join("libraries");
        fs::write(&ledger, b"FluxDown-Libraries:1\n")?;
        let output = dir.with_extension("output");
        fs::create_dir_all(&output)?;
        let index = serde_json::json!({"version":1, "revision":1,
            "libraries":identity(&File::open(ledger)?)?, "scopes":[{
            "root":root,"chain":chain,"grants":[{"role":"engine","fence":fence}],
            "postgres":{"library":([19u8;16]),"revision":1,"node":node,
            "system":std::env::var("PG_TEST_SYSTEM").unwrap().parse::<u64>().unwrap(),
            "database":5,"namespace":2200,"history_verified":true,
            "former_primary_fenced":true,"initialize":initialize}}]});
        crate::storage_fixture::publish(&control, index, &[(&output, [19; 16])])?
            .acquire(&root, Role::Engine)
    }

    #[tokio::test]
    #[ignore = "requires physical PG_TEST_COPY of the PG_TEST_SYSTEM fixture"]
    async fn pg_smoke_copy_requires_explicit_transfer() -> Result<(), DbError> {
        let url = std::env::var("PG_TEST_COPY").unwrap();
        let temp = tempfile::tempdir()?;
        let dir = temp.path().join("copy");
        std::fs::create_dir(&dir)?;
        let old = assignment(&dir, "primary-a", false)?;
        assert!(matches!(
            Db::open_registered(&dir, Some(&url), old).await,
            Err(DbError::Sqlx(sqlx::Error::RowNotFound))
        ));
        std::fs::remove_dir_all(dir.with_extension("control"))?;
        let approved = assignment(&dir, "primary-b", false)?;
        let (db, guard) = Db::open_registered(&dir, Some(&url), approved).await?;
        assert_eq!(db.get_config("test").await?.as_deref(), Some("new"));
        guard.verify_lease().await?;
        db.set_config("test", "transferred").await?;
        db.close().await;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires isolated PG_TEST_URL"]
    async fn pg_smoke_fences_lost_session() -> Result<(), DbError> {
        let url = std::env::var("PG_TEST_URL").unwrap();
        let temp = tempfile::tempdir()?;
        let dir = temp.path().join("first");
        std::fs::create_dir(&dir)?;
        let (db, guard) =
            Db::open_registered(&dir, Some(&url), assignment(&dir, "primary-a", true)?).await?;
        db.set_config("test", "old").await?;
        guard.verify_lease().await?;
        let output = dir.with_extension("output").canonicalize()?;
        #[cfg(windows)]
        let output = std::path::PathBuf::from(output.to_str().unwrap().trim_start_matches(r"\\?\"));
        let row = super::super::NewTaskRow {
            id: "registered",
            url: "https://example.test/one",
            file_name: "one",
            status: 2,
            save_dir: output.to_str().unwrap(),
            ..Default::default()
        };
        db.insert_new_tasks(std::slice::from_ref(&row), None)
            .await?;
        db.hold_destinations([row.save_dir]).await?;
        assert!(db.hold_destinations([dir.to_str().unwrap()]).await.is_err());
        let mut owner = guard
            .lease
            .postgres_connection
            .as_ref()
            .unwrap()
            .lock()
            .await;
        sqlx::query("SELECT pg_advisory_unlock_all()")
            .execute(&mut *owner)
            .await?;
        drop(owner);
        assert!(guard.verify_lease().await.is_err());
        assert!(matches!(
            db.hold_destinations([row.save_dir]).await,
            Err(DbError::WriterLeaseHeld(_))
        ));
        assert!(db.set_config("test", "stale").await.is_err());
        let other = temp.path().join("other");
        std::fs::create_dir(&other)?;
        let (next, new_guard) =
            Db::open_registered(&other, Some(&url), assignment(&other, "primary-a", false)?)
                .await?;
        next.set_config("test", "new").await?;
        assert!(db.set_config("test", "stale").await.is_err());
        assert_eq!(next.get_config("test").await?.as_deref(), Some("new"));
        db.pool.close().await;
        next.pool.close().await;
        drop((db, guard, next, new_guard));
        Ok(())
    }
}
