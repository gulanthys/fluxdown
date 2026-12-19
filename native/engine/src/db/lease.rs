//! SQLite has two independent owners: the host workspace and the actual database.
use std::fs::{self, File};
use std::path::{Path, PathBuf};

use sqlx::{any::AnyConnectOptions, sqlite::SqliteConnectOptions};

use super::{Db, DbError, EngineWriteGuard, WriterLease};
use std::sync::Arc;

pub(super) struct HeldLock {
    file: File,
    path: PathBuf,
}

impl HeldLock {
    fn acquire(path: PathBuf) -> Result<Self, DbError> {
        regular_or_missing(&path)?;
        let file = fluxdown_storage_guard::try_lock(&path)?
            .ok_or_else(|| DbError::WriterLeaseHeld(path.display().to_string()))?;
        Ok(Self { file, path })
    }

    fn verify(&self) -> Result<(), DbError> {
        fluxdown_storage_guard::verify_lock(&self.file, &self.path)?;
        Ok(())
    }
}

impl WriterLease {
    pub(super) fn verify_files(&self) -> Result<(), DbError> {
        self.workspace_lock.verify()?;
        if let Some(staging) = &self.staging {
            staging.verify(
                self.workspace_lock
                    .path
                    .parent()
                    .ok_or_else(|| DbError::InvalidConfig("missing workspace parent".into()))?,
            )?;
        }
        if let Some(lock) = &self.database_lock {
            lock.verify()?;
        }
        if let Some(binding) = &self.binding {
            binding.verify()?;
        }
        if let Some(scope) = &self.workspace_scope {
            scope.verify()?;
        }
        Ok(())
    }
}

impl EngineWriteGuard {
    pub(crate) fn verify_files(&self) -> Result<(), DbError> {
        self.lease.verify_files()
    }

    /// Start local diagnostics without making the subscriber a database owner.
    ///
    /// ```no_run
    /// # fn start(guard: &fluxdown_engine::db::EngineWriteGuard) -> Result<(), fluxdown_engine::logger::LoggerInitError> {
    /// let _session = guard.start_logging()?;
    /// # Ok(()) }
    /// ```
    pub fn start_logging(
        &self,
    ) -> Result<crate::logger::LogSession, crate::logger::LoggerInitError> {
        let lease = Arc::downgrade(&self.lease);
        let path = &self.lease.workspace_lock.path;
        let root =
            path.parent()
                .ok_or_else(|| crate::logger::LoggerInitError::CreateDirectory {
                    path: path.clone(),
                    source: std::io::Error::other("missing workspace root"),
                })?;
        crate::logger::init_guarded(root, move || {
            lease
                .upgrade()
                .ok_or_else(|| std::io::Error::other("engine stopped"))?
                .verify_files()
                .map_err(std::io::Error::other)
        })
    }

    pub(super) fn unshared(&mut self) -> Result<&mut WriterLease, DbError> {
        Arc::get_mut(&mut self.lease)
            .ok_or_else(|| DbError::InvalidConfig("writer already bound".into()))
    }

    pub(crate) fn check_binding(&self, db: &Db, dir: &Path) -> Result<(), DbError> {
        if db.pool.is_closed()
            || !db
                .writer
                .as_ref()
                .is_some_and(|owner| Arc::ptr_eq(owner, &self.lease))
        {
            return Err(DbError::InvalidConfig(
                "writer does not own this database and workspace".into(),
            ));
        }
        self.verify_files()?;
        let workspace = &self.lease.workspace_lock;
        if workspace.path.parent() != Some(dir) {
            fluxdown_storage_guard::verify_lock(&workspace.file, &dir.join("engine.lock"))?;
        }
        Ok(())
    }
}

fn regular_or_missing(path: &Path) -> Result<(), DbError> {
    match fs::symlink_metadata(path) {
        Ok(meta)
            if meta.is_file() && crate::file_hash::file_identity(path, &meta, true)?.is_none() =>
        {
            Ok(())
        }
        Ok(_) => Err(DbError::InvalidConfig(format!(
            "ambiguous database or lock file: {}",
            path.display()
        ))),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn acquire_engine_file_lease(dir: &Path) -> Result<EngineWriteGuard, DbError> {
    fs::create_dir_all(dir)?;
    Ok(EngineWriteGuard {
        lease: Arc::new(WriterLease {
            workspace_lock: HeldLock::acquire(dir.join("engine.lock"))?,
            staging: None,
            database_lock: None,
            binding: None,
            postgres_connection: None,
            workspace_scope: None,
            released: tokio::sync::watch::channel(()).0,
        }),
    })
}

pub(super) fn default_library(dir: &Path) -> Result<EngineWriteGuard, DbError> {
    if dir.to_str().is_none() {
        return Err(DbError::InvalidConfig(
            "SQLite directory is not UTF-8".into(),
        ));
    }
    #[cfg(any(windows, test))]
    if crate::data_dir::portable_destination(dir)? {
        return Err(DbError::InvalidConfig(
            "portable database requires registered storage".into(),
        ));
    }
    let guard = acquire_engine_file_lease(dir)?;
    check_sqlite_group(&dir.join("flux_down.db"))?;
    Ok(guard)
}

// SQLite may write or delete any of these before the first schema statement.
// A lone journal is not evidence that this is a new, empty database.
fn check_sqlite_group(path: &Path) -> Result<(), DbError> {
    regular_or_missing(path)?;
    let present = path.try_exists()?;
    let mut wal = false;
    for suffix in ["-wal", "-shm", "-journal"] {
        let mut member = path.as_os_str().to_owned();
        member.push(suffix);
        let member = Path::new(&member);
        regular_or_missing(member)?;
        if member.try_exists()? {
            if !present || (suffix == "-journal" && wal) {
                return Err(DbError::InvalidConfig(
                    "ambiguous SQLite recovery group".into(),
                ));
            }
            wal = true;
        }
    }
    Ok(())
}

pub(super) fn is_memory(any: &AnyConnectOptions) -> bool {
    matches!(
        any.database_url.as_str().split('?').next(),
        Some("sqlite::memory:" | "sqlite://:memory:")
    ) || any
        .database_url
        .query_pairs()
        .any(|(key, value)| key == "mode" && value == "memory")
}

impl Db {
    /// Inspect a cold, administrator-isolated SQLite member without bootstrapping it.
    /// A zero-byte member or a recognized pre-identity schema has no library yet.
    ///
    /// ```no_run
    /// # async fn inspect(path: &std::path::Path) -> Result<(), fluxdown_engine::db::DbError> {
    /// let _identity = fluxdown_engine::db::Db::deployment_identity(path).await?;
    /// # Ok(()) }
    /// ```
    pub async fn deployment_identity(path: &Path) -> Result<Option<[u8; 16]>, DbError> {
        use sqlx::Connection as _;
        check_sqlite_group(path)?;
        let file = fluxdown_storage_guard::open_regular(path)?;
        for suffix in ["-wal", "-shm", "-journal"] {
            let mut sidecar = path.as_os_str().to_owned();
            sidecar.push(suffix);
            if Path::new(&sidecar).try_exists()? {
                return Err(DbError::InvalidConfig(
                    "SQLite must be checkpointed and closed before registration".into(),
                ));
            }
        }
        if file.metadata()?.len() == 0 {
            return Ok(None);
        }
        let options = SqliteConnectOptions::new()
            .filename(path)
            .read_only(true)
            .immutable(true);
        let mut connection = sqlx::SqliteConnection::connect_with(&options).await?;
        let result = inspect_cold_member(&mut connection).await;
        connection.close().await?;
        fluxdown_storage_guard::verify_lock(&file, path)?;
        result
    }

    /// Resolve the file the driver will open, without touching the filesystem.
    /// PostgreSQL and memory databases have no local database file.
    ///
    /// ```
    /// use fluxdown_engine::db::Db;
    /// assert_eq!(Db::database_file("sqlite::memory:")?, None);
    /// # Ok::<(), fluxdown_engine::db::DbError>(())
    /// ```
    pub fn database_file(url: &str) -> Result<Option<std::path::PathBuf>, DbError> {
        if super::Backend::from_url(url)? == super::Backend::Postgres {
            return Ok(None);
        }
        // Use the same URL normalization and percent decoding as the Any driver.
        let any: AnyConnectOptions = url.parse()?;
        let options = SqliteConnectOptions::try_from(&any)?;
        if is_memory(&any) {
            return Ok(None);
        }
        let path = options.get_filename();
        if path.as_os_str().is_empty() || path.to_string_lossy().starts_with("file:") {
            return Err(DbError::InvalidConfig("ambiguous SQLite filename".into()));
        }
        Ok(Some(std::path::absolute(path)?))
    }
}

async fn inspect_cold_member(db: &mut sqlx::SqliteConnection) -> Result<Option<[u8; 16]>, DbError> {
    let integrity: String = sqlx::query_scalar("PRAGMA quick_check")
        .fetch_one(&mut *db)
        .await?;
    let tables: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM sqlite_master WHERE type='table' AND name IN ('tasks','config')",
    )
    .fetch_one(&mut *db)
    .await?;
    if integrity != "ok" || tables != 2 {
        return Err(DbError::InvalidConfig(
            "unknown or damaged SQLite library".into(),
        ));
    }
    sqlx::query("SELECT id, url, file_name, save_dir, status, downloaded_bytes FROM tasks LIMIT 0")
        .execute(&mut *db)
        .await?;
    sqlx::query("SELECT key, value FROM config LIMIT 0")
        .execute(&mut *db)
        .await?;
    let owner: Option<String> = sqlx::query_scalar(
        "SELECT type FROM sqlite_master WHERE name='fluxdown_writer' COLLATE NOCASE",
    )
    .fetch_optional(&mut *db)
    .await?;
    if owner.is_none() {
        return Ok(None);
    }
    if owner.as_deref() != Some("table") {
        return Err(DbError::InvalidConfig(
            "invalid library identity table".into(),
        ));
    }
    let raw: String = sqlx::query_scalar(
        "SELECT library_id FROM fluxdown_writer WHERE slot=1 AND (SELECT count(*) FROM fluxdown_writer)=1",
    ).fetch_one(&mut *db).await?;
    uuid::Uuid::parse_str(&raw)
        .ok()
        .filter(|id| !id.is_nil())
        .map(|id| Some(*id.as_bytes()))
        .ok_or_else(|| DbError::InvalidConfig("invalid library identity".into()))
}

pub(super) fn registered_sqlite(
    url: &str,
    dir: &Path,
    member: fluxdown_storage_guard::ScopeLease,
    workspace: Option<fluxdown_storage_guard::ScopeLease>,
) -> Result<EngineWriteGuard, DbError> {
    let path = Db::database_file(url)?
        .ok_or_else(|| DbError::InvalidConfig("expected SQLite member".into()))?;
    member.check_member(&path)?;
    let fresh = *uuid::Uuid::new_v4().as_bytes();
    #[cfg(any(windows, test))]
    if crate::data_dir::portable_destination(
        path.parent()
            .ok_or_else(|| DbError::InvalidConfig("missing SQLite parent".into()))?,
    )? {
        let host = workspace
            .map(|scope| {
                let mut guard = acquire_engine_file_lease(dir)?;
                guard.unshared()?.workspace_scope = Some(Arc::new(scope));
                Ok::<_, DbError>(guard)
            })
            .transpose()?;
        let (library, binding) = crate::data_dir::prepare_portable_database(member, &path, fresh)?;
        check_sqlite_group(&path)?;
        let mut guard = match host {
            Some(host) => attach_library(host, library)?,
            None => library,
        };
        guard.unshared()?.binding = Some(binding);
        return Ok(guard);
    }
    let mut guard = sqlite_file(&path, dir)?;
    let writer = guard.unshared()?;
    writer.workspace_scope = workspace.map(Arc::new);
    writer.binding = Some(member.reserve_library(&path, fresh)?);
    Ok(guard)
}

fn attach_library(
    mut guard: EngineWriteGuard,
    library: EngineWriteGuard,
) -> Result<EngineWriteGuard, DbError> {
    let library = Arc::try_unwrap(library.lease)
        .map_err(|_| DbError::InvalidConfig("library already bound".into()))?;
    guard.unshared()?.database_lock = Some(library.workspace_lock);
    Ok(guard)
}

pub(super) fn sqlite(url: &str, workspace: &Path) -> Result<EngineWriteGuard, DbError> {
    match Db::database_file(url)? {
        Some(path) => sqlite_file(&path, workspace),
        None => acquire_engine_file_lease(workspace),
    }
}

fn sqlite_file(path: &Path, workspace: &Path) -> Result<EngineWriteGuard, DbError> {
    let parent = path
        .parent()
        .ok_or_else(|| DbError::InvalidConfig("missing SQLite parent".into()))?;
    let name = path
        .file_name()
        .ok_or_else(|| DbError::InvalidConfig("missing SQLite filename".into()))?;
    if name.eq_ignore_ascii_case("flux_down.db") {
        fs::create_dir_all(workspace)?;
        if fs::canonicalize(workspace)? == fs::canonicalize(parent)? {
            return default_library(parent);
        }
        let guard = acquire_engine_file_lease(workspace)?;
        return attach_library(guard, default_library(parent)?);
    }
    if name.eq_ignore_ascii_case("engine.lock")
        || name.as_encoded_bytes().ends_with(b".engine.lock")
    {
        return Err(DbError::InvalidConfig(
            "SQLite filename conflicts with engine lock".into(),
        ));
    }
    let mut guard = acquire_engine_file_lease(workspace)?;
    let mut sidecar = path.as_os_str().to_owned();
    sidecar.push(".engine.lock");
    guard.unshared()?.database_lock = Some(HeldLock::acquire(sidecar.into())?);
    check_sqlite_group(path)?;
    Ok(guard)
}

#[cfg(test)]
mod tests {
    use crate::db::{Db, DbError, sqlite_url};
    use crate::storage_fixture;
    use std::fs;

    #[tokio::test]
    async fn deployment_inspection_is_cold_and_never_repairs_missing_identity() -> anyhow::Result<()>
    {
        use sqlx::Connection as _;
        let root = tempfile::tempdir()?;
        let path = root.path().join("flux_down.db");
        fs::File::create_new(&path)?;
        assert_eq!(Db::deployment_identity(&path).await?, None);
        let options = sqlx::sqlite::SqliteConnectOptions::new().filename(&path);
        let mut db = sqlx::SqliteConnection::connect_with(&options).await?;
        sqlx::raw_sql("CREATE TABLE tasks(id TEXT, url TEXT, file_name TEXT, save_dir TEXT, status INTEGER, downloaded_bytes INTEGER);
            CREATE TABLE config(key TEXT, value TEXT);").execute(&mut db).await?;
        db.close().await?;
        let before = fs::read(&path)?;
        assert_eq!(Db::deployment_identity(&path).await?, None);
        assert_eq!(fs::read(&path)?, before);
        let mut db = sqlx::SqliteConnection::connect_with(&options).await?;
        sqlx::query("CREATE TABLE fluxdown_writer(slot INTEGER, library_id TEXT)")
            .execute(&mut db)
            .await?;
        db.close().await?;
        assert!(Db::deployment_identity(&path).await.is_err());
        let mut db = sqlx::SqliteConnection::connect_with(&options).await?;
        let id = uuid::Uuid::new_v4();
        sqlx::query("INSERT INTO fluxdown_writer VALUES(1,?)")
            .bind(id.to_string())
            .execute(&mut db)
            .await?;
        db.close().await?;
        assert_eq!(Db::deployment_identity(&path).await?, Some(*id.as_bytes()));
        fs::write(root.path().join("flux_down.db-wal"), b"pending")?;
        assert!(Db::deployment_identity(&path).await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn external_grants_must_share_an_index_and_survive_the_guard() -> Result<(), DbError> {
        use fluxdown_storage_guard::Role;

        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let work = root.join("work");
        let other = root.join("other");
        fs::create_dir_all(&work)?;
        fs::create_dir(&other)?;
        let index = storage_fixture::provision(
            &root.join("control"),
            &[(&work, &["engine"]), (&other, &["engine"])],
        )?;
        let different =
            storage_fixture::provision(&root.join("different"), &[(&other, &["engine"])])?;
        let url = sqlite_url(&other.join("flux_down.db"));
        assert!(
            Db::open_registered_external(
                &work,
                &url,
                index.acquire(&work, Role::Engine)?,
                different.acquire(&other, Role::Engine)?,
            )
            .await
            .is_err()
        );
        assert!(work.read_dir()?.next().is_none());
        assert!(other.read_dir()?.next().is_none());
        let (db, guard) = Db::open_registered_external(
            &work,
            &url,
            index.acquire(&work, Role::Engine)?,
            index.acquire(&other, Role::Engine)?,
        )
        .await?;
        guard.check_binding(&db, &work)?;
        guard.verify_lease().await?;
        drop(guard);
        for dir in [&work, &other] {
            assert_eq!(
                index.acquire(dir, Role::Engine).err().unwrap().kind(),
                std::io::ErrorKind::WouldBlock
            );
        }
        db.close().await;
        drop(db);
        for dir in [&work, &other] {
            drop(index.acquire(dir, Role::Engine)?);
        }
        drop((index, different));
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn explicit_library_excludes_other_workspaces_and_default_open() -> Result<(), DbError> {
        let root = std::env::temp_dir().join(format!("fd-lease-{}-%23#db", uuid::Uuid::new_v4()));
        fs::create_dir_all(&root)?;
        let first = root.join("first");
        let second = root.join("second");
        for name in ["flux_down.db", "other.db"] {
            let path = root.join(name);
            let url = sqlite_url(&path);
            assert_eq!(Db::database_file(&url)?.as_deref(), Some(path.as_path()));
            assert!(!path.exists());
            let (db, held) = Db::connect_exclusive(&url, &first).await?;
            assert!(path.is_file());
            assert!(matches!(
                Db::connect_exclusive(&url, &second).await,
                Err(DbError::WriterLeaseHeld(_))
            ));
            if name == "flux_down.db" {
                assert!(matches!(
                    Db::open_exclusive(&root).await,
                    Err(DbError::WriterLeaseHeld(_))
                ));
            }
            held.check_binding(&db, &first)?;
            assert!(held.check_binding(&db, &second).is_err());
            let worker = db.clone();
            drop(held);
            drop(db);
            assert!(matches!(
                Db::connect_exclusive(&url, &second).await,
                Err(DbError::WriterLeaseHeld(_))
            ));
            worker.close().await;
            drop(worker);
            let (next, next_guard) = Db::connect_exclusive(&url, &second).await?;
            let foreign = Db::connect("sqlite::memory:").await?;
            assert!(next_guard.check_binding(&foreign, &second).is_err());
            foreign.close().await;
            next.close().await;
            assert!(next_guard.check_binding(&next, &second).is_err());
            drop(next);
            drop(next_guard);
        }
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn lost_lock_blocks_heartbeat_and_engine_handoff() -> Result<(), DbError> {
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        fs::create_dir(&root)?;
        let workspace = root.join("workspace");
        for (name, lock) in [
            ("other.db", workspace.join("engine.lock")),
            ("other.db", root.join("other.db.engine.lock")),
            ("flux_down.db", root.join("engine.lock")),
        ] {
            let url = sqlite_url(&root.join(name));
            let (db, held) = Db::connect_exclusive(&url, &workspace).await?;
            held.verify_lease().await?;
            fs::remove_file(&lock)?;
            assert!(held.verify_lease().await.is_err());
            assert!(held.check_binding(&db, &workspace).is_err());
            assert!(!lock.try_exists()?);
            fs::write(&lock, b"replacement")?;
            assert!(held.verify_lease().await.is_err());
            assert!(held.check_binding(&db, &workspace).is_err());
            assert_eq!(fs::read(&lock)?, b"replacement");
            let replacement = fluxdown_storage_guard::try_lock(&lock)?;
            assert!(replacement.is_some());
            drop(replacement);
            db.close().await;
            drop((db, held));
            let (db, next) = Db::connect_exclusive(&url, &workspace).await?;
            next.verify_lease().await?;
            db.close().await;
        }
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn recovery_files_cannot_alias_or_authorize_a_new_library() -> Result<(), DbError> {
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        fs::create_dir(&root)?;
        let original = root.join("other");
        let main = root.join("flux_down.db");
        fs::write(&original, b"preserve")?;
        for suffix in ["-wal", "-shm", "-journal"] {
            let sidecar = root.join(format!("flux_down.db{suffix}"));
            fs::write(&sidecar, b"orphan")?;
            assert!(matches!(
                Db::open_exclusive(&root).await,
                Err(DbError::InvalidConfig(_))
            ));
            assert!(!main.try_exists()?);
            assert_eq!(fs::read(&sidecar)?, b"orphan");
            fs::remove_file(&sidecar)?;
            fs::write(&main, b"original db")?;
            fs::hard_link(&original, &sidecar)?;
            assert!(matches!(
                Db::open_exclusive(&root).await,
                Err(DbError::InvalidConfig(_))
            ));
            assert_eq!(fs::read(&main)?, b"original db");
            assert_eq!(fs::read(&original)?, b"preserve");
            fs::remove_file(sidecar)?;
            fs::remove_file(&main)?;
        }
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn linked_database_is_rejected_before_initialization() -> Result<(), DbError> {
        let root = std::env::temp_dir().join(format!("fd-linked-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&root)?;
        let original = root.join("original");
        let db = root.join("flux_down.db");
        fs::write(&original, b"preserve")?;
        fs::hard_link(&original, &db)?;
        assert!(matches!(
            super::default_library(&root),
            Err(DbError::InvalidConfig(_))
        ));
        fs::remove_file(&db)?;
        std::os::unix::fs::symlink(&original, &db)?;
        assert!(matches!(
            super::default_library(&root),
            Err(DbError::InvalidConfig(_))
        ));
        assert_eq!(fs::read(original)?, b"preserve");
        fs::remove_dir_all(root)?;
        Ok(())
    }
}
