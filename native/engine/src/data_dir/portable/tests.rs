use super::history::{PLAN, SELECTED, VERIFIED};
use super::{CONTROL, DB, LEGACY_PENDING, PORTABLE_DATA_DIR, SHM, WAL, prepare};
use crate::db::{Db, DbError, acquire_engine_file_lease};
use crate::storage_fixture;
use fluxdown_storage_guard::Role;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode};
use sqlx::{Connection as _, SqliteConnection};
use std::cell::RefCell;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

// Only the test's synchronous prepare call observes this failure. It fires
// after the real publication, before the caller can observe success.
thread_local! {
    static INTERRUPT: RefCell<Option<PathBuf>> = const { RefCell::new(None) };
}

pub(super) fn after_publication(destination: &Path) -> io::Result<()> {
    INTERRUPT.with_borrow_mut(|point| {
        if point
            .as_ref()
            .is_some_and(|path| destination.ends_with(path))
        {
            *point = None;
            return Err(io::ErrorKind::Interrupted.into());
        }
        Ok(())
    })
}

struct Layout {
    root: PathBuf,
    target: PathBuf,
}

impl Layout {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!("fluxdown-portable-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&root).unwrap();
        let target = root.join(PORTABLE_DATA_DIR);
        fs::create_dir(&target).unwrap();
        Self { root, target }
    }

    fn interrupt(&self, point: impl Into<PathBuf>) {
        let point = point.into();
        INTERRUPT.set(Some(point.clone()));
        let result = prepare(&self.root, &self.target);
        assert!(
            INTERRUPT.take().is_none(),
            "did not reach {point:?}: {result:?}"
        );
        assert!(result.is_err(), "continued after interruption at {point:?}");
    }
}

impl Drop for Layout {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.root) {
            eprintln!("clean up test layout {}: {error}", self.root.display());
        }
    }
}

#[tokio::test]
async fn portable_registration_precedes_both_engine_locks() {
    let layout = Layout::new();
    let control = Layout::new();
    let (root, target) = (&layout.root, &layout.target);
    fs::write(root.join("portable"), b"").unwrap();
    legacy_group(root).await;
    let registry =
        storage_fixture::provision(&control.root.join("index"), &[(target, &["engine"])]).unwrap();
    assert!(Db::open_exclusive(target).await.is_err());
    let scope = registry.acquire(target, Role::Engine).unwrap();
    assert!(Db::open_registered(target, None, scope).await.is_err());
    let scope = registry.acquire(target, Role::Engine).unwrap();
    let url = crate::db::sqlite_url(&target.join(DB));
    assert!(Db::open_registered(root, Some(&url), scope).await.is_err());
    for dir in [root, target] {
        assert!(!dir.join("engine.lock").exists());
    }
    assert!(!root.join(CONTROL).exists());
    assert!(root.join(WAL).is_file());
    assert!(!target.join(DB).exists());
}

#[tokio::test]
async fn registered_snapshot_survives_selection_loss_and_rejects_replacement() {
    for cut in [
        Path::new(CONTROL).join(SELECTED),
        PathBuf::from("candidate.db-wal"),
    ] {
        let layout = Layout::new();
        let control = Layout::new();
        let (root, target) = (&layout.root, &layout.target);
        // Seed the database away from the legacy directory: the current
        // writer creates an engine.lock which did not exist in this layout.
        let source = tempfile::tempdir().unwrap();
        let original = Db::open(source.path()).await.unwrap();
        original.close().await;
        drop(original);
        let fixture = root.join("fixture.db");
        fs::copy(source.path().join(DB), &fixture).unwrap();
        let mut connection = SqliteConnection::connect_with(
            &SqliteConnectOptions::new()
                .filename(&fixture)
                .journal_mode(SqliteJournalMode::Wal),
        )
        .await
        .unwrap();
        sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
            .execute(&mut connection)
            .await
            .unwrap();
        fs::copy(&fixture, root.join(DB)).unwrap();
        sqlx::query("INSERT INTO config(key,value) VALUES ('portable_marker','before')")
            .execute(&mut connection)
            .await
            .unwrap();
        fs::copy(root.join("fixture.db-wal"), root.join(WAL)).unwrap();
        connection.close().await.unwrap();
        fs::write(root.join("portable"), b"").unwrap();
        let registry = storage_fixture::provision(
            &control.root.join("index"),
            &[(root, &["legacyEngine"]), (target, &["engine"])],
        )
        .unwrap();
        let engine = || registry.acquire(target, Role::Engine).unwrap();
        let busy = registry.acquire(root, Role::LegacyEngine).unwrap();
        assert!(Db::open_registered(target, None, engine()).await.is_err());
        assert!(!root.join("engine.lock").exists());
        drop(busy);
        INTERRUPT.set(Some(cut));
        assert!(Db::open_registered(target, None, engine()).await.is_err());
        assert!(INTERRUPT.take().is_none());
        for expected in ["before", "after"] {
            let (db, held) = Db::open_registered(target, None, engine()).await.unwrap();
            held.verify_lease().await.unwrap();
            assert_eq!(
                db.get_config("portable_marker").await.unwrap().as_deref(),
                Some(expected)
            );
            db.set_config("portable_marker", "after").await.unwrap();
            db.close().await;
            drop((db, held));
        }
        let backup = target.join("original.db");
        fs::rename(target.join(DB), &backup).unwrap();
        fs::copy(&backup, target.join(DB)).unwrap();
        assert!(Db::open_registered(target, None, engine()).await.is_err());
        assert_eq!(
            fs::read(backup).unwrap(),
            fs::read(target.join(DB)).unwrap()
        );
    }
}

#[tokio::test]
async fn either_real_engine_lease_blocks_all_migration_and_releases_partial_lock() {
    for hold_old in [true, false] {
        let layout = Layout::new();
        let (root, target) = (&layout.root, &layout.target);
        legacy_group(root).await;
        let original_db = fs::read(root.join(DB)).unwrap();
        let original_wal = fs::read(root.join(WAL)).unwrap();
        fs::write(root.join("settings.json"), b"settings").unwrap();
        let (busy, other) = if hold_old {
            (root, target)
        } else {
            (target, root)
        };
        let owner = acquire_engine_file_lease(busy).unwrap();
        assert!(matches!(
            prepare(root, target),
            Err(DbError::WriterLeaseHeld(_))
        ));
        assert_eq!(fs::read(root.join(DB)).unwrap(), original_db);
        assert_eq!(fs::read(root.join(WAL)).unwrap(), original_wal);
        assert_eq!(fs::read(root.join("settings.json")).unwrap(), b"settings");
        for name in [DB, WAL, "settings.json"] {
            assert!(!target.join(name).exists());
        }
        assert!(!root.join(CONTROL).exists());
        let free = acquire_engine_file_lease(other).unwrap();
        assert!(matches!(
            acquire_engine_file_lease(busy),
            Err(DbError::WriterLeaseHeld(_))
        ));
        drop((free, owner));
        let handed_off = prepare(root, target).unwrap().unwrap();
        assert_eq!(fs::read(target.join("settings.json")).unwrap(), b"settings");
        assert!(matches!(
            acquire_engine_file_lease(target),
            Err(DbError::WriterLeaseHeld(_))
        ));
        drop(handed_off);
        drop(acquire_engine_file_lease(target).unwrap());
    }
}

#[test]
fn direct_legacy_open_is_rejected_and_unrelated_directory_is_untouched() {
    let layout = Layout::new();
    assert!(prepare(&layout.root, &layout.target.join("..")).is_err());
    let other = layout.root.join("another-library");
    assert!(prepare(&layout.root, &other).unwrap().is_none());
    assert!(!other.exists());
    assert!(!layout.root.join("engine.lock").exists());
}

#[cfg(unix)]
#[test]
fn directory_aliases_cannot_bypass_the_legacy_lease() {
    let layout = Layout::new();
    let alias = layout.root.join("alias");
    std::os::unix::fs::symlink(&layout.target, &alias).unwrap();
    let _owner = acquire_engine_file_lease(&layout.root).unwrap();
    assert!(matches!(
        prepare(&layout.root, &alias),
        Err(DbError::WriterLeaseHeld(_))
    ));
}

#[test]
fn incomplete_or_competing_groups_never_move_dependent_state() {
    for (old, new) in [
        (&[WAL][..], &[][..]),
        (&[WAL, SHM], &[DB]),
        (&[DB], &[WAL]),
        (&[DB, WAL], &[DB]),
        (&[DB], &[DB, LEGACY_PENDING]),
        (&[DB], &[LEGACY_PENDING]),
        (&[], &[SHM]),
        (&[], &[]),
    ] {
        let layout = Layout::new();
        for name in old {
            fs::write(layout.root.join(name), b"original").unwrap();
        }
        for name in new {
            fs::write(layout.target.join(name), b"unknown").unwrap();
        }
        fs::write(layout.root.join("settings.json"), b"old").unwrap();
        assert!(prepare(&layout.root, &layout.target).is_err());
        for name in old {
            assert_eq!(fs::read(layout.root.join(name)).unwrap(), b"original");
        }
        for name in new {
            assert_eq!(fs::read(layout.target.join(name)).unwrap(), b"unknown");
        }
        assert!(!layout.root.join(CONTROL).exists());
        assert!(!layout.target.join("settings.json").exists());
        assert_eq!(fs::read(layout.root.join("settings.json")).unwrap(), b"old");
    }
}

#[test]
fn existing_item_blocks_other_moves_without_replacing_either_version() {
    let layout = Layout::new();
    fs::write(layout.root.join("settings.json"), b"old").unwrap();
    fs::write(layout.target.join("settings.json"), b"new").unwrap();
    fs::create_dir(layout.root.join("plugins")).unwrap();
    assert!(prepare(&layout.root, &layout.target).is_err());
    assert_eq!(fs::read(layout.root.join("settings.json")).unwrap(), b"old");
    assert_eq!(
        fs::read(layout.target.join("settings.json")).unwrap(),
        b"new"
    );
    assert!(layout.root.join("plugins").is_dir());
    assert!(!layout.target.join("plugins").exists());
}

#[test]
fn unresolved_history_or_invalid_database_cannot_authorize_empty_replacement() {
    let layout = Layout::new();
    fs::write(layout.root.join(DB), b"not a SQLite database").unwrap();
    assert!(prepare(&layout.root, &layout.target).is_err());
    assert_eq!(
        fs::read(layout.root.join(DB)).unwrap(),
        b"not a SQLite database"
    );
    assert!(!layout.target.join(DB).exists());
    fs::rename(layout.root.join(DB), layout.target.join(DB)).unwrap();
    assert!(prepare(&layout.root, &layout.target).is_err());
}

/// Copy a quiescent SQLite group before closing the writer, so the final
/// transaction really is absent from the main database in the fixture.
async fn legacy_group(root: &Path) {
    let mut db = SqliteConnection::connect_with(
        &SqliteConnectOptions::new()
            .filename(root.join("fixture.db"))
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal),
    )
    .await
    .unwrap();
    sqlx::raw_sql(
        "CREATE TABLE tasks (id TEXT PRIMARY KEY); \
         CREATE TABLE config (key TEXT PRIMARY KEY, value TEXT NOT NULL); \
         PRAGMA wal_checkpoint(TRUNCATE);",
    )
    .execute(&mut db)
    .await
    .unwrap();
    fs::copy(root.join("fixture.db"), root.join(DB)).unwrap();
    sqlx::query("INSERT INTO tasks VALUES ('only-in-wal')")
        .execute(&mut db)
        .await
        .unwrap();
    fs::copy(root.join("fixture.db-wal"), root.join(WAL)).unwrap();
    fs::write(root.join(SHM), b"stale index").unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn migrated_database_keeps_wal_transaction_and_originals_across_reopens() {
    let layout = Layout::new();
    let (root, target) = (&layout.root, &layout.target);
    legacy_group(root).await;
    fs::create_dir(root.join("plugins")).unwrap();
    fs::write(root.join("plugins/a.js"), b"plugin").unwrap();
    fs::write(root.join("app.exe"), b"exe").unwrap();
    for _ in 0..2 {
        let _lease = prepare(root, target).unwrap().unwrap();
        let mut db =
            SqliteConnection::connect_with(&SqliteConnectOptions::new().filename(target.join(DB)))
                .await
                .unwrap();
        let task: String = sqlx::query_scalar("SELECT id FROM tasks")
            .fetch_one(&mut db)
            .await
            .unwrap();
        assert_eq!(task, "only-in-wal");
        sqlx::query("INSERT OR REPLACE INTO config VALUES ('next', 'changed')")
            .execute(&mut db)
            .await
            .unwrap();
        db.close().await.unwrap();
    }
    for name in [DB, WAL, SHM] {
        assert!(!root.join(name).exists());
        assert!(root.join(CONTROL).join(name).is_file());
    }
    assert_eq!(fs::read(target.join("plugins/a.js")).unwrap(), b"plugin");
    assert_eq!(fs::read(root.join("app.exe")).unwrap(), b"exe");
    assert!(prepare(root, &root.join(CONTROL)).is_err());
    fs::rename(target.join(DB), target.join("original.db")).unwrap();
    fs::copy(target.join("original.db"), target.join(DB)).unwrap();
    assert!(prepare(root, target).is_err());
}

#[tokio::test]
async fn interrupted_publications_resume_one_plan_and_preserve_the_wal_across_two_reopens() {
    for cut in [
        Path::new(CONTROL).join(PLAN),
        PathBuf::from("candidate.db-wal"),
        Path::new(CONTROL).join(VERIFIED),
        Path::new(PORTABLE_DATA_DIR).join(DB),
        Path::new(PORTABLE_DATA_DIR).join("settings.json"),
        Path::new(PORTABLE_DATA_DIR).join("plugins"),
        Path::new(CONTROL).join(DB),
        Path::new(CONTROL).join(WAL),
        Path::new(CONTROL).join(SHM),
        Path::new(CONTROL).join(SELECTED),
    ] {
        let layout = Layout::new();
        let (root, target) = (&layout.root, &layout.target);
        let control = root.join(CONTROL);
        legacy_group(root).await;
        let old_db = fs::read(root.join(DB)).unwrap();
        let old_wal = fs::read(root.join(WAL)).unwrap();
        fs::write(root.join("settings.json"), b"legacy").unwrap();
        fs::create_dir(root.join("plugins")).unwrap();
        fs::write(root.join("plugins/a.js"), b"plugin").unwrap();
        layout.interrupt(cut);
        let plan = fs::read(control.join(PLAN)).unwrap();

        for n in 0..2 {
            let _lease = prepare(root, target).unwrap().unwrap();
            let mut db = SqliteConnection::connect_with(
                &SqliteConnectOptions::new().filename(target.join(DB)),
            )
            .await
            .unwrap();
            let task: String = sqlx::query_scalar("SELECT id FROM tasks")
                .fetch_one(&mut db)
                .await
                .unwrap();
            assert_eq!(task, "only-in-wal");
            if n == 0 {
                sqlx::query("INSERT INTO config VALUES ('after', 'handoff')")
                    .execute(&mut db)
                    .await
                    .unwrap();
            } else {
                let value: String =
                    sqlx::query_scalar("SELECT value FROM config WHERE key='after'")
                        .fetch_one(&mut db)
                        .await
                        .unwrap();
                assert_eq!(value, "handoff");
            }
            db.close().await.unwrap();
        }
        assert_eq!(fs::read(control.join(PLAN)).unwrap(), plan);
        assert_eq!(fs::read(control.join(DB)).unwrap(), old_db);
        assert_eq!(fs::read(control.join(WAL)).unwrap(), old_wal);
        assert_eq!(fs::read(control.join(SHM)).unwrap(), b"stale index");
        assert_eq!(fs::read(target.join("settings.json")).unwrap(), b"legacy");
        assert_eq!(fs::read(target.join("plugins/a.js")).unwrap(), b"plugin");
        assert!(control.join(SELECTED).is_file());
        assert!(!control.join(VERIFIED).exists());
        assert!(!root.join(DB).exists());
        assert!(!root.join(WAL).exists());
    }
}

#[cfg(windows)]
#[tokio::test]
async fn legacy_wal_writer_blocks_migration_before_any_publication() {
    let layout = Layout::new();
    let (root, target) = (&layout.root, &layout.target);
    legacy_group(root).await;
    let wal = fs::read(root.join(WAL)).unwrap();
    let writer = fs::OpenOptions::new()
        .write(true)
        .open(root.join(WAL))
        .unwrap();
    assert!(prepare(root, target).is_err());
    assert!(!root.join(CONTROL).exists());
    assert!(!target.join(DB).exists());
    assert_eq!(fs::read(root.join(WAL)).unwrap(), wal);
    drop(writer);
    let _lease = prepare(root, target).unwrap().unwrap();
    assert_eq!(fs::read(root.join(CONTROL).join(WAL)).unwrap(), wal);
}

#[tokio::test]
async fn unverified_copy_is_never_reopened_or_removed_by_name() {
    let layout = Layout::new();
    let (root, target) = (&layout.root, &layout.target);
    legacy_group(root).await;
    layout.interrupt("candidate.db-wal");
    let stale = fs::read_dir(root.join(CONTROL))
        .unwrap()
        .map(|entry| entry.unwrap().path().join("candidate.db"))
        .find(|path| path.is_file())
        .unwrap();
    fs::write(&stale, b"foreign").unwrap();
    let _guard = prepare(root, target).unwrap().unwrap();
    assert_eq!(fs::read(stale).unwrap(), b"foreign");
    assert!(root.join(CONTROL).join(WAL).is_file());
    assert!(target.join(DB).is_file());
}

#[tokio::test]
async fn split_group_needs_both_leases_before_recovery() {
    let layout = Layout::new();
    let (root, target) = (&layout.root, &layout.target);
    legacy_group(root).await;
    let wal = fs::read(root.join(WAL)).unwrap();
    layout.interrupt(Path::new(CONTROL).join(DB));
    for (busy, other) in [(root, target), (target, root)] {
        let _owner = acquire_engine_file_lease(busy).unwrap();
        assert!(matches!(
            prepare(root, target),
            Err(DbError::WriterLeaseHeld(_))
        ));
        drop(acquire_engine_file_lease(other).unwrap());
        assert_eq!(fs::read(root.join(WAL)).unwrap(), wal);
        assert!(!root.join(CONTROL).join(SELECTED).exists());
    }
    let _guard = prepare(root, target).unwrap().unwrap();
    assert_eq!(fs::read(root.join(CONTROL).join(WAL)).unwrap(), wal);
    assert!(matches!(
        acquire_engine_file_lease(target),
        Err(DbError::WriterLeaseHeld(_))
    ));
}

#[tokio::test]
async fn pending_recovery_does_not_adopt_replacements_or_overwrite_competing_members() {
    for name in [DB, WAL, "settings.json", "plugins", "backup", "target-wal"] {
        let layout = Layout::new();
        let (root, target) = (&layout.root, &layout.target);
        let control = root.join(CONTROL);
        legacy_group(root).await;
        fs::write(root.join("settings.json"), b"legacy").unwrap();
        fs::create_dir(root.join("plugins")).unwrap();
        layout.interrupt(Path::new(PORTABLE_DATA_DIR).join("settings.json"));
        let wal = fs::read(root.join(WAL)).unwrap();
        let path = match name {
            DB | "settings.json" => target.join(name),
            WAL => root.join(WAL),
            "plugins" => target.join("plugins"),
            "backup" => control.join(DB),
            _ => target.join(WAL),
        };
        if name == "plugins" {
            fs::create_dir(&path).unwrap();
            fs::write(path.join("foreign"), b"stay").unwrap();
        } else if name == DB {
            // Even a byte-identical copy cannot inherit the verified identity.
            fs::rename(&path, target.join("original")).unwrap();
            fs::copy(target.join("original"), &path).unwrap();
        } else {
            fs::write(&path, b"foreign").unwrap();
        }
        for _ in 0..2 {
            assert!(prepare(root, target).is_err());
        }
        if name == "plugins" {
            assert_eq!(fs::read(path.join("foreign")).unwrap(), b"stay");
        } else if name == DB {
            assert_eq!(
                fs::read(path).unwrap(),
                fs::read(target.join("original")).unwrap()
            );
        } else {
            assert_eq!(fs::read(path).unwrap(), b"foreign");
        }
        if name != WAL {
            assert_eq!(fs::read(root.join(WAL)).unwrap(), wal);
        }
        assert!(root.join(DB).is_file());
        assert!(root.join("plugins").is_dir());
        assert!(!control.join(SELECTED).exists());
    }
}

#[tokio::test]
async fn partial_wal_is_never_detached_to_recover_an_older_database() {
    let layout = Layout::new();
    let (root, target) = (&layout.root, &layout.target);
    legacy_group(root).await;
    let mut wal = fs::read(root.join(WAL)).unwrap();
    wal.extend_from_slice(b"partial frame");
    fs::write(root.join(WAL), &wal).unwrap();
    for _ in 0..2 {
        assert!(prepare(root, target).is_err());
        assert_eq!(fs::read(root.join(WAL)).unwrap(), wal);
        assert!(root.join(DB).is_file());
        assert!(!target.join(DB).exists());
    }
}

#[tokio::test]
async fn torn_evidence_and_in_place_candidate_edits_cannot_switch_authority() {
    for damaged in [PLAN, VERIFIED, "candidate", "published", SELECTED] {
        let layout = Layout::new();
        let (root, target) = (&layout.root, &layout.target);
        let control = root.join(CONTROL);
        legacy_group(root).await;
        let cut = match damaged {
            PLAN | VERIFIED | "candidate" => control.join(VERIFIED),
            SELECTED => control.join(SELECTED),
            _ => target.join(DB),
        };
        layout.interrupt(cut.strip_prefix(root).unwrap());
        let path = match damaged {
            "candidate" => fs::read_dir(&control)
                .unwrap()
                .map(|entry| entry.unwrap().path().join("candidate.db"))
                .find(|path| path.is_file())
                .unwrap(),
            "published" => target.join(DB),
            name => control.join(name),
        };
        fs::write(&path, b"partial").unwrap();
        assert!(prepare(root, target).is_err());
        assert_eq!(fs::read(path).unwrap(), b"partial");
        if damaged == SELECTED {
            assert!(control.join(WAL).is_file());
            assert!(target.join(DB).is_file());
        } else {
            assert!(root.join(WAL).is_file());
            assert!(!control.join(SELECTED).exists());
        }
    }
}
