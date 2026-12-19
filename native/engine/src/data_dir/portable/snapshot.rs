//! The legacy group stays intact while SQLite recovers a private copy. Only a
//! verified standalone database can be published. A missing/torn decision leaves
//! the operation unresolved, never permission to create or select an empty DB.

use super::history::{Evidence, PLAN, Plan, Receipt, SELECTED, Selection, VERIFIED, pin};
use super::{DB, Entry, ITEMS, JOURNAL, MEMBERS, WAL, check_entry, conflict, members};
use crate::db::DbError;
use crate::file_hash::{FileIdentity, handle_file_identity};
use sqlx::{Connection as _, SqliteConnection, sqlite::SqliteConnectOptions};
use std::fs::{self, File};
use std::io;
use std::path::Path;

const CANDIDATE: &str = "candidate.db";

pub(super) fn migrate(
    root: &Path,
    control: &Path,
    target: &Path,
    sources: &[Entry<'static>],
    items: &[Entry<'static>],
) -> Result<FileIdentity, DbError> {
    fs::create_dir(control)?;
    let pinned = pin(control)?;
    let plan = Plan::freeze(root, &pinned, target, sources, items)?;
    let plan = Receipt::publish(control, PLAN, &plan)?;
    build(control, target, plan.hash, sources, items)
}

pub(super) fn resume(root: &Path, control: &Path, target: &Path) -> Result<FileIdentity, DbError> {
    let pinned = pin(control)?;
    let plan = Receipt::<Plan>::read(control, PLAN)?;
    plan.value.validate(root, &pinned, target)?;
    let verified = check_entry(&control.join(VERIFIED), false)?;
    let new = members(target)?;
    if check_entry(&control.join(SELECTED), false)? {
        let selected = Receipt::<Selection>::read(control, SELECTED)?;
        // Legitimate writes after handoff change the digest and can add WAL
        // members. Never replay a snapshot or fall back to the retired group.
        if verified
            || !members(root)?.is_empty()
            || new.is_empty()
            || selected.value.plan_hash != plan.hash
            || selected.value.snapshot.identity
                != handle_file_identity(&File::open(target.join(DB))?)?
        {
            return Err(conflict("selected database or migration history changed").into());
        }
        return Ok(selected.value.snapshot.identity);
    }
    if !new.is_empty() && (!verified || new != [DB]) {
        return Err(conflict("unexpected target database or sidecars during migration").into());
    }

    // Reacquire *all* objects, including those already moved, before changing
    // anything. Each planned member must exist at exactly one allowed name.
    // Only a prefix of the original no-replace renames can have completed.
    let mut entries = Vec::with_capacity(plan.value.members.len());
    let mut done = 0;
    for name in ITEMS.into_iter().chain(MEMBERS) {
        let database = MEMBERS.contains(&name);
        let destination = if database { control } else { target };
        let directory = !database && name != "settings.json";
        let old = check_entry(&root.join(name), directory)?;
        let Some(expected) = plan.value.members.get(name) else {
            if (old && name != "logs") || (database && check_entry(&control.join(name), false)?) {
                return Err(conflict("unexpected legacy member during recovery").into());
            }
            continue;
        };
        let moved = check_entry(&destination.join(name), directory)?;
        if old == moved || (moved && (new.is_empty() || done != entries.len())) {
            return Err(conflict("ambiguous migration member location").into());
        }
        let dir = if moved { destination } else { root };
        let entry = Entry::open(dir, name, directory)?;
        if Evidence::capture(&entry.file)? != *expected {
            return Err(conflict("migration member replaced or modified").into());
        }
        entries.push(entry);
        done += usize::from(moved);
    }
    if !verified {
        let item_count = entries.partition_point(|entry| !MEMBERS.contains(&entry.name));
        let (items, sources) = entries.split_at(item_count);
        return build(control, target, plan.hash, sources, items);
    }

    let receipt = Receipt::<Selection>::read(control, VERIFIED)?;
    let selection = &receipt.value;
    if selection.plan_hash != plan.hash {
        return Err(conflict("unrelated snapshot receipt").into());
    }
    // Never interpret a path supplied by a receipt.
    let attempt = uuid::Uuid::parse_str(&selection.attempt).map_err(io::Error::other)?;
    let dir = control.join(attempt.to_string());
    let parent = pin(&dir)?;
    if handle_file_identity(&parent)? != selection.parent
        || check_entry(&dir.join(CANDIDATE), false)? != new.is_empty()
    {
        return Err(conflict("snapshot parent or publication state changed").into());
    }
    standalone(&dir)?;
    let snapshot = if new.is_empty() {
        Entry::open(&dir, CANDIDATE, false)?
    } else {
        Entry::open(target, DB, false)?
    };
    if Evidence::capture(&snapshot.file)? != selection.snapshot {
        return Err(conflict("snapshot replaced or modified before selection").into());
    }
    finish(
        control,
        target,
        &snapshot,
        receipt,
        entries.iter().skip(done),
    )
}

/// No verified snapshot yet: start a new private copy under the *same* plan.
/// SQLite never opens a possibly torn or externally replaced previous attempt.
fn build(
    control: &Path,
    target: &Path,
    plan_hash: [u8; 32],
    sources: &[Entry<'static>],
    items: &[Entry<'static>],
) -> Result<FileIdentity, DbError> {
    let attempt = uuid::Uuid::new_v4().to_string();
    let dir = control.join(&attempt);
    fs::create_dir(&dir)?;
    let parent = pin(&dir)?;
    let has_wal = copy_group(&dir, sources)?;
    let candidate = dir.join(CANDIDATE);
    let identity = handle_file_identity(&File::open(&candidate)?)?;
    recover_copy(&candidate, has_wal)?;
    standalone(&dir)?;
    File::options().write(true).open(&candidate)?.sync_all()?;
    let snapshot = Entry::open(&dir, CANDIDATE, false)?;
    if handle_file_identity(&snapshot.file)? != identity {
        return Err(conflict("private snapshot replaced during recovery").into());
    }
    let selection = Selection {
        plan_hash,
        attempt,
        parent: handle_file_identity(&parent)?,
        snapshot: Evidence::capture(&snapshot.file)?,
    };
    let receipt = Receipt::publish(control, VERIFIED, &selection)?;
    finish(
        control,
        target,
        &snapshot,
        receipt,
        items.iter().chain(sources),
    )
}

fn standalone(dir: &Path) -> io::Result<()> {
    for suffix in ["-wal", "-shm", "-journal"] {
        if check_entry(&dir.join(format!("{CANDIDATE}{suffix}")), false)? {
            return Err(conflict("snapshot still depends on SQLite sidecars"));
        }
    }
    Ok(())
}

fn finish<'a>(
    control: &Path,
    target: &Path,
    snapshot: &Entry<'_>,
    receipt: Receipt<Selection>,
    pending: impl Iterator<Item = &'a Entry<'static>>,
) -> Result<FileIdentity, DbError> {
    if snapshot.name == CANDIDATE {
        if !members(target)?.is_empty() {
            return Err(conflict("target occupied before snapshot publication").into());
        }
        snapshot.publish(&target.join(DB))?;
    }
    // Dependent items first. Retire every original, including SHM, without
    // overwriting a backup or recreating the original names on error.
    for entry in pending {
        let dir = if MEMBERS.contains(&entry.name) {
            control
        } else {
            target
        };
        entry.publish(&dir.join(entry.name))?;
    }
    let root = control
        .parent()
        .ok_or_else(|| conflict("missing legacy root"))?;
    if !members(root)?.is_empty()
        || members(target)? != [DB]
        || receipt.value.snapshot.identity != handle_file_identity(&File::open(target.join(DB))?)?
    {
        return Err(conflict("published database changed before selection").into());
    }
    let selected = control.join(SELECTED);
    receipt.entry.publish(&selected)?;
    if !check_entry(&selected, false)?
        || !crate::file_hash::same_file(&receipt.entry.file, &File::open(selected)?)?
    {
        return Err(conflict("selection publication could not be confirmed").into());
    }
    Ok(receipt.value.snapshot.identity)
}

fn copy_group(control: &Path, sources: &[Entry<'_>]) -> io::Result<bool> {
    let mut has_wal = false;
    for source in sources {
        let name = match source.name {
            DB => CANDIDATE,
            WAL => {
                has_wal = wal_has_frames(&source.file)?;
                "candidate.db-wal"
            }
            JOURNAL => "candidate.db-journal",
            // Never trust an old shared-memory index. SQLite reconstructs it.
            _ => continue,
        };
        let mut copy = File::create_new(control.join(name))?;
        if io::copy(&mut &source.file, &mut copy)? != source.file.metadata()?.len() {
            return Err(conflict("incomplete copy of legacy SQLite group"));
        }
        copy.sync_all()?;
        #[cfg(test)]
        super::tests::after_publication(&control.join(name))?;
    }
    Ok(has_wal)
}

// SQLite can ignore an incomplete tail and still checkpoint an earlier commit.
// Do not publish such a prefix as a complete recovery of the frozen group.
fn wal_has_frames(mut file: &File) -> io::Result<bool> {
    use std::io::{Read as _, Seek as _};

    let len = file.metadata()?.len();
    if len == 0 {
        return Ok(false);
    }
    let mut header = [0_u8; 32];
    file.read_exact(&mut header)?;
    file.rewind()?;
    let size = u32::from_be_bytes([header[8], header[9], header[10], header[11]]);
    if !size.is_power_of_two()
        || !(512..=65536).contains(&size)
        || !(len - 32).is_multiple_of(24 + u64::from(size))
    {
        return Err(conflict("incomplete or invalid legacy WAL"));
    }
    Ok(len > 32)
}

/// The lease API is synchronous and may run inside a Tokio current-thread
/// runtime. Drive SQLx on a scoped thread, never nest a runtime on the caller.
fn recover_copy(path: &Path, has_wal: bool) -> Result<(), DbError> {
    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .spawn_scoped(scope, || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?
                    .block_on(recover_and_verify(path, has_wal))
            })?
            .join()
            .map_err(|_| io::Error::other("portable SQLite recovery panicked"))?
    })
}

async fn recover_and_verify(path: &Path, has_wal: bool) -> Result<(), DbError> {
    let options = SqliteConnectOptions::new().filename(path);
    let mut db = SqliteConnection::connect_with(&options).await?;
    let recovered = checkpoint(&mut db, has_wal).await;
    db.close().await?;
    recovered?;
    let mut reopened = SqliteConnection::connect_with(&options.read_only(true)).await?;
    let verified = verify(&mut reopened).await;
    reopened.close().await?;
    verified
}

async fn checkpoint(db: &mut SqliteConnection, has_wal: bool) -> Result<(), DbError> {
    verify(db).await?;
    if has_wal {
        let (busy, frames, applied): (i64, i64, i64) =
            sqlx::query_as("PRAGMA wal_checkpoint(FULL)")
                .fetch_one(&mut *db)
                .await?;
        if busy != 0 || frames <= 0 || frames != applied {
            return Err(conflict("could not verify the legacy WAL checkpoint").into());
        }
    }
    let mode: String = sqlx::query_scalar("PRAGMA journal_mode=DELETE")
        .fetch_one(&mut *db)
        .await?;
    if mode != "delete" {
        return Err(conflict("could not detach the recovered journal").into());
    }
    Ok(())
}

async fn verify(db: &mut SqliteConnection) -> Result<(), DbError> {
    let integrity: String = sqlx::query_scalar("PRAGMA integrity_check")
        .fetch_one(&mut *db)
        .await?;
    let tables: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM sqlite_master WHERE type='table' AND name IN ('tasks', 'config')",
    )
    .fetch_one(&mut *db)
    .await?;
    if integrity != "ok" || tables != 2 {
        return Err(conflict("unrecognized or corrupt legacy SQLite database").into());
    }
    Ok(())
}
