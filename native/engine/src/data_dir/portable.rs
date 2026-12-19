//! Portable SQLite bootstrap, never called by logging or directory discovery.

use super::PORTABLE_DATA_DIR;
use crate::db::{DbError, EngineWriteGuard, acquire_engine_file_lease};
use crate::file_hash::FileIdentity;
use std::fs::{self, File};
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};

mod history;
mod snapshot;
#[cfg(test)]
mod tests;

const DB: &str = "flux_down.db";
const WAL: &str = "flux_down.db-wal";
const SHM: &str = "flux_down.db-shm";
const JOURNAL: &str = "flux_down.db-journal";
const MEMBERS: [&str; 4] = [DB, WAL, SHM, JOURNAL];
const LEGACY_PENDING: &str = ".db_migration_pending";
pub(super) const CONTROL: &str = ".fluxdown-portable-v1";
// Includes data from retired clients; never recursively move the executable tree.
const ITEMS: [&str; 7] = [
    "settings.json",
    "logs",
    "icons",
    "bt_session",
    "plugins",
    "plugins-work",
    "bin",
];

fn conflict(reason: &str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, format!("portable layout: {reason}"))
}

pub(super) fn has_history(root: &Path) -> io::Result<bool> {
    Ok(check_entry(&root.join(CONTROL), true)?
        || check_entry(&root.join(LEGACY_PENDING), false)?
        || check_entry(&root.join(PORTABLE_DATA_DIR).join(LEGACY_PENDING), false)?)
}

/// Canonicalizing both sides also normalizes verbatim Windows paths. The last
/// component may not exist yet when the caller is Db::open_exclusive itself.
fn resolve(path: &Path) -> io::Result<PathBuf> {
    match path.canonicalize() {
        Err(error) if error.kind() == ErrorKind::NotFound => {
            let absolute = std::path::absolute(path)?;
            let Some((parent, leaf)) = absolute.parent().zip(absolute.file_name()) else {
                return Err(error);
            };
            match parent.canonicalize() {
                Ok(parent) => {
                    #[cfg(windows)]
                    for reserved in [PORTABLE_DATA_DIR, CONTROL] {
                        if leaf
                            .as_encoded_bytes()
                            .eq_ignore_ascii_case(reserved.as_bytes())
                        {
                            return Ok(parent.join(reserved));
                        }
                    }
                    Ok(parent.join(leaf))
                }
                Err(e) if e.kind() == ErrorKind::NotFound => Ok(absolute),
                Err(e) => Err(e),
            }
        }
        result => result,
    }
}

/// Refuse both the retired root and any direct open of the retained backup.
pub(super) fn is_destination(root: &Path, dir: &Path) -> io::Result<bool> {
    let root = root.canonicalize()?;
    let selected = resolve(dir)?;
    if selected == root || selected.starts_with(root.join(CONTROL)) {
        return Err(conflict(
            "cannot open the legacy database or its backup directly",
        ));
    }
    Ok(selected == resolve(&root.join(PORTABLE_DATA_DIR))?)
}

#[derive(Debug)]
pub(super) struct Handoff {
    pub destination: EngineWriteGuard,
    pub legacy: EngineWriteGuard,
    pub selected: Option<FileIdentity>,
}

pub(super) fn prepare(root: &Path, dir: &Path) -> Result<Option<Handoff>, DbError> {
    if !is_destination(root, dir)? {
        return Ok(None);
    }
    let root = root.canonicalize()?;
    let target = root.join(PORTABLE_DATA_DIR);
    let selected = resolve(&target)?;
    // Always acquire in ancestor-first order. Both acquisitions are nonblocking;
    // on contention RAII releases only our own guards, without touching any data.
    #[cfg(windows)]
    let _parent = crate::bt_durability::pin_stage_parent(&root)?;
    let legacy = acquire_engine_file_lease(&root)?;
    if !check_entry(&target, true)? && check_entry(&root.join(CONTROL), true)? {
        return Err(conflict("recorded destination directory is missing").into());
    }
    let destination = acquire_engine_file_lease(&target)?;
    #[cfg(windows)]
    let _child = crate::bt_durability::pin_stage_parent(&target)?;
    if target.canonicalize()? != selected || selected != resolve(dir)? {
        return Err(conflict("destination changed during lease acquisition").into());
    }
    let selected = reconcile(&root, &target)?;
    Ok(Some(Handoff {
        destination,
        legacy,
        selected,
    }))
}

/// A dangling link or an unreadable member is not an empty slot.
fn check_entry(path: &Path, directory: bool) -> io::Result<bool> {
    let meta = match fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt as _;
        use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
        if meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(conflict("unexpected reparse point"));
        }
    }
    let expected_kind = if directory {
        meta.is_dir()
    } else {
        meta.is_file()
    };
    if !expected_kind {
        return Err(conflict(&format!(
            "unexpected object at {}",
            path.display()
        )));
    }
    if !directory && crate::file_hash::file_identity(path, &meta, true)?.is_some() {
        return Err(conflict("unexpected hard link in portable layout"));
    }
    Ok(true)
}

fn members(dir: &Path) -> io::Result<Vec<&'static str>> {
    let mut names = Vec::new();
    for name in MEMBERS {
        if check_entry(&dir.join(name), false)? {
            names.push(name);
        }
    }
    if !names.is_empty() && !names.contains(&DB) {
        return Err(conflict("SQLite sidecars without their database"));
    }
    if names.contains(&JOURNAL) && (names.contains(&WAL) || names.contains(&SHM)) {
        return Err(conflict("ambiguous SQLite journal group"));
    }
    Ok(names)
}

fn reconcile(root: &Path, target: &Path) -> Result<Option<FileIdentity>, DbError> {
    for dir in [root, target] {
        if check_entry(&dir.join(LEGACY_PENDING), false)? {
            return Err(conflict("an earlier migration is unresolved").into());
        }
    }
    let control = root.join(CONTROL);
    if check_entry(&control, true)? {
        // A crash during retirement can legitimately leave just the WAL at
        // the root. Only the frozen group, never an orphan heuristic, can
        // explain that split.
        return snapshot::resume(root, &control, target).map(Some);
    }
    let old = members(root)?;
    let new = members(target)?;
    if !old.is_empty() && !new.is_empty() {
        return Err(conflict("both locations contain a database").into());
    }
    let mut items = Vec::new();
    for name in ITEMS {
        let directory = name != "settings.json";
        if !check_entry(&root.join(name), directory)? {
            continue;
        }
        if check_entry(&target.join(name), directory)? {
            // The host may have opened its own logs before the engine. Never
            // merge or overwrite those; legacy logs are independent history.
            if name == "logs" {
                continue;
            }
            return Err(conflict(&format!("duplicate {name}")).into());
        }
        items.push(name);
    }
    if old.is_empty() && items.is_empty() {
        return Ok(None);
    }
    if old.is_empty()
        && new.is_empty()
        && items
            .iter()
            .any(|name| !matches!(*name, "logs" | "icons" | "bin"))
    {
        return Err(conflict("legacy state exists but the database is missing").into());
    }
    // Bind *all* sources before the first publication, including the WAL, so a
    // live legacy SQLite handle or a busy dependent directory aborts up front.
    let sources = old
        .iter()
        .map(|&name| Entry::open(root, name, false))
        .collect::<io::Result<Vec<_>>>()?;
    let items = items
        .into_iter()
        .map(|name| Entry::open(root, name, name != "settings.json"))
        .collect::<io::Result<Vec<_>>>()?;
    if sources.is_empty() {
        for item in items {
            item.publish(&target.join(item.name))?;
        }
        Ok(None)
    } else {
        snapshot::migrate(root, &control, target, &sources, &items).map(Some)
    }
}

/// Production uses the existing write-through NTFS primitive: the checked
/// handle, not a second pathname lookup, is renamed and replace is forbidden.
struct Entry<'a> {
    name: &'a str,
    file: File,
    #[cfg(not(windows))]
    path: PathBuf,
}

impl<'a> Entry<'a> {
    fn open(dir: &Path, name: &'a str, directory: bool) -> io::Result<Self> {
        let path = dir.join(name);
        if !check_entry(&path, directory)? {
            return Err(ErrorKind::NotFound.into());
        }
        #[cfg(windows)]
        let file = if directory {
            crate::bt_durability::open_rename_directory(&path)?
        } else {
            crate::bt_durability::open_rename_file(&path)?
        };
        #[cfg(not(windows))]
        let file = File::open(&path)?;
        Ok(Self {
            name,
            file,
            #[cfg(not(windows))]
            path,
        })
    }

    fn publish(&self, destination: &Path) -> io::Result<()> {
        #[cfg(windows)]
        {
            crate::bt_durability::rename_open_file(&self.file, destination, false)?;
        }
        #[cfg(not(windows))]
        {
            // Non-Windows builds only compile this module in unit tests.
            if self.file.metadata()?.is_dir() {
                if destination.try_exists()? {
                    return Err(ErrorKind::AlreadyExists.into());
                }
                fs::rename(&self.path, destination)?;
            } else {
                fs::hard_link(&self.path, destination)?;
                fs::remove_file(&self.path)?;
            }
            for path in [&self.path, destination] {
                File::open(path.parent().ok_or(ErrorKind::InvalidInput)?)?.sync_all()?;
            }
        }
        #[cfg(test)]
        tests::after_publication(destination)?;
        Ok(())
    }
}
