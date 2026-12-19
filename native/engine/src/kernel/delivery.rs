//! One file effect for both fresh placement and recovery of an acknowledged intent.
//! Callers retain the writer lease and persist the direction before entering here.
use crate::file_hash::PersistentFileVersion as Version;
use fluxdown_storage_guard::{identity, open_directory, open_regular, single_identity};
use std::{fs, io, path::Path};

#[cfg(test)]
mod tests;

// The journal owns the decision. A partial placement is never evidence of commit.
pub(crate) trait Member {
    fn place(&self) -> io::Result<()>;
    fn verify_destination(&self) -> io::Result<()>;
    fn restore(&self) -> io::Result<()>;
}

pub(crate) fn group<'a, M: Member + 'a>(
    primary: &'a M,
    companion: Option<&'a M>,
    decision: Option<bool>,
    verify_inputs: impl FnOnce() -> io::Result<()>,
    retire_inputs: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    let members = std::iter::once(primary).chain(companion);
    if decision != Some(true) {
        verify_inputs()?;
        if decision == Some(false) {
            for member in members.rev() {
                member.restore()?;
            }
            return Ok(());
        }
        for member in members.clone() {
            member.place()?;
        }
    }
    for member in members {
        member.verify_destination()?;
    }
    if decision == Some(true) {
        retire_inputs()?;
    }
    Ok(())
}

pub(crate) fn parents(src: &Path, dst: &Path) -> io::Result<[(u64, u64); 2]> {
    let left = parent(src)?;
    let right = parent(dst)?;
    let first = identity(&open_directory(left)?)?;
    let second = if left == right {
        first
    } else {
        identity(&open_directory(right)?)?
    };
    Ok([first, second])
}

fn parent(path: &Path) -> io::Result<&Path> {
    path.parent()
        .ok_or_else(|| io::ErrorKind::InvalidInput.into())
}

pub(crate) fn sync(path: &Path) -> io::Result<()> {
    crate::rename::sync_parent(path)
}

pub(crate) fn inspect(path: &Path) -> io::Result<Option<Version>> {
    match fs::symlink_metadata(path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
        Ok(meta) if !meta.is_file() => return Err(io::ErrorKind::InvalidInput.into()),
        Ok(_) => {}
    }
    let file = open_regular(path)?;
    single_identity(&file)?;
    Version::of(&file).map(Some)
}

pub(crate) fn moved_version(path: &Path, expected: &Version) -> io::Result<Version> {
    inspect(path)?
        .filter(|v| expected.same_after_rename(v))
        .ok_or_else(|| io::Error::other("installed file changed"))
}

// BT completion journals predate the write-through protocol. Keep their
// volume barrier, including when acknowledging a previous placement.
#[cfg(feature = "bt")]
pub(crate) fn install(
    src: &Path,
    dst: &Path,
    backup: &Path,
    anchors: [(u64, u64); 2],
    stage: &Version,
    predecessor: Option<&Version>,
    decision: Option<bool>,
) -> io::Result<()> {
    #[cfg(windows)]
    let barrier = crate::bt_durability::WindowsVolumeBarrier::open(parent(dst)?)?;
    install_durable(src, dst, backup, anchors, stage, predecessor, decision)?;
    #[cfg(windows)]
    barrier.sync()?;
    Ok(())
}

// The journal selects the direction. An absent backup alone never proves commit.
// Windows replay is only valid for a journal that records write-through moves.
pub(crate) fn install_durable(
    src: &Path,
    dst: &Path,
    backup: &Path,
    anchors: [(u64, u64); 2],
    stage: &Version,
    predecessor: Option<&Version>,
    decision: Option<bool>,
) -> io::Result<()> {
    if src == dst
        || src == backup
        || dst == backup
        || parent(backup)? != parent(dst)?
        || parents(src, dst)? != anchors
    {
        return Err(io::Error::other("installation path changed"));
    }
    // Validate both sides before parking the old target, and on replay even
    // when no further move is necessary. Fresh single moves pin in land().
    #[cfg(windows)]
    let _pins = (predecessor.is_some() || decision.is_some())
        .then(|| crate::rename::pin_parents(src, dst, anchors))
        .transpose()?;
    // Removing an old private backup is NOT a write-through rename. Obtain
    // permission for its independent barrier before displacing the predecessor.
    #[cfg(windows)]
    let cleanup = if predecessor.is_some() && decision != Some(false) {
        Some(crate::bt_durability::WindowsVolumeBarrier::open(parent(
            dst,
        )?)?)
    } else {
        None
    };
    let local = [anchors[1]; 2];
    match decision {
        None => {
            if inspect(src)?.as_ref() != Some(stage) || inspect(dst)?.as_ref() != predecessor {
                return Err(io::Error::other("installation inputs changed"));
            }
            if let Some(old) = predecessor {
                move_durable(dst, backup, local, old)?;
            }
            return land(src, dst, anchors, stage).map(drop);
        }
        Some(true) => {
            #[cfg(windows)]
            if inspect(src)?.is_some() {
                return Err(io::Error::other("publication source reoccupied"));
            }
            moved_version(dst, stage)?;
            if let Some(old) = predecessor
                && inspect(backup)?.is_some()
            {
                moved_version(backup, old)?;
                fs::remove_file(backup)?;
            }
            #[cfg(windows)]
            if let Some(barrier) = cleanup {
                barrier.sync()?;
            }
        }
        Some(false) => {
            if let Some(old) = predecessor {
                if inspect(backup)?.is_none() {
                    moved_version(dst, old)?;
                    moved_version(src, stage)?;
                    #[cfg(not(windows))]
                    sync(dst)?;
                    return Ok(());
                }
                moved_version(backup, old)?;
            }
            if inspect(src)?.is_none() {
                let landed = moved_version(dst, stage)?;
                move_durable(dst, src, [anchors[1], anchors[0]], &landed)?;
            }
            moved_version(src, stage)?;
            if let Some(old) = predecessor {
                let saved = moved_version(backup, old)?;
                move_durable(backup, dst, local, &saved)?;
            }
        }
    }
    #[cfg(not(windows))]
    sync(dst)?;
    Ok(())
}

fn check_file(file: &fs::File, expected: &Version) -> io::Result<()> {
    single_identity(file)?;
    if Version::of(file)? != *expected {
        return Err(io::Error::other("staged object changed"));
    }
    Ok(())
}

fn flush_file(file: &fs::File, expected: &Version) -> io::Result<()> {
    check_file(file, expected)?;
    file.sync_all()?;
    check_file(file, expected)
}

/// Persist already-written bytes, not the directory entry. Writers must
/// surrender write access before handing off a Windows publication.
pub(crate) fn sync_data(path: &Path, expected: &Version) -> io::Result<()> {
    #[cfg(windows)]
    let file = crate::bt_durability::open_publication_file(path, false)?;
    #[cfg(not(windows))]
    let file = open_regular(path)?;
    flush_file(&file, expected)
}

/// Move an already durable predecessor or restore a previously landed file.
/// No data-write permission is needed on the old Windows object.
pub(crate) fn move_durable(
    src: &Path,
    dst: &Path,
    anchors: [(u64, u64); 2],
    expected: &Version,
) -> io::Result<Version> {
    #[cfg(windows)]
    return place_windows(src, dst, anchors, expected, false);
    #[cfg(not(windows))]
    land(src, dst, anchors, expected)
}

/// On Windows a missing source can only be replayed under an intent written
/// for this protocol; the target alone cannot prove a legacy move was durable.
#[cfg(windows)]
pub(crate) fn land(
    src: &Path,
    dst: &Path,
    anchors: [(u64, u64); 2],
    expected: &Version,
) -> io::Result<Version> {
    place_windows(src, dst, anchors, expected, true)
}

#[cfg(windows)]
fn place_windows(
    src: &Path,
    dst: &Path,
    anchors: [(u64, u64); 2],
    expected: &Version,
    fresh: bool,
) -> io::Result<Version> {
    use crate::bt_durability::{
        open_publication_file, open_rename_file, rename_open_file, require_same_volume,
    };

    if src == dst {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let pins = crate::rename::pin_parents(src, dst, anchors)?;
    match fs::symlink_metadata(src) {
        Ok(_) => {
            let file = if fresh {
                open_publication_file(src, true)?
            } else {
                open_rename_file(src)?
            };
            require_same_volume(&file, &pins.0)?;
            if fresh {
                flush_file(&file, expected)?;
            } else {
                check_file(&file, expected)?;
            }
            // NTFS write-through applies to this handle's rename metadata,
            // not to buffered data written earlier or unrelated deletions.
            rename_open_file(&file, dst, false)?;
            single_identity(&file)?;
            if !expected.same_after_rename(&Version::of(&file)?) {
                return Err(io::Error::other("renamed object changed"));
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    // The DELETE handle must be closed before the guarded read (which denies
    // delete sharing). Both directory pins remain live through verification.
    let landed = moved_version(dst, expected)?;
    if inspect(src)?.is_some() || parents(src, dst)? != anchors {
        return Err(io::Error::other("publication layout changed"));
    }
    Ok(landed)
}

#[cfg(not(windows))]
pub(crate) fn land(
    src: &Path,
    dst: &Path,
    anchors: [(u64, u64); 2],
    expected: &Version,
) -> io::Result<Version> {
    if src == dst || parents(src, dst)? != anchors {
        return Err(io::Error::other("publication parents changed"));
    }
    match fs::symlink_metadata(src) {
        Ok(_) => {
            sync_data(src, expected)?;
            crate::rename::exclusive(src, dst)?;
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    // A lost acknowledgement must repeat directory durability, not the rename.
    sync(dst)?;
    if anchors[0] != anchors[1] {
        sync(src)?;
    }
    if parents(src, dst)? != anchors {
        return Err(io::Error::other(
            "publication directory changed during placement",
        ));
    }
    inspect(dst)?
        .filter(|actual| expected.same_after_rename(actual))
        .ok_or_else(|| io::Error::other("published object differs from stage"))
}
