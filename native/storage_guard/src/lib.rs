//! Handle identity and nonblocking file exclusion shared by FluxDown hosts.
//! A process lock is not a grant to manage its containing directory.

pub mod destination;
mod identity;
mod product_capability;
mod registry;

use std::fs::{File, TryLockError};
use std::io;
use std::path::Path;

use identity::open_leaf;
pub use identity::{identity, open_directory, single_identity};
pub use product_capability::Workspace;
pub use registry::{LibraryBinding, PostgresTarget, Registry, Role, ScopeLease};

/// Acquire an already authorized lock name, preserving its contents. Only actual
/// contention returns `None`. The last copy of the handle releases the lock.
///
/// ```no_run
/// let path = std::path::Path::new("agent.lock");
/// let owner = fluxdown_storage_guard::try_lock(path)?;
/// # Ok::<(), std::io::Error>(())
/// ```
pub fn try_lock(path: &Path) -> io::Result<Option<File>> {
    let file = open_leaf(path, true)?;
    let acquired = exclusive(&file)?;
    verify_lock(&file, path)?;
    Ok(acquired.then_some(file))
}

/// Probe a process lease without creating the lock file. Only a missing name
/// or a successful exclusive lock proves absence. Never infer a live holder
/// from a failed lookup or from contention on a replaced file.
///
/// ```no_run
/// let held = fluxdown_storage_guard::lock_held(std::path::Path::new("daemon.lock"))?;
/// # Ok::<(), std::io::Error>(())
/// ```
pub fn lock_held(path: &Path) -> io::Result<bool> {
    let parent = path
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let directory = match open_directory(parent) {
        Ok(directory) => directory,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    let held = match identity::open_existing_lock(path) {
        Ok(file) => {
            let held = !exclusive(&file)?;
            verify_lock(&file, path)?;
            held
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => false,
        Err(error) => return Err(error),
    };
    if identity(&directory)? != identity(&open_directory(parent)?)? {
        return Err(io::Error::other("lock directory changed"));
    }
    Ok(held)
}

/// Pin a single-link regular file without following a redirected leaf. Never
/// create or truncate on failure. This does not confer authority to modify it.
///
/// ```no_run
/// let file = fluxdown_storage_guard::open_regular(std::path::Path::new("output"))?;
/// # Ok::<(), std::io::Error>(())
/// ```
pub fn open_regular(path: &Path) -> io::Result<File> {
    open_leaf(path, false)
}

fn exclusive(file: &File) -> io::Result<bool> {
    match file.try_lock() {
        Ok(()) => Ok(true),
        Err(TryLockError::WouldBlock) => Ok(false),
        Err(TryLockError::Error(error)) => Err(error),
    }
}

/// Reject a replaced, removed, redirected or multiply linked lock entry.
/// This check never creates the missing name or reacquires a lost lock.
///
/// ```no_run
/// let path = std::path::Path::new("engine.lock");
/// if let Some(file) = fluxdown_storage_guard::try_lock(path)? {
///     fluxdown_storage_guard::verify_lock(&file, path)?;
/// }
/// # Ok::<(), std::io::Error>(())
/// ```
pub fn verify_lock(file: &File, path: &Path) -> io::Result<()> {
    if single_identity(file)? != identity(&open_leaf(path, false)?)? {
        return Err(io::Error::other("lock entry changed"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{lock_held, try_lock, verify_lock};
    use std::{fs, io};

    #[test]
    fn aliases_are_not_leases_and_contention_never_truncates() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let name = temp.path().join("agent.lock");
        let other = temp.path().join("other");
        assert!(!lock_held(&name)?);
        assert!(!name.try_exists()?);
        fs::write(&other, b"private")?;
        fs::hard_link(&other, &name)?;
        assert!(lock_held(&name).is_err());
        assert!(try_lock(&name).is_err());
        fs::remove_file(&name)?;
        let held = try_lock(&other)?.unwrap();
        assert!(try_lock(&other)?.is_none());
        assert!(lock_held(&other)?);
        drop(held);
        assert!(!lock_held(&other)?);
        assert!(try_lock(&other)?.is_some());
        assert_eq!(fs::read(other)?, b"private");
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn lock_revalidation_does_not_follow_or_recreate_entries() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let name = temp.path().join("engine.lock");
        let other = temp.path().join("old");
        let held = try_lock(&name)?.unwrap();
        let redirect = temp.path().join("redirect");
        std::os::unix::fs::symlink(temp.path(), &redirect)?;
        assert!(lock_held(&redirect.join("engine.lock")).is_err());
        fs::rename(&name, &other)?;
        assert!(verify_lock(&held, &name).is_err());
        assert!(!name.try_exists()?);
        std::os::unix::fs::symlink(&other, &name)?;
        assert!(verify_lock(&held, &name).is_err());
        assert!(try_lock(&name).is_err());
        fs::remove_file(&name)?;
        fs::write(&name, b"replacement")?;
        assert!(verify_lock(&held, &name).is_err());
        Ok(())
    }
}
