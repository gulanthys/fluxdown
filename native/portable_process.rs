//! Portable process admission is shared by the packaged hosts and the updater.
//! The intent gate serializes admission; the lifetime gate drains old processes.

use fluxdown_storage_guard::ScopeLease;
#[cfg(windows)]
use fluxdown_storage_guard::{Registry, Role};
use std::fs::{File, TryLockError};
use std::io;
use std::path::Path;

pub(crate) const INTENT: &str = ".update-intent.lock";
pub(crate) const RUNNING: &str = ".update-process.lock";
pub(crate) const DATA_DIR: &str = "portable_data";

#[cfg(test)]
#[path = "portable_process_tests.rs"]
mod tests;

#[cfg(windows)]
pub(crate) fn register(data: &Path) -> io::Result<ScopeLease> {
    Registry::managed()?.acquire(data, Role::PortableProcess)
}

fn running_lease(scope: ScopeLease) -> io::Result<(File, ScopeLease)> {
    let running = scope.open_portable_gate(RUNNING)?;
    running.try_lock_shared().map_err(io::Error::from)?;
    scope.verify_portable_gate(RUNNING, &running)?;
    Ok((running, scope))
}

/// Keep both the registered namespace and the shared file until process exit.
#[cfg(windows)]
pub(crate) fn admit() -> io::Result<bool> {
    use std::sync::OnceLock;
    static LEASE: OnceLock<(File, ScopeLease)> = OnceLock::new();
    let exe = std::env::current_exe()?;
    let admitted = while_starting(&exe, |scope| {
        if let Some(scope) = scope {
            let held = running_lease(scope)?;
            let (file, scope) = LEASE.get_or_init(|| held);
            scope.verify_portable_gate(RUNNING, file)?;
        }
        Ok(())
    })?;
    if admitted.is_none() {
        eprintln!("startup blocked by a portable update");
    }
    Ok(admitted.is_some())
}

#[cfg(windows)]
pub(crate) fn while_starting<T>(
    exe: &Path,
    start: impl FnOnce(Option<ScopeLease>) -> io::Result<T>,
) -> io::Result<Option<T>> {
    admit_with(exe, register, start)
}

fn admit_with<T>(
    exe: &Path,
    register: impl FnOnce(&Path) -> io::Result<ScopeLease>,
    start: impl FnOnce(Option<ScopeLease>) -> io::Result<T>,
) -> io::Result<Option<T>> {
    let dir = exe.parent().ok_or(io::ErrorKind::InvalidInput)?;
    if !dir.join("portable").try_exists()? {
        return start(None).map(Some);
    }
    let scope = register(&dir.join(DATA_DIR))?;
    let intent = scope.open_portable_gate(INTENT)?;
    match intent.try_lock_shared() {
        Ok(()) => scope.verify_portable_gate(INTENT, &intent)?,
        Err(TryLockError::WouldBlock) => return Ok(None),
        Err(TryLockError::Error(error)) => return Err(error),
    }
    start(Some(scope)).map(Some)
}
