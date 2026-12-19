pub(crate) mod media;
mod registry;
pub(crate) use registry::Key as ReservationKey;

use std::io;
use std::path::{Component, Path, PathBuf};

use crate::downloader::DownloadError;
use crate::logger::{log_info, log_warn};

// Nested download modes and detached workers share ownership until their last writer exits.
#[derive(Clone)]
pub(crate) struct TempFileGuard {
    lease: registry::Binding,
    // A missing leaf grants exclusive creation, never adoption of a later arrival.
    missing_at_acquire: bool,
}

#[derive(Clone, Copy)]
pub(crate) enum WriteMode {
    Create,
    Existing,
    // Layout probing can create the object before preallocation reopens it.
    Prepare,
}

impl TempFileGuard {
    pub(crate) async fn acquire(path: &Path, task_id: &str) -> Result<Self, DownloadError> {
        let candidate = path.to_owned();
        let keys = tokio::task::spawn_blocking(move || reservation_keys(&candidate, None))
            .await
            .map_err(io::Error::other)??;
        let missing_at_acquire = !keys
            .iter()
            .any(|key| matches!(key, registry::Key::Object(_)));
        let lease = registry::acquire(keys, task_id, tokio::task::try_id()).map_err(|conflict| {
            let owner = conflict.task_id();
            log_warn!(
                "[temp_lease] task {} rejected: {} is being written by task {}",
                task_id,
                path.display(),
                owner
            );
            io::Error::new(
                io::ErrorKind::WouldBlock,
                format!(
                    "temporary file is already being written by task {}: {}; retry after that task stops",
                    owner,
                    path.display()
                ),
            )
        })?;
        Ok(Self {
            lease,
            missing_at_acquire,
        })
    }

    // Only this operation may establish the first object of a missing entry.
    // A lookup followed by create(true) could adopt an unrelated late arrival.
    pub(crate) fn open_blocking(
        &self,
        path: &Path,
        mode: WriteMode,
        read: bool,
    ) -> io::Result<std::fs::File> {
        let vacant = self.missing_at_acquire
            && !matches!(mode, WriteMode::Existing)
            && registry::may_create(&self.lease, &reservation_keys(path, None)?);
        if matches!(mode, WriteMode::Create) && !vacant {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "temporary creation reservation expired",
            ));
        }
        let mut options = std::fs::OpenOptions::new();
        options.read(read).write(true).create_new(vacant);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        }
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt as _;
            use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT;
            options.custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
        }
        let file = options.open(path)?;
        self.check_file(path, &file, vacant)?;
        Ok(file)
    }

    pub(crate) fn verify_file(&self, path: &Path, file: &std::fs::File) -> io::Result<()> {
        self.check_file(path, file, false)
    }

    fn check_file(&self, path: &Path, file: &std::fs::File, allow_first: bool) -> io::Result<()> {
        let keys = reservation_keys(path, Some(file))?;
        registry::bind(&self.lease, keys, allow_first).map_err(|conflict| {
            io::Error::new(
                io::ErrorKind::WouldBlock,
                format!(
                    "temporary file reservation conflicts with task {}: {}",
                    conflict.task_id(),
                    path.display()
                ),
            )
        })
    }

    /// Return the exact handle verified by the blocking job. Cancellation cannot
    /// release the reservation while the job still owns that handle.
    pub(crate) async fn open_writer(
        &self,
        path: &Path,
        mode: WriteMode,
    ) -> io::Result<tokio::fs::File> {
        let guard = self.clone();
        let path = path.to_owned();
        tokio::task::spawn_blocking(move || guard.open_blocking(&path, mode, false))
            .await
            .map_err(io::Error::other)?
            .map(tokio::fs::File::from_std)
    }
}

// Name planning shares the writer's identity rules, but cannot acquire or bind a writer.
pub(crate) fn planned_keys(path: &Path) -> io::Result<Vec<ReservationKey>> {
    reservation_keys(path, None)
}
// Resolve all filesystem facts off the async executor and outside the registry lock.
fn reservation_keys(path: &Path, opened: Option<&std::fs::File>) -> io::Result<Vec<registry::Key>> {
    let file_name = path.file_name().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "temporary file path has no file name",
        )
    })?;
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let parent = match std::fs::canonicalize(parent) {
        Ok(parent) => parent,
        Err(e) => key_without_final_path(parent, e, false)?,
    };
    // Keep the directory entry reserved across creation and parent renames. A different
    // name can still lead to the same existing file, even after canonicalization.
    let directory = identity(&parent)?;
    let joined = parent.join(file_name);
    let (normalized, object) = if let Some(file) = opened {
        // Inspect the caller's actual name, not just the canonicalized spelling.
        // A replaced leaf must not cause us to reserve a different object than
        // the one the caller will mutate through its handle.
        (joined, Some(verified_identity(path, file)?))
    } else {
        match std::fs::canonicalize(&joined) {
            Ok(path) => {
                let object = identity(&path)?;
                (path, Some(object))
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => (joined, None),
            Err(e) => {
                let path = key_without_final_path(&joined, e, true)?;
                let object = match identity(&path) {
                    Ok(id) => Some(id),
                    Err(e) if e.kind() == io::ErrorKind::NotFound => None,
                    Err(e) => return Err(e),
                };
                (path, object)
            }
        }
    };
    #[cfg(windows)]
    let normalized = PathBuf::from(normalized.to_string_lossy().to_lowercase());
    #[cfg(windows)]
    let file_name = file_name.to_string_lossy().to_lowercase();
    let mut keys = Vec::with_capacity(3);
    keys.push(registry::Key::Path(normalized));
    keys.push(registry::Key::Entry(directory, file_name.into()));
    if let Some(id) = object {
        keys.push(registry::Key::Object(id));
    }
    Ok(keys)
}

fn verified_identity(
    path: &Path,
    file: &std::fs::File,
) -> io::Result<crate::file_hash::FileIdentity> {
    #[cfg(any(unix, windows))]
    {
        let metadata = std::fs::symlink_metadata(path)?;
        #[cfg(windows)]
        {
            use std::os::windows::fs::MetadataExt as _;
            use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
            if metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "temporary file is a reparse point",
                ));
            }
        }
        let id = fluxdown_storage_guard::single_identity(file)?;
        if crate::file_hash::file_identity(path, &metadata, false)? != Some(id) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "temporary file entry does not match the opened regular file",
            ));
        }
        Ok(id)
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = (path, file);
        Err(io::ErrorKind::Unsupported.into())
    }
}

fn identity(path: &Path) -> io::Result<crate::file_hash::FileIdentity> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        let metadata = std::fs::metadata(path)?;
        Ok((metadata.dev(), metadata.ino()))
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt as _;
        use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_BACKUP_SEMANTICS;

        let file = std::fs::OpenOptions::new()
            .access_mode(0)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(path)?;
        crate::file_hash::handle_file_identity(&file)
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = path;
        Err(io::ErrorKind::Unsupported.into())
    }
}

/// Lease key for a path the filesystem can open but cannot report a final path for.
///
/// Windows volumes outside the Mount Manager (ImDisk RAM disks, some Dokan/WinFsp mounts)
/// fail `GetFinalPathNameByHandleW` with `ERROR_INVALID_FUNCTION` although ordinary I/O
/// works (rust-lang/rust#48249). Keep a lexical absolute key alongside the identity keys.
/// An unreachable path keeps the original error for callers to classify.
fn key_without_final_path(
    path: &Path,
    canonicalize_error: io::Error,
    allow_missing: bool,
) -> io::Result<PathBuf> {
    match std::fs::metadata(path) {
        Ok(_) => {}
        Err(e) if allow_missing && e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => {
            log_warn!(
                "[temp_lease] path unreachable, cannot lease {}: canonicalize={}, metadata={}",
                path.display(),
                canonicalize_error,
                e
            );
            return Err(canonicalize_error);
        }
    }
    let key = lexical_absolute(path).inspect_err(|e| {
        log_warn!(
            "[temp_lease] cannot build absolute key for {}: canonicalize={}, absolute={}",
            path.display(),
            canonicalize_error,
            e
        );
    })?;
    log_info!(
        "[temp_lease] canonicalize unsupported for {} ({}); using lexical key {}",
        path.display(),
        canonicalize_error,
        key.display()
    );
    Ok(key)
}

/// Absolute path with `.` and `..` resolved by text, without consulting the filesystem.
fn lexical_absolute(path: &Path) -> io::Result<PathBuf> {
    let absolute = std::path::absolute(path)?;
    let mut out = PathBuf::with_capacity(absolute.as_os_str().len());
    for component in absolute.components() {
        match component {
            Component::CurDir => {}
            // `pop` refuses to remove the root or prefix, matching `/..` == `/`.
            Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    Ok(out)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::{TempFileGuard, WriteMode, key_without_final_path, lexical_absolute};
    use crate::downloader::DownloadError;
    use std::io::ErrorKind;
    use std::path::PathBuf;
    use std::sync::Arc;
    use tokio::io::AsyncWriteExt as _;
    use tokio::sync::Barrier;

    struct TestDir(PathBuf);

    impl TestDir {
        fn new() -> Self {
            let path =
                std::env::temp_dir().join(format!("fluxdown_temp_lease_{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&path).unwrap();
            Self(path)
        }

        fn file(&self) -> PathBuf {
            self.0.join("file.bin.fdownloading")
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            if let Err(error) = std::fs::remove_dir_all(&self.0)
                && error.kind() != ErrorKind::NotFound
            {
                // Drop can run during unwinding; report without causing a second panic.
                eprintln!("remove test directory {}: {error}", self.0.display());
            }
        }
    }

    fn assert_busy(result: Result<TempFileGuard, DownloadError>) {
        assert!(matches!(result, Err(DownloadError::Io(e)) if e.kind() == ErrorKind::WouldBlock));
    }

    async fn race_writers(first: PathBuf, second: PathBuf, linked: bool) {
        let barrier = Arc::new(Barrier::new(2));
        let spawn = |path: PathBuf, bytes: &'static [u8]| {
            let barrier = barrier.clone();
            tokio::spawn(async move {
                barrier.wait().await;
                let result = TempFileGuard::acquire(&path, "task").await;
                if let Ok(guard) = &result {
                    let opened = guard.open_writer(&path, WriteMode::Prepare).await;
                    if linked {
                        assert!(opened.is_err());
                        return result;
                    }
                    let mut file = opened.unwrap();
                    file.set_len(0).await.unwrap();
                    file.write_all(bytes).await.unwrap();
                    file.flush().await.unwrap();
                }
                // Retain the winner's lease in the join result until both attempts finish.
                result
            })
        };
        let (a, b) = tokio::join!(spawn(first.clone(), b"first"), spawn(second, b"second"));
        let expected = match (a.unwrap(), b.unwrap()) {
            (Ok(_), denied) => {
                assert_busy(denied);
                b"first".as_slice()
            }
            (denied, Ok(_)) => {
                assert_busy(denied);
                b"second".as_slice()
            }
            (Err(a), Err(b)) => panic!("neither writer acquired the file: {a}, {b}"),
        };
        assert_eq!(
            std::fs::read(first).unwrap(),
            if linked { b"partial" } else { expected }
        );
    }

    #[tokio::test]
    async fn concurrent_tasks_allow_only_one_writer() {
        let dir = TestDir::new();
        race_writers(dir.file(), dir.file(), false).await;
    }

    #[tokio::test]
    async fn hard_link_writers_compete_for_one_existing_file() {
        let dir = TestDir::new();
        let alias = dir.0.join("alias.fdownloading");
        std::fs::write(dir.file(), b"partial").unwrap();
        std::fs::hard_link(dir.file(), &alias).unwrap();
        race_writers(dir.file(), alias, true).await;
    }

    #[tokio::test]
    async fn media_binding_missing_leaf_is_exclusive_and_follows_the_detached_writer() {
        use super::media::MediaFile;

        let dir = TestDir::new();
        let path = dir.file();
        let lease = TempFileGuard::acquire(&path, "track").await.unwrap();
        std::fs::write(&path, b"late arrival").unwrap();
        assert_busy(TempFileGuard::acquire(&path, "track").await);
        assert!(matches!(
            MediaFile::verify(&lease, &path).await,
            Err(error) if error.kind() == ErrorKind::WouldBlock
        ));
        assert!(matches!(
            MediaFile::open(&lease, &path).await,
            Err(error) if error.kind() == ErrorKind::AlreadyExists
        ));
        assert_eq!(std::fs::read(&path).unwrap(), b"late arrival");
        std::fs::remove_file(&path).unwrap();

        let partial = MediaFile::open(&lease, &path).await.unwrap();
        let mut writer = partial.start(0).await.unwrap();
        drop(lease);
        writer.file.write_all(b"rendition").await.unwrap();
        writer.file.flush().await.unwrap();
        let alias = dir.0.join("alias");
        std::fs::hard_link(&path, &alias).unwrap();
        assert_busy(TempFileGuard::acquire(&alias, "other").await);
        drop(writer);
        let retry = TempFileGuard::acquire(&alias, "other").await.unwrap();
        assert_eq!(std::fs::read(&alias).unwrap(), b"rendition");
        drop(retry);
    }

    #[tokio::test]
    async fn stale_creation_cannot_fill_a_successors_vacant_slot() {
        use super::media::MediaFile;

        let dir = TestDir::new();
        let path = dir.file();
        let first = TempFileGuard::acquire(&path, "track").await.unwrap();
        drop(MediaFile::open(&first, &path).await.unwrap());
        let original = dir.0.join("kept");
        std::fs::rename(&path, &original).unwrap();
        let next = TempFileGuard::acquire(&path, "track").await.unwrap();
        assert!(matches!(
            MediaFile::open(&first, &path).await,
            Err(error) if error.kind() == ErrorKind::WouldBlock
        ));
        assert!(!path.try_exists().unwrap());
        let mut writer = MediaFile::open(&next, &path)
            .await
            .unwrap()
            .start(0)
            .await
            .unwrap();
        writer.file.write_all(b"new").await.unwrap();
        writer.file.flush().await.unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"new");
        assert_eq!(std::fs::metadata(original).unwrap().len(), 0);
    }

    #[tokio::test]
    async fn media_binding_rejects_replacement_before_truncation_or_reopen() {
        use super::media::MediaFile;

        let dir = TestDir::new();
        let path = dir.file();
        let original = dir.0.join("original");
        let other = dir.0.join("other");
        std::fs::write(&path, b"retained tail").unwrap();
        std::fs::write(&other, b"unrelated").unwrap();
        let lease = TempFileGuard::acquire(&path, "track").await.unwrap();
        let partial = MediaFile::open(&lease, &path).await.unwrap();
        std::fs::rename(&path, &original).unwrap();
        std::fs::hard_link(&other, &path).unwrap();

        assert!(matches!(
            partial.start(3).await,
            Err(error) if error.kind() == ErrorKind::InvalidInput
        ));
        assert!(MediaFile::open(&lease, &path).await.is_err());
        assert_eq!(std::fs::read(&original).unwrap(), b"retained tail");
        assert_eq!(std::fs::read(&other).unwrap(), b"unrelated");
    }

    #[tokio::test]
    async fn worker_binds_new_file_before_writing_and_retains_alias_until_last_drop() {
        let dir = TestDir::new();
        let path = dir.file();
        let alias = dir.0.join("alias");
        let guard = TempFileGuard::acquire(&path, "task").await.unwrap();
        let worker = guard.clone();
        let worker = tokio::spawn(async move {
            let mut file = worker.open_writer(&path, WriteMode::Create).await.unwrap();
            file.write_all(b"partial").await.unwrap();
            file.flush().await.unwrap();
            worker
        })
        .await
        .unwrap();
        std::fs::hard_link(dir.file(), &alias).unwrap();
        drop(guard);
        assert_busy(TempFileGuard::acquire(&alias, "other").await);
        let nested = TempFileGuard::acquire(&alias, "task").await.unwrap();
        drop(worker);
        assert_busy(TempFileGuard::acquire(&dir.file(), "other").await);
        assert_eq!(std::fs::read(&alias).unwrap(), b"partial");
        drop(nested);
        let retry = TempFileGuard::acquire(&alias, "other").await.unwrap();
        drop(retry);
    }

    #[tokio::test]
    async fn two_missing_names_bound_to_one_object_do_not_merge_independent_leases() {
        let dir = TestDir::new();
        let first = dir.file();
        let second = dir.0.join("second");
        let alias = dir.0.join("alias");
        let a = TempFileGuard::acquire(&first, "task").await.unwrap();
        let b = TempFileGuard::acquire(&second, "task").await.unwrap();
        let file = a.open_blocking(&first, WriteMode::Create, false).unwrap();
        std::fs::write(&first, b"owned").unwrap();
        std::fs::hard_link(&first, &second).unwrap();
        std::fs::hard_link(&first, &alias).unwrap();
        assert!(a.verify_file(&first, &file).is_err());
        assert!(b.open_writer(&second, WriteMode::Prepare).await.is_err());
        assert_busy(TempFileGuard::acquire(&second, "task").await);
        assert_busy(TempFileGuard::acquire(&alias, "other").await);
        drop((file, a));
        std::fs::remove_file(&first).unwrap();
        std::fs::remove_file(&alias).unwrap();
        assert!(b.open_writer(&second, WriteMode::Existing).await.is_err());
        assert!(b.open_writer(&second, WriteMode::Prepare).await.is_err());
        assert_eq!(std::fs::read(&second).unwrap(), b"owned");
        std::fs::remove_file(&second).unwrap();
        let mut writer = b.open_writer(&second, WriteMode::Prepare).await.unwrap();
        writer.write_all(b"recovered").await.unwrap();
        writer.flush().await.unwrap();
        assert_eq!(std::fs::read(&second).unwrap(), b"recovered");
    }

    #[tokio::test]
    async fn stale_handle_and_replaced_entry_cannot_bind_or_steal_the_new_object() {
        let dir = TestDir::new();
        let path = dir.file();
        let moved = dir.0.join("moved");
        let alias = dir.0.join("alias");
        let guard = TempFileGuard::acquire(&path, "task").await.unwrap();
        let original = guard
            .open_blocking(&path, WriteMode::Create, false)
            .unwrap();
        std::fs::rename(&path, &moved).unwrap();
        std::fs::write(&path, b"unrelated").unwrap();
        assert_eq!(
            guard.verify_file(&path, &original).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        let replacement = std::fs::File::open(&path).unwrap();
        assert_eq!(
            guard.verify_file(&path, &replacement).unwrap_err().kind(),
            ErrorKind::WouldBlock
        );
        std::fs::hard_link(&path, &alias).unwrap();
        assert_busy(TempFileGuard::acquire(&path, "task").await);
        assert_busy(TempFileGuard::acquire(&moved, "other").await);
        let independent = TempFileGuard::acquire(&alias, "other").await.unwrap();
        assert_eq!(std::fs::read(&alias).unwrap(), b"unrelated");
        drop((independent, guard));
    }

    #[tokio::test]
    async fn reentry_after_unlink_protects_both_generations_until_worker_exit() {
        let dir = TestDir::new();
        let path = dir.file();
        let old = dir.0.join("old");
        let fresh = dir.0.join("fresh");
        std::fs::write(&path, b"previous").unwrap();
        let outer = TempFileGuard::acquire(&path, "task").await.unwrap();
        std::fs::rename(&path, &old).unwrap();
        let nested = TempFileGuard::acquire(&path, "task").await.unwrap();
        assert!(outer.open_writer(&path, WriteMode::Create).await.is_err());
        assert!(!path.try_exists().unwrap());
        let file = nested
            .open_blocking(&path, WriteMode::Create, false)
            .unwrap();
        std::fs::write(&path, b"new partial").unwrap();
        assert_eq!(
            outer.verify_file(&path, &file).unwrap_err().kind(),
            ErrorKind::WouldBlock
        );
        assert!(matches!(
            super::media::MediaFile::open(&outer, &path).await,
            Err(error) if error.kind() == ErrorKind::WouldBlock
        ));
        super::media::MediaFile::verify(&nested, &path)
            .await
            .unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"new partial");
        assert_eq!(std::fs::read(&old).unwrap(), b"previous");
        std::fs::hard_link(&path, &fresh).unwrap();
        let worker = nested.clone();
        drop((file, nested, outer));
        assert_busy(TempFileGuard::acquire(&old, "other").await);
        assert_busy(TempFileGuard::acquire(&fresh, "other").await);
        drop(worker);
        let first = TempFileGuard::acquire(&old, "first").await.unwrap();
        let second = TempFileGuard::acquire(&fresh, "second").await.unwrap();
        drop((first, second));
    }

    #[tokio::test]
    async fn same_path_in_a_replaced_parent_is_not_the_reserved_missing_entry() {
        let dir = TestDir::new();
        let parent = dir.0.join("parent");
        let moved = dir.0.join("moved");
        std::fs::create_dir(&parent).unwrap();
        let path = parent.join("file");
        let guard = TempFileGuard::acquire(&path, "task").await.unwrap();
        std::fs::rename(&parent, &moved).unwrap();
        std::fs::create_dir(&parent).unwrap();
        assert_eq!(
            guard
                .open_writer(&path, WriteMode::Create)
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::WouldBlock
        );
        assert!(!path.try_exists().unwrap());
        assert_busy(TempFileGuard::acquire(&path, "task").await);
        let original = moved.join("file");
        let _pinned = guard
            .open_blocking(&original, WriteMode::Create, false)
            .unwrap();
        let alias = dir.0.join("alias");
        std::fs::hard_link(&original, &alias).unwrap();
        assert_busy(TempFileGuard::acquire(&alias, "other").await);
    }

    #[tokio::test]
    async fn nested_writer_adds_object_and_alias_until_last_drop() {
        let dir = TestDir::new();
        let alias = dir.0.join("alias.fdownloading");
        let outer = TempFileGuard::acquire(&dir.file(), "task").await.unwrap();
        let file = outer
            .open_blocking(&dir.file(), WriteMode::Create, false)
            .unwrap();
        drop(file);
        let nested = TempFileGuard::acquire(&dir.file(), "task").await.unwrap();
        std::fs::hard_link(dir.file(), &alias).unwrap();
        assert_busy(TempFileGuard::acquire(&alias, "other").await);
        let linked = TempFileGuard::acquire(&alias, "task").await.unwrap();
        let worker = linked.clone();
        drop((linked, nested, outer));
        std::fs::remove_file(&alias).unwrap();
        assert_busy(TempFileGuard::acquire(&alias, "other").await);
        assert_busy(TempFileGuard::acquire(&dir.file(), "other").await);
        drop(worker);
        let retry = TempFileGuard::acquire(&alias, "other").await.unwrap();
        let independent = TempFileGuard::acquire(&dir.file(), "third").await.unwrap();
        drop((retry, independent));
    }

    #[tokio::test]
    async fn reentry_cannot_claim_another_writers_object_after_replacement() {
        let dir = TestDir::new();
        let first = dir.file();
        let second = dir.0.join("second.fdownloading");
        std::fs::write(&first, b"first").unwrap();
        std::fs::write(&second, b"second").unwrap();
        let a = TempFileGuard::acquire(&first, "a").await.unwrap();
        let b = TempFileGuard::acquire(&second, "b").await.unwrap();
        std::fs::remove_file(&first).unwrap();
        std::fs::hard_link(&second, &first).unwrap();

        assert_busy(TempFileGuard::acquire(&first, "a").await);
        drop(b);
        let c = TempFileGuard::acquire(&second, "c").await.unwrap();
        assert_busy(TempFileGuard::acquire(&first, "c").await);
        assert_eq!(std::fs::read(&first).unwrap(), b"second");
        drop((a, c));
    }

    #[tokio::test]
    async fn renamed_parent_keeps_missing_leaf_reserved_but_other_directories_are_free() {
        let dir = TestDir::new();
        let original = dir.0.join("original");
        let moved = dir.0.join("moved");
        std::fs::create_dir(&original).unwrap();
        let name = "file.bin.fdownloading";
        let lease = TempFileGuard::acquire(&original.join(name), "task")
            .await
            .unwrap();
        std::fs::rename(original, &moved).unwrap();
        assert_busy(TempFileGuard::acquire(&moved.join(name), "other").await);
        let independent = TempFileGuard::acquire(&dir.file(), "other").await.unwrap();
        drop(lease);
        let retry = TempFileGuard::acquire(&moved.join(name), "third")
            .await
            .unwrap();
        drop((independent, retry));
    }

    #[tokio::test]
    async fn nested_same_task_and_worker_clones_keep_ownership_until_last_drop() {
        let dir = TestDir::new();
        let outer = TempFileGuard::acquire(&dir.file(), "task").await.unwrap();
        let nested = TempFileGuard::acquire(&dir.file(), "task").await.unwrap();
        let worker = nested.clone();
        drop(outer);
        drop(nested);
        assert_busy(TempFileGuard::acquire(&dir.file(), "other").await);
        drop(worker);
        let retry = TempFileGuard::acquire(&dir.file(), "task").await.unwrap();
        drop(retry);
        let other = TempFileGuard::acquire(&dir.file(), "other").await.unwrap();
        drop(other);
    }

    #[tokio::test]
    async fn normalized_alias_stays_exclusive_after_file_creation() {
        let dir = TestDir::new();
        std::fs::create_dir_all(dir.0.join("child")).unwrap();
        let alias = dir.0.join("child").join("..").join("file.bin.fdownloading");
        let lease = TempFileGuard::acquire(&alias, "first").await.unwrap();
        std::fs::write(dir.file(), b"preserved").unwrap();
        assert_busy(TempFileGuard::acquire(&dir.file(), "second").await);
        assert_eq!(std::fs::read(dir.file()).unwrap(), b"preserved");
        drop(lease);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn symlinked_directory_and_file_share_writer_ownership() {
        let dir = TestDir::new();
        std::fs::create_dir_all(dir.0.join("real")).unwrap();
        std::os::unix::fs::symlink(dir.0.join("real"), dir.0.join("alias")).unwrap();
        let path = dir.0.join("real").join("file.fdownloading");
        let alias = dir.0.join("alias").join("file.fdownloading");
        let lease = TempFileGuard::acquire(&alias, "first").await.unwrap();
        std::fs::write(&path, b"preserved").unwrap();
        assert_busy(TempFileGuard::acquire(&path, "second").await);
        std::os::unix::fs::symlink(&path, dir.0.join("linked.fdownloading")).unwrap();
        assert_busy(TempFileGuard::acquire(&dir.0.join("linked.fdownloading"), "second").await);
        drop(lease);
    }

    #[cfg(target_os = "windows")]
    #[tokio::test]
    async fn windows_path_case_does_not_create_a_second_writer() {
        let dir = TestDir::new();
        let path = dir.0.join("File.BIN.fdownloading");
        let lease = TempFileGuard::acquire(&path, "first").await.unwrap();
        assert_busy(TempFileGuard::acquire(&dir.file(), "second").await);
        std::fs::write(&path, b"preserved").unwrap();
        assert_busy(TempFileGuard::acquire(&dir.file(), "second").await);
        drop(lease);
    }

    #[tokio::test]
    async fn cancellation_releases_lease_for_resume() {
        let dir = TestDir::new();
        let path = dir.file();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let handle = tokio::spawn(async move {
            let _lease = TempFileGuard::acquire(&path, "task").await.unwrap();
            tx.send(()).unwrap();
            std::future::pending::<()>().await;
        });
        rx.await.unwrap();
        assert_busy(TempFileGuard::acquire(&dir.file(), "other").await);
        handle.abort();
        assert!(handle.await.unwrap_err().is_cancelled());
        let resume = TempFileGuard::acquire(&dir.file(), "task").await.unwrap();
        drop(resume);
        let other = TempFileGuard::acquire(&dir.file(), "other").await.unwrap();
        drop(other);
    }

    #[tokio::test]
    async fn panic_unwind_releases_lease_for_retry() {
        let dir = TestDir::new();
        let lease = TempFileGuard::acquire(&dir.file(), "task").await.unwrap();
        let panic = std::panic::catch_unwind(move || {
            let _lease = lease;
            panic!("download panic");
        });
        assert!(panic.is_err());
        let retry = TempFileGuard::acquire(&dir.file(), "task").await.unwrap();
        drop(retry);
        let other = TempFileGuard::acquire(&dir.file(), "other").await.unwrap();
        drop(other);
    }

    fn unsupported_final_path() -> std::io::Error {
        // ERROR_INVALID_FUNCTION, as returned by GetFinalPathNameByHandleW on ImDisk volumes.
        std::io::Error::from_raw_os_error(1)
    }

    #[test]
    fn unsupported_final_path_keeps_reachable_directory_leasable() {
        let dir = TestDir::new();
        std::fs::create_dir(dir.0.join("child")).unwrap();
        let alias = dir.0.join("child").join(".").join("..");
        let key = key_without_final_path(&alias, unsupported_final_path(), false).unwrap();
        assert_eq!(key, dir.0);
        let missing_file = dir.file();
        let key = key_without_final_path(&missing_file, unsupported_final_path(), true).unwrap();
        assert_eq!(key, missing_file);
    }

    #[test]
    fn unsupported_final_path_on_missing_directory_keeps_original_error() {
        let dir = TestDir::new();
        let missing = dir.0.join("missing");
        let error = key_without_final_path(&missing, unsupported_final_path(), false).unwrap_err();
        assert_eq!(error.raw_os_error(), Some(1));
    }

    #[test]
    fn lexical_absolute_resolves_dots_without_filesystem() {
        let cwd = std::env::current_dir().unwrap();
        let key =
            lexical_absolute(&PathBuf::from("a").join(".").join("b").join("..").join("c")).unwrap();
        assert_eq!(key, cwd.join("a").join("c"));
        let root = cwd.ancestors().last().unwrap().to_path_buf();
        assert_eq!(lexical_absolute(&root.join("..")).unwrap(), root);
    }
}
