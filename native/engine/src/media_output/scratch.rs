//! A marker excludes live writers; it never authorizes a tree walk. The task DB
//! keeps the directory and member permits even after the marker has gone.
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::SystemTime;

use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, OwnedMutexGuard};
use tokio::time::{Instant, timeout_at};

use super::{Db, PersistentFileVersion, RemuxWorkspace, scratch_receipt_key};
use crate::db::EngineWriteGuard;
use crate::download_manager::DELETE_FILE_CLEANUP_TIMEOUT;
use crate::file_hash::{FileIdentity, file_identity};

const OWNER: &str = ".owner";
const WORK: &str = "work";

pub(crate) fn cleanup_deadline() -> Instant {
    Instant::now() + DELETE_FILE_CLEANUP_TIMEOUT
}

fn check_deadline(deadline: Instant) -> io::Result<()> {
    if Instant::now() >= deadline {
        return Err(io::ErrorKind::TimedOut.into());
    }
    Ok(())
}

// Timing out the waiter cannot stop a queued or running filesystem job.
async fn reclaim_blocking<T: Send + 'static>(
    deadline: Instant,
    job: impl FnOnce(Instant) -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    check_deadline(deadline)?;
    let worker = tokio::task::spawn_blocking(move || {
        check_deadline(deadline)?;
        job(deadline)
    });
    let result = timeout_at(deadline, worker)
        .await
        .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))??;
    check_deadline(deadline)?;
    result
}

fn conflict() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "unverified remux workspace member",
    )
}

fn plain_metadata(path: &Path) -> io::Result<fs::Metadata> {
    let meta = fs::symlink_metadata(path)?;
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt as _;
        use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
        if meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(conflict());
        }
    }
    if meta.is_symlink() {
        return Err(conflict());
    }
    Ok(meta)
}

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Directory {
    id: FileIdentity,
    created: Option<SystemTime>,
}

impl Directory {
    fn read(path: &Path) -> io::Result<Self> {
        let meta = plain_metadata(path)?;
        if !meta.is_dir() {
            return Err(conflict());
        }
        #[cfg(unix)]
        let id = {
            use std::os::unix::fs::MetadataExt as _;
            (meta.dev(), meta.ino())
        };
        #[cfg(windows)]
        let id = {
            use std::os::windows::fs::OpenOptionsExt as _;
            use windows_sys::Win32::Storage::FileSystem::{
                FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
            };
            let file = fs::OpenOptions::new()
                .access_mode(0)
                .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
                .open(path)?;
            crate::file_hash::handle_file_identity(&file)?
        };
        #[cfg(not(any(unix, windows)))]
        let id = Err::<FileIdentity, _>(io::Error::from(io::ErrorKind::Unsupported))?;
        let created = match meta.created() {
            Ok(time) => Some(time),
            Err(error) if error.kind() == io::ErrorKind::Unsupported => None,
            Err(error) => return Err(error),
        };
        Ok(Self { id, created })
    }

    fn check(&self, path: &Path) -> io::Result<()> {
        if *self != Self::read(path)? {
            return Err(conflict());
        }
        Ok(())
    }
}

fn regular(path: &Path) -> io::Result<File> {
    let meta = plain_metadata(path)?;
    if !meta.is_file() || file_identity(path, &meta, true)?.is_some() {
        return Err(conflict());
    }
    let file = File::open(path)?;
    if !crate::file_hash::same_file_version(&meta, &file.metadata()?) {
        return Err(conflict());
    }
    Ok(file)
}

#[derive(Deserialize, Serialize)]
enum Member {
    Dir(Directory),
    File(PersistentFileVersion),
}

#[derive(Deserialize, Serialize)]
struct Binding {
    directory: Directory,
    owner: PersistentFileVersion,
    members: BTreeMap<PathBuf, Member>,
}

#[derive(Deserialize, Serialize)]
struct Receipt {
    save_dir: PathBuf,
    nonce: String,
    // Legacy marker-only receipts and interrupted reservations grant no rights.
    parent: Option<Directory>,
    binding: Option<Binding>,
}

impl Receipt {
    fn path(&self) -> io::Result<PathBuf> {
        let nonce = uuid::Uuid::parse_str(&self.nonce).map_err(io::Error::other)?;
        Ok(self.save_dir.join(format!(".fdremux-{nonce}")))
    }

    fn check_root(&self) -> io::Result<PathBuf> {
        self.parent
            .as_ref()
            .ok_or_else(conflict)?
            .check(&self.save_dir)?;
        let path = self.path()?;
        self.binding
            .as_ref()
            .ok_or_else(conflict)?
            .directory
            .check(&path)?;
        Ok(path)
    }

    fn owner(&self) -> io::Result<File> {
        let marker = regular(&self.check_root()?.join(OWNER))?;
        if self.binding.as_ref().ok_or_else(conflict)?.owner != PersistentFileVersion::of(&marker)?
        {
            return Err(conflict());
        }
        Ok(marker)
    }

    fn check_dir(&self, relative: &Path) -> io::Result<PathBuf> {
        self.owner()?;
        let mut path = self.path()?;
        let mut prefix = PathBuf::new();
        let binding = self.binding.as_ref().ok_or_else(conflict)?;
        for component in relative.components() {
            let Component::Normal(name) = component else {
                return Err(conflict());
            };
            prefix.push(name);
            path.push(name);
            let Some(Member::Dir(directory)) = binding.members.get(&prefix) else {
                return Err(conflict());
            };
            directory.check(&path)?;
        }
        Ok(path)
    }

    fn create_dir(&mut self, relative: &Path) -> io::Result<()> {
        let path = self
            .check_dir(relative.parent().ok_or_else(conflict)?)?
            .join(relative.file_name().ok_or_else(conflict)?);
        let binding = self.binding.as_mut().ok_or_else(conflict)?;
        if binding.members.contains_key(relative) {
            return Err(conflict());
        }
        fs::create_dir(&path)?;
        binding
            .members
            .insert(relative.to_owned(), Member::Dir(Directory::read(&path)?));
        Ok(())
    }

    fn check_file(&self, relative: &Path) -> io::Result<u64> {
        let parent = self.check_dir(relative.parent().ok_or_else(conflict)?)?;
        let path = parent.join(relative.file_name().ok_or_else(conflict)?);
        let binding = self.binding.as_ref().ok_or_else(conflict)?;
        let Some(Member::File(expected)) = binding.members.get(relative) else {
            return Err(conflict());
        };
        if *expected != PersistentFileVersion::of(&regular(&path)?)? {
            return Err(conflict());
        }
        Ok(expected.len())
    }

    fn retire_member(&self, relative: &Path, member: &Member, deadline: Instant) -> io::Result<()> {
        check_deadline(deadline)?;
        if !relative.starts_with(WORK) {
            return Err(conflict());
        }
        let parent = self.check_dir(relative.parent().ok_or_else(conflict)?)?;
        let path = parent.join(relative.file_name().ok_or_else(conflict)?);
        match member {
            Member::File(expected) => {
                let file = regular(&path)?;
                if *expected != PersistentFileVersion::of(&file)? {
                    return Err(conflict());
                }
                check_deadline(deadline)?;
                fs::remove_file(path)
            }
            Member::Dir(expected) => {
                expected.check(&path)?;
                check_deadline(deadline)?;
                fs::remove_dir(path)
            }
        }
    }

    fn reclaim(
        &self,
        authority: &EngineWriteGuard,
        live_owner: Option<&File>,
        deadline: Instant,
    ) -> io::Result<()> {
        check_deadline(deadline)?;
        let path = self.path()?;
        authority.check_replacement(&path, &path)?;
        if let Some(parent) = &self.parent {
            parent.check(&self.save_dir)?;
        }
        match plain_metadata(&path) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error),
            Ok(_) => self.check_root()?,
        };
        let binding = self.binding.as_ref().ok_or_else(conflict)?;
        match self.owner() {
            Ok(marker) => {
                if let Some(owner) = live_owner {
                    if !crate::file_hash::same_file(&marker, owner)? {
                        return Err(conflict());
                    }
                } else {
                    fs2::FileExt::try_lock_exclusive(&marker)?;
                }
                // Children precede their parents. Missing products may already
                // have been published; no other error grants a broader permit.
                let mut failure = None;
                for (relative, member) in binding.members.iter().rev() {
                    if let Err(error) = self.retire_member(relative, member, deadline) {
                        match error.kind() {
                            io::ErrorKind::TimedOut => return Err(error),
                            io::ErrorKind::NotFound => continue,
                            _ => failure.get_or_insert(error),
                        };
                    }
                }
                if let Some(error) = failure {
                    return Err(error);
                }
                check_deadline(deadline)?;
                self.check_root()?;
                for item in fs::read_dir(&path)? {
                    if item?.file_name() != OWNER {
                        return Err(conflict());
                    }
                }
                self.owner()?;
                let owner = path.join(OWNER);
                check_deadline(deadline)?;
                fs::remove_file(owner)?;
            }
            // An interruption after unlinking the marker permits only rmdir
            // of the original, now empty directory, never member cleanup.
            Err(error) if error.kind() == io::ErrorKind::NotFound && live_owner.is_none() => {}
            Err(error) => return Err(error),
        }
        self.check_root()?;
        check_deadline(deadline)?;
        fs::remove_dir(path)?;
        #[cfg(unix)]
        {
            check_deadline(deadline)?;
            let parent = File::open(&self.save_dir)?;
            check_deadline(deadline)?;
            parent.sync_all()?;
        }
        check_deadline(deadline)
    }
}

#[derive(Deserialize, Serialize)]
struct Ledger {
    #[serde(flatten)]
    current: Receipt,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    retained: Vec<Receipt>,
}

impl Ledger {
    fn reclaim(self, authority: &EngineWriteGuard, deadline: Instant) -> io::Result<Vec<Receipt>> {
        let mut remaining = Vec::new();
        for receipt in std::iter::once(self.current).chain(self.retained) {
            match receipt.reclaim(authority, None, deadline) {
                Ok(()) => {}
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::PermissionDenied | io::ErrorKind::DirectoryNotEmpty
                    ) =>
                {
                    remaining.push(receipt);
                }
                Err(error) => return Err(error),
            }
        }
        Ok(remaining)
    }
}

pub(crate) async fn reclaim_scratch_receipt(
    db: &Db,
    receipt: &str,
    deadline: Instant,
) -> io::Result<()> {
    check_deadline(deadline)?;
    let authority = timeout_at(deadline, db.replacement_guard())
        .await
        .map_err(|_| io::ErrorKind::TimedOut)??;
    let ledger: Ledger = serde_json::from_str(receipt).map_err(io::Error::other)?;
    let remaining = reclaim_blocking(deadline, move |deadline| {
        ledger.reclaim(&authority, deadline)
    })
    .await?;
    if !remaining.is_empty() {
        return Err(conflict());
    }
    Ok(())
}

struct Journal {
    authority: Option<EngineWriteGuard>,
    db: Db,
    key: String,
    stored: Option<String>,
    ledger: Ledger,
    owner: Option<File>,
    prepared: bool,
    // Previous-receipt cleanup and retirement of this new workspace are
    // separate operations. Time spent muxing must not consume either window.
    cleanup_deadline: Arc<OnceLock<Instant>>,
    _lease: OwnedMutexGuard<()>,
}

impl Journal {
    async fn persist(&mut self) -> io::Result<()> {
        let value = serde_json::to_string(&self.ledger).map_err(io::Error::other)?;
        if self.stored.as_ref() == Some(&value) {
            return Ok(());
        }
        let mut write = self
            .db
            .durable_storage_write()
            .await
            .map_err(io::Error::other)?;
        let result = async {
            let mut tx = write.begin().await?;
            let changed = match &self.stored {
                Some(old) => {
                    sqlx::query("UPDATE config SET value = $1 WHERE key = $2 AND value = $3")
                        .bind(&value)
                        .bind(&self.key)
                        .bind(old)
                        .execute(&mut *tx)
                        .await?
                }
                None => sqlx::query(
                    "INSERT INTO config (key, value) VALUES ($1, $2) ON CONFLICT (key) DO NOTHING",
                )
                .bind(&self.key)
                .bind(&value)
                .execute(&mut *tx)
                .await?,
            };
            if changed.rows_affected() != 1 {
                return Err(sqlx::Error::RowNotFound);
            }
            tx.commit().await
        }
        .await;
        write.finish(result).await.map_err(io::Error::other)?;
        self.stored = Some(value);
        Ok(())
    }
}

impl Drop for Journal {
    fn drop(&mut self) {
        if let Some(owner) = &self.owner
            && let Some(&deadline) = self.cleanup_deadline.get()
            && let Some(authority) = &self.authority
            && let Err(error) = self
                .ledger
                .current
                .reclaim(authority, Some(owner), deadline)
        {
            crate::logger::report_warning("media-output", "remove_remux_scratch", &error);
        }
    }
}

/// Only a newly reserved candidate may change bytes while the tool is running.
pub(super) struct Attempt {
    relative: PathBuf,
    handle: File,
}

impl Attempt {
    pub(super) fn writers(&self, path: &Path) -> io::Result<(File, File)> {
        let audio = fs::OpenOptions::new().write(true).open(path)?;
        if !crate::file_hash::same_file(&audio, &self.handle)? || audio.metadata()?.len() != 0 {
            return Err(conflict());
        }
        // Only video shares the original handle's offset. Audio seeks independently.
        Ok((self.handle.try_clone()?, audio))
    }
}

pub(super) struct Scratch {
    root: PathBuf,
    journal: Arc<Mutex<Journal>>,
    cleanup_deadline: Arc<OnceLock<Instant>>,
}

impl Drop for Scratch {
    fn drop(&mut self) {
        // This is the sole owner's retirement request. A detached blocking job
        // can postpone the last Journal drop but cannot extend this deadline.
        self.cleanup_deadline.get_or_init(cleanup_deadline);
    }
}

impl std::fmt::Debug for Scratch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Scratch")
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl Scratch {
    pub(super) fn root(&self) -> &Path {
        &self.root
    }

    pub(super) async fn create(
        db: &Db,
        task: &str,
        save_dir: PathBuf,
        lease: OwnedMutexGuard<()>,
        deadline: Instant,
    ) -> io::Result<Self> {
        let key = scratch_receipt_key(task);
        let stored = timeout_at(deadline, db.get_config(&key))
            .await
            .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
            .map_err(io::Error::other)?;
        let previous = stored
            .as_deref()
            .map(serde_json::from_str::<Ledger>)
            .transpose()
            .map_err(io::Error::other)?;
        // Only the worker may hand the lease back, including after a waiter timeout.
        let authority = match timeout_at(deadline, db.replacement_guard())
            .await
            .map_err(|_| io::ErrorKind::TimedOut)?
        {
            Ok(guard) => Some(guard),
            Err(error) if error.kind() == io::ErrorKind::PermissionDenied => None,
            Err(error) => return Err(error),
        };
        let (ledger, lease, authority) = reclaim_blocking(deadline, move |deadline| {
            let retained = match previous {
                Some(ledger) => {
                    ledger.reclaim(authority.as_ref().ok_or_else(conflict)?, deadline)?
                }
                None => Vec::new(),
            };
            check_deadline(deadline)?;
            let current = Receipt {
                parent: Some(Directory::read(&save_dir)?),
                save_dir,
                nonce: uuid::Uuid::new_v4().to_string(),
                binding: None,
            };
            Ok((Ledger { current, retained }, lease, authority))
        })
        .await?;
        let path = ledger.current.path()?;
        let cleanup_deadline = Arc::new(OnceLock::new());
        let mut journal = Journal {
            authority,
            db: db.clone(),
            key,
            stored,
            ledger,
            owner: None,
            prepared: false,
            cleanup_deadline: cleanup_deadline.clone(),
            _lease: lease,
        };
        journal.persist().await?;
        let scratch = Self {
            root: path.join(WORK),
            journal: Arc::new(Mutex::new(journal)),
            cleanup_deadline,
        };
        scratch
            .update(move |journal| {
                let receipt = &mut journal.ledger.current;
                receipt
                    .parent
                    .as_ref()
                    .ok_or_else(conflict)?
                    .check(&receipt.save_dir)?;
                let mut builder = fs::DirBuilder::new();
                #[cfg(unix)]
                {
                    use std::os::unix::fs::DirBuilderExt as _;
                    builder.mode(0o700);
                }
                builder.create(&path)?;
                let directory = Directory::read(&path)?;
                let owner = File::create_new(path.join(OWNER))?;
                fs2::FileExt::try_lock_exclusive(&owner)?;
                receipt.binding = Some(Binding {
                    directory,
                    owner: PersistentFileVersion::of(&owner)?,
                    members: BTreeMap::new(),
                });
                journal.owner = Some(owner);
                receipt.create_dir(Path::new(WORK))?;
                receipt.create_dir(&Path::new(WORK).join(RemuxWorkspace::OUTPUT_DIR))
            })
            .await?;
        Ok(scratch)
    }

    // The actual blocking job owns the lease and marker, not its async waiter.
    async fn update<T: Send + 'static>(
        &self,
        op: impl FnOnce(&mut Journal) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        let mut journal = Arc::clone(&self.journal).lock_owned().await;
        let (mut journal, result) = tokio::task::spawn_blocking(move || {
            let result = op(&mut journal);
            (journal, result)
        })
        .await?;
        journal.persist().await?;
        result
    }

    pub(super) async fn prepare(
        &self,
        workspace: &Arc<RemuxWorkspace>,
        source: &Path,
    ) -> io::Result<()> {
        let video = (source != workspace.video.source).then(|| source.to_owned());
        let workspace = Arc::clone(workspace);
        self.update(move |journal| {
            let receipt = &mut journal.ledger.current;
            let tracks = std::iter::once((
                &workspace.video,
                video.as_deref().unwrap_or(&workspace.video.source),
            ))
            .chain(
                workspace
                    .audio
                    .as_ref()
                    .map(|audio| (audio, audio.source.as_path())),
            );
            if journal.prepared {
                for (track, _) in tracks {
                    receipt.check_file(&Path::new(WORK).join(&track.relative))?;
                }
                return Ok(());
            }
            receipt.create_dir(Path::new("work/inputs"))?;
            for (track, source) in tracks {
                let relative = Path::new(WORK).join(&track.relative);
                let parent = relative.parent().ok_or_else(conflict)?;
                receipt.create_dir(parent)?;
                let path = receipt
                    .check_dir(parent)?
                    .join(relative.file_name().ok_or_else(conflict)?);
                let mut input = File::open(source)?;
                let mut output = File::create_new(&path)?;
                let copied = io::copy(&mut input, &mut output);
                let version = PersistentFileVersion::of(&output)?;
                receipt
                    .binding
                    .as_mut()
                    .ok_or_else(conflict)?
                    .members
                    .insert(relative, Member::File(version));
                copied?;
            }
            journal.prepared = true;
            Ok(())
        })
        .await
    }

    pub(super) async fn reserve_attempt(&self, relative: &str) -> io::Result<Attempt> {
        let relative = Path::new(WORK).join(relative);
        self.update(move |journal| {
            let receipt = &mut journal.ledger.current;
            let dir = relative.parent().ok_or_else(conflict)?;
            receipt.create_dir(dir)?;
            let path = receipt
                .check_dir(dir)?
                .join(relative.file_name().ok_or_else(conflict)?);
            let file = File::create_new(path)?;
            let stamp = PersistentFileVersion::of(&file)?;
            receipt
                .binding
                .as_mut()
                .ok_or_else(conflict)?
                .members
                .insert(relative.clone(), Member::File(stamp));
            Ok(Attempt {
                relative,
                handle: file,
            })
        })
        .await
    }

    pub(super) async fn finish_attempt(&self, attempt: Attempt) -> io::Result<u64> {
        self.update(move |journal| {
            let Attempt { relative, handle } = attempt;
            let receipt = &mut journal.ledger.current;
            let path = receipt
                .check_dir(relative.parent().ok_or_else(conflict)?)?
                .join(relative.file_name().ok_or_else(conflict)?);
            let file = regular(&path)?;
            if !crate::file_hash::same_file(&file, &handle)? {
                return Err(conflict());
            }
            let stamp = PersistentFileVersion::of(&file)?;
            let len = stamp.len();
            receipt
                .binding
                .as_mut()
                .ok_or_else(conflict)?
                .members
                .insert(relative, Member::File(stamp));
            Ok(len)
        })
        .await
    }

    pub(super) async fn product_size(&self, path: &Path) -> io::Result<u64> {
        let relative = Path::new(WORK).join(path.strip_prefix(&self.root).map_err(|_| conflict())?);
        let journal = Arc::clone(&self.journal).lock_owned().await;
        tokio::task::spawn_blocking(move || journal.ledger.current.check_file(&relative)).await?
    }

    pub(super) async fn product(
        &self,
        path: &Path,
        expected: PersistentFileVersion,
    ) -> io::Result<()> {
        let relative = Path::new(WORK).join(path.strip_prefix(&self.root).map_err(|_| conflict())?);
        self.update(move |journal| {
            let receipt = &mut journal.ledger.current;
            receipt.owner()?;
            let mut path = receipt.path()?;
            let mut parent = PathBuf::new();
            let mut new_dirs = Vec::new();
            let binding = receipt.binding.as_mut().ok_or_else(conflict)?;
            for part in relative.parent().ok_or_else(conflict)?.components() {
                let Component::Normal(name) = part else {
                    return Err(conflict());
                };
                path.push(name);
                parent.push(name);
                match binding.members.get(&parent) {
                    Some(Member::Dir(directory)) => directory.check(&path)?,
                    Some(Member::File(_)) => return Err(conflict()),
                    None => new_dirs.push((parent.clone(), Member::Dir(Directory::read(&path)?))),
                }
            }
            path.push(relative.file_name().ok_or_else(conflict)?);
            if PersistentFileVersion::of(&regular(&path)?)? != expected {
                return Err(conflict());
            }
            match binding.members.get(&relative) {
                Some(Member::File(version)) if *version == expected => Ok(()),
                Some(_) => Err(conflict()),
                None => {
                    binding.members.extend(new_dirs);
                    binding.members.insert(relative, Member::File(expected));
                    Ok(())
                }
            }
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn remux_expired_journal_does_not_renew_cleanup_on_last_drop() {
        let (_root, db, save) = Db::isolated_output().await;
        let workspace = RemuxWorkspace::new(
            &db,
            "expired",
            &save,
            Path::new("input.ts"),
            None,
            &tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap();
        let root = workspace.root().parent().unwrap().to_owned();
        let guard = Arc::clone(&workspace.scratch.journal).lock_owned().await;
        guard.cleanup_deadline.set(Instant::now()).unwrap();
        drop(workspace);
        drop(guard);

        assert!(root.join("work/output").is_dir());
        assert!(root.join(OWNER).is_file());
        let receipt = db
            .get_config(&scratch_receipt_key("expired"))
            .await
            .unwrap()
            .unwrap();
        reclaim_scratch_receipt(&db, &receipt, cleanup_deadline())
            .await
            .unwrap();
        assert!(!root.try_exists().unwrap());
    }
}
