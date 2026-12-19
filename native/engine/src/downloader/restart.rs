//! A speculative restart owns one newly created member. Its live receipt is
//! outside the workspace: a crashed attempt cannot grant a later run a delete.
use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use fluxdown_storage_guard::{identity, open_directory, verify_lock};
use tokio::time::Instant;

use super::{Db, DownloadError, ReusePublication, TempFileGuard, WriteMode};
use crate::download_manager::DELETE_FILE_CLEANUP_TIMEOUT;
use crate::file_hash::VerifiedFile;

pub(super) struct RangeRestart {
    pub(super) path: PathBuf,
    pub(super) guard: TempFileGuard,
    pub(super) ticket: Ticket,
}

// Persisted only with the installed pointer, never inferred from a directory
// prefix. Both parent identities and the exact checkpoint survive the handoff.
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct Retirement {
    root: (u64, u64),
    directory: (u64, u64),
    scratch: PathBuf,
    checkpoint: PathBuf,
    original: crate::file_hash::PersistentFileVersion,
}

impl Retirement {
    pub(crate) async fn recover(
        self,
        db: &Db,
        gate: &ReusePublication<'_>,
        dest: PathBuf,
        expected: crate::file_hash::PersistentFileVersion,
    ) -> io::Result<()> {
        let root = parent(&dest)?;
        if parent(&self.scratch)? != root
            || parent(&self.checkpoint)? != root
            || self.checkpoint == dest
            || !self.checkpoint.to_string_lossy().ends_with(super::TEMP_EXT)
            || !self
                .scratch
                .file_name()
                .and_then(|v| v.to_str())
                .is_some_and(|v| {
                    v.strip_prefix(".fluxdown-restart-")
                        .is_some_and(|suffix| uuid::Uuid::parse_str(suffix).is_ok())
                })
            || gate.is_protected(&self.scratch).await
            || gate.is_protected(&self.checkpoint).await
        {
            return Err(changed());
        }
        let owner = db.replacement_guard().await?;
        let job = gate.queued_job();
        tokio::task::spawn_blocking(move || {
            let _gate = job.upgrade().ok_or(io::ErrorKind::Interrupted)?;
            owner.check_replacement(&self.checkpoint, &dest)?;
            let root = parent(&dest)?;
            let handle = open_directory(root)?;
            if identity(&handle)? != self.root {
                return Err(changed());
            }
            let retained = VerifiedFile::capture(&dest).map_err(io::Error::other)?;
            fluxdown_storage_guard::single_identity(retained.handle())?;
            if retained.persistent_version().as_ref() != Some(&expected) {
                return Err(changed());
            }
            let scratch = match fs::symlink_metadata(&self.scratch) {
                Ok(meta) if meta.is_dir() => {
                    let dir = open_directory(&self.scratch)?;
                    if identity(&dir)? != self.directory
                        || fs::read_dir(&self.scratch)?.next().transpose()?.is_some()
                    {
                        return Err(changed());
                    }
                    Some(dir)
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => None,
                _ => return Err(changed()),
            };
            match fs::symlink_metadata(&self.checkpoint) {
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Ok(meta) if meta.is_file() && scratch.is_some() => {
                    let old = VerifiedFile::capture(&self.checkpoint).map_err(io::Error::other)?;
                    fluxdown_storage_guard::single_identity(old.handle())?;
                    if old.persistent_version().as_ref() != Some(&self.original) {
                        return Err(changed());
                    }
                    sync(&handle, root)?;
                    retained.recheck_stage(&dest)?;
                    old.recheck_stage(&self.checkpoint)?;
                    fs::remove_file(&self.checkpoint)?;
                }
                _ => return Err(changed()),
            }
            if let Some(dir) = scratch {
                sync(&dir, &self.scratch)?;
                if identity(&open_directory(&self.scratch)?)? != self.directory {
                    return Err(changed());
                }
                fs::remove_dir(&self.scratch)?;
            }
            sync(&handle, root)
        })
        .await?
    }
}

struct Workspace {
    root: File,
    directory: File,
    member: File,
}

pub(super) struct Ticket {
    workspace: Arc<Workspace>,
    checkpoint: PathBuf,
    original: VerifiedFile,
    writer: TempFileGuard,
    disposition: Disposition,
}

enum Disposition {
    // Unbound, inspection interrupted, or publication attempted but not confirmed.
    Retain,
    Discard(VerifiedFile),
    Installed(PathBuf, VerifiedFile),
}

fn changed() -> io::Error {
    io::Error::other("full GET workspace or checkpoint changed")
}

fn parent(path: &Path) -> io::Result<&Path> {
    path.parent().ok_or_else(changed)
}

fn check_deadline(deadline: Instant) -> io::Result<()> {
    if Instant::now() >= deadline {
        return Err(io::ErrorKind::TimedOut.into());
    }
    Ok(())
}

impl Workspace {
    fn check(&self, path: &Path) -> io::Result<()> {
        let dir = parent(path)?;
        if identity(&open_directory(parent(dir)?)?)? != identity(&self.root)?
            || identity(&open_directory(dir)?)? != identity(&self.directory)?
        {
            return Err(changed());
        }
        Ok(())
    }
}

impl RangeRestart {
    pub(super) async fn create(
        db: &Db,
        task_id: &str,
        checkpoint: &Path,
        writer: &TempFileGuard,
    ) -> Result<Self, DownloadError> {
        let owner = db.replacement_guard().await?;
        let writer = writer.clone();
        let checkpoint = checkpoint.to_owned();
        let (path, root, directory, original, checkpoint, writer) =
            tokio::task::spawn_blocking(move || {
                let save = parent(&checkpoint)?;
                let dir = save.join(format!(
                    ".fluxdown-restart-{}",
                    uuid::Uuid::new_v4().simple()
                ));
                owner.check_replacement(&checkpoint, &dir)?;
                let original = VerifiedFile::capture(&checkpoint).map_err(io::Error::other)?;
                writer.verify_file(&checkpoint, original.handle())?;
                let root = open_directory(save)?;
                fs::create_dir(&dir)?;
                let directory = open_directory(&dir)?;
                Ok::<_, io::Error>((
                    dir.join("download"),
                    root,
                    directory,
                    original,
                    checkpoint,
                    writer,
                ))
            })
            .await
            .map_err(io::Error::other)??;
        let guard = TempFileGuard::acquire(&path, task_id).await?;
        let (path, guard, member) = tokio::task::spawn_blocking(move || {
            let member = guard.open_blocking(&path, WriteMode::Create, false)?;
            #[cfg(windows)]
            let member = {
                use std::os::windows::fs::OpenOptionsExt as _;
                use windows_sys::Win32::Storage::FileSystem::{
                    FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_DELETE, FILE_SHARE_READ,
                    FILE_SHARE_WRITE,
                };

                // Keep the original object pinned through the handoff. Publication
                // denies write sharing and needs delete access for the rename.
                let proof = File::options()
                    .read(true)
                    .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
                    .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
                    .open(&path)?;
                guard.verify_file(&path, &proof)?;
                drop(member);
                proof
            };
            Ok::<_, io::Error>((path, guard, member))
        })
        .await
        .map_err(io::Error::other)??;
        let workspace = Arc::new(Workspace {
            root,
            directory,
            member,
        });
        Ok(Self {
            path,
            guard,
            ticket: Ticket {
                workspace,
                checkpoint,
                original,
                writer,
                disposition: Disposition::Retain,
            },
        })
    }

    pub(super) async fn seal(&mut self) -> io::Result<u64> {
        let workspace = self.ticket.workspace.clone();
        let path = self.path.clone();
        let guard = self.guard.clone();
        let version = tokio::task::spawn_blocking(move || {
            workspace.check(&path)?;
            guard.verify_file(&path, &workspace.member)?;
            VerifiedFile::capture(&path).map_err(io::Error::other)
        })
        .await??;
        let len = version.len();
        self.ticket.disposition = Disposition::Discard(version);
        Ok(len)
    }

    pub(super) async fn retire(self, db: &Db, task_id: &str) -> io::Result<()> {
        let deadline = Instant::now() + DELETE_FILE_CLEANUP_TIMEOUT;
        tokio::time::timeout_at(deadline, self.retire_until(db, task_id, deadline))
            .await
            .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
    }

    async fn retire_until(self, db: &Db, task_id: &str, deadline: Instant) -> io::Result<()> {
        let installed = match &self.ticket.disposition {
            Disposition::Retain => {
                tracing::warn!(task_id, path = %self.path.display(), "retaining unconfirmed full GET workspace");
                return Ok(());
            }
            Disposition::Installed(..) => true,
            Disposition::Discard(_) => false,
        };
        let publication = ReusePublication::lock(db).await;
        let dir = parent(&self.path)?;
        if publication.is_protected(dir).await
            || db.intermediate_outputs.overlaps(dir).await
            || (installed && publication.is_protected(&self.ticket.checkpoint).await)
        {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let owner = db.replacement_guard().await?;
        let gate = publication.queued_job();
        tokio::task::spawn_blocking(move || {
            let _gate = gate.upgrade().ok_or(io::ErrorKind::Interrupted)?;
            check_deadline(deadline)?;
            owner.check_replacement(&self.path, &self.ticket.checkpoint)?;
            self.execute(deadline)
        })
        .await??;
        check_deadline(deadline)
    }

    fn execute(self, deadline: Instant) -> io::Result<()> {
        let dir = parent(&self.path)?;
        let ticket = &self.ticket;
        let workspace = &ticket.workspace;
        workspace.check(&self.path)?;
        check_deadline(deadline)?;
        let mut entries = fs::read_dir(dir)?;
        match &ticket.disposition {
            Disposition::Discard(version) => {
                if entries
                    .next()
                    .transpose()?
                    .is_none_or(|entry| entry.path() != self.path)
                    || entries.next().transpose()?.is_some()
                {
                    return Err(changed());
                }
                self.guard.verify_file(&self.path, &workspace.member)?;
                version.recheck_stage(&self.path)?;
                check_deadline(deadline)?;
                fs::remove_file(&self.path)?;
            }
            Disposition::Installed(dest, retained) => {
                if entries.next().transpose()?.is_some() || parent(dest)? != parent(dir)? {
                    return Err(changed());
                }
                verify_lock(&workspace.member, dest)?;
                // The new directory entry must survive before retiring the only checkpoint.
                check_deadline(deadline)?;
                sync(&workspace.root, parent(dir)?)?;
                ticket
                    .writer
                    .verify_file(&ticket.checkpoint, ticket.original.handle())?;
                ticket.original.recheck_stage(&ticket.checkpoint)?;
                retained.recheck_stage(dest)?;
                verify_lock(&workspace.member, dest)?;
                check_deadline(deadline)?;
                fs::remove_file(&ticket.checkpoint)?;
            }
            Disposition::Retain => return Err(changed()),
        }
        drop(entries);
        check_deadline(deadline)?;
        sync(&workspace.directory, dir)?;
        workspace.check(&self.path)?;
        check_deadline(deadline)?;
        fs::remove_dir(dir)?;
        check_deadline(deadline)?;
        sync(&workspace.root, parent(dir)?)
    }
}

#[cfg(unix)]
fn sync(handle: &File, _path: &Path) -> io::Result<()> {
    handle.sync_all()
}

#[cfg(all(windows, feature = "bt"))]
fn sync(_handle: &File, path: &Path) -> io::Result<()> {
    crate::bt_durability::sync_dir(path)
}

#[cfg(not(any(unix, all(windows, feature = "bt"))))]
fn sync(_handle: &File, _path: &Path) -> io::Result<()> {
    Err(io::ErrorKind::Unsupported.into())
}

impl Ticket {
    pub(super) fn retirement(&self, path: &Path) -> io::Result<Retirement> {
        Ok(Retirement {
            root: identity(&self.workspace.root)?,
            directory: identity(&self.workspace.directory)?,
            scratch: parent(path)?.to_owned(),
            checkpoint: self.checkpoint.clone(),
            original: self.original.persistent_version().ok_or_else(changed)?,
        })
    }

    pub(super) fn check_inspection(&mut self, observed: Option<&VerifiedFile>) -> io::Result<()> {
        let Disposition::Discard(version) =
            std::mem::replace(&mut self.disposition, Disposition::Retain)
        else {
            return Err(changed());
        };
        if let Some(observed) = observed {
            if !version.same_version(observed)? {
                return Err(changed());
            }
            self.disposition = Disposition::Discard(version);
        }
        Ok(())
    }

    pub(super) async fn prepare_publication(
        &mut self,
        path: &Path,
        db: &Db,
        publication: &ReusePublication<'_>,
    ) -> io::Result<VerifiedFile> {
        let Disposition::Discard(version) =
            std::mem::replace(&mut self.disposition, Disposition::Retain)
        else {
            return Err(changed());
        };
        if publication.is_protected(path).await {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let owner = db.replacement_guard().await?;
        let workspace = self.workspace.clone();
        let path = path.to_owned();
        tokio::task::spawn_blocking(move || {
            owner.check_replacement(&path, parent(&path)?)?;
            workspace.check(&path)?;
            verify_lock(&workspace.member, &path)?;
            version.recheck_stage(&path)?;
            Ok(version)
        })
        .await?
    }

    pub(super) async fn published(
        &mut self,
        path: &Path,
        installed: crate::file_hash::PersistentFileVersion,
    ) -> io::Result<()> {
        let workspace = self.workspace.clone();
        let path = path.to_owned();
        self.disposition = tokio::task::spawn_blocking(move || {
            verify_lock(&workspace.member, &path)?;
            let retained = VerifiedFile::capture(&path).map_err(io::Error::other)?;
            if retained.persistent_version().as_ref() != Some(&installed) {
                return Err(changed());
            }
            Ok::<_, io::Error>(Disposition::Installed(path, retained))
        })
        .await??;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{Db, Instant, RangeRestart, ReusePublication, TempFileGuard};
    use std::{fs, io, path::Path};

    async fn stage(db: &Db, dir: &Path) -> RangeRestart {
        let checkpoint = dir.join("partial");
        fs::write(&checkpoint, b"prefix").unwrap();
        let writer = TempFileGuard::acquire(&checkpoint, "task").await.unwrap();
        let mut attempt = RangeRestart::create(db, "task", &checkpoint, &writer)
            .await
            .unwrap();
        fs::write(&attempt.path, b"restart").unwrap();
        assert_eq!(attempt.seal().await.unwrap(), 7);
        attempt
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn sealed_member_allows_publication_without_write_sharing() {
        use std::os::windows::fs::OpenOptionsExt as _;
        use windows_sys::Win32::Storage::FileSystem::{FILE_SHARE_DELETE, FILE_SHARE_READ};

        let (_temp, db, out) = Db::isolated_output().await;
        let attempt = stage(&db, &out).await;
        let reader = fs::File::options()
            .read(true)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_DELETE)
            .open(&attempt.path)
            .unwrap();
        let output = out.join("complete");
        fs::rename(&attempt.path, &output).unwrap();
        assert_eq!(reader.metadata().unwrap().len(), 7);
        assert_eq!(fs::read(output).unwrap(), b"restart");
    }

    #[tokio::test]
    async fn replaced_members_and_directories_are_never_retired() {
        for change in ["leaf", "directory", "link", "rewrite", "extra"] {
            let (_temp, db, out) = Db::isolated_output().await;
            let attempt = stage(&db, &out).await;
            let path = attempt.path.clone();
            let dir = path.parent().unwrap();
            let old = out.join("old");
            match change {
                "leaf" => {
                    fs::rename(&path, old).unwrap();
                    fs::write(&path, b"foreign").unwrap();
                }
                "directory" => {
                    fs::rename(dir, &old).unwrap();
                    fs::create_dir(dir).unwrap();
                    fs::rename(old.join("download"), &path).unwrap();
                }
                "link" => fs::hard_link(&path, old).unwrap(),
                "rewrite" => fs::write(&path, b"different").unwrap(),
                _ => fs::write(dir.join("foreign"), b"extra").unwrap(),
            }
            let bytes = fs::read(&path).unwrap();
            assert!(attempt.retire(&db, "task").await.is_err(), "{change}");
            assert_eq!(fs::read(path).unwrap(), bytes);
            assert_eq!(fs::read(out.join("partial")).unwrap(), b"prefix");
        }
    }

    #[tokio::test]
    async fn queued_expiry_and_uncertain_publication_keep_the_last_copy() {
        let (_temp, db, out) = Db::isolated_output().await;
        let attempt = stage(&db, &out).await;
        let expired = attempt.path.clone();
        let error = attempt
            .retire_until(&db, "task", Instant::now())
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        let mut next = stage(&db, &out).await;
        let pending = next.path.clone();
        let publication = ReusePublication::lock(&db).await;
        let mut version = Some(
            next.ticket
                .prepare_publication(&pending, &db, &publication)
                .await
                .unwrap(),
        );
        let occupied = out.join("occupied");
        fs::write(&occupied, b"existing").unwrap();
        let result = super::super::claim_rename_checked(&pending, &occupied, &mut version).await;
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::AlreadyExists);
        drop(publication);
        next.retire(&db, "task").await.unwrap();
        assert_eq!(fs::read(occupied).unwrap(), b"existing");
        assert_eq!(fs::read(pending).unwrap(), b"restart");
        assert_eq!(fs::read(expired).unwrap(), b"restart");
        let fresh = stage(&db, &out).await;
        let dir = fresh.path.parent().unwrap().to_owned();
        fresh.retire(&db, "task").await.unwrap();
        assert!(!dir.try_exists().unwrap());
        assert_eq!(fs::read(out.join("partial")).unwrap(), b"prefix");
    }

    #[tokio::test]
    async fn changed_output_or_checkpoint_blocks_retirement_after_publish() {
        for change in ["before-handoff", "after-handoff", "checkpoint"] {
            let (_temp, db, out) = Db::isolated_output().await;
            let mut attempt = stage(&db, &out).await;
            let publication = ReusePublication::lock(&db).await;
            let mut version = Some(
                attempt
                    .ticket
                    .prepare_publication(&attempt.path, &db, &publication)
                    .await
                    .unwrap(),
            );
            let dest = out.join("complete");
            super::super::claim_rename_checked(&attempt.path, &dest, &mut version)
                .await
                .unwrap();
            let installed = crate::file_hash::PersistentFileVersion::capture(&dest)
                .await
                .unwrap()
                .unwrap();
            let checkpoint = out.join("partial");
            if change == "before-handoff" {
                fs::write(&dest, b"changed").unwrap();
                assert!(attempt.ticket.published(&dest, installed).await.is_err());
                drop(publication);
                attempt.retire(&db, "task").await.unwrap();
                assert_eq!(fs::read(&checkpoint).unwrap(), b"prefix");
                assert_eq!(fs::read(&dest).unwrap(), b"changed");
                continue;
            }
            attempt.ticket.published(&dest, installed).await.unwrap();
            drop(publication);
            let target = if change == "after-handoff" {
                &dest
            } else {
                &checkpoint
            };
            fs::write(target, b"replaced bytes").unwrap();
            assert!(attempt.retire(&db, "task").await.is_err());
            assert_eq!(fs::read(target).unwrap(), b"replaced bytes");
            assert!(checkpoint.try_exists().unwrap());
            assert!(dest.try_exists().unwrap());
        }
    }

    #[tokio::test]
    async fn durable_restart_retires_only_the_bound_checkpoint() -> anyhow::Result<()> {
        for fault in ["none", "checkpoint", "target", "scratch", "after-unlink"] {
            let (_temp, db, out) = Db::isolated_output().await;
            let dir = out.to_str().unwrap();
            db.insert_task(
                "task",
                "https://example.org",
                "item",
                dir,
                1,
                7,
                "",
                "",
                "",
                1,
            )
            .await?;
            let run = db.claim_run("task", 1).await?;
            let checkpoint = out.join("item.fdownloading");
            fs::write(&checkpoint, b"prefix")?;
            let writer = TempFileGuard::acquire(&checkpoint, "task").await?;
            let mut attempt = RangeRestart::create(&run, "task", &checkpoint, &writer).await?;
            fs::write(&attempt.path, b"restart")?;
            attempt.seal().await?;
            let scratch = attempt.path.parent().unwrap().to_owned();
            let dest = out.join("item");
            let gate = ReusePublication::lock(&run).await;
            let verified = attempt
                .ticket
                .prepare_publication(&attempt.path, &run, &gate)
                .await?;
            let plan = attempt.ticket.retirement(&attempt.path)?;
            super::super::claim_rename_checked(&attempt.path, &dest, &mut Some(verified)).await?;
            let version = crate::file_hash::PersistentFileVersion::capture(&dest)
                .await?
                .unwrap();
            assert!(
                run.bind_installed(
                    "task",
                    dir,
                    "item",
                    "item",
                    &version,
                    (None, Some(plan), None)
                )
                .await?
                .is_none()
            );
            drop((attempt, writer, gate));
            run.release_run().await?;
            match fault {
                "checkpoint" => fs::write(&checkpoint, b"edited")?,
                "target" => fs::write(&dest, b"changed")?,
                "scratch" => fs::write(scratch.join("foreign"), b"other")?,
                "after-unlink" => fs::remove_file(&checkpoint)?,
                _ => {}
            }
            assert!(!db.recover_delivery("task").await?);
            let result = crate::output::publication::recover(&db).await;
            if matches!(fault, "none" | "after-unlink") {
                result?;
                crate::output::publication::recover(&db).await?;
                assert!(!scratch.try_exists()?);
                assert!(!checkpoint.try_exists()?);
                assert!(db.recover_delivery("task").await?);
                assert_eq!(fs::read(&dest)?, b"restart");
            } else {
                assert!(result.is_err(), "{fault}");
                assert!(checkpoint.try_exists()?);
                assert!(scratch.try_exists()?);
                assert!(db.claim_run("task", 2).await.is_err());
                assert!(!db.recover_delivery("task").await?);
                assert_ne!(db.load_task_by_id("task").await?.unwrap().status, 3);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn unregistered_storage_refuses_before_any_staging_write() {
        let temp = tempfile::tempdir().unwrap();
        let db = Db::connect("sqlite::memory:").await.unwrap();
        let checkpoint = temp.path().join("partial");
        fs::write(&checkpoint, b"prefix").unwrap();
        let writer = TempFileGuard::acquire(&checkpoint, "task").await.unwrap();
        assert!(
            RangeRestart::create(&db, "task", &checkpoint, &writer)
                .await
                .is_err()
        );
        assert_eq!(fs::read(&checkpoint).unwrap(), b"prefix");
        assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 1);
    }
}
