//! The journal owns the decision and the caller holds the task and destination
//! grants. A copy has a new identity: only its own receipt can authorize land.
use super::{inspect, land, parent, parents, sync};
use crate::file_hash::{HashAlgorithm, PersistentFileVersion as Version, hash_verified_file};
use fluxdown_storage_guard::{identity, open_directory, open_regular, single_identity};
use sha2::{Digest as _, Sha256};
use std::fs::{self, File};
use std::io::{self, Read as _, Write as _};
use std::path::Path;

pub(super) struct Copy<'a> {
    pub(super) source: &'a Path,
    pub(super) destination: &'a Path,
    pub(super) temp: &'a Path,
    pub(super) anchors: [(u64, u64); 2],
    pub(super) source_version: &'a Version,
}

fn require(path: &Path, expected: &Version) -> io::Result<()> {
    if inspect(path)?.as_ref() != Some(expected) {
        return Err(io::Error::other("copy object changed"));
    }
    Ok(())
}

// On Android resolve the leaf against the held directory even if an ancestor
// changes after authorization. Never fall back to a different pathname on error.
fn with_leaf<T>(
    path: &Path,
    anchor: (u64, u64),
    effect: impl FnOnce(&Path) -> io::Result<T>,
) -> io::Result<T> {
    let directory = open_directory(parent(path)?)?;
    if identity(&directory)? != anchor {
        return Err(io::Error::other("copy directory changed"));
    }
    #[cfg(any(target_os = "android", target_os = "linux"))]
    {
        use std::os::fd::AsRawFd as _;
        let root = format!("/proc/self/fd/{}", directory.as_raw_fd());
        let leaf = path.file_name().ok_or(io::ErrorKind::InvalidInput)?;
        effect(&Path::new(&root).join(leaf))
    }
    #[cfg(not(any(target_os = "android", target_os = "linux")))]
    effect(path)
}

fn remove(path: &Path, anchor: (u64, u64), expected: &Version) -> io::Result<()> {
    with_leaf(path, anchor, |leaf| {
        require(leaf, expected)?;
        fs::remove_file(leaf)
    })?;
    sync(path)
}

fn digest(path: &Path, expected: &Version) -> io::Result<String> {
    let (digest, verified) =
        hash_verified_file(path, HashAlgorithm::Sha256, || false).map_err(io::Error::other)?;
    single_identity(verified.handle())?;
    if verified.persistent_version().as_ref() != Some(expected) {
        return Err(io::Error::other("copy changed while verifying contents"));
    }
    Ok(digest)
}

impl Copy<'_> {
    fn check_paths(&self) -> io::Result<()> {
        if self.source == self.destination
            || self.source == self.temp
            || self.temp == self.destination
            || parent(self.temp)? != parent(self.destination)?
            || parents(self.source, self.destination)? != self.anchors
        {
            return Err(io::Error::other("copy paths changed"));
        }
        Ok(())
    }

    /// Return the durable temporary version for the journal, not a source stamp.
    pub(super) fn stage(&self) -> io::Result<Version> {
        self.check_paths()?;
        let mut source = open_regular(self.source)?;
        if Version::of(&source)? != *self.source_version {
            return Err(io::Error::other("copy source changed"));
        }
        if inspect(self.destination)?.is_some() {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        let mut output = with_leaf(self.temp, self.anchors[1], |leaf| {
            let mut options = File::options();
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt as _;
                options.mode(0o600);
            }
            options.write(true).create_new(true).open(leaf)
        })?;
        match self.write_copy(&mut source, &mut output) {
            Ok(version) => Ok(version),
            Err(error) => {
                // Only this still-open, exclusively created object is ours.
                self.check_paths()?;
                single_identity(&output)?;
                remove(self.temp, self.anchors[1], &Version::of(&output)?)?;
                Err(error)
            }
        }
    }

    fn write_copy(&self, source: &mut File, output: &mut File) -> io::Result<Version> {
        self.check_paths()?;
        require(self.temp, &Version::of(output)?)?;
        let mut hash = Sha256::new();
        let mut remaining = self.source_version.len();
        let mut buffer = [0u8; 64 * 1024];
        while remaining != 0 {
            let size = remaining.min(buffer.len() as u64) as usize;
            let chunk = &mut buffer[..size];
            source.read_exact(chunk)?;
            hash.update(&*chunk);
            output.write_all(chunk)?;
            remaining -= size as u64;
        }
        output.sync_all()?;
        sync(self.temp)?;
        let version = Version::of(output)?;
        if version.len() != self.source_version.len()
            || digest(self.temp, &version)? != hex::encode(hash.finalize())
            || Version::of(source)? != *self.source_version
        {
            return Err(io::Error::other("copy contents changed"));
        }
        self.check_paths()?;
        require(self.source, self.source_version)?;
        require(self.temp, &version)?;
        Ok(version)
    }

    /// Before commit `receipt` identifies the temporary file. After commit it
    /// must be the exact landed version stored with the database decision.
    pub(super) fn apply(
        &self,
        receipt: &Version,
        decision: Option<bool>,
        live: bool,
    ) -> io::Result<Option<Version>> {
        self.check_paths()?;
        if receipt.len() != self.source_version.len() {
            return Err(io::Error::other("invalid copy receipt"));
        }
        if decision == Some(true) {
            if inspect(self.temp)?.is_some() {
                return Err(io::Error::other("copy temporary name reoccupied"));
            }
            require(self.destination, receipt)?;
            sync(self.destination)?;
            self.check_paths()?;
            if inspect(self.source)?.is_some() {
                require(self.destination, receipt)?;
                remove(self.source, self.anchors[0], self.source_version)?;
            } else {
                // The unlink may have succeeded before the directory barrier.
                sync(self.source)?;
            }
            self.check_paths()?;
            require(self.destination, receipt)?;
            return Ok(Some(receipt.clone()));
        }

        require(self.source, self.source_version)?;
        if decision == Some(false) {
            self.restore(receipt, live)?;
            self.check_paths()?;
            require(self.source, self.source_version)?;
            return Ok(None);
        }
        if !live {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        require(self.temp, receipt)?;
        let actual = land(self.temp, self.destination, [self.anchors[1]; 2], receipt)?;
        self.check_paths()?;
        require(self.source, self.source_version)?;
        require(self.destination, &actual)?;
        Ok(Some(actual))
    }

    fn restore(&self, receipt: &Version, live: bool) -> io::Result<()> {
        let staged = inspect(self.temp)?;
        let landed = inspect(self.destination)?;
        if staged.is_none() && landed.is_none() {
            return sync(self.destination);
        }
        // A recovered journal is not a fresh grant to remove external files.
        if !live {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        let owned = match (staged, landed) {
            (Some(current), None) if &current == receipt => current,
            (None, Some(current)) if receipt.same_after_rename(&current) => {
                // ctime changes on rename. Reject an in-place edit even if its
                // author restored mtime and kept the length unchanged.
                if digest(self.destination, &current)? != digest(self.source, self.source_version)?
                {
                    return Err(io::Error::other("landed copy contents changed"));
                }
                self.check_paths()?;
                require(self.source, self.source_version)?;
                land(self.destination, self.temp, [self.anchors[1]; 2], &current)?
            }
            _ => return Err(io::Error::other("unrecognized copy layout")),
        };
        self.check_paths()?;
        require(self.source, self.source_version)?;
        remove(self.temp, self.anchors[1], &owned)
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::{Copy, Version, inspect, parents};
    use std::{fs, io};

    const DATA: &[u8] = b"private content";

    fn fixture(test: impl FnOnce(&Copy<'_>) -> io::Result<()>) -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let private = root.path().join("private");
        let public = root.path().join("public");
        fs::create_dir(&private)?;
        fs::create_dir(&public)?;
        let source = private.join("partial");
        let destination = public.join("final");
        fs::write(&source, DATA)?;
        test(&Copy {
            source: &source,
            destination: &destination,
            temp: &public.join(".copy"),
            anchors: parents(&source, &destination)?,
            source_version: &inspect(&source)?.ok_or(io::ErrorKind::NotFound)?,
        })
    }

    fn place(copy: &Copy<'_>, receipt: &Version) -> io::Result<Version> {
        copy.apply(receipt, None, true)?
            .ok_or(io::ErrorKind::NotFound.into())
    }

    #[test]
    fn only_the_committed_destination_retires_the_source() -> io::Result<()> {
        fixture(|copy| {
            let receipt = copy.stage()?;
            assert!(!copy.destination.try_exists()?);
            let actual = place(copy, &receipt)?;
            assert!(!copy.source_version.same_after_rename(&actual));
            assert_eq!(inspect(copy.destination)?.as_ref(), Some(&actual));
            assert_eq!(fs::read(copy.source)?, DATA);
            assert!(copy.apply(&receipt, Some(false), false).is_err());
            assert_eq!(fs::read(copy.destination)?, DATA);
            for _ in 0..2 {
                assert_eq!(
                    copy.apply(&actual, Some(true), false)?.as_ref(),
                    Some(&actual)
                );
                assert!(!copy.source.try_exists()?);
                assert_eq!(fs::read(copy.destination)?, DATA);
            }
            Ok(())
        })
    }

    #[test]
    fn live_abort_preserves_the_source_before_and_after_land() -> io::Result<()> {
        for landed in [false, true] {
            fixture(|copy| {
                let receipt = copy.stage()?;
                if landed {
                    place(copy, &receipt)?;
                }
                assert!(copy.apply(&receipt, Some(false), true)?.is_none());
                assert!(copy.apply(&receipt, Some(false), false)?.is_none());
                assert!(!copy.temp.try_exists()?);
                assert!(!copy.destination.try_exists()?);
                assert_eq!(fs::read(copy.source)?, DATA);
                Ok(())
            })?;
        }
        Ok(())
    }

    #[test]
    fn competing_names_and_rebound_parents_are_not_consumed() -> io::Result<()> {
        fixture(|copy| {
            fs::write(copy.temp, b"foreign")?;
            assert!(copy.stage().is_err());
            assert_eq!(fs::read(copy.temp)?, b"foreign");
            fs::remove_file(copy.temp)?;
            let receipt = copy.stage()?;
            fs::write(copy.destination, DATA)?;
            assert!(place(copy, &receipt).is_err());
            assert!(copy.apply(&receipt, Some(false), true).is_err());
            assert_eq!(fs::read(copy.destination)?, DATA);
            let public = copy
                .destination
                .parent()
                .ok_or(io::ErrorKind::InvalidInput)?;
            fs::rename(public, public.with_file_name("displaced"))?;
            fs::create_dir(public)?;
            assert!(copy.stage().is_err());
            assert!(copy.apply(&receipt, Some(false), true).is_err());
            assert!(!copy.temp.try_exists()?);
            assert_eq!(fs::read(copy.source)?, DATA);
            Ok(())
        })
    }

    #[test]
    fn edited_public_contents_and_replaced_private_sources_fail_closed() -> io::Result<()> {
        fixture(|copy| {
            let receipt = copy.stage()?;
            let actual = place(copy, &receipt)?;
            let modified = fs::metadata(copy.destination)?.modified()?;
            fs::write(copy.destination, b"changed content")?;
            fs::File::open(copy.destination)?.set_modified(modified)?;
            assert!(copy.apply(&receipt, Some(false), true).is_err());
            assert_eq!(fs::read(copy.destination)?, b"changed content");
            assert_eq!(fs::read(copy.source)?, DATA);
            fs::rename(copy.destination, copy.temp)?;
            fs::write(copy.destination, DATA)?;
            fs::remove_file(copy.temp)?;
            assert!(copy.apply(&actual, Some(true), false).is_err());
            assert_eq!(fs::read(copy.source)?, DATA);
            Ok(())
        })?;
        fixture(|copy| {
            let actual = place(copy, &copy.stage()?)?;
            fs::rename(copy.source, copy.source.with_file_name("saved"))?;
            fs::write(copy.source, DATA)?;
            assert!(copy.apply(&actual, Some(true), false).is_err());
            assert_eq!(fs::read(copy.source)?, DATA);
            assert_eq!(fs::read(copy.destination)?, DATA);
            Ok(())
        })
    }
}
