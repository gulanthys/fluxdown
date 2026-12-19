//! Only a missing destination is eligible. Publication, not staging, decides
//! the conflict; never remove an existing or already-published destination.
use std::fs;
use std::io::{self, Write as _};
use std::path::Path;

use tokio_util::sync::CancellationToken;

use super::inputs::{BoundPath, Inputs};
use super::{LocalSeedError, check_cancelled, invalid, verify_bytes};
use crate::file_hash::{PersistentFileVersion, VerifiedFile};

pub(super) struct Output(BoundPath);

fn failed(error: impl std::fmt::Display) -> LocalSeedError {
    LocalSeedError::Operation(format!("write torrent output: {error}"))
}

fn unconfirmed(error: impl std::fmt::Display) -> LocalSeedError {
    LocalSeedError::OutputUnconfirmed(error.to_string())
}

impl Output {
    pub(super) fn reserve(path: &Path, inputs: &Inputs) -> Result<Self, LocalSeedError> {
        let destination = BoundPath::capture(path)?;
        destination.require_file_leaf()?;
        match fs::symlink_metadata(&destination.path) {
            Ok(_) => return Err(invalid("torrent output already exists")),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(invalid(error)),
        }
        inputs.check_output(&destination)?;
        Ok(Self(destination))
    }

    pub(super) fn publish(
        self,
        bytes: &[u8],
        inputs: &Inputs,
        cancel: &CancellationToken,
    ) -> Result<(), LocalSeedError> {
        check_cancelled(cancel)?;
        self.0.recheck()?;
        let parent = self.0.parent()?;
        #[cfg(windows)]
        crate::bt_durability::require_local_ntfs(parent).map_err(failed)?;
        let mut stage = tempfile::NamedTempFile::new_in(parent).map_err(failed)?;
        for chunk in bytes.chunks(64 * 1024) {
            check_cancelled(cancel)?;
            stage.write_all(chunk).map_err(failed)?;
        }
        check_cancelled(cancel)?;
        stage.as_file().sync_all().map_err(failed)?;
        let version = PersistentFileVersion::of(stage.as_file()).map_err(failed)?;
        verify_bytes(stage.as_file(), bytes, cancel).map_err(failed)?;
        inputs.recheck(bytes, cancel)?;
        self.0.recheck()?;
        let verified = VerifiedFile::capture(stage.path()).map_err(failed)?;
        if version.len() != bytes.len() as u64
            || verified.persistent_version().as_ref() != Some(&version)
        {
            return Err(failed("staged torrent changed before publication"));
        }
        check_cancelled(cancel)?;
        #[cfg(not(windows))]
        {
            stage
                .persist_noclobber(&self.0.path)
                .map_err(|error| failed(error.error))?;
            crate::bt_durability::sync_dir(parent).map_err(unconfirmed)?;
        }
        #[cfg(windows)]
        {
            // Use the existing write-through move rather than a volume flush,
            // which would require administrator privileges.
            crate::bt_downloader::publish_flat_path(stage.path(), &self.0.path, false)
                .map_err(failed)?;
            stage.disable_cleanup(true);
        }
        self.confirm(&version, bytes, cancel)
    }

    fn confirm(
        &self,
        version: &PersistentFileVersion,
        bytes: &[u8],
        cancel: &CancellationToken,
    ) -> Result<(), LocalSeedError> {
        self.0.recheck().map_err(unconfirmed)?;
        let published = VerifiedFile::capture(&self.0.path).map_err(unconfirmed)?;
        if !published
            .persistent_version()
            .is_some_and(|stamp| version.same_after_rename(&stamp))
        {
            return Err(unconfirmed(
                "published torrent identity could not be confirmed",
            ));
        }
        // A rename legitimately changes ctime. A same-size rewrite with its
        // mtime restored can therefore pass the identity check above.
        verify_bytes(published.handle(), bytes, cancel).map_err(unconfirmed)?;
        published.recheck_stage(&self.0.path).map_err(unconfirmed)?;
        self.0.recheck().map_err(unconfirmed)
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::{CancellationToken, Inputs, Output};

    #[test]
    fn replaced_publication_is_unconfirmed_and_neither_file_is_removed() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source.bin");
        fs::write(&source, b"content").unwrap();
        let inputs = Inputs::capture(&source).unwrap();
        let path = root.path().join("target.torrent");
        let target = Output::reserve(&path, &inputs).unwrap();
        fs::write(&path, b"first").unwrap();
        let version = super::PersistentFileVersion::of(&fs::File::open(&path).unwrap()).unwrap();
        let original = root.path().join("original");
        fs::rename(&path, &original).unwrap();
        fs::write(&path, b"other").unwrap();
        assert!(matches!(
            target.confirm(&version, b"first", &CancellationToken::new()),
            Err(super::LocalSeedError::OutputUnconfirmed(_))
        ));
        assert_eq!(fs::read(original).unwrap(), b"first");
        assert_eq!(fs::read(path).unwrap(), b"other");
    }

    #[test]
    fn same_inode_rewrite_with_restored_mtime_is_not_a_confirmed_export() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source.bin");
        fs::write(&source, b"content").unwrap();
        let inputs = Inputs::capture(&source).unwrap();
        let path = root.path().join("target.torrent");
        let target = Output::reserve(&path, &inputs).unwrap();
        fs::write(&path, b"first").unwrap();
        let file = fs::File::options().write(true).open(&path).unwrap();
        let version = super::PersistentFileVersion::of(&file).unwrap();
        let modified = file.metadata().unwrap().modified().unwrap();
        fs::write(&path, b"other").unwrap();
        file.set_modified(modified).unwrap();
        drop(file);
        assert!(matches!(
            target.confirm(&version, b"first", &CancellationToken::new()),
            Err(super::LocalSeedError::OutputUnconfirmed(_))
        ));
        assert_eq!(fs::read(&path).unwrap(), b"other");
    }

    #[test]
    fn imported_payload_cannot_be_swapped_or_truncated_at_export() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source");
        let torrent = root.path().join("input.torrent");
        let output = root.path().join("out.torrent");
        fs::write(&source, b"data").unwrap();
        fs::write(&torrent, vec![3; 64 * 1024 + 1]).unwrap();
        let mut inputs = Inputs::capture(&source).unwrap();
        let cancel = CancellationToken::new();
        let mut payload = inputs.import(&torrent, &cancel).unwrap();
        let target = Output::reserve(&output, &inputs).unwrap();
        assert!(
            target
                .publish(&payload[..64 * 1024], &inputs, &cancel)
                .is_err()
        );
        assert!(!output.try_exists().unwrap());

        payload[64 * 1024] ^= 1;
        let target = Output::reserve(&output, &inputs).unwrap();
        assert!(target.publish(&payload, &inputs, &cancel).is_err());
        assert!(!output.try_exists().unwrap());
        let original = fs::read(&torrent).unwrap();
        Output::reserve(&output, &inputs)
            .unwrap()
            .publish(&original, &inputs, &cancel)
            .unwrap();
        assert_eq!(fs::read(output).unwrap(), original);
    }

    #[test]
    fn raced_output_hardlink_cannot_truncate_the_content() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source.bin");
        fs::write(&source, b"preserve").unwrap();
        let output = root.path().join("target.torrent");
        let inputs = Inputs::capture(&source).unwrap();
        let target = Output::reserve(&output, &inputs).unwrap();
        fs::hard_link(&source, &output).unwrap();
        assert!(
            target
                .publish(b"bytes", &inputs, &CancellationToken::new())
                .is_err()
        );
        assert_eq!(fs::read(&source).unwrap(), b"preserve");
        assert_eq!(fs::read(&output).unwrap(), b"preserve");
    }

    #[test]
    fn conflicting_name_at_commit_is_preserved_even_when_inputs_stay_unchanged() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source.bin");
        fs::write(&source, b"data").unwrap();
        let output = root.path().join("target.torrent");
        let inputs = Inputs::capture(&source).unwrap();
        let target = Output::reserve(&output, &inputs).unwrap();
        fs::write(&output, b"winner").unwrap();
        assert!(
            target
                .publish(b"bytes", &inputs, &CancellationToken::new())
                .is_err()
        );
        assert_eq!(fs::read(&output).unwrap(), b"winner");
    }

    #[test]
    fn directory_spelling_cannot_authorize_a_different_output_file() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("data");
        fs::write(&source, b"original").unwrap();
        let inputs = Inputs::capture(&source).unwrap();
        let output = root.path().join("target.torrent");
        for path in [output.join(""), output.join(".")] {
            assert!(Output::reserve(&path, &inputs).is_err());
        }
        assert!(!output.try_exists().unwrap());
    }

    #[test]
    fn output_inside_content_and_pre_cancelled_export_are_rejected() {
        let root = tempfile::tempdir().unwrap();
        let pack = root.path().join("pack");
        fs::create_dir_all(pack.join("nested")).unwrap();
        let inputs = Inputs::capture(&pack).unwrap();
        let inside = pack.join("nested/target.torrent");
        assert!(Output::reserve(&inside, &inputs).is_err());
        assert!(!inside.try_exists().unwrap());
        let outside = root.path().join("target.torrent");
        let target = Output::reserve(&outside, &inputs).unwrap();
        let cancelled = CancellationToken::new();
        cancelled.cancel();
        assert!(target.publish(b"bytes", &inputs, &cancelled).is_err());
        assert!(!outside.try_exists().unwrap());
    }
}
