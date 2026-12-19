//! A torrent job reads only regular files. Keep directory versions too: a replaced,
//! removed or added member can otherwise escape the final file-by-file check.
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::Read;
use std::path::{Component, Path, PathBuf};

use tokio_util::sync::CancellationToken;

use super::{
    LocalSeedError, LocalSeedPlan, check_cancelled, invalid, split_content_path, verify_bytes,
};
use crate::bt_downloader::FlatMoveDir;
use crate::file_hash::PersistentFileVersion;

const MAX_TORRENT_BYTES: u64 = 32 * 1024 * 1024;

fn changed() -> LocalSeedError {
    invalid("local seed input changed during preparation")
}

/// Resolve the parent, not the leaf. Retain the original spelling for the task
/// and verify that it still points to the same directory at handoff.
pub(super) struct BoundPath {
    original: PathBuf,
    pub(super) path: PathBuf,
    parent: FlatMoveDir,
}

impl BoundPath {
    pub(super) fn capture(original: &Path) -> Result<Self, LocalSeedError> {
        if !original.is_absolute() {
            return Err(invalid("path must be absolute"));
        }
        let name = original
            .file_name()
            .ok_or_else(|| invalid("missing file name"))?;
        #[cfg(windows)]
        if name.to_string_lossy().contains(':') {
            return Err(invalid("alternate data streams are not supported"));
        }
        let directory = original.parent().ok_or_else(|| invalid("missing parent"))?;
        let resolved = directory.canonicalize().map_err(invalid)?;
        Ok(Self {
            original: original.to_owned(),
            parent: FlatMoveDir::read(&resolved).map_err(invalid)?,
            path: resolved.join(name),
        })
    }

    // Path::file_name normalizes a trailing separator or "/.". Those select
    // directories and must never be silently reinterpreted as a file.
    pub(super) fn require_file_leaf(&self) -> Result<(), LocalSeedError> {
        let leaf = self.path.file_name().ok_or_else(changed)?;
        if !self
            .original
            .as_os_str()
            .as_encoded_bytes()
            .ends_with(leaf.as_encoded_bytes())
        {
            return Err(invalid("expected a file path, not a directory"));
        }
        Ok(())
    }

    pub(super) fn parent(&self) -> Result<&Path, LocalSeedError> {
        self.path.parent().ok_or_else(changed)
    }

    pub(super) fn recheck(&self) -> Result<(), LocalSeedError> {
        let parent = self.original.parent().ok_or_else(changed)?;
        if parent.canonicalize().map_err(invalid)? != self.parent()?
            || FlatMoveDir::read(self.parent()?).map_err(invalid)? != self.parent
        {
            return Err(changed());
        }
        Ok(())
    }
}

#[derive(PartialEq, Eq)]
struct Entry {
    directory: bool,
    version: PersistentFileVersion,
}

impl Entry {
    fn open(path: &Path) -> Result<(Self, File), LocalSeedError> {
        let meta = fs::symlink_metadata(path).map_err(invalid)?;
        if !(meta.is_file() || meta.is_dir()) {
            return Err(invalid("expected a regular file or directory, not a link"));
        }
        let mut options = fs::OpenOptions::new();
        options.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        }
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt as _;
            use windows_sys::Win32::Storage::FileSystem::{
                FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
            };
            options.custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT);
        }
        let file = options.open(path).map_err(invalid)?;
        let opened = file.metadata().map_err(invalid)?;
        #[cfg(windows)]
        {
            use std::os::windows::fs::MetadataExt as _;
            use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
            if opened.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
                return Err(invalid("reparse points are not supported"));
            }
        }
        if (meta.is_file() && !crate::file_hash::same_file_version(&meta, &opened))
            || (meta.is_dir() && !opened.is_dir())
        {
            return Err(changed());
        }
        let version = PersistentFileVersion::of(&file).map_err(invalid)?;
        Ok((
            Self {
                directory: opened.is_dir(),
                version,
            },
            file,
        ))
    }

    fn capture(path: &Path) -> Result<Self, LocalSeedError> {
        Self::open(path).map(|(entry, _)| entry)
    }
}

struct Imported {
    path: BoundPath,
    entry: Entry,
    handle: File,
}

fn read_torrent(
    file: &File,
    len: u64,
    cancel: &CancellationToken,
) -> Result<Vec<u8>, LocalSeedError> {
    if !(1..=MAX_TORRENT_BYTES).contains(&len) {
        return Err(invalid(
            "torrent must be nonempty and no larger than 32 MiB",
        ));
    }
    // Probe exactly one extra byte on this handle, even if the file keeps growing.
    let mut bytes = Vec::with_capacity(len as usize + 1);
    let mut limited = file.take(len + 1);
    while limited.limit() != 0 {
        check_cancelled(cancel)?;
        let read = limited
            .by_ref()
            .take(64 * 1024)
            .read_to_end(&mut bytes)
            .map_err(invalid)?;
        if read == 0 {
            break;
        }
    }
    if bytes.len() as u64 != len {
        return Err(changed());
    }
    Ok(bytes)
}

fn push_member(path: &mut PathBuf, component: Component<'_>) -> Result<(), LocalSeedError> {
    let Component::Normal(name) = component else {
        return Err(invalid("invalid torrent member path"));
    };
    #[cfg(windows)]
    if name.to_string_lossy().contains(':') {
        return Err(invalid("invalid torrent member path"));
    }
    path.push(name);
    Ok(())
}

pub(super) struct Inputs {
    root: BoundPath,
    directory: bool,
    members: BTreeMap<PathBuf, Entry>,
    whole_tree: bool,
    imported: Option<Imported>,
}

impl Inputs {
    pub(super) fn capture(path: &Path) -> Result<Self, LocalSeedError> {
        let root = BoundPath::capture(path)?;
        let entry = Entry::capture(&root.path)?;
        if !entry.directory {
            root.require_file_leaf()?;
        }
        Ok(Self {
            directory: entry.directory,
            members: BTreeMap::from([(root.path.clone(), entry)]),
            whole_tree: false,
            root,
            imported: None,
        })
    }

    pub(super) fn path(&self) -> &Path {
        &self.root.path
    }

    pub(super) fn check_output(&self, output: &BoundPath) -> Result<(), LocalSeedError> {
        if self.directory {
            let root = FlatMoveDir::read(self.path()).map_err(invalid)?;
            for ancestor in output.parent()?.ancestors() {
                if FlatMoveDir::read(ancestor).map_err(invalid)? == root {
                    return Err(invalid("torrent output is inside the content directory"));
                }
            }
        }
        Ok(())
    }

    pub(super) fn enumerate(&mut self, cancel: &CancellationToken) -> Result<(), LocalSeedError> {
        if !self.directory {
            return Ok(());
        }
        let mut dirs = vec![self.root.path.clone()];
        while let Some(dir) = dirs.pop() {
            check_cancelled(cancel)?;
            for child in fs::read_dir(dir).map_err(invalid)? {
                check_cancelled(cancel)?;
                let path = child.map_err(invalid)?.path();
                let entry = Entry::capture(&path)?;
                if entry.directory {
                    dirs.push(path.clone());
                }
                self.members.insert(path, entry);
            }
        }
        self.whole_tree = true;
        Ok(())
    }

    pub(super) fn import(
        &mut self,
        path: &Path,
        cancel: &CancellationToken,
    ) -> Result<Vec<u8>, LocalSeedError> {
        check_cancelled(cancel)?;
        let path = BoundPath::capture(path)?;
        path.require_file_leaf()?;
        let (entry, handle) = Entry::open(&path.path)?;
        if entry.directory {
            return Err(invalid("torrent input must be a regular file"));
        }
        let bytes = read_torrent(&handle, entry.version.len(), cancel)?;
        self.imported = Some(Imported {
            path,
            entry,
            handle,
        });
        Ok(bytes)
    }

    // For an existing torrent, bind only the named members, never unrelated
    // siblings. For generation the entire set was frozen before rqbit ran.
    fn member(&mut self, relative: &Path) -> Result<&Entry, LocalSeedError> {
        if !self.directory {
            return self.members.get(self.path()).ok_or_else(changed);
        }
        let mut path = self.root.path.clone();
        for component in relative.components() {
            push_member(&mut path, component)?;
            if !self.whole_tree && !self.members.contains_key(&path) {
                self.members.insert(path.clone(), Entry::capture(&path)?);
            }
        }
        self.members.get(&path).ok_or_else(changed)
    }

    pub(super) fn plan(
        &mut self,
        torrent_bytes: Vec<u8>,
        cancel: &CancellationToken,
    ) -> Result<LocalSeedPlan, LocalSeedError> {
        let (save_dir, file_name) = split_content_path(&self.root.original)?;
        let parsed = librqbit::torrent_from_bytes(&torrent_bytes).map_err(invalid)?;
        let info = parsed.validate_with_piece_layers().map_err(invalid)?;
        if (self.directory && info.info().length.is_some())
            || (!self.directory && info.info().files.is_some())
        {
            return Err(invalid(
                "torrent does not describe the selected content type",
            ));
        }
        let mut total_bytes = 0_i64;
        let mut files = 0;
        for file in info.iter_file_details() {
            check_cancelled(cancel)?;
            let attrs = file.attrs();
            if attrs.padding {
                continue;
            }
            let relative = file.filename.to_pathbuf();
            if attrs.symlink
                || file.symlink_path.is_some()
                || file
                    .filename
                    .iter_components_bytes()
                    .any(|part| part.is_empty() || part == b".")
                || (!self.directory
                    && (files != 0
                        || info.name().as_deref() != Some(file_name.as_str())
                        || relative != Path::new(&file_name)))
            {
                return Err(invalid("torrent does not describe the selected content"));
            }
            let entry = self.member(&relative)?;
            if entry.directory || entry.version.len() != file.len {
                return Err(invalid("torrent member type or length does not match"));
            }
            total_bytes = i64::try_from(file.len)
                .ok()
                .and_then(|len| total_bytes.checked_add(len))
                .ok_or_else(|| invalid("torrent size exceeds the supported range"))?;
            files += 1;
        }
        if files == 0
            || files
                != self
                    .members
                    .values()
                    .filter(|entry| !entry.directory)
                    .count()
        {
            return Err(invalid(
                "torrent member list does not match the selected content",
            ));
        }
        Ok(LocalSeedPlan {
            torrent_bytes,
            save_dir,
            file_name,
            is_directory: self.directory,
            total_bytes,
        })
    }

    pub(super) fn all_opened(&self) -> bool {
        self.members.values().all(|entry| entry.directory)
    }

    // Storage opens the original spelling, while snapshots use the resolved
    // parent. Check only this member's chain, never the other torrent files.
    pub(super) fn verify_opened(&mut self, path: &Path, file: &File) -> Result<(), LocalSeedError> {
        self.root.recheck()?;
        let mut resolved;
        let key = if self.directory {
            let relative = path
                .strip_prefix(&self.root.original)
                .map_err(|_| changed())?;
            resolved = self.root.path.clone();
            for component in relative.components() {
                let parent = self.members.get(&resolved).ok_or_else(changed)?;
                if !parent.directory || Entry::capture(&resolved)? != *parent {
                    return Err(changed());
                }
                push_member(&mut resolved, component)?;
            }
            resolved.as_path()
        } else if path == self.root.original {
            self.root.path.as_path()
        } else {
            return Err(changed());
        };
        let expected = self.members.get(key).ok_or_else(changed)?;
        if expected.directory
            || expected.version != PersistentFileVersion::of(file).map_err(invalid)?
            || Entry::capture(path)? != *expected
        {
            return Err(changed());
        }
        // Consume only verified files; siblings still need their shared ancestors.
        self.members.remove(key).ok_or_else(changed)?;
        Ok(())
    }

    pub(super) fn recheck(
        &self,
        torrent_bytes: &[u8],
        cancel: &CancellationToken,
    ) -> Result<(), LocalSeedError> {
        check_cancelled(cancel)?;
        self.root.recheck()?;
        for (path, expected) in &self.members {
            check_cancelled(cancel)?;
            if Entry::capture(path)? != *expected {
                return Err(changed());
            }
            // A directory stamp can miss additions on coarse filesystems.
            // Only generation owns the entire listing; imports name a subset.
            if self.whole_tree && expected.directory {
                for child in fs::read_dir(path).map_err(invalid)? {
                    check_cancelled(cancel)?;
                    if !self.members.contains_key(&child.map_err(invalid)?.path()) {
                        return Err(changed());
                    }
                }
            }
        }
        if let Some(input) = &self.imported {
            if input.entry.version != PersistentFileVersion::of(&input.handle).map_err(invalid)? {
                return Err(changed());
            }
            verify_bytes(&input.handle, torrent_bytes, cancel)?;
            if input.entry != Entry::capture(&input.path.path)? {
                return Err(changed());
            }
            input.path.recheck()?;
        }
        if self.directory || self.imported.is_some() {
            self.root.recheck()?;
        }
        check_cancelled(cancel)
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::io::Write as _;

    use super::{CancellationToken, Inputs, MAX_TORRENT_BYTES, read_torrent};

    #[test]
    fn growing_torrent_is_rejected_on_the_original_handle() {
        let mut file = tempfile::tempfile().unwrap();
        file.write_all(b"ab").unwrap();
        let len = file.metadata().unwrap().len();
        file.write_all(b"c").unwrap();
        std::io::Seek::rewind(&mut file).unwrap();
        assert!(read_torrent(&file, len, &CancellationToken::new()).is_err());
    }

    #[test]
    fn bounded_read_honors_cancellation_and_checks_growth_across_chunks() {
        use std::io::Seek as _;

        let mut file = tempfile::tempfile().unwrap();
        let len = 128 * 1024;
        file.set_len(len).unwrap();
        let cancelled = CancellationToken::new();
        cancelled.cancel();
        assert!(read_torrent(&file, len, &cancelled).is_err());
        assert_eq!(file.stream_position().unwrap(), 0);
        let cancel = CancellationToken::new();
        assert_eq!(read_torrent(&file, len, &cancel).unwrap().len() as u64, len);
        file.rewind().unwrap();
        file.set_len(len + 1024).unwrap();
        assert!(read_torrent(&file, len, &cancel).is_err());
        assert_eq!(file.stream_position().unwrap(), len + 1);
    }

    #[test]
    fn empty_and_oversized_inputs_are_rejected_before_reading() {
        let root = tempfile::tempdir().unwrap();
        let file = root.path().join("source");
        fs::write(&file, b"data").unwrap();
        let mut inputs = Inputs::capture(&file).unwrap();
        let torrent = root.path().join("input.torrent");
        let fd = fs::File::create(&torrent).unwrap();
        let cancel = CancellationToken::new();
        assert!(inputs.import(&torrent, &cancel).is_err());
        fd.set_len(MAX_TORRENT_BYTES + 1).unwrap();
        assert!(inputs.import(&torrent, &cancel).is_err());
    }

    #[test]
    fn replacement_with_original_length_and_mtime_invalidates_a_single_file() {
        let root = tempfile::tempdir().unwrap();
        let file = root.path().join("source");
        fs::write(&file, b"data").unwrap();
        let original = fs::metadata(&file).unwrap().modified().unwrap();
        let mut inputs = Inputs::capture(&file).unwrap();
        let opened = fs::File::open(&file).unwrap();
        fs::rename(&file, root.path().join("previous")).unwrap();
        let mut replacement = fs::File::create(&file).unwrap();
        replacement.write_all(b"next").unwrap();
        replacement.set_modified(original).unwrap();
        drop(replacement);
        assert!(inputs.recheck(&[], &CancellationToken::new()).is_err());
        assert!(inputs.verify_opened(&file, &opened).is_err());
        let current = fs::File::open(&file).unwrap();
        assert!(inputs.verify_opened(&file, &current).is_err());
        assert!(!inputs.all_opened());
    }

    #[test]
    fn single_file_must_be_opened_once_at_the_original_path() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("source");
        let alias = root.path().join("alias");
        fs::write(&path, b"data").unwrap();
        fs::hard_link(&path, &alias).unwrap();
        let mut inputs = Inputs::capture(&path).unwrap();
        let opened = fs::File::open(&path).unwrap();
        assert!(inputs.verify_opened(&alias, &opened).is_err());
        assert!(!inputs.all_opened());
        inputs.verify_opened(&path, &opened).unwrap();
        assert!(inputs.all_opened());
        assert!(inputs.verify_opened(&path, &opened).is_err());
    }

    #[test]
    fn opened_member_must_match_both_the_named_entry_and_the_handle() {
        let root = tempfile::tempdir().unwrap();
        let pack = root.path().join("pack");
        let sub = pack.join("sub");
        fs::create_dir_all(&sub).unwrap();
        let first = sub.join("first");
        let second = sub.join("second");
        let alias = sub.join("unlisted");
        fs::write(&first, b"data").unwrap();
        fs::write(&second, b"data").unwrap();
        fs::hard_link(&first, &alias).unwrap();
        let mut inputs = Inputs::capture(&pack).unwrap();
        inputs.member(std::path::Path::new("sub/first")).unwrap();
        inputs.member(std::path::Path::new("sub/second")).unwrap();
        let opened = fs::File::open(&first).unwrap();
        assert!(inputs.verify_opened(&second, &opened).is_err());
        assert!(inputs.verify_opened(&alias, &opened).is_err());
        inputs.verify_opened(&first, &opened).unwrap();
        assert!(inputs.verify_opened(&first, &opened).is_err());
        assert!(!inputs.all_opened());
        let other = fs::File::open(&second).unwrap();
        inputs.verify_opened(&second, &other).unwrap();
        assert!(inputs.all_opened());
    }

    #[cfg(unix)]
    #[test]
    fn redirected_parent_cannot_rebind_a_hard_link_to_the_same_file() {
        use std::os::unix::fs::symlink;

        let root = tempfile::tempdir().unwrap();
        let first = root.path().join("first");
        let second = root.path().join("second");
        fs::create_dir(&first).unwrap();
        fs::create_dir(&second).unwrap();
        fs::write(first.join("source"), b"data").unwrap();
        fs::hard_link(first.join("source"), second.join("source")).unwrap();
        let link = root.path().join("selected");
        symlink(&first, &link).unwrap();
        let path = link.join("source");
        let mut inputs = Inputs::capture(&path).unwrap();
        let opened = fs::File::open(&path).unwrap();
        fs::remove_file(&link).unwrap();
        symlink(&second, &link).unwrap();
        assert!(inputs.verify_opened(&path, &opened).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn opened_member_rejects_redirected_root_and_nested_directory() {
        for nested in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let pack = root.path().join("pack");
            let sub = pack.join("sub");
            fs::create_dir_all(&sub).unwrap();
            let path = sub.join("source");
            fs::write(&path, b"data").unwrap();
            let mut inputs = Inputs::capture(&pack).unwrap();
            inputs.enumerate(&CancellationToken::new()).unwrap();
            let opened = fs::File::open(&path).unwrap();
            let replaced = if nested { &sub } else { &pack };
            let moved = root.path().join("moved");
            fs::rename(replaced, &moved).unwrap();
            std::os::unix::fs::symlink(&moved, replaced).unwrap();
            assert!(inputs.verify_opened(&path, &opened).is_err());
        }
    }

    #[cfg(unix)]
    #[test]
    fn member_links_cannot_pull_external_files_into_generation() {
        let root = tempfile::tempdir().unwrap();
        let pack = root.path().join("pack");
        fs::create_dir(&pack).unwrap();
        let other = root.path().join("unselected");
        fs::write(&other, b"private").unwrap();
        std::os::unix::fs::symlink(&other, pack.join("alias")).unwrap();
        let mut inputs = Inputs::capture(&pack).unwrap();
        assert!(inputs.enumerate(&CancellationToken::new()).is_err());
    }
}
