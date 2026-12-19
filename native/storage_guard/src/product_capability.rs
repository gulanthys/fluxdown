//! Private staging is a child of a pinned host container, never the save directory.
use crate::{identity, open_directory};
use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};

/// A private staging directory bound to the host's live container handle.
#[derive(Debug)]
pub struct Workspace {
    container: File,
    directory: File,
    root: PathBuf,
    tasks: std::sync::Mutex<std::collections::HashMap<std::ffi::OsString, File>>,
}

impl Workspace {
    /// Bind the native host's already acquired private container, not a user save path.
    pub fn bind(data: &Path, container: &File) -> io::Result<Self> {
        let data = data.canonicalize()?;
        let id = identity(container)?;
        if identity(&open_directory(&data)?)? != id {
            return Err(io::Error::other("private container changed"));
        }
        let root = data.join("transfer-work");
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt as _;
            builder.mode(0o700);
        }
        match builder.create(&root) {
            Ok(()) => container.sync_all()?,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
        let directory = open_directory(&root)?;
        let work = identity(&directory)?;
        if work == id || work.0 != id.0 {
            return Err(io::Error::other("private workspace is not isolated"));
        }
        let grant = Self {
            container: container.try_clone()?,
            directory,
            root,
            tasks: Default::default(),
        };
        grant.verify(&data)?;
        Ok(grant)
    }

    /// Revalidate both names against the original live handles at the operation boundary.
    pub fn verify(&self, data: &Path) -> io::Result<()> {
        if identity(&open_directory(data)?)? != identity(&self.container)?
            || identity(&open_directory(&self.root)?)? != identity(&self.directory)?
            || self.root.parent() != Some(data.canonicalize()?.as_path())
        {
            return Err(io::Error::other("private workspace changed"));
        }
        Ok(())
    }

    /// Resolve only direct children. No caller-controlled directory traversal is admitted.
    pub fn member(&self, leaf: &str) -> io::Result<PathBuf> {
        if Path::new(leaf).file_name() != Some(leaf.as_ref()) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        self.verify(self.root.parent().ok_or(io::ErrorKind::InvalidInput)?)?;
        Ok(self.root.join(leaf))
    }

    /// Pin one private task area, preserving the checkpoint's original leaf names.
    pub fn task_dir(&self, key: &str) -> io::Result<PathBuf> {
        let path = self.member(key)?;
        let mut tasks = self
            .tasks
            .lock()
            .map_err(|_| io::Error::other("workspace poisoned"))?;
        if let Some(original) = tasks.get(std::ffi::OsStr::new(key)) {
            if identity(original)? != identity(&open_directory(&path)?)? {
                return Err(io::Error::other("task workspace changed"));
            }
        } else {
            match fs::create_dir(&path) {
                Ok(()) => self.directory.sync_all()?,
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error),
            }
            let handle = open_directory(&path)?;
            if identity(&handle)?.0 != identity(&self.directory)?.0 {
                return Err(io::ErrorKind::Unsupported.into());
            }
            tasks.insert(key.into(), handle);
        }
        Ok(path)
    }

    /// A path spelling alone is insufficient: the original parent must still be held.
    pub fn contains(&self, path: &Path) -> io::Result<bool> {
        let Some(leaf) = path.file_name().and_then(|name| name.to_str()) else {
            return Ok(false);
        };
        let Some(parent) = path.parent() else {
            return Ok(false);
        };
        if parent.parent() != Some(self.root.as_path()) {
            return Ok(false);
        }
        let key = parent
            .file_name()
            .and_then(|key| key.to_str())
            .ok_or(io::ErrorKind::InvalidInput)?;
        if key.len() != 64 || !key.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Ok(false);
        }
        Ok(self.task_dir(key)?.join(leaf) == path)
    }
}

#[cfg(test)]
mod tests {
    use super::{Workspace, open_directory};
    use std::{fs, io};

    #[test]
    fn workspace_rejects_public_siblings_and_rebound_roots() -> io::Result<()> {
        let base = tempfile::tempdir()?;
        let data = base.path().join("private");
        fs::create_dir(&data)?;
        let handle = open_directory(&data)?;
        assert!(Workspace::bind(base.path(), &handle).is_err());
        let grant = Workspace::bind(&data, &handle)?;
        let staged = grant.task_dir(&"a".repeat(64))?.join("media");
        assert!(grant.contains(&staged)?);
        assert!(!grant.contains(&data.join("media"))?);
        assert!(grant.member("../media").is_err());
        fs::rename(&grant.root, data.join("old"))?;
        fs::create_dir(&grant.root)?;
        assert!(grant.contains(&staged).is_err());
        Ok(())
    }
}
