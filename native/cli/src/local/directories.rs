//! Freeze `--local` paths before asynchronous setup. Never create a download directory here.

use std::fs::{File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};

use fluxdown_engine::category_route::validate_directory;
use fluxdown_engine::file_hash::same_file;

use super::{ClientError, ExitCode, host_error};

struct Anchor {
    path: String,
    handle: File,
}

pub(super) struct Invocation(io::Result<Anchor>);

pub(super) struct Destination {
    path: String,
    anchor: Option<Anchor>,
}

fn open_directory(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
        const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
        options
            .access_mode(0)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT);
    }
    options.open(path)
}

fn utf8(path: PathBuf) -> io::Result<String> {
    path.into_os_string()
        .into_string()
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "directory is not valid UTF-8"))
}

impl Anchor {
    fn capture() -> io::Result<Self> {
        let handle = open_directory(Path::new("."))?;
        Self::bind(handle, std::env::current_dir()?)
    }

    fn bind(handle: File, path: PathBuf) -> io::Result<Self> {
        let path = utf8(path)?;
        validate_directory(&path).map_err(io::Error::other)?;
        Ok(Self { path, handle })
    }

    fn verify(&self) -> io::Result<()> {
        let path = Path::new(&self.path);
        let metadata = path.symlink_metadata()?;
        #[cfg(windows)]
        {
            use std::os::windows::fs::MetadataExt;
            const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
            if metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
                return Err(io::Error::other("working directory is a reparse point"));
            }
        }
        if !metadata.is_dir() || !same_file(&self.handle, &open_directory(path)?)? {
            return Err(io::Error::other("working directory was replaced"));
        }
        Ok(())
    }

    fn join(&self, relative: &Path) -> Result<String, ClientError> {
        // Windows drive-relative and root-relative paths can replace part of a join.
        // On Unix they would silently become unrelated literal child names instead.
        let raw = relative.as_os_str().as_encoded_bytes();
        if relative.has_root()
            || raw.starts_with(b"\\")
            || matches!(raw, [b'a'..=b'z' | b'A'..=b'Z', b':', ..])
        {
            return Err(ClientError::new(
                "ambiguous directory prefix",
                ExitCode::BadRequest,
            ));
        }
        utf8(Path::new(&self.path).join(relative)).map_err(host_error)
    }
}

impl Invocation {
    pub(super) fn capture() -> Self {
        Self(Anchor::capture())
    }

    pub(super) fn data_dir(&self, dir: &Path) -> Result<String, ClientError> {
        if dir.is_absolute() {
            return dir.to_str().map(str::to_owned).ok_or_else(|| {
                ClientError::new("data directory is not valid UTF-8", ExitCode::BadRequest)
            });
        }
        let anchor = self
            .0
            .as_ref()
            .map_err(|e| host_error(format!("cannot resolve current dir: {e}")))?;
        anchor.verify().map_err(host_error)?;
        anchor.join(dir)
    }

    /// Only an explicit relative argument has this invocation's cwd as its base.
    /// An old relative setting has no known anchor; never reinterpret it here.
    pub(super) fn resolve(
        self,
        explicit: Option<String>,
        configured: Option<String>,
    ) -> Result<(Destination, String), ClientError> {
        let explicit = explicit.filter(|value| !value.trim().is_empty());
        let configured = configured.filter(|value| !value.trim().is_empty());
        let relative = explicit
            .as_deref()
            .is_some_and(|dir| Path::new(dir).is_relative());
        let anchor = if relative || configured.is_none() {
            match self.0.and_then(|cwd| {
                cwd.verify()?;
                Ok(cwd)
            }) {
                Ok(cwd) => Some(cwd),
                Err(error) if !relative && explicit.is_some() => {
                    eprintln!("fluxdown: untracked file reuse disabled: {error}");
                    None
                }
                Err(error) => {
                    return Err(host_error(format!("cannot resolve current dir: {error}")));
                }
            }
        } else {
            None
        };
        // Keep the reuse root independent of -d, even when that root is unavailable.
        let default = match configured {
            Some(dir) => match validate_directory(&dir) {
                Ok(()) => dir,
                Err(error) if explicit.is_some() => {
                    eprintln!(
                        "fluxdown: invalid default_save_dir; untracked file reuse disabled: {error}"
                    );
                    String::new()
                }
                Err(error) => {
                    return Err(ClientError::new(
                        format!("invalid default_save_dir: {error}"),
                        ExitCode::BadRequest,
                    ));
                }
            },
            None => anchor
                .as_ref()
                .map_or_else(String::new, |cwd| cwd.path.clone()),
        };
        let path = if let Some(dir) = explicit {
            let path = match &anchor {
                Some(cwd) if relative => cwd.join(Path::new(&dir))?,
                _ => dir,
            };
            validate_directory(&path).map_err(|e| ClientError::new(e, ExitCode::BadRequest))?;
            path
        } else {
            default.clone()
        };
        Ok((Destination { path, anchor }, default))
    }
}

impl Destination {
    pub(super) fn checked_path(&self) -> Result<&str, ClientError> {
        if let Some(anchor) = &self.anchor {
            anchor.verify().map_err(host_error)?;
        }
        Ok(&self.path)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::super::tests::TestDir;
    use super::*;

    fn at(path: &Path) -> Invocation {
        Invocation(Anchor::bind(open_directory(path).unwrap(), path.to_owned()))
    }

    fn unavailable() -> Invocation {
        Invocation(Err(io::ErrorKind::NotFound.into()))
    }

    #[test]
    fn explicit_relative_is_literal_and_independent_of_the_reuse_root() {
        let root = TestDir::new();
        let configured = root.0.join("configured").to_str().unwrap().to_owned();
        let suffix = "out/new/~/$HOME/%USERPROFILE%";
        let (destination, reuse) = at(&root.0)
            .resolve(Some(suffix.into()), Some(configured.clone()))
            .unwrap();
        assert_eq!(
            Path::new(destination.checked_path().unwrap()),
            root.0.join(suffix)
        );
        assert_eq!(reuse, configured);
        assert!(!root.0.join("out").exists());
    }

    #[test]
    fn blank_values_fall_back_to_the_captured_directory() {
        let root = TestDir::new();
        let (destination, reuse) = at(&root.0)
            .resolve(Some("  ".into()), Some("\t".into()))
            .unwrap();
        assert_eq!(Path::new(destination.checked_path().unwrap()), root.0);
        assert_eq!(Path::new(&reuse), root.0);
    }

    #[test]
    fn unavailable_cwd_only_prevents_dependent_targets() {
        let root = TestDir::new();
        let absolute = root.0.to_str().unwrap().to_owned();
        let (destination, reuse) = unavailable()
            .resolve(Some(" ".into()), Some(absolute.clone()))
            .unwrap();
        assert_eq!(destination.checked_path().unwrap(), absolute);
        assert_eq!(reuse, absolute);
        for configured in [None, Some("unbound".to_owned())] {
            let (destination, reuse) = unavailable()
                .resolve(Some(absolute.clone()), configured)
                .unwrap();
            assert_eq!(destination.checked_path().unwrap(), absolute);
            assert!(reuse.is_empty());
        }
        assert!(unavailable().resolve(None, None).is_err());
        assert!(
            unavailable()
                .resolve(Some("out".into()), Some(absolute))
                .is_err()
        );
    }

    #[test]
    fn ambiguous_prefixes_and_parent_components_do_not_become_children() {
        let root = TestDir::new();
        for dir in [
            r"C:out",
            r"\out",
            r"\\?\C:\out",
            "out/../other",
            "//host/share",
        ] {
            assert!(
                at(&root.0).resolve(Some(dir.into()), None).is_err(),
                "{dir}"
            );
        }
        #[cfg(not(windows))]
        assert!(at(&root.0).resolve(Some(r"C:\out".into()), None).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn replacement_after_resolution_is_not_used_for_creation() {
        let root = TestDir::new();
        let cwd = root.0.join("cwd");
        std::fs::create_dir(&cwd).unwrap();
        let (destination, _) = at(&cwd).resolve(Some("out".into()), None).unwrap();
        std::fs::rename(&cwd, root.0.join("original")).unwrap();
        std::fs::create_dir(&cwd).unwrap();
        assert!(destination.checked_path().is_err());
        assert!(!cwd.join("out").exists());
    }

    #[cfg(unix)]
    #[test]
    fn non_utf8_cwd_is_not_replaced_by_a_lossy_path() {
        use std::os::unix::ffi::OsStrExt;

        let root = TestDir::new();
        let cwd = root.0.join(std::ffi::OsStr::from_bytes(b"cwd-\xff"));
        // Apple filesystems reject this component before Anchor can inspect it.
        // Supply the unrepresentable name at the handle/name boundary instead.
        #[cfg(target_vendor = "apple")]
        let capture = || Invocation(Anchor::bind(open_directory(&root.0).unwrap(), cwd.clone()));
        #[cfg(not(target_vendor = "apple"))]
        let capture = {
            std::fs::create_dir(&cwd).unwrap();
            || at(&cwd)
        };
        assert_eq!(
            capture().0.err().unwrap().kind(),
            io::ErrorKind::InvalidData
        );
        assert!(capture().resolve(None, None).is_err());
        assert!(capture().resolve(Some("out".into()), None).is_err());
        assert!(at(&root.0).data_dir(&cwd).is_err());
        let (destination, reuse) = capture()
            .resolve(Some(root.0.to_str().unwrap().into()), None)
            .unwrap();
        assert_eq!(Path::new(destination.checked_path().unwrap()), root.0);
        assert!(reuse.is_empty());
    }
}
