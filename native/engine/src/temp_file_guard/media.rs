use std::io::{self, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use super::{TempFileGuard, WriteMode};

/// An opened rendition, still intact while the caller validates its companion
/// and invalidates any checkpoint that would outlive a restart from zero.
pub(crate) struct MediaFile {
    file: std::fs::File,
    lease: TempFileGuard,
    path: PathBuf,
    pub(crate) len: u64,
}

/// The writer may move to an audio task that outlives its parent.
pub(crate) struct MediaWriter {
    pub(crate) file: tokio::fs::File,
    pub(crate) lease: TempFileGuard,
}

impl MediaFile {
    pub(crate) async fn open(lease: &TempFileGuard, path: &Path) -> io::Result<Self> {
        Self::open_with(lease, path, lease.missing_at_acquire).await
    }

    /// Before handing the name back to publication or cleanup, reject a swap
    /// during transfer. In particular, never recreate a missing partial here.
    pub(crate) async fn verify(lease: &TempFileGuard, path: &Path) -> io::Result<()> {
        Self::open_with(lease, path, false).await.map(drop)
    }

    async fn open_with(lease: &TempFileGuard, path: &Path, create: bool) -> io::Result<Self> {
        let lease = lease.clone();
        let path = path.to_owned();
        tokio::task::spawn_blocking(move || {
            let mode = if create {
                WriteMode::Create
            } else {
                WriteMode::Existing
            };
            let file = lease.open_blocking(&path, mode, false)?;
            let len = file.metadata()?.len();
            Ok(Self {
                file,
                lease,
                path,
                len,
            })
        })
        .await
        .map_err(io::Error::other)?
    }

    /// Never extend a shortened prefix with zeros. Recheck after the caller's
    /// database/network waits, then truncate and seek on the same handle.
    pub(crate) async fn start(self, offset: u64) -> io::Result<MediaWriter> {
        tokio::task::spawn_blocking(move || {
            let Self {
                mut file,
                lease,
                path,
                ..
            } = self;
            lease.verify_file(&path, &file)?;
            let len = file.metadata()?.len();
            if offset > len {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "media partial is shorter than the retained prefix",
                ));
            }
            if offset < len {
                file.set_len(offset)?;
            }
            if offset != 0 {
                file.seek(SeekFrom::Start(offset))?;
            }
            Ok(MediaWriter {
                file: tokio::fs::File::from_std(file),
                lease,
            })
        })
        .await
        .map_err(io::Error::other)?
    }
}
