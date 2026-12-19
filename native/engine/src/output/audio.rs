//! The raw audio is the only copy. Keep the opened object through name selection,
//! registration and any reverse move; a pathname alone is never a rollback token.

use std::collections::HashSet;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::file_name;
use crate::db::Db;
use crate::download_manager::content_reuse::{ReusePublication, remove_staged_file};
use crate::downloader::{DownloadError, dedup_output_name};
use crate::file_exists::OverwritePolicy;
use crate::file_hash::{PersistentFileVersion, VerifiedFile, file_identity};
use crate::temp_file_guard::TempFileGuard;
use crate::temp_file_guard::media::MediaFile;

#[derive(Debug, PartialEq, Eq)]
enum Origin {
    Partial,
    Published,
    // Older DASH checkpoints prove neither the object nor its version.
    Resumed,
}

/// The open file pins the identity across plugin, tool and database waits.
/// A published track retains the exact intermediate reservation as well.
#[derive(Debug)]
pub(crate) struct AudioTrack {
    path: Arc<Path>,
    file: VerifiedFile,
    origin: Origin,
}

impl AudioTrack {
    async fn capture(path: Arc<Path>, origin: Origin) -> io::Result<Self> {
        tokio::task::spawn_blocking(move || {
            let file = VerifiedFile::capture(&path).map_err(io::Error::other)?;
            if file_identity(&path, &path.symlink_metadata()?, true)?.is_some() {
                return Err(io::Error::other("audio track has additional hard links"));
            }
            Ok(Self { path, file, origin })
        })
        .await
        .map_err(io::Error::other)?
    }

    pub(crate) async fn partial(lease: &TempFileGuard, path: &Path) -> io::Result<Self> {
        let track = Self::capture(path.into(), Origin::Partial).await?;
        MediaFile::verify(lease, path).await?;
        track.verify().await?;
        Ok(track)
    }

    pub(crate) async fn written(
        lease: &TempFileGuard,
        path: &Path,
        bytes: i64,
    ) -> io::Result<Self> {
        let track = Self::partial(lease, path).await?;
        if i64::try_from(track.file.len()).ok() != Some(bytes) {
            return Err(io::Error::other(
                "audio track length differs from writer receipt",
            ));
        }
        Ok(track)
    }

    pub(crate) async fn resumed(path: Arc<Path>) -> io::Result<Self> {
        Self::capture(path, Origin::Resumed).await
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn version(&self) -> io::Result<PersistentFileVersion> {
        self.file
            .persistent_version()
            .ok_or_else(|| io::ErrorKind::Unsupported.into())
    }

    pub(crate) async fn verify(&self) -> io::Result<()> {
        check_version(&self.path, &self.version()?).await
    }

    pub(crate) async fn retire(
        self,
        db: &Db,
        task: &str,
        checkpoint: Option<&str>,
    ) -> Result<(), DownloadError> {
        if self.origin == Origin::Resumed {
            return Err(io::Error::other("no ownership proof for resumed audio").into());
        }
        let partial = self.origin == Origin::Partial;
        if checkpoint
            .is_some_and(|key| !partial || key.strip_prefix("hls_audio_resume_") != Some(task))
        {
            return Err(
                io::Error::new(io::ErrorKind::InvalidInput, "foreign audio checkpoint").into(),
            );
        }
        let publication = ReusePublication::lock(db).await;
        let path = self.unlink(db, task, &publication).await?;
        db.clear_retired_audio(task, file_name(&path)?, partial, checkpoint)
            .await?;
        Ok(())
    }

    async fn unlink(
        self,
        db: &Db,
        task: &str,
        publication: &ReusePublication<'_>,
    ) -> Result<Arc<Path>, DownloadError> {
        let partial = self.origin == Origin::Partial;
        let path = self.path.as_ref();
        let name = file_name(path)?;
        let dir = path
            .parent()
            .and_then(Path::to_str)
            .ok_or_else(|| io::Error::other("invalid audio directory"))?;
        let registered = if partial {
            db.audio_partial_name(task).await?
        } else {
            db.audio_output_name(task).await?
        };
        if registered != name
            || !matches!(db.list_task_ids_by_file(dir, name).await?.as_slice(), [id] if id == task)
            || publication
                .is_protected_except(path, (!partial).then_some(&self.path))
                .await
        {
            return Err(io::Error::other("audio track registration changed or shared").into());
        }
        remove_staged_file(path, self.file).await?;
        Ok(self.path)
    }
}

/// Segment rows belong to the old audio layout. A matching leaf name does not
/// prove that a file left over from another run is still that partial.
pub(crate) async fn discard_dash_audio(
    db: &Db,
    task: &str,
    path: &Path,
    expected_name: &str,
) -> Result<(), DownloadError> {
    let publication = ReusePublication::lock(db).await;
    let lease;
    if expected_name == file_name(path)? {
        lease = TempFileGuard::acquire(path, task).await?;
        let track = AudioTrack::partial(&lease, path).await?;
        if db.verified_audio_partial(task, path).await? != Some(track.version()?) {
            return Err(io::Error::other("unverified DASH audio checkpoint").into());
        }
        track.unlink(db, task, &publication).await?;
    }
    db.discard_dash_audio_checkpoint(task, expected_name)
        .await?;
    Ok(())
}

/// DASH already holds the publication lock and protects this exact name.
pub(crate) async fn publish_audio(
    db: &Db,
    gate: &ReusePublication<'_>,
    task: &str,
    temp: &Path,
    dest: Arc<Path>,
    bytes: i64,
) -> Result<AudioTrack, DownloadError> {
    let version = super::publication::install_audio(db, gate, task, temp, &dest, bytes).await?;
    let track = AudioTrack::capture(dest, Origin::Published).await?;
    if track.version()? != version {
        return Err(io::Error::other("published audio track was replaced").into());
    }
    Ok(track)
}

pub(super) async fn choose_sidecar(
    audio: &AudioTrack,
    dir: &Path,
    name: &str,
    avoid: &HashSet<String>,
) -> Result<PathBuf, DownloadError> {
    if audio.origin != Origin::Partial {
        return Err(io::Error::other("separate delivery needs an original partial").into());
    }
    audio.verify().await?;
    let path = dir.join(name);
    if !avoid.contains(&name.to_lowercase()) && !tokio::fs::try_exists(&path).await? {
        return Ok(path);
    }
    Ok(dir.join(dedup_output_name(dir, name, None, avoid, &OverwritePolicy::Never, false).await))
}

async fn check_version(path: &Path, expected: &PersistentFileVersion) -> io::Result<()> {
    if PersistentFileVersion::capture(path).await?.as_ref() != Some(expected) {
        return Err(io::Error::other("audio file changed during publication"));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
