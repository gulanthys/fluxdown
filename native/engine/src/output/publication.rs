mod cross_volume;
use crate::file_hash::PersistentFileVersion as Version;
#[cfg(test)]
mod tests;
use crate::db::{Db, PublicationId};
use crate::download_manager::content_reuse::ReusePublication;
use crate::downloader::DownloadError;
use crate::file_hash::{HashAlgorithm, VerifiedFile, hash_verified_file};
use crate::kernel::delivery::{self, inspect, land, parents, sync};
use fluxdown_storage_guard::{identity, open_directory, single_identity};
use std::{
    fs, io,
    path::{Path, PathBuf},
    sync::Arc,
};

#[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq)]
struct Object {
    id: (u64, u64),
    bytes: i64,
    digest: String,
}

impl Object {
    fn read(path: &Path) -> io::Result<Self> {
        Self::pin(path).map(|(object, _)| object)
    }

    fn pin(path: &Path) -> io::Result<(Self, crate::file_hash::VerifiedFile)> {
        if !fs::symlink_metadata(path)?.is_file() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let (digest, file) =
            hash_verified_file(path, HashAlgorithm::Sha256, || false).map_err(io::Error::other)?;
        let id = single_identity(file.handle())?;
        let bytes = i64::try_from(file.len()).map_err(io::Error::other)?;
        #[cfg(not(windows))]
        file.handle().sync_all()?;
        Ok((Self { id, bytes, digest }, file))
    }

    fn matches(&self, path: &Path) -> io::Result<bool> {
        match fs::symlink_metadata(path) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e),
            Ok(_) if Self::read(path)? == *self => Ok(true),
            Ok(_) => Err(io::Error::other("publication object changed")),
        }
    }

    fn require(&self, path: &Path) -> io::Result<()> {
        self.matches(path)?
            .then_some(())
            .ok_or(io::ErrorKind::NotFound.into())
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Replacement {
    source: PathBuf,
    target: PathBuf,
    backup: PathBuf,
    alternate: bool,
    parents: [(u64, u64); 2],
    old: Object,
    new: Object,
}

fn parent(path: &Path) -> io::Result<&Path> {
    path.parent().ok_or(io::ErrorKind::InvalidInput.into())
}

fn move_object(object: &Object, from: &Path, to: &Path) -> io::Result<()> {
    let anchors = parents(from, to)?;
    let stage = inspect(from)?.ok_or(io::ErrorKind::NotFound)?;
    object.require(from)?;
    land(from, to, anchors, &stage)?;
    object.require(to)
}

impl Replacement {
    fn place(&self) -> io::Result<()> {
        if self.alternate {
            if self.source != self.backup {
                self.old.require(&self.backup)?;
            }
        } else {
            self.new.require(&self.source)?;
            move_object(&self.old, &self.target, &self.backup)?;
        }
        move_object(&self.new, &self.source, &self.target)
    }

    fn settle(&self, committed: bool) -> io::Result<()> {
        if committed {
            self.new.require(&self.target)?;
            if self.source != self.backup && self.old.matches(&self.backup)? {
                fs::remove_file(&self.backup)?;
            }
        } else if self.alternate {
            if self.source != self.backup {
                self.old.require(&self.backup)?;
            }
            if !self.new.matches(&self.source)? {
                move_object(&self.new, &self.target, &self.source)?;
            }
        } else if self.old.matches(&self.backup)? {
            if !self.new.matches(&self.source)? {
                move_object(&self.new, &self.target, &self.source)?;
            }
            move_object(&self.old, &self.backup, &self.target)?;
        } else {
            self.old.require(&self.target)?;
            self.new.require(&self.source)?;
        }
        sync(&self.target)
    }

    async fn execute(
        self: &Arc<Self>,
        db: &Db,
        gate: &ReusePublication<'_>,
        direction: Option<bool>,
    ) -> Result<(), DownloadError> {
        let authority = db.replacement_guard().await?;
        let job = gate.queued_job();
        let plan = self.clone();
        tokio::task::spawn_blocking(move || {
            let _gate = job.upgrade().ok_or(io::ErrorKind::Interrupted)?;
            // After commit the scratch directory may already be retired. No source-side
            // operation is permitted or needed to remove the backup beside the target.
            let source = if direction == Some(true) {
                &plan.target
            } else {
                &plan.source
            };
            authority.check_replacement(source, &plan.target)?;
            let ids = parents(source, &plan.target)?;
            if ids[1] != plan.parents[1]
                || (direction != Some(true) && ids[0] != plan.parents[0])
                || parent(&plan.backup)? != parent(&plan.target)?
            {
                return Err(io::Error::other("publication parent changed"));
            }
            match direction {
                None => plan.place(),
                Some(committed) => plan.settle(committed),
            }
        })
        .await
        .map_err(io::Error::other)??;
        Ok(())
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Transfer {
    from: PathBuf,
    to: PathBuf,
    object: Object,
    parents: [(u64, u64); 2],
}

impl Transfer {
    fn prepare(from: PathBuf, to: PathBuf) -> io::Result<Self> {
        if from == to {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        Ok(Self {
            object: Object::read(&from)?,
            parents: parents(&from, &to)?,
            from,
            to,
        })
    }
}

impl delivery::Member for Transfer {
    fn place(&self) -> io::Result<()> {
        move_object(&self.object, &self.from, &self.to)
    }

    fn verify_destination(&self) -> io::Result<()> {
        self.object.require(&self.to)
    }

    fn restore(&self) -> io::Result<()> {
        // An occupied destination is not our property if the original is still present.
        if !self.object.matches(&self.from)? {
            move_object(&self.object, &self.to, &self.from)?;
        }
        sync(&self.from)
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Recording {
    video: Transfer,
    audio: Option<Transfer>,
    original: Option<(PathBuf, Object)>,
    merged: Option<(PathBuf, Object)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    intent: Option<(PathBuf, Object)>,
}

struct RecordingEntry {
    directory: (u64, u64),
    file: Option<VerifiedFile>,
}

impl RecordingEntry {
    fn capture(path: &Path) -> io::Result<Self> {
        let directory = identity(&open_directory(parent(path)?)?)?;
        let file = match fs::symlink_metadata(path) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(e),
            Ok(meta) if meta.is_file() => {
                Some(VerifiedFile::capture(path).map_err(io::Error::other)?)
            }
            Ok(_) => return Err(io::ErrorKind::InvalidInput.into()),
        };
        Ok(Self { directory, file })
    }

    fn verify(&self, path: &Path, object: &Object) -> io::Result<()> {
        let file = self.file.as_ref().ok_or(io::ErrorKind::NotFound)?;
        if single_identity(file.handle())? != object.id {
            return Err(io::Error::other("recording object changed"));
        }
        self.recheck(path)?;
        object.require(path)
    }

    fn recheck(&self, path: &Path) -> io::Result<()> {
        if identity(&open_directory(parent(path)?)?)? != self.directory {
            return Err(io::Error::other("recording input directory changed"));
        }
        match &self.file {
            Some(file) => {
                file.recheck(path).map_err(io::Error::other)?;
                single_identity(file.handle())?;
                Ok(())
            }
            None => match fs::symlink_metadata(path) {
                Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
                Err(e) => Err(e),
                Ok(_) => Err(io::Error::other("recording predecessor appeared")),
            },
        }
    }
}

struct RecordingRecovery {
    video: RecordingEntry,
    audio: Option<RecordingEntry>,
    original: Option<RecordingEntry>,
    merged: Option<RecordingEntry>,
    intent: Option<RecordingEntry>,
}

impl RecordingRecovery {
    fn capture(group: &Recording) -> io::Result<Self> {
        Ok(Self {
            video: RecordingEntry::capture(&group.video.to)?,
            audio: group
                .audio
                .as_ref()
                .map(|item| RecordingEntry::capture(&item.to))
                .transpose()?,
            original: group
                .original
                .as_ref()
                .map(|(path, _)| RecordingEntry::capture(path))
                .transpose()?,
            intent: group
                .intent
                .as_ref()
                .map(|(path, _)| RecordingEntry::capture(path))
                .transpose()?,
            merged: group
                .merged
                .as_ref()
                .map(|(path, _)| RecordingEntry::capture(path))
                .transpose()?,
        })
    }

    fn outputs(&self) -> impl Iterator<Item = &RecordingEntry> {
        std::iter::once(&self.video).chain(self.audio.iter())
    }

    fn inputs(&self) -> impl Iterator<Item = &RecordingEntry> {
        self.original
            .iter()
            .chain(self.merged.iter())
            .chain(self.intent.iter())
    }

    fn verify(&self, group: &Recording) -> io::Result<()> {
        for (entry, member) in self.outputs().zip(group.members()) {
            entry.verify(&member.to, &member.object)?;
        }
        for (entry, (path, object)) in self.inputs().zip(group.inputs()) {
            if entry.file.is_some() {
                entry.verify(path, object)?;
            }
        }
        Ok(())
    }

    fn retire(&self, group: &Recording) -> io::Result<()> {
        for (entry, member) in self.outputs().zip(group.members()) {
            if entry.file.is_none() {
                return Err(io::ErrorKind::NotFound.into());
            }
            entry.recheck(&member.to)?;
        }
        // Check the entire set, including already retired names, before unlinking any.
        for (entry, (path, _)) in self.inputs().zip(group.inputs()) {
            entry.recheck(path)?;
        }
        for (entry, (path, _)) in self.inputs().zip(group.inputs()) {
            if let Some(file) = &entry.file {
                file.recheck_stage(path)?;
                fs::remove_file(path)?;
            }
        }
        sync(&group.video.to)
    }
}

#[cfg(test)]
#[tokio::test]
async fn recording_recovery_yields_publication_gate_before_retiring_raw() -> anyhow::Result<()> {
    let (_root, db, dir) = Db::isolated_output().await;
    let base = dir.to_str().unwrap();
    db.insert_task(
        "live",
        "https://example.org/live",
        "raw",
        base,
        1,
        0,
        "",
        "",
        "",
        1,
    )
    .await?;
    let run = db.claim_run("live", 1).await?;
    let raw = dir.join("raw");
    let stage = dir.join("mux");
    let target = dir.join("final");
    fs::write(&raw, b"raw")?;
    fs::write(&stage, b"movie")?;
    let group = Recording {
        video: Transfer::prepare(stage, target.clone())?,
        original: Some((raw.clone(), Object::read(&raw)?)),
        audio: None,
        merged: None,
        intent: None,
    };
    let op = PublicationId::new();
    run.prepare_publication(&op, "live", base, "raw", &serde_json::to_string(&group)?)
        .await?;
    group.apply(None)?;
    run.decide_recording(&op, "live", "final", 5, None, None)
        .await?;
    // Queue a competing publication behind recovery on the FIFO gate. It must
    // run before retirement, even if the digest worker has already finished.
    let held = ReusePublication::lock(&db).await;
    let mut recovery = std::pin::pin!(recover(&db));
    assert!(futures_util::poll!(&mut recovery).is_pending());
    let mut competing = std::pin::pin!(ReusePublication::lock(&db));
    assert!(futures_util::poll!(&mut competing).is_pending());
    drop(held);
    let competitor = async {
        let gate = competing.await;
        gate.ensure_not_moving(&dir.join("unrelated")).await?;
        assert!(gate.is_moving(&raw).await);
        assert_eq!(fs::read(&raw)?, b"raw");
        fs::rename(&raw, dir.join("old"))?;
        fs::write(&raw, b"new")
    };
    let (result, changed) = tokio::join!(recovery, competitor);
    changed?;
    assert!(result.is_err());
    assert_eq!(fs::read(&raw)?, b"new");
    assert_eq!(fs::read(target)?, b"movie");
    assert!(db.publication_direction(&op).await?);
    Ok(())
}

#[cfg(test)]
#[test]
fn recording_recovery_rechecks_the_whole_group_before_removal() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let path = |name| root.path().join(name);
    let video = path("video");
    let original = path("original");
    let merged = path("merged");
    fs::write(&video, b"product")?;
    fs::write(&original, b"raw")?;
    fs::write(&merged, b"audio")?;
    let group = Recording {
        video: Transfer {
            from: path("stage"),
            to: video.clone(),
            object: Object::read(&video)?,
            parents: parents(&video, &video)?,
        },
        audio: None,
        original: Some((original.clone(), Object::read(&original)?)),
        merged: Some((merged.clone(), Object::read(&merged)?)),
        intent: None,
    };
    let snapshot = RecordingRecovery::capture(&group)?;
    snapshot.verify(&group)?;
    fs::rename(&merged, path("prior"))?;
    fs::write(&merged, b"audio")?;
    assert!(snapshot.retire(&group).is_err());
    assert_eq!(fs::read(&original)?, b"raw");
    assert_eq!(fs::read(&merged)?, b"audio");

    fs::remove_file(&merged)?;
    let snapshot = RecordingRecovery::capture(&group)?;
    snapshot.verify(&group)?;
    fs::write(&merged, b"new")?;
    assert!(snapshot.retire(&group).is_err());
    assert_eq!(fs::read(&original)?, b"raw");
    fs::remove_file(&merged)?;
    fs::rename(&video, path("prior-video"))?;
    fs::write(&video, b"product")?;
    assert!(snapshot.retire(&group).is_err());
    assert_eq!(fs::read(original)?, b"raw");
    Ok(())
}

impl Recording {
    fn members(&self) -> impl DoubleEndedIterator<Item = &Transfer> {
        std::iter::once(&self.video).chain(self.audio.iter())
    }

    fn inputs(&self) -> impl Iterator<Item = &(PathBuf, Object)> {
        self.original
            .iter()
            .chain(self.merged.iter())
            .chain(self.intent.iter())
    }

    fn validate(&self, dir: &Path) -> io::Result<()> {
        if self.audio.is_some() && self.merged.is_some() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        // A converted product lives below the input directory in a leased workspace.
        // The original tracks still belong to the input root, not the mux attempt.
        let source_dir = parent(&self.video.from)?;
        let input_dir = if self.original.is_some() && source_dir.starts_with(dir) {
            dir
        } else {
            source_dir
        };
        if let Some(audio) = &self.audio
            && (parent(&audio.from)? != input_dir
                || audio.to == self.video.to
                || audio.from == self.video.to
                || audio.to == self.video.from
                || audio.object.id == self.video.object.id)
        {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        for item in self.members() {
            if parent(&item.to)? != dir || item.from == item.to {
                return Err(io::ErrorKind::InvalidInput.into());
            }
            for (path, object) in self.inputs() {
                if parent(path)? != input_dir || path == &item.to || object.id == item.object.id {
                    return Err(io::ErrorKind::InvalidInput.into());
                }
            }
        }
        Ok(())
    }

    fn apply(&self, direction: Option<bool>) -> io::Result<()> {
        delivery::group(
            &self.video,
            self.audio.as_ref(),
            direction,
            || {
                self.inputs()
                    .try_for_each(|(path, object)| object.require(path))
            },
            || self.retire_inputs(),
        )
    }

    fn retire_inputs(&self) -> io::Result<()> {
        // Check the whole predecessor group before removing either track.
        // A missing entry can be an already retired member after a crash.
        let mut pending = [None, None, None];
        for (slot, (path, object)) in pending.iter_mut().zip(self.inputs()) {
            match fs::symlink_metadata(path) {
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
                Ok(_) => {}
            }
            let (actual, file) = Object::pin(path)?;
            if actual != *object {
                return Err(io::Error::other("recording predecessor changed"));
            }
            *slot = Some((path, file));
        }
        for (path, file) in pending.into_iter().flatten() {
            file.recheck_stage(path)?;
            fs::remove_file(path)?;
        }
        sync(&self.video.to)
    }

    async fn execute(
        self: &Arc<Self>,
        db: &Db,
        gate: &ReusePublication<'_>,
        direction: Option<bool>,
    ) -> Result<(), DownloadError> {
        self.with_authority(db, gate, direction, move |group| group.apply(direction))
            .await
    }

    async fn with_authority<T: Send + 'static>(
        self: &Arc<Self>,
        db: &Db,
        gate: &ReusePublication<'_>,
        direction: Option<bool>,
        action: impl FnOnce(&Self) -> io::Result<T> + Send + 'static,
    ) -> Result<T, DownloadError> {
        let authority = db.cleanup_owner(&self.video.from).await?;
        let private = db.staging().is_some();
        let job = gate.queued_job();
        let group = self.clone();
        Ok(tokio::task::spawn_blocking(move || -> io::Result<T> {
            let _gate = job.upgrade().ok_or(io::ErrorKind::Interrupted)?;
            for (input, _) in group.inputs() {
                authority.check_replacement(input, input)?;
            }
            for item in group.members() {
                let source = if direction == Some(true) {
                    &item.to
                } else {
                    &item.from
                };
                if private {
                    authority.check_creation(&item.from, &item.to)?;
                    if direction == Some(false) {
                        // Rollback cannot reclaim a published name, even if its bytes still match.
                        item.object.require(&item.from)?;
                    }
                } else {
                    authority.check_replacement(source, &item.to)?;
                }
                let ids = parents(source, &item.to)?;
                if ids[1] != item.parents[1]
                    || (direction != Some(true) && ids[0] != item.parents[0])
                {
                    return Err(io::Error::other("recording directory changed"));
                }
            }
            action(&group)
        })
        .await
        .map_err(io::Error::other)??)
    }
}

pub(crate) async fn publish_recording(
    p: &crate::downloader::DownloadParams,
    gate: &ReusePublication<'_>,
    raw: &Path,
    source: &Path,
    desired: &str,
    audio: &super::AudioTrack,
    avoid: &std::collections::HashSet<String>,
) -> Result<(Arc<Path>, PathBuf, i64), DownloadError> {
    use crate::downloader::dedup_output_name;
    use crate::file_exists::OverwritePolicy;
    let dir = Path::new(&p.save_dir);
    let video = if avoid.contains(&desired.to_lowercase())
        || tokio::fs::try_exists(dir.join(desired)).await?
    {
        dir.join(dedup_output_name(dir, desired, None, avoid, &OverwritePolicy::Never, true).await)
    } else {
        dir.join(desired)
    };
    let sidecar = crate::media::build_audio_path(&video);
    let sidecar =
        super::audio::choose_sidecar(audio, dir, super::file_name(&sidecar)?, avoid).await?;
    for path in [raw, source, &video, audio.path(), &sidecar] {
        gate.ensure_not_moving(path).await?;
    }
    audio.verify().await?;
    let from = source.to_owned();
    let partial = audio.path().to_owned();
    let input = raw.to_owned();
    let authority = p.db.cleanup_owner(&from).await?;
    let plan = tokio::task::spawn_blocking(move || -> io::Result<_> {
        authority.check_creation(&from, &video)?;
        authority.check_creation(&partial, &sidecar)?;
        let original = if input == from {
            None
        } else {
            Some((input.clone(), Object::read(&input)?))
        };
        Ok(Arc::new(Recording {
            video: Transfer::prepare(from, video)?,
            audio: Some(Transfer::prepare(partial, sidecar)?),
            original,
            merged: None,
            intent: None,
        }))
    })
    .await
    .map_err(io::Error::other)??;
    plan.validate(dir)?;
    audio.verify().await?;
    let companion = plan
        .audio
        .as_ref()
        .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
    let sidecar = companion.to.clone();
    // The publication journal binds the primary alone; the completed transfer
    // includes both retained files, never the consumed inputs of a merge.
    let bytes = plan
        .video
        .object
        .bytes
        .checked_add(companion.object.bytes)
        .ok_or_else(|| io::Error::other("recording delivery too large"))?;
    let (path, _) = commit_recording(p, gate, plan).await?;
    Ok((path, sidecar, bytes))
}

pub(crate) async fn publish_merged(
    p: &crate::downloader::DownloadParams,
    gate: &ReusePublication<'_>,
    raw: &Path,
    source: &Path,
    desired: &str,
    audio: Option<&super::AudioTrack>,
    avoid: &std::collections::HashSet<String>,
) -> Result<(Arc<Path>, i64), DownloadError> {
    let dir = Path::new(&p.save_dir);
    let video = if avoid.contains(&desired.to_lowercase())
        || tokio::fs::try_exists(dir.join(desired)).await?
    {
        dir.join(
            crate::downloader::dedup_output_name(
                dir,
                desired,
                None,
                avoid,
                &crate::file_exists::OverwritePolicy::Never,
                false,
            )
            .await,
        )
    } else {
        dir.join(desired)
    };
    for path in [raw, source, &video] {
        gate.ensure_not_moving(path).await?;
    }
    if let Some(track) = audio {
        track.verify().await?;
        gate.ensure_not_moving(track.path()).await?;
    }
    let from = source.to_owned();
    let input = raw.to_owned();
    let partial = audio.map(|track| track.path().to_owned());
    let authority = p.db.cleanup_owner(&from).await?;
    let plan = tokio::task::spawn_blocking(move || -> io::Result<_> {
        authority.check_creation(&from, &video)?;
        let seal = |path: PathBuf| -> io::Result<_> {
            let object = Object::read(&path)?;
            Ok((path, object))
        };
        let original = if input == from {
            None
        } else {
            Some(seal(input)?)
        };
        Ok(Arc::new(Recording {
            video: Transfer::prepare(from, video)?,
            audio: None,
            original,
            merged: partial.map(seal).transpose()?,
            intent: None,
        }))
    })
    .await
    .map_err(io::Error::other)??;
    plan.validate(dir)?;
    if let Some(track) = audio {
        track.verify().await?;
    }
    commit_recording(p, gate, plan).await
}

fn pack_id((device, object): (u64, u64)) -> u128 {
    (u128::from(device) << 64) | u128::from(object)
}

async fn commit_recording(
    p: &crate::downloader::DownloadParams,
    gate: &ReusePublication<'_>,
    plan: Arc<Recording>,
) -> Result<(Arc<Path>, i64), DownloadError> {
    let task = &p.task_id;
    let db = &p.db;
    let checkpoint = db.get_config(&format!("hls_resume_{task}")).await?;
    let plan =
        if let Some(point) = crate::hls_downloader::sealed_point(task, checkpoint.as_deref())? {
            let mut plan =
                Arc::try_unwrap(plan).map_err(|_| io::Error::other("shared recording plan"))?;
            let raw = plan
                .original
                .as_ref()
                .map_or((&plan.video.from, &plan.video.object), |(path, obj)| {
                    (path, obj)
                });
            let audio = plan
                .merged
                .as_ref()
                .map(|(_, obj)| obj)
                .or_else(|| plan.audio.as_ref().map(|a| &a.object));
            let matches = |object: &Object,
                           stream: crate::recording::store::Stream,
                           prefix: crate::recording::store::Prefix| {
                pack_id(object.id) == stream.member
                    && u64::try_from(object.bytes).ok() == Some(prefix.bytes)
                    && object.digest == hex::encode(prefix.digest)
            };
            if !matches(raw.1, point.plan.tracks.primary, point.tracks.primary)
                || !match (audio, point.plan.tracks.secondary, point.tracks.secondary) {
                    (None, None, None) => true,
                    (Some(obj), Some(stream), Some(prefix)) => matches(obj, stream, prefix),
                    _ => false,
                }
            {
                return Err(io::Error::other("recording input differs from sealed volume").into());
            }
            let leaf = super::file_name(raw.0)?
                .strip_suffix(crate::downloader::TEMP_EXT)
                .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
            let path = raw
                .0
                .with_file_name(format!("{leaf}.recording{}", crate::downloader::TEMP_EXT));
            gate.ensure_not_moving(&path).await?;
            plan.intent = Some(
                tokio::task::spawn_blocking(move || -> io::Result<_> {
                    let object = Object::read(&path)?;
                    if pack_id(object.id) != point.plan.intent {
                        return Err(io::Error::other("recording intent replaced"));
                    }
                    Ok((path, object))
                })
                .await
                .map_err(io::Error::other)??,
            );
            plan.validate(Path::new(&p.save_dir))?;
            Arc::new(plan)
        } else {
            plan
        };
    let dir = parent(&plan.video.to)?;
    let op = PublicationId::new();
    let audio = match (&plan.audio, &plan.merged) {
        (Some(member), None) => Some((
            super::file_name(&member.from)?,
            super::file_name(&member.to)?,
        )),
        (None, Some((path, _))) => Some((super::file_name(path)?, "")),
        (None, None) => None,
        _ => return Err(io::Error::from(io::ErrorKind::InvalidInput).into()),
    };
    let manifest = serde_json::to_string(&*plan).map_err(io::Error::other)?;
    if Path::new(&p.save_dir) != dir {
        return Err(io::Error::from(io::ErrorKind::InvalidInput).into());
    }
    db.prepare_publication(&op, task, &p.save_dir, &p.file_name, &manifest)
        .await?;
    let bytes = plan.video.object.bytes;
    let decision = match plan.execute(db, gate, None).await {
        Ok(()) => db
            .decide_recording(
                &op,
                task,
                super::file_name(&plan.video.to)?,
                bytes,
                audio,
                checkpoint.as_deref(),
            )
            .await
            .map_err(DownloadError::from),
        Err(error) => Err(error),
    };
    let committed = decision.is_ok() || db.publication_direction(&op).await?;
    let retirement = async {
        plan.execute(db, gate, Some(committed)).await?;
        db.retire_publication(&op, committed)
            .await
            .map_err(DownloadError::from)
    }
    .await;
    if !committed {
        retirement?;
        decision?;
    } else if let Err(error) = retirement {
        crate::logger::report_warning(
            "publication",
            "committed recording awaits retirement",
            &error,
        );
    }
    Ok((gate.protect_intermediate(plan.video.to.clone()), bytes))
}

// Unlike a staged download, the plugin's result already has its final name.
// Neither path may be moved back or unlinked on an uncommitted decision.
#[derive(serde::Serialize, serde::Deserialize)]
struct PluginOutput {
    original: PathBuf,
    replacement: PathBuf,
    directory: (u64, u64),
    before: crate::file_hash::PersistentFileVersion,
    after: crate::file_hash::PersistentFileVersion,
    original_object: Object,
    replacement_object: Object,
}

impl PluginOutput {
    fn private(&self, op: &PublicationId) -> io::Result<PathBuf> {
        let id = uuid::Uuid::parse_str(op.key()).map_err(io::Error::other)?;
        Ok(self
            .original
            .with_file_name(format!(".fluxdown-{id}.retire")))
    }

    fn decide<'a>(
        &'a self,
        op: &PublicationId,
        task: &str,
        writer: &str,
        revision: i64,
        receipt: &str,
        private: &Path,
    ) -> io::Result<&'a str> {
        use crate::intercept::replacement::{
            Binding, Call, CallResult, Evidence, File, Invocation, Name, Ownership,
            Replacement as Decision, TaskOutput,
        };
        use sha2::{Digest, Sha256};

        fn identity_key((device, object): (u64, u64)) -> u128 {
            (u128::from(device) << 64) | u128::from(object)
        }
        fn entry(directory: u128, path: &Path) -> io::Result<Name<'_>> {
            let leaf = super::file_name(path)?;
            let hash = Sha256::digest(leaf.to_lowercase().as_bytes());
            let mut key = [0; 16];
            key.copy_from_slice(&hash[..16]);
            Ok(Name {
                directory,
                key: u128::from_be_bytes(key),
                leaf,
            })
        }
        let directory = identity_key(self.directory);
        let seal = |file: &Object,
                    version: &crate::file_hash::PersistentFileVersion|
         -> io::Result<[u8; 32]> {
            let encoded = serde_json::to_vec(&(file, version)).map_err(io::Error::other)?;
            Ok(Sha256::digest(encoded).into())
        };
        let before = seal(&self.original_object, &self.before)?;
        let after = seal(&self.replacement_object, &self.after)?;
        let predecessor = File {
            name: entry(directory, &self.original)?,
            object: identity_key(self.original_object.id),
            seal: &before,
        };
        let replacement = File {
            name: entry(directory, &self.replacement)?,
            object: identity_key(self.replacement_object.id),
            seal: &after,
        };
        let original = TaskOutput {
            task,
            writer,
            revision: u64::try_from(revision).map_err(io::Error::other)?,
            binding: Binding {
                file: predecessor,
                ownership: Ownership::Owned,
            },
        };
        let invocation = Invocation {
            operation: uuid::Uuid::parse_str(op.key())
                .map_err(io::Error::other)?
                .as_u128(),
            member: predecessor.object,
            scope: &Sha256::digest(receipt.as_bytes()).into(),
            original,
            private_name: entry(directory, private)?,
        };
        let evidence = Evidence {
            predecessor,
            replacement,
        };
        use crate::file_hash::PersistentFileVersion;
        use serde::de::IgnoredAny;
        type Returned = (
            String,
            IgnoredAny,
            String,
            PersistentFileVersion,
            IgnoredAny,
            String,
            Option<String>,
            Option<PersistentFileVersion>,
        );
        let result = match serde_json::from_str::<Returned>(receipt) {
            Ok((id, _, old, before, _, outcome, next, after))
                if id == op.key()
                    && old == predecessor.name.leaf
                    && before == self.before
                    && outcome == "replacement"
                    && next.as_deref() == Some(replacement.name.leaf)
                    && after.as_ref() == Some(&self.after) =>
            {
                CallResult::Returned(evidence)
            }
            Ok((id, _, _, _, _, outcome, _, _)) if id == op.key() && outcome == "rejected" => {
                CallResult::Failed
            }
            _ => CallResult::Unknown,
        };
        let mut decision = Decision {
            task: original,
            call: Call { invocation, result },
        };
        let conflict = |_| io::Error::other("plugin replacement conflict");
        decision.consume(&invocation, &evidence).map_err(conflict)?;
        let confirmed = decision
            .call
            .reconcile(&invocation, &evidence)
            .map_err(conflict)?;
        if confirmed.retirement.is_none() || confirmed.revision > i64::MAX as u64 {
            return Err(io::Error::other("plugin predecessor cannot be retired"));
        }
        super::file_name(&self.replacement)
    }
    fn validate(&self, dir: &Path, name: &str) -> io::Result<()> {
        if parent(&self.original)? != dir
            || parent(&self.replacement)? != dir
            || super::file_name(&self.original)? != name
            || self.original == self.replacement
            || self.original_object.id == self.replacement_object.id
            || identity(&open_directory(dir)?)? != self.directory
        {
            return Err(io::Error::other("plugin output binding changed"));
        }
        Ok(())
    }

    async fn settle(
        self: &Arc<Self>,
        db: &Db,
        gate: &ReusePublication<'_>,
        op: &PublicationId,
        committed: bool,
    ) -> Result<(), DownloadError> {
        if !committed {
            return Ok(());
        }
        let private = self.private(op)?;
        let dir = parent(&self.original)?
            .to_str()
            .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
        if !db
            .list_task_ids_by_file(dir, super::file_name(&self.original)?)
            .await?
            .is_empty()
            || crate::download_manager::content_reuse::is_linked_path(db, &self.original, &[]).await
            || !db
                .list_task_ids_by_file(dir, super::file_name(&private)?)
                .await?
                .is_empty()
            || crate::download_manager::content_reuse::is_linked_path(db, &private, &[]).await
        {
            return Err(io::Error::other("plugin predecessor is now shared").into());
        }
        let authority = db.replacement_guard().await?;
        let job = gate.queued_job();
        let plan = self.clone();
        tokio::task::spawn_blocking(move || -> io::Result<()> {
            let _gate = job.upgrade().ok_or(io::ErrorKind::Interrupted)?;
            authority.check_replacement(&plan.original, &plan.replacement)?;
            plan.validate(parent(&plan.original)?, super::file_name(&plan.original)?)?;
            plan.replacement_object.require(&plan.replacement)?;
            require_stamp(&plan.replacement, &plan.after)?;
            authority.check_replacement(&plan.original, &private)?;
            if plan.original_object.matches(&plan.original)? {
                require_stamp(&plan.original, &plan.before)?;
                require_stamp(&plan.replacement, &plan.after)?;
                move_object(&plan.original_object, &plan.original, &private)?;
                crate::rename::sync_parent(&private)?;
            }
            if plan.original_object.matches(&private)? {
                let pinned =
                    crate::file_hash::VerifiedFile::capture(&private).map_err(io::Error::other)?;
                if !pinned
                    .persistent_version()
                    .is_some_and(|v| plan.before.same_after_rename(&v))
                {
                    return Err(io::Error::other("plugin retirement version changed"));
                }
                require_stamp(&plan.replacement, &plan.after)?;
                fs::remove_file(&private)?;
                crate::rename::sync_parent(&private)?;
            }
            sync(&plan.replacement)
        })
        .await
        .map_err(io::Error::other)??;
        Ok(())
    }
}

fn require_stamp(path: &Path, stamp: &crate::file_hash::PersistentFileVersion) -> io::Result<()> {
    let file = crate::file_hash::VerifiedFile::capture(path).map_err(io::Error::other)?;
    if file.persistent_version().as_ref() != Some(stamp) {
        return Err(io::Error::other("plugin output version changed"));
    }
    single_identity(file.handle())?;
    Ok(())
}

pub(crate) struct PluginReturn<'a> {
    pub(crate) operation: PublicationId,
    pub(crate) before: crate::file_hash::PersistentFileVersion,
    pub(crate) after: Option<crate::file_hash::PersistentFileVersion>,
    pub(crate) receipt: std::borrow::Cow<'a, str>,
}

#[cfg(test)]
async fn record_test_return(
    db: &Db,
    old: &Path,
    new: &Path,
    stamp: &crate::file_hash::PersistentFileVersion,
) -> Result<PluginReturn<'static>, DownloadError> {
    let operation = PublicationId::new();
    let after = crate::file_hash::PersistentFileVersion::capture(new).await?;
    let previous: String = sqlx::query_scalar("SELECT finalize_receipt FROM tasks WHERE id='p'")
        .fetch_one(db.pool())
        .await
        .map_err(crate::db::DbError::from)?;
    let receipt = serde_json::to_string(&(
        operation.key(),
        "test",
        super::file_name(old)?,
        stamp,
        (),
        "replacement",
        super::file_name(new)?,
        &after,
    ))
    .map_err(io::Error::other)?;
    db.transition_finalize(
        "p",
        parent(old)?.to_str().unwrap(),
        super::file_name(old)?,
        &previous,
        &receipt,
    )
    .await?;
    Ok(PluginReturn {
        operation,
        before: stamp.clone(),
        after,
        receipt: receipt.into(),
    })
}

pub(crate) async fn replace_plugin(
    db: &Db,
    gate: &ReusePublication<'_>,
    task: &str,
    original: PathBuf,
    replacement: PathBuf,
    returned: PluginReturn<'_>,
) -> Result<(i64, crate::file_hash::PersistentFileVersion), DownloadError> {
    let PluginReturn {
        operation: op,
        before,
        after,
        receipt,
    } = returned;
    let receipt = receipt.as_ref();
    let after = after.ok_or_else(|| io::Error::other("missing plugin output at return"))?;
    let dir = parent(&original)?
        .to_str()
        .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?
        .to_owned();
    let name = super::file_name(&original)?.to_owned();
    if parent(&replacement)? != Path::new(&dir)
        || gate.is_protected(&replacement).await
        || !matches!(db.list_task_ids_by_file(&dir,&name).await?.as_slice(),[owner] if owner==task)
        || !db
            .list_task_ids_by_file(&dir, super::file_name(&replacement)?)
            .await?
            .is_empty()
    {
        return Err(io::Error::other("plugin output is reserved").into());
    }
    let _target = crate::temp_file_guard::TempFileGuard::acquire(&replacement, task).await?;
    let authority = db.replacement_guard().await?;
    let job = gate.queued_job();
    let plan = tokio::task::spawn_blocking(move || -> io::Result<_> {
        let _gate = job.upgrade().ok_or(io::ErrorKind::Interrupted)?;
        authority.check_replacement(&original, &replacement)?;
        require_stamp(&original, &before)?;
        let directory = identity(&open_directory(parent(&original)?)?)?;
        require_stamp(&replacement, &after)?;
        let plan = PluginOutput {
            directory,
            before,
            after,
            original_object: Object::read(&original)?,
            replacement_object: Object::read(&replacement)?,
            original,
            replacement,
        };
        plan.validate(parent(&plan.original)?, super::file_name(&plan.original)?)?;
        require_stamp(&plan.original, &plan.before)?;
        require_stamp(&plan.replacement, &plan.after)?;
        delivery::sync_data(&plan.replacement, &plan.after)?;
        sync(&plan.replacement)?;
        Ok(Arc::new(plan))
    })
    .await
    .map_err(io::Error::other)??;
    let private = plan.private(&op)?;
    let _retirement = crate::temp_file_guard::TempFileGuard::acquire(&private, task).await?;
    if gate.is_protected(&private).await
        || !db
            .list_task_ids_by_file(&dir, super::file_name(&private)?)
            .await?
            .is_empty()
        || tokio::fs::try_exists(&private).await?
    {
        return Err(io::Error::other("plugin retirement name is reserved").into());
    }
    let manifest = serde_json::to_string(&*plan).map_err(io::Error::other)?;
    db.prepare_publication(&op, task, &dir, &name, &manifest)
        .await?;
    let bytes = plan.replacement_object.bytes;
    let decision = async {
        let (writer, revision) = db.plugin_origin(&op, task, receipt, &manifest).await?;
        let target = plan.decide(&op, task, &writer, revision, receipt, &private)?;
        db.consume_plugin_return(&op, task, target, bytes, receipt, &manifest)
            .await
    }
    .await;
    let committed = decision.is_ok() || db.publication_direction(&op).await?;
    if !committed {
        db.retire_publication(&op, false).await?;
        decision?;
    } else if let Err(error) = async {
        plan.settle(db, gate, &op, true).await?;
        db.retire_publication(&op, true)
            .await
            .map_err(DownloadError::from)
    }
    .await
    {
        crate::logger::report_warning(
            "publication",
            "plugin predecessor awaits retirement",
            &error,
        );
    }
    Ok((bytes, plan.after.clone()))
}

#[cfg(test)]
#[tokio::test]
async fn plugin_return_rejects_changed_output_and_replays_private_retirement() -> anyhow::Result<()>
{
    let (_root, db, dir) = Db::isolated_output().await;
    let old = dir.join("source");
    let new = dir.join("plugin");
    fs::write(&old, b"old")?;
    fs::write(&new, b"new")?;
    let base = dir.to_str().unwrap();
    db.insert_task(
        "p",
        "https://example.org",
        "source",
        base,
        1,
        3,
        "",
        "",
        "",
        1,
    )
    .await?;
    let run = db.claim_run("p", 1).await?;
    let stamp = crate::file_hash::PersistentFileVersion::capture(&old)
        .await?
        .unwrap();
    let returned = record_test_return(&run, &old, &new, &stamp).await?;
    fs::rename(&new, dir.join("prior"))?;
    fs::write(&new, b"bad")?;
    {
        let gate = ReusePublication::lock(&run).await;
        assert!(
            replace_plugin(&run, &gate, "p", old.clone(), new.clone(), returned)
                .await
                .is_err()
        );
    }
    assert_eq!(fs::read(&old)?, b"old");
    assert_eq!(fs::read(&new)?, b"bad");
    assert!(db.pending_publications().await?.is_empty());
    let returned = record_test_return(&run, &old, &new, &stamp).await?;
    let plan = PluginOutput {
        original: old.clone(),
        replacement: new.clone(),
        directory: parents(&old, &new)?[0],
        before: stamp,
        after: crate::file_hash::PersistentFileVersion::capture(&new)
            .await?
            .unwrap(),
        original_object: Object::read(&old)?,
        replacement_object: Object::read(&new)?,
    };
    let op = returned.operation;
    let private = plan.private(&op)?;
    let manifest = serde_json::to_string(&plan)?;
    run.prepare_publication(&op, "p", base, "source", &manifest)
        .await?;
    assert!(
        run.consume_plugin_return(&op, "p", "plugin", 3, "stale", &manifest)
            .await
            .is_err()
    );
    assert!(!db.publication_direction(&op).await?);
    run.consume_plugin_return(&op, "p", "plugin", 3, &returned.receipt, &manifest)
        .await?;
    run.release_run().await?;
    crate::rename::exclusive(&old, &private)?;
    assert!(reserved_paths(&db).await?.contains(&private));
    recover(&db).await?;
    assert!(!private.try_exists()?);
    assert_eq!(fs::read(new)?, b"bad");
    assert!(db.pending_publications().await?.is_empty());
    Ok(())
}

// A normal transfer must not hash an entire download again just to rename it.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
struct Installation {
    #[serde(default)]
    durable_move: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    copy: Option<Version>,
    #[serde(default)]
    video_track: Option<bool>,
    partial: PathBuf,
    destination: PathBuf,
    parents: [(u64, u64); 2],
    stage: crate::file_hash::PersistentFileVersion,
    predecessor: Option<crate::file_hash::PersistentFileVersion>,
}

impl Installation {
    fn backup(&self, op: &PublicationId) -> PathBuf {
        self.destination
            .with_file_name(format!(".fluxdown-{}.backup", op.key()))
    }

    fn apply(&self, backup: &Path, direction: Option<bool>) -> io::Result<()> {
        if cfg!(windows) && !self.durable_move {
            return Err(io::Error::other("legacy move lacks write-through evidence"));
        }
        delivery::install_durable(
            &self.partial,
            &self.destination,
            backup,
            self.parents,
            &self.stage,
            self.predecessor.as_ref(),
            direction,
        )
    }

    fn cross_volume(&self) -> bool {
        self.parents[0].0 != self.parents[1].0
    }

    async fn copy_step(
        self: &Arc<Self>,
        db: &Db,
        gate: &ReusePublication<'_>,
        op: &PublicationId,
        decision: Option<bool>,
        live: bool,
    ) -> io::Result<Option<Version>> {
        if db.staging().is_none() || self.predecessor.is_some() {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        let authority = db.cleanup_owner(&self.partial).await?;
        let job = gate.queued_job();
        let backup = self.backup(op);
        let plan = self.clone();
        tokio::task::spawn_blocking(move || {
            let _gate = job.upgrade().ok_or(io::ErrorKind::Interrupted)?;
            authority.check_creation(&plan.partial, &plan.destination)?;
            authority.check_creation(&plan.partial, &backup)?;
            let copy = cross_volume::Copy {
                source: &plan.partial,
                destination: &plan.destination,
                temp: &backup,
                anchors: plan.parents,
                source_version: &plan.stage,
            };
            match (&plan.copy, decision) {
                (Some(version), _) => copy.apply(version, decision, live),
                (None, None) => copy.stage().map(Some),
                (None, Some(false))
                    if inspect(&backup)?.is_none()
                        && inspect(&plan.destination)?.is_none()
                        && inspect(&plan.partial)?.as_ref() == Some(&plan.stage)
                        && parents(&plan.partial, &plan.destination)? == plan.parents =>
                {
                    Ok(None)
                }
                _ => Err(io::Error::other("missing copy evidence")),
            }
        })
        .await?
    }

    async fn place(
        self: &mut Arc<Self>,
        db: &Db,
        gate: &ReusePublication<'_>,
        op: &PublicationId,
        task: &str,
    ) -> Result<Version, DownloadError> {
        if !self.cross_volume() {
            self.execute(db, gate, op, None).await?;
            return Ok(self.stage.after_publication(&self.destination).await?);
        }
        // First persist the exclusive temporary object's identity. Then persist
        // the landed version before allowing either database decision to commit.
        for _ in 0..2 {
            let before = serde_json::to_string(self.as_ref()).map_err(io::Error::other)?;
            let version = self
                .copy_step(db, gate, op, None, true)
                .await?
                .ok_or_else(|| io::Error::other("missing copy result"))?;
            Arc::make_mut(self).copy = Some(version);
            let after = serde_json::to_string(self.as_ref()).map_err(io::Error::other)?;
            db.advance_copy_manifest(op, task, &before, &after).await?;
        }
        self.copy
            .clone()
            .ok_or_else(|| io::Error::other("missing landed version").into())
    }

    async fn execute(
        self: &Arc<Self>,
        db: &Db,
        gate: &ReusePublication<'_>,
        op: &PublicationId,
        direction: Option<bool>,
    ) -> io::Result<()> {
        let authority = if self.predecessor.is_some() {
            Some(db.replacement_guard().await?)
        } else if db.staging().is_some() {
            Some(db.cleanup_owner(&self.partial).await?)
        } else {
            let directory = parent(&self.destination)?
                .to_str()
                .ok_or(io::ErrorKind::InvalidInput)?;
            db.hold_destinations([directory])
                .await
                .map_err(io::Error::other)?;
            None
        };
        let owner = db.clone();
        let job = gate.queued_job();
        let backup = self.backup(op);
        let plan = self.clone();
        tokio::task::spawn_blocking(move || {
            let _gate = job.upgrade().ok_or(io::ErrorKind::Interrupted)?;
            let _owner = owner;
            if let Some(authority) = authority {
                if _owner.staging().is_some() {
                    authority.check_creation(&plan.partial, &plan.destination)?;
                    if direction == Some(false) && inspect(&plan.partial)?.is_none() {
                        return Err(io::Error::other("public installation awaits confirmation"));
                    }
                } else {
                    authority.check_replacement(&plan.partial, &plan.destination)?;
                }
            }
            plan.apply(&backup, direction)
        })
        .await?
    }

    async fn settle(
        self: &Arc<Self>,
        db: &Db,
        gate: &ReusePublication<'_>,
        op: &PublicationId,
        live: bool,
    ) -> Result<(), crate::db::DbError> {
        let name = super::file_name(&self.destination)?;
        let committed = match self.video_track {
            Some(video) => db.track_direction(op, name, video).await?,
            None => {
                db.recovery_direction(
                    op,
                    name,
                    i64::try_from(self.stage.len()).map_err(io::Error::other)?,
                    None,
                )
                .await?
            }
        };
        if self.cross_volume() {
            self.copy_step(db, gate, op, Some(committed), live).await?;
        } else {
            self.execute(db, gate, op, Some(committed)).await?;
        }
        db.retire_publication(op, committed).await
    }
}

pub(crate) async fn install_transfer(
    p: &crate::downloader::DownloadParams,
    gate: &ReusePublication<'_>,
    partial: &Path,
    names: (&str, &str),
    avoid: &std::collections::HashSet<String>,
    stage: crate::file_hash::PersistentFileVersion,
    obligations: (
        Option<crate::intercept::drive::LocalHooks>,
        Option<crate::downloader::RestartRetirement>,
    ),
) -> Result<(String, crate::file_hash::PersistentFileVersion), DownloadError> {
    let (original, requested) = names;
    let (chosen, mut plan) =
        plan_installation(p, gate, partial, requested, avoid, stage, None).await?;
    let op = plan.prepare(&p.db, gate, &p.task_id, original).await?;
    let result = async {
        let version = plan.place(&p.db, gate, &op, &p.task_id).await?;
        if let Some(error) =
            p.db.bind_installed(
                &p.task_id,
                &p.save_dir,
                original,
                &chosen,
                &version,
                (obligations.0, obligations.1, Some(&op)),
            )
            .await?
        {
            return Err(DownloadError::from(error));
        }
        Ok((chosen, version))
    }
    .await;
    plan.settle(&p.db, gate, &op, true).await?;
    result
}

async fn plan_installation(
    p: &crate::downloader::DownloadParams,
    gate: &ReusePublication<'_>,
    partial: &Path,
    requested: &str,
    avoid: &std::collections::HashSet<String>,
    stage: crate::file_hash::PersistentFileVersion,
    video_policy: Option<&crate::file_exists::OverwritePolicy>,
) -> Result<(String, Arc<Installation>), DownloadError> {
    let dir = Path::new(&p.save_dir);
    let companion = video_policy.is_some() && !p.is_resume;
    let overwrite = video_policy.unwrap_or(&p.overwrite);
    let path = dir.join(requested);
    gate.ensure_not_moving(partial).await?;
    let reserved = (!avoid.is_empty() && avoid.contains(&requested.to_lowercase()))
        || (companion
            && match tokio::fs::symlink_metadata(crate::media::build_audio_path(&path)).await {
                Ok(_) => true,
                Err(error) if error.kind() == io::ErrorKind::NotFound => false,
                Err(error) => return Err(error.into()),
            });
    let vacant = !reserved
        && match tokio::fs::symlink_metadata(&path).await {
            Ok(_) => false,
            Err(error) if error.kind() == io::ErrorKind::NotFound => true,
            Err(error) => return Err(error.into()),
        };
    let grant = if !vacant
        && !reserved
        && overwrite.candidate(dir, requested)
        && !gate.is_protected(&path).await
    {
        if p.db.staging().is_some() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                crate::db::ProductAuthorityRequired,
            )
            .into());
        }
        match overwrite.bind(&path).await {
            Ok(target) => {
                let check = target.clone();
                let authority = p.db.replacement_guard().await;
                let source = partial.to_owned();
                match tokio::task::spawn_blocking(move || {
                    authority?.check_replacement(&source, &path)?;
                    check.recheck(&path)
                })
                .await
                .map_err(io::Error::other)?
                {
                    Ok(()) => Some(target),
                    Err(error) => {
                        tracing::debug!(%error, "overwrite target changed; using exclusive naming");
                        None
                    }
                }
            }
            Err(error) => {
                tracing::debug!(%error, "overwrite unavailable; using exclusive naming");
                None
            }
        }
    } else {
        None
    };
    // The startup deduplicator also checks partials, including our own.
    let chosen = if vacant || grant.is_some() {
        requested.to_owned()
    } else {
        crate::downloader::dedup_output_name(
            dir,
            requested,
            None,
            avoid,
            &crate::file_exists::OverwritePolicy::Never,
            companion,
        )
        .await
    };
    let destination = dir.join(&chosen);
    gate.ensure_not_moving(&destination).await?;
    let partial = partial.to_owned();
    let video_track = video_policy.map(|_| true);
    let plan = tokio::task::spawn_blocking(move || -> io::Result<_> {
        let predecessor = inspect(&destination)?;
        if let Some(target) = grant {
            target.recheck(&destination)?;
        } else if predecessor.is_some() {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        Ok(Arc::new(Installation {
            durable_move: true,
            copy: None,
            video_track,
            parents: parents(&partial, &destination)?,
            partial,
            destination,
            stage,
            predecessor,
        }))
    })
    .await
    .map_err(io::Error::other)??;
    Ok((chosen, plan))
}

impl Installation {
    async fn prepare(
        &self,
        db: &Db,
        gate: &ReusePublication<'_>,
        task: &str,
        original: &str,
    ) -> Result<PublicationId, DownloadError> {
        let op = PublicationId::new();
        gate.ensure_not_moving(&self.backup(&op)).await?;
        let dir = parent(&self.destination)?
            .to_str()
            .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
        let manifest = serde_json::to_string(self).map_err(io::Error::other)?;
        db.prepare_publication(&op, task, dir, original, &manifest)
            .await?;
        Ok(op)
    }

    async fn install_track(
        mut self: Arc<Self>,
        db: &Db,
        gate: &ReusePublication<'_>,
        task: &str,
        video: Option<(Option<String>, &str)>,
    ) -> Result<crate::file_hash::PersistentFileVersion, DownloadError> {
        let (original, _) = db.load_task_name(task).await?;
        let op = self.prepare(db, gate, task, &original).await?;
        let result = async {
            let version = self.place(db, gate, &op, task).await?;
            let checkpoint = match video {
                None => None,
                Some((Some(mut value), _)) => {
                    value.push_str(";vv=");
                    value.push_str(&serde_json::to_string(&version).map_err(io::Error::other)?);
                    Some(value)
                }
                Some((None, modified)) => {
                    Some(crate::db::DashRawVideo::installed(version.clone(), modified)?.encode()?)
                }
            };
            db.decide_track(
                &op,
                task,
                super::file_name(&self.destination)?,
                super::file_name(&self.partial)?,
                checkpoint.as_deref(),
            )
            .await?;
            Ok(version)
        }
        .await;
        self.settle(db, gate, &op, true).await?;
        result
    }
}

async fn track_source(
    path: &Path,
    task: &str,
    bytes: i64,
) -> Result<
    (
        crate::temp_file_guard::TempFileGuard,
        std::fs::File,
        crate::file_hash::PersistentFileVersion,
    ),
    DownloadError,
> {
    let lease = crate::temp_file_guard::TempFileGuard::acquire(path, task).await?;
    let path = path.to_owned();
    Ok(tokio::task::spawn_blocking(move || -> io::Result<_> {
        let source = crate::rename::open_regular(&path)?;
        lease.verify_file(&path, &source)?;
        let version = crate::file_hash::PersistentFileVersion::of(&source)?;
        if i64::try_from(version.len()).ok() != Some(bytes) {
            return Err(io::Error::other("track length differs from writer receipt"));
        }
        Ok((lease, source, version))
    })
    .await
    .map_err(io::Error::other)??)
}

pub(super) async fn install_audio(
    db: &Db,
    gate: &ReusePublication<'_>,
    task: &str,
    partial: &Path,
    destination: &Path,
    bytes: i64,
) -> Result<crate::file_hash::PersistentFileVersion, DownloadError> {
    let (_lease, _source, stage) = track_source(partial, task, bytes).await?;
    gate.ensure_not_moving(partial).await?;
    gate.ensure_not_moving(destination).await?;
    let partial = partial.to_owned();
    let destination = destination.to_owned();
    let plan = tokio::task::spawn_blocking(move || -> io::Result<_> {
        if inspect(&destination)?.is_some() {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        Ok(Arc::new(Installation {
            durable_move: true,
            copy: None,
            video_track: Some(false),
            parents: parents(&partial, &destination)?,
            partial,
            destination,
            stage,
            predecessor: None,
        }))
    })
    .await
    .map_err(io::Error::other)??;
    plan.install_track(db, gate, task, None).await
}

pub(crate) async fn install_video(
    p: &crate::downloader::DownloadParams,
    gate: &ReusePublication<'_>,
    partial: &Path,
    name: &str,
    avoid: &std::collections::HashSet<String>,
    bytes: i64,
    video: (Option<String>, &str),
) -> Result<String, DownloadError> {
    use crate::file_exists::OverwritePolicy;
    let policy = match (p.is_resume, video.0.is_some()) {
        (true, true) => &OverwritePolicy::Any,
        (true, false) => &OverwritePolicy::Never,
        _ => &p.overwrite,
    };
    let (_lease, _source, stage) = track_source(partial, &p.task_id, bytes).await?;
    let (chosen, plan) =
        plan_installation(p, gate, partial, name, avoid, stage, Some(policy)).await?;
    plan.install_track(&p.db, gate, &p.task_id, Some(video))
        .await?;
    Ok(chosen)
}

#[derive(serde::Deserialize)]
#[serde(untagged)]
enum Manifest {
    Installation(Installation),
    Plugin(PluginOutput),
    Recording(Recording),
    Replacement(Replacement),
}

pub(crate) async fn reserved_paths(db: &Db) -> Result<Vec<PathBuf>, crate::db::DbError> {
    let mut paths = Vec::new();
    for (op, _, _, manifest) in db.pending_publications().await? {
        match serde_json::from_str(&manifest).map_err(io::Error::other)? {
            Manifest::Installation(plan) => {
                paths.push(plan.backup(&op));
                paths.extend([plan.partial, plan.destination]);
            }
            Manifest::Recording(group) => {
                paths.extend([group.video.from, group.video.to]);
                if let Some(audio) = group.audio {
                    paths.extend([audio.from, audio.to]);
                }
                if let Some((path, _)) = group.original {
                    paths.push(path);
                }
                if let Some((path, _)) = group.merged {
                    paths.push(path);
                }
                if let Some((path, _)) = group.intent {
                    paths.push(path);
                }
            }
            Manifest::Plugin(plan) => {
                paths.extend([plan.private(&op)?, plan.original, plan.replacement])
            }
            Manifest::Replacement(plan) => paths.extend([plan.source, plan.target, plan.backup]),
        }
    }
    Ok(paths)
}

pub(crate) async fn recover(db: &Db) -> Result<(), crate::db::DbError> {
    use crate::db::DbError;
    let mut gate = ReusePublication::lock(db).await;
    let mut pending = db.pending_publications().await?.into_iter();
    while let Some((op, dir, name, manifest)) = pending.next() {
        let plan = match serde_json::from_str(&manifest).map_err(io::Error::other)? {
            Manifest::Installation(plan) => {
                if parent(&plan.destination)? != Path::new(&dir) {
                    return Err(DbError::InvalidConfig(
                        "installation directory changed".into(),
                    ));
                }
                Arc::new(plan).settle(db, &gate, &op, false).await?;
                continue;
            }
            Manifest::Recording(group) => {
                group.validate(Path::new(&dir))?;
                let group = Arc::new(group);
                let sidecar = group
                    .audio
                    .as_ref()
                    .map(|a| super::file_name(&a.to))
                    .transpose()?
                    .unwrap_or_default();
                let committed = db
                    .recovery_direction(
                        &op,
                        super::file_name(&group.video.to)?,
                        group.video.object.bytes,
                        Some(sidecar),
                    )
                    .await?;
                if committed {
                    let snapshot = group
                        .with_authority(db, &gate, Some(true), RecordingRecovery::capture)
                        .await
                        .map_err(io::Error::other)?;
                    drop(gate);
                    let plan = group.clone();
                    let snapshot = tokio::task::spawn_blocking(move || -> io::Result<_> {
                        snapshot.verify(&plan)?;
                        Ok(snapshot)
                    })
                    .await
                    .map_err(io::Error::other)??;
                    gate = ReusePublication::lock(db).await;
                    // Another recovery may have retired any part of the old queue.
                    let mut fresh = db.pending_publications().await?;
                    let Some(index) = fresh.iter().position(|(id, root, leaf, data)| {
                        id.key() == op.key() && root == &dir && leaf == &name && data == &manifest
                    }) else {
                        return Err(io::Error::other("recording journal changed").into());
                    };
                    fresh.remove(index);
                    pending = fresh.into_iter();
                    if !db
                        .recovery_direction(
                            &op,
                            super::file_name(&group.video.to)?,
                            group.video.object.bytes,
                            Some(sidecar),
                        )
                        .await?
                    {
                        return Err(io::Error::other("recording decision changed").into());
                    }
                    group
                        .with_authority(db, &gate, Some(true), move |group| snapshot.retire(group))
                        .await
                        .map_err(io::Error::other)?;
                } else {
                    group
                        .execute(db, &gate, Some(false))
                        .await
                        .map_err(io::Error::other)?;
                }
                db.retire_publication(&op, committed).await?;
                continue;
            }
            Manifest::Plugin(plan) => {
                plan.validate(Path::new(&dir), &name)?;
                let committed = db
                    .recovery_direction(
                        &op,
                        super::file_name(&plan.replacement)?,
                        plan.replacement_object.bytes,
                        None,
                    )
                    .await?;
                Arc::new(plan)
                    .settle(db, &gate, &op, committed)
                    .await
                    .map_err(io::Error::other)?;
                db.retire_publication(&op, committed).await?;
                continue;
            }
            Manifest::Replacement(plan) => plan,
        };
        let original = if plan.alternate {
            &plan.backup
        } else {
            &plan.target
        };
        if super::file_name(original)? != name
            || parent(original)? != Path::new(&dir)
            || (!plan.alternate
                && plan.backup
                    != plan
                        .target
                        .with_file_name(format!(".fluxdown-{}.backup", op.key())))
            || plan.target == plan.backup
            || plan.source == plan.target
            || (plan.source == plan.backup) != (plan.old == plan.new)
        {
            return Err(DbError::InvalidConfig(
                "inconsistent output publication".into(),
            ));
        }
        let committed = db
            .recovery_direction(&op, super::file_name(&plan.target)?, plan.new.bytes, None)
            .await?;
        Arc::new(plan)
            .execute(db, &gate, Some(committed))
            .await
            .map_err(|e| DbError::Io(io::Error::other(e)))?;
        db.retire_publication(&op, committed).await?;
    }
    db.recover_restart_retirements(&gate).await
}

pub(crate) async fn publish_dash(
    p: &crate::downloader::DownloadParams,
    gate: &ReusePublication<'_>,
    src: &Path,
    raw: &Path,
    desired: &str,
    avoid: &std::collections::HashSet<String>,
) -> Result<Arc<Path>, DownloadError> {
    let dir = parent(raw)?;
    let name = if desired == super::file_name(raw)? {
        desired.to_owned()
    } else {
        crate::downloader::dedup_output_name(
            dir,
            desired,
            None,
            avoid,
            &crate::file_exists::OverwritePolicy::Never,
            false,
        )
        .await
    };
    let destination = dir.join(name);
    let key = format!("hls_resume_{}", p.task_id);
    replace_dash(&p.db, gate, &p.task_id, &key, src, raw, &destination).await?;
    Ok(gate.protect_intermediate(destination))
}

pub(crate) async fn replace_dash(
    db: &Db,
    gate: &ReusePublication<'_>,
    task: &str,
    checkpoint: &str,
    src: &Path,
    raw: &Path,
    destination: &Path,
) -> Result<(), DownloadError> {
    if parent(raw)? != parent(destination)? || src == destination {
        return Err(io::Error::from(io::ErrorKind::InvalidInput).into());
    }
    if crate::download_manager::content_reuse::is_linked_path(db, raw, &[]).await {
        return Err(
            io::Error::new(io::ErrorKind::AlreadyExists, "raw DASH track is shared").into(),
        );
    }
    gate.ensure_not_moving(destination).await?;
    gate.ensure_not_moving(src).await?;
    let op = PublicationId::new();
    let source = src.to_owned();
    let target = destination.to_owned();
    let alternate = raw != destination;
    let backup = if alternate {
        raw.to_owned()
    } else {
        raw.with_file_name(format!(".fluxdown-{}.backup", op.key()))
    };
    gate.ensure_not_moving(&backup).await?;
    let authority = db.replacement_guard().await?;
    let plan = tokio::task::spawn_blocking(move || -> io::Result<_> {
        authority.check_replacement(&source, &target)?;
        if !alternate && backup.try_exists()? {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        Ok(Arc::new(Replacement {
            parents: parents(&source, &target)?,
            alternate,
            old: Object::read(if alternate { &backup } else { &target })?,
            new: Object::read(&source)?,
            source,
            target,
            backup,
        }))
    })
    .await
    .map_err(io::Error::other)??;
    let dir = parent(raw)?
        .to_str()
        .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
    let name = super::file_name(raw)?;
    let manifest = serde_json::to_string(&*plan).map_err(io::Error::other)?;
    db.prepare_publication(&op, task, dir, name, &manifest)
        .await?;
    let decision = match plan.execute(db, gate, None).await {
        Ok(()) => db
            .decide_dash_output(
                task,
                super::file_name(destination)?,
                plan.new.bytes,
                checkpoint,
                &op,
            )
            .await
            .map_err(DownloadError::from),
        Err(error) => Err(error),
    };
    let committed = decision.is_ok() || db.publication_direction(&op).await?;
    let retirement = async {
        plan.execute(db, gate, Some(committed)).await?;
        db.retire_publication(&op, committed)
            .await
            .map_err(DownloadError::from)
    }
    .await;
    if committed {
        if let Err(error) = retirement {
            crate::logger::report_warning(
                "publication",
                "committed output awaits retirement",
                &error,
            );
        }
        Ok(())
    } else {
        retirement?;
        decision
    }
}
