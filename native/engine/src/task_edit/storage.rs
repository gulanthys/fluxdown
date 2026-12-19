//! Publish relocated task files without overwriting targets or removing the old copy before commit.
use super::rollback::{EditRollback, UndoCondition, UndoError};
use crate::db::{DashRawVideo, Db, DbError};
use crate::download_manager::content_reuse::protection::References;
use crate::file_hash::PersistentFileVersion;
use crate::kernel::delivery;
#[cfg(all(feature = "bt", windows))]
use crate::{
    bt_downloader::reassert_windows_flat_binding,
    bt_durability::{
        open_rename_directory, open_rename_file, rename_open_file, require_local_ntfs,
    },
    file_hash::handle_file_identity,
};
#[cfg(feature = "bt")]
use crate::{
    bt_downloader::{FlatCompletionPaths, FlatFileStamp, FlatMoveDirs, flat_move_digest},
    bt_durability::sync_dir,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use std::{
    collections::{BTreeMap, HashSet},
    path::{Path, PathBuf},
};
use tokio::io::AsyncWriteExt;
use tokio_util::sync::CancellationToken;

pub(crate) const JOURNAL_PREFIX: &str = "task_edit_move_";

#[cfg(feature = "bt")]
pub(crate) type SyncDir = fn(&Path) -> std::io::Result<()>;

#[derive(Default, Serialize, Deserialize)]
pub(crate) struct MovePlan {
    pub task_id: String,
    pub old_dir: String,
    pub old_name: String,
    pub new_dir: String,
    pub new_name: String,
    pub pairs: Vec<(PathBuf, PathBuf)>,
    pub created: Vec<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    owner: Option<MoveOwner>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    roots: Option<[RootBinding; 2]>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    planned: Vec<EntryStamp>,
    // Exact CAS preimage, including unknown fields in an older publisher's journal.
    #[serde(skip)]
    persisted: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    regular: BTreeMap<PathBuf, RegularCopy>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    aliases: BTreeMap<PathBuf, AliasMove>,
    #[cfg(feature = "bt")]
    #[serde(default, skip_serializing_if = "FlatEditCopies::is_empty")]
    pub flat: FlatEditCopies,
    #[cfg(not(feature = "bt"))]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    flat: Option<serde_json::Value>,
    // Committed with the new task path. Recovery only needs the file proof.
    #[serde(skip)]
    pub(crate) raw_video: Option<(PathBuf, DashRawVideo)>,
}

// Both spellings designate one entry. Persist the exclusive intermediate name
// before the first hop so recovery never has to guess which file to restore.
#[derive(Serialize, Deserialize)]
struct AliasMove {
    temporary: PathBuf,
    version: PersistentFileVersion,
    parent: (u64, u64),
    video: Option<DashRawVideo>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AliasSlot {
    From,
    Temporary,
    To,
}

impl AliasMove {
    fn layout(
        &self,
        from: &Path,
        to: &Path,
    ) -> std::io::Result<(AliasSlot, PersistentFileVersion)> {
        let parent = from.parent().ok_or(std::io::ErrorKind::InvalidInput)?;
        if to.parent() != Some(parent)
            || self.temporary.parent() != Some(parent)
            || delivery::parents(from, to)? != [self.parent; 2]
            || from == to
            || self.temporary == from
            || self.temporary == to
            || self
                .temporary
                .file_name()
                .and_then(|name| name.to_str())
                .and_then(|name| name.strip_prefix(".fdrename-"))
                .and_then(|id| uuid::Uuid::parse_str(id).ok())
                .is_none()
        {
            return Err(std::io::Error::other("invalid alias binding"));
        }
        // Both public lookups may succeed for a single directory entry. Only
        // enumeration tells us which spelling survived the interrupted hop.
        let mut found = None;
        for entry in std::fs::read_dir(parent)? {
            let name = entry?.file_name();
            let name = Some(name.as_os_str());
            let slot = if name == from.file_name() {
                (AliasSlot::From, from)
            } else if name == to.file_name() {
                (AliasSlot::To, to)
            } else if name == self.temporary.file_name() {
                (AliasSlot::Temporary, self.temporary.as_path())
            } else {
                continue;
            };
            if found.replace(slot).is_some() {
                return Err(std::io::Error::other("multiple alias entries"));
            }
        }
        let (slot, path) = found.ok_or_else(|| std::io::Error::other("missing alias entry"))?;
        let version = delivery::moved_version(path, &self.version)?;
        // An unexpected case variant of an absent name must not be occupied.
        for other in [from, to, self.temporary.as_path()] {
            if other != path
                && let Some(current) = delivery::inspect(other)?
                && (slot == AliasSlot::Temporary || other == self.temporary || current != version)
            {
                return Err(std::io::Error::other("alias name occupied"));
            }
        }
        Ok((slot, version))
    }

    fn transfer(&self, from: &Path, to: &Path, restoring: bool) -> std::io::Result<()> {
        let anchors = [self.parent; 2];
        let (slot, version) = self.layout(from, to)?;
        if !restoring && (slot != AliasSlot::From || version != self.version) {
            return Err(std::io::Error::other("alias source changed"));
        }
        let staged = match slot {
            AliasSlot::To => return delivery::sync(to),
            AliasSlot::Temporary => version,
            AliasSlot::From => delivery::land(from, &self.temporary, anchors, &version)?,
        };
        delivery::land(&self.temporary, to, anchors, &staged)?;
        if self.layout(from, to)?.0 != AliasSlot::To {
            return Err(std::io::Error::other("alias spelling changed"));
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct RootBinding {
    path: PathBuf,
    resolved: PathBuf,
    stamp: EntryStamp,
}

impl RootBinding {
    async fn capture(path: &Path) -> Result<Self, String> {
        let mut ancestor = path;
        loop {
            match tokio::fs::canonicalize(ancestor).await {
                Ok(resolved) => {
                    let (_, stamp) = require_entry(&resolved).await.map_err(source_error)?;
                    if !stamp.directory {
                        return Err("invalid-directory".into());
                    }
                    return Ok(Self {
                        path: ancestor.to_owned(),
                        resolved,
                        stamp,
                    });
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    ancestor = ancestor.parent().ok_or("invalid-directory")?;
                }
                Err(error) => return Err(source_error(error)),
            }
        }
    }

    async fn check(&self, path: &Path) -> Result<(), String> {
        let resolved = tokio::fs::canonicalize(&self.path)
            .await
            .map_err(source_error)?;
        let (_, current) = require_entry(&resolved).await.map_err(source_error)?;
        if self.resolved != resolved || !self.stamp.same_owner(&current) {
            return Err("move: original storage directory changed".into());
        }
        if path != self.path {
            let relative = path
                .strip_prefix(&self.path)
                .map_err(|_| "invalid-directory")?;
            let now = Self::capture(path).await?;
            if !self.resolved.join(relative).starts_with(&now.resolved)
                || !now.resolved.starts_with(&self.resolved)
            {
                return Err("move: destination directory changed".into());
            }
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
struct MoveOwner {
    operation: [u8; 16],
    previous: Option<[u8; 16]>,
    source: [u8; 32],
    committed: bool,
}

impl MoveOwner {
    fn source(task: &crate::model::TaskInfo) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update((task.created_at.len() as u64).to_le_bytes());
        hash.update(task.created_at.as_bytes());
        hash.update(task.url.as_bytes());
        hash.finalize().into()
    }

    fn new(old: &crate::model::TaskInfo, new: &crate::model::TaskInfo) -> Option<Self> {
        Some(Self {
            operation: new.properties.edit_id?,
            previous: old.properties.edit_id,
            source: Self::source(old),
            committed: false,
        })
    }
}

#[derive(Serialize, Deserialize)]
struct RegularCopy {
    source_path: PathBuf,
    source: EntryStamp,
    target: EntryStamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    target_version: Option<PersistentFileVersion>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source_version: Option<PersistentFileVersion>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    digest: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct EntryStamp {
    identity: (u64, u64),
    directory: bool,
    len: u64,
    created: Option<std::time::SystemTime>,
    modified: Option<std::time::SystemTime>,
}

impl EntryStamp {
    fn from_file(file: &std::fs::File) -> std::io::Result<Self> {
        let meta = file.metadata()?;
        if !meta.is_dir() && !meta.is_file() {
            return Err(std::io::ErrorKind::InvalidData.into());
        }
        #[cfg(any(unix, windows))]
        let identity = crate::file_hash::handle_file_identity(file)?;
        #[cfg(not(any(unix, windows)))]
        let identity = (0, 0);
        if identity.1 == 0 {
            return Err(std::io::ErrorKind::Unsupported.into());
        }
        Ok(Self {
            identity,
            directory: meta.is_dir(),
            len: meta.len(),
            created: meta.created().ok(),
            modified: meta.modified().ok(),
        })
    }

    fn same_owner(&self, observed: &Self) -> bool {
        self.identity == observed.identity
            && self.directory == observed.directory
            && self.created == observed.created
    }

    fn same_version(&self, observed: &Self) -> bool {
        self.same_owner(observed)
            && (self.directory || (self.len == observed.len && self.modified == observed.modified))
    }
}

#[cfg(feature = "bt")]
#[derive(Default, Serialize, Deserialize)]
pub(crate) struct FlatEditCopies {
    #[serde(skip)]
    names: HashSet<String>,
    #[serde(skip)]
    prepared: Option<(String, String, String)>,
    files: BTreeMap<PathBuf, FlatEditFile>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    directories: Option<FlatMoveDirs>,
    #[serde(default)]
    cleanup_armed: bool,
}

#[cfg(feature = "bt")]
#[derive(Serialize, Deserialize)]
struct FlatEditFile {
    source: FlatFileStamp,
    target: FlatFileStamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    copy_digest: Option<String>,
    #[cfg(windows)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    windows: Option<WindowsFlatEdit>,
}

#[cfg(all(feature = "bt", windows))]
#[derive(Serialize, Deserialize)]
struct WindowsFlatEdit {
    token: [u8; 16],
    retired: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tombstone: Option<FlatFileStamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    publication: Option<WindowsFlatEditPublication>,
}

#[cfg(all(feature = "bt", windows))]
#[derive(Serialize, Deserialize)]
struct WindowsFlatEditPublication {
    identity: (u64, u64),
    digest: String,
}

#[cfg(all(feature = "bt", windows))]
impl WindowsFlatEdit {
    fn sibling(&self, path: &Path, role: &str) -> PathBuf {
        let id = uuid::Uuid::from_bytes(self.token);
        path.with_file_name(format!(".fluxdown-flat-edit-{id}-{role}"))
    }
}

#[cfg(feature = "bt")]
struct CopyProof {
    source: FlatFileStamp,
    target: FlatFileStamp,
    digest: Option<String>,
}

#[cfg(feature = "bt")]
#[derive(PartialEq, Eq)]
struct CopyVersion {
    stamp: FlatFileStamp,
    // On Unix a same-length write can restore mtime, but still changes ctime.
    #[cfg(unix)]
    changed: (i64, i64),
}

#[cfg(feature = "bt")]
impl CopyVersion {
    #[cfg(unix)]
    fn read(path: &Path) -> std::io::Result<Option<Self>> {
        use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _};

        match std::fs::symlink_metadata(path) {
            Ok(metadata) if metadata.is_file() => {}
            Ok(_) => return Ok(None),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        }
        let file = match std::fs::File::options()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)
        {
            Ok(file) => file,
            Err(error)
                if error.kind() == std::io::ErrorKind::NotFound
                    || error.raw_os_error() == Some(libc::ELOOP) =>
            {
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        let metadata = file.metadata()?;
        if !metadata.is_file() {
            return Ok(None);
        }
        Ok(Some(Self {
            stamp: FlatFileStamp::from_file(&file)?,
            changed: (metadata.ctime(), metadata.ctime_nsec()),
        }))
    }

    #[cfg(not(unix))]
    fn read(path: &Path) -> std::io::Result<Option<Self>> {
        Ok(FlatFileStamp::read(path)?.map(|stamp| Self { stamp }))
    }
}

#[cfg(feature = "bt")]
struct VerifiedCopy {
    source: Option<CopyVersion>,
    target: CopyVersion,
    // Deny Windows writes and renames until the verified source is retired.
    #[cfg(windows)]
    _target_pin: Option<std::fs::File>,
}

#[cfg(feature = "bt")]
impl FlatEditFile {
    fn proof(&self) -> CopyProof {
        let digest = self.copy_digest.as_ref();
        #[cfg(windows)]
        let digest = digest.or_else(|| {
            self.windows
                .as_ref()?
                .publication
                .as_ref()
                .map(|p| &p.digest)
        });
        CopyProof {
            source: self.source.clone(),
            target: self.target.clone(),
            digest: digest.cloned(),
        }
    }
}

#[cfg(feature = "bt")]
impl CopyProof {
    fn verify(&self, source: &Path, target: &Path) -> std::io::Result<VerifiedCopy> {
        let proof = self.verify_from(source, target, &self.source, flat_move_digest)?;
        proof.verify_bindings(source, target)?;
        Ok(proof)
    }

    fn verify_from(
        &self,
        source: &Path,
        target: &Path,
        source_owner: &FlatFileStamp,
        mut digest: impl FnMut(&Path, &FlatFileStamp) -> std::io::Result<String>,
    ) -> std::io::Result<VerifiedCopy> {
        let original =
            CopyVersion::read(source)?.filter(|version| source_owner.same_owner(&version.stamp));
        // Hard links share bytes. For a separate copy, hash the source first so
        // a target write during that read cannot escape the final target hash.
        let linked = self.source.same_owner(&self.target);
        let source_digest = if !linked {
            original
                .as_ref()
                .map(|version| digest(source, &version.stamp))
                .transpose()?
        } else {
            None
        };
        if let (Some(expected), Some(actual)) = (&self.digest, &source_digest)
            && expected != actual
        {
            return Err(flat_target_changed());
        }

        #[cfg(windows)]
        let target_pin = (!linked)
            .then(|| pin_windows_flat_target(target))
            .transpose()?;
        #[cfg(windows)]
        let observed = match &target_pin {
            Some(handle) => Some(CopyVersion {
                stamp: FlatFileStamp::from_file(handle)?,
            }),
            None => CopyVersion::read(target)?,
        };
        #[cfg(not(windows))]
        let observed = CopyVersion::read(target)?;
        let observed = observed
            .filter(|version| self.target.same_owner(&version.stamp))
            .ok_or_else(flat_target_changed)?;
        if !linked {
            // Older copy journals are usable only while the source still exists.
            let expected = self
                .digest
                .as_deref()
                .or(source_digest.as_deref())
                .ok_or_else(flat_target_changed)?;
            if digest(target, &observed.stamp)? != expected {
                return Err(flat_target_changed());
            }
        }
        Ok(VerifiedCopy {
            source: original,
            target: observed,
            #[cfg(windows)]
            _target_pin: target_pin,
        })
    }
}

#[cfg(feature = "bt")]
impl VerifiedCopy {
    fn verify_bindings(&self, source: &Path, target: &Path) -> std::io::Result<()> {
        if let Some(original) = &self.source
            && CopyVersion::read(source)?.as_ref() != Some(original)
        {
            return Err(flat_target_changed());
        }
        if CopyVersion::read(target)?.as_ref() != Some(&self.target) {
            return Err(flat_target_changed());
        }
        Ok(())
    }
}

#[cfg(feature = "bt")]
impl FlatEditCopies {
    pub(crate) fn new(names: HashSet<String>) -> Self {
        Self {
            names,
            ..Default::default()
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.files.is_empty()
    }

    fn tracks(&self, source: &Path) -> bool {
        source
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| self.names.contains(name))
    }

    pub(crate) async fn prepare_replacement(
        &mut self,
        db: &Db,
        task: &str,
        from: &str,
        to: &str,
    ) -> Result<(), String> {
        self.prepared = self.replacement(db, task, from, to).await?;
        Ok(())
    }

    /// Derive the replacement from the open-handle proof recorded by publication,
    /// not from an arbitrary file now present at the new path.
    pub(crate) async fn replacement(
        &mut self,
        db: &Db,
        task_id: &str,
        from: &str,
        to: &str,
    ) -> Result<Option<(String, String, String)>, String> {
        if self.is_empty() {
            return Ok(None);
        }
        if let Some(prepared) = self.prepared.take() {
            return Ok(Some(prepared));
        }
        let key = format!("bt_completion_flat_{task_id}");
        let old = db
            .get_config(&key)
            .await
            .map_err(|e| format!("{e:#}"))?
            .ok_or("missing flat torrent ownership journal")?;
        let mut journal: FlatCompletionPaths = serde_json::from_str(&old)
            .map_err(|e| format!("flat torrent ownership journal: {e}"))?;
        for (path, file) in &self.files {
            let source =
                Path::new(from).join(path.file_name().ok_or("invalid flat torrent target name")?);
            let destination = path.clone();
            let proof = file.proof();
            let stamp = flat_io(move || {
                proof
                    .verify(&source, &destination)
                    .map(|proof| proof.target.stamp)
            })
            .await?;
            let name = path
                .file_name()
                .and_then(|name| name.to_str())
                .ok_or("invalid flat torrent target name")?;
            journal
                .replace_edit_owner(name, &file.source, stamp)
                .map_err(|e| e.to_string())?;
        }
        let observed = read_flat_directories(from, to).await?;
        if self.directories.as_ref() != Some(&observed) {
            return Err(flat_directories_changed().to_string());
        }
        let new = serde_json::to_string(&journal).map_err(|e| e.to_string())?;
        Ok(Some((key, old, new)))
    }
}

pub(crate) enum Preparation<'a> {
    Edit(&'a super::PreparedEdit),
    #[cfg(test)]
    LegacyFixture,
}

impl MovePlan {
    pub(crate) fn new(
        old: &crate::model::TaskInfo,
        new: &crate::model::TaskInfo,
        pairs: Vec<(PathBuf, PathBuf)>,
        #[cfg(feature = "bt")] flat: FlatEditCopies,
    ) -> Self {
        Self {
            task_id: old.task_id.clone(),
            old_dir: old.save_dir.clone(),
            old_name: old.file_name.clone(),
            new_dir: new.save_dir.clone(),
            new_name: new.file_name.clone(),
            owner: MoveOwner::new(old, new),
            pairs,
            #[cfg(feature = "bt")]
            flat,
            ..Self::default()
        }
    }

    pub(crate) async fn bind_inputs(&mut self) -> Result<(), String> {
        if self.pairs.is_empty() {
            return Ok(());
        }
        let old = RootBinding::capture(Path::new(&self.old_dir)).await?;
        let new = RootBinding::capture(Path::new(&self.new_dir)).await?;
        self.roots = Some([old, new]);
        self.planned.reserve(self.pairs.len());
        for (source, _) in &self.pairs {
            let (_, stamp) = require_entry(source).await.map_err(source_error)?;
            self.planned.push(stamp);
        }
        Ok(())
    }

    pub(crate) async fn bind_rename(&mut self, aliases: Vec<bool>) -> Result<(), String> {
        for ((source, target), alias) in self.pairs.iter().zip(aliases) {
            if !alias {
                continue;
            }
            let version = delivery::inspect(source)
                .map_err(source_error)?
                .ok_or("missing-source-file")?;
            if delivery::inspect(target).map_err(source_error)?.as_ref() != Some(&version) {
                return Err("target-exists".into());
            }
            self.aliases.insert(
                target.clone(),
                AliasMove {
                    temporary: source.with_file_name(format!(".fdrename-{}", uuid::Uuid::new_v4())),
                    version,
                    parent: delivery::parents(source, target).map_err(source_error)?[0],
                    video: None,
                },
            );
        }
        Ok(())
    }

    fn check_aliases(&self, installed: bool) -> std::io::Result<()> {
        if self.aliases.is_empty() {
            return Ok(());
        }
        if self.owner.is_none() || self.roots.is_none() {
            return Err(std::io::Error::other("missing alias ownership"));
        }
        let mut seen = HashSet::with_capacity(self.aliases.len());
        for (source, target) in &self.pairs {
            let Some(alias) = self.aliases.get(target) else {
                continue;
            };
            if !seen.insert(target) || self.regular.contains_key(target) {
                return Err(std::io::Error::other("ambiguous alias target"));
            }
            #[cfg(feature = "bt")]
            if self.flat.files.contains_key(target) {
                return Err(std::io::Error::other("ambiguous flat alias target"));
            }
            let (slot, _) = alias.layout(source, target)?;
            if installed && slot != AliasSlot::To {
                return Err(std::io::Error::other("alias spelling changed"));
            }
        }
        if seen.len() != self.aliases.len() {
            return Err(std::io::Error::other("unpaired alias target"));
        }
        Ok(())
    }

    async fn restore_aliases(&self, db: &Db) -> Result<(), String> {
        if self.aliases.is_empty() {
            return Ok(());
        }
        self.check_aliases(false).map_err(source_error)?;
        let owner = self.owner.as_ref().ok_or("missing alias operation")?;
        let task = db
            .load_task_by_id(&self.task_id)
            .await
            .map_err(|e| format!("db: {e:#}"))?
            .ok_or("not-found")?;
        let (mut undo, pairs) =
            EditRollback::after_stop(owner.previous, &task.properties.edit_id, &self.pairs)
                .map_err(|_| "edit-conflict")?;
        for (source, target) in pairs {
            if let Some(alias) = self.aliases.get(target) {
                undo.record_success(
                    (source, target, alias),
                    UndoCondition {
                        installed_version: alias.version.clone(),
                        installed_parent: alias.parent,
                        original_parent: alias.parent,
                    },
                );
            }
        }
        undo.rollback_rejected(|_, (source, target, alias), expected| {
            let [installed_parent, original_parent] =
                delivery::parents(target, source).map_err(UndoError::Port)?;
            let bound = UndoCondition {
                installed_version: alias.version.clone(),
                installed_parent,
                original_parent,
            };
            expected.undo_if_bound(&bound, || alias.transfer(target, source, true))
        })
        .map_err(|e| format!("alias rollback: {e:?}"))?;
        for (source, target) in pairs {
            if let Some(video) = self
                .aliases
                .get(target)
                .and_then(|alias| alias.video.as_ref())
            {
                let restored = video
                    .renamed(source)
                    .await
                    .map_err(|e| format!("rename: {e:#}"))?;
                db.record_dash_video_output(
                    &self.task_id,
                    &self.old_name,
                    &restored.encode().map_err(|e| format!("rename: {e:#}"))?,
                )
                .await
                .map_err(|e| format!("rename: {e:#}"))?;
            }
        }
        Ok(())
    }

    async fn check_roots(&self) -> Result<(), String> {
        if let Some([old, new]) = &self.roots {
            old.check(Path::new(&self.old_dir)).await?;
            new.check(Path::new(&self.new_dir)).await?;
        }
        Ok(())
    }

    pub(crate) fn journal_key(task_id: &str) -> String {
        format!("{JOURNAL_PREFIX}{task_id}")
    }

    pub fn key(&self) -> String {
        Self::journal_key(&self.task_id)
    }

    fn check_owner(&self, edit: &super::PreparedEdit) -> Result<(), super::TaskEditCommitError> {
        if self.task_id != edit.original.task_id
            || self.old_dir != edit.original.save_dir
            || self.old_name != edit.original.file_name
            || self.new_dir != edit.updated.save_dir
            || self.new_name != edit.updated.file_name
            || self.owner != MoveOwner::new(&edit.original, &edit.updated)
        {
            return Err(super::TaskEditCommitError::Conflict);
        }
        Ok(())
    }

    pub(super) async fn commit_journal(
        &mut self,
        tx: &mut sqlx::Transaction<'_, sqlx::Any>,
        edit: &super::PreparedEdit,
    ) -> Result<String, super::TaskEditCommitError> {
        use super::TaskEditCommitError::Conflict;
        self.check_owner(edit)?;
        let before = self.persisted.as_deref().ok_or(Conflict)?;
        if let Some(owner) = &mut self.owner {
            owner.committed = true;
        }
        #[cfg(feature = "bt")]
        if !self.flat.is_empty() {
            self.flat.cleanup_armed = true;
        }
        let raw = serde_json::to_string(self)
            .map_err(|e| DbError::InvalidConfig(format!("move journal: {e}")))?;
        let updated = sqlx::query("UPDATE config SET value = $1 WHERE key = $2 AND value = $3")
            .bind(&raw)
            .bind(self.key())
            .bind(before)
            .execute(&mut **tx)
            .await
            .map_err(DbError::from)?;
        if updated.rows_affected() != 1 {
            return Err(Conflict);
        }
        Ok(raw)
    }

    pub(super) fn accept_journal(&mut self, raw: String) {
        self.persisted = Some(raw);
    }

    pub(super) async fn verify_publication(&self) -> Result<(), DbError> {
        self.check_roots().await.map_err(DbError::InvalidConfig)?;
        self.check_aliases(true)?;
        for (target, copy) in &self.regular {
            for (path, stamp, version) in [
                (&copy.source_path, &copy.source, &copy.source_version),
                (target, &copy.target, &copy.target_version),
            ] {
                let (_, current) = require_entry(path).await?;
                if !stamp.same_version(&current)
                    || (version.is_some()
                        && PersistentFileVersion::capture(path).await?.as_ref() != version.as_ref())
                {
                    return Err(DbError::InvalidConfig(
                        "relocated task file changed before commit".into(),
                    ));
                }
            }
        }
        if let Some((path, video)) = &self.raw_video
            && !video.matches_file(path).await?
        {
            return Err(std::io::Error::other("relocated DASH video changed before commit").into());
        }
        Ok(())
    }

    async fn prepare(&mut self, db: &Db, preparation: Preparation<'_>) -> Result<(), String> {
        let raw = serde_json::to_string(self).map_err(|e| format!("move journal: {e}"))?;
        match preparation {
            Preparation::Edit(edit) => {
                self.check_owner(edit).map_err(|error| error.message())?;
                if self.planned.len() != self.pairs.len() || self.roots.is_none() {
                    return Err("edit-conflict".into());
                }
                db.prepare_move(edit, self, &raw)
                    .await
                    .map_err(|error| error.message())?;
            }
            #[cfg(test)]
            Preparation::LegacyFixture => {
                let inserted = sqlx::query(
                    "INSERT INTO config(key,value) VALUES($1,$2) ON CONFLICT(key) DO NOTHING RETURNING key",
                )
                .bind(self.key())
                .bind(&raw)
                .fetch_optional(db.pool())
                .await
                .map_err(|error| format!("move journal: {error:#}"))?;
                if inserted.is_none() {
                    return Err("edit-conflict".into());
                }
            }
        }
        self.persisted = Some(raw);
        Ok(())
    }

    async fn save(&mut self, db: &Db) -> Result<(), String> {
        let raw = serde_json::to_string(self).map_err(|e| format!("move journal: {e}"))?;
        let mut write = db
            .durable_storage_write()
            .await
            .map_err(|e| format!("move journal: {e:#}"))?;
        let result = async {
            let mut tx = write.begin().await?;
            let previous = self.persisted.as_ref().ok_or(sqlx::Error::RowNotFound)?;
            let change = sqlx::query("UPDATE config SET value = $1 WHERE key = $2 AND value = $3")
                .bind(&raw)
                .bind(self.key())
                .bind(previous)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            Ok(change.rows_affected())
        }
        .await;
        if write
            .finish(result)
            .await
            .map_err(|e| format!("move journal: {e:#}"))?
            != 1
        {
            return Err("edit-conflict".into());
        }
        self.persisted = Some(raw);
        Ok(())
    }

    async fn confirm_direction(&self, db: &Db, committed: bool) -> Result<(), String> {
        let raw = self.persisted.as_ref().ok_or("missing task edit journal")?;
        if db
            .get_config(&self.key())
            .await
            .map_err(|e| format!("move journal: {e:#}"))?
            .as_ref()
            != Some(raw)
        {
            return Err("task edit journal changed".into());
        }
        self.check_roots().await?;
        if let Some(owner) = &self.owner {
            let task = db
                .load_task_by_id(&self.task_id)
                .await
                .map_err(|e| format!("move recovery: {e:#}"))?
                .ok_or("missing task edit owner")?;
            let (dir, name, expected) = if committed {
                (&self.new_dir, &self.new_name, Some(owner.operation))
            } else {
                (&self.old_dir, &self.old_name, owner.previous)
            };
            if &task.save_dir != dir
                || &task.file_name != name
                || task.properties.edit_id != expected
                || MoveOwner::source(&task) != owner.source
            {
                return Err("task no longer owns this relocation".into());
            }
        }
        Ok(())
    }

    async fn release(db: &Db, key: String, persisted: Option<String>) -> Result<(), String> {
        let change = sqlx::query("DELETE FROM config WHERE key = $1 AND value = $2")
            .bind(key)
            .bind(persisted.ok_or("missing task edit journal")?)
            .execute(db.pool())
            .await
            .map_err(|e| format!("move cleanup journal: {e:#}"))?;
        if change.rows_affected() != 1 {
            return Err("task edit journal changed".into());
        }
        Ok(())
    }

    #[cfg(test)]
    async fn publish(&mut self, db: &Db, cancel: &CancellationToken) -> Result<(), String> {
        self.publish_with(
            db,
            Preparation::LegacyFixture,
            cancel,
            #[cfg(feature = "bt")]
            false,
            #[cfg(feature = "bt")]
            sync_dir,
        )
        .await
    }

    pub(crate) async fn publish_edit(
        &mut self,
        db: &Db,
        edit: &super::PreparedEdit,
        cancel: &CancellationToken,
    ) -> Result<(), String> {
        self.publish_with(
            db,
            Preparation::Edit(edit),
            cancel,
            #[cfg(feature = "bt")]
            false,
            #[cfg(feature = "bt")]
            sync_dir,
        )
        .await
    }

    pub(crate) async fn publish_with(
        &mut self,
        db: &Db,
        preparation: Preparation<'_>,
        cancel: &CancellationToken,
        #[cfg(feature = "bt")] force_copy: bool,
        #[cfg(feature = "bt")] sync_directory: SyncDir,
    ) -> Result<(), String> {
        if cancel.is_cancelled() {
            return Err("edit-cancelled".into());
        }
        if self.pairs.is_empty() {
            return Ok(());
        }
        self.check_roots().await?;
        for (source, target) in &self.pairs {
            if let Some(alias) = self.aliases.get_mut(target) {
                if source == &Path::new(&self.old_dir).join(&self.old_name) {
                    alias.video = db
                        .dash_pair_video_checkpoint(&self.task_id)
                        .await
                        .map_err(|e| format!("rename: {e:#}"))?
                        .validated(source)
                        .await
                        .map_err(|e| format!("rename: {e:#}"))?;
                }
                continue;
            }
            if tokio::fs::try_exists(target)
                .await
                .map_err(|e| format!("move: {e}"))?
            {
                return Err("target-exists".into());
            }
        }
        {
            let _publication = db.lock_reuse_publication().await;
            let links = References::load(db)
                .await
                .map_err(|error| format!("move: {error:#}"))?;
            for (source, target) in &self.pairs {
                if db.is_bt_move_path(source).await || db.is_bt_move_path(target).await {
                    return Err("edit-busy".into());
                }
                if links.protects(source, &[]).await {
                    return Err("shared-source-file".into());
                }
                if links.protects(target, &[]).await {
                    return Err("target-exists".into());
                }
            }
            if cancel.is_cancelled() {
                return Err("edit-cancelled".into());
            }
            if matches!(preparation, Preparation::Edit(_)) {
                db.ensure_no_path_edits(
                    self.pairs
                        .iter()
                        .flat_map(|(from, to)| [from.as_path(), to.as_path()]),
                )
                .await?;
            }
            self.prepare(db, preparation).await?;
        }
        if cancel.is_cancelled() {
            return Err("edit-cancelled".into());
        }
        #[cfg(feature = "bt")]
        let tracks_flat_destination = if self
            .pairs
            .iter()
            .any(|(source, _)| self.flat.tracks(source))
        {
            let (from, to) = (PathBuf::from(&self.old_dir), PathBuf::from(&self.new_dir));
            let directories = flat_io(move || {
                #[cfg(windows)]
                {
                    require_local_ntfs(&from)?;
                    with_windows_move_destination(&to, |published| {
                        let directories = FlatMoveDirs::read(&from, published)?;
                        verify_flat_directories(&from, &to, &directories)?;
                        Ok(directories)
                    })
                }
                #[cfg(not(windows))]
                {
                    // Flush after publication, so the same pass also persists
                    // the new file names in the destination directory.
                    std::fs::create_dir_all(&to)?;
                    FlatMoveDirs::read(&from, &to)
                }
            })
            .await?;
            self.flat.directories = Some(directories);
            true
        } else {
            false
        };
        #[cfg(feature = "bt")]
        let needs_directory = !tracks_flat_destination;
        #[cfg(not(feature = "bt"))]
        let needs_directory = true;
        if needs_directory {
            tokio::fs::create_dir_all(&self.new_dir)
                .await
                .map_err(|e| format!("move: {e}"))?;
        }
        self.check_roots().await?;
        if let Some([_, new]) = &mut self.roots
            && new.path != Path::new(&self.new_dir)
        {
            *new = RootBinding::capture(Path::new(&self.new_dir)).await?;
            self.save(db).await?;
        }
        let primary = Path::new(&self.old_dir).join(&self.old_name);
        for index in 0..self.pairs.len() {
            if cancel.is_cancelled() {
                return Err("edit-cancelled".into());
            }
            let source = &self.pairs[index].0;
            if let Some(expected) = self.planned.get(index) {
                let (_, current) = require_entry(source).await.map_err(source_error)?;
                if !expected.same_version(&current) {
                    return Err("move: planned source changed".into());
                }
            }
            #[cfg(feature = "bt")]
            if self.flat.tracks(source) {
                let target = &self.pairs[index].1;
                #[cfg(windows)]
                let windows = WindowsFlatEdit {
                    token: *uuid::Uuid::new_v4().as_bytes(),
                    retired: false,
                    tombstone: None,
                    publication: None,
                };
                #[cfg(windows)]
                let private = windows.sibling(target, "copy");
                #[cfg(windows)]
                let destination = &private;
                #[cfg(not(windows))]
                let destination = target;
                let (file, input, output) =
                    create_flat_destination(source, destination, force_copy).await?;
                #[cfg(windows)]
                let file = FlatEditFile {
                    windows: Some(windows),
                    ..file
                };
                self.flat.files.insert(target.clone(), file);
                self.created.push(target.clone());
                self.save(db).await?;
                let target = &self.pairs[index].1;
                #[cfg(not(windows))]
                if let Some(output) = output {
                    let digest = copy_with_digest(input, output, cancel).await?;
                    let file = self
                        .flat
                        .files
                        .get_mut(target)
                        .ok_or("missing flat copy proof")?;
                    file.copy_digest = Some(digest);
                    self.save(db).await?;
                } else {
                    input.sync_all().await.map_err(|e| format!("move: {e}"))?;
                }
                #[cfg(windows)]
                {
                    let output = output.ok_or("missing flat copy handle")?;
                    let digest = copy_with_digest(input, output, cancel).await?;
                    let (handle, private_stamp, identity) = flat_io(move || {
                        let handle = open_rename_file(&private)?;
                        let stamp = FlatFileStamp::from_file(&handle)?;
                        let identity = handle_file_identity(&handle)?;
                        Ok((handle, stamp, identity))
                    })
                    .await?;
                    let file = self
                        .flat
                        .files
                        .get_mut(target)
                        .ok_or("missing flat target proof")?;
                    if !file.target.same_owner(&private_stamp) || identity.1 == 0 {
                        return Err(flat_target_changed().to_string());
                    }
                    file.windows
                        .as_mut()
                        .ok_or("missing Windows flat target proof")?
                        .publication = Some(WindowsFlatEditPublication { identity, digest });
                    // Save an independent witness before the rename can change
                    // the creation timestamp and invalidate the private stamp.
                    self.save(db).await?;
                    let target = &self.pairs[index].1;
                    let published = target.clone();
                    let stamp = flat_io(move || {
                        rename_open_file(&handle, &published, false)?;
                        // NTFS may preserve an earlier creation timestamp when
                        // a name is reused. Trust the original handle, not the
                        // timestamp saved while the file was still private.
                        let stamp = FlatFileStamp::from_file(&handle)?;
                        if !owns_file(&published, &stamp)? {
                            return Err(flat_target_changed());
                        }
                        Ok(stamp)
                    })
                    .await?;
                    let file = self
                        .flat
                        .files
                        .get_mut(target)
                        .ok_or("missing flat target proof")?;
                    if !file.target.same_owner(&stamp) {
                        file.target = stamp;
                        self.save(db).await?;
                    }
                }
                continue;
            }
            let target = &self.pairs[index].1;
            if let Some(alias) = self.aliases.get(target) {
                alias
                    .transfer(source, target, false)
                    .map_err(|e| format!("rename: {e}"))?;
                if let Some(video) = &alias.video {
                    self.raw_video = Some((
                        target.clone(),
                        video
                            .renamed(target)
                            .await
                            .map_err(|e| format!("rename: {e:#}"))?,
                    ));
                }
                continue;
            }
            let is_primary = source == &primary;
            if let Err(error) = copy_regular_tree(db, self, index, is_primary, cancel).await {
                if let Err(journal) = self.save(db).await {
                    return Err(format!("{error}; preserve rollback journal: {journal}"));
                }
                return Err(error);
            }
            self.save(db).await?;
        }
        #[cfg(feature = "bt")]
        if tracks_flat_destination {
            let (from, to) = (PathBuf::from(&self.old_dir), PathBuf::from(&self.new_dir));
            let directories = flat_io(move || {
                #[cfg(windows)]
                let _ = sync_directory;
                let directories = FlatMoveDirs::read(&from, &to)?;
                #[cfg(not(windows))]
                sync_move_destination(&to, sync_directory)?;
                verify_flat_directories(&from, &to, &directories)?;
                Ok(directories)
            })
            .await?;
            if self.flat.directories.as_ref() != Some(&directories) {
                return Err(flat_directories_changed().to_string());
            }
        }
        Ok(())
    }

    pub async fn rollback(self, db: &Db) -> Result<(), String> {
        if self.persisted.is_none() {
            // Planning, cancellation or the initial INSERT failed before publication.
            // In particular this is not authority to delete another operation's row.
            return Ok(());
        }
        self.confirm_direction(db, false).await?;
        self.restore_aliases(db).await?;
        let key = self.key();
        #[cfg(all(feature = "bt", not(windows)))]
        let sync_flat_target = !self.flat.is_empty();
        remove_regular_entries(db, &self.task_id, &self.regular, false).await?;
        for target in self.created.iter().rev() {
            if self.regular.contains_key(target) || self.aliases.contains_key(target) {
                continue;
            }
            #[cfg(feature = "bt")]
            if self.flat.files.contains_key(target) {
                continue;
            }
            require_unbound(target).await?;
        }
        #[cfg(all(feature = "bt", windows))]
        let mut flat_files = self.flat.files;
        #[cfg(feature = "bt")]
        for (source, target) in self.pairs.iter().rev() {
            #[cfg(windows)]
            let file = flat_files.remove(target);
            #[cfg(not(windows))]
            let file = self.flat.files.get(target);
            if let Some(file) = file {
                if path_claimed(db, &self.task_id, &self.new_dir, target).await? {
                    return Err("move rollback: target now belongs to another task".into());
                }
                if owned_stamp(source, &file.source).await?.as_ref() != Some(&file.source) {
                    return Err("move rollback: original flat file changed or missing".into());
                }
                if let Some(expected) = file.proof().digest {
                    let path = source.clone();
                    let stamp = file.source.clone();
                    let digest = flat_io(move || flat_move_digest(&path, &stamp)).await?;
                    if digest != expected {
                        return Err("move rollback: original flat file contents changed".into());
                    }
                }
                #[cfg(windows)]
                if let Some(windows) = file.windows {
                    let target = target.clone();
                    flat_io(move || {
                        let private = windows.sibling(&target, "copy");
                        let publication = windows.publication.as_ref();
                        // A proved private copy means the public name was not
                        // published, or an earlier rollback already retired it.
                        if !remove_windows_flat_copy(&private, &file.target, publication, None)? {
                            remove_windows_flat_copy(
                                &target,
                                &file.target,
                                publication,
                                Some(&private),
                            )?;
                        }
                        Ok(())
                    })
                    .await?;
                    continue;
                }
                if owned_stamp(target, &file.target).await?.is_some() {
                    remove_known_entry(target, false).await?;
                }
            }
        }
        #[cfg(all(feature = "bt", not(windows)))]
        if sync_flat_target {
            let (from, to) = (PathBuf::from(self.old_dir), PathBuf::from(self.new_dir));
            let directories = self.flat.directories;
            flat_io(move || {
                if let Some(directories) = &directories {
                    verify_flat_directories(&from, &to, directories)?;
                }
                sync_dir(&to)?;
                if let Some(directories) = &directories {
                    verify_flat_directories(&from, &to, directories)?;
                }
                Ok(())
            })
            .await?;
        }
        Self::release(db, key, self.persisted).await
    }

    pub async fn clean_sources(self, db: &Db) -> Result<(), String> {
        self.clean_sources_with(
            db,
            #[cfg(feature = "bt")]
            sync_dir,
        )
        .await
    }

    async fn clean_sources_with(
        self,
        db: &Db,
        #[cfg(feature = "bt")] sync_directory: SyncDir,
    ) -> Result<(), String> {
        if self.pairs.is_empty() && self.persisted.is_none() {
            return Ok(());
        }
        self.confirm_direction(db, true).await?;
        self.check_aliases(true).map_err(source_error)?;
        #[cfg(feature = "bt")]
        let mut plan = self;
        #[cfg(not(feature = "bt"))]
        let plan = self;
        #[cfg(feature = "bt")]
        if !plan.flat.is_empty() {
            for (source, target) in &plan.pairs {
                if plan.flat.files.contains_key(target)
                    && path_claimed(db, &plan.task_id, &plan.old_dir, source).await?
                {
                    return Err("move cleanup: source now belongs to another task".into());
                }
            }
            let legacy = plan.flat.directories.is_none();
            if legacy {
                plan = flat_io(move || {
                    plan.prepare_legacy_flat_cleanup(sync_directory)?;
                    Ok(plan)
                })
                .await?;
            }
            if legacy || !plan.flat.cleanup_armed {
                // Older edits did not durably commit the handoff. Persist a
                // changed record before retiring any source; this also syncs
                // the preceding task location and ownership writes.
                plan.flat.cleanup_armed = true;
                plan.save(db).await?;
            }
            #[cfg(windows)]
            let windows = plan.flat.files.values().any(|file| file.windows.is_some());
            #[cfg(not(windows))]
            let windows = false;
            if !windows {
                plan = flat_io(move || {
                    plan.clean_flat_sources(sync_directory, flat_move_digest)?;
                    Ok(plan)
                })
                .await?;
            }
            #[cfg(windows)]
            if windows {
                plan = plan.clean_windows_flat_sources(db, sync_directory).await?;
            }
        }
        for (source, target) in &plan.pairs {
            #[cfg(feature = "bt")]
            if plan.flat.files.contains_key(target) {
                continue;
            }
            if !plan.aliases.contains_key(target) && !plan.regular.contains_key(target) {
                require_unbound(source).await?;
            }
        }
        remove_regular_entries(db, &plan.task_id, &plan.regular, true).await?;
        Self::release(db, plan.key(), plan.persisted).await
    }

    #[cfg(feature = "bt")]
    fn prepare_legacy_flat_cleanup(&mut self, sync_directory: SyncDir) -> std::io::Result<()> {
        let (from, to) = (Path::new(&self.old_dir), Path::new(&self.new_dir));
        let directories = FlatMoveDirs::read(from, to)?;
        let mut source_verified = false;
        for (source, target) in &self.pairs {
            if let Some(file) = self.flat.files.get(target) {
                source_verified |= owns_file(source, &file.source)?;
                sync_owned_file(target, &file.target)?;
            }
        }
        if !source_verified {
            return Err(flat_directories_changed());
        }
        // Older publishers did not flush these names and did not record
        // which ancestors were created for the edit.
        sync_legacy_target_directories(to, sync_directory)?;
        verify_flat_directories(from, to, &directories)?;
        self.flat.directories = Some(directories);
        Ok(())
    }

    #[cfg(feature = "bt")]
    fn clean_flat_sources(
        &self,
        sync_directory: SyncDir,
        mut digest: impl FnMut(&Path, &FlatFileStamp) -> std::io::Result<String>,
    ) -> std::io::Result<()> {
        let (from, to) = (Path::new(&self.old_dir), Path::new(&self.new_dir));
        let directories = self
            .flat
            .directories
            .as_ref()
            .ok_or_else(flat_directories_changed)?;
        verify_flat_directories(from, to, directories)?;
        #[cfg(windows)]
        sync_directory(from)?;
        for (source, target) in &self.pairs {
            if let Some(file) = self.flat.files.get(target) {
                let proof = file
                    .proof()
                    .verify_from(source, target, &file.source, &mut digest)?;
                verify_flat_directories(from, to, directories)?;
                proof.verify_bindings(source, target)?;
                if proof.source.is_some() {
                    match std::fs::remove_file(source) {
                        Ok(()) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => return Err(error),
                    }
                }
            }
        }
        // An absent name after a restart does not mean an earlier unlink
        // reached stable storage. Verify and flush the original directory.
        verify_flat_directories(from, to, directories)?;
        sync_directory(from)?;
        verify_flat_directories(from, to, directories)
    }

    #[cfg(all(feature = "bt", windows))]
    async fn clean_windows_flat_sources(
        mut self,
        db: &Db,
        sync_directory: SyncDir,
    ) -> Result<Self, String> {
        for index in 0..self.pairs.len() {
            let Some(file) = self.flat.files.get(&self.pairs[index].1) else {
                continue;
            };
            let windows = file
                .windows
                .as_ref()
                .ok_or("missing flat retirement proof")?;
            if !windows.retired {
                self = flat_io(move || {
                    self.retire_windows_flat_source(index, sync_directory)?;
                    Ok(self)
                })
                .await?;
                // Record the successful namespace barrier before removing its
                // tombstone, so replay can distinguish a later absent name.
                self.save(db).await?;
            }
        }
        flat_io(move || {
            self.remove_windows_flat_tombstones()?;
            Ok(self)
        })
        .await
    }

    #[cfg(all(feature = "bt", windows))]
    fn retire_windows_flat_source(
        &mut self,
        index: usize,
        sync_directory: SyncDir,
    ) -> std::io::Result<()> {
        let (from, to) = (Path::new(&self.old_dir), Path::new(&self.new_dir));
        let directories = self
            .flat
            .directories
            .as_ref()
            .ok_or_else(flat_directories_changed)?;
        let (source, target) = &self.pairs[index];
        let file = self
            .flat
            .files
            .get_mut(target)
            .ok_or_else(flat_target_changed)?;
        verify_flat_directories(from, to, directories)?;
        let proof = file.proof().verify(source, target)?;
        let windows = file.windows.as_mut().ok_or_else(flat_directories_changed)?;
        let tombstone = windows.sibling(source, "retired");
        let reasserted = if require_local_ntfs(from).is_ok() {
            reassert_windows_flat_binding(&tombstone, source, |path, stamp| {
                let verified = if path == source {
                    proof.source.as_ref().map(|version| &version.stamp) == Some(stamp)
                } else {
                    // Renaming over a previously used name can change NTFS creation time.
                    // The pre-rename ID, metadata and copy digest prove the same source.
                    file.source.same_owner(stamp)
                        || file.source.matches_ntfs_publication(
                            path,
                            stamp,
                            windows
                                .publication
                                .as_ref()
                                .map(|proof| proof.digest.as_str()),
                        )?
                };
                verify_flat_directories(from, to, directories)?;
                proof.verify_bindings(source, target)?;
                Ok(verified)
            })?
        } else {
            None
        };
        if let Some(stamp) = reasserted {
            if !owns_file(&tombstone, &stamp)?
                || owns_file(source, &stamp)?
                || owns_file(source, &file.source)?
            {
                return Err(flat_directories_changed());
            }
            windows.tombstone = Some(stamp);
        } else {
            if owns_file(source, &file.source)? {
                return Err(flat_directories_changed());
            }
            // A missing source without a proved tombstone still needs a real
            // barrier. Do not infer durable retirement from absence alone.
            sync_directory(from)?;
        }
        verify_flat_directories(from, to, directories)?;
        windows.retired = true;
        Ok(())
    }

    #[cfg(all(feature = "bt", windows))]
    fn remove_windows_flat_tombstones(&self) -> std::io::Result<()> {
        let (from, to) = (Path::new(&self.old_dir), Path::new(&self.new_dir));
        let directories = self
            .flat
            .directories
            .as_ref()
            .ok_or_else(flat_directories_changed)?;
        verify_flat_directories(from, to, directories)?;
        for (source, target) in &self.pairs {
            let Some(file) = self.flat.files.get(target) else {
                continue;
            };
            let windows = file.windows.as_ref().ok_or_else(flat_directories_changed)?;
            let owner = windows.tombstone.as_ref().unwrap_or(&file.source);
            let tombstone = windows.sibling(source, "retired");
            let handle = if owns_file(&tombstone, owner)? {
                Some(open_rename_file(&tombstone)?)
            } else {
                None
            };
            // A durable retirement proves the source rename, not that the
            // published copy still contains the verified bytes.
            let proof = file
                .proof()
                .verify_from(&tombstone, target, owner, flat_move_digest)?;
            verify_flat_directories(from, to, directories)?;
            if owns_file(source, &file.source)? || owns_file(source, owner)? {
                return Err(flat_directories_changed());
            }
            let handle = match (handle, &proof.source) {
                (Some(handle), Some(version))
                    if FlatFileStamp::from_file(&handle)? == version.stamp =>
                {
                    Some(handle)
                }
                (None, None) => None,
                _ => return Err(flat_directories_changed()),
            };
            proof.verify_bindings(&tombstone, target)?;
            if let Some(handle) = handle {
                crate::bt_durability::delete_open_file(handle)?;
            }
        }
        verify_flat_directories(from, to, directories)
    }
}

pub(crate) async fn pending(db: &Db, id: &str) -> Result<bool, DbError> {
    Ok(db.move_prepare_pending(id) || db.get_config(&MovePlan::journal_key(id)).await?.is_some())
}

// Batch admission and background scans need the blocked IDs, not the potentially
// large member lists and digests in each journal.
pub(crate) async fn pending_ids(db: &Db) -> Result<HashSet<String>, DbError> {
    let keys =
        sqlx::query_scalar::<_, String>("SELECT key FROM config WHERE key LIKE $1 ESCAPE '\\'")
            .bind(format!("{}%", JOURNAL_PREFIX.replace('_', "\\_")))
            .fetch_all(db.pool())
            .await?;
    let mut ids = db.pending_move_prepares();
    ids.extend(
        keys.into_iter()
            .filter_map(|key| key.strip_prefix(JOURNAL_PREFIX).map(str::to_owned)),
    );
    Ok(ids)
}

pub(crate) async fn recover(db: &Db) -> Result<(), String> {
    recover_with(
        db,
        #[cfg(feature = "bt")]
        sync_dir,
    )
    .await
}

pub(crate) async fn recover_with(
    db: &Db,
    #[cfg(feature = "bt")] sync_directory: SyncDir,
) -> Result<(), String> {
    let mut first_error = None;
    for (key, raw) in db
        .list_config_with_prefix(JOURNAL_PREFIX)
        .await
        .map_err(|e| format!("move recovery: {e:#}"))?
    {
        let result: Result<(), String> = async {
            let mut plan: MovePlan =
                serde_json::from_str(&raw).map_err(|_| "invalid task relocation journal")?;
            plan.persisted = Some(raw);
            if db.move_prepare_pending(&plan.task_id) {
                return Err("move preparation unconfirmed".into());
            }
            #[cfg(not(feature = "bt"))]
            if plan.flat.is_some() {
                return Err("flat torrent relocation requires BT recovery".into());
            }
            if plan.key() != key {
                return Err("mismatched task relocation journal".into());
            }
            if !Path::new(&plan.old_dir).is_absolute() || !Path::new(&plan.new_dir).is_absolute() {
                return Err("unbound task relocation directory".into());
            }
            let task = db
                .load_task_by_id(&plan.task_id)
                .await
                .map_err(|e| format!("move recovery: {e:#}"))?
                .ok_or("move recovery: task no longer exists")?;
            let committed = task.save_dir == plan.new_dir && task.file_name == plan.new_name;
            if plan
                .owner
                .as_ref()
                .is_some_and(|owner| owner.committed != committed)
            {
                return Err("task edit direction does not match the committed location".into());
            }
            if !committed && (task.save_dir != plan.old_dir || task.file_name != plan.old_name) {
                return Err("move recovery: task no longer matches either journal location".into());
            }
            #[cfg(feature = "bt")]
            if plan.flat.cleanup_armed && !committed {
                return Err("armed task relocation has no matching committed task".into());
            }
            if committed {
                // An offline, already committed destination is not a failed
                // transaction. Keep both sides reserved; never infer a rollback.
                // Legacy or mismatched journals still fail startup.
                if let (Some(owner), Some([old, new])) = (&plan.owner, &plan.roots)
                    && task.properties.edit_id == Some(owner.operation)
                    && MoveOwner::source(&task) == owner.source
                    && new.path == Path::new(&plan.new_dir)
                    && tokio::fs::symlink_metadata(&new.path)
                        .await
                        .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
                {
                    old.check(Path::new(&plan.old_dir)).await?;
                    crate::log_warn!("[task-edit] destination offline; retaining journal {key}");
                    return Ok(());
                }
                plan.clean_sources_with(
                    db,
                    #[cfg(feature = "bt")]
                    sync_directory,
                )
                .await?;
            } else {
                // Publication may have stopped just after creating a target.
                // An unproved name must block recovery until it is resolved.
                for (_, target) in &plan.pairs {
                    // rollback preflights the whole alias group before the first undo.
                    if plan.regular.contains_key(target) || plan.aliases.contains_key(target) {
                        continue;
                    }
                    #[cfg(feature = "bt")]
                    if plan.flat.files.contains_key(target) {
                        continue;
                    }
                    require_unbound(target).await?;
                }
                plan.rollback(db).await?;
            }
            Ok(())
        }
        .await;
        if let Err(error) = result {
            crate::log_error!("[task-edit] retain journal {key}: {error}");
            first_error.get_or_insert(error);
        }
    }
    first_error.map_or(Ok(()), Err)
}

async fn open_entry(path: &Path) -> std::io::Result<Option<(tokio::fs::File, EntryStamp)>> {
    let meta = match tokio::fs::symlink_metadata(path).await {
        Ok(meta) => meta,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    if !meta.is_file() && !meta.is_dir() {
        return Err(std::io::Error::other("unsupported task file type"));
    }
    let mut options = tokio::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    #[cfg(windows)]
    options.custom_flags(
        windows_sys::Win32::Storage::FileSystem::FILE_FLAG_BACKUP_SEMANTICS
            | windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT,
    );
    let file = options.open(path).await?;
    let file = file.into_std().await;
    let stamp = EntryStamp::from_file(&file)?;
    Ok(Some((tokio::fs::File::from_std(file), stamp)))
}

async fn require_entry(path: &Path) -> std::io::Result<(tokio::fs::File, EntryStamp)> {
    open_entry(path)
        .await?
        .ok_or_else(|| std::io::ErrorKind::NotFound.into())
}

async fn require_unbound(path: &Path) -> Result<(), String> {
    match tokio::fs::symlink_metadata(path).await {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(format!("move recovery: {error}")),
        Ok(_) => Err("move recovery: journal has no ownership proof".into()),
    }
}

async fn remove_known_entry(path: &Path, directory: bool) -> Result<(), String> {
    let result = if directory {
        // Only remove a directory once its recorded children are gone.
        tokio::fs::remove_dir(path).await
    } else {
        tokio::fs::remove_file(path).await
    };
    match result {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(format!("move cleanup: {error}")),
    }
}

fn parent_dir(path: &Path) -> Result<&str, String> {
    path.parent()
        .and_then(Path::to_str)
        .ok_or_else(|| "move: invalid parent path".into())
}

async fn path_claimed(db: &Db, id: &str, dir: &str, path: &Path) -> Result<bool, String> {
    let name = crate::output::file_name(path).map_err(|e| format!("move cleanup: {e}"))?;
    Ok(db
        .list_task_ids_by_file(dir, name)
        .await
        .map_err(|e| format!("move cleanup: {e:#}"))?
        .iter()
        .any(|owner| owner != id))
}

async fn remove_regular_entries(
    db: &Db,
    task_id: &str,
    copies: &BTreeMap<PathBuf, RegularCopy>,
    committed: bool,
) -> Result<(), String> {
    // Child names sort after their parents. Remove only recorded entries.
    for (target, copy) in copies.iter().rev() {
        let (keep, keep_stamp, remove, remove_stamp) = if committed {
            (target, &copy.target, &copy.source_path, &copy.source)
        } else {
            (&copy.source_path, &copy.source, target, &copy.target)
        };
        if path_claimed(db, task_id, parent_dir(remove)?, remove).await? {
            return Err("move cleanup: path now belongs to another task".into());
        }
        let observed = open_entry(remove)
            .await
            .map_err(|e| format!("move cleanup: {e}"))?;
        let (_, retained) = require_entry(keep)
            .await
            .map_err(|error| format!("move recovery: retained copy unavailable: {error}"))?;
        if !keep_stamp.same_version(&retained) {
            return Err("move recovery: retained copy changed".into());
        }
        let expected = if committed {
            &copy.target_version
        } else {
            &copy.source_version
        };
        if let Some(expected) = expected
            && PersistentFileVersion::capture(keep)
                .await
                .map_err(|error| format!("move recovery: {error}"))?
                .as_ref()
                != Some(expected)
        {
            return Err("move recovery: retained file version changed".into());
        }
        if let Some(digest) = &copy.digest {
            verify_digest(keep, digest).await?;
        } else if !keep_stamp.directory
            && !copy.source.same_owner(&copy.target)
            && expected.is_none()
            && observed.is_some()
        {
            // A legacy cross-volume proof has no independent saved digest. Only
            // matching bytes on the two bound objects can justify discarding one.
            let digest = regular_digest(remove).await?;
            verify_digest(keep, &digest).await?;
        }
        let Some((_, observed)) = observed else {
            continue;
        };
        let installed = if committed {
            &copy.source_version
        } else {
            &copy.target_version
        };
        if !remove_stamp.same_owner(&observed)
            || (committed && !remove_stamp.same_version(&observed))
        {
            return Err("move cleanup: copy changed".into());
        }
        // Partial copies have no final stamp. Once sealed, the original handle's
        // identity alone cannot authorize deleting an in-place rewrite.
        if let Some(version) = installed {
            if let Some(digest) = &copy.digest {
                verify_digest(remove, digest).await?;
            }
            let current = PersistentFileVersion::capture(remove)
                .await
                .map_err(|error| format!("move cleanup: {error}"))?;
            if current.as_ref() != Some(version) {
                return Err("move cleanup: file version changed".into());
            }
        }
        remove_known_entry(remove, remove_stamp.directory).await?;
    }
    Ok(())
}

#[cfg(feature = "bt")]
async fn flat_io<T: Send + 'static>(
    run: impl FnOnce() -> std::io::Result<T> + Send + 'static,
) -> Result<T, String> {
    tokio::task::spawn_blocking(run)
        .await
        .map_err(|e| format!("move: {e}"))?
        .map_err(|e| format!("move: {e}"))
}

/// Persist a Move Storage destination before any journal can refer to it.
/// This does not depend on the source existing, including for empty moves.
#[cfg(feature = "bt")]
pub(crate) fn prepare_move_destination(
    to: &Path,
    #[cfg(not(windows))] sync_directory: SyncDir,
) -> std::io::Result<()> {
    #[cfg(windows)]
    {
        with_windows_move_destination(to, |_| Ok(()))
    }
    #[cfg(not(windows))]
    {
        std::fs::create_dir_all(to)?;
        sync_move_destination(to, sync_directory)
    }
}

#[cfg(all(feature = "bt", not(windows)))]
fn sync_move_destination(to: &Path, sync_directory: SyncDir) -> std::io::Result<()> {
    let resolved = to.canonicalize()?;
    // An earlier attempt may have created the entire chain before a barrier
    // failed. Existence does not establish which of the parent entries stuck.
    #[cfg(unix)]
    use std::os::unix::fs::MetadataExt as _;
    #[cfg(unix)]
    let device = resolved.metadata()?.dev();
    for dir in resolved.ancestors() {
        #[cfg(unix)]
        if dir.metadata()?.dev() != device {
            // The destination's mount root has no entry in the parent FS.
            break;
        }
        sync_directory(dir)?;
    }
    Ok(())
}

#[cfg(all(feature = "bt", windows))]
fn missing_directories(path: &Path) -> std::io::Result<usize> {
    for (missing, ancestor) in path.ancestors().enumerate() {
        match std::fs::metadata(ancestor) {
            Ok(_) => return Ok(missing),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Err(std::io::ErrorKind::NotFound.into())
}

#[cfg(all(feature = "bt", windows))]
fn with_windows_move_destination<T>(
    to: &Path,
    finish: impl FnOnce(&Path) -> std::io::Result<T>,
) -> std::io::Result<T> {
    use std::{io::ErrorKind, path::Component};

    let missing = missing_directories(to)?;
    let existing = to.ancestors().nth(missing).ok_or(ErrorKind::NotFound)?;
    let suffix = to
        .strip_prefix(existing)
        .map_err(|_| ErrorKind::InvalidInput)?;
    let mut parent = existing.canonicalize()?;
    let mut pins = Vec::with_capacity(missing + 1);
    pins.push(open_windows_flat_directory(&parent, false)?);
    // Unsupported filesystems fail closed; do not require a privileged
    // volume handle for ordinary local NTFS or create directories elsewhere.
    require_local_ntfs(&parent)?;
    for component in suffix.components() {
        let Component::Normal(name) = component else {
            return Err(ErrorKind::InvalidInput.into());
        };
        // Publish each component with its own no-clobber write-through rename.
        // An interrupted attempt can only leave a prefix published this way;
        // retrying from that prefix does not skip a deferred ancestor barrier.
        let scratch = tempfile::tempdir_in(&parent)?;
        let original = open_rename_directory(scratch.path())?;
        let identity = handle_file_identity(&original)?;
        let scratch = scratch.keep();
        parent.push(name);
        let result = rename_open_file(&original, &parent, false);
        drop(original);
        if let Err(error) = result {
            if open_windows_flat_directory(&scratch, true)
                .and_then(|dir| handle_file_identity(&dir))
                .is_ok_and(|current| current == identity)
                && let Err(cleanup) = std::fs::remove_dir(&scratch)
            {
                tracing::warn!(path = %scratch.display(), %cleanup, "could not remove unpublished move directory");
            }
            return Err(error);
        }
        let published = open_windows_flat_directory(&parent, false)?;
        if handle_file_identity(&published)? != identity {
            return Err(flat_directories_changed());
        }
        // Hold each exact ancestor binding until the complete path is proved.
        pins.push(published);
    }
    if to.canonicalize()? != parent {
        return Err(flat_directories_changed());
    }
    finish(&parent)
}

#[cfg(all(feature = "bt", windows))]
fn open_windows_flat_directory(path: &Path, share_delete: bool) -> std::io::Result<std::fs::File> {
    use std::os::windows::fs::{MetadataExt as _, OpenOptionsExt as _};
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
        FILE_LIST_DIRECTORY, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE,
    };

    let directory = std::fs::OpenOptions::new()
        .access_mode(if share_delete { 0 } else { FILE_LIST_DIRECTORY })
        .share_mode(
            FILE_SHARE_READ | FILE_SHARE_WRITE | if share_delete { FILE_SHARE_DELETE } else { 0 },
        )
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    let meta = directory.metadata()?;
    if !meta.is_dir() || meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
        return Err(std::io::ErrorKind::NotADirectory.into());
    }
    Ok(directory)
}

#[cfg(feature = "bt")]
fn sync_legacy_target_directories(path: &Path, sync_directory: SyncDir) -> std::io::Result<()> {
    let resolved = std::fs::canonicalize(path)?;
    #[cfg(unix)]
    use std::os::unix::fs::MetadataExt as _;
    #[cfg(unix)]
    let device = std::fs::metadata(&resolved)?.dev();
    for dir in resolved.ancestors() {
        #[cfg(unix)]
        if std::fs::metadata(dir)?.dev() != device {
            break;
        }
        sync_directory(dir)?;
    }
    Ok(())
}

#[cfg(feature = "bt")]
async fn read_flat_directories(from: &str, to: &str) -> Result<FlatMoveDirs, String> {
    let (from, to) = (PathBuf::from(from), PathBuf::from(to));
    flat_io(move || FlatMoveDirs::read(&from, &to)).await
}

#[cfg(feature = "bt")]
fn verify_flat_directories(from: &Path, to: &Path, expected: &FlatMoveDirs) -> std::io::Result<()> {
    if FlatMoveDirs::read(from, to)? == *expected {
        Ok(())
    } else {
        Err(flat_directories_changed())
    }
}

#[cfg(feature = "bt")]
fn flat_directories_changed() -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::NotFound,
        "flat Properties cleanup is waiting for its original storage",
    )
}

#[cfg(feature = "bt")]
fn flat_target_changed() -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        "published flat torrent target changed",
    )
}

#[cfg(all(feature = "bt", windows))]
fn pin_windows_flat_target(path: &Path) -> std::io::Result<std::fs::File> {
    use std::os::windows::fs::{MetadataExt as _, OpenOptionsExt as _};
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_READ,
    };

    let file = std::fs::OpenOptions::new()
        .read(true)
        .share_mode(FILE_SHARE_READ)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
        return Err(flat_target_changed());
    }
    Ok(file)
}

#[cfg(all(feature = "bt", windows))]
fn remove_windows_flat_copy(
    path: &Path,
    owner: &FlatFileStamp,
    publication: Option<&WindowsFlatEditPublication>,
    retire_to: Option<&Path>,
) -> std::io::Result<bool> {
    use sha2::{Digest as _, Sha256};
    use std::os::windows::fs::MetadataExt as _;
    use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;

    match std::fs::symlink_metadata(path) {
        Ok(meta) => {
            if !meta.is_file() || meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
                return Ok(false);
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    }
    let file = match open_rename_file(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    if !owner.same_owner(&FlatFileStamp::from_file(&file)?) {
        let Some(publication) = publication else {
            return Ok(false);
        };
        if handle_file_identity(&file)? != publication.identity {
            return Ok(false);
        }
        let mut digest = Sha256::new();
        std::io::copy(&mut &file, &mut digest)?;
        if hex::encode(digest.finalize()) != publication.digest {
            return Ok(false);
        }
    }
    if let Some(private) = retire_to {
        // Durably remove the public binding before dropping its journal.
        rename_open_file(&file, private, false)?;
    }
    crate::bt_durability::delete_open_file(file)?;
    Ok(true)
}

#[cfg(feature = "bt")]
fn owns_file(path: &Path, owner: &FlatFileStamp) -> std::io::Result<bool> {
    Ok(FlatFileStamp::read(path)?.is_some_and(|current| owner.same_owner(&current)))
}

#[cfg(feature = "bt")]
fn sync_owned_file(path: &Path, owner: &FlatFileStamp) -> std::io::Result<()> {
    if !std::fs::symlink_metadata(path)?.is_file() {
        return Err(flat_target_changed());
    }
    // FlushFileBuffers requires GENERIC_WRITE for a regular file on Windows.
    let file = std::fs::File::options()
        .read(true)
        .write(cfg!(windows))
        .open(path)?;
    if !owner.same_owner(&FlatFileStamp::from_file(&file)?) {
        return Err(flat_target_changed());
    }
    file.sync_all()
}

#[cfg(feature = "bt")]
async fn owned_stamp(path: &Path, owner: &FlatFileStamp) -> Result<Option<FlatFileStamp>, String> {
    let path = path.to_owned();
    let stamp = flat_io(move || FlatFileStamp::read(&path)).await?;
    Ok(stamp.filter(|stamp| owner.same_owner(stamp)))
}

#[cfg(feature = "bt")]
async fn create_flat_destination(
    source: &Path,
    target: &Path,
    force_copy: bool,
) -> Result<(FlatEditFile, tokio::fs::File, Option<tokio::fs::File>), String> {
    let (source, target) = (source.to_owned(), target.to_owned());
    flat_io(move || {
        if !std::fs::symlink_metadata(&source)?.is_file() {
            return Err(std::io::ErrorKind::InvalidData.into());
        }
        let input = std::fs::File::open(&source)?;
        let from = FlatFileStamp::from_file(&input)?;
        let linked = if cfg!(windows) || force_copy {
            false
        } else {
            match std::fs::hard_link(&source, &target) {
                Ok(()) => true,
                Err(error) if hard_link_can_copy(&error) => false,
                Err(error) => return Err(error),
            }
        };
        let (to, output) = if linked {
            let to = FlatFileStamp::read(&target)?
                .filter(|stamp| from.same_owner(stamp))
                .ok_or(std::io::ErrorKind::InvalidData)?;
            (to, None)
        } else {
            let output = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&target)?;
            let to = FlatFileStamp::from_file(&output)?;
            (to, Some(tokio::fs::File::from_std(output)))
        };
        Ok::<_, std::io::Error>((
            FlatEditFile {
                source: from,
                target: to,
                copy_digest: None,
                #[cfg(windows)]
                windows: None,
            },
            tokio::fs::File::from_std(input),
            output,
        ))
    })
    .await
}

pub(crate) fn source_error(error: std::io::Error) -> String {
    if error.kind() == std::io::ErrorKind::NotFound {
        "missing-source-file".into()
    } else {
        format!("move: {error}")
    }
}

fn hard_link_can_copy(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        std::io::ErrorKind::CrossesDevices
            | std::io::ErrorKind::Unsupported
            | std::io::ErrorKind::PermissionDenied
    )
}

async fn create_destination(
    source: &Path,
    target: &Path,
) -> Result<Option<tokio::fs::File>, String> {
    match tokio::fs::hard_link(source, target).await {
        Ok(()) => Ok(None),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            Err("target-exists".into())
        }
        Err(error) if hard_link_can_copy(&error) => create_copy_destination(target).await.map(Some),
        Err(error)
            if error.kind() == std::io::ErrorKind::NotFound
                && matches!(tokio::fs::symlink_metadata(source).await, Err(e) if e.kind() == std::io::ErrorKind::NotFound) =>
        {
            Err(source_error(error))
        }
        Err(error) => Err(format!("move: {error}")),
    }
}

async fn create_copy_destination(target: &Path) -> Result<tokio::fs::File, String> {
    match tokio::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(target)
        .await
    {
        Ok(file) => Ok(file),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            Err("target-exists".into())
        }
        Err(error) => Err(format!("move: {error}")),
    }
}

async fn regular_digest(path: &Path) -> Result<String, String> {
    use tokio::io::AsyncReadExt as _;

    let (mut file, before) = require_entry(path).await.map_err(source_error)?;
    let mut digest = Sha256::new();
    let mut buffer = vec![0; 64 * 1024];
    loop {
        let n = file.read(&mut buffer).await.map_err(source_error)?;
        if n == 0 {
            break;
        }
        digest.update(&buffer[..n]);
    }
    let (_, after) = require_entry(path).await.map_err(source_error)?;
    if !before.same_version(&after) {
        return Err("move: file changed during verification".into());
    }
    Ok(hex::encode(digest.finalize()))
}

async fn verify_digest(path: &Path, expected: &str) -> Result<(), String> {
    if regular_digest(path).await? != expected {
        return Err("move: file contents changed".into());
    }
    Ok(())
}

async fn copy_with_digest(
    mut input: tokio::fs::File,
    mut output: tokio::fs::File,
    cancel: &CancellationToken,
) -> Result<String, String> {
    use tokio::io::AsyncReadExt as _;

    let mut digest = Sha256::new();
    let mut buf = vec![0; 64 * 1024];
    let result = async {
        loop {
            if cancel.is_cancelled() {
                return Err("edit-cancelled".into());
            }
            let len = input
                .read(&mut buf)
                .await
                .map_err(|e| format!("move: {e}"))?;
            if len == 0 {
                break;
            }
            let chunk = &buf[..len];
            digest.update(chunk);
            output
                .write_all(chunk)
                .await
                .map_err(|e| format!("move: {e}"))?;
        }
        finish_copy(&input, &mut output).await
    }
    .await;
    // Settle a pending Tokio write even on cancellation or read failure.
    // Publication and rollback both reopen this leaf without write sharing.
    drop(output.into_std().await);
    result?;
    Ok(hex::encode(digest.finalize()))
}

async fn finish_copy(input: &tokio::fs::File, output: &mut tokio::fs::File) -> Result<(), String> {
    output
        .set_permissions(
            input
                .metadata()
                .await
                .map_err(|e| format!("move: {e}"))?
                .permissions(),
        )
        .await
        .map_err(|e| format!("move: {e}"))?;
    output.flush().await.map_err(|e| format!("move: {e}"))?;
    output.sync_all().await.map_err(|e| format!("move: {e}"))?;
    Ok(())
}

async fn copy_regular_tree(
    db: &Db,
    plan: &mut MovePlan,
    index: usize,
    is_primary: bool,
    cancel: &CancellationToken,
) -> Result<(), String> {
    let mut pending = vec![plan.pairs[index].clone()];
    let mut directories = Vec::new();
    let mut root = true;
    while let Some((source, target)) = pending.pop() {
        if cancel.is_cancelled() {
            return Err("edit-cancelled".into());
        }
        let is_root = std::mem::take(&mut root);
        if !is_root {
            if path_claimed(db, &plan.task_id, parent_dir(&source)?, &source).await? {
                return Err("shared-source-file".into());
            }
            if path_claimed(db, &plan.task_id, parent_dir(&target)?, &target).await? {
                return Err("target-exists".into());
            }
        }
        let (input, source_stamp) = require_entry(&source).await.map_err(source_error)?;
        let directory = source_stamp.directory;
        let video = if is_root && is_primary && !directory {
            db.dash_pair_video_checkpoint(&plan.task_id)
                .await
                .map_err(|e| format!("move: {e}"))?
                .validated(&source)
                .await
                .map_err(|e| format!("move: {e}"))?
        } else {
            None
        };
        let output = if directory {
            tokio::fs::create_dir(&target)
                .await
                .map_err(|e| format!("move: {e}"))?;
            None
        } else if video.is_some() {
            // Removing either hard link would invalidate the raw video checkpoint.
            Some(create_copy_destination(&target).await?)
        } else {
            create_destination(&source, &target).await?
        };
        plan.created.push(target.clone());
        let (published, target_stamp) = require_entry(&target)
            .await
            .map_err(|e| format!("move: {e}"))?;
        let output = if let Some(output) = output {
            let output = output.into_std().await;
            let stamp = EntryStamp::from_file(&output).map_err(|e| format!("move: {e}"))?;
            if !target_stamp.same_owner(&stamp) {
                return Err("move: target binding changed during publication".into());
            }
            Some(tokio::fs::File::from_std(output))
        } else {
            None
        };
        if !directory && output.is_none() && !source_stamp.same_version(&target_stamp) {
            return Err("move: source binding changed during publication".into());
        }
        let (input, source_version) = if output.is_some() {
            let file = input.into_std().await;
            let version = PersistentFileVersion::of(&file).map_err(source_error)?;
            (tokio::fs::File::from_std(file), Some(version))
        } else {
            (input, None)
        };
        let copy = RegularCopy {
            source_path: source.clone(),
            source: source_stamp,
            target: target_stamp,
            target_version: None,
            source_version,
            digest: None,
        };
        plan.regular.insert(target.clone(), copy);
        if output.is_some() {
            // Record ownership before the long copy so recovery can unlink
            // a partly written target while leaving its source checkpoint intact.
            plan.save(db).await?;
        }
        let copy = plan.regular.get_mut(&target).ok_or("missing copy proof")?;
        if directory {
            let permissions = input.metadata().await.map_err(source_error)?.permissions();
            directories.push((target.clone(), permissions));
            let mut entries = tokio::fs::read_dir(&source).await.map_err(source_error)?;
            while let Some(entry) = entries
                .next_entry()
                .await
                .map_err(|e| format!("move: {e}"))?
            {
                pending.push((entry.path(), target.join(entry.file_name())));
            }
        } else if let Some(output) = output {
            let digest = copy_with_digest(input, output, cancel).await?;
            let (published, observed) = require_entry(&target)
                .await
                .map_err(|e| format!("move: {e}"))?;
            if !copy.target.same_owner(&observed) || copy.source.len != observed.len {
                return Err("move: target binding changed during publication".into());
            }
            let (_, source_now) = require_entry(&source).await.map_err(source_error)?;
            if !copy.source.same_version(&source_now)
                || PersistentFileVersion::capture(&source)
                    .await
                    .map_err(source_error)?
                    != copy.source_version
            {
                return Err("move: source changed during publication".into());
            }
            let version = PersistentFileVersion::of(&published.into_std().await)
                .map_err(|error| format!("move: {error}"))?;
            verify_digest(&target, &digest).await?;
            copy.digest = Some(digest);
            if let Some(video) = video {
                let video = video
                    .relocated(&source, &target)
                    .await
                    .map_err(|error| format!("move: {error}"))?;
                if PersistentFileVersion::capture(&target)
                    .await
                    .map_err(|error| format!("move: {error}"))?
                    .as_ref()
                    != Some(&version)
                {
                    return Err("move: relocated DASH video changed during publication".into());
                }
                plan.raw_video = Some((target, video));
            }
            copy.target_version = Some(version);
            copy.target = observed;
        } else {
            #[cfg(unix)]
            published
                .sync_all()
                .await
                .map_err(|e| format!("move: {e}"))?;
            #[cfg(not(unix))]
            drop(published);
        }
    }
    for (path, permissions) in directories.into_iter().rev() {
        let (directory, observed) = require_entry(&path)
            .await
            .map_err(|e| format!("move: {e}"))?;
        if !plan.regular[&path].target.same_owner(&observed) {
            return Err("move: target directory changed during publication".into());
        }
        #[cfg(unix)]
        {
            directory
                .set_permissions(permissions)
                .await
                .map_err(|e| format!("move: {e}"))?;
            directory
                .sync_all()
                .await
                .map_err(|e| format!("move: {e}"))?;
        }
        #[cfg(not(unix))]
        tokio::fs::set_permissions(&path, permissions)
            .await
            .map_err(|e| format!("move: {e}"))?;
        #[cfg(not(unix))]
        drop(directory);
    }
    #[cfg(unix)]
    sync_regular_destination(&plan.pairs[index].1).await?;
    Ok(())
}

#[cfg(unix)]
async fn sync_regular_destination(target: &Path) -> Result<(), String> {
    let target = tokio::fs::canonicalize(target)
        .await
        .map_err(|e| format!("move: {e}"))?;
    let (_, stamp) = require_entry(&target).await.map_err(source_error)?;
    for parent in target.ancestors().skip(1) {
        let (directory, parent_stamp) = require_entry(parent).await.map_err(source_error)?;
        if stamp.identity.0 != parent_stamp.identity.0 {
            break;
        }
        directory
            .sync_all()
            .await
            .map_err(|e| format!("move: {e}"))?;
    }
    Ok(())
}

#[cfg(all(test, any(unix, windows)))]
mod regular_tests {
    use super::{Db, MovePlan, recover};
    use crate::file_exists::ExistsDecision;
    use crate::task_edit::PreparedEdit;
    use std::path::Path;
    use tokio_util::sync::CancellationToken;

    fn move_fixture(root: &Path, name: &str) -> std::io::Result<MovePlan> {
        let from = root.join("from");
        let to = root.join("to");
        std::fs::create_dir(&from)?;
        Ok(MovePlan {
            task_id: "ordinary-move".into(),
            old_dir: from.to_string_lossy().into_owned(),
            new_dir: to.to_string_lossy().into_owned(),
            old_name: name.into(),
            new_name: name.into(),
            pairs: vec![(from.join(name), to.join(name))],
            ..MovePlan::default()
        })
    }

    async fn edit_for_move(
        db: &Db,
        plan: &MovePlan,
    ) -> Result<PreparedEdit, Box<dyn std::error::Error>> {
        let original = db
            .load_task_by_id(&plan.task_id)
            .await?
            .ok_or("missing move fixture")?;
        let mut updated = original.clone();
        updated.save_dir.clone_from(&plan.new_dir);
        updated.file_name.clone_from(&plan.new_name);
        Ok(PreparedEdit {
            fence: crate::task_edit::EditFence::load(db, &original, true).await?,
            original,
            updated,
            cookies: String::new(),
            headers: Default::default(),
            profile: None,
            context_changed: false,
            reconnect: false,
            relocate: true,
        })
    }

    async fn alias_fixture(root: &Path) -> Result<(Db, MovePlan), Box<dyn std::error::Error>> {
        let mut plan = move_fixture(root, "Video.mp4")?;
        plan.new_dir.clone_from(&plan.old_dir);
        plan.new_name = "video.mp4".into();
        let source = plan.pairs[0].0.clone();
        let target = source.with_file_name(&plan.new_name);
        plan.pairs[0].1.clone_from(&target);
        std::fs::write(&source, b"raw video")?;
        let db = Db::connect("sqlite::memory:").await?;
        db.seed_builtin_queues().await?;
        db.insert_task(
            &plan.task_id,
            "https://example.com/video.mp4",
            &plan.old_name,
            &plan.old_dir,
            1,
            9,
            "",
            crate::model::MAIN_QUEUE_ID,
            "",
            2,
        )
        .await?;
        let mut edit = edit_for_move(&db, &plan).await?;
        edit.updated.properties.edit_id = Some([1; 16]);
        plan.owner = super::MoveOwner::new(&edit.original, &edit.updated);
        plan.bind_inputs().await?;
        if target.try_exists()? {
            plan.bind_rename(vec![true]).await?;
        } else {
            // Exercise the same persisted layouts on case-sensitive CI volumes.
            plan.aliases.insert(
                target.clone(),
                super::AliasMove {
                    temporary: source.with_file_name(format!(".fdrename-{}", uuid::Uuid::new_v4())),
                    version: super::delivery::inspect(&source)?.ok_or("missing alias source")?,
                    parent: super::delivery::parents(&source, &target)?[0],
                    video: None,
                },
            );
        }
        Ok((db, plan))
    }

    #[tokio::test]
    async fn alias_recovery_restores_each_interrupted_hop_and_checkpoint_twice() {
        for hops in 0..=3 {
            let root = tempfile::tempdir().unwrap();
            let (db, mut plan) = alias_fixture(root.path()).await.unwrap();
            let (source, target) = plan.pairs[0].clone();
            db.record_dash_pair_video_output(&plan.task_id, &source, 9, "")
                .await
                .unwrap();
            let alias = plan.aliases.get_mut(&target).unwrap();
            alias.video = db
                .dash_pair_video_checkpoint(&plan.task_id)
                .await
                .unwrap()
                .validated(&source)
                .await
                .unwrap();
            assert!(alias.video.is_some());
            let temporary = alias.temporary.clone();
            plan.prepare(&db, super::Preparation::LegacyFixture)
                .await
                .unwrap();
            // The third hop interrupts the inverse transfer.
            for (from, to) in [
                (&source, &temporary),
                (&temporary, &target),
                (&target, &temporary),
            ]
            .into_iter()
            .take(hops)
            {
                std::fs::rename(from, to).unwrap();
            }
            for _ in 0..2 {
                recover(&db).await.unwrap();
                let entries = std::fs::read_dir(&plan.old_dir)
                    .unwrap()
                    .map(|entry| entry.unwrap().path())
                    .collect::<Vec<_>>();
                assert_eq!(entries, std::slice::from_ref(&source));
                assert_eq!(std::fs::read(&source).unwrap(), b"raw video");
                assert_eq!(
                    db.validated_pair_video_bytes(&plan.task_id, &source)
                        .await
                        .unwrap(),
                    Some(9)
                );
                assert_eq!(db.get_config(&plan.key()).await.unwrap(), None);
            }
        }
    }

    #[tokio::test]
    async fn alias_recovery_rejects_changed_parent_even_with_the_original_file() {
        let root = tempfile::tempdir().unwrap();
        let (db, mut plan) = alias_fixture(root.path()).await.unwrap();
        let (source, target) = plan.pairs[0].clone();
        let temporary = plan.aliases[&target].temporary.clone();
        plan.prepare(&db, super::Preparation::LegacyFixture)
            .await
            .unwrap();
        let displaced = root.path().join("displaced");
        std::fs::rename(&plan.old_dir, &displaced).unwrap();
        std::fs::create_dir(&plan.old_dir).unwrap();
        std::fs::rename(displaced.join(&plan.old_name), &temporary).unwrap();
        assert!(recover(&db).await.is_err());
        assert_eq!(std::fs::read(&temporary).unwrap(), b"raw video");
        assert!(!source.try_exists().unwrap());
        assert_eq!(db.get_config(&plan.key()).await.unwrap(), plan.persisted);
    }

    #[tokio::test]
    async fn alias_recovery_rejects_competing_entries_and_unproved_ordinary_targets() {
        for conflict in ["temporary", "public", "replacement", "ordinary"] {
            let root = tempfile::tempdir().unwrap();
            let (db, mut plan) = alias_fixture(root.path()).await.unwrap();
            let (source, target) = plan.pairs[0].clone();
            let temporary = plan.aliases[&target].temporary.clone();
            let ordinary = source.with_file_name("other.bin");
            if conflict == "ordinary" {
                let other = source.with_file_name("original.bin");
                std::fs::write(&other, b"original").unwrap();
                plan.pairs.push((other, ordinary.clone()));
            }
            plan.prepare(&db, super::Preparation::LegacyFixture)
                .await
                .unwrap();
            std::fs::rename(&source, &temporary).unwrap();
            let (owned, foreign) = match conflict {
                "temporary" => {
                    std::fs::rename(&temporary, &target).unwrap();
                    (&target, &temporary)
                }
                "public" => (&temporary, &target),
                "replacement" => {
                    std::fs::rename(&temporary, &ordinary).unwrap();
                    (&ordinary, &target)
                }
                _ => (&temporary, &ordinary),
            };
            std::fs::write(foreign, b"foreign").unwrap();
            for _ in 0..2 {
                assert!(recover(&db).await.is_err());
                assert_eq!(std::fs::read(owned).unwrap(), b"raw video");
                assert_eq!(std::fs::read(foreign).unwrap(), b"foreign");
                assert_eq!(db.get_config(&plan.key()).await.unwrap(), plan.persisted);
            }
        }
    }

    #[tokio::test]
    async fn task_edit_registers_only_the_partial_it_published() {
        for publish_partial in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let mut plan = move_fixture(root.path(), "download.bin").unwrap();
            let old_partial = format!("download (1).bin{}", crate::downloader::TEMP_EXT);
            let new_partial = format!("renamed.bin{}", crate::downloader::TEMP_EXT);
            plan.new_name = "renamed.bin".into();
            plan.pairs.clear();
            if publish_partial {
                let source = Path::new(&plan.old_dir).join(&old_partial);
                std::fs::write(&source, b"partial").unwrap();
                plan.pairs
                    .push((source, Path::new(&plan.new_dir).join(&new_partial)));
            } else {
                std::fs::create_dir(&plan.new_dir).unwrap();
                std::fs::write(Path::new(&plan.new_dir).join(&old_partial), b"foreign").unwrap();
            }
            let db = Db::connect("sqlite::memory:").await.unwrap();
            db.seed_builtin_queues().await.unwrap();
            db.insert_task(
                &plan.task_id,
                "https://example.com/download.bin",
                &plan.old_name,
                &plan.old_dir,
                1,
                7,
                "",
                crate::model::MAIN_QUEUE_ID,
                "",
                2,
            )
            .await
            .unwrap();
            sqlx::query("UPDATE tasks SET http_partial_name = $1 WHERE id = $2")
                .bind(&old_partial)
                .bind(&plan.task_id)
                .execute(db.pool())
                .await
                .unwrap();
            db.record_http_resume_identity(&plan.task_id, "!", false)
                .await
                .unwrap();
            db.insert_segments(&plan.task_id, &[(0, 0, 9)])
                .await
                .unwrap();
            db.update_segment_progress(&plan.task_id, 0, 7)
                .await
                .unwrap();
            let edit = edit_for_move(&db, &plan).await.unwrap();
            plan.publish(&db, &CancellationToken::new()).await.unwrap();
            db.commit_task_edit(&edit, Some(&mut plan)).await.unwrap();
            let stored = db.load_cleanup_task(&plan.task_id).await.unwrap().unwrap();
            assert_eq!(stored.save_dir, plan.new_dir);
            if publish_partial {
                assert_eq!(stored.http_partial_name, new_partial);
                assert_eq!(db.http_resume_identity(&plan.task_id).await.unwrap(), "!");
                let segments = db.load_segments(&plan.task_id).await.unwrap();
                assert_eq!(segments[0].downloaded_bytes, 7);
                assert_eq!(
                    std::fs::read(Path::new(&plan.new_dir).join(new_partial)).unwrap(),
                    b"partial",
                );
            } else {
                assert!(stored.http_partial_name.is_empty());
                assert!(
                    db.http_resume_identity(&plan.task_id)
                        .await
                        .unwrap()
                        .is_empty()
                );
                assert!(db.load_segments(&plan.task_id).await.unwrap().is_empty());
                assert_eq!(
                    std::fs::read(Path::new(&plan.new_dir).join(old_partial)).unwrap(),
                    b"foreign",
                );
            }
        }
    }

    #[tokio::test]
    async fn raw_video_checkpoint_survives_relocation_recovery() {
        for (committed, rewrite_target) in [(false, false), (true, false), (false, true)] {
            let root = tempfile::tempdir().unwrap();
            let mut plan = move_fixture(root.path(), "video.mp4").unwrap();
            let (source, target) = plan.pairs[0].clone();
            std::fs::write(&source, b"raw video").unwrap();
            let db = Db::connect("sqlite::memory:").await.unwrap();
            db.seed_builtin_queues().await.unwrap();
            db.insert_task(
                &plan.task_id,
                "https://example.com/video.mp4",
                &plan.old_name,
                &plan.old_dir,
                1,
                9,
                "",
                crate::model::MAIN_QUEUE_ID,
                "",
                2,
            )
            .await
            .unwrap();
            db.record_dash_pair_video_output(&plan.task_id, &source, 9, "")
                .await
                .unwrap();
            let edit = edit_for_move(&db, &plan).await.unwrap();
            plan.publish(&db, &CancellationToken::new()).await.unwrap();
            if committed {
                db.commit_task_edit(&edit, Some(&mut plan)).await.unwrap();
            }
            let key = plan.key();
            drop(plan);
            if rewrite_target {
                let pending = db.get_config(&key).await.unwrap().unwrap();
                let (_, before) = super::require_entry(&target).await.unwrap();
                std::fs::write(&target, b"new video").unwrap();
                let (_, after) = super::require_entry(&target).await.unwrap();
                assert!(before.same_owner(&after));
                assert!(recover(&db).await.is_err());
                assert_eq!(std::fs::read(&target).unwrap(), b"new video");
                assert_eq!(std::fs::read(&source).unwrap(), b"raw video");
                assert_eq!(db.get_config(&key).await.unwrap(), Some(pending));
                continue;
            }
            recover(&db).await.unwrap();

            let (kept, removed) = if committed {
                (target, source)
            } else {
                (source, target)
            };
            assert_eq!(std::fs::read(&kept).unwrap(), b"raw video");
            assert!(!removed.exists());
            assert_eq!(
                db.validated_pair_video_bytes(&edit.original.task_id, &kept)
                    .await
                    .unwrap(),
                Some(9),
            );
            assert_eq!(db.get_config(&key).await.unwrap(), None);
        }
    }

    #[tokio::test]
    async fn task_edit_refuses_a_source_reused_after_planning() {
        let root = tempfile::tempdir().unwrap();
        let mut plan = move_fixture(root.path(), "data.bin").unwrap();
        let (source, target) = plan.pairs[0].clone();
        std::fs::write(&source, b"retained").unwrap();
        let db = Db::connect("sqlite::memory:").await.unwrap();
        db.seed_builtin_queues().await.unwrap();
        db.insert_task(
            "reuse",
            "https://example.com/data.bin",
            &plan.old_name,
            &plan.old_dir,
            1,
            8,
            "",
            crate::model::MAIN_QUEUE_ID,
            "",
            3,
        )
        .await
        .unwrap();
        db.set_exists_decision("reuse", ExistsDecision::Reuse.as_db())
            .await
            .unwrap();

        assert_eq!(
            plan.publish(&db, &CancellationToken::new()).await,
            Err("shared-source-file".into()),
        );
        assert_eq!(std::fs::read(source).unwrap(), b"retained");
        assert!(!target.exists());
        assert_eq!(db.get_config(&plan.key()).await.unwrap(), None);
    }

    #[tokio::test]
    async fn old_rollback_cannot_remove_the_next_journal_or_its_target() {
        let root = tempfile::tempdir().unwrap();
        let mut plan = move_fixture(root.path(), "file.bin").unwrap();
        let (source, target) = plan.pairs[0].clone();
        std::fs::write(&source, b"contents").unwrap();
        let db = Db::connect("sqlite::memory:").await.unwrap();
        plan.publish(&db, &CancellationToken::new()).await.unwrap();
        let key = plan.key();
        db.set_config(&key, "successor").await.unwrap();
        assert!(plan.rollback(&db).await.is_err());
        assert_eq!(
            db.get_config(&key).await.unwrap().as_deref(),
            Some("successor")
        );
        assert_eq!(std::fs::read(&target).unwrap(), b"contents");
        assert_eq!(std::fs::read(&source).unwrap(), b"contents");
    }

    #[tokio::test]
    async fn concurrent_prepare_cannot_replace_or_release_an_existing_journal() {
        let root = tempfile::tempdir().unwrap();
        let mut plan = move_fixture(root.path(), "file.bin").unwrap();
        let (source, target) = plan.pairs[0].clone();
        std::fs::write(&source, b"contents").unwrap();
        let db = Db::connect("sqlite::memory:").await.unwrap();
        let key = plan.key();
        db.set_config(&key, "first").await.unwrap();
        assert_eq!(
            plan.publish(&db, &CancellationToken::new()).await,
            Err("edit-conflict".into())
        );
        plan.rollback(&db).await.unwrap();
        assert_eq!(db.get_config(&key).await.unwrap().as_deref(), Some("first"));
        assert!(!target.exists());
    }

    #[tokio::test]
    async fn ordinary_move_recovery_preserves_the_last_copy() {
        for committed in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let mut plan = move_fixture(root.path(), "data.bin").unwrap();
            let (source, target) = plan.pairs[0].clone();
            std::fs::write(&source, b"download").unwrap();
            let db = Db::connect("sqlite::memory:").await.unwrap();
            db.seed_builtin_queues().await.unwrap();
            let stored_dir = if committed {
                &plan.new_dir
            } else {
                &plan.old_dir
            };
            db.insert_task(
                &plan.task_id,
                "https://example.com/data.bin",
                &plan.old_name,
                stored_dir,
                1,
                8,
                "",
                crate::model::MAIN_QUEUE_ID,
                "",
                3,
            )
            .await
            .unwrap();
            plan.publish(&db, &CancellationToken::new()).await.unwrap();
            let key = plan.key();
            drop(plan);
            let retained = if committed {
                std::fs::remove_file(target).unwrap();
                source
            } else {
                std::fs::remove_file(source).unwrap();
                target
            };
            assert!(recover(&db).await.is_err());
            assert_eq!(std::fs::read(retained).unwrap(), b"download");
            assert!(db.get_config(&key).await.unwrap().is_some());
        }
    }

    #[cfg(feature = "bt")]
    #[tokio::test]
    async fn torrent_tree_cleanup_keeps_files_added_after_publication() {
        let root = tempfile::tempdir().unwrap();
        let mut plan = move_fixture(root.path(), "torrent").unwrap();
        let (source, target) = plan.pairs[0].clone();
        std::fs::create_dir(&source).unwrap();
        std::fs::write(source.join("payload.bin"), b"torrent").unwrap();
        let db = Db::connect("sqlite::memory:").await.unwrap();
        plan.publish(&db, &CancellationToken::new()).await.unwrap();
        let unrelated = source.join("other.bin");
        std::fs::write(&unrelated, b"other download").unwrap();
        assert!(plan.clean_sources(&db).await.is_err());
        assert_eq!(std::fs::read(unrelated).unwrap(), b"other download");
        assert_eq!(
            std::fs::read(target.join("payload.bin")).unwrap(),
            b"torrent"
        );
    }
}

#[cfg(all(test, feature = "bt", any(unix, windows)))]
mod tests {
    #[cfg(windows)]
    use super::recover;
    use super::{FlatEditCopies, FlatFileStamp, MovePlan, sync_dir};
    #[cfg(unix)]
    use super::{flat_move_digest, flat_target_changed};
    use crate::db::Db;
    use std::{collections::HashSet, path::Path};
    use tokio_util::sync::CancellationToken;

    const CONTENTS: &[u8] = b"original";
    const CHANGED: &[u8] = b"modified";

    #[test]
    fn alias_rollback_after_interrupted_first_hop_preserves_competitors() -> std::io::Result<()> {
        use super::{AliasMove, delivery};
        let dir = tempfile::tempdir()?;
        let old = dir.path().join("original");
        let new = dir.path().join("renamed");
        std::fs::write(&old, CONTENTS)?;
        let plan = AliasMove {
            temporary: dir.path().join("intermediate"),
            version: delivery::inspect(&old)?.unwrap(),
            parent: delivery::parents(&old, &new)?[0],
            video: None,
        };
        std::fs::write(&new, CHANGED)?;
        assert!(plan.transfer(&old, &new, false).is_err());
        assert_eq!(std::fs::read(&new)?, CHANGED);
        assert_eq!(std::fs::read(&plan.temporary)?, CONTENTS);
        std::fs::remove_file(&new)?;
        std::fs::write(&old, CHANGED)?;
        assert!(plan.transfer(&new, &old, true).is_err());
        assert_eq!(std::fs::read(&old)?, CHANGED);
        assert_eq!(std::fs::read(&plan.temporary)?, CONTENTS);
        std::fs::remove_file(&old)?;
        plan.transfer(&new, &old, true)?;
        plan.transfer(&new, &old, true)?;
        assert_eq!(std::fs::read(&old)?, CONTENTS);
        assert!(!plan.temporary.try_exists()?);
        Ok(())
    }

    async fn publish_flat_copy(root: &Path) -> Result<(Db, MovePlan), Box<dyn std::error::Error>> {
        let from = root.join("from");
        let to = root.join("to");
        std::fs::create_dir(&from)?;
        let name = "file.bin";
        let source = from.join(name);
        std::fs::write(&source, CONTENTS)?;
        let mut plan = MovePlan {
            task_id: "flat-copy-proof".into(),
            old_dir: from.to_str().ok_or("non-UTF-8 source")?.into(),
            old_name: name.into(),
            new_dir: to.to_str().ok_or("non-UTF-8 destination")?.into(),
            new_name: name.into(),
            pairs: vec![(source, to.join(name))],
            flat: FlatEditCopies::new(HashSet::from([name.into()])),
            ..Default::default()
        };
        let db = Db::connect("sqlite::memory:").await?;
        plan.publish_with(
            &db,
            super::Preparation::LegacyFixture,
            &CancellationToken::new(),
            true,
            sync_dir,
        )
        .await?;
        Ok((db, plan))
    }

    #[tokio::test]
    async fn flat_copy_rollback_keeps_target_when_source_disappears() {
        let root = tempfile::tempdir().unwrap();
        let (db, plan) = publish_flat_copy(root.path()).await.unwrap();
        let (source, target) = plan.pairs[0].clone();
        let key = plan.key();
        std::fs::remove_file(source).unwrap();

        assert!(plan.rollback(&db).await.is_err());
        assert_eq!(std::fs::read(target).unwrap(), CONTENTS);
        assert!(db.get_config(&key).await.unwrap().is_some());
    }

    fn change_contents_preserving_stamp(path: &Path, contents: &[u8]) -> std::io::Result<()> {
        let before = FlatFileStamp::read(path)?.ok_or(std::io::ErrorKind::NotFound)?;
        let modified = path.metadata()?.modified()?;
        std::fs::write(path, contents)?;
        std::fs::File::options()
            .write(true)
            .open(path)?
            .set_modified(modified)?;
        assert!(FlatFileStamp::read(path)?.as_ref() == Some(&before));
        Ok(())
    }

    #[tokio::test]
    async fn flat_rollback_retains_the_only_good_copy_after_same_stamp_source_write() {
        let root = tempfile::tempdir().unwrap();
        let (db, plan) = publish_flat_copy(root.path()).await.unwrap();
        let (source, target) = plan.pairs[0].clone();
        let key = plan.key();
        change_contents_preserving_stamp(&source, CHANGED).unwrap();
        assert!(plan.rollback(&db).await.is_err());
        assert_eq!(std::fs::read(target).unwrap(), CONTENTS);
        assert_eq!(std::fs::read(source).unwrap(), CHANGED);
        assert!(db.get_config(&key).await.unwrap().is_some());
    }
    #[cfg(unix)]
    #[tokio::test]
    async fn flat_copy_cleanup_rejects_target_write_during_source_hash() {
        let root = tempfile::tempdir().unwrap();
        let (_, plan) = publish_flat_copy(root.path()).await.unwrap();
        let (source, target) = &plan.pairs[0];
        let error = plan
            .clean_flat_sources(sync_dir, |path, stamp| {
                if path == source {
                    change_contents_preserving_stamp(target, CHANGED)?;
                }
                flat_move_digest(path, stamp)
            })
            .unwrap_err();
        assert_eq!(error.to_string(), flat_target_changed().to_string());
        assert_eq!(std::fs::read(source).unwrap(), CONTENTS);
        assert_eq!(std::fs::read(target).unwrap(), CHANGED);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn flat_copy_cleanup_rejects_rebound_target_after_hash() {
        let root = tempfile::tempdir().unwrap();
        let (_, plan) = publish_flat_copy(root.path()).await.unwrap();
        let (source, target) = &plan.pairs[0];
        let error = plan
            .clean_flat_sources(sync_dir, |path, stamp| {
                let digest = flat_move_digest(path, stamp)?;
                if path == target {
                    std::fs::rename(target, target.with_extension("parked"))?;
                    std::fs::write(target, CONTENTS)?;
                }
                Ok(digest)
            })
            .unwrap_err();
        assert_eq!(error.to_string(), flat_target_changed().to_string());
        assert_eq!(std::fs::read(source).unwrap(), CONTENTS);
        assert_eq!(std::fs::read(target).unwrap(), CONTENTS);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn flat_copy_cleanup_preserves_new_source_version_after_hash() {
        let root = tempfile::tempdir().unwrap();
        let (_, plan) = publish_flat_copy(root.path()).await.unwrap();
        let (source, target) = &plan.pairs[0];
        let new_source = b"updated original";
        let error = plan
            .clean_flat_sources(sync_dir, |path, stamp| {
                let digest = flat_move_digest(path, stamp)?;
                if path == target {
                    std::fs::write(source, new_source)?;
                }
                Ok(digest)
            })
            .unwrap_err();
        assert_eq!(error.to_string(), flat_target_changed().to_string());
        assert_eq!(std::fs::read(source).unwrap(), new_source);
        assert_eq!(std::fs::read(target).unwrap(), CONTENTS);
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn flat_copy_recovery_preserves_retired_source_until_target_digest_matches() {
        let root = tempfile::tempdir().unwrap();
        let (db, mut plan) = publish_flat_copy(root.path()).await.unwrap();
        db.seed_builtin_queues().await.unwrap();
        db.insert_task(
            &plan.task_id,
            "torrent-file://fixture.torrent",
            &plan.new_name,
            &plan.new_dir,
            1,
            CONTENTS.len() as i64,
            "",
            crate::model::MAIN_QUEUE_ID,
            "",
            0,
        )
        .await
        .unwrap();
        plan.flat.cleanup_armed = true;
        plan.retire_windows_flat_source(0, sync_dir).unwrap();
        plan.save(&db).await.unwrap();

        let (source, target) = &plan.pairs[0];
        let windows = plan.flat.files[target].windows.as_ref().unwrap();
        let tombstone = windows.sibling(source, "retired");
        assert!(!source.exists());
        assert_eq!(std::fs::read(&tombstone).unwrap(), CONTENTS);
        change_contents_preserving_stamp(target, CHANGED).unwrap();
        assert!(recover(&db).await.is_err());
        assert_eq!(std::fs::read(&tombstone).unwrap(), CONTENTS);
        assert!(db.get_config(&plan.key()).await.unwrap().is_some());

        std::fs::write(target, CONTENTS).unwrap();
        recover(&db).await.unwrap();
        assert!(!tombstone.exists());
        assert_eq!(std::fs::read(target).unwrap(), CONTENTS);
        assert!(db.get_config(&plan.key()).await.unwrap().is_none());
    }
}
