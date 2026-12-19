//! A clear receipt or a stopped download's deletion plan describes the original
//! objects. Neither authorizes reacquiring the current occupants of their names.
use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};

use fluxdown_storage_guard::{identity, open_directory, open_regular, verify_lock};
use futures_util::FutureExt;
use serde::{Deserialize, Serialize};
use tokio::time::Instant;

use super::content_reuse::ReusePublication;
use super::removal::{ClearAuthority, ClearPlan, LocalAuthority, Session, session};
use super::{Db, DbError, DownloadManager, cleanup_base_name, is_bt_url, is_safe_file_name};
use crate::db::{ClearLayout, ClearTransition, EngineWriteGuard};
use crate::downloader::DownloadError;
use crate::file_hash::PersistentFileVersion;
use uuid::Uuid;

fn ineligible() -> DownloadError {
    DownloadError::Other("Task output is not eligible for cleanup".into())
}

fn changed() -> io::Error {
    io::Error::other("output set changed or is protected")
}

fn check_time(deadline: Instant) -> io::Result<()> {
    if Instant::now() >= deadline {
        return Err(io::ErrorKind::TimedOut.into());
    }
    Ok(())
}

// The coordinator alone keeps `caller` live. A timed-out syscall keeps the
// publication gate and its slot until it returns, but cannot issue another.
#[derive(Clone)]
pub(crate) struct Window {
    pub(super) deadline: Instant,
    caller: Weak<()>,
    pub(super) authorized: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
    _publication: Arc<tokio::sync::OwnedMutexGuard<()>>,
}

impl Window {
    pub(crate) fn new(
        deadline: Instant,
        caller: &Arc<()>,
        publication: tokio::sync::OwnedMutexGuard<()>,
    ) -> Self {
        Self {
            deadline,
            caller: Arc::downgrade(caller),
            authorized: None,
            _publication: Arc::new(publication),
        }
    }

    pub(crate) fn check(&self) -> io::Result<()> {
        check_time(self.deadline)?;
        if self.authorized.as_ref().is_some_and(|live| !live()) {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        if self.caller.strong_count() == 0 {
            return Err(io::ErrorKind::Interrupted.into());
        }
        Ok(())
    }

    pub(super) async fn until<T>(&self, action: impl Future<Output = T>) -> io::Result<T> {
        self.check()?;
        let result = tokio::time::timeout_at(self.deadline, action)
            .await
            .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?;
        self.check()?;
        Ok(result)
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Target {
    path: PathBuf,
    parents: Vec<(u64, u64)>,
    version: PersistentFileVersion,
}

struct Residual {
    operation: String,
    path: PathBuf,
    proof: Option<(Vec<(u64, u64)>, PersistentFileVersion)>,
    pending: bool,
    retained: bool,
}

#[derive(Default)]
pub(crate) struct Residuals(Arc<Vec<Residual>>);

impl Residuals {
    pub(crate) async fn load(db: &Db) -> Result<Self, DbError> {
        let rows = sqlx::query_as::<_, (String, String, String, String, String, i64)>(
            "SELECT operation_id,save_dir,name,evidence,phase,revision FROM shared_cleanup_members m WHERE phase IN ('pending','in_flight','retained','stopped_unknown')
             AND NOT EXISTS (SELECT 1 FROM removal_observations o WHERE o.member_id=m.member_id)",
        ).fetch_all(db.pool()).await?;
        let mut members = Vec::with_capacity(rows.len());
        for (operation, dir, name, evidence, phase, revision) in rows {
            let path = super::protected_reference(&dir, &name)
                .ok_or_else(|| DbError::InvalidConfig("invalid residual scope".into()))?;
            let captured: Option<(Target, bool, super::ClaimEvidence)> =
                serde_json::from_str(&evidence).map_err(io::Error::other)?;
            let proof = if let Some((target, _, _)) = captured {
                if target.path != path {
                    return Err(DbError::InvalidConfig("residual scope changed".into()));
                }
                Some((target.parents, target.version))
            } else {
                None
            };
            members.push(Residual {
                operation,
                path,
                proof,
                pending: phase == "pending" && revision == 0,
                retained: phase == "retained",
            });
        }
        let steps = sqlx::query_as::<_, (String, String, String)>(
            "SELECT s.operation_id,s.evidence,s.phase FROM removal_steps s JOIN removal_plans p
             ON p.task_id=s.task_id AND p.operation_id=s.operation_id",
        )
        .fetch_all(db.pool())
        .await?;
        for (operation, evidence, phase) in steps {
            let target: Target = serde_json::from_str(&evidence).map_err(io::Error::other)?;
            members.push(Residual {
                operation,
                path: target.path,
                proof: Some((target.parents, target.version)),
                pending: phase == "pending",
                retained: false,
            });
        }
        Ok(Self(Arc::new(members)))
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(super) async fn conflicts(
        &self,
        path: &Path,
        own: Option<(&str, &Target)>,
    ) -> io::Result<bool> {
        self.conflicts_except(path, own, false).await
    }

    pub(super) async fn handback_conflicts(
        &self,
        operation: &str,
        target: &Target,
    ) -> io::Result<bool> {
        self.conflicts_except(target.path(), Some((operation, target)), true)
            .await
    }

    async fn conflicts_except(
        &self,
        path: &Path,
        own: Option<(&str, &Target)>,
        returning: bool,
    ) -> io::Result<bool> {
        use super::content_reuse::protection::Scope;
        if self.is_empty() {
            return Ok(own.is_some());
        }
        let members = self.0.clone();
        let path = path.to_owned();
        let exempt = if let Some((operation, target)) = own {
            let Some(index) = members.iter().position(|member| {
                (if returning {
                    member.retained
                } else {
                    member.pending
                }) && member.operation == operation
                    && member.path == path
                    && target.path == path
                    && member.proof.as_ref().is_some_and(|(parents, version)| {
                        parents == &target.parents && version == &target.version
                    })
            }) else {
                return Ok(true);
            };
            Some(index)
        } else {
            None
        };
        tokio::task::spawn_blocking(move || {
            let scope = Scope::read(&path)?;
            let identity = match fs::metadata(&path) {
                Ok(meta) => crate::file_hash::file_identity(&path, &meta, false)?,
                Err(error) if error.kind() == io::ErrorKind::NotFound => None,
                Err(error) => return Err(error),
            };
            for (index, member) in members.iter().enumerate() {
                if Some(index) == exempt {
                    continue;
                }
                let original = member.proof.as_ref().map(|(_, version)| match *version {
                    PersistentFileVersion::Unix { device, inode, .. } => (device, inode),
                    PersistentFileVersion::Windows {
                        identity: (volume, high, low),
                        ..
                    } => (u64::from(volume), (u64::from(high) << 32) | u64::from(low)),
                });
                if identity.is_some() && identity == original
                    || scope.overlaps(&Scope::read(&member.path)?)
                {
                    return Ok(true);
                }
            }
            Ok(false)
        })
        .await
        .map_err(io::Error::other)?
    }
}

impl Target {
    // Capture before waiting for a disk slot or erasing any database rows.
    // Absence at this point never produces a ticket for a later arrival.
    pub(super) async fn capture(path: PathBuf, window: &Window) -> io::Result<Option<Self>> {
        Self::capture_bound(path, window, None).await
    }

    pub(super) async fn capture_bound(
        path: PathBuf,
        window: &Window,
        claim: Option<&super::ChecksumClaim>,
    ) -> io::Result<Option<Self>> {
        let retained = match claim {
            None => None,
            Some(claim) => {
                let claim = claim.lock().unwrap_or_else(|error| error.into_inner());
                match &*claim {
                    super::ChecksumPartial::Retained {
                        path: saved, file, ..
                    } if saved == &path => Some(file.clone()),
                    _ => return Err(changed()),
                }
            }
        };
        let window = window.clone();
        tokio::task::spawn_blocking(move || {
            window.check()?;
            let original = match bound_version(&path, retained.as_deref()) {
                Ok(Some(original)) => original,
                Ok(None) => return Ok(None),
                Err(error) if super::path_is_absent(&error) => return Ok(None),
                Err(error) => return Err(error),
            };
            let parents = parents(path.parent().ok_or_else(changed)?)?;
            window.check()?;
            Ok(Some(Self {
                path,
                parents,
                version: original,
            }))
        })
        .await
        .map_err(io::Error::other)?
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    pub(super) async fn absent_under_original_parent(
        self,
        db: &Db,
        window: &Window,
    ) -> io::Result<bool> {
        let owner = db.cleanup_owner(&self.path).await?;
        let window = window.clone();
        tokio::task::spawn_blocking(move || {
            window.verify(&owner, &self.path)?;
            let parent = self.path.parent().ok_or_else(changed)?;
            if parents(parent)? != self.parents {
                return Ok(false);
            }
            match fs::symlink_metadata(&self.path) {
                Ok(_) => Ok(false),
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    let directory = open_directory(parent)?;
                    if self.parents.first() != Some(&identity(&directory)?) {
                        return Ok(false);
                    }
                    sync_dir(&directory, parent, window.deadline)?;
                    window.verify(&owner, &self.path)?;
                    Ok(parents(parent)? == self.parents && matches!(
                        fs::symlink_metadata(&self.path), Err(e) if e.kind() == io::ErrorKind::NotFound
                    ))
                }
                Err(error) => Err(error),
            }
        })
        .await
        .map_err(io::Error::other)?
    }

    pub(super) async fn hold_for_return(
        self,
        db: &Db,
        window: &Window,
    ) -> io::Result<(crate::temp_file_guard::TempFileGuard, File)> {
        let lease = crate::temp_file_guard::TempFileGuard::acquire(&self.path, "return")
            .await
            .map_err(io::Error::other)?;
        let owner = db.cleanup_owner(&self.path).await?;
        let window = window.clone();
        tokio::task::spawn_blocking(move || {
            window.verify(&owner, &self.path)?;
            let file = open_regular(&self.path)?;
            lease.verify_file(&self.path, &file)?;
            verify_lock(&file, &self.path)?;
            if parents(self.path.parent().ok_or_else(changed)?)? != self.parents
                || PersistentFileVersion::of(&file)? != self.version
            {
                return Err(changed());
            }
            Ok((lease, file))
        })
        .await
        .map_err(io::Error::other)?
    }

    pub(super) fn matches(&self, version: &PersistentFileVersion) -> bool {
        &self.version == version
    }

    pub(super) async fn remove(
        self,
        db: &Db,
        window: &Window,
        slot: Option<Arc<tokio::sync::OwnedSemaphorePermit>>,
        lease: Option<crate::temp_file_guard::TempFileGuard>,
        prune_below: Option<&Path>,
    ) -> Result<(), DownloadError> {
        window.check()?;
        let residuals = Residuals::load(db).await?;
        if residuals.conflicts(&self.path, None).await? {
            return Err(changed().into());
        }
        self.unlink(db, window, slot, lease, prune_below).await
    }

    pub(super) async fn remove_planned(
        self,
        db: &Db,
        window: &Window,
        slot: Option<Arc<tokio::sync::OwnedSemaphorePermit>>,
        residuals: &Residuals,
        operation: &str,
        (lease, prune): (Option<crate::temp_file_guard::TempFileGuard>, Option<&Path>),
    ) -> Result<(), DownloadError> {
        window.check()?;
        if residuals
            .conflicts(&self.path, Some((operation, &self)))
            .await?
        {
            return Err(changed().into());
        }
        self.unlink(db, window, slot, lease, prune).await
    }

    pub(super) async fn remove_shared(
        self,
        db: &Db,
        window: &Window,
        slot: Arc<tokio::sync::OwnedSemaphorePermit>,
        residuals: &Residuals,
        operation: &str,
    ) -> Result<(), DownloadError> {
        self.remove_planned(db, window, Some(slot), residuals, operation, (None, None))
            .await
    }

    async fn unlink(
        self,
        db: &Db,
        window: &Window,
        slot: Option<Arc<tokio::sync::OwnedSemaphorePermit>>,
        lease: Option<crate::temp_file_guard::TempFileGuard>,
        prune_below: Option<&Path>,
    ) -> Result<(), DownloadError> {
        let prune = prune_below
            .and_then(|dir| self.path.strip_prefix(dir).ok())
            .map_or(0, |rel| rel.components().count().saturating_sub(1));
        window.check()?;
        let path = &self.path;
        if db.intermediate_outputs.overlaps(path).await || db.is_bt_move_path(path).await {
            return Err(changed().into());
        }
        #[cfg(feature = "plugins")]
        if db.completion_hook_outputs.contains(path).await {
            return Err(changed().into());
        }
        let lease = match lease {
            Some(lease) => lease,
            None => crate::temp_file_guard::TempFileGuard::acquire(path, "delete").await?,
        };
        let owner = db.cleanup_owner(path).await?;
        let window = window.clone();
        tokio::task::spawn_blocking(move || {
            let _slot = slot;
            window.check()?;
            let path = &self.path;
            let parent = path.parent().ok_or_else(changed)?;
            let directory = open_directory(parent)?;
            sync_dir(&directory, parent, window.deadline)?;
            window.verify(&owner, path)?;
            let file = open_regular(path)?;
            lease.verify_file(path, &file)?;
            verify_lock(&file, path)?;
            if parents(parent)? != self.parents || PersistentFileVersion::of(&file)? != self.version
            {
                return Err(changed());
            }
            window.check()?;
            fs::remove_file(path)?;
            sync_dir(&directory, parent, window.deadline)?;
            for (dir, expected) in parent.ancestors().zip(self.parents).take(prune) {
                window.verify(&owner, dir)?;
                if identity(&open_directory(dir)?)? != expected {
                    return Err(changed());
                }
                window.check()?;
                match fs::remove_dir(dir) {
                    Ok(()) => {
                        let above = dir.parent().ok_or_else(changed)?;
                        sync_dir(&open_directory(above)?, above, window.deadline)?;
                    }
                    Err(error) if error.kind() == io::ErrorKind::DirectoryNotEmpty => break,
                    Err(error) => return Err(error),
                }
            }
            Ok::<_, io::Error>(())
        })
        .await
        .map_err(io::Error::other)??;
        Ok(())
    }
}

// Group cleanup has no authority over files, including hidden metadata.
// Keep the original directory open so its ID cannot be recycled while queued.
pub(super) struct EmptyDirectory {
    original: File,
    ancestors: Vec<(u64, u64)>,
}

impl EmptyDirectory {
    pub(super) fn capture(path: &Path, window: &Window) -> io::Result<Self> {
        window.check()?;
        let original = open_directory(path)?;
        let parent = path.parent().ok_or_else(changed)?;
        let ancestors = parents(parent)?;
        if ancestors.first().map(|id| id.0) != Some(identity(&original)?.0) {
            return Err(changed());
        }
        Ok(Self {
            original,
            ancestors,
        })
    }

    pub(super) fn retire(
        self,
        path: &Path,
        owner: &EngineWriteGuard,
        window: &Window,
    ) -> io::Result<()> {
        let parent = path.parent().ok_or_else(changed)?;
        let above = open_directory(parent)?;
        sync_dir(&above, parent, window.deadline)?;
        window.verify(owner, path)?;
        if self.ancestors != parents(parent)?
            || identity(&self.original)? != identity(&open_directory(path)?)?
        {
            return Err(changed());
        }
        window.check()?;
        match fs::remove_dir(path) {
            Ok(()) => sync_dir(&above, parent, window.deadline),
            Err(error) if error.kind() == io::ErrorKind::DirectoryNotEmpty => Ok(()),
            Err(error) => Err(error),
        }
    }
}

impl Window {
    pub(crate) fn verify(&self, owner: &EngineWriteGuard, path: &Path) -> io::Result<()> {
        self.check()?;
        tokio::runtime::Handle::current()
            .block_on(tokio::time::timeout_at(self.deadline, owner.verify_lease()))
            .map_err(|_| io::ErrorKind::TimedOut)?
            .map_err(io::Error::other)?;
        owner.check_replacement(path, path)?;
        self.check()
    }
}

fn names(layout: &ClearLayout) -> io::Result<Vec<&str>> {
    let mut names: Vec<_> = layout.artifacts.iter().map(String::as_str).collect();
    if !layout.audio.is_empty() {
        names.push(&layout.audio);
    }
    names.sort_unstable();
    names.dedup();
    names.retain(|name| *name != layout.primary);
    names.push(&layout.primary);
    if is_bt_url(&layout.url) || names.iter().any(|name| !is_safe_file_name(name)) {
        return Err(changed());
    }
    Ok(names)
}

#[derive(Serialize, Deserialize)]
struct Member {
    name: String,
    subdirs: Vec<(u64, u64)>,
    original: Option<PersistentFileVersion>,
}

fn subdirs(dir: &Path, path: &Path) -> io::Result<Vec<(u64, u64)>> {
    let parent = path.parent().ok_or_else(changed)?;
    parent
        .ancestors()
        .take_while(|p| *p != dir)
        .map(|p| identity(&open_directory(p)?))
        .collect()
}

impl Member {
    fn path(&self, dir: &Path) -> io::Result<PathBuf> {
        let path = dir.join(&self.name);
        if subdirs(dir, &path)? != self.subdirs {
            return Err(changed());
        }
        Ok(path)
    }
}

#[derive(Serialize, Deserialize)]
struct Receipt {
    operation: [u8; 16],
    child: Option<[u8; 16]>,
    task: String,
    revision: i64,
    dir: PathBuf,
    parents: Vec<(u64, u64)>,
    members: Vec<Member>,
}

fn version(path: &Path) -> io::Result<Option<PersistentFileVersion>> {
    bound_version(path, None)
}

fn bound_version(
    path: &Path,
    retained: Option<&File>,
) -> io::Result<Option<PersistentFileVersion>> {
    match open_regular(path) {
        Ok(file) => {
            if let Some(original) = retained
                && !crate::file_hash::same_file(original, &file)?
            {
                return Err(changed());
            }
            let version = PersistentFileVersion::of(&file)?;
            verify_lock(&file, path)?;
            Ok(Some(version))
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

// Observations never carry an unlink right. A first scan can establish a
// baseline only with every registered member present on managed storage.
pub(super) async fn scan_delivery(
    db: &Db,
    row: &crate::db::FileTrackingRow,
    product_gate: Option<&Arc<tokio::sync::Mutex<()>>>,
) -> io::Result<(bool, crate::db::DeliveryObservation)> {
    let id = &row.task_id;
    let (audio, source, url): (String, String, String) = sqlx::query_as(
        "SELECT audio_output_name,source_mark_receipt,url FROM tasks WHERE id=$1
         AND status=3 AND result_revision=$2 AND request_revision=$3 AND worker_nonce=''",
    )
    .bind(id)
    .bind(row.result_revision)
    .bind(row.request_revision)
    .fetch_one(db.pool())
    .await
    .map_err(io::Error::other)?;
    let mut artifacts = db.load_task_artifacts(id).await.map_err(io::Error::other)?;
    artifacts.sort_unstable();
    let layout = ClearLayout {
        id: id.clone(),
        dir: row.save_dir.clone(),
        primary: row.file_name.clone(),
        revision: row.result_revision,
        url,
        audio,
        artifacts,
        receipt: String::new(),
    };
    let owner = db.replacement_guard().await?;
    let original = if row.evidence.is_empty() && !source.is_empty() {
        let originals = db.source_mark_members(id).await.map_err(io::Error::other)?;
        if originals.is_empty() {
            return Err(changed());
        }
        originals
    } else {
        Vec::new()
    };
    let raw = row.evidence.clone();
    let guard = match product_gate {
        Some(gate) => Some(gate.clone().lock_owned().await),
        None => None,
    };
    let deadline = Instant::now() + super::DELETE_FILE_CLEANUP_TIMEOUT;
    tokio::task::spawn_blocking(move || {
        let _guard = guard;
        let (missing, all_absent, evidence) = if raw.is_empty() {
            let receipt = Receipt::capture(&layout, &owner, deadline)?;
            if receipt.members.iter().any(|m| m.original.is_none()) {
                return Err(changed());
            }
            for candidate in original {
                let file = candidate.open()?;
                let Some(member) = receipt
                    .members
                    .iter()
                    .find(|m| receipt.dir.join(&m.name) == candidate.path)
                else {
                    return Err(changed());
                };
                if member.original.as_ref() != Some(&PersistentFileVersion::of(&file)?) {
                    return Err(changed());
                }
            }
            (
                false,
                false,
                serde_json::to_string(&receipt).map_err(io::Error::other)?,
            )
        } else {
            let receipt: Receipt = serde_json::from_str(&raw).map_err(io::Error::other)?;
            if receipt.task != layout.id
                || receipt.dir != Path::new(&layout.dir)
                || !receipt
                    .members
                    .iter()
                    .map(|m| m.name.as_str())
                    .eq(names(&layout)?)
            {
                return Err(changed());
            }
            let state = receipt.inspect(&owner, deadline)?;
            (state != Some(false), state == Some(true), raw)
        };
        Ok((
            missing,
            crate::db::DeliveryObservation {
                evidence,
                all_absent,
                artifacts: layout.artifacts,
                audio: layout.audio,
                source,
            },
        ))
    })
    .await
    .map_err(io::Error::other)?
}

impl DownloadManager {
    pub(super) async fn confirm_missing_delivery(
        &self,
        id: &str,
        dir: &str,
        primary: &str,
        evidence: &str,
        gate: &ReusePublication<'_>,
        aliases: &super::DeletionScopes,
    ) -> io::Result<Option<bool>> {
        let receipt: Receipt = serde_json::from_str(evidence).map_err(io::Error::other)?;
        if receipt.task != id
            || receipt.dir != Path::new(dir)
            || receipt.members.last().is_none_or(|m| m.name != primary)
        {
            return Err(changed());
        }
        for member in &receipt.members {
            if !is_safe_file_name(&member.name) || member.original.is_none() {
                return Err(changed());
            }
            let path = receipt.dir.join(&member.name);
            if gate.is_protected(&path).await
                || self.output_name_reserved(dir, &member.name).await
                || aliases.overlaps(&path, Some(id)).await?
            {
                return Ok(None);
            }
            #[cfg(feature = "plugins")]
            if self.db.completion_hook_outputs.contains(&path).await {
                return Ok(None);
            }
        }
        let owner = self.db.replacement_guard().await?;
        let deadline = Instant::now() + super::DELETE_FILE_CLEANUP_TIMEOUT;
        tokio::task::spawn_blocking(move || {
            receipt.directory(&owner)?;
            for member in &receipt.members {
                check_time(deadline)?;
                match fs::symlink_metadata(member.path(&receipt.dir)?) {
                    Ok(_) => return Ok(Some(false)),
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error),
                }
            }
            receipt.directory(&owner)?;
            Ok(Some(true))
        })
        .await
        .map_err(io::Error::other)?
    }
}

// Reuse the observed identity, never adopt a namesake at restart. The caller
// keeps the open originals and the publication gate through the reset commit.
pub(crate) async fn restart_survivors(
    owner: EngineWriteGuard,
    layout: ClearLayout,
    abandoned: bool,
) -> io::Result<Vec<(String, String, File)>> {
    tokio::task::spawn_blocking(move || {
        let receipt: Receipt = serde_json::from_str(&layout.receipt).map_err(io::Error::other)?;
        let expected = names(&layout)?;
        if receipt.task != layout.id
            || receipt.dir != Path::new(&layout.dir)
            || !expected
                .iter()
                .all(|name| receipt.members.iter().any(|m| m.name == *name))
            || (!abandoned && receipt.members.len() != expected.len())
        {
            return Err(changed());
        }
        let _parent = receipt.directory(&owner)?;
        let mut held = Vec::new();
        for member in &receipt.members {
            let path = member.path(&receipt.dir)?;
            let file = match open_regular(&path) {
                Ok(file) => file,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            if !expected.contains(&member.name.as_str()) || !is_safe_file_name(&member.name) {
                return Err(changed());
            }
            verify_lock(&file, &path)?;
            let version = PersistentFileVersion::of(&file)?;
            if member.original.as_ref() != Some(&version) {
                return Err(changed());
            }
            let target = Target {
                parents: parents(path.parent().ok_or_else(changed)?)?,
                path,
                version,
            };
            let evidence =
                serde_json::to_string(&(target, false, super::ClaimEvidence::Legacy(false)))
                    .map_err(io::Error::other)?;
            held.push((member.name.clone(), evidence, file));
        }
        receipt.directory(&owner)?;
        Ok(held)
    })
    .await
    .map_err(io::Error::other)?
}

fn parents(path: &Path) -> io::Result<Vec<(u64, u64)>> {
    path.ancestors()
        .map(|dir| identity(&open_directory(dir)?))
        .collect()
}

impl Receipt {
    fn capture(
        layout: &ClearLayout,
        owner: &EngineWriteGuard,
        deadline: Instant,
    ) -> io::Result<Self> {
        check_time(deadline)?;
        let dir = PathBuf::from(&layout.dir);
        let names = names(layout)?;
        let primary = dir.join(&layout.primary);
        owner.check_replacement(&primary, &primary)?;
        let parents = parents(&dir)?;
        let mut members = Vec::with_capacity(names.len());
        for name in names {
            check_time(deadline)?;
            let path = dir.join(name);
            let subdirs = subdirs(&dir, &path)?;
            owner.check_replacement(&path, &path)?;
            let original = version(&path)?;
            members.push(Member {
                name: name.to_owned(),
                original,
                subdirs,
            });
        }
        let receipt = Self {
            operation: *uuid::Uuid::new_v4().as_bytes(),
            task: layout.id.clone(),
            child: None,
            revision: layout.revision.checked_add(1).ok_or_else(changed)?,
            dir,
            parents,
            members,
        };
        receipt.directory(owner)?;
        Ok(receipt)
    }

    fn decode(layout: &ClearLayout) -> io::Result<Self> {
        let receipt: Self = serde_json::from_str(&layout.receipt).map_err(io::Error::other)?;
        if receipt.task != layout.id
            || receipt.revision != layout.revision
            || receipt.dir != Path::new(&layout.dir)
            || !receipt
                .members
                .iter()
                .map(|m| m.name.as_str())
                .eq(names(layout)?)
        {
            return Err(changed());
        }
        Ok(receipt)
    }

    fn directory(&self, owner: &EngineWriteGuard) -> io::Result<File> {
        let primary = self
            .dir
            .join(&self.members.last().ok_or_else(changed)?.name);
        owner.check_replacement(&primary, &primary)?;
        let dir = open_directory(&self.dir)?;
        if self.parents.first() != Some(&identity(&dir)?) || parents(&self.dir)? != self.parents {
            return Err(changed());
        }
        Ok(dir)
    }

    fn sync(&self, owner: &EngineWriteGuard, deadline: Instant) -> io::Result<()> {
        check_time(deadline)?;
        let dir = self.directory(owner)?;
        sync_dir(&dir, &self.dir, deadline)?;
        for member in &self.members {
            if !member.subdirs.is_empty() {
                check_time(deadline)?;
                let path = member.path(&self.dir)?;
                let parent = path.parent().ok_or_else(changed)?;
                sync_dir(&open_directory(parent)?, parent, deadline)?;
            }
        }
        Ok(())
    }

    // No progress is inferred from a name alone. A changed surviving member
    // invalidates the entire observation, including any already absent names.
    fn inspect(&self, owner: &EngineWriteGuard, deadline: Instant) -> io::Result<Option<bool>> {
        check_time(deadline)?;
        let _parent = self.directory(owner)?;
        let mut present = false;
        let mut removed = false;
        for member in &self.members {
            check_time(deadline)?;
            match version(&member.path(&self.dir)?)? {
                None => removed |= member.original.is_some(),
                Some(current) if Some(&current) == member.original.as_ref() => present = true,
                Some(_) => return Err(changed()),
            }
        }
        self.directory(owner)?;
        if !present {
            self.sync(owner, deadline)?;
            Ok(Some(true))
        } else if !removed {
            Ok(Some(false))
        } else {
            Ok(None)
        }
    }
}

fn sync_dir(_dir: &File, _path: &Path, deadline: Instant) -> io::Result<()> {
    check_time(deadline)?;
    #[cfg(unix)]
    return _dir.sync_all();
    #[cfg(all(windows, feature = "bt"))]
    return crate::bt_durability::sync_dir(_path);
    #[cfg(not(any(unix, all(windows, feature = "bt"))))]
    Err(io::ErrorKind::Unsupported.into())
}

// Non-serializable authority. The worker holds the actual writer and publication
// gate, but cannot renew the caller's lifetime or its absolute deadline.
struct Permit {
    owner: EngineWriteGuard,
    retry: Option<(Arc<dyn ClearAuthority>, ClearPlan)>,
    db: Db,
    deadline: Instant,
    caller: Weak<()>,
}

impl Permit {
    fn check(&self) -> io::Result<()> {
        check_time(self.deadline)?;
        if let Some((authority, plan)) = &self.retry
            && authority.current() != Some(plan.scope)
        {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        if self.caller.strong_count() == 0 {
            return Err(io::ErrorKind::Interrupted.into());
        }
        Ok(())
    }

    fn validate(&self, receipt: &Receipt) -> io::Result<()> {
        self.check()?;
        let runtime = tokio::runtime::Handle::current();
        runtime.block_on(async {
            tokio::time::timeout_at(self.deadline, async {
                self.owner.verify_lease().await.map_err(io::Error::other)?;
                let layout = self
                    .db
                    .clear_layout(&receipt.task, true)
                    .await
                    .map_err(io::Error::other)?
                    .ok_or_else(changed)?;
                let stored = Receipt::decode(&layout)?;
                if stored.operation != receipt.operation
                    || stored.revision != receipt.revision
                    || stored.child != receipt.child
                {
                    return Err(changed());
                }
                let facts = self
                    .db
                    .load_deletion_facts(std::slice::from_ref(&receipt.task))
                    .await
                    .map_err(io::Error::other)?;
                let owners = facts.file_owners.get(&layout.dir).ok_or_else(changed)?;
                let aliases = super::DeletionScopes::load(&self.db, false)
                    .await
                    .map_err(io::Error::other)?;
                for member in &receipt.members {
                    if aliases
                        .overlaps(&member.path(&receipt.dir)?, Some(&receipt.task))
                        .await?
                    {
                        return Err(changed());
                    }
                    for name in [member.name.as_str(), cleanup_base_name(&member.name)] {
                        if owners
                            .get(name)
                            .is_some_and(|ids| ids.iter().any(|id| id != &receipt.task))
                        {
                            return Err(changed());
                        }
                    }
                }
                Ok(())
            })
            .await
            .map_err(io::Error::other)?
        })
    }

    fn execute(self, receipt: Receipt) -> io::Result<()> {
        self.validate(&receipt)?;
        // Verify the entire set after queueing, before touching the first file.
        receipt.inspect(&self.owner, self.deadline)?;
        // Establish barrier support before the first irreversible operation.
        receipt.sync(&self.owner, self.deadline)?;
        for (index, member) in receipt.members.iter().enumerate() {
            self.check()?;
            if let Some((_, plan)) = &self.retry
                && !plan.members.get(index).ok_or_else(changed)?.1
            {
                continue;
            }
            tokio::runtime::Handle::current()
                .block_on(tokio::time::timeout_at(
                    self.deadline,
                    self.owner.verify_lease(),
                ))
                .map_err(|_| io::ErrorKind::TimedOut)?
                .map_err(io::Error::other)?;
            let _parent = receipt.directory(&self.owner)?;
            let path = member.path(&receipt.dir)?;
            self.owner.check_replacement(&path, &path)?;
            self.check()?;
            let Some(current) = version(&path)? else {
                continue;
            };
            if Some(&current) != member.original.as_ref() {
                return Err(changed());
            }
            self.check()?;
            fs::remove_file(&path)?;
            self.check()?;
            let parent = path.parent().ok_or_else(changed)?;
            sync_dir(&open_directory(parent)?, parent, self.deadline)?;
        }
        self.check()?;
        if receipt.inspect(&self.owner, self.deadline)? != Some(true) {
            return Err(changed());
        }
        Ok(())
    }
}

async fn inspect_pending(db: &Db, layout: &ClearLayout) -> io::Result<Option<bool>> {
    if layout.receipt.is_empty() {
        // Pre-receipt versions only dispatched the primary while Pending. Do
        // not infer a complete clear when even one registered companion remains.
        let mut result = None;
        for name in names(layout)? {
            let Some(absent) = super::probe_legacy_file_clear(&layout.dir, name).await else {
                return Ok(None);
            };
            if result.is_some_and(|previous| previous != absent) {
                return Ok(None);
            }
            result = Some(absent);
        }
        return Ok(result);
    }
    let receipt = Receipt::decode(layout)?;
    let owner = db.replacement_guard().await?;
    let deadline = Instant::now() + super::DELETE_FILE_CLEANUP_TIMEOUT;
    tokio::task::spawn_blocking(move || receipt.inspect(&owner, deadline))
        .await
        .map_err(io::Error::other)?
}

pub(super) async fn observe(db: &Db, id: &str) -> Result<Option<bool>, DbError> {
    let Some(_gate) = db.try_lock_reuse_publication() else {
        return Ok(None);
    };
    let Some(layout) = db.clear_layout(id, true).await? else {
        return Ok(None);
    };
    let limit = std::time::Duration::from_secs(super::FILE_SCAN_STAT_TIMEOUT_SECS);
    let removed = match tokio::time::timeout(limit, inspect_pending(db, &layout)).await {
        Ok(Ok(Some(removed))) => removed,
        Ok(Ok(None)) => return Ok(None),
        Ok(Err(error)) => {
            tracing::warn!(%error, "pending output set could not be verified");
            return Ok(None);
        }
        Err(error) => {
            tracing::warn!(%error, "pending output set inspection timed out");
            return Ok(None);
        }
    };
    db.transition_clear(&layout, ClearTransition::Finish { removed })
        .await?;
    Ok(Some(removed))
}

fn retry_intent(scope: Session, operation: Uuid, revision: i64) -> String {
    format!(
        "clear:{}:{}:{}:{operation}:{revision}",
        scope.host, scope.library, scope.principal
    )
}

impl DownloadManager {
    /// Inspect a mixed pending operation without acquiring a deletion right.
    pub async fn pending_clear_plan(
        &self,
        authority: &dyn LocalAuthority,
        id: &str,
    ) -> Result<ClearPlan, DownloadError> {
        let _gate = self.db.try_lock_reuse_publication().ok_or_else(changed)?;
        self.inspect_mixed_clear(authority, id).await
    }

    async fn inspect_mixed_clear(
        &self,
        authority: &dyn LocalAuthority,
        id: &str,
    ) -> Result<ClearPlan, DownloadError> {
        let scope = session(&self.db, authority).await?;
        let layout = self
            .db
            .clear_layout(id, true)
            .await?
            .ok_or_else(ineligible)?;
        let receipt = Receipt::decode(&layout)?;
        let owner = self.db.replacement_guard().await?;
        let deadline = Instant::now() + super::DELETE_FILE_CLEANUP_TIMEOUT;
        let plan = tokio::task::spawn_blocking(move || {
            receipt.sync(&owner, deadline)?;
            let mut members = Vec::with_capacity(receipt.members.len());
            let mut removed = false;
            let mut present = false;
            for member in &receipt.members {
                check_time(deadline)?;
                let path = member.path(&receipt.dir)?;
                let current = version(&path)?;
                if current.is_some() && current != member.original {
                    return Err(changed());
                }
                removed |= current.is_none() && member.original.is_some();
                present |= current.is_some();
                members.push((path, current.is_some()));
            }
            receipt.directory(&owner)?;
            if !removed || !present {
                return Err(changed());
            }
            Ok(ClearPlan {
                scope,
                task: receipt.task,
                operation: Uuid::from_bytes(receipt.operation),
                revision: receipt.revision,
                members,
            })
        })
        .await
        .map_err(io::Error::other)??;
        if authority.current() != Some(scope) {
            return Err(ineligible());
        }
        Ok(plan)
    }

    /// Look up a child after reconnecting; never redispatch an uncertain action.
    pub async fn clear_retry_result(
        &self,
        authority: &dyn LocalAuthority,
        operation: Uuid,
        revision: i64,
        action: Uuid,
    ) -> Result<Option<String>, DownloadError> {
        let scope = session(&self.db, authority).await?;
        let result = sqlx::query_scalar(
            "SELECT result FROM removal_actions WHERE action_id=$1 AND intent=$2",
        )
        .bind(action.to_string())
        .bind(retry_intent(scope, operation, revision))
        .fetch_optional(self.db.pool())
        .await
        .map_err(DbError::from)?;
        if authority.current() != Some(scope) {
            return Err(ineligible());
        }
        Ok(result)
    }

    /// Return verified survivors to their task, withdrawing all missing companion claims.
    /// A missing primary cannot safely be detached from its task name; keep it isolated.
    pub async fn abandon_pending_clear(
        &mut self,
        authority: &dyn ClearAuthority,
        plan: &ClearPlan,
        action: Uuid,
    ) -> Result<(), DownloadError> {
        let id = &plan.task;
        if action.is_nil()
            || action == plan.operation
            || self.file_unlink_in_progress(id)
            || self.runs.has_worker(id)
            || self.edit_jobs.is_running(id)
            || crate::task_edit::storage::pending(&self.db, id).await?
        {
            return Err(ineligible());
        }
        let db = self.db.clone();
        let _gate = db.try_lock_reuse_publication().ok_or_else(changed)?;
        let layout = db.clear_layout(id, true).await?.ok_or_else(ineligible)?;
        let current = self.inspect_mixed_clear(authority, id).await?;
        if current.key() != plan.key()
            || current.scope != plan.scope
            || current.members != plan.members
            || !current.members.last().is_some_and(|(_, present)| *present)
        {
            return Err(ineligible());
        }
        let lost: Vec<_> = names(&layout)?
            .into_iter()
            .zip(&current.members)
            .filter_map(|(name, (_, present))| (!present).then_some(name))
            .collect();
        let intent = retry_intent(plan.scope, plan.operation, plan.revision);
        if !authority.confirmed_abandon(action, plan) || authority.current() != Some(plan.scope) {
            return Err(ineligible());
        }
        db.transition_clear(
            &layout,
            ClearTransition::Abandon {
                action: &action.to_string(),
                intent: &intent,
                lost: &lost,
            },
        )
        .await?;
        self.sink
            .emit(crate::events::EngineEvent::FileMissingChanged(vec![(
                id.clone(),
                true,
            )]));
        Ok(())
    }

    /// Explicitly confirm only surviving originals from a particular mixed operation.
    pub async fn retry_pending_clear(
        &mut self,
        authority: Arc<dyn ClearAuthority>,
        plan: ClearPlan,
        action: Uuid,
    ) -> Result<(), DownloadError> {
        let deadline = Instant::now() + super::DELETE_FILE_CLEANUP_TIMEOUT;
        let id = plan.task.clone();
        let db = self.db.clone();
        if action.is_nil()
            || action == plan.operation
            || session(&db, authority.as_ref()).await? != plan.scope
            || self.file_unlink_in_progress(&id)
            || self.runs.has_worker(&id)
            || self.edit_jobs.is_running(&id)
            || crate::task_edit::storage::pending(&db, &id).await?
        {
            return Err(ineligible());
        }
        let gate = ReusePublication::lock(&db)
            .now_or_never()
            .ok_or_else(changed)?;
        let mut layout = db.clear_layout(&id, true).await?.ok_or_else(ineligible)?;
        let mut receipt = Receipt::decode(&layout)?;
        if receipt.operation != *plan.operation.as_bytes() || receipt.revision != plan.revision {
            return Err(ineligible());
        }
        self.check_clear_claims(&layout, &gate).await?;
        let owner = db.replacement_guard().await?;
        receipt.child = Some(*action.as_bytes());
        receipt.revision = receipt.revision.checked_add(1).ok_or_else(changed)?;
        let raw = serde_json::to_string(&receipt).map_err(io::Error::other)?;
        let intent = retry_intent(plan.scope, plan.operation, plan.revision);
        if !authority.confirmed_clear(action, &plan) || authority.current() != Some(plan.scope) {
            return Err(ineligible());
        }
        check_time(deadline)?;
        db.transition_clear(
            &layout,
            ClearTransition::Retry {
                receipt: &raw,
                action: &action.to_string(),
                intent: &intent,
            },
        )
        .await?;
        layout.revision = receipt.revision;
        layout.receipt = raw;
        let caller = Arc::new(());
        let permit = Permit {
            owner,
            db: db.clone(),
            deadline,
            caller: Arc::downgrade(&caller),
            retry: Some((authority, plan)),
        };
        let publication = gate.queued_job().upgrade().ok_or_else(changed)?;
        let worker = super::spawn_file_clear_worker(publication, move || permit.execute(receipt));
        self.await_file_unlink(&id, worker, deadline).await??;
        check_time(deadline)?;
        db.transition_clear(&layout, ClearTransition::Finish { removed: true })
            .await?;
        self.emit_task_file_cleared(&id);
        Ok(())
    }
}

impl DownloadManager {
    async fn check_clear_claims(
        &self,
        layout: &ClearLayout,
        gate: &ReusePublication<'_>,
    ) -> Result<(), DownloadError> {
        let ids = std::slice::from_ref(&layout.id);
        let facts = self.db.load_deletion_facts(ids).await?;
        let owners = facts.file_owners.get(&layout.dir).ok_or_else(changed)?;
        for name in names(layout)? {
            let base = cleanup_base_name(name);
            let path = Path::new(&layout.dir).join(name);
            if [base, name].iter().any(|key| {
                owners
                    .get(*key)
                    .is_some_and(|ids| ids.iter().any(|id| id != &layout.id))
            }) || self.output_name_reserved(&layout.dir, base).await
                || gate.is_protected(&path).await
            {
                return Err(changed().into());
            }
            #[cfg(feature = "plugins")]
            if self.db.completion_hook_outputs.contains(&path).await {
                return Err(changed().into());
            }
        }
        Ok(())
    }

    pub(super) async fn clear_outputs(
        &mut self,
        id: &str,
        deadline: Instant,
    ) -> Result<(), DownloadError> {
        if self.file_unlink_in_progress(id)
            || self.runs.has_worker(id)
            || self.edit_jobs.is_running(id)
            || crate::task_edit::storage::pending(&self.db, id).await?
        {
            return Err(ineligible());
        }
        let db = self.db.clone();
        let Some(layout) = db.clear_layout(id, false).await? else {
            // A task-only replay may observe a lost result but cannot authorize
            // another unlink, including a new occupant of a legacy pending name.
            return match observe(&db, id).await? {
                Some(true) => Ok(()),
                _ => Err(ineligible()),
            };
        };
        let gate = ReusePublication::lock(&db).now_or_never().ok_or_else(|| {
            DownloadError::Other(
                "File operations are busy; retry clearing the file after they finish".into(),
            )
        })?;
        self.check_clear_claims(&layout, &gate).await?;
        let owner = db.replacement_guard().await?;
        let (mut layout_after, owner, receipt) = tokio::task::spawn_blocking(move || {
            let receipt = Receipt::capture(&layout, &owner, deadline)?;
            Ok::<_, io::Error>((layout, owner, receipt))
        })
        .await
        .map_err(io::Error::other)??;
        let raw = serde_json::to_string(&receipt).map_err(io::Error::other)?;
        check_time(deadline)?;
        db.transition_clear(&layout_after, ClearTransition::Begin(&raw))
            .await?;
        layout_after.revision = receipt.revision;
        layout_after.receipt = raw;
        self.file_hash_jobs.cancel(id);
        owner.verify_lease().await?;
        let caller = Arc::new(());
        let permit = Permit {
            owner,
            db: db.clone(),
            retry: None,
            deadline,
            caller: Arc::downgrade(&caller),
        };
        let publication = gate.queued_job().upgrade().ok_or_else(changed)?;
        let worker = super::spawn_file_clear_worker(publication, move || permit.execute(receipt));
        self.await_file_unlink(id, worker, deadline).await??;
        check_time(deadline)?;
        db.transition_clear(&layout_after, ClearTransition::Finish { removed: true })
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{ClearTransition, Db, Instant, Permit, Receipt, observe};
    use crate::model::FileClearState;
    use std::fs;
    use std::path::Path;
    use std::sync::Arc;
    use std::time::Duration;

    async fn begin(db: &Db, dir: &Path) -> Receipt {
        fs::create_dir_all(dir).unwrap();
        fs::write(dir.join("main"), b"original").unwrap();
        fs::write(dir.join("extra"), b"companion").unwrap();
        db.insert_task(
            "item",
            "https://example.org/x",
            "main",
            dir.to_str().unwrap(),
            1,
            8,
            "",
            "",
            "",
            0,
        )
        .await
        .unwrap();
        db.update_task_status("item", 3, "").await.unwrap();
        db.add_task_artifact("item", "extra").await.unwrap();
        let layout = db.clear_layout("item", false).await.unwrap().unwrap();
        let owner = db.replacement_guard().await.unwrap();
        let receipt =
            Receipt::capture(&layout, &owner, Instant::now() + Duration::from_secs(30)).unwrap();
        let raw = serde_json::to_string(&receipt).unwrap();
        db.transition_clear(&layout, ClearTransition::Begin(&raw))
            .await
            .unwrap();
        receipt
    }

    async fn dispatch(
        db: &Db,
        receipt: Receipt,
        change: impl FnOnce(&Path),
        expired: bool,
    ) -> std::io::Result<()> {
        let caller = Arc::new(());
        let permit = Permit {
            db: db.clone(),
            retry: None,
            owner: db.replacement_guard().await.unwrap(),
            caller: Arc::downgrade(&caller),
            deadline: Instant::now()
                + if expired {
                    Duration::ZERO
                } else {
                    Duration::from_secs(30)
                },
        };
        let path = receipt.dir.clone();
        let (start, queue) = tokio::sync::oneshot::channel();
        let worker = super::super::spawn_file_clear_worker(
            Arc::new(db.try_lock_reuse_publication().unwrap()),
            move || {
                queue.blocking_recv().unwrap();
                permit.execute(receipt)
            },
        );
        change(&path);
        start.send(()).unwrap();
        worker.await.unwrap()
    }

    #[tokio::test]
    async fn queued_clear_refuses_replacement_link_parent_and_late_claim() {
        for case in 0..5 {
            let (_temp, db, root) = Db::isolated_output().await;
            let dir = root.join("nested");
            let receipt = begin(&db, &dir).await;
            if case >= 3 {
                let other_dir = if case == 4 {
                    dir.join(".")
                } else {
                    dir.clone()
                };
                db.insert_task(
                    "other",
                    "https://example.org/y",
                    "extra",
                    other_dir.to_str().unwrap(),
                    1,
                    8,
                    "",
                    "",
                    "",
                    0,
                )
                .await
                .unwrap();
            }
            let result = dispatch(
                &db,
                receipt,
                |dir| {
                    let path = dir.join("main");
                    match case {
                        0 => {
                            fs::rename(&path, dir.join("prior")).unwrap();
                            fs::write(path, b"new data").unwrap();
                        }
                        1 => fs::hard_link(path, dir.join("alias")).unwrap(),
                        2 => {
                            let old = dir.with_file_name("old");
                            fs::rename(dir, &old).unwrap();
                            fs::create_dir(dir).unwrap();
                            for name in ["main", "extra"] {
                                fs::rename(old.join(name), dir.join(name)).unwrap();
                            }
                        }
                        _ => {}
                    }
                },
                false,
            )
            .await;
            assert!(result.is_err());
            assert_eq!(fs::read(dir.join("extra")).unwrap(), b"companion");
            assert_eq!(
                fs::read(dir.join("main")).unwrap(),
                if case == 0 { b"new data" } else { b"original" }
            );
            if case < 3 {
                assert_eq!(observe(&db, "item").await.unwrap(), None);
            }
        }
    }

    async fn reopen(root: &Path) -> Db {
        use fluxdown_storage_guard::{Registry, Role, identity};
        let base = root.parent().unwrap();
        let control = base.join("control");
        let index = Registry::open(
            &control,
            identity(&fs::File::open(control.join("scopes.json")).unwrap()).unwrap(),
        )
        .unwrap();
        let data = base.join("data");
        Db::open_registered(&data, None, index.acquire(&data, Role::Engine).unwrap())
            .await
            .unwrap()
            .0
    }

    #[tokio::test]
    async fn scan_missing_files_recovers_unconsumed_edge_once_across_reopens() {
        let (_temp, db, dir) = Db::isolated_output().await;
        let path = dir.join("output");
        fs::write(&path, b"original").unwrap();
        db.insert_task(
            "lost",
            "https://example.org/output",
            "output",
            dir.to_str().unwrap(),
            1,
            8,
            "",
            "",
            "",
            0,
        )
        .await
        .unwrap();
        db.update_task_status("lost", 3, "").await.unwrap();
        db.set_config("file_missing_action", "delete")
            .await
            .unwrap();
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        drop(rx);
        super::super::scan_file_page(&db, &crate::NoopSink, true, &tx).await;
        fs::remove_file(path).unwrap();
        super::super::scan_file_page(&db, &crate::NoopSink, true, &tx).await;
        db.close().await;
        drop(db);
        for _ in 0..2 {
            let db = reopen(&dir).await;
            let mut manager = super::super::tests::sched_manager(&db, 1);
            manager.set_missing_file_auto_delete(true);
            manager.retire_missing_records().await.unwrap();
            assert!(db.load_task_by_id("lost").await.unwrap().is_none());
            assert_eq!(sqlx::query_scalar::<_,i64>("SELECT COUNT(*) FROM task_removal_facts WHERE task_id='lost' AND reason='missing'").fetch_one(db.pool()).await.unwrap(),1);
            drop(manager);
            db.close().await;
        }
    }

    #[tokio::test]
    async fn partial_clear_abandon_survives_lost_reply_and_rejects_stale_retry() {
        let (_temp, db, dir) = Db::isolated_output().await;
        begin(&db, &dir).await;
        fs::remove_file(dir.join("extra")).unwrap();
        let mut manager = super::super::tests::sched_manager(&db, 1);
        let mut admin = super::super::tests::local_removal_admin(&db).await;
        let plan = manager.pending_clear_plan(&admin, "item").await.unwrap();
        let (_, operation, revision) = plan.key();
        let action = uuid::Uuid::new_v4();
        assert!(
            manager
                .abandon_pending_clear(&admin, &plan, action)
                .await
                .is_err()
        );
        admin.confirmation = Some((action, operation.to_string()));
        manager
            .abandon_pending_clear(&admin, &plan, action)
            .await
            .unwrap();
        drop(manager);
        db.close().await;
        drop(db);
        let admin = Arc::new(admin);
        for _ in 0..2 {
            let db = reopen(&dir).await;
            super::super::recover_pending_file_clears(&db)
                .await
                .unwrap();
            let manager = super::super::tests::sched_manager(&db, 1);
            assert_eq!(
                manager
                    .clear_retry_result(admin.as_ref(), operation, revision, action)
                    .await
                    .unwrap()
                    .as_deref(),
                Some("clear_abandoned_partial")
            );
            let task = db.load_task_by_id("item").await.unwrap().unwrap();
            assert!(task.file_missing);
            assert_eq!(task.status, 3);
            assert_eq!(task.file_clear_state, FileClearState::None);
            assert!(db.load_task_artifacts("item").await.unwrap().is_empty());
            assert!(!db.update_task_file_missing("item", false).await.unwrap());
            drop(manager);
            db.close().await;
        }
        let db = reopen(&dir).await;
        let mut manager = super::super::tests::sched_manager(&db, 1);
        assert!(
            manager
                .retry_pending_clear(admin, plan, action)
                .await
                .is_err()
        );
        super::super::tests::occupy_slot(&mut manager, "busy", 1, "", false);
        sqlx::query("CREATE TRIGGER reject_retention BEFORE INSERT ON shared_cleanup_members BEGIN SELECT RAISE(ABORT,'busy'); END")
            .execute(db.pool()).await.unwrap();
        assert!(manager.restart_missing_task_file("item").await.is_err());
        assert_eq!(db.load_task_by_id("item").await.unwrap().unwrap().status, 3);
        sqlx::query("DROP TRIGGER reject_retention")
            .execute(db.pool())
            .await
            .unwrap();
        sqlx::query("CREATE TRIGGER skip_retention BEFORE INSERT ON shared_cleanup_members BEGIN SELECT RAISE(IGNORE); END")
            .execute(db.pool()).await.unwrap();
        assert!(manager.restart_missing_task_file("item").await.is_err());
        assert_eq!(db.load_task_by_id("item").await.unwrap().unwrap().status, 3);
        sqlx::query("DROP TRIGGER skip_retention")
            .execute(db.pool())
            .await
            .unwrap();
        manager.restart_missing_task_file("item").await.unwrap();
        assert_eq!(
            db.get_exists_decision("item").await.unwrap(),
            crate::file_exists::ExistsDecision::Rename.as_db()
        );
        assert_eq!(
            db.load_task_by_id("item")
                .await
                .unwrap()
                .unwrap()
                .file_clear_state,
            FileClearState::RestartPending
        );
        super::super::tests::cancel_all_active(&manager);
        drop(manager);
        sqlx::query("DELETE FROM tasks WHERE id='item'")
            .execute(db.pool())
            .await
            .unwrap();
        db.close().await;
        drop(db);
        let db = reopen(&dir).await;
        let retained: Vec<String> =
            sqlx::query_scalar("SELECT name FROM shared_cleanup_members WHERE phase='retained'")
                .fetch_all(db.pool())
                .await
                .unwrap();
        assert_eq!(retained, ["main"]);
        assert_eq!(fs::read(dir.join("main")).unwrap(), b"original");
        assert!(!dir.join("extra").exists());
    }

    #[tokio::test]
    async fn partial_clear_survives_reopen_and_new_permit_only_consumes_original() {
        let (_temp, db, dir) = Db::isolated_output().await;
        let original = begin(&db, &dir).await;
        assert_eq!(
            dispatch(&db, original, |_| {}, true)
                .await
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::TimedOut
        );
        assert_eq!(fs::read(dir.join("extra")).unwrap(), b"companion");
        fs::remove_file(dir.join("extra")).unwrap();
        db.close().await;
        drop(db);
        let db = reopen(&dir).await;
        super::super::recover_pending_file_clears(&db)
            .await
            .unwrap();
        let task = db.load_task_by_id("item").await.unwrap().unwrap();
        assert!(!task.file_missing);
        assert_eq!(task.file_clear_state, FileClearState::Pending);
        assert_eq!(fs::read(dir.join("main")).unwrap(), b"original");
        assert!(db.add_task_artifact("item", "new").await.is_err());
        assert!(!db.update_task_file_missing("item", true).await.unwrap());
        let mut manager = super::super::tests::sched_manager(&db, 1);
        let mut admin = super::super::tests::local_removal_admin(&db).await;
        let plan = manager.pending_clear_plan(&admin, "item").await.unwrap();
        let (_, operation, revision) = plan.key();
        assert_eq!(
            plan.members(),
            &[(dir.join("extra"), false), (dir.join("main"), true)]
        );
        let action = uuid::Uuid::new_v4();
        admin.confirmation = Some((action, operation.to_string()));
        let admin = Arc::new(admin);
        let stale = manager
            .pending_clear_plan(admin.as_ref(), "item")
            .await
            .unwrap();
        manager
            .retry_pending_clear(admin.clone(), plan, action)
            .await
            .unwrap();
        assert!(
            manager
                .retry_pending_clear(admin.clone(), stale, action)
                .await
                .is_err()
        );
        drop(manager);
        // Lose the response and query the child against the reopened library.
        db.close().await;
        drop(db);
        let db = reopen(&dir).await;
        let manager = super::super::tests::sched_manager(&db, 1);
        assert_eq!(
            manager
                .clear_retry_result(admin.as_ref(), operation, revision, action)
                .await
                .unwrap()
                .as_deref(),
            Some("clear_absent")
        );
        assert_eq!(observe(&db, "item").await.unwrap(), None);
        assert_eq!(
            db.load_task_by_id("item")
                .await
                .unwrap()
                .unwrap()
                .file_clear_state,
            FileClearState::Cleared
        );
        assert!(!dir.join("main").exists());
    }
}
