//! Reuse is based on the current bytes, never a name, length or cached digest.

pub(crate) mod protection;
use protection::{Moves, References};

use std::collections::HashSet;
use std::fs::{self, ReadDir};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};

use base64::Engine as _;
use reqwest::{StatusCode, header};

use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use crate::db::Db;
use crate::downloader::{DownloadError, TEMP_EXT};
use crate::file_hash::{FileHashError, HashAlgorithm, VerifiedFile, hash_verified_file};

use super::{
    DownloadManager, TaskDone, TaskDonePhase, is_safe_file_name, protected_reference,
    send_task_done, task_target_path,
};

const BT_STAGING_PREFIX: &str = ".bt_stage_";

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct ReusedOutput {
    pub size: i64,
    pub save_dir: String,
    pub file_name: String,
}

type ReuseReply = Result<Option<ReusedOutput>, crate::db::DbError>;
type StagedReuse = (Option<ReusedOutput>, Option<(String, VerifiedFile)>);

/// Paths that an in-flight disk operation can still remove or rewrite.
#[derive(Default)]
pub(crate) struct IntermediateOutputs(Mutex<Vec<Weak<Path>>>);

impl IntermediateOutputs {
    pub(crate) fn protect(&self, path: PathBuf) -> Arc<Path> {
        let path: Arc<Path> = path.into();
        self.register(std::iter::once(Arc::downgrade(&path)));
        path
    }

    /// Register a batch with one prune and one mutex acquisition.
    #[cfg(feature = "bt")]
    pub(crate) fn protect_many(&self, paths: Vec<PathBuf>) -> Vec<Arc<Path>> {
        let paths: Vec<_> = paths.into_iter().map(Arc::<Path>::from).collect();
        self.register(paths.iter().map(Arc::downgrade));
        paths
    }

    fn register(&self, new_paths: impl Iterator<Item = Weak<Path>>) {
        let mut paths = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        paths.retain(|path| path.strong_count() != 0);
        paths.extend(new_paths);
    }

    pub(crate) fn has_live_paths(&self) -> bool {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .any(|path| path.strong_count() != 0)
    }

    pub(crate) fn live_paths(&self) -> Vec<Arc<Path>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter_map(Weak::upgrade)
            .collect()
    }

    pub(crate) async fn contains(&self, path: &Path) -> bool {
        self.contains_except(path, None).await
    }

    async fn contains_except(&self, path: &Path, own: Option<&Arc<Path>>) -> bool {
        let paths = self.live_paths();
        for protected in paths {
            if own.is_some_and(|own| Arc::ptr_eq(own, &protected)) {
                continue;
            }
            if paths_overlap(&protected, path).await {
                return true;
            }
        }
        false
    }

    /// Unlike `contains`, also protect deletion or relocation of an ancestor.
    /// A not-yet-created destination can still be reached through aliases.
    pub(crate) async fn overlaps(&self, path: &Path) -> bool {
        overlaps_protected_paths(self.live_paths(), path).await
    }
}

pub(crate) async fn overlaps_protected_paths(paths: Vec<Arc<Path>>, path: &Path) -> bool {
    if paths.is_empty() {
        return false;
    }
    let overlap = |a: &Path, b: &Path| a.starts_with(b) || b.starts_with(a);
    if paths.iter().any(|root| overlap(root, path)) {
        return true;
    }
    let path = path.to_owned();
    let result = tokio::task::spawn_blocking(move || {
        let scope = protection::Scope::read(&path)?;
        for root in paths {
            if scope.overlaps(&protection::Scope::read(&root)?) {
                return Ok(true);
            }
        }
        Ok(false)
    })
    .await;
    protection::conservative(result.map_err(std::io::Error::other).and_then(|r| r))
}

/// Resolve the nearest existing ancestor when the leaf does not exist yet.
pub(crate) fn canonicalize_lenient(path: &Path) -> std::io::Result<PathBuf> {
    let mut rest = Vec::new();
    let mut current = path;
    loop {
        match fs::canonicalize(current) {
            Ok(mut resolved) => {
                for component in rest.iter().rev() {
                    resolved.push(component);
                }
                return Ok(resolved);
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let (Some(parent), Some(name)) = (current.parent(), current.file_name()) else {
                    return Err(error);
                };
                rest.push(name.to_os_string());
                current = parent;
            }
            Err(error) => return Err(error),
        }
    }
}

/// A disk worker's exclusive access against new reuse links until a file
/// publication, destructive operation, or its rollback is committed.
pub(crate) struct ReusePublication<'a> {
    db: &'a Db,
    guard: Arc<tokio::sync::OwnedMutexGuard<()>>,
    moves: tokio::sync::OnceCell<Arc<Moves>>,
}

impl<'a> ReusePublication<'a> {
    pub(crate) async fn lock(db: &'a Db) -> Self {
        Self {
            db,
            guard: Arc::new(db.own_publication().await),
            moves: tokio::sync::OnceCell::new(),
        }
    }

    // A queued disk job is revoked with its caller. Once picked up, it owns
    // the same publication gate through the last filesystem operation.
    pub(crate) fn queued_job(&self) -> Weak<tokio::sync::OwnedMutexGuard<()>> {
        Arc::downgrade(&self.guard)
    }

    /// Register the actual name before releasing the publication lock. Keeping
    /// the returned path alive protects just that file during a lengthy remux.
    pub(crate) fn protect_intermediate(&self, path: PathBuf) -> Arc<Path> {
        self.db.intermediate_outputs.protect(path)
    }

    pub(crate) async fn is_protected(&self, path: &Path) -> bool {
        self.is_protected_except(path, None).await
    }

    pub(crate) async fn is_protected_except(&self, path: &Path, own: Option<&Arc<Path>>) -> bool {
        self.db
            .intermediate_outputs
            .contains_except(path, own)
            .await
            || self.is_moving(path).await
            || is_linked_path(self.db, path, &[]).await
    }

    pub(crate) async fn is_moving(&self, path: &Path) -> bool {
        protection::conservative(self.moving(path).await)
    }

    async fn moving(&self, path: &Path) -> std::io::Result<bool> {
        if self.db.is_bt_move_path(path).await {
            return Ok(true);
        }
        let moves = self
            .moves
            .get_or_try_init(|| Moves::load(self.db))
            .await
            .map_err(std::io::Error::other)?;
        moves.overlaps(path).await
    }

    pub(crate) async fn ensure_not_moving(&self, path: &Path) -> std::io::Result<()> {
        if self.moving(path).await? {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                format!("a file relocation is in progress at {}", path.display()),
            ));
        }
        Ok(())
    }

    pub(crate) async fn replace_unlinked(
        &self,
        source: &Path,
        path: &Path,
        policy: &crate::file_exists::OverwritePolicy,
        verified: Option<&crate::file_hash::VerifiedFile>,
    ) -> std::io::Result<()> {
        let target = policy.bind(path).await?;
        if self.is_protected(path).await {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "file is used by another download",
            ));
        }
        let owner = self.db.replacement_guard().await?;
        let gate = self.queued_job();
        let (source, path) = (source.to_owned(), path.to_owned());
        // Keep the original verified handle with the caller even if the job cannot
        // be joined. A fallback must never retry an unverified source.
        let expected = verified
            .map(|file| {
                file.persistent_version()
                    .ok_or(std::io::ErrorKind::Unsupported)
            })
            .transpose()?;
        tokio::task::spawn_blocking(move || {
            // A cancelled waiter cannot authorize a queued job. After pickup the
            // job itself keeps both the publication gate and product fences.
            let _gate = gate.upgrade().ok_or(std::io::ErrorKind::Interrupted)?;
            owner.check_replacement(&source, &path)?;
            let file =
                crate::file_hash::VerifiedFile::capture(&source).map_err(std::io::Error::other)?;
            fluxdown_storage_guard::single_identity(file.handle())?;
            if expected.is_some() && expected != file.persistent_version() {
                return Err(std::io::Error::other("replacement source changed"));
            }
            target.recheck(&path)?;
            file.recheck_stage(&source)?;
            fs::rename(&source, &path)
        })
        .await?
    }
}

/// Check the version and remove it in the same blocking operation.
pub(crate) async fn remove_staged_file(path: &Path, claimed: VerifiedFile) -> std::io::Result<()> {
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        claimed.recheck_stage(&path)?;
        fs::remove_file(path)
    })
    .await
    .map_err(std::io::Error::other)?
}

/// After adoption, only remove the exact version previously claimed by this worker.
pub(crate) async fn discard_staged_file(task_id: &str, path: &Path, claimed: VerifiedFile) {
    if let Err(error) = remove_staged_file(path, claimed).await
        && error.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(task_id, %error, "could not clean staged download after SHA-256 reuse");
    }
}

pub(super) fn expected_sha256(checksum: &str) -> Option<&str> {
    let (algorithm, hex) = crate::downloader::parse_checksum_spec(checksum).ok()?;
    (algorithm == HashAlgorithm::Sha256).then_some(hex)
}

enum ReuseQuery<'a> {
    Expected { digest: &'a str, size: Option<u64> },
    Staged { path: &'a Path, size: u64 },
}

/// Only HTTP GET transfers managed by the download actor receive this context.
#[derive(Debug)]
pub(crate) struct ReuseSession {
    pub(super) default_dir: String,
    pub(super) gate: Arc<Semaphore>,
    pub(super) done_tx: mpsc::Sender<TaskDone>,
    pub(super) generation: u64,
    pub(super) reservation: Option<Arc<Path>>,
    pub(super) checked_header: AtomicBool,
    pub(super) probe_checksum: Option<String>,
    pub(crate) record_sha256: bool,
}

impl ReuseSession {
    pub(crate) async fn try_reuse(
        &self,
        db: &Db,
        task_id: &str,
        cancel: &CancellationToken,
        digest: &str,
        size: Option<u64>,
    ) -> ReuseReply {
        let (tx, rx) = oneshot::channel();
        match find(
            db,
            (&self.default_dir, &self.gate),
            task_id,
            ReuseQuery::Expected { digest, size },
            cancel,
            tx,
        )
        .await
        {
            Some(Ok(ReuseSearch {
                candidate: Some(candidate),
                ..
            })) => self.publish_candidate(task_id, candidate, rx).await,
            _ => Ok(None),
        }
    }

    pub(crate) async fn try_reuse_staged(
        &self,
        db: &Db,
        task_id: &str,
        cancel: &CancellationToken,
        path: &Path,
        size: u64,
        checksum: Option<(&str, &VerifiedFile)>,
    ) -> Result<StagedReuse, DownloadError> {
        let (tx, rx) = oneshot::channel();
        let Some(found) = find(
            db,
            (&self.default_dir, &self.gate),
            task_id,
            ReuseQuery::Staged { path, size },
            cancel,
            tx,
        )
        .await
        else {
            return Ok((None, None));
        };
        let ReuseSearch { candidate, stage } =
            found.map_err(|error| DownloadError::Other(format!("staged SHA-256: {error}")))?;
        if let (Some((_, checksum_version)), Some((_, version))) = (checksum, &stage)
            && !checksum_version.same_version(version)?
        {
            return Err(DownloadError::Other(FileHashError::Stale.to_string()));
        }
        let reused = if let Some(mut candidate) = candidate {
            candidate.verified_checksum = checksum.map(|(spec, _)| spec.to_owned());
            self.publish_candidate(task_id, candidate, rx).await?
        } else {
            None
        };
        if reused.is_some() {
            if let Some((_, claimed)) = stage {
                discard_staged_file(task_id, path, claimed).await;
            }
            return Ok((reused, None));
        }
        Ok((reused, stage))
    }

    async fn publish_candidate(
        &self,
        task_id: &str,
        mut candidate: ReuseCandidate,
        rx: oneshot::Receiver<ReuseReply>,
    ) -> ReuseReply {
        candidate.reservation.clone_from(&self.reservation);
        publish_candidate(&self.done_tx, self.generation, task_id, candidate, rx).await
    }
}

pub(super) async fn adopt_existing(
    params: &crate::downloader::DownloadParams,
    version: VerifiedFile,
    checksum: String,
    binding: crate::db::AdoptionBinding,
    completion: (&mpsc::Sender<TaskDone>, u64),
) -> ReuseReply {
    let Ok(size) = i64::try_from(version.len()) else {
        return Ok(None);
    };
    let (reply, rx) = oneshot::channel();
    let candidate = ReuseCandidate {
        save_dir: params.save_dir.clone(),
        file_name: params.file_name.clone(),
        digest: String::new(),
        verified_checksum: Some(checksum),
        binding,
        size,
        observed: Arc::new(ObservedFile::new(version)),
        reservation: None,
        cancel: params.cancel_token.clone(),
        reply: Mutex::new(Some(reply)),
    };
    publish_candidate(completion.0, completion.1, &params.task_id, candidate, rx).await
}

async fn publish_candidate(
    done_tx: &mpsc::Sender<TaskDone>,
    generation: u64,
    task_id: &str,
    candidate: ReuseCandidate,
    mut rx: oneshot::Receiver<ReuseReply>,
) -> ReuseReply {
    let cancel = candidate.cancel.clone();
    let observed = Arc::clone(&candidate.observed);
    let done = TaskDone {
        task_id: task_id.to_owned(),
        generation,
        phase: TaskDonePhase::ReuseCandidate(Box::new(candidate)),
    };
    let submitted = tokio::select! {
        biased;
        () = cancel.cancelled() => false,
        sent = send_task_done(done_tx, done) => sent,
    };
    if !submitted {
        return Ok(None);
    }
    let result = tokio::select! {
        biased;
        result = &mut rx => result,
        () = cancel.cancelled() => {
            // Leave immediately when we can still withdraw: the actor may
            // itself be waiting for this worker to stop (e.g. deletion).
            if observed.claim() {
                return Ok(None);
            }
            // The actor already owns the decision and may have committed.
            rx.await
        }
    };
    match result {
        Ok(result) => result,
        Err(error) => {
            tracing::debug!(%error, "content reuse responder closed");
            // A lost reply is not a rejection. Only a candidate that was
            // never claimed can be withdrawn without a decision.
            if observed.claim() {
                Ok(None)
            } else {
                observed.take_decision()
            }
        }
    }
}

impl ReuseSession {
    pub(crate) async fn check_probe(
        &self,
        db: &Db,
        task_id: &str,
        cancel: &CancellationToken,
        info: &crate::downloader::FileInfo,
    ) -> Result<(), crate::downloader::DownloadError> {
        let size = u64::try_from(info.total_bytes)
            .ok()
            .filter(|&size| size > 0);
        let digest = match &self.probe_checksum {
            Some(checksum) if size.is_some() => Some(checksum.as_str()),
            Some(_) => None,
            None => info.sha256.as_deref(),
        };
        self.check_early(db, task_id, cancel, digest, size).await
    }

    pub(crate) fn may_check_response(&self) -> bool {
        !self.checked_header.load(Ordering::Relaxed)
    }

    pub(crate) async fn check_response(
        &self,
        db: &Db,
        task_id: &str,
        cancel: &CancellationToken,
        response: &reqwest::Response,
    ) -> Result<(), crate::downloader::DownloadError> {
        if !self.may_check_response() {
            return Ok(());
        }
        let size = if response.status() == StatusCode::OK {
            response.content_length()
        } else {
            crate::downloader::parse_content_range_total(response.headers())
                .and_then(|size| u64::try_from(size).ok())
        };
        if let Some(checksum) = &self.probe_checksum {
            // The digest-only history lookup was already tried before networking.
            if size.is_none() {
                return Ok(());
            }
            self.check_early(db, task_id, cancel, Some(checksum), size)
                .await
        } else {
            let digest = response_sha256(response.status(), response.headers(), false);
            self.check_early(db, task_id, cancel, digest.as_deref(), size)
                .await
        }
    }

    async fn check_early(
        &self,
        db: &Db,
        task_id: &str,
        cancel: &CancellationToken,
        digest: Option<&str>,
        size: Option<u64>,
    ) -> Result<(), crate::downloader::DownloadError> {
        if let Some(digest) = digest
            && !self.checked_header.swap(true, Ordering::Relaxed)
            && let Some(output) = self.try_reuse(db, task_id, cancel, digest, size).await?
        {
            return Err(crate::downloader::DownloadError::ReusedFile {
                size: output.size,
                name: output.file_name,
                save_dir: output.save_dir,
                after_transfer: false,
            });
        }
        Ok(())
    }
}

/// RFC 9530: Repr-Digest hashes the full representation; Content-Digest only
/// hashes this message, so use it exclusively for a whole, identity GET.
pub(crate) fn response_sha256(
    status: StatusCode,
    headers: &header::HeaderMap,
    head: bool,
) -> Option<String> {
    if (status != StatusCode::OK && (head || status != StatusCode::PARTIAL_CONTENT))
        || headers
            .get_all(header::CONTENT_ENCODING)
            .iter()
            .any(|value| {
                !value
                    .to_str()
                    .is_ok_and(|value| value.trim().eq_ignore_ascii_case("identity"))
            })
    {
        return None;
    }
    let repr = digest_header(headers, "repr-digest")?;
    let content =
        if !head && status == StatusCode::OK && !headers.contains_key(header::CONTENT_RANGE) {
            digest_header(headers, "content-digest")?
        } else {
            None
        };
    match (repr, content) {
        (Some(a), Some(b)) if a != b => None,
        (Some(digest), _) | (_, Some(digest)) => Some(hex::encode(digest)),
        (None, None) => None,
    }
}

// Outer None means malformed or ambiguous, not merely absent.
fn digest_header(headers: &header::HeaderMap, name: &'static str) -> Option<Option<[u8; 32]>> {
    let mut result = None;
    for value in headers.get_all(name).iter() {
        for member in value.to_str().ok()?.split(',') {
            let (key, value) = member.trim().split_once('=')?;
            if key != "sha-256" {
                continue;
            }
            if result.is_some() {
                return None;
            }
            let encoded = value
                .split(';')
                .next()?
                .strip_prefix(':')?
                .strip_suffix(':')?;
            let mut bytes = [0; 33];
            let count = base64::engine::general_purpose::STANDARD
                .decode_slice(encoded, &mut bytes)
                .ok()?;
            result = Some(bytes.get(..count)?.try_into().ok()?);
        }
    }
    Some(result)
}

/// A matching file observed by the hashing worker, pending association by the actor.
#[derive(Debug)]
pub struct ReuseCandidate {
    save_dir: String,
    file_name: String,
    digest: String,
    verified_checksum: Option<String>,
    binding: crate::db::AdoptionBinding,
    size: i64,
    observed: Arc<ObservedFile>,
    reservation: Option<Arc<Path>>,
    cancel: CancellationToken,
    reply: Mutex<Option<oneshot::Sender<ReuseReply>>>,
}

impl ReuseCandidate {
    pub(super) fn respond(&self, result: Result<Option<i64>, crate::db::DbError>) {
        if let Some(reply) = self.reply.lock().unwrap_or_else(|e| e.into_inner()).take() {
            let result = result.and_then(|size| match size {
                Some(_) => self.observed.take_decision(),
                None => Ok(None),
            });
            if reply.send(result).is_err() {
                tracing::debug!("content reuse receiver closed");
            }
        }
    }
}

#[derive(Debug)]
enum Adoption {
    Pending,
    Claimed,
    Decided(Option<ReusedOutput>),
}

#[derive(Debug)]
struct ObservedFile {
    file: VerifiedFile,
    handoff: Mutex<Adoption>,
}

impl ObservedFile {
    fn new(file: VerifiedFile) -> Self {
        Self {
            file,
            handoff: Mutex::new(Adoption::Pending),
        }
    }

    // Exactly one side claims the handoff: the actor to publish, or the
    // cancelling worker to withdraw an in-flight candidate.
    fn claim(&self) -> bool {
        let mut state = self.handoff.lock().unwrap_or_else(|e| e.into_inner());
        if !matches!(*state, Adoption::Pending) {
            return false;
        }
        *state = Adoption::Claimed;
        true
    }

    fn take_decision(&self) -> ReuseReply {
        let mut state = self.handoff.lock().unwrap_or_else(|e| e.into_inner());
        match std::mem::replace(&mut *state, Adoption::Claimed) {
            Adoption::Decided(output) => Ok(output),
            _ => Err(std::io::Error::other("file adoption outcome unknown").into()),
        }
    }

    fn matches_path(&self, path: &Path) -> bool {
        outside_bt_staging(path) && self.file.recheck_stage(path).is_ok()
    }
}

struct ReuseSearch {
    candidate: Option<ReuseCandidate>,
    stage: Option<(String, VerifiedFile)>,
}

async fn reuse_root_allowed(db: &Db, task_id: &str, directory: &str, name: Option<&str>) -> bool {
    let history = name.is_some();
    if let Err(error) = crate::category_route::validate_directory(directory) {
        tracing::warn!(%error, history, "invalid directory for SHA-256 reuse");
        return false;
    }
    match db.reuse_root_allowed(task_id, directory, name).await {
        Ok(true) => true,
        Ok(false) => {
            tracing::debug!(history, "untrusted directory for SHA-256 reuse");
            false
        }
        Err(error) => {
            tracing::warn!(%error, history, "could not verify directory for SHA-256 reuse");
            false
        }
    }
}

async fn filter_reuse_roots(
    db: &Db,
    task_id: &str,
    history: &mut Vec<(String, String)>,
    default_dir: &str,
) -> String {
    // A different completed file in the same directory cannot vouch for this one.
    let mut accepted = 0;
    for index in 0..history.len() {
        let (dir, name) = &history[index];
        if reuse_root_allowed(db, task_id, dir, Some(name)).await {
            history.swap(accepted, index);
            accepted += 1;
        }
    }
    history.truncate(accepted);
    if !default_dir.is_empty() && reuse_root_allowed(db, task_id, default_dir, None).await {
        default_dir.to_owned()
    } else {
        String::new()
    }
}

async fn find(
    db: &Db,
    (default_dir, gate): (&str, &Arc<Semaphore>),
    task_id: &str,
    query: ReuseQuery<'_>,
    cancel: &CancellationToken,
    reply: oneshot::Sender<ReuseReply>,
) -> Option<Result<ReuseSearch, FileHashError>> {
    let (expected, staged, size) = match query {
        ReuseQuery::Expected { digest, size } => (Some(digest.to_ascii_lowercase()), None, size),
        ReuseQuery::Staged { path, size } => (None, Some(path), Some(size)),
    };
    if staged.is_some_and(|path| !path.is_absolute()) {
        tracing::warn!("relative staged path for SHA-256 reuse");
        return None;
    }
    let binding = match db.adoption_binding(task_id).await {
        Ok(binding) if binding.decision().is_empty() => binding,
        Ok(_) => return None,
        Err(error) => {
            tracing::warn!(%error, "could not capture file adoption binding");
            return None;
        }
    };
    let mut history = match db
        .reuse_candidate_paths(task_id, expected.as_deref(), size)
        .await
    {
        Ok(paths) => paths,
        Err(error) => {
            tracing::warn!(%error, "could not load candidate download paths for SHA-256 reuse");
            return None;
        }
    };
    let default_dir = if size.is_some() { default_dir } else { "" };
    if history.is_empty() && default_dir.is_empty() {
        return None;
    }
    let permit = tokio::select! {
        biased;
        () = cancel.cancelled() => return None,
        permit = Arc::clone(gate).acquire_owned() => permit.ok()?,
    };
    let default_dir = tokio::select! {
        biased;
        () = cancel.cancelled() => return None,
        root = filter_reuse_roots(db, task_id, &mut history, default_dir) => root,
    };
    if history.is_empty() && default_dir.is_empty() {
        return None;
    }
    let unfinished = match db.unfinished_dash_paths().await {
        Ok(paths) => paths,
        Err(error) => {
            tracing::warn!(%error, "could not load unfinished DASH paths for SHA-256 reuse");
            return None;
        }
    };
    if cancel.is_cancelled() {
        return None;
    }
    // Never drop a protection to make a candidate eligible, or resolve an
    // unanchored DASH reference relative to the process working directory.
    for (dir, _) in &unfinished {
        if let Err(error) = crate::category_route::validate_directory(dir) {
            tracing::warn!(%error, "invalid unfinished DASH directory for SHA-256 reuse");
            return None;
        }
    }
    let staged = staged.map(Path::to_owned);
    let worker_cancel = cancel.clone();
    let worker = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let protected: HashSet<_> = unfinished
            .into_iter()
            .filter_map(|(dir, name)| protected_reference(&dir, &name))
            .map(|path| fs::canonicalize(&path).unwrap_or(path))
            .collect();
        let mut claimed_stage = None;
        let matched = match search(history, &default_dir, &worker_cancel, |path| {
            check_file(
                path,
                expected.as_deref(),
                staged.as_deref(),
                &mut claimed_stage,
                size,
                &worker_cancel,
                &protected,
            )
        }) {
            Ok(matched) => matched,
            Err(FileHashError::Cancelled) => return None,
            Err(error) => return Some(Err(error)),
        };
        let candidate = matched.and_then(|(save_dir, file_name, observed)| {
            let size = i64::try_from(observed.file.len()).ok()?;
            let digest =
                expected.or_else(|| claimed_stage.as_ref().map(|(digest, _)| digest.clone()))?;
            Some(ReuseCandidate {
                save_dir,
                file_name,
                digest,
                verified_checksum: None,
                binding,
                size,
                observed: Arc::new(observed),
                reservation: None,
                cancel: worker_cancel,
                reply: Mutex::new(Some(reply)),
            })
        });
        Some(Ok(ReuseSearch {
            candidate,
            stage: claimed_stage,
        }))
    });
    tokio::select! {
        biased;
        () = cancel.cancelled() => None,
        result = worker => match result {
            Ok(found) => found,
            Err(error) => {
                tracing::warn!(%error, "SHA-256 reuse worker failed");
                None
            }
        },
    }
}

fn search(
    history: Vec<(String, String)>,
    default_dir: &str,
    cancel: &CancellationToken,
    mut check: impl FnMut(&Path) -> Result<Option<ObservedFile>, FileHashError>,
) -> Result<Option<(String, String, ObservedFile)>, FileHashError> {
    // Prefer recorded paths so existing tasks keep exactly the same path spelling.
    let mut checked = HashSet::new();
    for (dir, name) in history {
        if cancel.is_cancelled() {
            return Ok(None);
        }
        let directory = Path::new(&dir);
        if !directory.is_absolute() || !eligible_name(&name) {
            continue;
        }
        let path = directory.join(&name);
        if checked.contains(&path) {
            continue;
        }
        if outside_bt_staging(&path)
            && let Some(observed) = check(&path)?
        {
            return Ok(Some((dir, name, observed)));
        }
        checked.insert(path);
    }
    let root = Path::new(default_dir);
    let Some(entries) = (!cancel.is_cancelled() && root.is_absolute() && outside_bt_staging(root))
        .then(|| read_dir(root))
        .flatten()
    else {
        return Ok(None);
    };
    let mut dirs = vec![entries];
    // Unregistered files have no index. Reuse is opportunistic: a miss must
    // not turn each download into a recursive scan of an entire NAS volume.
    for _ in 0..128 {
        let Some(dir) = dirs.last_mut() else { break };
        if cancel.is_cancelled() {
            return Ok(None);
        }
        let Some(entry) = dir.next() else {
            dirs.pop();
            continue;
        };
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                tracing::debug!(%error, "could not read download directory entry for SHA-256 reuse");
                continue;
            }
        };
        let path = entry.path();
        let file_type = match entry.file_type() {
            Ok(file_type) => file_type,
            Err(error) => {
                tracing::debug!(%error, "could not inspect download directory entry for SHA-256 reuse");
                continue;
            }
        };
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if !eligible_name(name) {
            continue;
        }
        if file_type.is_dir() {
            if let Some(children) = read_dir(&path) {
                dirs.push(children);
            }
        } else if file_type.is_file()
            && !checked.contains(&path)
            && !name.ends_with(".audio.m4a")
            && let Some(dir) = path.parent().and_then(Path::to_str)
            && let Some(observed) = check(&path)?
        {
            return Ok(Some((dir.to_owned(), name.to_owned(), observed)));
        }
    }
    Ok(None)
}

fn eligible_name(name: &str) -> bool {
    is_safe_file_name(name)
        && !name.starts_with(BT_STAGING_PREFIX)
        && !name.starts_with(".fluxdown-restart-")
        && !name.ends_with(TEMP_EXT)
        && !name.ends_with(".mp4.tmp")
        && !name.ends_with(".part")
        && !name.ends_with(".fdmoving")
        && !name.starts_with(".fdremux-")
}

fn outside_bt_staging(path: &Path) -> bool {
    let is_staging = |path: &Path| {
        path.components().any(|component| {
            component
                .as_os_str()
                .as_encoded_bytes()
                .starts_with(BT_STAGING_PREFIX.as_bytes())
        })
    };
    !is_staging(path) && fs::canonicalize(path).is_ok_and(|canonical| !is_staging(&canonical))
}

fn read_dir(path: &Path) -> Option<ReadDir> {
    match fs::read_dir(path) {
        Ok(entries) => Some(entries),
        Err(error) => {
            tracing::debug!(%error, "could not read download directory for SHA-256 reuse");
            None
        }
    }
}

fn check_file(
    path: &Path,
    expected: Option<&str>,
    staged: Option<&Path>,
    claimed_stage: &mut Option<(String, VerifiedFile)>,
    size_hint: Option<u64>,
    cancel: &CancellationToken,
    protected: &HashSet<PathBuf>,
) -> Result<Option<ObservedFile>, FileHashError> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() && size_hint.is_none_or(|size| size == meta.len()) => {}
        Ok(_) => return Ok(None),
        Err(error) => {
            tracing::trace!(%error, "could not inspect candidate for SHA-256 reuse");
            return Ok(None);
        }
    }
    if !protected.is_empty()
        && (protected.contains(path)
            || fs::canonicalize(path).is_ok_and(|path| protected.contains(&path)))
    {
        return Ok(None);
    }
    // Do not read the staged file unless there is a viable same-size candidate.
    if let Some(staged) = staged
        && claimed_stage.is_none()
    {
        *claimed_stage = Some(hash_verified_file(staged, HashAlgorithm::Sha256, || {
            cancel.is_cancelled()
        })?);
    }
    let digest = expected.or_else(|| claimed_stage.as_ref().map(|(digest, _)| digest.as_str()));
    Ok(
        match hash_verified_file(path, HashAlgorithm::Sha256, || cancel.is_cancelled()) {
            Ok((actual, file)) if digest == Some(actual.as_str()) => Some(ObservedFile::new(file)),
            Ok(_)
            | Err(FileHashError::Cancelled | FileHashError::NotEligible | FileHashError::Stale) => {
                None
            }
            Err(error) => {
                tracing::debug!(%error, "could not read candidate for SHA-256 reuse");
                None
            }
        },
    )
}

impl DownloadManager {
    pub(super) async fn commit_content_reuse(
        &self,
        task_id: &str,
        generation: u64,
        candidate: &ReuseCandidate,
    ) -> Result<Option<i64>, crate::db::DbError> {
        if !self.runs.can_publish(task_id, generation) || candidate.cancel.is_cancelled() {
            return Ok(None);
        }
        let Some(path) = task_target_path(&candidate.save_dir, &candidate.file_name) else {
            return Ok(None);
        };
        // Do not stall the actor for optional deduplication.
        let Some(_gate) = self.db.try_lock_reuse_publication() else {
            return Ok(None);
        };
        if self.db.is_bt_move_path(&path).await
            || self.db.intermediate_outputs.contains(&path).await
            || self.db.has_finalize_receipt(task_id).await?
        {
            return Ok(None);
        }
        // A dropped worker also drops its in-memory lease. Its installed
        // output can still be changed by recovery or an unresolved hook.
        for owner in self
            .db
            .list_task_ids_by_file(&candidate.save_dir, &candidate.file_name)
            .await?
        {
            if owner != task_id && self.db.has_finalize_receipt(&owner).await? {
                return Ok(None);
            }
        }
        // Search only uses a snapshot. A DASH worker may have published its
        // completed track (and already paused) before this candidate arrived.
        for (dir, name) in self.db.unfinished_dash_paths().await? {
            if let Some(track) = protected_reference(&dir, &name)
                && paths_overlap(&track, &path).await
            {
                return Ok(None);
            }
        }
        let mut partial = path.as_os_str().to_owned();
        partial.push(TEMP_EXT);
        if self
            .reserved_temp_paths
            .conflicts_except(Path::new(&partial), candidate.reservation.as_ref())
            .await
        {
            return Ok(None);
        }
        // Do not attach to a source an in-flight edit has already planned to move.
        let edited = self.edit_jobs.running_ids();
        #[cfg(feature = "bt")]
        let edited = {
            let mut ids = edited;
            ids.extend(self.bt_moves.running_ids());
            ids
        };
        for task in self.db.load_tasks_by_ids(&edited).await? {
            if let Some(other) = protected_reference(&task.save_dir, &task.file_name)
                && paths_overlap(&other, &path).await
            {
                return Ok(None);
            }
            for name in self.db.load_task_artifacts(&task.task_id).await? {
                if let Some(other) = protected_reference(&task.save_dir, &name)
                    && paths_overlap(&other, &path).await
                {
                    return Ok(None);
                }
            }
        }
        // The move journals are written before any target becomes visible and
        // retained until cleanup ends. A matching target can still be rolled
        // back, and its source can still be removed after the edit commits.
        if protection::conservative(Moves::load(&self.db).await?.overlaps(&path).await) {
            return Ok(None);
        }
        #[cfg(feature = "plugins")]
        if self.db.completion_hook_outputs.contains(&path).await
            || self.completion_hook_blocks_reuse(task_id, &path).await?
        {
            return Ok(None);
        }
        let observed = Arc::clone(&candidate.observed);
        if !tokio::task::spawn_blocking(move || observed.matches_path(&path))
            .await
            .map_err(std::io::Error::other)?
        {
            return Ok(None);
        }
        if !candidate.observed.claim() {
            return Ok(None);
        }
        let file_hash = candidate.verified_checksum.as_deref().map_or_else(
            || {
                std::borrow::Cow::Owned(crate::file_hash::hash_spec(
                    HashAlgorithm::Sha256,
                    &candidate.digest,
                ))
            },
            std::borrow::Cow::Borrowed,
        );
        let linked = self
            .runs
            .control_db(&self.db, task_id)
            .adopt_file(
                task_id,
                crate::db::Adoption {
                    binding: &candidate.binding,
                    destination: (&candidate.save_dir, &candidate.file_name),
                    size: candidate.size,
                    hash: &file_hash,
                    version: &candidate
                        .observed
                        .file
                        .persistent_version()
                        .ok_or(std::io::ErrorKind::Unsupported)
                        .map_err(std::io::Error::from)?,
                },
                &candidate.cancel,
            )
            .await?;
        // Keep the confirmed result with this exact observation until the
        // worker receives it, even if the actor drops its reply channel.
        let output = linked.then(|| ReusedOutput {
            size: candidate.size,
            save_dir: candidate.save_dir.clone(),
            file_name: candidate.file_name.clone(),
        });
        *candidate
            .observed
            .handoff
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Adoption::Decided(output);
        Ok(linked.then_some(candidate.size))
    }

    #[cfg(feature = "plugins")]
    async fn completion_hook_blocks_reuse(
        &self,
        task_id: &str,
        path: &Path,
    ) -> Result<bool, crate::db::DbError> {
        let Some(plugins) = &self.plugin_manager else {
            return Ok(false);
        };
        if !plugins.has_completion_writers().await {
            return Ok(false);
        }
        let active_ids: Vec<_> = self.runs.active_ids().cloned().collect();
        for task in self.db.load_tasks_by_ids(&active_ids).await? {
            if task.html_only || !plugins.completion_writer_matches(&task.url).await {
                continue;
            }
            // A reused download does not dispatch onDone. Matching writers need
            // a locally owned output even if the downloaded bytes already exist.
            if task.task_id == task_id {
                return Ok(true);
            }
            // A producer can publish before TaskDone dispatch installs its hook's lease.
            if paths_overlap(Path::new(&task.save_dir), path).await {
                let decision = self.db.get_exists_decision(&task.task_id).await?;
                if !crate::file_exists::ExistsDecision::from_db(&decision).has_unowned_path() {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }
}

/// `root` can be the containing directory of a reused file (e.g. a BT artifact).
pub(crate) async fn paths_overlap(root: &Path, file: &Path) -> bool {
    if file.starts_with(root) {
        return true;
    }
    let root = root.to_owned();
    let file = file.to_owned();
    let check = tokio::task::spawn_blocking(move || {
        Ok(protection::Scope::read(&root)?.contains(&protection::Scope::read(&file)?))
    });
    protection::conservative(check.await.map_err(std::io::Error::other).and_then(|r| r))
}

/// Fail closed for destructive operations. Compare on the actual file system
/// so a linked path cannot be removed through another spelling or its parent.
pub(crate) async fn is_linked_path(db: &Db, path: &Path, exclude: &[String]) -> bool {
    let links = match References::load(db).await {
        Ok(links) => links,
        Err(error) => {
            tracing::warn!(%error, "could not check for references to an existing download");
            return true;
        }
    };
    links.protects(path, exclude).await
}

pub(super) async fn task_has_linked_artifacts(db: &Db, task: &crate::model::TaskInfo) -> bool {
    let names = match db.load_task_artifacts(&task.task_id).await {
        Ok(names) => names,
        Err(error) => {
            tracing::warn!(%error, "could not check task artifact references");
            return true;
        }
    };
    for name in names {
        if let Some(path) = protected_reference(&task.save_dir, &name)
            && is_linked_path(db, &path, &[]).await
        {
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::download_manager::{ActiveTaskEntry, DownloadManagerConfig};
    use futures_util::FutureExt as _;
    use reqwest::{
        StatusCode,
        header::{self, HeaderMap, HeaderValue},
    };

    fn test_manager(db: Db, root: &Path) -> DownloadManager {
        DownloadManager::new(
            db,
            DownloadManagerConfig {
                max_concurrent: 2,
                speed_limit_bps: 0,
                upload_limit_bps: 0,
                default_save_dir: root.to_string_lossy().into_owned(),
                app_data_dir: String::new(),
                data_dir: root.to_path_buf(),
                bt_config: Default::default(),
                proxy_config: Default::default(),
                user_agent: String::new(),
            },
            Arc::new(crate::NoopSink),
            Arc::new(crate::NoopSelection),
        )
        .expect("manager")
    }

    fn activate(mgr: &mut DownloadManager, id: &str) -> CancellationToken {
        let token = CancellationToken::new();
        mgr.runs.fixture_active().insert(
            id.into(),
            ActiveTaskEntry {
                hls_discard: None,
                token: token.clone(),
                generation: 1,
                handle: None,
                is_bt: false,
                queue_id: String::new(),
                site_user_agent_rules: None,
                active_identity: None,
            },
        );
        token
    }

    async fn candidate_at(db: &Db, id: &str, path: &Path) -> ReuseCandidate {
        let (digest, file) =
            hash_verified_file(path, HashAlgorithm::Sha256, || false).expect("hash candidate");
        ReuseCandidate {
            save_dir: path.parent().unwrap().to_string_lossy().into_owned(),
            file_name: path.file_name().unwrap().to_string_lossy().into_owned(),
            digest,
            verified_checksum: None,
            binding: db.adoption_binding(id).await.unwrap(),
            size: i64::try_from(file.len()).unwrap(),
            observed: Arc::new(ObservedFile::new(file)),
            reservation: None,
            cancel: CancellationToken::new(),
            reply: Mutex::new(None),
        }
    }

    async fn reuse_fixture(root: &Path) -> (Db, DownloadManager, CancellationToken) {
        let db = Db::connect("sqlite::memory:").await.expect("db");
        db.insert_task(
            "reuse",
            "https://example.com/incoming.bin",
            "incoming.bin",
            &root.to_string_lossy(),
            1,
            4,
            "",
            "",
            "",
            1,
        )
        .await
        .expect("insert download");
        let mut mgr = test_manager(db.clone(), root);
        let token = activate(&mut mgr, "reuse");
        (db, mgr, token)
    }

    #[tokio::test]
    async fn adoption_rejects_a_stale_binding_and_rolls_back_a_rewritten_receipt()
    -> anyhow::Result<()> {
        let (root, db, dir) = Db::isolated_output().await;
        let path = dir.join("existing.bin");
        fs::write(&path, b"data")?;
        db.insert_task(
            "reuse",
            "https://example.com/file",
            "old.bin",
            dir.to_str().unwrap(),
            1,
            4,
            "",
            "",
            "",
            1,
        )
        .await?;
        let writer = db.claim_run("reuse", 1).await?;
        let stale = writer.adoption_binding("reuse").await?;
        writer.release_run().await?;
        let writer = db.claim_run("reuse", 2).await?;
        let file = VerifiedFile::capture(&path)?.persistent_version().unwrap();
        let cancel = CancellationToken::new();
        let adopt = async |binding: &crate::db::AdoptionBinding| {
            writer
                .adopt_file(
                    "reuse",
                    crate::db::Adoption {
                        binding,
                        destination: (dir.to_str().unwrap(), "existing.bin"),
                        size: 4,
                        hash: "",
                        version: &file,
                    },
                    &cancel,
                )
                .await
        };
        assert!(!adopt(&stale).await?);
        let current = writer.adoption_binding("reuse").await?;
        sqlx::query("UPDATE tasks SET file_name='edited.bin' WHERE id='reuse'")
            .execute(db.pool())
            .await?;
        assert!(!adopt(&current).await?);
        let edited = writer.adoption_binding("reuse").await?;
        sqlx::query(
            "CREATE TRIGGER corrupt_adoption AFTER UPDATE OF adoption_receipt ON tasks
            BEGIN UPDATE tasks SET adoption_receipt='' WHERE id=NEW.id; END",
        )
        .execute(db.pool())
        .await?;
        assert!(adopt(&edited).await.is_err());
        let task = db.load_task_by_id("reuse").await?.unwrap();
        assert_eq!(task.file_name, "edited.bin");
        assert_ne!(task.status, 3);
        assert_eq!(fs::read(path)?, b"data");
        drop(root);
        Ok(())
    }

    #[tokio::test]
    async fn rejected_staged_reuse_cannot_publish_a_replacement() {
        staged_reuse_with_changed_path(false).await;
    }

    #[tokio::test]
    async fn accepted_staged_reuse_preserves_an_in_place_rewrite() {
        staged_reuse_with_changed_path(true).await;
    }

    async fn staged_reuse_with_changed_path(accept: bool) {
        let root = std::env::temp_dir().join(format!("reuse-stage-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&root).unwrap();
        let stage = root.join(format!("incoming.bin{TEMP_EXT}"));
        let existing = root.join("existing.bin");
        fs::write(&stage, b"data").unwrap();
        fs::write(&existing, b"data").unwrap();
        let (db, mgr, cancel) = reuse_fixture(&root).await;
        let (done_tx, mut done_rx) = mpsc::channel(1);
        let session = ReuseSession {
            default_dir: root.to_string_lossy().into_owned(),
            gate: Arc::new(Semaphore::new(1)),
            done_tx,
            generation: 1,
            reservation: None,
            checked_header: AtomicBool::new(false),
            probe_checksum: None,
            record_sha256: true,
        };
        let mut attempt =
            std::pin::pin!(session.try_reuse_staged(&db, "reuse", &cancel, &stage, 4, None));
        let done = tokio::select! {
            done = done_rx.recv() => done.expect("candidate"),
            result = &mut attempt => panic!("worker exited before sending: {result:?}"),
        };
        let TaskDonePhase::ReuseCandidate(candidate) = done.phase else {
            panic!("worker did not submit a candidate");
        };
        if accept {
            // Write to the same inode and force a different version independent
            // of the filesystem's timestamp granularity.
            fs::write(&stage, b"new!").unwrap();
            let changed = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_000_000_000);
            fs::OpenOptions::new()
                .write(true)
                .open(&stage)
                .unwrap()
                .set_times(fs::FileTimes::new().set_modified(changed))
                .unwrap();
        } else {
            fs::rename(&stage, root.join("previous")).unwrap();
            fs::write(&stage, b"new!").unwrap();
            fs::remove_file(&existing).unwrap();
        }
        let committed = mgr
            .commit_content_reuse("reuse", 1, &candidate)
            .await
            .unwrap();
        candidate.respond(Ok(committed));
        let (adopted, stage_hash) = attempt.await.unwrap();
        if accept {
            assert_eq!(adopted.unwrap().file_name, "existing.bin");
        } else {
            assert!(adopted.is_none());
            let mut version = Some(stage_hash.expect("verified staged version").1);
            let destination = root.join("incoming.bin");
            assert!(
                crate::downloader::claim_rename_checked(&stage, &destination, &mut version)
                    .await
                    .is_err()
            );
            assert!(!destination.exists());
        }
        assert_eq!(fs::read(&stage).unwrap(), b"new!");
        drop(candidate);
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn busy_file_mover_does_not_block_reuse_publication() {
        let (db, mut mgr, cancel) = reuse_fixture(&std::env::temp_dir()).await;
        let executable = std::env::current_exe().expect("test binary");
        let executable = VerifiedFile::capture(&executable).expect("open test binary");
        let (reply, response) = tokio::sync::oneshot::channel();
        let done = crate::download_manager::TaskDone {
            task_id: "reuse".into(),
            generation: 1,
            phase: crate::download_manager::TaskDonePhase::ReuseCandidate(Box::new(
                ReuseCandidate {
                    save_dir: std::env::temp_dir().to_string_lossy().into_owned(),
                    file_name: "candidate.bin".into(),
                    digest: "0".repeat(64),
                    verified_checksum: None,
                    binding: db.adoption_binding("reuse").await.unwrap(),
                    size: i64::try_from(executable.len()).expect("size"),
                    observed: Arc::new(ObservedFile::new(executable)),
                    reservation: None,
                    cancel,
                    reply: std::sync::Mutex::new(Some(reply)),
                },
            )),
        };
        let guard = db.lock_reuse_publication().await;
        assert!(
            mgr.handle_task_done(&done, None).now_or_never().is_some(),
            "actor waited for a disk worker"
        );
        assert_eq!(response.await.expect("reply").expect("reuse result"), None);
        drop(guard);
    }

    #[tokio::test]
    async fn cancelled_segment_reuse_keeps_only_an_already_committed_adoption() {
        let root = std::env::temp_dir().join(format!("reuse-cancel-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&root).unwrap();
        let path = root.join("existing.bin");
        fs::write(&path, b"data").unwrap();
        let (db, mgr, active) = reuse_fixture(&root).await;
        let digest = candidate_at(&db, "reuse", &path).await.digest;
        let (done_tx, mut done_rx) = mpsc::channel(1);
        let session = ReuseSession {
            default_dir: root.to_string_lossy().into_owned(),
            gate: Arc::new(Semaphore::new(1)),
            done_tx,
            generation: 1,
            reservation: None,
            checked_header: AtomicBool::new(false),
            probe_checksum: None,
            record_sha256: false,
        };
        for cancel_before_commit in [true, false] {
            let worker = active.child_token();
            let mut attempt =
                std::pin::pin!(session.try_reuse(&db, "reuse", &worker, &digest, Some(4)));
            let done = tokio::select! {
                done = done_rx.recv() => done.expect("candidate"),
                result = &mut attempt => panic!("worker exited before sending: {result:?}"),
            };
            let TaskDonePhase::ReuseCandidate(candidate) = done.phase else {
                panic!("worker did not submit a reuse candidate");
            };
            if cancel_before_commit {
                worker.cancel();
                assert!(matches!(attempt.as_mut().now_or_never(), Some(Ok(None))));
            }
            let committed = mgr
                .commit_content_reuse("reuse", 1, &candidate)
                .await
                .expect("reuse decision");
            if cancel_before_commit {
                assert_eq!(committed, None);
            } else {
                worker.cancel();
                assert!(
                    attempt.as_mut().now_or_never().is_none(),
                    "worker exited before learning whether adoption committed"
                );
                candidate.respond(Ok(committed));
                assert_eq!(
                    attempt.await.unwrap(),
                    Some(ReusedOutput {
                        size: 4,
                        save_dir: root.to_string_lossy().into_owned(),
                        file_name: "existing.bin".to_owned(),
                    })
                );
            }
            let row = db.load_task_by_id("reuse").await.unwrap().unwrap();
            assert_eq!(row.status, if cancel_before_commit { 1 } else { 3 });
        }
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn lost_reuse_reply_never_restarts_a_claimed_download() {
        for committed in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let path = root.path().join("final.bin");
            fs::write(&path, b"data").unwrap();
            let (db, mgr, _) = reuse_fixture(root.path()).await;
            let (tx, mut rx) = mpsc::channel(1);
            let (reply, result) = oneshot::channel();
            let mut candidate = candidate_at(&db, "reuse", &path).await;
            candidate.reply = Mutex::new(Some(reply));
            let mut worker = std::pin::pin!(publish_candidate(&tx, 1, "reuse", candidate, result));
            let done = tokio::select! {
                done = rx.recv() => done.unwrap(),
                result = &mut worker => panic!("no adoption request: {result:?}"),
            };
            let TaskDonePhase::ReuseCandidate(candidate) = done.phase else {
                panic!("expected a candidate");
            };
            if committed {
                assert_eq!(
                    mgr.commit_content_reuse("reuse", 1, &candidate)
                        .await
                        .unwrap(),
                    Some(4)
                );
            } else {
                assert!(candidate.observed.claim());
            }
            drop(candidate);
            let result = worker.await;
            let task = db.load_task_by_id("reuse").await.unwrap().unwrap();
            if committed {
                assert_eq!(result.unwrap().unwrap().file_name, "final.bin");
                assert_eq!((task.status, task.file_name.as_str()), (3, "final.bin"));
            } else {
                assert!(result.is_err());
                assert_eq!((task.status, task.file_name.as_str()), (1, "incoming.bin"));
            }
            assert_eq!(fs::read(path).unwrap(), b"data");
        }
    }

    #[tokio::test]
    async fn unresolved_finalize_excludes_the_candidate_after_writer_handoff() -> anyhow::Result<()>
    {
        let root = tempfile::tempdir()?;
        let base = root.path().to_str().unwrap();
        let path = root.path().join("final.bin");
        fs::write(&path, b"data")?;
        let (db, mgr, _) = reuse_fixture(root.path()).await;
        db.insert_task(
            "producer",
            "https://example.org",
            "final.bin",
            base,
            1,
            4,
            "",
            "",
            "",
            1,
        )
        .await?;
        let writer = db.claim_run("producer", 1).await?;
        let candidate = candidate_at(&db, "reuse", &path).await;
        writer
            .transition_finalize("producer", base, "final.bin", "", "calling")
            .await?;
        writer.release_run().await?;
        assert_eq!(
            mgr.commit_content_reuse("reuse", 1, &candidate).await?,
            None
        );
        let task = db.load_task_by_id("reuse").await?.unwrap();
        assert_eq!((task.status, task.file_name.as_str()), (1, "incoming.bin"));
        assert_eq!(fs::read(path)?, b"data");
        Ok(())
    }

    #[tokio::test]
    async fn replaced_reuse_candidate_is_rejected_even_with_matching_size() {
        let root = std::env::temp_dir().join(format!("reuse-identity-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&root).unwrap();
        let path = root.join("existing.bin");
        fs::write(&path, b"data").unwrap();
        let (db, mgr, _) = reuse_fixture(&root).await;
        let candidate = candidate_at(&db, "reuse", &path).await;
        fs::rename(&path, root.join("previous.bin")).unwrap();
        fs::write(&path, b"fake").unwrap();
        assert_eq!(
            mgr.commit_content_reuse("reuse", 1, &candidate)
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            db.load_task_by_id("reuse").await.unwrap().unwrap().status,
            1
        );
        assert_eq!(
            mgr.commit_content_reuse("reuse", 1, &candidate_at(&db, "reuse", &path).await)
                .await
                .unwrap(),
            Some(4)
        );
        drop(candidate);
        fs::remove_dir_all(root).unwrap();
    }

    #[cfg(feature = "plugins")]
    #[tokio::test]
    async fn pending_and_running_completion_hooks_block_artifact_reuse() {
        use crate::events::{EngineEvent, EventSink};
        use crate::plugin::quickjs::QuickJsScriptRuntime;
        use crate::plugin::runtime::{
            BridgeHttpRequest, BridgeHttpResponse, FfmpegOutcome, FfmpegSpec,
        };
        use crate::plugin::{PluginBridge, PluginError, PluginLogLevel, PluginManager};
        use std::time::Duration;
        use tokio::sync::Notify;

        #[derive(Default)]
        struct HookBridge {
            started: Notify,
            release: Notify,
            finished: Notify,
        }

        #[async_trait::async_trait]
        impl PluginBridge for HookBridge {
            async fn http_request(
                &self,
                _: &str,
                _: BridgeHttpRequest,
            ) -> Result<BridgeHttpResponse, PluginError> {
                Err(PluginError::Runtime("no network in test".into()))
            }
            async fn storage_get(&self, _: &str, _: &str) -> Option<String> {
                None
            }
            async fn storage_set(&self, _: &str, _: &str, _: String) -> Result<(), PluginError> {
                Ok(())
            }
            fn log(&self, _: &str, _: PluginLogLevel, _: &str) {}
            fn request_retry(&self, _: &str, _: &str, _: u64) {}

            async fn run_ffmpeg(
                &self,
                _: &str,
                jail_root: crate::intercept::FileScope,
                spec: FfmpegSpec,
            ) -> Result<FfmpegOutcome, PluginError> {
                let crate::intercept::FileScope::Directory(jail_root) = jail_root else {
                    panic!("expected completion jail");
                };
                self.started.notify_one();
                tokio::time::timeout(Duration::from_secs(5), self.release.notified())
                    .await
                    .map_err(|error| PluginError::Runtime(error.to_string()))?;
                fs::write(jail_root.join(&spec.args[0]), b"done").unwrap();
                Ok(FfmpegOutcome {
                    code: 0,
                    stdout: String::new(),
                    stderr: String::new(),
                    timed_out: false,
                    truncated_stdout: false,
                    truncated_stderr: false,
                })
            }
        }

        impl EventSink for HookBridge {
            fn emit(&self, event: EngineEvent) {
                if matches!(
                    event,
                    EngineEvent::PluginHookActivity { running: false, .. }
                ) {
                    self.finished.notify_one();
                }
            }
        }

        let root = std::env::temp_dir().join(format!("reuse-hook-{}", uuid::Uuid::new_v4()));
        let plugin_dir = root.join("plugins").join("test@reuse-hook");
        fs::create_dir_all(&plugin_dir).unwrap();
        fs::write(
            plugin_dir.join("manifest.json"),
            r#"{
                "identity":"test@reuse-hook","name":"Reuse hook","version":"1.0.0",
                "permissions":["ffmpeg"],"hooks":{
                    "entry":"hooks.js","events":["onDone"],"match":{"urls":["*://example.com/producer.mp4"]}
                }
            }"#,
        )
        .unwrap();
        fs::write(
            plugin_dir.join("hooks.js"),
            "globalThis.onDone = async () => await flux.ffmpeg.run({ args: ['existing.bin'] });",
        )
        .unwrap();
        let path = root.join("existing.bin");
        fs::write(&path, b"data").unwrap();
        fs::write(root.join("producer.mp4"), b"video").unwrap();
        let (db, mut mgr, _) = reuse_fixture(&root).await;
        db.insert_task(
            "producer",
            "https://example.com/producer.mp4",
            "producer.mp4",
            &root.to_string_lossy(),
            1,
            5,
            "",
            "",
            "",
            3,
        )
        .await
        .unwrap();
        db.add_task_artifact("producer", "existing.bin")
            .await
            .unwrap();
        activate(&mut mgr, "producer");

        let hook = Arc::new(HookBridge::default());
        let pm = Arc::new(PluginManager::new(
            Arc::new(QuickJsScriptRuntime::new(2).unwrap()),
            hook.clone(),
            db.clone(),
            root.join("plugins"),
            "1.0.0".into(),
            hook.clone(),
        ));
        pm.load_all().await;
        pm.grant_consent("test@reuse-hook", &["ffmpeg".into()], &[])
            .await
            .unwrap();
        pm.set_enabled("test@reuse-hook", true).await.unwrap();
        mgr.plugin_manager = Some(pm);

        let candidate = candidate_at(&db, "reuse", &path).await;
        assert_eq!(
            mgr.commit_content_reuse("reuse", 1, &candidate)
                .await
                .unwrap(),
            None,
            "completion is persisted but its hook has not been dispatched"
        );
        mgr.on_task_done(&TaskDone::finished("producer".into(), 1))
            .await;
        tokio::time::timeout(Duration::from_secs(2), hook.started.notified())
            .await
            .expect("onDone called the FFmpeg bridge");
        let attempted = mgr.commit_content_reuse("reuse", 1, &candidate).await;
        hook.release.notify_one();
        assert_eq!(
            attempted.unwrap(),
            None,
            "the running hook can still rewrite"
        );
        tokio::time::timeout(Duration::from_secs(2), hook.finished.notified())
            .await
            .expect("onDone finished");
        assert_eq!(fs::read(&path).unwrap(), b"done");
        assert_eq!(
            db.load_task_by_id("reuse").await.unwrap().unwrap().status,
            1
        );
        assert_eq!(
            mgr.commit_content_reuse("reuse", 1, &candidate_at(&db, "reuse", &path).await)
                .await
                .unwrap(),
            Some(4),
            "a fresh match is safe after the hook exits"
        );

        db.insert_task(
            "consumer",
            "https://example.com/producer.mp4",
            "consumer.bin",
            &root.to_string_lossy(),
            1,
            4,
            "",
            "",
            "",
            1,
        )
        .await
        .unwrap();
        activate(&mut mgr, "consumer");
        assert_eq!(
            mgr.commit_content_reuse("consumer", 1, &candidate_at(&db, "consumer", &path).await)
                .await
                .unwrap(),
            None,
            "an incoming task with a matching writer needs its own output"
        );
        let consumer = db.load_task_by_id("consumer").await.unwrap().unwrap();
        assert_eq!(
            (consumer.status, consumer.file_name.as_str()),
            (1, "consumer.bin")
        );
        drop(candidate);
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn unpublished_edit_target_cannot_be_adopted_before_rollback() {
        use crate::download_manager::{ActiveTaskEntry, DownloadManagerConfig, TaskEditStep};
        use crate::task_edit::{EditTask, snapshot};

        let root = std::env::temp_dir().join(format!("reuse-edit-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&root).expect("create source directory");
        let target_dir = root.join("relocated");
        let file_name = "payload.bin";
        let content = b"published copy";
        std::fs::write(root.join(file_name), content).expect("write edit source");
        let db = crate::db::Db::connect("sqlite::memory:").await.expect("db");
        for (id, name, status) in [("editing", file_name, 3), ("reuse", "incoming.bin", 1)] {
            db.insert_task(
                id,
                "https://example.com/payload.bin",
                name,
                &root.to_string_lossy(),
                1,
                content.len() as i64,
                "",
                "",
                "",
                status,
            )
            .await
            .expect("insert task");
        }
        let mut mgr = DownloadManager::new(
            db.clone(),
            DownloadManagerConfig {
                max_concurrent: 1,
                speed_limit_bps: 0,
                upload_limit_bps: 0,
                default_save_dir: target_dir.to_string_lossy().into_owned(),
                app_data_dir: String::new(),
                data_dir: root.clone(),
                bt_config: Default::default(),
                proxy_config: Default::default(),
                user_agent: String::new(),
            },
            std::sync::Arc::new(crate::NoopSink),
            std::sync::Arc::new(crate::NoopSelection),
        )
        .expect("manager");
        mgr.runs.fixture_active().insert(
            "reuse".into(),
            ActiveTaskEntry {
                hls_discard: None,
                token: tokio_util::sync::CancellationToken::new(),
                generation: 1,
                handle: None,
                is_bt: false,
                queue_id: String::new(),
                site_user_agent_rules: None,
                active_identity: None,
            },
        );
        let edit = mgr
            .begin_task_edit(EditTask {
                task_id: "editing".into(),
                expected_revision: snapshot(&db, "editing").await.expect("snapshot").revision,
                save_dir: Some(target_dir.to_string_lossy().into_owned()),
                ..Default::default()
            })
            .await
            .expect("begin edit");
        let TaskEditStep::Started(publish) = edit else {
            panic!("completed task should relocate without waiting");
        };
        let outcome = publish.await;
        let target = target_dir.join(file_name);
        let candidate = candidate_at(&db, "reuse", &target).await;
        assert_eq!(
            mgr.commit_content_reuse("reuse", 1, &candidate)
                .await
                .expect("try reuse"),
            None,
            "a published edit target still belongs to rollback"
        );
        mgr.edit_jobs.cancel("editing");
        assert!(mgr.finish_task_edit(outcome).await.is_err());
        assert!(!target.exists());
        assert_eq!(
            db.load_task_by_id("reuse").await.unwrap().unwrap().status,
            1
        );
        std::fs::remove_dir_all(root).expect("clean test directory");
    }

    #[cfg(feature = "bt")]
    #[tokio::test]
    async fn interrupted_bt_move_excludes_both_sides_and_preserves_existing_links() {
        use crate::bt_move::{MoveJournal, journal_key};
        use crate::download_manager::{ActiveTaskEntry, BtMoveStart, DownloadManagerConfig};

        let db = crate::db::Db::connect("sqlite::memory:").await.expect("db");
        let root = std::env::temp_dir().join(format!("fluxdown-bt-reuse-{}", uuid::Uuid::new_v4()));
        let from = root.join("old");
        let to = root.join("new");
        let name = "payload.bin";
        let digest = "0".repeat(64);
        for (dir, bytes) in [(&from, b"source"), (&to, b"target")] {
            std::fs::create_dir_all(dir.join("torrent")).expect("create torrent directory");
            std::fs::write(dir.join("torrent").join(name), bytes).expect("write data");
        }
        let journal = MoveJournal {
            from: from.to_string_lossy().into_owned(),
            to: to.to_string_lossy().into_owned(),
            names: vec!["torrent".into()],
            reseed: false,
            track_flat: Some(false),
        };
        let key = journal_key("moving");
        db.set_config(&key, &journal.encode())
            .await
            .expect("journal");
        for (id, url, file, status) in [
            (
                "moving",
                "magnet:?xt=urn:btih:0000000000000000000000000000000000000000",
                "torrent",
                3,
            ),
            (
                "reuse",
                "https://example.com/payload.bin",
                "incoming.bin",
                1,
            ),
        ] {
            db.insert_task(id, url, file, &journal.from, 1, 6, "", "", "", status)
                .await
                .expect("insert task");
        }
        let mut mgr = DownloadManager::new(
            db.clone(),
            DownloadManagerConfig {
                max_concurrent: 1,
                speed_limit_bps: 0,
                upload_limit_bps: 0,
                default_save_dir: journal.to.clone(),
                app_data_dir: String::new(),
                data_dir: root.clone(),
                bt_config: Default::default(),
                proxy_config: Default::default(),
                user_agent: String::new(),
            },
            std::sync::Arc::new(crate::NoopSink),
            std::sync::Arc::new(crate::NoopSelection),
        )
        .expect("manager");
        mgr.runs.fixture_active().insert(
            "reuse".into(),
            ActiveTaskEntry {
                hls_discard: None,
                token: tokio_util::sync::CancellationToken::new(),
                generation: 1,
                handle: None,
                is_bt: false,
                queue_id: String::new(),
                site_user_agent_rules: None,
                active_identity: None,
            },
        );
        for dir in [&from, &to] {
            let dir = dir.join("torrent");
            let candidate = candidate_at(&db, "reuse", &dir.join(name)).await;
            assert_eq!(
                mgr.commit_content_reuse("reuse", 1, &candidate)
                    .await
                    .expect("attempt reuse"),
                None,
                "a pending move owns both source and destination"
            );
        }

        // Emulate a destination adopted by a prior version before recovery.
        let destination = to.join("torrent");
        assert!(
            db.complete_reused_file(
                "reuse",
                (&destination.to_string_lossy(), name),
                6,
                &crate::file_hash::hash_spec(HashAlgorithm::Sha256, &digest),
                crate::file_exists::ExistsDecision::None,
                &CancellationToken::new(),
            )
            .await
            .expect("record old reuse")
        );
        mgr.recover_bt_moves().await.unwrap();
        assert!(db.get_config(&key).await.expect("load journal").is_some());
        assert_eq!(
            std::fs::read(destination.join(name)).expect("read destination"),
            b"target"
        );
        let BtMoveStart::Started(retry) = mgr
            .begin_bt_move("moving", &journal.to, false)
            .await
            .expect("begin retry")
        else {
            panic!("pending move should be retried");
        };
        assert!(mgr.finish_bt_move(retry.await).await.is_err());
        assert!(db.get_config(&key).await.expect("load journal").is_some());
        assert_eq!(
            std::fs::read(destination.join(name)).expect("read destination"),
            b"target"
        );
        assert_eq!(
            std::fs::read(from.join("torrent").join(name)).expect("read source"),
            b"source"
        );
        std::fs::remove_dir_all(root).expect("clean test directory");
    }

    #[test]
    fn reuse_search_never_resolves_relative_roots_against_the_working_directory()
    -> anyhow::Result<()> {
        let root = tempfile::tempdir_in(std::env::current_dir()?)?;
        let relative = root.path().file_name().unwrap().to_str().unwrap();
        let absolute = root.path().to_str().unwrap();
        let name = "existing.bin";
        fs::write(root.path().join(name), b"data")?;
        let cancel = CancellationToken::new();
        let history = vec![(relative.to_owned(), name.to_owned())];
        let result = search(history, relative, &cancel, |_| {
            panic!("probed a relative root")
        })?;
        assert!(result.is_none());

        let history = vec![(absolute.to_owned(), name.to_owned())];
        for (history, default_dir) in [(history, ""), (Vec::new(), absolute)] {
            let (dir, file, _) = search(history, default_dir, &cancel, |path| {
                let (_, file) = hash_verified_file(path, HashAlgorithm::Sha256, || false)?;
                Ok(Some(ObservedFile::new(file)))
            })?
            .expect("absolute candidate");
            assert_eq!((dir.as_str(), file.as_str()), (absolute, name));
        }
        Ok(())
    }

    #[tokio::test]
    async fn reuse_only_scans_the_original_default_and_rejects_replaced_history()
    -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let original = root.path().join("original");
        let today = root.path().join("today");
        let name = "existing.bin";
        for dir in [&original, &today] {
            fs::create_dir(dir)?;
            fs::write(dir.join(name), b"data")?;
        }
        let (db, _mgr, cancel) = reuse_fixture(&original).await;
        let digest = candidate_at(&db, "reuse", &original.join(name))
            .await
            .digest;
        let gate = Arc::new(Semaphore::new(1));
        let scan = async |dir: &str| {
            let (reply, _) = oneshot::channel();
            find(
                &db,
                (dir, &gate),
                "reuse",
                ReuseQuery::Expected {
                    digest: &digest,
                    size: Some(4),
                },
                &cancel,
                reply,
            )
            .await
            .transpose()
            .expect("reuse search")
            .and_then(|search| search.candidate)
        };
        let dir = original.to_str().unwrap();
        assert!(scan(today.to_str().unwrap()).await.is_none());
        assert_eq!(scan(dir).await.unwrap().file_name, name);
        db.insert_task(
            "history",
            "https://example.com/existing.bin",
            name,
            dir,
            1,
            4,
            "",
            "",
            "",
            3,
        )
        .await?;
        assert_eq!(scan("").await.unwrap().file_name, name);
        fs::rename(&original, root.path().join("previous"))?;
        fs::rename(&today, &original)?;
        assert!(scan(dir).await.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn reuse_excludes_bt_staging_ancestors_from_history_and_scan_roots() {
        let root = std::env::temp_dir().join(format!("reuse-bt-staging-{}", uuid::Uuid::new_v4()));
        let stage = root.join(".bt_stage_active/payload");
        fs::create_dir_all(&stage).unwrap();
        let path = stage.join("existing.bin");
        fs::write(&path, b"staged data").unwrap();
        let size = 11;
        let (db, mgr, cancel) = reuse_fixture(&root).await;
        let candidate = candidate_at(&db, "reuse", &path).await;
        let gate = Arc::new(Semaphore::new(1));
        let scan = async |dir: &str| {
            let (reply, _) = oneshot::channel();
            find(
                &db,
                (dir, &gate),
                "reuse",
                ReuseQuery::Expected {
                    digest: &candidate.digest,
                    size: Some(size),
                },
                &cancel,
                reply,
            )
            .await
            .transpose()
            .expect("reuse search")
            .and_then(|search| search.candidate)
        };
        let check_staging_root = |dir: &str| {
            assert!(
                search(Vec::new(), dir, &cancel, |_| panic!("probed BT staging"))
                    .unwrap()
                    .is_none()
            );
        };
        let dir = stage.to_str().unwrap();
        check_staging_root(dir);
        assert!(scan(dir).await.is_none());
        db.insert_task(
            "history",
            "https://example.com/existing.bin",
            "existing.bin",
            dir,
            1,
            size as i64,
            "",
            "",
            "",
            3,
        )
        .await
        .unwrap();
        assert!(
            scan(root.to_str().unwrap()).await.is_none(),
            "history must not reintroduce a file excluded from the directory scan"
        );
        #[cfg(unix)]
        {
            let alias = root.join("alias");
            std::os::unix::fs::symlink(&stage, &alias).unwrap();
            check_staging_root(alias.to_str().unwrap());
            assert!(scan(alias.to_str().unwrap()).await.is_none());
        }
        assert_eq!(
            mgr.commit_content_reuse("reuse", 1, &candidate)
                .await
                .unwrap(),
            None
        );
        drop(candidate);
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn reuse_history_omits_cleared_primary_and_artifact_paths() {
        let db = crate::db::Db::connect("sqlite::memory:").await.expect("db");
        let digest = "f".repeat(64);
        let hash = crate::file_hash::hash_spec(crate::file_hash::HashAlgorithm::Sha256, &digest);
        for id in ["cleared", "owned"] {
            db.insert_task(
                id,
                "https://example.com/payload.bin",
                "primary.bin",
                id,
                1,
                8,
                "",
                "",
                "",
                3,
            )
            .await
            .expect("insert completed task");
            db.set_task_file_hash(id, &hash)
                .await
                .expect("record digest");
            db.add_task_artifact(id, "artifact.bin")
                .await
                .expect("record artifact");
        }
        assert!(
            db.begin_task_file_clear("cleared")
                .await
                .expect("clear intent")
        );
        db.finish_task_file_clear("cleared", true)
            .await
            .expect("clear outcome");
        let matching = db
            .reuse_candidate_paths("new", Some(&digest), None)
            .await
            .expect("hash query");
        assert_eq!(
            matching,
            vec![("owned".to_owned(), "primary.bin".to_owned())]
        );
        let all = db
            .reuse_candidate_paths("new", Some(&digest), Some(8))
            .await
            .expect("history query");
        assert_eq!(
            all,
            vec![
                ("owned".to_owned(), "primary.bin".to_owned()),
                ("owned".to_owned(), "artifact.bin".to_owned()),
            ]
        );
    }

    #[tokio::test]
    async fn unique_downloads_do_not_fetch_unrelated_reuse_history() {
        let db = Db::connect("sqlite::memory:").await.unwrap();
        for n in 0..512 {
            db.insert_task(
                &format!("old-{n}"),
                "https://example.com/a",
                "a.bin",
                "history",
                1,
                n + 1,
                "",
                "",
                "",
                3,
            )
            .await
            .unwrap();
        }
        for size in 1024..1040 {
            assert!(
                db.reuse_candidate_paths("new", None, Some(size))
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
        assert_eq!(
            db.reuse_candidate_paths("new", None, Some(42))
                .await
                .unwrap(),
            [("history".to_owned(), "a.bin".to_owned())]
        );
    }

    #[test]
    fn never_uses_range_content_or_encoded_digest_as_the_file_hash() {
        let value =
            HeaderValue::from_static("sha-256=:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=:");
        let mut headers = HeaderMap::new();
        headers.insert("content-digest", value.clone());
        assert_eq!(
            response_sha256(StatusCode::PARTIAL_CONTENT, &headers, false),
            None
        );
        assert_eq!(response_sha256(StatusCode::OK, &headers, true), None);
        assert_eq!(
            response_sha256(StatusCode::OK, &headers, false),
            Some("0".repeat(64))
        );
        headers.insert("repr-digest", value.clone());
        assert_eq!(
            response_sha256(StatusCode::PARTIAL_CONTENT, &headers, false),
            Some("0".repeat(64))
        );
        headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
        assert_eq!(response_sha256(StatusCode::OK, &headers, false), None);
        headers.remove(header::CONTENT_ENCODING);
        headers.append("repr-digest", value);
        assert_eq!(response_sha256(StatusCode::OK, &headers, false), None);
    }
}
