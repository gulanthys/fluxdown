//! Only the scheduler owns a writer. Peer tasks return complete, checked buffers and
//! cannot reopen the path. A blocking job retains both the lease and the open file.

use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use tokio_util::sync::CancellationToken;

use super::{
    BLOCK_MISSING, BLOCK_VERIFIED, BlockSnapshot, check_download_space, hash, remaining_disk_bytes,
};
use crate::db::Db;
use crate::downloader::DownloadError;
use crate::file_hash::{PersistentFileVersion, VerifiedFile};
use crate::temp_file_guard::{TempFileGuard, WriteMode};

type BlockUpdate = (u64, i64, i64, bool);

#[derive(Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(super) struct Layout {
    pub root: [u8; 16],
    pub total: u64,
    pub part_size: u64,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    format: u8,
    layout: Layout,
    version: PersistentFileVersion,
    // Format 2 is an uncommitted first batch, never a progress marker.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pending: Vec<u64>,
}

fn stale() -> DownloadError {
    DownloadError::Ed2k("temporary file or eD2K checkpoint no longer matches this download".into())
}

// A crash can leave a synced, uncommitted write in a missing range. In that
// case a changed timestamp is not a checkpoint: re-read every committed range
// from the original object and never infer progress from the extra bytes.
fn same_object(a: &PersistentFileVersion, b: &PersistentFileVersion) -> bool {
    use PersistentFileVersion::{Unix, Windows};
    match (a, b) {
        (
            Unix { device, inode, .. },
            Unix {
                device: dev,
                inode: ino,
                ..
            },
        ) => (device, inode) == (dev, ino),
        (Windows { identity, .. }, Windows { identity: id, .. }) => identity == id,
        _ => false,
    }
}

fn running(cancel: &CancellationToken) -> Result<(), DownloadError> {
    if cancel.is_cancelled() {
        return Err(DownloadError::Cancelled);
    }
    Ok(())
}

struct Pinned {
    path: PathBuf,
    file: File,
    guard: TempFileGuard,
    layout: Layout,
}

impl Pinned {
    fn version(&self) -> Result<PersistentFileVersion, DownloadError> {
        let meta = std::fs::symlink_metadata(&self.path)?;
        if !meta.is_file() || meta.len() != self.layout.total {
            return Err(stale());
        }
        self.guard.verify_file(&self.path, &self.file)?;
        Ok(PersistentFileVersion::of(&self.file)?)
    }

    fn check(&self, expected: &PersistentFileVersion) -> Result<(), DownloadError> {
        if &self.version()? != expected {
            return Err(stale());
        }
        Ok(())
    }

    fn inspect(
        &self,
        selected: &[bool],
        hashes: Option<&[[u8; 16]]>,
        cancel: &CancellationToken,
    ) -> Result<(VerifiedFile, Vec<BlockUpdate>), DownloadError> {
        let version = self.version()?;
        let claimed = VerifiedFile::capture(&self.path).map_err(io::Error::other)?;
        if claimed.persistent_version().as_ref() != Some(&version) {
            return Err(stale());
        }
        let mut file = &self.file;
        let mut buf = Vec::new();
        let mut bad = Vec::new();
        for (index, &verify) in selected.iter().enumerate() {
            if !verify {
                continue;
            }
            running(cancel)?;
            let expected = match hashes {
                Some(hashes) => hashes.get(index).ok_or_else(stale)?,
                None if hash::is_single_block(self.layout.total, self.layout.part_size) => {
                    &self.layout.root
                }
                None => return Err(stale()),
            };
            let (start, end) =
                hash::part_span(index as u64, self.layout.total, self.layout.part_size);
            buf.resize((end - start) as usize, 0);
            file.seek(SeekFrom::Start(start))?;
            file.read_exact(&mut buf)?;
            if hash::hash_part(&buf) != *expected {
                bad.push((index as u64, BLOCK_MISSING, 0, false));
            }
        }
        self.check(&version)?;
        claimed.recheck_stage(&self.path)?;
        Ok((claimed, bad))
    }
}

pub(super) struct Storage {
    pinned: Arc<Pinned>,
    version: PersistentFileVersion,
    binding: String,
    needs_intent: bool,
}

impl Layout {
    fn bind(
        self,
        version: &PersistentFileVersion,
        pending: Vec<u64>,
    ) -> Result<String, DownloadError> {
        serde_json::to_string(&Binding {
            format: if pending.is_empty() { 1 } else { 2 },
            layout: self,
            version: version.clone(),
            pending,
        })
        .map_err(|error| DownloadError::Ed2k(error.to_string()))
    }

    fn decode(self, raw: &str) -> Result<Binding, DownloadError> {
        let binding: Binding = serde_json::from_str(raw).map_err(|_| stale())?;
        if binding.layout != self
            || !matches!(
                (binding.format, binding.pending.is_empty()),
                (1, true) | (2, false)
            )
        {
            return Err(stale());
        }
        Ok(binding)
    }

    async fn hashes(self, db: &Db, id: &str) -> Result<Option<Vec<[u8; 16]>>, DownloadError> {
        if hash::is_single_block(self.total, self.part_size) {
            return Ok(None);
        }
        let Some(blob) = db.load_ed2k_hashset(id).await? else {
            return Ok(None);
        };
        let (hashes, remainder) = blob.as_chunks::<16>();
        if !remainder.is_empty()
            || hashes.len() as u64 != hash::part_count(self.total, self.part_size)
        {
            return Err(stale());
        }
        hash::normalize_hashset(hashes, &self.root, self.total, self.part_size)
            .map(Some)
            .ok_or_else(stale)
    }

    fn snapshot(self, rows: &[(u64, i64, i64, i64)]) -> Result<BlockSnapshot, DownloadError> {
        let count = hash::part_count(self.total, self.part_size);
        if !rows.is_empty() && rows.len() as u64 != count {
            return Err(stale());
        }
        for (expected, &(index, state, bytes, _)) in rows.iter().enumerate() {
            let (start, end) = hash::part_span(index, self.total, self.part_size);
            if index != expected as u64
                || !matches!(state, BLOCK_MISSING | BLOCK_VERIFIED)
                || (state == BLOCK_VERIFIED && bytes != (end - start) as i64)
                || (state == BLOCK_MISSING && bytes != 0)
            {
                return Err(stale());
            }
        }
        Ok(BlockSnapshot::from_rows(self.total, self.part_size, rows))
    }
}

async fn open(
    path: &Path,
    id: &str,
    layout: Layout,
    create: bool,
    cancel: &CancellationToken,
) -> Result<Arc<Pinned>, DownloadError> {
    let guard = TempFileGuard::acquire(path, id).await?;
    let path = path.to_owned();
    let cancel = cancel.clone();
    tokio::task::spawn_blocking(move || {
        running(&cancel)?;
        if !create && !std::fs::symlink_metadata(&path)?.is_file() {
            return Err(stale());
        }
        let mode = if create {
            WriteMode::Create
        } else {
            WriteMode::Existing
        };
        let file = guard.open_blocking(&path, mode, true)?;
        if create {
            file.set_len(layout.total)?;
            file.sync_all()?;
        }
        Ok(Arc::new(Pinned {
            path,
            file,
            guard,
            layout,
        }))
    })
    .await
    .map_err(io::Error::other)?
}

pub(super) struct Prepared {
    pub storage: Storage,
    pub snapshot: BlockSnapshot,
    pub hashes: Option<Vec<[u8; 16]>>,
}

pub(super) async fn prepare_temp_and_blocks(
    db: &Db,
    id: &str,
    path: &Path,
    layout: Layout,
    available: Option<u64>,
    legacy: Option<PathBuf>,
    cancel: &CancellationToken,
) -> Result<Prepared, DownloadError> {
    running(cancel)?;
    let previous = db.ed2k_binding(id).await?;
    let expected = previous
        .as_deref()
        .map(|raw| layout.decode(raw))
        .transpose()?;
    let rows = db.load_ed2k_blocks(id).await?;
    if expected.is_some() && rows.is_empty() {
        return Err(stale());
    }
    let mut snapshot = layout.snapshot(&rows)?;
    let hashes = layout.hashes(db, id).await?;
    let confirmed = snapshot.verified.iter().any(|&bit| bit);
    let missing = match tokio::fs::symlink_metadata(path).await {
        Ok(meta) if meta.is_file() && meta.len() == layout.total => false,
        Ok(_) => return Err(stale()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => true,
        Err(error) => return Err(error.into()),
    };
    let create = missing && expected.is_none() && !confirmed;
    if create {
        check_download_space(available, layout.total)?;
    } else if expected.is_none() && !confirmed {
        // An unbound preallocation is not proof of ownership, even at exactly the right size.
        return Err(stale());
    }
    let source = if missing && !create {
        legacy.as_deref().ok_or_else(stale)?
    } else {
        path
    };
    if source != path && !confirmed {
        return Err(stale());
    }
    if !create {
        let publication = crate::download_manager::content_reuse::ReusePublication::lock(db).await;
        if publication.is_protected(source).await {
            return Err(stale());
        }
    }
    let pinned = open(source, id, layout, create, cancel).await?;
    let inspect = Arc::clone(&pinned);
    let stop = cancel.clone();
    let (mut version, claim, hashes, snapshot) = tokio::task::spawn_blocking(move || {
        let version = inspect.version()?;
        let mut check_pending = false;
        let mut pending = false;
        if let Some(expected) = expected {
            if !same_object(&expected.version, &version) {
                return Err(stale());
            }
            if !expected.pending.is_empty() {
                if confirmed
                    || (hashes.is_none() && !hash::is_single_block(layout.total, layout.part_size))
                {
                    return Err(stale());
                }
                // Reuse the all-Missing bitmap as a temporary inspection mask.
                for index in expected.pending {
                    let index = usize::try_from(index).map_err(|_| stale())?;
                    let bit = snapshot.verified.get_mut(index).ok_or_else(stale)?;
                    if std::mem::replace(bit, true) {
                        return Err(stale());
                    }
                }
                pending = true;
                check_pending = expected.version != version;
            } else if !confirmed && expected.version != version {
                return Err(stale());
            }
        }
        let claim = if confirmed || check_pending {
            let (claim, bad) = inspect.inspect(&snapshot.verified, hashes.as_deref(), &stop)?;
            if !bad.is_empty() {
                return Err(stale());
            }
            Some(claim)
        } else {
            None
        };
        if pending {
            snapshot.verified.fill(false);
        }
        if !create && available.is_some() && snapshot.verified_bytes as u64 != layout.total {
            let allocated = match fs2::FileExt::allocated_size(&inspect.file) {
                Ok(bytes) => Some(bytes),
                Err(error) => {
                    tracing::debug!(%error, "eD2K allocation unknown; reserving unverified bytes");
                    None
                }
            };
            check_download_space(
                available,
                remaining_disk_bytes(layout.total, snapshot.verified_bytes as u64, allocated),
            )?;
        }
        inspect.check(&version)?;
        Ok::<_, DownloadError>((version, claim, hashes, snapshot))
    })
    .await
    .map_err(io::Error::other)??;
    let pinned = if source != path {
        let _destination = TempFileGuard::acquire(path, id).await?;
        let publication = crate::download_manager::content_reuse::ReusePublication::lock(db).await;
        if publication.is_protected(source).await || publication.is_protected(path).await {
            return Err(stale());
        }
        let mut verified = Some(claim.ok_or_else(stale)?);
        running(cancel)?;
        crate::downloader::claim_rename_checked(source, path, &mut verified).await?;
        drop(pinned);
        drop(_destination);
        let moved = open(path, id, layout, false, cancel).await?;
        let current = moved.version()?;
        if !version.same_after_rename(&current) {
            return Err(stale());
        }
        version = current;
        moved
    } else {
        pinned
    };
    let binding = layout.bind(&version, Vec::new())?;
    if rows.is_empty() {
        db.init_ed2k_blocks(id, hash::part_count(layout.total, layout.part_size))
            .await?;
    }
    pinned.check(&version)?;
    db.checkpoint_ed2k(id, previous.as_deref(), &binding, &[], None)
        .await?;
    running(cancel)?;
    Ok(Prepared {
        storage: Storage {
            pinned,
            version,
            binding,
            needs_intent: !confirmed,
        },
        snapshot,
        hashes,
    })
}

impl Storage {
    /// Only the original database writer may dispatch a filesystem operation.
    pub(super) async fn check_owner(&self, db: &Db, id: &str) -> Result<(), DownloadError> {
        if db.ed2k_binding(id).await?.as_deref() != Some(self.binding.as_str()) {
            return Err(stale());
        }
        Ok(())
    }

    async fn begin_first_batch(
        &self,
        db: &Db,
        id: &str,
        blocks: &[(u64, Vec<u8>)],
        hashes: Option<&[[u8; 16]]>,
    ) -> Result<String, DownloadError> {
        self.pinned.check(&self.version)?;
        let layout = self.pinned.layout;
        let mut pending = Vec::with_capacity(blocks.len());
        for (index, bytes) in blocks {
            let (start, end) = hash::part_span(*index, layout.total, layout.part_size);
            if start == end || bytes.len() as u64 != end - start || pending.contains(index) {
                return Err(stale());
            }
            pending.push(*index);
        }
        if pending.is_empty() {
            return Err(stale());
        }
        let hashes = if hash::is_single_block(layout.total, layout.part_size) {
            None
        } else {
            let hashes = hashes.ok_or_else(stale)?;
            if hashes.len() as u64 != hash::part_count(layout.total, layout.part_size)
                || !hash::verify_hashset_root(hashes, &layout.root, layout.total, layout.part_size)
            {
                return Err(stale());
            }
            Some(hashes.as_flattened())
        };
        // The worker and prior binding are compared in the same transaction
        // that records recovery evidence, before any write is dispatched.
        let intent = layout.bind(&self.version, pending)?;
        db.checkpoint_ed2k(id, Some(&self.binding), &intent, &[], hashes)
            .await?;
        Ok(intent)
    }

    pub(super) async fn persist_verified_blocks(
        &mut self,
        db: &Db,
        id: &str,
        blocks: Vec<(u64, Vec<u8>)>,
        hashes: Option<&[[u8; 16]]>,
        cancel: &CancellationToken,
    ) -> Result<Vec<BlockUpdate>, DownloadError> {
        running(cancel)?;
        let intent;
        let expected = if self.needs_intent {
            intent = self.begin_first_batch(db, id, &blocks, hashes).await?;
            &intent
        } else {
            self.check_owner(db, id).await?;
            &self.binding
        };
        let pinned = Arc::clone(&self.pinned);
        let before = self.version.clone();
        let stop = cancel.clone();
        let (version, updates) = tokio::task::spawn_blocking(move || {
            let layout = pinned.layout;
            let mut file = &pinned.file;
            let mut updates = Vec::with_capacity(blocks.len());
            pinned.check(&before)?;
            // A batch that has started writing must reach its sync/checkpoint barrier.
            running(&stop)?;
            for (index, bytes) in blocks {
                let (start, end) = hash::part_span(index, layout.total, layout.part_size);
                if start == end || bytes.len() as u64 != end - start {
                    return Err(stale());
                }
                file.seek(SeekFrom::Start(start))?;
                file.write_all(&bytes)?;
                updates.push((index, BLOCK_VERIFIED, bytes.len() as i64, false));
            }
            file.sync_data()?;
            Ok::<_, DownloadError>((pinned.version()?, updates))
        })
        .await
        .map_err(io::Error::other)??;
        let binding = self.pinned.layout.bind(&version, Vec::new())?;
        db.checkpoint_ed2k(id, Some(expected), &binding, &updates, None)
            .await?;
        self.version = version;
        self.binding = binding;
        self.needs_intent = false;
        Ok(updates)
    }

    pub(super) async fn invalidate(
        &self,
        db: &Db,
        id: &str,
        blocks: &[BlockUpdate],
    ) -> Result<(), DownloadError> {
        self.pinned.check(&self.version)?;
        db.checkpoint_ed2k(id, Some(&self.binding), &self.binding, blocks, None)
            .await?;
        Ok(())
    }

    pub(super) async fn verify_for_publication(
        &mut self,
        db: &Db,
        id: &str,
        cancel: &CancellationToken,
    ) -> Result<VerifiedFile, DownloadError> {
        self.check_owner(db, id).await?;
        let layout = self.pinned.layout;
        let hashes = layout.hashes(db, id).await?;
        let pinned = Arc::clone(&self.pinned);
        let stop = cancel.clone();
        let version = self.version.clone();
        let (claim, bad) = tokio::task::spawn_blocking(move || {
            running(&stop)?;
            pinned.check(&version)?;
            pinned.file.sync_all()?;
            let all = vec![true; hash::part_count(layout.total, layout.part_size) as usize];
            pinned.inspect(&all, hashes.as_deref(), &stop)
        })
        .await
        .map_err(io::Error::other)??;
        if !bad.is_empty() {
            self.invalidate(db, id, &bad).await?;
            self.needs_intent =
                bad.len() as u64 == hash::part_count(layout.total, layout.part_size);
            return Err(DownloadError::Ed2kIntegrity(
                "disk block hash mismatch".into(),
            ));
        }
        Ok(claim)
    }
}

#[cfg(test)]
#[tokio::test]
async fn ed2k_unwritten_first_intent_can_be_retried() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let id = "unwritten";
    let db = Db::open(root.path()).await?;
    let path = root.path().join("unwritten.part");
    db.insert_task(id, "ed2k://it", "it.bin", ".", 1, 4, "", "", "", 0)
        .await?;
    let layout = Layout {
        root: hash::hash_part(b"test"),
        total: 4,
        part_size: 8,
    };
    let cancel = CancellationToken::new();
    let prepared = prepare_temp_and_blocks(&db, id, &path, layout, None, None, &cancel).await?;
    let blocks = vec![(0, b"test".to_vec())];
    prepared
        .storage
        .begin_first_batch(&db, id, &blocks, None)
        .await?;
    drop(prepared);
    db.close().await;
    drop(db);
    let db = Db::open(root.path()).await?;
    let mut restored = prepare_temp_and_blocks(&db, id, &path, layout, None, None, &cancel).await?;
    assert_eq!(restored.snapshot.pending(), [0]);
    assert_eq!(std::fs::read(&path)?, [0; 4]);
    restored
        .storage
        .persist_verified_blocks(&db, id, blocks, None, &cancel)
        .await?;
    assert_eq!(std::fs::read(&path)?, b"test");
    db.close().await;
    Ok(())
}

/// Final-verification fixtures start at the post-sync boundary, bypassing recovery.
#[cfg(test)]
pub(super) async fn finalize_and_verify(
    db: &Db,
    id: &str,
    path: &Path,
    link: &super::link::Ed2kLink,
    part_size: u64,
) -> Result<(), DownloadError> {
    let layout = Layout {
        root: link.root_hash,
        total: link.total_bytes,
        part_size,
    };
    let cancel = CancellationToken::new();
    let pinned = open(path, id, layout, false, &cancel).await?;
    let version = pinned.version()?;
    let binding = layout.bind(&version, Vec::new())?;
    let previous = db.ed2k_binding(id).await?;
    db.checkpoint_ed2k(id, previous.as_deref(), &binding, &[], None)
        .await?;
    Storage {
        pinned,
        version,
        binding,
        needs_intent: false,
    }
    .verify_for_publication(db, id, &cancel)
    .await
    .map(drop)
}
