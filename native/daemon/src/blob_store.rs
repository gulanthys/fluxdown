//! daemon 私有的一次性二进制 blob 与导出文件存储。

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use tokio::sync::Mutex;
use uuid::Uuid;

/// blob 默认有效期。
pub const BLOB_TTL: Duration = Duration::from_secs(10 * 60);

/// blob 类型；ID 前缀阻止跨端点误用。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BlobKind {
    Torrent,
    Plugin,
    Logs,
}

impl BlobKind {
    fn prefix(self) -> &'static str {
        match self {
            Self::Torrent => "torrent",
            Self::Plugin => "plugin",
            Self::Logs => "logs",
        }
    }
}

#[derive(Debug)]
struct BlobEntry {
    owner: String,
    kind: BlobKind,
    path: Arc<PathBuf>,
    identity: (u64, u64),
    expires_at: SystemTime,
}

/// blob 操作错误。
#[derive(Debug, thiserror::Error)]
pub enum BlobError {
    #[error("blob not found")]
    NotFound,
    #[error("blob kind does not match endpoint")]
    WrongKind,
    #[error("blob expired")]
    Expired,
    #[error("blob I/O failed: {0}")]
    Io(#[from] std::io::Error),
}

/// 进程私有、带 TTL 的 blob 存储。
pub struct BlobStore {
    root: PathBuf,
    entries: Mutex<HashMap<String, BlobEntry>>,
}

// Static bearer clients share one principal, not the connection ID used
// for selection subscriptions. Handshake sessions never share this scope.
fn blob_owner(connection: &str) -> &str {
    if connection.starts_with("legacy:") {
        "legacy:"
    } else {
        connection
    }
}

impl BlobStore {
    /// 创建存储并清理上次异常退出遗留的所有过期文件。
    pub async fn open(root: PathBuf) -> Result<Self, BlobError> {
        tokio::fs::create_dir_all(&root).await?;
        set_private_dir_permissions(&root).await?;
        let store = Self {
            root,
            entries: Mutex::new(HashMap::new()),
        };
        store.sweep_filesystem().await?;
        Ok(store)
    }

    /// 保存新 blob 并返回带类型前缀的 ID。
    pub(crate) async fn put(
        &self,
        owner: &str,
        kind: BlobKind,
        bytes: &[u8],
    ) -> Result<String, BlobError> {
        let id = format!("{}:{}", kind.prefix(), Uuid::new_v4());
        let path = self.path_for_id(&id);
        use tokio::io::AsyncWriteExt;
        let mut file = tokio::fs::File::create_new(&path).await?;
        set_private_file_permissions(&path).await?;
        file.write_all(bytes).await?;
        file.flush().await?;
        let identity = fluxdown_storage_guard::single_identity(&file.into_std().await)?;
        self.entries.lock().await.insert(
            id.clone(),
            BlobEntry {
                owner: blob_owner(owner).to_owned(),
                kind,
                path: Arc::new(path),
                identity,
                expires_at: SystemTime::now() + BLOB_TTL,
            },
        );
        Ok(id)
    }

    /// Claim before reading. A cancelled caller cannot leave a second usable
    /// copy after handing the bytes to an installer, actor or response stream.
    pub(crate) async fn take(
        &self,
        owner: &str,
        id: &str,
        kind: BlobKind,
    ) -> Result<Vec<u8>, BlobError> {
        // The index owns one reference. A reader owns the only other one
        // until it commits consumption, fails before delivery or is cancelled.
        let (path, identity, expired) = {
            let entries = self.entries.lock().await;
            let entry = entries.get(id).ok_or(BlobError::NotFound)?;
            if entry.owner != blob_owner(owner) {
                return Err(BlobError::NotFound);
            }
            if entry.kind != kind {
                return Err(BlobError::WrongKind);
            }
            if Arc::strong_count(&entry.path) != 1 {
                return Err(BlobError::NotFound);
            }
            (
                entry.path.clone(),
                entry.identity,
                entry.expires_at <= SystemTime::now(),
            )
        };
        let result = if expired {
            Err(BlobError::Expired)
        } else {
            let input = path.clone();
            let bytes = tokio::task::spawn_blocking(move || {
                use std::io::Read;
                let mut file = fluxdown_storage_guard::open_regular(input.as_path())?;
                if fluxdown_storage_guard::single_identity(&file)? != identity {
                    return Err(BlobError::NotFound);
                }
                let mut bytes = Vec::new();
                file.read_to_end(&mut bytes)?;
                Ok(bytes)
            })
            .await
            .map_err(std::io::Error::other)??;
            Ok(bytes)
        };
        // Disconnect or expiry may have revoked the claim during I/O.
        self.entries
            .lock()
            .await
            .remove(id)
            .ok_or(BlobError::NotFound)?;
        if let Err(error) = tokio::fs::remove_file(path.as_path()).await
            && error.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(%error, "claimed daemon blob cleanup failed");
        }
        result
    }

    /// 删除内存索引中已过期的 blob。
    pub async fn sweep(&self) -> Result<(), BlobError> {
        let now = SystemTime::now();
        self.remove_matching(|entry| entry.expires_at <= now).await
    }

    pub(crate) async fn release_session(&self, owner: &str) -> Result<(), BlobError> {
        if blob_owner(owner) == "legacy:" {
            return Ok(());
        }
        self.remove_matching(|entry| entry.owner == owner).await
    }

    async fn remove_matching(&self, matches: impl Fn(&BlobEntry) -> bool) -> Result<(), BlobError> {
        let expired = {
            self.entries
                .lock()
                .await
                .extract_if(|_, entry| matches(entry))
                .map(|(_, entry)| Arc::unwrap_or_clone(entry.path))
                .collect::<Vec<_>>()
        };
        let mut first_error = None;
        for path in expired {
            if let Err(error) = tokio::fs::remove_file(&path).await
                && error.kind() != std::io::ErrorKind::NotFound
            {
                tracing::warn!(%error, path = %path.display(), "unclaimed daemon blob cleanup failed");
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
        first_error.map_or(Ok(()), |error| Err(BlobError::Io(error)))
    }

    /// daemon 关闭时删除所有临时 blob 与导出。
    pub async fn cleanup_all(&self) -> Result<(), BlobError> {
        let paths = {
            let mut entries = self.entries.lock().await;
            entries
                .drain()
                .map(|(_, entry)| Arc::unwrap_or_clone(entry.path))
                .collect::<Vec<_>>()
        };
        let mut first_error = None;
        for path in paths {
            if let Err(error) = tokio::fs::remove_file(&path).await
                && error.kind() != std::io::ErrorKind::NotFound
            {
                tracing::warn!(%error, path = %path.display(), "daemon blob cleanup failed");
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
        // 即使一个已索引文件删除失败，也清理其余文件及未索引的遗留导出。
        match tokio::fs::read_dir(&self.root).await {
            Ok(mut directory) => loop {
                let entry = match directory.next_entry().await {
                    Ok(Some(entry)) => entry,
                    Ok(None) => break,
                    Err(error) => {
                        tracing::warn!(%error, "daemon blob cleanup directory iteration failed");
                        if first_error.is_none() {
                            first_error = Some(error);
                        }
                        break;
                    }
                };
                let path = entry.path();
                match entry.metadata().await {
                    Ok(metadata) if metadata.is_file() => {
                        if let Err(error) = tokio::fs::remove_file(&path).await
                            && error.kind() != std::io::ErrorKind::NotFound
                        {
                            tracing::warn!(%error, path = %path.display(), "daemon leftover blob cleanup failed");
                            if first_error.is_none() {
                                first_error = Some(error);
                            }
                        }
                    }
                    Ok(_) => {}
                    // 已被并发消费 / sweep 的文件不需要再次删除。
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => {
                        tracing::warn!(%error, path = %path.display(), "daemon leftover blob metadata failed");
                        if first_error.is_none() {
                            first_error = Some(error);
                        }
                    }
                }
            },
            // 私有目录已经清理时没有遗留文件。
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                tracing::warn!(%error, "daemon blob cleanup directory read failed");
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
        first_error.map_or(Ok(()), |error| Err(BlobError::Io(error)))
    }

    async fn sweep_filesystem(&self) -> Result<(), BlobError> {
        let mut entries = tokio::fs::read_dir(&self.root).await?;
        while let Some(entry) = entries.next_entry().await? {
            let metadata = entry.metadata().await?;
            let stale = metadata
                .modified()?
                .checked_add(BLOB_TTL)
                .is_none_or(|expires| expires <= SystemTime::now());
            if stale && metadata.is_file() {
                tokio::fs::remove_file(entry.path()).await?;
            }
        }
        Ok(())
    }

    fn path_for_id(&self, id: &str) -> PathBuf {
        self.root.join(id.replace(':', "_"))
    }
}

#[cfg(unix)]
async fn set_private_dir_permissions(path: &Path) -> Result<(), std::io::Error> {
    use std::os::unix::fs::PermissionsExt;
    tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).await
}

#[cfg(not(unix))]
async fn set_private_dir_permissions(_path: &Path) -> Result<(), std::io::Error> {
    Ok(())
}

#[cfg(unix)]
async fn set_private_file_permissions(path: &Path) -> Result<(), std::io::Error> {
    use std::os::unix::fs::PermissionsExt;
    tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).await
}

#[cfg(not(unix))]
async fn set_private_file_permissions(_path: &Path) -> Result<(), std::io::Error> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{BlobError, BlobKind, BlobStore};

    #[tokio::test]
    async fn disconnect_reclaims_only_unclaimed_session_blobs() {
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let store = BlobStore::open(root.clone()).await.unwrap();
        let kind = BlobKind::Torrent;
        let abandoned = store.put("a", kind, b"a").await.unwrap();
        let live = store.put("b", kind, b"b").await.unwrap();
        let shared = store.put("legacy:1", kind, b"shared").await.unwrap();
        store.release_session("a").await.unwrap();
        store.release_session("legacy:1").await.unwrap();
        assert!(!store.path_for_id(&abandoned).exists());
        assert!(matches!(
            store.take("a", &abandoned, kind).await,
            Err(BlobError::NotFound)
        ));
        assert_eq!(store.take("b", &live, kind).await.unwrap(), b"b");
        assert_eq!(
            store.take("legacy:2", &shared, kind).await.unwrap(),
            b"shared"
        );
        tokio::fs::remove_dir(root).await.unwrap();
    }

    #[tokio::test]
    async fn blob_kind_and_single_use_are_enforced() {
        let root = std::env::temp_dir().join(format!(
            "fluxdown_blob_test_{}_{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        let store = BlobStore::open(root.clone()).await.expect("open store");
        let id = store
            .put("a", BlobKind::Torrent, b"torrent-bytes")
            .await
            .expect("put");
        assert!(matches!(
            store.take("a", &id, BlobKind::Plugin).await,
            Err(BlobError::WrongKind)
        ));
        for kind in [BlobKind::Torrent, BlobKind::Plugin, BlobKind::Logs] {
            let token = if kind == BlobKind::Torrent {
                id.clone()
            } else {
                store.put("a", kind, b"torrent-bytes").await.unwrap()
            };
            assert!(matches!(
                store.take("b", &token, kind).await,
                Err(BlobError::NotFound)
            ));
            let (a, b) = tokio::join!(store.take("a", &token, kind), store.take("a", &token, kind));
            match (a, b) {
                (Ok(bytes), Err(BlobError::NotFound)) | (Err(BlobError::NotFound), Ok(bytes)) => {
                    assert_eq!(bytes, b"torrent-bytes");
                }
                other => panic!("expected one claim winner: {other:?}"),
            }
            assert!(!store.path_for_id(&token).exists());
        }
        let expired = store.put("a", BlobKind::Logs, b"old").await.unwrap();
        store
            .entries
            .lock()
            .await
            .get_mut(&expired)
            .unwrap()
            .expires_at = std::time::UNIX_EPOCH;
        assert!(matches!(
            store.take("a", &expired, BlobKind::Logs).await,
            Err(BlobError::Expired)
        ));
        assert!(!store.path_for_id(&expired).exists());
        if let Err(error) = std::fs::remove_dir_all(root) {
            eprintln!("blob test directory removal failed: {error}");
        }
    }

    #[tokio::test]
    async fn failed_read_returns_only_the_original_unused_input() {
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let store = BlobStore::open(root.clone()).await.unwrap();
        let id = store.put("a", BlobKind::Plugin, b"original").await.unwrap();
        let path = store.path_for_id(&id);
        let held = root.join("held");
        std::fs::rename(&path, &held).unwrap();
        assert!(matches!(
            store.take("a", &id, BlobKind::Plugin).await,
            Err(BlobError::Io(_))
        ));
        std::fs::write(&path, b"other").unwrap();
        assert!(matches!(
            store.take("a", &id, BlobKind::Plugin).await,
            Err(BlobError::NotFound)
        ));
        std::fs::remove_file(&path).unwrap();
        std::fs::rename(held, &path).unwrap();
        assert_eq!(
            store.take("a", &id, BlobKind::Plugin).await.unwrap(),
            b"original"
        );
        std::fs::remove_dir(root).unwrap();
    }

    #[tokio::test]
    async fn cleanup_continues_after_a_managed_blob_cannot_be_deleted() {
        let root =
            std::env::temp_dir().join(format!("fluxdown_blob_cleanup_{}", uuid::Uuid::new_v4()));
        let store = BlobStore::open(root.clone()).await.expect("open store");
        let id = store
            .put("a", BlobKind::Torrent, b"payload")
            .await
            .expect("put");
        let blocked = store.path_for_id(&id);
        std::fs::remove_file(&blocked).expect("remove managed blob");
        std::fs::create_dir(&blocked).expect("replace managed blob with directory");
        let orphan = root.join("orphan.log");
        std::fs::write(&orphan, b"stale export").expect("create leftover export");

        let error = store
            .cleanup_all()
            .await
            .expect_err("cannot unlink a directory as a blob");
        let BlobError::Io(error) = error else {
            panic!("cleanup should retain the first I/O error");
        };
        assert_ne!(error.kind(), std::io::ErrorKind::NotFound);
        assert!(
            !orphan.exists(),
            "leftover exports must be cleaned despite the earlier error"
        );
        assert!(matches!(
            store.take("a", &id, BlobKind::Torrent).await,
            Err(BlobError::NotFound)
        ));
        if let Err(error) = std::fs::remove_dir_all(root) {
            eprintln!("blob cleanup test directory removal failed: {error}");
        }
    }
}
