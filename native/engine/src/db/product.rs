//! A managed host occupies product roots through the last writer clone, not
//! through the last UI request. The deployment has already assigned each root;
//! this path never creates or repairs a registration.
use super::{Db, DbError, EngineWriteGuard};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

#[derive(Debug, thiserror::Error)]
#[error("replacement requires an isolated product root")]
pub(crate) struct ProductAuthorityRequired;

fn route_directories(column: &str) -> Result<BTreeSet<String>, DbError> {
    let Some(route) = crate::category_route::CategoryRoute::try_from_column(column)
        .map_err(DbError::InvalidConfig)?
    else {
        return Ok(BTreeSet::new());
    };
    Ok([route.base_dir, route.other_dir]
        .into_iter()
        .chain(route.rules.into_iter().map(|rule| rule.save_dir))
        .chain(route.archive_categories.into_values())
        .chain(
            route
                .archive
                .into_iter()
                .flat_map(|archive| [archive.category_dir, archive.base_dir]),
        )
        .filter(|dir| !dir.is_empty())
        .collect())
}

impl Db {
    pub(super) async fn route_anchors(
        &self,
        rows: &[super::NewTaskRow<'_>],
        anchors: &BTreeMap<String, String>,
    ) -> Result<BTreeMap<String, String>, DbError> {
        let mut routes = BTreeMap::new();
        let mut paths = BTreeSet::new();
        for row in rows {
            if !row.category_route.is_empty() && !routes.contains_key(row.category_route) {
                let directories = route_directories(row.category_route)?;
                paths.extend(directories.iter().cloned());
                routes.insert(row.category_route.to_owned(), directories);
            }
        }
        if routes.is_empty() {
            return Ok(BTreeMap::new());
        }
        paths.retain(|path| !anchors.contains_key(path));
        let extra = if paths.is_empty() {
            BTreeMap::new()
        } else {
            self.hold_destinations(paths.iter().map(String::as_str))
                .await?;
            tokio::task::spawn_blocking(move || {
                let mut stamps = BTreeMap::new();
                for dir in paths {
                    let stamp = fluxdown_storage_guard::destination::capture(Path::new(&dir))?;
                    stamps.insert(dir, stamp);
                }
                Ok::<_, std::io::Error>(stamps)
            })
            .await
            .map_err(std::io::Error::other)??
        };
        routes
            .into_iter()
            .map(|(column, dirs)| {
                let mut evidence = BTreeMap::new();
                for dir in dirs {
                    let stamp = anchors
                        .get(&dir)
                        .or_else(|| extra.get(&dir))
                        .ok_or_else(|| DbError::InvalidConfig("missing category anchor".into()))?;
                    evidence.insert(dir, stamp);
                }
                Ok((
                    column,
                    serde_json::to_string(&evidence).map_err(std::io::Error::other)?,
                ))
            })
            .collect()
    }

    pub(super) async fn verify_route_anchors(
        &self,
        column: &str,
        evidence: &str,
    ) -> Result<(), DbError> {
        let dirs = route_directories(column)?;
        self.hold_destinations(dirs.iter().map(String::as_str))
            .await?;
        let stamps: BTreeMap<String, String> = serde_json::from_str(evidence)
            .map_err(|error| DbError::InvalidConfig(error.to_string()))?;
        tokio::task::spawn_blocking(move || {
            for dir in dirs {
                let stamp = stamps
                    .get(&dir)
                    .ok_or(std::io::ErrorKind::PermissionDenied)?;
                fluxdown_storage_guard::destination::verify(Path::new(&dir), stamp)?;
            }
            Ok::<_, std::io::Error>(())
        })
        .await
        .map_err(std::io::Error::other)??;
        Ok(())
    }

    pub(super) async fn creation_anchors(
        &self,
        rows: &[super::NewTaskRow<'_>],
        default_dir: Option<&str>,
    ) -> Result<BTreeMap<String, String>, DbError> {
        if rows.is_empty() {
            return Ok(BTreeMap::new());
        }
        let mut dirs = BTreeSet::new();
        for row in rows {
            if Path::new(row.save_dir).is_absolute() && !dirs.contains(row.save_dir) {
                dirs.insert(row.save_dir.to_owned());
            }
        }
        let mut optional_root = None;
        if let Some(default) = default_dir
            && crate::category_route::validate_directory(default).is_ok()
            && !dirs.contains(default)
        {
            match self.hold_destinations([default]).await {
                Ok(()) => optional_root = Some(default.to_owned()),
                Err(error) => tracing::debug!(%error, "default reuse root not authorized"),
            }
        }
        Self::capture_creation_dirs(dirs, optional_root).await
    }

    pub(super) async fn capture_creation_dirs(
        dirs: BTreeSet<String>,
        optional_root: Option<String>,
    ) -> Result<BTreeMap<String, String>, DbError> {
        Ok(tokio::task::spawn_blocking(move || {
            let mut stamps = BTreeMap::new();
            for dir in dirs {
                let stamp = fluxdown_storage_guard::destination::capture(Path::new(&dir))?;
                stamps.insert(dir, stamp);
            }
            if let Some(dir) = optional_root {
                match fluxdown_storage_guard::destination::capture(Path::new(&dir)) {
                    Ok(stamp) => {
                        stamps.insert(dir, stamp);
                    }
                    Err(error) => tracing::debug!(%error, "default reuse root unavailable"),
                }
            }
            Ok::<_, std::io::Error>(stamps)
        })
        .await
        .map_err(std::io::Error::other)??)
    }

    pub(crate) async fn reuse_root_allowed(
        &self,
        task_id: &str,
        directory: &str,
        history: Option<&str>,
    ) -> Result<bool, DbError> {
        crate::category_route::validate_directory(directory).map_err(DbError::InvalidConfig)?;
        let stamp: Option<String> = if let Some(name) = history {
            sqlx::query_scalar(
                "SELECT r.stamp FROM task_creation_roots r JOIN tasks t ON t.id=r.task_id
                WHERE r.directory=$1 AND t.save_dir=$1 AND t.status=3 AND t.id<>$2
                AND t.file_missing NOT IN (2,4) AND (t.file_name=$3 OR EXISTS
                    (SELECT 1 FROM task_artifacts a WHERE a.task_id=t.id AND a.file_name=$3))
                ORDER BY t.completed_at DESC LIMIT 1",
            )
            .bind(directory)
            .bind(task_id)
            .bind(name)
            .fetch_optional(self.pool())
            .await?
        } else {
            sqlx::query_scalar(
                "SELECT reuse_stamp FROM task_creation_roots WHERE task_id=$1 AND reuse_dir=$2",
            )
            .bind(task_id)
            .bind(directory)
            .fetch_optional(self.pool())
            .await?
        };
        let Some(stamp) = stamp else { return Ok(false) };
        self.hold_destinations([directory]).await?;
        Self::verify_stamp(directory, stamp).await?;
        Ok(true)
    }

    async fn verify_stamp(directory: &str, stamp: String) -> Result<(), DbError> {
        let path = PathBuf::from(directory);
        tokio::task::spawn_blocking(move || {
            fluxdown_storage_guard::destination::verify(&path, &stamp)
        })
        .await
        .map_err(std::io::Error::other)??;
        Ok(())
    }

    pub(crate) async fn hold_task_destination(
        &self,
        id: &str,
        directory: &str,
    ) -> Result<(), DbError> {
        self.hold_destinations([directory]).await?;
        if let Some(stamp) = sqlx::query_scalar(
            "SELECT stamp FROM task_creation_roots WHERE task_id=$1 AND directory=$2",
        )
        .bind(id)
        .bind(directory)
        .fetch_optional(self.pool())
        .await?
        {
            Self::verify_stamp(directory, stamp).await?;
        }
        Ok(())
    }

    pub(crate) fn staging(&self) -> Option<&fluxdown_storage_guard::Workspace> {
        self.writer.as_ref()?.staging.as_ref()
    }

    pub(crate) fn stage_path(&self, task: &str, path: PathBuf) -> std::io::Result<PathBuf> {
        use sha2::{Digest, Sha256};
        let Some(workspace) = self.staging() else {
            return Ok(path);
        };
        let key = format!("{:x}", Sha256::digest(task.as_bytes()));
        let name = path.file_name().ok_or(std::io::ErrorKind::InvalidInput)?;
        Ok(workspace.task_dir(&key)?.join(name))
    }

    pub(crate) async fn cleanup_owner(&self, path: &Path) -> std::io::Result<EngineWriteGuard> {
        if let Some(owner) = &self.writer
            && let Some(workspace) = &owner.staging
            && workspace.contains(path)?
        {
            let guard = EngineWriteGuard {
                lease: owner.clone(),
            };
            guard.verify_lease().await.map_err(std::io::Error::other)?;
            return Ok(guard);
        }
        self.replacement_guard().await
    }

    pub(crate) async fn hold_destinations<'a>(
        &self,
        directories: impl IntoIterator<Item = &'a str>,
    ) -> Result<(), DbError> {
        let Some(owner) = self
            .writer
            .as_ref()
            .filter(|owner| owner.binding.is_some() || owner.workspace_scope.is_some())
        else {
            // Unmanaged embedded stores have no deployment authority to exercise.
            return Ok(());
        };
        let unique: BTreeSet<_> = directories.into_iter().collect();
        let mut dirs = Vec::with_capacity(unique.len());
        for directory in unique {
            crate::category_route::validate_directory(directory).map_err(DbError::InvalidConfig)?;
            dirs.push(PathBuf::from(directory));
        }
        if owner.postgres_connection.is_some() {
            EngineWriteGuard {
                lease: owner.clone(),
            }
            .verify_lease()
            .await?;
        }
        let guard = EngineWriteGuard {
            lease: owner.clone(),
        };
        tokio::task::spawn_blocking(move || guard.hold_checked(&dirs))
            .await
            .map_err(std::io::Error::other)?
    }

    pub(crate) async fn own_publication(&self) -> tokio::sync::OwnedMutexGuard<()> {
        self.reuse_publication.clone().lock_owned().await
    }

    // No conditional replace primitive is available on an arbitrary user directory.
    // Only an independently isolated product namespace can authorize this operation.
    pub(crate) async fn replacement_guard(&self) -> std::io::Result<EngineWriteGuard> {
        let owner = self
            .writer
            .as_ref()
            .filter(|owner| owner.binding.is_some() || owner.postgres_connection.is_some())
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    ProductAuthorityRequired,
                )
            })?;
        let guard = EngineWriteGuard {
            lease: owner.clone(),
        };
        guard.verify_lease().await.map_err(std::io::Error::other)?;
        Ok(guard)
    }
}

impl EngineWriteGuard {
    pub(crate) fn check_creation(&self, source: &Path, target: &Path) -> std::io::Result<()> {
        if let Some(workspace) = &self.lease.staging {
            self.verify_files().map_err(std::io::Error::other)?;
            if !workspace.contains(source)? || workspace.contains(target)? {
                return Err(std::io::ErrorKind::PermissionDenied.into());
            }
            return Ok(());
        }
        self.check_replacement(source, target)
    }

    fn hold_checked(&self, dirs: &[PathBuf]) -> Result<(), DbError> {
        let owner = &self.lease;
        owner.verify_files()?;
        if let Some(binding) = &owner.binding {
            // External SQLite: the member, not its host workspace, owns products.
            binding.hold_destinations(dirs)?;
        } else {
            let scope = owner
                .workspace_scope
                .as_ref()
                .filter(|_| owner.postgres_connection.is_some())
                .ok_or_else(|| DbError::InvalidConfig("unbound product owner".into()))?;
            scope.hold_postgres_destinations(dirs)?;
        }
        Ok(())
    }

    pub(crate) fn check_replacement(&self, source: &Path, target: &Path) -> std::io::Result<()> {
        fn directory(path: &Path) -> std::io::Result<&Path> {
            let dir = path.parent().ok_or(std::io::ErrorKind::InvalidInput)?;
            crate::category_route::validate_directory(
                dir.to_str().ok_or(std::io::ErrorKind::InvalidInput)?,
            )
            .map_err(std::io::Error::other)?;
            Ok(dir)
        }
        if let Some(workspace) = &self.lease.staging {
            self.verify_files().map_err(std::io::Error::other)?;
            if source == target && workspace.contains(source)? {
                return Ok(());
            }
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                ProductAuthorityRequired,
            ));
        }
        let from = directory(source)?;
        let to = directory(target)?;
        let result = if from == to {
            self.hold_checked(&[from.to_owned()])
        } else {
            self.hold_checked(&[from.to_owned(), to.to_owned()])
        };
        result.map_err(std::io::Error::other)
    }
}

#[cfg(test)]
mod tests {
    use super::super::{CreateBatchRecord, NewTaskRow};
    use super::Db;
    use crate::download_manager::{DownloadManager, DownloadManagerConfig, TaskDonePhase};
    use crate::storage_fixture;
    use fluxdown_storage_guard::Role;
    use std::fs;
    use std::path::Path;
    use std::sync::Arc;
    use std::time::Duration;

    fn row<'a>(id: &'a str, dir: &'a Path) -> NewTaskRow<'a> {
        NewTaskRow {
            id,
            url: "http://127.0.0.1:1/test.bin",
            file_name: "test.bin",
            save_dir: dir.to_str().unwrap(),
            queue_id: crate::model::MAIN_QUEUE_ID,
            status: 2,
            ..Default::default()
        }
    }

    async fn provision(base: &Path) -> anyhow::Result<Arc<fluxdown_storage_guard::Registry>> {
        let data = base.join("data");
        let output = base.join("out");
        let foreign = base.join("foreign");
        let control = base.join("control");
        for dir in [&data, &output, &foreign] {
            fs::create_dir(dir)?;
        }
        let registry = storage_fixture::provision(&control, &[(&data, &["engine"])])?;
        let (db, guard) =
            Db::open_registered(&data, None, registry.acquire(&data, Role::Engine)?).await?;
        let library = guard.lease.binding.as_ref().unwrap().library();
        db.close().await;
        drop((db, guard, registry));
        let doc = serde_json::from_slice(&fs::read(control.join("scopes.json"))?)?;
        Ok(storage_fixture::publish(
            &control,
            doc,
            &[(&output, library), (&foreign, [7; 16])],
        )?)
    }

    impl Db {
        pub(crate) async fn isolated_output() -> (tempfile::TempDir, Self, std::path::PathBuf) {
            let temp = tempfile::tempdir().unwrap();
            let base = temp.path().canonicalize().unwrap();
            #[cfg(windows)]
            let base = std::path::PathBuf::from(base.to_str().unwrap().trim_start_matches(r"\\?\"));
            let db = Self::with_test_products(&base).await.unwrap();
            (temp, db, base.join("out"))
        }

        pub(crate) async fn with_test_products(base: &Path) -> anyhow::Result<Self> {
            let index = provision(base).await?;
            let data = base.join("data");
            let (db, _guard) =
                Db::open_registered(&data, None, index.acquire(&data, Role::Engine)?).await?;
            Ok(db)
        }
    }

    #[tokio::test]
    async fn registered_batch_and_resume_require_the_original_root() -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let base = temp.path().canonicalize()?;
        #[cfg(windows)]
        let base = std::path::PathBuf::from(base.to_str().unwrap().trim_start_matches(r"\\?\"));
        let data = base.join("data");
        let output = base.join("out");
        let foreign = base.join("foreign");
        let registry = provision(&base).await?;
        let open = || registry.acquire(&data, Role::Engine);
        let (db, guard) = Db::open_registered(&data, None, open()?).await?;
        let nested = output.join("missing/child");
        for bad in [&foreign, &data, &base, &nested.join("../outside")] {
            let batch = CreateBatchRecord {
                batch_id: "rejected",
                results: "[]",
            };
            assert!(
                db.insert_new_tasks(&[row("a", &nested), row("b", bad)], Some(batch))
                    .await
                    .is_err()
            );
            assert!(db.load_create_batch_results("rejected").await?.is_none());
            assert!(db.load_all_tasks().await?.is_empty());
        }
        assert!(!nested.exists());
        let binding = guard.lease.binding.as_ref().unwrap();
        let occupied = binding.acquire_product(&output)?;
        assert!(
            db.insert_new_tasks(&[row("a", &output)], None)
                .await
                .is_err()
        );
        drop(occupied);
        db.insert_new_tasks(&[row("a", &nested), row("b", &output)], None)
            .await?;
        assert!(!nested.exists());
        assert_eq!(
            binding.acquire_product(&output).err().unwrap().kind(),
            std::io::ErrorKind::WouldBlock
        );
        #[cfg(unix)]
        {
            let link = output.join("missing");
            std::os::unix::fs::symlink(&foreign, &link)?;
            assert!(
                db.insert_new_tasks(&[row("alias", &nested)], None)
                    .await
                    .is_err()
            );
            fs::remove_file(link)?;
        }
        db.close().await;
        drop((guard, db));
        let (db, guard) = Db::open_registered(&data, None, open()?).await?;
        let mut manager = DownloadManager::new(
            db.clone(),
            DownloadManagerConfig {
                max_concurrent: 1,
                speed_limit_bps: 0,
                upload_limit_bps: 0,
                default_save_dir: output.to_str().unwrap().to_owned(),
                app_data_dir: data.to_str().unwrap().to_owned(),
                data_dir: data.clone(),
                bt_config: Default::default(),
                proxy_config: Default::default(),
                user_agent: String::new(),
            },
            Arc::new(crate::NoopSink),
            Arc::new(crate::NoopSelection),
        )?;
        manager.set_max_auto_retries(0);
        manager.load_queues().await?;
        let mut done = manager.take_done_rx().unwrap();
        db.hold_destinations([output.to_str().unwrap()]).await?;
        let original = base.join("original");
        fs::rename(&output, &original)?;
        fs::create_dir(&output)?;
        assert!(
            db.insert_new_tasks(&[row("changed", &output)], None)
                .await
                .is_err()
        );
        manager.resume_task("a").await;
        let receipt = tokio::time::timeout(Duration::from_secs(3), done.recv())
            .await?
            .unwrap();
        assert!(matches!(receipt.phase, TaskDonePhase::Finished));
        assert_eq!(receipt.task_id, "a");
        manager.on_task_done(&receipt).await;
        let task = db.load_task_by_id("a").await?.unwrap();
        assert_eq!(task.status, 4);
        assert!(
            task.error_message.contains("storage root changed"),
            "{}",
            task.error_message
        );
        assert!(output.read_dir()?.next().is_none());
        fs::remove_dir(&output)?;
        fs::rename(original, &output)?;
        db.insert_new_tasks(&[row("restored", &output)], None)
            .await?;
        manager.shutdown().await;
        drop(manager);
        db.close().await;
        drop((db, guard));
        let (db, guard) = Db::open_registered(&data, None, open()?).await?;
        db.hold_destinations([output.to_str().unwrap()]).await?;
        assert_eq!(db.load_all_tasks().await?.len(), 3);
        db.close().await;
        drop((db, guard));
        Ok(())
    }
}
