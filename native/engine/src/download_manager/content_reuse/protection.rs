//! Read-only conflict checks. An empty result is not permission to unlink or replace.
use super::{Db, protected_reference};
use crate::file_hash::{FileIdentity, file_identity};
use std::collections::{BTreeMap, HashMap};
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

// Keep the actual spelling for all I/O. Resolve a missing suffix only below a
// real ancestor: a dangling symlink is not evidence of an unoccupied name.
pub(crate) struct Scope {
    path: PathBuf,
    object: Option<FileIdentity>,
}

impl Scope {
    pub(crate) fn read(path: &Path) -> io::Result<Self> {
        if !path.is_absolute() || path.components().any(|c| c == Component::ParentDir) {
            return Err(io::Error::other("unbound file protection path"));
        }
        let mut parent = path;
        loop {
            match std::fs::canonicalize(parent) {
                Ok(mut resolved) => {
                    let object = if parent == path {
                        file_identity(&resolved, &std::fs::metadata(&resolved)?, false)?
                    } else {
                        if !std::fs::metadata(&resolved)?.is_dir() {
                            return Err(io::ErrorKind::NotADirectory.into());
                        }
                        resolved.push(path.strip_prefix(parent).map_err(io::Error::other)?);
                        None
                    };
                    return Ok(Self {
                        path: comparison_key(resolved),
                        object,
                    });
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    match std::fs::symlink_metadata(parent) {
                        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                        Err(e) => return Err(e),
                        Ok(_) => return Err(error),
                    }
                    parent = parent.parent().ok_or(error)?;
                }
                Err(error) => return Err(error),
            }
        }
    }

    pub(super) fn contains(&self, other: &Self) -> bool {
        other.path.starts_with(&self.path) || self.object.is_some() && self.object == other.object
    }

    pub(crate) fn overlaps(&self, other: &Self) -> bool {
        self.contains(other) || self.path.starts_with(&other.path)
    }
}

pub(in crate::download_manager) fn comparison_key(mut path: PathBuf) -> PathBuf {
    if cfg!(any(windows, target_os = "macos", target_os = "ios")) {
        if let Some(text) = path.to_str() {
            return text.to_lowercase().into();
        }
        path.as_mut_os_string().make_ascii_lowercase();
    }
    path
}

pub(super) fn conservative(result: io::Result<bool>) -> bool {
    result.unwrap_or_else(|error| {
        tracing::warn!(%error, "cannot disprove a protected file conflict");
        true
    })
}

// The journal survives a restart, whereas the worker's in-memory exclusion does
// not. Cache names only within a publication gate; resolve objects at each use.
#[derive(Default)]
pub(super) struct Moves {
    residuals: crate::download_manager::cleanup_permit::Residuals,
    paths: Vec<PathBuf>,
}

impl Moves {
    pub(super) async fn load(db: &Db) -> Result<Arc<Self>, crate::db::DbError> {
        use crate::db::{BT_MOVE_JOURNAL_PREFIX, DbError};
        use crate::task_edit::storage::{JOURNAL_PREFIX, MovePlan};

        let mut paths = crate::output::publication::reserved_paths(db).await?;
        for (_, raw) in db.list_config_with_prefix(JOURNAL_PREFIX).await? {
            let plan: MovePlan = serde_json::from_str(&raw)
                .map_err(|_| DbError::InvalidConfig("invalid task relocation journal".into()))?;
            for (from, to) in plan.pairs {
                paths.extend([from, to]);
            }
        }
        // Read the protected members even when the current build cannot run BT.
        #[derive(serde::Deserialize)]
        struct Members {
            from: String,
            to: String,
            names: Vec<String>,
        }
        for (_, raw) in db.list_config_with_prefix(BT_MOVE_JOURNAL_PREFIX).await? {
            let members: Members = serde_json::from_str(&raw)
                .map_err(|_| DbError::InvalidConfig("invalid BT move journal".into()))?;
            for name in members.names {
                for dir in [&members.from, &members.to] {
                    paths.push(
                        protected_reference(dir, &name).ok_or_else(|| {
                            DbError::InvalidConfig("invalid BT move member".into())
                        })?,
                    );
                }
            }
        }
        let residuals = crate::download_manager::cleanup_permit::Residuals::load(db).await?;
        Ok(Arc::new(Self { paths, residuals }))
    }

    pub(super) async fn overlaps(self: &Arc<Self>, path: &Path) -> io::Result<bool> {
        if self.residuals.conflicts(path, None).await? {
            return Ok(true);
        }
        if self.paths.is_empty() {
            return Ok(false);
        }
        if self
            .paths
            .iter()
            .any(|p| p.starts_with(path) || path.starts_with(p))
        {
            return Ok(true);
        }
        let moves = Arc::clone(self);
        let path = path.to_owned();
        tokio::task::spawn_blocking(move || {
            let scope = Scope::read(&path)?;
            for other in &moves.paths {
                if scope.overlaps(&Scope::read(other)?) {
                    return Ok(true);
                }
            }
            Ok(false)
        })
        .await
        .map_err(io::Error::other)?
    }
}

// One index per committed snapshot, never shared across publication gates.
// Owner positions preserve duplicate references and allow excluding just the
// records actually relinquishing the artifact in this operation.
#[derive(Default)]
pub(crate) struct References {
    residuals: crate::download_manager::cleanup_permit::Residuals,
    owners: Vec<String>,
    paths: BTreeMap<PathBuf, Vec<usize>>,
    objects: HashMap<FileIdentity, Vec<usize>>,
    unknown: Vec<usize>,
}

impl References {
    pub(crate) async fn load(db: &Db) -> Result<Self, crate::db::DbError> {
        let mut index = Self::tasks(db).await?;
        index.residuals = crate::download_manager::cleanup_permit::Residuals::load(db).await?;
        Ok(index)
    }

    pub(in crate::download_manager) async fn tasks(db: &Db) -> Result<Self, crate::db::DbError> {
        let rows = db.reused_file_paths().await?;
        if rows.is_empty() {
            return Ok(Self::default());
        }
        Ok(tokio::task::spawn_blocking(move || Self::build(rows))
            .await
            .map_err(io::Error::other)?)
    }

    fn build(rows: Vec<(String, String, String)>) -> Self {
        let mut index = Self {
            owners: Vec::with_capacity(rows.len()),
            ..Self::default()
        };
        for (id, dir, name) in rows {
            let pos = index.owners.len();
            index.owners.push(id);
            let Some(path) = protected_reference(&dir, &name) else {
                index.unknown.push(pos);
                continue;
            };
            match Scope::read(&path) {
                Ok(scope) => {
                    if let Some(object) = scope.object {
                        index.objects.entry(object).or_default().push(pos);
                    }
                    let raw = comparison_key(path);
                    if raw != scope.path {
                        index.paths.entry(raw).or_default().push(pos);
                    }
                    index.paths.entry(scope.path).or_default().push(pos);
                }
                Err(error) => {
                    tracing::debug!(%error, "unresolved historical reference");
                    index.unknown.push(pos);
                }
            }
        }
        index
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.owners.is_empty() && self.residuals.is_empty()
    }

    pub(crate) async fn protects(&self, path: &Path, exclude: &[String]) -> bool {
        conservative(self.check(path, exclude).await)
    }

    pub(crate) async fn check(&self, path: &Path, exclude: &[String]) -> io::Result<bool> {
        if self.residuals.conflicts(path, None).await? {
            return Ok(true);
        }
        if self.is_empty() {
            return Ok(false);
        }
        let active = |positions: &[usize]| {
            positions
                .iter()
                .any(|&pos| self.owners.get(pos).is_none_or(|id| !exclude.contains(id)))
        };
        if active(&self.unknown) {
            return Err(io::Error::other("unresolved historical reference"));
        }
        let under = |root: &Path| {
            self.paths
                .range::<Path, _>((std::ops::Bound::Included(root), std::ops::Bound::Unbounded))
                .take_while(|(path, _)| path.starts_with(root))
                .any(|(_, positions)| active(positions))
        };
        let raw = path.to_owned();
        let (raw, scope) = tokio::task::spawn_blocking(move || {
            let scope = Scope::read(&raw)?;
            Ok::<_, io::Error>((comparison_key(raw), scope))
        })
        .await
        .map_err(io::Error::other)??;
        Ok(under(&scope.path)
            || (raw != scope.path && under(&raw))
            || scope
                .object
                .and_then(|id| self.objects.get(&id))
                .is_some_and(|positions| active(positions)))
    }
}

#[cfg(test)]
mod tests {
    use super::{Db, References};
    use crate::file_exists::{ExistsDecision, OverwritePolicy};
    use std::collections::HashSet;
    use std::fs;
    use std::path::Path;

    async fn link(db: &Db, id: &str, dir: &Path, name: &str) {
        db.insert_task(
            id,
            "https://example.test/item",
            name,
            dir.to_str().unwrap(),
            1,
            4,
            "",
            "",
            "",
            1,
        )
        .await
        .unwrap();
        db.set_exists_decision(id, ExistsDecision::Reuse.as_db())
            .await
            .unwrap();
        db.update_task_status(id, 3, "").await.unwrap();
    }

    #[tokio::test]
    async fn excluded_owners_do_not_hide_another_reference_or_an_alias() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("saved");
        let other = root.path().join("different");
        fs::create_dir(&dir).unwrap();
        fs::create_dir(&other).unwrap();
        fs::write(dir.join("entry"), b"data").unwrap();
        fs::write(other.join("entry"), b"data").unwrap();
        let hard = other.join("alias");
        fs::hard_link(dir.join("entry"), &hard).unwrap();
        let db = Db::connect("sqlite::memory:").await.unwrap();
        link(&db, "first", &dir, "entry").await;
        link(&db, "second", &dir, "entry").await;
        let links = References::load(&db).await.unwrap();
        assert!(links.check(&dir, &["first".into()]).await.unwrap());
        assert!(links.check(&hard, &["second".into()]).await.unwrap());
        assert!(
            !links
                .check(&hard, &["first".into(), "second".into()])
                .await
                .unwrap()
        );
        assert!(!links.check(&other.join("entry"), &[]).await.unwrap());
        assert!(links.check(root.path(), &[]).await.unwrap());
        assert!(!links.check(&root.path().join("save"), &[]).await.unwrap());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn unresolved_reference_forbids_replacement_not_exclusive_publication() {
        let (_root, db, output) = Db::isolated_output().await;
        let bad = output.join("unresolved");
        link(&db, "unknown", &bad, "other").await;
        std::os::unix::fs::symlink(&bad, &bad).unwrap();
        let destination = output.join("saved");
        fs::create_dir(&destination).unwrap();
        let stage = output.join("stage");
        for expected in ["item.bin", "item (1).bin"] {
            fs::write(&stage, expected).unwrap();
            let actual = crate::downloader::claim_final_name(
                &db,
                &stage,
                &destination,
                "item.bin",
                &OverwritePolicy::Any,
                &HashSet::new(),
            )
            .await
            .unwrap();
            assert_eq!(actual, expected);
            assert_eq!(
                fs::read_to_string(destination.join(expected)).unwrap(),
                expected
            );
        }
        assert_eq!(fs::read(destination.join("item.bin")).unwrap(), b"item.bin");
        fs::remove_file(&bad).unwrap();
        fs::create_dir(&bad).unwrap();
        fs::write(&stage, b"next").unwrap();
        let actual = crate::downloader::claim_final_name(
            &db,
            &stage,
            &destination,
            "item.bin",
            &OverwritePolicy::Any,
            &HashSet::new(),
        )
        .await
        .unwrap();
        assert_eq!(actual, "item.bin");
        assert_eq!(fs::read(destination.join("item.bin")).unwrap(), b"next");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn edit_journal_excludes_old_object_and_future_name_under_parent_alias() {
        use crate::task_edit::storage::JOURNAL_PREFIX;
        let root = tempfile::tempdir().unwrap();
        let db = Db::connect("sqlite::memory:").await.unwrap();
        let old = root.path().join("old");
        let hard = root.path().join("alias");
        fs::write(&old, b"keep").unwrap();
        fs::hard_link(&old, &hard).unwrap();
        let alias_dir = root.path().join("redirect");
        std::os::unix::fs::symlink(root.path(), &alias_dir).unwrap();
        let new = root.path().join("future/item");
        let raw = serde_json::json!({
            "task_id":"editing", "old_dir":root.path(), "old_name":"old",
            "new_dir":root.path().join("future"), "new_name":"item",
            "pairs":[[old, new]], "created":[]
        });
        db.set_config(&format!("{JOURNAL_PREFIX}editing"), &raw.to_string())
            .await
            .unwrap();
        for issue in [
            hard,
            alias_dir.join("future/item"),
            root.path().join("future"),
        ] {
            assert!(
                db.ensure_no_path_edits(std::iter::once(issue.as_path()))
                    .await
                    .is_err()
            );
        }
        db.ensure_no_path_edits(std::iter::once(alias_dir.join("different/item").as_path()))
            .await
            .unwrap();
        assert_eq!(fs::read(old).unwrap(), b"keep");
        assert!(!new.exists());
    }

    #[tokio::test]
    async fn publication_waits_for_both_sides_of_old_moves_even_without_bt() {
        let root = tempfile::tempdir().unwrap();
        let db = Db::connect("sqlite::memory:").await.unwrap();
        let old = root.path().join("old");
        let new = root.path().join("new");
        fs::create_dir(&old).unwrap();
        fs::create_dir(&new).unwrap();
        let stage = root.path().join("stage");
        fs::write(&stage, b"payload").unwrap();
        fs::write(old.join("original"), b"keep").unwrap();
        fs::hard_link(old.join("original"), new.join("alias")).unwrap();
        let key = format!("{}other", crate::db::BT_MOVE_JOURNAL_PREFIX);
        let journal = serde_json::json!({"from":old, "to":new, "names":["original","future"]});
        db.set_config(&key, &journal.to_string()).await.unwrap();
        let avoid = HashSet::new();
        let claim = |dir, name| {
            crate::downloader::claim_final_name(
                &db,
                &stage,
                dir,
                name,
                &OverwritePolicy::Any,
                &avoid,
            )
        };
        for (dir, name) in [(&old, "future"), (&new, "future"), (&new, "alias")] {
            assert!(claim(dir, name).await.is_err());
            assert_eq!(fs::read(&stage).unwrap(), b"payload");
            assert!(!dir.join("future").exists());
        }
        assert_eq!(fs::read(old.join("original")).unwrap(), b"keep");
        db.set_config(&key, "{").await.unwrap();
        assert!(claim(&new, "other").await.is_err());
        assert!(!new.join("other").exists());
        db.delete_config(&key).await.unwrap();
        assert_eq!(claim(&new, "future").await.unwrap(), "future");
        assert_eq!(fs::read(new.join("future")).unwrap(), b"payload");
    }

    #[tokio::test]
    async fn reference_index_preserves_exact_scope_for_large_snapshots() {
        let root = tempfile::tempdir().unwrap();
        let db = Db::connect("sqlite::memory:").await.unwrap();
        let mut prior = 0;
        for count in [32, 320] {
            for n in prior..count {
                link(&db, &n.to_string(), root.path(), &format!("item-{n}")).await;
            }
            prior = count;
            let guard = db.lock_reuse_publication().await;
            let start = std::time::Instant::now();
            let links = References::load(&db).await.unwrap();
            let loaded = start.elapsed();
            for n in 0..16 {
                assert!(
                    links
                        .check(&root.path().join(format!("item-{}", count - n - 1)), &[])
                        .await
                        .unwrap()
                );
                assert!(
                    !links
                        .check(&root.path().join(format!("item-{}", count + n)), &[])
                        .await
                        .unwrap()
                );
            }
            let held = start.elapsed();
            drop(guard);
            eprintln!("history={count} build={loaded:?} lock_for_build_and_32_checks={held:?}");
        }
    }
}
