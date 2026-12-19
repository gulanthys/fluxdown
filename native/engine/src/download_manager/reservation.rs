//! In-flight names exclude competitors, never authorize opening or replacing a file.
use super::content_reuse::{ReusePublication, protection::comparison_key as folded};
use crate::downloader::{TEMP_EXT, companion_mp4_name};
use crate::temp_file_guard::{ReservationKey as Key, planned_keys};
use std::collections::{HashMap, HashSet};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

#[derive(Default)]
pub(super) struct Reservations(Mutex<Index>);

#[derive(Default)]
struct Index {
    files: HashMap<Key, Arc<Path>>,
    directories: HashMap<Key, usize>,
    partials: HashSet<PathBuf>,
}

struct Plan {
    keys: Vec<Key>,
    directories: Vec<Key>,
    partials: Vec<PathBuf>,
}

impl Plan {
    fn read(partial: PathBuf, mp4: bool, audio: bool) -> io::Result<Self> {
        let name = partial
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(|n| n.strip_suffix(TEMP_EXT))
            .filter(|n| !n.is_empty())
            .ok_or_else(|| io::Error::other("invalid download partial name"))?;
        let output = partial.with_file_name(name);
        let mut outputs = Vec::with_capacity(1 + usize::from(mp4) + usize::from(audio));
        outputs.push(output.clone());
        if mp4 {
            let video = partial.with_file_name(companion_mp4_name(name));
            // The seal belongs to the raw volume, not to a remux candidate.
            outputs.push(partial.with_file_name(format!("{name}.recording")));
            if video != output {
                outputs.push(video);
            }
        }
        if audio {
            outputs.push(crate::media::build_audio_path(&output));
        }
        let dir = output
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let parent = match std::fs::canonicalize(dir) {
            Ok(path) => path,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                super::content_reuse::canonicalize_lenient(&std::path::absolute(dir)?)?
            }
            Err(error) => return Err(error),
        };
        let missing = !parent.try_exists()?;
        let directories = parent
            .ancestors()
            .map(|p| Key::Path(folded(p.to_owned())))
            .collect();
        let mut keys = Vec::with_capacity(outputs.len() * 6);
        let mut partials = Vec::with_capacity(outputs.len());
        for output in outputs {
            let mut temp = output.as_os_str().to_owned();
            temp.push(TEMP_EXT);
            let temp = PathBuf::from(temp);
            for path in [&output, &temp] {
                let leaf = path
                    .file_name()
                    .ok_or_else(|| io::Error::other("missing output name"))?;
                let entry = parent.join(leaf);
                if missing {
                    keys.push(Key::Path(folded(entry)));
                } else {
                    for key in planned_keys(&entry)? {
                        keys.push(match key {
                            Key::Path(path) => Key::Path(folded(path)),
                            Key::Entry(id, name) => {
                                Key::Entry(id, folded(name.into()).into_os_string())
                            }
                            object => object,
                        });
                    }
                }
            }
            partials.push(temp);
        }
        Ok(Self {
            keys,
            directories,
            partials,
        })
    }

    fn conflicts(&self, index: &Index, own: Option<&Arc<Path>>) -> io::Result<bool> {
        let foreign = |key: &Key| {
            index
                .files
                .get(key)
                .is_some_and(|ticket| !own.is_some_and(|own| Arc::ptr_eq(own, ticket)))
        };
        if self.directories.iter().any(foreign) {
            // Renumbering the leaf cannot fix a parent already reserved as a file.
            return Err(io::ErrorKind::NotADirectory.into());
        }
        Ok(self
            .keys
            .iter()
            .any(|key| foreign(key) || index.directories.contains_key(key)))
    }
}

impl Reservations {
    fn entries(&self) -> MutexGuard<'_, Index> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(super) async fn contains(&self, partial: &Path) -> bool {
        self.conflicts_except(partial, None).await
    }

    pub(super) async fn conflicts_except(&self, partial: &Path, own: Option<&Arc<Path>>) -> bool {
        if self.entries().files.is_empty() {
            return false;
        }
        let path = partial.to_owned();
        let result = tokio::task::spawn_blocking(move || Plan::read(path, false, false))
            .await
            .map_err(io::Error::other)
            .and_then(|plan| plan)
            .and_then(|plan| plan.conflicts(&self.entries(), own));
        match result {
            Ok(conflict) => conflict,
            Err(error) => {
                crate::logger::report_warning(
                    "download-manager",
                    "check output reservation",
                    &error,
                );
                true
            }
        }
    }

    pub(super) fn snapshot(&self) -> HashSet<PathBuf> {
        self.entries().partials.clone()
    }
}

pub(super) struct ReservedTempPath {
    owner: Arc<Reservations>,
    ticket: Arc<Path>,
    plan: Plan,
}

impl ReservedTempPath {
    pub(super) fn claim_blocking(
        owner: &Arc<Reservations>,
        partial: PathBuf,
        mp4: bool,
        audio: bool,
    ) -> io::Result<Option<Self>> {
        let plan = Plan::read(partial, mp4, audio)?;
        let mut entries = owner.entries();
        if plan.conflicts(&entries, None)? {
            return Ok(None);
        }
        let ticket: Arc<Path> = plan
            .partials
            .first()
            .ok_or_else(|| io::Error::other("empty reservation"))?
            .as_path()
            .into();
        for key in &plan.keys {
            entries.files.insert(key.clone(), Arc::clone(&ticket));
        }
        for directory in &plan.directories {
            *entries.directories.entry(directory.clone()).or_default() += 1;
        }
        entries.partials.extend(plan.partials.iter().cloned());
        Ok(Some(Self {
            owner: Arc::clone(owner),
            ticket,
            plan,
        }))
    }

    pub(super) async fn acquire(
        owner: &Arc<Reservations>,
        partial: PathBuf,
        mp4: bool,
        audio: bool,
    ) -> io::Result<Option<Self>> {
        let owner = Arc::clone(owner);
        tokio::task::spawn_blocking(move || Self::claim_blocking(&owner, partial, mp4, audio))
            .await
            .map_err(io::Error::other)?
    }

    // A reservation covers every planned track and partial, including absent
    // names. A persisted rollback obligation can still need either side.
    pub(super) fn partials(&self) -> &[PathBuf] {
        &self.plan.partials
    }

    pub(super) async fn check_moves(db: &crate::db::Db, partials: &[PathBuf]) -> io::Result<()> {
        let publication = ReusePublication::lock(db).await;
        for partial in partials {
            publication.ensure_not_moving(partial).await?;
            publication
                .ensure_not_moving(&partial.with_extension(""))
                .await?;
        }
        Ok(())
    }

    pub(super) fn path(&self) -> &Path {
        &self.ticket
    }

    pub(super) fn ticket(&self) -> Arc<Path> {
        Arc::clone(&self.ticket)
    }
}

impl Drop for ReservedTempPath {
    fn drop(&mut self) {
        let mut entries = self.owner.entries();
        for key in &self.plan.keys {
            entries.files.remove(key);
        }
        for directory in &self.plan.directories {
            if let Some(count) = entries.directories.get_mut(directory) {
                *count -= 1;
                if *count == 0 {
                    entries.directories.remove(directory);
                }
            }
        }
        for path in &self.plan.partials {
            entries.partials.remove(path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Reservations, ReservedTempPath, TEMP_EXT};
    use crate::file_exists::OverwritePolicy;
    use std::path::Path;
    use std::sync::Arc;

    fn claim(owner: &Arc<Reservations>, path: &Path) -> Option<ReservedTempPath> {
        let mut partial = path.as_os_str().to_owned();
        partial.push(TEMP_EXT);
        ReservedTempPath::claim_blocking(owner, partial.into(), false, false).unwrap()
    }

    #[test]
    fn final_and_partial_collide_in_either_order_until_retirement() {
        let dir = tempfile::tempdir().unwrap();
        let owner = Arc::new(Reservations::default());
        let a = dir.path().join("data");
        let b = dir.path().join(format!("data{TEMP_EXT}"));
        for (first, second) in [(&a, &b), (&b, &a)] {
            let held = claim(&owner, first).unwrap();
            assert!(claim(&owner, second).is_none());
            drop(held);
            assert!(claim(&owner, second).is_some());
        }
    }

    #[tokio::test]
    async fn companions_exclude_siblings_and_old_ticket_cannot_bypass_a_successor() {
        let dir = tempfile::tempdir().unwrap();
        let owner = Arc::new(Reservations::default());
        let reserve = |name, media| {
            super::super::reserve_deduped_name(
                &owner,
                dir.path(),
                name,
                &OverwritePolicy::Never,
                media,
                media,
            )
        };
        for sibling in ["film.mp4", "film.audio.m4a", "film.ts.recording"] {
            let (_, video) = reserve("film.ts", true).await.unwrap();
            let old = video.ticket();
            assert_ne!(reserve(sibling, false).await.unwrap().0, sibling);
            drop(video);
            let (name, track) = reserve(sibling, false).await.unwrap();
            assert_eq!(name, sibling);
            assert_eq!(reserve("film.ts", true).await.unwrap().0, "film (1).ts");
            drop(track);
            let (_, next) = reserve("film.ts", true).await.unwrap();
            assert!(owner.conflicts_except(next.path(), Some(&old)).await);
            assert!(
                !owner
                    .conflicts_except(next.path(), Some(&next.ticket()))
                    .await
            );
        }
    }

    #[test]
    fn missing_ancestors_are_not_free_file_slots() {
        let dir = tempfile::tempdir().unwrap();
        let owner = Arc::new(Reservations::default());
        let parent = dir.path().join("new");
        let a = claim(&owner, &parent.join("a")).unwrap();
        let b = claim(&owner, &parent.join("b")).unwrap();
        drop(a);
        assert!(claim(&owner, &parent).is_none());
        drop(b);
        let _file = claim(&owner, &parent).unwrap();
        let select = || {
            super::super::reserve_deduped_name_blocking(
                &owner,
                &parent,
                "x",
                &OverwritePolicy::Never,
                false,
                false,
            )
        };
        assert!(matches!(select(), Err(e) if e.kind() == std::io::ErrorKind::NotADirectory));
        assert!(!parent.exists());
        drop(_file);
        std::fs::write(&parent, b"not a directory").unwrap();
        assert!(select().is_err());
        assert_eq!(std::fs::read(parent).unwrap(), b"not a directory");
    }

    #[cfg(unix)]
    #[test]
    fn aliases_and_parent_rename_cannot_split_the_claim() {
        let dir = tempfile::tempdir().unwrap();
        let owner = Arc::new(Reservations::default());
        let parent = dir.path().join("source");
        let alias = dir.path().join("alias");
        let moved = dir.path().join("moved");
        std::fs::create_dir(&parent).unwrap();
        std::os::unix::fs::symlink(&parent, &alias).unwrap();
        let hard = dir.path().join("link");
        std::fs::write(parent.join("data"), b"foreign").unwrap();
        std::fs::hard_link(parent.join("data"), &hard).unwrap();
        let held = claim(&owner, &parent.join("data")).unwrap();
        assert!(claim(&owner, &alias.join("data")).is_none());
        assert!(claim(&owner, &hard).is_none());
        std::fs::rename(&parent, &moved).unwrap();
        assert!(claim(&owner, &moved.join(format!("data{TEMP_EXT}"))).is_none());
        drop(held);
        assert!(claim(&owner, &hard).is_some());
        assert_eq!(std::fs::read(&hard).unwrap(), b"foreign");
    }
}
