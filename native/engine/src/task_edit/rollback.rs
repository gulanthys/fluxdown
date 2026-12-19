/// Evidence from a successful installation, never reconstructed from the current names.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct UndoCondition<Version, Anchor> {
    pub(crate) installed_version: Version,
    pub(crate) installed_parent: Anchor,
    pub(crate) original_parent: Anchor,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum UndoError<E> {
    BindingChanged,
    Port(E),
}

pub(crate) struct Undone(());

impl<V: Eq, A: Eq> UndoCondition<V, A> {
    /// Run inside the port's exclusive namespace guard, or use an identity-conditional
    /// primitive for `undo`. An unguarded stat followed by rename is not sufficient.
    pub(crate) fn undo_if_bound<E>(
        &self,
        bound: &Self,
        undo: impl FnOnce() -> Result<(), E>,
    ) -> Result<Undone, UndoError<E>> {
        if self != bound {
            return Err(UndoError::BindingChanged);
        }
        undo().map_err(UndoError::Port)?;
        Ok(Undone(()))
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct RevisionChanged;

/// `Member` identifies the operation, member and inverse action, including both names.
/// Keep the original receipts until the corresponding conditional undo is confirmed.
#[must_use]
pub(crate) struct EditRollback<Revision, Member, Version, Anchor> {
    request_revision: Revision,
    pending: Vec<(Member, UndoCondition<Version, Anchor>)>,
}

impl<R: Eq, M, V, A> EditRollback<R, M, V, A> {
    /// Stop may have finished a transfer. Plan from that layout, but never rebase
    /// the edit onto a different request revision.
    pub(crate) fn after_stop<L>(
        request_revision: R,
        stopped_revision: &R,
        stopped_layout: L,
    ) -> Result<(Self, L), RevisionChanged> {
        if &request_revision != stopped_revision {
            return Err(RevisionChanged);
        }
        Ok((
            Self {
                request_revision,
                pending: Vec::new(),
            },
            stopped_layout,
        ))
    }

    #[cfg(test)]
    pub(crate) fn request_revision(&self) -> &R {
        &self.request_revision
    }

    /// Append only confirmed effects, in execution order (also when replaying the journal).
    pub(crate) fn record_success(&mut self, member: M, condition: UndoCondition<V, A>) {
        self.pending.push((member, condition));
    }

    #[cfg(test)]
    pub(crate) fn pending(&self) -> &[(M, UndoCondition<V, A>)] {
        &self.pending
    }

    /// Only for a confirmed rejection, not a lost commit response. The port must
    /// protect the retained copy, restore without overwrite and confirm each step
    /// before acknowledging it. A dependent earlier step cannot pass a failed one.
    pub(crate) fn rollback_rejected<E>(
        &mut self,
        mut undo_if: impl FnMut(&R, &M, &UndoCondition<V, A>) -> Result<Undone, UndoError<E>>,
    ) -> Result<(), UndoError<E>> {
        for index in (0..self.pending.len()).rev() {
            let (member, condition) = &self.pending[index];
            undo_if(&self.request_revision, member, condition)?;
            self.pending.truncate(index);
        }
        Ok(())
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::{
        fs, io,
        os::unix::fs::MetadataExt,
        path::{Path, PathBuf},
        sync::atomic::{AtomicUsize, Ordering},
    };

    type Identity = (u64, u64);
    type Version = (Identity, Vec<u8>);
    type Condition = UndoCondition<Version, Identity>;
    type Edit = EditRollback<u64, &'static str, Version, Identity>;

    struct Files(PathBuf);

    impl Files {
        fn new() -> io::Result<Self> {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let root = std::env::temp_dir().join(format!(
                "fluxdown-edit-rollback-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&root)?;
            let files = Self(root);
            fs::create_dir(files.0.join("old"))?;
            fs::create_dir(files.0.join("new"))?;
            Ok(files)
        }

        fn binding(&self, name: &str) -> io::Result<Condition> {
            fn identity(path: &Path) -> io::Result<Identity> {
                let metadata = fs::symlink_metadata(path)?;
                Ok((metadata.dev(), metadata.ino()))
            }
            let installed = self.0.join("new").join(name);
            Ok(Condition {
                installed_version: (identity(&installed)?, fs::read(&installed)?),
                installed_parent: identity(&self.0.join("new"))?,
                original_parent: identity(&self.0.join("old"))?,
            })
        }

        // Only this fixture writes its private tree. Link creation refuses an occupied name.
        fn move_exclusive(&self, from: &str, to: &str, name: &str) -> io::Result<()> {
            let source = self.0.join(from).join(name);
            fs::hard_link(&source, self.0.join(to).join(name))?;
            fs::remove_file(source)
        }

        fn install(&self, edit: &mut Edit, name: &'static str) -> io::Result<()> {
            fs::write(self.0.join("old").join(name), name)?;
            self.move_exclusive("old", "new", name)?;
            edit.record_success(name, self.binding(name)?);
            Ok(())
        }

        fn restore(
            &self,
            edit: &mut Edit,
            visits: &mut Vec<&'static str>,
        ) -> Result<(), UndoError<io::Error>> {
            edit.rollback_rejected(|revision, &name, condition| {
                assert_eq!(*revision, 7);
                visits.push(name);
                let bound = self.binding(name).map_err(UndoError::Port)?;
                condition.undo_if_bound(&bound, || self.move_exclusive("new", "old", name))
            })
        }
    }

    impl Drop for Files {
        fn drop(&mut self) {
            if let Err(error) = fs::remove_dir_all(&self.0) {
                if !std::thread::panicking() {
                    panic!("failed to remove edit fixture: {error}");
                }
                eprintln!("failed to remove edit fixture: {error}");
            }
        }
    }

    #[test]
    fn stop_can_finish_a_file_but_cannot_rebase_an_edit() -> io::Result<()> {
        let files = Files::new()?;
        let partial = files.0.join("old/video.part");
        let delivered = files.0.join("old/video");
        fs::write(&partial, b"finished")?;
        fs::rename(&partial, &delivered)?;
        assert!(matches!(
            Edit::after_stop(7, &8, &delivered),
            Err(RevisionChanged)
        ));
        let (edit, layout) = Edit::after_stop(7, &7, delivered).unwrap();
        assert_eq!(*edit.request_revision(), 7);
        assert_eq!(fs::read(layout)?, b"finished");
        assert!(!partial.try_exists()?);
        Ok(())
    }

    #[test]
    fn undo_stops_at_conflict_and_retries_only_the_unfinished_prefix() -> io::Result<()> {
        let files = Files::new()?;
        let (mut edit, ()) = Edit::after_stop(7, &7, ()).unwrap();
        for name in ["video", "audio", "captions"] {
            files.install(&mut edit, name)?;
        }
        fs::write(files.0.join("new/cover"), b"unrelated")?;
        assert_eq!(
            files.install(&mut edit, "cover").unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        let conflict = files.0.join("old/audio");
        fs::write(&conflict, b"occupied")?;
        let mut visits = Vec::new();
        assert!(
            matches!(files.restore(&mut edit, &mut visits), Err(UndoError::Port(e)) if e.kind() == io::ErrorKind::AlreadyExists)
        );
        assert_eq!(visits, ["captions", "audio"]);
        assert_eq!(edit.pending().len(), 2);
        assert_eq!(fs::read(&conflict)?, b"occupied");
        assert_eq!(fs::read(files.0.join("new/video"))?, b"video");
        assert_eq!(fs::read(files.0.join("old/captions"))?, b"captions");
        fs::remove_file(conflict)?;
        files.restore(&mut edit, &mut visits).unwrap();
        files.restore(&mut edit, &mut visits).unwrap();
        assert_eq!(visits, ["captions", "audio", "audio", "video"]);
        assert!(edit.pending().is_empty());
        assert_eq!(fs::read(files.0.join("new/cover"))?, b"unrelated");
        for name in ["video", "audio", "captions", "cover"] {
            assert_eq!(fs::read(files.0.join("old").join(name))?, name.as_bytes());
        }
        Ok(())
    }

    #[test]
    fn same_name_replacement_and_in_place_rewrite_do_not_refresh_evidence() -> io::Result<()> {
        let files = Files::new()?;
        let (mut edit, ()) = Edit::after_stop(7, &7, ()).unwrap();
        files.install(&mut edit, "video")?;
        let installed = files.0.join("new/video");
        let saved = files.0.join("saved");
        fs::rename(&installed, &saved)?;
        fs::write(&installed, b"video")?;
        let mut visits = Vec::new();
        assert!(matches!(
            files.restore(&mut edit, &mut visits),
            Err(UndoError::BindingChanged)
        ));
        assert_eq!(fs::read(&installed)?, b"video");
        assert!(!files.0.join("old/video").try_exists()?);
        fs::rename(&installed, files.0.join("other"))?;
        fs::rename(saved, &installed)?;
        fs::write(&installed, b"other")?;
        assert!(matches!(
            files.restore(&mut edit, &mut visits),
            Err(UndoError::BindingChanged)
        ));
        assert_eq!(fs::read(&installed)?, b"other");
        fs::write(&installed, b"video")?;
        files.restore(&mut edit, &mut visits).unwrap();
        assert_eq!(fs::read(files.0.join("old/video"))?, b"video");
        Ok(())
    }

    #[test]
    fn both_parent_anchors_are_required_even_for_the_same_object() -> io::Result<()> {
        let files = Files::new()?;
        let (mut edit, ()) = Edit::after_stop(7, &7, ()).unwrap();
        files.install(&mut edit, "audio")?;
        let mut visits = Vec::new();
        for side in ["old", "new"] {
            let parent = files.0.join(side);
            let saved = files.0.join("saved");
            fs::rename(&parent, &saved)?;
            fs::create_dir(&parent)?;
            if side == "new" {
                fs::rename(saved.join("audio"), parent.join("audio"))?;
            }
            assert!(matches!(
                files.restore(&mut edit, &mut visits),
                Err(UndoError::BindingChanged)
            ));
            assert_eq!(fs::read(files.0.join("new/audio"))?, b"audio");
            assert!(!files.0.join("old/audio").try_exists()?);
            if side == "new" {
                fs::rename(parent.join("audio"), saved.join("audio"))?;
            }
            fs::remove_dir(&parent)?;
            fs::rename(saved, parent)?;
        }
        files.restore(&mut edit, &mut visits).unwrap();
        assert_eq!(fs::read(files.0.join("old/audio"))?, b"audio");
        Ok(())
    }
}
