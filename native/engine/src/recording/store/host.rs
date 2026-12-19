//! File adapter for an already admitted run. The caller holds the file-domain
//! reservation; neither a path nor a successful readback grants write authority.

use super::{Action, Pair, Plan, Recorded, Reservation, Run, invalid};
use crate::file_hash::VerifiedFile;
use crate::rename::open_regular;
use fluxdown_storage_guard::{identity, open_directory, single_identity};
use sha2::{Digest, Sha256};
use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

impl super::Digest for Sha256 {
    fn update(&mut self, bytes: &[u8]) {
        Digest::update(self, bytes);
    }

    fn snapshot(&self) -> [u8; 32] {
        self.clone().finalize().into()
    }
}

fn packed((device, object): (u64, u64)) -> u128 {
    (u128::from(device) << 64) | u128::from(object)
}

fn parent(path: &Path) -> io::Result<File> {
    let dir = path
        .parent()
        .ok_or_else(|| invalid("missing recording parent"))?;
    let dir = if dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        dir
    };
    if !dir.symlink_metadata()?.is_dir() {
        return Err(invalid("recording parent is not a directory"));
    }
    open_directory(dir)
}

pub(crate) struct MemberFile {
    path: PathBuf,
    file: File,
    // Keep both objects alive even if their names are removed and reused.
    _parent: File,
    id: u128,
    parent_id: u128,
}

impl MemberFile {
    pub(crate) fn pin(path: PathBuf, file: File) -> io::Result<Self> {
        if !file.metadata()?.is_file() {
            return Err(invalid("recording original is not a regular file"));
        }
        let dir = parent(&path)?;
        let pinned = Self {
            id: packed(single_identity(&file)?),
            parent_id: packed(identity(&dir)?),
            path,
            file,
            _parent: dir,
        };
        pinned.current()?;
        Ok(pinned)
    }

    pub(crate) fn id(&self) -> u128 {
        self.id
    }

    pub(crate) fn parent_id(&self) -> u128 {
        self.parent_id
    }

    fn check_handle(&self, file: &File) -> io::Result<()> {
        if packed(single_identity(file)?) != self.id() {
            return Err(invalid("recording original changed"));
        }
        Ok(())
    }

    fn check_entry(&self, entry: &File) -> io::Result<()> {
        self.check_handle(entry)?;
        if !self.path.symlink_metadata()?.is_file()
            || packed(identity(&parent(&self.path)?)?) != self.parent_id()
        {
            return Err(invalid("recording entry or parent changed"));
        }
        Ok(())
    }

    fn current(&self) -> io::Result<File> {
        let entry = open_regular(&self.path)?;
        self.check_entry(&entry)?;
        Ok(entry)
    }

    fn version(&self, file: &File) -> io::Result<u128> {
        self.check_handle(file)?;
        let entry = VerifiedFile::capture(&self.path).map_err(io::Error::other)?;
        self.check_entry(entry.handle())?;
        let version = entry
            .persistent_version()
            .ok_or_else(|| invalid("recording member lacks a stable change version"))?;
        let mut hash = Sha256::new();
        hash.update(self.parent_id().to_le_bytes());
        hash.update(self.id().to_le_bytes());
        serde_json::to_writer(&mut hash, &version)?;
        entry.recheck(&self.path).map_err(io::Error::other)?;
        let mut token = [0; 16];
        token.copy_from_slice(&hash.finalize()[..16]);
        Ok(u128::from_le_bytes(token))
    }
}

/// One run's readback slot. A writer borrows the reservation exclusively, so
/// the transaction caller retains only this conditional confirmation capability.
pub(crate) struct State {
    plan: Plan,
    recorded: Mutex<Recorded>,
}

impl State {
    fn validate(plan: Plan, value: Recorded) -> io::Result<()> {
        match value {
            Recorded::Allocated => Ok(()),
            Recorded::Capturing(point) => point.validate(plan, false),
            Recorded::Sealing(point) | Recorded::Sealed(point) => point.validate(plan, true),
            Recorded::Placed(delivery) | Recorded::Committed(delivery) => delivery.validate(plan),
        }
    }

    fn lock(&self) -> io::Result<std::sync::MutexGuard<'_, Recorded>> {
        self.recorded
            .lock()
            .map_err(|_| invalid("recording readback poisoned"))
    }

    /// `next` is the authoritative DB readback, never the submitted proposal.
    pub(crate) fn confirm(&self, expected: Recorded, next: Recorded) -> io::Result<()> {
        Self::validate(self.plan, next)?;
        let mut current = self.lock()?;
        if *current != expected {
            return Err(invalid("recording readback changed"));
        }
        *current = next;
        Ok(())
    }
}

pub(crate) struct Host<F> {
    run: Run,
    state: Arc<State>,
    intent: MemberFile,
    tracks: Pair<MemberFile>,
    authorize: F,
}

impl<F: Fn(&Run, Action) -> io::Result<()>> Host<F> {
    pub(crate) fn new(
        run: Run,
        state: Recorded,
        intent: MemberFile,
        tracks: Pair<MemberFile>,
        authorize: F,
    ) -> io::Result<Self> {
        let plan = run.plan;
        plan.validate()?;
        State::validate(plan, state)?;
        if plan.intent != intent.id()
            || plan.tracks.primary.member != tracks.primary.id()
            || plan.tracks.secondary.map(|s| s.member)
                != tracks.secondary.as_ref().map(MemberFile::id)
        {
            return Err(invalid("recording originals differ from plan"));
        }
        for member in [&intent, &tracks.primary]
            .into_iter()
            .chain(&tracks.secondary)
        {
            if member.id() == plan.targets.primary || Some(member.id()) == plan.targets.secondary {
                return Err(invalid("recording target overlaps an original"));
            }
            member.current()?;
        }
        Ok(Self {
            run,
            state: Arc::new(State {
                plan,
                recorded: Mutex::new(state),
            }),
            intent,
            tracks,
            authorize,
        })
    }

    pub(crate) fn state(&self) -> Arc<State> {
        Arc::clone(&self.state)
    }

    fn check_run(&self, run: &Run) -> io::Result<()> {
        if *run != self.run {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        Ok(())
    }

    fn track(&self, id: u128) -> io::Result<&MemberFile> {
        std::iter::once(&self.tracks.primary)
            .chain(&self.tracks.secondary)
            .find(|track| track.id() == id)
            .ok_or_else(|| invalid("unknown recording track"))
    }

    fn member(&self, run: &Run, id: u128) -> io::Result<&MemberFile> {
        self.check_run(run)?;
        if self.intent.id() == id {
            Ok(&self.intent)
        } else {
            self.track(id)
        }
    }
}

impl<F: Fn(&Run, Action) -> io::Result<()>> Reservation for Host<F> {
    type Hash = Sha256;

    fn readback(&self, run: &Run) -> io::Result<Recorded> {
        self.check_run(run)?;
        Ok(*self.state.lock()?)
    }

    fn open(&self, run: &Run, member: u128, writable: bool) -> io::Result<File> {
        let pinned = self.member(run, member)?;
        let entry = pinned.current()?;
        if writable {
            // Never reopen a pathname with write access. Only lend the original.
            pinned.file.try_clone()
        } else {
            Ok(entry)
        }
    }

    fn version(&self, run: &Run, member: u128, file: &File) -> io::Result<u128> {
        self.member(run, member)?.version(file)
    }

    fn authorize(&self, run: &Run, action: Action) -> io::Result<()> {
        self.check_run(run)?;
        if let Action::Append(id) | Action::Repair(id) = action {
            self.track(id)?;
        }
        (self.authorize)(run, action)
    }
}

#[cfg(test)]
mod tests {
    use super::super::{Packet, Reopened, Stream, reopen};
    use super::*;
    use std::fs;
    use std::io::Write;
    use std::time::{Duration, SystemTime};

    fn pin(path: PathBuf) -> io::Result<MemberFile> {
        let file = File::create_new(&path)?;
        MemberFile::pin(path, file)
    }

    fn members(dir: &Path) -> io::Result<(Run, MemberFile, Pair<MemberFile>)> {
        let intent = pin(dir.join("intent"))?;
        let primary = pin(dir.join("video"))?;
        let plan = Plan {
            task: 12,
            session: 71,
            revision: 6,
            volume: 3,
            operation: 127,
            intent: intent.id(),
            tracks: Pair {
                primary: Stream {
                    member: primary.id(),
                    epoch: 17,
                },
                secondary: None,
            },
            targets: Pair {
                primary: 32,
                secondary: None,
            },
        };
        Ok((
            Run {
                plan,
                generation: 9,
            },
            intent,
            Pair {
                primary,
                secondary: None,
            },
        ))
    }

    #[test]
    fn writer_requires_exact_readback_and_renewed_authority() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let (run, intent, tracks) = members(dir.path())?;
        let allowed = std::cell::Cell::new(true);
        let mut host = Host::new(run, Recorded::Allocated, intent, tracks, |_, action| {
            if !allowed.get() && matches!(action, Action::Append(_)) {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            Ok(())
        })?;
        let state = host.state();
        let Reopened::Register(empty) = reopen(&mut host, run)? else {
            panic!("missing allocation checkpoint");
        };
        let initial = Recorded::Capturing(empty);
        state.confirm(Recorded::Allocated, initial)?;
        let Reopened::Capturing(mut writer) = reopen(&mut host, run)? else {
            panic!("missing recording writer");
        };
        let packet = |offset, bytes| Packet {
            run: &run,
            stream: run.plan.tracks.primary,
            offset,
            bytes,
        };
        writer.append(packet(0, b"abc"))?;
        let first = writer.checkpoint()?;
        assert!(
            state
                .confirm(Recorded::Allocated, Recorded::Capturing(first))
                .is_err()
        );
        assert!(writer.confirm().is_err());
        state.confirm(initial, Recorded::Capturing(first))?;
        writer.confirm()?;
        writer.append(packet(3, b"def"))?;
        let second = writer.checkpoint()?;
        let expected: [u8; 32] = Sha256::digest(b"abcdef").into();
        assert_eq!(second.tracks.primary.digest, expected);
        state.confirm(Recorded::Capturing(first), Recorded::Capturing(second))?;
        writer.confirm()?;
        allowed.set(false);
        assert_eq!(
            writer.append(packet(6, b"ghi")).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(fs::read(dir.path().join("video"))?, b"abcdef");
        Ok(())
    }

    #[test]
    fn stale_run_foreign_handle_and_aliased_entry_are_not_members() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let (run, intent, tracks) = members(dir.path())?;
        let id = tracks.primary.id();
        let path = dir.path().join("video");
        assert!(MemberFile::pin(path.clone(), intent.file.try_clone()?).is_err());
        let host = Host::new(run, Recorded::Allocated, intent, tracks, |_, _| Ok(()))?;
        let stale = Run {
            generation: 8,
            ..run
        };
        assert!(host.readback(&stale).is_err());
        assert!(host.open(&stale, id, true).is_err());
        assert!(host.authorize(&stale, Action::Initialize).is_err());
        assert!(
            host.authorize(&run, Action::Append(run.plan.intent))
                .is_err()
        );
        assert!(host.open(&run, run.plan.targets.primary, false).is_err());
        let other = host.open(&run, run.plan.intent, false)?;
        assert!(host.version(&run, id, &other).is_err());
        let mut original = host.open(&run, id, true)?;
        original.write_all(b"abc")?;
        let before = host.version(&run, id, &original)?;
        fs::write(&path, b"def")?;
        original.set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(1_600_000_000))?;
        assert_ne!(host.version(&run, id, &original)?, before);
        let alias = dir.path().join("alias");
        fs::hard_link(&path, &alias)?;
        assert!(host.version(&run, id, &original).is_err());
        assert!(host.open(&run, id, true).is_err());
        fs::remove_file(&alias)?;
        fs::rename(&path, &alias)?;
        fs::write(&path, b"def")?;
        assert!(host.version(&run, id, &original).is_err());
        assert!(host.open(&run, id, true).is_err());
        Ok(())
    }

    #[test]
    fn original_moved_back_under_replaced_parent_is_rejected() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let dir = root.path().join("volume");
        fs::create_dir(&dir)?;
        let (run, intent, tracks) = members(&dir)?;
        let id = tracks.primary.id();
        let host = Host::new(run, Recorded::Allocated, intent, tracks, |_, _| Ok(()))?;
        let original = host.open(&run, id, true)?;
        let old = root.path().join("old");
        fs::rename(&dir, &old)?;
        fs::create_dir(&dir)?;
        fs::rename(old.join("video"), dir.join("video"))?;
        assert!(host.open(&run, id, true).is_err());
        assert!(host.version(&run, id, &original).is_err());
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn symlink_to_the_same_single_link_original_is_not_its_entry() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let (run, intent, tracks) = members(dir.path())?;
        let id = tracks.primary.id();
        let host = Host::new(run, Recorded::Allocated, intent, tracks, |_, _| Ok(()))?;
        let original = host.open(&run, id, true)?;
        let path = dir.path().join("video");
        let moved = dir.path().join("saved");
        fs::rename(&path, &moved)?;
        std::os::unix::fs::symlink(&moved, &path)?;
        assert!(host.open(&run, id, false).is_err());
        assert!(host.version(&run, id, &original).is_err());
        Ok(())
    }

    #[test]
    fn swapped_tracks_cannot_be_adopted_by_a_valid_dual_plan() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let (mut run, intent, mut tracks) = members(dir.path())?;
        let audio = pin(dir.path().join("audio"))?;
        run.plan.tracks.secondary = Some(Stream {
            member: audio.id(),
            epoch: 23,
        });
        tracks.secondary = Some(std::mem::replace(&mut tracks.primary, audio));
        assert!(Host::new(run, Recorded::Allocated, intent, tracks, |_, _| Ok(())).is_err());
        Ok(())
    }

    #[test]
    fn target_cannot_reuse_a_raw_member_id() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let (mut run, intent, tracks) = members(dir.path())?;
        run.plan.targets.primary = tracks.primary.id();
        assert!(Host::new(run, Recorded::Allocated, intent, tracks, |_, _| Ok(())).is_err());
        Ok(())
    }
}
