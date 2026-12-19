//! One volume under an exclusive file-domain reservation. No path-based opens,
//! network fallback, task writes or cleanup authority live here.

use std::fs::File;
use std::io::{self, Read, Seek, Write};

#[path = "store/host.rs"]
pub(crate) mod host;
#[path = "store/publish.rs"]
mod publish;
#[path = "store/recovery.rs"]
mod recovery;
#[path = "store/seal.rs"]
mod seal;
#[path = "store/writer.rs"]
mod writer;

use self::publish::Delivery;
pub(crate) use self::recovery::{Reopened, reopen};
#[cfg(test)]
use self::writer::Packet;
use self::writer::Writer;
pub(crate) use self::writer::{Command, drive};

pub(crate) use self::writer::Reconnect;

pub(crate) async fn spent(
    db: &crate::db::Db,
    id: &str,
) -> Result<crate::db::retry_cycle::Budget, crate::db::DbError> {
    match db.retry_budget(id).await {
        Ok(budget) => Ok(budget),
        Err(error) => {
            if let Err(block) = db.block_retry_cycle(id).await {
                crate::logger::report_error("recording", "persist unreadable retry cycle", &block);
            }
            Err(error)
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Pair<T> {
    pub(crate) primary: T,
    pub(crate) secondary: Option<T>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Stream {
    /// File-domain reference to the original object, not a path or a leaf name.
    pub(crate) member: u128,
    pub(crate) epoch: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Plan {
    pub(crate) task: u128,
    pub(crate) session: u128,
    pub(crate) revision: u64,
    pub(crate) volume: u64,
    pub(crate) operation: u128,
    pub(crate) intent: u128,
    pub(crate) tracks: Pair<Stream>,
    /// Frozen output slots. A dual-track input may produce a single muxed file.
    pub(crate) targets: Pair<u128>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Run {
    pub(crate) plan: Plan,
    /// Admission is renewed on restart; never rewrite the old seal to adopt it.
    pub(crate) generation: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Prefix {
    pub(crate) bytes: u64,
    pub(crate) digest: [u8; 32],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Checkpoint {
    pub(crate) plan: Plan,
    pub(crate) tracks: Pair<Prefix>,
}

/// Authoritative same-operation readback only. Unknown, pending or partial
/// transaction results must fail the read, not map to an earlier phase.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) enum Recorded {
    Allocated,
    Capturing(Checkpoint),
    /// The stop barrier and the final checkpoint are durable *before* seal IO.
    Sealing(Checkpoint),
    Sealed(Checkpoint),
    Placed(Delivery),
    /// Only a confirmed task + session + complete artifact-set transaction.
    Committed(Delivery),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) enum Action {
    Initialize,
    Append(u128),
    Repair(u128),
    Checkpoint,
    Seal,
    Finalize,
    ProposeDelivery,
}

/// Incremental strong content digest supplied by the file domain. Snapshotting
/// must not reset the stream. An empty file has a digest too.
pub(crate) trait Digest: Default {
    fn update(&mut self, bytes: &[u8]);
    fn snapshot(&self) -> [u8; 32];
}

/// The host lends a unique, already acquired reservation, NOT a publication
/// mutex or DB transaction. It covers both tracks, intent, edit protections and
/// output slots until all handles close. Revalidate the run, ownership, expiry
/// and action-specific authority immediately before each effect. `version` must
/// bind the open handle to its reserved original, parent and current directory
/// entry, rejecting aliases, substitution and unsupported stable identities.
pub(crate) trait Reservation {
    type Hash: Digest;

    fn readback(&self, run: &Run) -> io::Result<Recorded>;
    fn open(&self, run: &Run, member: u128, writable: bool) -> io::Result<File>;
    fn version(&self, run: &Run, member: u128, file: &File) -> io::Result<u128>;
    fn authorize(&self, run: &Run, action: Action) -> io::Result<()>;
}

fn invalid(reason: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason)
}

const INTENT_LEN: usize = 8 + 16 * 2 + 8 * 2 + 16 * 2 + 24 * 2 + 16 * 2 + 2;
impl Plan {
    pub(crate) fn verify_intent(&self, mut file: &File) -> io::Result<()> {
        file.rewind()?;
        let mut prefix = [0; INTENT_LEN];
        file.read_exact(&mut prefix)?;
        if prefix != self.prefix()? {
            return Err(invalid("recording intent changed"));
        }
        Ok(())
    }

    fn validate(&self) -> io::Result<()> {
        let primary = self.tracks.primary.member;
        if primary == self.intent
            || self
                .tracks
                .secondary
                .is_some_and(|s| s.member == primary || s.member == self.intent)
            || self.targets.secondary == Some(self.targets.primary)
        {
            return Err(invalid("duplicate recording member"));
        }
        Ok(())
    }

    // The immutable prefix is reconstructed from the independent reservation,
    // never learned from a possibly replaced intent or an untrusted EOF.
    fn prefix(&self) -> io::Result<[u8; INTENT_LEN]> {
        let mut bytes = [0; INTENT_LEN];
        let mut out = &mut bytes[..];
        out.write_all(b"FDRCINT\x01")?;
        out.write_all(&self.task.to_le_bytes())?;
        out.write_all(&self.session.to_le_bytes())?;
        out.write_all(&self.revision.to_le_bytes())?;
        out.write_all(&self.volume.to_le_bytes())?;
        out.write_all(&self.operation.to_le_bytes())?;
        out.write_all(&self.intent.to_le_bytes())?;
        out.write_all(&self.tracks.primary.member.to_le_bytes())?;
        out.write_all(&self.tracks.primary.epoch.to_le_bytes())?;
        out.write_all(&[u8::from(self.tracks.secondary.is_some())])?;
        if let Some(stream) = self.tracks.secondary {
            out.write_all(&stream.member.to_le_bytes())?;
            out.write_all(&stream.epoch.to_le_bytes())?;
        }
        out.write_all(&self.targets.primary.to_le_bytes())?;
        out.write_all(&[u8::from(self.targets.secondary.is_some())])?;
        if let Some(target) = self.targets.secondary {
            out.write_all(&target.to_le_bytes())?;
        }
        Ok(bytes)
    }
}

impl Checkpoint {
    fn validate(&self, plan: Plan, sealing: bool) -> io::Result<()> {
        if self.plan != plan || self.tracks.secondary.is_some() != plan.tracks.secondary.is_some() {
            return Err(invalid("stale or incomplete recording checkpoint"));
        }
        if sealing
            && (self.tracks.primary.bytes == 0
                || self.tracks.secondary.is_some_and(|p| p.bytes == 0))
        {
            return Err(invalid("required recording track has no complete media"));
        }
        Ok(())
    }
}

struct Member {
    id: u128,
    file: File,
    version: u128,
}

impl Member {
    fn open(lease: &impl Reservation, run: &Run, id: u128, writable: bool) -> io::Result<Self> {
        let file = lease.open(run, id, writable)?;
        if !file.metadata()?.is_file() {
            return Err(invalid("recording member is not a regular file"));
        }
        let version = lease.version(run, id, &file)?;
        Ok(Self { id, file, version })
    }

    fn check(&self, lease: &impl Reservation, run: &Run) -> io::Result<()> {
        if lease.version(run, self.id, &self.file)? != self.version {
            return Err(invalid("recording member changed during verification"));
        }
        Ok(())
    }

    fn refresh(&mut self, lease: &impl Reservation, run: &Run) -> io::Result<()> {
        self.version = lease.version(run, self.id, &self.file)?;
        Ok(())
    }

    fn verify<H: Digest>(&mut self, prefix: Prefix) -> io::Result<H> {
        self.file.rewind()?;
        verify_prefix::<H>(&mut self.file, prefix)
    }
}

fn verify_prefix<H: Digest>(input: &mut dyn Read, prefix: Prefix) -> io::Result<H> {
    let mut hash = H::default();
    let mut remaining = prefix.bytes;
    let mut buffer = [0; 32 * 1024];
    while remaining != 0 {
        let count = remaining.min(buffer.len() as u64) as usize;
        input.read_exact(&mut buffer[..count])?;
        hash.update(&buffer[..count]);
        remaining -= count as u64;
    }
    if hash.snapshot() != prefix.digest {
        return Err(invalid("recording content changed"));
    }
    Ok(hash)
}

struct Opened<'a, L: Reservation> {
    intent: Member,
    raw: Pair<Member>,
    run: Run,
    lease: &'a mut L,
}

impl<L: Reservation> Opened<'_, L> {
    fn check(&self) -> io::Result<()> {
        self.intent.check(self.lease, &self.run)?;
        self.raw.primary.check(self.lease, &self.run)?;
        if let Some(other) = &self.raw.secondary {
            other.check(self.lease, &self.run)?;
        }
        Ok(())
    }

    fn authorize(&self, action: Action) -> io::Result<()> {
        self.check()?;
        self.lease.authorize(&self.run, action)
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use super::{publish::Product, recovery::Local};
    use std::cell::Cell;
    use std::fs::{self, OpenOptions};
    use std::os::unix::fs::MetadataExt;
    use std::path::PathBuf;
    use std::rc::Rc;
    use std::sync::atomic::{AtomicU64, Ordering};

    const VIDEO: Stream = Stream {
        member: 1,
        epoch: 17,
    };
    const AUDIO: Stream = Stream {
        member: 2,
        epoch: 42,
    };
    const RUN: Run = Run {
        generation: 9,
        plan: Plan {
            task: 12,
            session: 71,
            revision: 6,
            volume: 3,
            operation: 127,
            intent: 0,
            tracks: Pair {
                primary: VIDEO,
                secondary: Some(AUDIO),
            },
            targets: Pair {
                primary: 32,
                secondary: Some(33),
            },
        },
    };

    // Lossless independent evidence for the short fixture contents, so the
    // standalone test needs neither a crypto crate nor an external process.
    #[derive(Default)]
    struct Exact {
        bytes: [u8; 32],
        used: usize,
    }

    impl Digest for Exact {
        fn update(&mut self, bytes: &[u8]) {
            let end = self.used + bytes.len();
            self.bytes[self.used..end].copy_from_slice(bytes);
            self.used = end;
        }

        fn snapshot(&self) -> [u8; 32] {
            self.bytes
        }
    }

    struct Files {
        dir: PathBuf,
        originals: [(u64, u64); 5],
        fact: Rc<Cell<Option<Recorded>>>,
        denied: Option<Action>,
        conflict: bool,
    }

    impl Drop for Files {
        fn drop(&mut self) {
            if let Err(error) = fs::remove_dir_all(&self.dir) {
                eprintln!("recording fixture cleanup failed: {error}");
            }
        }
    }

    impl Files {
        fn new() -> io::Result<Self> {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let dir = std::env::temp_dir().join(format!(
                "fd-volume-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&dir)?;
            let mut files = Self {
                dir,
                originals: [(0, 0); 5],
                fact: Rc::new(Cell::new(Some(Recorded::Allocated))),
                denied: None,
                conflict: false,
            };
            for id in 0..5 {
                let file = File::create_new(files.path(id))?;
                let meta = file.metadata()?;
                files.originals[id as usize] = (meta.dev(), meta.ino());
            }
            Ok(files)
        }

        fn path(&self, id: u128) -> PathBuf {
            self.dir.join(id.to_string())
        }

        fn state(&mut self, state: Recorded) {
            self.fact.set(Some(state));
        }

        fn register(&mut self) -> io::Result<Checkpoint> {
            let point = match reopen(self, RUN)? {
                Reopened::Register(point) => point,
                _ => panic!("allocation did not produce a zero checkpoint"),
            };
            self.state(Recorded::Capturing(point));
            Ok(point)
        }

        fn writer(&mut self) -> io::Result<Writer<'_, Self>> {
            match reopen(self, RUN)? {
                Reopened::Capturing(writer) => Ok(writer),
                _ => panic!("expected capture"),
            }
        }

        fn local(&mut self) -> io::Result<Local<'_, Self>> {
            match reopen(self, RUN)? {
                Reopened::Local(local) => Ok(local),
                _ => panic!("sealed volume did not reopen locally"),
            }
        }

        fn capture(&mut self, both: bool) -> io::Result<Checkpoint> {
            self.register()?;
            let mut writer = self.writer()?;
            writer.append(packet(VIDEO, b"video"))?;
            if both {
                writer.append(packet(AUDIO, b"pcm"))?;
            }
            writer.checkpoint()
        }

        fn seal(&mut self) -> io::Result<Checkpoint> {
            let point = self.capture(true)?;
            self.state(Recorded::Sealing(point));
            assert!(matches!(reopen(self, RUN)?, Reopened::ConfirmSeal(p) if p == point));
            Ok(point)
        }

        fn product(&self, member: u128, target: u128, contents: &[u8]) -> io::Result<Product> {
            fs::write(self.path(member), contents)?;
            let mut evidence = Exact::default();
            evidence.update(contents);
            Ok(Product {
                member,
                target,
                version: self.version(&RUN, member, &File::open(self.path(member))?)?,
                content: Prefix {
                    bytes: contents.len() as u64,
                    digest: evidence.snapshot(),
                },
            })
        }
    }

    impl Reservation for Files {
        type Hash = Exact;

        fn readback(&self, run: &Run) -> io::Result<Recorded> {
            if self.conflict || run != &RUN {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            self.fact
                .get()
                .ok_or_else(|| io::ErrorKind::WouldBlock.into())
        }

        fn open(&self, run: &Run, member: u128, writable: bool) -> io::Result<File> {
            self.readback(run)?;
            OpenOptions::new()
                .read(true)
                .write(writable)
                .open(self.path(member))
        }

        fn version(&self, run: &Run, member: u128, file: &File) -> io::Result<u128> {
            self.readback(run)?;
            let meta = file.metadata()?;
            let entry = self.path(member).symlink_metadata()?;
            if !entry.is_file()
                || meta.nlink() != 1
                || (meta.dev(), meta.ino()) != self.originals[member as usize]
                || (entry.dev(), entry.ino()) != (meta.dev(), meta.ino())
            {
                return Err(invalid("original replaced"));
            }
            Ok(((meta.ctime() as u128) << 64) | meta.ctime_nsec() as u128)
        }

        fn authorize(&self, run: &Run, action: Action) -> io::Result<()> {
            self.readback(run)?;
            if self.denied == Some(action) {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            Ok(())
        }
    }

    fn packet(stream: Stream, bytes: &'static [u8]) -> Packet<'static> {
        Packet {
            run: &RUN,
            stream,
            bytes,
            offset: 0,
        }
    }

    #[test]
    fn equal_length_substitution_and_in_place_damage_preserve_both_raws() -> io::Result<()> {
        let mut files = Files::new()?;
        let point = files.seal()?;
        files.state(Recorded::Sealed(point));
        let video = files.path(1);
        let original = files.dir.join("saved");
        fs::rename(&video, &original)?;
        fs::write(&video, b"video")?;
        assert!(reopen(&mut files, RUN).is_err());
        fs::rename(original, &video)?;
        fs::write(&video, b"other")?;
        assert!(reopen(&mut files, RUN).is_err());
        assert_eq!(fs::read(video)?, b"other");
        assert_eq!(fs::read(files.path(2))?, b"pcm");
        Ok(())
    }

    #[test]
    fn refused_checkpoint_does_not_authorize_repair_across_reservations() -> io::Result<()> {
        let mut files = Files::new()?;
        let point = files.capture(true)?;
        files.conflict = true;
        for _ in 0..2 {
            assert!(reopen(&mut files, RUN).is_err());
        }
        files.conflict = false;
        files.denied = Some(Action::Repair(1));
        assert!(reopen(&mut files, RUN).is_err());
        assert_eq!(fs::read(files.path(1))?, b"video");
        assert_eq!(fs::read(files.path(2))?, b"pcm");
        files.denied = None;
        assert!(matches!(reopen(&mut files, RUN)?, Reopened::Capturing(_)));
        assert_eq!(fs::metadata(files.path(1))?.len(), 0);
        assert_eq!(fs::metadata(files.path(2))?.len(), 0);
        files.state(Recorded::Capturing(point));
        assert!(reopen(&mut files, RUN).is_err());
        Ok(())
    }

    #[test]
    fn pending_checkpoint_needs_exact_readback_and_fresh_packets() -> io::Result<()> {
        let mut files = Files::new()?;
        files.register()?;
        let fact = Rc::clone(&files.fact);
        let mut writer = files.writer()?;
        let old = Run {
            generation: 8,
            ..RUN
        };
        assert!(
            writer
                .append(Packet {
                    run: &old,
                    ..packet(VIDEO, b"old")
                })
                .is_err()
        );
        assert!(
            writer
                .append(packet(Stream { epoch: 16, ..VIDEO }, b"old"))
                .is_err()
        );
        writer.append(packet(VIDEO, b"video"))?;
        let proposal = writer.checkpoint()?;
        assert!(writer.confirm().is_err());
        assert!(writer.append(packet(AUDIO, b"pcm")).is_err());
        fact.set(Some(Recorded::Capturing(proposal)));
        writer.confirm()?;
        writer.append(packet(AUDIO, b"pcm"))?;
        let complete = writer.checkpoint()?;
        assert_eq!(complete.tracks.primary.bytes, 5);
        assert_eq!(complete.tracks.secondary.expect("audio").bytes, 3);
        Ok(())
    }

    #[test]
    fn missing_track_and_broken_intent_never_reopen_for_capture() -> io::Result<()> {
        let mut files = Files::new()?;
        let point = files.capture(false)?;
        files.state(Recorded::Sealing(point));
        assert!(reopen(&mut files, RUN).is_err());
        assert_eq!(fs::metadata(files.path(0))?.len(), INTENT_LEN as u64);

        let mut files = Files::new()?;
        let point = files.seal()?;
        let path = files.path(0);
        let mut bytes = fs::read(&path)?;
        bytes[9] ^= 1;
        fs::write(&path, &bytes)?;
        assert!(reopen(&mut files, RUN).is_err());
        bytes[9] ^= 1;
        bytes.truncate(bytes.len() - 1);
        fs::write(&path, &bytes)?;
        for state in [
            Recorded::Sealing(point),
            Recorded::Sealed(point),
            Recorded::Capturing(point),
        ] {
            files.state(state);
            assert!(reopen(&mut files, RUN).is_err());
        }
        assert_eq!(fs::read(path)?, bytes);
        assert_eq!(fs::read(files.path(1))?, b"video");
        Ok(())
    }

    #[test]
    fn lost_seal_receipt_replays_bounded_local_inputs_only() -> io::Result<()> {
        let mut files = Files::new()?;
        let point = files.seal()?;
        let original = fs::read(files.path(0))?;
        for id in [1, 2] {
            OpenOptions::new()
                .append(true)
                .open(files.path(id))?
                .write_all(b"-tail")?;
        }
        for _ in 0..2 {
            assert!(matches!(reopen(&mut files, RUN)?, Reopened::ConfirmSeal(p) if p == point));
        }
        files.state(Recorded::Sealed(point));
        for _ in 0..2 {
            let bytes = files.local()?.finalize(|primary, secondary| {
                let mut bytes = Vec::new();
                primary.read_to_end(&mut bytes)?;
                secondary.expect("audio").read_to_end(&mut bytes)?;
                Ok(bytes)
            })?;
            assert_eq!(bytes, b"videopcm");
        }
        assert_eq!(fs::read(files.path(0))?, original);
        assert_eq!(fs::read(files.path(1))?, b"video-tail");
        assert_eq!(fs::read(files.path(2))?, b"pcm-tail");
        Ok(())
    }

    #[test]
    fn truncated_track_or_changed_product_blocks_the_whole_proposal() -> io::Result<()> {
        let mut files = Files::new()?;
        let checkpoint = files.seal()?;
        let delivery = Delivery {
            checkpoint,
            products: Pair {
                primary: files.product(3, 32, b"mux")?,
                secondary: Some(files.product(4, 33, b"index")?),
            },
        };
        files.state(Recorded::Placed(delivery));
        fs::write(files.path(4), b"other")?;
        assert!(reopen(&mut files, RUN).is_err());
        files.state(Recorded::Sealed(checkpoint));
        fs::write(files.path(2), b"pc")?;
        assert!(reopen(&mut files, RUN).is_err());
        assert_eq!(fs::read(files.path(1))?, b"video");
        assert_eq!(fs::read(files.path(3))?, b"mux");
        Ok(())
    }

    #[test]
    fn placement_is_not_commit_and_confirmed_delivery_never_reopens_raws() -> io::Result<()> {
        let mut files = Files::new()?;
        let checkpoint = files.seal()?;
        let mut delivery = Delivery {
            checkpoint,
            products: Pair {
                primary: files.product(3, 32, b"mux")?,
                secondary: None,
            },
        };
        files.state(Recorded::Placed(delivery));
        assert!(reopen(&mut files, RUN).is_err());
        delivery.products.secondary = Some(files.product(4, 33, b"index")?);
        files.state(Recorded::Placed(delivery));
        for _ in 0..2 {
            assert!(matches!(reopen(&mut files, RUN)?, Reopened::Propose(d) if d == delivery));
        }
        files.fact.set(None);
        assert!(reopen(&mut files, RUN).is_err());
        let mut stale = delivery;
        stale.checkpoint.plan.operation += 1;
        files.state(Recorded::Committed(stale));
        assert!(reopen(&mut files, RUN).is_err());
        files.state(Recorded::Committed(delivery));
        fs::remove_file(files.path(1))?;
        for _ in 0..2 {
            assert!(matches!(reopen(&mut files, RUN)?, Reopened::Committed(d) if d == delivery));
        }
        Ok(())
    }
}
