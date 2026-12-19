//! Terminal frame of an existing recording intent. The store owns the exclusive
//! reservation and verifies the intent prefix and raw file identities before use.
//! A failed or unreadable seal is not permission to resume acquisition.

use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Take, Write};

/// Frozen independently of the handles supplied by a writer or recovery job.
#[derive(Clone, Copy)]
pub(crate) struct Volume {
    pub(crate) session: u128,
    pub(crate) revision: u64,
    pub(crate) volume: u64,
    pub(crate) intent_prefix_len: u64,
    pub(crate) primary_epoch: u64,
    pub(crate) secondary_epoch: Option<u64>,
}

pub(crate) struct Track<'a> {
    pub(crate) raw: &'a mut File,
    pub(crate) epoch: u64,
    pub(crate) committed: u64,
}

/// Complete packet boundaries reported by the writer, not inferred from EOF.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Watermarks {
    pub(crate) primary: u64,
    pub(crate) secondary: Option<u64>,
}

/// The only successful recovery path. A partial packet after either watermark
/// stays on disk but cannot leak into the local finalizer's input.
pub(crate) struct LocalFinalization<'a> {
    pub(crate) primary: Take<&'a mut File>,
    pub(crate) secondary: Option<Take<&'a mut File>>,
}

const MAGIC: &[u8; 7] = b"FDSEAL\x01";
// Magic + track count, session, revision, volume, (epoch, boundary) per track, CRC32.
const SINGLE: usize = 8 + 16 + 8 + 8 + 16 + 4;
const DOUBLE: usize = SINGLE + 16;

fn invalid(reason: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason)
}

// Detect torn writes and accidental corruption, not an ownership credential.
fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = u32::MAX;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ (0xedb8_8320 & 0u32.wrapping_sub(crc & 1));
        }
    }
    !crc
}

impl Volume {
    fn frame_len(self) -> usize {
        if self.secondary_epoch.is_some() {
            DOUBLE
        } else {
            SINGLE
        }
    }

    fn check(
        self,
        primary: &Track<'_>,
        secondary: Option<&Track<'_>>,
        marks: Watermarks,
    ) -> io::Result<()> {
        if primary.epoch != self.primary_epoch
            || secondary.map(|track| track.epoch) != self.secondary_epoch
            || secondary.is_some() != marks.secondary.is_some()
        {
            return Err(invalid("recording track set or connection epoch changed"));
        }
        let check = |track: &Track<'_>, end: u64| {
            let raw = track.raw.metadata()?;
            if !raw.is_file() || end == 0 || end < track.committed || end > raw.len() {
                return Err(invalid("invalid sealed recording boundary"));
            }
            Ok(())
        };
        check(primary, marks.primary)?;
        if let (Some(track), Some(end)) = (secondary, marks.secondary) {
            check(track, end)?;
        }
        Ok(())
    }

    /// Append exactly once, after both raw streams are durable. A partial or
    /// previous frame must be reconciled, never overwritten by a retry.
    pub(crate) fn persist(
        self,
        intent: &mut File,
        primary: Track<'_>,
        secondary: Option<Track<'_>>,
        marks: Watermarks,
    ) -> io::Result<()> {
        self.check(&primary, secondary.as_ref(), marks)?;
        if intent.seek(SeekFrom::End(0))? != self.intent_prefix_len {
            return Err(invalid("recording intent changed or already sealed"));
        }
        let mut frame = [0u8; DOUBLE];
        let (body, checksum) = frame[..self.frame_len()].split_at_mut(self.frame_len() - 4);
        let mut out = &mut *body;
        out.write_all(MAGIC)?;
        out.write_all(&[if self.secondary_epoch.is_some() { 2 } else { 1 }])?;
        out.write_all(&self.session.to_le_bytes())?;
        out.write_all(&self.revision.to_le_bytes())?;
        out.write_all(&self.volume.to_le_bytes())?;
        out.write_all(&self.primary_epoch.to_le_bytes())?;
        out.write_all(&marks.primary.to_le_bytes())?;
        if let (Some(epoch), Some(end)) = (self.secondary_epoch, marks.secondary) {
            out.write_all(&epoch.to_le_bytes())?;
            out.write_all(&end.to_le_bytes())?;
        }
        checksum.copy_from_slice(&crc32(body).to_le_bytes());
        primary.raw.sync_all()?;
        if let Some(track) = secondary {
            track.raw.sync_all()?;
        }
        intent.write_all(&frame[..self.frame_len()])?;
        intent.sync_all()
    }

    fn read_frame(self, intent: &mut File) -> io::Result<Watermarks> {
        let len = self.frame_len();
        if intent.metadata()?.len().checked_sub(self.intent_prefix_len) != Some(len as u64) {
            return Err(invalid("missing, partial or trailing recording seal"));
        }
        intent.seek(SeekFrom::Start(self.intent_prefix_len))?;
        let mut frame = [0u8; DOUBLE];
        intent.read_exact(&mut frame[..len])?;
        let (mut body, checksum) = frame[..len].split_at(len - 4);
        if checksum != crc32(body).to_le_bytes() {
            return Err(invalid("corrupt recording seal"));
        }
        fn field<const N: usize>(body: &mut &[u8]) -> io::Result<[u8; N]> {
            let mut bytes = [0u8; N];
            body.read_exact(&mut bytes)?;
            Ok(bytes)
        }
        if &field::<7>(&mut body)? != MAGIC
            || field::<1>(&mut body)? != [if self.secondary_epoch.is_some() { 2 } else { 1 }]
            || field::<16>(&mut body)? != self.session.to_le_bytes()
            || field::<8>(&mut body)? != self.revision.to_le_bytes()
            || field::<8>(&mut body)? != self.volume.to_le_bytes()
            || field::<8>(&mut body)? != self.primary_epoch.to_le_bytes()
        {
            return Err(invalid("stale or unsupported recording seal"));
        }
        let primary = u64::from_le_bytes(field(&mut body)?);
        let secondary = if let Some(epoch) = self.secondary_epoch {
            if field::<8>(&mut body)? != epoch.to_le_bytes() {
                return Err(invalid("stale secondary recording epoch"));
            }
            Some(u64::from_le_bytes(field(&mut body)?))
        } else {
            None
        };
        Ok(Watermarks { primary, secondary })
    }

    pub(crate) fn recover<'a>(
        self,
        intent: &mut File,
        primary: Track<'a>,
        secondary: Option<Track<'a>>,
    ) -> io::Result<LocalFinalization<'a>> {
        let marks = self.read_frame(intent)?;
        self.check(&primary, secondary.as_ref(), marks)?;
        primary.raw.rewind()?;
        let secondary = match (secondary, marks.secondary) {
            (Some(track), Some(end)) => {
                track.raw.rewind()?;
                Some(track.raw.take(end))
            }
            (None, None) => None,
            _ => return Err(invalid("incomplete recording track set")),
        };
        Ok(LocalFinalization {
            primary: primary.raw.take(marks.primary),
            secondary,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::{self, OpenOptions};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    const SINGLE_VOLUME: Volume = Volume {
        session: 123,
        revision: 7,
        volume: 2,
        intent_prefix_len: 6,
        primary_epoch: 11,
        secondary_epoch: None,
    };
    const PAIRED: Volume = Volume {
        secondary_epoch: Some(12),
        ..SINGLE_VOLUME
    };
    const BOTH: Watermarks = Watermarks {
        primary: 5,
        secondary: Some(3),
    };

    struct Files(PathBuf);

    impl Files {
        fn new() -> io::Result<Self> {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let path = std::env::temp_dir().join(format!(
                "recording-seal-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&path)?;
            let files = Self(path);
            fs::write(files.0.join("intent"), b"intent")?;
            fs::write(files.0.join("primary"), b"video-tail")?;
            fs::write(files.0.join("secondary"), b"pcm-tail")?;
            Ok(files)
        }

        fn open(&self, name: &str) -> io::Result<File> {
            OpenOptions::new()
                .read(true)
                .write(true)
                .open(self.0.join(name))
        }

        fn seal_pair(&self) -> io::Result<()> {
            PAIRED.persist(
                &mut self.open("intent")?,
                primary(&mut self.open("primary")?),
                Some(secondary(&mut self.open("secondary")?)),
                BOTH,
            )
        }

        fn replay_pair(&self, volume: Volume) -> io::Result<()> {
            let mut video = self.open("primary")?;
            let mut audio = self.open("secondary")?;
            let mut local = volume.recover(
                &mut self.open("intent")?,
                primary(&mut video),
                Some(secondary(&mut audio)),
            )?;
            assert_eq!(local.primary.limit(), 5);
            let mut data = Vec::new();
            local.primary.read_to_end(&mut data)?;
            assert_eq!(data, b"video");
            data.clear();
            local
                .secondary
                .as_mut()
                .expect("missing audio")
                .read_to_end(&mut data)?;
            assert_eq!(data, b"pcm");
            Ok(())
        }
    }

    impl Drop for Files {
        fn drop(&mut self) {
            if let Err(error) = fs::remove_dir_all(&self.0) {
                eprintln!(
                    "could not remove recording seal fixture {:?}: {error}",
                    self.0
                );
            }
        }
    }

    fn primary(raw: &mut File) -> Track<'_> {
        Track {
            raw,
            epoch: 11,
            committed: 4,
        }
    }

    fn secondary(raw: &mut File) -> Track<'_> {
        Track {
            raw,
            epoch: 12,
            committed: 2,
        }
    }

    fn rejected<T>(result: io::Result<T>) {
        assert_eq!(
            result.err().expect("must refuse recording").kind(),
            io::ErrorKind::InvalidData
        );
    }

    #[test]
    fn single_reopens_only_the_complete_prefix() -> io::Result<()> {
        let files = Files::new()?;
        SINGLE_VOLUME.persist(
            &mut files.open("intent")?,
            primary(&mut files.open("primary")?),
            None,
            Watermarks {
                primary: 5,
                secondary: None,
            },
        )?;
        for _ in 0..2 {
            let mut raw = files.open("primary")?;
            let mut local =
                SINGLE_VOLUME.recover(&mut files.open("intent")?, primary(&mut raw), None)?;
            assert!(local.secondary.is_none());
            let mut bytes = Vec::new();
            local.primary.read_to_end(&mut bytes)?;
            assert_eq!(bytes, b"video");
        }
        assert_eq!(fs::read(files.0.join("primary"))?, b"video-tail");
        rejected(files.replay_pair(PAIRED));
        Ok(())
    }

    #[test]
    fn lost_receipt_replays_both_tracks_without_resealing() -> io::Result<()> {
        let files = Files::new()?;
        files.seal_pair()?;
        let original = fs::read(files.0.join("intent"))?;
        assert!(original.starts_with(b"intent"));
        rejected(files.seal_pair());
        files.replay_pair(PAIRED)?;
        files.replay_pair(PAIRED)?;
        assert_eq!(fs::read(files.0.join("intent"))?, original);
        Ok(())
    }

    #[test]
    fn intent_write_failure_does_not_publish_or_destroy_raw() -> io::Result<()> {
        let files = Files::new()?;
        let mut read_only = File::open(files.0.join("intent"))?;
        let error = PAIRED
            .persist(
                &mut read_only,
                primary(&mut files.open("primary")?),
                Some(secondary(&mut files.open("secondary")?)),
                BOTH,
            )
            .expect_err("read-only intent must fail");
        assert_ne!(error.kind(), io::ErrorKind::InvalidData);
        rejected(files.replay_pair(PAIRED));
        assert_eq!(fs::read(files.0.join("intent"))?, b"intent");
        assert_eq!(fs::read(files.0.join("primary"))?, b"video-tail");
        assert_eq!(fs::read(files.0.join("secondary"))?, b"pcm-tail");
        files.seal_pair()?;
        files.replay_pair(PAIRED)
    }

    #[test]
    fn missing_or_short_member_never_publishes_a_partial_pair() -> io::Result<()> {
        let files = Files::new()?;
        let mut intent = files.open("intent")?;
        let mut video = files.open("primary")?;
        let mut audio = files.open("secondary")?;
        rejected(PAIRED.persist(&mut intent, primary(&mut video), None, BOTH));
        for end in [None, Some(1), Some(9)] {
            rejected(PAIRED.persist(
                &mut intent,
                primary(&mut video),
                Some(secondary(&mut audio)),
                Watermarks {
                    secondary: end,
                    ..BOTH
                },
            ));
        }
        assert_eq!(fs::read(files.0.join("intent"))?, b"intent");
        files.seal_pair()?;
        rejected(PAIRED.recover(&mut intent, primary(&mut video), None));
        audio.set_len(2)?;
        rejected(files.replay_pair(PAIRED));
        assert_eq!(fs::read(files.0.join("primary"))?, b"video-tail");
        Ok(())
    }

    #[test]
    fn stale_volume_epoch_or_checkpoint_cannot_replay() -> io::Result<()> {
        let files = Files::new()?;
        files.seal_pair()?;
        for other in [
            Volume {
                session: 124,
                ..PAIRED
            },
            Volume {
                revision: 8,
                ..PAIRED
            },
            Volume {
                volume: 3,
                ..PAIRED
            },
        ] {
            rejected(files.replay_pair(other));
        }
        let mut intent = files.open("intent")?;
        let mut video = files.open("primary")?;
        let mut audio = files.open("secondary")?;
        let mut reconnected = secondary(&mut audio);
        reconnected.epoch += 1;
        rejected(
            Volume {
                secondary_epoch: Some(13),
                ..PAIRED
            }
            .recover(&mut intent, primary(&mut video), Some(reconnected)),
        );
        let mut advanced = primary(&mut video);
        advanced.committed = 6;
        rejected(PAIRED.recover(&mut intent, advanced, Some(secondary(&mut audio))));
        files.replay_pair(PAIRED)
    }

    #[test]
    fn torn_or_corrupt_frame_is_not_an_open_volume() -> io::Result<()> {
        let files = Files::new()?;
        files.seal_pair()?;
        let path = files.0.join("intent");
        let mut frame = fs::read(&path)?;
        let len = frame.len();
        frame[len - 12] ^= 1;
        fs::write(&path, &frame)?;
        rejected(files.replay_pair(PAIRED));
        frame[len - 12] ^= 1;
        frame.push(0);
        fs::write(&path, &frame)?;
        rejected(files.replay_pair(PAIRED));
        for size in [len - 1, len - 16, 7, 6] {
            files.open("intent")?.set_len(size as u64)?;
            rejected(files.replay_pair(PAIRED));
            if size > 6 {
                rejected(files.seal_pair());
            }
        }
        fs::write(&path, &frame[..len])?;
        files.replay_pair(PAIRED)
    }
}
