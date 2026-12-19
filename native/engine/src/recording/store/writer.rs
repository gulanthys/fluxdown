use super::{
    Action, Checkpoint, Digest, Member, Opened, Pair, Prefix, Recorded, Reopened, Reservation, Run,
    Stream, host::Host, invalid, reopen,
};
use std::io::{self, Write};
use tokio::sync::{mpsc, oneshot};

use crate::db::{Db, DbError, retry_cycle::Charge};

/// Tracks that observed the same interrupted connection share a single debit.
/// No task timer is created; the scoped database still owns the worker nonce.
#[derive(Default)]
pub(crate) struct Reconnect(tokio::sync::Mutex<u64>);

impl Reconnect {
    pub(crate) async fn start(db: &Db, id: &str) -> Result<Self, DbError> {
        let budget = super::spent(db, id).await?;
        if budget.blocked {
            return Err(invalid("recording retry cycle blocked").into());
        }
        db.charge_retry(id, &budget, Charge::RecordingStart).await?;
        Ok(Self::default())
    }

    pub(crate) async fn epoch(&self) -> u64 {
        *self.0.lock().await
    }

    pub(crate) async fn debit(&self, db: &Db, id: &str, observed: u64) -> Result<(), DbError> {
        let mut epoch = self.0.lock().await;
        if *epoch != observed {
            return Ok(());
        }
        let next = observed
            .checked_add(1)
            .ok_or_else(|| invalid("recording epoch exhausted"))?;
        let budget = super::spent(db, id).await?;
        db.charge_retry(id, &budget, Charge::RecordingDebit).await?;
        *epoch = next;
        Ok(())
    }
}

#[tokio::test]
async fn recording_reconnect_shares_debit_and_preserves_spent_on_reopen() -> Result<(), DbError> {
    let db = Db::connect("sqlite::memory:").await?;
    let id = "live-retry";
    db.insert_task(
        id,
        "https://example.org/a.m3u8",
        "a.ts",
        "/tmp",
        1,
        0,
        "",
        "",
        "",
        1,
    )
    .await?;
    db.set_config("max_auto_retries", "2").await?;
    let run = db.claim_run(id, 1).await?;
    let session = Reconnect::start(&run, id).await?;
    let (audio, video) = tokio::join!(session.debit(&run, id, 0), session.debit(&run, id, 0));
    audio?;
    video?;
    assert_eq!(super::spent(&db, id).await?.auto, 1);
    run.release_run().await?;
    let next = db.claim_run(id, 2).await?;
    let resumed = Reconnect::start(&next, id).await?;
    assert!(session.debit(&run, id, 1).await.is_err());
    resumed.debit(&next, id, 0).await?;
    assert!(resumed.debit(&next, id, 1).await.is_err());
    assert_eq!(super::spent(&db, id).await?.auto, 2);
    next.release_run().await?;
    Ok(())
}

/// A complete unit, not a partial input buffer or a network byte counter.
pub(crate) struct Packet<'a> {
    pub(crate) run: &'a Run,
    pub(crate) stream: Stream,
    pub(crate) offset: u64,
    pub(crate) bytes: &'a [u8],
}

struct Cursor<H> {
    bytes: u64,
    hash: H,
}

impl<H: Digest> Cursor<H> {
    fn prefix(&self) -> Prefix {
        Prefix {
            bytes: self.bytes,
            digest: self.hash.snapshot(),
        }
    }
}

enum Phase {
    Ready,
    AwaitingReadback,
    Failed,
}
pub(crate) struct Writer<'a, L: Reservation> {
    files: Opened<'a, L>,
    cursors: Pair<Cursor<L::Hash>>,
    // A short write, failed sync or uncertain checkpoint must force readback.
    phase: Phase,
}

impl<'a, L: Reservation> Writer<'a, L> {
    pub(super) fn resume(
        mut files: Opened<'a, L>,
        point: Checkpoint,
        hashes: Pair<L::Hash>,
    ) -> io::Result<Self> {
        // All members and their prefixes have been verified before the first
        // possible repair. Never truncate a partially or fully sealed intent.
        let run = &files.run;
        let lease = &*files.lease;
        let repair = |raw: &mut Member, end: u64| -> io::Result<()> {
            if raw.file.metadata()?.len() > end {
                raw.check(lease, run)?;
                lease.authorize(run, Action::Repair(raw.id))?;
                raw.file.set_len(end)?;
                raw.file.sync_all()?;
                raw.refresh(lease, run)?;
            }
            Ok(())
        };
        repair(&mut files.raw.primary, point.tracks.primary.bytes)?;
        let secondary = match (
            &mut files.raw.secondary,
            point.tracks.secondary,
            hashes.secondary,
        ) {
            (Some(raw), Some(prefix), Some(hash)) => {
                repair(raw, prefix.bytes)?;
                Some(Cursor {
                    bytes: prefix.bytes,
                    hash,
                })
            }
            (None, None, None) => None,
            _ => return Err(invalid("incomplete recording cursor")),
        };
        files.check()?;
        Ok(Self {
            files,
            cursors: Pair {
                primary: Cursor {
                    bytes: point.tracks.primary.bytes,
                    hash: hashes.primary,
                },
                secondary,
            },
            phase: Phase::Ready,
        })
    }

    pub(crate) fn append(&mut self, packet: Packet<'_>) -> io::Result<()> {
        let plan = self.files.run.plan;
        if !matches!(self.phase, Phase::Ready)
            || packet.run != &self.files.run
            || packet.bytes.is_empty()
        {
            return Err(invalid("inactive writer or stale recording packet"));
        }
        let cursor = if packet.stream == plan.tracks.primary {
            &mut self.cursors.primary
        } else if Some(packet.stream) == plan.tracks.secondary {
            self.cursors
                .secondary
                .as_mut()
                .ok_or_else(|| invalid("missing recording cursor"))?
        } else {
            return Err(invalid("stale recording track or epoch"));
        };
        if cursor.bytes != packet.offset {
            return Err(invalid("noncontiguous recording packet"));
        }
        let next = cursor
            .bytes
            .checked_add(packet.bytes.len() as u64)
            .ok_or_else(|| invalid("recording length overflow"))?;
        self.phase = Phase::Failed;
        self.files.authorize(Action::Append(packet.stream.member))?;
        let raw = if packet.stream == plan.tracks.primary {
            &mut self.files.raw.primary
        } else {
            self.files
                .raw
                .secondary
                .as_mut()
                .ok_or_else(|| invalid("missing recording file"))?
        };
        raw.file.write_all(packet.bytes)?;
        raw.refresh(self.files.lease, &self.files.run)?;
        cursor.hash.update(packet.bytes);
        cursor.bytes = next;
        self.phase = Phase::Ready;
        Ok(())
    }

    fn append_unit(
        &mut self,
        run: &Run,
        audio: bool,
        offset: u64,
        init: Option<&[u8]>,
        data: &[u8],
    ) -> io::Result<()> {
        let (stream, cursor) = if audio {
            run.plan
                .tracks
                .secondary
                .zip(self.cursors.secondary.as_ref())
                .ok_or_else(|| invalid("missing recording audio track"))?
        } else {
            (run.plan.tracks.primary, &self.cursors.primary)
        };
        if data.is_empty() {
            // A skipped unit advances only the source cursor, never the file.
            if init.is_some() || offset != cursor.bytes {
                return Err(invalid("invalid recording cursor advance"));
            }
            return Ok(());
        }
        let offset = if let Some(bytes) = init {
            self.append(Packet {
                run,
                stream,
                offset,
                bytes,
            })?;
            offset
                .checked_add(bytes.len() as u64)
                .ok_or_else(|| invalid("recording length overflow"))?
        } else {
            offset
        };
        self.append(Packet {
            run,
            stream,
            offset,
            bytes: data,
        })
    }

    fn point(&self) -> Checkpoint {
        Checkpoint {
            plan: self.files.run.plan,
            tracks: Pair {
                primary: self.cursors.primary.prefix(),
                secondary: self.cursors.secondary.as_ref().map(Cursor::prefix),
            },
        }
    }

    /// Submit this proposal via the session transaction. No further packets
    /// until its exact durable readback; dropping the writer is always safe.
    pub(crate) fn checkpoint(&mut self) -> io::Result<Checkpoint> {
        if !matches!(self.phase, Phase::Ready) {
            return Err(invalid("recording writer needs reconciliation"));
        }
        self.phase = Phase::Failed;
        self.files.authorize(Action::Checkpoint)?;
        self.files.raw.primary.file.sync_all()?;
        if let Some(other) = &self.files.raw.secondary {
            other.file.sync_all()?;
        }
        self.files.check()?;
        self.phase = Phase::AwaitingReadback;
        Ok(self.point())
    }

    pub(crate) fn confirm(&mut self) -> io::Result<()> {
        if !matches!(self.phase, Phase::AwaitingReadback)
            || self.files.lease.readback(&self.files.run)? != Recorded::Capturing(self.point())
        {
            return Err(invalid("recording checkpoint not confirmed"));
        }
        self.files.check()?;
        self.phase = Phase::Ready;
        Ok(())
    }
}

pub(crate) enum Command {
    Packet {
        audio: bool,
        offset: u64,
        init: Option<Vec<u8>>,
        data: Vec<u8>,
        cursor: String,
        reply: oneshot::Sender<io::Result<()>>,
    },
    Seal {
        reply: oneshot::Sender<io::Result<()>>,
    },
}

fn finish(reply: oneshot::Sender<io::Result<()>>, error: Option<&io::Error>) {
    let result = match error {
        None => Ok(()),
        Some(err) => Err(match err.raw_os_error() {
            Some(code) => io::Error::from_raw_os_error(code),
            None => io::Error::new(err.kind(), err.to_string()),
        }),
    };
    if reply.send(result).is_err() {
        tracing::trace!("recording writer reply receiver closed");
    }
}

/// Run on a blocking worker. `commit` returns only after exact transaction
/// readback, including the source cursor when present.
pub(crate) fn drive<F>(
    host: &mut Host<F>,
    run: Run,
    mut rx: mpsc::Receiver<Command>,
    ready: oneshot::Sender<io::Result<()>>,
    mut commit: impl FnMut(Recorded, Recorded, Option<(bool, String)>) -> io::Result<()>,
) -> io::Result<()>
where
    F: Fn(&Run, Action) -> io::Result<()>,
{
    let state = host.state();
    let mut transition = |from, to, cursor| {
        commit(from, to, cursor)?;
        state.confirm(from, to)
    };
    // Keep the current waiter outside the fallible operation so every `?`
    // reports the actual failure rather than cancelling its oneshot.
    let mut pending = Some(ready);
    let result = (|| {
        match host.readback(&run)? {
            Recorded::Allocated => {
                let Reopened::Register(empty) = reopen(host, run)? else {
                    return Err(invalid("recording allocation changed"));
                };
                transition(Recorded::Allocated, Recorded::Capturing(empty), None)?;
            }
            Recorded::Capturing(_) => {}
            _ => return Err(invalid("recording is no longer capturing")),
        }
        let Reopened::Capturing(mut writer) = reopen(host, run)? else {
            return Err(invalid("recording writer unavailable"));
        };
        let mut point = writer.point();
        while let Some(waiter) = pending.take() {
            if waiter.send(Ok(())).is_err() {
                return Ok(());
            }
            match rx.blocking_recv() {
                None => return Ok(()),
                Some(Command::Packet {
                    audio,
                    offset,
                    init,
                    data,
                    cursor,
                    reply,
                }) => {
                    pending = Some(reply);
                    writer.append_unit(&run, audio, offset, init.as_deref(), &data)?;
                    let next = writer.checkpoint()?;
                    transition(
                        Recorded::Capturing(point),
                        Recorded::Capturing(next),
                        Some((audio, cursor)),
                    )?;
                    writer.confirm()?;
                    point = next;
                }
                Some(Command::Seal { reply }) => {
                    pending = Some(reply);
                    break;
                }
            }
        }

        point.validate(run.plan, true)?;
        writer.files.authorize(Action::Checkpoint)?;
        let sealing = Recorded::Sealing(point);
        transition(Recorded::Capturing(point), sealing, None)?;
        drop(writer);
        let Reopened::ConfirmSeal(sealed) = reopen(host, run)? else {
            return Err(invalid("recording seal not confirmed"));
        };
        if sealed != point {
            return Err(invalid("recording seal checkpoint changed"));
        }
        transition(sealing, Recorded::Sealed(sealed), None)
    })();

    rx.close();
    if let Some(reply) = pending {
        finish(reply, result.as_ref().err());
    }
    // No command behind a failed operation or a stop barrier may run.
    let closed = io::Error::from(io::ErrorKind::BrokenPipe);
    while let Ok(Command::Packet { reply, .. } | Command::Seal { reply }) = rx.try_recv() {
        finish(reply, Some(result.as_ref().err().unwrap_or(&closed)));
    }
    result
}

#[cfg(test)]
mod tests {
    use super::super::{Plan, host::MemberFile};
    use super::*;
    use std::fs::{self, File};

    #[test]
    fn failed_cursor_commit_blocks_seal_and_recovers_confirmed_bytes() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let pin = |name: &str| {
            let path = dir.path().join(name);
            let file = File::create_new(&path)?;
            MemberFile::pin(path, file)
        };
        let intent = pin("intent")?;
        let primary = pin("video")?;
        let run = Run {
            plan: Plan {
                task: 1,
                session: 2,
                revision: 3,
                volume: 4,
                operation: 5,
                intent: intent.id(),
                tracks: Pair {
                    primary: Stream {
                        member: primary.id(),
                        epoch: 6,
                    },
                    secondary: None,
                },
                targets: Pair {
                    primary: 7,
                    secondary: None,
                },
            },
            generation: 8,
        };
        let mut host = Host::new(
            run,
            Recorded::Allocated,
            intent,
            Pair {
                primary,
                secondary: None,
            },
            |_, _| Ok(()),
        )?;
        let (tx, rx) = mpsc::channel(4);
        let packet = |offset, init, data, cursor: &str| {
            let (reply, response) = oneshot::channel();
            let command = Command::Packet {
                audio: false,
                offset,
                init,
                data,
                cursor: cursor.into(),
                reply,
            };
            assert!(tx.try_send(command).is_ok());
            response
        };
        let first = packet(0, Some(vec![1]), vec![2], "first");
        let skipped = packet(2, None, vec![], "skip");
        let failed = packet(2, None, vec![3], "fail");
        let (reply, seal) = oneshot::channel();
        assert!(tx.try_send(Command::Seal { reply }).is_ok());
        drop(tx);
        let (ready, started) = oneshot::channel();
        let result = drive(&mut host, run, rx, ready, |from, to, cursor| {
            match cursor.as_ref().map(|(_, value)| value.as_str()) {
                Some("skip") => assert_eq!(from, to),
                Some("fail") => return Err(io::ErrorKind::PermissionDenied.into()),
                _ => {}
            }
            Ok(())
        });
        for response in [started, first, skipped] {
            response.blocking_recv().expect("missing acknowledgement")?;
        }
        for failure in [
            result,
            failed.blocking_recv().expect("missing packet error"),
            seal.blocking_recv().expect("missing seal error"),
        ] {
            assert_eq!(failure.unwrap_err().kind(), io::ErrorKind::PermissionDenied);
        }

        let (tx, rx) = mpsc::channel(1);
        drop(tx);
        let (ready, started) = oneshot::channel();
        drive(&mut host, run, rx, ready, |_, _, _| {
            panic!("disconnect must not commit or seal")
        })?;
        started.blocking_recv().expect("missing restart reply")?;
        assert_eq!(fs::read(dir.path().join("video"))?, [1, 2]);
        assert!(matches!(host.readback(&run)?, Recorded::Capturing(_)));
        Ok(())
    }
}
