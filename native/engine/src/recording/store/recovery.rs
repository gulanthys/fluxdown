use super::seal::{LocalFinalization, Track, Volume, Watermarks};
use super::{
    Action, Checkpoint, Delivery, Digest, INTENT_LEN, Member, Opened, Pair, Prefix, Recorded,
    Reservation, Run, Writer, invalid,
};
use std::io::{self, Read, Seek, Write};

/// Only the Capturing branch can accept media. Errors, including an unreadable
/// seal, are quarantine outcomes, never an invitation to start a new stream.
pub(crate) enum Reopened<'a, L: Reservation> {
    Register(Checkpoint),
    Capturing(Writer<'a, L>),
    ConfirmSeal(Checkpoint),
    Local(Local<'a, L>),
    Propose(Delivery),
    Committed(Delivery),
}

pub(crate) struct Local<'a, L: Reservation> {
    files: Opened<'a, L>,
    point: Checkpoint,
}

impl<L: Reservation> Local<'_, L> {
    /// Path-only muxers cannot enforce Take's read limit. Do not expose either
    /// track to them if one of the original handles has an uncommitted tail.
    pub(crate) fn require_exact_inputs(self) -> io::Result<()> {
        self.files.authorize(Action::Finalize)?;
        if self.files.raw.primary.file.metadata()?.len() != self.point.tracks.primary.bytes
            || self
                .files
                .raw
                .secondary
                .as_ref()
                .map(|m| m.file.metadata().map(|s| s.len()))
                .transpose()?
                != self.point.tracks.secondary.map(|p| p.bytes)
        {
            return Err(invalid("recording exceeds sealed bounds"));
        }
        Ok(())
    }

    /// Do not export File or Take: either would allow a finalizer to bypass the
    /// packet boundary. The callback can only consume the verified local bytes.
    pub(crate) fn finalize<T>(
        &mut self,
        consume: impl FnOnce(&mut dyn Read, Option<&mut dyn Read>) -> io::Result<T>,
    ) -> io::Result<T> {
        self.files.authorize(Action::Finalize)?;
        let mut input = self.files.local(self.point)?;
        let result = consume(
            &mut input.primary,
            input.secondary.as_mut().map(|r| r as &mut dyn Read),
        )?;
        if input.primary.limit() != 0 || input.secondary.as_ref().is_some_and(|r| r.limit() != 0) {
            return Err(invalid("finalizer did not consume every recording track"));
        }
        self.files.check()?;
        Ok(result)
    }
}

impl Checkpoint {
    fn volume(&self) -> Volume {
        Volume {
            session: self.plan.session,
            revision: self.plan.revision,
            volume: self.plan.volume,
            intent_prefix_len: INTENT_LEN as u64,
            primary_epoch: self.plan.tracks.primary.epoch,
            secondary_epoch: self.plan.tracks.secondary.map(|s| s.epoch),
        }
    }

    fn marks(&self) -> Watermarks {
        Watermarks {
            primary: self.tracks.primary.bytes,
            secondary: self.tracks.secondary.map(|p| p.bytes),
        }
    }
}

impl Pair<Member> {
    fn tracks(&mut self, point: Checkpoint) -> io::Result<(Track<'_>, Option<Track<'_>>)> {
        let primary = Track {
            raw: &mut self.primary.file,
            epoch: point.plan.tracks.primary.epoch,
            committed: point.tracks.primary.bytes,
        };
        let secondary = match (
            &mut self.secondary,
            point.plan.tracks.secondary,
            point.tracks.secondary,
        ) {
            (Some(member), Some(stream), Some(prefix)) => Some(Track {
                raw: &mut member.file,
                epoch: stream.epoch,
                committed: prefix.bytes,
            }),
            (None, None, None) => None,
            _ => return Err(invalid("incomplete recording track set")),
        };
        Ok((primary, secondary))
    }
}

impl<L: Reservation> Opened<'_, L> {
    fn local(&mut self, point: Checkpoint) -> io::Result<LocalFinalization<'_>> {
        let (primary, secondary) = self.raw.tracks(point)?;
        let input = point
            .volume()
            .recover(&mut self.intent.file, primary, secondary)?;
        if input.primary.limit() != point.tracks.primary.bytes
            || input.secondary.as_ref().map(|r| r.limit()) != point.marks().secondary
        {
            return Err(invalid("recording seal differs from verified checkpoint"));
        }
        Ok(input)
    }

    fn initialize(&mut self) -> io::Result<Checkpoint> {
        let empty = Prefix {
            bytes: 0,
            digest: L::Hash::default().snapshot(),
        };
        for member in std::iter::once(&self.raw.primary).chain(&self.raw.secondary) {
            if member.file.metadata()?.len() != 0 {
                return Err(invalid("unregistered recording has media"));
            }
        }
        self.authorize(Action::Initialize)?;
        for member in std::iter::once(&self.raw.primary).chain(&self.raw.secondary) {
            member.file.sync_all()?;
        }
        if self.intent.file.metadata()?.len() == 0 {
            self.intent.file.rewind()?;
            self.intent.file.write_all(&self.run.plan.prefix()?)?;
            self.intent.refresh(self.lease, &self.run)?;
        }
        self.intent.file.sync_all()?;
        if self.intent_has_tail()? {
            return Err(invalid("unregistered recording has a seal"));
        }
        self.check()?;
        Ok(Checkpoint {
            plan: self.run.plan,
            tracks: Pair {
                primary: empty,
                secondary: self.raw.secondary.as_ref().map(|_| empty),
            },
        })
    }

    fn intent_has_tail(&mut self) -> io::Result<bool> {
        self.intent.file.rewind()?;
        let mut stored = [0; INTENT_LEN];
        self.intent.file.read_exact(&mut stored)?;
        if stored != self.run.plan.prefix()? {
            return Err(invalid("recording intent prefix changed"));
        }
        Ok(self.intent.file.metadata()?.len() != INTENT_LEN as u64)
    }
}

pub(crate) fn reopen<L: Reservation>(lease: &mut L, run: Run) -> io::Result<Reopened<'_, L>> {
    let plan = run.plan;
    plan.validate()?;
    let state = lease.readback(&run)?;
    let point = match state {
        Recorded::Allocated => None,
        Recorded::Capturing(p) | Recorded::Sealing(p) | Recorded::Sealed(p) => Some(p),
        Recorded::Placed(delivery) => {
            delivery.validate(plan)?;
            Some(delivery.checkpoint)
        }
        Recorded::Committed(delivery) => {
            // Originals may already be retired. Never reopen them or rerun
            // finalization after the dedicated transaction has confirmed.
            delivery.validate(plan)?;
            return Ok(Reopened::Committed(delivery));
        }
    };
    let capturing = matches!(state, Recorded::Capturing(_));
    if let Some(point) = point {
        point.validate(plan, !capturing)?;
    }
    let sync_raw = matches!(state, Recorded::Allocated | Recorded::Sealing(_));
    let mut files = Opened {
        intent: Member::open(
            lease,
            &run,
            plan.intent,
            matches!(state, Recorded::Allocated | Recorded::Sealing(_)),
        )?,
        raw: Pair {
            primary: Member::open(
                lease,
                &run,
                plan.tracks.primary.member,
                capturing || sync_raw,
            )?,
            secondary: plan
                .tracks
                .secondary
                .map(|s| Member::open(lease, &run, s.member, capturing || sync_raw))
                .transpose()?,
        },
        run,
        lease,
    };
    let Some(point) = point else {
        return files.initialize().map(Reopened::Register);
    };
    let has_tail = files.intent_has_tail()?;
    if capturing && has_tail {
        return Err(invalid(
            "unexpected recording seal; reconcile before capture",
        ));
    }
    if matches!(state, Recorded::Sealed(_)) {
        let mut local = Local { files, point };
        local.finalize(|video, audio| {
            super::verify_prefix::<L::Hash>(video, point.tracks.primary)?;
            match (audio, point.tracks.secondary) {
                (Some(input), Some(prefix)) => {
                    super::verify_prefix::<L::Hash>(input, prefix)?;
                }
                (None, None) => {}
                _ => return Err(invalid("required recording member missing")),
            }
            Ok(())
        })?;
        return Ok(Reopened::Local(local));
    }
    let hashes = Pair {
        primary: files.raw.primary.verify::<L::Hash>(point.tracks.primary)?,
        secondary: match (&mut files.raw.secondary, point.tracks.secondary) {
            (Some(raw), Some(prefix)) => Some(raw.verify::<L::Hash>(prefix)?),
            (None, None) => None,
            _ => return Err(invalid("required recording member missing")),
        },
    };
    files.check()?;
    if capturing {
        return Writer::resume(files, point, hashes).map(Reopened::Capturing);
    }
    if matches!(state, Recorded::Sealing(_)) && !has_tail {
        files.authorize(Action::Seal)?;
        let (primary, secondary) = files.raw.tracks(point)?;
        point
            .volume()
            .persist(&mut files.intent.file, primary, secondary, point.marks())?;
        files.intent.refresh(files.lease, &run)?;
    }
    files.local(point)?;
    files.check()?;
    match state {
        Recorded::Sealing(_) => {
            // Also retry the durability barrier if the first sync lost its reply.
            if has_tail {
                files.authorize(Action::Seal)?;
                files.intent.file.sync_all()?;
            }
            Ok(Reopened::ConfirmSeal(point))
        }
        Recorded::Placed(delivery) => {
            delivery.verify(&files)?;
            Ok(Reopened::Propose(delivery))
        }
        _ => Err(invalid("recording phase changed during recovery")),
    }
}
