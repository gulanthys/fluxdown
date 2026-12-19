use std::io;

fn invalid(reason: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason)
}

/// One ordered producer for a single track. The volume writer owns track
/// membership, prefix verification, durable checkpoints and the seal barrier.
pub(crate) struct TrackIngress {
    generation: u64,
    active: bool,
    bytes: i64,
    recorded: usize,
    next_seq: Option<u64>,
}

impl TrackIngress {
    /// Restore only the cursor paired with the writer's verified prefix. A
    /// fresh track may take its first sequence from the first input window.
    pub(crate) fn connect(
        generation: u64,
        bytes: i64,
        recorded: usize,
        next_seq: Option<u64>,
    ) -> io::Result<Self> {
        if bytes < 0 || (next_seq.is_none() && (bytes != 0 || recorded != 0)) {
            return Err(invalid("invalid recording track prefix"));
        }
        Ok(Self {
            generation,
            active: true,
            bytes,
            recorded,
            next_seq,
        })
    }

    pub(crate) fn bytes(&self) -> i64 {
        self.bytes
    }

    pub(crate) fn recorded(&self) -> usize {
        self.recorded
    }

    pub(crate) fn next_seq(&self) -> Option<u64> {
        self.next_seq
    }

    fn require_active(&self, generation: u64) -> io::Result<()> {
        if generation != self.generation {
            return Err(invalid("stale recording track generation"));
        }
        if !self.active {
            return Err(invalid("recording track no longer accepts input"));
        }
        Ok(())
    }

    /// Switch only after the previous connection's jobs have drained. A
    /// connection change neither moves the prefix nor repairs a lost reply.
    pub(crate) fn reconnect(&mut self, new_generation: u64) -> io::Result<()> {
        if !self.active || new_generation <= self.generation {
            return Err(invalid("inactive or stale recording connection"));
        }
        self.generation = new_generation;
        Ok(())
    }

    pub(crate) fn prepare(
        &mut self,
        generation: u64,
        sequence: u64,
        init_len: usize,
        data_len: usize,
    ) -> io::Result<Pending<'_>> {
        if self.next_seq.is_some_and(|expected| sequence > expected) {
            return Err(invalid("noncontiguous recording sequence"));
        }
        self.prepare_after_gap(generation, sequence, init_len, data_len)
    }

    /// The adapter explicitly accounted for the gap before this retained
    /// unit. Commit both together so a failed unit never advances the cursor.
    pub(crate) fn prepare_after_gap(
        &mut self,
        generation: u64,
        sequence: u64,
        init_len: usize,
        data_len: usize,
    ) -> io::Result<Pending<'_>> {
        self.require_active(generation)?;
        if self.next_seq.is_some_and(|expected| sequence < expected) {
            return Err(invalid("recording cursor cannot move backwards"));
        }
        if data_len == 0 {
            return Err(invalid("recording unit has no media"));
        }
        let bytes = init_len
            .checked_add(data_len)
            .and_then(|len| i64::try_from(len).ok())
            .and_then(|len| self.bytes.checked_add(len))
            .ok_or_else(|| invalid("recording track length overflow"))?;
        let recorded = self
            .recorded
            .checked_add(1)
            .ok_or_else(|| invalid("recording unit count overflow"))?;
        self.pending(sequence, bytes, recorded)
    }

    /// The adapter has accounted for every skipped sequence through `through`.
    /// Submit an empty packet without init; only its cursor may advance.
    pub(crate) fn skip(&mut self, generation: u64, through: u64) -> io::Result<Pending<'_>> {
        self.require_active(generation)?;
        if self.next_seq.is_some_and(|expected| through < expected) {
            return Err(invalid("recording cursor cannot move backwards"));
        }
        self.pending(through, self.bytes, self.recorded)
    }

    fn pending(&mut self, sequence: u64, bytes: i64, recorded: usize) -> io::Result<Pending<'_>> {
        let next_seq = sequence
            .checked_add(1)
            .ok_or_else(|| invalid("recording sequence overflow"))?;
        // Close first: a cancelled wait or a failed append can leave an
        // unknown tail. Only a durable acknowledgment reopens this track.
        self.active = false;
        Ok(Pending {
            ingress: self,
            bytes,
            recorded,
            next_seq,
        })
    }

    pub(crate) fn finish(&mut self, generation: u64) -> io::Result<()> {
        self.require_active(generation)?;
        self.active = false;
        Ok(())
    }
}

/// Holds the sole producer borrow across the writer's asynchronous reply.
#[must_use = "submit the packet and confirm only after the writer acknowledges it"]
pub(crate) struct Pending<'a> {
    ingress: &'a mut TrackIngress,
    bytes: i64,
    recorded: usize,
    next_seq: u64,
}

impl Pending<'_> {
    pub(crate) fn offset(&self) -> i64 {
        self.ingress.bytes
    }

    pub(crate) fn bytes(&self) -> i64 {
        self.bytes
    }

    pub(crate) fn recorded(&self) -> usize {
        self.recorded
    }

    pub(crate) fn next_seq(&self) -> u64 {
        self.next_seq
    }

    pub(crate) fn confirm(self) {
        self.ingress.bytes = self.bytes;
        self.ingress.recorded = self.recorded;
        self.ingress.next_seq = Some(self.next_seq);
        self.ingress.active = true;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rejected<T>(result: io::Result<T>) {
        assert!(matches!(result, Err(error) if error.kind() == io::ErrorKind::InvalidData));
    }

    #[test]
    fn resumed_tracks_advance_independently_from_their_own_confirmed_prefixes() -> io::Result<()> {
        let mut video = TrackIngress::connect(0, 12, 2, Some(30))?;
        let mut audio = TrackIngress::connect(0, 0, 0, None)?;
        let packet = video.prepare(0, 30, 4, 7)?;
        assert_eq!(packet.offset(), 12);
        assert_eq!(
            (packet.bytes(), packet.recorded(), packet.next_seq()),
            (23, 3, 31)
        );
        audio.prepare(0, 8, 0, 5)?.confirm();
        packet.confirm();
        assert_eq!(
            (audio.bytes(), audio.recorded(), audio.next_seq()),
            (5, 1, Some(9))
        );
        let next = video.prepare(0, 31, 0, 9)?;
        assert_eq!(next.offset(), 23);
        next.confirm();
        assert_eq!(video.bytes(), 32);
        Ok(())
    }

    #[test]
    fn skipped_ranges_only_advance_the_source_cursor() -> io::Result<()> {
        let mut track = TrackIngress::connect(7, 0, 0, Some(17))?;
        rejected(track.prepare(7, 17, 5, 0));
        rejected(track.prepare(7, 17, 0, 0));
        rejected(track.prepare(7, 20, 0, 1));
        track.skip(7, 19)?.confirm();
        assert_eq!(
            (track.bytes(), track.recorded(), track.next_seq()),
            (0, 0, Some(20))
        );
        rejected(track.skip(7, 19));
        rejected(track.prepare(7, 19, 0, 1));
        track.prepare(7, 20, 1, 2)?.confirm();
        let skipped = track.skip(7, 21)?;
        assert_eq!(
            (skipped.offset(), skipped.bytes(), skipped.recorded()),
            (3, 3, 1)
        );
        skipped.confirm();
        assert_eq!(track.next_seq(), Some(22));
        Ok(())
    }

    #[test]
    fn gap_and_next_media_share_one_acknowledgment() -> io::Result<()> {
        let mut track = TrackIngress::connect(1, 8, 2, Some(5))?;
        rejected(track.prepare_after_gap(1, 4, 0, 3));
        rejected(track.prepare_after_gap(0, 8, 0, 3));
        rejected(track.prepare_after_gap(1, 8, 2, 0));
        let packet = track.prepare_after_gap(1, 8, 2, 3)?;
        assert_eq!(packet.offset(), 8);
        packet.confirm();
        assert_eq!(
            (track.bytes(), track.recorded(), track.next_seq()),
            (13, 3, Some(9))
        );
        {
            let unconfirmed = track.prepare_after_gap(1, 12, 0, 5)?;
            assert_eq!(unconfirmed.next_seq(), 13);
        }
        assert_eq!(
            (track.bytes(), track.recorded(), track.next_seq()),
            (13, 3, Some(9))
        );
        rejected(track.reconnect(2));
        Ok(())
    }

    #[test]
    fn unacknowledged_media_or_cursor_requires_durable_readback() -> io::Result<()> {
        for skip in [false, true] {
            let mut track = TrackIngress::connect(3, 8, 1, Some(10))?;
            {
                let pending = if skip {
                    track.skip(3, 12)?
                } else {
                    track.prepare(3, 10, 2, 6)?
                };
                assert_eq!(pending.offset(), 8);
                // Append failed, or the waiter was cancelled without a receipt.
            }
            assert_eq!(
                (track.bytes(), track.recorded(), track.next_seq()),
                (8, 1, Some(10))
            );
            rejected(track.reconnect(4));
            rejected(track.prepare(3, 10, 0, 1));
            rejected(track.skip(3, 10));
            rejected(track.finish(3));
        }
        Ok(())
    }

    #[test]
    fn stale_input_and_late_completion_cannot_mutate_or_reopen_a_track() -> io::Result<()> {
        let mut track = TrackIngress::connect(3, 0, 0, Some(4))?;
        track.prepare(3, 4, 1, 8)?.confirm();
        rejected(track.reconnect(3));
        rejected(track.reconnect(2));
        track.reconnect(4)?;
        rejected(track.prepare(3, 5, 0, 1));
        rejected(track.prepare(4, 4, 0, 1));
        rejected(track.skip(5, 5));
        rejected(track.finish(3));
        track.prepare(4, 5, 0, 2)?.confirm();
        track.finish(4)?;
        rejected(track.prepare(4, 6, 0, 1));
        rejected(track.skip(4, 6));
        rejected(track.finish(4));
        rejected(track.reconnect(5));
        assert_eq!(
            (track.bytes(), track.recorded(), track.next_seq()),
            (11, 2, Some(6))
        );
        Ok(())
    }

    #[test]
    fn invalid_prefixes_and_overflows_never_offer_a_wrapped_checkpoint() -> io::Result<()> {
        rejected(TrackIngress::connect(0, -1, 0, Some(1)));
        rejected(TrackIngress::connect(0, 5, 1, None));
        let mut track = TrackIngress::connect(0, i64::MAX - 1, 1, Some(u64::MAX - 1))?;
        rejected(track.prepare(0, u64::MAX - 1, usize::MAX, 1));
        rejected(track.prepare(0, u64::MAX - 1, 1, 1));
        track.prepare(0, u64::MAX - 1, 0, 1)?.confirm();
        assert_eq!(track.bytes(), i64::MAX);
        rejected(track.skip(0, u64::MAX));
        let mut last = TrackIngress::connect(0, 0, 0, Some(u64::MAX))?;
        rejected(last.prepare(0, u64::MAX, 0, 1));
        let mut full = TrackIngress::connect(0, 1, usize::MAX, Some(1))?;
        rejected(full.prepare(0, 1, 0, 1));
        assert_eq!(full.next_seq(), Some(1));
        Ok(())
    }
}
