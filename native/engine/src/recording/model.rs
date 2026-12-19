//! Pure session decisions. The session orders current-generation observations
//! and supplies monotonic offsets from its start, not wall time or RPC deadlines.

use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Track {
    Primary,
    Secondary,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WaitEvent {
    /// A newly authorized attempt starts its own first-media wait. Receiving a
    /// response, initialization data or a duplicate is not a new attempt.
    AttemptStarted,
    LocalBegin,
    LocalEnd,
    Interrupted,
    /// Only a new, validated media unit on this track counts as progress.
    NewMedia,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ClockError {
    TimeReversed,
    LocalDepthOverflow,
    UnmatchedLocalEnd,
    OutageExhausted,
}

#[derive(Default)]
struct TrackClock {
    local_depth: u32,
    media_wait: Option<Duration>,
    first_media: bool,
    interrupted: bool,
}

pub(crate) struct RecordingClock {
    last: Duration,
    tracks: [TrackClock; 2],
    outage_limit: Duration,
    outage_left: Duration,
}

impl RecordingClock {
    pub(crate) fn new(outage_limit: Duration) -> Self {
        Self {
            last: Duration::ZERO,
            tracks: Default::default(),
            outage_limit,
            outage_left: outage_limit,
        }
    }

    pub(super) fn awaiting_first_media(&self, track: Track) -> bool {
        self.tracks[track as usize].first_media
    }

    /// Time until the first-media or stall deadline. A paused track needs no
    /// timer, but entering a local wait cannot hide an already due deadline.
    pub(crate) fn media_due_in(&self, track: Track, limit: Duration) -> Option<Duration> {
        let state = &self.tracks[track as usize];
        let left = limit.saturating_sub(state.media_wait?);
        (state.local_depth == 0 || left.is_zero()).then_some(left)
    }

    /// Schedule one wakeup for the union of remote waits. Local work pauses
    /// only the affected track, never an external stop or shutdown deadline.
    pub(crate) fn outage_due_in(&self) -> Option<Duration> {
        self.tracks
            .iter()
            .any(|t| t.interrupted && (t.local_depth == 0 || self.outage_left.is_zero()))
            .then_some(self.outage_left)
    }

    /// Settle the half-open interval *before* applying an observation at its
    /// right boundary. In particular, late media cannot undo a timeout.
    pub(crate) fn advance_to(&mut self, now: Duration) -> Result<(), ClockError> {
        let elapsed = now.checked_sub(self.last).ok_or(ClockError::TimeReversed)?;
        self.last = now;
        if self.outage_due_in().is_some() {
            self.outage_left = self.outage_left.saturating_sub(elapsed);
            if self.outage_left.is_zero() {
                return Err(ClockError::OutageExhausted);
            }
        }
        for track in &mut self.tracks {
            if let (0, Some(wait)) = (track.local_depth, &mut track.media_wait) {
                *wait = wait.saturating_add(elapsed);
            }
        }
        Ok(())
    }

    #[cfg(test)]
    fn observe(&mut self, now: Duration, track: Track, event: WaitEvent) -> Result<(), ClockError> {
        self.advance_to(now)?;
        self.apply(track, event)
    }

    /// Apply at the settled boundary, after the caller has checked the old
    /// media deadline. An interruption can retire an expired attempt.
    pub(super) fn apply(&mut self, track: Track, event: WaitEvent) -> Result<(), ClockError> {
        let state = &mut self.tracks[track as usize];
        match event {
            WaitEvent::AttemptStarted => {
                state.first_media = true;
                state.media_wait = Some(Duration::ZERO);
            }
            WaitEvent::LocalBegin => {
                state.local_depth = state
                    .local_depth
                    .checked_add(1)
                    .ok_or(ClockError::LocalDepthOverflow)?;
            }
            WaitEvent::LocalEnd => {
                state.local_depth = state
                    .local_depth
                    .checked_sub(1)
                    .ok_or(ClockError::UnmatchedLocalEnd)?;
            }
            WaitEvent::Interrupted => {
                state.media_wait = None;
                state.interrupted = true;
                if self.outage_left.is_zero() {
                    return Err(ClockError::OutageExhausted);
                }
            }
            WaitEvent::NewMedia => {
                state.first_media = false;
                state.media_wait = Some(Duration::ZERO);
                state.interrupted = false;
                if !self.tracks.iter().any(|t| t.interrupted) {
                    self.outage_left = self.outage_limit;
                }
            }
        }
        Ok(())
    }
}

/// Trusted session facts after draining readers and writers. Readiness comes
/// from verified media in the volume, not received bytes or inherited cursors.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Media {
    Empty,
    MissingRequiredTrack,
    Deliverable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum End {
    Natural,
    UserSave,
    OutageExhausted,
    Preserve,
}

/// A seal is a proposal only. The session retains the original gap evidence;
/// the task domain owns retry eligibility, retirement and final publication.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Disposition {
    Seal { interrupted: bool },
    Preserve,
    StoppedEmpty,
    NoMedia,
    MissingRequiredTrack,
    InterruptedWithoutMedia,
}

pub(crate) fn disposition(end: End, media: Media) -> Disposition {
    match (end, media) {
        (End::Preserve, _) => Disposition::Preserve,
        (_, Media::MissingRequiredTrack) => Disposition::MissingRequiredTrack,
        (End::Natural, Media::Empty) => Disposition::NoMedia,
        (End::UserSave, Media::Empty) => Disposition::StoppedEmpty,
        (End::OutageExhausted, Media::Empty) => Disposition::InterruptedWithoutMedia,
        (_, Media::Deliverable) => Disposition::Seal {
            interrupted: end == End::OutageExhausted,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::Track::{Primary as VIDEO, Secondary as AUDIO};
    use super::WaitEvent::*;
    use super::*;

    fn ms(value: u64) -> Duration {
        Duration::from_millis(value)
    }

    fn both_interrupted() -> RecordingClock {
        let mut clock = RecordingClock::new(ms(10));
        clock.observe(ms(0), VIDEO, Interrupted).unwrap();
        clock.observe(ms(0), AUDIO, Interrupted).unwrap();
        clock
    }

    #[test]
    fn remote_audio_expires_during_long_video_throttle() {
        let mut clock = both_interrupted();
        clock.observe(ms(0), VIDEO, LocalBegin).unwrap();
        assert_eq!(clock.outage_due_in(), Some(ms(10)));
        clock.advance_to(ms(9)).unwrap();
        assert_eq!(clock.outage_due_in(), Some(ms(1)));
        assert_eq!(clock.advance_to(ms(10)), Err(ClockError::OutageExhausted));
        assert_eq!(
            clock.observe(ms(20), AUDIO, NewMedia),
            Err(ClockError::OutageExhausted)
        );
        assert_eq!(
            clock.observe(ms(100), VIDEO, LocalEnd),
            Err(ClockError::OutageExhausted)
        );
    }

    #[test]
    fn double_local_wait_freezes_until_outermost_exit() {
        let mut clock = both_interrupted();
        clock.observe(ms(0), VIDEO, LocalBegin).unwrap();
        clock.observe(ms(0), AUDIO, LocalBegin).unwrap();
        clock.observe(ms(2), AUDIO, LocalBegin).unwrap();
        clock.observe(ms(5), AUDIO, LocalEnd).unwrap();
        assert_eq!(clock.outage_due_in(), None);
        clock.observe(ms(20), AUDIO, LocalEnd).unwrap();
        assert_eq!(clock.outage_due_in(), Some(ms(10)));
        assert_eq!(clock.advance_to(ms(30)), Err(ClockError::OutageExhausted));
    }

    #[test]
    fn overlapping_outages_charge_once_and_recovery_is_per_track() {
        let mut clock = both_interrupted();
        clock.observe(ms(4), VIDEO, NewMedia).unwrap();
        assert_eq!(clock.outage_due_in(), Some(ms(6)));
        clock.observe(ms(5), AUDIO, AttemptStarted).unwrap();
        clock.observe(ms(7), AUDIO, Interrupted).unwrap();
        assert_eq!(clock.outage_due_in(), Some(ms(3)));
        clock.observe(ms(8), AUDIO, LocalBegin).unwrap();
        assert_eq!(clock.outage_due_in(), None);
        clock.observe(ms(90), AUDIO, LocalEnd).unwrap();
        assert_eq!(clock.outage_due_in(), Some(ms(2)));
        clock.observe(ms(91), AUDIO, NewMedia).unwrap();
        assert_eq!(clock.outage_due_in(), None);
        clock.observe(ms(200), VIDEO, Interrupted).unwrap();
        assert_eq!(clock.outage_due_in(), Some(ms(10)));
    }

    #[test]
    fn first_media_and_stall_waits_exclude_only_own_local_time() {
        let mut clock = RecordingClock::new(ms(10));
        clock.observe(ms(0), VIDEO, AttemptStarted).unwrap();
        clock.observe(ms(1), AUDIO, AttemptStarted).unwrap();
        clock.observe(ms(2), VIDEO, LocalBegin).unwrap();
        clock.observe(ms(3), AUDIO, NewMedia).unwrap();
        clock.advance_to(ms(8)).unwrap();
        assert_eq!(clock.media_due_in(VIDEO, ms(4)), None);
        assert_eq!(clock.media_due_in(AUDIO, ms(5)), Some(ms(0)));
        clock.observe(ms(100), VIDEO, LocalEnd).unwrap();
        assert_eq!(clock.media_due_in(VIDEO, ms(4)), Some(ms(2)));
        clock.observe(ms(102), VIDEO, LocalBegin).unwrap();
        assert_eq!(clock.media_due_in(VIDEO, ms(4)), Some(ms(0)));
    }

    #[test]
    fn invalid_wait_exit_and_time_reversal_do_not_extend_budget() {
        let mut clock = both_interrupted();
        assert_eq!(
            clock.observe(ms(6), VIDEO, LocalEnd),
            Err(ClockError::UnmatchedLocalEnd)
        );
        assert_eq!(clock.advance_to(ms(3)), Err(ClockError::TimeReversed));
        assert_eq!(clock.outage_due_in(), Some(ms(4)));
        assert_eq!(
            clock.observe(ms(10), AUDIO, NewMedia),
            Err(ClockError::OutageExhausted)
        );
    }

    #[test]
    fn zero_budget_rejects_first_interruption_not_healthy_progress() {
        let mut clock = RecordingClock::new(Duration::ZERO);
        clock.observe(Duration::MAX, VIDEO, NewMedia).unwrap();
        assert_eq!(
            clock.observe(Duration::MAX, VIDEO, Interrupted),
            Err(ClockError::OutageExhausted)
        );
    }

    #[test]
    fn empty_natural_end_is_not_user_stop_or_interrupted_delivery() {
        assert_eq!(
            disposition(End::Natural, Media::Empty),
            Disposition::NoMedia
        );
        assert_eq!(
            disposition(End::UserSave, Media::Empty),
            Disposition::StoppedEmpty
        );
        assert_eq!(
            disposition(End::OutageExhausted, Media::Empty),
            Disposition::InterruptedWithoutMedia
        );
    }

    #[test]
    fn only_complete_media_can_be_proposed_for_sealing() {
        for end in [End::Natural, End::UserSave, End::OutageExhausted] {
            assert_eq!(
                disposition(end, Media::MissingRequiredTrack),
                Disposition::MissingRequiredTrack
            );
        }
        assert_eq!(
            disposition(End::OutageExhausted, Media::Deliverable),
            Disposition::Seal { interrupted: true }
        );
        assert_eq!(
            disposition(End::UserSave, Media::Deliverable),
            Disposition::Seal { interrupted: false }
        );
        assert_eq!(
            disposition(End::Preserve, Media::Deliverable),
            Disposition::Preserve
        );
    }
}
