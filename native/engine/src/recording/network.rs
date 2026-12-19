//! Session-local media deadlines. Reconnect authorization and durable debits
//! belong to `store::Reconnect`; a timeout here only reports a timing fact.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::time::Instant;

pub(crate) use super::model::Track;
use super::model::{ClockError, RecordingClock, WaitEvent};
use crate::media::{SEGMENT_HEADER_TIMEOUT, SEGMENT_IDLE_TIMEOUT, SMALL_REQUEST_TIMEOUT};

#[derive(Clone, Copy, Debug)]
pub(crate) struct WaitLimits {
    pub(crate) first_media: Duration,
    pub(crate) stall: Duration,
    pub(crate) outage: Duration,
}

impl WaitLimits {
    /// Allow a poll interval and a segment request. Startup also allows a
    /// manifest request. Bound the hint before adding it to any deadline;
    /// an untrusted cadence must not disable detection of a stalled source.
    pub(crate) fn for_cadence(cadence: Duration) -> Self {
        let poll = cadence.clamp(Duration::from_secs(1), SMALL_REQUEST_TIMEOUT);
        let stall = poll + SEGMENT_HEADER_TIMEOUT + SEGMENT_IDLE_TIMEOUT;
        let first_media = SMALL_REQUEST_TIMEOUT + stall;
        Self {
            first_media,
            stall,
            outage: first_media + stall,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum WaitError {
    #[error("recording timed out waiting for first media")]
    FirstMedia,
    #[error("recording media stalled")]
    Stalled,
    #[error("recording interruption deadline reached")]
    OutageExhausted,
    #[error("recording clock: {0}")]
    Clock(&'static str),
}

impl From<ClockError> for WaitError {
    fn from(error: ClockError) -> Self {
        match error {
            ClockError::OutageExhausted => Self::OutageExhausted,
            ClockError::TimeReversed => Self::Clock("time reversed"),
            ClockError::LocalDepthOverflow => Self::Clock("local wait depth overflow"),
            ClockError::UnmatchedLocalEnd => Self::Clock("unmatched local wait exit"),
        }
    }
}

pub(crate) struct RecordingWait {
    origin: Instant,
    clock: Mutex<RecordingClock>,
    changed: Notify,
}

impl RecordingWait {
    pub(crate) fn new(outage_limit: Duration) -> Arc<Self> {
        Arc::new(Self {
            origin: Instant::now(),
            clock: Mutex::new(RecordingClock::new(outage_limit)),
            changed: Notify::new(),
        })
    }

    pub(crate) fn track(
        self: &Arc<Self>,
        track: Track,
        first_media: Duration,
        stall: Duration,
    ) -> TrackWait {
        TrackWait {
            session: Arc::clone(self),
            track,
            first_media,
            stall,
        }
    }
}

#[derive(Clone)]
pub(crate) struct TrackWait {
    session: Arc<RecordingWait>,
    track: Track,
    first_media: Duration,
    stall: Duration,
}

impl TrackWait {
    fn media_due(&self, clock: &RecordingClock) -> Result<Option<Duration>, WaitError> {
        let (limit, timeout) = if clock.awaiting_first_media(self.track) {
            (self.first_media, WaitError::FirstMedia)
        } else {
            (self.stall, WaitError::Stalled)
        };
        match clock.media_due_in(self.track, limit) {
            Some(Duration::ZERO) => Err(timeout),
            remaining => Ok(remaining),
        }
    }

    fn settle(
        &self,
        clock: &mut RecordingClock,
        now: Duration,
        event: Option<WaitEvent>,
    ) -> Result<Option<Duration>, WaitError> {
        clock.advance_to(now)?;
        if let Some(event) = event {
            // An expired attempt may be retired, but a late unit, a new
            // attempt or local backpressure must not erase its timeout.
            if event != WaitEvent::Interrupted {
                self.media_due(clock)?;
            }
            clock.apply(self.track, event)?;
        }
        Ok(self
            .media_due(clock)?
            .into_iter()
            .chain(clock.outage_due_in())
            .min())
    }

    fn update(&self, event: Option<WaitEvent>) -> Result<Option<Instant>, WaitError> {
        let mut clock = self
            .session
            .clock
            .lock()
            .map_err(|_| WaitError::Clock("lock poisoned"))?;
        // Sample under the lock so concurrent readers cannot submit stamps
        // out of order. Never hold it while polling a timer or transport.
        let now = Instant::now();
        let due = self.settle(&mut clock, now.duration_since(self.session.origin), event);
        drop(clock);
        if event.is_some() {
            self.session.changed.notify_waiters();
        }
        Ok(due?.and_then(|remaining| now.checked_add(remaining)))
    }

    /// Call only after the initial or reconnect attempt has been authorized.
    pub(crate) fn attempt_started(&self) -> Result<(), WaitError> {
        self.update(Some(WaitEvent::AttemptStarted)).map(|_| ())
    }

    pub(crate) fn interrupted(&self) -> Result<(), WaitError> {
        self.update(Some(WaitEvent::Interrupted)).map(|_| ())
    }

    /// A complete, validated, non-duplicate media unit on this track only.
    pub(crate) fn new_media(&self) -> Result<(), WaitError> {
        self.update(Some(WaitEvent::NewMedia)).map(|_| ())
    }

    pub(crate) fn check(&self) -> Result<(), WaitError> {
        self.update(None).map(|_| ())
    }

    /// Only for cancellation-safe work. Keep polling the same future when
    /// local waits inside it, or the other track, alter the shared deadline.
    pub(crate) async fn remote<F: Future>(&self, work: F) -> Result<F::Output, WaitError> {
        tokio::pin!(work);
        loop {
            // Register before sampling: a local exit may install a timer
            // where none existed, even before Notified's first poll.
            let changed = self.session.changed.notified();
            let deadline = self.update(None)?;
            tokio::select! {
                biased;
                _ = changed => continue,
                _ = async {
                    match deadline {
                        Some(at) => tokio::time::sleep_until(at).await,
                        None => std::future::pending().await,
                    }
                } => continue,
                output = &mut work => {
                    self.check()?;
                    return Ok(output);
                }
            }
        }
    }

    pub(crate) fn local_begin(&self) -> Result<LocalWait<'_>, WaitError> {
        self.update(Some(WaitEvent::LocalBegin))?;
        Ok(LocalWait { track: Some(self) })
    }

    /// Never race a submitted write or debit against a timer. If the peer
    /// exhausts the shared budget during a failed write, the write error wins.
    pub(crate) async fn local<T, E>(
        &self,
        work: impl Future<Output = Result<T, E>>,
    ) -> Result<Result<T, E>, WaitError> {
        let guard = self.local_begin()?;
        let result = work.await;
        let timing = guard.finish();
        if result.is_ok() {
            timing?;
        } else if let Err(error) = timing {
            tracing::warn!(%error, "recording deadline reached during failed local work");
        }
        Ok(result)
    }
}

/// Also balances a cancelled limiter wait nested inside `remote`.
#[must_use]
pub(crate) struct LocalWait<'a> {
    track: Option<&'a TrackWait>,
}

impl LocalWait<'_> {
    pub(crate) fn finish(mut self) -> Result<(), WaitError> {
        self.end()
    }

    fn end(&mut self) -> Result<(), WaitError> {
        if let Some(track) = self.track.take() {
            track.update(Some(WaitEvent::LocalEnd))?;
        }
        Ok(())
    }
}

impl Drop for LocalWait<'_> {
    fn drop(&mut self) {
        if let Err(error) = self.end() {
            tracing::warn!(%error, "recording clock failed while unwinding local wait");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use WaitEvent::*;

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    #[test]
    fn equality_rejects_late_media_and_only_interruption_retires_an_expired_attempt() {
        let session = RecordingWait::new(ms(10));
        let video = session.track(Track::Primary, ms(5), ms(3));
        let mut clock = session.clock.lock().unwrap();
        let mut at = |t, event| video.settle(&mut clock, ms(t), Some(event));
        assert_eq!(at(0, AttemptStarted), Ok(Some(ms(5))));
        assert_eq!(at(1, LocalBegin), Ok(None));
        assert_eq!(at(20, LocalEnd), Ok(Some(ms(4))));
        assert_eq!(at(24, NewMedia), Err(WaitError::FirstMedia));
        assert_eq!(at(24, AttemptStarted), Err(WaitError::FirstMedia));
        assert_eq!(at(24, Interrupted), Ok(Some(ms(10))));
        assert_eq!(at(25, AttemptStarted), Ok(Some(ms(5))));
        assert_eq!(at(26, NewMedia), Ok(Some(ms(3))));
        assert_eq!(at(29, LocalBegin), Err(WaitError::Stalled));
        assert_eq!(at(29, NewMedia), Err(WaitError::Stalled));
    }

    #[test]
    fn shared_outage_rearms_only_after_last_local_exit_and_never_double_charges() {
        let session = RecordingWait::new(ms(10));
        let video = session.track(Track::Primary, ms(50), ms(50));
        let audio = session.track(Track::Secondary, ms(50), ms(50));
        let mut clock = session.clock.lock().unwrap();
        let mut at = |track: &TrackWait, t, event| track.settle(&mut clock, ms(t), Some(event));
        assert_eq!(at(&video, 0, Interrupted), Ok(Some(ms(10))));
        assert_eq!(at(&audio, 0, Interrupted), Ok(Some(ms(10))));
        assert_eq!(at(&video, 3, LocalBegin), Ok(Some(ms(7))));
        assert_eq!(at(&audio, 3, LocalBegin), Ok(None));
        assert_eq!(at(&audio, 4, LocalBegin), Ok(None));
        assert_eq!(at(&audio, 5, LocalEnd), Ok(None));
        assert_eq!(at(&audio, 23, LocalEnd), Ok(Some(ms(7))));
        assert_eq!(at(&video, 24, LocalEnd), Ok(Some(ms(6))));
        assert_eq!(at(&video, 25, NewMedia), Ok(Some(ms(5))));
        assert_eq!(at(&audio, 26, AttemptStarted), Ok(Some(ms(4))));
        assert_eq!(at(&audio, 30, NewMedia), Err(WaitError::OutageExhausted));
        assert_eq!(at(&video, 31, NewMedia), Err(WaitError::OutageExhausted));
    }

    #[tokio::test]
    async fn peer_interruption_wakes_pending_remote_and_preserves_local_write_failure() {
        let session = RecordingWait::new(Duration::ZERO);
        let video = session.track(Track::Primary, Duration::MAX, Duration::MAX);
        let audio = session.track(Track::Secondary, Duration::MAX, Duration::MAX);
        video.attempt_started().unwrap();
        let read = video.remote(std::future::pending::<()>());
        let write = video.local(async {
            assert_eq!(audio.interrupted(), Err(WaitError::OutageExhausted));
            Err::<(), _>("write failed")
        });
        let (read, write) = tokio::time::timeout(Duration::from_secs(1), async {
            tokio::join!(biased; read, write)
        })
        .await
        .unwrap();
        assert_eq!(read, Err(WaitError::OutageExhausted));
        assert_eq!(write, Ok(Err("write failed")));
    }

    #[tokio::test]
    async fn pending_remote_rearms_after_a_nested_limiter_finishes() {
        let session = RecordingWait::new(Duration::from_secs(30));
        let video = session.track(Track::Primary, ms(5), Duration::MAX);
        let outer = video.local_begin().unwrap();
        video.attempt_started().unwrap();
        let read = video.remote(async {
            let inner = video.local_begin().unwrap();
            tokio::task::yield_now().await;
            inner.finish().unwrap();
            outer.finish().unwrap();
            std::future::pending::<()>().await;
        });
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), read)
                .await
                .unwrap(),
            Err(WaitError::FirstMedia)
        );
    }

    #[tokio::test]
    async fn cancellation_unwinds_nested_local_waits_inside_remote() {
        let session = RecordingWait::new(Duration::from_secs(30));
        let video = session.track(Track::Primary, Duration::MAX, Duration::MAX);
        video.interrupted().unwrap();
        {
            let mut read = std::pin::pin!(video.remote(async {
                let _outer = video.local_begin().unwrap();
                let _inner = video.local_begin().unwrap();
                std::future::pending::<()>().await;
            }));
            assert!(futures_util::poll!(&mut read).is_pending());
            assert_eq!(session.clock.lock().unwrap().outage_due_in(), None);
        }
        assert!(session.clock.lock().unwrap().outage_due_in().is_some());
    }
}
