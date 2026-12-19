//! One barrier per task run. Record at the receive site, before sampling or
//! trying the progress queue. Both the queue and the final drain carry absolute
//! per-source watermarks, never a second stream of byte deltas.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReceiveError {
    WrongGeneration,
    AfterEof,
    Overflow,
    Frozen,
    AlreadyAcknowledged,
    WrongReceipt,
    Poisoned,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Received {
    Bytes(u64),
    /// Only bytes not previously passed to `Bytes`; often zero.
    Eof(u64),
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Watermark {
    pub(crate) bytes: u64,
    pub(crate) eof: bool,
}

/// On the progress owner this is the credited cursor for a single run. At the
/// producer it is the immutable final payload once the run has been frozen.
#[derive(Debug)]
pub(crate) struct ReceiveTotals<G, S> {
    generation: G,
    sources: BTreeMap<S, Watermark>,
}

impl<G: Eq, S: Ord> ReceiveTotals<G, S> {
    pub(crate) fn new(generation: G) -> Self {
        Self {
            generation,
            sources: BTreeMap::new(),
        }
    }

    pub(crate) fn generation(&self) -> &G {
        &self.generation
    }

    pub(crate) fn sources(&self) -> &BTreeMap<S, Watermark> {
        &self.sources
    }

    /// Apply both queued and reliable deliveries on the same owner. `None`
    /// means reordered or replayed; `Some(0)` can still close a source.
    pub(crate) fn credit(
        &mut self,
        generation: &G,
        source: S,
        next: Watermark,
    ) -> Result<Option<u64>, ReceiveError> {
        if generation != &self.generation {
            return Err(ReceiveError::WrongGeneration);
        }
        let previous = self.sources.entry(source).or_default();
        if previous.eof || next.bytes < previous.bytes || next == *previous {
            return Ok(None);
        }
        let delta = next.bytes - previous.bytes;
        *previous = next;
        Ok(Some(delta))
    }
}

enum State<G, S> {
    Open(BTreeMap<S, Watermark>),
    Pending(Arc<ReceiveTotals<G, S>>),
    Acknowledged,
}

pub(crate) struct ReceiveBarrier<G, S> {
    generation: G,
    state: Mutex<State<G, S>>,
}

impl<G: Eq + Clone, S: Ord> ReceiveBarrier<G, S> {
    pub(crate) fn new(generation: G) -> Self {
        Self {
            generation,
            state: Mutex::new(State::Open(BTreeMap::new())),
        }
    }

    pub(crate) fn record(
        &self,
        generation: &G,
        source: S,
        received: Received,
    ) -> Result<Watermark, ReceiveError> {
        if generation != &self.generation {
            return Err(ReceiveError::WrongGeneration);
        }
        let mut state = self.state.lock().map_err(|_| ReceiveError::Poisoned)?;
        let State::Open(sources) = &mut *state else {
            return Err(ReceiveError::Frozen);
        };
        let total = sources.entry(source).or_default();
        if total.eof {
            return Err(ReceiveError::AfterEof);
        }
        let (bytes, eof) = match received {
            Received::Bytes(bytes) => (bytes, false),
            Received::Eof(bytes) => (bytes, true),
        };
        total.bytes = total
            .bytes
            .checked_add(bytes)
            .ok_or(ReceiveError::Overflow)?;
        total.eof = eof;
        Ok(*total)
    }

    /// Linearizes with `record`. The caller can await reliable delivery without
    /// holding a lock. On cancellation or lost reply, freeze again to retry the
    /// identical payload, even if the task now has a different active run.
    pub(crate) fn freeze(&self, generation: &G) -> Result<Arc<ReceiveTotals<G, S>>, ReceiveError> {
        if generation != &self.generation {
            return Err(ReceiveError::WrongGeneration);
        }
        let mut state = self.state.lock().map_err(|_| ReceiveError::Poisoned)?;
        match &mut *state {
            State::Open(sources) => {
                let pending = Arc::new(ReceiveTotals {
                    generation: self.generation.clone(),
                    sources: std::mem::take(sources),
                });
                *state = State::Pending(Arc::clone(&pending));
                Ok(pending)
            }
            State::Pending(pending) => Ok(Arc::clone(pending)),
            State::Acknowledged => Err(ReceiveError::AlreadyAcknowledged),
        }
    }

    /// Only the successful reply for this exact drain releases its payload.
    pub(crate) fn acknowledge(
        &self,
        receipt: &Arc<ReceiveTotals<G, S>>,
    ) -> Result<(), ReceiveError> {
        let mut state = self.state.lock().map_err(|_| ReceiveError::Poisoned)?;
        match &*state {
            State::Pending(pending) if Arc::ptr_eq(pending, receipt) => {
                *state = State::Acknowledged;
                Ok(())
            }
            State::Acknowledged => Err(ReceiveError::AlreadyAcknowledged),
            _ => Err(ReceiveError::WrongReceipt),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;
    use std::thread;

    #[test]
    fn dropped_queue_updates_and_lost_reply_recover_without_double_credit() {
        let run = u128::from(u64::MAX) + 1;
        let barrier = ReceiveBarrier::new(run);
        let mut owner = ReceiveTotals::new(run);
        let early = barrier.record(&run, "a", Received::Bytes(5)).unwrap();
        let queued = barrier.record(&run, "a", Received::Bytes(7)).unwrap();
        assert_eq!(owner.credit(&run, "a", queued), Ok(Some(12)));
        assert_eq!(owner.credit(&run, "a", early), Ok(None));
        barrier.record(&run, "a", Received::Eof(3)).unwrap();
        barrier.record(&run, "b", Received::Bytes(17)).unwrap();
        let pending = barrier.freeze(&run).unwrap();
        assert_eq!(
            owner.credit(pending.generation(), "a", pending.sources()["a"]),
            Ok(Some(3))
        );
        // Delivery stopped after the first source, before the reply arrived.
        drop(pending);
        let retry = barrier.freeze(&run).unwrap();
        assert_eq!(
            owner.credit(retry.generation(), "a", retry.sources()["a"]),
            Ok(None)
        );
        assert_eq!(
            owner.credit(retry.generation(), "b", retry.sources()["b"]),
            Ok(Some(17))
        );
        assert_eq!(
            owner.sources()["a"],
            Watermark {
                bytes: 15,
                eof: true
            }
        );
        assert_eq!(
            owner.sources()["b"],
            Watermark {
                bytes: 17,
                eof: false
            }
        );
        assert_eq!(owner.credit(&run, "a", queued), Ok(None));
        let foreign = ReceiveBarrier::<_, &str>::new(run).freeze(&run).unwrap();
        assert_eq!(
            barrier.acknowledge(&foreign),
            Err(ReceiveError::WrongReceipt)
        );
        assert!(Arc::ptr_eq(&retry, &barrier.freeze(&run).unwrap()));
        barrier.acknowledge(&retry).unwrap();
        assert_eq!(
            barrier.freeze(&run).unwrap_err(),
            ReceiveError::AlreadyAcknowledged
        );
    }

    #[test]
    fn stale_run_and_duplicate_eof_cannot_change_totals() {
        let old = ReceiveBarrier::new(4);
        let next = ReceiveBarrier::new(5);
        let mut owner = ReceiveTotals::new(5);
        let last = old.record(&4, 0, Received::Eof(8)).unwrap();
        assert_eq!(
            old.record(&4, 0, Received::Eof(8)),
            Err(ReceiveError::AfterEof)
        );
        assert_eq!(
            old.record(&4, 0, Received::Bytes(1)),
            Err(ReceiveError::AfterEof)
        );
        assert_eq!(
            next.record(&4, 0, Received::Bytes(9)),
            Err(ReceiveError::WrongGeneration)
        );
        assert_eq!(next.freeze(&4).unwrap_err(), ReceiveError::WrongGeneration);
        let drain = old.freeze(&4).unwrap();
        assert_eq!(drain.sources()[&0], last);
        assert_eq!(
            owner.credit(drain.generation(), 0, last),
            Err(ReceiveError::WrongGeneration)
        );
        let current = next.record(&5, 0, Received::Bytes(2)).unwrap();
        let eof = next.record(&5, 0, Received::Eof(0)).unwrap();
        assert_eq!(owner.credit(&5, 0, current), Ok(Some(2)));
        assert_eq!(owner.credit(&5, 0, eof), Ok(Some(0)));
        assert_eq!(owner.credit(&5, 0, eof), Ok(None));
        assert_eq!(owner.sources()[&0].bytes, 2);
    }

    #[test]
    fn overflow_does_not_close_or_wrap_the_source() {
        let barrier = ReceiveBarrier::new(1);
        barrier.record(&1, 0, Received::Bytes(u64::MAX)).unwrap();
        assert_eq!(
            barrier.record(&1, 0, Received::Eof(1)),
            Err(ReceiveError::Overflow)
        );
        let end = barrier.record(&1, 0, Received::Eof(0)).unwrap();
        assert_eq!(
            end,
            Watermark {
                bytes: u64::MAX,
                eof: true
            }
        );
    }

    #[test]
    fn racing_freeze_includes_every_successful_receive_and_nothing_later() {
        let barrier = ReceiveBarrier::new(7);
        let start = Barrier::new(4);
        thread::scope(|scope| {
            let producer = |source| {
                barrier.record(&7, source, Received::Bytes(1)).unwrap();
                start.wait();
                match barrier.record(&7, source, Received::Eof(8)) {
                    Ok(end) => end,
                    Err(ReceiveError::Frozen) => Watermark {
                        bytes: 1,
                        eof: false,
                    },
                    Err(error) => panic!("unexpected receive failure: {error:?}"),
                }
            };
            let left = scope.spawn(move || producer(0));
            let right = scope.spawn(move || producer(1));
            let other = scope.spawn(|| {
                start.wait();
                barrier.freeze(&7).unwrap()
            });
            start.wait();
            let drain = barrier.freeze(&7).unwrap();
            assert!(Arc::ptr_eq(&drain, &other.join().unwrap()));
            assert_eq!(drain.sources()[&0], left.join().unwrap());
            assert_eq!(drain.sources()[&1], right.join().unwrap());
            assert_eq!(
                barrier.record(&7, 2, Received::Bytes(1)),
                Err(ReceiveError::Frozen)
            );
        });
    }
}
