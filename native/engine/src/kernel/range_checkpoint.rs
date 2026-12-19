use std::future::Future;
use std::ops::Range;

/// The identity captured when the segment was issued, not the current job's identity.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct RangeOrigin<O> {
    pub(crate) generation: u64,
    pub(crate) object: O,
    pub(crate) length: u64,
}

pub(crate) struct StoredRanges<O> {
    pub(crate) origin: RangeOrigin<O>,
    pub(crate) ranges: Vec<Range<u64>>,
    pub(crate) prefix: u64,
}

pub(crate) struct RangeCandidate<'a> {
    before: &'a [Range<u64>],
    merged: &'a Range<u64>,
    after: &'a [Range<u64>],
}

impl RangeCandidate<'_> {
    pub(crate) fn iter(&self) -> impl Iterator<Item = &Range<u64>> {
        self.before
            .iter()
            .chain(std::iter::once(self.merged))
            .chain(self.after)
    }
}

/// The file owner alone performs IO and fences each operation against replacement.
pub(crate) trait RangeFile {
    type Object: Eq;
    type Error;

    /// Read only the atomically published checkpoint, never buffered writes or file length.
    fn load_committed(
        &mut self,
        origin: &RangeOrigin<Self::Object>,
    ) -> impl Future<Output = Result<Option<StoredRanges<Self::Object>>, Self::Error>> + Send;

    /// Succeed only for a fully written, synced span of this object. Allocation is not a write.
    fn sync_written(
        &mut self,
        origin: &RangeOrigin<Self::Object>,
        span: Range<u64>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Atomically replace the durable checkpoint, preserving the prior one on failure.
    /// If cancellation leaves the commit outcome unknown, reconcile it before another write.
    fn replace_checkpoint(
        &mut self,
        origin: &RangeOrigin<Self::Object>,
        ranges: RangeCandidate<'_>,
        prefix: u64,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum CheckpointError<E> {
    WrongOrigin,
    InvalidRange,
    PrefixAcrossGap,
    File(E),
}

pub(crate) struct RangeCheckpoint<'a, F: RangeFile> {
    file: &'a mut F,
    origin: RangeOrigin<F::Object>,
    // Sorted, nonempty, half-open intervals; adjacent intervals are coalesced.
    ranges: Vec<Range<u64>>,
}

fn prefix(first: Option<&Range<u64>>) -> u64 {
    first
        .filter(|span| span.start == 0)
        .map_or(0, |span| span.end)
}

impl<'a, F: RangeFile> RangeCheckpoint<'a, F> {
    pub(crate) async fn open(
        file: &'a mut F,
        origin: RangeOrigin<F::Object>,
    ) -> Result<Self, CheckpointError<F::Error>> {
        let mut ranges = Vec::new();
        if let Some(stored) = file
            .load_committed(&origin)
            .await
            .map_err(CheckpointError::File)?
        {
            if stored.origin != origin {
                return Err(CheckpointError::WrongOrigin);
            }
            ranges = stored.ranges;
            if ranges
                .iter()
                .any(|span| span.is_empty() || span.end > origin.length)
            {
                return Err(CheckpointError::InvalidRange);
            }
            ranges.sort_unstable_by_key(|span| span.start);
            ranges.dedup_by(|next, previous| {
                if next.start > previous.end {
                    return false;
                }
                previous.end = previous.end.max(next.end);
                true
            });
            if stored.prefix > prefix(ranges.first()) {
                return Err(CheckpointError::PrefixAcrossGap);
            }
        }
        Ok(Self {
            file,
            origin,
            ranges,
        })
    }

    pub(crate) fn durable_ranges(&self) -> &[Range<u64>] {
        &self.ranges
    }

    pub(crate) fn contiguous_end(&self) -> u64 {
        prefix(self.ranges.first())
    }

    /// A late segment may fill a hole, but cannot move the prefix past any remaining hole.
    pub(crate) async fn flush_written(
        &mut self,
        origin: &RangeOrigin<F::Object>,
        span: Range<u64>,
    ) -> Result<u64, CheckpointError<F::Error>> {
        if origin != &self.origin {
            return Err(CheckpointError::WrongOrigin);
        }
        if span.is_empty() || span.end > origin.length {
            return Err(CheckpointError::InvalidRange);
        }
        let start = self.ranges.partition_point(|r| r.end < span.start);
        let end = self.ranges.partition_point(|r| r.start <= span.end);
        let mut merged = span.clone();
        if start < end {
            merged.start = merged.start.min(self.ranges[start].start);
            merged.end = merged.end.max(self.ranges[end - 1].end);
            if merged == self.ranges[start] {
                return Ok(self.contiguous_end());
            }
        }

        self.file
            .sync_written(origin, span)
            .await
            .map_err(CheckpointError::File)?;
        // Stream the candidate without copying the whole map or exposing it before commit.
        let before = &self.ranges[..start];
        let next_prefix = prefix(before.first().or(Some(&merged)));
        let candidate = RangeCandidate {
            before,
            merged: &merged,
            after: &self.ranges[end..],
        };
        self.file
            .replace_checkpoint(origin, candidate, next_prefix)
            .await
            .map_err(CheckpointError::File)?;
        self.ranges.splice(start..end, [merged]);
        Ok(next_prefix)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::pin::pin;
    use std::task::{Context, Poll, Waker};

    fn ready<T>(future: impl Future<Output = T> + Send) -> T {
        match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(output) => output,
            Poll::Pending => panic!("expected immediate completion"),
        }
    }

    const ORIGIN: RangeOrigin<&str> = RangeOrigin {
        generation: 7,
        object: "v1",
        length: 32,
    };

    #[derive(Default)]
    struct File {
        committed: Option<StoredRanges<&'static str>>,
        synced: Vec<Range<u64>>,
        fail_sync: bool,
        fail_publish: bool,
        pause_publish: bool,
    }

    impl RangeFile for File {
        type Object = &'static str;
        type Error = &'static str;

        async fn load_committed(
            &mut self,
            _: &RangeOrigin<Self::Object>,
        ) -> Result<Option<StoredRanges<Self::Object>>, Self::Error> {
            Ok(self.committed.as_ref().map(|saved| StoredRanges {
                origin: RangeOrigin { ..saved.origin },
                ranges: saved.ranges.clone(),
                prefix: saved.prefix,
            }))
        }

        async fn sync_written(
            &mut self,
            origin: &RangeOrigin<Self::Object>,
            span: Range<u64>,
        ) -> Result<(), Self::Error> {
            assert_eq!(origin, &ORIGIN);
            if self.fail_sync {
                return Err("sync");
            }
            self.synced.push(span);
            Ok(())
        }

        async fn replace_checkpoint(
            &mut self,
            origin: &RangeOrigin<Self::Object>,
            ranges: RangeCandidate<'_>,
            prefix: u64,
        ) -> Result<(), Self::Error> {
            assert_eq!(origin, &ORIGIN);
            if self.pause_publish {
                std::future::pending::<()>().await;
            }
            if self.fail_publish {
                return Err("publish");
            }
            self.committed = Some(StoredRanges {
                origin: ORIGIN,
                ranges: ranges.iter().cloned().collect(),
                prefix,
            });
            Ok(())
        }
    }

    #[test]
    fn out_of_order_segments_survive_restart_and_only_bridges_advance_the_prefix() {
        let mut file = File::default();
        {
            let mut checkpoint = ready(RangeCheckpoint::open(&mut file, ORIGIN)).unwrap();
            assert_eq!(ready(checkpoint.flush_written(&ORIGIN, 22..32)), Ok(0));
            assert_eq!(ready(checkpoint.flush_written(&ORIGIN, 0..5)), Ok(5));
            assert_eq!(ready(checkpoint.flush_written(&ORIGIN, 10..16)), Ok(5));
            assert_eq!(ready(checkpoint.flush_written(&ORIGIN, 11..15)), Ok(5));
        }
        assert_eq!(file.synced, [22..32, 0..5, 10..16]);
        assert_eq!(file.committed.as_ref().unwrap().prefix, 5);
        let mut checkpoint = ready(RangeCheckpoint::open(&mut file, ORIGIN)).unwrap();
        assert_eq!(checkpoint.durable_ranges(), &[0..5, 10..16, 22..32]);
        assert_eq!(ready(checkpoint.flush_written(&ORIGIN, 5..12)), Ok(16));
        assert_eq!(ready(checkpoint.flush_written(&ORIGIN, 14..22)), Ok(32));
        assert_eq!(checkpoint.durable_ranges(), std::slice::from_ref(&(0..32)));
    }

    #[test]
    fn stale_or_invalid_segments_never_reach_the_file() {
        let mut file = File::default();
        let mut checkpoint = ready(RangeCheckpoint::open(&mut file, ORIGIN)).unwrap();
        for wrong in [
            RangeOrigin {
                generation: 6,
                ..ORIGIN
            },
            RangeOrigin {
                object: "v2",
                ..ORIGIN
            },
            RangeOrigin {
                length: 31,
                ..ORIGIN
            },
        ] {
            assert_eq!(
                ready(checkpoint.flush_written(&wrong, 0..2)),
                Err(CheckpointError::WrongOrigin)
            );
        }
        for span in [4..4, Range { start: 4, end: 3 }, 31..u64::MAX] {
            assert_eq!(
                ready(checkpoint.flush_written(&ORIGIN, span)),
                Err(CheckpointError::InvalidRange)
            );
        }
        assert!(file.synced.is_empty());
        assert!(file.committed.is_none());
    }

    #[test]
    fn restart_ignores_unflushed_and_unpublished_bytes() {
        let mut file = File::default();
        let mut checkpoint = ready(RangeCheckpoint::open(&mut file, ORIGIN)).unwrap();
        assert_eq!(ready(checkpoint.flush_written(&ORIGIN, 0..8)), Ok(8));
        assert_eq!(ready(checkpoint.flush_written(&ORIGIN, 16..32)), Ok(8));
        for failure in ["sync", "publish"] {
            file.fail_sync = failure == "sync";
            file.fail_publish = failure == "publish";
            let mut checkpoint = ready(RangeCheckpoint::open(&mut file, ORIGIN)).unwrap();
            assert_eq!(
                ready(checkpoint.flush_written(&ORIGIN, 8..16)),
                Err(CheckpointError::File(failure))
            );
            assert_eq!(checkpoint.contiguous_end(), 8);
            let recovered = ready(RangeCheckpoint::open(&mut file, ORIGIN)).unwrap();
            assert_eq!(recovered.durable_ranges(), &[0..8, 16..32]);
        }
        file.fail_publish = false;
        let mut recovered = ready(RangeCheckpoint::open(&mut file, ORIGIN)).unwrap();
        assert_eq!(ready(recovered.flush_written(&ORIGIN, 8..16)), Ok(32));
    }

    #[test]
    fn cancelling_a_pending_commit_does_not_bridge_the_gap() {
        let mut file = File {
            committed: Some(StoredRanges {
                origin: ORIGIN,
                ranges: vec![0..8, 16..32],
                prefix: 8,
            }),
            pause_publish: true,
            ..File::default()
        };
        let mut checkpoint = ready(RangeCheckpoint::open(&mut file, ORIGIN)).unwrap();
        {
            let flush = pin!(checkpoint.flush_written(&ORIGIN, 8..16));
            assert!(
                flush
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
        }
        assert_eq!(checkpoint.durable_ranges(), &[0..8, 16..32]);
        assert_eq!(checkpoint.contiguous_end(), 8);
        assert_eq!(file.synced, std::slice::from_ref(&(8..16)));
        let recovered = ready(RangeCheckpoint::open(&mut file, ORIGIN)).unwrap();
        assert_eq!(recovered.durable_ranges(), &[0..8, 16..32]);
        assert_eq!(recovered.contiguous_end(), 8);
    }

    #[test]
    fn reload_normalizes_receipts_but_rejects_foreign_ranges_and_skipped_holes() {
        let mut file = File {
            committed: Some(StoredRanges {
                origin: ORIGIN,
                ranges: vec![12..19, 5..9, 0..6, 19..22],
                prefix: 9,
            }),
            ..File::default()
        };
        let recovered = ready(RangeCheckpoint::open(&mut file, ORIGIN)).unwrap();
        assert_eq!(recovered.durable_ranges(), &[0..9, 12..22]);
        let new_generation = RangeOrigin {
            generation: 8,
            ..ORIGIN
        };
        assert!(matches!(
            ready(RangeCheckpoint::open(&mut file, new_generation)),
            Err(CheckpointError::WrongOrigin)
        ));
        file.committed.as_mut().unwrap().prefix = 12;
        assert!(matches!(
            ready(RangeCheckpoint::open(&mut file, ORIGIN)),
            Err(CheckpointError::PrefixAcrossGap)
        ));
        file.committed.as_mut().unwrap().ranges.push(22..33);
        assert!(matches!(
            ready(RangeCheckpoint::open(&mut file, ORIGIN)),
            Err(CheckpointError::InvalidRange)
        ));
    }
}
