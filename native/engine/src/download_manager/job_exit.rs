//! In-process local seed work. A waiter can revoke a job, but only the
//! blocking worker can retire it. External processes belong to the plugin bridge.
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(super) struct JobId(u64);

#[derive(Debug)]
pub(super) enum JobError {
    Closed,
    IdExhausted,
    UnknownJob,
}

#[derive(Default)]
pub(super) struct JobRegistry {
    jobs: HashMap<JobId, CancellationToken>,
    closed: bool,
}

impl JobRegistry {
    pub(super) fn ensure_open(&self) -> Result<(), JobError> {
        if self.closed {
            return Err(JobError::Closed);
        }
        Ok(())
    }

    /// Each submission is independent, even for the same path and options.
    pub(super) fn register(&mut self) -> Result<(JobId, CancellationToken), JobError> {
        self.ensure_open()?;
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let id = NEXT
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map(JobId)
            .map_err(|_| JobError::IdExhausted)?;
        let cancel = CancellationToken::new();
        self.jobs.insert(id, cancel.clone());
        Ok((id, cancel))
    }

    /// The worker may already have exited when its waiter disappears.
    pub(super) fn revoke(&self, id: JobId) {
        if let Some(cancel) = self.jobs.get(&id) {
            cancel.cancel();
        }
    }

    pub(super) fn close(&mut self) {
        if !self.closed {
            self.closed = true;
            for cancel in self.jobs.values() {
                cancel.cancel();
            }
        }
    }

    pub(super) fn retire(&mut self, id: JobId) -> Result<(), JobError> {
        self.jobs.remove(&id).map(drop).ok_or(JobError::UnknownJob)
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.jobs.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::{JobError, JobRegistry};

    #[test]
    fn late_revocation_cannot_cancel_a_different_live_job() {
        let mut jobs = JobRegistry::default();
        let (first, revoked) = jobs.register().unwrap();
        let (other, live) = jobs.register().unwrap();
        jobs.revoke(first);
        assert!(revoked.is_cancelled());
        jobs.retire(first).unwrap();
        jobs.revoke(first);
        assert!(!live.is_cancelled());
        assert!(matches!(jobs.retire(first), Err(JobError::UnknownJob)));
        jobs.close();
        assert!(live.is_cancelled());
        assert!(!jobs.is_empty());
        assert!(matches!(jobs.register(), Err(JobError::Closed)));
        jobs.retire(other).unwrap();
        assert!(jobs.is_empty());
    }
}
