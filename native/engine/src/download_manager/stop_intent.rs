//! Intent retained while the previous writer flushes. Only retirement may act on it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Reason {
    Paused,
    Cancelled,
    PauseAfterCancel,
}

pub(super) struct StopIntent {
    reason: Reason,
    notify: bool,
    resume: bool,
}

impl StopIntent {
    pub(super) fn paused(notify: bool, resume: bool) -> Self {
        Self {
            reason: Reason::Paused,
            notify,
            resume,
        }
    }

    pub(super) fn cancelled() -> Self {
        Self {
            reason: Reason::Cancelled,
            notify: false,
            resume: false,
        }
    }

    pub(super) fn request_resume(&mut self) {
        self.resume = true;
    }

    pub(super) fn withdraw_resume(&mut self) {
        self.resume = false;
    }

    pub(super) fn pause(&mut self, notify: bool) -> bool {
        self.notify |= notify;
        if self.reason == Reason::Cancelled {
            self.park_after_cancel();
        }
        std::mem::take(&mut self.resume)
    }

    pub(super) fn park_after_cancel(&mut self) {
        self.reason = Reason::PauseAfterCancel;
    }

    pub(super) fn resume_requested(&self) -> bool {
        self.resume
    }

    pub(super) fn notify(&self) -> bool {
        self.notify
    }

    pub(super) fn should_park_failure(&self) -> bool {
        self.reason == Reason::PauseAfterCancel && !self.resume
    }

    pub(super) fn should_resume(&self, status: i32) -> bool {
        self.resume && (matches!(status, 0..=2) || (status == 4 && self.reason != Reason::Paused))
    }
}

#[cfg(test)]
mod tests {
    use super::StopIntent;

    #[test]
    fn cancellation_retry_never_reopens_a_finalized_recording() {
        let mut intent = StopIntent::cancelled();
        intent.request_resume();
        assert!(intent.should_resume(4));
        assert!(!intent.should_resume(3));
        assert!(intent.pause(true));
        assert!(intent.should_park_failure());
        assert!(!intent.pause(false));
        assert!(intent.notify());
        intent.request_resume();
        assert!(!intent.should_park_failure());
        assert!(intent.should_resume(4));
        assert!(!intent.should_resume(3));
        assert!(!StopIntent::paused(false, true).should_resume(4));
    }
}
