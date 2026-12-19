//! Per-task retry budgets and one outstanding wakeup, owned by the actor.
use super::retry_cycle;
#[cfg(feature = "plugins")]
use crate::db::resolver_retry::Candidate;
use crate::db::retry_cycle::{Budget, Charge};
use crate::events::{EngineEvent, EventSink};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

#[derive(Clone, Copy)]
enum Reservation {
    Approved(Charge),
    #[cfg(test)]
    Uncharged,
}

struct PendingRetry {
    queue_id: String,
    timer: Option<JoinHandle<()>>,
    reservation: Reservation,
}

impl Drop for PendingRetry {
    fn drop(&mut self) {
        // Replacement, cancellation and owner shutdown must also stop a timer
        // blocked on a full channel. A notification already sent needs a ticket check.
        if let Some(timer) = &self.timer {
            timer.abort();
        }
    }
}

#[cfg(feature = "plugins")]
struct FrozenRetry {
    candidate: Candidate,
    ticket: Option<Arc<str>>,
    expired: bool,
    cancelled: bool,
}

pub(super) struct Retries {
    // Keep the exact post-charge row through wakeup or cancellation. Only pending's
    // key identifies the timer; the budget cache is indexed by task name.
    attempts: HashMap<Arc<str>, Budget>,
    pending: HashMap<Arc<str>, PendingRetry>,
    #[cfg(feature = "plugins")]
    undecided: HashMap<String, FrozenRetry>,
    reported: u32,
    tx: mpsc::Sender<Arc<str>>,
    rx: Option<mpsc::Receiver<Arc<str>>>,
    sink: Arc<dyn EventSink>,
}

impl Retries {
    pub(super) fn new(sink: Arc<dyn EventSink>) -> Self {
        let (tx, rx) = mpsc::channel(32);
        Self {
            attempts: HashMap::new(),
            pending: HashMap::new(),
            #[cfg(feature = "plugins")]
            undecided: HashMap::new(),
            reported: 0,
            tx,
            rx: Some(rx),
            sink,
        }
    }

    pub(super) fn shutdown(&mut self) {
        self.pending.clear();
        self.attempts.clear();
        self.report_pending();
    }

    /// A manual cycle resets both budgets. Pending wakeups are managed separately.
    pub(super) fn reset_counts(&mut self, task_id: &str) {
        self.attempts.remove(task_id);
    }

    pub(super) fn block_cycle(&mut self, id: &str) {
        let budget = match self.attempts.get_mut(id) {
            Some(budget) => budget,
            None => self.attempts.entry(Arc::from(id)).or_default(),
        };
        budget.blocked = true;
        if !self.awaiting_decision(id) {
            self.cancel(id);
        }
    }

    pub(super) fn is_blocked(&self, id: &str) -> bool {
        self.attempts.get(id).is_some_and(|budget| budget.blocked)
    }

    /// Interceptor-only and alternate-route retries have no automatic attempt number.
    pub(super) fn auto_attempt(&self, task_id: &str) -> Option<u32> {
        let used = self.attempts.get(task_id)?.auto;
        (used != 0).then_some(used)
    }

    #[cfg(test)]
    pub(super) fn claim_auto(&mut self, task_id: &str, max_retries: i32) -> Option<u32> {
        let budget = self.claim(task_id, Charge::Auto, max_retries)?;
        budget.auto = budget.auto.saturating_add(1);
        Some(budget.auto)
    }

    #[cfg(all(test, feature = "plugins"))]
    pub(super) fn claim_intercept(&mut self, task_id: &str) -> bool {
        let Some(budget) = self.claim(task_id, Charge::Intercept, 0) else {
            return false;
        };
        budget.intercept += 1;
        true
    }

    #[cfg(all(test, feature = "plugins"))]
    pub(super) fn intercept_count(&self, task_id: &str) -> u32 {
        self.attempts.get(task_id).map_or(0, |used| used.intercept)
    }

    #[cfg(test)]
    fn claim(&mut self, task_id: &str, charge: Charge, max: i32) -> Option<&mut Budget> {
        if self.awaiting_decision(task_id) {
            return None;
        }
        let budget = self.attempts.entry(Arc::from(task_id)).or_default();
        retry_cycle::allows(budget, charge, max).then_some(budget)
    }

    pub(super) fn take_rx(&mut self) -> Option<mpsc::Receiver<Arc<str>>> {
        self.rx.take()
    }

    pub(super) fn install_approved(
        &mut self,
        id: &str,
        queue: String,
        delay: Duration,
        budget: Budget,
        charge: Charge,
    ) {
        if self.awaiting_decision(id) || self.is_blocked(id) {
            return;
        }
        if budget.blocked {
            self.block_cycle(id);
            return;
        }
        let ticket: Arc<str> = Arc::from(id);
        self.attempts.insert(ticket.clone(), budget);
        self.schedule(ticket, queue, delay, Reservation::Approved(charge));
    }

    #[cfg(test)]
    pub(super) fn schedule_after(&mut self, task_id: &str, queue_id: String, delay: Duration) {
        if !self.awaiting_decision(task_id) {
            self.schedule(Arc::from(task_id), queue_id, delay, Reservation::Uncharged);
        }
    }

    fn schedule(
        &mut self,
        ticket: Arc<str>,
        queue: String,
        delay: Duration,
        reservation: Reservation,
    ) {
        let timer = Self::wakeup_after(self.tx.clone(), ticket.clone(), delay);
        self.install(ticket, queue, Some(timer), reservation);
    }

    fn wakeup_after(
        tx: mpsc::Sender<Arc<str>>,
        wakeup: Arc<str>,
        delay: Duration,
    ) -> JoinHandle<()> {
        tokio::spawn(async move {
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            if tx.send(wakeup).await.is_err() {
                tracing::debug!("download-manager retry receiver closed");
            }
        })
    }

    /// Hold the wakeup in the test instead of racing a real timer.
    #[cfg(test)]
    pub(super) fn register(&mut self, task_id: &str, queue_id: String) -> Arc<str> {
        let ticket: Arc<str> = Arc::from(task_id);
        self.install(ticket.clone(), queue_id, None, Reservation::Uncharged);
        ticket
    }

    fn install(
        &mut self,
        ticket: Arc<str>,
        queue_id: String,
        timer: Option<JoinHandle<()>>,
        reservation: Reservation,
    ) {
        // HashMap::insert retains the original key on replacement. The allocation,
        // not just the task ID, identifies this particular deadline.
        self.pending.remove(ticket.as_ref());
        self.pending.insert(
            ticket,
            PendingRetry {
                queue_id,
                timer,
                reservation,
            },
        );
        self.report_pending();
    }

    pub(super) fn move_to_queue(&mut self, task_id: &str, queue: &str) {
        if let Some(retry) = self.pending.get_mut(task_id) {
            // Preserve the original deadline, attempt budget and ticket identity.
            queue.clone_into(&mut retry.queue_id);
        }
    }

    pub(super) fn cancel(&mut self, task_id: &str) {
        #[cfg(feature = "plugins")]
        if let Some(frozen) = self.undecided.get_mut(task_id) {
            frozen.cancelled = true;
        }
        if self.pending.remove(task_id).is_some() {
            self.report_pending();
        }
    }

    #[cfg(feature = "plugins")]
    pub(super) fn freeze_decision(&mut self, candidate: Candidate) -> &Candidate {
        let id = &candidate.task.task_id;
        let ticket = self
            .pending
            .get_key_value(id.as_str())
            .map(|(key, _)| key.clone());
        let frozen = self.undecided.entry(id.clone()).or_insert(FrozenRetry {
            candidate,
            ticket,
            expired: false,
            cancelled: false,
        });
        &frozen.candidate
    }

    #[cfg(feature = "plugins")]
    pub(super) fn frozen_decision(&self, task: &str) -> Option<&Candidate> {
        self.undecided.get(task).map(|frozen| &frozen.candidate)
    }

    /// Release only the original reservation. An already delivered deadline
    /// gets one normal actor check, using the same allocation and spent budget.
    #[cfg(feature = "plugins")]
    pub(super) fn finish_decision(&mut self, task: &str, retire_ticket: bool) -> Option<Candidate> {
        let frozen = self.undecided.remove(task)?;
        let same_ticket = match (&frozen.ticket, self.pending.get_key_value(task)) {
            (Some(old), Some((current, _))) => Arc::ptr_eq(old, current),
            (None, None) => true,
            _ => false,
        };
        if frozen.cancelled || !same_ticket {
            return None;
        }
        if retire_ticket {
            self.cancel(task);
        } else if frozen.expired
            && let Some(ticket) = frozen.ticket
            && let Some(retry) = self.pending.get_mut(task)
        {
            retry.timer = Some(Self::wakeup_after(self.tx.clone(), ticket, Duration::ZERO));
        }
        Some(frozen.candidate)
    }

    pub(super) fn awaiting_decision(&self, task: &str) -> bool {
        #[cfg(feature = "plugins")]
        return self.undecided.contains_key(task);
        #[cfg(not(feature = "plugins"))]
        {
            let _ = task;
            false
        }
    }

    pub(super) fn owns(&self, ticket: &Arc<str>) -> bool {
        self.pending
            .get_key_value(ticket.as_ref())
            .is_some_and(|(current, _)| Arc::ptr_eq(current, ticket))
    }

    fn take_reservation(&mut self, ticket: &Arc<str>) -> Option<Reservation> {
        if !self.owns(ticket) {
            return None;
        }
        #[cfg(feature = "plugins")]
        if let Some(frozen) = self.undecided.get_mut(ticket.as_ref()) {
            frozen.expired = true;
            return None;
        }
        let reservation = self.pending.remove(ticket.as_ref())?.reservation;
        self.report_pending();
        Some(reservation)
    }

    /// A stale row or reduced limit retires only the matching, unfrozen wakeup.
    pub(super) fn take_approved(&mut self, ticket: &Arc<str>, current: &Budget, max: i32) -> bool {
        match self.take_reservation(ticket) {
            Some(Reservation::Approved(charge)) => {
                self.attempts.get(ticket.as_ref()) == Some(current)
                    && retry_cycle::allows_wakeup(current, charge, max)
            }
            #[cfg(test)]
            Some(Reservation::Uncharged) => !self.is_blocked(ticket) && !current.blocked,
            None => false,
        }
    }

    #[cfg(test)]
    pub(super) fn consume(&mut self, ticket: &Arc<str>) -> bool {
        self.take_reservation(ticket).is_some()
    }

    fn report_pending(&mut self) {
        let count = u32::try_from(self.pending.len()).unwrap_or(u32::MAX);
        if count != self.reported {
            self.reported = count;
            self.sink.emit(EngineEvent::RetryPendingChanged { count });
        }
    }

    pub(super) fn is_pending(&self, task_id: &str) -> bool {
        self.pending.contains_key(task_id)
    }

    pub(super) fn pending_task_ids(&self) -> Vec<String> {
        self.pending.keys().map(ToString::to_string).collect()
    }

    pub(super) fn occupied_queues(&self) -> impl Iterator<Item = &String> {
        self.pending.values().map(|retry| &retry.queue_id)
    }

    pub(super) fn pending_in_queue(&self, queue_id: &str) -> impl Iterator<Item = &str> {
        self.pending
            .iter()
            .filter_map(move |(id, retry)| (retry.queue_id == queue_id).then_some(id.as_ref()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use tokio::time::timeout;

    #[derive(Default)]
    struct Counts(Mutex<Vec<u32>>);

    impl EventSink for Counts {
        fn emit(&self, event: EngineEvent) {
            if let EngineEvent::RetryPendingChanged { count } = event {
                self.0.lock().expect("counts").push(count);
            }
        }
    }

    async fn receive(rx: &mut mpsc::Receiver<Arc<str>>) -> Arc<str> {
        timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("timer fires")
            .expect("retry channel open")
    }

    #[tokio::test]
    async fn approved_wakeup_checks_the_entire_post_charge_row() {
        let mut retries = Retries::new(Arc::new(crate::NoopSink));
        let mut rx = retries.take_rx().expect("retry receiver");
        let approved = Budget {
            cycle: "old".into(),
            auto: 1,
            ..Budget::default()
        };
        let changes: [fn(&mut Budget); 9] = [
            |row| row.cycle = "next".into(),
            |row| row.auto += 1,
            |row| row.intercept += 1,
            |row| row.routes = 1,
            |row| row.blocked = true,
            |row| row.recording = true,
            |row| row.revision += 1,
            |row| row.failure += 1,
            |row| row.request += 1,
        ];
        for change in changes {
            retries.install_approved(
                "a",
                String::new(),
                Duration::ZERO,
                approved.clone(),
                Charge::Auto,
            );
            let ticket = receive(&mut rx).await;
            let mut current = approved.clone();
            change(&mut current);
            assert!(!retries.take_approved(&ticket, &current, -1), "{current:?}");
            assert!(!retries.is_pending("a"));
            assert!(!retries.take_approved(&ticket, &approved, -1));
            assert_eq!(retries.auto_attempt("a"), Some(1));
        }
    }

    #[tokio::test]
    async fn only_the_owned_approved_ticket_can_spend_the_final_attempt() {
        let mut retries = Retries::new(Arc::new(crate::NoopSink));
        let mut rx = retries.take_rx().expect("retry receiver");
        let mut row = Budget {
            auto: 1,
            ..Budget::default()
        };
        retries.install_approved("a", "old".into(), Duration::ZERO, row.clone(), Charge::Auto);
        let old = receive(&mut rx).await;
        row.auto = 2;
        retries.install_approved("a", "new".into(), Duration::ZERO, row.clone(), Charge::Auto);
        let current = receive(&mut rx).await;
        assert!(!retries.owns(&old));
        assert!(!retries.take_approved(&old, &row, -1));
        assert!(retries.owns(&current));
        retries.move_to_queue("a", "moved");
        assert!(retries.pending_in_queue("moved").eq(["a"]));
        assert!(retries.take_approved(&current, &row, 2));
        assert!(!retries.take_approved(&current, &row, 2));
        assert_eq!(retries.auto_attempt("a"), Some(2));
    }

    #[tokio::test]
    async fn reduced_limit_revokes_the_charged_attempt_but_not_an_independent_route() {
        let mut retries = Retries::new(Arc::new(crate::NoopSink));
        let mut rx = retries.take_rx().expect("retry receiver");
        let mut row = Budget {
            auto: 2,
            ..Budget::default()
        };
        retries.install_approved(
            "a",
            String::new(),
            Duration::ZERO,
            row.clone(),
            Charge::Auto,
        );
        let ticket = receive(&mut rx).await;
        assert!(!retries.take_approved(&ticket, &row, 1));
        assert!(!retries.take_approved(&ticket, &row, -1));
        row.routes = 3;
        retries.install_approved(
            "a",
            String::new(),
            Duration::ZERO,
            row.clone(),
            Charge::Route(3),
        );
        let route = receive(&mut rx).await;
        assert!(retries.take_approved(&route, &row, 0));
        assert_eq!(retries.auto_attempt("a"), Some(2));
    }

    #[tokio::test]
    async fn a_failed_budget_read_blocks_even_a_later_readable_route_until_manual_reset() {
        let mut retries = Retries::new(Arc::new(crate::NoopSink));
        let mut rx = retries.take_rx().expect("retry receiver");
        let row = Budget {
            routes: 3,
            ..Budget::default()
        };
        let install = |retries: &mut Retries| {
            retries.install_approved(
                "a",
                String::new(),
                Duration::ZERO,
                row.clone(),
                Charge::Route(3),
            );
        };
        install(&mut retries);
        let old = receive(&mut rx).await;
        retries.block_cycle("a");
        assert!(!retries.take_approved(&old, &row, -1));
        install(&mut retries);
        assert!(retries.is_blocked("a"));
        assert!(!retries.is_pending("a"));
        retries.reset_counts("a");
        assert!(!retries.is_blocked("a"));
        install(&mut retries);
        let fresh = receive(&mut rx).await;
        assert!(retries.take_approved(&fresh, &row, 0));
    }

    #[test]
    fn automatic_wakeups_and_revocation_do_not_refund_the_cycle() {
        let mut retries = Retries::new(Arc::new(crate::NoopSink));
        assert_eq!(retries.claim_auto("a", 0), None);
        assert_eq!(retries.auto_attempt("a"), None);
        assert_eq!(retries.claim_auto("a", 2), Some(1));
        let first = retries.register("a", String::new());
        assert!(retries.consume(&first));
        assert_eq!(retries.claim_auto("a", 2), Some(2));
        let second = retries.register("a", String::new());
        retries.cancel("a");
        assert!(!retries.consume(&second));
        assert_eq!(retries.claim_auto("a", 2), None);
        assert_eq!(retries.auto_attempt("a"), Some(2));
        assert_eq!(retries.claim_auto("b", 1), Some(1));
        retries.reset_counts("a");
        assert_eq!(retries.claim_auto("a", 1), Some(1));
        assert_eq!(retries.claim_auto("b", 1), None);
    }

    #[test]
    fn unlimited_attempts_saturate_and_still_respect_a_new_finite_limit() {
        let mut retries = Retries::new(Arc::new(crate::NoopSink));
        retries.attempts.entry("a".into()).or_default().auto = u32::MAX - 1;
        assert_eq!(retries.claim_auto("a", -1), Some(u32::MAX));
        assert_eq!(retries.claim_auto("a", -1), Some(u32::MAX));
        assert_eq!(retries.claim_auto("a", i32::MAX), None);
        assert_eq!(retries.auto_attempt("a"), Some(u32::MAX));
    }

    #[cfg(feature = "plugins")]
    #[test]
    fn manual_cycle_renews_both_independent_budgets() {
        let mut retries = Retries::new(Arc::new(crate::NoopSink));
        for _ in 0..super::super::INTERCEPT_RETRY_LIMIT {
            assert!(retries.claim_intercept("a"));
        }
        assert_eq!(retries.auto_attempt("a"), None);
        assert_eq!(retries.claim_auto("a", 1), Some(1));
        assert!(!retries.claim_intercept("a"));
        assert_eq!(retries.claim_auto("a", 1), None);
        retries.reset_counts("a");
        assert!(retries.claim_intercept("a"));
        assert_eq!(retries.claim_auto("a", 1), Some(1));
    }

    #[tokio::test]
    async fn delivered_wakeup_cannot_redeem_a_replacement_or_fire_twice() {
        let sink = Arc::new(Counts::default());
        let mut retries = Retries::new(sink.clone());
        let mut rx = retries.take_rx().expect("retry receiver");
        retries.schedule_after("t", "old".into(), Duration::ZERO);
        let old = receive(&mut rx).await;
        let current = retries.register("t", "new".into());
        assert!(!retries.consume(&old));
        assert!(retries.pending_in_queue("old").next().is_none());
        assert!(retries.pending_in_queue("new").eq(["t"]));
        assert!(retries.consume(&current));
        assert!(!retries.consume(&current));
        assert!(retries.occupied_queues().next().is_none());
        assert_eq!(*sink.0.lock().expect("counts"), [1, 0]);
    }

    #[tokio::test]
    async fn replaced_cancelled_and_dropped_timers_release_the_channel() {
        let mut retries = Retries::new(Arc::new(crate::NoopSink));
        let mut rx = retries.take_rx().expect("retry receiver");
        let later = Duration::from_secs(3600);
        retries.schedule_after("t", "a".into(), later);
        retries.schedule_after("t", "b".into(), later);
        retries.cancel("t");
        retries.schedule_after("u", "b".into(), later);
        drop(retries);
        // Any detached sleeper would keep its sender alive until the deadline.
        assert!(
            timeout(Duration::from_secs(1), rx.recv())
                .await
                .expect("all timers stopped")
                .is_none()
        );
    }
}
