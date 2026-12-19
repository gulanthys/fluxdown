//! Owned by the seeding actor. Capture a cut under event order before loading
//! raw rows, and check it again at publication. No borrow spans storage I/O.

use std::borrow::Borrow;
use std::collections::{HashMap, VecDeque};
use std::hash::Hash;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct SeedTotals {
    pub(crate) bytes: u64,
    pub(crate) seconds: u64,
}

impl SeedTotals {
    fn advance(self, bytes: u64, seconds: u64) -> Result<Self, SeedError> {
        let bytes = self.bytes.checked_add(bytes).ok_or(SeedError::Overflow)?;
        let seconds = self.seconds.max(seconds);
        if bytes > i64::MAX as u64 || seconds > i64::MAX as u64 {
            return Err(SeedError::Overflow);
        }
        Ok(Self { bytes, seconds })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct SeedCut {
    epoch: u128,
    revision: u64,
}

impl SeedCut {
    fn next(self) -> Result<Self, SeedError> {
        Ok(Self {
            epoch: self.epoch,
            revision: self.revision.checked_add(1).ok_or(SeedError::Overflow)?,
        })
    }
}

/// Issued once per attachment, including when a task is retired and re-added.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct SeedSource(SeedCut);

impl SeedSource {
    /// Stable coordinates for storage's operation/member journal.
    pub(crate) fn journal_key(self) -> (u128, u64) {
        (self.0.epoch, self.0.revision)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct SeedMember {
    pub(crate) source: SeedSource,
    pub(crate) operation: u64,
    // A session watermark covers all preceding attachments of this task.
    cumulative: bool,
}

/// Only the DB's session, task and absolute sampled bytes identify a write.
/// The cut fences local ownership; it is never sent as a storage operation.
pub(crate) struct UploadBatch {
    cut: SeedCut,
    marks: Vec<(String, i64)>,
}

impl UploadBatch {
    pub(crate) fn marks(&self) -> &[(String, i64)] {
        &self.marks
    }

    pub(crate) fn window(&self, range: std::ops::Range<usize>) -> Self {
        Self {
            cut: self.cut,
            marks: self.marks[range].to_vec(),
        }
    }
}

/// Storage must condition the write on `before` and journal the member and
/// resulting row together. Only `begin` issues a write; lookup gets just its key.
#[derive(Debug, Eq, PartialEq)]
pub(crate) struct SeedWrite<K> {
    pub(crate) task: K,
    pub(crate) member: SeedMember,
    pub(crate) before: SeedTotals,
    pub(crate) after: SeedTotals,
}

pub(crate) enum SeedReceipt {
    Committed(SeedTotals),
    Rejected,
    Unknown,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SeedError {
    StaleCut,
    StaleSource,
    StaleSample,
    Replay,
    Unsettled,
    NothingDue,
    RowMismatch,
    Unknown,
    Rejected,
    Overflow,
}

struct Live {
    source: SeedSource,
    sequence: u64,
    counter: u64,
}

/// A source owns one interval ending at an absolute task high-water mark.
/// The last interval is live only while its source is attached. Detach never
/// copies a debt, even if a write for part of that interval is in flight.
struct Interval {
    source: SeedSource,
    end: SeedTotals,
}

struct Account {
    raw: SeedTotals,
    live: Option<Live>,
    unpaid: VecDeque<Interval>,
    pending: Option<(SeedMember, SeedTotals)>,
    last_operation: Option<u64>,
    opened: SeedSource,
    // Last known DB total *before* an uncertain write. A raw read after
    // losing its reply may already include that prefix.
    confirmed_total: Option<i64>,
}

impl Account {
    fn visible(&self) -> SeedTotals {
        self.unpaid.back().map_or(self.raw, |interval| interval.end)
    }

    fn record_sample(
        &mut self,
        cut: &mut SeedCut,
        reading: Live,
        delta: u64,
        total_seconds: u64,
    ) -> Result<SeedTotals, SeedError> {
        let prior = self.visible();
        let end = prior.advance(delta, total_seconds)?;
        if end != prior {
            *cut = cut.next()?;
            let source = reading.source;
            match self.unpaid.back_mut() {
                Some(last) if last.source == source => last.end = end,
                _ => self.unpaid.push_back(Interval { source, end }),
            }
        }
        self.live = Some(reading);
        Ok(end)
    }

    fn pay(&mut self, end: SeedTotals) {
        // An interval can grow while SQL runs. Only move the lower bound
        // through the submitted prefix, never through the latest reading.
        self.raw = end;
        while self
            .unpaid
            .front()
            .is_some_and(|due| due.end.bytes <= end.bytes && due.end.seconds <= end.seconds)
        {
            self.unpaid.pop_front();
        }
    }

    fn check_raw(&self, raw: SeedTotals) -> Result<(), SeedError> {
        // A read may already include the frozen prefix after a lost reply.
        // It is not a receipt: neither rebase nor retire anything on this path.
        if raw == self.raw || self.pending.is_some_and(|(_, end)| raw == end) {
            Ok(())
        } else {
            Err(SeedError::RowMismatch)
        }
    }
}

pub(crate) struct SeedBalances<K> {
    cut: SeedCut,
    accounts: HashMap<K, Account>,
}

impl<K: Eq + Hash> SeedBalances<K> {
    /// `epoch` identifies this owner and must not be reused across restarts.
    pub(crate) fn new(epoch: u128) -> Self {
        Self {
            cut: SeedCut { epoch, revision: 0 },
            accounts: HashMap::new(),
        }
    }

    pub(crate) fn cut(&self) -> SeedCut {
        self.cut
    }

    pub(crate) fn validate(&self, cut: SeedCut) -> Result<(), SeedError> {
        if cut != self.cut {
            return Err(SeedError::StaleCut);
        }
        Ok(())
    }

    /// Whole tables, point events and limit checks all read this same view.
    /// Live events must additionally supply the originating session capability.
    pub(crate) fn project<Q: Eq + Hash + ?Sized>(
        &self,
        cut: SeedCut,
        task: &Q,
        raw: SeedTotals,
        source: Option<SeedSource>,
    ) -> Result<SeedTotals, SeedError>
    where
        K: Borrow<Q>,
    {
        self.validate(cut)?;
        let account = self.accounts.get(task);
        if let Some(source) = source
            && account.and_then(|a| a.live.as_ref()).map(|l| l.source) != Some(source)
        {
            return Err(SeedError::StaleSource);
        }
        let Some(account) = account else {
            return raw.advance(0, 0);
        };
        account.check_raw(raw)?;
        Ok(account.visible())
    }

    /// The initial counter is the reporter's sealed reading for a reused
    /// handle, or the explicit baseline of a new handle, not an upload delta.
    pub(crate) fn attach(
        &mut self,
        task: K,
        raw: SeedTotals,
        counter: u64,
    ) -> Result<SeedSource, SeedError> {
        let source = SeedSource(self.cut.next()?);
        let raw = raw.advance(0, 0)?;
        let account = self.accounts.entry(task).or_insert_with(|| Account {
            raw,
            live: None,
            unpaid: VecDeque::new(),
            pending: None,
            last_operation: None,
            opened: source,
            confirmed_total: None,
        });
        account.check_raw(raw)?;
        if account.live.is_some() {
            return Err(SeedError::Unsettled);
        }
        account.live = Some(Live {
            source,
            sequence: 0,
            counter,
        });
        self.cut = source.0;
        Ok(source)
    }

    /// Sequence numbers start at one. A counter reset requires a new source.
    pub(crate) fn sample<Q: Eq + Hash + ?Sized>(
        &mut self,
        task: &Q,
        source: SeedSource,
        sequence: u64,
        counter: u64,
        total_seconds: u64,
    ) -> Result<SeedTotals, SeedError>
    where
        K: Borrow<Q>,
    {
        let account = self.accounts.get_mut(task).ok_or(SeedError::StaleSource)?;
        let live = account
            .live
            .as_ref()
            .filter(|l| l.source == source)
            .ok_or(SeedError::StaleSource)?;
        if sequence <= live.sequence || counter < live.counter {
            return Err(SeedError::StaleSample);
        }
        account.record_sample(
            &mut self.cut,
            Live {
                source,
                sequence,
                counter,
            },
            counter - live.counter,
            total_seconds,
        )
    }

    /// Call after sealing the final sample. A pause requiring a flush can
    /// instead keep its source attached until the matching receipt arrives.
    pub(crate) fn detach<Q: Eq + Hash + ?Sized>(
        &mut self,
        task: &Q,
        source: SeedSource,
    ) -> Result<(), SeedError>
    where
        K: Borrow<Q>,
    {
        let account = self.accounts.get_mut(task).ok_or(SeedError::StaleSource)?;
        if account.live.as_ref().map(|live| live.source) != Some(source) {
            return Err(SeedError::StaleSource);
        }
        self.cut = self.cut.next()?;
        account.live = None;
        Ok(())
    }

    pub(crate) fn oldest_due(&self, task: &K) -> Option<SeedSource> {
        Some(self.accounts.get(task)?.unpaid.front()?.source)
    }

    pub(crate) fn pending(&self, task: &K) -> Option<SeedMember> {
        Some(self.accounts.get(task)?.pending?.0)
    }

    /// A conditional journal member freezes just its source. The cumulative
    /// DB protocol can also resubmit or extend an unacknowledged watermark;
    /// the new write includes the entire earlier prefix, not a second delta.
    pub(crate) fn begin(&mut self, task: K, member: SeedMember) -> Result<SeedWrite<K>, SeedError> {
        let account = self.accounts.get_mut(&task).ok_or(SeedError::StaleSource)?;
        let due = account.unpaid.front().ok_or(SeedError::NothingDue)?;
        if due.source != member.source {
            return Err(SeedError::StaleSource);
        }
        let end = if member.cumulative {
            let end = account.visible();
            if member.operation != end.bytes {
                return Err(SeedError::RowMismatch);
            }
            if account.pending == Some((member, end)) {
                return Ok(SeedWrite {
                    task,
                    member,
                    before: account.raw,
                    after: end,
                });
            }
            end
        } else {
            due.end
        };
        if account
            .last_operation
            .is_some_and(|last| member.operation <= last)
        {
            return Err(SeedError::Replay);
        }
        if let Some((old, _)) = account.pending
            && !(member.cumulative && old.cumulative)
        {
            return Err(SeedError::Unsettled);
        }
        self.cut = self.cut.next()?;
        account.last_operation = Some(member.operation);
        account.pending = Some((member, end));
        Ok(SeedWrite {
            task,
            member,
            before: account.raw,
            after: end,
        })
    }

    pub(crate) fn resolve(
        &mut self,
        task: &K,
        member: SeedMember,
        receipt: SeedReceipt,
    ) -> Result<(), SeedError> {
        let account = self.accounts.get_mut(task).ok_or(SeedError::StaleSource)?;
        let (key, end) = account.pending.ok_or(SeedError::Replay)?;
        if key != member {
            return Err(SeedError::Replay);
        }
        match receipt {
            SeedReceipt::Unknown => return Err(SeedError::Unknown),
            SeedReceipt::Committed(row) if row != end => return Err(SeedError::RowMismatch),
            SeedReceipt::Rejected => {
                self.cut = self.cut.next()?;
                account.pending = None;
                return Err(SeedError::Rejected);
            }
            SeedReceipt::Committed(_) => {}
        }
        self.cut = self.cut.next()?;
        account.pay(end);
        account.pending = None;
        Ok(())
    }

    /// Attaching a librqbit handle does not change the DB's session watermark.
    pub(crate) fn activate(&mut self, task: K, baseline: i64) -> Result<SeedSource, SeedError> {
        let raw = self
            .accounts
            .get(&task)
            .map_or(SeedTotals::default(), |a| a.raw);
        self.attach(task, raw, baseline.max(0) as u64)
    }

    /// Terminal publication invalidates even a snapshot with no seed rows.
    #[cfg(test)]
    pub(crate) fn retire<Q: Eq + Hash + ?Sized>(&mut self, task: &Q) -> Result<(), SeedError>
    where
        K: Borrow<Q>,
    {
        if self
            .accounts
            .get(task)
            .is_some_and(|a| a.live.is_some() || !a.unpaid.is_empty())
        {
            return Err(SeedError::Unsettled);
        }
        self.cut = self.cut.next()?;
        self.accounts.remove(task);
        Ok(())
    }
}

impl SeedBalances<String> {
    pub(crate) fn deactivate(&mut self, task: &str) -> Result<(), SeedError> {
        // A confirmed deletion may already have retired this attachment.
        if let Some(account) = self.accounts.get(task)
            && let Some(live) = &account.live
        {
            // Detach already invalidates every earlier cut. Prune an empty
            // account in that same transition, with no fallible second step.
            let empty = account.raw.bytes == 0 && account.unpaid.is_empty();
            self.detach(task, live.source)?;
            if empty {
                self.accounts.remove(task);
            }
        }
        Ok(())
    }

    pub(crate) fn observe(&mut self, task: &str, counter: u64) -> Result<i64, SeedError> {
        let account = self.accounts.get_mut(task).ok_or(SeedError::StaleSource)?;
        let live = account.live.as_ref().ok_or(SeedError::StaleSource)?;
        if counter < live.counter {
            // Stage detach and reattach with the first reading from zero.
            // A failed sample must not change the source or its baseline.
            let mut next = self.cut.next()?.next()?;
            let reset = Live {
                source: SeedSource(next),
                sequence: 1,
                counter,
            };
            account.record_sample(&mut next, reset, counter, 0)?;
            self.cut = next;
            return Ok(counter as i64);
        }
        let source = live.source;
        let sequence = live.sequence.checked_add(1).ok_or(SeedError::Overflow)?;
        let delta = counter - live.counter;
        self.sample(task, source, sequence, counter, 0)?;
        Ok(delta as i64)
    }

    /// Pin the base before issuing a write. A later read after an uncertain
    /// commit cannot be used as both a new base and a reason to keep the debt.
    pub(crate) fn row_base(&mut self, task: &str, raw: i64) -> Option<i64> {
        let account = self.accounts.get_mut(task)?;
        if account.pending.is_none() {
            account.confirmed_total = Some(raw);
        }
        account.confirmed_total
    }

    pub(crate) fn uploaded(&self, task: &str) -> Result<Option<i64>, SeedError> {
        let Some(account) = self.accounts.get(task) else {
            return Ok(None);
        };
        let Some(base) = account.confirmed_total else {
            return Ok(None);
        };
        let source = account.live.as_ref().map(|live| live.source);
        let end = self.project(self.cut(), task, account.raw, source)?;
        base.checked_add_unsigned(end.bytes - account.raw.bytes)
            .map(Some)
            .ok_or(SeedError::Overflow)
    }

    pub(crate) fn detached_without_base(&self) -> impl Iterator<Item = &String> {
        self.accounts.iter().filter_map(|(id, a)| {
            (a.live.is_none() && a.confirmed_total.is_none() && !a.unpaid.is_empty()).then_some(id)
        })
    }

    pub(crate) fn pending_uploads(&mut self) -> Result<UploadBatch, SeedError> {
        let mut marks: Vec<_> = self
            .accounts
            .iter()
            .filter(|(_, a)| !a.unpaid.is_empty())
            .map(|(id, a)| (id.clone(), a.visible().bytes as i64))
            .collect();
        // Account IDs are unique, so each retry has the same window order.
        marks.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        self.freeze_uploads(marks)
    }

    pub(crate) fn pending_for(&mut self, task: &str) -> Result<UploadBatch, SeedError> {
        let marks = match self.accounts.get(task) {
            Some(account) if !account.unpaid.is_empty() => {
                vec![(task.to_owned(), account.visible().bytes as i64)]
            }
            _ => Vec::new(),
        };
        self.freeze_uploads(marks)
    }

    fn freeze_uploads(&mut self, mut marks: Vec<(String, i64)>) -> Result<UploadBatch, SeedError> {
        for (id, sampled) in &mut marks {
            let source = self.oldest_due(id).ok_or(SeedError::NothingDue)?;
            let write = self.begin(
                std::mem::take(id),
                SeedMember {
                    source,
                    operation: *sampled as u64,
                    cumulative: true,
                },
            )?;
            *id = write.task;
        }
        Ok(UploadBatch {
            cut: self.cut(),
            marks,
        })
    }

    pub(crate) fn finish(
        &mut self,
        batch: &UploadBatch,
        result: Option<&[(String, i64)]>,
    ) -> Result<bool, SeedError> {
        if batch.cut.epoch != self.cut.epoch {
            return Err(SeedError::StaleCut);
        }
        let mut current = batch.cut == self.cut;
        // The transaction returns one total per existing row in mark order.
        let mut totals = result.unwrap_or_default().iter().peekable();
        for (task, sampled) in batch.marks() {
            let receipt = totals.next_if(|(id, _)| id == task);
            let Some(account) = self.accounts.get(task) else {
                continue;
            };
            if account.opened.journal_key().1 > batch.cut.revision
                || *sampled as u64 <= account.raw.bytes
            {
                continue;
            }
            let Some(member) = self.pending(task) else {
                continue;
            };
            let end = SeedTotals {
                bytes: *sampled as u64,
                seconds: 0,
            };
            if member.operation > end.bytes {
                // An earlier submitted prefix completed after a larger one
                // was frozen. Pay only the earlier prefix; the larger member
                // remains retryable, even across a change of source.
                if let Some((_, total)) = receipt {
                    // A replay can return the DB total for the larger write.
                    // Only a proven prefix total can be the base for its tail.
                    if !account.confirmed_total.is_some_and(|base| {
                        base.checked_add_unsigned(end.bytes - account.raw.bytes) == Some(*total)
                    }) {
                        continue;
                    }
                    self.cut = self.cut.next()?;
                    let account = self.accounts.get_mut(task).ok_or(SeedError::StaleSource)?;
                    account.pay(end);
                    account.confirmed_total = Some(*total);
                    let due = account.unpaid.front().ok_or(SeedError::NothingDue)?;
                    if let Some((newer, _)) = &mut account.pending {
                        newer.source = due.source;
                    }
                }
                continue;
            }
            if member.operation != end.bytes {
                return Err(SeedError::Replay);
            }
            let outcome = match (result, receipt) {
                (None, _) => SeedReceipt::Unknown,
                (Some(_), None) => SeedReceipt::Rejected,
                (Some(_), Some(_)) => SeedReceipt::Committed(end),
            };
            match self.resolve(task, member, outcome) {
                Err(SeedError::Unknown) => continue,
                Err(SeedError::Rejected) => {
                    // A successful transaction omitted this task: its row is
                    // gone. Never charge its prefix to a future task of this ID.
                    self.accounts.remove(task);
                    current = false;
                }
                Err(error) => return Err(error),
                Ok(()) => {
                    let (_, total) = receipt.ok_or(SeedError::RowMismatch)?;
                    self.accounts
                        .get_mut(task)
                        .ok_or(SeedError::StaleSource)?
                        .confirmed_total = Some(*total);
                }
            }
        }
        Ok(current)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn totals(bytes: u64, seconds: u64) -> SeedTotals {
        SeedTotals { bytes, seconds }
    }
    fn member(source: SeedSource, operation: u64) -> SeedMember {
        SeedMember {
            source,
            operation,
            cumulative: false,
        }
    }

    #[test]
    fn session_watermarks_survive_reset_handoff_and_missing_reply() {
        let mut book = SeedBalances::new(81);
        let task = "t".to_owned();
        book.activate(task.clone(), 400).unwrap();
        assert_eq!(book.observe(&task, 400), Ok(0));
        assert!(book.pending_uploads().unwrap().marks().is_empty());
        assert_eq!(book.row_base(&task, 700), Some(700));
        assert_eq!(book.observe(&task, 420), Ok(20));
        let first = book.pending_uploads().unwrap();
        assert_eq!(first.marks(), &[(task.clone(), 20)]);
        assert_eq!(book.finish(&first, None), Ok(true));
        assert_eq!(book.row_base(&task, 720), Some(700));
        let retry = book.pending_uploads().unwrap();
        assert_eq!(retry.marks(), first.marks());
        assert_eq!(book.observe(&task, 3), Ok(3));
        book.deactivate(&task).unwrap();
        book.activate(task.clone(), 0).unwrap();
        assert_eq!(book.observe(&task, 5), Ok(5));
        let totals = [(task.clone(), 720)];
        assert_eq!(book.finish(&retry, Some(&totals)), Ok(false));
        assert_eq!(book.finish(&first, Some(&totals)), Ok(false));
        assert_eq!(book.uploaded(&task), Ok(Some(728)));
        let tail = book.pending_uploads().unwrap();
        assert_eq!(tail.marks(), &[(task.clone(), 28)]);
        assert_eq!(book.finish(&tail, Some(&[(task.clone(), 728)])), Ok(true));
        assert_eq!(book.uploaded(&task), Ok(Some(728)));
        assert!(book.pending_uploads().unwrap().marks().is_empty());
    }

    #[test]
    fn overflowing_readings_leave_the_counter_and_debt_retryable() {
        let mut book = SeedBalances::new(85);
        let source = book.activate("a".into(), 0).unwrap();
        let max = i64::MAX as u64;
        assert_eq!(book.observe("a", u64::MAX), Err(SeedError::Overflow));
        assert_eq!(book.observe("a", max - 1), Ok(i64::MAX - 1));
        let cut = book.cut();
        assert_eq!(book.observe("a", max + 1), Err(SeedError::Overflow));
        assert_eq!(book.observe("a", 2), Err(SeedError::Overflow));
        assert_eq!(
            book.project(cut, "a", totals(0, 0), Some(source)),
            Ok(totals(max - 1, 0))
        );
        assert_eq!(book.observe("a", max), Ok(1));
        assert_eq!(book.row_base("a", 1), Some(1));
        assert_eq!(book.uploaded("a"), Err(SeedError::Overflow));
        assert_eq!(book.row_base("a", 0), Some(0));
        assert_eq!(book.uploaded("a"), Ok(Some(i64::MAX)));
        let batch = book.pending_for("a").unwrap();
        assert_eq!(batch.marks(), &[("a".into(), i64::MAX)]);
        assert_eq!(book.observe("a", 1), Err(SeedError::Overflow));
        assert_eq!(book.finish(&batch, Some(batch.marks())), Ok(true));
        assert!(book.pending_for("a").unwrap().marks().is_empty());
    }

    #[test]
    fn counter_reset_cannot_partially_detach_at_the_revision_limit() {
        let mut book = SeedBalances::new(86);
        let source = book.activate("a".into(), 10).unwrap();
        book.cut.revision = u64::MAX - 2;
        let cut = book.cut();
        assert_eq!(book.observe("a", 2), Err(SeedError::Overflow));
        assert_eq!(
            book.project(cut, "a", totals(0, 0), Some(source)),
            Ok(totals(0, 0))
        );
        assert_eq!(book.observe("a", 11), Ok(1));
    }

    #[test]
    fn pause_and_window_receipts_only_settle_their_selected_tasks() {
        let mut book = SeedBalances::new(87);
        for (id, bytes) in [("z", 3), ("a", 1), ("m", 2)] {
            book.activate(id.into(), 0).unwrap();
            book.observe(id, bytes).unwrap();
        }
        assert!(book.pending_for("missing").unwrap().marks().is_empty());
        let pause = book.pending_for("m").unwrap();
        assert_eq!(pause.marks(), &[("m".into(), 2)]);
        assert_eq!(book.row_base("z", 100), Some(100));
        assert_eq!(book.finish(&pause, Some(&[("m".into(), 22)])), Ok(true));
        assert_eq!(book.uploaded("m"), Ok(Some(22)));
        let batch = book.pending_uploads().unwrap();
        assert_eq!(batch.marks(), &[("a".into(), 1), ("z".into(), 3)]);
        let last = batch.window(1..2);
        assert_eq!(book.finish(&last, Some(&[("z".into(), 103)])), Ok(true));
        assert_eq!(book.uploaded("z"), Ok(Some(103)));
        let first = batch.window(0..1);
        assert_eq!(book.finish(&first, None), Ok(false));
        assert_eq!(book.pending_uploads().unwrap().marks(), &[("a".into(), 1)]);
    }

    #[test]
    fn delayed_prefix_replay_must_not_double_count_a_reattached_tail() {
        let mut book = SeedBalances::new(88);
        book.activate("a".into(), 0).unwrap();
        assert_eq!(book.row_base("a", 100), Some(100));
        book.observe("a", 10).unwrap();
        let first = book.pending_for("a").unwrap();
        assert_eq!(book.finish(&first, None), Ok(true));
        book.deactivate("a").unwrap();
        book.activate("a".into(), 40).unwrap();
        assert_eq!(book.row_base("a", 110), Some(100));
        assert_eq!(book.observe("a", 45), Ok(5));
        let retry = book.pending_for("a").unwrap();
        assert_eq!(retry.marks(), &[("a".into(), 15)]);
        assert_eq!(book.finish(&retry, None), Ok(true));
        let committed = [("a".into(), 115)];
        assert_eq!(book.finish(&first, Some(&committed)), Ok(false));
        assert_eq!(book.uploaded("a"), Ok(Some(115)));
        assert_eq!(book.observe("a", 47), Ok(2));
        assert_eq!(book.finish(&retry, Some(&committed)), Ok(false));
        assert_eq!(book.uploaded("a"), Ok(Some(117)));
        assert_eq!(book.pending_for("a").unwrap().marks(), &[("a".into(), 17)]);
    }

    #[test]
    fn detaching_at_the_revision_boundary_is_atomic() {
        let mut book = SeedBalances::new(83);
        book.activate("idle".into(), 0).unwrap();
        book.activate("busy".into(), 0).unwrap();
        book.observe("busy", 7).unwrap();
        book.cut.revision = u64::MAX - 1;
        assert_eq!(book.deactivate("idle"), Ok(()));
        assert_eq!(book.observe("idle", 0), Err(SeedError::StaleSource));
        assert_eq!(book.deactivate("busy"), Err(SeedError::Overflow));
        assert_eq!(book.observe("busy", 7), Ok(0));
        assert_eq!(book.row_base("busy", 100), Some(100));
        assert_eq!(book.uploaded("busy"), Ok(Some(107)));
    }

    #[test]
    fn overlapping_absolute_writes_settle_only_their_own_prefix() {
        let mut book = SeedBalances::new(84);
        book.activate("a".into(), 0).unwrap();
        assert_eq!(book.row_base("a", 100), Some(100));
        book.observe("a", 10).unwrap();
        let first = book.pending_uploads().unwrap();
        book.observe("a", 2).unwrap();
        let later = book.pending_uploads().unwrap();
        assert_eq!(book.finish(&first, Some(&[("a".into(), 110)])), Ok(false));
        assert_eq!(book.uploaded("a"), Ok(Some(112)));
        assert_eq!(book.finish(&later, None), Ok(false));
        assert_eq!(book.row_base("a", 112), Some(110));
        let retry = book.pending_uploads().unwrap();
        assert_eq!(retry.marks(), &[("a".into(), 12)]);
        assert_eq!(book.finish(&retry, Some(&[("a".into(), 112)])), Ok(true));
        assert_eq!(book.finish(&first, Some(&[("a".into(), 110)])), Ok(false));
        assert!(book.pending_uploads().unwrap().marks().is_empty());
        assert_eq!(book.uploaded("a"), Ok(Some(112)));
    }

    #[test]
    fn deleted_rows_and_replayed_acknowledgements_cannot_pay_new_accounts() {
        let mut book = SeedBalances::new(82);
        book.activate("a".into(), 0).unwrap();
        book.observe("a", 7).unwrap();
        let old = book.pending_uploads().unwrap();
        book.finish(&old, Some(&[])).unwrap();
        assert!(book.pending_uploads().unwrap().marks().is_empty());
        book.activate("a".into(), 0).unwrap();
        book.observe("a", 7).unwrap();
        let current = book.pending_uploads().unwrap();
        let totals = [("a".to_owned(), 7)];
        assert_eq!(book.finish(&old, Some(&totals)), Ok(false));
        assert_eq!(book.pending_uploads().unwrap().marks(), current.marks());
        assert_eq!(book.finish(&current, Some(&totals)), Ok(true));
        assert!(book.pending_uploads().unwrap().marks().is_empty());
    }
    #[test]
    fn refusal_then_handoff_and_lost_reply_preserve_one_visible_balance() {
        let mut book = SeedBalances::new(1);
        let raw = totals(100, 40);
        let old = book.attach(1, raw, 500).unwrap();
        let first = book.sample(&1, old, 1, 529, 46).unwrap();
        assert_eq!(first, totals(129, 46));
        let rejected = book.begin(1, member(old, 8)).unwrap();
        assert_eq!(
            book.resolve(&1, rejected.member, SeedReceipt::Rejected),
            Err(SeedError::Rejected)
        );
        assert_eq!(book.begin(1, rejected.member), Err(SeedError::Replay));
        let active = book.cut();
        for source in [None, Some(old)] {
            assert_eq!(book.project(active, &1, raw, source), Ok(first));
        }
        book.detach(&1, old).unwrap();
        assert_eq!(
            book.project(active, &1, raw, None),
            Err(SeedError::StaleCut)
        );
        assert_eq!(book.project(book.cut(), &1, raw, None), Ok(first));
        let new = book.attach(1, raw, 0).unwrap();
        assert_eq!(
            book.sample(&1, old, 2, 550, 53),
            Err(SeedError::StaleSource)
        );
        assert_eq!(book.sample(&1, new, 1, 7, 49), Ok(totals(136, 49)));
        assert_eq!(book.begin(1, member(new, 9)), Err(SeedError::StaleSource));
        let write = book.begin(1, member(old, 9)).unwrap();
        assert_eq!((write.before, write.after), (raw, first));
        assert_eq!(
            book.resolve(&1, write.member, SeedReceipt::Unknown),
            Err(SeedError::Unknown)
        );
        assert_eq!(book.begin(1, member(old, 10)), Err(SeedError::Unsettled));
        assert_eq!(
            book.resolve(&1, member(new, 9), SeedReceipt::Committed(first)),
            Err(SeedError::Replay)
        );
        assert_eq!(
            book.resolve(&1, write.member, SeedReceipt::Committed(raw)),
            Err(SeedError::RowMismatch)
        );
        let uncertain = book.cut();
        assert_eq!(
            book.project(uncertain, &1, first, None),
            Ok(totals(136, 49))
        );
        assert_eq!(
            book.project(uncertain, &1, raw, Some(new)),
            Ok(totals(136, 49))
        );
        assert_eq!(
            book.project(uncertain, &1, first, Some(old)),
            Err(SeedError::StaleSource)
        );
        let key = book.pending(&1).unwrap();
        assert_eq!(key, write.member);
        book.resolve(&1, key, SeedReceipt::Committed(first))
            .unwrap();
        assert_eq!(book.validate(uncertain), Err(SeedError::StaleCut));
        assert_eq!(
            book.resolve(&1, key, SeedReceipt::Committed(first)),
            Err(SeedError::Replay)
        );
        assert_eq!(book.oldest_due(&1), Some(new));
        let tail = book.begin(1, member(new, 10)).unwrap();
        assert_eq!((tail.before, tail.after), (first, totals(136, 49)));
    }

    #[test]
    fn acknowledgement_only_pays_frozen_prefix_and_terminal_invalidates_table() {
        let mut book = SeedBalances::new(8);
        let raw = totals(91, 5);
        let source = book.attach(7, raw, 60).unwrap();
        book.sample(&7, source, 1, 68, 7).unwrap();
        let write = book.begin(7, member(source, 1)).unwrap();
        book.sample(&7, source, 2, 68, 10).unwrap();
        book.detach(&7, source).unwrap();
        assert_eq!(book.retire(&7), Err(SeedError::Unsettled));
        book.resolve(&7, write.member, SeedReceipt::Committed(write.after))
            .unwrap();
        let time = book.begin(7, member(source, 2)).unwrap();
        assert_eq!((time.before, time.after), (totals(99, 7), totals(99, 10)));
        book.resolve(&7, time.member, SeedReceipt::Committed(time.after))
            .unwrap();
        assert_eq!(book.oldest_due(&7), None);
        let table = book.cut();
        assert_eq!(
            book.project(table, &7, time.after, None),
            Ok(totals(99, 10))
        );
        book.retire(&7).unwrap();
        assert_eq!(book.project(table, &7, raw, None), Err(SeedError::StaleCut));
        let next = book.attach(7, raw, 0).unwrap();
        assert_ne!(next.journal_key(), source.journal_key());
        assert_eq!(book.detach(&7, source), Err(SeedError::StaleSource));
    }

    #[test]
    fn failed_samples_and_partial_batch_receipts_do_not_consume_other_debts() {
        let mut book = SeedBalances::new(2);
        let raw = totals(i64::MAX as u64 - 4, 5);
        let a = book.attach(1, raw, 10).unwrap();
        let b = book.attach(2, totals(2, 0), 0).unwrap();
        assert_eq!(book.sample(&1, a, 1, 15, 6), Err(SeedError::Overflow));
        assert_eq!(book.sample(&1, a, 1, 13, 3), Ok(totals(raw.bytes + 3, 5)));
        assert_eq!(book.sample(&1, a, 1, 14, 8), Err(SeedError::StaleSample));
        assert_eq!(book.sample(&1, a, 2, 0, 8), Err(SeedError::StaleSample));
        book.sample(&2, b, 1, 7, 1).unwrap();
        let one = book.begin(1, member(a, 3)).unwrap();
        let two = book.begin(2, member(b, 3)).unwrap();
        assert_eq!(
            book.resolve(&2, one.member, SeedReceipt::Committed(one.after)),
            Err(SeedError::Replay)
        );
        book.resolve(&1, one.member, SeedReceipt::Committed(one.after))
            .unwrap();
        assert_eq!(book.pending(&2), Some(two.member));
        assert_eq!(
            book.project(book.cut(), &2, two.before, None),
            Ok(totals(9, 1))
        );
        assert_eq!(book.begin(1, member(a, 4)), Err(SeedError::NothingDue));
        assert_eq!(
            book.project(book.cut(), &1, raw, None),
            Err(SeedError::RowMismatch)
        );
    }
}
