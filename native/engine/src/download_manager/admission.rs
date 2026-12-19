//! Queue admission consumes borrowed occupancy facts, never worker handles.
use std::collections::{HashMap, HashSet};

use crate::model::QueueInfo;

// Empty or orphaned legacy assignments have no queue policy. BT bypasses
// transfer slot limits, but not a stop on an existing queue.
pub(super) fn running(queues: &HashMap<String, QueueInfo>, id: &str) -> bool {
    queues.get(id).is_none_or(|queue| queue.is_running)
}

pub(super) trait Occupancy {
    fn occupied(&self, queue: Option<&str>) -> impl Iterator<Item = ()>;
}

pub(super) fn available(runs: &impl Occupancy, queue: Option<&str>, limit: usize) -> bool {
    // Zero is unlimited. Stop at the first slot that proves saturation.
    limit == 0 || runs.occupied(queue).nth(limit - 1).is_none()
}

pub(super) fn queue_available(
    runs: &impl Occupancy,
    queue: &str,
    limit: impl FnOnce(&str) -> Option<i32>,
) -> bool {
    queue.is_empty() || available(runs, Some(queue), limit(queue).unwrap_or(0).max(0) as usize)
}

#[derive(Default)]
pub(super) struct Scan {
    blocked: HashSet<String>,
    blocked_items: usize,
    cursor: usize,
}

pub(super) enum Choice {
    Discard,
    Skip,
    Launch,
}

impl Scan {
    pub(super) fn index(&self, len: usize) -> Option<usize> {
        (len > self.blocked_items && self.cursor < len).then_some(self.cursor)
    }

    // A removal shifts the next candidate into the same index. Only skipped
    // candidates advance the cursor, preserving FIFO within each queue.
    pub(super) fn choose(
        &mut self,
        queue: &str,
        registered: bool,
        has_room: impl FnOnce() -> bool,
        waiting: impl FnOnce() -> usize,
    ) -> Choice {
        let blocked = self.blocked.contains(queue);
        if registered {
            if blocked {
                self.blocked_items = self.blocked_items.saturating_sub(1);
            }
            return Choice::Discard;
        }
        if !blocked {
            if has_room() {
                return Choice::Launch;
            }
            self.blocked_items += waiting();
            self.blocked.insert(queue.to_owned());
        }
        self.cursor += 1;
        Choice::Skip
    }
}
