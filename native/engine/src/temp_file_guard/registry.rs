//! Process-local writer exclusion for names and observed objects, not file ownership.

use std::collections::HashMap;
use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::{Arc, LazyLock, Mutex, Weak};

use crate::file_hash::FileIdentity;

#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) enum Key {
    Path(PathBuf),
    Entry(FileIdentity, OsString),
    Object(FileIdentity),
}

struct Claim {
    owner: Weak<Lease>,
    // For an entry, remember which object was observed before the writer opened
    // it. Separate aliases can disappear independently during a mode change.
    object: Option<FileIdentity>,
    entry: u64,
}

static LEASES: LazyLock<Mutex<HashMap<Key, Claim>>> = LazyLock::new(Mutex::default);

// A lease keeps aliases excluded together. Binding authority is narrower: it
// follows just one directory entry until an observed unlink ends its lifetime.
#[derive(Clone)]
pub(super) struct Binding {
    lease: Arc<Lease>,
    entry: u64,
}

struct Held {
    keys: Vec<Key>,
    last_entry: u64,
}

struct Lease {
    held: Mutex<Held>,
    task_id: String,
    runtime_task: Option<tokio::task::Id>,
}

// Keep the owner alive while reporting the conflict without handing out a writer guard.
pub(super) struct Conflict(Arc<Lease>);

impl Conflict {
    pub(super) fn task_id(&self) -> &str {
        &self.0.task_id
    }
}

pub(super) fn acquire(
    keys: Vec<Key>,
    task_id: &str,
    runtime_task: Option<tokio::task::Id>,
) -> Result<Binding, Conflict> {
    reserve(keys, task_id, runtime_task, None)
}

// Reopening a stale missing-leaf ticket must not even create an empty file
// in the next generation's slot. The actual open must still be exclusive.
pub(super) fn may_create(binding: &Binding, keys: &[Key]) -> bool {
    let leases = LEASES.lock().unwrap_or_else(|e| e.into_inner());
    keys.iter().any(|key| {
        matches!(key, Key::Entry(..))
            && leases.get(key).is_some_and(|claim| {
                claim.entry == binding.entry
                    && claim.object.is_none()
                    && claim.owner.as_ptr() == Arc::as_ptr(&binding.lease)
            })
    })
}

pub(super) fn bind(binding: &Binding, keys: Vec<Key>, allow_first: bool) -> Result<(), Conflict> {
    let lease = &binding.lease;
    reserve(
        keys,
        &lease.task_id,
        lease.runtime_task,
        Some((binding, allow_first)),
    )
    .map(drop)
}

fn reserve(
    keys: Vec<Key>,
    task_id: &str,
    runtime_task: Option<tokio::task::Id>,
    required: Option<(&Binding, bool)>,
) -> Result<Binding, Conflict> {
    let object = keys.iter().find_map(|key| match key {
        Key::Object(id) => Some(*id),
        _ => None,
    });
    let mut leases = LEASES.lock().unwrap_or_else(|e| e.into_inner());
    let mut owner = None;
    let mut entry = None;
    let mut held_object = false;
    // Check the entire set before publishing any new key. A name and its current
    // object may already belong to different leases after an external replacement.
    for key in &keys {
        let Some(claim) = leases.get(key) else {
            continue;
        };
        let Some(lease) = claim.owner.upgrade() else {
            continue;
        };
        let is_entry = matches!(key, Key::Entry(..));
        let replaced = is_entry
            && object.is_some()
            && claim.object != object
            && (claim.object.is_some() || !matches!(required, Some((_, true))));
        if replaced
            || lease.task_id != task_id
            || lease.runtime_task != runtime_task
            || required.is_some_and(|(expected, _)| {
                !Arc::ptr_eq(&expected.lease, &lease) || (is_entry && expected.entry != claim.entry)
            })
            || owner.as_ref().is_some_and(|old| !Arc::ptr_eq(old, &lease))
        {
            // The last strong reference must never be dropped under the registry lock.
            drop(leases);
            return Err(Conflict(lease));
        }
        if is_entry {
            entry = Some((claim.entry, claim.object.is_some() && object.is_none()));
        }
        held_object |= matches!(key, Key::Object(_));
        owner = Some(lease);
    }

    // A worker may only bind an already reserved parent/name. Normal reentry
    // can also discover a new alias of the very same object, but the old path
    // string alone cannot authorize a replacement parent.
    if let Some((expected, _)) = required
        && entry.is_none()
    {
        drop(leases);
        return Err(Conflict(expected.lease.clone()));
    }
    let Some(lease) = owner else {
        let lease = Arc::new_cyclic(|weak| {
            for key in &keys {
                leases.insert(
                    key.clone(),
                    Claim {
                        owner: weak.clone(),
                        object,
                        entry: 1,
                    },
                );
            }
            Lease {
                held: Mutex::new(Held {
                    keys,
                    last_entry: 1,
                }),
                task_id: task_id.to_owned(),
                runtime_task,
            }
        });
        return Ok(Binding { lease, entry: 1 });
    };
    if entry.is_none() && !held_object {
        drop(leases);
        return Err(Conflict(lease));
    }
    let weak = Arc::downgrade(&lease);
    let mut held = lease.held.lock().unwrap_or_else(|e| e.into_inner());
    let entry = match entry {
        Some((version, false)) => version,
        _ => {
            let Some(next) = held.last_entry.checked_add(1) else {
                drop(held);
                drop(leases);
                return Err(Conflict(lease));
            };
            held.last_entry = next;
            next
        }
    };
    for key in keys {
        if let Some(old) = leases.get_mut(&key)
            && old.owner.ptr_eq(&weak)
        {
            // A new acquisition may observe a deliberate unlink before a fresh
            // create. Retain the old object's exclusion until the last writer exits.
            if matches!(key, Key::Entry(..)) {
                old.object = object;
                old.entry = entry;
            }
        } else {
            leases.insert(
                key.clone(),
                Claim {
                    owner: weak.clone(),
                    object,
                    entry,
                },
            );
            held.keys.push(key);
        }
    }
    drop(held);
    Ok(Binding { lease, entry })
}

impl Drop for Lease {
    fn drop(&mut self) {
        let mut leases = LEASES.lock().unwrap_or_else(|e| e.into_inner());
        // An expired weak entry can be replaced before this destructor obtains the lock.
        let owner = std::ptr::from_ref(self);
        for key in &self.held.get_mut().unwrap_or_else(|e| e.into_inner()).keys {
            if leases
                .get(key)
                .is_some_and(|entry| entry.owner.as_ptr() == owner)
            {
                leases.remove(key);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delayed_release_cannot_evict_a_replacement_for_the_same_writer() {
        let key = vec![
            Key::Path(PathBuf::from("delayed-release.fdownloading")),
            Key::Object((u64::MAX, u64::MAX)),
        ];
        let Ok(first) = acquire(key.clone(), "writer", None) else {
            panic!("initial reservation failed");
        };
        // Expire the weak entry but defer running the old destructor until after reacquisition.
        let Some(expired) = Arc::into_inner(first.lease) else {
            panic!("unexpected additional writer");
        };
        let Ok(replacement) = acquire(key.clone(), "writer", None) else {
            panic!("expired entry blocked reacquisition");
        };
        drop(expired);
        assert!(matches!(acquire(key.clone(), "other", None), Err(e) if e.task_id() == "writer"));
        drop(replacement);
        assert!(acquire(key, "other", None).is_ok());
    }
}
