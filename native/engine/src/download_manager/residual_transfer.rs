//! Retention may forget a task generation only after an independent journal owns
//! its complete residuals. The journal is not a child of the task's database row.

use std::collections::HashSet;

#[derive(PartialEq, Eq)]
pub(crate) struct Residual<'a> {
    pub(crate) action_id: &'a [u8],
    pub(crate) object_identity: &'a [u8],
    /// Historical restriction, not a live grant. A new attempt must independently
    /// authorize the same object within this boundary, never from the payload.
    pub(crate) prior_boundary: &'a [u8],
    pub(crate) recovery_payload: &'a [u8],
}

#[derive(PartialEq, Eq)]
pub(crate) struct ResidualBatch<'a> {
    pub(crate) transfer_id: &'a [u8],
    /// Stable task identity including its generation, not a reusable display ID.
    pub(crate) task_generation: &'a [u8],
    pub(crate) residuals: Vec<Residual<'a>>,
}

#[derive(Clone, Copy)]
pub(crate) enum ResidualKey<'a> {
    Transfer(&'a [u8]),
    Action(&'a [u8]),
}

pub(crate) enum Deposit {
    Durable,
    /// The transfer ID already exists, or the commit reply was lost.
    Reconcile,
    ActionConflict,
}

pub(crate) trait ResidualTransactions {
    type Error;

    /// One independent, insert-only transaction: reserve the transfer ID and all
    /// original action IDs together with the immutable encoded batch. Check the
    /// transfer ID first; never overwrite an earlier batch or partially reserve IDs.
    /// Return `Durable` only after commit, `Err` for a definite rejection.
    fn deposit(
        &mut self,
        batch: &ResidualBatch<'_>,
        encoded: &[u8],
    ) -> Result<Deposit, Self::Error>;

    /// Read committed data without consuming it, even if the task no longer exists.
    fn lookup(&mut self, key: ResidualKey<'_>) -> Result<Option<Vec<u8>>, Self::Error>;
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum TransferError<Store, Consumer> {
    InvalidBatch,
    IdentityConflict,
    Unconfirmed,
    Store(Store),
    Consumer(Consumer),
}

/// `forget` must compare the exact task generation before removing its ledger.
/// A failed comparison or delete leaves the independently committed batch intact.
pub(crate) fn transfer_before_delete<T: ResidualTransactions, E>(
    journal: &mut T,
    batch: &ResidualBatch<'_>,
    forget: impl FnOnce(&[u8]) -> Result<(), E>,
) -> Result<(), TransferError<T::Error, E>> {
    let encoded = batch.encode().ok_or(TransferError::InvalidBatch)?;
    match journal
        .deposit(batch, &encoded)
        .map_err(TransferError::Store)?
    {
        Deposit::Durable => {}
        Deposit::ActionConflict => return Err(TransferError::IdentityConflict),
        Deposit::Reconcile => {
            let committed = journal
                .lookup(ResidualKey::Transfer(batch.transfer_id))
                .map_err(TransferError::Store)?
                .ok_or(TransferError::Unconfirmed)?;
            if committed != encoded {
                return Err(TransferError::IdentityConflict);
            }
        }
    }
    forget(batch.task_generation).map_err(TransferError::Consumer)
}

/// Hand back a fully validated snapshot, never a deletion capability. An error
/// during handback does not acknowledge, remove or mutate any residual.
pub(crate) fn recover_residuals<T: ResidualTransactions, R, E>(
    journal: &mut T,
    key: ResidualKey<'_>,
    hand_back: impl FnOnce(&ResidualBatch<'_>) -> Result<R, E>,
) -> Result<R, TransferError<T::Error, E>> {
    let encoded = journal
        .lookup(key)
        .map_err(TransferError::Store)?
        .ok_or(TransferError::Unconfirmed)?;
    let batch = ResidualBatch::decode(&encoded).ok_or(TransferError::InvalidBatch)?;
    let matches = match key {
        ResidualKey::Transfer(id) => id == batch.transfer_id,
        ResidualKey::Action(id) => batch.residuals.iter().any(|item| item.action_id == id),
    };
    if !matches {
        return Err(TransferError::IdentityConflict);
    }
    hand_back(&batch).map_err(TransferError::Consumer)
}

// Versioned, length-delimited binary fields. No path/string conversion and no
// dependence on a task table, platform layout or the current authorization state.
const FORMAT: &[u8] = b"FDRB\x01";

impl<'a> ResidualBatch<'a> {
    fn valid(&self) -> bool {
        let mut actions = HashSet::new();
        !self.transfer_id.is_empty()
            && !self.task_generation.is_empty()
            && !self.residuals.is_empty()
            && self.residuals.iter().all(|item| {
                !item.action_id.is_empty()
                    && !item.object_identity.is_empty()
                    && !item.prior_boundary.is_empty()
                    && actions.insert(item.action_id)
            })
    }

    fn encode(&self) -> Option<Vec<u8>> {
        fn put(out: &mut Vec<u8>, field: &[u8]) -> Option<()> {
            out.extend_from_slice(&u32::try_from(field.len()).ok()?.to_le_bytes());
            out.extend_from_slice(field);
            Some(())
        }
        self.valid().then_some(())?;
        let count = u32::try_from(self.residuals.len()).ok()?;
        let mut out = FORMAT.to_vec();
        put(&mut out, self.transfer_id)?;
        put(&mut out, self.task_generation)?;
        out.extend_from_slice(&count.to_le_bytes());
        for item in &self.residuals {
            put(&mut out, item.action_id)?;
            put(&mut out, item.object_identity)?;
            put(&mut out, item.prior_boundary)?;
            put(&mut out, item.recovery_payload)?;
        }
        Some(out)
    }

    fn decode(encoded: &'a [u8]) -> Option<Self> {
        fn number(input: &mut &[u8]) -> Option<usize> {
            let (bytes, rest) = input.split_at_checked(4)?;
            *input = rest;
            usize::try_from(u32::from_le_bytes(bytes.try_into().ok()?)).ok()
        }
        fn field<'b>(input: &mut &'b [u8]) -> Option<&'b [u8]> {
            let len = number(input)?;
            let (bytes, rest) = input.split_at_checked(len)?;
            *input = rest;
            Some(bytes)
        }
        let mut input = encoded.strip_prefix(FORMAT)?;
        let transfer_id = field(&mut input)?;
        let task_generation = field(&mut input)?;
        let count = number(&mut input)?;
        // Never allocate from an untrusted count before reading the records.
        let mut residuals = Vec::new();
        for _ in 0..count {
            residuals.push(Residual {
                action_id: field(&mut input)?,
                object_identity: field(&mut input)?,
                prior_boundary: field(&mut input)?,
                recovery_payload: field(&mut input)?,
            });
        }
        let batch = Self {
            transfer_id,
            task_generation,
            residuals,
        };
        (input.is_empty() && batch.valid()).then_some(batch)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[derive(Default)]
    struct Journal {
        batches: BTreeMap<Vec<u8>, Vec<u8>>,
        actions: BTreeMap<Vec<u8>, Vec<u8>>,
        reject: bool,
        lose_reply: bool,
        unavailable: bool,
    }

    impl ResidualTransactions for Journal {
        type Error = &'static str;

        fn deposit(
            &mut self,
            batch: &ResidualBatch<'_>,
            encoded: &[u8],
        ) -> Result<Deposit, Self::Error> {
            if self.reject {
                return Err("commit rejected");
            }
            if self.batches.contains_key(batch.transfer_id) {
                return Ok(Deposit::Reconcile);
            }
            if batch
                .residuals
                .iter()
                .any(|item| self.actions.contains_key(item.action_id))
            {
                return Ok(Deposit::ActionConflict);
            }
            for item in &batch.residuals {
                assert!(
                    self.actions
                        .insert(item.action_id.to_vec(), batch.transfer_id.to_vec())
                        .is_none()
                );
            }
            assert!(
                self.batches
                    .insert(batch.transfer_id.to_vec(), encoded.to_vec())
                    .is_none()
            );
            Ok(if self.lose_reply {
                Deposit::Reconcile
            } else {
                Deposit::Durable
            })
        }

        fn lookup(&mut self, key: ResidualKey<'_>) -> Result<Option<Vec<u8>>, Self::Error> {
            if self.unavailable {
                return Err("read unavailable");
            }
            let id = match key {
                ResidualKey::Transfer(id) => Some(id),
                ResidualKey::Action(id) => self.actions.get(id).map(Vec::as_slice),
            };
            Ok(id.and_then(|id| self.batches.get(id)).cloned())
        }
    }

    fn batch() -> ResidualBatch<'static> {
        ResidualBatch {
            transfer_id: b"transfer-19",
            task_generation: b"task-4\0gen-3",
            residuals: vec![
                Residual {
                    action_id: b"cleanup-1",
                    object_identity: b"disk\0inode-9\xff",
                    prior_boundary: b"temporary-only",
                    recovery_payload: b"\0\xff/a:1\n",
                },
                Residual {
                    action_id: b"cleanup-2",
                    object_identity: b"external-handle-5",
                    prior_boundary: b"inspect-only",
                    recovery_payload: b"",
                },
            ],
        }
    }

    #[test]
    fn rejected_or_unreadable_commit_keeps_task_and_retries_by_original_id() {
        let mut journal = Journal {
            reject: true,
            ..Journal::default()
        };
        let original = batch();
        let mut task = Some(original.task_generation);
        let mut forget = |generation: &[u8]| {
            assert_eq!(task.take(), Some(generation));
            Ok::<_, ()>(())
        };
        assert_eq!(
            transfer_before_delete(&mut journal, &original, &mut forget),
            Err(TransferError::Store("commit rejected"))
        );
        assert!(journal.actions.is_empty());
        journal.reject = false;
        journal.lose_reply = true;
        journal.unavailable = true;
        assert_eq!(
            transfer_before_delete(&mut journal, &original, &mut forget),
            Err(TransferError::Store("read unavailable"))
        );
        journal.unavailable = false;
        transfer_before_delete(&mut journal, &original, forget).unwrap();
        assert!(task.is_none());
        assert_eq!(journal.batches.len(), 1);
        assert_eq!(
            recover_residuals(&mut journal, ResidualKey::Action(b"cleanup-2"), |_| Err::<
                (),
                _,
            >(
                "consumer busy"
            )),
            Err(TransferError::Consumer("consumer busy"))
        );
        recover_residuals(
            &mut journal,
            ResidualKey::Transfer(original.transfer_id),
            |snapshot| {
                assert!(snapshot == &original);
                Ok::<_, ()>(())
            },
        )
        .unwrap();
    }

    #[test]
    fn collisions_cannot_replace_objects_or_expand_authority_after_failed_delete() {
        let mut journal = Journal::default();
        let original = batch();
        assert_eq!(
            transfer_before_delete(&mut journal, &original, |_| Err("generation changed")),
            Err(TransferError::Consumer("generation changed"))
        );
        let mut changed = batch();
        changed.residuals[1].prior_boundary = b"remove";
        let forbidden =
            |_: &[u8]| -> Result<(), ()> { panic!("deleted with conflicting residuals") };
        assert_eq!(
            transfer_before_delete(&mut journal, &changed, forbidden),
            Err(TransferError::IdentityConflict)
        );
        changed.residuals[1].object_identity = b"replacement";
        changed.transfer_id = b"another-transfer";
        changed.residuals[0].action_id = b"new-action";
        assert_eq!(
            transfer_before_delete(&mut journal, &changed, forbidden),
            Err(TransferError::IdentityConflict)
        );
        assert!(!journal.actions.contains_key(b"new-action".as_slice()));
        changed.residuals[0].action_id = b"cleanup-2";
        assert_eq!(
            transfer_before_delete(&mut journal, &changed, forbidden),
            Err(TransferError::InvalidBatch)
        );
        recover_residuals(
            &mut journal,
            ResidualKey::Action(b"cleanup-2"),
            |snapshot| {
                assert!(snapshot == &original);
                Ok::<_, ()>(())
            },
        )
        .unwrap();
    }

    #[test]
    fn incomplete_or_misdirected_batch_never_reaches_consumer() {
        let mut journal = Journal {
            lose_reply: true,
            ..Journal::default()
        };
        let original = batch();
        transfer_before_delete(&mut journal, &original, |_| Ok::<_, ()>(())).unwrap();
        let key = ResidualKey::Transfer(original.transfer_id);
        let forbidden = |_: &ResidualBatch<'_>| -> Result<(), ()> { panic!("partial handback") };
        let mut bytes = journal.batches.remove(original.transfer_id).unwrap();
        assert_eq!(
            recover_residuals(&mut journal, key, forbidden),
            Err(TransferError::Unconfirmed)
        );
        bytes.pop().unwrap();
        assert!(
            journal
                .batches
                .insert(original.transfer_id.to_vec(), bytes)
                .is_none()
        );
        assert_eq!(
            recover_residuals(&mut journal, key, forbidden),
            Err(TransferError::InvalidBatch)
        );
        let mut other = batch();
        other.transfer_id = b"other";
        assert!(
            journal
                .batches
                .insert(original.transfer_id.to_vec(), other.encode().unwrap())
                .is_some()
        );
        assert_eq!(
            recover_residuals(&mut journal, key, forbidden),
            Err(TransferError::IdentityConflict)
        );
    }
}
