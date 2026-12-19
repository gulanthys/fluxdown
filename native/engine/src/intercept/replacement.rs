//! Consume an already recorded plugin result inside the caller's fenced write
//! transaction. The task and call are one write set; only a confirmed commit
//! (or a fresh read of the decision) can release the retirement evidence.

/// `directory` includes the authorized root and parent identity. `key` is the
/// reserved equivalence class of the leaf on that directory's actual volume.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Name<'a> {
    pub(crate) directory: u128,
    pub(crate) key: u128,
    pub(crate) leaf: &'a str,
}

impl Name<'_> {
    fn is_leaf(self) -> bool {
        !matches!(self.leaf, "" | "." | "..") && !self.leaf.contains(['/', '\\', '\0'])
    }

    fn same_entry(self, other: Self) -> bool {
        self.directory == other.directory && (self.key == other.key || self.leaf == other.leaf)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct File<'a> {
    pub(crate) name: Name<'a>,
    pub(crate) object: u128,
    /// Seal over the persistent object version and verified content, not mtime.
    pub(crate) seal: &'a [u8; 32],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Ownership {
    Owned,
    Adopted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Binding<'a> {
    pub(crate) file: File<'a>,
    pub(crate) ownership: Ownership,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TaskOutput<'a> {
    pub(crate) task: &'a str,
    pub(crate) writer: &'a str,
    pub(crate) revision: u64,
    pub(crate) binding: Binding<'a>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Invocation<'a> {
    pub(crate) operation: u128,
    pub(crate) member: u128,
    /// Binds the plugin grant, complete member set and reservation revision.
    pub(crate) scope: &'a [u8; 32],
    pub(crate) original: TaskOutput<'a>,
    pub(crate) private_name: Name<'a>,
}

/// Independently pinned observations. For a same-entry exchange the original
/// must already be secured under the reserved private name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Evidence<'a> {
    pub(crate) predecessor: File<'a>,
    pub(crate) replacement: File<'a>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum CallResult<'a> {
    Unknown,
    Failed,
    Returned(Evidence<'a>),
    Committed(Box<Receipt<'a>>),
}

/// Independent of the task's lifetime, including after the task is edited.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Call<'a> {
    pub(crate) invocation: Invocation<'a>,
    pub(crate) result: CallResult<'a>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Receipt<'a> {
    pub(crate) revision: u64,
    pub(crate) evidence: Evidence<'a>,
    /// A pending responsibility, never permission to unlink a path.
    pub(crate) retirement: Option<Retirement<'a>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Retirement<'a> {
    pub(crate) operation: u128,
    pub(crate) member: u128,
    pub(crate) predecessor: File<'a>,
    pub(crate) private_name: Name<'a>,
    pub(crate) retained: File<'a>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Error {
    UnknownCall,
    FailedCall,
    UnconfirmedCommit,
    Conflict,
    RevisionOverflow,
}

impl<'a> Call<'a> {
    /// Read-only reconciliation after a lost commit reply. An unconsumed
    /// result is not proof of rejection and never means "invoke again".
    pub(crate) fn reconcile(
        &self,
        expected: &Invocation<'_>,
        evidence: &Evidence<'_>,
    ) -> Result<&Receipt<'a>, Error> {
        if self.invocation != *expected {
            return Err(Error::Conflict);
        }
        match &self.result {
            CallResult::Unknown => Err(Error::UnknownCall),
            CallResult::Failed => Err(Error::FailedCall),
            CallResult::Returned(result) if result == evidence => Err(Error::UnconfirmedCommit),
            CallResult::Committed(receipt) if &receipt.evidence == evidence => {
                // A durable row can outlive the task. Validate it against the
                // original invocation, not against a later binding or edit.
                let (_, expected) = self.invocation.decision(receipt.evidence)?;
                if receipt.as_ref() != &expected {
                    return Err(Error::Conflict);
                }
                Ok(receipt)
            }
            _ => Err(Error::Conflict),
        }
    }
}

/// The locked task row and its operation row. The adapter commits both or
/// neither, including the independent retirement record in `CallResult`.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Replacement<'a> {
    pub(crate) task: TaskOutput<'a>,
    pub(crate) call: Call<'a>,
}

impl<'a> Replacement<'a> {
    pub(crate) fn consume(
        &mut self,
        expected: &Invocation<'_>,
        pinned: &Evidence<'_>,
    ) -> Result<(), Error> {
        match self.call.reconcile(expected, pinned) {
            Ok(_) => return Ok(()),
            Err(Error::UnconfirmedCommit) => {}
            Err(error) => return Err(error),
        }
        let CallResult::Returned(evidence) = &self.call.result else {
            return Err(Error::Conflict);
        };
        let invocation = self.call.invocation;
        if self.task != invocation.original {
            return Err(Error::Conflict);
        }
        let (binding, receipt) = invocation.decision(*evidence)?;
        self.task.revision = receipt.revision;
        self.task.binding = binding;
        self.call.result = CallResult::Committed(Box::new(receipt));
        Ok(())
    }
}

impl<'a> Invocation<'a> {
    fn decision(&self, evidence: Evidence<'a>) -> Result<(Binding<'a>, Receipt<'a>), Error> {
        if self.original.writer.is_empty() || self.original.task.is_empty() {
            return Err(Error::Conflict);
        }
        let original = self.original.binding;
        let old = original.file;
        let new = evidence.replacement;
        let private = self.private_name;
        if !old.name.is_leaf()
            || !new.name.is_leaf()
            || !private.is_leaf()
            || new.name.directory != old.name.directory
            || private.directory != old.name.directory
            || private.same_entry(old.name)
            || private.same_entry(new.name)
        {
            return Err(Error::Conflict);
        }

        // Never retire a retained object, even through another spelling. A
        // plugin exchange cannot displace an adopted file under our authority.
        let same_object = old.object == new.object;
        let exchanged = old.name.same_entry(new.name) && !same_object;
        let predecessor = if exchanged {
            if original.ownership != Ownership::Owned {
                return Err(Error::Conflict);
            }
            File {
                name: private,
                ..old
            }
        } else {
            old
        };
        if predecessor != evidence.predecessor || (same_object && old.seal != new.seal) {
            return Err(Error::Conflict);
        }
        let revision = self
            .original
            .revision
            .checked_add(1)
            .ok_or(Error::RevisionOverflow)?;
        let retirement =
            (original.ownership == Ownership::Owned && !same_object).then_some(Retirement {
                operation: self.operation,
                member: self.member,
                predecessor,
                private_name: private,
                retained: new,
            });
        let binding = Binding {
            file: new,
            ownership: if new == old {
                original.ownership
            } else {
                Ownership::Adopted
            },
        };
        Ok((
            binding,
            Receipt {
                revision,
                evidence,
                retirement,
            },
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(leaf: &'static str, key: u128, object: u128) -> File<'static> {
        File {
            name: Name {
                directory: 5,
                key,
                leaf,
            },
            object,
            seal: &[1; 32],
        }
    }

    fn prepared(
        ownership: Ownership,
    ) -> (Replacement<'static>, Invocation<'static>, Evidence<'static>) {
        let predecessor = file("original.bin", 1, 10);
        let task = TaskOutput {
            task: "task",
            writer: "generation:nonce",
            revision: 3,
            binding: Binding {
                file: predecessor,
                ownership,
            },
        };
        let invocation = Invocation {
            operation: 71,
            member: 9,
            scope: &[2; 32],
            original: task,
            private_name: Name {
                directory: 5,
                key: 3,
                leaf: ".retire-71",
            },
        };
        let evidence = Evidence {
            predecessor,
            replacement: file("final.bin", 2, 11),
        };
        let call = Call {
            invocation,
            result: CallResult::Returned(evidence),
        };
        (Replacement { task, call }, invocation, evidence)
    }

    #[test]
    fn lost_reply_recovers_one_binding_and_one_retirement() {
        let (mut rows, invocation, evidence) = prepared(Ownership::Owned);
        assert_eq!(
            rows.call.reconcile(&invocation, &evidence),
            Err(Error::UnconfirmedCommit)
        );
        rows.consume(&invocation, &evidence).unwrap();
        assert_eq!(rows.task.binding.file, evidence.replacement);
        assert_eq!(rows.task.binding.ownership, Ownership::Adopted);
        assert_eq!(rows.task.revision, 4);
        // Lose the reply; a later edit must not be overwritten by redelivery.
        rows.task.revision = 5;
        rows.task.binding.file = file("edited.bin", 8, 20);
        rows.consume(&invocation, &evidence).unwrap();
        assert_eq!(rows.task.revision, 5);
        assert_eq!(rows.task.binding.file.name.leaf, "edited.bin");
        let receipt = rows.call.reconcile(&invocation, &evidence).unwrap();
        assert_eq!(receipt.revision, 4);
        assert_eq!(
            receipt.retirement,
            Some(Retirement {
                operation: 71,
                member: 9,
                predecessor: evidence.predecessor,
                private_name: invocation.private_name,
                retained: evidence.replacement,
            })
        );
        let replaced = Evidence {
            replacement: file("final.bin", 2, 12),
            ..evidence
        };
        assert_eq!(
            rows.call.reconcile(&invocation, &replaced),
            Err(Error::Conflict)
        );
    }

    #[test]
    fn recovery_rejects_a_forged_retirement_or_revision() {
        let (mut rows, invocation, evidence) = prepared(Ownership::Owned);
        rows.consume(&invocation, &evidence).unwrap();
        let receipt = *rows.call.reconcile(&invocation, &evidence).unwrap();
        let mut wrong_member = receipt.retirement.unwrap();
        wrong_member.member += 1;
        for invalid in [
            Receipt {
                revision: receipt.revision + 1,
                ..receipt
            },
            Receipt {
                retirement: Some(wrong_member),
                ..receipt
            },
            Receipt {
                retirement: None,
                ..receipt
            },
        ] {
            rows.call.result = CallResult::Committed(Box::new(invalid));
            assert_eq!(rows.consume(&invocation, &evidence), Err(Error::Conflict));
            assert_eq!(rows.task.binding.file, evidence.replacement);
            assert_eq!(rows.task.revision, receipt.revision);
        }
    }

    #[test]
    fn unknown_or_failed_plugin_does_not_consume_a_guessed_output() {
        let (mut rows, invocation, evidence) = prepared(Ownership::Owned);
        for (result, error) in [
            (CallResult::Unknown, Error::UnknownCall),
            (CallResult::Failed, Error::FailedCall),
        ] {
            rows.call.result = result.clone();
            assert_eq!(rows.consume(&invocation, &evidence), Err(error));
            assert_eq!(rows.call.result, result);
            assert_eq!(rows.task, invocation.original);
        }
    }

    #[test]
    fn same_name_exchange_retires_only_the_secured_predecessor() {
        let (mut rows, invocation, mut evidence) = prepared(Ownership::Owned);
        evidence.replacement.name = evidence.predecessor.name;
        rows.call.result = CallResult::Returned(evidence);
        assert_eq!(rows.consume(&invocation, &evidence), Err(Error::Conflict));
        assert_eq!(rows.task, invocation.original);
        evidence.predecessor.name = invocation.private_name;
        rows.call.result = CallResult::Returned(evidence);
        rows.consume(&invocation, &evidence).unwrap();
        let retired = rows
            .call
            .reconcile(&invocation, &evidence)
            .unwrap()
            .retirement
            .unwrap();
        assert_eq!(retired.predecessor.name, invocation.private_name);
        assert_eq!(retired.predecessor.object, 10);
        assert_eq!(rows.task.binding.file.object, 11);
    }

    #[test]
    fn adopted_or_still_referenced_objects_have_no_retirement() {
        for ownership in [Ownership::Owned, Ownership::Adopted] {
            let (mut rows, invocation, mut evidence) = prepared(ownership);
            if ownership == Ownership::Owned {
                evidence.replacement.object = evidence.predecessor.object;
            }
            rows.call.result = CallResult::Returned(evidence);
            rows.consume(&invocation, &evidence).unwrap();
            assert_eq!(rows.task.binding.ownership, Ownership::Adopted);
            assert_eq!(
                rows.call
                    .reconcile(&invocation, &evidence)
                    .unwrap()
                    .retirement,
                None
            );
        }
    }

    #[test]
    fn plugin_path_cannot_escape_the_reserved_directory() {
        let (mut rows, invocation, mut evidence) = prepared(Ownership::Owned);
        evidence.replacement.name.leaf = "../other/final.bin";
        rows.call.result = CallResult::Returned(evidence);
        assert_eq!(rows.consume(&invocation, &evidence), Err(Error::Conflict));
        assert_eq!(rows.task, invocation.original);
        assert_eq!(rows.call.result, CallResult::Returned(evidence));
    }

    #[test]
    fn failed_revision_increment_does_not_consume_the_result() {
        let (mut rows, mut invocation, evidence) = prepared(Ownership::Owned);
        invocation.original.revision = u64::MAX;
        rows.call.invocation = invocation;
        rows.task = invocation.original;
        assert_eq!(
            rows.consume(&invocation, &evidence),
            Err(Error::RevisionOverflow)
        );
        assert_eq!(rows.task, invocation.original);
        assert_eq!(rows.call.result, CallResult::Returned(evidence));
    }

    #[test]
    fn stale_task_or_same_name_substitution_leaves_both_rows_intact() {
        let (mut rows, invocation, evidence) = prepared(Ownership::Owned);
        let mut changed = evidence;
        changed.replacement.seal = &[7; 32];
        assert_eq!(rows.consume(&invocation, &changed), Err(Error::Conflict));
        assert_eq!(rows.task, invocation.original);
        rows.task.binding.file = file("third.bin", 4, 44);
        assert_eq!(rows.consume(&invocation, &evidence), Err(Error::Conflict));
        assert_eq!(rows.task.binding.file.object, 44);
        assert_eq!(rows.call.result, CallResult::Returned(evidence));
    }
}
