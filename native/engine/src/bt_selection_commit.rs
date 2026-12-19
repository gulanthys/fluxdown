//! One BT layout change, submitted under the database adapter's write lock.

// Executable reference model for a stopped layout and its sidecar grants.
// The running-session adapter commits priorities without transferring files.
#[cfg(test)]
mod model {
    use super::Refusal;
    use std::collections::HashSet;
    use std::time::Instant;

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub(crate) struct PausedSelection<'a> {
        pub(crate) task: &'a str,
        pub(crate) metadata: &'a str,
        pub(crate) location: &'a str,
        pub(crate) revision: u64,
        // A fresh fence on each pause, including a second pause of the same session.
        pub(crate) fence: &'a str,
    }

    #[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
    pub(crate) enum Member {
        File(usize),
        PartFile,
        FastResume,
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub(crate) struct Binding<'a> {
        pub(crate) member: Member,
        // Canonical storage keys, not display names or a length/mtime pair.
        pub(crate) name_key: &'a str,
        pub(crate) object_key: &'a str,
        pub(crate) version: &'a str,
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub(crate) struct SelectionChange<'a> {
        pub(crate) operation: &'a str,
        pub(crate) expected: PausedSelection<'a>,
        pub(crate) location: &'a str,
        // Strictly increasing original torrent indices, including gaps for padding.
        pub(crate) selected: &'a [usize],
        // Frozen materialized inventory in Member order, independent of selection.
        pub(crate) bindings: &'a [Binding<'a>],
    }

    /// Single-use authorization for rebinding this version, never a deletion permit.
    pub(crate) struct SidecarGrant<'a> {
        pub(crate) change: SelectionChange<'a>,
        pub(crate) binding: Binding<'a>,
        pub(crate) expires: Instant,
    }

    /// Persist the complete value, including operation and old fence, in one transaction.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct SelectionBatch<'a> {
        pub(crate) change: SelectionChange<'a>,
        pub(crate) revision: u64,
        pub(crate) selected_bytes: u64,
    }

    // None is a padding entry. A real zero-length file is Some(0).
    pub(super) fn make_batch<'a>(
        change: SelectionChange<'a>,
        lengths: &[Option<u64>],
    ) -> Result<SelectionBatch<'a>, Refusal> {
        let base = change.expected;
        if change.operation.is_empty()
            || base.task.is_empty()
            || base.metadata.is_empty()
            || base.fence.is_empty()
            || base.location.is_empty()
            || change.location.is_empty()
            || change.selected.is_empty()
            || change.selected.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(Refusal::InvalidSelection);
        }
        let revision = base.revision.checked_add(1).ok_or(Refusal::Overflow)?;
        let mut selected_bytes = 0u64;
        for &index in change.selected {
            let Some(Some(length)) = lengths.get(index) else {
                return Err(Refusal::InvalidSelection);
            };
            selected_bytes = selected_bytes
                .checked_add(*length)
                .ok_or(Refusal::Overflow)?;
        }

        let mut names = HashSet::with_capacity(change.bindings.len());
        let mut objects = HashSet::with_capacity(change.bindings.len());
        let mut last = None;
        for binding in change.bindings {
            if last >= Some(binding.member)
                || matches!(binding.member, Member::File(i) if !matches!(lengths.get(i), Some(Some(_))))
                || binding.name_key.is_empty()
                || binding.object_key.is_empty()
                || binding.version.is_empty()
                || !names.insert(binding.name_key)
                || !objects.insert(binding.object_key)
            {
                return Err(Refusal::InventoryChanged);
            }
            last = Some(binding.member);
        }
        Ok(SelectionBatch {
            change,
            revision,
            selected_bytes,
        })
    }

    /// `paused` must come from the locked row and live stop barrier. `observed` is the
    /// entire inspected inventory in Member order, not a scan filtered by selection.
    /// The adapter must keep the barrier through the conditional transaction and
    /// distinguish a lost commit reply from a definite rejection in its return value.
    pub(crate) fn commit_selection<'a, R>(
        change: SelectionChange<'a>,
        paused: Option<PausedSelection<'_>>,
        lengths: &[Option<u64>],
        observed: &[Binding<'_>],
        grants: impl IntoIterator<Item = SidecarGrant<'a>>,
        submit: impl FnOnce(SelectionBatch<'a>) -> R,
    ) -> Result<R, Refusal> {
        let locked = paused.ok_or(Refusal::PauseLost)?;
        if locked.fence != change.expected.fence {
            return Err(Refusal::PauseLost);
        }
        if locked != change.expected {
            return Err(Refusal::SelectionChanged);
        }
        if observed != change.bindings {
            return Err(Refusal::InventoryChanged);
        }
        let batch = make_batch(change, lengths)?;
        let mut grants = grants.into_iter();
        let mut deadline: Option<Instant> = None;
        let first_sidecar = change
            .bindings
            .partition_point(|b| matches!(b.member, Member::File(_)));
        for &binding in &change.bindings[first_sidecar..] {
            let grant = grants.next().ok_or(Refusal::UnauthorizedSidecar)?;
            if grant.change != change || grant.binding != binding {
                return Err(Refusal::UnauthorizedSidecar);
            }
            deadline = Some(deadline.map_or(grant.expires, |d| d.min(grant.expires)));
        }
        if grants.next().is_some() || deadline.is_some_and(|d| Instant::now() >= d) {
            return Err(Refusal::UnauthorizedSidecar);
        }
        Ok(submit(batch))
    }

    pub(crate) enum Decision<'a> {
        Committed(SelectionBatch<'a>),
        Rejected(SelectionChange<'a>),
    }

    #[derive(Debug, Eq, PartialEq)]
    pub(crate) enum Recovery {
        KeepFrozen,
        ReloadPrevious(u64),
        AdoptRevision(u64),
    }

    /// Only an authoritative operation decision resolves a lost reply. Reading the
    /// old location (or finding no row) cannot license reversal or resubmission.
    pub(crate) fn reconcile_selection(
        change: SelectionChange<'_>,
        lengths: &[Option<u64>],
        decision: Option<&Decision<'_>>,
    ) -> Result<Recovery, Refusal> {
        match decision {
            None => Ok(Recovery::KeepFrozen),
            Some(Decision::Rejected(old)) if *old == change => {
                Ok(Recovery::ReloadPrevious(old.expected.revision))
            }
            Some(Decision::Committed(saved)) if *saved == make_batch(change, lengths)? => {
                Ok(Recovery::AdoptRevision(saved.revision))
            }
            Some(_) => Err(Refusal::ConflictingDecision),
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum Refusal {
    InvalidSelection,
    #[cfg(test)]
    PauseLost,
    #[cfg(test)]
    SelectionChanged,
    #[cfg(test)]
    InventoryChanged,
    #[cfg(test)]
    UnauthorizedSidecar,
    #[cfg(test)]
    Overflow,
    #[cfg(test)]
    ConflictingDecision,
}

/// After cancellation is handled, an empty answer means select all. `offered`
/// yields strictly increasing original file indices, skipping padding.
pub(crate) fn normalize_answer(
    indices: &mut [i32],
    offered: impl Iterator<Item = i32>,
) -> Result<bool, Refusal> {
    let mut offered = offered.peekable();
    if offered.peek().is_none() {
        return Err(Refusal::InvalidSelection);
    }
    if indices.is_empty() {
        return Ok(true);
    }
    indices.sort_unstable();
    if indices.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(Refusal::InvalidSelection);
    }
    let mut all = true;
    for &index in indices.iter() {
        while offered.next_if(|&candidate| candidate < index).is_some() {
            all = false;
        }
        if offered.next() != Some(index) {
            return Err(Refusal::InvalidSelection);
        }
    }
    Ok(all && offered.next().is_none())
}

#[cfg(test)]
mod tests {
    use super::{
        Refusal,
        model::{
            Binding, Decision, Member, PausedSelection, Recovery, SelectionChange, SidecarGrant,
            commit_selection, make_batch, reconcile_selection,
        },
        normalize_answer,
    };
    use std::time::{Duration, Instant};

    const LENGTHS: &[Option<u64>] = &[Some(90), None, Some(12), Some(0)];
    const OLD: PausedSelection<'static> = PausedSelection {
        task: "task",
        metadata: "torrent",
        location: "source",
        revision: 4,
        fence: "pause-a",
    };
    const DATA: Binding<'static> = Binding {
        member: Member::File(0),
        name_key: "movie",
        object_key: "vol:7",
        version: "sealed",
    };
    const PART: Binding<'static> = Binding {
        member: Member::PartFile,
        name_key: "part",
        object_key: "vol:8",
        version: "v2",
    };
    const RESUME: Binding<'static> = Binding {
        member: Member::FastResume,
        name_key: "resume",
        object_key: "vol:9",
        version: "v3",
    };
    const CHANGE: SelectionChange<'static> = SelectionChange {
        operation: "move",
        expected: OLD,
        location: "destination",
        selected: &[2, 3],
        bindings: &[DATA, PART, RESUME],
    };

    fn grant(binding: Binding<'static>) -> SidecarGrant<'static> {
        SidecarGrant {
            change: CHANGE,
            binding,
            expires: Instant::now() + Duration::from_secs(60),
        }
    }

    #[test]
    fn answer_preserves_original_indices_across_padding() {
        let mut indices = vec![2, 0];
        assert_eq!(normalize_answer(&mut indices, [0, 2].into_iter()), Ok(true));
        assert_eq!(indices, [0, 2]);

        for index in [0, 2] {
            let mut subset = vec![index];
            assert_eq!(normalize_answer(&mut subset, [0, 2].into_iter()), Ok(false));
            assert_eq!(subset, [index]);
        }
    }

    #[test]
    fn answer_rejects_duplicates_padding_and_unknown_indices() {
        for mut indices in [vec![0, 0], vec![2, 2], vec![0, 1], vec![-2, 0], vec![2, 3]] {
            assert_eq!(
                normalize_answer(&mut indices, [0, 2].into_iter()),
                Err(Refusal::InvalidSelection)
            );
        }
    }

    #[test]
    fn explicit_select_all_requires_at_least_one_offered_file() {
        let mut indices = Vec::new();
        assert_eq!(normalize_answer(&mut indices, [0, 2].into_iter()), Ok(true));
        assert!(indices.is_empty());
        for mut answer in [vec![], vec![0]] {
            assert_eq!(
                normalize_answer(&mut answer, std::iter::empty()),
                Err(Refusal::InvalidSelection)
            );
        }
    }

    #[test]
    fn lost_reply_recovers_complete_original_index_batch_without_reapplying() {
        let decision = commit_selection(
            CHANGE,
            Some(OLD),
            LENGTHS,
            CHANGE.bindings,
            [grant(PART), grant(RESUME)],
            Decision::Committed,
        )
        .unwrap();
        let Decision::Committed(saved) = &decision else {
            panic!("not committed")
        };
        assert_eq!(saved.change.location, "destination");
        assert_eq!(saved.change.selected, &[2, 3]);
        assert_eq!(saved.selected_bytes, 12);
        assert_eq!(saved.change.bindings, &[DATA, PART, RESUME]);
        assert_eq!(
            reconcile_selection(CHANGE, LENGTHS, None),
            Ok(Recovery::KeepFrozen)
        );
        for _ in 0..2 {
            assert_eq!(
                reconcile_selection(CHANGE, LENGTHS, Some(&decision)),
                Ok(Recovery::AdoptRevision(5))
            );
        }
        let other = SelectionChange {
            selected: &[2],
            ..CHANGE
        };
        assert_eq!(
            reconcile_selection(other, LENGTHS, Some(&decision)),
            Err(Refusal::ConflictingDecision)
        );
    }

    #[test]
    fn late_sidecar_refusal_leaves_whole_batch_unsubmitted() {
        let mut expired = grant(RESUME);
        expired.expires = Instant::now();
        let mut stale = grant(RESUME);
        stale.change.expected.revision -= 1;
        let mut different_intent = grant(RESUME);
        different_intent.change.selected = &[0];
        let mut swapped = grant(RESUME);
        swapped.binding.version = "replacement";
        let mut written = None;
        for last in [expired, stale, different_intent, swapped, grant(PART)] {
            assert_eq!(
                commit_selection(
                    CHANGE,
                    Some(OLD),
                    LENGTHS,
                    CHANGE.bindings,
                    [grant(PART), last],
                    |batch| written = Some(batch)
                ),
                Err(Refusal::UnauthorizedSidecar)
            );
        }
        assert_eq!(written, None);
    }

    #[test]
    fn storage_rejection_reloads_only_the_original_operation() {
        let rejected = commit_selection(
            CHANGE,
            Some(OLD),
            LENGTHS,
            CHANGE.bindings,
            [grant(PART), grant(RESUME)],
            |batch| Decision::Rejected(batch.change),
        )
        .unwrap();
        assert_eq!(
            reconcile_selection(CHANGE, LENGTHS, Some(&rejected)),
            Ok(Recovery::ReloadPrevious(4))
        );
        let other = SelectionChange {
            operation: "later",
            ..CHANGE
        };
        assert_eq!(
            reconcile_selection(other, LENGTHS, Some(&rejected)),
            Err(Refusal::ConflictingDecision)
        );
    }

    #[test]
    fn sidecar_authority_must_match_the_exact_inventory() {
        let change = SelectionChange {
            bindings: &[],
            selected: &[3],
            ..CHANGE
        };
        let batch = commit_selection(change, Some(OLD), LENGTHS, &[], [], |batch| batch).unwrap();
        assert_eq!(batch.selected_bytes, 0);
        assert_eq!(
            commit_selection(change, Some(OLD), LENGTHS, &[], [grant(PART)], |batch| {
                batch
            }),
            Err(Refusal::UnauthorizedSidecar)
        );
        assert_eq!(
            commit_selection(
                CHANGE,
                Some(OLD),
                LENGTHS,
                CHANGE.bindings,
                [grant(PART)],
                |batch| batch
            ),
            Err(Refusal::UnauthorizedSidecar)
        );
    }

    #[test]
    fn refuses_resume_repause_changed_selection_and_mixed_inventory() {
        let attempt = |paused, observed: &[Binding<'_>]| -> Result<(), Refusal> {
            commit_selection(
                CHANGE,
                paused,
                LENGTHS,
                observed,
                [grant(PART), grant(RESUME)],
                |_| panic!("invalid batch reached storage"),
            )
        };
        assert_eq!(attempt(None, CHANGE.bindings), Err(Refusal::PauseLost));
        assert_eq!(
            attempt(
                Some(PausedSelection {
                    fence: "pause-b",
                    ..OLD
                }),
                CHANGE.bindings
            ),
            Err(Refusal::PauseLost)
        );
        assert_eq!(
            attempt(
                Some(PausedSelection { revision: 5, ..OLD }),
                CHANGE.bindings
            ),
            Err(Refusal::SelectionChanged)
        );
        let foreign = Binding {
            object_key: "vol:foreign",
            ..DATA
        };
        for observed in [
            &[foreign, PART, RESUME][..],
            &[DATA, RESUME],
            &[DATA, foreign, PART, RESUME],
        ] {
            assert_eq!(attempt(Some(OLD), observed), Err(Refusal::InventoryChanged));
        }
    }

    #[test]
    fn rejects_padding_aliases_and_overflow_even_in_frozen_manifest() {
        for selected in [&[][..], &[1], &[2, 2], &[4]] {
            assert_eq!(
                make_batch(SelectionChange { selected, ..CHANGE }, LENGTHS),
                Err(Refusal::InvalidSelection)
            );
        }
        for member in [
            Binding {
                member: Member::File(1),
                ..DATA
            },
            Binding {
                object_key: PART.object_key,
                ..DATA
            },
        ] {
            assert_eq!(
                make_batch(
                    SelectionChange {
                        bindings: &[member, PART],
                        ..CHANGE
                    },
                    LENGTHS
                ),
                Err(Refusal::InventoryChanged)
            );
        }
        let exhausted = PausedSelection {
            revision: u64::MAX,
            ..OLD
        };
        assert_eq!(
            make_batch(
                SelectionChange {
                    expected: exhausted,
                    ..CHANGE
                },
                LENGTHS
            ),
            Err(Refusal::Overflow)
        );
        assert_eq!(
            make_batch(CHANGE, &[Some(90), None, Some(u64::MAX), Some(1)]),
            Err(Refusal::Overflow)
        );
    }
}
