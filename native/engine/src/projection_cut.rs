//! Engine-side publication gate. Source handles are local to the read/subscription
//! that captured them; neither handles nor page bookkeeping go on the wire.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::sync::Arc;

/// Capture once when scheduling reads, never look up the current source on delivery.
#[derive(Clone, Debug)]
pub(crate) struct ProjectionSource(Arc<()>);

#[derive(Clone, Copy, Debug)]
pub(crate) struct SnapshotCut {
    pub(crate) revision: u64,
    /// Zero-based pages. An empty snapshot has one explicit empty page.
    pub(crate) pages: NonZeroUsize,
    pub(crate) rows: usize,
}

/// One atomic handoff to the host adapter. Only Replace authorizes deletion by absence.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Publication<K, V> {
    Replace {
        revision: u64,
        rows: BTreeMap<K, V>,
    },
    Delta {
        revision: u64,
        changes: BTreeMap<K, Option<V>>,
    },
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ProjectionError<E> {
    InactiveSource,
    WrongSnapshot,
    InvalidPage,
    DuplicatePage,
    InconsistentRows,
    StaleRevision,
    Gap { after: u64, received: u64 },
    ResyncRequired,
    Publish(E),
}

struct Pages<K, V> {
    cut: SnapshotCut,
    received: BTreeSet<usize>,
    rows: BTreeMap<K, V>,
    // A deletion must survive even if its base row is on a page still in flight.
    overlay: BTreeMap<K, Option<V>>,
}

enum Phase<K, V> {
    Loading(Pages<K, V>),
    Live,
    Blocked,
}

struct Session<H, K, V> {
    host: H,
    source: ProjectionSource,
    /// Highest observed stream revision, including a gap or failed handoff.
    revision: u64,
    phase: Phase<K, V>,
}

impl<H, K, V> Session<H, K, V> {
    fn start(host: H, cut: SnapshotCut) -> Self {
        Self {
            host,
            source: ProjectionSource(Arc::new(())),
            revision: cut.revision,
            phase: Phase::Loading(Pages {
                cut,
                received: BTreeSet::new(),
                rows: BTreeMap::new(),
                overlay: BTreeMap::new(),
            }),
        }
    }
}

pub(crate) struct ProjectionCut<H, K, V, P> {
    session: Option<Session<H, K, V>>,
    publish: P,
}

impl<H, K: Ord, V, P, E> ProjectionCut<H, K, V, P>
where
    P: FnMut(&H, Publication<K, V>) -> Result<(), E>,
{
    pub(crate) fn new(publish: P) -> Self {
        Self {
            session: None,
            publish,
        }
    }

    /// Only connection ownership can start a new revision domain. Reconnecting
    /// even to the same host invalidates every outstanding read and subscription.
    pub(crate) fn connect(&mut self, host: H, cut: SnapshotCut) -> ProjectionSource {
        let session = Session::start(host, cut);
        let source = session.source.clone();
        self.session = Some(session);
        source
    }

    fn current(
        &mut self,
        source: &ProjectionSource,
    ) -> Result<&mut Session<H, K, V>, ProjectionError<E>> {
        self.session
            .as_mut()
            .filter(|session| Arc::ptr_eq(&session.source.0, &source.0))
            .ok_or(ProjectionError::InactiveSource)
    }

    pub(crate) fn disconnect(
        &mut self,
        source: &ProjectionSource,
    ) -> Result<(), ProjectionError<E>> {
        self.current(source)?;
        self.session = None;
        Ok(())
    }

    /// Restart from an authoritative snapshot covering everything already seen.
    /// Rotate the handle even at an equal revision to fence delayed page replies.
    pub(crate) fn resync(
        &mut self,
        source: &ProjectionSource,
        cut: SnapshotCut,
    ) -> Result<ProjectionSource, ProjectionError<E>> {
        let session = self.current(source)?;
        if cut.revision < session.revision {
            return Err(ProjectionError::StaleRevision);
        }
        let session = self.session.take().expect("source verified above");
        Ok(self.connect(session.host, cut))
    }

    pub(crate) fn page(
        &mut self,
        source: &ProjectionSource,
        revision: u64,
        index: usize,
        rows: impl IntoIterator<Item = (K, V)>,
    ) -> Result<(), ProjectionError<E>> {
        let session = self.current(source)?;
        let pages = match &mut session.phase {
            Phase::Loading(pages) if pages.cut.revision == revision => pages,
            Phase::Blocked => return Err(ProjectionError::ResyncRequired),
            _ => return Err(ProjectionError::WrongSnapshot),
        };
        if index >= pages.cut.pages.get() {
            return Err(ProjectionError::InvalidPage);
        }
        if !pages.received.insert(index) {
            return Err(ProjectionError::DuplicatePage);
        }
        for (key, row) in rows {
            if pages.rows.len() == pages.cut.rows || pages.rows.insert(key, row).is_some() {
                session.phase = Phase::Blocked;
                return Err(ProjectionError::InconsistentRows);
            }
        }
        if pages.received.len() != pages.cut.pages.get() {
            return Ok(());
        }
        let Phase::Loading(mut pages) = std::mem::replace(&mut session.phase, Phase::Blocked)
        else {
            unreachable!("only a loading snapshot accepts pages")
        };
        if pages.rows.len() != pages.cut.rows {
            return Err(ProjectionError::InconsistentRows);
        }
        for (key, change) in pages.overlay {
            match change {
                Some(row) => {
                    pages.rows.insert(key, row);
                }
                None => {
                    pages.rows.remove(&key);
                }
            }
        }
        let frame = Publication::Replace {
            revision: session.revision,
            rows: pages.rows,
        };
        self.handoff(frame)
    }

    /// One batch per contiguous stream revision. None is an explicit tombstone.
    pub(crate) fn delta(
        &mut self,
        source: &ProjectionSource,
        revision: u64,
        changes: BTreeMap<K, Option<V>>,
    ) -> Result<(), ProjectionError<E>> {
        let session = self.current(source)?;
        if matches!(session.phase, Phase::Blocked) {
            session.revision = session.revision.max(revision);
            return Err(ProjectionError::ResyncRequired);
        }
        if revision <= session.revision {
            return Err(ProjectionError::StaleRevision);
        }
        let after = std::mem::replace(&mut session.revision, revision);
        if revision - after != 1 {
            session.phase = Phase::Blocked;
            return Err(ProjectionError::Gap {
                after,
                received: revision,
            });
        }
        if let Phase::Loading(pages) = &mut session.phase {
            pages.overlay.extend(changes);
            return Ok(());
        }
        self.handoff(Publication::Delta { revision, changes })
    }

    fn handoff(&mut self, frame: Publication<K, V>) -> Result<(), ProjectionError<E>> {
        let session = self
            .session
            .as_mut()
            .expect("handoff requires an active source");
        session.phase = Phase::Blocked;
        (self.publish)(&session.host, frame).map_err(ProjectionError::Publish)?;
        session.phase = Phase::Live;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ProjectionError::*;
    use std::cell::RefCell;

    fn cut(revision: u64, pages: usize, rows: usize) -> SnapshotCut {
        SnapshotCut {
            revision,
            pages: NonZeroUsize::new(pages).unwrap(),
            rows,
        }
    }

    #[test]
    fn missing_page_cannot_delete_and_late_base_rows_cannot_undo_deltas() {
        let sent = RefCell::new(Vec::new());
        let mut gate = ProjectionCut::new(|host: &u8, frame| {
            sent.borrow_mut().push((*host, frame));
            Ok::<_, ()>(())
        });
        let first = gate.connect(1, cut(5, 1, 1));
        gate.page(&first, 5, 0, [(1, "keep until complete")])
            .unwrap();
        let source = gate.resync(&first, cut(6, 3, 3)).unwrap();
        gate.page(&source, 6, 2, [(3, "old")]).unwrap();
        gate.delta(
            &source,
            7,
            BTreeMap::from([(1, None), (2, Some("updated")), (3, None)]),
        )
        .unwrap();
        gate.page(&source, 6, 0, [(1, "late")]).unwrap();
        gate.delta(
            &source,
            8,
            BTreeMap::from([(3, Some("recreated")), (4, Some("added"))]),
        )
        .unwrap();
        assert_eq!(gate.page(&source, 6, 2, []), Err(DuplicatePage));
        assert_eq!(gate.page(&source, 6, 3, []), Err(InvalidPage));
        assert_eq!(gate.page(&source, 8, 1, []), Err(WrongSnapshot));
        assert_eq!(
            *sent.borrow(),
            [(
                1,
                Publication::Replace {
                    revision: 5,
                    rows: BTreeMap::from([(1, "keep until complete")])
                }
            )]
        );
        gate.page(&source, 6, 1, [(2, "stale")]).unwrap();
        gate.delta(&source, 9, BTreeMap::from([(4, None)])).unwrap();
        assert_eq!(
            sent.borrow()[1..],
            [
                (
                    1,
                    Publication::Replace {
                        revision: 8,
                        rows: BTreeMap::from([(2, "updated"), (3, "recreated"), (4, "added")])
                    }
                ),
                (
                    1,
                    Publication::Delta {
                        revision: 9,
                        changes: BTreeMap::from([(4, None)])
                    }
                ),
            ]
        );
    }

    #[test]
    fn reconnect_fences_other_hosts_old_connections_and_late_disconnects() {
        let mut sent = Vec::new();
        let mut gate = ProjectionCut::new(|host: &u8, frame| {
            sent.push((*host, frame));
            Ok::<_, ()>(())
        });
        let a = gate.connect(1, cut(3, 1, 1));
        let old_b = gate.connect(2, cut(3, 1, 1));
        let b = gate.connect(2, cut(3, 1, 1));
        for stale in [&a, &old_b] {
            assert_eq!(gate.page(stale, 3, 0, [(1, "old")]), Err(InactiveSource));
            assert_eq!(
                gate.delta(stale, 4, BTreeMap::from([(1, None)])),
                Err(InactiveSource)
            );
            assert_eq!(gate.disconnect(stale), Err(InactiveSource));
            assert!(matches!(
                gate.resync(stale, cut(5, 1, 0)),
                Err(InactiveSource)
            ));
        }
        gate.page(&b, 3, 0, [(1, "current")]).unwrap();
        gate.disconnect(&b).unwrap();
        assert_eq!(gate.delta(&b, 4, BTreeMap::new()), Err(InactiveSource));
        assert_eq!(
            sent,
            [(
                2,
                Publication::Replace {
                    revision: 3,
                    rows: BTreeMap::from([(1, "current")])
                }
            )]
        );
    }

    #[test]
    fn gap_discards_partial_cut_until_authoritative_resync_without_wraparound() {
        let mut sent = Vec::new();
        let mut gate = ProjectionCut::new(|_: &(), frame| {
            sent.push(frame);
            Ok::<_, ()>(())
        });
        let source = gate.connect((), cut(10, 2, 2));
        gate.page(&source, 10, 0, [(1, 1)]).unwrap();
        assert_eq!(
            gate.delta(&source, 12, BTreeMap::new()),
            Err(Gap {
                after: 10,
                received: 12
            })
        );
        assert_eq!(gate.page(&source, 10, 1, [(2, 2)]), Err(ResyncRequired));
        assert_eq!(
            gate.delta(&source, 11, BTreeMap::new()),
            Err(ResyncRequired)
        );
        assert!(matches!(
            gate.resync(&source, cut(11, 1, 0)),
            Err(StaleRevision)
        ));
        let fresh = gate.resync(&source, cut(u64::MAX - 1, 1, 0)).unwrap();
        gate.page(&fresh, u64::MAX - 1, 0, []).unwrap();
        gate.delta(&fresh, u64::MAX, BTreeMap::from([(2, Some(7))]))
            .unwrap();
        for stale in [u64::MAX, 0] {
            assert_eq!(
                gate.delta(&fresh, stale, BTreeMap::new()),
                Err(StaleRevision)
            );
        }
        assert_eq!(
            sent,
            [
                Publication::Replace {
                    revision: u64::MAX - 1,
                    rows: BTreeMap::new()
                },
                Publication::Delta {
                    revision: u64::MAX,
                    changes: BTreeMap::from([(2, Some(7))])
                },
            ]
        );
    }

    #[test]
    fn truncated_or_overlapping_pages_and_failed_publish_require_fresh_reads() {
        let mut sent = Vec::new();
        let mut fail = true;
        let mut gate = ProjectionCut::new(|_: &(), frame| {
            if std::mem::take(&mut fail) {
                return Err("busy");
            }
            sent.push(frame);
            Ok(())
        });
        let source = gate.connect((), cut(1, 2, 2));
        gate.page(&source, 1, 0, [(1, 10)]).unwrap();
        assert_eq!(gate.page(&source, 1, 1, [(1, 20)]), Err(InconsistentRows));
        let retry = gate.resync(&source, cut(1, 1, 2)).unwrap();
        assert_eq!(gate.page(&retry, 1, 0, [(1, 10)]), Err(InconsistentRows));
        let ready = gate.resync(&retry, cut(1, 1, 1)).unwrap();
        assert_eq!(gate.page(&retry, 1, 0, [(1, 10)]), Err(InactiveSource));
        assert_eq!(gate.page(&ready, 1, 0, [(1, 10)]), Err(Publish("busy")));
        assert_eq!(
            gate.delta(&ready, 2, BTreeMap::from([(1, None)])),
            Err(ResyncRequired)
        );
        let recovered = gate.resync(&ready, cut(2, 1, 0)).unwrap();
        gate.page(&recovered, 2, 0, []).unwrap();
        assert_eq!(
            sent,
            [Publication::Replace {
                revision: 2,
                rows: BTreeMap::new()
            }]
        );
    }
}
