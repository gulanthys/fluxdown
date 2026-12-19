use std::collections::{HashMap, hash_map::Entry};
use std::net::SocketAddr;
use std::sync::Arc;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) struct LowId(u32);

impl LowId {
    pub(crate) fn new(id: u32) -> Option<Self> {
        (1..1 << 24).contains(&id).then_some(Self(id))
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) enum PeerIdentity {
    #[cfg(test)]
    BitTorrent([u8; 20]),
    Ed2kLowId {
        server: SocketAddr,
        id: LowId,
    },
}

/// The adapter reports the immutable origin of the handle, not the current task
/// or the server to which the client has since reconnected.
pub(crate) trait PeerHandle {
    type Task: Eq;

    fn origin(&self) -> (&Self::Task, u64);
    fn identity(&self) -> PeerIdentity;
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum PeerRejection {
    WrongOrigin,
    WrongNetwork,
    Occupied,
    StaleRegistration,
    Returning,
}

/// Retain this in the original generation's callbacks. A network key alone is
/// never authority to operate on a handle, even if the key has been reused.
#[derive(Clone, Debug)]
pub(crate) struct PeerRegistration {
    network: PeerIdentity,
    incarnation: Arc<()>,
}

impl PeerRegistration {
    pub(crate) fn network(&self) -> PeerIdentity {
        self.network
    }
}

struct Slot<H> {
    incarnation: Arc<()>,
    // None reserves the network while the adapter returns the handle.
    handle: Option<H>,
}

pub(crate) struct PeerOwnership<H> {
    slots: HashMap<PeerIdentity, Slot<H>>,
}

impl<H: PeerHandle> Default for PeerOwnership<H> {
    fn default() -> Self {
        Self::new()
    }
}

impl<H: PeerHandle> PeerOwnership<H> {
    pub(crate) fn new() -> Self {
        Self {
            slots: HashMap::new(),
        }
    }

    pub(crate) fn register(
        &mut self,
        task: &H::Task,
        generation: u64,
        network: PeerIdentity,
        handle: H,
    ) -> Result<PeerRegistration, (PeerRejection, H)> {
        if handle.origin() != (task, generation) {
            return Err((PeerRejection::WrongOrigin, handle));
        }
        if handle.identity() != network {
            return Err((PeerRejection::WrongNetwork, handle));
        }
        let Entry::Vacant(entry) = self.slots.entry(network) else {
            return Err((PeerRejection::Occupied, handle));
        };
        let incarnation = Arc::new(());
        entry.insert(Slot {
            incarnation: Arc::clone(&incarnation),
            handle: Some(handle),
        });
        Ok(PeerRegistration {
            network,
            incarnation,
        })
    }

    fn slot(
        &mut self,
        registration: &PeerRegistration,
        observed: PeerIdentity,
    ) -> Result<&mut Slot<H>, PeerRejection> {
        if registration.network != observed {
            return Err(PeerRejection::WrongNetwork);
        }
        self.slots
            .get_mut(&observed)
            .filter(|slot| Arc::ptr_eq(&registration.incarnation, &slot.incarnation))
            .ok_or(PeerRejection::StaleRegistration)
    }

    pub(crate) fn with_peer<T>(
        &mut self,
        registration: &PeerRegistration,
        observed: PeerIdentity,
        operate: impl FnOnce(&H) -> T,
    ) -> Result<T, PeerRejection> {
        let handle = self
            .slot(registration, observed)?
            .handle
            .as_ref()
            .ok_or(PeerRejection::Returning)?;
        Ok(operate(handle))
    }

    pub(crate) fn begin_return(
        &mut self,
        registration: &PeerRegistration,
        observed: PeerIdentity,
    ) -> Result<PeerReturn<H>, PeerRejection> {
        let handle = self
            .slot(registration, observed)?
            .handle
            .take()
            .ok_or(PeerRejection::Returning)?;
        Ok(PeerReturn {
            registration: registration.clone(),
            handle,
        })
    }

    pub(crate) fn consume(
        &mut self,
        receipt: PeerReceipt,
    ) -> Result<(), (PeerRejection, PeerReceipt)> {
        match self.slots.entry(receipt.0.network) {
            Entry::Occupied(entry)
                if Arc::ptr_eq(&entry.get().incarnation, &receipt.0.incarnation) =>
            {
                entry.remove();
                Ok(())
            }
            _ => Err((PeerRejection::StaleRegistration, receipt)),
        }
    }
}

#[must_use = "return the handle or retain it to retry; its network is still reserved"]
#[derive(Debug)]
pub(crate) struct PeerReturn<H> {
    registration: PeerRegistration,
    handle: H,
}

impl<H> PeerReturn<H> {
    /// A terminal operation (e.g. closing a oneshot) consumes the handle even
    /// when its recipient is gone. There is no recoverable handle to retry.
    pub(crate) fn release(self, finish: impl FnOnce(H)) -> PeerReceipt {
        match self.try_release(|handle| {
            finish(handle);
            Ok::<_, (std::convert::Infallible, H)>(())
        }) {
            Ok(receipt) => receipt,
            Err((never, _)) => match never {},
        }
    }

    /// Run outside the registry lock. A failed transfer retains both the
    /// original handle and the right to retry, never a completion receipt.
    pub(crate) fn try_release<E>(
        self,
        release: impl FnOnce(H) -> Result<(), (E, H)>,
    ) -> Result<PeerReceipt, (E, Self)> {
        let Self {
            registration,
            handle,
        } = self;
        match release(handle) {
            Ok(()) => Ok(PeerReceipt(registration)),
            Err((error, handle)) => Err((
                error,
                Self {
                    registration,
                    handle,
                },
            )),
        }
    }
}

#[must_use = "consume the receipt in its original registry to release the network"]
#[derive(Debug)]
pub(crate) struct PeerReceipt(PeerRegistration);

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc::{self, Receiver, Sender};

    #[derive(Debug)]
    struct Handle {
        task: u64,
        generation: u64,
        network: PeerIdentity,
        messages: Sender<u8>,
    }

    impl PeerHandle for Handle {
        type Task = u64;

        fn origin(&self) -> (&u64, u64) {
            (&self.task, self.generation)
        }

        fn identity(&self) -> PeerIdentity {
            self.network
        }
    }

    fn open(task: u64, generation: u64, network: PeerIdentity) -> (Handle, Receiver<u8>) {
        let (messages, receiver) = mpsc::channel();
        (
            Handle {
                task,
                generation,
                network,
                messages,
            },
            receiver,
        )
    }

    fn hand_back(
        pending: PeerReturn<Handle>,
        sink: &Sender<Handle>,
    ) -> Result<PeerReceipt, ((), PeerReturn<Handle>)> {
        pending.try_release(|handle| sink.send(handle).map_err(|error| ((), error.0)))
    }

    #[test]
    fn failed_return_and_unconsumed_receipt_both_exclude_same_hash() {
        let mut peers = PeerOwnership::new();
        let hash = PeerIdentity::BitTorrent([7; 20]);
        let (first, inbox) = open(2, 4, hash);
        let original = peers.register(&2, 4, hash, first).unwrap();
        let (next, next_inbox) = open(2, 5, hash);
        let (reason, next) = peers.register(&2, 5, hash, next).unwrap_err();
        assert_eq!(reason, PeerRejection::Occupied);
        let pending = peers.begin_return(&original, hash).unwrap();
        let (closed, receiver) = mpsc::channel();
        drop(receiver);
        let ((), pending) = hand_back(pending, &closed).unwrap_err();
        assert_eq!(
            peers.begin_return(&original, hash).unwrap_err(),
            PeerRejection::Returning
        );
        assert_eq!(
            peers.with_peer(&original, hash, |h| h.messages.send(1)),
            Err(PeerRejection::Returning)
        );
        let (reason, next) = peers.register(&2, 5, hash, next).unwrap_err();
        assert_eq!(reason, PeerRejection::Occupied);

        let (sink, returned) = mpsc::channel();
        let receipt = hand_back(pending, &sink).unwrap();
        returned.try_recv().unwrap().messages.send(4).unwrap();
        assert_eq!(inbox.try_recv().unwrap(), 4);
        let (reason, next) = peers.register(&2, 5, hash, next).unwrap_err();
        assert_eq!(reason, PeerRejection::Occupied);
        peers.consume(receipt).unwrap();
        let successor = peers.register(&2, 5, hash, next).unwrap();
        assert_eq!(
            peers.begin_return(&original, hash).unwrap_err(),
            PeerRejection::StaleRegistration
        );
        peers
            .with_peer(&successor, hash, |h| h.messages.send(5))
            .unwrap()
            .unwrap();
        assert_eq!(next_inbox.try_recv().unwrap(), 5);
    }

    #[test]
    fn receipt_cannot_remove_another_registrys_identical_binding() {
        let mut first = PeerOwnership::new();
        let mut second = PeerOwnership::new();
        let hash = PeerIdentity::BitTorrent([3; 20]);
        let (a, _inbox) = open(1, 1, hash);
        let (b, inbox) = open(1, 1, hash);
        let original = first.register(&1, 1, hash, a).unwrap();
        let other = second.register(&1, 1, hash, b).unwrap();
        let (sink, _returned) = mpsc::channel();
        let receipt = hand_back(first.begin_return(&original, hash).unwrap(), &sink).unwrap();
        let (reason, receipt) = second.consume(receipt).unwrap_err();
        assert_eq!(reason, PeerRejection::StaleRegistration);
        second
            .with_peer(&other, hash, |h| h.messages.send(9))
            .unwrap()
            .unwrap();
        assert_eq!(inbox.try_recv().unwrap(), 9);
        first.consume(receipt).unwrap();
    }

    #[test]
    fn closed_callback_releases_only_after_its_receipt() {
        let mut peers = PeerOwnership::default();
        let network = PeerIdentity::Ed2kLowId {
            server: SocketAddr::from(([192, 0, 2, 1], 4661)),
            id: LowId::new(7).unwrap(),
        };
        let (handle, inbox) = open(11, 2, network);
        let ticket = peers.register(&11, 2, network, handle).unwrap();
        let receipt = peers
            .begin_return(&ticket, ticket.network())
            .unwrap()
            .release(drop);
        assert_eq!(inbox.try_recv(), Err(mpsc::TryRecvError::Disconnected));
        let (next, _receiver) = open(12, 3, network);
        let (reason, next) = peers.register(&12, 3, network, next).unwrap_err();
        assert_eq!(reason, PeerRejection::Occupied);
        peers.consume(receipt).unwrap();
        peers.register(&12, 3, network, next).unwrap();
        assert_eq!(
            peers.begin_return(&ticket, network).unwrap_err(),
            PeerRejection::StaleRegistration
        );
    }

    #[test]
    fn low_id_cannot_follow_reconnect_or_change_origin() {
        let mut peers = PeerOwnership::new();
        let low = |port| PeerIdentity::Ed2kLowId {
            server: SocketAddr::from(([192, 0, 2, 1], port)),
            id: LowId::new(42).unwrap(),
        };
        let a = low(4661);
        let b = low(4662);
        let (handle, inbox) = open(8, 2, a);
        let (reason, handle) = peers.register(&8, 3, a, handle).unwrap_err();
        assert_eq!(reason, PeerRejection::WrongOrigin);
        let (reason, handle) = peers.register(&9, 2, a, handle).unwrap_err();
        assert_eq!(reason, PeerRejection::WrongOrigin);
        let (reason, handle) = peers.register(&8, 2, b, handle).unwrap_err();
        assert_eq!(reason, PeerRejection::WrongNetwork);
        let original = peers.register(&8, 2, a, handle).unwrap();
        assert_eq!(
            peers.with_peer(&original, b, |h| h.messages.send(0)),
            Err(PeerRejection::WrongNetwork)
        );
        assert_eq!(
            peers.begin_return(&original, b).unwrap_err(),
            PeerRejection::WrongNetwork
        );
        peers
            .with_peer(&original, a, |h| h.messages.send(42))
            .unwrap()
            .unwrap();
        assert_eq!(inbox.try_recv().unwrap(), 42);
        let (sink, returned) = mpsc::channel();
        let receipt = hand_back(peers.begin_return(&original, a).unwrap(), &sink).unwrap();
        peers.consume(receipt).unwrap();
        assert_eq!(returned.try_recv().unwrap().identity(), a);
        assert!(LowId::new(0).is_none());
        assert!(LowId::new((1 << 24) - 1).is_some());
        assert!(LowId::new(1 << 24).is_none());
    }
}
