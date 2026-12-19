use std::io;
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TrySendError};
use std::thread;
use std::time::Duration;

/// Identity is local to this particular connection, not a reusable host name or slot.
#[derive(Clone)]
pub(crate) struct Connection(Arc<()>);

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Rejected<C> {
    StaleConnection(C),
    Busy(C),
    HostClosed(C),
}

type Order<C, R> = (C, SyncSender<R>);
type Receipt<R> = (SyncSender<R>, R);

pub(crate) struct HostInbox<C, R> {
    orders: Receiver<Order<C, R>>,
    receipts: SyncSender<Receipt<R>>,
}

/// The destination travels with the accepted operation, never through a lookup of
/// the current connection. A reply cannot outlive its host or be used twice.
pub(crate) struct Reply<'a, R> {
    receipts: &'a SyncSender<Receipt<R>>,
    destination: SyncSender<R>,
}

impl<C, R> HostInbox<C, R> {
    /// End of input means admission has closed and all accepted orders were read.
    pub(crate) fn recv(&self) -> Option<(C, Reply<'_, R>)> {
        self.orders.recv().ok().map(|(command, destination)| {
            (
                command,
                Reply {
                    receipts: &self.receipts,
                    destination,
                },
            )
        })
    }
}

impl<R> Reply<'_, R> {
    pub(crate) fn send(self, receipt: R) -> Result<(), R> {
        self.receipts
            .send((self.destination, receipt))
            .map_err(|err| err.0.1)
    }
}

pub(crate) struct HostDrain<C, R, E> {
    orders: SyncSender<Order<C, R>>,
    current: Option<Connection>,
    pending: PendingHost<E>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum HostFailure<E> {
    Host(E),
    Panicked,
    SupervisorLost,
}

#[must_use = "retain the exit observer until the host has joined"]
pub(crate) struct PendingHost<E> {
    exit: Receiver<Result<(), HostFailure<E>>>,
}

impl<C: Send + 'static, R: Send + 'static, E: Send + 'static> HostDrain<C, R, E> {
    /// The supervisor owns the lease independently of both the session and the
    /// caller waiting for shutdown. The host must consume its inbox through EOF.
    pub(crate) fn start<L: Send + 'static>(
        lease: L,
        order_capacity: usize,
        receipt_capacity: usize,
        run: impl FnOnce(HostInbox<C, R>) -> Result<(), E> + Send + 'static,
    ) -> io::Result<Self> {
        let (orders, input) = mpsc::sync_channel(order_capacity);
        let (receipts, output) = mpsc::sync_channel(receipt_capacity);
        let (started, ready) = mpsc::sync_channel(1);
        let (finished, exit) = mpsc::sync_channel(1);
        let supervisor = thread::Builder::new()
            .name("mobile-host-drain".into())
            .spawn(move || {
                let outcome = thread::scope(|scope| {
                    let inbox = HostInbox {
                        orders: input,
                        receipts,
                    };
                    let host = match thread::Builder::new()
                        .name("mobile-local-host".into())
                        .spawn_scoped(scope, move || run(inbox))
                    {
                        Ok(host) => host,
                        Err(err) => {
                            if let Err(failed) = started.send(Err(err)) {
                                eprintln!("mobile host startup observer closed: {:?}", failed.0);
                            }
                            return None;
                        }
                    };
                    if started.send(Ok(())).is_err() {
                        // The owner has gone away; its command sender closes admission.
                        eprintln!("mobile host startup observer closed");
                    }
                    // Drain *before* joining. Each destination has one slot and one
                    // producer, so even an abandoned reader cannot block this pump.
                    for (destination, receipt) in output {
                        if destination.send(receipt).is_err() {
                            // Session detached after acceptance. Never retry on a new session.
                            continue;
                        }
                    }
                    Some(match host.join() {
                        Ok(result) => result.map_err(HostFailure::Host),
                        Err(_) => Err(HostFailure::Panicked),
                    })
                });
                drop(lease);
                if let Some(outcome) = outcome
                    && let Err(mpsc::SendError(Err(_))) = finished.send(outcome)
                {
                    eprintln!("mobile host failed after its exit observer closed");
                }
            })?;
        // Deliberately independent of the observer: dropping it must not abort the drain.
        drop(supervisor);
        ready
            .recv()
            .map_err(|_| io::Error::other("mobile host supervisor lost during startup"))??;
        Ok(Self {
            orders,
            current: None,
            pending: PendingHost { exit },
        })
    }

    pub(crate) fn connect(&mut self) -> Connection {
        let connection = Connection(Arc::new(()));
        self.current = Some(connection.clone());
        connection
    }

    fn owns(&self, connection: &Connection) -> bool {
        self.current
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(&current.0, &connection.0))
    }

    pub(crate) fn disconnect(&mut self, connection: &Connection) -> bool {
        if !self.owns(connection) {
            return false;
        }
        self.current = None;
        true
    }

    pub(crate) fn try_submit(
        &self,
        connection: &Connection,
        command: C,
    ) -> Result<Receiver<R>, Rejected<C>> {
        if !self.owns(connection) {
            return Err(Rejected::StaleConnection(command));
        }
        let (destination, receipt) = mpsc::sync_channel(1);
        match self.orders.try_send((command, destination)) {
            Ok(()) => Ok(receipt),
            Err(TrySendError::Full((command, _))) => Err(Rejected::Busy(command)),
            Err(TrySendError::Disconnected((command, _))) => Err(Rejected::HostClosed(command)),
        }
    }

    /// Both host replacement and final shutdown stop admission by consuming the
    /// sole sender. No stop message has to compete for a slot in a full queue.
    pub(crate) fn begin_drain(self) -> PendingHost<E> {
        drop(self.orders);
        self.pending
    }
}

impl<E> PendingHost<E> {
    /// A timeout hands back the same observer. The pump keeps running even if the
    /// caller cannot poll again immediately (e.g. the app is backgrounded).
    pub(crate) fn wait(self, timeout: Duration) -> Result<Result<(), HostFailure<E>>, Self> {
        match self.exit.recv_timeout(timeout) {
            Ok(result) => Ok(result),
            Err(RecvTimeoutError::Timeout) => Err(self),
            Err(RecvTimeoutError::Disconnected) => Ok(Err(HostFailure::SupervisorLost)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIMIT: Duration = Duration::from_secs(3);
    type Host = HostDrain<u32, u32, &'static str>;

    struct Lease(SyncSender<()>);

    impl Drop for Lease {
        fn drop(&mut self) {
            if self.0.send(()).is_err() && !thread::panicking() {
                eprintln!("lease observer closed");
            }
        }
    }

    fn joined(pending: PendingHost<&'static str>) -> Result<(), HostFailure<&'static str>> {
        pending
            .wait(LIMIT)
            .unwrap_or_else(|_| panic!("host did not join"))
    }

    #[test]
    fn timeout_keeps_draining_without_polling_and_holds_lease_past_receipt_eof() {
        let (released, lease) = mpsc::sync_channel(1);
        let (resume, start) = mpsc::sync_channel(1);
        let (at_exit, drained) = mpsc::sync_channel(1);
        let (finish, gate) = mpsc::sync_channel(1);
        let mut host = Host::start(Lease(released), 3, 0, move |inbox| {
            start.recv_timeout(LIMIT).unwrap();
            while let Some((command, reply)) = inbox.recv() {
                reply.send(command + 1).unwrap();
            }
            drop(inbox);
            at_exit.send(()).unwrap();
            gate.recv_timeout(LIMIT).unwrap();
            Ok(())
        })
        .unwrap();
        let session = host.connect();
        let first = host.try_submit(&session, 1).unwrap();
        let second = host.try_submit(&session, 2).unwrap();
        let third = host.try_submit(&session, 3).unwrap();
        assert_eq!(host.try_submit(&session, 4).unwrap_err(), Rejected::Busy(4));
        let pending = host.begin_drain().wait(Duration::ZERO).unwrap_err();
        resume.send(()).unwrap();
        drained.recv_timeout(LIMIT).unwrap();
        assert_eq!(lease.try_recv(), Err(mpsc::TryRecvError::Empty));
        let pending = pending.wait(Duration::ZERO).unwrap_err();
        finish.send(()).unwrap();
        assert_eq!(joined(pending), Ok(()));
        lease.try_recv().unwrap();
        assert_eq!(first.try_recv(), Ok(2));
        assert_eq!(second.try_recv(), Ok(3));
        assert_eq!(third.try_recv(), Ok(4));
    }

    #[test]
    fn disconnect_preserves_accepted_work_and_never_retargets_its_receipt() {
        let (resume, start) = mpsc::sync_channel(1);
        let mut host = Host::start((), 3, 1, move |inbox| {
            start.recv_timeout(LIMIT).unwrap();
            let mut total = 0;
            while let Some((value, reply)) = inbox.recv() {
                total += value;
                reply.send(total).unwrap();
            }
            Ok(())
        })
        .unwrap();
        let old = host.connect();
        drop(host.try_submit(&old, 10).unwrap());
        let old_receipt = host.try_submit(&old, 20).unwrap();
        assert!(host.disconnect(&old));
        let new = host.connect();
        assert!(!host.disconnect(&old));
        assert_eq!(
            host.try_submit(&old, 40).unwrap_err(),
            Rejected::StaleConnection(40)
        );
        let new_receipt = host.try_submit(&new, 1).unwrap();
        resume.send(()).unwrap();
        assert_eq!(joined(host.begin_drain()), Ok(()));
        assert_eq!(old_receipt.try_recv(), Ok(30));
        assert_eq!(new_receipt.try_recv(), Ok(31));
    }

    #[test]
    fn full_receipt_queue_recovers_even_after_the_waiter_detaches() {
        struct ReceiptGate(Option<Receiver<()>>);
        impl Drop for ReceiptGate {
            fn drop(&mut self) {
                if let Some(gate) = self.0.take() {
                    gate.recv_timeout(LIMIT).unwrap();
                }
            }
        }

        let (released, lease) = mpsc::sync_channel(1);
        let (resume, start) = mpsc::sync_channel(1);
        let (unblock, gate) = mpsc::sync_channel(1);
        let (full, observed) = mpsc::sync_channel(1);
        let mut host =
            HostDrain::<(), ReceiptGate, ()>::start(Lease(released), 3, 1, move |inbox| {
                start.recv_timeout(LIMIT).unwrap();
                let mut gate = Some(gate);
                let mut count = 0;
                while let Some(((), reply)) = inbox.recv() {
                    reply.send(ReceiptGate(gate.take())).map_err(|_| ())?;
                    count += 1;
                    if count == 2 {
                        // The abandoned first reply blocks the pump in Drop; the
                        // second occupies the queue's only slot until it resumes.
                        full.send(()).unwrap();
                    }
                }
                Ok(())
            })
            .unwrap();
        let session = host.connect();
        drop(host.try_submit(&session, ()).unwrap());
        let second = host.try_submit(&session, ()).unwrap();
        let third = host.try_submit(&session, ()).unwrap();
        resume.send(()).unwrap();
        observed.recv_timeout(LIMIT).unwrap();
        let pending = match host.begin_drain().wait(Duration::ZERO) {
            Err(pending) => pending,
            Ok(result) => panic!("exit reported while the receipt queue was full: {result:?}"),
        };
        drop(pending);
        assert_eq!(lease.try_recv(), Err(mpsc::TryRecvError::Empty));
        unblock.send(()).unwrap();
        lease.recv_timeout(LIMIT).unwrap();
        drop(second.try_recv().unwrap());
        drop(third.try_recv().unwrap());
    }

    #[test]
    fn host_panic_is_not_a_clean_shutdown() {
        let host = Host::start((), 1, 1, |inbox| {
            assert!(inbox.recv().is_none());
            panic!("host failed during shutdown");
        })
        .unwrap();
        assert_eq!(joined(host.begin_drain()), Err(HostFailure::Panicked));
    }

    #[test]
    fn replacement_rejects_old_host_identity_and_reports_host_failure() {
        let mut old = Host::start((), 1, 1, |inbox| {
            assert!(inbox.recv().is_none());
            Ok(())
        })
        .unwrap();
        let old_connection = old.connect();
        assert_eq!(joined(old.begin_drain()), Ok(()));
        let (closed, observed) = mpsc::sync_channel(1);
        let mut new = Host::start((), 1, 1, move |inbox| {
            drop(inbox);
            closed.send(()).unwrap();
            Err("flush failed")
        })
        .unwrap();
        let current = new.connect();
        observed.recv_timeout(LIMIT).unwrap();
        assert_eq!(
            new.try_submit(&old_connection, 1).unwrap_err(),
            Rejected::StaleConnection(1)
        );
        assert_eq!(
            new.try_submit(&current, 2).unwrap_err(),
            Rejected::HostClosed(2)
        );
        assert_eq!(
            joined(new.begin_drain()),
            Err(HostFailure::Host("flush failed"))
        );
    }
}
