use std::mem;
use std::sync::{Arc, Mutex};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AttemptUnavailable {
    Disconnected,
    AlreadyAccepted,
}

/// The RPC owns only the right to withdraw an unaccepted request.
#[must_use = "keep the guard alive while the RPC is waiting for acceptance"]
pub(crate) struct RpcWait<T>(Arc<FirstAttempt<T>>);

/// Share this offer between routes, not the first-send request itself.
pub(crate) struct FirstAttempt<T> {
    slot: Mutex<Result<T, AttemptUnavailable>>,
}

impl<T> FirstAttempt<T> {
    pub(crate) fn offer(request: T) -> (RpcWait<T>, Arc<Self>) {
        let attempt = Arc::new(Self {
            slot: Mutex::new(Ok(request)),
        });
        (RpcWait(Arc::clone(&attempt)), attempt)
    }

    /// Moves the actual request to the download owner, even if its first send
    /// later fails. No RPC deadline or cancellation handle follows it.
    pub(crate) fn accept(&self) -> Result<T, AttemptUnavailable> {
        self.take_once(AttemptUnavailable::AlreadyAccepted)
    }

    fn take_once(&self, terminal: AttemptUnavailable) -> Result<T, AttemptUnavailable> {
        // Neither sending nor dropping T runs under the lock.
        let mut slot = self.slot.lock().expect("first attempt slot poisoned");
        if let Err(reason) = *slot {
            return Err(reason);
        }
        mem::replace(&mut *slot, Err(terminal))
    }
}

impl<T> Drop for RpcWait<T> {
    fn drop(&mut self) {
        // An accepted request is already outside the slot and belongs to the run.
        if let Ok(unsent) = self.0.take_once(AttemptUnavailable::Disconnected) {
            drop(unsent);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{AttemptUnavailable, FirstAttempt};
    use std::sync::{Barrier, mpsc};
    use std::thread;
    use std::time::Duration;

    #[test]
    fn disconnect_withdraws_and_releases_unaccepted_request() {
        let (send, recv) = mpsc::channel::<u8>();
        let (wait, attempt) = FirstAttempt::offer(send);
        drop(wait);

        assert_eq!(recv.try_recv(), Err(mpsc::TryRecvError::Disconnected));
        for _ in 0..2 {
            assert_eq!(
                attempt.accept().unwrap_err(),
                AttemptUnavailable::Disconnected
            );
        }
    }

    #[test]
    fn rpc_timeout_does_not_stop_accepted_download() {
        let (send, body) = mpsc::channel();
        let (wait, attempt) = FirstAttempt::offer(send);
        let (accepted, ack) = mpsc::channel();
        let (resume, gate) = mpsc::channel();
        let route = attempt.clone();
        let worker = thread::spawn(move || {
            let request = route.accept().unwrap();
            accepted.send(()).unwrap();
            gate.recv().unwrap();
            request.send(b"body").unwrap();
        });

        ack.recv().unwrap();
        assert_eq!(
            body.recv_timeout(Duration::ZERO),
            Err(mpsc::RecvTimeoutError::Timeout)
        );
        drop(wait);
        resume.send(()).unwrap();
        worker.join().unwrap();
        assert_eq!(body.recv().unwrap(), b"body");
        assert_eq!(
            attempt.accept().unwrap_err(),
            AttemptUnavailable::AlreadyAccepted
        );
    }

    #[test]
    fn competing_routes_send_once() {
        const ROUTES: usize = 8;
        let (send, recv) = mpsc::channel();
        let (wait, attempt) = FirstAttempt::offer(send);
        let start = Barrier::new(ROUTES);
        thread::scope(|scope| {
            for id in 0..ROUTES {
                let route = &attempt;
                let start = &start;
                scope.spawn(move || {
                    start.wait();
                    match route.accept() {
                        Ok(request) => request.send(id).unwrap(),
                        Err(reason) => assert_eq!(reason, AttemptUnavailable::AlreadyAccepted),
                    }
                });
            }
        });
        assert!(recv.try_recv().unwrap() < ROUTES);
        assert_eq!(recv.try_recv(), Err(mpsc::TryRecvError::Disconnected));
        drop(wait);
        assert_eq!(
            attempt.accept().unwrap_err(),
            AttemptUnavailable::AlreadyAccepted
        );
    }

    #[test]
    fn failed_first_send_does_not_reopen_offer() {
        let (send, peer) = mpsc::channel();
        let (wait, attempt) = FirstAttempt::offer(send);
        drop(peer);
        assert_eq!(attempt.accept().unwrap().send(42), Err(mpsc::SendError(42)));
        assert_eq!(
            attempt.accept().unwrap_err(),
            AttemptUnavailable::AlreadyAccepted
        );
        drop(wait);
        assert_eq!(
            attempt.accept().unwrap_err(),
            AttemptUnavailable::AlreadyAccepted
        );
    }

    #[test]
    fn disconnect_racing_accept_has_one_terminal_outcome() {
        let (send, recv) = mpsc::channel();
        let (wait, attempt) = FirstAttempt::offer(send);
        let start = Barrier::new(2);
        let result = thread::scope(|scope| {
            let barrier = &start;
            scope.spawn(move || {
                barrier.wait();
                drop(wait);
            });
            start.wait();
            attempt.accept()
        });
        match result {
            Ok(request) => {
                request.send(1).unwrap();
                assert_eq!(recv.try_recv(), Ok(1));
                assert_eq!(
                    attempt.accept().unwrap_err(),
                    AttemptUnavailable::AlreadyAccepted
                );
            }
            Err(reason) => {
                assert_eq!(reason, AttemptUnavailable::Disconnected);
                assert_eq!(recv.try_recv(), Err(mpsc::TryRecvError::Disconnected));
                assert_eq!(attempt.accept().unwrap_err(), reason);
            }
        }
    }
}
