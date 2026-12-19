//! Dispatch only actions already approved by the service. The payloads are the
//! service's original command types, not a reduced set of deletion options.

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct ActionKey {
    pub(crate) host: String,
    pub(crate) operation_id: String,
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) enum Action<H, R, B> {
    ClearHistory(H),
    ControlResidual(R),
    RebindRoot(B),
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct ApprovedAction<H, R, B> {
    pub(crate) key: ActionKey,
    pub(crate) action: Action<H, R, B>,
}

#[derive(Default)]
pub(crate) struct Negotiated<'a> {
    pub(crate) host: &'a str,
    pub(crate) clear_history: bool,
    pub(crate) control_residual: bool,
    pub(crate) rebind_root: bool,
}

pub(crate) enum Claim {
    First,
    SameRequest,
    Conflict,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum DispatchError<E> {
    HostChanged,
    Unsupported,
    OperationConflict,
    Record(E),
    Unconfirmed(E),
    Lookup(E),
    Pending,
}

/// A session pinned to the negotiated peer. Implementations must not reconnect
/// to a different peer under the same session. Replies belong to the supplied
/// key; a terminal rejection is a receipt, not a transport error.
pub(crate) trait ConditionalPort<H, R, B> {
    type Receipt;
    type Error;

    fn negotiated(&self) -> Negotiated<'_>;

    /// Durably reserve the operation ID before sending, atomically comparing
    /// the original host, variant and complete arguments on reuse. Never release
    /// a reservation on cancellation, failed delivery or missing receipt.
    fn claim(
        &mut self,
        request: &ApprovedAction<H, R, B>,
    ) -> impl Future<Output = Result<Claim, Self::Error>> + Send;

    fn clear_history(
        &mut self,
        key: &ActionKey,
        args: &H,
    ) -> impl Future<Output = Result<Self::Receipt, Self::Error>> + Send;
    fn control_residual(
        &mut self,
        key: &ActionKey,
        args: &R,
    ) -> impl Future<Output = Result<Self::Receipt, Self::Error>> + Send;
    fn rebind_root(
        &mut self,
        key: &ActionKey,
        args: &B,
    ) -> impl Future<Output = Result<Self::Receipt, Self::Error>> + Send;
    fn lookup(
        &mut self,
        key: &ActionKey,
    ) -> impl Future<Output = Result<Option<Self::Receipt>, Self::Error>> + Send;
}

impl<H, R, B> ApprovedAction<H, R, B> {
    pub(crate) async fn dispatch<P: ConditionalPort<H, R, B>>(
        &self,
        port: &mut P,
    ) -> Result<P::Receipt, DispatchError<P::Error>> {
        let peer = port.negotiated();
        if peer.host != self.key.host {
            return Err(DispatchError::HostChanged);
        }
        let supported = match &self.action {
            Action::ClearHistory(_) => peer.clear_history,
            Action::ControlResidual(_) => peer.control_residual,
            Action::RebindRoot(_) => peer.rebind_root,
        };
        if !supported {
            return Err(DispatchError::Unsupported);
        }

        match port.claim(self).await.map_err(DispatchError::Record)? {
            Claim::Conflict => return Err(DispatchError::OperationConflict),
            Claim::SameRequest => {
                return port
                    .lookup(&self.key)
                    .await
                    .map_err(DispatchError::Lookup)?
                    .ok_or(DispatchError::Pending);
            }
            Claim::First => {}
        }
        match &self.action {
            Action::ClearHistory(args) => port.clear_history(&self.key, args).await,
            Action::ControlResidual(args) => port.control_residual(&self.key, args).await,
            Action::RebindRoot(args) => port.rebind_root(&self.key, args).await,
        }
        .map_err(DispatchError::Unconfirmed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::{Context, Poll, Waker};

    type History = Vec<u64>;
    type Residual = (u64, &'static str);
    type Binding = (u64, &'static str, &'static str);
    type Request = ApprovedAction<History, Residual, Binding>;

    fn request(action: Action<History, Residual, Binding>) -> Request {
        Request {
            key: ActionKey {
                host: "alpha".into(),
                operation_id: "op-7".into(),
            },
            action,
        }
    }

    fn run<T>(future: impl Future<Output = T>) -> T {
        let mut future = std::pin::pin!(future);
        match future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            Poll::Ready(result) => result,
            Poll::Pending => panic!("unexpected suspension in test port"),
        }
    }

    #[derive(Default)]
    struct Session {
        peer: Negotiated<'static>,
        recorded: Option<Request>,
        sent: Vec<Request>,
        queries: Vec<ActionKey>,
        lose_reply: bool,
        receipt: Option<u64>,
        record_failure: bool,
    }

    impl Session {
        fn send(
            &mut self,
            key: &ActionKey,
            action: Action<History, Residual, Binding>,
        ) -> Result<u64, &'static str> {
            let outgoing = Request {
                key: key.clone(),
                action,
            };
            assert!(self.recorded.as_ref() == Some(&outgoing));
            self.sent.push(outgoing);
            if self.lose_reply {
                Err("timeout")
            } else {
                Ok(42)
            }
        }
    }

    impl ConditionalPort<History, Residual, Binding> for Session {
        type Receipt = u64;
        type Error = &'static str;

        fn negotiated(&self) -> Negotiated<'_> {
            Negotiated { ..self.peer }
        }

        async fn claim(&mut self, command: &Request) -> Result<Claim, Self::Error> {
            if self.record_failure {
                return Err("disk full");
            }
            match &self.recorded {
                Some(original) if original == command => Ok(Claim::SameRequest),
                Some(_) => Ok(Claim::Conflict),
                None => {
                    self.recorded = Some(command.clone());
                    Ok(Claim::First)
                }
            }
        }

        async fn clear_history(
            &mut self,
            key: &ActionKey,
            args: &History,
        ) -> Result<u64, Self::Error> {
            self.send(key, Action::ClearHistory(args.clone()))
        }
        async fn control_residual(
            &mut self,
            key: &ActionKey,
            args: &Residual,
        ) -> Result<u64, Self::Error> {
            self.send(key, Action::ControlResidual(*args))
        }
        async fn rebind_root(
            &mut self,
            key: &ActionKey,
            args: &Binding,
        ) -> Result<u64, Self::Error> {
            self.send(key, Action::RebindRoot(*args))
        }
        async fn lookup(&mut self, key: &ActionKey) -> Result<Option<u64>, Self::Error> {
            self.queries.push(key.clone());
            Ok(self.receipt)
        }
    }

    #[test]
    fn each_action_requires_its_own_capability_and_keeps_all_arguments() {
        let commands = [
            request(Action::ClearHistory(vec![17, 4])),
            request(Action::ControlResidual((17, "retain"))),
            request(Action::RebindRoot((17, "old", "new"))),
        ];
        for (index, command) in commands.iter().enumerate() {
            for flags in 0..8 {
                let mut session = Session {
                    peer: Negotiated {
                        host: "alpha",
                        clear_history: flags & 1 != 0,
                        control_residual: flags & 2 != 0,
                        rebind_root: flags & 4 != 0,
                    },
                    ..Session::default()
                };
                let result = run(command.dispatch(&mut session));
                if flags & (1 << index) == 0 {
                    assert_eq!(result, Err(DispatchError::Unsupported));
                    assert!(session.recorded.is_none() && session.sent.is_empty());
                } else {
                    assert_eq!(result, Ok(42));
                    assert!(session.sent == std::slice::from_ref(command));
                }
                assert!(session.queries.is_empty());
            }
        }
    }

    #[test]
    fn switching_hosts_or_failing_to_record_cannot_issue_a_command() {
        let command = request(Action::ClearHistory(vec![9]));
        let mut session = Session::default();
        session.peer.host = "beta";
        for supported in [false, true] {
            session.peer.clear_history = supported;
            assert_eq!(
                run(command.dispatch(&mut session)),
                Err(DispatchError::HostChanged)
            );
        }
        assert!(session.recorded.is_none());
        session.peer.host = "alpha";
        session.record_failure = true;
        assert_eq!(
            run(command.dispatch(&mut session)),
            Err(DispatchError::Record("disk full"))
        );
        assert!(session.sent.is_empty() && session.queries.is_empty());
        session.record_failure = false;
        assert_eq!(run(command.dispatch(&mut session)), Ok(42));
        assert!(session.sent == [command]);
    }

    #[test]
    fn lost_reply_survives_reconnect_and_never_turns_into_another_write() {
        let command = request(Action::RebindRoot((17, "old", "new")));
        let mut session = Session {
            lose_reply: true,
            ..Session::default()
        };
        session.peer.host = "alpha";
        session.peer.rebind_root = true;
        assert_eq!(
            run(command.dispatch(&mut session)),
            Err(DispatchError::Unconfirmed("timeout"))
        );
        assert!(session.sent == std::slice::from_ref(&command));

        let mut next = Session {
            recorded: session.recorded,
            ..Session::default()
        };
        next.peer.host = "beta";
        next.peer.rebind_root = true;
        assert_eq!(
            run(command.dispatch(&mut next)),
            Err(DispatchError::HostChanged)
        );
        next.peer.host = "alpha";
        let changed = request(Action::RebindRoot((17, "old", "elsewhere")));
        assert_eq!(
            run(changed.dispatch(&mut next)),
            Err(DispatchError::OperationConflict)
        );
        assert!(next.queries.is_empty());
        assert_eq!(
            run(command.dispatch(&mut next)),
            Err(DispatchError::Pending)
        );
        next.receipt = Some(73);
        assert_eq!(run(command.dispatch(&mut next)), Ok(73));
        assert!(next.queries == [command.key.clone(), command.key]);
        assert!(next.sent.is_empty());
    }
}
