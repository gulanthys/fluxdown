//! The session, ID, writer and callback FIFO have one linearization point. Never
//! hold the state lock while waiting for I/O. Only a partially sent frame forces
//! retirement of the shared session on cancellation.

use std::collections::{HashSet, VecDeque};
use std::net::SocketAddr;
use std::sync::Arc;

use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::net::tcp::OwnedWriteHalf;
use tokio::sync::{Mutex, oneshot};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::peer_ownership::{
    LowId as NetworkLowId, PeerHandle, PeerIdentity, PeerOwnership, PeerRegistration,
};
use super::{
    CALLBACK_TIMEOUT, Ed2kClient, LOWID_THRESHOLD, OP_CALLBACKREQUEST, OP_HELLOANSWER,
    build_hello_answer, proto,
};
use crate::downloader::DownloadError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct LowId {
    pub(super) id: u32,
    pub(super) session: u64,
    pub(super) server: SocketAddr,
}

impl LowId {
    pub(crate) fn id(self) -> u32 {
        self.id
    }

    #[cfg(test)]
    pub(crate) fn fixture(id: u32) -> Self {
        Self {
            id,
            session: 1,
            server: ([127, 0, 0, 1], 4661).into(),
        }
    }
}

pub(super) struct Server {
    pub generation: u64,
    pub addr: String,
    pub endpoint: SocketAddr,
    pub client_id: u32,
    pub writer: Arc<Mutex<OwnedWriteHalf>>,
    pub stop: CancellationToken,
}

impl Server {
    pub fn accepts(&self, source: LowId) -> bool {
        self.generation == source.session
            && self.endpoint == source.server
            && self.client_id >= LOWID_THRESHOLD
    }
}

fn network(server: SocketAddr, id: u32) -> Option<PeerIdentity> {
    Some(PeerIdentity::Ed2kLowId {
        server,
        id: NetworkLowId::new(id)?,
    })
}

struct Callback {
    network: PeerIdentity,
    generation: u64,
    token: u64,
    deadline: Instant,
    cancel: CancellationToken,
    sender: oneshot::Sender<Result<TcpStream, DownloadError>>,
}

impl PeerHandle for Callback {
    // The request, not the shared listener or a download, owns this oneshot.
    type Task = u64;

    fn origin(&self) -> (&u64, u64) {
        (&self.token, self.generation)
    }

    fn identity(&self) -> PeerIdentity {
        self.network
    }
}

type CallbackQueue = VecDeque<Option<PeerRegistration>>;

#[must_use = "close retired callbacks after releasing the session lock"]
pub(super) struct Retired(CallbackQueue);

impl Retired {
    pub(super) fn close(self, client: &Ed2kClient) {
        for ticket in self.0.into_iter().flatten() {
            client.close_callback(ticket);
        }
    }
}

#[derive(Default)]
pub(super) struct Sessions {
    pub current: Option<Server>,
    pub generation: u64,
    pub route: CancellationToken,
    pub listener: Option<tokio::task::JoinHandle<()>>,
    pub retired_listener: Option<tokio::task::JoinHandle<()>>,
    pub users: usize,
    pub downloads: usize,
    pub reconnect: CancellationToken,
    next_token: u64,
    peers: PeerOwnership<Callback>,
    // Only the order on the wire lives here. A cancelled request still has
    // one position in the server's ID-less rejection sequence.
    pending: CallbackQueue,
    // HELLO has neither our token nor the session generation. Once sent, the
    // same server/LowID cannot be safely reissued after a disconnect or timeout.
    spent: HashSet<PeerIdentity>,
}

fn unavailable() -> DownloadError {
    DownloadError::Ed2k("eD2K callback is stale or ambiguous".into())
}

impl Sessions {
    pub fn retire(&mut self) -> Retired {
        if let Some(server) = self.current.take() {
            server.stop.cancel();
        }
        Retired(std::mem::take(&mut self.pending))
    }

    pub fn change_route(&mut self) -> Retired {
        self.route.cancel();
        self.route = CancellationToken::new();
        self.retire()
    }

    pub fn update_id(&mut self, client_id: u32) -> Option<Retired> {
        let server = self.current.as_mut()?;
        if server.client_id == client_id {
            return None;
        }
        if self.pending.is_empty() {
            server.client_id = client_id;
            None
        } else {
            // There is no way to distinguish delayed ID-less rejections from
            // replies to a fresh callback sequence on the same TCP connection.
            Some(self.retire())
        }
    }

    pub fn take_oldest(&mut self) -> Option<PeerRegistration> {
        self.pending.pop_front().flatten()
    }

    pub fn install(
        &mut self,
        addr: String,
        endpoint: SocketAddr,
        client_id: u32,
        writer: OwnedWriteHalf,
    ) -> Result<(u64, CancellationToken), DownloadError> {
        self.generation = self.generation.checked_add(1).ok_or_else(unavailable)?;
        let stop = CancellationToken::new();
        self.current = Some(Server {
            addr,
            endpoint,
            client_id,
            writer: Arc::new(Mutex::new(writer)),
            generation: self.generation,
            stop: stop.clone(),
        });
        Ok((self.generation, stop))
    }

    pub fn ingress(&self) -> Option<(u64, u64)> {
        let server = self.current.as_ref()?;
        (server.client_id >= LOWID_THRESHOLD && self.pending.iter().any(Option::is_some))
            .then_some((server.generation, self.next_token))
    }

    pub fn available(&self, server: SocketAddr, id: u32) -> bool {
        network(server, id).is_some_and(|peer| !self.spent.contains(&peer))
    }

    fn with_callback<T>(
        &mut self,
        peer: PeerIdentity,
        inspect: impl FnOnce(&Callback) -> Option<T>,
    ) -> Option<(usize, T)> {
        let (pos, ticket) = self.pending.iter().enumerate().find_map(|(pos, entry)| {
            let ticket = entry.as_ref()?;
            (ticket.network() == peer).then_some((pos, ticket))
        })?;
        match self.peers.with_peer(ticket, peer, inspect) {
            Ok(result) => result.map(|value| (pos, value)),
            Err(reason) => {
                tracing::debug!(?reason, "eD2K callback no longer owned");
                None
            }
        }
    }

    fn pending_callback(&mut self, source: LowId, cutoff: u64) -> Option<(usize, (u64, Instant))> {
        if !self.current.as_ref()?.accepts(source) {
            return None;
        }
        self.with_callback(network(source.server, source.id)?, |callback| {
            (callback.generation == source.session
                && callback.token <= cutoff
                && Instant::now() < callback.deadline
                && !callback.cancel.is_cancelled()
                && !callback.sender.is_closed())
            .then_some((callback.token, callback.deadline))
        })
    }
}

struct Registration<'a> {
    client: &'a Ed2kClient,
    session: u64,
    network: PeerIdentity,
    token: u64,
    writing: bool,
}

impl Drop for Registration<'_> {
    fn drop(&mut self) {
        let mut sessions = self.client.sessions();
        if !sessions
            .current
            .as_ref()
            .is_some_and(|s| s.generation == self.session)
        {
            return;
        }
        if self.writing {
            let retired = sessions.retire();
            drop(sessions);
            retired.close(self.client);
            self.client.session_changed.notify_one();
        } else if let Some((pos, ())) = sessions.with_callback(self.network, |callback| {
            (callback.token == self.token && callback.generation == self.session).then_some(())
        }) && let Some(ticket) = sessions.pending[pos].take()
        {
            drop(sessions);
            self.client.close_callback(ticket);
        }
    }
}

impl Ed2kClient {
    // The FIFO ticket is removed under the session lock. Only its incarnation
    // can take the handle, and sending/closing the oneshot runs outside the lock.
    fn return_callback(
        &self,
        ticket: PeerRegistration,
        reply: Option<Result<TcpStream, DownloadError>>,
    ) -> Result<(), DownloadError> {
        let pending = self
            .sessions()
            .peers
            .begin_return(&ticket, ticket.network())
            .map_err(|reason| {
                tracing::debug!(?reason, "eD2K callback return rejected");
                unavailable()
            })?;
        let mut closed = false;
        let receipt = pending.release(|callback| {
            if let Some(reply) = reply {
                closed = callback.sender.send(reply).is_err();
            }
        });
        self.sessions()
            .peers
            .consume(receipt)
            .map_err(|(reason, _receipt)| {
                tracing::error!(?reason, "eD2K callback receipt rejected");
                unavailable()
            })?;
        if closed {
            return Err(unavailable());
        }
        Ok(())
    }

    fn close_callback(&self, ticket: PeerRegistration) {
        if let Err(error) = self.return_callback(ticket, None) {
            tracing::error!(%error, "could not close eD2K callback");
        }
    }

    pub(super) fn reject_callback(&self, ticket: PeerRegistration) {
        let rejection = DownloadError::Ed2k("server rejected callback request".into());
        if let Err(error) = self.return_callback(ticket, Some(Err(rejection))) {
            tracing::debug!(%error, "eD2K callback rejection no longer needed");
        }
    }

    pub(super) async fn request_callback(
        &self,
        source: LowId,
        cancel: &CancellationToken,
    ) -> Result<TcpStream, DownloadError> {
        let deadline = Instant::now() + CALLBACK_TIMEOUT;
        let (writer, stop) = {
            let sessions = self.sessions();
            let server = sessions
                .current
                .as_ref()
                .filter(|s| s.accepts(source))
                .ok_or_else(unavailable)?;
            (Arc::clone(&server.writer), server.stop.clone())
        };
        let mut writer = tokio::select! {
            biased;
            () = cancel.cancelled() => return Err(DownloadError::Cancelled),
            () = stop.cancelled() => return Err(unavailable()),
            result = tokio::time::timeout_at(deadline, writer.lock()) => result.map_err(|_| unavailable())?,
        };
        let peer = network(source.server, source.id).ok_or_else(unavailable)?;
        let frame = proto::frame(OP_CALLBACKREQUEST, &source.id.to_le_bytes());
        let (mut registration, receiver, written) = loop {
            tokio::select! {
                biased;
                () = cancel.cancelled() => return Err(DownloadError::Cancelled),
                () = stop.cancelled() => return Err(unavailable()),
                result = tokio::time::timeout_at(deadline, writer.writable()) => result.map_err(|_| unavailable())??,
            }
            let mut sessions = self.sessions();
            let generation = sessions
                .current
                .as_ref()
                .filter(|server| server.accepts(source))
                .ok_or_else(unavailable)?
                .generation;
            if cancel.is_cancelled() {
                return Err(DownloadError::Cancelled);
            }
            if sessions.spent.contains(&peer) || Instant::now() >= deadline {
                return Err(unavailable());
            }
            let token = sessions.next_token.checked_add(1).ok_or_else(unavailable)?;
            let (sender, receiver) = oneshot::channel();
            let handle = Callback {
                network: peer,
                generation: source.session,
                token,
                deadline,
                cancel: cancel.clone(),
                sender,
            };
            let ticket = sessions
                .peers
                .register(&token, generation, peer, handle)
                .map_err(|(reason, _handle)| {
                    tracing::debug!(?reason, "eD2K callback registration rejected");
                    unavailable()
                })?;
            // Linearize the first nonblocking write with FIFO admission. Until a
            // byte leaves, cancellation must neither spend this ID nor create a
            // rejection slot, and a sibling must keep its working connection.
            let written = match writer.try_write(&frame) {
                Ok(n) if n > 0 => n,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    drop(sessions);
                    self.close_callback(ticket);
                    continue;
                }
                result => {
                    let retired = sessions.retire();
                    drop(sessions);
                    self.close_callback(ticket);
                    retired.close(self);
                    self.session_changed.notify_one();
                    return Err(result
                        .err()
                        .unwrap_or_else(|| std::io::ErrorKind::WriteZero.into())
                        .into());
                }
            };
            sessions.spent.insert(peer);
            sessions.next_token = token;
            sessions.pending.push_back(Some(ticket));
            break (
                Registration {
                    client: self,
                    session: generation,
                    network: peer,
                    token,
                    writing: written < frame.len(),
                },
                receiver,
                written,
            );
        };
        if registration.writing {
            tokio::select! {
                biased;
                () = cancel.cancelled() => return Err(DownloadError::Cancelled),
                () = stop.cancelled() => return Err(unavailable()),
                result = tokio::time::timeout_at(deadline, writer.write_all(&frame[written..])) => result.map_err(|_| unavailable())??,
            }
            registration.writing = false;
        }
        drop(writer);
        let stream = tokio::select! {
            biased;
            () = cancel.cancelled() => return Err(DownloadError::Cancelled),
            result = tokio::time::timeout_at(deadline, receiver) => {
                result.map_err(|_| unavailable())?.map_err(|_| unavailable())??
            }
        };
        // A ready oneshot can win even when cancellation or the deadline
        // arrived while this worker was descheduled. Recheck at handoff.
        if cancel.is_cancelled() {
            return Err(DownloadError::Cancelled);
        }
        if Instant::now() >= deadline
            || !self
                .sessions()
                .current
                .as_ref()
                .is_some_and(|s| s.accepts(source))
        {
            return Err(unavailable());
        }
        Ok(stream)
    }

    pub(super) async fn deliver_callback(
        &self,
        mut stream: TcpStream,
        source: LowId,
        cutoff: u64,
    ) -> Result<(), DownloadError> {
        let (_, (token, deadline)) = self
            .sessions()
            .pending_callback(source, cutoff)
            .ok_or_else(unavailable)?;
        let answer = proto::frame(OP_HELLOANSWER, &build_hello_answer());
        tokio::time::timeout_at(deadline, stream.write_all(&answer))
            .await
            .map_err(|_| unavailable())??;
        let ticket = {
            let mut sessions = self.sessions();
            let (pos, (verified, _)) = sessions
                .pending_callback(source, cutoff)
                .ok_or_else(unavailable)?;
            if verified != token {
                return Err(unavailable());
            }
            sessions
                .pending
                .remove(pos)
                .flatten()
                .ok_or_else(unavailable)?
        };
        self.return_callback(ticket, Some(Ok(stream)))
    }
}
