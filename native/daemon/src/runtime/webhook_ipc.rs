//! The history endpoint is not part of the HTTP router. Its only authority is
//! the kernel peer credential; requests never supply a subject or a role.
use crate::actor::{ActorOperation, ActorResult, DaemonActorHandle};
use fluxdown_engine::webhook::{HistoryCommand, HistoryIntent, HistoryReply};
use fluxdown_protocol::daemon::{
    WebhookHistoryCommand as Command, WebhookHistoryIntent as Intent, WebhookHistoryReply as Reply,
    webhook_history_socket,
};
use std::io;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};
use tokio_util::sync::CancellationToken;

pub(super) struct Listener {
    socket: UnixListener,
    path: PathBuf,
    owner: u32,
    identity: (u64, u64),
}

impl Listener {
    pub(super) fn bind(endpoint: &Path, instance: &str) -> Option<Self> {
        let path = endpoint.parent()?.join(webhook_history_socket(instance)?);
        match Self::open(path) {
            Ok(listener) => Some(listener),
            Err(error) => {
                tracing::warn!(%error,"local history IPC unavailable");
                None
            }
        }
    }

    fn open(path: PathBuf) -> io::Result<Self> {
        let socket = UnixListener::bind(&path)?;
        let file = std::fs::symlink_metadata(&path)?;
        let listener = Self {
            socket,
            path,
            owner: file.uid(),
            identity: (file.dev(), file.ino()),
        };
        std::fs::set_permissions(&listener.path, std::fs::Permissions::from_mode(0o600))?;
        Ok(listener)
    }

    pub(super) async fn serve_history(self, actor: DaemonActorHandle, cancel: CancellationToken) {
        // One bounded connection at a time. The enclosing HTTP serve future owns
        // shutdown and drops this listener; never truncate its graceful drain.
        loop {
            let stream = tokio::select! {
                biased;
                ()=cancel.cancelled()=>std::future::pending().await,
                result=self.socket.accept()=>match result {
                    Ok((stream,_))=>stream,
                    Err(error)=>{
                        tracing::warn!(%error,"history IPC accept failed");
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        continue;
                    }
                }
            };
            match tokio::time::timeout(
                Duration::from_secs(6),
                handle(stream, self.owner, &actor, &cancel),
            )
            .await
            {
                Ok(Ok(())) => {}
                Ok(Err(error)) => tracing::debug!(%error,"local history request not confirmed"),
                Err(_) => tracing::debug!("local history request expired"),
            }
        }
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        match std::fs::symlink_metadata(&self.path) {
            Ok(file) if (file.dev(), file.ino()) == self.identity => {
                if let Err(error) = std::fs::remove_file(&self.path) {
                    tracing::warn!(%error,"history IPC cleanup failed");
                }
            }
            Ok(_) => tracing::warn!("history IPC path replaced; leaving replacement intact"),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => tracing::warn!(%error,"cannot verify history IPC path"),
        }
    }
}

fn engine_intent(i: Intent) -> HistoryIntent {
    HistoryIntent {
        library_id: i.library_id,
        grant_id: i.grant_id,
        generation: i.generation,
        operation_id: i.operation_id,
    }
}
fn wire_intent(i: HistoryIntent) -> Intent {
    Intent {
        library_id: i.library_id,
        grant_id: i.grant_id,
        generation: i.generation,
        operation_id: i.operation_id,
    }
}

async fn handle(
    mut stream: UnixStream,
    owner: u32,
    actor: &DaemonActorHandle,
    cancel: &CancellationToken,
) -> io::Result<()> {
    let user = stream.peer_cred()?.uid();
    if user != owner {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    let mut bytes = Vec::new();
    (&mut stream).take(65537).read_to_end(&mut bytes).await?;
    if bytes.len() > 65536 {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let command =
        match serde_json::from_slice::<Command>(&bytes).map_err(|_| io::ErrorKind::InvalidData)? {
            Command::Prepare { visible_ids }
                if visible_ids.len() <= fluxdown_protocol::WEBHOOK_DELIVERY_LIMIT =>
            {
                HistoryCommand::Prepare { visible_ids }
            }
            Command::Prepare { .. } => return Err(io::ErrorKind::InvalidData.into()),
            Command::Commit(i) => HistoryCommand::Commit(engine_intent(i)),
            Command::Resolve(i) => HistoryCommand::Resolve(engine_intent(i)),
            Command::Acknowledge(i) => HistoryCommand::Acknowledge(engine_intent(i)),
        };
    if cancel.is_cancelled() {
        return Err(io::ErrorKind::Interrupted.into());
    }
    let ActorResult::WebhookHistory(result) = actor
        .execute(ActorOperation::WebhookHistory {
            subject: format!("uid:{user}"),
            command,
        })
        .await
        .map_err(|_| io::Error::other("history decision unavailable"))?
    else {
        return Err(io::ErrorKind::InvalidData.into());
    };
    let reply = match result {
        HistoryReply::Prepared(i) => Reply::Prepared(wire_intent(i)),
        HistoryReply::Pending(i) => Reply::Pending(wire_intent(i)),
        HistoryReply::Committed(i) => Reply::Committed(wire_intent(i)),
        HistoryReply::Rejected(i) => Reply::Rejected(wire_intent(i)),
        HistoryReply::Acknowledged(i) => Reply::Acknowledged(wire_intent(i)),
        HistoryReply::Stale => Reply::Stale,
    };
    stream.write_all(&serde_json::to_vec(&reply)?).await?;
    stream.shutdown().await
}

#[cfg(test)]
mod tests {
    use super::{
        ActorOperation, ActorResult, Command, DaemonActorHandle, HistoryCommand, HistoryReply,
        Listener, Reply, UnixStream, handle,
    };
    use crate::actor::DaemonCommand;
    use std::{io, path::Path};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn webhook_history_socket_only_accepts_kernel_identity() -> io::Result<()> {
        let id = uuid::Uuid::new_v4().to_string();
        let listener = Listener::bind(Path::new("/tmp/daemon-endpoint.json"), &id)
            .ok_or_else(|| io::Error::other("could not bind history endpoint"))?;
        let path = listener.path.clone();
        let (actor, mut inbox) = DaemonActorHandle::test_channel();
        let cancel = CancellationToken::new();
        let valid = serde_json::to_vec(&Command::Prepare {
            visible_ids: vec!["first".into()],
        })?;
        for (owner, bytes) in [
            (listener.owner.wrapping_add(1), valid.as_slice()),
            (
                listener.owner,
                br#"{"action":"prepare","payload":{"visibleIds":["first"],"subject":"uid:0"}}"#
                    .as_slice(),
            ),
        ] {
            let mut client = UnixStream::connect(&path).await?;
            let (server, _) = listener.socket.accept().await?;
            client.write_all(bytes).await?;
            client.shutdown().await?;
            assert!(handle(server, owner, &actor, &cancel).await.is_err());
            assert!(matches!(
                inbox.try_recv(),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty)
            ));
        }
        let mut client = UnixStream::connect(&path).await?;
        let (server, _) = listener.socket.accept().await?;
        client.write_all(&valid).await?;
        client.shutdown().await?;
        let receive = async {
            let Some(DaemonCommand {
                operation:
                    ActorOperation::WebhookHistory {
                        subject,
                        command: HistoryCommand::Prepare { visible_ids },
                    },
                ack,
            }) = inbox.recv().await
            else {
                return Err(io::Error::other("missing preparation"));
            };
            assert_eq!(subject, format!("uid:{}", listener.owner));
            assert_eq!(visible_ids, ["first"]);
            ack.send(Ok(ActorResult::WebhookHistory(HistoryReply::Stale)))
                .map_err(|_| io::Error::other("missing history receiver"))
        };
        tokio::try_join!(handle(server, listener.owner, &actor, &cancel), receive)?;
        let mut data = Vec::new();
        client.read_to_end(&mut data).await?;
        assert_eq!(serde_json::from_slice::<Reply>(&data)?, Reply::Stale);
        drop(listener);
        assert!(!path.try_exists()?);
        Ok(())
    }
}
