//! PC-only history requests. No TCP fallback and no replay on reconnect.
use crate::daemon_client::DaemonClient;
use fluxdown_protocol::daemon::{
    WebhookHistoryCommand as Command, WebhookHistoryIntent as Intent, WebhookHistoryReply as Reply,
};
use fluxdown_protocol::{ApplicationErrorCode, RpcErrorData};
use serde_json::Value;
use std::path::PathBuf;
use tokio::sync::Mutex;

#[derive(Clone, Copy)]
pub(super) struct LocalUser(u32);

// The Unix gateway acceptor already rejects peers other than its socket owner.
// A Windows pipe DACL admitting both SYSTEM and the user is not a unique SID.
pub(super) fn local_user() -> Option<LocalUser> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        let (a, _b) = tokio::net::UnixStream::pair().ok()?;
        Some(LocalUser(a.peer_cred().ok()?.uid()))
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        None
    }
}

pub(super) struct Session {
    user: LocalUser,
    prepared: Mutex<Option<(Intent, PathBuf)>>,
}

fn denied() -> RpcErrorData {
    RpcErrorData::new(ApplicationErrorCode::Unsupported, false)
}
fn unknown() -> RpcErrorData {
    RpcErrorData::new(ApplicationErrorCode::Unavailable, false)
}

impl Session {
    pub(super) fn new(user: LocalUser) -> Self {
        Self {
            user,
            prepared: Mutex::new(None),
        }
    }

    pub(super) async fn exchange(
        &self,
        daemon: &DaemonClient,
        params: Option<Value>,
    ) -> Result<Value, RpcErrorData> {
        let command: Command = serde_json::from_value(params.unwrap_or_default())
            .map_err(|_| RpcErrorData::new(ApplicationErrorCode::InvalidArgument, false))?;
        let connected = daemon.connection_check();
        let path = daemon.history_socket().ok_or_else(denied)?;
        let mut slot = self.prepared.lock().await;
        if let Command::Commit(intent) = &command {
            let (issued, endpoint) = slot.take().ok_or_else(denied)?;
            if &issued != intent || endpoint != path {
                return Err(denied());
            }
        }
        if !connected() {
            return Err(unknown());
        }
        let reply = tokio::time::timeout(
            std::time::Duration::from_secs(8),
            exchange(&path, self.user.0, &command, connected),
        )
        .await
        .map_err(|_| unknown())??;
        if let Reply::Prepared(intent) = &reply {
            if !matches!(command, Command::Prepare { .. }) {
                return Err(unknown());
            }
            *slot = Some((intent.clone(), path));
        }
        serde_json::to_value(reply).map_err(|_| unknown())
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
async fn exchange(
    path: &std::path::Path,
    uid: u32,
    command: &Command,
    connected: impl Fn() -> bool,
) -> Result<Reply, RpcErrorData> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::UnixStream::connect(path)
        .await
        .map_err(|_| denied())?;
    if stream.peer_cred().map_err(|_| denied())?.uid() != uid {
        return Err(denied());
    }
    let bytes = serde_json::to_vec(command).map_err(|_| denied())?;
    if bytes.len() > 64 * 1024 || !connected() {
        return Err(denied());
    }
    stream.write_all(&bytes).await.map_err(|_| unknown())?;
    stream.shutdown().await.map_err(|_| unknown())?;
    let mut data = Vec::new();
    stream
        .take(4097)
        .read_to_end(&mut data)
        .await
        .map_err(|_| unknown())?;
    if data.len() > 4096 {
        return Err(unknown());
    }
    serde_json::from_slice(&data).map_err(|_| unknown())
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
async fn exchange(
    _: &std::path::Path,
    _: u32,
    _: &Command,
    _: impl Fn() -> bool,
) -> Result<Reply, RpcErrorData> {
    Err(denied())
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod tests {
    use super::{Command, exchange, local_user};
    use tokio::io::AsyncReadExt;

    #[tokio::test]
    async fn webhook_history_mismatched_or_replaced_peer_receives_no_command() -> std::io::Result<()>
    {
        let path = std::path::Path::new("/tmp").join(uuid::Uuid::new_v4().simple().to_string());
        let listener = tokio::net::UnixListener::bind(&path)?;
        struct Cleanup<'a>(&'a std::path::Path);
        impl Drop for Cleanup<'_> {
            fn drop(&mut self) {
                if let Err(error) = std::fs::remove_file(self.0) {
                    tracing::warn!(%error,"cannot remove test socket");
                }
            }
        }
        let _cleanup = Cleanup(&path);
        let uid = local_user().unwrap().0;
        for (expected, live) in [(uid.wrapping_add(1), true), (uid, false)] {
            let result = exchange(
                &path,
                expected,
                &Command::Prepare {
                    visible_ids: vec!["x".into()],
                },
                || live,
            )
            .await;
            assert!(result.is_err());
            let (mut stream, _) = listener.accept().await?;
            assert_eq!(stream.read(&mut [0]).await?, 0);
        }
        Ok(())
    }
}
