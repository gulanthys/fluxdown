//! Synchronous, single-use FTP transfer. The caller supplies a fresh, logged-in
//! binary session with its own bounded passive connector (including proxy policy).
use super::execution::Permit;
use std::io::{self, ErrorKind, Read};
use std::time::{Duration, Instant};
use suppaftp::{FtpError, FtpStream};

const BLOCK: usize = 64 * 1024;
const MAX_RESTART: u64 = 8 * 1024 * 1024;
const CONTROL_TIMEOUT: Duration = Duration::from_secs(10);
const IDLE_TIMEOUT: Duration = Duration::from_secs(30);

fn ftp_error(error: FtpError) -> io::Error {
    match error {
        FtpError::ConnectionError(error) => error,
        other => io::Error::other(other),
    }
}

fn read(data: &mut impl Read, buf: &mut [u8], permit: &Permit<'_>) -> io::Result<usize> {
    let since = Instant::now();
    loop {
        permit.check()?;
        let result = data.read(buf);
        permit.check()?;
        match result {
            Err(error)
                if matches!(
                    error.kind(),
                    ErrorKind::WouldBlock | ErrorKind::TimedOut | ErrorKind::Interrupted
                ) =>
            {
                if since.elapsed() >= IDLE_TIMEOUT {
                    return Err(ErrorKind::TimedOut.into());
                }
            }
            other => return other,
        }
    }
}

fn fill(data: &mut impl Read, mut buf: &mut [u8], permit: &Permit<'_>) -> io::Result<()> {
    while !buf.is_empty() {
        let n = read(data, buf, permit)?;
        if n == 0 {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        buf = &mut buf[n..];
    }
    Ok(())
}

fn discard(
    data: &mut impl Read,
    mut count: u64,
    scratch: &mut [u8],
    permit: &Permit<'_>,
) -> io::Result<()> {
    while count > 0 {
        let n = count.min(scratch.len() as u64) as usize;
        fill(data, &mut scratch[..n], permit)?;
        count -= n as u64;
    }
    Ok(())
}

/// `size` is the host's known binary object length, not the length of this span.
/// A 350 reply does not prove that RETR starts at the requested byte. Quarantine
/// a bounded restart until *that same transfer* reaches the exact EOF and 226.
/// For larger suffixes count from zero instead of trusting a separate REST probe
/// or buffering the object. No unverified restart bytes can reach the sink.
pub(super) fn retrieve(
    mut ftp: FtpStream,
    remote: &str,
    size: u64,
    mut permit: Permit<'_>,
) -> io::Result<()> {
    permit.check()?;
    let span = permit.span();
    if span.end > size || remote.is_empty() || remote.contains(['\r', '\n', '\0']) {
        return Err(ErrorKind::InvalidInput.into());
    }
    if span.is_empty() {
        return Ok(());
    }
    ftp.get_ref().set_read_timeout(Some(CONTROL_TIMEOUT))?;
    ftp.get_ref().set_write_timeout(Some(CONTROL_TIMEOUT))?;
    let restart = span.start != 0 && size - span.start <= MAX_RESTART;
    if restart {
        let offset = usize::try_from(span.start).map_err(|_| ErrorKind::InvalidInput)?;
        let response = ftp.resume_transfer(offset);
        permit.check()?;
        match response {
            Err(FtpError::UnexpectedResponse(reply))
                if (500..=504).contains(&reply.status.code()) =>
            {
                return Err(io::Error::new(ErrorKind::Unsupported, "FTP REST rejected"));
            }
            other => other.map_err(ftp_error)?,
        }
    }
    let response = ftp.retr_as_stream(remote);
    permit.check()?;
    let mut data = response.map_err(ftp_error)?;
    data.get_ref()
        .set_read_timeout(Some(Duration::from_millis(200)))?;
    let mut scratch = [0; BLOCK];
    let held = if restart {
        let mut bytes = vec![0; (span.end - span.start) as usize];
        fill(&mut data, &mut bytes, &permit)?;
        discard(&mut data, size - span.end, &mut scratch, &permit)?;
        Some(bytes)
    } else {
        discard(&mut data, span.start, &mut scratch, &permit)?;
        let mut at = span.start;
        while at < span.end {
            let limit = (span.end - at).min(BLOCK as u64) as usize;
            let n = read(&mut data, &mut scratch[..limit], &permit)?;
            if n == 0 {
                return Err(ErrorKind::UnexpectedEof.into());
            }
            permit.emit(at, &scratch[..n])?;
            at += n as u64;
        }
        permit.check()?;
        if span.end < size {
            // Intentional early close: 226 is not owed. Never reuse a control
            // connection with an outstanding transfer reply, even on errors.
            return Ok(());
        }
        None
    };
    if read(&mut data, &mut scratch[..1], &permit)? != 0 {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "FTP RETR exceeded expected length",
        ));
    }
    let completion = ftp.finalize_retr_stream(data);
    permit.check()?;
    completion.map_err(ftp_error)?;
    if let Some(bytes) = held {
        permit.emit(span.start, &bytes)?;
        permit.check()?;
    }
    if let Err(error) = ftp.quit() {
        tracing::debug!(kind = ?ftp_error(error).kind(), "FTP session closed without QUIT acknowledgement");
    }
    permit.check()
}

#[cfg(test)]
mod tests {
    use super::super::execution::Member;
    use super::*;
    use std::net::TcpStream;
    use std::ops::Range;
    use suppaftp::types::FileType;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;
    use tokio_util::sync::CancellationToken;

    const MEMBER: Member = Member {
        generation: 7,
        index: 3,
    };
    const LIMIT: Duration = Duration::from_secs(3);

    #[derive(Clone, Copy)]
    enum Reply {
        NoRequest,
        Reject(&'static str),
        Finish(&'static [u8], &'static str),
        Close(&'static [u8]),
        Cancel,
    }

    async fn serve(
        listener: TcpListener,
        rest: Option<u64>,
        reply: Reply,
        cancel: CancellationToken,
    ) -> io::Result<()> {
        let (control, _) = listener.accept().await?;
        let mut control = BufReader::new(control);
        control.get_mut().write_all(b"220 ready\r\n").await?;
        let mut command = String::new();
        for (request, response) in [
            ("USER test", "331 password"),
            ("PASS local", "230 ready"),
            ("TYPE I", "200 binary"),
        ] {
            command.clear();
            control.read_line(&mut command).await?;
            assert_eq!(command.trim_end(), request);
            control
                .get_mut()
                .write_all(format!("{response}\r\n").as_bytes())
                .await?;
        }
        if let Some(start) = rest {
            command.clear();
            control.read_line(&mut command).await?;
            assert_eq!(command.trim_end(), format!("REST {start}"));
            let status = match reply {
                Reply::Reject(status) => status,
                _ => "350 restart accepted",
            };
            control
                .get_mut()
                .write_all(format!("{status}\r\n").as_bytes())
                .await?;
        }
        if !matches!(reply, Reply::NoRequest | Reply::Reject(_)) {
            let listen = TcpListener::bind("127.0.0.1:0").await?;
            let port = listen.local_addr()?.port();
            command.clear();
            control.read_line(&mut command).await?;
            assert_eq!(command, "PASV\r\n");
            let passive = format!(
                "227 Entering Passive Mode (127,0,0,1,{},{})\r\n",
                port / 256,
                port % 256
            );
            control.get_mut().write_all(passive.as_bytes()).await?;
            command.clear();
            control.read_line(&mut command).await?;
            assert_eq!(command, "RETR object\r\n");
            control.get_mut().write_all(b"150 sending\r\n").await?;
            let (mut data, _) = listen.accept().await?;
            match reply {
                Reply::Finish(bytes, status) => {
                    data.write_all(bytes).await?;
                    data.shutdown().await?;
                    control
                        .get_mut()
                        .write_all(format!("{status}\r\n").as_bytes())
                        .await?;
                    if status.starts_with("226") {
                        command.clear();
                        control.read_line(&mut command).await?;
                        assert_eq!(command, "QUIT\r\n");
                        control.get_mut().write_all(b"221 bye\r\n").await?;
                    }
                }
                Reply::Close(bytes) => {
                    data.write_all(bytes).await?;
                    data.shutdown().await?;
                }
                Reply::Cancel => cancel.cancel(),
                Reply::NoRequest | Reply::Reject(_) => unreachable!(),
            }
            match data.read(&mut [0]).await {
                Ok(n) => assert_eq!(n, 0),
                Err(error) if error.kind() == ErrorKind::ConnectionReset => {
                    tracing::debug!(%error, "early data close")
                }
                Err(error) => return Err(error),
            }
        }
        assert_eq!(
            control.read(&mut [0]).await?,
            0,
            "control session still in use"
        );
        Ok(())
    }

    async fn transfer(
        span: Range<u64>,
        size: u64,
        rest: Option<u64>,
        reply: Reply,
        refuse_sink: bool,
    ) -> (io::Result<()>, Vec<u8>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let cancel = CancellationToken::new();
        let server = tokio::time::timeout(LIMIT, serve(listener, rest, reply, cancel.clone()));
        let client = tokio::task::spawn_blocking(move || {
            let socket = TcpStream::connect_timeout(&address, LIMIT).unwrap();
            socket.set_read_timeout(Some(LIMIT)).unwrap();
            socket.set_write_timeout(Some(LIMIT)).unwrap();
            let mut ftp = FtpStream::connect_with_stream(socket)
                .unwrap()
                .passive_stream_builder(|addr| {
                    TcpStream::connect_timeout(&addr, LIMIT).map_err(FtpError::ConnectionError)
                });
            ftp.login("test", "local").unwrap();
            ftp.transfer_type(FileType::Binary).unwrap();
            let mut output = Vec::new();
            let start = span.start;
            let mut sink = |member: Member, offset: u64, bytes: &[u8]| -> io::Result<()> {
                assert_eq!(member, MEMBER);
                assert_eq!(offset, start + output.len() as u64);
                if refuse_sink {
                    return Err(ErrorKind::PermissionDenied.into());
                }
                output.extend_from_slice(bytes);
                Ok(())
            };
            let permit = Permit::new(MEMBER, span, &cancel, &mut sink).unwrap();
            (retrieve(ftp, "object", size, permit), output)
        });
        let (served, received) = tokio::join!(server, client);
        served.unwrap().unwrap();
        received.unwrap()
    }

    #[tokio::test]
    async fn exact_restart_emits_only_the_member_window_after_completion() {
        let (result, bytes) =
            transfer(3..6, 8, Some(3), Reply::Finish(b"defgh", "226 done"), false).await;
        result.unwrap();
        assert_eq!(bytes, b"def");
        let (result, bytes) =
            transfer(0..4, 4, None, Reply::Finish(b"abcd", "226 done"), false).await;
        result.unwrap();
        assert_eq!(bytes, b"abcd");
    }

    #[tokio::test]
    async fn rejected_ignored_or_short_restart_never_reaches_sink() {
        for (reply, kind) in [
            (Reply::Reject("502 no restart"), ErrorKind::Unsupported),
            (Reply::Reject("421 closing"), ErrorKind::Other),
            (Reply::Close(b"abcdefgh"), ErrorKind::InvalidData),
            (Reply::Close(b"defg"), ErrorKind::UnexpectedEof),
            (
                Reply::Finish(b"defgh", "426 transfer failed"),
                ErrorKind::Other,
            ),
        ] {
            let (result, bytes) = transfer(3..6, 8, Some(3), reply, false).await;
            assert_eq!(result.unwrap_err().kind(), kind);
            assert!(bytes.is_empty());
        }
    }

    #[tokio::test]
    async fn large_suffix_counts_from_zero_and_stops_at_window_end() {
        let (result, bytes) =
            transfer(2..5, MAX_RESTART + 3, None, Reply::Close(b"abcde"), false).await;
        result.unwrap();
        assert_eq!(bytes, b"cde");
    }

    #[tokio::test]
    async fn early_exit_closes_both_channels_without_waiting_for_completion() {
        for (reply, refused, expected) in [
            (Reply::Close(b"abc"), false, ErrorKind::UnexpectedEof),
            (Reply::Close(b"abcde"), false, ErrorKind::InvalidData),
            (Reply::Close(b"abcd"), true, ErrorKind::PermissionDenied),
            (Reply::Cancel, false, ErrorKind::Interrupted),
        ] {
            let (result, bytes) = transfer(0..4, 4, None, reply, refused).await;
            assert_eq!(result.unwrap_err().kind(), expected);
            match expected {
                ErrorKind::UnexpectedEof => assert_eq!(bytes, b"abc"),
                ErrorKind::InvalidData => assert_eq!(bytes, b"abcd"),
                _ => assert!(bytes.is_empty()),
            }
        }
    }

    #[tokio::test]
    async fn invalid_or_empty_window_does_not_open_a_data_connection() {
        let (result, bytes) = transfer(2..6, 5, None, Reply::NoRequest, false).await;
        assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidInput);
        assert!(bytes.is_empty());
        let (result, bytes) = transfer(5..5, 5, None, Reply::NoRequest, false).await;
        result.unwrap();
        assert!(bytes.is_empty());
    }
}
