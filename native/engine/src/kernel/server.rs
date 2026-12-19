#![cfg(test)]

use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::stream::{FuturesUnordered, StreamExt};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

pub(super) struct Origin {
    address: SocketAddr,
    offsets: Arc<Mutex<Vec<u64>>>,
    stop: oneshot::Sender<()>,
    worker: JoinHandle<io::Result<()>>,
}

impl Origin {
    pub(super) async fn start(data: Vec<u8>, interrupt_first: bool) -> io::Result<Self> {
        let listener = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        listener.set_nonblocking(true)?;
        let address = listener.local_addr()?;
        let offsets = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&offsets);
        let (stop, mut stopped) = oneshot::channel();
        // A synchronous child-process wait can block the test's only runtime thread.
        let worker = tokio::task::spawn_blocking(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_io()
                .enable_time()
                .build()?;
            let etag = format!("\"{:x}\"", Sha256::digest(&data));
            runtime.block_on(async {
                let listener = TcpListener::from_std(listener)?;
                let mut connections = FuturesUnordered::new();
                loop {
                    tokio::select! {
                        biased;
                        _ = &mut stopped => return Ok(()),
                        Some(result) = connections.next(), if !connections.is_empty() => result?,
                        accepted = listener.accept() => {
                            let (stream, _) = accepted?;
                            connections.push(serve(stream, &data, &etag, &log, interrupt_first));
                        }
                    }
                }
            })
        });
        Ok(Self {
            address,
            offsets,
            stop,
            worker,
        })
    }

    pub(super) fn url(&self) -> String {
        format!("http://{}/payload.bin", self.address)
    }

    pub(super) fn offsets(&self) -> Vec<u64> {
        self.offsets
            .lock()
            .expect("origin offset log poisoned")
            .clone()
    }

    pub(super) async fn shutdown(self) -> io::Result<()> {
        // Dropping the sender also stops the listener if the test unwinds.
        drop(self.stop);
        self.worker.await.map_err(io::Error::other)?
    }
}

async fn serve(
    mut stream: TcpStream,
    data: &[u8],
    etag: &str,
    offsets: &Mutex<Vec<u64>>,
    interrupt_first: bool,
) -> io::Result<()> {
    match respond(&mut stream, data, etag, offsets, interrupt_first).await {
        // Pausing or killing the client can close a connection mid-write.
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::BrokenPipe
                    | io::ErrorKind::ConnectionReset
                    | io::ErrorKind::ConnectionAborted
                    | io::ErrorKind::NotConnected
            ) =>
        {
            Ok(())
        }
        result => result,
    }
}

async fn respond(
    stream: &mut TcpStream,
    data: &[u8],
    etag: &str,
    offsets: &Mutex<Vec<u64>>,
    interrupt_first: bool,
) -> io::Result<()> {
    let mut reader = BufReader::new((&mut *stream).take(16 * 1024));
    let mut line = String::new();
    reader.read_line(&mut line).await?;
    let head = match line.split_ascii_whitespace().next() {
        Some("HEAD") => true,
        Some("GET") => false,
        None => return Ok(()),
        Some(_) => return stream.write_all(b"HTTP/1.1 405 Method Not Allowed\r\nAllow: GET, HEAD\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await,
    };
    let mut range = None;
    let mut matches = true;
    loop {
        line.clear();
        if reader.read_line(&mut line).await? == 0 {
            return Ok(());
        }
        if line == "\r\n" || line == "\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            if name.eq_ignore_ascii_case("Range") {
                range = byte_range(value.trim(), data.len());
            } else if name.eq_ignore_ascii_case("If-Range") {
                matches = value.trim() == etag;
            }
        }
    }

    let total = data.len();
    let (status, content_range, span) = match range.filter(|_| !head && matches) {
        Some(span) if span.is_empty() => (
            "416 Range Not Satisfiable",
            format!("Content-Range: bytes */{total}\r\n"),
            0..0,
        ),
        Some(span) => (
            "206 Partial Content",
            format!(
                "Content-Range: bytes {}-{}/{total}\r\n",
                span.start,
                span.end - 1
            ),
            span,
        ),
        None => ("200 OK", String::new(), 0..total),
    };
    let headers = format!(
        "HTTP/1.1 {status}\r\nETag: {etag}\r\nAccept-Ranges: bytes\r\n{content_range}Content-Length: {}\r\nConnection: close\r\n\r\n",
        span.len(),
    );
    if head || span.is_empty() {
        return stream.write_all(headers.as_bytes()).await;
    }
    let interrupt = {
        let mut log = offsets.lock().expect("origin offset log poisoned");
        log.push(span.start as u64);
        interrupt_first && log.len() == 1
    };
    stream.write_all(headers.as_bytes()).await?;
    // Keep the advertised length intact so EOF is a real truncated response.
    let mut body = &data[span];
    if interrupt {
        body = &body[..body.len() / 2];
    }
    for (index, chunk) in body.chunks(16 * 1024).enumerate() {
        if index != 0 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        stream.write_all(chunk).await?;
    }
    stream.shutdown().await
}

// Ignore malformed or multipart ranges. An empty span denotes an unsatisfiable range.
fn byte_range(value: &str, len: usize) -> Option<Range<usize>> {
    let (unit, spec) = value.split_once('=')?;
    if !unit.eq_ignore_ascii_case("bytes") {
        return None;
    }
    let (first, last) = spec.split_once('-')?;
    if first.is_empty() {
        return Some(len.saturating_sub(last.parse().ok()?)..len);
    }
    let start = first.parse::<usize>().ok()?;
    let end = if last.is_empty() {
        len
    } else {
        let last = last.parse::<usize>().ok()?;
        if last < start {
            return None;
        }
        last.saturating_add(1).min(len)
    };
    Some(start.min(len)..end)
}
