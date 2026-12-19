//! One selected HLS media track. The host supplies snapshots and owns polling,
//! recovery and finalization. Only a successful append can yield another cursor.
use super::execution::{Member, Permit};
use bytes::{Bytes, BytesMut};
use reqwest::{Client, ClientBuilder, StatusCode, header, redirect};
use std::{io, ops::Range, time::Duration};
use url::Url;

const MAX_PLAYLIST: usize = 16 * 1024 * 1024;
const MAX_PART: u64 = 256 * 1024 * 1024;

pub(super) struct Track<'a> {
    permit: Permit<'a>,
    base: Url,
    client: Client,
    offset: u64,
    next_sequence: Option<u64>,
    last_init: Option<Part>,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Snapshot {
    pub member: Member,
    pub offset: u64,
    pub next_sequence: u64,
    pub end_list: bool,
    pub target_duration: u64,
}

#[derive(PartialEq, Eq)]
struct Part {
    url: Url,
    range: Option<Range<u64>>,
}

fn invalid(reason: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason)
}

fn transport(error: reqwest::Error) -> io::Error {
    let kind = if error.is_timeout() {
        io::ErrorKind::TimedOut
    } else {
        io::ErrorKind::Other
    };
    io::Error::new(kind, error.without_url())
}

// m3u8-rs may demote an invalid tag to an unknown extension. Never turn a
// dropped range into a GET of the entire backing object, or a lost key into plaintext.
fn checked_range(raw: &str, parsed: Option<&m3u8_rs::ByteRange>) -> io::Result<()> {
    let (len, offset) = match raw.split_once('@') {
        Some((len, offset)) => (
            len,
            Some(
                offset
                    .parse::<u64>()
                    .map_err(|_| invalid("bad HLS range offset"))?,
            ),
        ),
        None => (raw, None),
    };
    let len = len
        .parse::<u64>()
        .map_err(|_| invalid("bad HLS range length"))?;
    if !(1..=MAX_PART).contains(&len)
        || parsed.is_none_or(|r| r.length != len || r.offset != offset)
    {
        return Err(invalid("invalid or unparsed HLS range"));
    }
    Ok(())
}

fn media_playlist(bytes: &[u8]) -> io::Result<m3u8_rs::MediaPlaylist> {
    if bytes.len() > MAX_PLAYLIST {
        return Err(invalid("HLS playlist exceeds limit"));
    }
    let text = std::str::from_utf8(bytes)
        .map_err(|_| invalid("non-UTF-8 HLS playlist"))?
        .trim_start_matches('\u{feff}')
        .trim_start();
    let (rest, parsed) =
        m3u8_rs::parse_playlist(text.as_bytes()).map_err(|_| invalid("invalid HLS playlist"))?;
    let m3u8_rs::Playlist::MediaPlaylist(media) = parsed else {
        return Err(invalid("expected a selected HLS media playlist"));
    };
    if !rest.trim_ascii().is_empty() || media.segments.is_empty() {
        return Err(invalid("incomplete or empty HLS media playlist"));
    }
    let mut index = 0;
    let mut sequence_seen = false;
    let mut range_seen = false;
    let mut map_seen = false;
    for line in text.lines().map(str::trim).filter(|line| !line.is_empty()) {
        let segment = media.segments.get(index);
        let (tag, value) = line.split_once(':').unwrap_or((line, ""));
        match tag.trim_end() {
            "#EXT-X-KEY" if value == "METHOD=NONE" => {}
            "#EXT-X-KEY" | "#EXT-X-SESSION-KEY" => {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "encrypted HLS track",
                ));
            }
            "#EXT-X-GAP" | "#EXT-X-SKIP" => return Err(invalid("missing HLS media sequence")),
            "#EXT-X-MEDIA-SEQUENCE" => {
                if sequence_seen || index != 0 || value.parse::<u64>() != Ok(media.media_sequence) {
                    return Err(invalid("ambiguous HLS media sequence"));
                }
                sequence_seen = true;
            }
            "#EXT-X-BYTERANGE" => {
                if range_seen {
                    return Err(invalid("duplicate HLS range"));
                }
                checked_range(value, segment.and_then(|s| s.byte_range.as_ref()))?;
                range_seen = true;
            }
            "#EXT-X-MAP" => {
                let map = segment
                    .and_then(|s| s.map.as_ref())
                    .ok_or_else(|| invalid("unparsed HLS map"))?;
                if map_seen || map.uri.is_empty() {
                    return Err(invalid("ambiguous HLS map"));
                }
                // Attribute values (including the URI) can themselves contain commas.
                let mut fields = value.split('"');
                let mut has_range = false;
                while let Some(names) = fields.next() {
                    let quoted = fields.next();
                    for name in names.split(',').map(str::trim) {
                        if name.starts_with("BYTERANGE") {
                            if name != "BYTERANGE=" || has_range {
                                return Err(invalid("ambiguous HLS map range"));
                            }
                            checked_range(
                                quoted.ok_or_else(|| invalid("unquoted HLS map range"))?,
                                map.byte_range.as_ref(),
                            )?;
                            has_range = true;
                        }
                    }
                }
                if has_range != map.byte_range.is_some() {
                    return Err(invalid("inconsistent HLS map range"));
                }
                map_seen = true;
            }
            _ if line.starts_with('#') => {}
            _ => {
                let s = segment.ok_or_else(|| invalid("unparsed HLS segment"))?;
                if s.uri != line
                    || range_seen != s.byte_range.is_some()
                    || map_seen != s.map.is_some()
                    || s.key
                        .as_ref()
                        .is_some_and(|key| !matches!(key.method, m3u8_rs::KeyMethod::None))
                {
                    return Err(invalid("inconsistent HLS segment metadata"));
                }
                index += 1;
                range_seen = false;
                map_seen = false;
            }
        }
    }
    if index != media.segments.len() {
        return Err(invalid("missing HLS segment URI"));
    }
    Ok(media)
}

impl Part {
    // A relative reference cannot extend the host's selected HTTP origin.
    fn resolve(
        base: &Url,
        uri: &str,
        range: Option<&m3u8_rs::ByteRange>,
        previous: Option<&Part>,
    ) -> io::Result<Self> {
        let url = base
            .join(uri)
            .map_err(|_| invalid("invalid HLS part URL"))?;
        if url.scheme() != base.scheme()
            || url.host() != base.host()
            || url.port() != base.port()
            || !url.username().is_empty()
            || url.password().is_some()
        {
            return Err(invalid("HLS part outside selected origin"));
        }
        let range = if let Some(r) = range {
            let start = r
                .offset
                .or_else(|| {
                    previous
                        .filter(|part| part.url == url)
                        .and_then(|part| part.range.as_ref())
                        .map(|r| r.end)
                })
                .ok_or_else(|| invalid("no preceding HLS range on this resource"))?;
            let end = start
                .checked_add(r.length)
                .ok_or_else(|| invalid("HLS range overflow"))?;
            Some(start..end)
        } else {
            None
        };
        Ok(Self { url, range })
    }

    fn check_response(&self, response: &reqwest::Response) -> io::Result<Option<u64>> {
        let headers = response.headers();
        if headers
            .get_all(header::CONTENT_ENCODING)
            .iter()
            .any(|v| !v.as_bytes().eq_ignore_ascii_case(b"identity"))
        {
            return Err(invalid("encoded HLS part"));
        }
        let ranges = headers.get_all(header::CONTENT_RANGE);
        let mut ranges = ranges.iter();
        let Some(range) = &self.range else {
            if response.status() != StatusCode::OK || ranges.next().is_some() {
                return Err(invalid("expected a complete HLS part"));
            }
            return Ok(response.content_length());
        };
        let length = range.end - range.start;
        let bounds = ranges
            .next()
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.strip_prefix("bytes "))
            .and_then(|s| s.split_once('/'));
        if response.status() != StatusCode::PARTIAL_CONTENT
            || ranges.next().is_some()
            || response.content_length().is_some_and(|n| n != length)
            || !bounds.is_some_and(|(pair, total)| {
                pair.split_once('-').is_some_and(|(lo, hi)| {
                    lo.parse::<u64>() == Ok(range.start) && hi.parse::<u64>() == Ok(range.end - 1)
                }) && (total == "*" || total.parse::<u64>().is_ok_and(|n| n >= range.end))
            })
        {
            return Err(invalid("HLS server did not honor the requested range"));
        }
        Ok(Some(length))
    }

    async fn fetch(&self, client: &Client, budget: u64) -> io::Result<Bytes> {
        let mut request = client
            .get(self.url.clone())
            .header(header::ACCEPT_ENCODING, "identity");
        if let Some(r) = &self.range {
            if r.end - r.start > budget {
                return Err(invalid("HLS range exceeds permit"));
            }
            request = request.header(header::RANGE, format!("bytes={}-{}", r.start, r.end - 1));
        }
        let mut response = request.send().await.map_err(transport)?;
        let expected = self.check_response(&response)?;
        if expected.is_some_and(|n| n > budget || n == 0) {
            return Err(invalid("HLS part outside budget"));
        }
        // Validate the complete response before exposing any of it. A single
        // network chunk can be handed off without copying it into a new buffer.
        let limit = expected.unwrap_or(budget);
        let mut first = None;
        let mut joined = BytesMut::new();
        let mut received = 0;
        while let Some(chunk) = response.chunk().await.map_err(transport)? {
            if chunk.len() as u64 > limit - received {
                return Err(invalid("oversized HLS part"));
            }
            if chunk.is_empty() {
                continue;
            }
            received += chunk.len() as u64;
            if received == chunk.len() as u64 {
                first = Some(chunk);
            } else {
                if let Some(head) = first.take() {
                    joined.extend_from_slice(&head);
                }
                joined.extend_from_slice(&chunk);
            }
        }
        if received == 0 || expected.is_some_and(|n| n != received) {
            return Err(invalid("truncated HLS part"));
        }
        Ok(first.unwrap_or_else(|| joined.freeze()))
    }
}

impl<'a> Track<'a> {
    pub(super) fn new(permit: Permit<'a>, base: Url, builder: ClientBuilder) -> io::Result<Self> {
        permit.check()?;
        if !matches!(base.scheme(), "http" | "https")
            || !base.username().is_empty()
            || base.password().is_some()
        {
            return Err(invalid("expected an HTTP media playlist URL"));
        }
        let client = builder
            .redirect(redirect::Policy::none())
            .no_gzip()
            .no_brotli()
            .no_deflate()
            .no_zstd()
            .timeout(Duration::from_secs(60))
            .build()
            .map_err(transport)?;
        Ok(Self {
            offset: permit.span().start,
            permit,
            base,
            client,
            next_sequence: None,
            last_init: None,
        })
    }

    async fn emit(&mut self, part: &Part) -> io::Result<()> {
        let budget = MAX_PART.min(self.permit.span().end - self.offset);
        let data = tokio::select! {
            biased;
            _ = self.permit.cancellation().cancelled() => return Err(io::ErrorKind::Interrupted.into()),
            data = part.fetch(&self.client, budget) => data?,
        };
        self.permit.emit(self.offset, &data)?;
        self.offset += data.len() as u64;
        Ok(())
    }

    pub(super) async fn append(mut self, playlist: &[u8]) -> io::Result<(Self, Snapshot)> {
        self.permit.check()?;
        let media = media_playlist(playlist)?;
        let first = media.media_sequence;
        let end = first
            .checked_add(media.segments.len() as u64)
            .ok_or_else(|| invalid("HLS sequence overflow"))?;
        let next = self.next_sequence.unwrap_or(first);
        if first > next {
            return Err(invalid("live HLS window skipped a sequence"));
        }
        let mut previous = None;
        let mut init = None;
        for (index, segment) in media.segments.into_iter().enumerate() {
            self.permit.check()?;
            if let Some(map) = segment.map {
                init = Some(Part::resolve(
                    &self.base,
                    &map.uri,
                    map.byte_range.as_ref(),
                    previous.as_ref(),
                )?);
            }
            // Even the overlap may define the implicit range and init for new media.
            let part = Part::resolve(
                &self.base,
                &segment.uri,
                segment.byte_range.as_ref(),
                previous.as_ref(),
            )?;
            if first + index as u64 >= next {
                if let Some(map) = init.take()
                    && self.last_init.as_ref() != Some(&map)
                {
                    self.emit(&map).await?;
                    self.last_init = Some(map);
                }
                self.emit(&part).await?;
            }
            previous = Some(part);
        }
        self.permit.check()?;
        let snapshot = Snapshot {
            member: self.permit.member(),
            offset: self.offset,
            next_sequence: next.max(end),
            end_list: media.end_list && end >= next,
            target_duration: media.target_duration,
        };
        self.next_sequence = Some(snapshot.next_sequence);
        Ok((self, snapshot))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
        net::{TcpListener, TcpStream},
        time::timeout,
    };
    use tokio_util::sync::CancellationToken;

    const MEMBER: Member = Member {
        generation: 7,
        index: 2,
    };
    const RANGE: &[u8] = b"#EXTM3U\n#EXT-X-TARGETDURATION:4\n#EXTINF:4,\n#EXT-X-BYTERANGE:2@3\nfile\n#EXT-X-ENDLIST\n";
    const FULL: &[u8] = b"#EXTM3U\n#EXT-X-TARGETDURATION:4\n#EXTINF:4,\nfile\n#EXT-X-ENDLIST\n";

    fn track<'a>(listener: &TcpListener, permit: Permit<'a>) -> Track<'a> {
        let base = Url::parse(&format!(
            "http://{}/media/track.m3u8",
            listener.local_addr().unwrap()
        ))
        .unwrap();
        Track::new(permit, base, Client::builder().no_proxy()).unwrap()
    }

    async fn request(listener: &TcpListener, path: &str, range: Option<&str>) -> TcpStream {
        let (stream, _) = listener.accept().await.unwrap();
        let mut reader = BufReader::new(stream);
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        assert_eq!(line, format!("GET {path} HTTP/1.1\r\n"));
        let mut got = None;
        loop {
            line.clear();
            assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
            if line == "\r\n" {
                break;
            }
            if let Some((name, value)) = line.split_once(':')
                && name.eq_ignore_ascii_case("range")
            {
                got = Some(value.trim().to_owned());
            }
        }
        assert_eq!(got.as_deref(), range);
        reader.into_inner()
    }

    #[tokio::test]
    async fn ordered_track_reuses_init_and_overlap_but_rejects_live_gaps() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cancel = CancellationToken::new();
        let mut output = Vec::new();
        let mut sink = |member, offset, bytes: &[u8]| {
            assert_eq!(member, MEMBER);
            assert_eq!(offset, 17 + output.len() as u64);
            output.extend_from_slice(bytes);
            Ok(())
        };
        let cursor = track(
            &listener,
            Permit::new(MEMBER, 17..26, &cancel, &mut sink).unwrap(),
        );
        let server = async {
            for (path, range, response) in [
                (
                    "/media/init",
                    Some("bytes=0-1"),
                    "206 Partial Content\r\nContent-Range: bytes 0-1/5\r\nContent-Length: 2\r\n\r\nIN",
                ),
                (
                    "/media/file",
                    Some("bytes=3-4"),
                    "206 Partial Content\r\nContent-Range: bytes 3-4/7\r\nContent-Length: 2\r\n\r\nAB",
                ),
                (
                    "/media/file",
                    Some("bytes=5-6"),
                    "206 Partial Content\r\nContent-Range: bytes 5-6/7\r\nContent-Length: 2\r\n\r\nCD",
                ),
                ("/new", None, "200 OK\r\nContent-Length: 1\r\n\r\nN"),
                ("/media/last", None, "200 OK\r\nContent-Length: 2\r\n\r\nEF"),
            ] {
                let mut socket = request(&listener, path, range).await;
                let (status, body) = response.split_once("\r\n").unwrap();
                socket
                    .write_all(
                        format!("HTTP/1.1 {status}\r\nConnection: close\r\n{body}").as_bytes(),
                    )
                    .await
                    .unwrap();
            }
        };
        let run = async {
            let initial = "#EXTM3U\n#EXT-X-TARGETDURATION:4\n#EXT-X-MEDIA-SEQUENCE:40\n#EXT-X-MAP:URI=\"init\",BYTERANGE=\"2@0\"\n#EXTINF:4,\n#EXT-X-BYTERANGE:2@3\nfile\n";
            let (cursor, first) = cursor.append(initial.as_bytes()).await.unwrap();
            assert_eq!(
                first,
                Snapshot {
                    member: MEMBER,
                    offset: 21,
                    next_sequence: 41,
                    end_list: false,
                    target_duration: 4
                }
            );
            let extended = format!(
                "{initial}#EXTINF:4,\n#EXT-X-BYTERANGE:2\nfile\n#EXT-X-MAP:URI=\"../new\"\n#EXTINF:4,\nlast\n"
            );
            let (cursor, second) = cursor.append(extended.as_bytes()).await.unwrap();
            assert_eq!((second.next_sequence, second.offset), (43, 26));
            let (cursor, stale) = cursor.append(initial.as_bytes()).await.unwrap();
            assert_eq!(stale, second);
            let gap = initial.replace("SEQUENCE:40", "SEQUENCE:44");
            let error = cursor
                .append(gap.as_bytes())
                .await
                .err()
                .expect("gap must not be hidden");
            assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        };
        timeout(Duration::from_secs(3), async { tokio::join!(server, run) })
            .await
            .unwrap();
        assert_eq!(output, b"INABCDNEF");
    }

    #[tokio::test]
    async fn refuses_ignored_wrong_or_incomplete_ranges_before_emitting() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cancel = CancellationToken::new();
        for response in [
            "200 OK\r\nContent-Length: 7\r\n\r\nabcdefg",
            "206 Partial Content\r\nContent-Range: bytes 1-2/7\r\nContent-Length: 2\r\n\r\nbc",
            "206 Partial Content\r\nContent-Range: bytes 3-4/4\r\nContent-Length: 2\r\n\r\nde",
            "206 Partial Content\r\nContent-Range: bytes 3-4/7\r\n\r\nd",
            "206 Partial Content\r\nContent-Range: bytes 3-4/7\r\n\r\ndef",
        ] {
            let mut sink =
                |_, _, _: &[u8]| -> io::Result<()> { panic!("bad range reached the sink") };
            let cursor = track(
                &listener,
                Permit::new(MEMBER, 0..10, &cancel, &mut sink).unwrap(),
            );
            let server = async {
                let mut socket = request(&listener, "/media/file", Some("bytes=3-4")).await;
                let (status, body) = response.split_once("\r\n").unwrap();
                socket
                    .write_all(
                        format!("HTTP/1.1 {status}\r\nConnection: close\r\n{body}").as_bytes(),
                    )
                    .await
                    .unwrap();
            };
            let (_, result) = timeout(Duration::from_secs(3), async {
                tokio::join!(server, cursor.append(RANGE))
            })
            .await
            .unwrap();
            assert_eq!(
                result.err().expect("must reject invalid range").kind(),
                io::ErrorKind::InvalidData
            );
        }
    }

    #[tokio::test]
    async fn cancellation_interrupts_an_unfinished_response() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cancel = CancellationToken::new();
        let mut sink =
            |_, _, _: &[u8]| -> io::Result<()> { panic!("incomplete segment reached the sink") };
        let cursor = track(
            &listener,
            Permit::new(MEMBER, 0..10, &cancel, &mut sink).unwrap(),
        );
        let server = async {
            let mut socket = request(&listener, "/media/file", None).await;
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\na")
                .await
                .unwrap();
            cancel.cancel();
            socket // keep the connection open until the read has been cancelled
        };
        let (_socket, result) = timeout(Duration::from_secs(3), async {
            tokio::join!(server, cursor.append(FULL))
        })
        .await
        .unwrap();
        assert_eq!(
            result.err().expect("must stop").kind(),
            io::ErrorKind::Interrupted
        );
    }

    #[tokio::test]
    async fn rejects_permit_overrun_and_propagates_sink_failure() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cancel = CancellationToken::new();
        for (end, kind) in [
            (1, io::ErrorKind::InvalidData),
            (2, io::ErrorKind::PermissionDenied),
        ] {
            let mut sink = |_, _, data: &[u8]| {
                assert_eq!(end, 2);
                assert_eq!(data, b"ok");
                Err(io::ErrorKind::PermissionDenied.into())
            };
            let cursor = track(
                &listener,
                Permit::new(MEMBER, 0..end, &cancel, &mut sink).unwrap(),
            );
            let server = async {
                let mut socket = request(&listener, "/media/file", None).await;
                socket
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                    .await
                    .unwrap();
            };
            let (_, result) = timeout(Duration::from_secs(3), async {
                tokio::join!(server, cursor.append(FULL))
            })
            .await
            .unwrap();
            assert_eq!(result.err().expect("must stop on error").kind(), kind);
        }
    }

    #[tokio::test]
    async fn rejects_encryption_and_ambiguous_metadata_without_fetching() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cancel = CancellationToken::new();
        for tag in [
            "#EXT-X-KEY:METHOD=AES-128,URI=\"key\"",
            "#EXT-X-KEY:METHOD=SAMPLE-AES,URI=\"key\"",
            "#EXT-X-BYTERANGE:2",
            "#EXT-X-BYTERANGE:0@0",
            "#EXT-X-BYTERANGE:2@18446744073709551615",
            "#EXT-X-BYTERANGE:bad",
            "#EXT-X-MEDIA-SEQUENCE:18446744073709551615",
            "#EXT-X-GAP",
            "#EXT-X-MAP:URI=\"init\",BYTERANGE=\"bad\"",
        ] {
            let mut sink =
                |_, _, _: &[u8]| -> io::Result<()> { panic!("invalid media reached the sink") };
            let cursor = track(
                &listener,
                Permit::new(MEMBER, 0..100, &cancel, &mut sink).unwrap(),
            );
            let raw = format!(
                "#EXTM3U\n#EXT-X-TARGETDURATION:4\n{tag}\n#EXTINF:4,\nfile\n#EXT-X-ENDLIST\n"
            );
            let error = timeout(Duration::from_secs(1), cursor.append(raw.as_bytes()))
                .await
                .unwrap()
                .err()
                .expect("invalid playlist");
            assert!(matches!(
                error.kind(),
                io::ErrorKind::InvalidData | io::ErrorKind::Unsupported
            ));
        }
    }
}
