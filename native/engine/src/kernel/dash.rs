//! The host selects a period and representations and supplies the HTTP client. Each
//! permit covers a complete, independent member, never the muxed presentation.
use super::execution::{Member, Permit};
use dash_mpd::{MPD, Period, Representation};
use reqwest::{Client, Response, StatusCode, header};
use std::{fmt::Write, io, ops::Range, time::Duration};
use url::Url;

const MAX_MPD_BYTES: usize = 4 * 1024 * 1024;
const MAX_SEGMENTS: usize = 100_000;

pub(super) struct Track<'a> {
    pub adaptation: usize,
    pub representation: usize,
    pub permit: Permit<'a>,
}

fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid DASH manifest or segment",
    )
}

fn transport(error: reqwest::Error) -> io::Error {
    io::Error::other(error.without_url())
}

fn decimal(value: &str) -> io::Result<u64> {
    if !value.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid());
    }
    value.parse().map_err(|_| invalid())
}

// DASH and HTTP use inclusive end offsets. Keep the member coordinate separate.
fn byte_range(value: &str) -> io::Result<Range<u64>> {
    let (first, last) = value.split_once('-').ok_or_else(invalid)?;
    let range = decimal(first)?..decimal(last)?.checked_add(1).ok_or_else(invalid)?;
    if range.is_empty() {
        return Err(invalid());
    }
    Ok(range)
}

async fn get(client: &Client, url: Url, range: Option<&Range<u64>>) -> io::Result<Response> {
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(invalid());
    }
    let mut request = client.get(url).header(header::ACCEPT_ENCODING, "identity");
    if let Some(r) = range {
        request = request.header(header::RANGE, format!("bytes={}-{}", r.start, r.end - 1));
    }
    let response = request
        .send()
        .await
        .map_err(transport)?
        .error_for_status()
        .map_err(transport)?;
    let headers = response.headers();
    if headers
        .get_all(header::CONTENT_ENCODING)
        .iter()
        .any(|v| !v.as_bytes().eq_ignore_ascii_case(b"identity"))
    {
        return Err(invalid());
    }
    let content_ranges = headers.get_all(header::CONTENT_RANGE);
    let mut ranges = content_ranges.iter();
    if let Some(want) = range {
        let value = ranges
            .next()
            .ok_or_else(invalid)?
            .to_str()
            .map_err(|_| invalid())?;
        let (unit, spec) = value.split_once(' ').ok_or_else(invalid)?;
        let (actual, total) = spec.split_once('/').ok_or_else(invalid)?;
        if response.status() != StatusCode::PARTIAL_CONTENT
            || !unit.eq_ignore_ascii_case("bytes")
            || byte_range(actual)? != *want
            || (total != "*" && decimal(total)? < want.end)
            || response
                .content_length()
                .is_some_and(|len| len != want.end - want.start)
        {
            return Err(invalid());
        }
    } else if response.status() != StatusCode::OK {
        return Err(invalid());
    }
    if ranges.next().is_some() {
        return Err(invalid());
    }
    Ok(response)
}

async fn manifest(client: &Client, url: Url) -> io::Result<(MPD, Url)> {
    let mut response = get(client, url, None).await?;
    let mut xml = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(transport)? {
        if chunk.len() > MAX_MPD_BYTES - xml.len() {
            return Err(invalid());
        }
        xml.extend_from_slice(&chunk);
    }
    let mpd = dash_mpd::parse(std::str::from_utf8(&xml).map_err(|_| invalid())?)
        .map_err(|_| invalid())?;
    if mpd
        .mpdtype
        .as_deref()
        .is_some_and(|kind| !kind.eq_ignore_ascii_case("static"))
    {
        return Err(io::ErrorKind::Unsupported.into());
    }
    Ok((mpd, response.url().clone()))
}

struct Part<'a> {
    source: Option<&'a str>,
    range: Option<Range<u64>>,
}

impl<'a> Part<'a> {
    fn new(source: Option<&'a str>, range: Option<&str>) -> io::Result<Self> {
        if source.is_some_and(|url| url.trim().is_empty()) {
            return Err(invalid());
        }
        Ok(Self {
            source,
            range: range.map(byte_range).transpose()?,
        })
    }
}

enum Media<'a> {
    List(Vec<Part<'a>>),
    Template {
        pattern: &'a str,
        start: u64,
        times: Vec<u64>,
    },
}

struct Plan<'a> {
    base: Url,
    representation: &'a Representation,
    init: Option<Part<'a>>,
    media: Media<'a>,
}

fn typed_as(adaptation: &dash_mpd::AdaptationSet, kind: &str) -> bool {
    adaptation
        .contentType
        .as_deref()
        .or_else(|| {
            adaptation
                .mimeType
                .as_deref()?
                .split_once('/')
                .map(|(ty, _)| ty)
        })
        .is_some_and(|ty| ty.eq_ignore_ascii_case(kind))
}

fn plan<'a>(
    mpd: &'a MPD,
    period: &'a Period,
    url: &Url,
    track: &Track<'_>,
    kind: &str,
) -> io::Result<Plan<'a>> {
    let set = period
        .adaptations
        .get(track.adaptation)
        .filter(|set| typed_as(set, kind))
        .ok_or_else(invalid)?;
    let rep = set
        .representations
        .get(track.representation)
        .ok_or_else(invalid)?;
    let mut base = url.clone();
    for urls in [&mpd.base_url, &period.BaseURL, &set.BaseURL, &rep.BaseURL] {
        if let Some(next) = urls.iter().find(|u| !u.base.trim().is_empty()) {
            base = base.join(next.base.trim()).map_err(|_| invalid())?;
        }
    }
    let lists = [&rep.SegmentList, &set.SegmentList, &period.SegmentList]
        .into_iter()
        .filter_map(Option::as_ref);
    let templates = [
        &rep.SegmentTemplate,
        &set.SegmentTemplate,
        &period.SegmentTemplate,
    ]
    .into_iter()
    .filter_map(Option::as_ref);
    let (init, media) = if let Some(list) = lists.clone().find(|l| !l.segment_urls.is_empty()) {
        if templates.clone().next().is_some() || list.segment_urls.len() > MAX_SEGMENTS {
            return Err(invalid());
        }
        let init = lists
            .clone()
            .find_map(|l| l.Initialization.as_ref())
            .map(|i| Part::new(i.sourceURL.as_deref(), i.range.as_deref()))
            .transpose()?;
        let parts = list
            .segment_urls
            .iter()
            .map(|s| Part::new(s.media.as_deref(), s.mediaRange.as_deref()))
            .collect::<io::Result<Vec<_>>>()?;
        if base == *url
            && (init.iter().any(|i| i.source.is_none()) || parts.iter().any(|p| p.source.is_none()))
        {
            return Err(invalid());
        }
        (init, Media::List(parts))
    } else {
        let pattern = templates
            .clone()
            .find_map(|t| t.media.as_deref())
            .filter(|v| !v.is_empty())
            .ok_or_else(invalid)?;
        // Inherit the initialization URL and its range together, never from two different elements.
        let init = templates
            .clone()
            .find_map(|t| {
                if let Some(source) = &t.initialization {
                    Some(Part::new(Some(source), None))
                } else {
                    t.Initialization
                        .as_ref()
                        .map(|i| Part::new(i.sourceURL.as_deref(), i.range.as_deref()))
                }
            })
            .transpose()?;
        if base == *url && init.as_ref().is_some_and(|i| i.source.is_none()) {
            return Err(invalid());
        }
        let start = templates.clone().find_map(|t| t.startNumber).unwrap_or(1);
        let scale = templates.clone().find_map(|t| t.timescale).unwrap_or(1);
        let origin = templates
            .clone()
            .find_map(|t| t.presentationTimeOffset)
            .unwrap_or(0);
        let timeline = templates.clone().find_map(|t| t.SegmentTimeline.as_ref());
        let duration = templates.clone().find_map(|t| t.duration);
        let length = period.duration.or_else(|| {
            (mpd.periods.len() == 1)
                .then_some(mpd.mediaPresentationDuration)
                .flatten()
        });
        let times = segment_times(length, scale, origin, timeline, duration)?;
        start
            .checked_add(times.len() as u64 - 1)
            .ok_or_else(invalid)?;
        (
            init,
            Media::Template {
                pattern,
                start,
                times,
            },
        )
    };
    Ok(Plan {
        base,
        representation: rep,
        init,
        media,
    })
}

fn segment_times(
    length: Option<Duration>,
    scale: u64,
    origin: u64,
    timeline: Option<&dash_mpd::SegmentTimeline>,
    duration: Option<f64>,
) -> io::Result<Vec<u64>> {
    if scale == 0 {
        return Err(invalid());
    }
    let units = || -> io::Result<u128> {
        length
            .ok_or_else(invalid)?
            .as_nanos()
            .checked_mul(u128::from(scale))
            .ok_or_else(invalid)
    };
    let mut times = Vec::new();
    if let Some(timeline) = timeline {
        let mut cursor = 0;
        for (index, s) in timeline.segments.iter().enumerate() {
            let start = s.t.unwrap_or(cursor);
            if s.d == 0 || start < cursor {
                return Err(invalid());
            }
            let count = match s.r.unwrap_or(0) {
                -1 => match timeline.segments.get(index + 1) {
                    Some(next) => {
                        let delta = next
                            .t
                            .and_then(|t| t.checked_sub(start))
                            .ok_or_else(invalid)?;
                        if delta % s.d != 0 {
                            return Err(invalid());
                        }
                        delta / s.d
                    }
                    None => {
                        let ticks = u64::try_from(units()?.div_ceil(1_000_000_000))
                            .map_err(|_| invalid())?;
                        origin
                            .checked_add(ticks)
                            .and_then(|end| end.checked_sub(start))
                            .ok_or_else(invalid)?
                            .div_ceil(s.d)
                    }
                },
                r => u64::try_from(r).map_err(|_| invalid())? + 1,
            };
            if count > (MAX_SEGMENTS - times.len()) as u64 {
                return Err(invalid());
            }
            cursor = start;
            for _ in 0..count {
                times.push(cursor);
                cursor = cursor.checked_add(s.d).ok_or_else(invalid)?;
            }
        }
    } else {
        let step = duration
            .filter(|d| d.is_finite() && *d > 0.0)
            .ok_or_else(invalid)?;
        let count = (units()? as f64 / 1_000_000_000.0 / step).ceil();
        if !(1.0..=MAX_SEGMENTS as f64).contains(&count) {
            return Err(invalid());
        }
        for n in 0..count as usize {
            let tick = (n as f64 * step).round();
            if tick >= u64::MAX as f64 {
                return Err(invalid());
            }
            times.push(origin.checked_add(tick as u64).ok_or_else(invalid)?);
        }
    }
    if times.is_empty() {
        return Err(invalid());
    }
    Ok(times)
}

fn expand(
    mut pattern: &str,
    rep: &Representation,
    point: Option<(u64, u64)>,
) -> io::Result<String> {
    let mut result = String::new();
    while let Some((literal, rest)) = pattern.split_once('$') {
        result.push_str(literal);
        let (token, tail) = rest.split_once('$').ok_or_else(invalid)?;
        pattern = tail;
        match token {
            "" => result.push('$'),
            "RepresentationID" => result.push_str(rep.id.as_deref().ok_or_else(invalid)?),
            _ => {
                let (name, width) = if let Some((name, fmt)) = token.split_once("%0") {
                    let width = decimal(fmt.strip_suffix('d').ok_or_else(invalid)?)?;
                    if !(1..=20).contains(&width) {
                        return Err(invalid());
                    }
                    (name, width as usize)
                } else {
                    (token, 0)
                };
                let value = match name {
                    "Bandwidth" => rep.bandwidth.ok_or_else(invalid)?,
                    "Number" => point.ok_or_else(invalid)?.0,
                    "Time" => point.ok_or_else(invalid)?.1,
                    _ => return Err(invalid()),
                };
                write!(result, "{value:0width$}").map_err(io::Error::other)?;
            }
        }
        if result.len() > 64 * 1024 {
            return Err(invalid());
        }
    }
    result.push_str(pattern);
    Ok(result)
}

async fn transfer(client: &Client, plan: Plan<'_>, mut permit: Permit<'_>) -> io::Result<u64> {
    let mut offset = 0;
    let count = match &plan.media {
        Media::List(parts) => parts.len(),
        Media::Template { times, .. } => times.len(),
    };
    let init = plan
        .init
        .iter()
        .map(|part| (part.source, part.range.as_ref(), None));
    let media = (0..count).map(|i| match &plan.media {
        Media::List(parts) => (parts[i].source, parts[i].range.as_ref(), None),
        Media::Template {
            pattern,
            start,
            times,
        } => (Some(*pattern), None, Some((*start + i as u64, times[i]))),
    });
    for (source, range, point) in init.chain(media) {
        permit.check()?;
        let url = match source {
            None => plan.base.clone(),
            Some(s) if matches!(plan.media, Media::Template { .. }) => plan
                .base
                .join(&expand(s, plan.representation, point)?)
                .map_err(|_| invalid())?,
            Some(s) => plan.base.join(s).map_err(|_| invalid())?,
        };
        let mut response = get(client, url, range).await?;
        let expected = range
            .map(|r| r.end - r.start)
            .or_else(|| response.content_length());
        let remaining = permit.span().end - offset;
        if expected.is_some_and(|n| n == 0 || n > remaining) {
            return Err(invalid());
        }
        let mut received = 0u64;
        while let Some(chunk) = response.chunk().await.map_err(transport)? {
            received = received
                .checked_add(chunk.len() as u64)
                .ok_or_else(invalid)?;
            if received > expected.unwrap_or(remaining) {
                return Err(invalid());
            }
            permit.emit(offset, &chunk)?;
            offset += chunk.len() as u64;
        }
        if received == 0 || expected.is_some_and(|n| received != n) {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
    }
    permit.check()?;
    Ok(offset)
}

/// Returns accepted member lengths, not a group completion decision. Dropping the
/// joined futures aborts only these requests, including a stalled sibling body.
pub(super) async fn execute(
    client: &Client,
    url: Url,
    period_index: usize,
    video: Track<'_>,
    audio: Option<Track<'_>>,
) -> io::Result<(u64, Option<u64>)> {
    let Member { generation, index } = video.permit.member();
    if video.permit.span().start != 0
        || audio.as_ref().is_some_and(|a| {
            let other = a.permit.member();
            other.generation != generation || other.index == index || a.permit.span().start != 0
        })
    {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let video_cancel = video.permit.cancellation();
    let audio_cancel = audio
        .as_ref()
        .map_or(video_cancel, |a| a.permit.cancellation());
    let run = async move {
        let (mpd, base) = manifest(client, url).await?;
        let period = mpd.periods.get(period_index).ok_or_else(invalid)?;
        let video_plan = plan(&mpd, period, &base, &video, "video")?;
        let Some(audio) = audio else {
            if period.adaptations.iter().any(|set| typed_as(set, "audio")) {
                return Err(invalid());
            }
            return Ok((transfer(client, video_plan, video.permit).await?, None));
        };
        let audio_plan = plan(&mpd, period, &base, &audio, "audio")?;
        let (v, a) = tokio::try_join!(
            transfer(client, video_plan, video.permit),
            transfer(client, audio_plan, audio.permit)
        )?;
        Ok((v, Some(a)))
    };
    tokio::select! {
        biased;
        _ = video_cancel.cancelled() => Err(io::ErrorKind::Interrupted.into()),
        _ = audio_cancel.cancelled(), if !std::ptr::eq(video_cancel, audio_cancel) => Err(io::ErrorKind::Interrupted.into()),
        result = run => {
            let lengths = result?;
            if video_cancel.is_cancelled() || audio_cancel.is_cancelled() {
                return Err(io::ErrorKind::Interrupted.into());
            }
            Ok(lengths)
        },
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::super::execution::Sink;
    use super::*;
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
    };
    use tokio_util::sync::CancellationToken;

    const PAIR: &str = r#"<MPD xmlns="urn:mpeg:dash:schema:mpd:2011" type="static" mediaPresentationDuration="PT3S">
      <BaseURL>media/</BaseURL><Period>
        <AdaptationSet contentType="video">
          <SegmentList><Initialization range="2-3"/></SegmentList>
          <Representation id="v" bandwidth="200">
            <BaseURL>v.mp4</BaseURL>
            <SegmentList><SegmentURL mediaRange="4-6"/><SegmentURL mediaRange="7-7"/></SegmentList>
          </Representation>
        </AdaptationSet>
        <AdaptationSet mimeType="audio/mp4">
          <SegmentTemplate initialization="$RepresentationID$-init" media="$RepresentationID$-$Number%02d$-$Time$"
              startNumber="8" timescale="1" presentationTimeOffset="10">
            <SegmentTimeline><S t="10" d="2" r="-1"/></SegmentTimeline>
          </SegmentTemplate>
          <Representation id="a" bandwidth="100"/>
        </AdaptationSet>
      </Period></MPD>"#;

    fn single(parts: &str) -> String {
        format!(
            r#"<MPD xmlns="urn:mpeg:dash:schema:mpd:2011" type="static">
            <Period><AdaptationSet contentType="video"><Representation id="v" bandwidth="100">
            <SegmentList>{parts}</SegmentList></Representation></AdaptationSet></Period></MPD>"#
        )
    }

    fn track<'a>(
        adaptation: usize,
        limit: u64,
        token: &'a CancellationToken,
        sink: &'a mut (dyn Sink + Send),
    ) -> Track<'a> {
        let member = Member {
            generation: 2,
            index: 10 + adaptation as u32,
        };
        Track {
            adaptation,
            representation: 0,
            permit: Permit::new(member, 0..limit, token, sink).unwrap(),
        }
    }

    fn record(index: u32, output: &mut Vec<u8>) -> impl Sink + Send + '_ {
        move |member: Member, offset: u64, data: &[u8]| {
            assert_eq!(
                member,
                Member {
                    generation: 2,
                    index
                }
            );
            assert_eq!(offset, output.len() as u64);
            output.extend_from_slice(data);
            Ok(())
        }
    }

    fn full(body: &str) -> String {
        format!(
            "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
    }

    fn partial(span: &str, body: &str) -> String {
        format!(
            "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {span}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
    }

    // Both ends run in this scope. Even on timeout or panic no listener or server task survives.
    async fn loopback(
        xml: &str,
        video: Track<'_>,
        audio: Option<Track<'_>>,
        mut reply: impl FnMut(&str, Option<&str>) -> Option<String>,
    ) -> io::Result<(u64, Option<u64>)> {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let url = Url::parse(&format!(
            "http://{}/show.mpd",
            listener.local_addr().unwrap()
        ))
        .unwrap();
        let client = Client::builder().no_proxy().build().unwrap();
        let serve = async {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let mut stream = BufReader::new(socket);
                let mut request = String::new();
                while !request.ends_with("\r\n\r\n") {
                    assert_ne!(stream.read_line(&mut request).await.unwrap(), 0);
                }
                let path = request.split_ascii_whitespace().nth(1).unwrap();
                let range = request
                    .lines()
                    .filter_map(|line| line.split_once(':'))
                    .find(|(name, _)| name.eq_ignore_ascii_case("range"))
                    .map(|(_, value)| value.trim());
                let response = if path == "/show.mpd" {
                    assert!(range.is_none());
                    full(xml)
                } else if let Some(response) = reply(path, range) {
                    response
                } else {
                    std::future::pending::<String>().await
                };
                stream
                    .get_mut()
                    .write_all(response.as_bytes())
                    .await
                    .unwrap();
            }
        };
        tokio::select! {
            result = execute(&client, url, 0, video, audio) => result,
            _ = serve => unreachable!(),
            _ = tokio::time::sleep(Duration::from_secs(3)) => panic!("DASH request stalled"),
        }
    }

    #[tokio::test]
    async fn ranged_video_and_timeline_audio_use_separate_member_coordinates() {
        let token = CancellationToken::new();
        let (mut video, mut audio) = (Vec::new(), Vec::new());
        let result = loopback(
            PAIR,
            track(0, 6, &token, &mut record(10, &mut video)),
            Some(track(1, 4, &token, &mut record(11, &mut audio))),
            |path, range| {
                Some(match (path, range) {
                    ("/media/v.mp4", Some("bytes=2-3")) => partial("2-3/8", "IV"),
                    ("/media/v.mp4", Some("bytes=4-6")) => partial("4-6/8", "one"),
                    ("/media/v.mp4", Some("bytes=7-7")) => partial("7-7/8", "!"),
                    ("/media/a-init", None) => full("IA"),
                    ("/media/a-08-10", None) => full("A"),
                    ("/media/a-09-12", None) => full("B"),
                    other => panic!("unexpected request: {other:?}"),
                })
            },
        )
        .await
        .unwrap();
        assert_eq!(result, (6, Some(4)));
        assert_eq!(video, b"IVone!");
        assert_eq!(audio, b"IAAB");
    }

    #[tokio::test]
    async fn duration_template_keeps_init_range_and_final_fractional_segment() {
        let xml = r#"<MPD xmlns="urn:mpeg:dash:schema:mpd:2011" type="static">
          <Period duration="PT4S"><AdaptationSet contentType="video">
            <SegmentTemplate duration="2.5" timescale="1" media="$$-$Number$-$Time$">
              <Initialization sourceURL="$RepresentationID$" range="1-2"/>
            </SegmentTemplate>
            <Representation id="v" bandwidth="100"/>
          </AdaptationSet></Period></MPD>"#;
        let token = CancellationToken::new();
        let mut output = Vec::new();
        let result = loopback(
            xml,
            track(0, 4, &token, &mut record(10, &mut output)),
            None,
            |path, range| {
                Some(match (path, range) {
                    ("/v", Some("bytes=1-2")) => partial("1-2/3", "IV"),
                    ("/$-1-0", None) => full("A"),
                    ("/$-2-3", None) => full("B"),
                    other => panic!("unexpected request: {other:?}"),
                })
            },
        )
        .await
        .unwrap();
        assert_eq!(result, (4, None));
        assert_eq!(output, b"IVAB");
    }

    #[tokio::test]
    async fn dynamic_missing_audio_and_invalid_ranges_fail_before_transfer() {
        let token = CancellationToken::new();
        let mut output = Vec::new();
        for xml in [
            PAIR.replace("static", "dynamic"),
            PAIR.to_owned(),
            single(r#"<Initialization sourceURL="init" range="9-7"/><SegmentURL media="v"/>"#),
            single(
                r#"<Initialization sourceURL="init"/><SegmentURL media="v" mediaRange="0-18446744073709551615"/>"#,
            ),
            single(r#"<SegmentURL media="v" mediaRange="+1-3"/>"#),
            single(r#"<Initialization sourceURL="only"/>"#),
        ] {
            let error = loopback(
                &xml,
                track(0, 10, &token, &mut record(10, &mut output)),
                None,
                |_, _| panic!("invalid MPD requested data"),
            )
            .await
            .unwrap_err();
            assert_eq!(
                error.kind(),
                if xml.contains("dynamic") {
                    io::ErrorKind::Unsupported
                } else {
                    io::ErrorKind::InvalidData
                }
            );
        }
        assert!(output.is_empty());
    }

    #[tokio::test]
    async fn init_and_media_require_the_exact_partial_response_before_emission() {
        let token = CancellationToken::new();
        for parts in [
            r#"<Initialization sourceURL="v" range="5-6"/><SegmentURL media="tail"/>"#,
            r#"<SegmentURL media="v" mediaRange="5-6"/>"#,
        ] {
            let xml = single(parts);
            for response in [
                full("AB"),
                partial("4-5/10", "AB"),
                partial("5-6/6", "AB"),
                partial("5-6/10", "XYZ"),
                partial("5-6/10", "X"),
            ] {
                let mut output = Vec::new();
                let error = loopback(
                    &xml,
                    track(0, 8, &token, &mut record(10, &mut output)),
                    None,
                    |path, range| {
                        assert_eq!((path, range), ("/v", Some("bytes=5-6")));
                        Some(response.clone())
                    },
                )
                .await
                .unwrap_err();
                assert_eq!(error.kind(), io::ErrorKind::InvalidData);
                assert!(output.is_empty());
            }
        }
    }

    #[tokio::test]
    async fn chunked_range_is_checked_even_without_a_content_length() {
        let xml = single(r#"<SegmentURL media="v" mediaRange="5-6"/>"#);
        let token = CancellationToken::new();
        for (body, kind) in [
            ("X", io::ErrorKind::UnexpectedEof),
            ("XYZ", io::ErrorKind::InvalidData),
        ] {
            let mut output = Vec::new();
            let error = loopback(&xml, track(0, 8, &token, &mut record(10, &mut output)), None, |_, _| {
                Some(format!("HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 5-6/10\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{body}\r\n0\r\n\r\n", body.len()))
            }).await.unwrap_err();
            assert_eq!(error.kind(), kind);
            assert!(output.len() <= 2);
        }
    }

    #[tokio::test]
    async fn audio_sink_failure_or_cancellation_never_reports_a_successful_pair() {
        for cancel in [false, true] {
            let video_token = CancellationToken::new();
            let audio_token = CancellationToken::new();
            let mut video = Vec::new();
            let mut audio_sink =
                |_: Member, _: u64, _: &[u8]| Err(io::Error::from(io::ErrorKind::StorageFull));
            let error = loopback(
                PAIR,
                track(0, 6, &video_token, &mut record(10, &mut video)),
                Some(track(1, 4, &audio_token, &mut audio_sink)),
                |path, range| {
                    if path == "/media/a-init" {
                        if cancel {
                            audio_token.cancel();
                            return None; // No HTTP response: cancellation must interrupt the pending send.
                        }
                        return Some(full("IA"));
                    }
                    assert_eq!(path, "/media/v.mp4");
                    Some(match range.unwrap() {
                        "bytes=2-3" => partial("2-3/8", "IV"),
                        "bytes=4-6" => partial("4-6/8", "one"),
                        "bytes=7-7" => partial("7-7/8", "!"),
                        other => panic!("unexpected range {other}"),
                    })
                },
            )
            .await
            .unwrap_err();
            assert_eq!(
                error.kind(),
                if cancel {
                    io::ErrorKind::Interrupted
                } else {
                    io::ErrorKind::StorageFull
                }
            );
            assert!(!video_token.is_cancelled());
        }
    }

    #[tokio::test]
    async fn cancellation_during_emission_stops_the_next_segment() {
        let token = CancellationToken::new();
        let mut output = Vec::new();
        let mut sink = |_: Member, _: u64, bytes: &[u8]| {
            output.extend_from_slice(bytes);
            token.cancel();
            Ok(())
        };
        let xml = single(r#"<Initialization sourceURL="init"/><SegmentURL media="tail"/>"#);
        let error = loopback(&xml, track(0, 10, &token, &mut sink), None, |path, _| {
            assert_eq!(path, "/init");
            Some(full("I"))
        })
        .await
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Interrupted);
        assert_eq!(output, b"I");
    }

    #[tokio::test]
    async fn member_limit_stops_after_init_without_leaking_media_bytes() {
        let token = CancellationToken::new();
        let mut output = Vec::new();
        let xml = single(r#"<Initialization sourceURL="init"/><SegmentURL media="v"/>"#);
        let error = loopback(
            &xml,
            track(0, 3, &token, &mut record(10, &mut output)),
            None,
            |path, _| Some(full(if path == "/init" { "IV" } else { "XX" })),
        )
        .await
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(output, b"IV");
    }
}
