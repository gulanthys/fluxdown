use std::io;

use reqwest::header::{
    ACCEPT_ENCODING, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE, ETAG,
    HeaderMap, HeaderName, IF_RANGE, RANGE, TRANSFER_ENCODING,
};
use reqwest::{Client, Response, StatusCode};

pub(super) struct Body {
    pub(super) response: Response,
    pub(super) total: u64,
    pub(super) etag: String,
}

pub(super) async fn open(
    client: &Client,
    url: &str,
    offset: u64,
    expected: Option<(&str, u64)>,
) -> io::Result<Body> {
    let mut request = client.get(url).header(ACCEPT_ENCODING, "identity");
    if offset != 0 {
        let Some((etag, _)) = expected.filter(|&(etag, total)| offset < total && strong_etag(etag))
        else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid HTTP resume checkpoint",
            ));
        };
        request = request
            .header(RANGE, format!("bytes={offset}-"))
            .header(IF_RANGE, etag);
    }

    // Do not propagate reqwest errors: their URL or source may contain credentials.
    let response = request.send().await.map_err(|error| {
        if error.is_timeout() {
            io::Error::new(io::ErrorKind::TimedOut, "HTTP request timed out")
        } else {
            io::Error::other("HTTP request failed")
        }
    })?;
    let status = if offset == 0 {
        StatusCode::OK
    } else {
        StatusCode::PARTIAL_CONTENT
    };
    if response.status() != status {
        return Err(invalid("unexpected HTTP status"));
    }
    let (etag, total) = metadata(response.headers(), offset)?;
    if expected.is_some_and(|identity| identity != (etag, total)) {
        return Err(invalid("HTTP representation changed"));
    }
    Ok(Body {
        etag: etag.to_owned(),
        response,
        total,
    })
}

fn metadata(headers: &HeaderMap, offset: u64) -> io::Result<(&str, u64)> {
    if headers.contains_key(TRANSFER_ENCODING)
        || single(headers, CONTENT_ENCODING)?
            .is_some_and(|value| !value.eq_ignore_ascii_case("identity"))
    {
        return Err(invalid("unsupported HTTP encoding"));
    }
    let etag = single(headers, ETAG)?
        .filter(|value| strong_etag(value))
        .ok_or_else(|| invalid("missing or invalid strong ETag"))?;
    let length = single(headers, CONTENT_LENGTH)?
        .and_then(decimal)
        .ok_or_else(|| invalid("missing or invalid Content-Length"))?;
    let total = offset
        .checked_add(length)
        .ok_or_else(|| invalid("HTTP size overflow"))?;
    let range = single(headers, CONTENT_RANGE)?;
    if offset == 0 {
        if range.is_some() {
            return Err(invalid("unexpected Content-Range on full response"));
        }
    } else if length == 0
        || range.and_then(content_range) != Some((offset, total - 1, total))
        || single(headers, CONTENT_TYPE)?.is_some_and(|value| {
            value
                .split(';')
                .next()
                .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("multipart/byteranges"))
        })
    {
        return Err(invalid("inconsistent HTTP range response"));
    }
    Ok((etag, total))
}

fn single(headers: &HeaderMap, name: HeaderName) -> io::Result<Option<&str>> {
    let mut values = headers.get_all(name).iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(invalid("duplicate HTTP header"));
    }
    std::str::from_utf8(value.as_bytes())
        .map(Some)
        .map_err(|_| invalid("invalid HTTP header"))
}

fn strong_etag(value: &str) -> bool {
    matches!(value.as_bytes(), [b'"', opaque @ .., b'"'] if opaque.iter().all(|&b| matches!(b, 0x21 | 0x23..=0x7e | 0x80..=0xff)))
}

fn decimal(value: &str) -> Option<u64> {
    if !value.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    value.parse().ok()
}

fn content_range(value: &str) -> Option<(u64, u64, u64)> {
    let (unit, value) = value.split_once(' ')?;
    if !unit.eq_ignore_ascii_case("bytes") {
        return None;
    }
    let (start, rest) = value.split_once('-')?;
    let (end, total) = rest.split_once('/')?;
    Some((decimal(start)?, decimal(end)?, decimal(total)?))
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::header::HeaderValue;

    #[test]
    fn resumed_body_must_cover_exactly_the_remaining_bytes() {
        let mut headers = HeaderMap::new();
        headers.insert(ETAG, HeaderValue::from_static("\"v1\""));
        headers.insert(CONTENT_LENGTH, HeaderValue::from_static("4"));
        headers.insert(CONTENT_RANGE, HeaderValue::from_static("bytes 6-9/10"));
        assert_eq!(metadata(&headers, 6).unwrap(), ("\"v1\"", 10));
        assert!(metadata(&headers, u64::MAX).is_err());
        for range in [
            "bytes 5-9/10",
            "bytes 6-8/10",
            "bytes 6-9/11",
            "bytes 6-9/*",
            "bytes +6-9/10",
        ] {
            headers.insert(CONTENT_RANGE, HeaderValue::from_static(range));
            assert!(metadata(&headers, 6).is_err(), "{range}");
        }
    }

    #[test]
    fn ambiguous_validators_and_encodings_are_not_resumable() {
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_LENGTH, HeaderValue::from_static("0"));
        for etag in ["W/\"v1\"", "v1", "\"a\", \"b\"", "\"a b\""] {
            headers.insert(ETAG, HeaderValue::from_static(etag));
            assert!(metadata(&headers, 0).is_err(), "{etag}");
        }
        headers.insert(ETAG, HeaderValue::from_static("\"v1\""));
        headers.insert(CONTENT_ENCODING, HeaderValue::from_static("identity"));
        assert_eq!(metadata(&headers, 0).unwrap(), ("\"v1\"", 0));
        headers.append(CONTENT_ENCODING, HeaderValue::from_static("gzip"));
        assert!(metadata(&headers, 0).is_err());
    }
}
