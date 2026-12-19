//! Proof for reusing HTTP bytes after replacing a download address.

mod policy;

use reqwest::{StatusCode, Url, header};
use sha2::{Digest as _, Sha256};
use url::Position;

use self::policy::{ByteRange, ContentLength, RangeHeaders};
use crate::downloader::{detect_content_encoding, unsupported_content_encoding};

pub(crate) const UNVERIFIED_SOURCE_ERROR: &str = "download address changed; the existing partial file was kept because the new source could not be verified";

fn single_header(
    headers: &header::HeaderMap,
    name: header::HeaderName,
) -> Option<&header::HeaderValue> {
    let mut values = headers.get_all(name).iter();
    let value = values.next()?;
    values.next().is_none().then_some(value)
}

/// Read the one strong entity-tag permitted on a representation.
pub(crate) fn strong_etag(headers: &header::HeaderMap) -> Option<&[u8]> {
    policy::strong_etag(single_header(headers, header::ETAG)?.as_bytes())
}

fn parse_byte_count(raw: &str) -> Option<i64> {
    // HTTP requires 1*DIGIT; integer parsing alone also accepts a leading sign.
    if !raw.as_bytes().first()?.is_ascii_digit() {
        return None;
    }
    raw.parse().ok()
}

impl RangeHeaders for header::HeaderMap {
    fn content_range(&self) -> Option<ByteRange> {
        let raw = single_header(self, header::CONTENT_RANGE)?.to_str().ok()?;
        let (unit, remainder) = raw.split_once(' ')?;
        if !unit.eq_ignore_ascii_case("bytes") {
            return None;
        }
        let (interval, total) = remainder.split_once('/')?;
        let (start, end) = interval.split_once('-')?;
        Some(ByteRange {
            start: parse_byte_count(start)?,
            end: parse_byte_count(end)?,
            total: parse_byte_count(total)?,
        })
    }

    fn content_length(&self) -> ContentLength {
        let mut lengths = self.get_all(header::CONTENT_LENGTH).iter();
        let Some(value) = lengths.next() else {
            return ContentLength::Absent;
        };
        if lengths.next().is_some() {
            return ContentLength::Invalid;
        }
        match value.to_str().ok().and_then(parse_byte_count) {
            Some(length) => ContentLength::Bytes(length),
            None => ContentLength::Invalid,
        }
    }
}

/// A strong ETag is scoped to a resource, not globally unique. Query
/// parameters are opaque; even names commonly used to sign URLs can select
/// the resource on an arbitrary origin.
pub(crate) fn response_identity(url: &Url, headers: &header::HeaderMap) -> Option<String> {
    identity_digest(url, headers).map(hex::encode)
}

fn identity_digest(url: &Url, headers: &header::HeaderMap) -> Option<[u8; 32]> {
    let etag = strong_etag(headers)?;
    let encoded = detect_content_encoding(headers).is_some()
        || unsupported_content_encoding(headers).is_some();
    let has_credentials = !url.username().is_empty() || url.password().is_some();
    if !policy::allows_identity(url.scheme(), has_credentials, encoded) {
        return None;
    }
    let mut hasher = Sha256::new();
    // Do not accept persisted identities computed with older query rules.
    hasher.update(b"full-query-v2\0");
    // For credential-free HTTP(S) the serialized prefix is the ASCII origin.
    hasher.update(&url[..Position::BeforePath]);
    hasher.update(b"\0");
    hasher.update(&url[Position::BeforePath..Position::AfterQuery]);
    hasher.update(b"\0");
    hasher.update(etag);
    Some(hasher.finalize().into())
}

pub(crate) fn window_length(
    headers: &header::HeaderMap,
    start: i64,
    limit: i64,
    total: i64,
) -> Option<i64> {
    let actual = headers.content_range()?;
    if actual.end > limit
        || headers.get_all(header::CONTENT_TYPE).iter().any(|v| {
            v.to_str().map_or(true, |v| {
                v.split(';')
                    .next()
                    .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("multipart/byteranges"))
            })
        })
    {
        return None;
    }
    let end = actual.end;
    policy::matches_range(206, headers, ByteRange { start, end, total }).then(|| end - start + 1)
}

pub(crate) fn confirms_range(
    expected_identity: &str,
    url: &Url,
    status: StatusCode,
    headers: &header::HeaderMap,
    start: i64,
    upper_bound: i64,
    total: i64,
) -> bool {
    let expected = ByteRange {
        start,
        end: upper_bound,
        total,
    };
    policy::matches_range(status.as_u16(), headers, expected)
        && identity_digest(url, headers).is_some_and(|digest| {
            let mut encoded = [0; 64];
            hex::encode_to_slice(digest, &mut encoded).is_ok()
                && encoded == expected_identity.as_bytes()
        })
}

#[cfg(test)]
mod tests {
    use super::{confirms_range, response_identity};
    use reqwest::{
        StatusCode, Url,
        header::{self, HeaderMap, HeaderValue},
    };

    #[test]
    fn replacement_rejects_encoding_in_any_header_field() {
        let url = Url::parse("https://cdn.test/archive").unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(header::ETAG, HeaderValue::from_static("\"edition-a\""));
        headers.insert(
            header::CONTENT_RANGE,
            HeaderValue::from_static("bytes 4-7/8"),
        );
        headers.insert(
            header::CONTENT_ENCODING,
            HeaderValue::from_static("identity"),
        );
        let identity = response_identity(&url, &headers).expect("plain response proof");

        for value in [
            HeaderValue::from_static("gzip"),
            HeaderValue::from_static("compress"),
            HeaderValue::from_bytes(&[0x80]).unwrap(),
        ] {
            let mut encoded = headers.clone();
            encoded.append(header::CONTENT_ENCODING, value);
            assert!(!confirms_range(
                &identity,
                &url,
                StatusCode::PARTIAL_CONTENT,
                &encoded,
                4,
                7,
                8,
            ));
            assert!(response_identity(&url, &encoded).is_none());
        }
    }

    #[test]
    fn replacement_accepts_opaque_etag_bytes() {
        let url = Url::parse("https://cdn.test/archive").unwrap();
        let mut headers = HeaderMap::new();
        let tag = |b| HeaderValue::from_bytes(&[b'"', b, b'"']).unwrap();
        headers.insert(header::ETAG, tag(0xff));
        headers.insert(
            header::CONTENT_RANGE,
            HeaderValue::from_static("bytes 4-7/8"),
        );
        let identity = response_identity(&url, &headers).expect("opaque response proof");
        let confirms = |headers: &HeaderMap| {
            confirms_range(
                &identity,
                &url,
                StatusCode::PARTIAL_CONTENT,
                headers,
                4,
                7,
                8,
            )
        };
        assert!(confirms(&headers));
        headers.insert(header::ETAG, tag(0x80));
        assert!(!confirms(&headers));
    }

    #[test]
    fn replacement_keeps_persisted_origin_and_empty_query_identity() {
        use sha2::{Digest as _, Sha256};

        let url = Url::parse("https://[::1]:8443/archive?#local").unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(header::ETAG, HeaderValue::from_static("\"edition-a\""));
        let persisted = hex::encode(Sha256::digest(
            b"full-query-v2\0https://[::1]:8443\0/archive?\0\"edition-a\"",
        ));
        assert_eq!(response_identity(&url, &headers), Some(persisted));
    }

    #[test]
    fn replacement_requires_unsigned_decimal_range_fields() {
        let url = Url::parse("https://cdn.test/archive").unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(header::ETAG, HeaderValue::from_static("\"edition-a\""));
        let identity = response_identity(&url, &headers).unwrap();
        let confirms = |headers: &HeaderMap| {
            confirms_range(
                &identity,
                &url,
                StatusCode::PARTIAL_CONTENT,
                headers,
                0,
                0,
                1,
            )
        };
        for range in [
            "bytes +0-0/1",
            "bytes -0-0/1",
            "bytes 0-+0/1",
            "bytes 0--0/1",
            "bytes 0-0/+1",
            "bytes 0-0/-1",
            "bytes 9223372036854775808-0/1",
            "bytes 0-9223372036854775808/1",
            "bytes 0-0/9223372036854775808",
        ] {
            headers.insert(header::CONTENT_RANGE, HeaderValue::from_static(range));
            assert!(!confirms(&headers), "{range}");
        }
        let range = HeaderValue::from_static("bytes 00-000/01");
        headers.insert(header::CONTENT_RANGE, range.clone());
        assert!(confirms(&headers));
        headers.insert(header::CONTENT_LENGTH, HeaderValue::from_static("001"));
        assert!(confirms(&headers));
        headers.append(header::CONTENT_RANGE, range);
        assert!(!confirms(&headers));
    }

    #[test]
    fn replacement_rejects_ambiguous_or_invalid_length_and_tag() {
        let url = Url::parse("https://cdn.test/archive").unwrap();
        let mut headers = HeaderMap::new();
        let tag = HeaderValue::from_static("\"edition-a\"");
        headers.insert(header::ETAG, tag.clone());
        headers.insert(
            header::CONTENT_RANGE,
            HeaderValue::from_static("Bytes 4-7/8"),
        );
        let identity = response_identity(&url, &headers).unwrap();
        let confirms = |headers: &HeaderMap| {
            confirms_range(
                &identity,
                &url,
                StatusCode::PARTIAL_CONTENT,
                headers,
                4,
                7,
                8,
            )
        };
        for length in [
            "3",
            "5",
            "+4",
            "-4",
            "9223372036854775808",
            "invalid",
            "4, 4",
        ] {
            headers.insert(header::CONTENT_LENGTH, HeaderValue::from_static(length));
            assert!(!confirms(&headers), "{length}");
        }
        headers.insert(header::CONTENT_LENGTH, HeaderValue::from_static("4"));
        assert!(confirms(&headers));
        headers.append(header::CONTENT_LENGTH, HeaderValue::from_static("4"));
        assert!(!confirms(&headers));
        headers.remove(header::CONTENT_LENGTH);
        headers.append(header::ETAG, tag);
        assert!(!confirms(&headers));
    }

    #[test]
    fn replacement_needs_matching_resource_version_and_exact_range() {
        let known = Url::parse("https://cdn.test/iso?file=1&X-Amz-Signature=old").expect("old URL");
        let headers = |tag| {
            let mut headers = HeaderMap::new();
            headers.insert(header::ETAG, HeaderValue::from_static(tag));
            headers.insert(
                header::CONTENT_RANGE,
                HeaderValue::from_static("bytes 100-199/200"),
            );
            headers.insert(header::CONTENT_LENGTH, HeaderValue::from_static("100"));
            headers
        };
        let base = headers("\"edition-a\"");
        let identity = response_identity(&known, &base).expect("stored proof");
        let fresh = known;
        let check = |url: &Url, tag, status, start, end, total| {
            confirms_range(&identity, url, status, &headers(tag), start, end, total)
        };
        let partial = StatusCode::PARTIAL_CONTENT;
        assert!(check(&fresh, "\"edition-a\"", partial, 100, 199, 200));
        assert!(!check(&fresh, "\"edition-b\"", partial, 100, 199, 200));
        assert!(!check(&fresh, "W/\"edition-a\"", partial, 100, 199, 200));
        assert!(!check(
            &fresh,
            "\"edition-a\"",
            StatusCode::OK,
            100,
            199,
            200
        ));
        assert!(!check(&fresh, "\"edition-a\"", partial, 101, 199, 200));
        assert!(!check(&fresh, "\"edition-a\"", partial, 100, 198, 200));
        assert!(!check(&fresh, "\"edition-a\"", partial, 100, 199, 201));
        let mut ambiguous = headers("\"edition-a\"");
        ambiguous.append(
            header::CONTENT_RANGE,
            HeaderValue::from_static("bytes 99-198/200"),
        );
        assert!(!confirms_range(
            &identity, &fresh, partial, &ambiguous, 100, 199, 200
        ));
        let mut chunked = headers("\"edition-a\"");
        chunked.remove(header::CONTENT_LENGTH);
        assert!(confirms_range(
            &identity, &fresh, partial, &chunked, 100, 199, 200
        ));
        for changed in [
            "https://cdn.test/iso?file=1&X-Amz-Signature=new",
            "https://cdn.test/iso?file=1&X-Goog-Signature=old",
            "https://cdn.test/iso?file=2",
            "https://cdn.test/other?file=1",
            "https://other.test/iso?file=1",
        ] {
            let url = Url::parse(changed).expect("other URL");
            assert!(!check(&url, "\"edition-a\"", partial, 100, 199, 200));
        }
    }
}
