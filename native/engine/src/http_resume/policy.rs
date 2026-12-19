//! Evidence required before reusing bytes from a replaced HTTP source.

pub(super) fn strong_etag(etag: &[u8]) -> Option<&[u8]> {
    let opaque = etag.strip_prefix(b"\"")?.strip_suffix(b"\"")?;
    opaque
        .iter()
        .all(|&b| b == 0x21 || (0x23..=0x7e).contains(&b) || b >= 0x80)
        .then_some(etag)
}

pub(super) fn allows_identity(scheme: &str, has_credentials: bool, encoded: bool) -> bool {
    !encoded && matches!(scheme, "http" | "https") && !has_credentials
}

/// HTTP byte ranges include both endpoints.
pub(super) struct ByteRange {
    pub(super) start: i64,
    pub(super) end: i64,
    pub(super) total: i64,
}

pub(super) enum ContentLength {
    Absent,
    Bytes(i64),
    Invalid,
}

/// Read only the facts needed so far: a failed range never needs a length.
pub(super) trait RangeHeaders {
    fn content_range(&self) -> Option<ByteRange>;
    fn content_length(&self) -> ContentLength;
}

pub(super) fn matches_range(status: u16, headers: &impl RangeHeaders, expected: ByteRange) -> bool {
    if status != 206 {
        return false;
    }
    let Some(actual) = headers.content_range() else {
        return false;
    };
    actual.start == expected.start
        && actual.end >= actual.start
        && actual.end == expected.end
        && actual.end < actual.total
        && actual.total == expected.total
        && match headers.content_length() {
            ContentLength::Absent => true,
            ContentLength::Bytes(length) => length == actual.end - actual.start + 1,
            ContentLength::Invalid => false,
        }
}
