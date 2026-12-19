//! URL hints only. The response and explicit track information can refine these hints.

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Manifest {
    Hls,
    Dash,
}

pub(crate) fn manifest(url: &str) -> Option<Manifest> {
    let path = url.split(['?', '#']).next()?;
    let (_, extension) = path.rsplit_once('.')?;
    if extension.eq_ignore_ascii_case("m3u8") || extension.eq_ignore_ascii_case("m3u") {
        Some(Manifest::Hls)
    } else if extension.eq_ignore_ascii_case("mpd") {
        Some(Manifest::Dash)
    } else {
        None
    }
}

pub(crate) fn is_ftp_url(url: &str) -> bool {
    url.get(..6)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("ftp://"))
}

/// Whether the URL path ends in an HLS manifest extension.
/// ```
/// assert!(fluxdown_engine::source_kind::is_hls_url("https://example.org/live.M3U8?token=1"));
/// ```
pub fn is_hls_url(url: &str) -> bool {
    manifest(url) == Some(Manifest::Hls)
}

/// Whether the URL path ends in a DASH manifest extension.
/// ```
/// assert!(!fluxdown_engine::source_kind::is_dash_url("https://example.org/file?next=test.mpd"));
/// ```
pub fn is_dash_url(url: &str) -> bool {
    manifest(url) == Some(Manifest::Dash)
}
