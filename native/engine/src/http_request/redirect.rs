//! 每跳只依据当前请求、响应和已跟随次数决定下一步，不持有 client、凭据或响应体。

use std::borrow::Cow;

use reqwest::header::{HeaderMap, LOCATION};
use reqwest::{Method, StatusCode};
use url::Url;

use super::MAX_REDIRECTS;

#[derive(Clone, Copy)]
enum Payload<'a> {
    Original(&'a Method),
    BodylessGet,
}

#[derive(Clone, Copy)]
pub(super) struct Plan<'a> {
    payload: Payload<'a>,
    followed: usize,
}

pub(super) enum Decision<'a> {
    Return,
    UnusableLocation,
    UnsupportedScheme,
    LimitExceeded,
    Follow { target: Url, plan: Plan<'a> },
}

impl<'a> Plan<'a> {
    pub(super) fn first(method: &'a Method) -> Self {
        Self {
            payload: Payload::Original(method),
            followed: 0,
        }
    }

    pub(super) fn method(self) -> Method {
        match self.payload {
            Payload::Original(method) => method.clone(),
            Payload::BodylessGet => Method::GET,
        }
    }

    // 原本就是 GET/HEAD 时仍保留捕获的描述头；只有发生方法改写才移除。
    pub(super) fn keeps_body_headers(self) -> bool {
        matches!(self.payload, Payload::Original(_))
    }

    pub(super) fn allows_body(self) -> bool {
        matches!(
            self.payload,
            Payload::Original(method) if *method != Method::GET && *method != Method::HEAD
        )
    }

    pub(super) fn decide(
        self,
        current: &Url,
        status: StatusCode,
        headers: &HeaderMap,
    ) -> Decision<'a> {
        // Fetch HTTP-redirect fetch：改写后即使遇到 307/308 也不能恢复原请求体。
        let rewrite = match status.as_u16() {
            301 | 302 => {
                matches!(self.payload, Payload::Original(method) if *method == Method::POST)
            }
            303 => self.allows_body(),
            307 | 308 => false,
            _ if status.is_redirection() => return Decision::UnusableLocation,
            _ => return Decision::Return,
        };
        let mut locations = headers.get_all(LOCATION).iter();
        let Some(target) = locations
            .next()
            .and_then(|location| redirect_target(current, location.as_bytes()))
        else {
            return Decision::UnusableLocation;
        };
        if !matches!(target.scheme(), "http" | "https") {
            return Decision::UnsupportedScheme;
        }
        if locations.next().is_some()
            || !target.username().is_empty()
            || target.password().is_some()
        {
            return Decision::UnusableLocation;
        }
        if self.followed >= MAX_REDIRECTS {
            return Decision::LimitExceeded;
        }
        Decision::Follow {
            target,
            plan: Self {
                payload: if rewrite {
                    Payload::BodylessGet
                } else {
                    self.payload
                },
                followed: self.followed + 1,
            },
        }
    }
}

// 相对地址按当前 URL 解析。非 UTF-8 的原始字节（如 GBK 文件名）逐字节百分号编码。
fn redirect_target(current: &Url, raw: &[u8]) -> Option<Url> {
    let text = match std::str::from_utf8(raw) {
        Ok(text) => Cow::Borrowed(text),
        Err(_) => Cow::Owned(percent_encode_high_bytes(raw)),
    };
    // HTTP 字段外围只有 SP / HTAB 是可选空白，其他空白可能属于路径或查询。
    let text = text.trim_matches([' ', '\t']);
    if text.is_empty() || text.contains('\t') {
        return None;
    }
    current.join(text).ok()
}

fn percent_encode_high_bytes(raw: &[u8]) -> String {
    fn hex(nibble: u8) -> char {
        char::from(if nibble < 10 {
            b'0' + nibble
        } else {
            b'A' + nibble - 10
        })
    }
    let mut out = String::with_capacity(raw.len() * 3);
    for &byte in raw {
        if byte.is_ascii() {
            out.push(char::from(byte));
        } else {
            out.push('%');
            out.push(hex(byte >> 4));
            out.push(hex(byte & 0x0F));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::{Decision, HeaderMap, LOCATION, MAX_REDIRECTS, Method, Plan, StatusCode, Url};

    #[test]
    fn see_other_preserves_get_and_head_but_never_attaches_a_body() -> anyhow::Result<()> {
        let url = Url::parse("https://example.test/start")?;
        let mut headers = HeaderMap::new();
        headers.insert(LOCATION, "/next".parse()?);
        for method in [Method::GET, Method::HEAD] {
            let Decision::Follow { plan, .. } =
                Plan::first(&method).decide(&url, StatusCode::SEE_OTHER, &headers)
            else {
                anyhow::bail!("303 should be followed");
            };
            assert_eq!(plan.method(), method);
            assert!(plan.keeps_body_headers());
            assert!(!plan.allows_body());
        }
        Ok(())
    }

    #[test]
    fn location_preserves_unicode_whitespace_in_paths_and_queries() -> anyhow::Result<()> {
        let url = Url::parse("https://example.test/files/start")?;
        let mut headers = HeaderMap::new();
        for (location, expected) in [
            (
                " \t\u{a0}file\u{3000}\t ",
                "https://example.test/files/%C2%A0file%E3%80%80",
            ),
            (
                "\t?name=value\u{a0} \t",
                "https://example.test/files/start?name=value%C2%A0",
            ),
        ] {
            headers.insert(
                LOCATION,
                http::HeaderValue::from_bytes(location.as_bytes())?,
            );
            let Decision::Follow { target, .. } =
                Plan::first(&Method::GET).decide(&url, StatusCode::FOUND, &headers)
            else {
                anyhow::bail!("expected to follow {location:?}");
            };
            assert_eq!(target.as_str(), expected);
        }
        Ok(())
    }

    #[test]
    fn location_rejects_empty_targets_and_interior_tabs() -> anyhow::Result<()> {
        let url = Url::parse("https://example.test/start")?;
        let mut headers = HeaderMap::new();
        for location in ["", " \t ", "/fi\tle", "\u{a0}\tfile"] {
            headers.insert(
                LOCATION,
                http::HeaderValue::from_bytes(location.as_bytes())?,
            );
            assert!(matches!(
                Plan::first(&Method::GET).decide(&url, StatusCode::FOUND, &headers),
                Decision::UnusableLocation
            ));
        }
        Ok(())
    }

    #[test]
    fn only_followable_targets_consume_the_budget() -> anyhow::Result<()> {
        let url = Url::parse("https://example.test/files/start")?;
        let mut headers = HeaderMap::new();
        let method = Method::GET;
        let mut plan = Plan::first(&method);
        headers.insert(LOCATION, http::HeaderValue::from_bytes(b"\t../\x81\xfe ")?);
        for _ in 0..MAX_REDIRECTS {
            let Decision::Follow { target, plan: next } =
                plan.decide(&url, StatusCode::FOUND, &headers)
            else {
                anyhow::bail!("a redirect within budget should be followed");
            };
            assert_eq!(target.as_str(), "https://example.test/%81%FE");
            plan = next;
        }
        assert!(matches!(
            plan.decide(&url, StatusCode::OK, &headers),
            Decision::Return
        ));
        assert!(matches!(
            plan.decide(&url, StatusCode::FOUND, &headers),
            Decision::LimitExceeded
        ));
        headers.insert(LOCATION, "ftp://example.test/file".parse()?);
        assert!(matches!(
            plan.decide(&url, StatusCode::FOUND, &headers),
            Decision::UnsupportedScheme
        ));
        headers.insert(LOCATION, "https://[".parse()?);
        assert!(matches!(
            plan.decide(&url, StatusCode::FOUND, &headers),
            Decision::UnusableLocation
        ));
        Ok(())
    }
}
