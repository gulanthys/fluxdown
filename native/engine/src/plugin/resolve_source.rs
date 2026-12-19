//! 提交前把链接交插件解析成最终的单个来源（`daemon.plugin.resolveSource`），供不在本机下载的
//! 场景（云端离线下载）使用。
//!
//! 只读：不建任务、不写库、不弹选择——插件按无人值守规则选定（[`PluginManager::unattended_resolver`]），
//! 画质变体静默取插件给的默认项。结果里的取源上下文（Cookie / Referer / UA / 请求头）是请求参数
//! 与插件改写合并后的最终值；无法脱离本机使用的结果（清单、一次性链接、改写请求方法 / 请求体、
//! 仍是分段清单）报 [`Unsupported`]，由调用方拒绝而不是交出一个注定失败的来源。

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use super::{PluginManager, ResolveRequest, ResolveResult};
use crate::downloader::RequestSpec;
use crate::intercept::{RequestPatch, RequestTarget, patch::apply_request_patch, protocol_kind};
use crate::logger::{log_info, log_warn};

/// 待解析的链接与浏览器 / 表单给出的取源上下文。
#[derive(Debug, Clone, Default)]
pub struct SourceResolveRequest {
    pub url: String,
    pub cookies: String,
    pub referrer: String,
    pub user_agent: String,
    pub extra_headers: HashMap<String, String>,
}

/// 解析出的最终来源。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResolvedSource {
    pub url: String,
    pub audio_url: Option<String>,
    pub file_name: Option<String>,
    pub total_bytes: Option<i64>,
    pub cookies: String,
    pub referrer: String,
    pub user_agent: String,
    pub headers: BTreeMap<String, String>,
}

/// 插件结果无法交给本机以外下载方的原因。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unsupported {
    /// 多文件清单，需要逐项二段解析。
    Manifest,
    /// 一次性 / 防探测链接。
    Ephemeral,
    /// 改写了请求方法或请求体。
    Request,
    /// 结果仍是 HLS / DASH 分段清单。
    Segmented,
}

/// [`resolve_source`] 的结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceResolveOutcome {
    /// 没有插件处理该链接（或插件放行不改写）。
    Unmatched,
    Resolved {
        plugin_id: String,
        source: ResolvedSource,
    },
    Unsupported {
        plugin_id: String,
        reason: Unsupported,
    },
    Failed {
        plugin_id: String,
        error: String,
    },
}

/// HLS / DASH 分段清单地址（忽略查询串与片段）。
#[must_use]
pub fn is_segmented_url(url: &str) -> bool {
    crate::source_kind::manifest(url).is_some()
}

// 丢弃普通 JoinHandle 会让解析继续跑。等待者撤销时一并撤销专用 runtime 上的工作。
struct ResolverTask<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for ResolverTask<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// 在插件专用 runtime 上选插件并解析（同下载任务的 resolve worker；panic 由 `JoinError` 隔离）。
pub async fn resolve_source(
    plugins: Arc<PluginManager>,
    request: SourceResolveRequest,
) -> SourceResolveOutcome {
    let host = host_of(&request.url);
    let mut task = ResolverTask(plugins.runtime_handle().spawn(async move {
        let identity = plugins.unattended_resolver(&request.url).await?;
        let mut request = request;
        let call = ResolveRequest {
            task_id: String::new(),
            url: std::mem::take(&mut request.url),
            auth_ref: String::new(),
            cookies: request.cookies.clone(),
            referrer: request.referrer.clone(),
            user_agent: request.user_agent.clone(),
            extra_headers: request.extra_headers.clone(),
            resolver_item: String::new(),
        };
        let outcome = plugins.resolve(&identity, call).await;
        Some((identity, request, outcome))
    }));
    let (plugin_id, request, outcome) = match (&mut task.0).await {
        Ok(Some(found)) => found,
        Ok(None) => return SourceResolveOutcome::Unmatched,
        Err(error) => {
            let reason = if error.is_cancelled() {
                "resolver task cancelled"
            } else {
                "resolver task panicked"
            };
            log_warn!("[resolve-source] {reason} for {host}");
            return SourceResolveOutcome::Failed {
                plugin_id: String::new(),
                error: reason.to_owned(),
            };
        }
    };
    match outcome {
        Ok(Some(result)) => match settle(request, result) {
            Ok(Some(source)) => {
                log_info!(
                    "[resolve-source] plugin {plugin_id} resolved {host} -> {}{}",
                    host_of(&source.url),
                    if source.audio_url.is_some() {
                        " (+audio)"
                    } else {
                        ""
                    }
                );
                SourceResolveOutcome::Resolved { plugin_id, source }
            }
            Ok(None) => SourceResolveOutcome::Unmatched,
            Err(reason) => {
                log_info!(
                    "[resolve-source] plugin {plugin_id} result for {host} unusable off-host: {reason:?}"
                );
                SourceResolveOutcome::Unsupported { plugin_id, reason }
            }
        },
        Ok(None) => SourceResolveOutcome::Unmatched,
        Err(error) => {
            let reason = match error {
                super::PluginError::Timeout => "plugin resolve timed out",
                super::PluginError::InvalidOutput(_) => "invalid plugin resolve result",
                _ => "plugin resolve failed",
            };
            log_warn!("[resolve-source] plugin {plugin_id} for {host}: {reason}");
            SourceResolveOutcome::Failed {
                plugin_id,
                error: reason.to_owned(),
            }
        }
    }
}

impl ResolveResult {
    /// 所有无人值守入口和交互超时都回到同一个有效默认项。
    pub(crate) fn default_variant(&self) -> usize {
        usize::try_from(self.default_variant_index)
            .ok()
            .filter(|index| *index < self.variants.len())
            .unwrap_or(0)
    }

    /// `Some("")` 清掉顶层音轨；缺字段才继承。选择后不得向下载器交出另一套候选。
    pub(crate) fn apply_variant(&mut self, index: usize) {
        if let Some(variant) = std::mem::take(&mut self.variants).into_iter().nth(index) {
            self.url = variant.url;
            if variant.audio_url.is_some() {
                self.audio_url = variant.audio_url;
            }
            if variant.file_name.is_some() {
                self.file_name = variant.file_name;
            }
            if variant.total_bytes.is_some() {
                self.total_bytes = variant.total_bytes;
            }
        }
    }

    /// 可交给异地 GET 或另一个出口重新解析的结果；Range 担保不是重放许可。
    pub(crate) fn check_repeatable_get(&self) -> Result<(), Unsupported> {
        let patch = self.request.as_ref();
        if self.ephemeral || patch.is_some_and(|p| p.ephemeral == Some(true)) {
            return Err(Unsupported::Ephemeral);
        }
        if patch.is_some_and(|p| {
            p.body.is_some()
                || p.clear_body
                || p.method
                    .as_deref()
                    .is_some_and(|method| !method.trim().eq_ignore_ascii_case("GET"))
        }) {
            return Err(Unsupported::Request);
        }
        Ok(())
    }
}

/// 把插件结果收敛成单个来源：变体静默取默认项，请求改写合并进取源上下文。
/// `Ok(None)` = 插件没有给出地址（视同放行不改写）。
fn settle(
    request: SourceResolveRequest,
    mut result: ResolveResult,
) -> Result<Option<ResolvedSource>, Unsupported> {
    if result.manifest.is_some() {
        return Err(Unsupported::Manifest);
    }
    result.check_repeatable_get()?;
    result.apply_variant(result.default_variant());
    let mut url = trimmed(result.url);
    if url.is_empty() {
        return Ok(None);
    }
    let audio_url = result
        .audio_url
        .map(trimmed)
        .filter(|audio| !audio.is_empty());
    if is_segmented_url(&url) || audio_url.as_deref().is_some_and(is_segmented_url) {
        return Err(Unsupported::Segmented);
    }
    let mut spec = RequestSpec {
        cookies: request.cookies,
        referrer: request.referrer,
        extra_headers: request.extra_headers,
        ..RequestSpec::empty_get()
    };
    if result.request.is_some() || result.extra_headers.is_some() {
        let patch = RequestPatch {
            replace_headers: result.extra_headers,
            ..result.request.unwrap_or_default()
        };
        if patch.url.as_deref().is_some_and(is_segmented_url) {
            return Err(Unsupported::Segmented);
        }
        if patch.max_range_bytes.is_some() {
            return Err(Unsupported::Request);
        }
        let kind = protocol_kind(&url, audio_url.is_some());
        let mut target = RequestTarget {
            url: &mut url,
            spec: &mut spec,
            file_name: None,
            segment_count: None,
            connection_cap: None,
            hint_file_size: None,
            range_verified: None,
            is_resume: false,
            kind,
            has_audio_track: audio_url.is_some(),
        };
        apply_request_patch(&mut target, &patch).map_err(|_| Unsupported::Request)?;
        result.file_name = patch.file_name.or(result.file_name);
        merge_delivery_headers(&mut spec, &url, audio_url.as_deref())?;
    }
    let user_agent = if spec.pins.user_agent {
        ""
    } else {
        &request.user_agent
    };
    let user_agent = crate::http_request::snapshot_user_agent(&spec, &url, user_agent);
    Ok(Some(ResolvedSource {
        audio_url,
        file_name: result.file_name.filter(|name| !name.trim().is_empty()),
        total_bytes: result.total_bytes.filter(|bytes| *bytes > 0),
        cookies: spec.cookies,
        referrer: spec.referrer,
        user_agent,
        headers: spec.extra_headers.into_iter().collect(),
        url,
    }))
}

fn trimmed(value: String) -> String {
    let trimmed = value.trim();
    if trimmed.len() == value.len() {
        value
    } else {
        trimmed.to_owned()
    }
}

/// 离线协议只有一张头表。只限某一轨的凭据不能展平给另一轨。
fn merge_delivery_headers(
    spec: &mut RequestSpec,
    url: &str,
    audio: Option<&str>,
) -> Result<(), Unsupported> {
    if spec.origin_headers.is_empty() {
        return Ok(());
    }
    let primary = crate::auth::site_key(url);
    let secondary = audio.and_then(crate::auth::site_key);
    for rule in std::mem::take(&mut spec.origin_headers) {
        let applies = primary.as_ref() == Some(&rule.origin);
        if audio.is_some() && applies != (secondary.as_ref() == Some(&rule.origin)) {
            return Err(Unsupported::Request);
        }
        if applies {
            for (name, value) in rule.headers {
                spec.extra_headers
                    .retain(|key, _| !key.eq_ignore_ascii_case(&name));
                spec.extra_headers.insert(name, value);
            }
        }
    }
    Ok(())
}

/// 日志只记主机名：完整地址可能带签名参数。
fn host_of(url: &str) -> String {
    url::Url::parse(url)
        .ok()
        .and_then(|parsed| parsed.host_str().map(str::to_owned))
        .unwrap_or_else(|| "<invalid url>".to_owned())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::{ResolvedSource, SourceResolveRequest, Unsupported, settle};
    use crate::downloader::OriginHeaders;
    use crate::intercept::RequestPatch;
    use crate::plugin::{ResolveManifest, ResolveResult, ResolveVariant};

    fn request() -> SourceResolveRequest {
        SourceResolveRequest {
            url: "https://www.bilibili.com/video/BV1".to_owned(),
            cookies: "SESSDATA=1".to_owned(),
            referrer: String::new(),
            user_agent: "UA/1".to_owned(),
            extra_headers: HashMap::from([("Accept".to_owned(), "*/*".to_owned())]),
        }
    }

    fn variant(url: &str, audio: Option<&str>) -> ResolveVariant {
        ResolveVariant {
            label: url.to_owned(),
            url: url.to_owned(),
            audio_url: audio.map(str::to_owned),
            ..ResolveVariant::default()
        }
    }

    #[test]
    fn default_variant_wins_and_request_patch_merges_into_context() {
        let result = ResolveResult {
            variants: vec![
                variant(
                    "https://cdn.example/360.m4s",
                    Some("https://cdn.example/a1.m4s"),
                ),
                variant(
                    "https://cdn.example/1080.m4s",
                    Some("https://cdn.example/a2.m4s"),
                ),
            ],
            default_variant_index: 1,
            file_name: Some("视频.mp4".to_owned()),
            request: Some(RequestPatch {
                referrer: Some("https://www.bilibili.com/".to_owned()),
                set_headers: Some(HashMap::from([("accept".to_owned(), "video/*".to_owned())])),
                origin_headers: Some(vec![
                    OriginHeaders {
                        origin: "https://cdn.example".to_owned(),
                        headers: HashMap::from([("X-Sign".to_owned(), "s".to_owned())]),
                    },
                    OriginHeaders {
                        origin: "https://other.example".to_owned(),
                        headers: HashMap::from([("X-Other".to_owned(), "o".to_owned())]),
                    },
                ]),
                ..RequestPatch::default()
            }),
            ..ResolveResult::default()
        };
        let source = settle(request(), result).unwrap().unwrap();
        assert_eq!(
            source,
            ResolvedSource {
                url: "https://cdn.example/1080.m4s".to_owned(),
                audio_url: Some("https://cdn.example/a2.m4s".to_owned()),
                file_name: Some("视频.mp4".to_owned()),
                total_bytes: None,
                cookies: "SESSDATA=1".to_owned(),
                referrer: "https://www.bilibili.com/".to_owned(),
                user_agent: "UA/1".to_owned(),
                headers: [
                    ("X-Sign".to_owned(), "s".to_owned()),
                    ("accept".to_owned(), "video/*".to_owned()),
                ]
                .into_iter()
                .collect(),
            }
        );
    }

    #[test]
    fn out_of_range_default_falls_back_to_first_variant() {
        let result = ResolveResult {
            variants: vec![variant("https://cdn.example/only.mp4", None)],
            default_variant_index: 7,
            ..ResolveResult::default()
        };
        let source = settle(request(), result).unwrap().unwrap();
        assert_eq!(source.url, "https://cdn.example/only.mp4");
        assert_eq!(source.audio_url, None);
    }

    #[test]
    fn replaced_header_table_drops_request_headers() {
        let result = ResolveResult {
            url: "https://cdn.example/f.zip".to_owned(),
            extra_headers: Some(HashMap::from([("Referer".to_owned(), "r".to_owned())])),
            ..ResolveResult::default()
        };
        let source = settle(request(), result).unwrap().unwrap();
        assert_eq!(
            source.headers.into_iter().collect::<Vec<_>>(),
            vec![("Referer".to_owned(), "r".to_owned())]
        );
    }

    #[test]
    fn origin_headers_must_not_be_replayed_on_the_other_track() {
        for origin in ["https://video.test", "https://audio.test"] {
            let result = ResolveResult {
                url: "https://video.test/v.mp4".to_owned(),
                audio_url: Some("https://audio.test/a.m4a".to_owned()),
                request: Some(RequestPatch {
                    origin_headers: Some(vec![OriginHeaders {
                        origin: origin.to_owned(),
                        headers: HashMap::from([("X-Track".to_owned(), "signed".to_owned())]),
                    }]),
                    ..RequestPatch::default()
                }),
                ..ResolveResult::default()
            };
            assert_eq!(settle(request(), result), Err(Unsupported::Request));
        }
    }

    #[test]
    fn header_removals_and_overrides_follow_the_request_patch() {
        let result = ResolveResult {
            url: "https://video.test/v.mp4".to_owned(),
            request: Some(RequestPatch {
                remove_headers: Some(["Cookie", "USER-agent", "accept"].map(str::to_owned).into()),
                set_headers: Some(HashMap::from([("Accept".to_owned(), "video/*".to_owned())])),
                ..RequestPatch::default()
            }),
            ..ResolveResult::default()
        };
        let resolved = settle(request(), result).unwrap().unwrap();
        assert!(resolved.cookies.is_empty());
        assert!(resolved.user_agent.is_empty());
        assert_eq!(resolved.headers["Accept"], "video/*");
    }

    #[test]
    fn patch_cannot_move_the_selected_variant_to_another_host() {
        let result = ResolveResult {
            variants: vec![variant("https://cdn.test/track", None)],
            request: Some(RequestPatch {
                url: Some("https://other.test/track".to_owned()),
                ..RequestPatch::default()
            }),
            ..ResolveResult::default()
        };
        assert_eq!(settle(request(), result), Err(Unsupported::Request));
    }

    #[test]
    fn results_unusable_off_host_are_rejected() {
        let manifest = ResolveResult {
            manifest: Some(ResolveManifest::default()),
            ..ResolveResult::default()
        };
        assert_eq!(settle(request(), manifest), Err(Unsupported::Manifest));
        let ephemeral = ResolveResult {
            url: "https://cdn.example/once".to_owned(),
            ephemeral: true,
            ..ResolveResult::default()
        };
        assert_eq!(settle(request(), ephemeral), Err(Unsupported::Ephemeral));
        let post = ResolveResult {
            url: "https://cdn.example/f".to_owned(),
            request: Some(RequestPatch {
                method: Some("POST".to_owned()),
                ..RequestPatch::default()
            }),
            ..ResolveResult::default()
        };
        assert_eq!(settle(request(), post), Err(Unsupported::Request));
        let hls = ResolveResult {
            url: "https://cdn.example/master.M3U8?token=1#t".to_owned(),
            ..ResolveResult::default()
        };
        assert_eq!(settle(request(), hls), Err(Unsupported::Segmented));
        let dash_audio = ResolveResult {
            url: "https://cdn.example/v.mp4".to_owned(),
            audio_url: Some("https://cdn.example/a.mpd".to_owned()),
            ..ResolveResult::default()
        };
        assert_eq!(settle(request(), dash_audio), Err(Unsupported::Segmented));
    }

    #[test]
    fn empty_url_and_blank_audio_mean_pass_through_and_single_track() {
        assert_eq!(settle(request(), ResolveResult::default()), Ok(None));
        let result = ResolveResult {
            url: " https://cdn.example/f.zip ".to_owned(),
            audio_url: Some("  ".to_owned()),
            total_bytes: Some(0),
            ..ResolveResult::default()
        };
        let source = settle(request(), result).unwrap().unwrap();
        assert_eq!(source.url, "https://cdn.example/f.zip");
        assert_eq!(source.audio_url, None);
        assert_eq!(source.total_bytes, None);
    }
}
