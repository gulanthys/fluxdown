use std::sync::Arc;

use super::{
    DownloadProtocol, OriginalRequest, PlanTask, ProtocolProxies, ProxyConfig, ResolveRequest,
    ResolveResult, ResolveVariant, ResolverRoutes, VariantChoice, accept_retry,
    collapse_resolve_variants, display_container, finalize_output, remaining_plan,
    repeatable_capture, with_extension,
};
use crate::auto_proxy::{CandidateSource, RoutePath};
use crate::downloader::CapturedRequestBody;
use crate::intercept::RequestPatch;
use crate::plugin::call_egress::{EgressOutcome, EgressPlan, EgressStep};

const SOURCE: &str = "https://source.test/video#item";
const HTTP: &str = "socks5://http.test:1080";
const HLS: &str = "socks5://hls.test:1080";
const PLAYLIST: &str = "https://cdn.test/live.m3u8";

fn routes(http: &str, hls: &str, original: OriginalRequest) -> ResolverRoutes {
    let overrides = ProtocolProxies::from_config(
        &[
            ("proxy_protocol_http".to_owned(), http.to_owned()),
            ("proxy_protocol_hls".to_owned(), hls.to_owned()),
        ]
        .into(),
    );
    let (plan, routes) = ResolverRoutes::new(
        &ProxyConfig::default(),
        Arc::new(overrides),
        SOURCE,
        PlanTask::default(),
        original,
    );
    plan.unwrap();
    routes
}

fn request() -> ResolveRequest {
    ResolveRequest {
        task_id: "task".into(),
        url: SOURCE.into(),
        auth_ref: String::new(),
        cookies: "session=origin".into(),
        referrer: String::new(),
        user_agent: "Browser".into(),
        extra_headers: Default::default(),
        resolver_item: "item@variant".into(),
    }
}

fn resolved(url: &str) -> ResolveResult {
    ResolveResult {
        url: url.to_owned(),
        ..ResolveResult::default()
    }
}

fn variant(url: &str, bandwidth: i64) -> ResolveVariant {
    ResolveVariant {
        label: "1080p".to_owned(),
        url: url.to_owned(),
        bandwidth,
        width: 1920,
        height: 1080,
        container: "mp4".to_owned(),
        ..ResolveVariant::default()
    }
}

#[test]
fn merged_variants_follow_output_container_without_changing_selection_identity() {
    let mut pair = variant("https://cdn.test/v.mp4", 1_000);
    pair.audio_url = Some("https://cdn.test/a.m4a".into());
    pair.file_name = Some("Mix｜開車.mp4".into());
    let mut single = variant("https://cdn.test/a.m4a", 500);
    single.audio_url = Some(String::new());
    assert_eq!(display_container(&pair, false, "mkv"), "mkv");
    assert_eq!(display_container(&single, true, "mkv"), "mp4");
    assert_eq!(
        display_container(&variant(PLAYLIST, 100), false, "mkv"),
        "mkv"
    );
    let mut result = ResolveResult {
        variants: vec![pair],
        ..ResolveResult::default()
    };
    result.apply_variant(0);
    finalize_output(&mut result, "mkv");
    assert_eq!(result.file_name.as_deref(), Some("Mix｜開車.mkv"));
    result = resolved(PLAYLIST);
    result.file_name = Some("live.mp4".into());
    finalize_output(&mut result, "mkv");
    assert_eq!(result.file_name.as_deref(), Some("live.mp4"));
}

#[test]
fn undetermined_container_is_cleared_and_top_level_pair_renamed() {
    let mut result = ResolveResult {
        audio_url: Some("https://cdn.test/a.m4a".to_owned()),
        file_name: Some("clip.webm".to_owned()),
        ..resolved("https://cdn.test/video")
    };
    let choice = variant("https://cdn.test/video", 1_000);
    assert_eq!(display_container(&choice, true, "auto"), "");
    finalize_output(&mut result, "auto");
    assert_eq!(result.file_name.as_deref(), Some("clip.webm"));
    assert_eq!(display_container(&choice, true, "bogus"), "mp4");
    finalize_output(&mut result, "bogus");
    assert_eq!(result.file_name.as_deref(), Some("clip.mp4"));
}

#[test]
fn blank_audio_clears_inherited_track_without_predicting_a_merge() {
    let original = OriginalRequest {
        has_audio: true,
        ..OriginalRequest::resume("", false)
    };
    for blank in ["", " \t\n", "\u{3000}"] {
        let mut single = variant(SOURCE, 500);
        single.audio_url = Some(blank.into());
        assert_eq!(display_container(&single, true, "mkv"), "mp4");
        let mut result = ResolveResult {
            audio_url: Some("https://cdn.test/audio".into()),
            file_name: Some("single.mp4".into()),
            variants: vec![single],
            ..ResolveResult::default()
        };
        result.apply_variant(0);
        let route = original.target(&result).unwrap();
        assert_eq!(route.protocol, DownloadProtocol::Http);
        assert!(!route.has_audio);
        finalize_output(&mut result, "mkv");
        assert_eq!(result.file_name.as_deref(), Some("single.mp4"));
        assert_eq!(result.audio_url.as_deref(), Some(""));
    }
}

#[test]
fn missing_variant_audio_inherits_the_top_level_track_or_clear_marker() {
    let original = OriginalRequest::resume("", false);
    let audio = "https://cdn.test/audio";
    for (top, protocol, container, name, track) in [
        (audio, DownloadProtocol::Dash, "mkv", "clip.mkv", audio),
        (" \t", DownloadProtocol::Http, "mp4", "clip.mp4", ""),
    ] {
        let choice = variant(SOURCE, 500);
        let mut result = ResolveResult {
            audio_url: Some(top.into()),
            file_name: Some("clip.mp4".into()),
            variants: vec![choice],
            ..resolved(SOURCE)
        };
        let top_pair = original.target(&result).unwrap().has_audio;
        assert_eq!(
            display_container(&result.variants[0], top_pair, "mkv"),
            container
        );
        result.apply_variant(0);
        assert_eq!(original.target(&result).unwrap().protocol, protocol);
        finalize_output(&mut result, "mkv");
        assert_eq!(result.file_name.as_deref(), Some(name));
        assert_eq!(result.audio_url.as_deref(), Some(track));
    }
}

#[test]
fn extension_replacement_keeps_dotted_titles() {
    assert_eq!(with_extension("a.b.webm", "mkv"), "a.b.mkv");
    assert_eq!(with_extension("Vol.1 第二集", "mp4"), "Vol.1 第二集.mp4");
    assert_eq!(with_extension(".hidden", "mp4"), ".hidden.mp4");
    assert_eq!(with_extension("noext", "mkv"), "noext.mkv");
}

#[test]
fn does_not_retry_when_protocols_share_exit_or_hls_was_already_hinted() {
    for routes in [
        routes(HTTP, HTTP, OriginalRequest::resume("", false)),
        routes(HTTP, HLS, OriginalRequest::resume("", true)),
    ] {
        assert!(
            routes
                .retry(None, &resolved(PLAYLIST), None)
                .unwrap()
                .is_none()
        );
    }
}

#[tokio::test]
async fn retry_plan_uses_resolved_protocol_override_and_original_page() {
    let routes = routes(HTTP, HLS, OriginalRequest::resume("", false));
    let retry = routes
        .retry(Some(request()), &resolved(PLAYLIST), None)
        .unwrap()
        .unwrap();
    assert_eq!(retry.target.protocol, DownloadProtocol::Hls);
    let plan = retry.plan(&EgressOutcome::default()).await.unwrap();
    assert_eq!(plan.steps[0].proxy.host, "hls.test");
    assert_eq!(retry.request.url, SOURCE);
    assert_eq!(retry.request.resolver_item, "item@variant");
    assert_eq!(retry.request.cookies, "session=origin");
}

#[tokio::test]
async fn retry_accepts_same_variant_after_protocol_switch() {
    let original = OriginalRequest::resume("", false);
    let lower_quality = |url| ResolveVariant {
        label: "720p".to_owned(),
        ..variant(url, 500)
    };
    let mut first = ResolveResult {
        variants: vec![
            lower_quality("https://cdn.test/old-720.m3u8"),
            variant(PLAYLIST, 1_000),
        ],
        default_variant_index: 1,
        ..ResolveResult::default()
    };
    let choice = collapse_resolve_variants("task", &mut first, None, "mkv", true)
        .await
        .unwrap();
    let replacement = ResolveResult {
        variants: vec![
            variant("https://cdn.test/new.m3u8", 1_500),
            lower_quality("https://cdn.test/new-720.m3u8"),
        ],
        default_variant_index: 1,
        ..ResolveResult::default()
    };
    let accepted = accept_retry(
        Some(replacement),
        choice.as_ref(),
        original.target(&first).unwrap(),
        original,
    )
    .unwrap()
    .unwrap();
    assert_eq!(accepted.url, "https://cdn.test/new.m3u8");
    assert!(accepted.variants.is_empty());
}

#[test]
fn retry_rejects_variant_mismatch_or_a_different_exit() {
    let original = OriginalRequest::resume("", false);
    let target = original.target(&resolved(PLAYLIST)).unwrap();
    let choice = VariantChoice::new(&[variant(PLAYLIST, 1_000)], 0).unwrap();
    for variants in [
        vec![ResolveVariant {
            label: "720p".into(),
            ..variant(PLAYLIST, 1_000)
        }],
        vec![ResolveVariant {
            container: "webm".into(),
            ..variant(PLAYLIST, 1_000)
        }],
        vec![variant(PLAYLIST, 1_000), variant(PLAYLIST, 1_000)],
        vec![],
    ] {
        let replacement = ResolveResult {
            variants,
            ..resolved(PLAYLIST)
        };
        assert!(accept_retry(Some(replacement), Some(&choice), target, original).is_err());
    }
    assert!(
        accept_retry(
            Some(resolved("https://cdn.test/video.mp4")),
            None,
            target,
            original
        )
        .is_err()
    );
}

#[test]
fn ambiguous_first_choice_never_authorizes_a_second_call() {
    let routes = routes(HTTP, HLS, OriginalRequest::resume("", false));
    let choice = VariantChoice::new(&[variant(PLAYLIST, 1_000), variant(PLAYLIST, 1_000)], 1);
    assert!(
        routes
            .retry(Some(request()), &resolved(PLAYLIST), choice)
            .is_err()
    );
}

#[test]
fn pair_and_mpd_are_different_even_on_the_same_dash_exit() {
    let original = OriginalRequest::resume("", false);
    let pair = ResolveResult {
        audio_url: Some("https://cdn.test/audio".to_owned()),
        ..resolved("https://cdn.test/video")
    };
    let target = original.target(&pair).unwrap();
    assert_eq!(target.protocol, DownloadProtocol::Dash);
    assert!(
        accept_retry(
            Some(resolved("https://cdn.test/dash.mpd")),
            None,
            target,
            original
        )
        .is_err()
    );
    let explicit_single = ResolveResult {
        audio_url: Some(String::new()),
        ..pair
    };
    let paired_start = OriginalRequest {
        has_audio: true,
        ..original
    };
    assert_eq!(
        paired_start.target(&explicit_single).unwrap().protocol,
        DownloadProtocol::Http
    );
    assert_eq!(
        paired_start
            .target(&resolved("https://cdn.test/video"))
            .unwrap(),
        target
    );
}

#[test]
fn capture_repeatability_requires_the_original_method_body_and_probe_evidence() {
    assert!(repeatable_capture(None, false, 0, false));
    assert!(repeatable_capture(Some(" head "), false, 12, true));
    assert!(!repeatable_capture(Some("POST"), false, 12, true));
    assert!(!repeatable_capture(Some("GET"), true, 12, true));
    assert!(!repeatable_capture(Some("GET"), false, -1, true));
    assert!(!repeatable_capture(Some("GET"), false, 12, false));
}

#[test]
fn post_body_and_single_use_results_do_not_authorize_protocol_replay() {
    let post = routes(HTTP, HLS, OriginalRequest::resume("POST", false));
    assert!(
        post.retry(Some(request()), &resolved(PLAYLIST), None)
            .is_err()
    );
    let routes = routes(HTTP, HLS, OriginalRequest::resume("", false));
    let target = routes.original.target(&resolved(PLAYLIST)).unwrap();
    for result in [
        ResolveResult {
            ephemeral: true,
            range_supported: true,
            ..resolved(PLAYLIST)
        },
        ResolveResult {
            request: Some(RequestPatch {
                ephemeral: Some(true),
                ..RequestPatch::default()
            }),
            ..resolved(PLAYLIST)
        },
        ResolveResult {
            request: Some(RequestPatch {
                method: Some("POST".into()),
                ..RequestPatch::default()
            }),
            ..resolved(PLAYLIST)
        },
        ResolveResult {
            request: Some(RequestPatch {
                body: Some(CapturedRequestBody::Urlencoded { raw: "k=v".into() }),
                ..RequestPatch::default()
            }),
            ..resolved(PLAYLIST)
        },
    ] {
        assert!(routes.retry(Some(request()), &result, None).is_err());
        assert!(accept_retry(Some(result), None, target, routes.original).is_err());
    }
}

#[test]
fn spent_takeoff_is_removed_and_exhaustion_never_falls_back_to_direct() {
    let direct = RoutePath::Direct;
    let manual = RoutePath::Proxy(CandidateSource::ManualFields);
    let plan = || EgressPlan {
        steps: [direct, manual]
            .into_iter()
            .map(|route| EgressStep {
                route: Some(route),
                label: "",
                proxy: ProxyConfig::default(),
                explicit: false,
            })
            .collect(),
        ..EgressPlan::default()
    };
    let task = PlanTask {
        tried: &[direct],
        ..PlanTask::default()
    };
    let filtered = remaining_plan(plan(), task, None).unwrap();
    assert_eq!(filtered.steps.len(), 1);
    assert_eq!(filtered.steps[0].route, Some(manual));
    assert!(remaining_plan(plan(), task, Some(manual)).is_err());
    let reserved = PlanTask {
        forced: Some(direct),
        ..task
    };
    assert_eq!(
        remaining_plan(plan(), reserved, None).unwrap().steps[0].route,
        Some(direct)
    );
    let missing = PlanTask {
        forced: Some(RoutePath::Proxy(CandidateSource::System)),
        ..task
    };
    assert!(remaining_plan(plan(), missing, None).is_err());
}
