use std::sync::Arc;
use std::time::Duration;

use futures_util::FutureExt;

use super::{DownloadProtocol, ProtocolProxies, ProxyConfig, QueuedTask, is_bt_url, is_ed2k_url};
use crate::auto_proxy::RoutePath;
use crate::logger::log_info;
use crate::plugin::call_egress::{EgressOutcome, EgressPlan, PlanTask, plan_call};
use crate::plugin::{
    CancelReason, PluginError, PluginManager, ResolveRequest, ResolveResult, ResolveVariant,
};
use crate::selection::HostSelection;

type Plan = Result<EgressPlan, PluginError>;
type Resolution = Result<Option<ResolveResult>, PluginError>;

fn is_audio_track(url: &str) -> bool {
    !url.trim().is_empty()
}

#[derive(Clone, Copy)]
pub(super) struct OriginalRequest {
    has_audio: bool,
    hls_hint: bool,
    repeatable: bool,
}

impl OriginalRequest {
    pub(super) fn start(queued: &QueuedTask) -> Self {
        Self {
            has_audio: queued.audio_url.as_deref().is_some_and(is_audio_track),
            hls_hint: queued.hls_hint,
            repeatable: repeatable_capture(
                queued.method.as_deref(),
                queued.body.is_some(),
                queued.hint_file_size,
                queued.range_supported,
            ),
        }
    }

    pub(super) fn resume(method: &str, hls_hint: bool) -> Self {
        // On resume the old resolver's stored audio URL is a cleanup marker, not a live track.
        Self {
            has_audio: false,
            hls_hint,
            repeatable: method.is_empty(),
        }
    }

    fn target(self, result: &ResolveResult) -> Option<ResolvedRoute> {
        if result.manifest.is_some() || is_bt_url(&result.url) || is_ed2k_url(&result.url) {
            return None;
        }
        let has_audio = result
            .audio_url
            .as_deref()
            .map_or(self.has_audio, is_audio_track);
        Some(ResolvedRoute {
            protocol: DownloadProtocol::for_source(&result.url, has_audio, self.hls_hint),
            has_audio,
        })
    }
}

fn repeatable_capture(
    method: Option<&str>,
    has_body: bool,
    hint: i64,
    range_verified: bool,
) -> bool {
    !has_body
        && method.is_none_or(|method| {
            let method = method.trim();
            method.eq_ignore_ascii_case("GET") || method.eq_ignore_ascii_case("HEAD")
        })
        && (hint == 0 || (hint > 0 && range_verified))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ResolvedRoute {
    protocol: DownloadProtocol,
    has_audio: bool,
}

struct Replan {
    global: ProxyConfig,
    initial: DownloadProtocol,
    forced: Option<RoutePath>,
    tried: Vec<RoutePath>,
}

pub(super) struct ResolverRoutes {
    pub(super) overrides: Arc<ProtocolProxies>,
    original: OriginalRequest,
    replan: Option<Replan>,
}

fn exit_pinned(url: &str) -> bool {
    crate::segment_coordinator::extract_host(url)
        .as_deref()
        .is_some_and(crate::route_health::exit_pinned_active)
}

impl ResolverRoutes {
    pub(super) fn new(
        global: &ProxyConfig,
        overrides: Arc<ProtocolProxies>,
        url: &str,
        task: PlanTask<'_>,
        mut original: OriginalRequest,
    ) -> (Plan, Self) {
        let protocol = DownloadProtocol::for_source(url, original.has_audio, original.hls_hint);
        let use_protocol = task.proxy_url.is_empty()
            && !global
                .rules
                .as_ref()
                .is_some_and(|rules| rules.first_match(url).is_some())
            && overrides.has_http_family_override()
            && !is_bt_url(url)
            && !is_ed2k_url(url);
        let mut initial = if use_protocol {
            protocol_plan(global, &overrides, url, task, protocol)
        } else {
            Ok(plan_call(global, url, task))
        };
        if let Ok(plan) = &mut initial {
            if original.repeatable && (use_protocol || plan.steps.len() > 1) {
                original.repeatable = !exit_pinned(url);
            }
            if !original.repeatable {
                plan.steps.truncate(1);
            }
        }
        (
            initial,
            Self {
                overrides,
                original,
                replan: use_protocol.then(|| Replan {
                    global: global.clone(),
                    initial: protocol,
                    forced: task.forced,
                    tried: task.tried.to_vec(),
                }),
            },
        )
    }

    fn retry(
        &self,
        request: Option<ResolveRequest>,
        resolved: &ResolveResult,
        choice: Option<VariantChoice>,
    ) -> Result<Option<ResolverRetry<'_>>, PluginError> {
        let Some(replan) = &self.replan else {
            return Ok(None);
        };
        let Some(target) = self.original.target(resolved) else {
            return Ok(None);
        };
        if self.overrides.raw(replan.initial) == self.overrides.raw(target.protocol) {
            return Ok(None);
        }
        resolved
            .check_repeatable_get()
            .map_err(|_| replay_denied())?;
        let request = request
            .filter(|req| {
                self.original.repeatable && !exit_pinned(&req.url) && !exit_pinned(&resolved.url)
            })
            .ok_or_else(replay_denied)?;
        if choice.as_ref().is_some_and(|choice| !choice.unique) {
            return Err(variant_changed());
        }
        Ok(Some(ResolverRetry {
            request,
            target,
            choice,
            replan,
            routes: self,
        }))
    }
}

fn replay_denied() -> PluginError {
    PluginError::InvalidOutput(
        "Cannot replay a single-use resolver request on another exit".to_owned(),
    )
}

fn variant_changed() -> PluginError {
    PluginError::InvalidOutput(
        "Resolver changed or ambiguously matched the selected variant after switching protocol proxy"
            .to_owned(),
    )
}

fn protocol_plan(
    global: &ProxyConfig,
    overrides: &ProtocolProxies,
    subject: &str,
    task: PlanTask<'_>,
    protocol: DownloadProtocol,
) -> Result<EgressPlan, PluginError> {
    let proxy = overrides
        .route(protocol)
        .map_err(|error| PluginError::Runtime(error.to_string()))?;
    Ok(match proxy {
        Some(proxy) => EgressPlan::fixed(proxy, true, global.rules.clone()),
        None => plan_call(global, subject, task),
    })
}

async fn attempt(
    manager: &PluginManager,
    identity: &str,
    req: ResolveRequest,
    plan: Result<EgressPlan, PluginError>,
) -> (Result<Option<ResolveResult>, PluginError>, EgressOutcome) {
    let plan = match plan {
        Ok(plan) => plan,
        Err(error) => return (Err(error), EgressOutcome::default()),
    };
    match std::panic::AssertUnwindSafe(manager.resolve_planned(identity, req, Some(plan)))
        .catch_unwind()
        .await
    {
        Ok(result) => result,
        Err(_) => (
            Err(PluginError::Runtime("resolver panicked".to_owned())),
            EgressOutcome::default(),
        ),
    }
}

/// The same plugin, original request (including resolver_item) and output preference
/// apply to both calls. A successful first call is the only source of a retry.
pub(super) async fn resolve(
    (plan, routes): (Plan, &ResolverRoutes),
    manager: &PluginManager,
    identity: &str,
    request: ResolveRequest,
    selector: Option<&dyn HostSelection>,
    container: impl Future<Output = String>,
) -> (Resolution, EgressOutcome, Option<CancelReason>) {
    let selector = selector.filter(|_| request.resolver_item.is_empty());
    let original = (routes.replan.is_some() && routes.original.repeatable).then(|| request.clone());
    let task_id = (selector.is_some() && original.is_none()).then(|| request.task_id.clone());
    let (mut result, mut egress) = attempt(manager, identity, request, plan).await;
    let Ok(Some(resolved)) = &mut result else {
        return (result, egress, None);
    };
    let container = if !resolved.variants.is_empty()
        || resolved.audio_url.as_deref().is_some_and(is_audio_track)
    {
        container.await
    } else {
        String::new()
    };
    let choice = match collapse_resolve_variants(
        original
            .as_ref()
            .map(|req| req.task_id.as_str())
            .or(task_id.as_deref())
            .unwrap_or_default(),
        resolved,
        selector,
        &container,
        original.is_some(),
    )
    .await
    {
        Ok(choice) => choice,
        Err(()) => {
            return (
                Ok(None),
                egress,
                Some(CancelReason::VariantSelectionCancelled),
            );
        }
    };
    match routes.retry(original, resolved, choice) {
        Ok(None) => {}
        Err(error) => return (Err(error), egress, None),
        Ok(Some(retry)) => {
            (result, egress) = retry.run(manager, identity, egress).await;
        }
    }
    if let Ok(Some(resolved)) = &mut result {
        finalize_output(resolved, &container);
    }
    (result, egress, None)
}

struct ResolverRetry<'a> {
    request: ResolveRequest,
    target: ResolvedRoute,
    choice: Option<VariantChoice>,
    replan: &'a Replan,
    routes: &'a ResolverRoutes,
}

impl ResolverRetry<'_> {
    async fn plan(&self, first: &EgressOutcome) -> Plan {
        let global = self.replan.global.clone();
        let overrides = self.routes.overrides.clone();
        let protocol = self.target.protocol;
        let url = self.request.url.clone();
        let used = first.used.as_ref().and_then(|step| step.route);
        let forced = self
            .replan
            .forced
            .filter(|_| used.is_none() && first.failed.is_empty());
        let mut tried = self.replan.tried.clone();
        tried.extend_from_slice(&first.failed);
        tokio::task::spawn_blocking(move || {
            let task = PlanTask {
                proxy_url: "",
                forced,
                tried: &tried,
            };
            let plan = protocol_plan(&global, &overrides, &url, task, protocol)?;
            remaining_plan(plan, task, used)
        })
        .await
        .map_err(|_| PluginError::Runtime("Failed to plan protocol proxy".to_owned()))?
    }

    async fn run(
        self,
        manager: &PluginManager,
        identity: &str,
        mut first: EgressOutcome,
    ) -> (Resolution, EgressOutcome) {
        let plan = self.plan(&first).await;
        let (replacement, mut egress) = attempt(manager, identity, self.request, plan).await;
        if !first.failed.is_empty() {
            first.failed.append(&mut egress.failed);
            egress.failed = first.failed;
        }
        let result = replacement.and_then(|result| {
            accept_retry(
                result,
                self.choice.as_ref(),
                self.target,
                self.routes.original,
            )
        });
        (result, egress)
    }
}

// plan_call excludes tried alternatives, but its chosen takeoff can also be spent.
// A forced Auto route was reserved (and marked tried) before the first fixed exit.
fn remaining_plan(mut plan: EgressPlan, task: PlanTask<'_>, used: Option<RoutePath>) -> Plan {
    if let Some(forced) = task.forced
        && let Some(takeoff) = plan.steps.first().and_then(|step| step.route)
        && forced != takeoff
    {
        return Err(PluginError::Runtime(
            "Reserved resolver exit unavailable".to_owned(),
        ));
    }
    plan.steps.retain(|step| {
        step.route.is_none_or(|route| {
            Some(route) != used && (Some(route) == task.forced || !task.tried.contains(&route))
        })
    });
    if plan.steps.is_empty() {
        return Err(PluginError::Runtime(
            "No unused resolver exit available".to_owned(),
        ));
    }
    Ok(plan)
}

pub(super) struct VariantChoice {
    label: String,
    container: String,
    width: i64,
    height: i64,
    required_bandwidth: Option<i64>,
    unique: bool,
}

impl VariantChoice {
    fn new(variants: &[ResolveVariant], index: usize) -> Option<Self> {
        let variant = variants.get(index)?;
        let mut choice = Self {
            label: variant.label.clone(),
            container: variant.container.clone(),
            width: variant.width,
            height: variant.height,
            required_bandwidth: None,
            unique: true,
        };
        if variants
            .iter()
            .filter(|variant| choice.matches(variant))
            .nth(1)
            .is_some()
        {
            choice.required_bandwidth = Some(variant.bandwidth);
            choice.unique = choice.matching_index(variants).is_some();
        }
        Some(choice)
    }

    fn matches(&self, variant: &ResolveVariant) -> bool {
        self.label == variant.label
            && self.container == variant.container
            && self.width == variant.width
            && self.height == variant.height
            && self
                .required_bandwidth
                .is_none_or(|bandwidth| bandwidth == variant.bandwidth)
    }

    fn matching_index(&self, variants: &[ResolveVariant]) -> Option<usize> {
        let mut matches = variants
            .iter()
            .enumerate()
            .filter(|(_, variant)| self.matches(variant));
        let index = matches.next()?.0;
        matches.next().is_none().then_some(index)
    }
}

fn accept_retry(
    result: Option<ResolveResult>,
    choice: Option<&VariantChoice>,
    target: ResolvedRoute,
    original: OriginalRequest,
) -> Resolution {
    if let Some(mut resolved) = result {
        if let Some(choice) = choice {
            let index = choice
                .matching_index(&resolved.variants)
                .ok_or_else(variant_changed)?;
            resolved.apply_variant(index);
        } else if !resolved.variants.is_empty() {
            return Err(variant_changed());
        }
        resolved
            .check_repeatable_get()
            .map_err(|_| replay_denied())?;
        if original.target(&resolved) == Some(target) {
            return Ok(Some(resolved));
        }
    }
    Err(PluginError::InvalidOutput(
        "Resolver changed the download route after switching protocol proxy".to_owned(),
    ))
}

pub(super) async fn collapse_resolve_variants(
    task_id: &str,
    result: &mut ResolveResult,
    selector: Option<&dyn HostSelection>,
    container: &str,
    track_choice: bool,
) -> Result<Option<VariantChoice>, ()> {
    let mut index = result.default_variant();
    if result.variants.len() > 1
        && let Some(selector) = selector
    {
        // PluginManager validates at most 50 variants; both indexes fit the host's i32.
        let top_pair = result.audio_url.as_deref().is_some_and(is_audio_track);
        let options: Vec<_> = result
            .variants
            .iter()
            .enumerate()
            .map(|(i, v)| crate::model::ResolveVariantOption {
                index: i as i32,
                label: v.label.clone(),
                container: display_container(v, top_pair, container).to_owned(),
                bandwidth: v.bandwidth,
                width: v.width,
                height: v.height,
                total_bytes: v.total_bytes.unwrap_or(0),
            })
            .collect();
        let outcome = selector
            .select_resolve_variant(task_id, &options, index as i32, Duration::from_secs(60))
            .await;
        log_info!("[plugin-resolve] task {task_id} variant selection outcome: {outcome:?}");
        let selected = usize::try_from(outcome.into_inner()).map_err(|_| ())?;
        if selected < result.variants.len() {
            index = selected;
        }
    }
    let choice = if track_choice {
        VariantChoice::new(&result.variants, index)
    } else {
        None
    };
    result.apply_variant(index);
    Ok(choice)
}

// Never replace the plugin's original container in the selection evidence with a
// display-only prediction: two different tracks can both be shown as e.g. MKV.
fn display_container<'a>(variant: &'a ResolveVariant, top_pair: bool, container: &str) -> &'a str {
    let pair = variant
        .audio_url
        .as_deref()
        .map_or(top_pair, is_audio_track);
    if pair || crate::source_kind::manifest(&variant.url).is_some() {
        crate::media_output::predicted_ext(container).unwrap_or_default()
    } else {
        &variant.container
    }
}

fn finalize_output(result: &mut ResolveResult, container: &str) {
    let Some(audio) = &mut result.audio_url else {
        return;
    };
    if !is_audio_track(audio) {
        // The queue inherits on None and clears a previous track on Some("").
        audio.clear();
        return;
    }
    if let Some(ext) = crate::media_output::predicted_ext(container)
        && let Some(name) = &mut result.file_name
    {
        *name = with_extension(name, ext);
    }
}

/// 换扩展名：末段 `.xxx`（1–5 位字母数字）视为扩展名，否则直接追加。
fn with_extension(name: &str, ext: &str) -> String {
    match name.rsplit_once('.') {
        Some((stem, old))
            if !stem.is_empty()
                && (1..=5).contains(&old.len())
                && old.chars().all(|c| c.is_ascii_alphanumeric()) =>
        {
            format!("{stem}.{ext}")
        }
        _ => format!("{name}.{ext}"),
    }
}

#[cfg(test)]
mod tests;
