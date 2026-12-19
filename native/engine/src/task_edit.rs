//! Validated, non-secret task properties and write-only request credentials.

use crate::{
    auth,
    db::{Db, DbError},
    file_exists::ExistsDecision,
    model::TaskInfo,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::Path;

mod ownership;
mod rollback;
pub(crate) use ownership::EditFence;
pub(crate) mod storage;

/// Browser provenance is display-only; it never becomes a request header or credentials.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct BrowserSource {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub page_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_url: Option<String>,
}

impl BrowserSource {
    /// Accept only browser navigation URLs usable as HTTP(S) links, never inline credentials.
    pub fn from_urls(page_url: Option<&str>, first_url: Option<&str>) -> Option<Self> {
        fn clean(raw: &str) -> Option<String> {
            if raw.len() > 8192 {
                return None;
            }
            let mut url = reqwest::Url::parse(raw).ok()?;
            if !matches!(url.scheme(), "http" | "https")
                || !url.username().is_empty()
                || url.password().is_some()
            {
                return None;
            }
            url.set_fragment(None);
            (url.as_str().len() <= 8192).then(|| url.into())
        }
        let page_url = page_url.and_then(clean);
        let first_url = first_url.and_then(clean);
        (page_url.is_some() || first_url.is_some()).then_some(Self {
            page_url,
            first_url,
        })
    }
}

/// Per-task overrides. No passwords, cookies or header values belong here.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct TaskProperties {
    pub download_limit_bps: i64,
    pub user_agent: String,
    pub auth_ref: String,
    pub category: String,
    pub tags: Vec<String>,
    pub scheduled_at: i64,
    /// Reference to this task's own protected request material (never projected).
    pub(crate) credential_ref: String,
    /// A successful save advances the owner even when the values change back.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) edit_id: Option<[u8; 16]>,
    /// An explicit Re-download must not adopt any local artifact, including after a restart.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub(crate) fresh_download: bool,
    /// A resolver can complete the extension but cannot replace a user's own basename.
    pub(crate) name_explicit: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub browser_source: Option<BrowserSource>,
}

impl TaskProperties {
    /// Whether the user explicitly chose the basename.
    pub fn name_explicit(&self) -> bool {
        self.name_explicit
    }
}

/// A validated partial update; omitted fields retain their existing values.
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EditTask {
    pub task_id: String,
    pub expected_revision: String,
    pub save_dir: Option<String>,
    pub file_name: Option<String>,
    pub proxy_url: Option<String>,
    pub segments: Option<i32>,
    pub download_limit_bps: Option<i64>,
    pub user_agent: Option<String>,
    pub cookies: Option<String>,
    pub headers: Option<HashMap<String, String>>,
    pub auth_ref: Option<String>,
    pub category: Option<String>,
    pub tags: Option<Vec<String>>,
    pub scheduled_at: Option<i64>,
}

/// Meaningful fields for this task's protocol and lifecycle state.
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EditCapabilities {
    pub request: bool,
    pub proxy: bool,
    pub storage: bool,
    pub rename: bool,
    pub segments: bool,
    pub schedule: bool,
}

/// An editable, redacted snapshot, guarded by a content revision.
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EditSnapshot {
    pub task_id: String,
    pub url: String,
    pub revision: String,
    pub save_dir: String,
    pub file_name: String,
    pub proxy_url: String,
    pub segments: i32,
    pub properties: TaskProperties,
    pub headers: HashMap<String, String>,
    pub cookies_configured: bool,
    pub capabilities: EditCapabilities,
}

pub(crate) const SECRET_MASK: &str = "********";

pub(crate) fn secret_header(name: &str) -> bool {
    [
        "authorization",
        "cookie",
        "token",
        "secret",
        "password",
        "api-key",
        "api_key",
    ]
    .iter()
    .any(|part| {
        name.as_bytes()
            .windows(part.len())
            .any(|bytes| bytes.eq_ignore_ascii_case(part.as_bytes()))
    })
}

fn inline_ref(task: &TaskInfo) -> Option<String> {
    (!task.properties.credential_ref.is_empty()).then(|| task.properties.credential_ref.clone())
}

/// Load the task's own request settings, without expanding another credential reference.
pub(crate) async fn stored_context(
    db: &Db,
    task: &TaskInfo,
) -> Result<(String, String, HashMap<String, String>), DbError> {
    let (mut cookies, referrer, raw) = db
        .load_task_request_context(&task.task_id)
        .await?
        .unwrap_or_default();
    let mut headers: HashMap<String, String> = if raw.is_empty() {
        HashMap::new()
    } else {
        serde_json::from_str(&raw)
            .map_err(|_| DbError::InvalidConfig("invalid stored task request headers".into()))?
    };
    if let Some(reference) = inline_ref(task) {
        let profile = auth::load(db, &reference)
            .await?
            .ok_or_else(|| DbError::InvalidConfig("task credential record is missing".into()))?;
        cookies = profile.cookies.clone();
        profile.apply_to_headers(&mut headers);
    }
    Ok((cookies, referrer, headers))
}

/// Resolve credentials at the request boundary; fail closed on stale or cross-origin references.
pub(crate) async fn request_context(
    db: &Db,
    task: &TaskInfo,
) -> Result<(String, String, HashMap<String, String>), DbError> {
    let (mut cookies, referrer, mut headers) = stored_context(db, task).await?;
    if !task.properties.auth_ref.is_empty() {
        let profile = auth::load(db, &task.properties.auth_ref)
            .await?
            .ok_or_else(|| DbError::InvalidConfig("task credential reference is missing".into()))?;
        if auth::site_key(&task.url).as_deref() != Some(profile.site.as_str())
            || !profile.is_valid_at(auth::now_unix())
        {
            return Err(DbError::InvalidConfig(
                "task credentials are expired or belong to a different origin".into(),
            ));
        }
        if !profile.cookies.is_empty() {
            cookies.clone_from(&profile.cookies);
        }
        profile.apply_to_headers(&mut headers);
    }
    if !task.properties.user_agent.is_empty() {
        headers.retain(|name, _| !name.eq_ignore_ascii_case("user-agent"));
        headers.insert("User-Agent".into(), task.properties.user_agent.clone());
    }
    Ok((cookies, referrer, headers))
}

fn revision(
    task: &TaskInfo,
    context: &(String, String, HashMap<String, String>),
    fence: &EditFence,
) -> Result<String, DbError> {
    // Sort headers before hashing: HashMap iteration must not create false conflicts.
    let ordered: std::collections::BTreeMap<_, _> = context.2.iter().collect();
    let bytes = serde_json::to_vec(&(
        &fence.request,
        fence.request_revision,
        &task.file_name,
        &task.save_dir,
        &task.proxy_url,
        task.segments,
        &task.properties,
        &context.0,
        &context.1,
        ordered,
    ))
    .map_err(|_| DbError::InvalidConfig("could not encode task edit revision".into()))?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

/// BT tasks: `magnet:` links or `torrent-file://` sentinels.
fn is_bt(url: &str) -> bool {
    url.starts_with("magnet:") || url.starts_with("torrent-file://")
}

/// Storage-only save for `daemon.task.moveStorage` on a non-BT task, guarded by the
/// current revision. `Ok(None)` for BT tasks, which move through the BT session journal.
pub async fn storage_move(
    db: &Db,
    task_id: &str,
    save_dir: &str,
) -> Result<Option<EditTask>, String> {
    let task = db
        .load_task_by_id(task_id)
        .await
        .map_err(|e| format!("db: {e:#}"))?
        .ok_or("not-found")?;
    if is_bt(&task.url) {
        return Ok(None);
    }
    let context = stored_context(db, &task)
        .await
        .map_err(|e| format!("credentials: {e:#}"))?;
    Ok(Some(EditTask {
        expected_revision: revision(&task, &context, &EditFence::load(db, &task, false).await?)
            .map_err(|e| format!("db: {e:#}"))?,
        task_id: task.task_id,
        save_dir: Some(save_dir.to_owned()),
        ..Default::default()
    }))
}

/// Fetch only non-secret editable values. URL is read-only in this editor.
pub async fn snapshot(db: &Db, task_id: &str) -> Result<EditSnapshot, String> {
    let task = db
        .load_task_by_id(task_id)
        .await
        .map_err(|e| format!("db: {e:#}"))?
        .ok_or("not-found")?;
    let context = stored_context(db, &task)
        .await
        .map_err(|e| format!("credentials: {e:#}"))?;
    let revision = revision(&task, &context, &EditFence::load(db, &task, false).await?)
        .map_err(|e| format!("db: {e:#}"))?;
    let mut capabilities = capabilities(&task);
    if task.status == 3
        && db.get_exists_decision(task_id).await.map_or(true, |value| {
            ExistsDecision::from_db(&value).has_unowned_path()
        })
    {
        capabilities.storage = false;
        capabilities.rename = false;
    }
    let mut headers = context.2;
    for (name, value) in &mut headers {
        if secret_header(name) {
            *value = SECRET_MASK.into();
        }
    }
    let mut properties = task.properties;
    properties.edit_id = None;
    Ok(EditSnapshot {
        task_id: task.task_id,
        url: if task.origin_url.is_empty() {
            task.url
        } else {
            task.origin_url
        },
        revision,
        save_dir: task.save_dir,
        file_name: task.file_name,
        proxy_url: task.proxy_url,
        segments: task.segments,
        properties,
        headers,
        cookies_configured: !context.0.is_empty(),
        capabilities,
    })
}

pub(crate) fn protect_request_context(
    task: &TaskInfo,
    cookies: &mut String,
    headers: &mut HashMap<String, String>,
) -> Option<auth::AuthProfile> {
    let site = auth::site_key(&task.url)?;
    let mut secrets = HashMap::new();
    headers.retain(|name, value| {
        if secret_header(name) {
            secrets.insert(name.clone(), std::mem::take(value));
            false
        } else {
            true
        }
    });
    if cookies.is_empty() && secrets.is_empty() {
        return None;
    }
    let plugin_id = format!("task-{}@fluxdown", task.task_id);
    Some(auth::AuthProfile {
        auth_ref: format!("{plugin_id}::{site}"),
        plugin_id,
        site,
        kind: "headers".into(),
        cookies: std::mem::take(cookies),
        headers: secrets,
        ..Default::default()
    })
}

#[derive(Default)]
struct PreparedHeaders {
    values: HashMap<String, String>,
    user_agent_changed: bool,
}

fn header_user_agent(headers: &HashMap<String, String>) -> Option<&str> {
    headers.iter().find_map(|(name, value)| {
        name.eq_ignore_ascii_case("user-agent")
            .then_some(value.as_str())
    })
}

pub(crate) struct PreparedEdit {
    fence: EditFence,
    pub original: TaskInfo,
    pub updated: TaskInfo,
    pub cookies: String,
    headers: PreparedHeaders,
    pub profile: Option<auth::AuthProfile>,
    context_changed: bool,
    pub reconnect: bool,
    pub relocate: bool,
}

impl PreparedEdit {
    pub(crate) async fn rename(db: &Db, original: TaskInfo, name: &str) -> Result<Self, String> {
        let relocate = !original.file_clear_state.retains_path_only();
        let fence = EditFence::load(db, &original, relocate).await?;
        let mut updated = original.clone();
        updated.file_name = name.to_owned();
        updated.properties.name_explicit = true;
        updated.properties.edit_id = Some(*uuid::Uuid::new_v4().as_bytes());
        Ok(Self {
            fence,
            original,
            updated,
            cookies: String::new(),
            headers: PreparedHeaders::default(),
            profile: None,
            context_changed: false,
            reconnect: false,
            relocate,
        })
    }
}

/// Validate every field before interrupting a transfer or creating any files.
pub(crate) async fn prepare(db: &Db, patch: EditTask) -> Result<PreparedEdit, String> {
    let original = db
        .load_task_by_id(&patch.task_id)
        .await
        .map_err(|e| format!("db: {e:#}"))?
        .ok_or("not-found")?;
    let moving = !original.file_clear_state.retains_path_only()
        && (patch
            .file_name
            .as_ref()
            .is_some_and(|name| name.trim() != original.file_name)
            || patch
                .save_dir
                .as_ref()
                .is_some_and(|dir| dir.trim() != original.save_dir));
    let fence = EditFence::load(db, &original, moving).await?;
    let context = stored_context(db, &original)
        .await
        .map_err(|e| format!("credentials: {e:#}"))?;
    if revision(&original, &context, &fence).map_err(|e| format!("db: {e:#}"))?
        != patch.expected_revision
    {
        return Err("edit-conflict".into());
    }
    let caps = capabilities(&original);
    if (!caps.proxy && patch.proxy_url.is_some())
        || (!caps.request
            && (patch.user_agent.is_some()
                || patch.headers.is_some()
                || patch.cookies.is_some()
                || patch.auth_ref.is_some()))
        || (!caps.rename && patch.file_name.is_some())
        || (!caps.storage && patch.save_dir.is_some())
        || (!caps.segments && patch.segments.is_some())
        || (!caps.schedule && patch.scheduled_at.is_some())
    {
        return Err("field-unsupported".into());
    }
    let mut updated = original.clone();
    updated.properties.edit_id = Some(*uuid::Uuid::new_v4().as_bytes());
    let (mut cookies, _, mut headers) = context;
    let old_context =
        (patch.cookies.is_some() || patch.headers.is_some() || patch.user_agent.is_some())
            .then(|| (cookies.clone(), headers.clone()));
    if let Some(value) = patch.file_name {
        let value = value.trim();
        if value.is_empty()
            || crate::naming::sanitize_filename(value) != value
            || value.contains(['/', '\\'])
        {
            return Err("invalid-name".into());
        }
        updated.file_name = value.into();
        updated.properties.name_explicit = true;
    }
    if let Some(value) = patch.save_dir {
        if value.trim().is_empty()
            || !std::path::Path::new(value.trim()).is_absolute()
            || value.contains('\0')
        {
            return Err("invalid-directory".into());
        }
        updated.save_dir = value.trim().into();
    }
    if let Some(value) = patch.proxy_url {
        validate_proxy(&value)?;
        updated.proxy_url = value.trim().into();
    }
    if let Some(value) = patch.segments {
        if !(0..=512).contains(&value) {
            return Err("invalid-segments".into());
        }
        updated.segments = value;
    }
    if let Some(value) = patch.download_limit_bps {
        if !(0..=1_000_000_000_000).contains(&value) {
            return Err("invalid-speed-limit".into());
        }
        updated.properties.download_limit_bps = value;
        if is_bt(&original.url) {
            updated.bt_download_limit_bps = value;
        }
    }
    if let Some(value) = patch.user_agent {
        reqwest::header::HeaderValue::from_str(&value).map_err(|_| "invalid-user-agent")?;
        updated.properties.user_agent = value;
        headers.retain(|name, _| !name.eq_ignore_ascii_case("user-agent"));
    }
    if let Some(values) = patch.headers {
        if values.len() > 128 {
            return Err("too-many-headers".into());
        }
        let mut validated = HashMap::with_capacity(values.len());
        for (name, mut value) in values {
            reqwest::header::HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| "invalid-header-name")?;
            if value == SECRET_MASK && secret_header(&name) {
                value = headers
                    .iter()
                    .find(|(old, _)| old.eq_ignore_ascii_case(&name))
                    .map(|(_, value)| value.clone())
                    .ok_or("invalid-secret-placeholder")?;
            }
            if value.len() > 65536 {
                return Err("header-too-long".into());
            }
            reqwest::header::HeaderValue::from_str(&value).map_err(|_| "invalid-header-value")?;
            if validated.insert(name.to_ascii_lowercase(), value).is_some() {
                return Err("duplicate-header".into());
            }
        }
        headers = validated;
    }
    if let Some(value) = patch.cookies {
        if value.len() > 65536 {
            return Err("cookies-too-long".into());
        }
        reqwest::header::HeaderValue::from_str(&value).map_err(|_| "invalid-cookies")?;
        cookies = value;
        headers.retain(|name, _| !name.eq_ignore_ascii_case("cookie"));
    }
    if let Some(value) = patch.auth_ref {
        let value = value.trim();
        if !value.is_empty() {
            let profile = auth::load(db, value)
                .await
                .map_err(|e| format!("credentials: {e:#}"))?
                .ok_or("credential-not-found")?;
            if auth::site_key(&original.url).as_deref() != Some(profile.site.as_str())
                || !profile.is_valid_at(auth::now_unix())
            {
                return Err("credential-origin-or-expiry".into());
            }
        }
        updated.properties.auth_ref = value.into();
    }
    if let Some(value) = patch.category {
        if value.len() > 256 || value.chars().any(char::is_control) {
            return Err("invalid-category".into());
        }
        updated.properties.category = value;
    }
    if let Some(values) = patch.tags {
        if values.len() > 64 {
            return Err("too-many-tags".into());
        }
        let mut tags = Vec::new();
        for value in values {
            let value = value.trim();
            if value.is_empty() {
                continue;
            }
            if value.len() > 256 || value.chars().any(char::is_control) {
                return Err("invalid-tag".into());
            }
            if !tags.iter().any(|old| old == value) {
                tags.push(value.to_owned());
            }
        }
        updated.properties.tags = tags;
    }
    if let Some(value) = patch.scheduled_at {
        if !(0..=253402300799).contains(&value) {
            return Err("invalid-schedule".into());
        }
        updated.properties.scheduled_at = value;
    }
    // A complete editor form can round-trip a learned UA under a different
    // header spelling. Only a change of value or task override takes ownership.
    let user_agent_changed = original.properties.user_agent != updated.properties.user_agent
        || old_context.as_ref().is_some_and(|(_, old_headers)| {
            header_user_agent(old_headers) != header_user_agent(&headers)
        });
    let context_changed = old_context
        .is_some_and(|(old_cookies, old_headers)| old_cookies != cookies || old_headers != headers);
    let reconnect = original.proxy_url != updated.proxy_url
        || original.segments != updated.segments
        || user_agent_changed
        || original.properties.auth_ref != updated.properties.auth_ref
        || context_changed;
    let profile = if context_changed {
        let profile = protect_request_context(&updated, &mut cookies, &mut headers);
        updated.properties.credential_ref = profile
            .as_ref()
            .map(|profile| profile.auth_ref.clone())
            .unwrap_or_default();
        profile
    } else {
        None
    };
    Ok(PreparedEdit {
        fence,
        original,
        updated,
        cookies,
        headers: PreparedHeaders {
            values: headers,
            user_agent_changed,
        },
        profile,
        context_changed,
        reconnect,
        relocate: moving,
    })
}

pub(crate) fn validate_proxy(value: &str) -> Result<(), String> {
    let value = value.trim();
    if value.is_empty() || matches!(value, "direct://" | "system://") {
        return Ok(());
    }
    let url = url::Url::parse(value).map_err(|_| "invalid-proxy")?;
    if crate::proxy_config::ProxyType::parse_str(url.scheme()).is_none()
        || url.host_str().is_none()
        || !value.starts_with(url.scheme())
        || value.ends_with('/')
        || value
            .rsplit(':')
            .next()
            .and_then(|s| s.parse::<u16>().ok())
            .is_none_or(|p| p == 0)
        || !matches!(url.path(), "" | "/")
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err("invalid-proxy".into());
    }
    reqwest::Proxy::all(value).map_err(|_| "invalid-proxy")?;
    Ok(())
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum TaskEditCommitError {
    #[error("edit-conflict")]
    Conflict,
    #[error(transparent)]
    Rejected(#[from] DbError),
    #[error(transparent)]
    Unconfirmed(sqlx::Error),
}

impl TaskEditCommitError {
    pub(crate) fn message(&self) -> String {
        match self {
            Self::Conflict => "edit-conflict".into(),
            Self::Rejected(error) => format!("db: {error:#}"),
            Self::Unconfirmed(error) => format!("db: {error:#}; task edit commit unconfirmed"),
        }
    }
}

impl Db {
    pub(crate) async fn commit_task_edit(
        &self,
        edit: &PreparedEdit,
        plan: Option<&mut storage::MovePlan>,
    ) -> Result<EditFence, TaskEditCommitError> {
        if let Some(plan) = plan.filter(|plan| !plan.pairs.is_empty()) {
            #[cfg(feature = "bt")]
            let flat_handoff = plan
                .flat
                .replacement(self, &edit.updated.task_id, &plan.old_dir, &plan.new_dir)
                .await
                .map_err(DbError::InvalidConfig)?;
            plan.verify_publication().await?;
            let mut write = self.durable_storage_write().await?;
            let result = async {
                let mut tx = write.begin().await.map_err(DbError::from)?;
                edit.check_transaction(&mut tx).await?;
                let journal = plan.commit_journal(&mut tx, edit).await?;
                Self::apply_task_edit(&mut tx, edit, Some(plan)).await?;
                #[cfg(feature = "bt")]
                if let Some((key, old, new)) = flat_handoff {
                    let updated =
                        sqlx::query("UPDATE config SET value = $1 WHERE key = $2 AND value = $3")
                            .bind(new)
                            .bind(key)
                            .bind(old)
                            .execute(&mut *tx)
                            .await
                            .map_err(DbError::from)?;
                    if updated.rows_affected() != 1 {
                        return Err(DbError::InvalidConfig(
                            "flat torrent ownership journal changed during task edit".into(),
                        )
                        .into());
                    }
                }
                let committed = EditFence::read(&mut tx, &edit.updated, true, false).await?;
                tx.commit()
                    .await
                    .map_err(TaskEditCommitError::Unconfirmed)?;
                plan.accept_journal(journal);
                Ok(committed)
            }
            .await;
            // Restore the checked-out connection without losing the
            // distinction between a rejected and an unconfirmed edit.
            return write.finish(Ok(result)).await?;
        }

        let mut tx = self.begin_write().await.map_err(DbError::from)?;
        edit.check_transaction(&mut tx).await?;
        if sqlx::query_scalar::<_, i32>("SELECT 1 FROM config WHERE key = $1")
            .bind(storage::MovePlan::journal_key(&edit.original.task_id))
            .fetch_optional(&mut *tx)
            .await
            .map_err(DbError::from)?
            .is_some()
        {
            return Err(TaskEditCommitError::Conflict);
        }
        Self::apply_task_edit(&mut tx, edit, None).await?;
        let committed = EditFence::read(&mut tx, &edit.updated, edit.relocate, false).await?;
        tx.commit()
            .await
            .map_err(TaskEditCommitError::Unconfirmed)?;
        Ok(committed)
    }

    async fn apply_task_edit(
        tx: &mut sqlx::Transaction<'_, sqlx::Any>,
        edit: &PreparedEdit,
        plan: Option<&storage::MovePlan>,
    ) -> Result<(), DbError> {
        let props = serde_json::to_string(&edit.updated.properties)
            .map_err(|_| DbError::InvalidConfig("task properties encoding failed".into()))?;
        let headers = edit
            .context_changed
            .then(|| serde_json::to_string(&edit.headers.values))
            .transpose()
            .map_err(|_| DbError::InvalidConfig("task headers encoding failed".into()))?;
        let name_changed = edit.original.file_name != edit.updated.file_name;
        let dir_changed = edit.original.save_dir != edit.updated.save_dir;
        // An unchanged field must not overwrite a name concurrently bound by the start prelude.
        // Keep the collision decision on metadata-only edits and keep adopted outputs unowned.
        let (old_partial, old_audio_partial): (String, String) = sqlx::query_as("UPDATE tasks SET name_inferred = CASE WHEN $11 AND file_name <> $1 THEN 0 ELSE name_inferred END,
            category_route = CASE WHEN $12 AND save_dir <> $2 THEN '' ELSE category_route END,
            file_name = CASE WHEN $11 THEN $1 ELSE file_name END,
            save_dir = CASE WHEN $12 THEN $2 ELSE save_dir END,
            proxy_url = $3, segments = $4, edit_properties = $5,
            cookies = CASE WHEN $7 THEN $6 ELSE cookies END,
            extra_headers = CASE WHEN $7 THEN $8 ELSE extra_headers END,
            request_automatic = CASE WHEN $15 THEN request_automatic & ~1 ELSE request_automatic END,
            exists_decision = CASE WHEN NOT ($11 OR $12)
                OR (status = 3 AND exists_decision IN ($13, $14)) THEN exists_decision ELSE '' END,
            bt_download_limit_bps = $9
            WHERE id = $10 RETURNING http_partial_name, audio_partial_name")
            .bind(&edit.updated.file_name).bind(&edit.updated.save_dir).bind(&edit.updated.proxy_url)
            .bind(edit.updated.segments).bind(props).bind(&edit.cookies).bind(edit.context_changed).bind(headers)
            .bind(edit.updated.bt_download_limit_bps).bind(&edit.updated.task_id)
            .bind(name_changed).bind(dir_changed)
            .bind(ExistsDecision::Skip.as_db()).bind(ExistsDecision::Reuse.as_db())
            .bind(edit.headers.user_agent_changed)
            .fetch_one(&mut **tx).await?;
        if name_changed || dir_changed {
            let dir = Path::new(&edit.original.save_dir);
            let pairs = plan.map_or(&[][..], |plan| plan.pairs.as_slice());
            let moved_partial = if old_partial.is_empty() {
                // Older tasks may have bytes in the conventional partial without a registration.
                let source = dir.join(format!(
                    "{}{}",
                    edit.original.file_name,
                    crate::downloader::TEMP_EXT
                ));
                !edit.original.file_name.is_empty() && pairs.iter().any(|(old, _)| *old == source)
            } else {
                let source = dir.join(&old_partial);
                pairs.iter().any(|(old, _)| *old == source)
            };
            if !moved_partial {
                let moved_audio_partial = !old_audio_partial.is_empty() && {
                    let source = dir.join(&old_audio_partial);
                    pairs.iter().any(|(old, _)| *old == source)
                };
                if moved_audio_partial {
                    if !old_partial.is_empty() {
                        sqlx::query("UPDATE tasks SET http_partial_name = '' WHERE id = $1")
                            .bind(&edit.updated.task_id)
                            .execute(&mut **tx)
                            .await?;
                    }
                } else {
                    // A checkpoint belongs to bytes at the old location.
                    sqlx::query(
                        "DELETE FROM task_segments WHERE task_id = $1 AND EXISTS (
                             SELECT 1 FROM tasks WHERE id = $1 AND status <> 3 AND http_resume_identity <> ''
                         )",
                    )
                    .bind(&edit.updated.task_id)
                    .execute(&mut **tx)
                    .await?;
                    sqlx::query(
                        "UPDATE tasks SET http_partial_name = '', http_resume_identity = '',
                             http_single_resume_bytes = 0,
                             downloaded_bytes = CASE WHEN status = 3 THEN downloaded_bytes ELSE 0 END,
                             src_cdn_bytes = CASE WHEN status = 3 THEN src_cdn_bytes ELSE 0 END,
                             src_proxy_bytes = CASE WHEN status = 3 THEN src_proxy_bytes ELSE 0 END,
                             src_nic_bytes = CASE WHEN status = 3 THEN src_nic_bytes ELSE 0 END
                         WHERE id = $1 AND
                             (http_partial_name <> '' OR http_resume_identity <> '' OR http_single_resume_bytes <> 0)",
                    )
                    .bind(&edit.updated.task_id)
                    .execute(&mut **tx)
                    .await?;
                }
            }
        }
        if let Some(plan) = plan {
            if let Some((_, video)) = &plan.raw_video {
                Self::relocate_dash_video_checkpoint(tx, &edit.updated.task_id, video).await?;
            }
            for (old, new) in &plan.pairs {
                Self::rename_output_registrations(tx, &edit.updated.task_id, old, new).await?;
            }
        }
        if let Some(profile) = &edit.profile {
            if edit.original.properties.credential_ref.is_empty() {
                // The editor never read a previous owner for this key. An intervening
                // credential installation cannot be replaced by the old receipt.
                let key = format!("plugin.{}.auth.{}", profile.plugin_id, profile.site);
                let value = serde_json::to_string(profile).map_err(|_| {
                    DbError::InvalidConfig("task credentials encoding failed".into())
                })?;
                let inserted = sqlx::query(
                    "INSERT INTO config (key, value) VALUES ($1, $2) ON CONFLICT (key) DO NOTHING",
                )
                .bind(key)
                .bind(value)
                .execute(&mut **tx)
                .await?;
                if inserted.rows_affected() != 1 {
                    return Err(DbError::InvalidConfig(
                        "task credential owner changed".into(),
                    ));
                }
            } else if profile.auth_ref == edit.original.properties.credential_ref {
                insert_inline_credential(tx, profile).await?;
            } else {
                return Err(DbError::InvalidConfig(
                    "task credential origin changed".into(),
                ));
            }
        } else if edit.context_changed
            && !edit.original.properties.credential_ref.is_empty()
            && let Some((id, site)) = edit.original.properties.credential_ref.split_once("::")
        {
            sqlx::query("DELETE FROM config WHERE key = $1")
                .bind(format!("plugin.{id}.auth.{site}"))
                .execute(&mut **tx)
                .await?;
        }
        Ok(())
    }
}

pub(crate) async fn insert_inline_credential(
    tx: &mut sqlx::Transaction<'_, sqlx::Any>,
    profile: &auth::AuthProfile,
) -> Result<(), DbError> {
    let key = format!("plugin.{}.auth.{}", profile.plugin_id, profile.site);
    let value = serde_json::to_string(profile)
        .map_err(|_| DbError::InvalidConfig("task credentials encoding failed".into()))?;
    sqlx::query("INSERT INTO config (key, value) VALUES ($1, $2) ON CONFLICT (key) DO UPDATE SET value = excluded.value")
        .bind(key)
        .bind(value)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

pub(crate) async fn delete_inline_credential(
    tx: &mut sqlx::Transaction<'_, sqlx::Any>,
    properties: &str,
) -> Result<(), DbError> {
    let properties: TaskProperties = serde_json::from_str(properties)
        .map_err(|_| DbError::InvalidConfig("invalid stored task properties".into()))?;
    if let Some((id, site)) = properties.credential_ref.split_once("::") {
        sqlx::query("DELETE FROM config WHERE key = $1")
            .bind(format!("plugin.{id}.auth.{site}"))
            .execute(&mut **tx)
            .await?;
    }
    Ok(())
}

pub(crate) async fn load_properties(db: &Db, id: &str) -> Result<TaskProperties, DbError> {
    let raw: String = sqlx::query_scalar("SELECT edit_properties FROM tasks WHERE id = $1")
        .bind(id)
        .fetch_one(db.pool())
        .await?;
    serde_json::from_str(&raw)
        .map_err(|_| DbError::InvalidConfig("invalid stored task properties".into()))
}

fn capabilities(task: &TaskInfo) -> EditCapabilities {
    let request = task.url.starts_with("http://") || task.url.starts_with("https://");
    let proxy = request || task.url.starts_with("ftp://");
    let bt = is_bt(&task.url);
    let completed = task.status == 3;
    EditCapabilities {
        request: request && !completed,
        proxy: proxy && !completed,
        storage: !bt || cfg!(feature = "bt"),
        rename: !bt,
        segments: !bt && !completed,
        schedule: !completed,
    }
}

#[cfg(test)]
mod request_tests {
    use super::{Db, EditTask, TaskEditCommitError, prepare, snapshot};
    use crate::db::request_adaptation::{Agent, Outcome, Patch};

    const ID: &str = "request-edit";

    async fn learned_request(db: &Db) -> anyhow::Result<Db> {
        db.insert_task(
            ID,
            "https://example.org/file",
            "file",
            "",
            1,
            0,
            "",
            "",
            "",
            1,
        )
        .await?;
        let run = db.claim_run(ID, 1).await?;
        adapt(&run, Agent::Neutral).await?;
        Ok(run)
    }

    async fn adapt(run: &Db, agent: Agent) -> anyhow::Result<()> {
        let patch = Patch {
            agent,
            inferred_origin: Some("https://example.org/"),
        };
        assert!(matches!(
            run.save_request_patch(ID, patch).await?,
            Outcome::Saved
        ));
        Ok(())
    }

    async fn header_edit(db: &Db) -> anyhow::Result<EditTask> {
        let mut view = snapshot(db, ID).await.map_err(anyhow::Error::msg)?;
        view.headers.insert("X-Task".into(), "added".into());
        Ok(EditTask {
            task_id: ID.into(),
            expected_revision: view.revision,
            headers: Some(view.headers),
            ..Default::default()
        })
    }

    #[tokio::test]
    async fn unrelated_header_edit_preserves_learned_fields_across_stop_and_reopen()
    -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        {
            let (db, _guard) = Db::open_exclusive(temp.path()).await?;
            let run = learned_request(&db).await?;
            let mut edit = prepare(&db, header_edit(&db).await?)
                .await
                .map_err(anyhow::Error::msg)?;
            run.update_task_status(ID, 2, "").await?;
            run.release_run().await?;
            assert!(
                edit.can_restore(&db, true)
                    .await
                    .map_err(anyhow::Error::msg)?
            );
            let paused = db.load_task_by_id(ID).await?.unwrap();
            edit.freeze_layout(&db, paused, true)
                .await
                .map_err(anyhow::Error::msg)?;
            db.commit_task_edit(&edit, None).await?;
            db.close().await;
        }
        let (db, _guard) = Db::open_exclusive(temp.path()).await?;
        let run = db.claim_run(ID, 2).await?;
        assert_eq!(run.automatic_request_fields(), (true, true));
        let view = snapshot(&db, ID).await.map_err(anyhow::Error::msg)?;
        assert_eq!(view.headers["x-task"], "added");
        assert_eq!(view.headers["user-agent"], crate::downloader::DEFAULT_UA);
        run.release_run().await?;
        db.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn explicit_ua_replacement_or_removal_keeps_automatic_referrer() -> anyhow::Result<()> {
        for task_override in [false, true] {
            let db = Db::connect("sqlite::memory:").await?;
            learned_request(&db).await?.release_run().await?;
            let mut patch = header_edit(&db).await?;
            if task_override {
                patch.headers = None;
                patch.user_agent = Some("Override".into());
            } else {
                patch.headers = Some([("uSeR-AgEnT".into(), "Edited".into())].into());
            }
            let edit = prepare(&db, patch).await.map_err(anyhow::Error::msg)?;
            db.commit_task_edit(&edit, None).await?;
            let resumed = db.claim_run(ID, 2).await?;
            assert_eq!(resumed.automatic_request_fields(), (false, true));
            let view = snapshot(&db, ID).await.map_err(anyhow::Error::msg)?;
            if task_override {
                assert_eq!(view.properties.user_agent, "Override");
                assert!(view.headers.is_empty());
            } else {
                assert_eq!(view.headers["user-agent"], "Edited");
            }
            resumed.release_run().await?;
            db.close().await;
        }
        Ok(())
    }

    #[tokio::test]
    async fn stopping_cannot_hide_an_automatic_header_round_trip() -> anyhow::Result<()> {
        let db = Db::connect("sqlite::memory:").await?;
        let run = learned_request(&db).await?;
        let patch = header_edit(&db).await?;
        let mut edit = prepare(&db, patch.clone())
            .await
            .map_err(anyhow::Error::msg)?;
        adapt(&run, Agent::Browser).await?;
        adapt(&run, Agent::Neutral).await?;
        assert!(matches!(prepare(&db, patch).await, Err(e) if e == "edit-conflict"));
        run.update_task_status(ID, 2, "").await?;
        run.release_run().await?;
        let paused = db.load_task_by_id(ID).await?.unwrap();
        assert!(
            !edit
                .can_restore(&db, true)
                .await
                .map_err(anyhow::Error::msg)?
        );
        assert_eq!(
            edit.freeze_layout(&db, paused, true).await,
            Err("edit-conflict".into())
        );
        db.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn provenance_change_alone_invalidates_the_editor() -> anyhow::Result<()> {
        let db = Db::connect("sqlite::memory:").await?;
        learned_request(&db).await?.release_run().await?;
        let patch = header_edit(&db).await?;
        let edit = prepare(&db, patch.clone())
            .await
            .map_err(anyhow::Error::msg)?;
        sqlx::query("UPDATE tasks SET request_automatic = 2 WHERE id = $1")
            .bind(ID)
            .execute(db.pool())
            .await?;
        assert!(matches!(prepare(&db, patch).await, Err(e) if e == "edit-conflict"));
        assert!(matches!(
            db.commit_task_edit(&edit, None).await,
            Err(TaskEditCommitError::Conflict)
        ));
        db.close().await;
        Ok(())
    }
}
