//! 任务事件 Webhook 推送（免费自托管，BYOE = bring-your-own-endpoint）。
//!
//! 设计见 `docs/webhook-notification-design.md`。本模块只实现**免费层**：
//! 用户自带端点（多端点 CRUD + 服务预设模板 + 事件订阅过滤 + HMAC 签名 +
//! 投递日志）；付费托管 Relay 不在本模块范围内。
//!
//! 三条不变式（继承插件通知平面纪律）：
//!
//! - **fire-and-forget**：投递失败绝不影响任务状态机，最多记日志；
//! - **off-actor**：[`WebhookDispatcher::emit`] 是同步函数，只做「筛选端点 +
//!   `tokio::spawn`」，全部网络 IO 在派生任务里跑，actor 上零阻塞；
//! - **可失败**：重试耗尽即放弃（无死信队列），失败可见于投递日志。
//!
//! 出站纪律：全局并发 4，**同端点串行**（保序 + 天然限流）；单次超时 10s；
//! 建连失败、408、429 与 5xx 最多重试 3 次（2s/4s/8s 指数退避）；
//! 请求可能已执行但应答丢失时不重发。
//!
//! SSRF 立场与插件 bridge **相反**（记录在案）：插件 bridge 的出口守卫防的是
//! 不可信脚本，而 webhook URL 是用户显式配置的输入，打局域网里的 Home
//! Assistant / NAS / 本机 ntfy 是核心场景。因此只拒非 http(s) scheme；
//! `http://` 明文默认拒绝，需端点级 `allowHttp` 显式开启（防误配把签名密钥
//! 泄漏进明文链路）。

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex, OnceLock, RwLock as StdRwLock};
use std::time::{Duration, Instant};

use hmac::{Mac, SimpleHmac};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use tokio::sync::{Notify, Semaphore};
use tokio_util::sync::CancellationToken;

use crate::db::{Db, WebhookDeliveryRow};
use crate::events::{EngineEvent, EventSink};
use crate::logger::log_info;
use crate::proxy_config::ProxyConfig;

/// config 表键：端点列表（JSON 数组，元素为 [`EndpointSpec`]）。
pub const CONFIG_KEY_ENDPOINTS: &str = "webhook.endpoints";

/// 投递日志容量。**落盘**（`webhook_deliveries` 表），内存里同样持有这么多
/// 条作为读路径；重启时从库里回灌。
///
/// 不做无上限：单条最多两段 2000 字的正文，1000 条 ≈ 4MB 已经够一个人翻很
/// 久了，再多就是在主库里养一份没人看的审计日志。超出的按时间从旧到新丢，
/// 用户点「清空」才会全没。
pub const MAX_DELIVERY_LOG: usize = 1000;

/// 单帧增量上限；一个节流窗口内的可见新增按需分成多帧。
const WIRE_DELTA_LIMIT: usize = 100;

/// 单次请求超时。
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
/// 首次 + 3 次重试（对齐引擎 `MAX_RETRIES=3` 惯例）。
const MAX_ATTEMPTS: u32 = 4;
/// 指数退避基数（秒）：2s / 4s / 8s。
const RETRY_BASE_SECS: u64 = 2;
/// 出站全局并发上限。
const MAX_CONCURRENT_DELIVERIES: usize = 4;

/// 单个端点待投递队列的上限。端点离线时队列只会积压，满了丢**最旧**的一条
/// （过期通知价值最低），丢弃以一条汇总记录的形式出现在投递日志里。
const MAX_QUEUED_JOBS_PER_ENDPOINT: usize = 256;

/// 遵守 `Retry-After` 时的等待上限。
const MAX_RETRY_AFTER: Duration = Duration::from_secs(30);
/// 日志里请求/响应体的截断长度（字符）。
const MAX_LOG_BODY: usize = 2000;
/// 日志增量批次的最小间隔。窗口内的新增由一次尾随推送补齐。
const EMIT_MIN_INTERVAL: Duration = Duration::from_millis(500);

// ---------------------------------------------------------------------------
// 事件
// ---------------------------------------------------------------------------

/// v1 事件集。wire 名一经发布即为契约，不可改。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WebhookEventKind {
    /// 任务创建成功（含外部请求确认后）。
    TaskCreated,
    /// 任务首次进入 downloading。
    TaskStarted,
    /// 任务进入终态 completed。
    TaskCompleted,
    /// 自动重试耗尽后仍为 error（重试期间不发）。
    TaskFailed,
    /// 用户显式暂停单任务（全局暂停/退出保存不触发，防通知风暴）。
    TaskPaused,
    /// 某队列由空闲转为有活跃 / 待启动任务（启动恢复不触发）。
    QueueStarted,
    /// 某队列活跃 + 待启动任务清零。
    QueueDrained,
}

impl WebhookEventKind {
    /// 全部事件，顺序即 UI 展示顺序。
    pub const ALL: [WebhookEventKind; 7] = [
        WebhookEventKind::TaskCreated,
        WebhookEventKind::TaskStarted,
        WebhookEventKind::TaskCompleted,
        WebhookEventKind::TaskFailed,
        WebhookEventKind::TaskPaused,
        WebhookEventKind::QueueStarted,
        WebhookEventKind::QueueDrained,
    ];

    /// wire 名（payload `event` 字段与 `X-FluxDown-Event` 头）。
    pub fn wire(self) -> &'static str {
        match self {
            WebhookEventKind::TaskCreated => "task.created",
            WebhookEventKind::TaskStarted => "task.started",
            WebhookEventKind::TaskCompleted => "task.completed",
            WebhookEventKind::TaskFailed => "task.failed",
            WebhookEventKind::TaskPaused => "task.paused",
            WebhookEventKind::QueueStarted => "queue.started",
            WebhookEventKind::QueueDrained => "queue.drained",
        }
    }

    /// wire 名反解；未知名返回 `None`（订阅列表里的未知项被忽略）。
    pub fn from_wire(s: &str) -> Option<WebhookEventKind> {
        WebhookEventKind::ALL.into_iter().find(|k| k.wire() == s)
    }

    /// `{event.title}` 的默认取值。
    ///
    /// 引擎不做 i18n（无 locale 概念），默认模板一律英文；需要本地化文案的
    /// 用户填 `bodyTemplate`（UI 提供变量插入与实时预览）。
    fn title(self) -> &'static str {
        match self {
            WebhookEventKind::TaskCreated => "Download created",
            WebhookEventKind::TaskStarted => "Download started",
            WebhookEventKind::TaskCompleted => "Download completed",
            WebhookEventKind::TaskFailed => "Download failed",
            WebhookEventKind::TaskPaused => "Download paused",
            WebhookEventKind::QueueStarted => "Queue started",
            WebhookEventKind::QueueDrained => "Queue drained",
        }
    }
}

/// 事件里的任务快照。字段名对齐 `fluxdown_protocol::daemon::TaskDto`。
#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WebhookTask {
    pub id: String,
    pub file_name: String,
    pub url: String,
    pub save_dir: String,
    pub total_bytes: i64,
    pub status: i32,
    pub error_message: String,
}

/// 一条待投递的语义事件。
#[derive(Debug, Clone)]
pub struct WebhookEvent {
    pub kind: WebhookEventKind,
    /// `queue.drained` 无任务，其余事件必有。
    pub task: Option<WebhookTask>,
    pub queue_id: String,
    pub queue_name: String,
}

impl WebhookEvent {
    /// 任务类事件。
    pub fn task(
        kind: WebhookEventKind,
        task: WebhookTask,
        queue_id: String,
        queue_name: String,
    ) -> Self {
        Self {
            kind,
            task: Some(task),
            queue_id,
            queue_name,
        }
    }

    /// 队列开始事件（队列由空闲转为有活跃/待启动任务）。
    pub fn queue_started(queue_id: String, queue_name: String) -> Self {
        Self {
            kind: WebhookEventKind::QueueStarted,
            task: None,
            queue_id,
            queue_name,
        }
    }

    /// 队列清空事件。
    pub fn queue_drained(queue_id: String, queue_name: String) -> Self {
        Self {
            kind: WebhookEventKind::QueueDrained,
            task: None,
            queue_id,
            queue_name,
        }
    }

    /// 「发送测试 / 模拟一次投递」用的样例事件——用户配完端点无需真下载一个
    /// 文件即可端到端验证。
    pub fn sample() -> Self {
        Self::task(
            WebhookEventKind::TaskCompleted,
            WebhookTask {
                id: "00000000-0000-4000-8000-000000000000".to_string(),
                file_name: "ubuntu-24.04.2-desktop-amd64.iso".to_string(),
                url: "https://releases.ubuntu.com/24.04/ubuntu-24.04.2-desktop-amd64.iso"
                    .to_string(),
                save_dir: "/downloads".to_string(),
                total_bytes: 6_442_450_944,
                status: 3,
                error_message: String::new(),
            },
            "main".to_string(),
            "Main".to_string(),
        )
    }
}

/// 云端推送用的语义事件载荷（[`crate::events::EngineEvent::TaskNotice`]）。
///
/// 与 [`WebhookEvent`] 同源同语义，额外带一次性 `delivery_id`（云端幂等键）与毫秒时间戳。
#[derive(Debug, Clone)]
pub struct TaskNotice {
    /// UUID v4，云端按 `(user, deliveryId)` 去重。
    pub delivery_id: String,
    /// 事件 wire 名（同 [`WebhookEventKind::wire`]）。
    pub event: String,
    /// Unix 毫秒。
    pub timestamp_ms: i64,
    pub queue_id: String,
    pub queue_name: String,
    /// `queue.drained` 无任务，其余事件必有。
    pub task: Option<WebhookTask>,
}

impl TaskNotice {
    /// 由 webhook 事件派生；生成新的投递 ID 与当前时间戳。
    pub fn from_event(event: &WebhookEvent) -> Self {
        Self {
            delivery_id: uuid::Uuid::new_v4().to_string(),
            event: event.kind.wire().to_string(),
            timestamp_ms: chrono::Utc::now().timestamp_millis(),
            queue_id: event.queue_id.clone(),
            queue_name: event.queue_name.clone(),
            task: event.task.clone(),
        }
    }
}

// ---------------------------------------------------------------------------
// 端点
// ---------------------------------------------------------------------------

fn default_true() -> bool {
    true
}

/// 单个 webhook 端点配置。持久化为 `webhook.endpoints` 里的一个 JSON 元素。
///
/// 全字段 `default`：老配置缺字段不会让整份配置解析失败；类型不符的字段同样回退
/// 默认值（见 [`lenient`]），一个手改坏的字段不会让整条端点失效。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct EndpointSpec {
    #[serde(deserialize_with = "lenient::string")]
    pub id: String,
    #[serde(deserialize_with = "lenient::string")]
    pub name: String,
    /// 见 [`Preset`]；未知值按 [`Preset::Custom`] 处理。
    #[serde(deserialize_with = "lenient::string")]
    pub preset: String,
    #[serde(deserialize_with = "lenient::string")]
    pub url: String,
    #[serde(default = "default_true", deserialize_with = "lenient::bool_or_true")]
    pub enabled: bool,
    /// 订阅的事件 wire 名；空 = 不投递任何事件。
    #[serde(deserialize_with = "lenient::strings")]
    pub events: Vec<String>,
    /// 队列过滤：空 = 全部队列。
    #[serde(deserialize_with = "lenient::string")]
    pub queue_id: String,
    /// 自定义请求头（可覆盖 `Content-Type`，承载各服务 token）。
    #[serde(deserialize_with = "lenient::string_map")]
    pub headers: BTreeMap<String, String>,
    /// 自定义 body 模板；空 = 用预设默认模板。
    #[serde(deserialize_with = "lenient::string")]
    pub body_template: String,
    /// 非空则开启 HMAC-SHA256 签名。
    #[serde(deserialize_with = "lenient::string")]
    pub sign_secret: String,
    /// 允许 `http://` 明文（仅建议局域网设备）。
    #[serde(deserialize_with = "lenient::bool_or_false")]
    pub allow_http: bool,
    /// 经全局代理发送（默认直连——局域网端点走代理必失败）。
    #[serde(deserialize_with = "lenient::bool_or_false")]
    pub use_proxy: bool,
}

/// 端点字段的宽松反序列化：类型不符回退默认值，数组 / 映射里的非字符串项丢弃。
/// 规则与 GPUI `sections::webhook::EndpointSpec`、Web `parseEndpoint` 逐字段一致，
/// 三端对同一份配置看到同一组端点。
mod lenient {
    use std::collections::BTreeMap;

    use serde::{Deserialize, Deserializer};
    use serde_json::Value;

    pub(super) fn string<'de, D: Deserializer<'de>>(de: D) -> Result<String, D::Error> {
        Ok(match Value::deserialize(de)? {
            Value::String(value) => value,
            _ => String::new(),
        })
    }

    pub(super) fn bool_or_true<'de, D: Deserializer<'de>>(de: D) -> Result<bool, D::Error> {
        Ok(Value::deserialize(de)?.as_bool().unwrap_or(true))
    }

    pub(super) fn bool_or_false<'de, D: Deserializer<'de>>(de: D) -> Result<bool, D::Error> {
        Ok(Value::deserialize(de)?.as_bool().unwrap_or(false))
    }

    pub(super) fn strings<'de, D: Deserializer<'de>>(de: D) -> Result<Vec<String>, D::Error> {
        Ok(match Value::deserialize(de)? {
            Value::Array(items) => items
                .into_iter()
                .filter_map(|item| match item {
                    Value::String(value) => Some(value),
                    _ => None,
                })
                .collect(),
            _ => Vec::new(),
        })
    }

    pub(super) fn string_map<'de, D: Deserializer<'de>>(
        de: D,
    ) -> Result<BTreeMap<String, String>, D::Error> {
        Ok(match Value::deserialize(de)? {
            Value::Object(map) => map
                .into_iter()
                .filter_map(|(key, value)| match value {
                    Value::String(value) => Some((key, value)),
                    _ => None,
                })
                .collect(),
            _ => BTreeMap::new(),
        })
    }
}

impl EndpointSpec {
    fn preset(&self) -> Preset {
        Preset::from_wire(&self.preset)
    }

    fn subscribes(&self, kind: WebhookEventKind) -> bool {
        let wire = kind.wire();
        self.events.iter().any(|e| e == wire)
    }

    fn matches_queue(&self, queue_id: &str) -> bool {
        self.queue_id.is_empty() || self.queue_id == queue_id
    }

    /// 仅改展示名或重装未变的订阅不撤销在途授权。
    fn same_dispatch(&self, other: &Self) -> bool {
        self.id == other.id
            && self.enabled == other.enabled
            && self.events == other.events
            && self.queue_id == other.queue_id
            && self.url == other.url
            && self.preset == other.preset
            && self.body_template == other.body_template
            && self.headers == other.headers
            && self.sign_secret == other.sign_secret
            && self.allow_http == other.allow_http
            && self.use_proxy == other.use_proxy
    }

    /// 展示名：留空时回退预设标签，再回退 URL。
    fn display_name(&self) -> String {
        if !self.name.trim().is_empty() {
            return self.name.clone();
        }
        let label = self.preset().label();
        if label.is_empty() {
            self.url.clone()
        } else {
            label.to_string()
        }
    }
}

/// 端点配置校验。返回稳定英文 wire 消息，展示层按 locale 映射。
pub fn validate_endpoint(spec: &EndpointSpec) -> Result<(), String> {
    if spec.preset() == Preset::ServerChan {
        serverchan_endpoint(&spec.url, spec.allow_http).map(|_| ())
    } else {
        validate_http_url(spec.url.trim(), spec.allow_http).map(|_| ())
    }
}

fn validate_http_url(url: &str, allow_http: bool) -> Result<url::Url, String> {
    if url.is_empty() {
        return Err("webhook url is required".to_string());
    }
    let parsed = url::Url::parse(url).map_err(|_| "webhook url is invalid".to_string())?;
    match parsed.scheme() {
        "https" => {}
        "http" => {
            if !allow_http {
                return Err("plaintext http requires allowHttp".to_string());
            }
        }
        _ => return Err("webhook url must use http or https".to_string()),
    }
    if parsed.host_str().unwrap_or("").is_empty() {
        return Err("webhook url is invalid".to_string());
    }
    Ok(parsed)
}

// ---------------------------------------------------------------------------
// 服务预设
// ---------------------------------------------------------------------------

/// v1 预设矩阵。`Custom` 发 §3.2 信封原文。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Preset {
    Ntfy,
    Gotify,
    Bark,
    ServerChan,
    Wecom,
    Feishu,
    Dingtalk,
    Telegram,
    Discord,
    Slack,
    Custom,
}

/// 预设元数据快照——UI 的服务预设网格与「实时载荷预览」的单一事实源，
/// 客户端只做 `{var}` 字符串替换，不复制模板内容。
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PresetInfo {
    pub id: &'static str,
    pub label: &'static str,
    /// URL 输入框占位符。
    pub url_placeholder: &'static str,
    /// 默认 body 模板；`custom` 为空串（走信封）。
    pub default_template: &'static str,
    pub content_type: &'static str,
}

impl Preset {
    /// 全部预设，顺序即 UI 网格顺序。
    pub const ALL: [Preset; 11] = [
        Preset::Ntfy,
        Preset::Gotify,
        Preset::Bark,
        Preset::ServerChan,
        Preset::Wecom,
        Preset::Feishu,
        Preset::Dingtalk,
        Preset::Telegram,
        Preset::Discord,
        Preset::Slack,
        Preset::Custom,
    ];

    pub fn wire(self) -> &'static str {
        match self {
            Preset::Ntfy => "ntfy",
            Preset::Gotify => "gotify",
            Preset::Bark => "bark",
            Preset::ServerChan => "serverchan",
            Preset::Wecom => "wecom",
            Preset::Feishu => "feishu",
            Preset::Dingtalk => "dingtalk",
            Preset::Telegram => "telegram",
            Preset::Discord => "discord",
            Preset::Slack => "slack",
            Preset::Custom => "custom",
        }
    }

    /// 未知 wire 名一律降级为 [`Preset::Custom`]（发信封，永不静默丢事件）。
    pub fn from_wire(s: &str) -> Preset {
        Preset::ALL
            .into_iter()
            .find(|p| p.wire() == s)
            .unwrap_or(Preset::Custom)
    }

    fn label(self) -> &'static str {
        match self {
            Preset::Ntfy => "ntfy",
            Preset::Gotify => "Gotify",
            Preset::Bark => "Bark",
            Preset::ServerChan => "Server酱",
            Preset::Wecom => "企业微信",
            Preset::Feishu => "飞书",
            Preset::Dingtalk => "钉钉",
            Preset::Telegram => "Telegram",
            Preset::Discord => "Discord",
            Preset::Slack => "Slack",
            Preset::Custom => "Custom",
        }
    }

    /// 全部预设统一 JSON 请求体。Server酱官方 SDK（Go/JS/Python）即
    /// `application/json`；其 form 解析（尤其 Server酱³ push.ft07.com）观测到
    /// 不做百分号解码，form 载荷里的 URL/空格会原样显示成 `%2F` / `+`。
    fn content_type(self) -> &'static str {
        "application/json"
    }

    /// 预设默认 body 模板。`Custom` 返回空串——它走 §3.2 信封，无模板。
    fn default_template(self) -> &'static str {
        match self {
            // ntfy 的 JSON 发布必须打到服务根，topic 走 body（见 effective_url）。
            Preset::Ntfy => concat!(
                r#"{"topic":"{ntfy.topic}","title":"{event.title}","#,
                r#""message":"{event.summary}","tags":["fluxdown"]}"#
            ),
            Preset::Gotify => {
                r#"{"title":"{event.title}","message":"{event.summary}","priority":5}"#
            }
            Preset::Bark => {
                r#"{"title":"{event.title}","body":"{event.summary}","group":"FluxDown"}"#
            }
            Preset::ServerChan => r#"{"title":"{event.title}","desp":"{event.summary}"}"#,
            Preset::Wecom => {
                r#"{"msgtype":"markdown","markdown":{"content":"**{event.title}**\n{event.summary}"}}"#
            }
            Preset::Feishu => {
                r#"{"msg_type":"text","content":{"text":"{event.title}\n{event.summary}"}}"#
            }
            // 标题含「FluxDown」以通过钉钉机器人的「自定义关键词」安全设置。
            Preset::Dingtalk => concat!(
                r#"{"msgtype":"markdown","markdown":{"title":"FluxDown · {event.title}","#,
                r#""text":"**FluxDown · {event.title}**\n\n{event.summary}"}}"#
            ),
            // chat_id 走 URL query（?chat_id=…），body 只带文本。
            Preset::Telegram => r#"{"text":"{event.title}\n{event.summary}"}"#,
            Preset::Discord => r#"{"content":"**{event.title}**\n{event.summary}"}"#,
            Preset::Slack => r#"{"text":"*{event.title}*\n{event.summary}"}"#,
            Preset::Custom => "",
        }
    }

    fn url_placeholder(self) -> &'static str {
        match self {
            Preset::Ntfy => "https://ntfy.sh/<topic>",
            Preset::Gotify => "https://gotify.example.com/message?token=<token>",
            Preset::Bark => "https://api.day.app/<key>",
            Preset::ServerChan => "https://<uid>.max.ft07.com/<SendKey>.send",
            Preset::Wecom => "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=<key>",
            Preset::Feishu => "https://open.feishu.cn/open-apis/bot/v2/hook/<id>",
            Preset::Dingtalk => "https://oapi.dingtalk.com/robot/send?access_token=<token>",
            Preset::Telegram => "https://api.telegram.org/bot<token>/sendMessage?chat_id=<id>",
            Preset::Discord => "https://discord.com/api/webhooks/...",
            Preset::Slack => "https://hooks.slack.com/services/...",
            Preset::Custom => "https://example.com/hook",
        }
    }

    /// 企业微信 / 飞书 / 钉钉 / Server酱 的失败也可能回 HTTP 200，错误在响应体里：
    /// wecom / dingtalk 看 `errcode`，飞书看 `code`（旧版为 `StatusCode`），
    /// Server酱（Max / Server酱³ / Turbo）看 `code` 与 `message`。非零即业务失败，
    /// 返回带错误码与平台提示的文本。响应体不是 JSON 或没有这些字段一律按成功处理
    /// （不猜测未知形态）；其余预设恒返回 `None`。
    fn business_error(self, body: &str) -> Option<String> {
        let (code_keys, msg_keys): (&[&str], &[&str]) = match self {
            Preset::ServerChan => (&["code"], &["message", "info"]),
            Preset::Wecom | Preset::Dingtalk => (&["errcode"], &["errmsg"]),
            Preset::Feishu => (&["code", "StatusCode"], &["msg", "StatusMessage"]),
            _ => return None,
        };
        let value: serde_json::Value = serde_json::from_str(body.trim()).ok()?;
        let code = code_keys
            .iter()
            .find_map(|key| value.get(*key).and_then(serde_json::Value::as_i64))?;
        if code == 0 {
            return None;
        }
        let message = msg_keys
            .iter()
            .find_map(|key| value.get(*key).and_then(serde_json::Value::as_str))
            .unwrap_or_default();
        Some(format!("{} error {code}: {message}", self.label()))
    }

    fn info(self) -> PresetInfo {
        PresetInfo {
            id: self.wire(),
            label: self.label(),
            url_placeholder: self.url_placeholder(),
            default_template: self.default_template(),
            content_type: self.content_type(),
        }
    }
}

/// 预设目录快照（宿主转发给 UI）。
pub fn preset_catalog() -> Vec<PresetInfo> {
    Preset::ALL.into_iter().map(Preset::info).collect()
}

/// ntfy 的 JSON 发布端点是**服务根**，topic 在 body 里。用户填的是
/// `https://host/<topic>`（ntfy 官方分享的形态），这里剥掉最后一段路径。
///
/// 返回 `(投递 URL, topic)`。无路径段时 topic 为空，原样投递（由服务端报错，
/// 保存时 UI 已给出提示）。
fn ntfy_endpoint(url: &str) -> (String, String) {
    let Ok(mut parsed) = url::Url::parse(url) else {
        return (url.to_string(), String::new());
    };
    let topic = parsed
        .path_segments()
        .and_then(|mut s| s.rfind(|seg: &&str| !seg.is_empty()))
        .unwrap_or("")
        .to_string();
    if topic.is_empty() {
        return (url.to_string(), String::new());
    }
    let mut segments: Vec<String> = parsed
        .path_segments()
        .map(|s| {
            s.filter(|seg| !seg.is_empty())
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    segments.pop();
    // 保留尾斜杠：反代在子路径下挂 ntfy 时（/ntfy/），少一个斜杠就是 301/404。
    let path = if segments.is_empty() {
        "/".to_string()
    } else {
        format!("/{}/", segments.join("/"))
    };
    parsed.set_path(&path);
    parsed.set_query(None);
    (parsed.to_string(), topic)
}

/// 按 Server酱官方 SDK（1.2.0）规则将 SendKey 解析为推送端点 URL：
///
/// - `scx-` 开头（严格区分大小写）：必须匹配 `^scx-([1-9][0-9]{0,19})-(.+)$`，
///   路由到 `https://<uid>.max.ft07.com/<sendkey>.send`；非法格式直接报错，
///   绝不静默回退 `sctapi.ftqq.com`；
/// - `sctp` 开头（严格区分大小写）：必须匹配 `^sctp([0-9]+)t`，
///   路由到 `https://<uid>.push.ft07.com/send/<sendkey>.send`；非法格式直接报错；
/// - 其余（Turbo `SCT...` 等）：路由到 `https://sctapi.ftqq.com/<sendkey>.send`。
///
/// 错误消息绝不回显原始 SendKey 或含密钥的 URL。
fn resolve_serverchan_sendkey(raw_key: &str) -> Result<String, String> {
    let sendkey = raw_key.trim();
    if sendkey.is_empty() {
        return Err("ServerChan SendKey is required".to_string());
    }
    if sendkey
        .chars()
        .any(|ch| ch.is_whitespace() || ch.is_control())
    {
        return Err("invalid ServerChan SendKey".to_string());
    }

    if let Some(rest) = sendkey.strip_prefix("scx-") {
        let Some((uid, token)) = rest.split_once('-') else {
            return Err("invalid ServerChan Max SendKey".to_string());
        };
        let valid_uid = !uid.is_empty()
            && uid.len() <= 20
            && uid
                .bytes()
                .next()
                .is_some_and(|b| b.is_ascii_digit() && b != b'0')
            && uid.bytes().all(|b| b.is_ascii_digit());
        if !valid_uid || token.is_empty() {
            return Err("invalid ServerChan Max SendKey".to_string());
        }
        return Ok(format!("https://{uid}.max.ft07.com/{sendkey}.send"));
    }

    if let Some(rest) = sendkey.strip_prefix("sctp") {
        let Some((uid, _tail)) = rest.split_once('t') else {
            return Err("invalid ServerChan3 SendKey".to_string());
        };
        if uid.is_empty() || !uid.bytes().all(|b| b.is_ascii_digit()) {
            return Err("invalid ServerChan3 SendKey".to_string());
        }
        return Ok(format!("https://{uid}.push.ft07.com/send/{sendkey}.send"));
    }

    Ok(format!("https://sctapi.ftqq.com/{sendkey}.send"))
}

/// 解析并校验 Server酱端点输入（兼容直接粘贴 SendKey 或完整推送 URL）。
///
/// - 裸 SendKey（不含 `://`）：走 [`resolve_serverchan_sendkey`]；
/// - 完整 URL：校验 scheme/host，并对官方域名（`sctapi.ftqq.com`、`*.max.ft07.com`、
///   `*.push.ft07.com`）路径中携带的 `scx-` / `sctp` SendKey 做严格校验与正确路由，
///   防止将 Max / Server酱³ 密钥误投到旧 Turbo 地址或静默放行非法密钥；
/// - 自定义/本地反代 URL 原样保留。
fn serverchan_endpoint(raw: &str, allow_http: bool) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("webhook url is required".to_string());
    }
    if !trimmed.contains("://") {
        if trimmed.starts_with("scx-") || trimmed.starts_with("sctp") {
            return resolve_serverchan_sendkey(trimmed);
        }
        if trimmed
            .chars()
            .any(|ch| matches!(ch, ':' | '/' | '?' | '#') || ch.is_whitespace() || ch.is_control())
        {
            return Err("webhook url is invalid".to_string());
        }
        return resolve_serverchan_sendkey(trimmed);
    }

    let parsed = validate_http_url(trimmed, allow_http)?;
    let host = parsed.host_str().unwrap_or_default().to_ascii_lowercase();
    let path = parsed.path();
    let with_query = |base: String| match parsed.query() {
        Some(q) if !q.is_empty() => format!("{base}?{q}"),
        _ => base,
    };

    if host == "sctapi.ftqq.com"
        && let Some(key) = path
            .strip_prefix('/')
            .and_then(|rest| rest.strip_suffix(".send"))
        && !key.contains('/')
        && (key.starts_with("scx-") || key.starts_with("sctp"))
    {
        return resolve_serverchan_sendkey(key).map(with_query);
    }

    if host.ends_with(".max.ft07.com")
        && let Some(key) = path
            .strip_prefix('/')
            .and_then(|rest| rest.strip_suffix(".send"))
        && !key.contains('/')
    {
        if !key.starts_with("scx-") {
            return Err("invalid ServerChan Max SendKey".to_string());
        }
        return resolve_serverchan_sendkey(key).map(with_query);
    }

    if host.ends_with(".push.ft07.com")
        && let Some(key) = path
            .strip_prefix("/send/")
            .and_then(|rest| rest.strip_suffix(".send"))
        && !key.contains('/')
        && (key.starts_with("sctp") || key.starts_with("scx-"))
    {
        return resolve_serverchan_sendkey(key).map(with_query);
    }

    Ok(trimmed.to_string())
}

// ---------------------------------------------------------------------------
// 模板渲染
// ---------------------------------------------------------------------------

/// 变量表。**纯字符串替换，无条件/循环/表达式**——杜绝模板注入面，也不引
/// 模板引擎依赖。想要逻辑的用户去写插件（onDone 钩子可编程）。
type Vars = HashMap<&'static str, String>;

/// 可用占位符清单（UI 的「点击插入变量」芯片单一事实源）。
pub const TEMPLATE_VARIABLES: &[&str] = &[
    "{event}",
    "{event.title}",
    "{event.summary}",
    "{timestamp}",
    "{instance.app}",
    "{instance.version}",
    "{instance.host}",
    "{task.id}",
    "{task.fileName}",
    "{task.url}",
    "{task.saveDir}",
    "{task.totalBytes}",
    "{task.totalBytesHuman}",
    "{task.status}",
    "{task.errorMessage}",
    "{queue.id}",
    "{queue.name}",
];

/// 人类可读字节数（1024 进制，与 UI 侧一致）。
pub fn format_bytes(bytes: i64) -> String {
    if bytes <= 0 {
        return "0 B".to_string();
    }
    const UNITS: [&str; 6] = ["B", "KB", "MB", "GB", "TB", "PB"];
    let mut value = bytes as f64;
    let mut unit = 0usize;
    while value >= 1024.0 && unit + 1 < UNITS.len() {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} B")
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}

fn json_escape(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len() + 8);
    for ch in raw.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

/// 占位符替换。变量值一律按 JSON 字符串上下文转义。
///
/// 一个占位符是**不含嵌套 `{` 的** `{…}` 段；不在变量表里的段原样保留。
/// 两条规则合起来保证 JSON 字面量安然无恙：`{"text":"{event.title}"}` 的外层
/// `{` 因为内部还有 `{` 而被判定为普通字符，内层 `{event.title}` 才是占位符。
fn render_template(template: &str, vars: &Vars) -> String {
    let mut out = String::with_capacity(template.len() + 64);
    let bytes = template.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] != b'{' {
            let start = i;
            while i < bytes.len() && bytes[i] != b'{' {
                i += 1;
            }
            out.push_str(&template[start..i]);
            continue;
        }
        // 找本段的收尾 `}`；中途遇到另一个 `{` 说明当前这个不是占位符开头。
        let mut j = i + 1;
        while j < bytes.len() && bytes[j] != b'}' && bytes[j] != b'{' {
            j += 1;
        }
        if j >= bytes.len() || bytes[j] == b'{' {
            out.push('{');
            i += 1;
            continue;
        }
        let end = j + 1;
        let key = &template[i..end];
        match vars.get(key) {
            Some(value) => out.push_str(&json_escape(value)),
            None => out.push_str(key),
        }
        i = end;
    }
    out
}

// ---------------------------------------------------------------------------
// 签名
// ---------------------------------------------------------------------------

/// Stripe 式签名头值：`t=<unix>,v1=hex(hmac_sha256(secret, "<t>.<body>"))`。
/// 时间戳参与签名 → 接收端可拒绝重放。
fn sign_header(secret: &str, unix_secs: i64, body: &str) -> String {
    let payload = format!("{unix_secs}.{body}");
    let Ok(mut mac) = <SimpleHmac<Sha256> as Mac>::new_from_slice(secret.as_bytes()) else {
        return String::new();
    };
    mac.update(payload.as_bytes());
    let digest = hex::encode(mac.finalize().into_bytes());
    format!("t={unix_secs},v1={digest}")
}

// ---------------------------------------------------------------------------
// 投递记录
// ---------------------------------------------------------------------------

/// 首次入账的唯一凭据。网络只借用其身份；展示、回灌和重试都不能重建凭据。
pub(crate) struct DeliveryOrigin(uuid::Uuid);

impl DeliveryOrigin {
    fn new() -> Self {
        Self(uuid::Uuid::new_v4())
    }

    pub(crate) fn matches(&self, id: &str) -> bool {
        let mut buffer = uuid::Uuid::encode_buffer();
        self.0.hyphenated().encode_lower(&mut buffer) == id
    }
}

#[cfg(test)]
pub(crate) fn fresh_delivery_origin() -> (DeliveryOrigin, String) {
    let origin = DeliveryOrigin::new();
    let id = origin.0.to_string();
    (origin, id)
}

/// 一条投递记录。展示历史和存储共用投递身份。
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WebhookDelivery {
    pub delivery_id: String,
    /// Unix 毫秒。
    pub timestamp_ms: i64,
    /// 事件 wire 名。
    pub event: String,
    pub endpoint_id: String,
    pub endpoint_name: String,
    /// 实际投递 URL（ntfy 已剥 topic）。
    pub url: String,
    /// 请求头摘录，每行 `K: V`；鉴权类值已掩码。
    pub request_headers: String,
    pub request_body: String,
    /// HTTP 状态码；0 = 未拿到响应（网络错误/超时）。
    pub status_code: i32,
    pub response_body: String,
    pub latency_ms: i64,
    /// 实际尝试次数（含首次）。
    pub attempts: i32,
    pub success: bool,
    /// 失败原因（成功时为空）。
    pub error: String,
}

impl From<WebhookDeliveryRow> for WebhookDelivery {
    fn from(r: WebhookDeliveryRow) -> Self {
        Self {
            delivery_id: r.delivery_id,
            timestamp_ms: r.timestamp_ms,
            event: r.event,
            endpoint_id: r.endpoint_id,
            endpoint_name: r.endpoint_name,
            url: r.url,
            request_headers: r.request_headers,
            request_body: r.request_body,
            status_code: r.status_code,
            response_body: r.response_body,
            latency_ms: r.latency_ms,
            attempts: r.attempts,
            success: r.success,
            error: r.error,
        }
    }
}

impl From<&WebhookDelivery> for WebhookDeliveryRow {
    fn from(d: &WebhookDelivery) -> Self {
        Self {
            delivery_id: d.delivery_id.clone(),
            timestamp_ms: d.timestamp_ms,
            event: d.event.clone(),
            endpoint_id: d.endpoint_id.clone(),
            endpoint_name: d.endpoint_name.clone(),
            url: d.url.clone(),
            request_headers: d.request_headers.clone(),
            request_body: d.request_body.clone(),
            status_code: d.status_code,
            response_body: d.response_body.clone(),
            latency_ms: d.latency_ms,
            attempts: d.attempts,
            success: d.success,
            error: d.error.clone(),
        }
    }
}

fn truncate(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_string();
    }
    let head: String = text.chars().take(max_chars).collect();
    format!("{head}…")
}

/// 鉴权类请求头值掩码——投递日志会被导出/截图，不该把 token 明文带出去。
fn mask_header_value(name: &str, value: &str) -> String {
    let lower = name.to_ascii_lowercase();
    let sensitive = lower.contains("auth")
        || lower.contains("token")
        || lower.contains("key")
        || lower.contains("secret")
        || lower.contains("signature");
    if !sensitive {
        return value.to_string();
    }
    let visible: String = value.chars().take(8).collect();
    if value.chars().count() <= 8 {
        visible
    } else {
        format!("{visible}…")
    }
}

// ---------------------------------------------------------------------------
// Dispatcher
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct InstanceInfo {
    app: &'static str,
    version: &'static str,
    host: String,
}

fn detect_host() -> String {
    for key in ["COMPUTERNAME", "HOSTNAME"] {
        if let Ok(v) = std::env::var(key)
            && !v.trim().is_empty()
        {
            return v.trim().to_string();
        }
    }
    if let Ok(v) = std::fs::read_to_string("/etc/hostname")
        && !v.trim().is_empty()
    {
        return v.trim().to_string();
    }
    "fluxdown".to_string()
}

/// 每次有效安装独占一份单向撤销权。配置改回、同号重建都不能复活旧认领。
struct Subscription {
    spec: Arc<EndpointSpec>,
    revoked: CancellationToken,
    /// 删除队列不等于解绑；重装相同过滤也不能借同名后继的授权。
    queue_revoked: bool,
    worker: OnceLock<Arc<EndpointQueue>>,
}

impl Subscription {
    fn matches(&self, event: &WebhookEvent) -> bool {
        !self.revoked.is_cancelled()
            && self.spec.subscribes(event.kind)
            && self.spec.matches_queue(&event.queue_id)
    }

    fn parse(item: serde_json::Value) -> Option<Self> {
        let object = item.as_object()?;
        // 编辑器仍可修复宽松解析的配置，但错误字段不能扩大队列范围、把受限
        // 模板换成完整信封，或使签名、认证头与代理在实际发送时静默消失。
        let valid = ["queueId", "preset", "bodyTemplate", "signSecret"]
            .iter()
            .all(|key| object.get(*key).is_none_or(serde_json::Value::is_string))
            && ["enabled", "useProxy", "allowHttp"]
                .iter()
                .all(|key| object.get(*key).is_none_or(serde_json::Value::is_boolean))
            && object.get("headers").is_none_or(|headers| {
                headers
                    .as_object()
                    .is_some_and(|map| map.values().all(serde_json::Value::is_string))
            });
        let spec: EndpointSpec = serde_json::from_value(item).ok()?;
        let revoked = CancellationToken::new();
        if !valid || !spec.enabled || spec.id.trim().is_empty() {
            revoked.cancel();
        }
        Some(Self {
            spec: Arc::new(spec),
            revoked,
            queue_revoked: false,
            worker: OnceLock::new(),
        })
    }

    fn retire(&mut self) {
        self.revoked.cancel();
        if let Some(queue) = self.worker.take() {
            queue.close();
        }
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        self.retire();
    }
}

struct Dispatch {
    endpoints: Vec<Subscription>,
    /// 独立使用时无队列目录；宿主安装空集表示没有可证的专队绑定。
    live_queues: Option<HashSet<String>>,
    direct: Option<Client>,
    proxied: Option<Client>,
    proxy_revoked: CancellationToken,
}

impl Dispatch {
    fn install(&mut self, mut next: Vec<Subscription>) {
        let invalid_bindings: HashSet<_> = self
            .endpoints
            .iter()
            .filter(|sub| sub.queue_revoked)
            .map(|sub| (&sub.spec.id, &sub.spec.queue_id))
            .collect();
        let mut by_id = HashMap::with_capacity(next.len());
        for i in 0..next.len() {
            let sub = &mut next[i];
            if !sub.spec.queue_id.is_empty()
                && (self
                    .live_queues
                    .as_ref()
                    .is_some_and(|ids| !ids.contains(&sub.spec.queue_id))
                    || invalid_bindings.contains(&(&sub.spec.id, &sub.spec.queue_id)))
            {
                sub.queue_revoked = true;
                sub.revoked.cancel();
            }
            if let Some(first) = by_id.insert(sub.spec.id.clone(), i) {
                sub.revoked.cancel();
                next[first].revoked.cancel();
            }
        }
        for old in &mut self.endpoints {
            if let Some(&index) = by_id.get(&old.spec.id) {
                let new = &mut next[index];
                if !old.revoked.is_cancelled() && !new.revoked.is_cancelled() {
                    // 同一端点仍串行收割已发请求；只有发送条件未变才沿用许可。
                    std::mem::swap(&mut old.worker, &mut new.worker);
                    if old.spec.same_dispatch(&new.spec) {
                        std::mem::swap(&mut old.revoked, &mut new.revoked);
                    }
                }
            }
        }
        self.endpoints = next;
    }
}

const CANCELLED: &str =
    "endpoint removed or disabled, or authorization changed; delivery cancelled";

/// 一条排队中的投递任务。
struct Job {
    origin: DeliveryOrigin,
    spec: Arc<EndpointSpec>,
    revoked: CancellationToken,
    event: Arc<WebhookEvent>,
}

/// 仅用于尚未入账的队满汇总。清空期间仍可同步入队，拒清须保留两段计数。
#[derive(Default)]
struct DropCut {
    started: u64,
    committed: u64,
}

/// 队列满时被丢弃的投递的汇总（由 worker 下次取活前写进投递日志）。
struct DroppedJobs {
    cut: u64,
    count: u32,
    since_cut: u32,
    /// 最近一条被丢弃投递所属的端点与事件。
    spec: Arc<EndpointSpec>,
    event: &'static str,
}

impl DroppedJobs {
    fn visible_count(&self, committed: u64) -> u32 {
        match self.cut.cmp(&committed) {
            std::cmp::Ordering::Less => 0,
            std::cmp::Ordering::Equal => self.since_cut,
            std::cmp::Ordering::Greater => self.count,
        }
    }

    fn add(&mut self, old: Job, cut: &DropCut) {
        if self.cut != cut.started {
            self.count = self.visible_count(cut.committed);
            self.since_cut = 0;
            self.cut = cut.started;
        }
        self.count = self.count.saturating_add(1);
        self.since_cut = self.since_cut.saturating_add(1);
        self.spec = old.spec;
        self.event = old.event.kind.wire();
    }
}

#[derive(Default)]
struct QueueState {
    jobs: VecDeque<Job>,
    dropped: Option<DroppedJobs>,
    closed: bool,
}

/// worker 下一步该做的事。
enum QueueStep {
    Deliver(Job),
    ReportDropped(DroppedJobs),
    Closed,
}

/// 单个端点的有界 FIFO 投递队列。
///
/// 入队在 `emit` 里同步完成，**同端点的顺序在入队那一刻就定死了**；队列满时丢
/// 最旧的一条并累计到 [`DroppedJobs`]，`emit` 永远不阻塞。
struct EndpointQueue {
    state: StdMutex<QueueState>,
    wake: Notify,
}

impl EndpointQueue {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: StdMutex::new(QueueState::default()),
            wake: Notify::new(),
        })
    }

    fn push(&self, job: Job, drop_cut: &StdMutex<DropCut>) {
        if let Ok(mut guard) = self.state.lock() {
            let state = &mut *guard;
            if state.jobs.len() >= MAX_QUEUED_JOBS_PER_ENDPOINT
                && let Some(old) = state.jobs.pop_front()
            {
                let cut = drop_cut
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                match &mut state.dropped {
                    Some(dropped) => dropped.add(old, &cut),
                    None => {
                        state.dropped = Some(DroppedJobs {
                            cut: cut.started,
                            count: 1,
                            since_cut: 1,
                            spec: old.spec,
                            event: old.event.kind.wire(),
                        });
                    }
                }
            }
            state.jobs.push_back(job);
        }
        self.wake.notify_one();
    }

    /// 关闭队列（dispatcher 释放时），唤醒 worker 让其退出。
    fn close(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.closed = true;
        }
        self.wake.notify_one();
    }

    /// 取下一步；队列为空且未关闭时返回 `None`（worker 应等待唤醒）。
    /// 先汇报丢弃，再投递，保证日志里的丢弃记录不会被一直忙碌的 worker 饿住。
    fn take(&self) -> Option<QueueStep> {
        let Ok(mut state) = self.state.lock() else {
            return Some(QueueStep::Closed);
        };
        if let Some(dropped) = state.dropped.take() {
            return Some(QueueStep::ReportDropped(dropped));
        }
        // 关闭后不再入队；原积压逐条结为撤销，不从历史里静默消失。
        state
            .jobs
            .pop_front()
            .map(QueueStep::Deliver)
            .or_else(|| state.closed.then_some(QueueStep::Closed))
    }
}

/// 持久清空意图。回复丢失后只能用这一整组身份核对原决定，不能换号重做。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryIntent {
    /// 原下载库的持久身份。
    pub library_id: String,
    /// 本机主体在原库的授权实例。
    pub grant_id: String,
    /// 准备时的历史代。
    pub generation: i64,
    /// 本次操作的持久编号。
    pub operation_id: String,
}

/// 已核验的本机主体对原库投递历史发起的操作。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HistoryCommand {
    /// 优先找回未确认的原号；否则只为完整、非空的当前视图准备新号。
    Prepare {
        /// 界面显示的全部投递 ID，新到旧。
        visible_ids: Vec<String>,
    },
    /// 仅可用本次新准备的意图提交一次。
    Commit(HistoryIntent),
    /// 查询原决定；尚未提交的意图封口为拒绝，不发起清空。
    Resolve(HistoryIntent),
    /// 确认已收到决定，释放原号占用的准备槽。
    Acknowledge(HistoryIntent),
}

/// 原库对历史操作的决定；传输失败不等于拒绝。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HistoryReply {
    /// 新准备成功，允许提交。
    Prepared(HistoryIntent),
    /// 找回了未确认的原号，只能核对其决定。
    Pending(HistoryIntent),
    /// 原代已清空，重查不再推进历史代。
    Committed(HistoryIntent),
    /// 已封口，原操作不会再清空。
    Rejected(HistoryIntent),
    /// 已确认收讫。
    Acknowledged(HistoryIntent),
    /// 视图或操作不属于当前可操作范围。
    Stale,
}

enum History {
    Memory,
    Stored {
        db: Db,
        generation: i64,
        frozen: Option<Box<FrozenClear>>,
    },
    Unavailable,
}

/// 仅在提交结果不明时留存。队满汇总须等原切点判定，不能提前合并两段计数。
struct FrozenClear {
    intent: HistoryIntent,
    cut: u64,
    deferred: VecDeque<DeferredDelivery>,
    discarded: u64,
    tail_due: bool,
}

enum DeferredDelivery {
    Result(Box<(WebhookDelivery, Option<DeliveryOrigin>)>),
    Dropped(DroppedJobs),
}

impl FrozenClear {
    fn defer(&mut self, entry: DeferredDelivery) {
        if self.deferred.len() == MAX_DELIVERY_LOG {
            self.deferred.pop_front();
            if self.discarded == 0 {
                log_info!("[webhook] pending history full, discarding oldest delivery results");
            }
            self.discarded = self.discarded.saturating_add(1);
        }
        self.deferred.push_back(entry);
    }
}

impl History {
    fn frozen_mut(&mut self) -> Option<&mut FrozenClear> {
        match self {
            Self::Stored { frozen, .. } => frozen.as_deref_mut(),
            Self::Memory | Self::Unavailable => None,
        }
    }
}

/// 待发标记随记录一起排序、裁剪和清空，不另存正文或用时间戳推断入账顺序。
struct CachedDelivery {
    record: WebhookDelivery,
    pending: bool,
}

struct Inner {
    /// 订阅与出口的撤销、替换和逐次发送认领经同一把锁排序，不跨网络等待。
    dispatch: StdRwLock<Dispatch>,
    log: StdMutex<VecDeque<CachedDelivery>>,
    sema: Semaphore,
    instance: InstanceInfo,
    /// 有无启用端点的快速判据，避免每次事件都拿读锁。
    any_enabled: AtomicBool,
    /// 宿主事件出口，用于把日志变化推给打开着的 UI。构造时无（`Engine::new`
    /// 里 dispatcher 先于 sink 就位），由 `set_sink` 补。
    sink: StdRwLock<Option<Arc<dyn EventSink>>>,
    /// 上次推送时刻，配合 [`EMIT_MIN_INTERVAL`] 节流。
    last_emit: StdMutex<Option<Instant>>,
    /// 节流窗口内是否已排了一次尾随推送（保证最后一条投递不被吃掉）。
    emit_pending: AtomicBool,
    /// 结果、清空、回灌及尾推共用一个顺序；不占发送许可，不阻塞 emit。
    history: Arc<tokio::sync::Mutex<History>>,
    drop_cut: StdMutex<DropCut>,
    #[cfg(test)]
    lose_next_history_reply: AtomicBool,
}

/// 任务事件 → HTTP 投递。挂在 `DownloadManager` 上，随引擎构造。
pub struct WebhookDispatcher {
    inner: Arc<Inner>,
}

impl WebhookDispatcher {
    /// `proxy_config` 是引擎全局代理；仅 `useProxy` 端点走它，其余直连。
    ///
    /// 构建失败只封对应出口，不替用户改用默认 client 或直连。
    pub fn new(proxy_config: &ProxyConfig) -> Self {
        let direct = build_webhook_client(&ProxyConfig::default());
        let proxied = match proxy_config.mode {
            crate::proxy_config::ProxyMode::None | crate::proxy_config::ProxyMode::Auto => {
                direct.clone()
            }
            _ => build_webhook_client(proxy_config),
        };
        let inner = Inner {
            dispatch: StdRwLock::new(Dispatch {
                endpoints: Vec::new(),
                live_queues: None,
                direct,
                proxied,
                proxy_revoked: CancellationToken::new(),
            }),
            log: StdMutex::new(VecDeque::with_capacity(MAX_DELIVERY_LOG)),
            sema: Semaphore::new(MAX_CONCURRENT_DELIVERIES),
            instance: InstanceInfo {
                app: "fluxdown",
                version: env!("FLUXDOWN_APP_VERSION"),
                host: detect_host(),
            },
            any_enabled: AtomicBool::new(false),
            sink: StdRwLock::new(None),
            last_emit: StdMutex::new(None),
            emit_pending: AtomicBool::new(false),
            history: Arc::new(tokio::sync::Mutex::new(History::Memory)),
            drop_cut: StdMutex::new(DropCut::default()),
            #[cfg(test)]
            lose_next_history_reply: AtomicBool::new(false),
        };
        Self {
            inner: Arc::new(inner),
        }
    }

    /// 注入宿主事件出口。`DownloadManager::new` 在 sink 就位后调用一次。
    ///
    /// 不设 sink 时 dispatcher 完全静默（单测即如此），只有拉快照能看到日志。
    pub fn set_sink(&self, sink: Arc<dyn EventSink>) {
        if let Ok(mut slot) = self.inner.sink.write() {
            *slot = Some(sink);
        }
    }

    /// 注入落盘出口并从库里回灌历史日志（`Engine::new` 启动时调一次）。
    ///
    /// 不设 db 时日志只活在内存里（单测即如此）。
    pub async fn attach_db(&self, db: Db) {
        let mut history = self.inner.history.lock().await;
        if history.frozen_mut().is_some() {
            log_info!("[webhook] cannot replace history while a clear is unresolved");
            return;
        }
        match db.load_webhook_history(MAX_DELIVERY_LOG as i64).await {
            Ok((generation, rows)) => {
                let mut log = self
                    .inner
                    .log
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                // 库里是新→旧，环形缓冲里是旧→新（`deliveries()` 再倒回去）。
                log.clear();
                log.extend(rows.into_iter().rev().map(|row| CachedDelivery {
                    record: row.into(),
                    pending: false,
                }));
                *history = History::Stored {
                    db,
                    generation,
                    frozen: None,
                };
                log_info!("[webhook] restored {} delivery record(s)", log.len());
            }
            Err(e) => {
                *history = History::Unavailable;
                log_info!("[webhook] delivery log restore failed: {e}");
            }
        }
    }

    /// 全局代理变更时重建代理 client（`set_proxy_config` 调用）。
    pub fn set_proxy_config(&self, proxy_config: &ProxyConfig) {
        let revision = {
            let Ok(mut dispatch) = self.inner.dispatch.write() else {
                return;
            };
            dispatch.proxied = None;
            dispatch.proxy_revoked.cancel();
            dispatch.proxy_revoked = CancellationToken::new();
            for sub in &mut dispatch.endpoints {
                if sub.spec.use_proxy && !sub.revoked.is_cancelled() {
                    sub.revoked.cancel();
                    sub.revoked = CancellationToken::new();
                }
            }
            dispatch.proxy_revoked.clone()
        };
        let next = build_webhook_client(proxy_config);
        if let Ok(mut dispatch) = self.inner.dispatch.write()
            && !revision.is_cancelled()
        {
            dispatch.proxied = next;
        }
    }

    /// 从 `webhook.endpoints` 的 JSON 值热重载端点表。
    ///
    /// 配置损坏时保留上次可读快照供修复，但不再授权发送。
    pub fn reload_endpoints(&self, json: &str) {
        let trimmed = json.trim();
        let parsed: Vec<Subscription> = if trimmed.is_empty() {
            Vec::new()
        } else {
            match serde_json::from_str::<Vec<serde_json::Value>>(trimmed) {
                Ok(items) => {
                    let total = items.len();
                    let list: Vec<_> = items.into_iter().filter_map(Subscription::parse).collect();
                    if list.len() < total {
                        log_info!(
                            "[webhook] skipped {} malformed endpoint entries",
                            total - list.len()
                        );
                    }
                    list
                }
                Err(e) => {
                    log_info!("[webhook] endpoints config parse error, dispatch suspended: {e}");
                    if let Ok(mut dispatch) = self.inner.dispatch.write() {
                        for sub in &mut dispatch.endpoints {
                            sub.retire();
                        }
                        self.inner.any_enabled.store(false, Ordering::Relaxed);
                    }
                    return;
                }
            }
        };
        if let Ok(mut dispatch) = self.inner.dispatch.write() {
            dispatch.install(parsed);
            let enabled = dispatch
                .endpoints
                .iter()
                .filter(|sub| !sub.revoked.is_cancelled())
                .count();
            self.inner
                .any_enabled
                .store(enabled != 0, Ordering::Relaxed);
            log_info!(
                "[webhook] endpoints reloaded: {} total, {} enabled",
                dispatch.endpoints.len(),
                enabled
            );
        }
    }

    /// 宿主启动时安装已确认的队列实例；晚于订阅安装时也须封住悬空绑定。
    pub(crate) fn install_live_queues(&self, ids: HashSet<String>) {
        if let Ok(mut dispatch) = self.inner.dispatch.write() {
            self.revoke_bindings(&mut dispatch, |id| !ids.contains(id));
            dispatch.live_queues = Some(ids);
        }
    }

    /// 只允许新绑定，不能复活已有的失效订阅。
    pub(crate) fn register_queue(&self, id: &str) {
        if let Ok(mut dispatch) = self.inner.dispatch.write()
            && let Some(ids) = &mut dispatch.live_queues
        {
            ids.insert(id.to_owned());
        }
    }

    /// 队列删除已确认。只撤该专队的后续发送，不撤全队列订阅已接收的事件。
    pub fn revoke_queue(&self, queue_id: &str) {
        if let Ok(mut dispatch) = self.inner.dispatch.write() {
            if let Some(ids) = &mut dispatch.live_queues {
                ids.remove(queue_id);
            }
            self.revoke_bindings(&mut dispatch, |id| id == queue_id);
        }
    }

    fn revoke_bindings(&self, dispatch: &mut Dispatch, revoked: impl Fn(&str) -> bool) {
        let mut enabled = false;
        for sub in &mut dispatch.endpoints {
            if !sub.spec.queue_id.is_empty() && revoked(&sub.spec.queue_id) {
                sub.queue_revoked = true;
                sub.retire();
            } else {
                enabled |= !sub.revoked.is_cancelled();
            }
        }
        self.inner.any_enabled.store(enabled, Ordering::Relaxed);
    }

    /// 当前端点表快照（宿主校验/测试用）。
    pub fn endpoints(&self) -> Vec<EndpointSpec> {
        self.inner
            .dispatch
            .read()
            .map(|d| d.endpoints.iter().map(|s| (*s.spec).clone()).collect())
            .unwrap_or_default()
    }

    /// 投递日志快照，**新的在前**。
    pub fn deliveries(&self) -> Vec<WebhookDelivery> {
        self.inner
            .log
            .lock()
            .map(|log| log.iter().rev().map(|entry| entry.record.clone()).collect())
            .unwrap_or_default()
    }

    /// 顺序锁内读取可发布的完整快照；未决期间不能把旧视图或空表当作新基线。
    pub async fn confirmed_deliveries(&self) -> Result<Vec<WebhookDelivery>, String> {
        let mut history = self.inner.history.lock().await;
        if matches!(*history, History::Unavailable) || history.frozen_mut().is_some() {
            return Err("webhook delivery history unavailable".into());
        }
        Ok(self.deliveries())
    }

    /// 以宿主核验的本机主体操作原库历史。先排入结果和尾推的同一顺序，
    /// 再把锁交给独立作业；调用方中止等待不会在数据库提交和安装之间解锁。
    pub async fn history_command(
        &self,
        subject: &str,
        command: HistoryCommand,
    ) -> Result<HistoryReply, String> {
        let mut history = self.inner.history.clone().lock_owned().await;
        let inner = self.inner.clone();
        let subject = subject.to_owned();
        tokio::spawn(async move {
            inner
                .run_history_command(&mut history, &subject, command)
                .await
        })
        .await
        .map_err(|error| {
            if error.is_cancelled() {
                "webhook delivery history operation cancelled"
            } else {
                log_info!("[webhook] history operation panicked");
                "webhook delivery history operation failed"
            }
        })?
    }

    #[cfg(test)]
    async fn clear_deliveries(&self) -> Result<(), String> {
        let mut history = self.inner.history.lock().await;
        if matches!(*history, History::Unavailable) || history.frozen_mut().is_some() {
            return Err("webhook delivery history unavailable".into());
        }
        let cut = self.inner.begin_clear()?;
        if let History::Stored { db, generation, .. } = &mut *history {
            *generation = db
                .clear_webhook_history(*generation)
                .await
                .map_err(|e| {
                    log_info!("[webhook] delivery log clear failed: {e}");
                    "webhook delivery log clear failed"
                })?
                .ok_or("stale webhook delivery history generation")?;
        }
        self.inner.install_clear(cut);
        Ok(())
    }

    /// 发一条事件。**同步、不阻塞**：只筛端点 + 投队列，网络 IO 全在
    /// 端点 worker 里跑。
    ///
    /// 投队列这一步是同步的，所以**同一端点的事件顺序 = `emit` 调用顺序**。
    /// 无匹配端点时零开销返回（批量任务完成的热路径）。
    ///
    /// 返回**投出去的端点数**。宿主据此给「模拟一次下载完成」一个确定的
    /// 收尾：0 说明没有端点订阅这个事件，UI 该立刻说清楚，而不是转圈等一个
    /// 永远不会到的投递记录。
    pub fn emit(&self, event: WebhookEvent) -> usize {
        if !self.inner.any_enabled.load(Ordering::Relaxed) {
            return 0;
        }
        let Ok(dispatch) = self.inner.dispatch.read() else {
            return 0;
        };
        let mut remaining = dispatch.endpoints.iter();
        let Some(first) = remaining.find(|sub| sub.matches(&event)) else {
            return 0;
        };
        let event = Arc::new(event);
        let mut dispatched = 0;
        for sub in std::iter::once(first).chain(remaining.filter(|sub| sub.matches(&event))) {
            let queue = sub.worker.get_or_init(|| {
                let queue = EndpointQueue::new();
                spawn_worker(Arc::downgrade(&self.inner), queue.clone());
                queue
            });
            queue.push(
                Job {
                    origin: DeliveryOrigin::new(),
                    spec: sub.spec.clone(),
                    revoked: sub.revoked.clone(),
                    event: event.clone(),
                },
                &self.inner.drop_cut,
            );
            dispatched += 1;
        }
        dispatched
    }

    /// 「模拟一次 task.completed」——配完端点无需真实下载即可端到端验证。
    /// 返回投出去的端点数（0 = 没有端点订阅 `task.completed`）。
    pub fn emit_sample(&self) -> usize {
        self.emit(WebhookEvent::sample())
    }

    /// 「发送测试」：对**尚未保存**的草稿端点单发一次样例事件，**不重试**
    /// （用户在等内联反馈，8s 退避没有意义）。结果同时进投递日志。
    pub async fn test_endpoint(&self, spec: EndpointSpec) -> WebhookDelivery {
        let event = WebhookEvent::sample();
        let (origin, record) = self.inner.deliver(&spec, &event, 1).await;
        self.inner.push_delivery(record.clone(), origin).await;
        record
    }
}

impl Drop for WebhookDispatcher {
    fn drop(&mut self) {
        self.inner.sema.close();
        if let Ok(mut dispatch) = self.inner.dispatch.write() {
            dispatch.endpoints.clear();
        }
    }
}

/// 端点 worker：从队列里逐条取，串行投递。队列的 FIFO 语义就是投递保序的
/// 全部实现——worker 里没有任何锁。
///
/// 订阅退出后队列关闭；已认领请求仍可收割，后续等待不再占用许可。
fn spawn_worker(inner: std::sync::Weak<Inner>, queue: Arc<EndpointQueue>) {
    tokio::spawn(async move {
        loop {
            let Some(step) = queue.take() else {
                queue.wake.notified().await;
                continue;
            };
            let Some(inner) = inner.upgrade() else { break };
            match step {
                QueueStep::Closed => break,
                QueueStep::ReportDropped(dropped) => {
                    let mut history = inner.history.lock().await;
                    inner.append_dropped(&mut history, dropped).await;
                }
                QueueStep::Deliver(job) => {
                    let record = inner
                        .deliver_impl(
                            &job.origin,
                            &job.spec,
                            &job.event,
                            MAX_ATTEMPTS,
                            &job.revoked,
                        )
                        .await;
                    inner.push_delivery(record, job.origin).await;
                }
            }
        }
    });
}

/// 队列满丢弃的汇总投递记录（失败、0 次尝试）。
fn dropped_record(dropped: &DroppedJobs, origin: &DeliveryOrigin) -> WebhookDelivery {
    let spec = &dropped.spec;
    let url = match spec.preset() {
        Preset::Ntfy => ntfy_endpoint(spec.url.trim()).0,
        Preset::ServerChan => {
            serverchan_endpoint(spec.url.trim(), spec.allow_http).unwrap_or_default()
        }
        _ => spec.url.trim().to_string(),
    };
    log_info!(
        "[webhook] endpoint={} queue full, dropped {} oldest pending delivery(ies)",
        spec.display_name(),
        dropped.count
    );
    WebhookDelivery {
        delivery_id: origin.0.to_string(),
        timestamp_ms: chrono::Utc::now().timestamp_millis(),
        event: dropped.event.to_string(),
        endpoint_id: spec.id.clone(),
        endpoint_name: spec.display_name(),
        url,
        request_headers: String::new(),
        request_body: String::new(),
        status_code: 0,
        response_body: String::new(),
        latency_ms: 0,
        attempts: 0,
        success: false,
        error: format!(
            "dropped {} queued delivery(ies): endpoint queue full (limit {MAX_QUEUED_JOBS_PER_ENDPOINT}), oldest discarded",
            dropped.count
        ),
    }
}

impl Inner {
    fn begin_clear(&self) -> Result<u64, String> {
        let mut cut = self
            .drop_cut
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        cut.started = cut
            .started
            .checked_add(1)
            .ok_or("webhook delivery log clear counter exhausted")?;
        Ok(cut.started)
    }

    /// 持有历史锁，后继结果和尾推不能越过这次清空。
    fn install_clear(&self, cut: u64) {
        self.drop_cut
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .committed = cut;
        self.log
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
        if let Some(sink) = self.host_sink() {
            sink.emit(EngineEvent::WebhookDeliveriesCleared);
        }
    }

    async fn run_history_command(
        self: &Arc<Self>,
        history: &mut History,
        subject: &str,
        command: HistoryCommand,
    ) -> Result<HistoryReply, String> {
        let History::Stored {
            db,
            generation,
            frozen,
        } = history
        else {
            return Err("webhook delivery history unavailable".into());
        };
        // 失答后只允许原库查找未确认号和核对原号；不能先确认、换号或再提交。
        let target = match (&command, frozen.as_deref()) {
            (HistoryCommand::Prepare { .. }, _) => None,
            (HistoryCommand::Resolve(intent), Some(pending)) if *intent == pending.intent => {
                Some((intent, pending.cut))
            }
            (_, Some(_)) => return Ok(HistoryReply::Stale),
            (HistoryCommand::Commit(intent) | HistoryCommand::Resolve(intent), None)
                if intent.generation == *generation =>
            {
                Some((intent, self.begin_clear()?))
            }
            _ => None,
        };
        let visible_matches = match &command {
            HistoryCommand::Prepare { visible_ids }
                if frozen.is_none() && !visible_ids.is_empty() =>
            {
                let log = self
                    .log
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                log.len() == visible_ids.len()
                    && log
                        .iter()
                        .rev()
                        .map(|e| &e.record.delivery_id)
                        .eq(visible_ids)
            }
            _ => false,
        };
        let reply = db
            .webhook_history_command(subject, *generation, &command, visible_matches)
            .await
            .map_err(|error| {
                log_info!("[webhook] history operation failed: {error}");
                "webhook delivery history operation failed"
            });
        #[cfg(test)]
        let reply = reply.and_then(|reply| {
            if self.lose_next_history_reply.swap(false, Ordering::AcqRel) {
                Err("webhook delivery history reply lost")
            } else {
                Ok(reply)
            }
        });
        let reply = match reply {
            Ok(reply) => reply,
            Err(error) => {
                if let Some((_, cut)) = target
                    && let HistoryCommand::Commit(intent) = command
                {
                    *frozen = Some(Box::new(FrozenClear {
                        intent,
                        cut,
                        deferred: VecDeque::new(),
                        discarded: 0,
                        tail_due: false,
                    }));
                }
                return Err(error.into());
            }
        };
        let Some((intent, cut)) = target else {
            // 包括重开后查到的旧代 Committed：仅传回原决定，不再安装或发布。
            return Ok(reply);
        };
        let committed = match &reply {
            HistoryReply::Committed(decided) if decided == intent => true,
            HistoryReply::Rejected(decided) if decided == intent => false,
            _ => return Ok(reply),
        };
        if committed {
            *generation = generation
                .checked_add(1)
                .ok_or("webhook delivery history generation exhausted")?;
            self.install_clear(cut);
        }
        if let Some(pending) = frozen.take() {
            if pending.tail_due {
                if committed {
                    self.emit_pending.store(false, Ordering::Release);
                } else {
                    self.emit_tail();
                }
            }
            if pending.discarded != 0 {
                log_info!(
                    "[webhook] discarded {} results while history was unresolved",
                    pending.discarded
                );
            }
            // 只入账已完成的结果，不保留或重建任何发送作业。
            for entry in pending.deferred {
                match entry {
                    DeferredDelivery::Result(result) => {
                        let (record, origin) = *result;
                        self.append_log(history, record, origin).await;
                    }
                    DeferredDelivery::Dropped(dropped) => {
                        self.append_dropped(history, dropped).await;
                    }
                }
            }
        }
        Ok(reply)
    }

    async fn append_dropped(self: &Arc<Self>, history: &mut History, mut dropped: DroppedJobs) {
        if let Some(pending) = history.frozen_mut() {
            pending.defer(DeferredDelivery::Dropped(dropped));
            return;
        }
        let committed = self
            .drop_cut
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .committed;
        dropped.count = dropped.visible_count(committed);
        if dropped.count != 0 {
            let origin = DeliveryOrigin::new();
            let record = dropped_record(&dropped, &origin);
            self.append_log(history, record, Some(origin)).await;
        }
    }

    async fn push_delivery(self: &Arc<Self>, record: WebhookDelivery, origin: DeliveryOrigin) {
        let mut history = self.history.lock().await;
        self.append_log(&mut history, record, Some(origin)).await;
    }

    /// 端点 worker 直接等待入账，不为每条结果派生可越过清空的后台写入。
    async fn append_log(
        self: &Arc<Self>,
        history: &mut History,
        record: WebhookDelivery,
        origin: Option<DeliveryOrigin>,
    ) {
        match history {
            History::Stored {
                frozen: Some(pending),
                ..
            } => {
                pending.defer(DeferredDelivery::Result(Box::new((record, origin))));
                return;
            }
            History::Stored { db, generation, .. } => {
                let row = WebhookDeliveryRow::from(&record);
                match db
                    .insert_webhook_delivery_at(*generation, &row, MAX_DELIVERY_LOG as i64, origin)
                    .await
                {
                    Ok(true) => {}
                    Ok(false) => return, // 原代已过期或同一投递已入账；不能换代重放。
                    Err(e) => {
                        log_info!("[webhook] delivery persist failed: {e}");
                        return;
                    }
                }
            }
            History::Unavailable => return,
            History::Memory => {
                // 内存没有跨清空的身份索引，只能接收仍持有首账凭据的结果。
                if !origin.is_some_and(|source| source.matches(&record.delivery_id)) {
                    return;
                }
            }
        }
        self.cache_log(history, record);
    }

    fn cache_log(self: &Arc<Self>, history: &History, record: WebhookDelivery) {
        let mut log = self
            .log
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if matches!(history, History::Memory)
            && log
                .iter()
                .any(|r| r.record.delivery_id == record.delivery_id)
        {
            return;
        }
        // 与 DB 的裁剪和重开顺序一致。HTTP 完成顺序、毫秒相同和时钟回拨
        // 都不能使内存选择另一批记录。
        let mut index = log.partition_point(|entry| {
            let r = &entry.record;
            (r.timestamp_ms, &r.delivery_id) < (record.timestamp_ms, &record.delivery_id)
        });
        if log.len() == MAX_DELIVERY_LOG {
            if index == 0 {
                return;
            }
            log.pop_front();
            index -= 1;
        }
        let sink = self.host_sink();
        log.insert(
            index,
            CachedDelivery {
                record,
                pending: sink.is_some(),
            },
        );
        drop(log);
        if let Some(sink) = sink {
            self.notify_hosts(sink.as_ref());
        }
    }

    /// 把日志增量推给宿主：节流窗口外立即推，窗口内排一次尾随推送。
    ///
    /// 尾随那次是必须的——只丢不补的话，一串投递里的**最后**一条正好落在
    /// 窗口里，面板就停在旧状态（用户看到的就是「点了没反应」）。
    fn notify_hosts(self: &Arc<Self>, sink: &dyn EventSink) {
        // 排队的尾推取得历史锁后会一次排空，不让越过窗口的新结果抢先再推一轮。
        if self.emit_pending.load(Ordering::Acquire) {
            return;
        }
        let now = Instant::now();
        let within_window = {
            let Ok(mut last) = self.last_emit.lock() else {
                return;
            };
            match *last {
                Some(prev) if now.duration_since(prev) < EMIT_MIN_INTERVAL => {
                    Some(EMIT_MIN_INTERVAL - now.duration_since(prev))
                }
                _ => {
                    *last = Some(now);
                    None
                }
            }
        };
        let Some(delay) = within_window else {
            self.emit_deltas(sink);
            return;
        };
        self.emit_pending.store(true, Ordering::Release);
        // worker 持 `Weak`：尾随任务不该把 dispatcher 钉住。
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            let Some(inner) = weak.upgrade() else {
                return;
            };
            inner.flush_tail().await;
        });
    }

    async fn flush_tail(&self) {
        let mut history = self.history.lock().await;
        if let Some(pending) = history.frozen_mut() {
            pending.tail_due = true;
            return;
        }
        self.emit_tail();
    }

    fn emit_tail(&self) {
        self.emit_pending.store(false, Ordering::Release);
        if let Ok(mut last) = self.last_emit.lock() {
            *last = Some(Instant::now());
        }
        if let Some(sink) = self.host_sink() {
            self.emit_deltas(sink.as_ref());
        }
    }

    /// 调用方持历史锁，分帧期间环内位置稳定；宿主回调可独立读日志。
    /// 从新到旧只扫一遍，只为正在发送的帧复制正文。清空后的空尾推仍是增量。
    fn emit_deltas(&self, sink: &dyn EventSink) {
        let mut end = MAX_DELIVERY_LOG;
        loop {
            let mut log = self
                .log
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            end = end.min(log.len());
            let entries: Vec<_> = log
                .range_mut(..end)
                .rev()
                .filter_map(|entry| {
                    end -= 1;
                    std::mem::take(&mut entry.pending).then(|| entry.record.clone())
                })
                .take(WIRE_DELTA_LIMIT)
                .collect();
            let emit = log.is_empty() || !entries.is_empty();
            drop(log);
            if emit {
                sink.emit(EngineEvent::WebhookDeliveriesChanged(entries));
            }
            if end == 0 {
                break;
            }
        }
    }

    fn host_sink(&self) -> Option<Arc<dyn EventSink>> {
        self.sink.read().ok().and_then(|s| s.clone())
    }

    fn vars(&self, event: &WebhookEvent, ntfy_topic: &str) -> Vars {
        let now = chrono::Utc::now();
        let mut vars: Vars = HashMap::with_capacity(TEMPLATE_VARIABLES.len());
        vars.insert("{event}", event.kind.wire().to_string());
        vars.insert("{event.title}", event.kind.title().to_string());
        vars.insert("{event.summary}", event_summary(event));
        vars.insert("{timestamp}", now.format("%Y-%m-%dT%H:%M:%SZ").to_string());
        vars.insert("{instance.app}", self.instance.app.to_string());
        vars.insert("{instance.version}", self.instance.version.to_string());
        vars.insert("{instance.host}", self.instance.host.clone());
        vars.insert("{queue.id}", event.queue_id.clone());
        vars.insert("{queue.name}", event.queue_name.clone());
        vars.insert("{ntfy.topic}", ntfy_topic.to_string());
        let task = event.task.clone().unwrap_or_default();
        vars.insert("{task.id}", task.id);
        vars.insert("{task.fileName}", task.file_name);
        vars.insert("{task.url}", task.url);
        vars.insert("{task.saveDir}", task.save_dir);
        vars.insert("{task.totalBytes}", task.total_bytes.to_string());
        vars.insert("{task.totalBytesHuman}", format_bytes(task.total_bytes));
        vars.insert("{task.status}", task.status.to_string());
        vars.insert("{task.errorMessage}", task.error_message);
        vars
    }

    /// 渲染 §3.2 信封（`custom` 预设 / 无预设模板时）。
    fn envelope(&self, event: &WebhookEvent, delivery_id: &str, timestamp: &str) -> String {
        let mut body = serde_json::json!({
            "schemaVersion": 1,
            "event": event.kind.wire(),
            "deliveryId": delivery_id,
            "timestamp": timestamp,
            "instance": {
                "app": self.instance.app,
                "version": self.instance.version,
                "host": self.instance.host,
            },
            "queue": {
                "id": event.queue_id,
                "name": event.queue_name,
            },
        });
        if let Some(task) = &event.task
            && let Ok(value) = serde_json::to_value(task)
            && let Some(map) = body.as_object_mut()
        {
            map.insert("task".to_string(), value);
        }
        body.to_string()
    }

    /// 投递一条事件到一个端点，含重试，不复查端点表（「发送测试」的草稿端点不在表里）。
    async fn deliver(
        &self,
        spec: &EndpointSpec,
        event: &WebhookEvent,
        max_attempts: u32,
    ) -> (DeliveryOrigin, WebhookDelivery) {
        let origin = DeliveryOrigin::new();
        let revoked = if spec.use_proxy {
            self.dispatch
                .read()
                .map(|d| d.proxy_revoked.clone())
                .unwrap_or_default()
        } else {
            CancellationToken::new()
        };
        let record = self
            .deliver_impl(&origin, spec, event, max_attempts, &revoked)
            .await;
        (origin, record)
    }

    /// 只在原授权下续试。已认领的请求必须收割，撤回只阻止尚未认领的尝试。
    async fn deliver_impl(
        &self,
        origin: &DeliveryOrigin,
        spec: &EndpointSpec,
        event: &WebhookEvent,
        max_attempts: u32,
        revoked: &CancellationToken,
    ) -> WebhookDelivery {
        let delivery_id = origin.0.to_string();
        let now = chrono::Utc::now();
        let timestamp = now.format("%Y-%m-%dT%H:%M:%SZ").to_string();
        let preset = spec.preset();

        let resolved = match preset {
            Preset::Ntfy => validate_endpoint(spec).map(|()| ntfy_endpoint(spec.url.trim())),
            Preset::ServerChan => serverchan_endpoint(spec.url.trim(), spec.allow_http)
                .map(|url| (url, String::new())),
            _ => validate_endpoint(spec).map(|()| (spec.url.trim().to_string(), String::new())),
        };

        let (target_url, ntfy_topic) = match resolved {
            Ok(pair) => pair,
            Err(e) => {
                return WebhookDelivery {
                    delivery_id,
                    timestamp_ms: now.timestamp_millis(),
                    event: event.kind.wire().to_string(),
                    endpoint_id: spec.id.clone(),
                    endpoint_name: spec.display_name(),
                    url: if preset == Preset::ServerChan {
                        String::new()
                    } else {
                        spec.url.trim().to_string()
                    },
                    request_headers: String::new(),
                    request_body: String::new(),
                    status_code: 0,
                    response_body: String::new(),
                    latency_ms: 0,
                    attempts: 0,
                    success: false,
                    error: e,
                };
            }
        };

        let mut record = WebhookDelivery {
            delivery_id: delivery_id.clone(),
            timestamp_ms: now.timestamp_millis(),
            event: event.kind.wire().to_string(),
            endpoint_id: spec.id.clone(),
            endpoint_name: spec.display_name(),
            url: target_url.clone(),
            request_headers: String::new(),
            request_body: String::new(),
            status_code: 0,
            response_body: String::new(),
            latency_ms: 0,
            attempts: 0,
            success: false,
            error: String::new(),
        };

        if revoked.is_cancelled() {
            record.error = CANCELLED.to_string();
            return record;
        }

        // ---- body ----
        let vars = self.vars(event, &ntfy_topic);
        let template = if !spec.body_template.trim().is_empty() {
            spec.body_template.clone()
        } else {
            preset.default_template().to_string()
        };
        let body = if template.is_empty() {
            self.envelope(event, &delivery_id, &timestamp)
        } else {
            render_template(&template, &vars)
        };
        record.request_body = truncate(&body, MAX_LOG_BODY);

        // ---- headers ----
        let mut headers: Vec<(String, String)> = vec![
            (
                "Content-Type".to_string(),
                preset.content_type().to_string(),
            ),
            (
                "X-FluxDown-Event".to_string(),
                event.kind.wire().to_string(),
            ),
            ("X-FluxDown-Delivery".to_string(), delivery_id.clone()),
        ];
        if !spec.sign_secret.is_empty() {
            let sig = sign_header(&spec.sign_secret, now.timestamp(), &body);
            if !sig.is_empty() {
                headers.push(("X-FluxDown-Signature".to_string(), sig));
            }
        }
        // 用户自定义头最后落，允许覆盖上面任意一项（含 Content-Type）。
        for (k, v) in &spec.headers {
            if k.trim().is_empty() {
                continue;
            }
            headers.retain(|(name, _)| !name.eq_ignore_ascii_case(k.trim()));
            headers.push((k.trim().to_string(), v.clone()));
        }
        record.request_headers = headers
            .iter()
            .map(|(k, v)| format!("{k}: {}", mask_header_value(k, v)))
            .collect::<Vec<_>>()
            .join("\n");

        // ---- 出站限流（同端点保序由调用方的 worker 队列保证）----
        // 许可只在单次请求期间持有，退避 sleep 期间释放，避免离线端点占满全局并发。
        let started = std::time::Instant::now();
        for attempt in 1..=max_attempts {
            let permit = tokio::select! {
                biased;
                () = revoked.cancelled() => {
                    record.error = CANCELLED.to_string();
                    break;
                }
                result = self.sema.acquire() => match result {
                    Ok(permit) => permit,
                    Err(_) => {
                        record.error = "webhook dispatcher shut down".to_string();
                        break;
                    }
                }
            };
            let client = {
                let Ok(dispatch) = self.dispatch.read() else {
                    record.error = "webhook client unavailable".to_string();
                    break;
                };
                if spec.use_proxy {
                    dispatch.proxied.clone()
                } else {
                    dispatch.direct.clone()
                }
            };
            let Some(client) = client else {
                record.error = "webhook client unavailable".to_string();
                break;
            };
            let mut req = client
                .post(&target_url)
                .timeout(REQUEST_TIMEOUT)
                .body(body.clone());
            for (k, v) in &headers {
                req = req.header(k, v);
            }
            let request = match req.build() {
                Ok(request) => request,
                Err(e) => {
                    record.error = e.without_url().to_string();
                    break;
                }
            };
            let send = {
                let Ok(_claim) = self.dispatch.read() else {
                    record.error = "webhook client unavailable".to_string();
                    break;
                };
                if revoked.is_cancelled() {
                    record.error = CANCELLED.to_string();
                    break;
                }
                record.attempts = attempt as i32;
                record.response_body.clear();
                client.execute(request)
            };
            let mut retry_after: Option<Duration> = None;
            let outcome = match send.await {
                Ok(resp) => {
                    let status = resp.status();
                    record.status_code = status.as_u16() as i32;
                    if !status.is_success() {
                        retry_after = resp
                            .headers()
                            .get(reqwest::header::RETRY_AFTER)
                            .and_then(|v| v.to_str().ok())
                            .and_then(parse_retry_after);
                    }
                    let location = if status.is_redirection() {
                        resp.headers()
                            .get(reqwest::header::LOCATION)
                            .and_then(|v| v.to_str().ok())
                            .map(|l| url_host(l).unwrap_or_default())
                    } else {
                        None
                    };
                    let text = match resp.text().await {
                        Ok(text) => text,
                        Err(_) => {
                            record.error = "delivery outcome unknown: incomplete response".into();
                            break;
                        }
                    };
                    record.response_body = truncate(&text, MAX_LOG_BODY);
                    if status.is_success() {
                        // HTTP 200 但平台业务码失败（wecom / feishu / dingtalk / serverchan）：配置或关键词
                        // 错误，重试无益——记为失败、错误文本进投递日志、不重试。
                        if let Some(error) = preset.business_error(&text) {
                            record.error = error;
                        } else {
                            record.success = true;
                            record.error = String::new();
                        }
                        true
                    } else if status.is_redirection() {
                        record.error = match location {
                            Some(host) if !host.is_empty() => format!(
                                "HTTP {} redirect to {host} not followed; set the final URL",
                                status.as_u16()
                            ),
                            _ => format!(
                                "HTTP {} redirect not followed; set the final URL",
                                status.as_u16()
                            ),
                        };
                        true
                    } else {
                        record.error = format!("HTTP {}", status.as_u16());
                        !is_retryable_status(status)
                    }
                }
                Err(e) => {
                    record.status_code = 0;
                    // 只有建连阶段失败能确认请求尚未交付；请求头可以被用户覆盖，
                    // 不能凭 X-FluxDown-Delivery 假设接收方会去重。
                    let not_sent = e.is_connect();
                    record.error = if not_sent {
                        e.without_url().to_string()
                    } else if e.is_timeout() {
                        "delivery outcome unknown: request timed out".to_string()
                    } else {
                        format!("delivery outcome unknown: {}", e.without_url())
                    };
                    !not_sent
                }
            };
            drop(permit);
            if outcome {
                break;
            }
            if attempt < max_attempts {
                let backoff =
                    Duration::from_secs(RETRY_BASE_SECS.saturating_mul(1u64 << (attempt - 1)));
                let delay = retry_after.map_or(backoff, |ra| ra.min(MAX_RETRY_AFTER));
                tokio::select! {
                    () = revoked.cancelled() => {
                        record.error = CANCELLED.to_string();
                        break;
                    }
                    () = tokio::time::sleep(delay) => {}
                }
            }
        }
        record.latency_ms = started.elapsed().as_millis().min(i64::MAX as u128) as i64;
        if !record.success && record.error.is_empty() {
            record.error = "delivery failed".to_string();
        }
        if !record.success {
            log_info!(
                "[webhook] delivery failed: endpoint={} host={} event={} attempts={} status={} error={}",
                record.endpoint_name,
                url_host(&target_url).unwrap_or_default(),
                record.event,
                record.attempts,
                record.status_code,
                crate::logger::sanitize_log_str(&record.error)
            );
        }
        record
    }
}

/// 408/429 是暂时性失败，值得重试；其余 4xx 是配置错误。
fn is_retryable_status(status: reqwest::StatusCode) -> bool {
    status.is_server_error() || matches!(status.as_u16(), 408 | 429)
}

/// 解析 `Retry-After` 的秒数形式；HTTP-date 形式忽略，回退指数退避。
fn parse_retry_after(value: &str) -> Option<Duration> {
    value.trim().parse::<u64>().ok().map(Duration::from_secs)
}

/// 只取 host，日志里不出现路径/query 中的密钥。
fn url_host(url: &str) -> Option<String> {
    reqwest::Url::parse(url)
        .ok()
        .and_then(|u| u.host_str().map(str::to_string))
}

/// webhook 专用 client：不跟随重定向，避免 https→http 降级或跨主机时
/// 把签名与自定义令牌头转发出去；也不启用 cookie。
fn build_webhook_client(proxy_config: &ProxyConfig) -> Option<Client> {
    use crate::proxy_config::{ProxyMode, detect_system_proxy};
    let mut builder = crate::downloader::client_builder(crate::tls::HttpVersion::Any, false)
        .user_agent(format!("FluxDown/{}", env!("FLUXDOWN_APP_VERSION")))
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .connect_timeout(Duration::from_secs(15));
    let manual = |cfg: &ProxyConfig| -> Option<reqwest::Proxy> {
        let url = cfg.to_proxy_url()?;
        let Ok(mut proxy) = reqwest::Proxy::all(&url) else {
            log_info!("[webhook] invalid proxy configuration");
            return None;
        };
        if !cfg.username.is_empty() {
            proxy = proxy.basic_auth(&cfg.username, &cfg.password);
        }
        if !cfg.no_proxy_list.is_empty() {
            proxy = proxy.no_proxy(reqwest::NoProxy::from_string(
                &crate::proxy_config::normalize_no_proxy(&cfg.no_proxy_list),
            ));
        }
        Some(proxy)
    };
    builder = match proxy_config.mode {
        ProxyMode::Manual => builder.proxy(manual(proxy_config)?),
        ProxyMode::System => match detect_system_proxy() {
            Ok(Some(sys)) => builder.proxy(manual(&sys)?),
            Ok(None) => builder.no_proxy(),
            Err(_) => {
                log_info!("[webhook] system proxy unavailable");
                return None;
            }
        },
        ProxyMode::None | ProxyMode::Auto => builder.no_proxy(),
    };
    match builder.build() {
        Ok(client) => Some(client),
        Err(_) => {
            log_info!("[webhook] client build failed");
            None
        }
    }
}

/// `{event.summary}` 的默认取值——一行人类可读摘要。
fn event_summary(event: &WebhookEvent) -> String {
    match (&event.task, event.kind) {
        (_, WebhookEventKind::QueueStarted | WebhookEventKind::QueueDrained) => {
            let name = if event.queue_name.is_empty() {
                event.queue_id.as_str()
            } else {
                event.queue_name.as_str()
            };
            if event.kind == WebhookEventKind::QueueStarted {
                format!("Queue \"{name}\" started processing tasks")
            } else {
                format!("Queue \"{name}\" has no active or pending tasks")
            }
        }
        (Some(task), WebhookEventKind::TaskFailed) => {
            if task.error_message.is_empty() {
                task.file_name.clone()
            } else {
                format!("{} — {}", task.file_name, task.error_message)
            }
        }
        (Some(task), _) => {
            if task.total_bytes > 0 {
                format!("{} · {}", task.file_name, format_bytes(task.total_bytes))
            } else {
                task.file_name.clone()
            }
        }
        (None, _) => String::new(),
    }
}

// ---------------------------------------------------------------------------
// 测试
// ---------------------------------------------------------------------------

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use std::io::Write as _;
    use std::sync::atomic::AtomicUsize;

    fn vars_for(event: &WebhookEvent, topic: &str) -> Vars {
        let inner = Inner {
            dispatch: StdRwLock::new(Dispatch {
                endpoints: Vec::new(),
                live_queues: None,
                direct: None,
                proxied: None,
                proxy_revoked: CancellationToken::new(),
            }),
            log: StdMutex::new(VecDeque::new()),
            sema: Semaphore::new(1),
            instance: InstanceInfo {
                app: "fluxdown",
                version: "9.9.9",
                host: "TESTHOST".to_string(),
            },
            any_enabled: AtomicBool::new(false),
            sink: StdRwLock::new(None),
            last_emit: StdMutex::new(None),
            emit_pending: AtomicBool::new(false),
            history: Arc::new(tokio::sync::Mutex::new(History::Memory)),
            drop_cut: StdMutex::new(DropCut::default()),
            #[cfg(test)]
            lose_next_history_reply: AtomicBool::new(false),
        };
        inner.vars(event, topic)
    }

    fn sample_event() -> WebhookEvent {
        WebhookEvent::task(
            WebhookEventKind::TaskCompleted,
            WebhookTask {
                id: "t1".to_string(),
                file_name: "a\"b.iso".to_string(),
                url: "https://example.com/a.iso".to_string(),
                save_dir: "D:\\Downloads".to_string(),
                total_bytes: 6_442_450_944,
                status: 3,
                error_message: String::new(),
            },
            "main".to_string(),
            "Main".to_string(),
        )
    }

    /// 一条成功投递记录，只有 id/时间戳按序号变化。
    struct LogFixture {
        id: usize,
        timestamp_ms: i64,
    }

    fn log_record(i: usize) -> LogFixture {
        LogFixture {
            id: i,
            timestamp_ms: i as i64,
        }
    }

    impl Inner {
        // 可读的固定编号只用于历史排序、节流等夹具，不是投递来源。
        async fn push_log(self: &Arc<Self>, fixture: LogFixture) {
            let record = WebhookDelivery {
                delivery_id: fixture.id.to_string(),
                timestamp_ms: fixture.timestamp_ms,
                event: "task.completed".to_string(),
                endpoint_id: "e".to_string(),
                endpoint_name: "e".to_string(),
                url: "https://x.dev".to_string(),
                request_headers: String::new(),
                request_body: String::new(),
                status_code: 200,
                response_body: String::new(),
                latency_ms: 1,
                attempts: 1,
                success: true,
                error: String::new(),
            };
            let mut history = self.history.lock().await;
            if matches!(*history, History::Memory) {
                self.cache_log(&history, record);
            } else {
                self.append_log(&mut history, record, None).await;
            }
        }
    }

    // ---- 模板渲染 ----

    #[test]
    fn renders_known_vars_and_keeps_json_literals() {
        let event = sample_event();
        let vars = vars_for(&event, "");
        let out = render_template(
            r#"{"text":"{event.title}: {task.fileName}","n":{task.totalBytes}}"#,
            &vars,
        );
        assert_eq!(
            out,
            r#"{"text":"Download completed: a\"b.iso","n":6442450944}"#
        );
        // 结果必须是合法 JSON——转义漏了这里就炸。
        let parsed: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert_eq!(parsed["text"], "Download completed: a\"b.iso");
    }

    #[test]
    fn unknown_placeholder_is_left_verbatim() {
        let event = sample_event();
        let vars = vars_for(&event, "");
        assert_eq!(
            render_template("{not.a.var} {event}", &vars),
            "{not.a.var} task.completed"
        );
    }

    #[test]
    fn serverchan_template_keeps_url_verbatim() {
        let event = sample_event();
        let vars = vars_for(&event, "");
        let out = render_template(Preset::ServerChan.default_template(), &vars);
        let parsed: serde_json::Value = serde_json::from_str(&out).unwrap();
        // JSON 载荷里 URL / 路径不做百分号编码，接收端按原文显示。
        assert_eq!(parsed["title"], "Download completed");
        assert!(!out.contains("%2F"), "no percent-encoding in JSON payload");
    }

    #[test]
    fn newline_in_value_becomes_json_escape() {
        let mut event = sample_event();
        if let Some(task) = event.task.as_mut() {
            task.error_message = "line1\nline2".to_string();
        }
        event.kind = WebhookEventKind::TaskFailed;
        let vars = vars_for(&event, "");
        let out = render_template(r#"{"e":"{task.errorMessage}"}"#, &vars);
        let parsed: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert_eq!(parsed["e"], "line1\nline2");
    }

    #[test]
    fn every_preset_default_template_renders_valid_payload() -> Result<(), String> {
        let event = sample_event();
        for preset in Preset::ALL {
            let template = preset.default_template();
            if template.is_empty() {
                if preset != Preset::Custom {
                    return Err(format!(
                        "{} unexpectedly has an empty template",
                        preset.wire()
                    ));
                }
                continue;
            }
            let vars = vars_for(&event, "mytopic");
            let out = render_template(template, &vars);
            serde_json::from_str::<serde_json::Value>(&out)
                .map_err(|e| format!("{} produced invalid JSON: {e}\n{out}", preset.wire()))?;
            if out.contains("{event.title}") {
                return Err(format!("{} left a placeholder unrendered", preset.wire()));
            }
        }
        Ok(())
    }

    #[test]
    fn ntfy_default_template_carries_derived_topic() {
        let event = sample_event();
        let vars = vars_for(&event, "zero-downloads");
        let out = render_template(Preset::Ntfy.default_template(), &vars);
        let parsed: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert_eq!(parsed["topic"], "zero-downloads");
    }

    // ---- ntfy URL 派生 ----

    #[test]
    fn ntfy_endpoint_strips_topic_segment() {
        assert_eq!(
            ntfy_endpoint("https://ntfy.sh/zero-downloads"),
            ("https://ntfy.sh/".to_string(), "zero-downloads".to_string())
        );
        assert_eq!(
            ntfy_endpoint("https://nas.local/ntfy/alerts"),
            ("https://nas.local/ntfy/".to_string(), "alerts".to_string())
        );
        // 无 topic 段：原样投递，交给服务端报错。
        assert_eq!(
            ntfy_endpoint("https://ntfy.sh/"),
            ("https://ntfy.sh/".to_string(), String::new())
        );
    }

    // ---- 签名（RFC 4231 测试向量） ----

    #[test]
    fn hmac_matches_rfc4231_vector() -> Result<(), String> {
        // RFC 4231 Test Case 2: key="Jefe", data="what do ya want for nothing?"
        let mut mac = <SimpleHmac<Sha256> as Mac>::new_from_slice(b"Jefe")
            .map_err(|_| "hmac init failed".to_string())?;
        mac.update(b"what do ya want for nothing?");
        assert_eq!(
            hex::encode(mac.finalize().into_bytes()),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
        Ok(())
    }

    #[test]
    fn sign_header_has_stripe_shape_and_binds_timestamp() {
        let a = sign_header("whsec_x", 1_700_000_000, "{\"a\":1}");
        let b = sign_header("whsec_x", 1_700_000_001, "{\"a\":1}");
        assert!(a.starts_with("t=1700000000,v1="));
        assert_eq!(a.len(), "t=1700000000,v1=".len() + 64);
        // 时间戳参与签名 → 换一秒签名必须变（防重放的前提）。
        assert_ne!(a, b);
    }

    // ---- 校验 ----

    #[test]
    fn validation_rejects_plaintext_http_unless_opted_in() {
        let mut spec = EndpointSpec {
            url: "http://192.168.1.9:8080/hook".to_string(),
            ..Default::default()
        };
        assert!(validate_endpoint(&spec).is_err());
        spec.allow_http = true;
        assert!(validate_endpoint(&spec).is_ok());
    }

    #[test]
    fn validation_rejects_non_http_schemes() {
        let spec = EndpointSpec {
            url: "file:///etc/passwd".to_string(),
            allow_http: true,
            ..Default::default()
        };
        assert!(validate_endpoint(&spec).is_err());
    }

    #[test]
    fn validation_accepts_lan_https_targets() {
        // 与插件 bridge 相反：局域网地址是核心场景，不得拦截。
        let spec = EndpointSpec {
            url: "https://homeassistant.local:8123/api/webhook/x".to_string(),
            ..Default::default()
        };
        assert!(validate_endpoint(&spec).is_ok());
    }

    // ---- 订阅过滤 ----

    #[test]
    fn subscription_and_queue_filter() {
        let spec = EndpointSpec {
            events: vec!["task.completed".to_string()],
            queue_id: "anime".to_string(),
            ..Default::default()
        };
        assert!(spec.subscribes(WebhookEventKind::TaskCompleted));
        assert!(!spec.subscribes(WebhookEventKind::TaskFailed));
        assert!(spec.matches_queue("anime"));
        assert!(!spec.matches_queue("main"));

        let any_queue = EndpointSpec::default();
        assert!(any_queue.matches_queue("whatever"));
    }

    #[test]
    fn missing_enabled_field_defaults_to_true() {
        let list: Vec<EndpointSpec> =
            serde_json::from_str(r#"[{"id":"a","url":"https://x.dev/h"}]"#).unwrap();
        assert!(list[0].enabled);
        assert_eq!(list[0].preset(), Preset::Custom);
    }

    #[test]
    fn format_bytes_is_binary_scaled() {
        assert_eq!(format_bytes(0), "0 B");
        assert_eq!(format_bytes(512), "512 B");
        assert_eq!(format_bytes(1024), "1.0 KB");
        assert_eq!(format_bytes(6_442_450_944), "6.0 GB");
    }

    #[test]
    fn sensitive_headers_are_masked_in_log() {
        assert_eq!(
            mask_header_value("Authorization", "Bearer tk_1234567890"),
            "Bearer t…"
        );
        assert_eq!(
            mask_header_value("Content-Type", "application/json"),
            "application/json"
        );
    }

    #[test]
    fn rate_limit_and_timeout_are_retryable_other_4xx_are_not() {
        use reqwest::StatusCode;
        assert!(is_retryable_status(StatusCode::TOO_MANY_REQUESTS));
        assert!(is_retryable_status(StatusCode::REQUEST_TIMEOUT));
        assert!(is_retryable_status(StatusCode::BAD_GATEWAY));
        assert!(!is_retryable_status(StatusCode::NOT_FOUND));
        assert!(!is_retryable_status(StatusCode::UNAUTHORIZED));
    }

    #[test]
    fn retry_after_parses_seconds_only() {
        assert_eq!(parse_retry_after(" 7 "), Some(Duration::from_secs(7)));
        assert_eq!(parse_retry_after("Wed, 21 Oct 2026 07:28:00 GMT"), None);
    }

    #[test]
    fn url_host_drops_path_and_query_secrets() {
        assert_eq!(
            url_host("https://api.telegram.org/bot1:SECRET/send?token=x").as_deref(),
            Some("api.telegram.org")
        );
    }

    #[tokio::test]
    async fn redirect_is_not_followed_and_not_retried() {
        let server = spawn_mock("HTTP/1.1 302 Found");
        let d = dispatcher();
        let (_, record) = d
            .inner
            .deliver(
                &EndpointSpec {
                    id: "e302".to_string(),
                    url: format!("http://{}/hook", server.addr),
                    allow_http: true,
                    ..Default::default()
                },
                &WebhookEvent::sample(),
                MAX_ATTEMPTS,
            )
            .await;
        assert!(!record.success);
        assert_eq!(record.status_code, 302);
        assert_eq!(record.attempts, 1);
        assert!(record.error.contains("redirect"), "{}", record.error);
    }

    // ---- 投递语义（真实 HTTP，最小 mock 服务器） ----

    /// 极简 HTTP/1.1 服务器：每个连接读完请求头后回一条固定响应。
    /// 记录收到的请求数与 `X-FluxDown-Event` 头到达顺序，供重试/保序断言。
    struct MockServer {
        addr: std::net::SocketAddr,
        hits: Arc<AtomicUsize>,
        events: Arc<StdMutex<Vec<String>>>,
    }

    fn spawn_mock(status_line: &'static str) -> MockServer {
        spawn_mock_body(status_line, "ok")
    }

    fn spawn_mock_body(status_line: &'static str, body: &'static str) -> MockServer {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let events: Arc<StdMutex<Vec<String>>> = Arc::new(StdMutex::new(Vec::new()));
        let hits_c = hits.clone();
        let events_c = events.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { break };
                hits_c.fetch_add(1, Ordering::SeqCst);
                // 读到请求头结束即可（body 长度不影响本测试的响应）。
                let mut buf = [0u8; 4096];
                use std::io::Read as _;
                let read = stream.read(&mut buf).unwrap_or(0);
                let text = String::from_utf8_lossy(&buf[..read]).to_ascii_lowercase();
                if let Some(rest) = text.split("x-fluxdown-event:").nth(1)
                    && let Some(line) = rest.split("\r\n").next()
                    && let Ok(mut seen) = events_c.lock()
                {
                    seen.push(line.trim().to_string());
                }

                stream
                    .write_all(
                        format!(
                            "{status_line}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        )
                        .as_bytes(),
                    )
                    .unwrap_or_else(|error| {
                        assert!(
                            matches!(
                                error.kind(),
                                std::io::ErrorKind::BrokenPipe
                                    | std::io::ErrorKind::ConnectionReset
                                    | std::io::ErrorKind::ConnectionAborted
                            ),
                            "test server response failed: {error}"
                        );
                    });

                stream.flush().unwrap_or_else(|error| {
                    assert!(
                        matches!(
                            error.kind(),
                            std::io::ErrorKind::BrokenPipe
                                | std::io::ErrorKind::ConnectionReset
                                | std::io::ErrorKind::ConnectionAborted
                        ),
                        "test server response failed: {error}"
                    );
                });
            }
        });
        MockServer { addr, hits, events }
    }

    fn dispatcher() -> WebhookDispatcher {
        WebhookDispatcher::new(&ProxyConfig::default())
    }

    /// 落盘 → 重开 → 还在。
    ///
    /// 回归守卫：日志曾经只活在内存环里，重启清零 —— 而用户恰恰是隔天回来
    /// 看「昨晚那批到底发出去没有」，那时面板是空的。
    #[tokio::test]
    async fn deliveries_survive_restart() {
        let dir = std::env::temp_dir().join(format!(
            "fluxdown_webhook_persist_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));

        if let Err(error) = std::fs::remove_dir_all(&dir) {
            assert_eq!(
                error.kind(),
                std::io::ErrorKind::NotFound,
                "clean test path: {error}"
            );
        }
        std::fs::create_dir_all(&dir).expect("create temp dir");

        // 第一次「运行」：写三条。
        let db = Db::open(&dir).await.expect("open db");
        let d = dispatcher();
        d.attach_db(db.clone()).await;
        for i in 0..3 {
            d.inner.push_log(log_record(i)).await;
        }
        assert_eq!(db.load_webhook_history(10).await.unwrap().1.len(), 3);

        drop(d);
        db.close().await;
        drop(db);
        // 第二次「运行」：全新 dispatcher，只靠库回灌。
        let db2 = Db::open(&dir).await.expect("reopen db");
        let d2 = dispatcher();
        assert!(d2.deliveries().is_empty(), "回灌前应当是空的");
        d2.attach_db(db2.clone()).await;
        let log = d2.deliveries();
        assert_eq!(log.len(), 3, "重启后记录必须还在");
        // 新→旧：最后写的 id=2 排第一。
        assert_eq!(log[0].delivery_id, "2");
        assert_eq!(log[2].delivery_id, "0");

        // 手动清空是唯一的消失路径，且要连库一起清。
        d2.clear_deliveries().await.unwrap();
        assert!(d2.deliveries().is_empty());
        assert!(
            db2.load_webhook_history(10).await.unwrap().1.is_empty(),
            "清空必须落到库里，否则重启又冒出来"
        );
        drop(d2);
        db2.close().await;
        drop(db2);

        if let Err(error) = std::fs::remove_dir_all(&dir)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            eprintln!("best-effort test directory cleanup: {error}");
        }
    }

    #[tokio::test]
    async fn history_serializes_waiting_results_and_clear_before_reopening() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path()).await.unwrap();
        let d = dispatcher();
        d.attach_db(db.clone()).await;
        let (old_generation, _) = db.load_webhook_history(10).await.unwrap();

        // 同时阻塞旧结果、清空与后继结果，按入账顺序放行，时间戳故意倒退。
        let gate = d.inner.history.lock().await;
        let ((), cleared, (), ()) = tokio::join!(
            biased;
            d.inner.push_log(log_record(99)),
            d.clear_deliveries(),
            d.inner.push_log(log_record(3)),
            async { drop(gate) },
        );
        cleared.unwrap();
        let mut same_ms = log_record(4);
        same_ms.timestamp_ms = 3;
        d.inner.push_log(same_ms).await;
        d.inner.push_log(log_record(1)).await;
        d.inner.push_log(log_record(3)).await;
        let (generation, rows) = db.load_webhook_history(10).await.unwrap();
        assert!(generation > old_generation);
        assert_eq!(
            rows.iter()
                .map(|r| r.delivery_id.as_str())
                .collect::<Vec<_>>(),
            ["4", "3", "1"]
        );
        let ids = |d: &WebhookDispatcher| {
            d.deliveries()
                .into_iter()
                .map(|r| r.delivery_id)
                .collect::<Vec<_>>()
        };
        assert_eq!(ids(&d), ["4", "3", "1"]);
        drop(d);
        db.close().await;
        drop(db);
        let db = Db::open(dir.path()).await.unwrap();
        let restored = dispatcher();
        restored.attach_db(db.clone()).await;
        assert_eq!(ids(&restored), ["4", "3", "1"]);
        db.close().await;
    }

    struct DeliveryEvents {
        inner: std::sync::Weak<Inner>,
        seen: StdMutex<Vec<EngineEvent>>,
    }

    impl EventSink for DeliveryEvents {
        fn emit(&self, event: EngineEvent) {
            if matches!(event, EngineEvent::WebhookDeliveriesCleared) {
                let inner = self.inner.upgrade().unwrap();
                assert!(inner.history.try_lock().is_err());
                assert!(inner.log.try_lock().unwrap().is_empty());
            }
            self.seen.lock().unwrap().push(event);
        }
    }

    fn collect_deliveries(d: &WebhookDispatcher) -> Arc<DeliveryEvents> {
        let sink = Arc::new(DeliveryEvents {
            inner: Arc::downgrade(&d.inner),
            seen: StdMutex::default(),
        });
        d.set_sink(sink.clone());
        sink
    }

    const HISTORY_SUBJECT: &str = "uid:501";

    async fn prepare_history(d: &WebhookDispatcher) -> HistoryIntent {
        let visible_ids = d
            .confirmed_deliveries()
            .await
            .unwrap()
            .into_iter()
            .map(|row| row.delivery_id)
            .collect();
        let reply = d
            .history_command(HISTORY_SUBJECT, HistoryCommand::Prepare { visible_ids })
            .await
            .unwrap();
        let HistoryReply::Prepared(intent) = reply else {
            panic!("expected a fresh preparation, got {reply:?}");
        };
        intent
    }

    #[tokio::test]
    async fn history_lost_commit_reply_freezes_until_original_decision_and_preserves_successors() {
        use tokio::io::AsyncWriteExt as _;

        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path()).await.unwrap();
        let d = dispatcher();
        d.attach_db(db.clone()).await;
        let sink = collect_deliveries(&d);
        d.inner.emit_pending.store(true, Ordering::Release);
        d.inner.push_log(log_record(1)).await;
        d.inner.push_log(log_record(2)).await;
        for visible_ids in [vec![], vec!["2".into()], vec!["1".into(), "2".into()]] {
            assert_eq!(
                d.history_command(HISTORY_SUBJECT, HistoryCommand::Prepare { visible_ids })
                    .await
                    .unwrap(),
                HistoryReply::Stale
            );
        }
        let intent = prepare_history(&d).await;
        d.inner
            .lose_next_history_reply
            .store(true, Ordering::Release);
        d.history_command(HISTORY_SUBJECT, HistoryCommand::Commit(intent.clone()))
            .await
            .unwrap_err();
        let (next, rows) = db.load_webhook_history(10).await.unwrap();
        assert_eq!(next, intent.generation + 1);
        assert!(rows.is_empty());
        d.inner.flush_tail().await;
        d.confirmed_deliveries().await.unwrap_err();

        // 失答窗口内真实试投一次。结果应留在原切点之后，不阻塞核对或重发网络。
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let draft = chat_spec("custom", listener.local_addr().unwrap());
        let receiver = async {
            let (mut stream, sent) = receive_post(&listener).await;
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
            sent
        };
        let (record, sent) = tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(d.test_endpoint(draft), receiver)
        })
        .await
        .unwrap();
        assert!(record.success);
        assert_eq!(sent["deliveryId"], record.delivery_id);
        assert!(db.load_webhook_history(10).await.unwrap().1.is_empty());
        let lookup = HistoryCommand::Prepare {
            visible_ids: Vec::new(),
        };
        assert_eq!(
            d.history_command(HISTORY_SUBJECT, lookup.clone())
                .await
                .unwrap(),
            HistoryReply::Pending(intent.clone())
        );
        for command in [
            HistoryCommand::Commit(intent.clone()),
            HistoryCommand::Acknowledge(intent.clone()),
        ] {
            assert_eq!(
                d.history_command(HISTORY_SUBJECT, command).await.unwrap(),
                HistoryReply::Stale
            );
        }
        assert!(sink.seen.lock().unwrap().is_empty());
        let resolve = HistoryCommand::Resolve(intent.clone());
        assert_eq!(
            d.history_command(HISTORY_SUBJECT, resolve.clone())
                .await
                .unwrap(),
            HistoryReply::Committed(intent.clone())
        );
        assert!(matches!(
            sink.seen.lock().unwrap().as_slice(),
            [
                EngineEvent::WebhookDeliveriesCleared,
                EngineEvent::WebhookDeliveriesChanged(entries),
            ] if entries.len() == 1 && entries[0].delivery_id == record.delivery_id
        ));
        assert_eq!(
            d.confirmed_deliveries().await.unwrap()[0].delivery_id,
            record.delivery_id
        );
        drop(d);
        db.close().await;
        drop(db);

        // 已决未确认即重开：能找回决定，但旧号绝不能把回灌的后继清掉或再发一次清空。
        let db = Db::open(dir.path()).await.unwrap();
        let d = dispatcher();
        d.attach_db(db.clone()).await;
        let sink = collect_deliveries(&d);
        assert_eq!(
            d.history_command(HISTORY_SUBJECT, lookup).await.unwrap(),
            HistoryReply::Pending(intent.clone())
        );
        assert_eq!(
            d.history_command(HISTORY_SUBJECT, resolve).await.unwrap(),
            HistoryReply::Committed(intent.clone())
        );
        assert_eq!(
            d.history_command(HISTORY_SUBJECT, HistoryCommand::Acknowledge(intent.clone()))
                .await
                .unwrap(),
            HistoryReply::Acknowledged(intent.clone())
        );
        let fresh = prepare_history(&d).await;
        assert_eq!(fresh.generation, next);
        let replay = d
            .history_command(HISTORY_SUBJECT, HistoryCommand::Commit(intent.clone()))
            .await
            .unwrap();
        assert!(replay == HistoryReply::Stale || replay == HistoryReply::Committed(intent));
        assert_eq!(
            d.history_command(HISTORY_SUBJECT, HistoryCommand::Resolve(fresh.clone()))
                .await
                .unwrap(),
            HistoryReply::Rejected(fresh)
        );
        assert!(sink.seen.lock().unwrap().is_empty());
        assert_eq!(
            d.confirmed_deliveries().await.unwrap()[0].delivery_id,
            record.delivery_id
        );
        let (generation, rows) = db.load_webhook_history(10).await.unwrap();
        assert_eq!(generation, next);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].delivery_id, record.delivery_id);
        db.close().await;
    }

    #[tokio::test]
    async fn history_cancelled_waiter_does_not_release_the_transaction_or_reclear() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path()).await.unwrap();
        let d = dispatcher();
        d.attach_db(db.clone()).await;
        d.inner.push_log(log_record(1)).await;
        let intent = prepare_history(&d).await;
        let sink = collect_deliveries(&d);
        // 首次 poll 已将顺序锁移交。立即丢弃等待者，后继结果必须排在完整事务之后。
        tokio::select! {
            biased;
            reply = d.history_command(HISTORY_SUBJECT, HistoryCommand::Commit(intent.clone())) => {
                panic!("unexpected synchronous reply: {reply:?}");
            }
            () = std::future::ready(()) => {}
        }
        d.inner.push_log(log_record(2)).await;
        assert_eq!(
            d.history_command(HISTORY_SUBJECT, HistoryCommand::Resolve(intent.clone()))
                .await
                .unwrap(),
            HistoryReply::Committed(intent.clone())
        );
        assert!(matches!(
            sink.seen.lock().unwrap().as_slice(),
            [
                EngineEvent::WebhookDeliveriesCleared,
                EngineEvent::WebhookDeliveriesChanged(entries),
            ] if entries.len() == 1 && entries[0].delivery_id == "2"
        ));
        let (generation, rows) = db.load_webhook_history(10).await.unwrap();
        assert_eq!(generation, intent.generation + 1);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].delivery_id, "2");
        db.close().await;
    }

    #[tokio::test]
    async fn history_clear_precedes_empty_tail_and_next_delivery() {
        let d = dispatcher();
        let sink = collect_deliveries(&d);
        d.inner.emit_pending.store(true, Ordering::Release);
        d.inner.push_log(log_record(99)).await;

        // 旧尾推在清空后才取得历史锁；后继结果时间戳更早，仍必须进入新历史。
        let gate = d.inner.history.lock().await;
        let (cleared, (), (), ()) = tokio::join!(
            biased;
            d.clear_deliveries(),
            async {
                let _history = d.inner.history.lock().await;
                d.inner.emit_pending.store(false, Ordering::Release);
                d.inner.emit_deltas(sink.as_ref());
            },
            d.inner.push_log(log_record(3)),
            async { drop(gate) },
        );
        cleared.unwrap();
        assert!(matches!(
            sink.seen.lock().unwrap().as_slice(),
            [
                EngineEvent::WebhookDeliveriesCleared,
                EngineEvent::WebhookDeliveriesChanged(tail),
                EngineEvent::WebhookDeliveriesChanged(next),
            ] if tail.is_empty() && next.len() == 1 && next[0].delivery_id == "3"
        ));
    }

    #[tokio::test]
    async fn history_reload_replaces_pending_but_rejected_clear_preserves_it() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path()).await.unwrap();
        let d = dispatcher();
        d.attach_db(db.clone()).await;
        let sink = collect_deliveries(&d);
        d.inner.emit_pending.store(true, Ordering::Release);
        d.inner.push_log(log_record(7)).await;
        // 回灌的 7 已属快照，不应由先前排队的尾推重发。
        d.attach_db(db.clone()).await;
        d.inner.push_log(log_record(3)).await;
        db.close().await;
        d.clear_deliveries().await.unwrap_err();
        let _history = d.inner.history.lock().await;
        d.inner.emit_deltas(sink.as_ref());
        assert!(matches!(
            sink.seen.lock().unwrap().as_slice(),
            [EngineEvent::WebhookDeliveriesChanged(entries)]
                if entries.len() == 1 && entries[0].delivery_id == "3"
        ));
    }
    #[tokio::test]
    async fn rejected_history_clear_keeps_snapshot_and_does_not_publish_a_clear() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path()).await.unwrap();
        let d = dispatcher();
        d.attach_db(db.clone()).await;
        d.inner.push_log(log_record(7)).await;
        let sink = collect_deliveries(&d);
        db.close().await;
        d.clear_deliveries().await.unwrap_err();
        d.attach_db(db.clone()).await;
        d.clear_deliveries().await.unwrap_err();
        assert_eq!(d.deliveries()[0].delivery_id, "7");
        assert!(sink.seen.lock().unwrap().is_empty());
        drop(db);

        let db = Db::open(dir.path()).await.unwrap();
        d.attach_db(db.clone()).await;
        assert_eq!(d.deliveries()[0].delivery_id, "7");
        // 旧宿主不能清掉另一宿主已写入的新代；重新装载也不能重做那次清空。
        let other = dispatcher();
        other.attach_db(db.clone()).await;
        other.clear_deliveries().await.unwrap();
        other.inner.push_log(log_record(8)).await;
        d.clear_deliveries().await.unwrap_err();
        assert_eq!(d.deliveries()[0].delivery_id, "7");
        assert!(sink.seen.lock().unwrap().is_empty());
        d.attach_db(db.clone()).await;
        assert_eq!(d.deliveries()[0].delivery_id, "8");
        d.clear_deliveries().await.unwrap();
        assert!(d.deliveries().is_empty());
        assert!(db.load_webhook_history(10).await.unwrap().1.is_empty());
        assert!(matches!(
            sink.seen.lock().unwrap().as_slice(),
            [EngineEvent::WebhookDeliveriesCleared]
        ));
        db.close().await;
    }

    #[tokio::test]
    async fn success_records_2xx_and_stops_after_one_attempt() {
        let server = spawn_mock("HTTP/1.1 204 No Content");
        let d = dispatcher();
        let record = d
            .test_endpoint(EndpointSpec {
                id: "e1".to_string(),
                name: "mock".to_string(),
                url: format!("http://{}/hook", server.addr),
                allow_http: true,
                ..Default::default()
            })
            .await;
        assert!(record.success, "error: {}", record.error);
        assert_eq!(record.status_code, 204);
        assert_eq!(record.attempts, 1);
        assert_eq!(server.hits.load(Ordering::SeqCst), 1);
        // 测试结果同时进投递日志。
        assert_eq!(d.deliveries().len(), 1);
    }

    #[tokio::test]
    async fn client_error_is_not_retried() {
        let server = spawn_mock("HTTP/1.1 404 Not Found");
        let d = dispatcher();
        let inner = d.inner.clone();
        let (_, record) = inner
            .deliver(
                &EndpointSpec {
                    id: "e404".to_string(),
                    url: format!("http://{}/hook", server.addr),
                    allow_http: true,
                    ..Default::default()
                },
                &WebhookEvent::sample(),
                MAX_ATTEMPTS,
            )
            .await;
        assert!(!record.success);
        assert_eq!(record.status_code, 404);
        assert_eq!(record.attempts, 1, "4xx must not be retried");
        assert_eq!(server.hits.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn chat_presets_render_valid_json_with_their_default_templates() {
        let event = sample_event();
        let vars = vars_for(&event, "");
        for preset in [Preset::Wecom, Preset::Feishu, Preset::Dingtalk] {
            let out = render_template(preset.default_template(), &vars);
            let parsed: serde_json::Value = serde_json::from_str(&out).unwrap_or_else(|error| {
                panic!("{} renders invalid JSON: {error}: {out}", preset.wire())
            });
            match preset {
                Preset::Wecom => {
                    assert_eq!(parsed["msgtype"], "markdown");
                    let content = parsed["markdown"]["content"].as_str().unwrap();
                    assert!(content.starts_with("**Download completed**\n"), "{content}");
                }
                Preset::Feishu => {
                    assert_eq!(parsed["msg_type"], "text");
                    let text = parsed["content"]["text"].as_str().unwrap();
                    assert!(text.starts_with("Download completed\n"), "{text}");
                }
                _ => {
                    assert_eq!(parsed["msgtype"], "markdown");
                    // 标题含关键词 FluxDown，满足钉钉「自定义关键词」安全设置。
                    assert_eq!(parsed["markdown"]["title"], "FluxDown · Download completed");
                    let text = parsed["markdown"]["text"].as_str().unwrap();
                    assert!(
                        text.starts_with("**FluxDown · Download completed**\n\n"),
                        "{text}"
                    );
                }
            }
        }
    }

    #[test]
    fn chat_presets_are_cataloged_between_serverchan_and_telegram() {
        let ids: Vec<&str> = preset_catalog().iter().map(|p| p.id).collect();
        let at = |id: &str| ids.iter().position(|candidate| *candidate == id).unwrap();
        assert_eq!(at("wecom"), at("serverchan") + 1);
        assert_eq!(at("feishu"), at("wecom") + 1);
        assert_eq!(at("dingtalk"), at("feishu") + 1);
        assert_eq!(at("telegram"), at("dingtalk") + 1);
        let catalog = preset_catalog();
        let label = |id: &str| catalog.iter().find(|p| p.id == id).unwrap().label;
        assert_eq!(label("wecom"), "企业微信");
        assert_eq!(label("feishu"), "飞书");
        assert_eq!(label("dingtalk"), "钉钉");
        let placeholder = |id: &str| catalog.iter().find(|p| p.id == id).unwrap().url_placeholder;
        assert_eq!(
            placeholder("wecom"),
            "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=<key>"
        );
        assert_eq!(
            placeholder("feishu"),
            "https://open.feishu.cn/open-apis/bot/v2/hook/<id>"
        );
        assert_eq!(
            placeholder("dingtalk"),
            "https://oapi.dingtalk.com/robot/send?access_token=<token>"
        );
    }

    #[test]
    fn business_error_follows_each_platforms_body_shape() {
        // 企业微信 / 钉钉：errcode != 0。
        assert_eq!(
            Preset::Wecom.business_error(r#"{"errcode":0,"errmsg":"ok"}"#),
            None
        );
        assert_eq!(
            Preset::Wecom
                .business_error(r#"{"errcode":93000,"errmsg":"invalid webhook url"}"#)
                .as_deref(),
            Some("企业微信 error 93000: invalid webhook url")
        );
        assert_eq!(
            Preset::Dingtalk
                .business_error(r#"{"errcode":310000,"errmsg":"keywords not in content"}"#)
                .as_deref(),
            Some("钉钉 error 310000: keywords not in content")
        );
        // 飞书：code（或旧版 StatusCode）!= 0，文本取 msg。
        assert_eq!(
            Preset::Feishu.business_error(
                r#"{"StatusCode":0,"StatusMessage":"success","code":0,"msg":"success"}"#
            ),
            None
        );
        assert_eq!(
            Preset::Feishu
                .business_error(r#"{"code":19024,"msg":"Key Words Not Found"}"#)
                .as_deref(),
            Some("飞书 error 19024: Key Words Not Found")
        );
        assert_eq!(
            Preset::Feishu
                .business_error(r#"{"StatusCode":9499,"StatusMessage":"Bad Request"}"#)
                .as_deref(),
            Some("飞书 error 9499: Bad Request")
        );
        // 非 JSON / 缺字段按成功处理；其余预设永不解析响应体。
        assert_eq!(Preset::Wecom.business_error("ok"), None);
        assert_eq!(Preset::Feishu.business_error(r#"{"data":{}}"#), None);
        assert_eq!(Preset::Dingtalk.business_error(""), None);
        for preset in [Preset::Ntfy, Preset::Bark, Preset::Telegram, Preset::Custom] {
            assert_eq!(preset.business_error(r#"{"errcode":1,"code":1}"#), None);
        }
    }

    fn chat_spec(preset: &str, addr: std::net::SocketAddr) -> EndpointSpec {
        EndpointSpec {
            id: format!("e-{preset}"),
            preset: preset.to_string(),
            url: format!("http://{addr}/hook"),
            allow_http: true,
            ..Default::default()
        }
    }

    /// HTTP 200 + 业务错误码：记为失败、错误文本进投递日志、只尝试一次（不重试）。
    #[tokio::test]
    async fn chat_preset_business_failure_is_recorded_and_not_retried() {
        for (preset, body, expected) in [
            (
                "wecom",
                r#"{"errcode":93000,"errmsg":"invalid webhook url"}"#,
                "93000",
            ),
            (
                "dingtalk",
                r#"{"errcode":310000,"errmsg":"keywords not in content"}"#,
                "310000",
            ),
            (
                "feishu",
                r#"{"code":19024,"msg":"Key Words Not Found"}"#,
                "19024",
            ),
        ] {
            let server = spawn_mock_body("HTTP/1.1 200 OK", body);
            let d = dispatcher();
            let (_, record) = d
                .inner
                .deliver(
                    &chat_spec(preset, server.addr),
                    &WebhookEvent::sample(),
                    MAX_ATTEMPTS,
                )
                .await;
            assert!(!record.success, "{preset} must fail");
            assert_eq!(record.status_code, 200);
            assert_eq!(
                record.attempts, 1,
                "{preset} business errors are not retried"
            );
            assert!(record.error.contains(expected), "{}", record.error);
            assert_eq!(server.hits.load(Ordering::SeqCst), 1);
            assert!(record.response_body.contains(expected));
        }
    }

    #[tokio::test]
    async fn chat_preset_business_success_and_other_presets_ignore_the_body() {
        let ok = spawn_mock_body("HTTP/1.1 200 OK", r#"{"errcode":0,"errmsg":"ok"}"#);
        let d = dispatcher();
        let (_, record) = d
            .inner
            .deliver(
                &chat_spec("wecom", ok.addr),
                &WebhookEvent::sample(),
                MAX_ATTEMPTS,
            )
            .await;
        assert!(record.success, "{}", record.error);
        assert_eq!(record.attempts, 1);

        // 其余预设行为不变：HTTP 2xx 即成功，即便响应体里恰好有 errcode。
        let other = spawn_mock_body("HTTP/1.1 200 OK", r#"{"errcode":5,"errmsg":"x"}"#);
        let (_, record) = d
            .inner
            .deliver(
                &chat_spec("bark", other.addr),
                &WebhookEvent::sample(),
                MAX_ATTEMPTS,
            )
            .await;
        assert!(record.success, "{}", record.error);
    }

    /// 5xx 会重试（与 4xx 相反）。跑 2 次尝试（一次 2s 退避）而不是完整的
    /// `MAX_ATTEMPTS`，避免测试白等 2+4+8 秒；重试**次数上限**由
    /// `MAX_ATTEMPTS` 常量本身担保，这里验的是「5xx 走重试分支」。
    #[tokio::test]
    async fn server_error_is_retried() {
        assert_eq!(MAX_ATTEMPTS, 4, "设计约定：首次 + 3 次重试");
        let server = spawn_mock("HTTP/1.1 503 Service Unavailable");
        let d = dispatcher();
        let inner = d.inner.clone();
        let (_, record) = inner
            .deliver(
                &EndpointSpec {
                    id: "e503".to_string(),
                    url: format!("http://{}/hook", server.addr),
                    allow_http: true,
                    ..Default::default()
                },
                &WebhookEvent::sample(),
                2,
            )
            .await;
        assert!(!record.success);
        assert_eq!(record.status_code, 503);
        assert_eq!(record.attempts, 2);
        assert_eq!(server.hits.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn invalid_endpoint_never_hits_the_network() {
        let d = dispatcher();
        let record = d
            .test_endpoint(EndpointSpec {
                id: "bad".to_string(),
                url: "ftp://example.com/hook".to_string(),
                ..Default::default()
            })
            .await;
        assert!(!record.success);
        assert_eq!(record.attempts, 0);
        assert!(record.error.contains("http"));
    }

    #[tokio::test]
    async fn emit_skips_when_no_endpoint_subscribes() {
        let d = dispatcher();
        d.reload_endpoints(
            r#"[{"id":"a","url":"https://127.0.0.1:1/h","enabled":true,"events":["task.failed"]}]"#,
        );
        d.emit(WebhookEvent::sample()); // task.completed
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(d.deliveries().is_empty());
    }

    #[tokio::test]
    async fn emit_delivers_to_subscribed_endpoint() {
        let server = spawn_mock("HTTP/1.1 200 OK");
        let d = dispatcher();
        d.reload_endpoints(&format!(
            r#"[{{"id":"a","name":"mock","url":"http://{}/h","enabled":true,"allowHttp":true,"events":["task.completed"]}}]"#,
            server.addr
        ));
        d.emit(WebhookEvent::sample());
        for _ in 0..100 {
            if !d.deliveries().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let log = d.deliveries();
        assert_eq!(log.len(), 1);
        assert!(log[0].success, "error: {}", log[0].error);
        assert_eq!(log[0].event, "task.completed");
    }

    /// 投递落库后必须把快照推给宿主。
    ///
    /// 回归守卫：没有这条推送，UI 只能在打开面板那一刻拉一次快照——真任务
    /// 完成时的投递、以及「模拟一次下载完成」按钮，全都发生在那之后，面板
    /// 停在旧状态，用户看到的就是「点了没反应」。
    #[tokio::test]
    async fn delivery_pushes_snapshot_to_sink() {
        let server = spawn_mock("HTTP/1.1 200 OK");
        let d = dispatcher();
        let sink = collect_deliveries(&d);
        d.reload_endpoints(&format!(
            r#"[{{"id":"a","name":"mock","url":"http://{}/h","enabled":true,"allowHttp":true,"events":["task.completed"]}}]"#,
            server.addr
        ));
        d.emit(WebhookEvent::sample());
        for _ in 0..100 {
            if !sink.seen.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(matches!(
            sink.seen.lock().unwrap().as_slice(),
            [EngineEvent::WebhookDeliveriesChanged(entries)] if entries.len() == 1
        ));
        d.clear_deliveries().await.unwrap();
        assert!(matches!(
            sink.seen.lock().unwrap().as_slice(),
            [
                EngineEvent::WebhookDeliveriesChanged(_),
                EngineEvent::WebhookDeliveriesCleared
            ]
        ));
    }

    /// 节流窗口内的最后一条变化必须由尾随推送补上。
    ///
    /// 只丢不补的话，一串投递里最后那条正好落在窗口内，面板就永远停在
    /// 倒数第二条上。
    #[tokio::test]
    async fn throttled_burst_still_pushes_final_state() {
        let d = dispatcher();
        let sink = collect_deliveries(&d);
        // 直接灌日志：只验节流/补发语义，不必真发 HTTP。
        for i in 0..5 {
            d.inner.push_log(log_record(i)).await;
        }
        // 首条立即推（1 条），其余落在 500ms 窗口里等尾随。
        assert!(matches!(
            sink.seen.lock().unwrap().as_slice(),
            [EngineEvent::WebhookDeliveriesChanged(first)]
                if first.len() == 1 && first[0].delivery_id == "0"
        ));
        tokio::time::sleep(EMIT_MIN_INTERVAL + Duration::from_millis(150)).await;
        assert!(matches!(
            sink.seen.lock().unwrap().as_slice(),
            [
                EngineEvent::WebhookDeliveriesChanged(first),
                EngineEvent::WebhookDeliveriesChanged(tail),
            ] if first[0].delivery_id == "0"
                && tail.iter().map(|r| r.delivery_id.as_str()).eq(["4", "3", "2", "1"])
        ));
    }

    #[tokio::test]
    async fn throttled_deltas_cover_all_retained_rows_across_frames() {
        let d = dispatcher();
        let sink = collect_deliveries(&d);
        // 固定在尾推取得历史锁前，不依赖灌满整个环所耗的墙钟时间。
        d.inner.emit_pending.store(true, Ordering::Release);
        for i in 1..=MAX_DELIVERY_LOG + 10 {
            d.inner.push_log(log_record(i)).await;
        }
        d.inner.push_log(log_record(0)).await; // 入账时已在容量之外。
        let _history = d.inner.history.lock().await;
        d.inner.emit_deltas(sink.as_ref());
        let seen = sink.seen.lock().unwrap();
        let ids = seen.iter().flat_map(|event| {
            let EngineEvent::WebhookDeliveriesChanged(entries) = event else {
                panic!("unexpected clear during burst");
            };
            assert!((1..=WIRE_DELTA_LIMIT).contains(&entries.len()));
            entries.iter().map(|r| r.delivery_id.as_str())
        });
        assert!(ids.eq((11..=MAX_DELIVERY_LOG + 10).rev().map(|i| i.to_string())));
    }

    #[tokio::test]
    async fn rolled_back_delivery_outside_newest_frame_is_still_pushed() {
        let d = dispatcher();
        for i in 1..=WIRE_DELTA_LIMIT {
            d.inner.push_log(log_record(i)).await;
        }
        let sink = collect_deliveries(&d);
        d.inner.push_log(log_record(0)).await;
        assert!(matches!(
            sink.seen.lock().unwrap().as_slice(),
            [EngineEvent::WebhookDeliveriesChanged(entries)]
                if entries.len() == 1 && entries[0].delivery_id == "0"
        ));
    }

    /// 同端点**保序**：送达顺序必须等于 `emit` 调用顺序。
    ///
    /// 回归守卫。旧实现是「每条事件 spawn 一个任务 + 端点级 async Mutex」，
    /// 串行成立但顺序不成立：在多线程 runtime 上抢锁先后是真随机的，
    /// headless server 实测出现过 `queue.drained` 抢在 `task.completed`
    /// 前面送达。必须用多线程 flavor 跑，current_thread 掩盖这个 bug。
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn same_endpoint_deliveries_keep_emit_order() -> Result<(), String> {
        let server = spawn_mock("HTTP/1.1 200 OK");
        let d = dispatcher();
        d.reload_endpoints(&format!(
            r#"[{{"id":"a","name":"mock","url":"http://{}/h","enabled":true,"allowHttp":true,
                 "events":["task.created","queue.started","task.started","task.completed","queue.drained"]}}]"#,
            server.addr
        ));
        let order = [
            WebhookEventKind::TaskCreated,
            WebhookEventKind::QueueStarted,
            WebhookEventKind::TaskStarted,
            WebhookEventKind::TaskCompleted,
            WebhookEventKind::QueueDrained,
        ];
        for kind in order {
            d.emit(WebhookEvent::task(
                kind,
                WebhookTask::default(),
                "main".to_string(),
                "Main".to_string(),
            ));
        }
        for _ in 0..200 {
            if server.hits.load(Ordering::SeqCst) >= order.len() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let seen = server
            .events
            .lock()
            .map_err(|_| "mock lock poisoned".to_string())?;
        assert_eq!(
            seen.as_slice(),
            order.map(|k| k.wire().to_string()),
            "同端点投递必须保序"
        );
        Ok(())
    }

    /// 离线端点的队列有界：满了丢最旧的，丢弃汇总先于后续投递被取出，
    /// 其余投递仍按入队顺序。
    #[test]
    fn endpoint_queue_drops_oldest_when_full_and_reports_it() {
        let queue = EndpointQueue::new();
        let cut = StdMutex::new(DropCut::default());
        let extra = 3;
        for i in 0..(MAX_QUEUED_JOBS_PER_ENDPOINT + extra) {
            queue.push(
                Job {
                    origin: DeliveryOrigin::new(),
                    spec: Arc::new(EndpointSpec::default()),
                    revoked: CancellationToken::new(),
                    event: Arc::new(WebhookEvent::task(
                        WebhookEventKind::TaskCompleted,
                        WebhookTask::default(),
                        i.to_string(),
                        String::new(),
                    )),
                },
                &cut,
            );
        }
        let Some(QueueStep::ReportDropped(dropped)) = queue.take() else {
            panic!("dropped summary must come first");
        };
        assert_eq!(dropped.count as usize, extra);
        let mut delivered = Vec::new();
        while let Some(QueueStep::Deliver(job)) = queue.take() {
            delivered.push(job.event.queue_id.clone());
        }
        assert_eq!(delivered.len(), MAX_QUEUED_JOBS_PER_ENDPOINT);
        assert_eq!(delivered.first().map(String::as_str), Some("3"));
        let expected_last = (MAX_QUEUED_JOBS_PER_ENDPOINT + extra - 1).to_string();
        assert_eq!(delivered.last(), Some(&expected_last));
    }

    #[tokio::test]
    async fn permit_waiter_cannot_borrow_reinstalled_authorization() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let spec = serde_json::json!({
            "id": "same", "enabled": true, "events": ["task.completed"],
            "url": format!("http://{}/original", listener.local_addr().unwrap()),
            "allowHttp": true, "useProxy": true,
        });
        let original = serde_json::json!([spec]).to_string();
        for change in [
            "remove",
            "disable",
            "url",
            "signSecret",
            "queueId",
            "proxy",
            "bodyTemplate",
            "headers",
        ] {
            let d = dispatcher();
            d.reload_endpoints(&original);
            let permits = d
                .inner
                .sema
                .acquire_many(MAX_CONCURRENT_DELIVERIES as u32)
                .await
                .unwrap();
            assert_eq!(d.emit_sample(), 1);
            let queue = d.inner.dispatch.read().unwrap().endpoints[0]
                .worker
                .get()
                .unwrap()
                .clone();
            // 单线程 runtime：worker 取走任务后在许可处挂起，当前任务才能继续。
            tokio::time::timeout(Duration::from_secs(2), async {
                while !queue.state.lock().unwrap().jobs.is_empty() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            // 许可已归还但 worker 尚未重新调度。改回相同内容也不能复活旧请求。
            drop(permits);
            match change {
                "remove" => d.reload_endpoints("[]"),
                "proxy" => d.set_proxy_config(&ProxyConfig {
                    mode: crate::proxy_config::ProxyMode::Manual,
                    ..Default::default()
                }),
                field => {
                    let mut replacement = spec.clone();
                    if field == "disable" {
                        replacement["enabled"] = false.into();
                    } else if field == "url" {
                        replacement[field] =
                            format!("http://{}/other", listener.local_addr().unwrap()).into();
                    } else if field == "bodyTemplate" {
                        replacement[field] = 42.into();
                    } else if field == "headers" {
                        replacement[field] = serde_json::json!({"Authorization": null});
                    } else {
                        replacement[field] = "changed".into();
                    }
                    d.reload_endpoints(&serde_json::json!([replacement]).to_string());
                }
            }
            d.reload_endpoints(&original);
            if change == "proxy" {
                d.set_proxy_config(&ProxyConfig::default());
            }
            let record = tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    if let Some(record) = d.deliveries().pop() {
                        break record;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert_eq!(record.attempts, 0, "{change}");
            assert!(!record.success);
            assert!(
                record.error.contains("cancelled"),
                "{change}: {}",
                record.error
            );
            assert_eq!(d.inner.sema.available_permits(), MAX_CONCURRENT_DELIVERIES);
            assert_eq!(
                listener.accept().unwrap_err().kind(),
                std::io::ErrorKind::WouldBlock,
                "{change}"
            );
        }
    }

    #[tokio::test]
    async fn invalid_subscription_never_broadens_sample_delivery() {
        let d = dispatcher();
        d.reload_endpoints(
            r#"[
                {"id":"x","url":"https://x.dev","events":["task.completed"]},
                {"id":"x","url":"https://y.dev","events":["task.completed"]},
                {"id":"y","url":"https://z.dev","queueId":null,"events":["task.completed"]},
                {"id":"z","url":"https://z.dev","queueId":"other","events":["task.completed"]},
                {"id":"t","url":"https://t.dev","bodyTemplate":42,"events":["task.completed"]},
                {"id":"s","url":"https://s.dev","signSecret":false,"events":["task.completed"]},
                {"id":"h","url":"https://h.dev","headers":{"Authorization":null},"events":["task.completed"]}
            ]"#,
        );
        assert_eq!(d.emit_sample(), 0);
        d.reload_endpoints(r#"[{"id":"x","url":"https://x.dev","events":["task.completed"]}]"#);
        d.reload_endpoints("{");
        assert_eq!(d.emit_sample(), 0);
    }

    #[tokio::test]
    async fn absent_queue_cannot_acquire_a_subscription_on_load_or_late_install() {
        let d = dispatcher();
        let config = r#"[{"id":"one","queueId":"old","url":"https://example.invalid","events":["queue.started"]}]"#;
        let event = || WebhookEvent::queue_started("old".into(), "Old".into());
        d.reload_endpoints(config);
        d.install_live_queues(HashSet::new());
        assert_eq!(d.emit(event()), 0);
        d.reload_endpoints("[]");
        d.register_queue("old");
        d.revoke_queue("old");
        d.reload_endpoints(config);
        assert_eq!(d.emit(event()), 0);
        d.register_queue("old");
        d.reload_endpoints(config);
        assert_eq!(d.emit(event()), 0);
    }

    #[tokio::test]
    async fn queue_removal_revokes_only_bound_jobs_and_survives_reload() {
        use tokio::io::AsyncWriteExt as _;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/hook", listener.local_addr().unwrap());
        let mut endpoints = serde_json::json!([
            {"id":"bound","url":url,"allowHttp":true,"queueId":"old",
             "events":["task.completed","queue.started"]},
            {"id":"all","url":url,"allowHttp":true,"events":["task.completed"]}
        ]);
        let d = dispatcher();
        d.install_live_queues(HashSet::from(["old".into()]));
        d.reload_endpoints(&endpoints.to_string());
        let permits = d
            .inner
            .sema
            .acquire_many(MAX_CONCURRENT_DELIVERIES as u32)
            .await
            .unwrap();
        let mut event = sample_event();
        event.queue_id = "old".into();
        assert_eq!(d.emit(event), 2);
        d.revoke_queue("old");
        d.register_queue("old");
        endpoints[0]["name"] = "renamed".into();
        d.reload_endpoints(&endpoints.to_string());
        assert_eq!(
            d.emit(WebhookEvent::queue_started("old".into(), "Old".into())),
            0
        );
        d.register_queue("new");
        endpoints[0]["queueId"] = "new".into();
        d.reload_endpoints(&endpoints.to_string());
        assert_eq!(
            d.emit(WebhookEvent::queue_started("new".into(), "New".into())),
            1
        );
        drop(permits);

        tokio::time::timeout(Duration::from_secs(2), async {
            let mut received = HashMap::new();
            for _ in 0..2 {
                let (mut stream, body) = receive_post(&listener).await;
                received.insert(
                    body["deliveryId"].as_str().unwrap().to_owned(),
                    body["queue"]["id"].as_str().unwrap().to_owned(),
                );
                stream
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .await
                    .unwrap();
            }
            while d.inner.log.lock().unwrap().len() < 3 {
                tokio::task::yield_now().await;
            }
            let records = d.deliveries();
            let cancelled = records.iter().find(|r| !r.success).unwrap();
            assert_eq!(cancelled.endpoint_id, "bound");
            assert_eq!(cancelled.error, CANCELLED);
            assert_eq!(cancelled.attempts, 0);
            for record in records.iter().filter(|r| r.success) {
                let queue = match record.endpoint_id.as_str() {
                    "all" => "old",
                    "bound" => "new",
                    other => panic!("unexpected endpoint: {other}"),
                };
                assert_eq!(received.remove(&record.delivery_id).unwrap(), queue);
            }
            assert!(received.is_empty());
            assert_eq!(d.inner.sema.available_permits(), MAX_CONCURRENT_DELIVERIES);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn unavailable_proxy_does_not_fall_back_to_direct() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let d = WebhookDispatcher::new(&ProxyConfig {
            mode: crate::proxy_config::ProxyMode::Manual,
            ..Default::default()
        });
        let mut spec = chat_spec("custom", listener.local_addr().unwrap());
        spec.use_proxy = true;
        let record = d.test_endpoint(spec).await;
        assert!(!record.success);
        assert_eq!(record.attempts, 0);
        assert!(record.error.contains("unavailable"));
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }

    /// 读完 POST 正文后才断开，不能把「服务端可能已经执行」误当成建连失败。
    async fn receive_post(
        listener: &tokio::net::TcpListener,
    ) -> (tokio::net::TcpStream, serde_json::Value) {
        use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, BufReader};
        let (stream, _) = listener.accept().await.unwrap();
        let mut reader = BufReader::new(stream);
        let mut length = None;
        loop {
            let mut line = String::new();
            assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
            if line == "\r\n" {
                break;
            }
            if let Some((name, value)) = line.split_once(':')
                && name.eq_ignore_ascii_case("content-length")
            {
                length = Some(value.trim().parse::<usize>().unwrap());
            }
        }
        let mut body = vec![0; length.unwrap()];
        reader.read_exact(&mut body).await.unwrap();
        (reader.into_inner(), serde_json::from_slice(&body).unwrap())
    }

    #[tokio::test]
    async fn rate_limit_keeps_identity_but_lost_ack_is_not_retried() {
        use tokio::io::AsyncWriteExt as _;
        for partial in [false, true] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut spec = chat_spec("custom", listener.local_addr().unwrap());
            spec.headers
                .insert("X-FluxDown-Delivery".into(), "caller-supplied".into());
            let d = dispatcher();
            let event = WebhookEvent::sample();
            let receiver = async {
                let (mut stream, first) = receive_post(&listener).await;
                stream
                    .write_all(
                        b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 0\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .await
                    .unwrap();
                drop(stream);
                let (mut stream, second) = receive_post(&listener).await;
                assert_eq!(first, second);
                if partial {
                    stream
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{")
                        .await
                        .unwrap();
                }
                drop(stream);
                first
            };
            let ((_, record), first) = tokio::time::timeout(Duration::from_secs(3), async {
                tokio::join!(d.inner.deliver(&spec, &event, MAX_ATTEMPTS), receiver)
            })
            .await
            .unwrap();
            assert_eq!(first["deliveryId"], record.delivery_id);
            assert_eq!(record.attempts, 2);
            assert_eq!(record.status_code, if partial { 200 } else { 0 });
            assert!(!record.success);
            assert!(record.error.contains("outcome unknown"), "{}", record.error);
            assert_eq!(d.inner.sema.available_permits(), MAX_CONCURRENT_DELIVERIES);
        }
    }

    #[test]
    fn delivery_origin_requires_the_exact_wire_id() {
        let (origin, id) = fresh_delivery_origin();
        assert!(origin.matches(&id));
        assert!(!origin.matches(&id.replace('-', "")));
        assert!(!origin.matches(&format!("{{{id}}}")));
        assert!(!origin.matches(&format!("{id} ")));
    }

    #[tokio::test]
    async fn late_first_result_survives_clear_but_returned_and_displayed_records_cannot_replay() {
        use tokio::io::AsyncWriteExt as _;

        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path()).await.unwrap();
        for stored in [false, true] {
            let d = dispatcher();
            if stored {
                d.attach_db(db.clone()).await;
            }
            let returned = d.test_endpoint(EndpointSpec::default()).await;
            let mut displayed = d.deliveries().pop().unwrap();
            assert_eq!(displayed.delivery_id, returned.delivery_id);

            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let draft = chat_spec("custom", listener.local_addr().unwrap());
            let receiver = async {
                let (mut stream, sent) = receive_post(&listener).await;
                d.clear_deliveries().await.unwrap();
                // 已清结果不能凭返回值重入；知道在途 ID 也不能用别次的凭据抢先记账。
                {
                    let mut history = d.inner.history.lock().await;
                    d.inner.append_log(&mut history, returned, None).await;
                }
                displayed.delivery_id = sent["deliveryId"].as_str().unwrap().to_owned();
                d.inner
                    .push_delivery(displayed, DeliveryOrigin::new())
                    .await;
                assert!(d.deliveries().is_empty());
                if stored {
                    assert!(db.load_webhook_history(10).await.unwrap().1.is_empty());
                }
                stream
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .await
                    .unwrap();
                sent
            };
            let (record, sent) = tokio::time::timeout(Duration::from_secs(3), async {
                tokio::join!(d.test_endpoint(draft), receiver)
            })
            .await
            .unwrap();
            assert!(record.success);
            assert_eq!(sent["deliveryId"], record.delivery_id);
            let log = d.deliveries();
            assert_eq!(log.len(), 1);
            assert_eq!(log[0].delivery_id, record.delivery_id);
            assert!(log[0].success);
            if stored {
                let (_, rows) = db.load_webhook_history(10).await.unwrap();
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].delivery_id, record.delivery_id);
                assert!(rows[0].success);
            }
        }
        db.close().await;
    }

    #[tokio::test]
    async fn late_lost_ack_belongs_to_new_history_but_original_endpoint() {
        use tokio::io::AsyncWriteExt as _;
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path()).await.unwrap();
        let d = dispatcher();
        d.attach_db(db.clone()).await;
        d.inner.push_log(log_record(1)).await;
        let (generation, _) = db.load_webhook_history(10).await.unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/old", listener.local_addr().unwrap());
        let spec = serde_json::json!({
            "id": "same", "url": url, "allowHttp": true, "events": ["task.completed"]
        });
        d.reload_endpoints(&serde_json::json!([spec]).to_string());
        assert_eq!(d.emit_sample(), 1);
        let (stream, sent) = tokio::time::timeout(Duration::from_secs(2), receive_post(&listener))
            .await
            .unwrap();
        assert_eq!(d.emit_sample(), 1);
        d.clear_deliveries().await.unwrap();
        assert!(d.deliveries().is_empty());
        let replacement = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let new_url = format!("http://{}/new", replacement.local_addr().unwrap());
        let mut changed = spec.clone();
        changed["url"] = new_url.clone().into();
        d.reload_endpoints(&serde_json::json!([changed]).to_string());
        assert_eq!(d.emit_sample(), 1);
        drop(stream);
        let (records, received) = tokio::time::timeout(Duration::from_secs(2), async {
            let (mut stream, received) = receive_post(&replacement).await;
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
            while d.inner.log.lock().unwrap().len() < 3 {
                tokio::task::yield_now().await;
            }
            (d.deliveries(), received)
        })
        .await
        .unwrap();
        let new = records.iter().find(|r| r.success).unwrap();
        assert_eq!(received["deliveryId"], new.delivery_id);
        assert_eq!(new.url, new_url);
        assert_eq!(new.attempts, 1);
        let cancelled = records.iter().find(|r| r.attempts == 0).unwrap();
        assert_eq!(cancelled.url, url);
        assert_eq!(cancelled.error, CANCELLED);
        let record = records
            .iter()
            .find(|r| !r.success && r.attempts == 1)
            .unwrap();
        assert_eq!(sent["deliveryId"], record.delivery_id);
        assert_ne!(record.delivery_id, new.delivery_id);
        assert_eq!(record.url, url);
        assert_eq!(record.attempts, 1);
        assert!(!record.success);
        assert!(record.error.contains("outcome unknown"), "{}", record.error);
        assert_eq!(d.inner.sema.available_permits(), MAX_CONCURRENT_DELIVERIES);
        let (next, rows) = db.load_webhook_history(10).await.unwrap();
        assert!(next > generation);
        assert_eq!(rows.len(), 3);
        for (row, entry) in rows.iter().zip(&records) {
            assert_eq!(row.delivery_id, entry.delivery_id);
            assert_eq!(row.url, entry.url);
            assert_eq!(row.error, entry.error);
        }
        db.close().await;
    }

    #[tokio::test]
    async fn clear_splits_pending_overflow_without_cancelling_the_request() {
        use tokio::io::AsyncWriteExt as _;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let d = dispatcher();
        d.reload_endpoints(&format!(
            r#"[{{"id":"q","url":"http://{}/hook","allowHttp":true,"events":["task.completed"]}}]"#,
            listener.local_addr().unwrap()
        ));
        assert_eq!(d.emit_sample(), 1);
        let (mut stream, sent) =
            tokio::time::timeout(Duration::from_secs(2), receive_post(&listener))
                .await
                .unwrap();
        for _ in 0..MAX_QUEUED_JOBS_PER_ENDPOINT + 2 {
            assert_eq!(d.emit_sample(), 1);
        }
        d.clear_deliveries().await.unwrap();
        for _ in 0..3 {
            assert_eq!(d.emit_sample(), 1);
        }
        d.reload_endpoints("[]");
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let records = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if d.inner.log.lock().unwrap().len() == MAX_QUEUED_JOBS_PER_ENDPOINT + 2 {
                    break d.deliveries();
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let claimed = records.iter().find(|r| r.success).unwrap();
        assert_eq!(sent["deliveryId"], claimed.delivery_id);
        let summary = records
            .iter()
            .find(|r| r.error.starts_with("dropped"))
            .unwrap();
        assert!(summary.error.starts_with("dropped 3 "), "{}", summary.error);
        assert_eq!(records.iter().map(|r| r.attempts).sum::<i32>(), 1);
    }

    #[tokio::test]
    async fn claimed_request_finishes_but_queued_event_cannot_cross_recreation() {
        use tokio::io::AsyncWriteExt as _;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let d = dispatcher();
        let json = format!(
            r#"[{{"id":"same","url":"http://{}/hook","allowHttp":true,"events":["task.completed"]}}]"#,
            listener.local_addr().unwrap()
        );
        d.reload_endpoints(&json);
        assert_eq!(d.emit_sample(), 1);
        let (mut stream, sent) =
            tokio::time::timeout(Duration::from_secs(2), receive_post(&listener))
                .await
                .unwrap();
        assert_eq!(d.emit_sample(), 1);
        d.reload_endpoints("[]");
        d.reload_endpoints(&json);
        assert_eq!(d.emit(sample_event()), 1);
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let (records, successor) = tokio::time::timeout(Duration::from_secs(2), async {
            let (mut stream, successor) = receive_post(&listener).await;
            assert_eq!(successor["task"]["id"], "t1");
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
            while d.inner.log.lock().unwrap().len() < 3 {
                tokio::task::yield_now().await;
            }
            (d.deliveries(), successor)
        })
        .await
        .unwrap();
        assert_ne!(sent["deliveryId"], successor["deliveryId"]);
        for body in [sent, successor] {
            let claimed = records
                .iter()
                .find(|r| body["deliveryId"] == r.delivery_id)
                .unwrap();
            assert!(claimed.success);
            assert_eq!(claimed.attempts, 1);
        }
        let cancelled = records.iter().find(|r| !r.success).unwrap();
        assert_eq!(cancelled.attempts, 0);
        assert_eq!(cancelled.error, CANCELLED);
        assert!(
            records
                .iter()
                .filter(|r| r.success)
                .all(|r| r.delivery_id != cancelled.delivery_id)
        );
        assert_eq!(d.inner.sema.available_permits(), MAX_CONCURRENT_DELIVERIES);
    }

    /// 退避期间端点被删除：下一次尝试前复查，不再发请求，记录里写明取消原因。
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn removed_endpoint_cancels_pending_retry() -> Result<(), String> {
        let server = spawn_mock("HTTP/1.1 503 Service Unavailable");
        let d = dispatcher();
        d.reload_endpoints(&format!(
            r#"[{{"id":"gone","name":"mock","url":"http://{}/h","enabled":true,"allowHttp":true,
                 "events":["task.completed"]}}]"#,
            server.addr
        ));
        d.emit(WebhookEvent::task(
            WebhookEventKind::TaskCompleted,
            WebhookTask::default(),
            "main".to_string(),
            "Main".to_string(),
        ));
        for _ in 0..100 {
            if server.hits.load(Ordering::SeqCst) >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        d.reload_endpoints("[]");
        for _ in 0..250 {
            if !d.deliveries().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
        let log = d.deliveries();
        let record = log.first().ok_or("no delivery record")?;
        assert_eq!(
            server.hits.load(Ordering::SeqCst),
            1,
            "no request after removal"
        );
        assert_eq!(record.attempts, 1);
        assert!(!record.success);
        assert!(
            record.error.contains("removed or disabled"),
            "error: {}",
            record.error
        );
        Ok(())
    }

    #[test]
    fn bad_config_json_keeps_previous_endpoints() {
        let d = dispatcher();
        d.reload_endpoints(r#"[{"id":"a","url":"https://x.dev/h","enabled":true}]"#);
        assert_eq!(d.endpoints().len(), 1);
        d.reload_endpoints("{ not json");
        assert_eq!(d.endpoints().len(), 1, "parse failure must not wipe config");
        d.reload_endpoints("[]");
        assert!(d.endpoints().is_empty());
    }

    #[test]
    fn malformed_fields_fall_back_and_non_object_entries_are_skipped() {
        let d = dispatcher();
        d.reload_endpoints(
            r#"[
                {"id":"a","url":"https://x.dev/h","enabled":"yes","allowHttp":1,
                 "events":["task.completed",7],"headers":{"X-Ok":"1","X-Bad":2},"queueId":null},
                "junk",
                {"id":"b","url":"https://y.dev/h","enabled":false,"events":"task.failed"}
            ]"#,
        );
        let list = d.endpoints();
        assert_eq!(
            list.len(),
            2,
            "one bad field must not drop the whole endpoint"
        );
        assert!(
            list[0].enabled,
            "non-bool enabled falls back to the default (on)"
        );
        assert!(!list[0].allow_http);
        assert_eq!(list[0].events, ["task.completed"]);
        assert_eq!(list[0].headers.len(), 1);
        assert!(list[0].queue_id.is_empty());
        assert!(!list[1].enabled);
        assert!(list[1].events.is_empty());
    }

    #[tokio::test]
    async fn delivery_log_is_capped_and_newest_first() {
        let d = dispatcher();
        for i in 0..(MAX_DELIVERY_LOG + 10) {
            d.inner.push_log(log_record(i)).await;
        }
        let log = d.deliveries();
        assert_eq!(log.len(), MAX_DELIVERY_LOG);
        assert_eq!(log[0].delivery_id, (MAX_DELIVERY_LOG + 9).to_string());
    }

    #[test]
    fn custom_preset_emits_versioned_envelope() {
        let d = dispatcher();
        let envelope = d
            .inner
            .envelope(&WebhookEvent::sample(), "did-1", "2026-07-17T12:34:56Z");
        let parsed: serde_json::Value = serde_json::from_str(&envelope).unwrap();
        assert_eq!(parsed["schemaVersion"], 1);
        assert_eq!(parsed["event"], "task.completed");
        assert_eq!(parsed["deliveryId"], "did-1");
        assert_eq!(
            parsed["task"]["fileName"],
            "ubuntu-24.04.2-desktop-amd64.iso"
        );
        assert_eq!(parsed["task"]["totalBytes"], 6_442_450_944i64);
        assert_eq!(parsed["queue"]["id"], "main");
    }

    #[test]
    fn queue_drained_envelope_has_no_task() {
        let d = dispatcher();
        let event = WebhookEvent::queue_drained("anime".to_string(), "Anime".to_string());
        let envelope = d.inner.envelope(&event, "did-2", "2026-07-17T12:34:56Z");
        let parsed: serde_json::Value = serde_json::from_str(&envelope).unwrap();
        assert!(parsed.get("task").is_none());
        assert_eq!(parsed["queue"]["name"], "Anime");
    }

    #[test]
    fn queue_started_envelope_has_no_task_and_summary_names_queue() {
        let d = dispatcher();
        let event = WebhookEvent::queue_started("anime".to_string(), "Anime".to_string());
        assert_eq!(event.kind.wire(), "queue.started");
        assert!(event.task.is_none());
        let envelope = d.inner.envelope(&event, "did-3", "2026-07-17T12:34:56Z");
        let parsed: serde_json::Value = serde_json::from_str(&envelope).unwrap();
        assert_eq!(parsed["event"], "queue.started");
        assert!(parsed.get("task").is_none());
        assert_eq!(parsed["queue"]["name"], "Anime");
        assert!(event_summary(&event).contains("Anime"));
        assert_ne!(
            event_summary(&event),
            event_summary(&WebhookEvent::queue_drained(
                "anime".to_string(),
                "Anime".to_string()
            ))
        );
    }

    #[test]
    fn preset_catalog_covers_every_preset() {
        let catalog = preset_catalog();
        assert_eq!(catalog.len(), Preset::ALL.len());
        assert!(catalog.iter().any(|p| p.id == "ntfy"));
        assert!(
            catalog
                .iter()
                .find(|p| p.id == "custom")
                .is_some_and(|p| p.default_template.is_empty())
        );
    }

    #[test]
    fn event_wire_names_round_trip() {
        for kind in WebhookEventKind::ALL {
            assert_eq!(WebhookEventKind::from_wire(kind.wire()), Some(kind));
        }
        assert_eq!(WebhookEventKind::from_wire("task.unknown"), None);
    }

    // ---- Server酱（Max / Server酱³ / Turbo）路由与校验 ----

    #[test]
    fn serverchan_sendkey_routes_max_sc3_and_turbo_with_case_preserved() {
        // Server酱 Max：保留大小写，去除首尾空白。
        assert_eq!(
            resolve_serverchan_sendkey("scx-12345-AbCdEfGhIjKlMnOpQrStUvWx").unwrap(),
            "https://12345.max.ft07.com/scx-12345-AbCdEfGhIjKlMnOpQrStUvWx.send"
        );
        assert_eq!(
            resolve_serverchan_sendkey("  scx-12345-AbCdEfGhIjKlMnOpQrStUvWx \t\n ").unwrap(),
            "https://12345.max.ft07.com/scx-12345-AbCdEfGhIjKlMnOpQrStUvWx.send"
        );
        // UID 边界：1 位与 20 位数字均有效，token 允许含连字符。
        assert_eq!(
            resolve_serverchan_sendkey("scx-1-a").unwrap(),
            "https://1.max.ft07.com/scx-1-a.send"
        );
        assert_eq!(
            resolve_serverchan_sendkey("scx-12345678901234567890-AbCd-EfGh").unwrap(),
            "https://12345678901234567890.max.ft07.com/scx-12345678901234567890-AbCd-EfGh.send"
        );

        // Server酱³（sctp）。
        assert_eq!(
            resolve_serverchan_sendkey("sctp12345tAbCdEf").unwrap(),
            "https://12345.push.ft07.com/send/sctp12345tAbCdEf.send"
        );
        assert_eq!(
            resolve_serverchan_sendkey("  sctp12345tAbCdEf  ").unwrap(),
            "https://12345.push.ft07.com/send/sctp12345tAbCdEf.send"
        );

        // Server酱 Turbo（SCT...）；前缀严格区分大小写（SCX- 不走 Max，不改写大小写）。
        assert_eq!(
            resolve_serverchan_sendkey("SCT12345TAbCdEf").unwrap(),
            "https://sctapi.ftqq.com/SCT12345TAbCdEf.send"
        );
        assert_eq!(
            resolve_serverchan_sendkey(" SCX-12345-AbCdEf ").unwrap(),
            "https://sctapi.ftqq.com/SCX-12345-AbCdEf.send"
        );
    }

    #[test]
    fn serverchan_sendkey_rejects_invalid_max_and_sc3_without_fallback_or_leak() {
        for bad in [
            "scx-0-abc",
            "scx-01-abc",
            "scx-abc-def",
            "scx-1-",
            "scx-1",
            "scx-123456789012345678901-abc",
            "scx-12345-has space",
            "sctpabc",
            "sctp12345",
            "sctptAbCdEf",
            "sctp12345t has space",
            "",
            "   ",
        ] {
            let err = resolve_serverchan_sendkey(bad).unwrap_err();
            if !bad.trim().is_empty() {
                assert!(
                    !err.contains(bad.trim()),
                    "error message must not echo raw SendKey: {err}"
                );
            }
            assert!(
                !err.contains("sctapi.ftqq.com"),
                "invalid key must not fall back to Turbo: {err}"
            );
        }
    }

    #[test]
    fn serverchan_endpoint_handles_raw_keys_and_urls() {
        // 裸 SendKey。
        assert_eq!(
            serverchan_endpoint("scx-12345-AbCdEfGhIjKlMnOpQrStUvWx", false).unwrap(),
            "https://12345.max.ft07.com/scx-12345-AbCdEfGhIjKlMnOpQrStUvWx.send"
        );
        assert_eq!(
            serverchan_endpoint("sctp12345tAbCdEf", false).unwrap(),
            "https://12345.push.ft07.com/send/sctp12345tAbCdEf.send"
        );
        assert_eq!(
            serverchan_endpoint("SCT12345TAbCdEf", false).unwrap(),
            "https://sctapi.ftqq.com/SCT12345TAbCdEf.send"
        );

        // 完整 URL：原生 Max / SC3 / Turbo 均合法。
        assert_eq!(
            serverchan_endpoint(
                "https://12345.max.ft07.com/scx-12345-AbCdEfGhIjKlMnOpQrStUvWx.send",
                false
            )
            .unwrap(),
            "https://12345.max.ft07.com/scx-12345-AbCdEfGhIjKlMnOpQrStUvWx.send"
        );
        assert_eq!(
            serverchan_endpoint(
                "https://12345.push.ft07.com/send/sctp12345tAbCdEf.send",
                false
            )
            .unwrap(),
            "https://12345.push.ft07.com/send/sctp12345tAbCdEf.send"
        );
        assert_eq!(
            serverchan_endpoint("https://sctapi.ftqq.com/SCT12345TAbCdEf.send", false).unwrap(),
            "https://sctapi.ftqq.com/SCT12345TAbCdEf.send"
        );

        // 把 scx- / sctp SendKey 误填进旧 Turbo URL 模板时自动纠正到正确端点（并保留 query）。
        assert_eq!(
            serverchan_endpoint(
                "https://sctapi.ftqq.com/scx-12345-AbCdEfGhIjKlMnOpQrStUvWx.send",
                false
            )
            .unwrap(),
            "https://12345.max.ft07.com/scx-12345-AbCdEfGhIjKlMnOpQrStUvWx.send"
        );
        assert_eq!(
            serverchan_endpoint(
                "https://sctapi.ftqq.com/scx-12345-AbCdEfGhIjKlMnOpQrStUvWx.send?short=done",
                false
            )
            .unwrap(),
            "https://12345.max.ft07.com/scx-12345-AbCdEfGhIjKlMnOpQrStUvWx.send?short=done"
        );
        assert_eq!(
            serverchan_endpoint("https://sctapi.ftqq.com/sctp12345tAbCdEf.send", false).unwrap(),
            "https://12345.push.ft07.com/send/sctp12345tAbCdEf.send"
        );

        // URL 内嵌非法 Max / SC3 SendKey 必须明确拒绝且不泄漏 key。
        for bad_url in [
            "https://sctapi.ftqq.com/scx-0-abc.send",
            "https://12345.max.ft07.com/scx-abc-def.send",
            "https://12345.max.ft07.com/scx-1-.send",
            "https://12345.max.ft07.com/scx-1.send",
            "https://sctapi.ftqq.com/sctpabc.send",
        ] {
            let err = serverchan_endpoint(bad_url, false).unwrap_err();
            assert!(!err.contains("scx-") && !err.contains("sctp"), "{err}");
            assert!(
                !err.contains("ft07.com") && !err.contains("ftqq.com"),
                "{err}"
            );
        }

        // validate_endpoint 仅在 ServerChan 预设下接受裸 SendKey，非 ServerChan 预设不受影响。
        let sc_spec = EndpointSpec {
            preset: "serverchan".to_string(),
            url: "scx-12345-AbCdEfGhIjKlMnOpQrStUvWx".to_string(),
            ..Default::default()
        };
        assert!(validate_endpoint(&sc_spec).is_ok());

        let custom_spec = EndpointSpec {
            preset: "custom".to_string(),
            url: "scx-12345-AbCdEfGhIjKlMnOpQrStUvWx".to_string(),
            ..Default::default()
        };
        assert!(validate_endpoint(&custom_spec).is_err());

        // 非法非 URL 文本仍然被拒绝。
        let bad_text = EndpointSpec {
            preset: "serverchan".to_string(),
            url: "not a url".to_string(),
            ..Default::default()
        };
        assert!(validate_endpoint(&bad_text).is_err());
    }

    #[test]
    fn serverchan_business_error_checks_code_and_message() {
        assert_eq!(
            Preset::ServerChan.business_error(r#"{"code":0,"message":"","data":{}}"#),
            None
        );
        assert_eq!(
            Preset::ServerChan
                .business_error(r#"{"code":40001,"message":"invalid sendkey"}"#)
                .as_deref(),
            Some("Server酱 error 40001: invalid sendkey")
        );
        assert_eq!(Preset::ServerChan.business_error("ok"), None);
    }

    #[tokio::test]
    async fn serverchan_invalid_max_key_fails_before_network_without_leaking_key() {
        let d = dispatcher();
        for bad in ["scx-0-abc", "scx-abc-def", "scx-1-", "scx-1"] {
            let record = d
                .test_endpoint(EndpointSpec {
                    id: "sc-bad".to_string(),
                    preset: "serverchan".to_string(),
                    url: bad.to_string(),
                    ..Default::default()
                })
                .await;
            assert!(!record.success, "{bad} must fail");
            assert_eq!(record.attempts, 0, "{bad} must not hit the network");
            assert!(
                !record.error.contains(bad),
                "error must not leak key {bad}: {}",
                record.error
            );
            assert!(
                !record.url.contains(bad) && !record.url.contains("sctapi.ftqq.com"),
                "url must not leak key or fall back: {}",
                record.url
            );
        }
    }

    /// 自定义 / 反代地址在 Server酱预设下原样投递（SendKey 大小写不变），载荷为 JSON。
    #[tokio::test]
    async fn serverchan_reverse_proxy_url_is_posted_verbatim_with_json_payload() {
        let server = spawn_mock_body(
            "HTTP/1.1 200 OK",
            r#"{"code":0,"message":"","data":{"pushid":"42"}}"#,
        );
        let url = format!(
            "http://{}/scx-12345-AbCdEfGhIjKlMnOpQrStUvWx.send",
            server.addr
        );
        let record = dispatcher()
            .test_endpoint(EndpointSpec {
                id: "sc-proxy".to_string(),
                preset: "serverchan".to_string(),
                url: url.clone(),
                allow_http: true,
                ..Default::default()
            })
            .await;

        assert!(record.success, "delivery error: {}", record.error);
        assert_eq!(record.attempts, 1);
        assert_eq!(server.hits.load(Ordering::SeqCst), 1);
        assert_eq!(record.url, url);
        assert!(
            record
                .request_headers
                .contains("Content-Type: application/json"),
            "{}",
            record.request_headers
        );
        let payload: serde_json::Value =
            serde_json::from_str(&record.request_body).expect("json body");
        assert_eq!(payload["title"], "Download completed");
        assert!(
            payload["desp"]
                .as_str()
                .unwrap_or_default()
                .contains("ubuntu-24.04.2-desktop-amd64.iso"),
            "unexpected desp: {payload}"
        );
    }

    #[tokio::test]
    async fn serverchan_http_200_business_error_is_recorded_and_not_retried() {
        let server = spawn_mock_body(
            "HTTP/1.1 200 OK",
            r#"{"code":40001,"message":"invalid sendkey"}"#,
        );
        let d = dispatcher();
        let (_, record) = d
            .inner
            .deliver(
                &EndpointSpec {
                    id: "sc-biz-err".to_string(),
                    preset: "serverchan".to_string(),
                    url: format!(
                        "http://{}/scx-12345-AbCdEfGhIjKlMnOpQrStUvWx.send",
                        server.addr
                    ),
                    allow_http: true,
                    ..Default::default()
                },
                &WebhookEvent::sample(),
                MAX_ATTEMPTS,
            )
            .await;
        assert!(!record.success);
        assert_eq!(record.status_code, 200);
        assert_eq!(record.attempts, 1, "business errors must not be retried");
        assert_eq!(server.hits.load(Ordering::SeqCst), 1);
        assert!(record.error.contains("40001"), "{}", record.error);
        assert!(record.error.contains("invalid sendkey"), "{}", record.error);
    }
}
