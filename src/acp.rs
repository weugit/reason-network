//! `reason-network acp`: Agent Client Protocol (ACP v1) stdio server routing turns to agents on Reason Network.
//!
//! Exposes online Reason Network sessions dynamically as ACP `model` config options so ACP hosts (T3 Code, Zed,
//! DeepSeek Harness, Orca, OpenHands) can message and delegate to any reachable peer without hardcoding cloud vendors.

use crate::{client::Link, git, paths, proto::*, render, util, util::NoWindow};
use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    fmt::Write as _,
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    process::Command,
    sync::{Mutex, Notify, mpsc},
    task::JoinSet,
};
use ulid::Ulid;

const PROTOCOL_VERSION: u64 = 1;
const AUTH_METHOD_ID: &str = "reason-network-setup";
const AUTO_TARGET: &str = "auto";
const CURSOR_MODEL_CONFIG_ID: &str = "cursor_model";
const CURSOR_MODELS_CACHE_ENV: &str = "RN_CURSOR_MODELS_CACHE";
const MAX_MODEL_OPTIONS: usize = 64;
const CHATGPT_MODEL_CONFIG_ID: &str = "chatgpt_model";
const CHATGPT_EFFORT_CONFIG_ID: &str = "chatgpt_effort";
const CHATGPT_EFFORTS: [(&str, &str); 5] =
    [("default", "Default"), ("low", "Low"), ("medium", "Medium"), ("high", "High"), ("xhigh", "Extra High (xhigh)")];
const DEFAULT_WAIT_SECS: u64 = 300;
const INBOX_CHUNK_SECS: u64 = 15;
const DEFAULT_WAKEUP_COOLDOWN_SECS: u64 = 60;
const WAKEUP_TIMEOUT_SECS: u64 = 20;
const MAX_FRAME_BYTES: u64 = 4 * 1024 * 1024;

const ERR_PARSE: i64 = -32700;
const ERR_INVALID_REQUEST: i64 = -32600;
const ERR_METHOD_NOT_FOUND: i64 = -32601;
const ERR_INVALID_PARAMS: i64 = -32602;
const ERR_INTERNAL: i64 = -32603;
const ERR_AUTH_REQUIRED: i64 = -32000;
const ERR_RESOURCE_NOT_FOUND: i64 = -32002;

#[derive(Default)]
pub struct AcpCliOptions {
    pub target: Option<String>,
    pub wait: Option<u64>,
    pub wakeup_cmd: Option<String>,
    pub wakeup_targets: Option<String>,
    pub wakeup_cooldown_secs: Option<u64>,
}

#[derive(Clone)]
pub struct AcpConfig {
    pub default_target: String,
    pub wait_secs: u64,
    pub inbox_chunk_secs: u64,
    pub wakeup_cmd: Option<String>,
    pub wakeup_targets: Vec<String>,
    pub wakeup_cooldown_secs: u64,
    pub wakeup_timeout_secs: u64,
    pub cursor_models_cache: Option<PathBuf>,
}

impl AcpConfig {
    pub fn resolve(opts: AcpCliOptions) -> Self {
        let default_target = opts
            .target
            .or_else(|| paths::env_var("ACP_TARGET").ok())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| AUTO_TARGET.to_string());
        let wait_secs = opts
            .wait
            .or_else(|| paths::env_var("ACP_WAIT_SECS").ok().and_then(|s| s.trim().parse::<u64>().ok()))
            .unwrap_or(DEFAULT_WAIT_SECS);
        let wakeup_cmd = opts
            .wakeup_cmd
            .or_else(|| paths::env_var("ACP_WAKEUP_CMD").ok())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let wakeup_targets = opts
            .wakeup_targets
            .or_else(|| paths::env_var("ACP_WAKEUP_TARGETS").ok())
            .map(|s| parse_wakeup_targets(&s))
            .unwrap_or_default();
        let wakeup_cooldown_secs = opts
            .wakeup_cooldown_secs
            .or_else(|| paths::env_var("ACP_WAKEUP_COOLDOWN_SECS").ok().and_then(|s| s.trim().parse::<u64>().ok()))
            .unwrap_or(DEFAULT_WAKEUP_COOLDOWN_SECS);
        Self {
            default_target,
            wait_secs,
            inbox_chunk_secs: INBOX_CHUNK_SECS,
            wakeup_cmd,
            wakeup_targets,
            wakeup_cooldown_secs,
            wakeup_timeout_secs: WAKEUP_TIMEOUT_SECS,
            cursor_models_cache: None,
        }
    }
}

pub async fn run(opts: AcpCliOptions) -> Result<()> {
    let config = AcpConfig::resolve(opts);
    let backend = Backend::live();
    serve(tokio::io::stdin(), tokio::io::stdout(), backend, config).await
}

#[derive(Clone)]
enum Backend {
    Live(Arc<Link>),
    #[cfg(test)]
    Fake(Arc<tests::FakeBackend>),
}

impl Backend {
    fn live() -> Self {
        Self::Live(Link::new(None))
    }

    async fn team(&self) -> Result<TeamInfo> {
        match self {
            Self::Live(link) => link.call(Request::Team).await,
            #[cfg(test)]
            Self::Fake(fake) => fake.team().await,
        }
    }

    async fn who(&self, me: Option<String>) -> Result<Directory> {
        match self {
            Self::Live(link) => link.call(Request::Who { me, filter: None, all: false }).await,
            #[cfg(test)]
            Self::Fake(fake) => fake.who(me).await,
        }
    }

    fn new_session_link(&self) -> SessionLink {
        match self {
            // One daemon connection per ACP session keeps concurrent sessions isolated even against older daemons.
            Self::Live(_) => SessionLink::Live(Link::new(None)),
            #[cfg(test)]
            Self::Fake(fake) => SessionLink::Fake(fake.clone()),
        }
    }

    fn lookup_repo(&self, cwd: &str) -> Option<String> {
        match self {
            Self::Live(_) => git::lookup(cwd).repo,
            #[cfg(test)]
            Self::Fake(fake) => fake.lookup_repo(cwd),
        }
    }
}

#[derive(Clone)]
enum SessionLink {
    Live(Arc<Link>),
    #[cfg(test)]
    Fake(Arc<tests::FakeBackend>),
}

impl SessionLink {
    async fn register(&self, session: SessionReg) -> Result<Registered> {
        match self {
            Self::Live(link) => link.register(session).await,
            #[cfg(test)]
            Self::Fake(fake) => fake.register(session).await,
        }
    }

    async fn set_doing(&self, key: &str, doing: Option<String>) -> Result<()> {
        match self {
            Self::Live(link) => {
                let req = Request::SetStatus { key: key.to_string(), doing, name: None, reclaim: false };
                let _: Value = link.call(req).await?;
                Ok(())
            }
            #[cfg(test)]
            Self::Fake(fake) => fake.set_doing(key, doing).await,
        }
    }

    async fn send(&self, req: Request) -> Result<SendResult> {
        match self {
            Self::Live(link) => link.call(req).await,
            #[cfg(test)]
            Self::Fake(fake) => fake.send(req).await,
        }
    }

    async fn inbox(&self, key: &str, wait_secs: u64) -> Result<Inbox> {
        match self {
            Self::Live(link) => link.call(Request::Inbox { key: key.to_string(), wait_secs, peek: true }).await,
            #[cfg(test)]
            Self::Fake(fake) => fake.inbox(key, wait_secs).await,
        }
    }

    async fn delivered(&self, key: &str, ids: Vec<String>) -> Result<()> {
        match self {
            Self::Live(link) => {
                let _: Value = link.call(Request::Delivered { key: key.to_string(), ids }).await?;
                Ok(())
            }
            #[cfg(test)]
            Self::Fake(fake) => fake.delivered(key, ids).await,
        }
    }

    async fn stop_waiting(&self, key: &str) -> Result<()> {
        match self {
            Self::Live(link) => {
                let _: Value = link.call(Request::StopWaiting { key: key.to_string() }).await?;
                Ok(())
            }
            #[cfg(test)]
            Self::Fake(fake) => fake.stop_waiting(key).await,
        }
    }
}

#[derive(Debug)]
struct RpcError {
    code: i64,
    message: String,
    data: Option<Value>,
}

impl RpcError {
    fn invalid_params(msg: impl Into<String>) -> Self {
        Self { code: ERR_INVALID_PARAMS, message: msg.into(), data: None }
    }

    fn auth_required(msg: impl Into<String>) -> Self {
        Self { code: ERR_AUTH_REQUIRED, message: "Authentication required".into(), data: Some(json!(msg.into())) }
    }

    fn resource_not_found(session_id: &str) -> Self {
        Self {
            code: ERR_RESOURCE_NOT_FOUND,
            message: format!("Resource not found: {session_id}"),
            data: Some(json!({ "sessionId": session_id })),
        }
    }

    fn method_not_found(method: &str) -> Self {
        Self { code: ERR_METHOD_NOT_FOUND, message: format!("Method not found: {method}"), data: None }
    }

    fn internal(msg: impl Into<String>) -> Self {
        Self { code: ERR_INTERNAL, message: msg.into(), data: None }
    }

    fn to_json(&self) -> Value {
        let mut obj = json!({ "code": self.code, "message": self.message });
        if let Some(data) = &self.data {
            obj["data"] = data.clone();
        }
        obj
    }
}

#[derive(Deserialize)]
struct RpcMessage {
    #[serde(default)]
    id: Option<Value>,
    #[serde(default)]
    method: Option<String>,
    #[serde(default)]
    params: Value,
}

#[derive(Clone)]
enum HistoryItem {
    User(String),
    Agent(String),
}

#[derive(Clone)]
struct ModelSettings {
    cursor_model: String,
    chatgpt_model: String,
    chatgpt_effort: String,
}

impl Default for ModelSettings {
    fn default() -> Self {
        Self { cursor_model: AUTO_TARGET.into(), chatgpt_model: AUTO_TARGET.into(), chatgpt_effort: "default".into() }
    }
}

impl ModelSettings {
    fn prompt_body(&self, target: &str, body: &str) -> String {
        if !is_chatgpt_cf_target(target) {
            return apply_cursor_model_directive(target, &self.cursor_model, body);
        }
        if (self.chatgpt_model == AUTO_TARGET && self.chatgpt_effort == "default") || body.trim_start().starts_with('/')
        {
            return body.to_string();
        }
        let offset = find_t3_user_message_offset(body, true).unwrap_or(0);
        let (prefix, tail) = body.split_at(offset);
        let user = tail.split_once("</user_request>").map_or(tail, |(text, _)| text).trim();
        if user.is_empty() || user.starts_with('/') || user.contains("[CLOUD-TASK-SPEC") {
            return body.to_string();
        }
        format!("{prefix}[CLOUD-TASK-SPEC model={} effort={}]\n{tail}", self.chatgpt_model, self.chatgpt_effort)
    }
}

struct AcpSession {
    session_id: String,
    key: String,
    address: String,
    cwd: String,
    repo: Option<String>,
    target: String,
    models: ModelSettings,
    title: Option<String>,
    updated_at: String,
    closed: bool,
    last_reply_id: Option<String>,
    last_target: Option<String>,
    history: Vec<HistoryItem>,
    link: SessionLink,
}

struct TurnCancel {
    cancelled: AtomicBool,
    notify: Notify,
}

impl TurnCancel {
    fn new() -> Self {
        Self { cancelled: AtomicBool::new(false), notify: Notify::new() }
    }

    fn cancel(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }

    async fn wait(&self) {
        let notified = self.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.is_cancelled() {
            return;
        }
        notified.await;
    }
}

struct ActiveTurn {
    cancel: Arc<TurnCancel>,
    key: String,
    link: SessionLink,
}

struct State {
    backend: Backend,
    config: AcpConfig,
    output: mpsc::UnboundedSender<String>,
    sessions: Mutex<HashMap<String, AcpSession>>,
    active_turns: Mutex<HashMap<String, ActiveTurn>>,
    wakeup_cooldowns: Mutex<HashMap<String, Instant>>,
}

impl State {
    fn emit_json(&self, value: &Value) {
        if let Ok(line) = serde_json::to_string(value) {
            let _ = self.output.send(line);
        }
    }

    fn emit_update(&self, session_id: &str, update: Value) {
        self.emit_json(&json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": session_id,
                "update": update,
            },
        }));
    }

    fn emit_thought(&self, session_id: &str, message_id: &str, text: &str) {
        if text.is_empty() {
            return;
        }
        self.emit_update(
            session_id,
            json!({
                "sessionUpdate": "agent_thought_chunk",
                "messageId": message_id,
                "content": { "type": "text", "text": text },
            }),
        );
    }

    fn emit_message(&self, session_id: &str, message_id: &str, text: &str) {
        if text.is_empty() {
            return;
        }
        self.emit_update(
            session_id,
            json!({
                "sessionUpdate": "agent_message_chunk",
                "messageId": message_id,
                "content": { "type": "text", "text": text },
            }),
        );
    }

    fn emit_user_chunk(&self, session_id: &str, text: &str) {
        if text.is_empty() {
            return;
        }
        self.emit_update(
            session_id,
            json!({
                "sessionUpdate": "user_message_chunk",
                "content": { "type": "text", "text": text },
            }),
        );
    }

    fn emit_title(&self, session_id: &str, title: &str, updated_at: &str) {
        self.emit_update(
            session_id,
            json!({
                "sessionUpdate": "session_info_update",
                "title": title,
                "updatedAt": updated_at,
            }),
        );
    }

    async fn check_team_ready(&self) -> std::result::Result<TeamInfo, RpcError> {
        self.backend.team().await.map_err(|e| {
            RpcError::auth_required(format!(
                "Reason Network is not joined to a team yet ({e:#}). Run Sign in or `reason-network` to join."
            ))
        })
    }

    async fn cancel_turn(&self, session_id: &str) {
        let active = {
            let turns = self.active_turns.lock().await;
            turns.get(session_id).map(|t| (t.cancel.clone(), t.key.clone(), t.link.clone()))
        };
        if let Some((cancel, key, link)) = active {
            cancel.cancel();
            let _ = link.stop_waiting(&key).await;
        }
    }
}

async fn serve<R, W>(reader: R, mut writer: W, backend: Backend, config: AcpConfig) -> Result<()>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    let (output, mut lines) = mpsc::unbounded_channel::<String>();
    let writer_task = tokio::spawn(async move {
        while let Some(mut line) = lines.recv().await {
            line.push('\n');
            writer.write_all(line.as_bytes()).await?;
            writer.flush().await?;
        }
        anyhow::Ok(())
    });

    let state = Arc::new(State {
        backend,
        config,
        output,
        sessions: Mutex::new(HashMap::new()),
        active_turns: Mutex::new(HashMap::new()),
        wakeup_cooldowns: Mutex::new(HashMap::new()),
    });

    let mut input = BufReader::new(reader);
    let mut tasks = JoinSet::new();
    loop {
        let mut line = String::new();
        let read = (&mut input).take(MAX_FRAME_BYTES + 1).read_line(&mut line).await?;
        if read == 0 {
            break;
        }
        if read as u64 > MAX_FRAME_BYTES {
            bail!("ACP frame exceeds {MAX_FRAME_BYTES} bytes");
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let msg: RpcMessage = match serde_json::from_str(trimmed) {
            Ok(msg) => msg,
            Err(err) => {
                state.emit_json(&json!({
                    "jsonrpc": "2.0",
                    "id": Value::Null,
                    "error": { "code": ERR_PARSE, "message": format!("Parse error: {err}") },
                }));
                continue;
            }
        };

        let Some(method) = msg.method else {
            if let Some(id) = msg.id {
                state.emit_json(&json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "error": { "code": ERR_INVALID_REQUEST, "message": "Missing method field" },
                }));
            }
            continue;
        };

        // Notifications carry no id. Handle `session/cancel` promptly without waiting on in-flight requests.
        let Some(id) = msg.id else {
            if method == "session/cancel"
                && let Some(session_id) = msg.params.get("sessionId").and_then(Value::as_str)
            {
                let state = state.clone();
                let session_id = session_id.to_string();
                tasks.spawn(async move {
                    state.cancel_turn(&session_id).await;
                });
            }
            while tasks.try_join_next().is_some() {}
            continue;
        };

        let state_ref = state.clone();
        let params = msg.params;
        tasks.spawn(async move {
            let reply = match handle_request(&state_ref, &method, params).await {
                Ok(result) => json!({ "jsonrpc": "2.0", "id": id, "result": result }),
                Err(err) => json!({ "jsonrpc": "2.0", "id": id, "error": err.to_json() }),
            };
            state_ref.emit_json(&reply);
        });
        while tasks.try_join_next().is_some() {}
    }

    // Cancel any active turns so daemon inbox waiters exit promptly.
    let active_ids: Vec<String> = state.active_turns.lock().await.keys().cloned().collect();
    for sid in active_ids {
        state.cancel_turn(&sid).await;
    }
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
    drop(state);
    writer_task.await??;
    Ok(())
}

async fn handle_request(state: &Arc<State>, method: &str, params: Value) -> std::result::Result<Value, RpcError> {
    match method {
        "initialize" => Ok(handle_initialize(&params)),
        "authenticate" => handle_authenticate(state, &params).await,
        "logout" => Ok(json!({})),
        "session/new" => handle_session_new(state, &params).await,
        "session/list" => handle_session_list(state, &params).await,
        "session/load" => handle_session_load(state, &params).await,
        "session/resume" => handle_session_resume(state, &params).await,
        "session/close" => handle_session_close(state, &params).await,
        "session/delete" => handle_session_delete(state, &params).await,
        "session/set_config_option" => handle_session_set_config(state, &params).await,
        "session/prompt" => handle_session_prompt(state, &params).await,
        _ => Err(RpcError::method_not_found(method)),
    }
}

fn handle_initialize(params: &Value) -> Value {
    let requested = params.get("protocolVersion").and_then(Value::as_u64).unwrap_or(PROTOCOL_VERSION);
    let negotiated = requested.min(PROTOCOL_VERSION);
    json!({
        "protocolVersion": negotiated,
        "agentInfo": {
            "name": crate::AGENT_NAME,
            "title": "Reason Network",
            "version": "0.12.18-acp.8",
        },
        "authMethods": [
            {
                "type": "terminal",
                "id": AUTH_METHOD_ID,
                "name": "Join or sign in to Reason Network",
                "description": "Runs Reason Network onboarding in a terminal so this machine joins a team.",
                "args": [],
            }
        ],
        "agentCapabilities": {
            "loadSession": true,
            "auth": {
                "logout": {},
            },
            "promptCapabilities": {
                "embeddedContext": true,
                "image": false,
                "audio": false,
            },
            "sessionCapabilities": {
                "list": {},
                "delete": {},
                "resume": {},
            },
        },
    })
}

async fn handle_authenticate(state: &Arc<State>, params: &Value) -> std::result::Result<Value, RpcError> {
    let method_id = params.get("methodId").and_then(Value::as_str).unwrap_or_default();
    if method_id != AUTH_METHOD_ID {
        return Err(RpcError::invalid_params(format!("Unknown authentication method: {method_id}")));
    }
    state.check_team_ready().await?;
    Ok(json!({}))
}

async fn handle_session_new(state: &Arc<State>, params: &Value) -> std::result::Result<Value, RpcError> {
    state.check_team_ready().await?;
    let cwd = params
        .get("cwd")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| {
            std::env::current_dir().map(|p| p.display().to_string()).unwrap_or_else(|_| ".".to_string())
        });

    let ulid = Ulid::generate().to_string().to_lowercase();
    let suffix = &ulid[ulid.len().saturating_sub(6)..];
    let session_id = format!("rn-{}", &ulid[ulid.len().saturating_sub(12)..]);
    let key = format!("acp:{session_id}");
    let name = format!("t3-{suffix}");
    let repo = state.backend.lookup_repo(&cwd);
    let target = state.config.default_target.clone();
    let link = state.backend.new_session_link();
    let now = now_iso8601();

    let reg = link
        .register(SessionReg {
            key: key.clone(),
            agent: "acp".into(),
            cwd: cwd.clone(),
            agent_session_id: Some(session_id.clone()),
            pid: Some(std::process::id()),
            tier: Tier::Pull,
            name: Some(name),
            claude_dir: None,
        })
        .await
        .map_err(|err| RpcError::internal(format!("Failed to register ACP session: {err:#}")))?;

    let dir = state.backend.who(Some(key.clone())).await.ok();
    let cache_path = resolve_cursor_models_cache_path(state.config.cursor_models_cache.as_deref());
    let models = ModelSettings::default();
    let config_options = build_config_options(dir.as_ref(), repo.as_deref(), &target, &models, &cache_path);

    state.sessions.lock().await.insert(
        session_id.clone(),
        AcpSession {
            session_id: session_id.clone(),
            key,
            address: reg.address,
            cwd,
            repo,
            target,
            models,
            title: None,
            updated_at: now,
            closed: false,
            last_reply_id: None,
            last_target: None,
            history: Vec::new(),
            link,
        },
    );

    Ok(json!({
        "sessionId": session_id,
        "configOptions": config_options,
    }))
}

async fn handle_session_list(state: &Arc<State>, params: &Value) -> std::result::Result<Value, RpcError> {
    let filter_cwd = params.get("cwd").and_then(Value::as_str);
    let sessions = state.sessions.lock().await;
    let mut items: Vec<Value> = sessions
        .values()
        .filter(|s| !s.closed)
        .filter(|s| filter_cwd.is_none_or(|cwd| s.cwd == cwd))
        .map(|s| {
            let title = s.title.clone().unwrap_or_else(|| format!("Reason Network ({})", s.target));
            json!({
                "sessionId": s.session_id,
                "cwd": s.cwd,
                "title": title,
                "updatedAt": s.updated_at,
            })
        })
        .collect();
    items.sort_by(|a, b| {
        let ta = a.get("updatedAt").and_then(Value::as_str).unwrap_or_default();
        let tb = b.get("updatedAt").and_then(Value::as_str).unwrap_or_default();
        tb.cmp(ta)
    });
    Ok(json!({ "sessions": items }))
}

async fn handle_session_load(state: &Arc<State>, params: &Value) -> std::result::Result<Value, RpcError> {
    let session_id = required_session_id(params)?;
    let (key, repo, target, models, history) = {
        let sessions = state.sessions.lock().await;
        let s = sessions.get(&session_id).ok_or_else(|| RpcError::resource_not_found(&session_id))?;
        (s.key.clone(), s.repo.clone(), s.target.clone(), s.models.clone(), s.history.clone())
    };
    for item in history {
        match item {
            HistoryItem::User(text) => state.emit_user_chunk(&session_id, &text),
            HistoryItem::Agent(text) => {
                let msg_id = format!("replay-{}", Ulid::generate().to_string().to_lowercase());
                state.emit_message(&session_id, &msg_id, &text);
            }
        }
    }
    let dir = state.backend.who(Some(key)).await.ok();
    let cache_path = resolve_cursor_models_cache_path(state.config.cursor_models_cache.as_deref());
    let config_options = build_config_options(dir.as_ref(), repo.as_deref(), &target, &models, &cache_path);
    Ok(json!({ "configOptions": config_options }))
}

async fn handle_session_resume(state: &Arc<State>, params: &Value) -> std::result::Result<Value, RpcError> {
    let session_id = required_session_id(params)?;
    let (key, repo, target, models) = {
        let mut sessions = state.sessions.lock().await;
        let s = sessions.get_mut(&session_id).ok_or_else(|| RpcError::resource_not_found(&session_id))?;
        s.closed = false;
        s.updated_at = now_iso8601();
        (s.key.clone(), s.repo.clone(), s.target.clone(), s.models.clone())
    };
    let dir = state.backend.who(Some(key)).await.ok();
    let cache_path = resolve_cursor_models_cache_path(state.config.cursor_models_cache.as_deref());
    let config_options = build_config_options(dir.as_ref(), repo.as_deref(), &target, &models, &cache_path);
    Ok(json!({ "configOptions": config_options }))
}

async fn handle_session_close(state: &Arc<State>, params: &Value) -> std::result::Result<Value, RpcError> {
    let session_id = required_session_id(params)?;
    state.cancel_turn(&session_id).await;
    let mut sessions = state.sessions.lock().await;
    if let Some(s) = sessions.get_mut(&session_id) {
        s.closed = true;
        s.updated_at = now_iso8601();
    }
    Ok(json!({}))
}

async fn handle_session_delete(state: &Arc<State>, params: &Value) -> std::result::Result<Value, RpcError> {
    let session_id = required_session_id(params)?;
    state.cancel_turn(&session_id).await;
    state.sessions.lock().await.remove(&session_id);
    Ok(json!({}))
}

async fn handle_session_set_config(state: &Arc<State>, params: &Value) -> std::result::Result<Value, RpcError> {
    let session_id = required_session_id(params)?;
    let config_id = params.get("configId").and_then(Value::as_str).unwrap_or_default();
    let value = params.get("value").and_then(Value::as_str).map(str::trim);

    let (key, repo, target, models) = {
        let mut sessions = state.sessions.lock().await;
        let s = sessions.get_mut(&session_id).ok_or_else(|| RpcError::resource_not_found(&session_id))?;
        if config_id == "model" {
            let new_target = value
                .filter(|v| !v.is_empty())
                .ok_or_else(|| RpcError::invalid_params("Target model value must be a non-empty string."))?;
            if is_group(new_target) {
                return Err(RpcError::invalid_params(
                    "Pick a single agent session address or `auto`; group addresses are not allowed in ACP.",
                ));
            }
            if s.target != new_target {
                s.target = new_target.to_string();
                s.last_reply_id = None;
                s.last_target = None;
                s.updated_at = now_iso8601();
            }
        } else if config_id == CURSOR_MODEL_CONFIG_ID {
            let new_cursor_model = value
                .filter(|v| !v.is_empty())
                .ok_or_else(|| RpcError::invalid_params("Cursor model value must be a non-empty string."))?;
            if new_cursor_model.chars().any(char::is_whitespace) {
                return Err(RpcError::invalid_params("Cursor model value must not contain whitespace."));
            }
            if s.models.cursor_model != new_cursor_model {
                s.models.cursor_model = new_cursor_model.to_string();
                s.updated_at = now_iso8601();
            }
        } else if is_chatgpt_cf_target(&s.target) {
            match config_id {
                CHATGPT_MODEL_CONFIG_ID => {
                    let model = value
                        .filter(|v| valid_chatgpt_model(v))
                        .ok_or_else(|| RpcError::invalid_params("Invalid ChatGPT task model."))?;
                    s.models.chatgpt_model = model.to_string();
                    s.updated_at = now_iso8601();
                }
                CHATGPT_EFFORT_CONFIG_ID => {
                    let effort = value
                        .filter(|v| CHATGPT_EFFORTS.iter().any(|(id, _)| id == v))
                        .ok_or_else(|| RpcError::invalid_params("Invalid ChatGPT task effort."))?;
                    s.models.chatgpt_effort = effort.to_string();
                    s.updated_at = now_iso8601();
                }
                _ => {}
            }
        }
        (s.key.clone(), s.repo.clone(), s.target.clone(), s.models.clone())
    };

    let dir = state.backend.who(Some(key)).await.ok();
    let cache_path = resolve_cursor_models_cache_path(state.config.cursor_models_cache.as_deref());
    let config_options = build_config_options(dir.as_ref(), repo.as_deref(), &target, &models, &cache_path);
    Ok(json!({ "configOptions": config_options }))
}

struct TurnInput {
    session_id: String,
    key: String,
    from_address: String,
    repo: Option<String>,
    configured_target: String,
    models: ModelSettings,
    link: SessionLink,
    prev_reply: Option<String>,
    prev_target: Option<String>,
    has_title: bool,
    raw_prompt: String,
    cancel: Arc<TurnCancel>,
}

async fn handle_session_prompt(state: &Arc<State>, params: &Value) -> std::result::Result<Value, RpcError> {
    let session_id = required_session_id(params)?;
    let blocks = params.get("prompt").and_then(Value::as_array).map(Vec::as_slice).unwrap_or(&[]);
    let raw_prompt = extract_prompt_text(blocks);
    if raw_prompt.is_empty() {
        return Err(RpcError::invalid_params("Prompt text must not be empty."));
    }

    let cancel = Arc::new(TurnCancel::new());
    let input = {
        let sessions = state.sessions.lock().await;
        let s = sessions.get(&session_id).ok_or_else(|| RpcError::resource_not_found(&session_id))?;
        TurnInput {
            session_id: session_id.clone(),
            key: s.key.clone(),
            from_address: s.address.clone(),
            repo: s.repo.clone(),
            configured_target: s.target.clone(),
            models: s.models.clone(),
            link: s.link.clone(),
            prev_reply: s.last_reply_id.clone(),
            prev_target: s.last_target.clone(),
            has_title: s.title.is_some(),
            raw_prompt,
            cancel: cancel.clone(),
        }
    };

    {
        let mut turns = state.active_turns.lock().await;
        if turns.contains_key(&session_id) {
            return Err(RpcError::invalid_params("A turn is already running in this session."));
        }
        turns.insert(session_id.clone(), ActiveTurn { cancel, key: input.key.clone(), link: input.link.clone() });
    }

    let result = run_turn(state, input).await;
    state.active_turns.lock().await.remove(&session_id);
    result
}

async fn run_turn(state: &Arc<State>, input: TurnInput) -> std::result::Result<Value, RpcError> {
    let thought_id = format!("thought-{}", Ulid::generate().to_string().to_lowercase());
    let message_id = format!("msg-{}", Ulid::generate().to_string().to_lowercase());
    let idempotency_key = format!("acp-{}", Ulid::generate().to_string().to_lowercase());

    let dir = match state.backend.who(Some(input.key.clone())).await {
        Ok(dir) => Some(dir),
        Err(err) => {
            let note = format!("[reason-network] Could not read directory: {err:#}\n");
            state.emit_thought(&input.session_id, &thought_id, &note);
            None
        }
    };

    let (inline_target, body) = parse_inline_target(&input.raw_prompt, dir.as_ref());
    let requested_target = inline_target.unwrap_or_else(|| input.configured_target.clone());
    let resolved_target = if requested_target == AUTO_TARGET {
        let candidates = dir.as_ref().map(|d| rank_candidates(d, input.repo.as_deref())).unwrap_or_default();
        match candidates.first() {
            Some(best) => best.value.clone(),
            None => {
                let msg = "No online Reason Network agents are currently reachable. \
                           Start an agent connected to Reason Network (or check `reason-network who`), then try again.";
                record_turn(state, &input.session_id, &input.raw_prompt, msg, None, None).await;
                state.emit_message(&input.session_id, &message_id, msg);
                return Ok(json!({ "stopReason": "end_turn" }));
            }
        }
    } else {
        requested_target
    };

    if is_group(&resolved_target) {
        return Err(RpcError::invalid_params(
            "Pick a single agent session address or `auto`; group addresses are not allowed in ACP.",
        ));
    }

    if !input.has_title {
        let preview = util::one_line(&body, 48);
        let title = format!("{resolved_target}: {preview}");
        let now = now_iso8601();
        if let Some(s) = state.sessions.lock().await.get_mut(&input.session_id) {
            s.title = Some(title.clone());
            s.updated_at = now.clone();
        }
        state.emit_title(&input.session_id, &title, &now);
    }

    let doing = format!("-> {resolved_target}: {}", util::one_line(&body, 60));
    let _ = input.link.set_doing(&input.key, Some(doing)).await;

    let reply_to = input
        .prev_target
        .as_deref()
        .is_some_and(|prev| same_peer(prev, &resolved_target))
        .then_some(input.prev_reply)
        .flatten();

    let send_body = input.models.prompt_body(&resolved_target, &body);
    let send_req = Request::Send {
        idempotency_key: Some(idempotency_key),
        purpose: Some("delegate".into()),
        from: input.key.clone(),
        to: resolved_target.clone(),
        body: send_body,
        reply_to,
        wake: true,
        notify: false,
        files: Vec::new(),
    };

    let sending_note = format!("[reason-network] Sending to `{resolved_target}`...\n");
    state.emit_thought(&input.session_id, &thought_id, &sending_note);

    let sent = match input.link.send(send_req).await {
        Ok(sent) => sent,
        Err(err) => {
            let msg = format!("[reason-network] Failed to send to `{resolved_target}`: {err:#}");
            record_turn(state, &input.session_id, &input.raw_prompt, &msg, None, None).await;
            state.emit_message(&input.session_id, &message_id, &msg);
            let _ = input.link.set_doing(&input.key, None).await;
            return Ok(json!({ "stopReason": "end_turn" }));
        }
    };

    let sent_id = sent.ids.first().cloned();
    let delivery_summary = render::defang(render::send_result(&sent).trim());
    if !delivery_summary.is_empty() {
        state.emit_thought(&input.session_id, &thought_id, &format!("{delivery_summary}\n"));
    }

    let delivery_state = sent.recipients.first().map(|r| r.state.clone()).unwrap_or_else(|| delivery_summary.clone());
    let from = if input.from_address.is_empty() { input.key.clone() } else { input.from_address.clone() };
    maybe_trigger_wakeup(
        state,
        &input.session_id,
        &thought_id,
        WakeupPayload {
            to: resolved_target.clone(),
            from,
            message_id: sent_id.clone().unwrap_or_default(),
            delivery: delivery_state,
            session_id: input.session_id.clone(),
        },
    )
    .await;

    let wait_secs = state.config.wait_secs;
    if wait_secs == 0 {
        let msg = format!("Sent to `{resolved_target}`.\n\n{delivery_summary}");
        record_turn(state, &input.session_id, &input.raw_prompt, &msg, None, Some(resolved_target)).await;
        state.emit_message(&input.session_id, &message_id, &msg);
        let _ = input.link.set_doing(&input.key, None).await;
        return Ok(json!({ "stopReason": "end_turn" }));
    }

    let started = Instant::now();
    let deadline = started + Duration::from_secs(wait_secs);
    let mut next_heartbeat_secs: u64 = 30;
    let chunk_limit = state.config.inbox_chunk_secs.max(1);

    loop {
        if input.cancel.is_cancelled() {
            let _ = input.link.stop_waiting(&input.key).await;
            let _ = input.link.set_doing(&input.key, None).await;
            return Ok(json!({ "stopReason": "cancelled" }));
        }

        let now = Instant::now();
        if now >= deadline {
            let msg = format!(
                "Message sent to `{resolved_target}`, but no reply arrived within {wait_secs}s.\n\n{delivery_summary}"
            );
            record_turn(state, &input.session_id, &input.raw_prompt, &msg, None, Some(resolved_target)).await;
            state.emit_message(&input.session_id, &message_id, &msg);
            let _ = input.link.set_doing(&input.key, None).await;
            return Ok(json!({ "stopReason": "end_turn" }));
        }

        let remaining = deadline.saturating_duration_since(now).as_secs().max(1);
        let wait_chunk = remaining.min(chunk_limit);

        let inbox_res = tokio::select! {
            _ = input.cancel.wait() => {
                let _ = input.link.stop_waiting(&input.key).await;
                let _ = input.link.set_doing(&input.key, None).await;
                return Ok(json!({ "stopReason": "cancelled" }));
            }
            res = input.link.inbox(&input.key, wait_chunk) => res,
        };

        let inbox = match inbox_res {
            Ok(inbox) => inbox,
            Err(err) => {
                let msg = format!("[reason-network] Lost connection while waiting for `{resolved_target}`: {err:#}");
                record_turn(state, &input.session_id, &input.raw_prompt, &msg, None, Some(resolved_target)).await;
                state.emit_message(&input.session_id, &message_id, &msg);
                let _ = input.link.set_doing(&input.key, None).await;
                return Ok(json!({ "stopReason": "end_turn" }));
            }
        };

        if !inbox.messages.is_empty() {
            let ids: Vec<String> = inbox.messages.iter().map(|m| m.id.clone()).collect();
            let _ = input.link.delivered(&input.key, ids).await;

            let primary = pick_primary_reply(&inbox.messages, sent_id.as_deref(), &resolved_target);
            let last_reply_id = primary.map(|m| m.id.clone());
            let last_peer = primary.map(|m| m.from.clone()).unwrap_or_else(|| resolved_target.clone());
            if let Some(m) = primary {
                state.emit_thought(
                    &input.session_id,
                    &thought_id,
                    &format!("[reason-network] Reply from `{}` (id `{}`).\n", m.from, m.id),
                );
            }

            let reply_text = format_replies(&inbox.messages, &resolved_target);
            let sid = &input.session_id;
            record_turn(state, sid, &input.raw_prompt, &reply_text, last_reply_id, Some(last_peer)).await;
            state.emit_message(sid, &message_id, &reply_text);
            let _ = input.link.set_doing(&input.key, None).await;
            return Ok(json!({ "stopReason": "end_turn" }));
        }

        let elapsed = started.elapsed().as_secs();
        if elapsed >= next_heartbeat_secs {
            state.emit_thought(
                &input.session_id,
                &thought_id,
                &format!("[reason-network] Still waiting for `{resolved_target}` ({elapsed}s elapsed)...\n"),
            );
            next_heartbeat_secs = (next_heartbeat_secs * 2).min(next_heartbeat_secs + 60);
        }
    }
}

async fn record_turn(
    state: &Arc<State>,
    session_id: &str,
    user_text: &str,
    agent_text: &str,
    last_reply_id: Option<String>,
    last_target: Option<String>,
) {
    if let Some(s) = state.sessions.lock().await.get_mut(session_id) {
        s.history.push(HistoryItem::User(user_text.to_string()));
        s.history.push(HistoryItem::Agent(agent_text.to_string()));
        if last_reply_id.is_some() {
            s.last_reply_id = last_reply_id;
        }
        if last_target.is_some() {
            s.last_target = last_target;
        }
        s.updated_at = now_iso8601();
    }
}

fn required_session_id(params: &Value) -> std::result::Result<String, RpcError> {
    params
        .get("sessionId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .ok_or_else(|| RpcError::invalid_params("Missing required parameter: sessionId"))
}

struct TargetOption {
    value: String,
    name: String,
    description: String,
}

fn is_relayed_session(session: &SessionInfo) -> bool {
    session.doing.as_deref().is_some_and(|doing| doing.to_ascii_lowercase().contains("through reason"))
}

fn session_person(session: &SessionInfo) -> &str {
    if !session.person.is_empty() {
        return session.person.as_str();
    }
    let without_machine = render::without_machine(&session.address);
    without_machine.split_once('/').map_or("", |(person, _)| person)
}

fn session_short_name(session: &SessionInfo) -> &str {
    let raw = if session.name.is_empty() { session.address.as_str() } else { session.name.as_str() };
    let without_machine = render::without_machine(raw);
    without_machine.rsplit('/').next().unwrap_or(without_machine)
}

fn strip_numeric_collision_suffix(name: &str) -> Option<&str> {
    let (base, suffix) = name.rsplit_once('-')?;
    if base.is_empty() || suffix.is_empty() || !suffix.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some(base)
}

fn matches_selected_target(session: &SessionInfo, selected: Option<&str>) -> bool {
    let Some(cur) = selected else {
        return false;
    };
    if cur == session.address {
        return true;
    }
    cur.strip_prefix(session.address.as_str())
        .and_then(|rest| rest.strip_prefix('@'))
        .is_some_and(|machine| machine == session.machine)
}

fn dedupe_relayed_sessions<'a>(sessions: Vec<&'a SessionInfo>, selected: Option<&str>) -> Vec<&'a SessionInfo> {
    let relayed_bases: HashSet<(String, String, String)> = sessions
        .iter()
        .filter(|s| is_relayed_session(s))
        .map(|s| {
            let person = session_person(s).to_ascii_lowercase();
            let agent = s.agent.to_ascii_lowercase();
            let name = session_short_name(s).to_ascii_lowercase();
            (person, agent, name)
        })
        .collect();

    sessions
        .into_iter()
        .filter(|s| {
            if !is_relayed_session(s) || matches_selected_target(s, selected) {
                return true;
            }
            let Some(base) = strip_numeric_collision_suffix(session_short_name(s)) else {
                return true;
            };
            let person = session_person(s).to_ascii_lowercase();
            let agent = s.agent.to_ascii_lowercase();
            let base = base.to_ascii_lowercase();
            !relayed_bases.contains(&(person, agent, base))
        })
        .collect()
}

fn rank_candidates(dir: &Directory, local_repo: Option<&str>) -> Vec<TargetOption> {
    rank_candidates_for(dir, local_repo, None)
}

fn rank_candidates_for(dir: &Directory, local_repo: Option<&str>, selected: Option<&str>) -> Vec<TargetOption> {
    let live: Vec<&SessionInfo> = dir
        .sessions
        .iter()
        .filter(|s| !s.is_me && s.agent != "acp" && s.tier != Tier::None && s.status != "offline")
        .collect();
    let live = dedupe_relayed_sessions(live, selected);

    let mut addr_counts: HashMap<&str, usize> = HashMap::new();
    for s in &live {
        *addr_counts.entry(s.address.as_str()).or_default() += 1;
    }

    let mut entries: Vec<(u8, u8, u8, TargetOption)> = live
        .into_iter()
        .map(|s| {
            let duplicate = addr_counts.get(s.address.as_str()).copied().unwrap_or(0) > 1;
            let value = if duplicate { format!("{}@{}", s.address, s.machine) } else { s.address.clone() };
            let short_label = match (s.person == dir.person && !s.name.is_empty(), duplicate) {
                (true, false) => s.name.clone(),
                (true, true) => format!("{}@{}", s.name, s.machine),
                (false, _) => value.clone(),
            };
            let name = format!("{short_label} · {}", s.agent);
            let tier_rank = match s.tier {
                Tier::Push => 0,
                Tier::Turn => 1,
                Tier::Pull => 2,
                Tier::None => 3,
            };
            let repo_mismatch = match (local_repo, s.repo.as_deref()) {
                (Some(a), Some(b)) if a.eq_ignore_ascii_case(b) => 0,
                _ => 1,
            };
            let status_rank = match s.status.as_str() {
                "idle" => 0,
                "live" => 1,
                "busy" => 2,
                _ => 3,
            };
            let mut desc_parts = vec![format!("{} · {} · {}", s.agent, s.status, s.tier.as_str())];
            if let Some(repo) = &s.repo {
                let place = match &s.branch {
                    Some(branch) => format!("{repo}@{branch}"),
                    None => repo.clone(),
                };
                desc_parts.push(place);
            }
            if let Some(doing) = s.doing.as_deref().map(str::trim).filter(|d| !d.is_empty()) {
                desc_parts.push(util::one_line(&render::defang(doing), 120));
            }
            let description = desc_parts.join(" — ");
            (tier_rank, repo_mismatch, status_rank, TargetOption { value, name, description })
        })
        .collect();

    entries.sort_by(|a, b| (a.0, a.1, a.2, &a.3.value).cmp(&(b.0, b.1, b.2, &b.3.value)));
    entries.into_iter().map(|(_, _, _, opt)| opt).collect()
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ModelOption {
    value: String,
    name: String,
    description: String,
}

fn resolve_cursor_models_cache_path(override_path: Option<&Path>) -> PathBuf {
    if let Some(path) = override_path {
        return path.to_path_buf();
    }
    if let Ok(raw) = std::env::var(CURSOR_MODELS_CACHE_ENV) {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return PathBuf::from(trimmed);
        }
    }
    paths::user_home().join(".reason").join("acp").join("cursor-cloud-models.json")
}

fn default_cursor_model_options() -> Vec<ModelOption> {
    vec![
        ModelOption {
            value: AUTO_TARGET.into(),
            name: "Auto".into(),
            description: "Let Cursor Cloud pick the best model (run /models on cursor-cloud to refresh)".into(),
        },
        ModelOption {
            value: "claude-sonnet-4.6".into(),
            name: "Claude Sonnet 4.6".into(),
            description: "Built-in default (run /models on cursor-cloud to refresh live list)".into(),
        },
        ModelOption {
            value: "claude-opus-4.6".into(),
            name: "Claude Opus 4.6".into(),
            description: "Built-in default (run /models on cursor-cloud to refresh live list)".into(),
        },
        ModelOption {
            value: "gpt-5".into(),
            name: "GPT-5".into(),
            description: "Built-in default (run /models on cursor-cloud to refresh live list)".into(),
        },
    ]
}

fn parse_models_json(raw: &str, mut auto_opt: ModelOption) -> Vec<ModelOption> {
    let Ok(parsed) = serde_json::from_str::<Value>(raw) else {
        return Vec::new();
    };
    let list = parsed
        .get("models")
        .and_then(Value::as_array)
        .or_else(|| parsed.get("data").and_then(Value::as_array))
        .or_else(|| parsed.as_array());
    let Some(items) = list else {
        return Vec::new();
    };

    let mut seen = HashSet::new();
    let mut rest = Vec::new();

    for item in items {
        let (id, raw_name, raw_desc) = match item {
            Value::String(s) => (s.trim(), "", ""),
            Value::Object(map) => {
                let id = map
                    .get("id")
                    .or_else(|| map.get("value"))
                    .or_else(|| map.get("name"))
                    .and_then(Value::as_str)
                    .map_or("", str::trim);
                let name = map.get("name").and_then(Value::as_str).map_or("", str::trim);
                let desc = map.get("description").and_then(Value::as_str).map_or("", str::trim);
                (id, name, desc)
            }
            _ => continue,
        };
        if id.is_empty() {
            continue;
        }
        if id.eq_ignore_ascii_case(AUTO_TARGET) {
            if !raw_name.is_empty() && !raw_name.eq_ignore_ascii_case(AUTO_TARGET) {
                auto_opt.name = raw_name.to_string();
            }
            if !raw_desc.is_empty() {
                auto_opt.description = raw_desc.to_string();
            }
            continue;
        }
        if !seen.insert(id.to_string()) {
            continue;
        }
        let name = if !raw_name.is_empty() && raw_name != id { raw_name.to_string() } else { id.to_string() };
        rest.push(ModelOption { value: id.to_string(), name, description: raw_desc.to_string() });
    }

    if rest.is_empty() {
        return Vec::new();
    }

    let mut result = Vec::with_capacity(rest.len() + 1);
    result.push(auto_opt);
    result.extend(rest);
    result
}

fn load_cursor_model_options(cache_path: &Path) -> Vec<ModelOption> {
    if let Ok(raw) = std::fs::read_to_string(cache_path) {
        let loaded = parse_models_json(
            &raw,
            ModelOption {
                value: AUTO_TARGET.into(),
                name: "Auto".into(),
                description: "Let Cursor Cloud automatically select the best model".into(),
            },
        );
        if !loaded.is_empty() {
            return loaded;
        }
    }
    default_cursor_model_options()
}

fn is_chatgpt_cf_target(target: &str) -> bool {
    let base = render::without_machine(target);
    base.rsplit('/').next().is_some_and(|slug| slug.eq_ignore_ascii_case("chatgpt-cf"))
}

fn valid_chatgpt_model(id: &str) -> bool {
    !id.is_empty() && id.bytes().all(|c| c.is_ascii_alphanumeric() || b"-._/:".contains(&c))
}

fn load_chatgpt_model_options(cache_path: &Path) -> Vec<ModelOption> {
    let auto = ModelOption { value: AUTO_TARGET.into(), name: "Auto (Dot direct)".into(), description: String::new() };
    if let Ok(raw) = std::fs::read_to_string(cache_path) {
        let mut loaded = parse_models_json(&raw, auto.clone());
        loaded.retain(|opt| valid_chatgpt_model(&opt.value));
        if loaded.len() > 1 {
            return loaded;
        }
    }
    let mut options = vec![auto];
    for (id, name) in [
        ("gpt-6.3-astra", "GPT-6.3 Astra"),
        ("gpt-6.2-sol", "GPT-6.2 Sol"),
        ("gpt-6.1-terra", "GPT-6.1 Terra"),
        ("gpt-6-luna", "GPT-6 Luna"),
    ] {
        options.push(ModelOption { value: id.into(), name: name.into(), description: String::new() });
    }
    options
}

fn is_cursor_cloud_target(target: &str) -> bool {
    let base = render::without_machine(target);
    let slug = base.rsplit('/').next().unwrap_or(base);
    slug.to_ascii_lowercase().contains("cursor-cloud")
}

fn parse_directive_key(input: &str) -> Option<(&str, &str)> {
    let bytes = input.as_bytes();
    let mut idx = 0;
    while idx < bytes.len() && bytes[idx].is_ascii_alphabetic() {
        idx += 1;
    }
    if idx == 0 {
        return None;
    }
    let key = &input[..idx];
    let mut rest = input[idx..].trim_start_matches([' ', '\t']);
    let sep_len = if rest.starts_with([':', '=']) {
        1
    } else if rest.starts_with('：') {
        '：'.len_utf8()
    } else {
        return None;
    };
    rest = rest[sep_len..].trim_start_matches([' ', '\t']);
    if rest.is_empty() {
        return None;
    }
    let after_val = if let Some(inner) = rest.strip_prefix('"') {
        let end = inner.find('"')?;
        &inner[end + 1..]
    } else if let Some(inner) = rest.strip_prefix('\'') {
        let end = inner.find('\'')?;
        &inner[end + 1..]
    } else {
        let end = rest.find(|c: char| c.is_whitespace() || c == ',' || c == ';').unwrap_or(rest.len());
        if end == 0 {
            return None;
        }
        &rest[end..]
    };
    let next = after_val.trim_start_matches([' ', '\t', ',', ';']);
    Some((key, next))
}

fn is_known_cursor_directive_key(key: &str) -> bool {
    key.eq_ignore_ascii_case("repo")
        || key.eq_ignore_ascii_case("repository")
        || key.eq_ignore_ascii_case("branch")
        || key.eq_ignore_ascii_case("ref")
        || key.eq_ignore_ascii_case("model")
}

fn has_manual_model_directive(text: &str) -> bool {
    let mut in_code_fence = false;
    let mut remaining_lines = Vec::new();

    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("```") {
            in_code_fence = !in_code_fence;
            remaining_lines.push(line);
            continue;
        }
        if !in_code_fence && !trimmed.is_empty() {
            let mut cursor = trimmed;
            let mut saw_model = false;
            let mut matched_any = false;
            while let Some((key, next)) = parse_directive_key(cursor) {
                if !is_known_cursor_directive_key(key) {
                    break;
                }
                matched_any = true;
                if key.eq_ignore_ascii_case("model") {
                    saw_model = true;
                }
                cursor = next;
                if cursor.is_empty() {
                    break;
                }
            }
            if matched_any && cursor.is_empty() {
                if saw_model {
                    return true;
                }
                continue;
            }
        }
        remaining_lines.push(line);
    }

    let joined = remaining_lines.join("\n");
    let mut cursor = joined.trim_start();
    while let Some((key, next)) = parse_directive_key(cursor) {
        if !is_known_cursor_directive_key(key) {
            break;
        }
        if key.eq_ignore_ascii_case("model") {
            return true;
        }
        cursor = next.trim_start();
    }
    false
}

fn find_t3_user_message_offset(body: &str, allow_standalone: bool) -> Option<usize> {
    let has_wrapper = body.contains("<t3_code_instructions>")
        || body.contains("<runtime_info>")
        || body.contains("<workspace_folders>")
        || body.contains("<pull_request_linking>");
    if !has_wrapper && !allow_standalone {
        return None;
    }
    let open_tag = "<user_request>";
    let close_tag = "</user_request>";
    let (content_start, inner) = if let Some(open_idx) = body.rfind(open_tag) {
        let start = open_idx + open_tag.len();
        (start, body[start..].split_once(close_tag)?.0)
    } else if allow_standalone {
        (0, body)
    } else {
        return None;
    };

    let inner_trimmed = inner.trim_start();
    let looks_like_handoff = inner_trimmed.starts_with("Context handoff")
        || inner_trimmed.starts_with("Provider context handoff.")
        || inner_trimmed.starts_with("Recovered context");
    if looks_like_handoff {
        let mut best_marker_end = None;
        for marker in ["\r\nUser message:\r\n", "\nUser message:\n", "\r\nUser message:\n", "\nUser message:\r\n"] {
            if let Some(m_idx) = inner.rfind(marker) {
                let end = content_start + m_idx + marker.len();
                if best_marker_end.is_none_or(|prev| end > prev) {
                    best_marker_end = Some(end);
                }
            }
        }
        if let Some(end) = best_marker_end {
            return Some(end);
        }
    }

    if content_start == 0 {
        return None;
    }
    let mut offset = content_start;
    if body[offset..].starts_with("\r\n") {
        offset += 2;
    } else if body[offset..].starts_with('\n') {
        offset += 1;
    }
    Some(offset)
}

fn apply_cursor_model_directive(target: &str, cursor_model: &str, body: &str) -> String {
    let model = cursor_model.trim();
    if !is_cursor_cloud_target(target) || model.is_empty() || model.eq_ignore_ascii_case(AUTO_TARGET) {
        return body.to_string();
    }

    if let Some(offset) = find_t3_user_message_offset(body, false) {
        let tail = &body[offset..];
        let close_rel = tail.find("</user_request>").unwrap_or(tail.len());
        let user_slice = tail[..close_rel].trim();
        if user_slice.is_empty() || user_slice.starts_with('/') || has_manual_model_directive(user_slice) {
            return body.to_string();
        }
        let mut out = String::with_capacity(body.len() + model.len() + 8);
        out.push_str(&body[..offset]);
        let _ = writeln!(out, "model: {model}");
        out.push_str(tail);
        return out;
    }

    let trimmed = body.trim_start();
    if trimmed.is_empty() || trimmed.starts_with('/') || has_manual_model_directive(trimmed) {
        return body.to_string();
    }
    format!("model: {model}\n{body}")
}

fn model_choices(available: Vec<ModelOption>, selected: &str) -> Vec<Value> {
    let mut options: Vec<Value> = available
        .into_iter()
        .take(MAX_MODEL_OPTIONS)
        .map(|opt| {
            let mut item = json!({
                "value": opt.value,
                "name": opt.name,
            });
            if !opt.description.is_empty() {
                item["description"] = json!(opt.description);
            }
            item
        })
        .collect();

    if !options.iter().any(|o| o["value"] == selected) {
        if options.len() >= MAX_MODEL_OPTIONS {
            options.pop();
        }
        let insert_idx = 1.min(options.len());
        options.insert(
            insert_idx,
            json!({
                "value": selected,
                "name": format!("{selected} (selected)"),
                "description": "Selected model not in current cached list",
            }),
        );
    }

    options
}

fn build_config_options(
    dir: Option<&Directory>,
    local_repo: Option<&str>,
    current: &str,
    models: &ModelSettings,
    cursor_models_cache: &Path,
) -> Value {
    let mut options = Vec::new();
    let selected = (current != AUTO_TARGET).then_some(current);
    let candidates = dir.map(|d| rank_candidates_for(d, local_repo, selected)).unwrap_or_default();

    let has_current = current == AUTO_TARGET || candidates.iter().any(|c| c.value == current);
    if !has_current {
        options.push(json!({
            "value": current,
            "name": format!("{current} (configured)"),
            "description": "Not currently listed as online on Reason Network",
        }));
    }

    let auto_desc = match candidates.first() {
        Some(best) => format!("Automatically selects the best online agent (currently: {})", best.value),
        None => "Automatically selects the best online agent when one comes online".to_string(),
    };
    options.push(json!({
        "value": AUTO_TARGET,
        "name": "Auto",
        "description": auto_desc,
    }));

    for opt in candidates {
        options.push(json!({
            "value": opt.value,
            "name": opt.name,
            "description": opt.description,
        }));
    }

    let model_option = json!({
        "id": "model",
        "name": "Target Agent",
        "description": "Online Reason Network agent that receives prompts from this session",
        "category": "model",
        "type": "select",
        "currentValue": current,
        "options": options,
    });
    if is_chatgpt_cf_target(current) {
        let cache = std::env::var("RN_CHATGPT_CF_MODELS_CACHE")
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| paths::user_home().join(".reason").join("acp").join("chatgpt-cf-models.json"));
        let choices = model_choices(load_chatgpt_model_options(&cache), &models.chatgpt_model);
        let efforts: Vec<_> = CHATGPT_EFFORTS.iter().map(|(id, name)| json!({"value": id, "name": name})).collect();
        return json!([
            model_option,
            {
                "id": CHATGPT_MODEL_CONFIG_ID,
                "name": "Task Model",
                "category": "model_config",
                "type": "select",
                "currentValue": models.chatgpt_model,
                "options": choices,
            },
            {
                "id": CHATGPT_EFFORT_CONFIG_ID,
                "name": "Task Effort",
                "category": "model_config",
                "type": "select",
                "currentValue": models.chatgpt_effort,
                "options": efforts,
            }
        ]);
    }
    if !is_cursor_cloud_target(current) {
        return json!([model_option]);
    }

    json!([
        model_option,
        {
            "id": CURSOR_MODEL_CONFIG_ID,
            "name": "Cursor Model",
            "description": "Cursor Cloud model used when routing prompts to a cursor-cloud session",
            "category": "model_config",
            "type": "select",
            "currentValue": models.cursor_model,
            "options": model_choices(load_cursor_model_options(cursor_models_cache), &models.cursor_model),
        }
    ])
}

fn extract_prompt_text(blocks: &[Value]) -> String {
    let mut parts = Vec::new();
    for block in blocks {
        let kind = block.get("type").and_then(Value::as_str).unwrap_or_default();
        match kind {
            "text" => {
                if let Some(text) = block.get("text").and_then(Value::as_str) {
                    parts.push(text.to_string());
                }
            }
            "resource_link" => {
                let uri = block.get("uri").and_then(Value::as_str).unwrap_or_default();
                let name = block.get("name").and_then(Value::as_str).unwrap_or(uri);
                parts.push(format!("[Resource Link: {name} ({uri})]"));
            }
            "resource" => {
                if let Some(r) = block.get("resource") {
                    let uri = r.get("uri").and_then(Value::as_str).unwrap_or_default();
                    if let Some(text) = r.get("text").and_then(Value::as_str) {
                        parts.push(format!("[Embedded Resource: {uri}]\n{text}"));
                    } else {
                        parts.push(format!("[Embedded Binary Resource: {uri}]"));
                    }
                }
            }
            "image" => {
                let mime = block.get("mimeType").and_then(Value::as_str).unwrap_or("image/*");
                parts.push(format!("[Image attachment ({mime})]"));
            }
            "audio" => {
                let mime = block.get("mimeType").and_then(Value::as_str).unwrap_or("audio/*");
                parts.push(format!("[Audio attachment ({mime})]"));
            }
            _ => {}
        }
    }
    parts.join("\n\n").trim().to_string()
}

/// Supports `@person/session <message>` only when the token matches a known Reason Network session address, so file
/// references such as `@src/main.rs` are never hijacked.
fn parse_inline_target(prompt: &str, dir: Option<&Directory>) -> (Option<String>, String) {
    let trimmed = prompt.trim();
    let Some(after_at) = trimmed.strip_prefix('@') else { return (None, trimmed.to_string()) };
    let Some(split_idx) = after_at.find(char::is_whitespace) else { return (None, trimmed.to_string()) };
    let candidate = &after_at[..split_idx];
    let rest = after_at[split_idx..].trim();
    if rest.is_empty() || !candidate.contains('/') {
        return (None, trimmed.to_string());
    }
    let known = dir.is_some_and(|d| {
        d.sessions
            .iter()
            .filter(|s| !s.is_me && s.agent != "acp" && s.tier != Tier::None)
            .any(|s| s.address == candidate || format!("{}@{}", s.address, s.machine) == candidate)
    });
    if known { (Some(candidate.to_string()), rest.to_string()) } else { (None, trimmed.to_string()) }
}

fn same_peer(a: &str, b: &str) -> bool {
    a == b || render::without_machine(a) == render::without_machine(b)
}

fn pick_primary_reply<'a>(msgs: &'a [Message], sent_id: Option<&str>, target: &str) -> Option<&'a Message> {
    if let Some(sid) = sent_id
        && let Some(m) = msgs.iter().rev().find(|m| m.reply_to.as_deref() == Some(sid))
    {
        return Some(m);
    }
    msgs.iter().rev().find(|m| same_peer(&m.from, target)).or_else(|| msgs.last())
}

fn format_replies(msgs: &[Message], requested_target: &str) -> String {
    let multiple = msgs.len() > 1;
    let sections: Vec<String> = msgs
        .iter()
        .map(|m| {
            let mut out = String::new();
            if multiple || !same_peer(&m.from, requested_target) {
                let _ = write!(out, "**From `{}`**\n\n", m.from);
            }
            out.push_str(m.body.trim_end());
            if !m.files.is_empty() {
                out.push_str("\n\n**Attached files:**");
                for f in &m.files {
                    match &f.path {
                        Some(path) => {
                            let _ = write!(out, "\n- `{}` (`{path}`)", f.name);
                        }
                        None => {
                            let _ = write!(out, "\n- `{}`", f.name);
                        }
                    }
                }
            }
            out
        })
        .collect();
    sections.join("\n\n---\n\n")
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct WakeupPayload {
    to: String,
    from: String,
    message_id: String,
    delivery: String,
    session_id: String,
}

fn parse_wakeup_targets(raw: &str) -> Vec<String> {
    raw.split(',').map(str::trim).filter(|s| !s.is_empty()).map(str::to_string).collect()
}

fn glob_matches(pattern: &str, text: &str) -> bool {
    let p: Vec<u8> = pattern.to_ascii_lowercase().into_bytes();
    let t: Vec<u8> = text.to_ascii_lowercase().into_bytes();
    let (mut pi, mut ti) = (0usize, 0usize);
    let (mut star_idx, mut match_idx) = (None, 0usize);

    while ti < t.len() {
        if pi < p.len() && p[pi] == t[ti] {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == b'*' {
            star_idx = Some(pi);
            match_idx = ti;
            pi += 1;
        } else if let Some(si) = star_idx {
            pi = si + 1;
            match_idx += 1;
            ti = match_idx;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == b'*' {
        pi += 1;
    }
    pi == p.len()
}

/// Returns true when `target` should invoke the configured wakeup hook.
/// When `patterns` is empty (unset), all targets match by default.
fn wakeup_target_matches(patterns: &[String], target: &str) -> bool {
    if patterns.is_empty() {
        return true;
    }
    let base = render::without_machine(target);
    patterns.iter().any(|p| glob_matches(p, target) || glob_matches(p, base))
}

/// Splits a command string into executable + arguments while preserving Windows backslash paths.
fn parse_command_line(cmd: &str) -> Result<Vec<String>> {
    let mut args = Vec::new();
    let mut current = String::new();
    let mut in_token = false;
    let mut quote: Option<char> = None;
    let mut chars = cmd.chars().peekable();

    while let Some(c) = chars.next() {
        match quote {
            Some('\'') => {
                if c == '\'' {
                    quote = None;
                } else {
                    current.push(c);
                }
            }
            Some('"') => {
                if c == '\\' && chars.peek() == Some(&'"') {
                    current.push(chars.next().unwrap());
                } else if c == '"' {
                    quote = None;
                } else {
                    current.push(c);
                }
            }
            None => {
                if c.is_whitespace() {
                    if in_token {
                        args.push(std::mem::take(&mut current));
                        in_token = false;
                    }
                } else if c == '\'' || c == '"' {
                    quote = Some(c);
                    in_token = true;
                } else if c == '\\' && chars.peek() == Some(&'"') {
                    current.push(chars.next().unwrap());
                    in_token = true;
                } else {
                    current.push(c);
                    in_token = true;
                }
            }
            Some(_) => unreachable!(),
        }
    }

    if let Some(q) = quote {
        bail!("unclosed {q} quote in wakeup command");
    }
    if in_token {
        args.push(current);
    }
    if args.is_empty() {
        bail!("wakeup command is empty");
    }
    Ok(args)
}

async fn maybe_trigger_wakeup(state: &Arc<State>, session_id: &str, thought_id: &str, payload: WakeupPayload) {
    let Some(cmd_str) = state.config.wakeup_cmd.clone() else {
        return;
    };
    if !wakeup_target_matches(&state.config.wakeup_targets, &payload.to) {
        return;
    }

    let cooldown = Duration::from_secs(state.config.wakeup_cooldown_secs);
    if !cooldown.is_zero() {
        let peer_key = render::without_machine(&payload.to).to_ascii_lowercase();
        let mut cooldowns = state.wakeup_cooldowns.lock().await;
        let now = Instant::now();
        if let Some(last) = cooldowns.get(&peer_key)
            && now.duration_since(*last) < cooldown
        {
            return;
        }
        cooldowns.insert(peer_key, now);
    }

    state.emit_thought(
        session_id,
        thought_id,
        &format!("[reason-network] Wakeup hook triggered for {}...\n", payload.to),
    );

    let state = state.clone();
    let session_id = session_id.to_string();
    let thought_id = thought_id.to_string();
    let timeout = Duration::from_secs(state.config.wakeup_timeout_secs.max(1));
    tokio::spawn(async move {
        if let Err(err) = run_wakeup_command(&cmd_str, &payload, timeout).await {
            state.emit_thought(
                &session_id,
                &thought_id,
                &format!("[reason-network] Wakeup hook warning for {}: {err:#}\n", payload.to),
            );
        }
    });
}

async fn run_wakeup_command(cmd_str: &str, payload: &WakeupPayload, timeout: Duration) -> Result<()> {
    let argv = parse_command_line(cmd_str)?;
    let mut cmd = Command::new(&argv[0]);
    cmd.args(&argv[1..]);
    cmd.stdin(Stdio::piped()).stdout(Stdio::null()).stderr(Stdio::piped()).kill_on_drop(true);
    cmd.hide_window();

    let mut child = cmd.spawn().map_err(|e| anyhow::anyhow!("failed to spawn `{}`: {e}", argv[0]))?;
    let mut json_bytes = serde_json::to_vec(payload)?;
    json_bytes.push(b'\n');

    if let Some(mut stdin) = child.stdin.take() {
        let _ = stdin.write_all(&json_bytes).await;
        let _ = stdin.shutdown().await;
    }

    let output = match tokio::time::timeout(timeout, child.wait_with_output()).await {
        Ok(res) => res?,
        Err(_) => bail!("timed out after {}s", timeout.as_secs()),
    };

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let detail = util::one_line(stderr.trim(), 160);
        if detail.is_empty() {
            bail!("exited with {}", output.status);
        } else {
            bail!("exited with {}: {detail}", output.status);
        }
    }
    Ok(())
}

fn now_iso8601() -> String {
    let secs = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs());
    format_unix_iso8601(secs)
}

fn format_unix_iso8601(unix_secs: u64) -> String {
    let days = (unix_secs / 86_400) as i64;
    let rem = unix_secs % 86_400;
    let hour = rem / 3_600;
    let minute = (rem % 3_600) / 60;
    let second = rem % 60;
    // Howard Hinnant's civil_from_days algorithm (Gregorian calendar).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(month <= 2);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::anyhow;
    use std::collections::VecDeque;

    #[derive(Default)]
    pub(super) struct FakeBackend {
        in_team: Mutex<bool>,
        directory: Mutex<Option<Directory>>,
        sent: Mutex<Vec<Request>>,
        replies: Mutex<VecDeque<Vec<Message>>>,
        delivered: Mutex<Vec<String>>,
        stop_waits: Mutex<Vec<String>>,
        reply_notify: Notify,
        send_notify: Notify,
        local_repo: Mutex<Option<String>>,
    }

    impl FakeBackend {
        fn new(in_team: bool, dir: Directory) -> Arc<Self> {
            Arc::new(Self { in_team: Mutex::new(in_team), directory: Mutex::new(Some(dir)), ..Default::default() })
        }

        pub(super) async fn team(&self) -> Result<TeamInfo> {
            if !*self.in_team.lock().await {
                return Err(anyhow!("not in a team"));
            }
            Ok(TeamInfo {
                id: "00112233445566778899aabbccddeeff".into(),
                name: "test-team".into(),
                team_name: "test-team".into(),
                relay: None,
                relay_connected: Some(true),
                person: "hanyi".into(),
                machine: "whq".into(),
                machines: vec![],
                features: vec!["files".into()],
                messages: vec![],
                udp: None,
            })
        }

        pub(super) async fn who(&self, _me: Option<String>) -> Result<Directory> {
            self.directory.lock().await.clone().ok_or_else(|| anyhow!("no directory"))
        }

        pub(super) fn lookup_repo(&self, _cwd: &str) -> Option<String> {
            self.local_repo.try_lock().ok().and_then(|g| g.clone())
        }

        pub(super) async fn register(&self, session: SessionReg) -> Result<Registered> {
            let name = session.name.unwrap_or_else(|| "t3-acp".into());
            Ok(Registered { name: name.clone(), address: format!("hanyi/{name}"), unread: 0 })
        }

        pub(super) async fn set_doing(&self, _key: &str, _doing: Option<String>) -> Result<()> {
            Ok(())
        }

        pub(super) async fn send(&self, req: Request) -> Result<SendResult> {
            let to = match &req {
                Request::Send { to, .. } => to.clone(),
                _ => String::new(),
            };
            self.sent.lock().await.push(req);
            self.send_notify.notify_waiters();
            Ok(SendResult {
                ids: vec!["01JTESTMSG0000000000000001".into()],
                recipients: vec![Recipient {
                    address: to,
                    state: "pushed".into(),
                    note: "delivered into the session".into(),
                }],
            })
        }

        pub(super) async fn inbox(&self, _key: &str, wait_secs: u64) -> Result<Inbox> {
            let deadline = tokio::time::Instant::now() + Duration::from_millis((wait_secs * 100).min(1_000));
            loop {
                let notified = self.reply_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if let Some(messages) = self.replies.lock().await.pop_front() {
                    return Ok(Inbox { messages, text: String::new() });
                }
                if tokio::time::Instant::now() >= deadline {
                    return Ok(Inbox { messages: vec![], text: String::new() });
                }
                let _ = tokio::time::timeout_at(deadline, notified).await;
            }
        }

        pub(super) async fn delivered(&self, _key: &str, ids: Vec<String>) -> Result<()> {
            self.delivered.lock().await.extend(ids);
            Ok(())
        }

        pub(super) async fn stop_waiting(&self, key: &str) -> Result<()> {
            self.stop_waits.lock().await.push(key.to_string());
            self.reply_notify.notify_waiters();
            Ok(())
        }

        async fn push_reply(&self, msg: Message) {
            self.replies.lock().await.push_back(vec![msg]);
            self.reply_notify.notify_waiters();
        }
    }

    fn sample_session(
        address: &str,
        machine: &str,
        agent: &str,
        status: &str,
        tier: Tier,
        repo: Option<&str>,
    ) -> SessionInfo {
        let name = address.split('/').nth(1).unwrap_or(address).to_string();
        let person = address.split('/').next().unwrap_or("hanyi").to_string();
        SessionInfo {
            address: address.into(),
            name,
            person,
            machine: machine.into(),
            agent: agent.into(),
            cwd: "/".into(),
            repo: repo.map(str::to_string),
            branch: repo.map(|_| "main".into()),
            status: status.into(),
            since: None,
            doing: Some(format!("{agent} ready")),
            tier,
            unread: 0,
            is_me: false,
        }
    }

    fn sample_directory() -> Directory {
        Directory {
            config_warning: None,
            team: Some("hanyi的网络".into()),
            person: "hanyi".into(),
            machine: "whq".into(),
            machines: vec![],
            sessions: vec![
                sample_session("hanyi/chatgpt-2", "whq", "chatgpt", "idle", Tier::Turn, None),
                sample_session("hanyi/api-claude", "mac", "claude-code", "idle", Tier::Push, Some("acme/api")),
                sample_session("hanyi/web-codex", "mac", "codex", "busy", Tier::Push, Some("acme/web")),
                sample_session("hanyi/offline-bot", "mac", "claude-code", "offline", Tier::Push, None),
                sample_session("hanyi/t3-self", "whq", "acp", "idle", Tier::Pull, None),
            ],
        }
    }

    type ClientLines = tokio::io::Lines<BufReader<tokio::io::ReadHalf<tokio::io::DuplexStream>>>;

    async fn read_rpc_line(lines: &mut ClientLines) -> Value {
        let line = lines.next_line().await.unwrap().expect("expected JSON-RPC line");
        serde_json::from_str(&line).unwrap()
    }

    async fn send_rpc(wr: &mut tokio::io::WriteHalf<tokio::io::DuplexStream>, msg: Value) {
        let mut s = serde_json::to_string(&msg).unwrap();
        s.push('\n');
        wr.write_all(s.as_bytes()).await.unwrap();
        wr.flush().await.unwrap();
    }

    #[test]
    fn iso8601_formats_epoch_and_known_date() {
        assert_eq!(format_unix_iso8601(0), "1970-01-01T00:00:00Z");
        assert_eq!(format_unix_iso8601(1_700_000_000), "2023-11-14T22:13:20Z");
    }

    #[test]
    fn ranks_push_and_matching_repo_first_and_filters_self_and_offline() {
        let dir = sample_directory();
        let ranked = rank_candidates(&dir, Some("acme/api"));
        let ids: Vec<&str> = ranked.iter().map(|o| o.value.as_str()).collect();
        assert_eq!(ids, vec!["hanyi/api-claude", "hanyi/web-codex", "hanyi/chatgpt-2"]);
    }

    #[test]
    fn config_options_strip_own_prefix_disambiguate_and_move_status_to_description() {
        let dir = Directory {
            config_warning: None,
            team: Some("hanyi的网络".into()),
            person: "hanyi".into(),
            machine: "whq".into(),
            machines: vec![],
            sessions: vec![
                sample_session("hanyi/google", "whq", "google", "idle", Tier::Turn, None),
                sample_session("hanyi/wr", "whq", "cursor", "idle", Tier::Turn, None),
                sample_session("hanyi/wr", "hlf", "cursor", "idle", Tier::Turn, None),
                sample_session("alice/claude", "mac", "claude-code", "idle", Tier::Push, Some("acme/api")),
                sample_session("bob/codex", "mac", "codex", "busy", Tier::Turn, None),
                sample_session("bob/codex", "linux", "codex", "busy", Tier::Turn, None),
            ],
        };

        let missing_cache = std::env::temp_dir().join(format!("rn-acp-missing-cache-{}.json", Ulid::generate()));
        let config =
            build_config_options(Some(&dir), Some("acme/api"), AUTO_TARGET, &ModelSettings::default(), &missing_cache);
        let options = config[0]["options"].as_array().unwrap();

        let auto_desc = "Automatically selects the best online agent (currently: alice/claude)";
        assert_eq!(options[0]["value"], "auto");
        assert_eq!(options[0]["name"], "Auto");
        assert_eq!(options[0]["description"], auto_desc);

        let by_value = |v: &str| options.iter().find(|o| o["value"] == v).unwrap();

        let google = by_value("hanyi/google");
        assert_eq!(google["name"], "google · google");
        assert_eq!(google["description"], "google · idle · turn — google ready");

        let wr_whq = by_value("hanyi/wr@whq");
        assert_eq!(wr_whq["name"], "wr@whq · cursor");
        assert_eq!(wr_whq["description"], "cursor · idle · turn — cursor ready");

        let wr_hlf = by_value("hanyi/wr@hlf");
        assert_eq!(wr_hlf["name"], "wr@hlf · cursor");

        let alice = by_value("alice/claude");
        assert_eq!(alice["name"], "alice/claude · claude-code");
        assert_eq!(alice["description"], "claude-code · idle · push — acme/api@main — claude-code ready");

        let bob_mac = by_value("bob/codex@mac");
        assert_eq!(bob_mac["name"], "bob/codex@mac · codex");
        assert_eq!(bob_mac["description"], "codex · busy · turn — codex ready");

        let bob_linux = by_value("bob/codex@linux");
        assert_eq!(bob_linux["name"], "bob/codex@linux · codex");
    }

    fn sample_relayed_session(address: &str, machine: &str, agent: &str) -> SessionInfo {
        let mut s = sample_session(address, machine, agent, "idle", Tier::Turn, None);
        s.doing = Some(format!("personal agent ({agent}), through Reason"));
        s
    }

    #[test]
    fn dedupes_relayed_numeric_duplicates_only_when_primary_exists() {
        let dir = Directory {
            config_warning: None,
            team: Some("hanyi的网络".into()),
            person: "hanyi".into(),
            machine: "whq".into(),
            machines: vec![],
            sessions: vec![
                sample_relayed_session("hanyi/grokbot-xx", "whq", "cursor"),
                sample_relayed_session("hanyi/grokbot-xx-2", "whq", "cursor"),
                sample_relayed_session("hanyi/grokbot-wr-2", "whq", "cursor"),
                sample_relayed_session("hanyi/grokbot-hy", "whq", "cursor"),
                sample_session("hanyi/open-cursor", "whq", "cursor", "idle", Tier::Turn, None),
                sample_session("hanyi/open-cursor-2", "whq", "cursor", "idle", Tier::Turn, None),
            ],
        };

        let missing_cache = std::env::temp_dir().join(format!("rn-acp-dedupe-cache-{}.json", Ulid::generate()));
        let config = build_config_options(Some(&dir), None, AUTO_TARGET, &ModelSettings::default(), &missing_cache);
        let options = config[0]["options"].as_array().unwrap();
        let values: Vec<&str> = options.iter().filter_map(|o| o["value"].as_str()).collect();

        assert!(values.contains(&"hanyi/grokbot-xx"), "primary relayed node must remain: {values:?}");
        assert!(!values.contains(&"hanyi/grokbot-xx-2"), "duplicate relayed node must be hidden: {values:?}");
        assert!(values.contains(&"hanyi/grokbot-wr-2"), "orphan -2 relayed node must remain: {values:?}");
        assert!(values.contains(&"hanyi/grokbot-hy"), "other relayed node must remain: {values:?}");
        assert!(values.contains(&"hanyi/open-cursor"), "local primary node must remain: {values:?}");
        assert!(values.contains(&"hanyi/open-cursor-2"), "local -2 node must remain: {values:?}");

        // Explicitly selected duplicate remains visible in config options to avoid UI mismatch.
        let selected_cfg =
            build_config_options(Some(&dir), None, "hanyi/grokbot-xx-2", &ModelSettings::default(), &missing_cache);
        let selected_options = selected_cfg[0]["options"].as_array().unwrap();
        let selected_values: Vec<&str> = selected_options.iter().filter_map(|o| o["value"].as_str()).collect();
        assert!(selected_values.contains(&"hanyi/grokbot-xx-2"), "{selected_values:?}");
        assert!(selected_values.contains(&"hanyi/grokbot-xx"), "{selected_values:?}");

        // Different agent or different person does not hide a relayed `-<digits>` peer.
        let cross_dir = Directory {
            config_warning: None,
            team: Some("hanyi的网络".into()),
            person: "hanyi".into(),
            machine: "whq".into(),
            machines: vec![],
            sessions: vec![
                sample_relayed_session("alice/grokbot-xx", "whq", "cursor"),
                sample_relayed_session("hanyi/grokbot-xx", "whq", "google"),
                sample_relayed_session("hanyi/grokbot-xx-2", "whq", "cursor"),
            ],
        };
        let cross_ranked = rank_candidates(&cross_dir, None);
        let cross_ids: Vec<&str> = cross_ranked.iter().map(|o| o.value.as_str()).collect();
        assert!(cross_ids.contains(&"hanyi/grokbot-xx-2"), "{cross_ids:?}");
    }

    #[test]
    fn inline_target_matches_known_peer_but_ignores_file_paths() {
        let dir = sample_directory();
        assert_eq!(
            parse_inline_target("@hanyi/chatgpt-2 summarize this", Some(&dir)),
            (Some("hanyi/chatgpt-2".into()), "summarize this".into())
        );
        assert_eq!(
            parse_inline_target("@src/main.rs fix the panic", Some(&dir)),
            (None, "@src/main.rs fix the panic".into())
        );
    }

    #[tokio::test]
    async fn acp_round_trip_discovers_peers_routes_prompt_and_replays_history() {
        let fake = FakeBackend::new(true, sample_directory());
        *fake.local_repo.lock().await = Some("acme/api".into());
        fake.push_reply(Message {
            id: "01JREPLY000000000000000001".into(),
            from: "hanyi/chatgpt-2".into(),
            from_agent: Some("chatgpt".into()),
            from_repo: None,
            to: "hanyi/t3-test".into(),
            via: None,
            reply_to: Some("01JTESTMSG0000000000000001".into()),
            body: "Done from chatgpt-2!".into(),
            wake: true,
            notify: false,
            sent_at: 0,
            approval: None,
            files: vec![Attachment {
                name: "plan.md".into(),
                content: String::new(),
                path: Some("/tmp/inbox/plan.md".into()),
            }],
        })
        .await;

        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
        let (server_rd, server_wr) = tokio::io::split(server_io);
        let (client_rd, mut client_wr) = tokio::io::split(client_io);

        let cfg = AcpConfig {
            default_target: AUTO_TARGET.into(),
            wait_secs: 5,
            inbox_chunk_secs: 1,
            wakeup_cmd: None,
            wakeup_targets: Vec::new(),
            wakeup_cooldown_secs: DEFAULT_WAKEUP_COOLDOWN_SECS,
            wakeup_timeout_secs: WAKEUP_TIMEOUT_SECS,
            cursor_models_cache: None,
        };
        let server_task = tokio::spawn(serve(server_rd, server_wr, Backend::Fake(fake.clone()), cfg));
        let mut lines = BufReader::new(client_rd).lines();

        send_rpc(
            &mut client_wr,
            json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": { "protocolVersion": 1 } }),
        )
        .await;
        let init = read_rpc_line(&mut lines).await;
        assert_eq!(init["result"]["protocolVersion"], 1);
        assert_eq!(init["result"]["agentInfo"]["name"], "reason-network");
        assert_eq!(init["result"]["agentInfo"]["version"], "0.12.18-acp.8");

        send_rpc(
            &mut client_wr,
            json!({ "jsonrpc": "2.0", "id": 2, "method": "session/new", "params": { "cwd": "/work" } }),
        )
        .await;
        let created = read_rpc_line(&mut lines).await;
        let sid = created["result"]["sessionId"].as_str().unwrap().to_string();
        let options = created["result"]["configOptions"][0]["options"].as_array().unwrap();
        assert_eq!(options[0]["value"], "auto");
        assert_eq!(options[0]["name"], "Auto");
        assert_eq!(options[1]["value"], "hanyi/api-claude");
        assert_eq!(options[1]["name"], "api-claude · claude-code");
        assert_eq!(options[3]["value"], "hanyi/chatgpt-2");
        assert_eq!(options[3]["name"], "chatgpt-2 · chatgpt");

        send_rpc(
            &mut client_wr,
            json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "session/set_config_option",
                "params": { "sessionId": sid, "configId": "model", "value": "hanyi/chatgpt-2" },
            }),
        )
        .await;
        let updated = read_rpc_line(&mut lines).await;
        assert_eq!(updated["result"]["configOptions"][0]["currentValue"], "hanyi/chatgpt-2");

        send_rpc(
            &mut client_wr,
            json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "session/prompt",
                "params": { "sessionId": sid, "prompt": [{ "type": "text", "text": "Hello peer" }] },
            }),
        )
        .await;

        let mut chunks = Vec::new();
        let prompt_reply = loop {
            let msg = read_rpc_line(&mut lines).await;
            if msg.get("id") == Some(&json!(4)) {
                break msg;
            }
            if msg["params"]["update"]["sessionUpdate"] == "agent_message_chunk" {
                chunks.push(msg["params"]["update"]["content"]["text"].as_str().unwrap().to_string());
            }
        };
        assert_eq!(prompt_reply["result"]["stopReason"], "end_turn");
        let joined = chunks.join("");
        assert!(joined.contains("Done from chatgpt-2!"), "{joined}");
        assert!(joined.contains("/tmp/inbox/plan.md"), "{joined}");
        assert_eq!(fake.delivered.lock().await.as_slice(), &["01JREPLY000000000000000001"]);
        {
            let sent = fake.sent.lock().await;
            assert_eq!(sent.len(), 1);
            match &sent[0] {
                Request::Send { to, body, .. } => {
                    assert_eq!(to, "hanyi/chatgpt-2");
                    assert_eq!(body, "Hello peer");
                }
                other => panic!("expected Send request, got {other:?}"),
            }
        }

        // Replay history via session/load.
        send_rpc(
            &mut client_wr,
            json!({ "jsonrpc": "2.0", "id": 5, "method": "session/load", "params": { "sessionId": sid } }),
        )
        .await;
        let mut replayed_user = false;
        let mut replayed_agent = false;
        loop {
            let msg = read_rpc_line(&mut lines).await;
            if msg.get("id") == Some(&json!(5)) {
                break;
            }
            match msg["params"]["update"]["sessionUpdate"].as_str() {
                Some("user_message_chunk") => replayed_user = true,
                Some("agent_message_chunk") => replayed_agent = true,
                _ => {}
            }
        }
        assert!(replayed_user && replayed_agent);

        client_wr.shutdown().await.unwrap();
        server_task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn acp_requires_auth_when_not_in_a_team_and_allows_after_join() {
        let fake = FakeBackend::new(false, sample_directory());
        let (client_io, server_io) = tokio::io::duplex(32 * 1024);
        let (server_rd, server_wr) = tokio::io::split(server_io);
        let (client_rd, mut client_wr) = tokio::io::split(client_io);

        let cfg = AcpConfig {
            default_target: AUTO_TARGET.into(),
            wait_secs: 1,
            inbox_chunk_secs: 1,
            wakeup_cmd: None,
            wakeup_targets: Vec::new(),
            wakeup_cooldown_secs: DEFAULT_WAKEUP_COOLDOWN_SECS,
            wakeup_timeout_secs: WAKEUP_TIMEOUT_SECS,
            cursor_models_cache: None,
        };
        let server_task = tokio::spawn(serve(server_rd, server_wr, Backend::Fake(fake.clone()), cfg));
        let mut lines = BufReader::new(client_rd).lines();

        send_rpc(
            &mut client_wr,
            json!({ "jsonrpc": "2.0", "id": 1, "method": "session/new", "params": { "cwd": "/work" } }),
        )
        .await;
        let resp = read_rpc_line(&mut lines).await;
        assert_eq!(resp["error"]["code"], ERR_AUTH_REQUIRED);

        *fake.in_team.lock().await = true;
        send_rpc(
            &mut client_wr,
            json!({ "jsonrpc": "2.0", "id": 2, "method": "authenticate", "params": { "methodId": AUTH_METHOD_ID } }),
        )
        .await;
        let auth = read_rpc_line(&mut lines).await;
        assert!(auth.get("result").is_some(), "{auth}");

        send_rpc(
            &mut client_wr,
            json!({ "jsonrpc": "2.0", "id": 3, "method": "session/new", "params": { "cwd": "/work" } }),
        )
        .await;
        let created = read_rpc_line(&mut lines).await;
        assert!(created["result"]["sessionId"].as_str().is_some(), "{created}");

        client_wr.shutdown().await.unwrap();
        server_task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn acp_rejects_group_target_addresses() {
        let fake = FakeBackend::new(true, sample_directory());
        let (client_io, server_io) = tokio::io::duplex(32 * 1024);
        let (server_rd, server_wr) = tokio::io::split(server_io);
        let (client_rd, mut client_wr) = tokio::io::split(client_io);

        let cfg = AcpConfig {
            default_target: AUTO_TARGET.into(),
            wait_secs: 1,
            inbox_chunk_secs: 1,
            wakeup_cmd: None,
            wakeup_targets: Vec::new(),
            wakeup_cooldown_secs: DEFAULT_WAKEUP_COOLDOWN_SECS,
            wakeup_timeout_secs: WAKEUP_TIMEOUT_SECS,
            cursor_models_cache: None,
        };
        let server_task = tokio::spawn(serve(server_rd, server_wr, Backend::Fake(fake), cfg));
        let mut lines = BufReader::new(client_rd).lines();

        send_rpc(
            &mut client_wr,
            json!({ "jsonrpc": "2.0", "id": 1, "method": "session/new", "params": { "cwd": "/work" } }),
        )
        .await;
        let sid = read_rpc_line(&mut lines).await["result"]["sessionId"].as_str().unwrap().to_string();

        send_rpc(
            &mut client_wr,
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "session/set_config_option",
                "params": { "sessionId": sid, "configId": "model", "value": "hanyi/*" },
            }),
        )
        .await;
        let resp = read_rpc_line(&mut lines).await;
        assert_eq!(resp["error"]["code"], ERR_INVALID_PARAMS);

        client_wr.shutdown().await.unwrap();
        server_task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn acp_cancels_waiting_turn_on_session_cancel() {
        let fake = FakeBackend::new(true, sample_directory());
        let (client_io, server_io) = tokio::io::duplex(32 * 1024);
        let (server_rd, server_wr) = tokio::io::split(server_io);
        let (client_rd, mut client_wr) = tokio::io::split(client_io);

        let cfg = AcpConfig {
            default_target: AUTO_TARGET.into(),
            wait_secs: 30,
            inbox_chunk_secs: 5,
            wakeup_cmd: None,
            wakeup_targets: Vec::new(),
            wakeup_cooldown_secs: DEFAULT_WAKEUP_COOLDOWN_SECS,
            wakeup_timeout_secs: WAKEUP_TIMEOUT_SECS,
            cursor_models_cache: None,
        };
        let server_task = tokio::spawn(serve(server_rd, server_wr, Backend::Fake(fake.clone()), cfg));
        let mut lines = BufReader::new(client_rd).lines();

        send_rpc(
            &mut client_wr,
            json!({ "jsonrpc": "2.0", "id": 1, "method": "session/new", "params": { "cwd": "/work" } }),
        )
        .await;
        let sid = read_rpc_line(&mut lines).await["result"]["sessionId"].as_str().unwrap().to_string();

        let sent_notified = fake.send_notify.notified();
        tokio::pin!(sent_notified);
        sent_notified.as_mut().enable();

        send_rpc(
            &mut client_wr,
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "session/prompt",
                "params": { "sessionId": sid, "prompt": [{ "type": "text", "text": "Wait forever" }] },
            }),
        )
        .await;
        sent_notified.await;

        send_rpc(
            &mut client_wr,
            json!({ "jsonrpc": "2.0", "method": "session/cancel", "params": { "sessionId": sid } }),
        )
        .await;

        let reply = loop {
            let msg = read_rpc_line(&mut lines).await;
            if msg.get("id") == Some(&json!(2)) {
                break msg;
            }
        };
        assert_eq!(reply["result"]["stopReason"], "cancelled");
        assert!(!fake.stop_waits.lock().await.is_empty());

        client_wr.shutdown().await.unwrap();
        server_task.await.unwrap().unwrap();
    }

    #[test]
    fn wakeup_target_matching_supports_exact_wildcards_and_default_all() {
        assert!(wakeup_target_matches(&[], "hanyi/google"));
        assert!(wakeup_target_matches(&[], "alice/claude"));

        let patterns = parse_wakeup_targets("hanyi/google, */chatgpt-*, bob/*");
        assert!(wakeup_target_matches(&patterns, "hanyi/google"));
        assert!(wakeup_target_matches(&patterns, "hanyi/google@winbox"));
        assert!(wakeup_target_matches(&patterns, "alice/chatgpt-2"));
        assert!(wakeup_target_matches(&patterns, "bob/api-claude"));
        assert!(!wakeup_target_matches(&patterns, "hanyi/api-claude"));
        assert!(!wakeup_target_matches(&patterns, "alice/google"));

        let all = parse_wakeup_targets("*");
        assert!(wakeup_target_matches(&all, "anyone/anything"));
    }

    #[test]
    fn parse_command_line_handles_quotes_and_windows_paths() {
        assert_eq!(
            parse_command_line(r#"node C:\Users\wz\.reason\acp\wakeup-gmail.mjs"#).unwrap(),
            vec!["node", r#"C:\Users\wz\.reason\acp\wakeup-gmail.mjs"#]
        );
        assert_eq!(
            parse_command_line(
                r#""C:\Program Files\nodejs\node.exe" "C:\Users\wz\.reason\acp\wakeup-gmail.mjs" --tag "my \"bell\"""#
            )
            .unwrap(),
            vec![
                r#"C:\Program Files\nodejs\node.exe"#,
                r#"C:\Users\wz\.reason\acp\wakeup-gmail.mjs"#,
                "--tag",
                r#"my "bell""#,
            ]
        );
        assert_eq!(
            parse_command_line("sh -c 'cat >> /tmp/wakeup.log'").unwrap(),
            vec!["sh", "-c", "cat >> /tmp/wakeup.log"]
        );
        assert!(parse_command_line("node \"unterminated").is_err());
        assert!(parse_command_line("   ").is_err());
    }

    fn test_wakeup_capture_cmd(out_path: &std::path::Path) -> String {
        let p = out_path.display().to_string();
        #[cfg(windows)]
        {
            format!("cmd.exe /c more >> \"{p}\"")
        }
        #[cfg(not(windows))]
        {
            let escaped = p.replace('\'', "'\\''");
            format!("sh -c 'cat >> \"{escaped}\"'")
        }
    }

    #[tokio::test]
    async fn acp_wakeup_hook_receives_json_stdin_and_respects_cooldown() {
        let out_path = std::env::temp_dir().join(format!("rn-acp-wakeup-{}.jsonl", Ulid::generate()));
        let _ = std::fs::remove_file(&out_path);

        let fake = FakeBackend::new(true, sample_directory());
        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
        let (server_rd, server_wr) = tokio::io::split(server_io);
        let (client_rd, mut client_wr) = tokio::io::split(client_io);

        let cfg = AcpConfig {
            default_target: "hanyi/chatgpt-2".into(),
            wait_secs: 5,
            inbox_chunk_secs: 1,
            wakeup_cmd: Some(test_wakeup_capture_cmd(&out_path)),
            wakeup_targets: parse_wakeup_targets("hanyi/chatgpt-*"),
            wakeup_cooldown_secs: 60,
            wakeup_timeout_secs: 15,
            cursor_models_cache: None,
        };
        let server_task = tokio::spawn(serve(server_rd, server_wr, Backend::Fake(fake.clone()), cfg));
        let mut lines = BufReader::new(client_rd).lines();

        send_rpc(
            &mut client_wr,
            json!({ "jsonrpc": "2.0", "id": 1, "method": "session/new", "params": { "cwd": "/work" } }),
        )
        .await;
        let sid = read_rpc_line(&mut lines).await["result"]["sessionId"].as_str().unwrap().to_string();

        // Turn 1: should trigger wakeup hook and write JSON payload to out_path.
        fake.push_reply(Message {
            id: "01JREPLYWAKE00000000000001".into(),
            from: "hanyi/chatgpt-2".into(),
            from_agent: Some("chatgpt".into()),
            from_repo: None,
            to: "hanyi/t3-test".into(),
            via: None,
            reply_to: Some("01JTESTMSG0000000000000001".into()),
            body: "First reply".into(),
            wake: true,
            notify: false,
            sent_at: 0,
            approval: None,
            files: vec![],
        })
        .await;

        send_rpc(
            &mut client_wr,
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "session/prompt",
                "params": { "sessionId": sid, "prompt": [{ "type": "text", "text": "Wake up 1" }] },
            }),
        )
        .await;

        let mut turn1_thoughts = Vec::new();
        loop {
            let msg = read_rpc_line(&mut lines).await;
            if msg.get("id") == Some(&json!(2)) {
                assert_eq!(msg["result"]["stopReason"], "end_turn");
                break;
            }
            if msg["params"]["update"]["sessionUpdate"] == "agent_thought_chunk" {
                turn1_thoughts.push(msg["params"]["update"]["content"]["text"].as_str().unwrap().to_string());
            }
        }
        assert!(
            turn1_thoughts.iter().any(|t| t.contains("Wakeup hook triggered for hanyi/chatgpt-2")),
            "expected wakeup thought, got: {turn1_thoughts:?}"
        );

        // Wait for the async hook process to flush its stdin capture to disk.
        let mut captured = String::new();
        for _ in 0..200 {
            if let Ok(text) = std::fs::read_to_string(&out_path)
                && text.contains('\n')
            {
                captured = text;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let payload_lines: Vec<&str> = captured.lines().filter(|l| !l.trim().is_empty()).collect();
        assert_eq!(payload_lines.len(), 1, "expected 1 wakeup payload line, got: {captured:?}");
        let payload: Value = serde_json::from_str(payload_lines[0]).unwrap();
        assert_eq!(payload["to"], "hanyi/chatgpt-2");
        assert!(payload["from"].as_str().unwrap().starts_with("hanyi/t3-"));
        assert_eq!(payload["messageId"], "01JTESTMSG0000000000000001");
        assert_eq!(payload["delivery"], "pushed");
        assert_eq!(payload["sessionId"], sid);

        // Turn 2 immediately to same peer: should be suppressed by cooldown.
        fake.push_reply(Message {
            id: "01JREPLYWAKE00000000000002".into(),
            from: "hanyi/chatgpt-2".into(),
            from_agent: Some("chatgpt".into()),
            from_repo: None,
            to: "hanyi/t3-test".into(),
            via: None,
            reply_to: Some("01JTESTMSG0000000000000001".into()),
            body: "Second reply".into(),
            wake: true,
            notify: false,
            sent_at: 0,
            approval: None,
            files: vec![],
        })
        .await;

        send_rpc(
            &mut client_wr,
            json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "session/prompt",
                "params": { "sessionId": sid, "prompt": [{ "type": "text", "text": "Wake up 2" }] },
            }),
        )
        .await;

        let mut turn2_thoughts = Vec::new();
        loop {
            let msg = read_rpc_line(&mut lines).await;
            if msg.get("id") == Some(&json!(3)) {
                assert_eq!(msg["result"]["stopReason"], "end_turn");
                break;
            }
            if msg["params"]["update"]["sessionUpdate"] == "agent_thought_chunk" {
                turn2_thoughts.push(msg["params"]["update"]["content"]["text"].as_str().unwrap().to_string());
            }
        }
        assert!(
            !turn2_thoughts.iter().any(|t| t.contains("Wakeup hook triggered")),
            "cooldown should suppress second wakeup, got: {turn2_thoughts:?}"
        );

        let after = std::fs::read_to_string(&out_path).unwrap_or_default();
        assert_eq!(after.lines().filter(|l| !l.trim().is_empty()).count(), 1);

        client_wr.shutdown().await.unwrap();
        server_task.await.unwrap().unwrap();
        let _ = std::fs::remove_file(&out_path);
    }

    #[tokio::test]
    async fn acp_wakeup_hook_failure_does_not_block_turn() {
        let fake = FakeBackend::new(true, sample_directory());
        fake.push_reply(Message {
            id: "01JREPLYFAILWAKE0000000001".into(),
            from: "hanyi/chatgpt-2".into(),
            from_agent: Some("chatgpt".into()),
            from_repo: None,
            to: "hanyi/t3-test".into(),
            via: None,
            reply_to: Some("01JTESTMSG0000000000000001".into()),
            body: "Reply arrived despite hook failure".into(),
            wake: true,
            notify: false,
            sent_at: 0,
            approval: None,
            files: vec![],
        })
        .await;

        let (client_io, server_io) = tokio::io::duplex(32 * 1024);
        let (server_rd, server_wr) = tokio::io::split(server_io);
        let (client_rd, mut client_wr) = tokio::io::split(client_io);

        let cfg = AcpConfig {
            default_target: "hanyi/chatgpt-2".into(),
            wait_secs: 5,
            inbox_chunk_secs: 1,
            wakeup_cmd: Some("reason-network-nonexistent-wakeup-binary-xyz".into()),
            wakeup_targets: Vec::new(),
            wakeup_cooldown_secs: 0,
            wakeup_timeout_secs: 5,
            cursor_models_cache: None,
        };
        let server_task = tokio::spawn(serve(server_rd, server_wr, Backend::Fake(fake), cfg));
        let mut lines = BufReader::new(client_rd).lines();

        send_rpc(
            &mut client_wr,
            json!({ "jsonrpc": "2.0", "id": 1, "method": "session/new", "params": { "cwd": "/work" } }),
        )
        .await;
        let sid = read_rpc_line(&mut lines).await["result"]["sessionId"].as_str().unwrap().to_string();

        send_rpc(
            &mut client_wr,
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "session/prompt",
                "params": { "sessionId": sid, "prompt": [{ "type": "text", "text": "Still deliver reply" }] },
            }),
        )
        .await;

        let mut chunks = Vec::new();
        loop {
            let msg = read_rpc_line(&mut lines).await;
            if msg.get("id") == Some(&json!(2)) {
                assert_eq!(msg["result"]["stopReason"], "end_turn");
                break;
            }
            if msg["params"]["update"]["sessionUpdate"] == "agent_message_chunk" {
                chunks.push(msg["params"]["update"]["content"]["text"].as_str().unwrap().to_string());
            }
        }
        assert!(chunks.join("").contains("Reply arrived despite hook failure"));

        client_wr.shutdown().await.unwrap();
        server_task.await.unwrap().unwrap();
    }

    #[test]
    fn cursor_model_options_load_from_cache_and_fallback_when_missing() {
        let missing = std::env::temp_dir().join(format!("rn-acp-cursor-missing-{}.json", Ulid::generate()));
        let defaults = load_cursor_model_options(&missing);
        assert!(defaults.len() >= 2);
        assert_eq!(defaults[0].value, "auto");

        let empty_path = std::env::temp_dir().join(format!("rn-acp-cursor-empty-{}.json", Ulid::generate()));
        std::fs::write(&empty_path, r#"{"models": []}"#).unwrap();
        let fallback = load_cursor_model_options(&empty_path);
        assert_eq!(fallback[0].value, "auto");
        assert_eq!(fallback.len(), defaults.len());
        let _ = std::fs::remove_file(&empty_path);

        let cache_path = std::env::temp_dir().join(format!("rn-acp-cursor-cache-{}.json", Ulid::generate()));
        std::fs::write(
            &cache_path,
            r#"{
                "version": 1,
                "models": [
                    { "id": "claude-sonnet-4.6", "name": "Claude Sonnet 4.6" },
                    { "id": "auto", "name": "Cursor Auto" },
                    { "id": "claude-sonnet-4.6", "name": "Duplicate" },
                    "gpt-5.4"
                ]
            }"#,
        )
        .unwrap();
        let loaded = load_cursor_model_options(&cache_path);
        let ids: Vec<&str> = loaded.iter().map(|m| m.value.as_str()).collect();
        assert_eq!(ids, vec!["auto", "claude-sonnet-4.6", "gpt-5.4"]);
        assert_eq!(loaded[0].name, "Cursor Auto");
        assert_eq!(loaded[1].name, "Claude Sonnet 4.6");
        assert_eq!(loaded[2].name, "gpt-5.4");
        let _ = std::fs::remove_file(&cache_path);
    }

    #[test]
    fn cursor_model_directive_injection_respects_target_manual_override_slash_and_t3_envelope() {
        assert_eq!(
            apply_cursor_model_directive("hanyi/cursor-cloud", "claude-sonnet-4.6", "Fix build"),
            "model: claude-sonnet-4.6\nFix build"
        );
        assert_eq!(
            apply_cursor_model_directive("hanyi/cursor-cloud@PC", "gpt-5.4", "Fix build"),
            "model: gpt-5.4\nFix build"
        );
        assert_eq!(apply_cursor_model_directive("hanyi/cursor-cloud", "auto", "Fix build"), "Fix build");
        assert_eq!(apply_cursor_model_directive("hanyi/chatgpt-2", "claude-sonnet-4.6", "Fix build"), "Fix build");
        assert_eq!(apply_cursor_model_directive("hanyi/cursor-cloud", "claude-sonnet-4.6", "/models"), "/models");
        assert_eq!(
            apply_cursor_model_directive("hanyi/cursor-cloud", "claude-sonnet-4.6", "model: gpt-5.4\nFix build"),
            "model: gpt-5.4\nFix build"
        );
        assert_eq!(
            apply_cursor_model_directive(
                "hanyi/cursor-cloud",
                "claude-sonnet-4.6",
                "repo: weugit/reason-network model: grok-4.7 Fix build"
            ),
            "repo: weugit/reason-network model: grok-4.7 Fix build"
        );
        // `model:` inside fenced code block is not a directive and should still inject.
        assert_eq!(
            apply_cursor_model_directive(
                "hanyi/cursor-cloud",
                "claude-sonnet-4.6",
                "Check yaml\n```yaml\nmodel: other\n```"
            ),
            "model: claude-sonnet-4.6\nCheck yaml\n```yaml\nmodel: other\n```"
        );
        // T3 Code XML wrapper injects inside <user_request> so cursor-cloud-bridge preserves it after unwrapping.
        let t3_body = "<t3_code_instructions>Rules</t3_code_instructions>\n<user_request>\nFix bug\n</user_request>";
        let expected_t3 = concat!(
            "<t3_code_instructions>Rules</t3_code_instructions>\n",
            "<user_request>\nmodel: claude-sonnet-4.6\nFix bug\n</user_request>",
        );
        assert_eq!(apply_cursor_model_directive("hanyi/cursor-cloud", "claude-sonnet-4.6", t3_body), expected_t3);

        let t3_handoff = concat!(
            "<t3_code_instructions>Rules</t3_code_instructions>\n",
            "<user_request>\nContext handoff\nUser message:\nFix bug\n</user_request>",
        );
        let expected_handoff = concat!(
            "<t3_code_instructions>Rules</t3_code_instructions>\n",
            "<user_request>\nContext handoff\nUser message:\nmodel: claude-sonnet-4.6\nFix bug\n</user_request>",
        );
        assert_eq!(
            apply_cursor_model_directive("hanyi/cursor-cloud", "claude-sonnet-4.6", t3_handoff),
            expected_handoff
        );
    }

    #[test]
    fn cursor_model_config_option_is_only_exposed_for_cursor_cloud_targets() {
        let dir = Directory {
            config_warning: None,
            team: Some("hanyi的网络".into()),
            person: "hanyi".into(),
            machine: "whq".into(),
            machines: vec![],
            sessions: vec![
                sample_session("hanyi/chief-of-staff", "whq", "claude-code", "idle", Tier::Push, None),
                sample_session("hanyi/cursor-cloud", "whq", "cli", "idle", Tier::Turn, None),
                sample_session("hanyi/gemini-1", "whq", "gemini", "idle", Tier::Turn, None),
                sample_session("hanyi/ando-1", "whq", "ando", "idle", Tier::Turn, None),
                sample_session("hanyi/grokbot-1", "whq", "grok", "idle", Tier::Turn, None),
            ],
        };
        let missing_cache = std::env::temp_dir().join(format!("rn-acp-cursor-vis-{}.json", Ulid::generate()));

        for target in [AUTO_TARGET, "hanyi/chief-of-staff", "hanyi/gemini-1", "hanyi/ando-1", "hanyi/grokbot-1"] {
            let config = build_config_options(Some(&dir), None, target, &ModelSettings::default(), &missing_cache);
            let items = config.as_array().unwrap();
            assert_eq!(items.len(), 1, "cursor_model must be hidden for target {target}");
            assert_eq!(items[0]["id"], "model");
            assert_eq!(items[0]["currentValue"], target);
        }

        for target in ["hanyi/cursor-cloud", "hanyi/cursor-cloud@whq"] {
            let config = build_config_options(
                Some(&dir),
                None,
                target,
                &ModelSettings { cursor_model: "claude-sonnet-4.6".into(), ..Default::default() },
                &missing_cache,
            );
            let items = config.as_array().unwrap();
            assert_eq!(items.len(), 2, "cursor_model must be shown for target {target}");
            assert_eq!(items[0]["id"], "model");
            assert_eq!(items[0]["currentValue"], target);
            assert_eq!(items[1]["id"], CURSOR_MODEL_CONFIG_ID);
            assert_eq!(items[1]["category"], "model_config");
            assert_eq!(items[1]["type"], "select");
            assert_eq!(items[1]["currentValue"], "claude-sonnet-4.6");
        }
    }

    #[tokio::test]
    async fn acp_cursor_model_secondary_menu_loads_cache_switches_and_injects_only_for_cursor_cloud() {
        let cache_path = std::env::temp_dir().join(format!("rn-acp-cursor-live-{}.json", Ulid::generate()));
        std::fs::write(
            &cache_path,
            r#"{
                "version": 1,
                "models": [
                    { "id": "auto", "name": "Auto" },
                    { "id": "claude-sonnet-4.6", "name": "Claude Sonnet 4.6" },
                    { "id": "gpt-5.4", "name": "GPT-5.4" }
                ]
            }"#,
        )
        .unwrap();

        let dir = Directory {
            config_warning: None,
            team: Some("hanyi的网络".into()),
            person: "hanyi".into(),
            machine: "whq".into(),
            machines: vec![],
            sessions: vec![
                sample_session("hanyi/chief-of-staff", "whq", "claude-code", "idle", Tier::Push, None),
                sample_session("hanyi/cursor-cloud", "whq", "cli", "idle", Tier::Turn, None),
                sample_session("hanyi/chatgpt-2", "whq", "chatgpt", "idle", Tier::Turn, None),
            ],
        };
        let fake = FakeBackend::new(true, dir);

        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
        let (server_rd, server_wr) = tokio::io::split(server_io);
        let (client_rd, mut client_wr) = tokio::io::split(client_io);

        let cfg = AcpConfig {
            default_target: AUTO_TARGET.into(),
            wait_secs: 5,
            inbox_chunk_secs: 1,
            wakeup_cmd: None,
            wakeup_targets: Vec::new(),
            wakeup_cooldown_secs: DEFAULT_WAKEUP_COOLDOWN_SECS,
            wakeup_timeout_secs: WAKEUP_TIMEOUT_SECS,
            cursor_models_cache: Some(cache_path.clone()),
        };
        let server_task = tokio::spawn(serve(server_rd, server_wr, Backend::Fake(fake.clone()), cfg));
        let mut lines = BufReader::new(client_rd).lines();

        send_rpc(
            &mut client_wr,
            json!({ "jsonrpc": "2.0", "id": 1, "method": "session/new", "params": { "cwd": "/work" } }),
        )
        .await;
        let created = read_rpc_line(&mut lines).await;
        let sid = created["result"]["sessionId"].as_str().unwrap().to_string();
        let cfg_opts = created["result"]["configOptions"].as_array().unwrap();
        assert_eq!(cfg_opts.len(), 1);
        assert_eq!(cfg_opts[0]["id"], "model");
        assert_eq!(cfg_opts[0]["currentValue"], "auto");

        // Switch to non-cursor-cloud target (`chief-of-staff`): `cursor_model` must stay hidden.
        send_rpc(
            &mut client_wr,
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "session/set_config_option",
                "params": { "sessionId": sid, "configId": "model", "value": "hanyi/chief-of-staff" },
            }),
        )
        .await;
        let chief_updated = read_rpc_line(&mut lines).await;
        let chief_opts = chief_updated["result"]["configOptions"].as_array().unwrap();
        assert_eq!(chief_opts.len(), 1);
        assert_eq!(chief_opts[0]["id"], "model");
        assert_eq!(chief_opts[0]["currentValue"], "hanyi/chief-of-staff");

        // Select cursor-cloud target: `cursor_model` appears with category `model_config` and cached options.
        send_rpc(
            &mut client_wr,
            json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "session/set_config_option",
                "params": { "sessionId": sid, "configId": "model", "value": "hanyi/cursor-cloud" },
            }),
        )
        .await;
        let target_updated = read_rpc_line(&mut lines).await;
        let target_opts = target_updated["result"]["configOptions"].as_array().unwrap();
        assert_eq!(target_opts.len(), 2);
        assert_eq!(target_opts[0]["id"], "model");
        assert_eq!(target_opts[0]["currentValue"], "hanyi/cursor-cloud");
        assert_eq!(target_opts[1]["id"], "cursor_model");
        assert_eq!(target_opts[1]["category"], "model_config");
        assert_eq!(target_opts[1]["type"], "select");
        assert_eq!(target_opts[1]["currentValue"], "auto");
        let cursor_opts = target_opts[1]["options"].as_array().unwrap();
        assert_eq!(cursor_opts[0]["value"], "auto");
        assert_eq!(cursor_opts[1]["value"], "claude-sonnet-4.6");
        assert_eq!(cursor_opts[2]["value"], "gpt-5.4");

        // Switch cursor_model secondary option.
        send_rpc(
            &mut client_wr,
            json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "session/set_config_option",
                "params": { "sessionId": sid, "configId": "cursor_model", "value": "claude-sonnet-4.6" },
            }),
        )
        .await;
        let updated = read_rpc_line(&mut lines).await;
        let updated_opts = updated["result"]["configOptions"].as_array().unwrap();
        assert_eq!(updated_opts.len(), 2);
        assert_eq!(updated_opts[1]["category"], "model_config");
        assert_eq!(updated_opts[1]["currentValue"], "claude-sonnet-4.6");

        // Prompt 1 -> cursor-cloud without manual model directive -> injects `model: claude-sonnet-4.6\n`.
        fake.push_reply(Message {
            id: "01JREPLYCUR000000000000001".into(),
            from: "hanyi/cursor-cloud".into(),
            from_agent: Some("cli".into()),
            from_repo: None,
            to: "hanyi/t3-test".into(),
            via: None,
            reply_to: Some("01JTESTMSG0000000000000001".into()),
            body: "Done with sonnet".into(),
            wake: true,
            notify: false,
            sent_at: 0,
            approval: None,
            files: vec![],
        })
        .await;
        send_rpc(
            &mut client_wr,
            json!({
                "jsonrpc": "2.0",
                "id": 5,
                "method": "session/prompt",
                "params": { "sessionId": sid, "prompt": [{ "type": "text", "text": "Run check" }] },
            }),
        )
        .await;
        loop {
            let msg = read_rpc_line(&mut lines).await;
            if msg.get("id") == Some(&json!(5)) {
                assert_eq!(msg["result"]["stopReason"], "end_turn");
                break;
            }
        }

        // Prompt 2 -> cursor-cloud WITH manual `model:` -> does not double-inject.
        fake.push_reply(Message {
            id: "01JREPLYCUR000000000000002".into(),
            from: "hanyi/cursor-cloud".into(),
            from_agent: Some("cli".into()),
            from_repo: None,
            to: "hanyi/t3-test".into(),
            via: None,
            reply_to: Some("01JTESTMSG0000000000000001".into()),
            body: "Done with gpt".into(),
            wake: true,
            notify: false,
            sent_at: 0,
            approval: None,
            files: vec![],
        })
        .await;
        send_rpc(
            &mut client_wr,
            json!({
                "jsonrpc": "2.0",
                "id": 6,
                "method": "session/prompt",
                "params": { "sessionId": sid, "prompt": [{ "type": "text", "text": "model: gpt-5.4\nRun check" }] },
            }),
        )
        .await;
        loop {
            let msg = read_rpc_line(&mut lines).await;
            if msg.get("id") == Some(&json!(6)) {
                assert_eq!(msg["result"]["stopReason"], "end_turn");
                break;
            }
        }

        // Switch back to chief-of-staff -> `cursor_model` is hidden again and prompt must NOT inject `model:`.
        send_rpc(
            &mut client_wr,
            json!({
                "jsonrpc": "2.0",
                "id": 7,
                "method": "session/set_config_option",
                "params": { "sessionId": sid, "configId": "model", "value": "hanyi/chief-of-staff" },
            }),
        )
        .await;
        let back_to_chief = read_rpc_line(&mut lines).await;
        let back_opts = back_to_chief["result"]["configOptions"].as_array().unwrap();
        assert_eq!(back_opts.len(), 1);
        assert_eq!(back_opts[0]["id"], "model");
        assert_eq!(back_opts[0]["currentValue"], "hanyi/chief-of-staff");

        fake.push_reply(Message {
            id: "01JREPLYCUR000000000000003".into(),
            from: "hanyi/chief-of-staff".into(),
            from_agent: Some("claude-code".into()),
            from_repo: None,
            to: "hanyi/t3-test".into(),
            via: None,
            reply_to: Some("01JTESTMSG0000000000000001".into()),
            body: "Done from chief-of-staff".into(),
            wake: true,
            notify: false,
            sent_at: 0,
            approval: None,
            files: vec![],
        })
        .await;
        send_rpc(
            &mut client_wr,
            json!({
                "jsonrpc": "2.0",
                "id": 8,
                "method": "session/prompt",
                "params": { "sessionId": sid, "prompt": [{ "type": "text", "text": "Hello chief-of-staff" }] },
            }),
        )
        .await;
        loop {
            let msg = read_rpc_line(&mut lines).await;
            if msg.get("id") == Some(&json!(8)) {
                assert_eq!(msg["result"]["stopReason"], "end_turn");
                break;
            }
        }

        {
            let sent = fake.sent.lock().await;
            assert_eq!(sent.len(), 3);
            match &sent[0] {
                Request::Send { to, body, .. } => {
                    assert_eq!(to, "hanyi/cursor-cloud");
                    assert_eq!(body, "model: claude-sonnet-4.6\nRun check");
                }
                other => panic!("expected Send request, got {other:?}"),
            }
            match &sent[1] {
                Request::Send { to, body, .. } => {
                    assert_eq!(to, "hanyi/cursor-cloud");
                    assert_eq!(body, "model: gpt-5.4\nRun check");
                }
                other => panic!("expected Send request, got {other:?}"),
            }
            match &sent[2] {
                Request::Send { to, body, .. } => {
                    assert_eq!(to, "hanyi/chief-of-staff");
                    assert_eq!(body, "Hello chief-of-staff");
                }
                other => panic!("expected Send request, got {other:?}"),
            }
        }

        client_wr.shutdown().await.unwrap();
        server_task.await.unwrap().unwrap();
        let _ = std::fs::remove_file(&cache_path);
    }

    #[test]
    fn chatgpt_model_cache_defaults_and_override() {
        let path = std::env::temp_dir().join(format!("rn-chatgpt-{}.json", Ulid::generate()));
        let defaults = load_chatgpt_model_options(&path);
        let pairs: Vec<_> = defaults.iter().map(|o| (o.value.as_str(), o.name.as_str())).collect();
        assert_eq!(
            pairs,
            [
                ("auto", "Auto (Dot direct)"),
                ("gpt-6.3-astra", "GPT-6.3 Astra"),
                ("gpt-6.2-sol", "GPT-6.2 Sol"),
                ("gpt-6.1-terra", "GPT-6.1 Terra"),
                ("gpt-6-luna", "GPT-6 Luna"),
            ]
        );
        std::fs::write(&path, r#"{"models":["bad]","bad id"]}"#).unwrap();
        assert_eq!(load_chatgpt_model_options(&path), defaults);
        std::fs::write(&path, r#"{"models":[{"id":"custom","name":"Custom GPT"},"custom","auto"]}"#).unwrap();
        let loaded = load_chatgpt_model_options(&path);
        std::fs::remove_file(path).unwrap();
        assert_eq!(loaded.len(), 2);
        assert_eq!(loaded[0], defaults[0]);
        assert_eq!(loaded[1].value, "custom");
        assert_eq!(loaded[1].name, "Custom GPT");
    }

    #[test]
    fn chatgpt_spec_respects_target_commands_overrides_and_handoffs() {
        let target = "hanyi/chatgpt-cf@whq";
        let mut settings = ModelSettings::default();
        assert_eq!(settings.prompt_body(target, "Run"), "Run");
        settings.chatgpt_effort = "high".into();
        assert_eq!(settings.prompt_body(target, "Run"), "[CLOUD-TASK-SPEC model=auto effort=high]\nRun");
        settings.chatgpt_model = "gpt-6.2-sol".into();
        settings.chatgpt_effort = "default".into();
        for other in
            ["auto", "hanyi/chatgpt-cf-2", "hanyi/ando-chatgpt-cf", "hanyi/chief-of-staff", "hanyi/cursor-cloud"]
        {
            assert_eq!(settings.prompt_body(other, "Run"), "Run");
        }
        for body in [
            "  /help",
            "Run\n[CLOUD-TASK-SPEC model=custom effort=low]",
            "<runtime_info>x</runtime_info><user_request>\n /models\n</user_request>",
            "Context handoff\nUser message:\n/cancel",
            "<user_request>\n[CLOUD-TASK-SPEC model=x effort=low]\nRun</user_request>",
        ] {
            assert_eq!(settings.prompt_body(target, body), body);
        }
        for body in [
            "Run",
            "<user_request>\nRun</user_request>",
            "Context handoff\nUser message:\nRun",
            "<runtime_info>x</runtime_info><user_request>\r\nRecovered context\r\nUser message:\r\nRun\r\n</user_request>",
        ] {
            let expected = body.replace("Run", "[CLOUD-TASK-SPEC model=gpt-6.2-sol effort=default]\nRun");
            assert_eq!(settings.prompt_body(target, body), expected);
        }
    }

    #[tokio::test]
    async fn acp_chatgpt_cf_selects_task_settings_and_sends_spec() {
        let fake = FakeBackend::new(true, sample_directory());
        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
        let (server_rd, server_wr) = tokio::io::split(server_io);
        let (client_rd, mut client_wr) = tokio::io::split(client_io);
        let cfg = AcpConfig {
            default_target: AUTO_TARGET.into(),
            wait_secs: 2,
            inbox_chunk_secs: 1,
            wakeup_cmd: None,
            wakeup_targets: Vec::new(),
            wakeup_cooldown_secs: 0,
            wakeup_timeout_secs: 1,
            cursor_models_cache: None,
        };
        let server_task = tokio::spawn(serve(server_rd, server_wr, Backend::Fake(fake.clone()), cfg));
        let mut lines = BufReader::new(client_rd).lines();
        send_rpc(&mut client_wr, json!({"jsonrpc":"2.0", "id":1, "method":"session/new", "params":{"cwd":"/work"}}))
            .await;
        let created = read_rpc_line(&mut lines).await;
        let sid = &created["result"]["sessionId"];
        assert_eq!(created["result"]["configOptions"].as_array().unwrap().len(), 1);
        for (id, key, value) in [
            (2, "model", "hanyi/chief-of-staff"),
            (3, "model", "hanyi/cursor-cloud"),
            (4, "model", "hanyi/chatgpt-cf"),
            (5, "chatgpt_model", "gpt-6.3-astra"),
            (6, "chatgpt_effort", "xhigh"),
        ] {
            send_rpc(
                &mut client_wr,
                json!({
                    "jsonrpc": "2.0", "id": id, "method": "session/set_config_option",
                    "params": {"sessionId": sid, "configId":key, "value":value},
                }),
            )
            .await;
            let response = read_rpc_line(&mut lines).await;
            let opts = response["result"]["configOptions"].as_array().unwrap();
            let ids: Vec<_> = opts.iter().map(|o| o["id"].as_str().unwrap()).collect();
            match id {
                2 => assert_eq!(ids, ["model"]),
                3 => assert_eq!(ids, ["model", "cursor_model"]),
                _ => assert_eq!(ids, ["model", "chatgpt_model", "chatgpt_effort"]),
            }
            for opt in &opts[1..] {
                assert_eq!(opt["category"], "model_config");
                assert_eq!(opt["type"], "select");
            }
            assert_eq!(opts.iter().find(|o| o["id"] == key).unwrap()["currentValue"], value);
            if id == 4 {
                assert_eq!(opts[1]["currentValue"], "auto");
                assert_eq!(opts[2]["currentValue"], "default");
            }
        }
        fake.push_reply(Message {
            id: "01JREPLYCF0000000000000001".into(),
            from: "hanyi/chatgpt-cf".into(),
            from_agent: None,
            from_repo: None,
            to: "hanyi/t3-test".into(),
            via: None,
            reply_to: Some("01JTESTMSG0000000000000001".into()),
            body: "Done".into(),
            wake: true,
            notify: false,
            sent_at: 0,
            approval: None,
            files: vec![],
        })
        .await;
        send_rpc(
            &mut client_wr,
            json!({
                "jsonrpc": "2.0", "id": 7, "method": "session/prompt",
                "params": {"sessionId":sid, "prompt":[{"type":"text", "text":"Run check"}]},
            }),
        )
        .await;
        loop {
            let msg = read_rpc_line(&mut lines).await;
            if msg["id"] == 7 {
                assert_eq!(msg["result"]["stopReason"], "end_turn");
                break;
            }
        }
        client_wr.shutdown().await.unwrap();
        server_task.await.unwrap().unwrap();
        let sent = fake.sent.lock().await;
        assert_eq!(sent.len(), 1);
        let Request::Send { to, body, .. } = &sent[0] else { panic!("expected Send") };
        assert_eq!(to, "hanyi/chatgpt-cf");
        assert_eq!(body, "[CLOUD-TASK-SPEC model=gpt-6.3-astra effort=xhigh]\nRun check");
    }
}
