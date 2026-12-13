//! `reason-network acp`: Agent Client Protocol (ACP v1) stdio server routing turns to agents on Reason Network.
//!
//! Exposes online Reason Network sessions dynamically as ACP `model` config options so ACP hosts (T3 Code, Zed,
//! DeepSeek Harness, Orca, OpenHands) can message and delegate to any reachable peer without hardcoding cloud vendors.

use crate::{client::Link, git, paths, proto::*, render, util};
use anyhow::{Result, bail};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    fmt::Write as _,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    sync::{Mutex, Notify, mpsc},
    task::JoinSet,
};
use ulid::Ulid;

const PROTOCOL_VERSION: u64 = 1;
const AUTH_METHOD_ID: &str = "reason-network-setup";
const AUTO_TARGET: &str = "auto";
const DEFAULT_WAIT_SECS: u64 = 300;
const INBOX_CHUNK_SECS: u64 = 15;
const MAX_FRAME_BYTES: u64 = 4 * 1024 * 1024;

const ERR_PARSE: i64 = -32700;
const ERR_INVALID_REQUEST: i64 = -32600;
const ERR_METHOD_NOT_FOUND: i64 = -32601;
const ERR_INVALID_PARAMS: i64 = -32602;
const ERR_INTERNAL: i64 = -32603;
const ERR_AUTH_REQUIRED: i64 = -32000;
const ERR_RESOURCE_NOT_FOUND: i64 = -32002;

#[derive(Clone)]
pub struct AcpConfig {
    pub default_target: String,
    pub wait_secs: u64,
    pub inbox_chunk_secs: u64,
}

impl AcpConfig {
    pub fn resolve(target: Option<String>, wait: Option<u64>) -> Self {
        let default_target = target
            .or_else(|| paths::env_var("ACP_TARGET").ok())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| AUTO_TARGET.to_string());
        let wait_secs = wait
            .or_else(|| paths::env_var("ACP_WAIT_SECS").ok().and_then(|s| s.trim().parse::<u64>().ok()))
            .unwrap_or(DEFAULT_WAIT_SECS);
        Self { default_target, wait_secs, inbox_chunk_secs: INBOX_CHUNK_SECS }
    }
}

pub async fn run(target: Option<String>, wait: Option<u64>) -> Result<()> {
    let config = AcpConfig::resolve(target, wait);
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

struct AcpSession {
    session_id: String,
    key: String,
    cwd: String,
    repo: Option<String>,
    target: String,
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
            "version": env!("CARGO_PKG_VERSION"),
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

    link.register(SessionReg {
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
    let config_options = build_config_options(dir.as_ref(), repo.as_deref(), &target);

    state.sessions.lock().await.insert(
        session_id.clone(),
        AcpSession {
            session_id: session_id.clone(),
            key,
            cwd,
            repo,
            target,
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
    let (key, repo, target, history) = {
        let sessions = state.sessions.lock().await;
        let s = sessions.get(&session_id).ok_or_else(|| RpcError::resource_not_found(&session_id))?;
        (s.key.clone(), s.repo.clone(), s.target.clone(), s.history.clone())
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
    let config_options = build_config_options(dir.as_ref(), repo.as_deref(), &target);
    Ok(json!({ "configOptions": config_options }))
}

async fn handle_session_resume(state: &Arc<State>, params: &Value) -> std::result::Result<Value, RpcError> {
    let session_id = required_session_id(params)?;
    let (key, repo, target) = {
        let mut sessions = state.sessions.lock().await;
        let s = sessions.get_mut(&session_id).ok_or_else(|| RpcError::resource_not_found(&session_id))?;
        s.closed = false;
        s.updated_at = now_iso8601();
        (s.key.clone(), s.repo.clone(), s.target.clone())
    };
    let dir = state.backend.who(Some(key)).await.ok();
    let config_options = build_config_options(dir.as_ref(), repo.as_deref(), &target);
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

    let (key, repo, target) = {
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
        }
        (s.key.clone(), s.repo.clone(), s.target.clone())
    };

    let dir = state.backend.who(Some(key)).await.ok();
    let config_options = build_config_options(dir.as_ref(), repo.as_deref(), &target);
    Ok(json!({ "configOptions": config_options }))
}

struct TurnInput {
    session_id: String,
    key: String,
    repo: Option<String>,
    configured_target: String,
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
            repo: s.repo.clone(),
            configured_target: s.target.clone(),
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

    let send_req = Request::Send {
        idempotency_key: Some(idempotency_key),
        purpose: Some("delegate".into()),
        from: input.key.clone(),
        to: resolved_target.clone(),
        body: body.clone(),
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
    description: Option<String>,
}

fn rank_candidates(dir: &Directory, local_repo: Option<&str>) -> Vec<TargetOption> {
    let live: Vec<&SessionInfo> = dir
        .sessions
        .iter()
        .filter(|s| !s.is_me && s.agent != "acp" && s.tier != Tier::None && s.status != "offline")
        .collect();

    let mut addr_counts: HashMap<&str, usize> = HashMap::new();
    for s in &live {
        *addr_counts.entry(s.address.as_str()).or_default() += 1;
    }

    let mut entries: Vec<(u8, u8, u8, TargetOption)> = live
        .into_iter()
        .map(|s| {
            let disambiguated = if addr_counts.get(s.address.as_str()).copied().unwrap_or(0) > 1 {
                format!("{}@{}", s.address, s.machine)
            } else {
                s.address.clone()
            };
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
            let name = format!("{} ({} · {} · {})", disambiguated, s.agent, s.status, s.tier.as_str());
            let mut desc_parts = Vec::new();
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
            let description = (!desc_parts.is_empty()).then(|| desc_parts.join(" — "));
            (tier_rank, repo_mismatch, status_rank, TargetOption { value: disambiguated, name, description })
        })
        .collect();

    entries.sort_by(|a, b| (a.0, a.1, a.2, &a.3.value).cmp(&(b.0, b.1, b.2, &b.3.value)));
    entries.into_iter().map(|(_, _, _, opt)| opt).collect()
}

fn build_config_options(dir: Option<&Directory>, local_repo: Option<&str>, current: &str) -> Value {
    let mut options = Vec::new();
    let candidates = dir.map(|d| rank_candidates(d, local_repo)).unwrap_or_default();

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
        "name": "Auto (Best Online Agent)",
        "description": auto_desc,
    }));

    for opt in candidates {
        options.push(json!({
            "value": opt.value,
            "name": opt.name,
            "description": opt.description,
        }));
    }

    json!([
        {
            "id": "model",
            "name": "Target Agent",
            "description": "Online Reason Network agent that receives prompts from this session",
            "category": "model",
            "type": "select",
            "currentValue": current,
            "options": options,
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

        let cfg = AcpConfig { default_target: AUTO_TARGET.into(), wait_secs: 5, inbox_chunk_secs: 1 };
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

        send_rpc(
            &mut client_wr,
            json!({ "jsonrpc": "2.0", "id": 2, "method": "session/new", "params": { "cwd": "/work" } }),
        )
        .await;
        let created = read_rpc_line(&mut lines).await;
        let sid = created["result"]["sessionId"].as_str().unwrap().to_string();
        let options = created["result"]["configOptions"][0]["options"].as_array().unwrap();
        assert_eq!(options[0]["value"], "auto");
        assert_eq!(options[1]["value"], "hanyi/api-claude");
        assert_eq!(options[3]["value"], "hanyi/chatgpt-2");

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

        let cfg = AcpConfig { default_target: AUTO_TARGET.into(), wait_secs: 1, inbox_chunk_secs: 1 };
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

        let cfg = AcpConfig { default_target: AUTO_TARGET.into(), wait_secs: 1, inbox_chunk_secs: 1 };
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

        let cfg = AcpConfig { default_target: AUTO_TARGET.into(), wait_secs: 30, inbox_chunk_secs: 5 };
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
}
