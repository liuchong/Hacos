use domain_proto::BRAND;
use futures_util::StreamExt;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio::sync::{Mutex, RwLock, broadcast};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use domain_proto::redaction::Redactor;

#[derive(Debug, Error)]
pub enum CollabServiceError {
    #[error("{0}")]
    BadRequest(String),
    #[error("{0}")]
    Transport(String),
    #[error("{0}")]
    PolicyBlocked(String),
    #[error("{0}")]
    Git(String),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CollabStoredConfig {
    pub hub_url: String,
    pub token: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub team_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor_id: Option<String>,
}

#[derive(Clone, Debug)]
pub struct CollabServiceOptions {
    pub config_path: PathBuf,
    pub disable_websocket: bool,
    pub disable_heartbeat: bool,
}

impl Default for CollabServiceOptions {
    fn default() -> Self {
        Self {
            config_path: default_collab_config_path(),
            disable_websocket: false,
            disable_heartbeat: false,
        }
    }
}

impl CollabServiceOptions {
    pub fn from_data_dir(data_dir: &Path) -> Self {
        let config_path = env_non_empty("HACOS_COLLAB_CONFIG_PATH")
            .map(PathBuf::from)
            .unwrap_or_else(|| data_dir.join("collab").join("config.json"));
        Self {
            config_path,
            disable_websocket: false,
            disable_heartbeat: false,
        }
    }
}

pub fn default_collab_config_path() -> PathBuf {
    if let Some(override_path) = env_non_empty("HACOS_COLLAB_CONFIG_PATH") {
        return PathBuf::from(override_path);
    }
    if let Some(home) = env_non_empty("HACOS_HOME") {
        return PathBuf::from(home).join("collab").join("config.json");
    }
    let user_home = env_non_empty("HOME").unwrap_or_else(|| ".".to_string());
    PathBuf::from(user_home)
        .join(BRAND.data_dir)
        .join("collab")
        .join("config.json")
}

fn env_non_empty(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

#[derive(Default)]
struct CollabRuntimeState {
    config: Option<CollabStoredConfig>,
    config_loaded: bool,
    current_actor: Option<Value>,
    last_error: Option<String>,
}

struct CollabServiceInner {
    config_path: PathBuf,
    disable_websocket: bool,
    disable_heartbeat: bool,
    http: Client,
    state: RwLock<CollabRuntimeState>,
    events_tx: broadcast::Sender<Value>,
    ws_task: Mutex<Option<JoinHandle<()>>>,
    ws_generation: Mutex<u64>,
    heartbeat_task: Mutex<Option<JoinHandle<()>>>,
}

#[derive(Clone)]
pub struct CollabService {
    inner: Arc<CollabServiceInner>,
}

impl CollabService {
    pub fn new(options: CollabServiceOptions) -> Self {
        let http = Client::builder()
            .timeout(Duration::from_secs(15))
            .build()
            .unwrap_or_else(|_| Client::new());
        let (events_tx, _) = broadcast::channel(256);
        Self {
            inner: Arc::new(CollabServiceInner {
                config_path: options.config_path,
                disable_websocket: options.disable_websocket,
                disable_heartbeat: options.disable_heartbeat,
                http,
                state: RwLock::new(CollabRuntimeState::default()),
                events_tx,
                ws_task: Mutex::new(None),
                ws_generation: Mutex::new(0),
                heartbeat_task: Mutex::new(None),
            }),
        }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Value> {
        self.inner.events_tx.subscribe()
    }

    fn emit(&self, event: Value) {
        let _ = self.inner.events_tx.send(event);
    }

    pub async fn shutdown(&self) {
        if let Some(handle) = self.inner.ws_task.lock().await.take() {
            handle.abort();
        }
        if let Some(handle) = self.inner.heartbeat_task.lock().await.take() {
            handle.abort();
        }
    }

    async fn ensure_config_loaded(&self) -> Option<CollabStoredConfig> {
        {
            let guard = self.inner.state.read().await;
            if guard.config_loaded {
                return guard.config.clone();
            }
        }
        let disk_cfg = match tokio::fs::read_to_string(&self.inner.config_path).await {
            Ok(raw) => serde_json::from_str::<Value>(&raw).ok().and_then(|v| {
                let hub_url = v
                    .get("hubUrl")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())?
                    .trim_end_matches('/')
                    .to_string();
                let token = v
                    .get("token")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())?
                    .to_string();
                Some(CollabStoredConfig {
                    hub_url,
                    token,
                    team_id: opt_json_str(&v, "teamId"),
                    user_id: opt_json_str(&v, "userId"),
                    token_id: opt_json_str(&v, "tokenId"),
                    actor_id: opt_json_str(&v, "actorId"),
                })
            }),
            Err(_) => None,
        };

        let should_start_ws = {
            let mut guard = self.inner.state.write().await;
            if !guard.config_loaded {
                guard.config_loaded = true;
                guard.config = disk_cfg;
            }
            guard.config.clone()
        };

        if let Some(ref cfg) = should_start_ws
            && !self.inner.disable_websocket
        {
            self.ensure_websocket(cfg.clone(), false).await;
        }
        should_start_ws
    }

    async fn save_config(&self, next: CollabStoredConfig) -> Result<(), CollabServiceError> {
        if let Some(parent) = self.inner.config_path.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| CollabServiceError::Transport(format!("create collab config dir: {e}")))?;
        }
        let mut content = serde_json::to_string_pretty(&next)
            .map_err(|e| CollabServiceError::Transport(format!("serialize collab config: {e}")))?;
        content.push('\n');
        tokio::fs::write(&self.inner.config_path, content.as_bytes())
            .await
            .map_err(|e| CollabServiceError::Transport(format!("write collab config: {e}")))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = tokio::fs::set_permissions(
                &self.inner.config_path,
                std::fs::Permissions::from_mode(0o600),
            )
            .await;
        }
        let mut guard = self.inner.state.write().await;
        guard.config = Some(next);
        guard.config_loaded = true;
        Ok(())
    }

    async fn gepo_post(&self, path: &str, body: Value) -> Result<Value, CollabServiceError> {
        let cfg = self.ensure_config_loaded().await.ok_or_else(|| {
            CollabServiceError::BadRequest(
                "协作服务尚未配置，请先在协作设置中填写 Hub 地址与令牌。".to_string(),
            )
        })?;
        let url = format!("{}{}", cfg.hub_url, path);
        let resp = self
            .inner
            .http
            .post(&url)
            .bearer_auth(&cfg.token)
            .json(&body)
            .send()
            .await
            .map_err(|e| CollabServiceError::Transport(format!("Request to {path} failed: {e}")))?;
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| CollabServiceError::Transport(format!("Read response from {path}: {e}")))?;
        let data: Value = serde_json::from_str(&text).map_err(|_| {
            let preview: String = text.chars().take(200).collect();
            CollabServiceError::Transport(format!("HTTP {} from {path}: {preview}", status.as_u16()))
        })?;
        if !status.is_success() || data.get("ok").and_then(Value::as_bool) == Some(false) {
            let msg = data
                .get("error")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
                .unwrap_or_else(|| format!("Request to {path} failed with HTTP {}", status.as_u16()));
            return Err(CollabServiceError::Transport(msg));
        }
        Ok(data)
    }

    async fn ensure_websocket(&self, cfg: CollabStoredConfig, force_restart: bool) {
        if self.inner.disable_websocket {
            return;
        }
        let mut task_guard = self.inner.ws_task.lock().await;
        if let Some(ref handle) = *task_guard {
            if !force_restart && !handle.is_finished() {
                return;
            }
            handle.abort();
            *task_guard = None;
        }
        let mut gen_guard = self.inner.ws_generation.lock().await;
        *gen_guard = gen_guard.saturating_add(1);
        let generation = *gen_guard;
        drop(gen_guard);

        let service = self.clone();
        let handle = tokio::spawn(async move {
            service.run_ws_loop(cfg, generation).await;
        });
        *task_guard = Some(handle);
    }

    async fn run_ws_loop(&self, cfg: CollabStoredConfig, generation: u64) {
        let ws_base = to_ws_base(&cfg.hub_url);
        let ws_url = format!("{ws_base}/ws?token={}", urlencoding::encode(&cfg.token));
        loop {
            if *self.inner.ws_generation.lock().await != generation {
                break;
            }
            match tokio_tungstenite::connect_async(&ws_url).await {
                Ok((ws_stream, _)) => {
                    self.emit(json!({ "type": "ws.state", "connected": true }));
                    let (_, mut read) = ws_stream.split();
                    while let Some(item) = read.next().await {
                        match item {
                            Ok(WsMessage::Text(text)) => {
                                self.handle_ws_payload(text.as_str());
                            }
                            Ok(WsMessage::Binary(bytes)) => {
                                if let Ok(text) = std::str::from_utf8(&bytes) {
                                    self.handle_ws_payload(text);
                                }
                            }
                            Ok(WsMessage::Close(_)) | Err(_) => break,
                            Ok(_) => {}
                        }
                    }
                    self.emit(json!({ "type": "ws.state", "connected": false }));
                }
                Err(err) => {
                    self.emit(json!({
                        "type": "ws.state",
                        "connected": false,
                        "error": err.to_string(),
                    }));
                }
            }
            if *self.inner.ws_generation.lock().await != generation {
                break;
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    }

    fn handle_ws_payload(&self, raw: &str) {
        if let Ok(msg) = serde_json::from_str::<Value>(raw)
            && msg.get("type").and_then(Value::as_str) == Some("event")
            && let Some(event) = msg.get("event")
        {
            self.emit(json!({ "type": "hub.event", "event": event }));
        }
    }

    async fn start_heartbeat(&self) {
        if self.inner.disable_heartbeat {
            return;
        }
        let mut guard = self.inner.heartbeat_task.lock().await;
        if let Some(ref handle) = *guard
            && !handle.is_finished()
        {
            return;
        }
        let service = self.clone();
        *guard = Some(tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(45));
            ticker.tick().await;
            loop {
                ticker.tick().await;
                let actor_id = {
                    let guard = service.inner.state.read().await;
                    let Some(ref actor) = guard.current_actor else {
                        continue;
                    };
                    if actor.get("state").and_then(Value::as_str) == Some("offline") {
                        continue;
                    }
                    actor
                        .get("actor_id")
                        .and_then(Value::as_str)
                        .map(ToString::to_string)
                };
                let Some(actor_id) = actor_id else {
                    continue;
                };
                if let Ok(res) = service
                    .gepo_post("/actors/heartbeat", json!({ "actor_id": actor_id }))
                    .await
                    && let Some(actor) = res.get("actor").cloned()
                {
                    let mut guard = service.inner.state.write().await;
                    guard.current_actor = Some(actor);
                }
            }
        }));
    }

    async fn require_actor_id(&self, explicit: Option<&str>) -> Result<String, CollabServiceError> {
        if let Some(id) = explicit.map(str::trim).filter(|s| !s.is_empty()) {
            return Ok(id.to_string());
        }
        let guard = self.inner.state.read().await;
        if let Some(id) = guard
            .current_actor
            .as_ref()
            .and_then(|a| a.get("actor_id"))
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
        {
            return Ok(id.to_string());
        }
        if let Some(ref id) = guard.config.as_ref().and_then(|c| c.actor_id.clone())
            && !id.trim().is_empty()
        {
            return Ok(id.clone());
        }
        Err(CollabServiceError::BadRequest(
            "当前会话尚未注册协作身份，请先注册 Actor。".to_string(),
        ))
    }

    async fn viewer_actor_or(&self, explicit: Option<&str>) -> Option<String> {
        if let Some(id) = explicit.map(str::trim).filter(|s| !s.is_empty()) {
            return Some(id.to_string());
        }
        let guard = self.inner.state.read().await;
        guard
            .current_actor
            .as_ref()
            .and_then(|a| a.get("actor_id"))
            .and_then(Value::as_str)
            .map(ToString::to_string)
    }

    pub async fn get_status_snapshot(&self) -> Value {
        let Some(cfg) = self.ensure_config_loaded().await else {
            return json!({
                "configured": false,
                "connected": false,
            });
        };
        match self.gepo_post("/auth/whoami", json!({})).await {
            Ok(whoami) => {
                let user_id = whoami
                    .get("auth")
                    .and_then(|a| a.get("user_id"))
                    .and_then(Value::as_str)
                    .map(ToString::to_string);
                let team_id = whoami
                    .get("auth")
                    .and_then(|a| a.get("team_id"))
                    .and_then(Value::as_str)
                    .map(ToString::to_string);
                if cfg.user_id != user_id || cfg.team_id != team_id {
                    let mut next = cfg.clone();
                    next.user_id = user_id.clone();
                    next.team_id = team_id.clone();
                    let _ = self.save_config(next).await;
                }
                {
                    let mut guard = self.inner.state.write().await;
                    guard.last_error = None;
                }
                if !self.inner.disable_websocket {
                    self.ensure_websocket(cfg.clone(), false).await;
                }
                let actor = self.inner.state.read().await.current_actor.clone();
                let mut out = Map::new();
                out.insert("configured".to_string(), Value::Bool(true));
                out.insert("connected".to_string(), Value::Bool(true));
                out.insert("hubUrl".to_string(), Value::String(cfg.hub_url));
                if let Some(uid) = user_id {
                    out.insert("userId".to_string(), Value::String(uid));
                }
                if let Some(tid) = team_id {
                    out.insert("teamId".to_string(), Value::String(tid));
                }
                if let Some(act) = actor {
                    out.insert("actor".to_string(), act);
                }
                Value::Object(out)
            }
            Err(err) => {
                let msg = err.to_string();
                let actor = {
                    let mut guard = self.inner.state.write().await;
                    guard.last_error = Some(msg.clone());
                    guard.current_actor.clone()
                };
                let mut out = Map::new();
                out.insert("configured".to_string(), Value::Bool(true));
                out.insert("connected".to_string(), Value::Bool(false));
                out.insert("hubUrl".to_string(), Value::String(cfg.hub_url));
                if let Some(uid) = cfg.user_id {
                    out.insert("userId".to_string(), Value::String(uid));
                }
                if let Some(tid) = cfg.team_id {
                    out.insert("teamId".to_string(), Value::String(tid));
                }
                if let Some(act) = actor {
                    out.insert("actor".to_string(), act);
                }
                out.insert("lastError".to_string(), Value::String(msg));
                Value::Object(out)
            }
        }
    }

    pub async fn handle_request(&self, req: Value) -> Result<Value, CollabServiceError> {
        let req_type = req_str(&req, "type")?;
        match req_type {
            "status" => Ok(self.get_status_snapshot().await),

            "configure" => {
                let clean_url = req
                    .get("hubUrl")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .unwrap_or("")
                    .trim_end_matches('/')
                    .to_string();
                let clean_token = req
                    .get("token")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .unwrap_or("")
                    .to_string();
                if clean_url.is_empty() || clean_token.is_empty() {
                    return Err(CollabServiceError::BadRequest(
                        "Hub URL 与访问令牌不能为空。".to_string(),
                    ));
                }
                let prev = self.ensure_config_loaded().await;
                if let Some(handle) = self.inner.ws_task.lock().await.take() {
                    handle.abort();
                }
                let next_cfg = CollabStoredConfig {
                    hub_url: clean_url,
                    token: clean_token,
                    team_id: opt_json_str(&req, "teamId")
                        .or_else(|| prev.as_ref().and_then(|c| c.team_id.clone())),
                    user_id: opt_json_str(&req, "userId")
                        .or_else(|| prev.as_ref().and_then(|c| c.user_id.clone())),
                    token_id: prev.as_ref().and_then(|c| c.token_id.clone()),
                    actor_id: prev.as_ref().and_then(|c| c.actor_id.clone()),
                };
                self.save_config(next_cfg.clone()).await?;
                if !self.inner.disable_websocket {
                    self.ensure_websocket(next_cfg, true).await;
                }
                let snap = self.get_status_snapshot().await;
                self.emit(json!({ "type": "status.changed", "status": snap }));
                Ok(snap)
            }

            "register" => {
                let mut body = Map::new();
                if let Some(id) = opt_json_str(&req, "actorId") {
                    body.insert("actor_id".to_string(), Value::String(id));
                }
                body.insert(
                    "kind".to_string(),
                    Value::String(req_str(&req, "kind")?.to_string()),
                );
                body.insert(
                    "display_name".to_string(),
                    Value::String(req_str(&req, "displayName")?.to_string()),
                );
                if let Some(p) = opt_json_str(&req, "provider") {
                    body.insert("provider".to_string(), Value::String(p));
                }
                body.insert(
                    "capabilities".to_string(),
                    req.get("capabilities")
                        .filter(|v| v.is_array())
                        .cloned()
                        .unwrap_or_else(|| json!([])),
                );
                if let Some(t) = opt_json_str(&req, "currentTask") {
                    body.insert("current_task".to_string(), Value::String(t));
                }
                if let Some(ttl) = req.get("heartbeatTtlSec").and_then(Value::as_i64)
                    && ttl > 0
                {
                    body.insert("heartbeat_ttl_sec".to_string(), json!(ttl));
                }
                if let Some(s) = opt_json_str(&req, "state") {
                    body.insert("state".to_string(), Value::String(s));
                }

                let res = self.gepo_post("/actors/register", Value::Object(body)).await?;
                let actor = res
                    .get("actor")
                    .cloned()
                    .ok_or_else(|| CollabServiceError::Transport("missing actor in response".to_string()))?;
                let registered_actor_id = actor
                    .get("actor_id")
                    .and_then(Value::as_str)
                    .map(ToString::to_string);
                {
                    let mut guard = self.inner.state.write().await;
                    guard.current_actor = Some(actor.clone());
                }
                if let (Some(mut cfg), Some(aid)) = (self.ensure_config_loaded().await, registered_actor_id)
                    && cfg.actor_id.as_deref() != Some(aid.as_str())
                {
                    cfg.actor_id = Some(aid);
                    self.save_config(cfg).await?;
                }
                self.start_heartbeat().await;
                let snap = self.get_status_snapshot().await;
                self.emit(json!({ "type": "status.changed", "status": snap }));
                Ok(json!({ "actor": actor }))
            }

            "set_status" => {
                let actor_id = self
                    .require_actor_id(req.get("actorId").and_then(Value::as_str))
                    .await?;
                let mut body = Map::new();
                body.insert("actor_id".to_string(), Value::String(actor_id));
                if let Some(s) = opt_json_str(&req, "state") {
                    body.insert("state".to_string(), Value::String(s));
                }
                if let Some(ct) = req.get("currentTask")
                    && !ct.is_null()
                {
                    body.insert("current_task".to_string(), ct.clone());
                }
                if let Some(ttl) = req.get("heartbeatTtlSec").and_then(Value::as_i64)
                    && ttl > 0
                {
                    body.insert("heartbeat_ttl_sec".to_string(), json!(ttl));
                }
                let res = self.gepo_post("/actors/heartbeat", Value::Object(body)).await?;
                let actor = res
                    .get("actor")
                    .cloned()
                    .ok_or_else(|| CollabServiceError::Transport("missing actor in response".to_string()))?;
                {
                    let mut guard = self.inner.state.write().await;
                    if guard
                        .current_actor
                        .as_ref()
                        .and_then(|a| a.get("actor_id"))
                        .and_then(Value::as_str)
                        == actor.get("actor_id").and_then(Value::as_str)
                    {
                        guard.current_actor = Some(actor.clone());
                    }
                }
                let snap = self.get_status_snapshot().await;
                self.emit(json!({ "type": "status.changed", "status": snap }));
                Ok(json!({ "actor": actor }))
            }

            "discover" => {
                let mut body = Map::new();
                if let Some(v) = opt_json_str(&req, "kind") {
                    body.insert("kind".to_string(), Value::String(v));
                }
                if let Some(v) = opt_json_str(&req, "state") {
                    body.insert("state".to_string(), Value::String(v));
                }
                if let Some(v) = opt_json_str(&req, "capability") {
                    body.insert("capability".to_string(), Value::String(v));
                }
                if let Some(v) = opt_json_str(&req, "query") {
                    body.insert("query".to_string(), Value::String(v));
                }
                if let Some(v) = req.get("includeOffline").and_then(Value::as_bool) {
                    body.insert("include_offline".to_string(), Value::Bool(v));
                }
                let res = self.gepo_post("/actors/discover", Value::Object(body)).await?;
                Ok(json!({ "actors": res.get("actors").cloned().unwrap_or_else(|| json!([])) }))
            }

            "create_broadcast" => {
                let from_actor = self
                    .require_actor_id(req.get("fromActor").and_then(Value::as_str))
                    .await?;
                let mut body = Map::new();
                body.insert("from_actor".to_string(), Value::String(from_actor));
                body.insert(
                    "title".to_string(),
                    Value::String(req_str(&req, "title")?.to_string()),
                );
                body.insert(
                    "summary".to_string(),
                    Value::String(req_str(&req, "summary")?.to_string()),
                );
                body.insert(
                    "required_capabilities".to_string(),
                    req.get("requiredCapabilities")
                        .filter(|v| v.is_array())
                        .cloned()
                        .unwrap_or_else(|| json!([])),
                );
                if let Some(ttl) = req.get("leaseTtlSec").and_then(Value::as_i64)
                    && ttl > 0
                {
                    body.insert("lease_ttl_sec".to_string(), json!(ttl));
                }
                if let Some(v) = opt_json_str(&req, "imChatId") {
                    body.insert("im_chat_id".to_string(), Value::String(v));
                }
                if let Some(v) = opt_json_str(&req, "imMessageId") {
                    body.insert("im_message_id".to_string(), Value::String(v));
                }
                let res = self
                    .gepo_post("/broadcasts/create", Value::Object(body))
                    .await?;
                Ok(json!({ "broadcast": res.get("broadcast").cloned().unwrap_or(Value::Null) }))
            }

            "list_broadcasts" => {
                let mut body = Map::new();
                if let Some(s) = opt_json_str(&req, "state") {
                    body.insert("state".to_string(), Value::String(s));
                }
                let res = self.gepo_post("/broadcasts/list", Value::Object(body)).await?;
                Ok(json!({ "broadcasts": res.get("broadcasts").cloned().unwrap_or_else(|| json!([])) }))
            }

            "claim_broadcast" => {
                let actor_id = self
                    .require_actor_id(req.get("actorId").and_then(Value::as_str))
                    .await?;
                let mut body = Map::new();
                body.insert(
                    "broadcast_id".to_string(),
                    Value::String(req_str(&req, "broadcastId")?.to_string()),
                );
                body.insert("actor_id".to_string(), Value::String(actor_id));
                if let Some(ttl) = req.get("leaseTtlSec").and_then(Value::as_i64)
                    && ttl > 0
                {
                    body.insert("lease_ttl_sec".to_string(), json!(ttl));
                }
                let res = self.gepo_post("/broadcasts/claim", Value::Object(body)).await?;
                Ok(json!({ "broadcast": res.get("broadcast").cloned().unwrap_or(Value::Null) }))
            }

            "ack" => {
                let actor_id = self
                    .require_actor_id(req.get("actorId").and_then(Value::as_str))
                    .await?;
                let mut body = Map::new();
                body.insert(
                    "target_kind".to_string(),
                    Value::String(req_str(&req, "targetKind")?.to_string()),
                );
                body.insert(
                    "target_id".to_string(),
                    Value::String(req_str(&req, "targetId")?.to_string()),
                );
                body.insert("actor_id".to_string(), Value::String(actor_id));
                body.insert(
                    "decision".to_string(),
                    Value::String(req_str(&req, "decision")?.to_string()),
                );
                if let Some(n) = opt_json_str(&req, "note") {
                    body.insert("note".to_string(), Value::String(n));
                }
                let res = self.gepo_post("/broadcasts/ack", Value::Object(body)).await?;
                Ok(json!({ "ack": res.get("ack").cloned().unwrap_or(Value::Null) }))
            }

            "share_process" => {
                let owner_actor = self
                    .require_actor_id(req.get("ownerActor").and_then(Value::as_str))
                    .await?;
                let mut body = Map::new();
                if let Some(v) = opt_json_str(&req, "processId") {
                    body.insert("process_id".to_string(), Value::String(v));
                }
                body.insert("owner_actor".to_string(), Value::String(owner_actor));
                body.insert(
                    "title".to_string(),
                    Value::String(req_str(&req, "title")?.to_string()),
                );
                body.insert(
                    "summary".to_string(),
                    Value::String(req_str(&req, "summary")?.to_string()),
                );
                body.insert(
                    "visibility".to_string(),
                    Value::String(req_str(&req, "visibility")?.to_string()),
                );
                body.insert(
                    "state".to_string(),
                    Value::String(req_str(&req, "state")?.to_string()),
                );
                body.insert(
                    "participant_actors".to_string(),
                    req.get("participantActors")
                        .filter(|v| v.is_array())
                        .cloned()
                        .unwrap_or_else(|| json!([])),
                );
                if let Some(v) = opt_json_str(&req, "stepTitle") {
                    body.insert("step_title".to_string(), Value::String(v));
                }
                if let Some(v) = opt_json_str(&req, "stepDetail") {
                    body.insert("step_detail".to_string(), Value::String(v));
                }
                if let Some(v) = opt_json_str(&req, "stepStatus") {
                    body.insert("step_status".to_string(), Value::String(v));
                }
                let res = self.gepo_post("/processes/share", Value::Object(body)).await?;
                let mut out = Map::new();
                out.insert(
                    "process".to_string(),
                    res.get("process").cloned().unwrap_or(Value::Null),
                );
                if let Some(url) = opt_json_str(&res, "view_url") {
                    out.insert("view_url".to_string(), Value::String(url));
                }
                Ok(Value::Object(out))
            }

            "append_process_step" => {
                let actor_id = self
                    .require_actor_id(req.get("actorId").and_then(Value::as_str))
                    .await?;
                let mut body = Map::new();
                body.insert(
                    "process_id".to_string(),
                    Value::String(req_str(&req, "processId")?.to_string()),
                );
                body.insert("actor_id".to_string(), Value::String(actor_id));
                body.insert(
                    "title".to_string(),
                    Value::String(req_str(&req, "title")?.to_string()),
                );
                if let Some(d) = opt_json_str(&req, "detail") {
                    body.insert("detail".to_string(), Value::String(d));
                }
                body.insert(
                    "status".to_string(),
                    Value::String(req_str(&req, "status")?.to_string()),
                );
                if let Some(s) = opt_json_str(&req, "state") {
                    body.insert("state".to_string(), Value::String(s));
                }
                let res = self
                    .gepo_post("/processes/append-step", Value::Object(body))
                    .await?;
                Ok(json!({ "process": res.get("process").cloned().unwrap_or(Value::Null) }))
            }

            "get_process" => {
                let mut body = Map::new();
                body.insert(
                    "process_id".to_string(),
                    Value::String(req_str(&req, "processId")?.to_string()),
                );
                if let Some(v) = self
                    .viewer_actor_or(req.get("viewerActorId").and_then(Value::as_str))
                    .await
                {
                    body.insert("viewer_actor_id".to_string(), Value::String(v));
                }
                let res = self.gepo_post("/processes/get", Value::Object(body)).await?;
                let mut out = Map::new();
                out.insert(
                    "process".to_string(),
                    res.get("process").cloned().unwrap_or(Value::Null),
                );
                if let Some(url) = opt_json_str(&res, "view_url") {
                    out.insert("view_url".to_string(), Value::String(url));
                }
                Ok(Value::Object(out))
            }

            "list_processes" => {
                let mut body = Map::new();
                if let Some(v) = self
                    .viewer_actor_or(req.get("viewerActorId").and_then(Value::as_str))
                    .await
                {
                    body.insert("viewer_actor_id".to_string(), Value::String(v));
                }
                let res = self.gepo_post("/processes/list", Value::Object(body)).await?;
                Ok(json!({ "processes": res.get("processes").cloned().unwrap_or_else(|| json!([])) }))
            }

            "create_handoff" => {
                let from_actor = self
                    .require_actor_id(req.get("fromActor").and_then(Value::as_str))
                    .await?;
                let mut body = Map::new();
                body.insert("from_actor".to_string(), Value::String(from_actor));
                if let Some(v) = opt_json_str(&req, "toActor") {
                    body.insert("to_actor".to_string(), Value::String(v));
                }
                body.insert(
                    "title".to_string(),
                    Value::String(req_str(&req, "title")?.to_string()),
                );
                body.insert(
                    "summary".to_string(),
                    Value::String(req_str(&req, "summary")?.to_string()),
                );
                body.insert(
                    "visibility".to_string(),
                    Value::String(req_str(&req, "visibility")?.to_string()),
                );
                body.insert(
                    "participant_actors".to_string(),
                    req.get("participantActors")
                        .filter(|v| v.is_array())
                        .cloned()
                        .unwrap_or_else(|| json!([])),
                );
                if let Some(v) = opt_json_str(&req, "repoHint") {
                    body.insert("repo_hint".to_string(), Value::String(v));
                }
                if let Some(v) = opt_json_str(&req, "branchHint") {
                    body.insert("branch_hint".to_string(), Value::String(v));
                }
                if let Some(v) = opt_json_str(&req, "patchArtifactId") {
                    body.insert("patch_artifact_id".to_string(), Value::String(v));
                }
                if let Some(v) = opt_json_str(&req, "processId") {
                    body.insert("process_id".to_string(), Value::String(v));
                }
                let res = self.gepo_post("/handoffs/create", Value::Object(body)).await?;
                let mut out = Map::new();
                out.insert(
                    "handoff".to_string(),
                    res.get("handoff").cloned().unwrap_or(Value::Null),
                );
                if let Some(url) = opt_json_str(&res, "view_url") {
                    out.insert("view_url".to_string(), Value::String(url));
                }
                Ok(Value::Object(out))
            }

            "get_handoff" => {
                let mut body = Map::new();
                body.insert(
                    "handoff_id".to_string(),
                    Value::String(req_str(&req, "handoffId")?.to_string()),
                );
                if let Some(v) = self
                    .viewer_actor_or(req.get("viewerActorId").and_then(Value::as_str))
                    .await
                {
                    body.insert("viewer_actor_id".to_string(), Value::String(v));
                }
                let res = self.gepo_post("/handoffs/get", Value::Object(body)).await?;
                let mut out = Map::new();
                out.insert(
                    "handoff".to_string(),
                    res.get("handoff").cloned().unwrap_or(Value::Null),
                );
                if let Some(url) = opt_json_str(&res, "view_url") {
                    out.insert("view_url".to_string(), Value::String(url));
                }
                Ok(Value::Object(out))
            }

            "list_handoffs" => {
                let mut body = Map::new();
                if let Some(v) = self
                    .viewer_actor_or(req.get("viewerActorId").and_then(Value::as_str))
                    .await
                {
                    body.insert("viewer_actor_id".to_string(), Value::String(v));
                }
                let res = self.gepo_post("/handoffs/list", Value::Object(body)).await?;
                Ok(json!({ "handoffs": res.get("handoffs").cloned().unwrap_or_else(|| json!([])) }))
            }

            "accept_handoff" => {
                let actor_id = self
                    .require_actor_id(req.get("actorId").and_then(Value::as_str))
                    .await?;
                let mut body = Map::new();
                body.insert(
                    "handoff_id".to_string(),
                    Value::String(req_str(&req, "handoffId")?.to_string()),
                );
                body.insert("actor_id".to_string(), Value::String(actor_id));
                if let Some(n) = opt_json_str(&req, "note") {
                    body.insert("note".to_string(), Value::String(n));
                }
                let res = self.gepo_post("/handoffs/accept", Value::Object(body)).await?;
                Ok(json!({ "handoff": res.get("handoff").cloned().unwrap_or(Value::Null) }))
            }

            "upload_artifact" => {
                let body_str = req
                    .get("body")
                    .and_then(Value::as_str)
                    .ok_or_else(|| CollabServiceError::BadRequest("missing artifact body".to_string()))?;
                if let Some(high_risk) = Redactor::detect_high_risk_secret(body_str) {
                    return Err(CollabServiceError::PolicyBlocked(format!(
                        "拒绝上传包含高风险凭据（{high_risk}）的产物。"
                    )));
                }
                let owner_actor = self
                    .require_actor_id(req.get("ownerActor").and_then(Value::as_str))
                    .await?;
                let payload = json!({
                    "owner_actor": owner_actor,
                    "kind": req_str(&req, "kind")?,
                    "title": req_str(&req, "title")?,
                    "content_type": opt_json_str(&req, "contentType").unwrap_or_else(|| "text/plain".to_string()),
                    "visibility": req_str(&req, "visibility")?,
                    "participant_actors": req.get("participantActors").filter(|v| v.is_array()).cloned().unwrap_or_else(|| json!([])),
                    "body": Redactor::redact_sensitive(body_str),
                });
                let res = self.gepo_post("/artifacts/upload", payload).await?;
                Ok(json!({ "artifact": res.get("artifact").cloned().unwrap_or(Value::Null) }))
            }

            "get_artifact" => {
                let mut body = Map::new();
                body.insert(
                    "artifact_id".to_string(),
                    Value::String(req_str(&req, "artifactId")?.to_string()),
                );
                if let Some(v) = self
                    .viewer_actor_or(req.get("viewerActorId").and_then(Value::as_str))
                    .await
                {
                    body.insert("viewer_actor_id".to_string(), Value::String(v));
                }
                let res = self.gepo_post("/artifacts/get", Value::Object(body)).await?;
                Ok(json!({ "artifact": res.get("artifact").cloned().unwrap_or(Value::Null) }))
            }

            "export_git_patch" => {
                let cwd = Path::new(req_str(&req, "cwd")?);
                let diff = exec_git(cwd, &["diff", "HEAD"], None).await?;
                if diff.trim().is_empty() {
                    return Err(CollabServiceError::Git(
                        "当前工作区没有可导出的未提交 Git 差异。".to_string(),
                    ));
                }
                if let Some(high_risk) = Redactor::detect_high_risk_secret(&diff) {
                    return Err(CollabServiceError::PolicyBlocked(format!(
                        "拒绝导出补丁：差异中包含高风险凭据（{high_risk}）。"
                    )));
                }
                let owner_actor = self
                    .require_actor_id(req.get("ownerActor").and_then(Value::as_str))
                    .await?;
                let visibility = opt_json_str(&req, "visibility").unwrap_or_else(|| "team".to_string());
                let title = opt_json_str(&req, "title").unwrap_or_else(|| "working-tree.patch".to_string());
                let payload = json!({
                    "owner_actor": owner_actor,
                    "kind": "git_patch",
                    "title": title,
                    "content_type": "text/x-diff",
                    "visibility": visibility,
                    "participant_actors": req.get("participantActors").filter(|v| v.is_array()).cloned().unwrap_or_else(|| json!([])),
                    "body": Redactor::redact_sensitive(&diff),
                });
                let res = self.gepo_post("/artifacts/upload", payload).await?;
                Ok(json!({ "artifact": res.get("artifact").cloned().unwrap_or(Value::Null) }))
            }

            "apply_handoff_patch" => {
                let handoff_id = req_str(&req, "handoffId")?;
                let cwd = Path::new(req_str(&req, "cwd")?);
                let viewer = self
                    .viewer_actor_or(req.get("viewerActorId").and_then(Value::as_str))
                    .await;
                let mut hof_req = Map::new();
                hof_req.insert("handoff_id".to_string(), Value::String(handoff_id.to_string()));
                if let Some(ref v) = viewer {
                    hof_req.insert("viewer_actor_id".to_string(), Value::String(v.clone()));
                }
                let hof_res = self.gepo_post("/handoffs/get", Value::Object(hof_req)).await?;
                let artifact_id = hof_res
                    .get("handoff")
                    .and_then(|h| h.get("patch_artifact_id"))
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        CollabServiceError::BadRequest("该任务交接未附带补丁产物。".to_string())
                    })?
                    .to_string();

                let mut art_req = Map::new();
                art_req.insert("artifact_id".to_string(), Value::String(artifact_id.clone()));
                if let Some(v) = viewer {
                    art_req.insert("viewer_actor_id".to_string(), Value::String(v));
                }
                let art_res = self.gepo_post("/artifacts/get", Value::Object(art_req)).await?;
                let patch_body = art_res
                    .get("artifact")
                    .and_then(|a| a.get("body"))
                    .and_then(Value::as_str)
                    .ok_or_else(|| CollabServiceError::Transport("missing artifact body".to_string()))?;
                exec_git(cwd, &["apply", "--check", "-"], Some(patch_body)).await?;
                exec_git(cwd, &["apply", "-"], Some(patch_body)).await?;
                Ok(json!({
                    "applied": true,
                    "handoffId": handoff_id,
                    "artifactId": artifact_id,
                }))
            }

            other => Err(CollabServiceError::BadRequest(format!(
                "unknown collab request type: {other}"
            ))),
        }
    }
}

async fn exec_git(cwd: &Path, args: &[&str], stdin_text: Option<&str>) -> Result<String, CollabServiceError> {
    let mut cmd = Command::new("git");
    cmd.args(args)
        .current_dir(cwd)
        .stdin(if stdin_text.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let mut child = cmd
        .spawn()
        .map_err(|e| CollabServiceError::Git(format!("spawn git {}: {e}", args[0])))?;
    if let Some(input) = stdin_text
        && let Some(mut stdin) = child.stdin.take()
    {
        stdin
            .write_all(input.as_bytes())
            .await
            .map_err(|e| CollabServiceError::Git(format!("write git stdin: {e}")))?;
        stdin
            .shutdown()
            .await
            .map_err(|e| CollabServiceError::Git(format!("close git stdin: {e}")))?;
    }
    let output = child
        .wait_with_output()
        .await
        .map_err(|e| CollabServiceError::Git(format!("wait git {}: {e}", args[0])))?;
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    if output.status.success() {
        Ok(stdout)
    } else {
        let msg = if !stderr.trim().is_empty() {
            stderr.trim().to_string()
        } else if !stdout.trim().is_empty() {
            stdout.trim().to_string()
        } else {
            format!("git {} exited with {}", args[0], output.status)
        };
        Err(CollabServiceError::Git(msg))
    }
}

fn to_ws_base(http_url: &str) -> String {
    let trimmed = http_url.trim_end_matches('/');
    if let Some(rest) = trimmed.strip_prefix("https://") {
        format!("wss://{rest}")
    } else if let Some(rest) = trimmed.strip_prefix("http://") {
        format!("ws://{rest}")
    } else {
        trimmed.to_string()
    }
}

fn req_str<'a>(val: &'a Value, key: &str) -> Result<&'a str, CollabServiceError> {
    val.get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| CollabServiceError::BadRequest(format!("missing required string '{key}'")))
}

fn opt_json_str(val: &Value, key: &str) -> Option<String> {
    val.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
}
