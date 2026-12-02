use crate::capabilities::{detect_local_capabilities, probe_project_git_snapshot};
use crate::executor::{EffectiveRoomAuth, execute_room_node_tool};
use crate::local_turn::{
    evaluate_sidecar_messages, format_local_context_prompt, resolve_harness_model,
    resolve_local_directory,
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Notify, RwLock, broadcast, mpsc};
use tokio::task::JoinHandle;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use url::Url;

const DEFAULT_HEARTBEAT_MS: u64 = 25_000;

fn stable_node_id(token: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(token.as_bytes());
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(12);
    for b in digest.iter().take(6) {
        use std::fmt::Write as _;
        let _ = write!(hex, "{b:02x}");
    }
    format!("node_{hex}")
}

fn read_str(obj: Option<&Map<String, Value>>, keys: &[&str]) -> Option<String> {
    let map = obj?;
    for k in keys {
        if let Some(s) = map.get(*k).and_then(Value::as_str) {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

#[derive(Default)]
struct RoomState {
    origin: String,
    device_token: String,
    display_name: String,
    heartbeat_interval_ms: u64,
    auth_by_room: HashMap<String, EffectiveRoomAuth>,
    known_room_ids: HashSet<String>,
    ws_connected: bool,
    ws_connecting: bool,
    ws_open_id: Option<String>,
    ws_node_id: String,
    last_error: Option<String>,
    busy_remote_count: usize,
    active_local_turns: usize,
    disposed: bool,
    ws_tx: Option<mpsc::UnboundedSender<String>>,
    ws_task: Option<JoinHandle<()>>,
    connection_generation: u64,
}

pub struct RoomService {
    inner: Arc<RoomServiceInner>,
}

struct RoomServiceInner {
    state: RwLock<RoomState>,
    http: reqwest::Client,
    events_tx: broadcast::Sender<Value>,
    ready_notify: Notify,
}

impl Default for RoomService {
    fn default() -> Self {
        Self::new()
    }
}

impl RoomService {
    pub fn new() -> Self {
        let (events_tx, _) = broadcast::channel(256);
        let default_name = std::env::var("HOSTNAME")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "localhost".to_string());
        let clean_name = default_name
            .strip_suffix(".local")
            .unwrap_or(&default_name)
            .to_string();
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(20))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            inner: Arc::new(RoomServiceInner {
                state: RwLock::new(RoomState {
                    display_name: clean_name,
                    heartbeat_interval_ms: DEFAULT_HEARTBEAT_MS,
                    ..Default::default()
                }),
                http,
                events_tx,
                ready_notify: Notify::new(),
            }),
        }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Value> {
        self.inner.events_tx.subscribe()
    }

    pub async fn get_status(&self) -> Value {
        self.inner.build_status().await
    }

    pub async fn configure(&self, params: Value) -> Result<Value, String> {
        let Some(obj) = params.as_object() else {
            return Err("configure params must be an object".to_string());
        };
        let mut restart_needed = false;
        let mut trigger_hb = false;
        {
            let mut st = self.inner.state.write().await;
            if let Some(origin) = obj.get("origin").and_then(Value::as_str) {
                let clean = origin.trim().trim_end_matches('/').to_string();
                if st.origin != clean {
                    st.origin = clean;
                    restart_needed = true;
                }
            }
            if let Some(tok) = obj.get("deviceToken").and_then(Value::as_str) {
                let clean = tok.trim().to_string();
                if st.device_token != clean {
                    st.device_token = clean;
                    restart_needed = true;
                }
            }
            if let Some(dn) = obj.get("displayName").and_then(Value::as_str)
                && !dn.trim().is_empty()
            {
                st.display_name = dn.trim().to_string();
            }
            if let Some(hb) = obj.get("heartbeatIntervalMs").and_then(Value::as_u64)
                && hb >= 50
            {
                st.heartbeat_interval_ms = hb;
            }
            if let Some(turns) = obj.get("activeLocalTurns").and_then(Value::as_u64) {
                st.active_local_turns = turns as usize;
                trigger_hb = true;
            }
            if let Some(auth_map) = obj.get("authByRoom").and_then(Value::as_object) {
                for (room_id, val) in auth_map {
                    if val.is_null() {
                        st.auth_by_room.remove(room_id);
                    } else if let Ok(parsed) =
                        serde_json::from_value::<EffectiveRoomAuth>(val.clone())
                    {
                        st.auth_by_room.insert(room_id.clone(), parsed);
                    }
                }
                trigger_hb = true;
            }
            if let Some(known) = obj.get("knownRoomIds").and_then(Value::as_array) {
                for id in known.iter().filter_map(Value::as_str) {
                    st.known_room_ids.insert(id.to_string());
                }
            }
            if restart_needed {
                if let Some(task) = st.ws_task.take() {
                    task.abort();
                }
                st.ws_tx = None;
                st.ws_connected = false;
                st.ws_connecting = false;
                st.connection_generation += 1;
            }
        }
        if trigger_hb {
            self.inner.send_heartbeat().await;
        }
        Ok(self.inner.build_status().await)
    }

    pub async fn connect(&self) -> Result<Value, String> {
        let should_wait = self.inner.ensure_connected().await;
        if should_wait {
            let _ =
                tokio::time::timeout(Duration::from_millis(2500), self.inner.ready_notify.notified())
                    .await;
        }
        Ok(self.inner.build_status().await)
    }

    pub async fn dispose(&self) {
        let task = {
            let mut st = self.inner.state.write().await;
            st.disposed = true;
            st.ws_connected = false;
            st.ws_connecting = false;
            st.ws_tx = None;
            st.connection_generation += 1;
            st.ws_task.take()
        };
        if let Some(h) = task {
            h.abort();
        }
    }

    pub async fn handle_request(&self, payload: Value) -> Result<Value, String> {
        let obj = payload
            .as_object()
            .ok_or_else(|| "rooms request payload must be an object".to_string())?;
        let op = obj
            .get("operation")
            .or_else(|| obj.get("action"))
            .and_then(Value::as_str)
            .ok_or_else(|| "missing rooms operation".to_string())?;

        match op {
            "configure" => self.configure(payload).await,
            "status" => Ok(self.inner.build_status().await),
            "connect" => self.connect().await,
            "capabilities" => {
                let refresh = obj
                    .get("refresh")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                serde_json::to_value(detect_local_capabilities(refresh).await)
                    .map_err(|e| e.to_string())
            }
            "probe_git" => {
                let project_key = read_str(Some(obj), &["projectKey", "project_key"])
                    .ok_or_else(|| "projectKey is required".to_string())?;
                let directory = read_str(Some(obj), &["directory"])
                    .ok_or_else(|| "directory is required".to_string())?;
                serde_json::to_value(probe_project_git_snapshot(&project_key, &directory).await)
                    .map_err(|e| e.to_string())
            }
            "execute_tool" => {
                let auth_val = obj
                    .get("auth")
                    .cloned()
                    .ok_or_else(|| "auth is required".to_string())?;
                let auth: EffectiveRoomAuth =
                    serde_json::from_value(auth_val).map_err(|e| e.to_string())?;
                let project_key = read_str(Some(obj), &["projectKey", "project_key"])
                    .unwrap_or_default();
                let tool_name = read_str(Some(obj), &["toolName", "tool_name"])
                    .ok_or_else(|| "toolName is required".to_string())?;
                let args = obj.get("arguments").cloned().unwrap_or_else(|| json!({}));
                Ok(execute_room_node_tool(&auth, &project_key, &tool_name, &args).await)
            }
            "dispose" => {
                self.dispose().await;
                Ok(json!({ "ok": true }))
            }
            "rooms.list" => {
                let res = self.inner.api_call("GET", "/work/rooms", None).await?;
                if let Some(rooms) = res.get("rooms").and_then(Value::as_array) {
                    let mut st = self.inner.state.write().await;
                    for r in rooms {
                        if let Some(id) = r.get("room_id").and_then(Value::as_str) {
                            st.known_room_ids.insert(id.to_string());
                        }
                    }
                }
                Ok(res)
            }
            "rooms.get" => {
                let room_id = read_str(Some(obj), &["roomId", "room_id"])
                    .ok_or_else(|| "roomId is required".to_string())?;
                self.inner
                    .state
                    .write()
                    .await
                    .known_room_ids
                    .insert(room_id.clone());
                let res = self
                    .inner
                    .api_call("GET", &format!("/work/rooms/{}", urlencoding::encode(&room_id)), None)
                    .await?;
                Ok(res.get("room").cloned().unwrap_or(res))
            }
            "rooms.events" => {
                let room_id = read_str(Some(obj), &["roomId", "room_id"])
                    .ok_or_else(|| "roomId is required".to_string())?;
                let mut qs = Vec::new();
                if let Some(after_seq) = obj.get("afterSeq").and_then(Value::as_i64) {
                    qs.push(format!("after_seq={after_seq}"));
                }
                if let Some(limit) = obj.get("limit").and_then(Value::as_i64) {
                    qs.push(format!("limit={limit}"));
                }
                let suffix = if qs.is_empty() {
                    String::new()
                } else {
                    format!("?{}", qs.join("&"))
                };
                self.inner
                    .api_call(
                        "GET",
                        &format!("/work/rooms/{}/events{suffix}", urlencoding::encode(&room_id)),
                        None,
                    )
                    .await
            }
            "rooms.create" => {
                let title = read_str(Some(obj), &["title"])
                    .ok_or_else(|| "title is required".to_string())?;
                let description = obj
                    .get("description")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let projects = obj
                    .get("projects")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default()
                    .into_iter()
                    .filter_map(|p| {
                        let rec = p.as_object()?;
                        let pk = read_str(Some(rec), &["projectKey", "project_key"])?;
                        Some(json!({
                            "project_key": pk,
                            "display_name": read_str(Some(rec), &["displayName", "display_name"]).unwrap_or_else(|| pk.clone()),
                            "repo_slug": rec.get("repoSlug").or_else(|| rec.get("repo_slug")).and_then(Value::as_str).unwrap_or(""),
                            "default_branch": read_str(Some(rec), &["defaultBranch", "default_branch"]).unwrap_or_else(|| "main".to_string()),
                        }))
                    })
                    .collect::<Vec<_>>();
                let bound_im = obj.get("boundIm").cloned().unwrap_or(Value::Null);
                let auth_cfg = obj.get("authConfig").and_then(Value::as_object).map(|a| {
                    let keys: Vec<String> = a
                        .get("projectDirs")
                        .and_then(Value::as_object)
                        .map(|m| m.keys().cloned().collect())
                        .unwrap_or_default();
                    json!({
                        "auth_mode": a.get("authMode").and_then(Value::as_str).unwrap_or("scoped"),
                        "remote_read": a.get("remoteRead").and_then(Value::as_str).unwrap_or("allow"),
                        "remote_write": a.get("remoteWrite").and_then(Value::as_str).unwrap_or("ask"),
                        "authorized_projects": keys,
                    })
                });
                let mut body = Map::new();
                body.insert("title".to_string(), json!(title));
                body.insert("description".to_string(), json!(description));
                body.insert("projects".to_string(), Value::Array(projects));
                body.insert("bound_im".to_string(), bound_im);
                if let Some(ac) = auth_cfg {
                    body.insert("auth_config".to_string(), ac);
                }
                let res = self
                    .inner
                    .api_call("POST", "/work/rooms", Some(Value::Object(body)))
                    .await?;
                let room = res.get("room").cloned().unwrap_or(res);
                if let Some(rid) = room.get("room_id").and_then(Value::as_str) {
                    self.inner
                        .state
                        .write()
                        .await
                        .known_room_ids
                        .insert(rid.to_string());
                }
                Ok(room)
            }
            "rooms.addProject" => {
                let room_id = read_str(Some(obj), &["roomId", "room_id"])
                    .ok_or_else(|| "roomId is required".to_string())?;
                let project_key = read_str(Some(obj), &["projectKey", "project_key"])
                    .ok_or_else(|| "projectKey is required".to_string())?;
                let display_name = read_str(Some(obj), &["displayName", "display_name"])
                    .unwrap_or_else(|| project_key.clone());
                let repo_slug = obj
                    .get("repoSlug")
                    .or_else(|| obj.get("repo_slug"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let default_branch = read_str(Some(obj), &["defaultBranch", "default_branch"])
                    .unwrap_or_else(|| "main".to_string());
                self.inner
                    .api_call(
                        "POST",
                        &format!("/work/rooms/{}/projects", urlencoding::encode(&room_id)),
                        Some(json!({
                            "project_key": project_key,
                            "display_name": display_name,
                            "repo_slug": repo_slug,
                            "default_branch": default_branch,
                        })),
                    )
                    .await
            }
            "invites.create" => {
                let room_id = read_str(Some(obj), &["roomId", "room_id"])
                    .ok_or_else(|| "roomId is required".to_string())?;
                let target_open_id = read_str(Some(obj), &["targetOpenId", "target_open_id"])
                    .ok_or_else(|| "targetOpenId is required".to_string())?;
                let target_name = obj
                    .get("targetName")
                    .or_else(|| obj.get("target_name"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let channel = read_str(Some(obj), &["channel"]).unwrap_or_else(|| "both".to_string());
                self.inner
                    .api_call(
                        "POST",
                        &format!("/work/rooms/{}/invites", urlencoding::encode(&room_id)),
                        Some(json!({
                            "target_open_id": target_open_id,
                            "target_name": target_name,
                            "channel": channel,
                        })),
                    )
                    .await
            }
            "invites.accept" => {
                let invite_token = read_str(Some(obj), &["inviteToken", "invite_token"])
                    .ok_or_else(|| "inviteToken is required".to_string())?;
                let auth_cfg = obj
                    .get("authConfig")
                    .and_then(Value::as_object)
                    .ok_or_else(|| "authConfig is required".to_string())?;
                let authorized_projects: Vec<String> = auth_cfg
                    .get("authorizedProjects")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(Value::as_str)
                            .map(str::to_string)
                            .collect()
                    })
                    .unwrap_or_else(|| {
                        auth_cfg
                            .get("projectDirs")
                            .and_then(Value::as_object)
                            .map(|m| m.keys().cloned().collect())
                            .unwrap_or_default()
                    });
                let res = self
                    .inner
                    .api_call(
                        "POST",
                        &format!(
                            "/work/rooms/invites/{}/accept",
                            urlencoding::encode(&invite_token)
                        ),
                        Some(json!({
                            "auth_mode": auth_cfg.get("authMode").and_then(Value::as_str).unwrap_or("scoped"),
                            "remote_read": auth_cfg.get("remoteRead").and_then(Value::as_str).unwrap_or("allow"),
                            "remote_write": auth_cfg.get("remoteWrite").and_then(Value::as_str).unwrap_or("ask"),
                            "authorized_projects": authorized_projects,
                        })),
                    )
                    .await?;
                if let Some(rid) = res
                    .get("room")
                    .and_then(|r| r.get("room_id"))
                    .and_then(Value::as_str)
                {
                    self.inner
                        .state
                        .write()
                        .await
                        .known_room_ids
                        .insert(rid.to_string());
                }
                Ok(res)
            }
            "invites.decline" => {
                let invite_token = read_str(Some(obj), &["inviteToken", "invite_token"])
                    .ok_or_else(|| "inviteToken is required".to_string())?;
                self.inner
                    .api_call(
                        "POST",
                        &format!(
                            "/work/rooms/invites/{}/decline",
                            urlencoding::encode(&invite_token)
                        ),
                        Some(json!({})),
                    )
                    .await
            }
            "auth.sync" => {
                let room_id = read_str(Some(obj), &["roomId", "room_id"])
                    .ok_or_else(|| "roomId is required".to_string())?;
                let effective = obj
                    .get("effective")
                    .or_else(|| obj.get("auth"))
                    .cloned()
                    .ok_or_else(|| "effective auth is required".to_string())?;
                let parsed: EffectiveRoomAuth =
                    serde_json::from_value(effective).map_err(|e| e.to_string())?;
                let authorized: Vec<String> = parsed.project_dirs.keys().cloned().collect();
                {
                    let mut st = self.inner.state.write().await;
                    st.auth_by_room.insert(room_id.clone(), parsed.clone());
                }
                let res = self
                    .inner
                    .api_call(
                        "PUT",
                        &format!("/work/rooms/{}/members/me/auth", urlencoding::encode(&room_id)),
                        Some(json!({
                            "auth_mode": parsed.auth_mode,
                            "remote_read": parsed.remote_read,
                            "remote_write": parsed.remote_write,
                            "authorized_projects": authorized,
                        })),
                    )
                    .await?;
                self.inner.send_heartbeat().await;
                Ok(res)
            }
            "members.remove" => {
                let room_id = read_str(Some(obj), &["roomId", "room_id"])
                    .ok_or_else(|| "roomId is required".to_string())?;
                let target_open_id = read_str(Some(obj), &["targetOpenId", "target_open_id"])
                    .ok_or_else(|| "targetOpenId is required".to_string())?;
                self.inner
                    .api_call(
                        "DELETE",
                        &format!(
                            "/work/rooms/{}/members/{}",
                            urlencoding::encode(&room_id),
                            urlencoding::encode(&target_open_id)
                        ),
                        None,
                    )
                    .await
            }
            "turns.cloud" => {
                let room_id = read_str(Some(obj), &["roomId", "room_id"])
                    .ok_or_else(|| "roomId is required".to_string())?;
                let prompt = obj.get("prompt").and_then(Value::as_str).unwrap_or("");
                let project_key = obj
                    .get("projectKey")
                    .or_else(|| obj.get("project_key"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let target_node_id = obj
                    .get("targetNodeId")
                    .or_else(|| obj.get("target_node_id"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                self.inner
                    .api_call(
                        "POST",
                        &format!("/work/rooms/{}/turns/cloud", urlencoding::encode(&room_id)),
                        Some(json!({
                            "prompt": prompt,
                            "project_key": project_key,
                            "target_node_id": target_node_id,
                        })),
                    )
                    .await
            }
            "turns.local.lease" => {
                let room_id = read_str(Some(obj), &["roomId", "room_id"])
                    .ok_or_else(|| "roomId is required".to_string())?;
                let body = obj.get("body").cloned().unwrap_or_else(|| json!({}));
                self.inner
                    .api_call(
                        "POST",
                        &format!(
                            "/work/rooms/{}/turns/local/lease",
                            urlencoding::encode(&room_id)
                        ),
                        Some(body),
                    )
                    .await
            }
            "turns.local.events" => {
                let room_id = read_str(Some(obj), &["roomId", "room_id"])
                    .ok_or_else(|| "roomId is required".to_string())?;
                let body = obj.get("body").cloned().unwrap_or_else(|| json!({}));
                self.inner
                    .api_call(
                        "POST",
                        &format!(
                            "/work/rooms/{}/turns/local/events",
                            urlencoding::encode(&room_id)
                        ),
                        Some(body),
                    )
                    .await
            }
            "turns.local.prepare" => {
                let room_id = read_str(Some(obj), &["roomId", "room_id"])
                    .ok_or_else(|| "roomId is required".to_string())?;
                let prompt = obj
                    .get("prompt")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let project_key = obj
                    .get("projectKey")
                    .and_then(Value::as_str)
                    .map(ToString::to_string);
                let requested_dir = obj.get("directory").and_then(Value::as_str);
                let harness_id = obj.get("harnessId").and_then(Value::as_str);
                let provider_id = obj.get("providerID").and_then(Value::as_str);
                let model_id = obj.get("modelID").and_then(Value::as_str);
                let model_label_in = obj.get("modelLabel").and_then(Value::as_str);
                let fallback_cwd = obj
                    .get("fallbackCwd")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let empty_map = Map::new();
                let project_dirs = obj
                    .get("projectDirs")
                    .and_then(Value::as_object)
                    .unwrap_or(&empty_map);
                let inherited_projects = obj
                    .get("inheritedProjects")
                    .and_then(Value::as_object)
                    .unwrap_or(&empty_map);

                let node_id = {
                    let st = self.inner.state.read().await;
                    if st.ws_node_id.is_empty() {
                        "node_local".to_string()
                    } else {
                        st.ws_node_id.clone()
                    }
                };
                let (resolved_provider, resolved_model, model_label) = resolve_harness_model(
                    harness_id,
                    provider_id,
                    model_id,
                    model_label_in,
                );
                let directory = resolve_local_directory(
                    requested_dir,
                    project_key.as_deref(),
                    project_dirs,
                    inherited_projects,
                    fallback_cwd,
                );

                let acquired = self
                    .inner
                    .api_call(
                        "POST",
                        &format!(
                            "/work/rooms/{}/turns/local/lease",
                            urlencoding::encode(&room_id)
                        ),
                        Some(json!({
                            "action": "acquire",
                            "node_id": node_id,
                            "prompt": prompt,
                            "project_key": project_key.as_deref().unwrap_or(""),
                            "model_label": model_label,
                        })),
                    )
                    .await?;

                let turn_id = acquired
                    .get("lease")
                    .and_then(|l| l.get("turn_id"))
                    .and_then(Value::as_str)
                    .ok_or_else(|| "missing lease.turn_id from Hub".to_string())?
                    .to_string();
                let lease_epoch = acquired
                    .get("lease")
                    .and_then(|l| l.get("lease_epoch"))
                    .and_then(Value::as_i64)
                    .ok_or_else(|| "missing lease.lease_epoch from Hub".to_string())?;
                let bundle = acquired
                    .get("context_bundle")
                    .cloned()
                    .unwrap_or_else(|| json!({}));

                {
                    let mut st = self.inner.state.write().await;
                    st.active_local_turns += 1;
                }
                self.inner.send_heartbeat().await;

                let uuid_simple = uuid::Uuid::new_v4().simple().to_string();
                let session_id = format!("ses_room_{}", &uuid_simple[..16]);
                let user_msg_simple = uuid::Uuid::new_v4().simple().to_string();
                let user_message_id = format!("msg_room_{}", &user_msg_simple[..14]);
                let title_str = bundle
                    .get("title")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&room_id);
                let session_title = format!("共享协作 · {title_str}");
                let full_prompt =
                    format_local_context_prompt(&bundle, &prompt, project_key.as_deref());

                let mut out = Map::new();
                out.insert("turnId".to_string(), json!(turn_id));
                out.insert("leaseEpoch".to_string(), json!(lease_epoch));
                out.insert("nodeId".to_string(), json!(node_id));
                out.insert("sessionId".to_string(), json!(session_id));
                out.insert("userMessageId".to_string(), json!(user_message_id));
                out.insert("sessionTitle".to_string(), json!(session_title));
                out.insert("directory".to_string(), json!(directory));
                out.insert("modelLabel".to_string(), json!(model_label));
                out.insert("fullPrompt".to_string(), json!(full_prompt));
                if let Some(pid) = resolved_provider {
                    out.insert("providerID".to_string(), json!(pid));
                }
                if let Some(mid) = resolved_model {
                    out.insert("modelID".to_string(), json!(mid));
                }
                Ok(Value::Object(out))
            }
            "turns.local.step" => {
                let room_id = read_str(Some(obj), &["roomId", "room_id"])
                    .ok_or_else(|| "roomId is required".to_string())?;
                let turn_id = read_str(Some(obj), &["turnId", "turn_id"])
                    .ok_or_else(|| "turnId is required".to_string())?;
                let lease_epoch = obj
                    .get("leaseEpoch")
                    .and_then(Value::as_i64)
                    .ok_or_else(|| "leaseEpoch is required".to_string())?;
                let node_id = read_str(Some(obj), &["nodeId", "node_id"])
                    .unwrap_or_else(|| "node_local".to_string());
                let model_label = obj
                    .get("modelLabel")
                    .and_then(Value::as_str)
                    .unwrap_or("hacos-native");
                let user_message_id = read_str(Some(obj), &["userMessageId", "user_message_id"])
                    .ok_or_else(|| "userMessageId is required".to_string())?;
                let sent_text = obj.get("sentText").and_then(Value::as_str).unwrap_or("");
                let messages = obj
                    .get("messages")
                    .and_then(Value::as_array)
                    .map(Vec::as_slice)
                    .unwrap_or(&[]);

                let outcome = evaluate_sidecar_messages(
                    messages,
                    &user_message_id,
                    sent_text,
                    model_label,
                );
                let events_path = format!(
                    "/work/rooms/{}/turns/local/events",
                    urlencoding::encode(&room_id)
                );

                if let Some(delta) = &outcome.text_delta {
                    self.inner
                        .api_call(
                            "POST",
                            &events_path,
                            Some(json!({
                                "turn_id": turn_id,
                                "lease_epoch": lease_epoch,
                                "node_id": node_id,
                                "model_label": outcome.model_label,
                                "event_type": "text_delta",
                                "payload": { "text": delta },
                            })),
                        )
                        .await?;
                }
                if let Some(err) = &outcome.fail_error {
                    self.inner
                        .api_call(
                            "POST",
                            &events_path,
                            Some(json!({
                                "turn_id": turn_id,
                                "lease_epoch": lease_epoch,
                                "node_id": node_id,
                                "model_label": outcome.model_label,
                                "event_type": "turn_failed",
                                "payload": { "error": err },
                            })),
                        )
                        .await?;
                } else if let Some(final_text) = &outcome.final_text {
                    self.inner
                        .api_call(
                            "POST",
                            &events_path,
                            Some(json!({
                                "turn_id": turn_id,
                                "lease_epoch": lease_epoch,
                                "node_id": node_id,
                                "model_label": outcome.model_label,
                                "event_type": "assistant_final",
                                "payload": { "text": final_text },
                            })),
                        )
                        .await?;
                }

                Ok(json!({
                    "done": outcome.done,
                    "sentText": outcome.sent_text,
                    "modelLabel": outcome.model_label,
                }))
            }
            "turns.local.finish" => {
                let room_id = read_str(Some(obj), &["roomId", "room_id"])
                    .ok_or_else(|| "roomId is required".to_string())?;
                let turn_id = read_str(Some(obj), &["turnId", "turn_id"])
                    .ok_or_else(|| "turnId is required".to_string())?;
                let lease_epoch = obj.get("leaseEpoch").and_then(Value::as_i64).unwrap_or(0);
                let node_id = read_str(Some(obj), &["nodeId", "node_id"])
                    .unwrap_or_else(|| "node_local".to_string());
                let model_label = obj
                    .get("modelLabel")
                    .and_then(Value::as_str)
                    .unwrap_or("hacos-native");
                if let Some(fail_err) = obj
                    .get("failError")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                {
                    let _ = self
                        .inner
                        .api_call(
                            "POST",
                            &format!(
                                "/work/rooms/{}/turns/local/events",
                                urlencoding::encode(&room_id)
                            ),
                            Some(json!({
                                "turn_id": turn_id,
                                "lease_epoch": lease_epoch,
                                "node_id": node_id,
                                "model_label": model_label,
                                "event_type": "turn_failed",
                                "payload": { "error": fail_err },
                            })),
                        )
                        .await;
                }
                let _ = self
                    .inner
                    .api_call(
                        "POST",
                        &format!(
                            "/work/rooms/{}/turns/local/lease",
                            urlencoding::encode(&room_id)
                        ),
                        Some(json!({
                            "action": "release",
                            "turn_id": turn_id,
                            "lease_epoch": lease_epoch,
                            "node_id": node_id,
                        })),
                    )
                    .await;
                {
                    let mut st = self.inner.state.write().await;
                    st.active_local_turns = st.active_local_turns.saturating_sub(1);
                }
                self.inner.send_heartbeat().await;
                Ok(json!({ "ok": true }))
            }
            "approvals.resolve" => {
                let room_id = read_str(Some(obj), &["roomId", "room_id"])
                    .ok_or_else(|| "roomId is required".to_string())?;
                let approval_id = read_str(Some(obj), &["approvalId", "approval_id"])
                    .ok_or_else(|| "approvalId is required".to_string())?;
                let approved = obj
                    .get("approved")
                    .and_then(Value::as_bool)
                    .ok_or_else(|| "approved boolean is required".to_string())?;
                self.inner
                    .api_call(
                        "POST",
                        &format!(
                            "/work/rooms/{}/approvals/{}",
                            urlencoding::encode(&room_id),
                            urlencoding::encode(&approval_id)
                        ),
                        Some(json!({ "approved": approved })),
                    )
                    .await
            }
            "patches.list" => {
                let room_id = read_str(Some(obj), &["roomId", "room_id"])
                    .ok_or_else(|| "roomId is required".to_string())?;
                self.inner
                    .api_call(
                        "GET",
                        &format!("/work/rooms/{}/patches", urlencoding::encode(&room_id)),
                        None,
                    )
                    .await
            }
            "patches.export" => {
                let room_id = read_str(Some(obj), &["roomId", "room_id"])
                    .ok_or_else(|| "roomId is required".to_string())?;
                let project_key = read_str(Some(obj), &["projectKey", "project_key"])
                    .ok_or_else(|| "projectKey is required".to_string())?;
                let title = obj.get("title").and_then(Value::as_str).unwrap_or("");
                let target_node_id = obj
                    .get("targetNodeId")
                    .or_else(|| obj.get("target_node_id"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                self.inner
                    .api_call(
                        "POST",
                        &format!("/work/rooms/{}/patches", urlencoding::encode(&room_id)),
                        Some(json!({
                            "project_key": project_key,
                            "title": title,
                            "target_node_id": target_node_id,
                        })),
                    )
                    .await
            }
            "patches.apply" => {
                let room_id = read_str(Some(obj), &["roomId", "room_id"])
                    .ok_or_else(|| "roomId is required".to_string())?;
                let artifact_id = read_str(Some(obj), &["artifactId", "artifact_id"])
                    .ok_or_else(|| "artifactId is required".to_string())?;
                let project_key = read_str(Some(obj), &["projectKey", "project_key"])
                    .ok_or_else(|| "projectKey is required".to_string())?;
                let target_node_id = obj
                    .get("targetNodeId")
                    .or_else(|| obj.get("target_node_id"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                self.inner
                    .api_call(
                        "POST",
                        &format!(
                            "/work/rooms/{}/patches/{}/apply",
                            urlencoding::encode(&room_id),
                            urlencoding::encode(&artifact_id)
                        ),
                        Some(json!({
                            "project_key": project_key,
                            "target_node_id": target_node_id,
                        })),
                    )
                    .await
            }
            "users.search" => {
                let query = obj
                    .get("query")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .unwrap_or("");
                let path = if query.is_empty() {
                    "/work/rooms/users/search".to_string()
                } else {
                    format!("/work/rooms/users/search?q={}", urlencoding::encode(query))
                };
                self.inner.api_call("GET", &path, None).await
            }
            "bridge.action" => {
                let req_val = obj.get("request").cloned().unwrap_or_else(|| payload.clone());
                self.handle_bridge_action(&req_val).await
            }
            other => Err(format!("unsupported rooms operation: {other}")),
        }
    }

    async fn handle_bridge_action(&self, req: &Value) -> Result<Value, String> {
        let obj = req
            .as_object()
            .ok_or_else(|| "bridge request must be an object".to_string())?;
        let op = read_str(Some(obj), &["bridgeOperation", "operation"])
            .ok_or_else(|| "bridge operation is required".to_string())?;
        match op.as_str() {
            "list_rooms" => {
                let res = self.inner.api_call("GET", "/work/rooms", None).await?;
                Ok(json!({ "ok": true, "rooms": res.get("rooms").cloned().unwrap_or_else(|| json!([])) }))
            }
            "get_room" => {
                let Some(room_id) = read_str(Some(obj), &["roomId"]) else {
                    return Ok(json!({ "error": "roomId is required" }));
                };
                let res = self
                    .inner
                    .api_call(
                        "GET",
                        &format!("/work/rooms/{}", urlencoding::encode(&room_id)),
                        None,
                    )
                    .await?;
                Ok(json!({ "ok": true, "room": res.get("room").cloned().unwrap_or(res) }))
            }
            "nodes" => {
                let Some(room_id) = read_str(Some(obj), &["roomId"]) else {
                    return Ok(json!({ "error": "roomId is required" }));
                };
                let res = self
                    .inner
                    .api_call(
                        "GET",
                        &format!("/work/rooms/{}/nodes", urlencoding::encode(&room_id)),
                        None,
                    )
                    .await?;
                Ok(json!({ "ok": true, "nodes": res.get("nodes").cloned().unwrap_or_else(|| json!([])) }))
            }
            "exec" => {
                let Some(room_id) = read_str(Some(obj), &["roomId"]) else {
                    return Ok(json!({ "error": "roomId and tool are required" }));
                };
                let Some(tool) = read_str(Some(obj), &["tool"]) else {
                    return Ok(json!({ "error": "roomId and tool are required" }));
                };
                self.inner
                    .api_call(
                        "POST",
                        &format!("/work/rooms/{}/turns/local/exec", urlencoding::encode(&room_id)),
                        Some(json!({
                            "turn_id": read_str(Some(obj), &["turnId"]).unwrap_or_default(),
                            "lease_epoch": obj.get("leaseEpoch").and_then(Value::as_i64).unwrap_or(0),
                            "tool": tool,
                            "project_key": read_str(Some(obj), &["projectKey"]).unwrap_or_default(),
                            "target_node_id": read_str(Some(obj), &["targetNodeId"]).unwrap_or_default(),
                            "required_capabilities": obj.get("requiredCapabilities").cloned().unwrap_or_else(|| json!([])),
                            "arguments": obj.get("arguments").cloned().unwrap_or_else(|| json!({})),
                        })),
                    )
                    .await
            }
            "export_patch" => {
                let Some(room_id) = read_str(Some(obj), &["roomId"]) else {
                    return Ok(json!({ "error": "roomId and projectKey are required" }));
                };
                let Some(project_key) = read_str(Some(obj), &["projectKey"]) else {
                    return Ok(json!({ "error": "roomId and projectKey are required" }));
                };
                self.inner
                    .api_call(
                        "POST",
                        &format!("/work/rooms/{}/patches", urlencoding::encode(&room_id)),
                        Some(json!({
                            "project_key": project_key,
                            "title": read_str(Some(obj), &["title"]).unwrap_or_default(),
                            "target_node_id": read_str(Some(obj), &["targetNodeId"]).unwrap_or_default(),
                        })),
                    )
                    .await
            }
            "apply_patch" => {
                let Some(room_id) = read_str(Some(obj), &["roomId"]) else {
                    return Ok(json!({ "error": "roomId, projectKey, and artifactId are required" }));
                };
                let Some(project_key) = read_str(Some(obj), &["projectKey"]) else {
                    return Ok(json!({ "error": "roomId, projectKey, and artifactId are required" }));
                };
                let Some(artifact_id) = read_str(Some(obj), &["artifactId"]) else {
                    return Ok(json!({ "error": "roomId, projectKey, and artifactId are required" }));
                };
                self.inner
                    .api_call(
                        "POST",
                        &format!(
                            "/work/rooms/{}/patches/{}/apply",
                            urlencoding::encode(&room_id),
                            urlencoding::encode(&artifact_id)
                        ),
                        Some(json!({
                            "project_key": project_key,
                            "target_node_id": read_str(Some(obj), &["targetNodeId"]).unwrap_or_default(),
                        })),
                    )
                    .await
            }
            other => Ok(json!({ "error": format!("Unsupported hacos_room operation: {other}") })),
        }
    }
}

impl RoomServiceInner {
    fn emit(&self, event: Value) {
        let _ = self.events_tx.send(event);
    }

    async fn build_status(&self) -> Value {
        let caps = detect_local_capabilities(false).await;
        let st = self.state.read().await;
        let paired = !st.device_token.is_empty();
        let node_id = if !st.ws_node_id.is_empty() {
            st.ws_node_id.clone()
        } else if paired {
            stable_node_id(&st.device_token)
        } else {
            String::new()
        };
        let mut out = Map::new();
        out.insert("paired".to_string(), json!(paired));
        out.insert("connected".to_string(), json!(st.ws_connected));
        out.insert("nodeId".to_string(), json!(node_id));
        out.insert("displayName".to_string(), json!(st.display_name));
        out.insert("capabilities".to_string(), json!(caps.tags));
        out.insert("harnesses".to_string(), json!(caps.harnesses));
        if let Some(ref oid) = st.ws_open_id {
            out.insert("openId".to_string(), json!(oid));
        }
        if let Some(ref err) = st.last_error {
            out.insert("lastError".to_string(), json!(err));
        }
        Value::Object(out)
    }

    async fn emit_status(&self) {
        let status = self.build_status().await;
        self.emit(json!({ "type": "connection.state", "status": status }));
    }

    async fn api_call(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
    ) -> Result<Value, String> {
        let (origin, token) = {
            let st = self.state.read().await;
            (st.origin.clone(), st.device_token.clone())
        };
        if token.is_empty() {
            return Err("请先连接并配对云端账号后再使用多人共享协作".to_string());
        }
        if origin.is_empty() {
            return Err("共享协作云端地址尚未配置".to_string());
        }
        let base = Url::parse(&origin).map_err(|e| format!("Invalid origin URL: {e}"))?;
        let url = base
            .join(path.trim_start_matches('/'))
            .map_err(|e| format!("Invalid room API path: {e}"))?;
        let req_method = match method {
            "GET" => reqwest::Method::GET,
            "PUT" => reqwest::Method::PUT,
            "DELETE" => reqwest::Method::DELETE,
            _ => reqwest::Method::POST,
        };
        let mut builder = self
            .http
            .request(req_method, url)
            .header("authorization", format!("Bearer {token}"));
        if let Some(b) = body {
            builder = builder.json(&b);
        }
        let resp = builder
            .send()
            .await
            .map_err(|e| format!("共享协作请求失败 ({e})"))?;
        let status = resp.status();
        let payload: Value = resp.json().await.unwrap_or_else(|_| json!({}));
        if !status.is_success() {
            let err_msg = payload
                .get("error")
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| format!("共享协作请求失败 ({})", status.as_u16()));
            return Err(err_msg);
        }
        Ok(payload)
    }

    async fn build_rooms_heartbeat_map(&self) -> Map<String, Value> {
        let (room_ids, auth_map) = {
            let st = self.state.read().await;
            let mut ids: HashSet<String> = st.known_room_ids.clone();
            ids.extend(st.auth_by_room.keys().cloned());
            (ids, st.auth_by_room.clone())
        };
        let mut out = Map::new();
        for rid in room_ids {
            let auth = auth_map.get(&rid).cloned().unwrap_or(EffectiveRoomAuth {
                room_id: rid.clone(),
                auth_mode: "scoped".to_string(),
                remote_read: "allow".to_string(),
                remote_write: "ask".to_string(),
                project_dirs: HashMap::new(),
            });
            let mut projects = Vec::with_capacity(auth.project_dirs.len());
            for (pk, dir) in &auth.project_dirs {
                projects.push(probe_project_git_snapshot(pk, dir).await);
            }
            out.insert(
                rid,
                json!({
                    "auth_mode": auth.auth_mode,
                    "remote_read": auth.remote_read,
                    "remote_write": auth.remote_write,
                    "projects": projects,
                }),
            );
        }
        out
    }

    async fn send_heartbeat(self: &Arc<Self>) {
        let (tx, node_id, display_name, busy) = {
            let st = self.state.read().await;
            if !st.ws_connected {
                return;
            }
            let Some(tx) = st.ws_tx.clone() else {
                return;
            };
            let nid = if st.ws_node_id.is_empty() {
                stable_node_id(&st.device_token)
            } else {
                st.ws_node_id.clone()
            };
            (
                tx,
                nid,
                st.display_name.clone(),
                st.busy_remote_count > 0 || st.active_local_turns > 0,
            )
        };
        let caps = detect_local_capabilities(false).await;
        let rooms = self.build_rooms_heartbeat_map().await;
        let payload = json!({
            "type": "node.heartbeat",
            "node_id": node_id,
            "display_name": display_name,
            "os": caps.os,
            "arch": caps.arch,
            "capabilities": caps.tags,
            "harnesses": caps.harnesses,
            "busy": busy,
            "rooms": Value::Object(rooms),
        });
        let _ = tx.send(payload.to_string());
    }

    async fn ensure_connected(self: &Arc<Self>) -> bool {
        let generation = {
            let mut st = self.state.write().await;
            if st.disposed || st.ws_connected || st.ws_connecting {
                return st.ws_connecting;
            }
            if st.device_token.is_empty() || st.origin.is_empty() {
                return false;
            }
            st.ws_connecting = true;
            st.ws_node_id = stable_node_id(&st.device_token);
            st.connection_generation += 1;
            st.connection_generation
        };

        let inner = Arc::clone(self);
        let handle = tokio::spawn(async move {
            inner.run_ws_loop(generation).await;
        });
        self.state.write().await.ws_task = Some(handle);
        true
    }

    async fn run_ws_loop(self: Arc<Self>, generation: u64) {
        let mut reconnect_attempt: u32 = 0;
        loop {
            let (disposed, current_gen, origin, token, node_id, display_name, hb_ms, busy) = {
                let st = self.state.read().await;
                (
                    st.disposed,
                    st.connection_generation,
                    st.origin.clone(),
                    st.device_token.clone(),
                    st.ws_node_id.clone(),
                    st.display_name.clone(),
                    st.heartbeat_interval_ms.max(50),
                    st.busy_remote_count > 0 || st.active_local_turns > 0,
                )
            };
            if disposed || current_gen != generation || token.is_empty() || origin.is_empty() {
                break;
            }

            let Ok(parsed_origin) = Url::parse(&origin) else {
                let mut st = self.state.write().await;
                st.ws_connecting = false;
                st.last_error = Some("Invalid room origin URL".to_string());
                drop(st);
                self.emit_status().await;
                break;
            };
            let ws_scheme = if parsed_origin.scheme() == "https" {
                "wss"
            } else {
                "ws"
            };
            let Some(host) = parsed_origin.host_str() else {
                break;
            };
            let host_port = match parsed_origin.port() {
                Some(p) => format!("{host}:{p}"),
                None => host.to_string(),
            };
            let ws_url = format!(
                "{ws_scheme}://{host_port}/work/rooms/node/ws?node_id={}",
                urlencoding::encode(&node_id)
            );

            match connect_async(&ws_url).await {
                Ok((ws_stream, _)) => {
                    let (mut write, mut read) = ws_stream.split();
                    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<String>();
                    {
                        let mut st = self.state.write().await;
                        if st.disposed || st.connection_generation != generation {
                            break;
                        }
                        st.ws_tx = Some(out_tx.clone());
                    }

                    let caps = detect_local_capabilities(false).await;
                    let rooms = self.build_rooms_heartbeat_map().await;
                    let auth_frame = json!({
                        "type": "auth",
                        "token": token,
                        "node_id": node_id,
                        "display_name": display_name,
                        "os": caps.os,
                        "arch": caps.arch,
                        "capabilities": caps.tags,
                        "busy": busy,
                        "rooms": Value::Object(rooms),
                    });
                    if write
                        .send(WsMessage::Text(auth_frame.to_string().into()))
                        .await
                        .is_err()
                    {
                        continue;
                    }

                    let writer_task = tokio::spawn(async move {
                        while let Some(msg) = out_rx.recv().await {
                            if write.send(WsMessage::Text(msg.into())).await.is_err() {
                                break;
                            }
                        }
                    });

                    let mut hb_interval = tokio::time::interval(Duration::from_millis(hb_ms));
                    hb_interval.tick().await;

                    loop {
                        tokio::select! {
                            msg_opt = read.next() => {
                                let Some(msg_res) = msg_opt else {
                                    break;
                                };
                                let Ok(msg) = msg_res else {
                                    break;
                                };
                                match msg {
                                    WsMessage::Text(text) => {
                                        if let Ok(frame) = serde_json::from_str::<Value>(&text)
                                            && self.handle_ws_frame(generation, frame, &out_tx).await
                                        {
                                            reconnect_attempt = 0;
                                        }
                                    }
                                    WsMessage::Close(_) => break,
                                    _ => {}
                                }
                            }
                            _ = hb_interval.tick() => {
                                self.send_heartbeat().await;
                            }
                        }
                    }

                    writer_task.abort();
                    {
                        let mut st = self.state.write().await;
                        if st.connection_generation == generation {
                            st.ws_tx = None;
                            st.ws_connected = false;
                            st.ws_connecting = false;
                        }
                    }
                    self.emit_status().await;
                }
                Err(err) => {
                    let mut st = self.state.write().await;
                    if st.connection_generation == generation {
                        st.ws_connecting = false;
                        st.ws_connected = false;
                        st.last_error = Some(format!("协作通道连接异常: {err}"));
                    }
                    drop(st);
                    self.emit_status().await;
                }
            }

            {
                let st = self.state.read().await;
                if st.disposed || st.connection_generation != generation {
                    break;
                }
            }
            let delay_ms = (1500.0 * 1.6_f64.powi(reconnect_attempt.min(6) as i32)).min(30_000.0)
                as u64;
            reconnect_attempt = reconnect_attempt.saturating_add(1);
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
    }

    async fn handle_ws_frame(
        self: &Arc<Self>,
        generation: u64,
        frame: Value,
        out_tx: &mpsc::UnboundedSender<String>,
    ) -> bool {
        let Some(obj) = frame.as_object() else {
            return false;
        };
        let frame_type = obj.get("type").and_then(Value::as_str).unwrap_or("");
        match frame_type {
            "ready" => {
                {
                    let mut st = self.state.write().await;
                    if st.connection_generation != generation {
                        return false;
                    }
                    st.ws_connecting = false;
                    st.ws_connected = true;
                    st.ws_open_id = obj
                        .get("open_id")
                        .and_then(Value::as_str)
                        .map(str::to_string);
                    if let Some(nid) = obj.get("node_id").and_then(Value::as_str) {
                        st.ws_node_id = nid.to_string();
                    }
                    st.last_error = None;
                }
                self.emit_status().await;
                self.ready_notify.notify_waiters();
                true
            }
            "room.invite.received" => {
                if let Some(invite) = obj.get("invite") {
                    let mut payload = json!({ "type": "room.invite.received", "invite": invite });
                    if let Some(notice) = room_event_system_notice("room.invite.received", invite)
                        && let Some(map) = payload.as_object_mut()
                    {
                        map.insert("systemNotice".to_string(), notice);
                    }
                    self.emit(payload);
                }
                false
            }
            "room.event" => {
                if let Some(rid) = obj.get("room_id").and_then(Value::as_str)
                    && let Some(ev) = obj.get("event")
                {
                    self.state
                        .write()
                        .await
                        .known_room_ids
                        .insert(rid.to_string());
                    self.emit(json!({ "type": "room.event", "roomId": rid, "event": ev }));
                }
                false
            }
            "room.nodes.updated" => {
                if let Some(rid) = obj.get("room_id").and_then(Value::as_str)
                    && let Some(nodes) = obj.get("nodes").filter(|v| v.is_array())
                {
                    self.emit(
                        json!({ "type": "room.nodes.updated", "roomId": rid, "nodes": nodes }),
                    );
                }
                false
            }
            "room.approval.requested" => {
                if let Some(rid) = obj.get("room_id").and_then(Value::as_str)
                    && let Some(approval) = obj.get("approval")
                {
                    let mut payload = json!({
                        "type": "room.approval.requested",
                        "roomId": rid,
                        "approval": approval,
                    });
                    if let Some(notice) =
                        room_event_system_notice("room.approval.requested", approval)
                        && let Some(map) = payload.as_object_mut()
                    {
                        map.insert("systemNotice".to_string(), notice);
                    }
                    self.emit(payload);
                }
                false
            }
            "room.member.removed" => {
                if let Some(rid) = obj.get("room_id").and_then(Value::as_str) {
                    {
                        let mut st = self.state.write().await;
                        st.auth_by_room.remove(rid);
                        st.known_room_ids.remove(rid);
                    }
                    self.emit(json!({ "type": "room.member.removed", "roomId": rid }));
                }
                false
            }
            "room.tool.request" => {
                let call_id = obj
                    .get("call_id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let room_id = obj
                    .get("room_id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let project_key = obj
                    .get("project_key")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let tool_name = obj
                    .get("tool_name")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let args = obj
                    .get("arguments")
                    .filter(|v| v.is_object())
                    .cloned()
                    .unwrap_or_else(|| json!({}));
                if call_id.is_empty() || room_id.is_empty() || tool_name.is_empty() {
                    return false;
                }
                let inner = Arc::clone(self);
                let tx = out_tx.clone();
                tokio::spawn(async move {
                    let auth = {
                        let mut st = inner.state.write().await;
                        st.busy_remote_count += 1;
                        st.auth_by_room.get(&room_id).cloned().unwrap_or(EffectiveRoomAuth {
                            room_id: room_id.clone(),
                            auth_mode: "scoped".to_string(),
                            remote_read: "allow".to_string(),
                            remote_write: "ask".to_string(),
                            project_dirs: HashMap::new(),
                        })
                    };
                    let result =
                        execute_room_node_tool(&auth, &project_key, &tool_name, &args).await;
                    let _ = tx.send(
                        json!({
                            "type": "room.tool.result",
                            "call_id": call_id,
                            "result": result,
                        })
                        .to_string(),
                    );
                    let mut st = inner.state.write().await;
                    st.busy_remote_count = st.busy_remote_count.saturating_sub(1);
                });
                false
            }
            _ => false,
        }
    }
}

fn room_event_system_notice(event_type: &str, payload: &Value) -> Option<Value> {
    match event_type {
        "room.invite.received" => {
            let inviter = payload
                .get("inviter_name")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or("同事");
            let title = payload
                .get("room_title")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or("共享协作");
            Some(json!({
                "title": "收到共享 AI 协作邀请",
                "body": format!("{inviter} 邀请你加入「{title}」"),
            }))
        }
        "room.approval.requested" => {
            let requester = payload
                .get("requester_name")
                .and_then(Value::as_str)
                .unwrap_or("");
            let summary = payload
                .get("summary")
                .and_then(Value::as_str)
                .unwrap_or("");
            Some(json!({
                "title": "需要确认跨机执行权限",
                "body": format!("{requester} 请求在你的电脑执行 {summary}"),
            }))
        }
        _ => None,
    }
}

#[cfg(test)]
mod room_notice_tests {
    use super::room_event_system_notice;
    use serde_json::json;

    #[test]
    fn builds_room_system_notices_with_fallbacks() {
        let invite = room_event_system_notice(
            "room.invite.received",
            &json!({ "inviter_name": "Alice", "room_title": "Mesh Room" }),
        )
        .expect("invite notice");
        assert_eq!(invite["title"], "收到共享 AI 协作邀请");
        assert_eq!(invite["body"], "Alice 邀请你加入「Mesh Room」");

        let invite_fallback = room_event_system_notice("room.invite.received", &json!({}))
            .expect("invite fallback notice");
        assert_eq!(invite_fallback["body"], "同事 邀请你加入「共享协作」");

        let approval = room_event_system_notice(
            "room.approval.requested",
            &json!({ "requester_name": "Bob", "summary": "run tests" }),
        )
        .expect("approval notice");
        assert_eq!(approval["title"], "需要确认跨机执行权限");
        assert_eq!(approval["body"], "Bob 请求在你的电脑执行 run tests");

        assert!(room_event_system_notice("room.member.removed", &json!({})).is_none());
    }
}
