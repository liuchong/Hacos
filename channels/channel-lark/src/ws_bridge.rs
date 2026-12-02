use crate::auth_bridge::LarkAuthBridgeService;
use crate::cache::LarkCacheService;
use crate::cache_ops::{handle_thread_roots_rollup, handle_topics_summarize};
use crate::conversations::handle_action as handle_conversations_action;
use crate::credentials::handle_creds_action;
use crate::directory::handle_directory_action;
use crate::docx::{
    fetch_feishu_doc_content, fetch_feishu_doc_meta, get_feishu_doc_meta_cached,
    read_feishu_doc_cached,
};
use crate::media::{download_media_attachment, prepare_attachments};
use crate::openapi::handle_openapi_action;
use crate::outbound::prepare_send_message;
use crate::pbbp2::{
    ChunkAssembler, PBBP2_METHOD_CONTROL, PBBP2_METHOD_DATA, Pbbp2Frame, Pbbp2Header,
    decode_pbbp2_frame, encode_pbbp2_frame,
};
use crate::profiles::LarkProfileService;
use crate::projection::LarkProjectionService;
use crate::reactions::LarkReactionService;
use crate::sync::LarkSyncService;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STD;
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{broadcast, watch};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use url::Url;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LarkPbbp2HeaderDto {
    pub key: String,
    pub value: String,
}

struct WsConnectionHandle {
    stop_tx: watch::Sender<bool>,
    task: JoinHandle<()>,
    state: String,
    api_origin: String,
    app_id: String,
}

pub struct LarkWsBridgeService {
    connections: Arc<Mutex<HashMap<String, WsConnectionHandle>>>,
    cache: LarkCacheService,
    auth: LarkAuthBridgeService,
    profiles: LarkProfileService,
    reactions: LarkReactionService,
    projection: LarkProjectionService,
    sync: LarkSyncService,
    events_tx: broadcast::Sender<Value>,
    http: Client,
}

impl Default for LarkWsBridgeService {
    fn default() -> Self {
        Self::new()
    }
}

impl LarkWsBridgeService {
    pub fn new() -> Self {
        let (events_tx, _) = broadcast::channel(256);
        let http = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(20))
            .build()
            .unwrap_or_else(|_| Client::new());
        Self {
            connections: Arc::new(Mutex::new(HashMap::new())),
            cache: LarkCacheService::new(),
            auth: LarkAuthBridgeService::new(),
            profiles: LarkProfileService::new(),
            reactions: LarkReactionService::new(),
            projection: LarkProjectionService::new(),
            sync: LarkSyncService::new(),
            events_tx,
            http,
        }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Value> {
        self.events_tx.subscribe()
    }

    pub async fn shutdown(&self) {
        self.auth.clear_pending_flows();
        self.sync.clear_all();
        self.projection.clear_all();
        self.reactions.clear_all();
        self.profiles.clear_all();
        self.cache.close_all();
        let handles: Vec<(String, watch::Sender<bool>, JoinHandle<()>)> = {
            let mut guard = match self.connections.lock() {
                Ok(g) => g,
                Err(_) => return,
            };
            guard
                .drain()
                .map(|(k, h)| (k, h.stop_tx, h.task))
                .collect()
        };
        for (key, stop_tx, task) in handles {
            let _ = stop_tx.send(true);
            let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
            let _ = self
                .events_tx
                .send(json!({ "key": key, "kind": "state", "state": "offline" }));
        }
    }

    fn set_state(&self, key: &str, state: &str) {
        if let Ok(mut guard) = self.connections.lock()
            && let Some(entry) = guard.get_mut(key)
        {
            entry.state = state.to_string();
        }
        let _ = self
            .events_tx
            .send(json!({ "key": key, "kind": "state", "state": state }));
    }

    async fn stop_connection(&self, key: &str) -> Result<(), String> {
        let existing = {
            let mut guard = self
                .connections
                .lock()
                .map_err(|_| "ws connections mutex poisoned".to_string())?;
            guard.remove(key)
        };
        if let Some(handle) = existing {
            let _ = handle.stop_tx.send(true);
            let _ = tokio::time::timeout(Duration::from_secs(2), handle.task).await;
            let _ = self
                .events_tx
                .send(json!({ "key": key, "kind": "state", "state": "offline" }));
        }
        Ok(())
    }

    pub async fn start_connection(
        self: &Arc<Self>,
        key: String,
        app_id: String,
        app_secret: String,
        api_origin: String,
    ) -> Result<(), String> {
        self.stop_connection(&key).await?;
        let (stop_tx, stop_rx) = watch::channel(false);
        let svc = Arc::clone(self);
        let key_clone = key.clone();
        let app_id_clone = app_id.clone();
        let api_origin_clone = api_origin.clone();

        let task = tokio::spawn(async move {
            run_ws_loop(svc, key_clone, app_id_clone, app_secret, api_origin_clone, stop_rx).await;
        });

        let mut guard = self
            .connections
            .lock()
            .map_err(|_| "ws connections mutex poisoned".to_string())?;
        guard.insert(
            key,
            WsConnectionHandle {
                stop_tx,
                task,
                state: "connecting".to_string(),
                api_origin,
                app_id,
            },
        );
        Ok(())
    }

    pub async fn handle_request(self: &Arc<Self>, payload: Value) -> Result<Value, String> {
        let action = payload
            .get("action")
            .and_then(Value::as_str)
            .ok_or_else(|| "missing lark request action".to_string())?;

        match action {
            "ws.start" => {
                let key = req_str(&payload, "key")?.to_string();
                let app_id = req_str(&payload, "appId")?.to_string();
                let app_secret = req_str(&payload, "appSecret")?.to_string();
                let api_origin = req_str(&payload, "apiOrigin")?.to_string();
                self.start_connection(key.clone(), app_id, app_secret, api_origin)
                    .await?;
                Ok(json!({ "ok": true, "key": key }))
            }
            "ws.stop" => {
                let key = req_str(&payload, "key")?;
                self.stop_connection(key).await?;
                Ok(json!({ "ok": true, "key": key }))
            }
            "ws.status" => {
                let guard = self
                    .connections
                    .lock()
                    .map_err(|_| "ws connections mutex poisoned".to_string())?;
                let list: Vec<Value> = guard
                    .iter()
                    .map(|(k, h)| {
                        json!({
                            "key": k,
                            "state": h.state,
                            "apiOrigin": h.api_origin,
                            "appId": h.app_id,
                        })
                    })
                    .collect();
                Ok(json!({ "connections": list }))
            }
            "pbbp2.encode" => encode_pbbp2_json(&payload),
            "pbbp2.decode" => decode_pbbp2_json(&payload),
            "doc.meta" => {
                let api_origin = req_str(&payload, "apiOrigin")?;
                let access_token = req_str(&payload, "accessToken")?;
                let url = req_str(&payload, "url")?;
                let doc_type = payload.get("docType").and_then(Value::as_str);
                let token = payload.get("token").and_then(Value::as_str);
                let meta =
                    fetch_feishu_doc_meta(api_origin, access_token, url, doc_type, token).await?;
                serde_json::to_value(meta).map_err(|e| e.to_string())
            }
            "doc.read" => {
                let api_origin = req_str(&payload, "apiOrigin")?;
                let access_token = req_str(&payload, "accessToken")?;
                let url = req_str(&payload, "url")?;
                let doc_type = payload.get("docType").and_then(Value::as_str);
                let token = payload.get("token").and_then(Value::as_str);
                let content =
                    fetch_feishu_doc_content(api_origin, access_token, url, doc_type, token)
                        .await?;
                serde_json::to_value(content).map_err(|e| e.to_string())
            }
            "doc.getMetaCached" => {
                let meta = get_feishu_doc_meta_cached(&self.cache, &payload).await?;
                serde_json::to_value(meta).map_err(|e| e.to_string())
            }
            "doc.readCached" => {
                let content = read_feishu_doc_cached(&self.cache, &payload).await?;
                serde_json::to_value(content).map_err(|e| e.to_string())
            }
            "media.download" => download_media_attachment(&self.http, &payload).await,
            "media.prepareAttachments" => prepare_attachments(&self.http, &payload).await,
            "messages.prepareSend" => prepare_send_message(&self.http, &payload).await,
            "chats.list"
            | "chats.batchQuery"
            | "chats.getDetail"
            | "chats.members"
            | "users.resolveBatch"
            | "users.searchAvatars"
            | "users.getSelfInfo"
            | "apps.listCatalog"
            | "apps.getBatch"
            | "bots.getInfo"
            | "bots.searchBatch"
            | "messages.searchRecent"
            | "messages.getDetail"
            | "messages.latestBatch"
            | "messages.pollRecent" => handle_directory_action(&self.http, action, &payload).await,
            "media.uploadImage" | "media.uploadFile" | "openapi.request" => {
                handle_openapi_action(&self.http, action, &payload).await
            }
            "reactions.hydrate" | "reactions.toggle" | "reactions.applyWsEvent" => {
                let mut res = self
                    .reactions
                    .handle_action(
                        &self.http,
                        &self.cache,
                        &self.auth,
                        &self.profiles,
                        action,
                        &payload,
                    )
                    .await?;
                if let Some(db_path) = payload.get("dbPath").and_then(Value::as_str)
                    && let Some(msg) = res.get("updatedMessage").filter(|v| !v.is_null()).cloned()
                {
                    let self_open_id = payload
                        .get("selfOpenId")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    let self_avatar_url = payload
                        .get("selfAvatarUrl")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    let hydrated = self.projection.hydrate_message_value(
                        &self.cache,
                        &self.profiles,
                        db_path,
                        self_open_id,
                        self_avatar_url,
                        msg,
                    );
                    if let Some(obj) = res.as_object_mut() {
                        obj.insert("updatedMessage".to_string(), hydrated);
                    }
                }
                if action == "reactions.toggle" {
                    append_lark_bridge_events(
                        &mut res,
                        payload.get("conversationId").and_then(Value::as_str),
                    );
                }
                Ok(res)
            }
            "messages.listCached"
            | "messages.getCached"
            | "messages.findCachedById"
            | "messages.listTopicsCached"
            | "messages.hydrateRawAndProject"
            | "messages.enrichQuotesAndThreads"
            | "messages.listAndSync"
            | "messages.listThreadAndSync"
            | "conversations.enrichMetadataAndPins" => {
                let mut res = self
                    .projection
                    .handle_action(
                        &self.http,
                        &self.cache,
                        &self.auth,
                        &self.profiles,
                        &self.reactions,
                        action,
                        &payload,
                    )
                    .await?;
                if matches!(
                    action,
                    "messages.listAndSync"
                        | "messages.listThreadAndSync"
                        | "conversations.enrichMetadataAndPins"
                ) {
                    append_lark_bridge_events(
                        &mut res,
                        payload.get("conversationId").and_then(Value::as_str),
                    );
                }
                Ok(res)
            }
            a if a.starts_with("conversations.") => {
                let mut res = handle_conversations_action(
                    &self.http,
                    &self.cache,
                    &self.auth,
                    &self.profiles,
                    a,
                    &payload,
                )
                .await?;
                if let Some(db_path) = payload.get("dbPath").and_then(Value::as_str) {
                    if a == "conversations.finalizeList"
                        && let Some(convs) = res.get("conversations").and_then(Value::as_array)
                    {
                        self.projection.record_conversations(db_path, convs);
                    }
                    if let Some(msg) = res.get("recalledMessage").filter(|v| !v.is_null()).cloned() {
                        let self_open_id = payload
                            .get("selfOpenId")
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        let self_avatar_url = payload
                            .get("selfAvatarUrl")
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        let hydrated = self.projection.hydrate_message_value(
                            &self.cache,
                            &self.profiles,
                            db_path,
                            self_open_id,
                            self_avatar_url,
                            msg,
                        );
                        if let Some(obj) = res.as_object_mut() {
                            obj.insert("recalledMessage".to_string(), hydrated);
                        }
                    }
                }
                if a == "conversations.recallMessage" {
                    append_lark_bridge_events(
                        &mut res,
                        payload.get("conversationId").and_then(Value::as_str),
                    );
                }
                Ok(res)
            }
            a if a.starts_with("messages.")
                || a.starts_with("chats.")
                || a.starts_with("reactions.") =>
            {
                handle_openapi_action(&self.http, a, &payload).await
            }
            "cache.threadRoots.rollup" => handle_thread_roots_rollup(&self.cache, &payload),
            "cache.topics.summarize" => handle_topics_summarize(&self.cache, &payload),
            "cache.close" => {
                if let Some(db_path) = payload.get("dbPath").and_then(Value::as_str) {
                    self.sync.clear_db(db_path);
                    self.projection.clear_db(db_path);
                    self.reactions.clear_db(db_path);
                    self.profiles.clear_db(db_path);
                }
                self.cache.handle_action("cache.close", &payload)
            }
            a if a.starts_with("sync.") => {
                self.sync
                    .handle_action(
                        &self.http,
                        &self.cache,
                        &self.auth,
                        &self.profiles,
                        &self.reactions,
                        &self.projection,
                        a,
                        &payload,
                    )
                    .await
            }
            "auth.connectBotAndSync" => {
                let auth_res = self
                    .auth
                    .handle_action(&self.http, "auth.connectBot", &payload)
                    .await?;
                let file_path = payload
                    .get("filePath")
                    .and_then(Value::as_str)
                    .ok_or_else(|| "missing filePath".to_string())?;
                let db_path = payload
                    .get("dbPath")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                let bot_open_id = auth_res
                    .get("botOpenId")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty());
                let mut sync_result: Option<Value> = None;
                if let (Some(db_path), Some(bot_open_id)) = (db_path, bot_open_id) {
                    self.cache
                        .handle_action("cache.init", &json!({ "dbPath": db_path }))?;
                    let bot_name = auth_res.get("botName").cloned().unwrap_or(Value::Null);
                    let bot_avatar = auth_res.get("botAvatarUrl").cloned().unwrap_or(Value::Null);
                    let app_id = auth_res
                        .get("appId")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    let mut entries = vec![json!({
                        "userId": bot_open_id,
                        "name": bot_name,
                        "avatarUrl": bot_avatar,
                        "kind": "bot",
                    })];
                    if !app_id.is_empty() {
                        entries.push(json!({
                            "userId": app_id,
                            "name": bot_name,
                            "avatarUrl": bot_avatar,
                            "kind": "bot",
                            "openBotId": bot_open_id,
                        }));
                    }
                    sync_result = Some(
                        self.profiles
                            .handle_action(
                                &self.http,
                                &self.cache,
                                &self.auth,
                                "profiles.remember",
                                &json!({
                                    "dbPath": db_path,
                                    "entries": entries,
                                }),
                            )
                            .await?,
                    );
                }
                let auth_status = self
                    .auth
                    .handle_action(&self.http, "auth.status", &json!({ "filePath": file_path }))
                    .await?;
                Ok(json!({
                    "authStatus": auth_status,
                    "botAvatarUrl": auth_res.get("botAvatarUrl").cloned().unwrap_or(Value::Null),
                    "syncResult": sync_result,
                }))
            }
            "auth.pollDeviceFlowAndSync" => {
                let auth_res = self
                    .auth
                    .handle_action(&self.http, "auth.pollDeviceFlow", &payload)
                    .await?;
                let status = auth_res
                    .get("status")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                if status != "connected" {
                    return Ok(json!({
                        "status": status,
                        "retryAfter": auth_res.get("retryAfter").cloned().unwrap_or(Value::Null),
                    }));
                }
                let file_path = payload
                    .get("filePath")
                    .and_then(Value::as_str)
                    .ok_or_else(|| "missing filePath".to_string())?;
                let db_path = payload
                    .get("dbPath")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                let user_open_id = auth_res
                    .get("userOpenId")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty());
                let mut sync_result: Option<Value> = None;
                if let (Some(db_path), Some(user_open_id)) = (db_path, user_open_id) {
                    self.cache
                        .handle_action("cache.init", &json!({ "dbPath": db_path }))?;
                    sync_result = Some(
                        self.profiles
                            .handle_action(
                                &self.http,
                                &self.cache,
                                &self.auth,
                                "profiles.remember",
                                &json!({
                                    "dbPath": db_path,
                                    "entries": [{
                                        "userId": user_open_id,
                                        "name": auth_res.get("displayName").cloned().unwrap_or(Value::Null),
                                        "avatarUrl": auth_res.get("userAvatarUrl").cloned().unwrap_or(Value::Null),
                                    }],
                                }),
                            )
                            .await?,
                    );
                }
                let auth_status = self
                    .auth
                    .handle_action(&self.http, "auth.status", &json!({ "filePath": file_path }))
                    .await?;
                Ok(json!({
                    "status": "connected",
                    "authStatus": auth_status,
                    "userAvatarUrl": auth_res.get("userAvatarUrl").cloned().unwrap_or(Value::Null),
                    "syncResult": sync_result,
                }))
            }
            "auth.signOutAndStatus" => {
                let file_path = payload
                    .get("filePath")
                    .and_then(Value::as_str)
                    .ok_or_else(|| "missing filePath".to_string())?;
                if let Some(db_path) = payload
                    .get("dbPath")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    let _ = self
                        .profiles
                        .handle_action(
                            &self.http,
                            &self.cache,
                            &self.auth,
                            "profiles.resetSelfRefresh",
                            &json!({ "dbPath": db_path }),
                        )
                        .await;
                }
                let _ = self
                    .auth
                    .handle_action(&self.http, "auth.signOut", &payload)
                    .await?;
                let auth_status = self
                    .auth
                    .handle_action(&self.http, "auth.status", &json!({ "filePath": file_path }))
                    .await?;
                Ok(json!({ "authStatus": auth_status }))
            }
            a if a.starts_with("auth.") => self.auth.handle_action(&self.http, a, &payload).await,
            a if a.starts_with("cache.") => self.cache.handle_action(a, &payload),
            "profiles.refreshSelfProfile" => {
                let mut res = self
                    .profiles
                    .handle_action(
                        &self.http,
                        &self.cache,
                        &self.auth,
                        "profiles.refreshSelfProfile",
                        &payload,
                    )
                    .await?;
                if res.get("accountUpdated").and_then(Value::as_bool) == Some(true)
                    && let Some(file_path) = payload
                        .get("filePath")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                {
                    let auth_status = self
                        .auth
                        .handle_action(&self.http, "auth.status", &json!({ "filePath": file_path }))
                        .await?;
                    if let Some(obj) = res.as_object_mut() {
                        obj.insert("authStatus".to_string(), auth_status);
                    }
                }
                Ok(res)
            }
            a if a.starts_with("profiles.") => {
                self.profiles
                    .handle_action(&self.http, &self.cache, &self.auth, a, &payload)
                    .await
            }
            a if a.starts_with("creds.") => handle_creds_action(a, &payload),
            other => Err(format!("unknown lark action: {other}")),
        }
    }
}

async fn run_ws_loop(
    svc: Arc<LarkWsBridgeService>,
    key: String,
    app_id: String,
    app_secret: String,
    api_origin: String,
    mut stop_rx: watch::Receiver<bool>,
) {
    let mut attempt: u32 = 0;
    let mut seq_counter: u64 = 1;
    loop {
        if *stop_rx.borrow() {
            break;
        }
        let endpoint_url = format!("{}/callback/ws/endpoint", api_origin.trim_end_matches('/'));
        let endpoint_res = svc
            .http
            .post(&endpoint_url)
            .json(&json!({ "AppID": app_id, "AppSecret": app_secret }))
            .send()
            .await;

        let mut reconnect_secs: u64 = 5;
        let connected = match endpoint_res {
            Ok(resp) if resp.status().is_success() => {
                let body: Value = resp.json().await.unwrap_or(Value::Null);
                let code = body.get("code").and_then(Value::as_i64).unwrap_or(-1);
                let ws_url_opt = body
                    .get("data")
                    .and_then(|d| d.get("URL"))
                    .and_then(Value::as_str)
                    .map(ToString::to_string);
                if code == 0
                    && let Some(ws_url) = ws_url_opt
                {
                    let ping_secs = body
                        .get("data")
                        .and_then(|d| d.get("ClientConfig"))
                        .and_then(|c| c.get("PingInterval"))
                        .and_then(Value::as_u64)
                        .unwrap_or(120)
                        .max(15);
                    if let Some(rc) = body
                        .get("data")
                        .and_then(|d| d.get("ClientConfig"))
                        .and_then(|c| c.get("ReconnectInterval"))
                        .and_then(Value::as_u64)
                    {
                        reconnect_secs = rc.clamp(1, 30);
                    }
                    let service_id = Url::parse(&ws_url)
                        .ok()
                        .and_then(|u| {
                            u.query_pairs()
                                .find(|(k, _)| k == "service_id")
                                .and_then(|(_, v)| v.parse::<i32>().ok())
                        })
                        .unwrap_or(0);

                    match tokio_tungstenite::connect_async(&ws_url).await {
                        Ok((ws_stream, _)) => {
                            attempt = 0;
                            svc.set_state(&key, "connected");
                            run_ws_connection(
                                &svc,
                                &key,
                                ws_stream,
                                service_id,
                                ping_secs,
                                &mut seq_counter,
                                &mut stop_rx,
                            )
                            .await;
                            true
                        }
                        Err(_) => false,
                    }
                } else {
                    false
                }
            }
            _ => false,
        };

        if *stop_rx.borrow() {
            break;
        }
        if connected {
            svc.set_state(&key, "degraded");
        } else {
            attempt = attempt.saturating_add(1);
            svc.set_state(&key, if attempt >= 3 { "offline" } else { "degraded" });
        }
        let delay = reconnect_secs.clamp(1, 30) + u64::from(attempt.min(4));
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(delay)) => {},
            _ = stop_rx.changed() => {
                if *stop_rx.borrow() {
                    break;
                }
            }
        }
    }
}

async fn run_ws_connection(
    svc: &Arc<LarkWsBridgeService>,
    key: &str,
    ws_stream: tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    service_id: i32,
    ping_secs: u64,
    seq_counter: &mut u64,
    stop_rx: &mut watch::Receiver<bool>,
) {
    let (mut sink, mut stream) = ws_stream.split();
    let mut ping_interval = tokio::time::interval(Duration::from_secs(ping_secs));
    ping_interval.tick().await;
    let mut assembler = ChunkAssembler::new(Duration::from_secs(10));

    loop {
        tokio::select! {
            changed = stop_rx.changed() => {
                if changed.is_err() || *stop_rx.borrow() {
                    let _ = sink.close().await;
                    break;
                }
            }
            _ = ping_interval.tick() => {
                *seq_counter += 1;
                let ping_frame = encode_pbbp2_frame(&Pbbp2Frame {
                    seq_id: *seq_counter,
                    log_id: 0,
                    service: service_id,
                    method: PBBP2_METHOD_CONTROL,
                    headers: vec![Pbbp2Header {
                        key: "type".to_string(),
                        value: "ping".to_string(),
                    }],
                    payload_encoding: None,
                    payload_type: None,
                    payload: None,
                    log_id_new: None,
                });
                if sink.send(WsMessage::Binary(ping_frame.into())).await.is_err() {
                    break;
                }
            }
            msg_opt = stream.next() => {
                let Some(msg_res) = msg_opt else {
                    break;
                };
                match msg_res {
                    Ok(WsMessage::Binary(bytes)) => {
                        let Ok(frame) = decode_pbbp2_frame(&bytes) else {
                            continue;
                        };
                        if frame.method != PBBP2_METHOD_DATA {
                            continue;
                        }
                        let msg_type = header_val(&frame.headers, "type").unwrap_or("");
                        if msg_type != "event" {
                            continue;
                        }
                        let msg_id = header_val(&frame.headers, "message_id").unwrap_or("");
                        let sum = header_val(&frame.headers, "sum")
                            .and_then(|s| s.parse::<usize>().ok())
                            .unwrap_or(1)
                            .max(1);
                        let seq = header_val(&frame.headers, "seq")
                            .and_then(|s| s.parse::<usize>().ok())
                            .unwrap_or(0);
                        let chunk = frame.payload.clone().unwrap_or_default();
                        let complete = if sum > 1 && !msg_id.is_empty() {
                            match assembler.push(msg_id, sum, seq, chunk) {
                                Some(buf) => buf,
                                None => continue,
                            }
                        } else {
                            chunk
                        };

                        let ack = encode_pbbp2_frame(&Pbbp2Frame {
                            seq_id: frame.seq_id,
                            log_id: frame.log_id,
                            service: frame.service,
                            method: PBBP2_METHOD_DATA,
                            headers: frame.headers.clone(),
                            payload_encoding: frame.payload_encoding.clone(),
                            payload_type: frame.payload_type.clone(),
                            payload: Some(b"{\"code\":200}".to_vec()),
                            log_id_new: frame.log_id_new.clone(),
                        });
                        if sink.send(WsMessage::Binary(ack.into())).await.is_err() {
                            break;
                        }

                        if let Ok(envelope) = serde_json::from_slice::<Value>(&complete) {
                            let _ = svc.events_tx.send(json!({
                                "key": key,
                                "kind": "event",
                                "envelope": envelope,
                            }));
                        }
                    }
                    Ok(WsMessage::Ping(p)) => {
                        let _ = sink.send(WsMessage::Pong(p)).await;
                    }
                    Ok(WsMessage::Close(_)) | Err(_) => {
                        break;
                    }
                    Ok(_) => {}
                }
            }
        }
    }
}

fn header_val<'a>(headers: &'a [Pbbp2Header], key: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|h| h.key == key)
        .map(|h| h.value.as_str())
}

fn parse_u64_field(v: Option<&Value>) -> Result<u64, String> {
    let Some(val) = v else {
        return Ok(0);
    };
    if let Some(n) = val.as_u64() {
        return Ok(n);
    }
    if let Some(s) = val.as_str() {
        return s
            .trim()
            .parse::<u64>()
            .map_err(|e| format!("invalid u64 string '{s}': {e}"));
    }
    Err("expected number or numeric string for u64".to_string())
}

fn encode_pbbp2_json(payload: &Value) -> Result<Value, String> {
    let seq_id = parse_u64_field(payload.get("seqId"))?;
    let log_id = parse_u64_field(payload.get("logId"))?;
    let service = payload
        .get("service")
        .and_then(Value::as_i64)
        .unwrap_or(0) as i32;
    let method = payload
        .get("method")
        .and_then(Value::as_i64)
        .unwrap_or(0) as i32;
    let headers: Vec<Pbbp2Header> = payload
        .get("headers")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|item| {
                    let k = item.get("key")?.as_str()?.to_string();
                    let v = item.get("value")?.as_str()?.to_string();
                    Some(Pbbp2Header { key: k, value: v })
                })
                .collect()
        })
        .unwrap_or_default();
    let payload_bytes = if let Some(b64) = payload.get("payloadBase64").and_then(Value::as_str) {
        Some(
            BASE64_STD
                .decode(b64)
                .map_err(|e| format!("invalid payloadBase64: {e}"))?,
        )
    } else {
        payload
            .get("payloadUtf8")
            .and_then(Value::as_str)
            .map(|utf8| utf8.as_bytes().to_vec())
    };

    let bytes = encode_pbbp2_frame(&Pbbp2Frame {
        seq_id,
        log_id,
        service,
        method,
        headers,
        payload_encoding: payload
            .get("payloadEncoding")
            .and_then(Value::as_str)
            .map(ToString::to_string),
        payload_type: payload
            .get("payloadType")
            .and_then(Value::as_str)
            .map(ToString::to_string),
        payload: payload_bytes,
        log_id_new: payload
            .get("logIdNew")
            .and_then(Value::as_str)
            .map(ToString::to_string),
    });

    Ok(json!({ "frameBase64": BASE64_STD.encode(bytes) }))
}

fn decode_pbbp2_json(payload: &Value) -> Result<Value, String> {
    let b64 = req_str(payload, "frameBase64")?;
    let bytes = BASE64_STD
        .decode(b64)
        .map_err(|e| format!("invalid frameBase64: {e}"))?;
    let frame = decode_pbbp2_frame(&bytes).map_err(|e| e.to_string())?;
    let headers: Vec<LarkPbbp2HeaderDto> = frame
        .headers
        .into_iter()
        .map(|h| LarkPbbp2HeaderDto {
            key: h.key,
            value: h.value,
        })
        .collect();
    let payload_b64 = frame.payload.as_ref().map(|p| BASE64_STD.encode(p));
    let payload_utf8 = frame
        .payload
        .as_ref()
        .and_then(|p| std::str::from_utf8(p).ok().map(ToString::to_string));

    Ok(json!({
        "seqId": frame.seq_id.to_string(),
        "logId": frame.log_id.to_string(),
        "service": frame.service,
        "method": frame.method,
        "headers": headers,
        "payloadEncoding": frame.payload_encoding,
        "payloadType": frame.payload_type,
        "payloadBase64": payload_b64,
        "payloadUtf8": payload_utf8,
        "logIdNew": frame.log_id_new,
    }))
}

fn append_lark_bridge_events(res: &mut Value, payload_conv_id: Option<&str>) {
    if res.get("skipped").and_then(Value::as_bool) == Some(true) {
        return;
    }
    let Some(obj) = res.as_object_mut() else {
        return;
    };
    let mut appended = Vec::new();
    for key in ["recalledMessage", "updatedMessage"] {
        if let Some(msg) = obj.get(key).filter(|v| v.is_object()).cloned() {
            let conv_id = msg
                .get("conversationId")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            appended.push(json!({
                "type": "message.updated",
                "channel": "lark",
                "conversationId": conv_id,
                "message": msg,
            }));
        }
    }
    if let Some(conv) = obj.get("updatedConversation").filter(|v| v.is_object()).cloned() {
        appended.push(json!({
            "type": "conversations.updated",
            "channel": "lark",
            "conversations": [conv],
        }));
    }
    if let Some(topics) = obj.get("topics").filter(|v| v.is_array()).cloned() {
        appended.push(json!({
            "type": "topics.updated",
            "channel": "lark",
            "topics": topics,
        }));
    }
    if let Some(pinned) = obj
        .get("updatedPinnedMessages")
        .and_then(Value::as_array)
        .cloned()
    {
        for msg in pinned {
            let conv_id = payload_conv_id
                .or_else(|| msg.get("conversationId").and_then(Value::as_str))
                .unwrap_or("")
                .to_string();
            appended.push(json!({
                "type": "message.updated",
                "channel": "lark",
                "conversationId": conv_id,
                "message": msg,
            }));
        }
    }
    if appended.is_empty() {
        return;
    }
    if let Some(existing) = obj.get_mut("events").and_then(Value::as_array_mut) {
        existing.extend(appended);
    } else {
        obj.insert("events".to_string(), Value::Array(appended));
    }
}

fn req_str<'a>(v: &'a Value, key: &str) -> Result<&'a str, String> {
    v.get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| format!("missing required string '{key}'"))
}
