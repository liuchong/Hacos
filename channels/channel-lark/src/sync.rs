use crate::auth_bridge::LarkAuthBridgeService;
use crate::cache::LarkCacheService;
use crate::cache_ops::{
    handle_thread_roots_rollup, is_lark_shared_webhook_app_id, is_raw_im_identifier,
};
use crate::conversations::{
    TouchInfo, derive_conversation_preview, handle_action as handle_conversations_action,
    sync_preview_from_cache,
};
use crate::credentials::load_credentials;
use crate::directory::handle_directory_action;
use crate::message_parser::{has_message_changed, parse_timestamp_ms, pick_raw_sender_name};
use crate::openapi::handle_openapi_action;
use crate::outbound::prepare_send_message;
use crate::profiles::{LarkProfileService, ProfileEntryInput, ProfileRuntimeCtx, SyncAccumulator};
use crate::projection::LarkProjectionService;
use crate::reactions::LarkReactionService;
use reqwest::Client;
use serde_json::{Map, Value, json};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

const EMPTY_PREVIEW_RECHECK_MS: i64 = 5 * 60_000;
const MAX_BG_PREVIEW_HYDRATE: usize = 20;
const BG_PREVIEW_CONCURRENCY: usize = 3;
const MAX_GLOBAL_CATCHUP_MS: i64 = 24 * 60 * 60_000;

static FALLBACK_UUID_SEQ: AtomicU64 = AtomicU64::new(1);

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn next_fallback_uuid() -> String {
    let seq = FALLBACK_UUID_SEQ.fetch_add(1, Ordering::Relaxed);
    format!("sync_{}_{}", now_ms(), seq)
}

fn req_str<'a>(v: &'a Value, key: &str) -> Result<&'a str, String> {
    v.get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| format!("missing required string '{key}'"))
}

fn opt_str<'a>(v: &'a Value, key: &str) -> Option<&'a str> {
    v.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

/// Howard Hinnant civil-from-days UTC formatter matching JS `Date.toISOString()`.
pub fn format_iso_utc_ms(ms: i64) -> String {
    let clamped = ms.max(0);
    let total_secs = clamped.div_euclid(1000);
    let millis = clamped.rem_euclid(1000);
    let days = total_secs.div_euclid(86_400);
    let secs_of_day = total_secs.rem_euclid(86_400);
    let hour = secs_of_day / 3_600;
    let minute = (secs_of_day % 3_600) / 60;
    let second = secs_of_day % 60;

    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = mp + if mp < 10 { 3 } else { -9 };
    let year = y + if month <= 2 { 1 } else { 0 };

    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
}

struct SyncDbState {
    checked_empty_preview_at: HashMap<String, i64>,
    global_sync_cursor_loaded: bool,
    last_global_sync_ms: i64,
}

impl Default for SyncDbState {
    fn default() -> Self {
        Self {
            checked_empty_preview_at: HashMap::new(),
            global_sync_cursor_loaded: false,
            last_global_sync_ms: now_ms(),
        }
    }
}

#[derive(Default)]
pub struct LarkSyncService {
    dbs: Mutex<HashMap<PathBuf, Arc<Mutex<SyncDbState>>>>,
}

impl LarkSyncService {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn clear_db(&self, db_path: &str) {
        if let Ok(mut guard) = self.dbs.lock() {
            guard.remove(&PathBuf::from(db_path));
        }
    }

    pub fn clear_all(&self) {
        if let Ok(mut guard) = self.dbs.lock() {
            guard.clear();
        }
    }

    fn state_for(&self, db_path: &str) -> Result<Arc<Mutex<SyncDbState>>, String> {
        let key = PathBuf::from(db_path);
        let mut guard = self
            .dbs
            .lock()
            .map_err(|_| "lark sync mutex poisoned".to_string())?;
        if let Some(existing) = guard.get(&key) {
            return Ok(Arc::clone(existing));
        }
        let created = Arc::new(Mutex::new(SyncDbState::default()));
        guard.insert(key, Arc::clone(&created));
        Ok(created)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn handle_action(
        &self,
        http: &Client,
        cache: &LarkCacheService,
        auth: &LarkAuthBridgeService,
        profiles: &LarkProfileService,
        reactions: &LarkReactionService,
        projection: &LarkProjectionService,
        action: &str,
        payload: &Value,
    ) -> Result<Value, String> {
        let db_path = req_str(payload, "dbPath")?;
        let state_arc = self.state_for(db_path)?;
        let ctx = SyncCtx {
            http,
            cache,
            auth,
            profiles,
            reactions,
            projection,
            state_arc: &state_arc,
            db_path,
            file_path: payload
                .get("filePath")
                .and_then(Value::as_str)
                .unwrap_or(""),
            api_origin: payload
                .get("apiOrigin")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim_end_matches('/'),
            accounts_origin: payload
                .get("accountsOrigin")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim_end_matches('/'),
            self_open_id: payload
                .get("selfOpenId")
                .and_then(Value::as_str)
                .unwrap_or(""),
            self_avatar_url: payload
                .get("selfAvatarUrl")
                .and_then(Value::as_str)
                .unwrap_or(""),
            thread_throttle_epoch: payload
                .get("threadThrottleEpoch")
                .and_then(Value::as_u64)
                .unwrap_or(0),
            reaction_throttle_epoch: payload
                .get("reactionThrottleEpoch")
                .and_then(Value::as_u64)
                .unwrap_or(0),
        };

        profiles.ensure_hydrated(cache, db_path)?;

        match action {
            "sync.listConversations" => ctx.list_conversations().await,
            "sync.hydrateMissingPreviews" => {
                let chat_ids: Vec<String> = payload
                    .get("chatIds")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|v| v.as_str().map(ToString::to_string))
                            .collect()
                    })
                    .unwrap_or_default();
                ctx.hydrate_missing_previews(&chat_ids).await
            }
            "sync.sendMessage" => ctx.send_message(payload).await,
            "sync.handleWsEvent" => {
                let envelope = payload.get("envelope").cloned().unwrap_or(Value::Null);
                ctx.handle_ws_event(&envelope).await
            }
            "sync.pollActiveConversation" => {
                let conversation_id = req_str(payload, "conversationId")?;
                ctx.poll_active_conversation(conversation_id).await
            }
            "sync.pollUserGlobalMessages" => ctx.poll_user_global_messages().await,
            other => Err(format!("unknown lark sync action: {other}")),
        }
    }
}

struct SyncCtx<'a> {
    http: &'a Client,
    cache: &'a LarkCacheService,
    auth: &'a LarkAuthBridgeService,
    profiles: &'a LarkProfileService,
    reactions: &'a LarkReactionService,
    projection: &'a LarkProjectionService,
    state_arc: &'a Arc<Mutex<SyncDbState>>,
    db_path: &'a str,
    file_path: &'a str,
    api_origin: &'a str,
    accounts_origin: &'a str,
    self_open_id: &'a str,
    self_avatar_url: &'a str,
    thread_throttle_epoch: u64,
    reaction_throttle_epoch: u64,
}

struct DiscoveredUserMessages {
    discovered_chats: Vec<Value>,
    meta_by_chat: Map<String, Value>,
}

impl SyncCtx<'_> {
    fn rctx<'b>(&'b self, self_open_id_override: &'b str) -> ProfileRuntimeCtx<'b> {
        ProfileRuntimeCtx {
            http: self.http,
            cache: self.cache,
            auth: self.auth,
            db_path: self.db_path,
            file_path: self.file_path,
            api_origin: self.api_origin,
            accounts_origin: self.accounts_origin,
            self_open_id: self_open_id_override,
        }
    }

    async fn ensure_access_token(
        &self,
        sync: &mut SyncAccumulator,
    ) -> Result<(String, String, Value), String> {
        let tok_res = self
            .auth
            .ensure_access_token_json(
                self.http,
                self.file_path,
                self.api_origin,
                self.accounts_origin,
            )
            .await?;
        let token = tok_res
            .get("token")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let auth_mode = tok_res
            .get("authMode")
            .and_then(Value::as_str)
            .unwrap_or("bot")
            .to_string();
        let creds = tok_res.get("creds").cloned().unwrap_or(Value::Null);
        if creds.is_object() {
            sync.latest_creds = Some(creds.clone());
        }
        Ok((token, auth_mode, creds))
    }

    fn resolved_self_open_id(&self, creds: Option<&Value>) -> String {
        if !self.self_open_id.is_empty() {
            return self.self_open_id.to_string();
        }
        if let Some(c) = creds {
            let mode = opt_str(c, "authMode").unwrap_or("bot");
            let id = if mode == "user" {
                opt_str(c, "userOpenId")
            } else {
                opt_str(c, "botOpenId")
            };
            if let Some(id) = id {
                return id.to_string();
            }
        }
        String::new()
    }

    fn upsert_message_values(&self, msgs: &[Value], insert_if_absent: bool) -> Result<(), String> {
        let rows: Vec<(String, String, i64, i64, String)> = msgs
            .iter()
            .filter_map(|msg| {
                let mid = opt_str(msg, "messageId")?.to_string();
                let cid = opt_str(msg, "conversationId")?.to_string();
                let created_at = msg.get("createdAt").and_then(Value::as_i64).unwrap_or(0);
                let seq = msg.get("seq").and_then(Value::as_i64).unwrap_or(0);
                Some((mid, cid, created_at, seq, msg.to_string()))
            })
            .collect();
        self.cache
            .upsert_messages_batch(self.db_path, &rows, insert_if_absent)
    }

    async fn get_cached_messages(&self, conv_id: &str, ids: Option<&[String]>) -> Vec<Value> {
        let mut payload = json!({
            "dbPath": self.db_path,
            "conversationId": conv_id,
            "selfOpenId": self.self_open_id,
            "selfAvatarUrl": self.self_avatar_url,
        });
        if let Some(id_list) = ids
            && !id_list.is_empty()
            && let Some(obj) = payload.as_object_mut()
        {
            obj.insert("messageIds".to_string(), json!(id_list));
        }
        self.projection
            .handle_action(
                self.http,
                self.cache,
                self.auth,
                self.profiles,
                self.reactions,
                "messages.getCached",
                &payload,
            )
            .await
            .ok()
            .and_then(|v| v.get("messages").and_then(Value::as_array).cloned())
            .unwrap_or_default()
    }

    async fn find_cached_message_by_id(&self, msg_id: &str, chat_id: Option<&str>) -> Option<Value> {
        let mut payload = json!({
            "dbPath": self.db_path,
            "messageId": msg_id,
            "selfOpenId": self.self_open_id,
            "selfAvatarUrl": self.self_avatar_url,
        });
        if let Some(cid) = chat_id.filter(|s| !s.is_empty())
            && let Some(obj) = payload.as_object_mut()
        {
            obj.insert("chatId".to_string(), json!(cid));
        }
        self.projection
            .handle_action(
                self.http,
                self.cache,
                self.auth,
                self.profiles,
                self.reactions,
                "messages.findCachedById",
                &payload,
            )
            .await
            .ok()
            .and_then(|v| v.get("message").filter(|m| !m.is_null()).cloned())
    }

    #[allow(clippy::too_many_arguments)]
    async fn project_raw_messages(
        &self,
        conv_id: &str,
        raw_items: &[Value],
        source: &str,
        hydrate_cards: bool,
        resolve_names: bool,
        use_cached_existing: bool,
        sync: &mut SyncAccumulator,
    ) -> Result<Vec<Value>, String> {
        if raw_items.is_empty() {
            return Ok(Vec::new());
        }
        let res = self
            .projection
            .handle_action(
                self.http,
                self.cache,
                self.auth,
                self.profiles,
                self.reactions,
                "messages.hydrateRawAndProject",
                &json!({
                    "dbPath": self.db_path,
                    "filePath": self.file_path,
                    "apiOrigin": self.api_origin,
                    "accountsOrigin": self.accounts_origin,
                    "selfOpenId": self.self_open_id,
                    "selfAvatarUrl": self.self_avatar_url,
                    "conversationId": conv_id,
                    "rawItems": raw_items,
                    "source": source,
                    "hydrateCards": hydrate_cards,
                    "resolveNames": resolve_names,
                    "useCachedExisting": use_cached_existing,
                }),
            )
            .await?;
        absorb_creds_from_res(&res, sync);
        Ok(res
            .get("messages")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default())
    }

    async fn enrich_quotes_and_threads(
        &self,
        conv_id: &str,
        messages: Vec<Value>,
        sync: &mut SyncAccumulator,
    ) -> Vec<Value> {
        if messages.is_empty() {
            return messages;
        }
        let res = match self
            .projection
            .handle_action(
                self.http,
                self.cache,
                self.auth,
                self.profiles,
                self.reactions,
                "messages.enrichQuotesAndThreads",
                &json!({
                    "dbPath": self.db_path,
                    "filePath": self.file_path,
                    "apiOrigin": self.api_origin,
                    "accountsOrigin": self.accounts_origin,
                    "selfOpenId": self.self_open_id,
                    "selfAvatarUrl": self.self_avatar_url,
                    "conversationId": conv_id,
                    "messages": messages,
                    "threadThrottleEpoch": self.thread_throttle_epoch,
                }),
            )
            .await
        {
            Ok(v) => v,
            Err(_) => return Vec::new(),
        };
        absorb_creds_from_res(&res, sync);
        res.get("messages")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default()
    }

    fn push_thread_root_rollup(
        &self,
        conv_id: &str,
        replies: &[Value],
        already_updated_ids: Option<&[String]>,
        events: &mut Vec<Value>,
    ) {
        if replies.is_empty() {
            return;
        }
        let mut payload = json!({
            "dbPath": self.db_path,
            "conversationId": conv_id,
            "replies": replies,
        });
        if let Some(ids) = already_updated_ids
            && !ids.is_empty()
            && let Some(obj) = payload.as_object_mut()
        {
            obj.insert("alreadyUpdatedIds".to_string(), json!(ids));
        }
        if let Ok(res) = handle_thread_roots_rollup(self.cache, &payload)
            && let Some(roots) = res.get("updatedRoots").and_then(Value::as_array)
        {
            for root in roots {
                events.push(json!({
                    "type": "message.updated",
                    "channel": "lark",
                    "conversationId": conv_id,
                    "message": root,
                }));
            }
        }
    }

    async fn push_topics_if_relevant(&self, messages: &[Value], events: &mut Vec<Value>) {
        if !has_topic_activity(messages) {
            return;
        }
        let Ok(res) = self
            .projection
            .handle_action(
                self.http,
                self.cache,
                self.auth,
                self.profiles,
                self.reactions,
                "messages.listTopicsCached",
                &json!({
                    "dbPath": self.db_path,
                    "limit": 100,
                    "scanLimit": 1000,
                    "selfOpenId": self.self_open_id,
                    "selfAvatarUrl": self.self_avatar_url,
                }),
            )
            .await
        else {
            return;
        };
        if let Some(topics) = res.get("topics") {
            events.push(json!({
                "type": "topics.updated",
                "channel": "lark",
                "topics": topics,
            }));
        }
    }

    fn collect_and_remember_inline_profiles(
        &self,
        raw_items: &[Value],
        resolve_unknown_users: bool,
        self_open_id: &str,
        sync: &mut SyncAccumulator,
    ) -> Vec<String> {
        let mut inline_profiles = Vec::new();
        let mut unresolved_senders = Vec::new();
        for item in raw_items {
            let sender = item.get("sender");
            let raw_id = sender
                .and_then(|s| opt_str(s, "id"))
                .or_else(|| opt_str(item, "sender_id"))
                .unwrap_or("")
                .to_string();
            let open_bot_id = sender
                .and_then(|s| opt_str(s, "open_bot_id"))
                .map(ToString::to_string);
            let sender_name = pick_raw_sender_name(sender);
            let is_webhook = is_lark_shared_webhook_app_id(&raw_id);
            let is_agent = sender
                .and_then(|s| s.get("is_agent"))
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let sender_type = sender.and_then(|s| opt_str(s, "sender_type"));
            let id_type = sender.and_then(|s| opt_str(s, "id_type"));
            let is_app = is_webhook
                || sender_type == Some("app")
                || id_type == Some("app_id")
                || raw_id.starts_with("cli_")
                || open_bot_id.is_some();
            let kind = if is_agent {
                "agent"
            } else if is_webhook {
                "webhook"
            } else if is_app {
                "bot"
            } else {
                "user"
            };
            if let Some(ref obid) = open_bot_id {
                inline_profiles.push(ProfileEntryInput {
                    user_id: obid.clone(),
                    name: sender_name.clone(),
                    avatar_url: None,
                    kind: Some(kind.to_string()),
                    open_bot_id: None,
                });
            }
            if !raw_id.is_empty()
                && !is_webhook
                && (sender_name.is_some() || kind != "user" || open_bot_id.is_some())
            {
                inline_profiles.push(ProfileEntryInput {
                    user_id: raw_id,
                    name: sender_name,
                    avatar_url: None,
                    kind: Some(kind.to_string()),
                    open_bot_id,
                });
            } else if resolve_unknown_users
                && raw_id.starts_with("ou_")
                && raw_id != self_open_id
                && !self.profiles.has_user_name(self.db_path, &raw_id)
            {
                unresolved_senders.push(raw_id);
            }
        }
        if !inline_profiles.is_empty() {
            let _ = self.profiles.remember_profiles_in_place(
                self.cache,
                self.db_path,
                &inline_profiles,
                sync,
            );
        }

        // Harvest mention names into profile cache as well.
        let mut mention_profiles = Vec::new();
        for msg in raw_items {
            if let Some(mentions) = msg.get("mentions").and_then(Value::as_array) {
                for m in mentions {
                    let mid = match m.get("id") {
                        Some(Value::String(s)) => s.trim(),
                        Some(Value::Object(obj)) => {
                            obj.get("open_id").and_then(Value::as_str).unwrap_or("").trim()
                        }
                        _ => "",
                    };
                    let mname = opt_str(m, "name").unwrap_or("");
                    if !mid.is_empty() && !mname.is_empty() {
                        mention_profiles.push(ProfileEntryInput {
                            user_id: mid.to_string(),
                            name: Some(mname.to_string()),
                            avatar_url: None,
                            kind: None,
                            open_bot_id: None,
                        });
                    }
                }
            }
        }
        if !mention_profiles.is_empty() {
            let _ = self.profiles.remember_profiles_in_place(
                self.cache,
                self.db_path,
                &mention_profiles,
                sync,
            );
        }

        unresolved_senders
    }

    async fn discover_recent_user_messages(
        &self,
        known_chat_ids: &HashSet<String>,
        self_open_id: &str,
        events: &mut Vec<Value>,
        sync: &mut SyncAccumulator,
    ) -> Result<DiscoveredUserMessages, String> {
        let (search_token, _, _) = self.ensure_access_token(sync).await?;
        let Ok(search_res) = handle_directory_action(
            self.http,
            "messages.searchRecent",
            &json!({
                "apiOrigin": self.api_origin,
                "accessToken": search_token,
            }),
        )
        .await
        else {
            return Ok(DiscoveredUserMessages {
                discovered_chats: Vec::new(),
                meta_by_chat: Map::new(),
            });
        };

        let p2p_search_items = search_res
            .get("p2pItems")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let all_search_items = search_res
            .get("allItems")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or(&[]);

        let p2p_ids = extract_search_message_ids(p2p_search_items);
        let p2p_message_ids: HashSet<String> = p2p_ids.iter().cloned().collect();
        let mut p2p_chat_ids = HashSet::new();
        for item in p2p_search_items.iter().chain(all_search_items.iter()) {
            if let Some(meta) = item.get("meta_data")
                && meta.get("is_p2p_chat").and_then(Value::as_bool) == Some(true)
                && let Some(cid) = opt_str(meta, "chat_id")
            {
                p2p_chat_ids.insert(cid.to_string());
            }
        }

        let all_ids = extract_search_message_ids(all_search_items);
        let mut message_ids = Vec::new();
        let mut seen_msg_ids = HashSet::new();
        for id in p2p_ids.into_iter().chain(all_ids) {
            if seen_msg_ids.insert(id.clone()) {
                message_ids.push(id);
            }
        }
        if message_ids.is_empty() {
            return Ok(DiscoveredUserMessages {
                discovered_chats: Vec::new(),
                meta_by_chat: Map::new(),
            });
        }

        let (mget_token, _, _) = self.ensure_access_token(sync).await?;
        let raw_items = handle_openapi_action(
            self.http,
            "messages.mget",
            &json!({
                "apiOrigin": self.api_origin,
                "accessToken": mget_token,
                "messageIds": message_ids,
            }),
        )
        .await
        .ok()
        .and_then(|v| v.get("items").and_then(Value::as_array).cloned())
        .unwrap_or_default();

        if raw_items.is_empty() {
            return Ok(DiscoveredUserMessages {
                discovered_chats: Vec::new(),
                meta_by_chat: Map::new(),
            });
        }

        let unresolved = self.collect_and_remember_inline_profiles(
            &raw_items,
            true,
            self_open_id,
            sync,
        );
        let missing_after_inline: Vec<String> = unresolved
            .into_iter()
            .filter(|id| !self.profiles.has_user_name(self.db_path, id))
            .collect();
        if !missing_after_inline.is_empty() {
            let rctx = self.rctx(self_open_id);
            let _ = self
                .profiles
                .resolve_user_names_in_place(&rctx, &missing_after_inline, sync)
                .await;
        }

        let mut chat_order: Vec<String> = Vec::new();
        let mut raw_by_chat: HashMap<String, Vec<Value>> = HashMap::new();
        for item in raw_items {
            let Some(cid) = opt_str(&item, "chat_id").map(ToString::to_string) else {
                continue;
            };
            let mid = opt_str(&item, "message_id").unwrap_or("");
            if p2p_message_ids.contains(mid) {
                p2p_chat_ids.insert(cid.clone());
            }
            if !raw_by_chat.contains_key(&cid) {
                chat_order.push(cid.clone());
            }
            raw_by_chat.entry(cid).or_default().push(item);
        }

        let mut msgs_by_chat: HashMap<String, Vec<Value>> = HashMap::new();
        let mut peer_id_by_chat: HashMap<String, String> = HashMap::new();
        let mut peer_name_by_chat: HashMap<String, String> = HashMap::new();
        let mut changed_all: Vec<Value> = Vec::new();
        let mut changed_by_chat: Vec<(String, Vec<Value>)> = Vec::new();

        for cid in &chat_order {
            let chat_raw_items = &raw_by_chat[cid];
            let existing_msgs = self.get_cached_messages(cid, None).await;
            let prev_by_id: HashMap<String, Value> = existing_msgs
                .into_iter()
                .filter_map(|m| {
                    let mid = opt_str(&m, "messageId")?.to_string();
                    Some((mid, m))
                })
                .collect();

            let projected = self
                .project_raw_messages(cid, chat_raw_items, "search", false, false, true, sync)
                .await?;
            for (idx, item) in chat_raw_items.iter().enumerate() {
                let Some(msg) = projected.get(idx) else {
                    continue;
                };
                let sender_id = item
                    .get("sender")
                    .and_then(|s| opt_str(s, "id"))
                    .or_else(|| opt_str(item, "sender_id"))
                    .unwrap_or("");
                let raw_sname = item
                    .get("sender")
                    .and_then(|s| opt_str(s, "sender_name").or_else(|| opt_str(s, "name")))
                    .map(ToString::to_string)
                    .or_else(|| {
                        let mine = msg.get("mine").and_then(Value::as_bool).unwrap_or(false);
                        let ms = opt_str(msg, "senderName")?;
                        if !mine && !is_raw_im_identifier(ms) {
                            Some(ms.to_string())
                        } else {
                            None
                        }
                    });
                if !sender_id.is_empty() && sender_id != self_open_id {
                    peer_id_by_chat
                        .entry(cid.clone())
                        .or_insert_with(|| sender_id.to_string());
                    if let Some(ref sn) = raw_sname
                        && sn != sender_id
                        && !is_raw_im_identifier(sn)
                    {
                        peer_name_by_chat
                            .entry(cid.clone())
                            .or_insert_with(|| sn.clone());
                    }
                }
            }

            let mut changed: Vec<Value> = projected
                .iter()
                .filter(|m| {
                    let mid = opt_str(m, "messageId").unwrap_or("");
                    has_message_changed(prev_by_id.get(mid), m)
                })
                .cloned()
                .collect();
            msgs_by_chat.insert(cid.clone(), projected);
            changed.sort_by_key(|m| m.get("createdAt").and_then(Value::as_i64).unwrap_or(0));

            if !changed.is_empty() {
                changed = self.enrich_quotes_and_threads(cid, changed, sync).await;
                self.upsert_message_values(&changed, false)?;
                changed_all.extend(changed.iter().cloned());
                changed_by_chat.push((cid.clone(), changed));
            }
        }

        for (cid, changed) in changed_by_chat {
            let changed_ids: Vec<String> = changed
                .iter()
                .filter_map(|m| opt_str(m, "messageId").map(ToString::to_string))
                .collect();
            events.push(json!({
                "type": "messages.appended",
                "channel": "lark",
                "conversationId": cid,
                "messages": changed,
            }));
            self.push_thread_root_rollup(&cid, &changed, Some(&changed_ids), events);
        }
        if !changed_all.is_empty() {
            self.push_topics_if_relevant(&changed_all, events).await;
        }

        let mut meta_by_chat = Map::new();
        for cid in &chat_order {
            if let Some(msgs) = msgs_by_chat.get(cid) {
                let mut entry = Map::new();
                if let Some(prev) = derive_conversation_preview(msgs) {
                    entry.insert("preview".to_string(), prev);
                }
                if let Some(pn) = peer_name_by_chat.get(cid) {
                    entry.insert("peerName".to_string(), json!(pn));
                }
                meta_by_chat.insert(cid.clone(), Value::Object(entry));
            }
        }

        let missing_chat_ids: Vec<String> = chat_order
            .into_iter()
            .filter(|id| !known_chat_ids.contains(id))
            .take(50)
            .collect();
        let mut chat_by_id: HashMap<String, Value> = HashMap::new();
        if !missing_chat_ids.is_empty() {
            let (tok, _, _) = self.ensure_access_token(sync).await?;
            if let Ok(batch_res) = handle_directory_action(
                self.http,
                "chats.batchQuery",
                &json!({
                    "apiOrigin": self.api_origin,
                    "accessToken": tok,
                    "chatIds": missing_chat_ids,
                }),
            )
            .await
                && let Some(arr) = batch_res.get("items").and_then(Value::as_array)
            {
                for chat in arr {
                    if let Some(cid) = opt_str(chat, "chat_id") {
                        chat_by_id.insert(cid.to_string(), chat.clone());
                    }
                }
            }
        }

        let discovered_chats: Vec<Value> = missing_chat_ids
            .into_iter()
            .map(|cid| {
                let mut obj = chat_by_id
                    .get(&cid)
                    .and_then(Value::as_object)
                    .cloned()
                    .unwrap_or_default();
                obj.insert("chat_id".to_string(), json!(cid));
                if obj
                    .get("chat_mode")
                    .and_then(Value::as_str)
                    .is_none_or(|s| s.trim().is_empty())
                {
                    let mode = if p2p_chat_ids.contains(&cid) {
                        "p2p"
                    } else {
                        "group"
                    };
                    obj.insert("chat_mode".to_string(), json!(mode));
                }
                if obj
                    .get("p2p_target_id")
                    .and_then(Value::as_str)
                    .is_none_or(|s| s.trim().is_empty())
                    && let Some(pid) = peer_id_by_chat.get(&cid)
                {
                    obj.insert("p2p_target_id".to_string(), json!(pid));
                }
                Value::Object(obj)
            })
            .collect();

        Ok(DiscoveredUserMessages {
            discovered_chats,
            meta_by_chat,
        })
    }

    async fn list_conversations(&self) -> Result<Value, String> {
        let creds = load_credentials(self.file_path);
        if creds.get("connected").and_then(Value::as_bool) != Some(true) {
            return Ok(json!({
                "conversations": [],
                "missingPreviewIds": [],
                "events": [],
            }));
        }

        let mut sync = SyncAccumulator::default();
        let mut events: Vec<Value> = Vec::new();
        let (list_token, auth_mode, fresh_creds) = self.ensure_access_token(&mut sync).await?;
        let eff_self_open_id = self.resolved_self_open_id(Some(&fresh_creds));

        let listed_res = handle_directory_action(
            self.http,
            "chats.list",
            &json!({
                "apiOrigin": self.api_origin,
                "accessToken": list_token,
            }),
        )
        .await?;
        let items: Vec<Value> = listed_res
            .get("items")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let seen_chat_ids: HashSet<String> = items
            .iter()
            .filter_map(|item| opt_str(item, "chat_id").map(ToString::to_string))
            .collect();

        let (discovered_chats, recent_meta) = if auth_mode == "user" {
            match self
                .discover_recent_user_messages(
                    &seen_chat_ids,
                    &eff_self_open_id,
                    &mut events,
                    &mut sync,
                )
                .await
            {
                Ok(d) => (d.discovered_chats, d.meta_by_chat),
                Err(_) => (Vec::new(), Map::new()),
            }
        } else {
            (Vec::new(), Map::new())
        };

        let fin_res = handle_conversations_action(
            self.http,
            self.cache,
            self.auth,
            self.profiles,
            "conversations.finalizeList",
            &json!({
                "dbPath": self.db_path,
                "filePath": self.file_path,
                "apiOrigin": self.api_origin,
                "accountsOrigin": self.accounts_origin,
                "selfOpenId": eff_self_open_id,
                "items": items,
                "discoveredChats": discovered_chats,
                "recentMeta": recent_meta,
            }),
        )
        .await?;

        if let Some(convs) = fin_res.get("conversations").and_then(Value::as_array) {
            self.projection.record_conversations(self.db_path, convs);
        }

        let mut out = Map::new();
        out.insert(
            "conversations".to_string(),
            fin_res
                .get("conversations")
                .cloned()
                .unwrap_or_else(|| json!([])),
        );
        out.insert(
            "missingPreviewIds".to_string(),
            fin_res
                .get("missingPreviewIds")
                .cloned()
                .unwrap_or_else(|| json!([])),
        );
        out.insert("events".to_string(), Value::Array(events));
        merge_sync_fields(&fin_res, &sync, &mut out);
        Ok(Value::Object(out))
    }

    async fn hydrate_missing_previews(&self, chat_ids: &[String]) -> Result<Value, String> {
        if chat_ids.is_empty() {
            return Ok(json!({ "events": [] }));
        }
        let now = now_ms();
        let targets: Vec<String> = {
            let st = self
                .state_arc
                .lock()
                .map_err(|_| "lark sync mutex poisoned".to_string())?;
            chat_ids
                .iter()
                .filter(|id| {
                    let prev = st.checked_empty_preview_at.get(*id).copied().unwrap_or(0);
                    now - prev >= EMPTY_PREVIEW_RECHECK_MS
                })
                .take(MAX_BG_PREVIEW_HYDRATE)
                .cloned()
                .collect()
        };
        if targets.is_empty() {
            return Ok(json!({ "events": [] }));
        }

        let mut sync = SyncAccumulator::default();
        let mut events: Vec<Value> = Vec::new();
        let Ok((token, _, _)) = self.ensure_access_token(&mut sync).await else {
            return Ok(json!({ "events": [] }));
        };
        let Ok(batch_res) = handle_directory_action(
            self.http,
            "messages.latestBatch",
            &json!({
                "apiOrigin": self.api_origin,
                "accessToken": token,
                "chatIds": targets,
                "concurrency": BG_PREVIEW_CONCURRENCY,
            }),
        )
        .await
        else {
            return Ok(json!({ "events": [] }));
        };

        let Some(entries) = batch_res.get("items").and_then(Value::as_array) else {
            return Ok(json!({ "events": [] }));
        };

        for entry in entries {
            let Some(cid) = opt_str(entry, "chatId") else {
                continue;
            };
            let raw_opt = entry.get("message").filter(|v| !v.is_null());
            let Some(raw) = raw_opt else {
                if let Ok(mut st) = self.state_arc.lock() {
                    st.checked_empty_preview_at.insert(cid.to_string(), now_ms());
                }
                continue;
            };
            let Some(mid) = opt_str(raw, "message_id") else {
                if let Ok(mut st) = self.state_arc.lock() {
                    st.checked_empty_preview_at.insert(cid.to_string(), now_ms());
                }
                continue;
            };

            let existing = self
                .get_cached_messages(cid, Some(&[mid.to_string()]))
                .await
                .into_iter()
                .next();
            let projected = self
                .project_raw_messages(cid, std::slice::from_ref(raw), "chat", true, true, true, &mut sync)
                .await?;
            let Some(msg) = projected.into_iter().next() else {
                break;
            };
            if existing.is_none() || has_message_changed(existing.as_ref(), &msg) {
                self.upsert_message_values(std::slice::from_ref(&msg), existing.is_none())?;
                events.push(json!({
                    "type": "messages.appended",
                    "channel": "lark",
                    "conversationId": cid,
                    "messages": [msg.clone()],
                }));
                let msg_slice = [msg];
                self.push_thread_root_rollup(cid, &msg_slice, None, &mut events);
                self.push_topics_if_relevant(&msg_slice, &mut events).await;
            }
            if let Ok((conv_opt, changed)) = sync_preview_from_cache(
                self.cache,
                self.profiles,
                self.db_path,
                cid,
                &TouchInfo {
                    title: None,
                    chat_mode: None,
                    avatar_url: None,
                    preview: None,
                    force_preview: false,
                },
            ) {
                if changed
                    && let Some(ref conv) = conv_opt
                {
                    events.push(json!({
                        "type": "conversations.updated",
                        "channel": "lark",
                        "conversations": [conv],
                    }));
                }
                let has_preview = conv_opt
                    .as_ref()
                    .and_then(|c| opt_str(c, "lastMessagePreview"))
                    .is_some();
                if !has_preview
                    && let Ok(mut st) = self.state_arc.lock()
                {
                    st.checked_empty_preview_at.insert(cid.to_string(), now_ms());
                }
            }
        }

        let mut out = Map::new();
        out.insert("events".to_string(), Value::Array(events));
        if let Some(ref creds) = sync.latest_creds {
            out.insert("creds".to_string(), creds.clone());
        }
        Ok(Value::Object(out))
    }

    async fn send_message(&self, payload: &Value) -> Result<Value, String> {
        let input = payload
            .get("input")
            .ok_or_else(|| "missing required object 'input'".to_string())?;
        let conversation_id = req_str(input, "conversationId")?;
        let text = input.get("text").and_then(Value::as_str).unwrap_or("");
        let title = input.get("title").and_then(Value::as_str);
        let kind = input.get("kind").and_then(Value::as_str);
        let code_language = input.get("codeLanguage").and_then(Value::as_str);
        let mentions = input
            .get("mentions")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let reply_to_message_id = opt_str(input, "replyToMessageId").map(ToString::to_string);
        let reply_in_thread = input
            .get("replyInThread")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let also_send_to_chat = input
            .get("alsoSendToChat")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let idempotency_key = opt_str(payload, "idempotencyKey")
            .or_else(|| opt_str(input, "uuid"))
            .map(ToString::to_string)
            .unwrap_or_else(next_fallback_uuid);

        let creds = load_credentials(self.file_path);
        let auth_mode = opt_str(&creds, "authMode").unwrap_or("bot").to_string();

        let attachment_list: Vec<Value> = if let Some(atts) = input
            .get("attachments")
            .and_then(Value::as_array)
            .filter(|a| !a.is_empty())
        {
            atts.clone()
        } else if let Some(att_path) = opt_str(input, "attachmentPath") {
            let att_kind = match kind {
                Some("image" | "file" | "video" | "audio" | "sticker") => kind,
                _ => None,
            };
            let mut single = Map::new();
            single.insert("path".to_string(), json!(att_path));
            if let Some(v) = input.get("attachmentName").filter(|v| !v.is_null()) {
                single.insert("name".to_string(), v.clone());
            }
            if let Some(v) = input.get("attachmentMimeType").filter(|v| !v.is_null()) {
                single.insert("mimeType".to_string(), v.clone());
            }
            if let Some(ak) = att_kind {
                single.insert("kind".to_string(), json!(ak));
            }
            if let Some(v) = input.get("durationMs").filter(|v| !v.is_null()) {
                single.insert("durationMs".to_string(), v.clone());
            }
            if let Some(v) = input.get("videoCoverBase64").filter(|v| !v.is_null()) {
                single.insert("videoCoverBase64".to_string(), v.clone());
            }
            vec![Value::Object(single)]
        } else {
            Vec::new()
        };

        let is_sticker_passthrough = attachment_list.len() == 1
            && attachment_list[0].get("kind").and_then(Value::as_str) == Some("sticker")
            && opt_str(&attachment_list[0], "larkFileKey").is_some();

        let mut sync = SyncAccumulator::default();
        let mut prepare_payload = json!({
            "text": text,
            "title": title,
            "kind": kind,
            "codeLanguage": code_language,
            "mentions": mentions,
            "authMode": auth_mode,
            "attachments": attachment_list,
        });
        if !attachment_list.is_empty() && !is_sticker_passthrough {
            let tenant_res = self
                .auth
                .ensure_tenant_access_token_json(
                    self.http,
                    self.file_path,
                    self.api_origin,
                    self.accounts_origin,
                )
                .await?;
            if let Some(tc) = tenant_res.get("creds").filter(|v| v.is_object()) {
                sync.latest_creds = Some(tc.clone());
            }
            if let Some(obj) = prepare_payload.as_object_mut() {
                obj.insert("apiOrigin".to_string(), json!(self.api_origin));
                obj.insert(
                    "accessToken".to_string(),
                    tenant_res.get("token").cloned().unwrap_or(json!("")),
                );
            }
        }

        let prepared = prepare_send_message(self.http, &prepare_payload).await?;
        let msg_type = req_str(&prepared, "msgType")?.to_string();
        let content_json = prepared
            .get("contentJson")
            .and_then(Value::as_str)
            .unwrap_or("{}")
            .to_string();
        let active_mentions = prepared
            .get("activeMentions")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();

        let (send_token, _, fresh_creds) = self.ensure_access_token(&mut sync).await?;
        let eff_self_open_id = self.resolved_self_open_id(Some(&fresh_creds));

        let send_res = if let Some(ref reply_to_id) = reply_to_message_id {
            handle_openapi_action(
                self.http,
                "messages.reply",
                &json!({
                    "apiOrigin": self.api_origin,
                    "accessToken": send_token,
                    "replyToMessageId": reply_to_id,
                    "msgType": msg_type,
                    "contentJson": content_json,
                    "replyInThread": reply_in_thread,
                    "uuid": idempotency_key,
                }),
            )
            .await?
        } else {
            handle_openapi_action(
                self.http,
                "messages.send",
                &json!({
                    "apiOrigin": self.api_origin,
                    "accessToken": send_token,
                    "receiveId": conversation_id,
                    "msgType": msg_type,
                    "contentJson": content_json,
                    "uuid": idempotency_key,
                }),
            )
            .await?
        };

        let raw_data = send_res.get("data").filter(|v| !v.is_null());
        let has_server_id = raw_data.and_then(|d| opt_str(d, "message_id")).is_some();
        let raw_to_project = build_sent_raw_message(
            raw_data,
            conversation_id,
            reply_to_message_id.as_deref(),
            &msg_type,
            &content_json,
            &idempotency_key,
            &eff_self_open_id,
        );

        let projected = self
            .project_raw_messages(
                conversation_id,
                &[raw_to_project],
                "none",
                false,
                false,
                false,
                &mut sync,
            )
            .await?
            .into_iter()
            .next()
            .ok_or_else(|| "failed to project sent lark message".to_string())?;

        let mut msg_obj = projected.as_object().cloned().unwrap_or_default();
        msg_obj.insert("mine".to_string(), json!(true));
        if !has_server_id {
            msg_obj.insert("clientMsgId".to_string(), json!(idempotency_key));
            msg_obj.insert("senderName".to_string(), json!("我"));
        }
        let proj_text = msg_obj.get("text").and_then(Value::as_str).unwrap_or("");
        if proj_text.is_empty() && !text.is_empty() {
            msg_obj.insert("text".to_string(), json!(text));
        }
        if !active_mentions.is_empty() {
            msg_obj.insert("mentions".to_string(), Value::Array(active_mentions));
        }
        if let Some(ref reply_to_id) = reply_to_message_id
            && opt_str(&Value::Object(msg_obj.clone()), "parentId").is_none()
        {
            msg_obj.insert("parentId".to_string(), json!(reply_to_id));
        }
        if reply_in_thread {
            msg_obj.insert("threadOnly".to_string(), json!(true));
            if let Some(ref reply_to_id) = reply_to_message_id
                && opt_str(&Value::Object(msg_obj.clone()), "rootId").is_none()
            {
                let fallback_root = msg_obj
                    .get("parentId")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .unwrap_or(reply_to_id.as_str())
                    .to_string();
                msg_obj.insert("rootId".to_string(), json!(fallback_root));
            }
        } else {
            msg_obj.insert("threadOnly".to_string(), json!(false));
        }

        let mut msg = Value::Object(msg_obj);
        let has_parent = opt_str(&msg, "parentId").is_some();
        let needs_quote = msg.get("quote").is_none_or(Value::is_null)
            || msg
                .get("quoteChain")
                .and_then(Value::as_array)
                .is_none_or(Vec::is_empty);
        if has_parent && needs_quote {
            let enriched = self
                .enrich_quotes_and_threads(conversation_id, vec![msg.clone()], &mut sync)
                .await;
            if let Some(first) = enriched.into_iter().next() {
                msg = first;
            }
        }

        let mut events: Vec<Value> = Vec::new();
        self.upsert_message_values(std::slice::from_ref(&msg), false)?;
        if let Ok((Some(conv), true)) = sync_preview_from_cache(
            self.cache,
            self.profiles,
            self.db_path,
            conversation_id,
            &TouchInfo {
                title: None,
                chat_mode: None,
                avatar_url: None,
                preview: None,
                force_preview: false,
            },
        ) {
            events.push(json!({
                "type": "conversations.updated",
                "channel": "lark",
                "conversations": [conv],
            }));
        }
        events.push(json!({
            "type": "messages.appended",
            "channel": "lark",
            "conversationId": conversation_id,
            "messages": [msg.clone()],
        }));
        let msg_slice = [msg.clone()];
        self.push_thread_root_rollup(conversation_id, &msg_slice, None, &mut events);
        self.push_topics_if_relevant(&msg_slice, &mut events).await;

        if reply_to_message_id.is_some() && reply_in_thread && also_send_to_chat {
            let companion_key = format!("{idempotency_key}_chat");
            let (chat_token, _, _) = self.ensure_access_token(&mut sync).await?;
            let chat_res = handle_openapi_action(
                self.http,
                "messages.send",
                &json!({
                    "apiOrigin": self.api_origin,
                    "accessToken": chat_token,
                    "receiveId": conversation_id,
                    "msgType": msg_type,
                    "contentJson": content_json,
                    "uuid": companion_key,
                }),
            )
            .await?;
            let chat_raw_data = chat_res.get("data").filter(|v| !v.is_null());
            let has_chat_id = chat_raw_data
                .and_then(|d| opt_str(d, "message_id"))
                .is_some();
            let raw_chat = build_sent_raw_message(
                chat_raw_data,
                conversation_id,
                None,
                &msg_type,
                &content_json,
                &companion_key,
                &eff_self_open_id,
            );
            if let Some(chat_base) = self
                .project_raw_messages(
                    conversation_id,
                    &[raw_chat],
                    "none",
                    false,
                    false,
                    false,
                    &mut sync,
                )
                .await?
                .into_iter()
                .next()
            {
                let mut chat_obj = chat_base.as_object().cloned().unwrap_or_default();
                chat_obj.insert("mine".to_string(), json!(true));
                chat_obj.insert("threadOnly".to_string(), json!(false));
                if !has_chat_id {
                    chat_obj.insert("clientMsgId".to_string(), json!(companion_key));
                    chat_obj.insert("senderName".to_string(), json!("我"));
                }
                let ct = chat_obj.get("text").and_then(Value::as_str).unwrap_or("");
                if ct.is_empty() && !text.is_empty() {
                    chat_obj.insert("text".to_string(), json!(text));
                }
                let chat_msg = Value::Object(chat_obj);
                self.upsert_message_values(std::slice::from_ref(&chat_msg), false)?;
                if let Ok((Some(conv), true)) = sync_preview_from_cache(
                    self.cache,
                    self.profiles,
                    self.db_path,
                    conversation_id,
                    &TouchInfo {
                        title: None,
                        chat_mode: None,
                        avatar_url: None,
                        preview: None,
                        force_preview: false,
                    },
                ) {
                    events.push(json!({
                        "type": "conversations.updated",
                        "channel": "lark",
                        "conversations": [conv],
                    }));
                }
                events.push(json!({
                    "type": "messages.appended",
                    "channel": "lark",
                    "conversationId": conversation_id,
                    "messages": [chat_msg],
                }));
            }
        }

        let mut out = Map::new();
        out.insert("message".to_string(), msg);
        out.insert("events".to_string(), Value::Array(events));
        if let Some(ref cr) = sync.latest_creds {
            out.insert("creds".to_string(), cr.clone());
        }
        Ok(Value::Object(out))
    }

    async fn handle_ws_event(&self, envelope: &Value) -> Result<Value, String> {
        let Some(event_type) = envelope.pointer("/header/event_type").and_then(Value::as_str) else {
            return Ok(json!({ "events": [] }));
        };
        let Some(event) = envelope.get("event").filter(|v| v.is_object()) else {
            return Ok(json!({ "events": [] }));
        };

        let mut sync = SyncAccumulator::default();
        let mut events: Vec<Value> = Vec::new();

        match event_type {
            "im.message.receive_v1" => {
                let raw_msg = event.get("message");
                let raw_sender = event.get("sender");
                let message_id = raw_msg.and_then(|m| opt_str(m, "message_id")).unwrap_or("");
                let chat_id = raw_msg.and_then(|m| opt_str(m, "chat_id")).unwrap_or("");
                if message_id.is_empty() || chat_id.is_empty() {
                    return Ok(json!({ "events": [] }));
                }
                let sender_open_id = raw_sender
                    .and_then(|s| s.get("sender_id"))
                    .and_then(|sid| {
                        opt_str(sid, "open_id")
                            .or_else(|| opt_str(sid, "user_id"))
                            .or_else(|| opt_str(sid, "app_id"))
                    })
                    .unwrap_or("");

                let mut raw_proj = Map::new();
                raw_proj.insert("message_id".to_string(), json!(message_id));
                if let Some(v) = raw_msg.and_then(|m| opt_str(m, "root_id")) {
                    raw_proj.insert("root_id".to_string(), json!(v));
                }
                if let Some(v) = raw_msg.and_then(|m| opt_str(m, "parent_id")) {
                    raw_proj.insert("parent_id".to_string(), json!(v));
                }
                if let Some(v) = raw_msg.and_then(|m| opt_str(m, "thread_id")) {
                    raw_proj.insert("thread_id".to_string(), json!(v));
                }
                raw_proj.insert("chat_id".to_string(), json!(chat_id));
                let mt = raw_msg
                    .and_then(|m| opt_str(m, "message_type").or_else(|| opt_str(m, "msg_type")))
                    .unwrap_or("text");
                raw_proj.insert("msg_type".to_string(), json!(mt));
                if let Some(ct) = raw_msg.and_then(|m| m.get("create_time")).filter(|v| !v.is_null()) {
                    raw_proj.insert("create_time".to_string(), ct.clone());
                }
                raw_proj.insert("sender_id".to_string(), json!(sender_open_id));
                if let Some(rs) = raw_sender {
                    if let Some(st) = rs.get("sender_type").filter(|v| !v.is_null()) {
                        raw_proj.insert("sender_type".to_string(), st.clone());
                    }
                    let mut sender_obj = Map::new();
                    sender_obj.insert("id".to_string(), json!(sender_open_id));
                    if let Some(st) = rs.get("sender_type").filter(|v| !v.is_null()) {
                        sender_obj.insert("sender_type".to_string(), st.clone());
                    }
                    if let Some(ia) = rs.get("is_agent").filter(|v| !v.is_null()) {
                        sender_obj.insert("is_agent".to_string(), ia.clone());
                    }
                    raw_proj.insert("sender".to_string(), Value::Object(sender_obj));
                }
                let content = raw_msg
                    .and_then(|m| m.get("content"))
                    .and_then(Value::as_str)
                    .unwrap_or("{}");
                raw_proj.insert("content".to_string(), json!(content));
                if let Some(mentions) = raw_msg.and_then(|m| m.get("mentions")).filter(|v| !v.is_null()) {
                    raw_proj.insert("mentions".to_string(), mentions.clone());
                }

                let prev = self
                    .get_cached_messages(chat_id, Some(&[message_id.to_string()]))
                    .await
                    .into_iter()
                    .next();
                let Some(mut projected) = self
                    .project_raw_messages(
                        chat_id,
                        &[Value::Object(raw_proj)],
                        "ws",
                        true,
                        true,
                        true,
                        &mut sync,
                    )
                    .await?
                    .into_iter()
                    .next()
                else {
                    return Ok(json!({ "events": [] }));
                };

                let needs_quote = projected.get("quote").is_none_or(Value::is_null)
                    || projected
                        .get("quoteChain")
                        .and_then(Value::as_array)
                        .is_none_or(Vec::is_empty);
                if opt_str(&projected, "parentId").is_some() && needs_quote {
                    let enriched = self
                        .enrich_quotes_and_threads(chat_id, vec![projected.clone()], &mut sync)
                        .await;
                    if let Some(first) = enriched.into_iter().next() {
                        projected = first;
                    }
                }
                if !has_message_changed(prev.as_ref(), &projected) {
                    return Ok(build_sync_events_result(events, &sync));
                }

                self.upsert_message_values(std::slice::from_ref(&projected), false)?;
                events.push(json!({
                    "type": "messages.appended",
                    "channel": "lark",
                    "conversationId": chat_id,
                    "messages": [projected.clone()],
                }));
                let msg_slice = [projected];
                self.push_thread_root_rollup(chat_id, &msg_slice, None, &mut events);
                self.push_topics_if_relevant(&msg_slice, &mut events).await;

                let chat_mode = raw_msg
                    .and_then(|m| m.get("chat_type"))
                    .and_then(Value::as_str)
                    .filter(|s| s.eq_ignore_ascii_case("p2p"))
                    .map(|_| "p2p")
                    .unwrap_or("group");
                let sender_title = if chat_mode == "p2p"
                    && !sender_open_id.is_empty()
                    && sender_open_id != self.self_open_id
                {
                    self.profiles.lookup_user_name(self.db_path, sender_open_id)
                } else {
                    None
                };
                if let Ok((Some(conv), true)) = sync_preview_from_cache(
                    self.cache,
                    self.profiles,
                    self.db_path,
                    chat_id,
                    &TouchInfo {
                        title: sender_title.as_deref(),
                        chat_mode: Some(chat_mode),
                        avatar_url: None,
                        preview: None,
                        force_preview: false,
                    },
                ) {
                    events.push(json!({
                        "type": "conversations.updated",
                        "channel": "lark",
                        "conversations": [conv],
                    }));
                }
            }
            "im.message.recalled_v1" => {
                let message_id = opt_str(event, "message_id").unwrap_or("");
                let chat_id = opt_str(event, "chat_id").unwrap_or("");
                if message_id.is_empty() || chat_id.is_empty() {
                    return Ok(json!({ "events": [] }));
                }
                let res = handle_conversations_action(
                    self.http,
                    self.cache,
                    self.auth,
                    self.profiles,
                    "conversations.applyWsRecalled",
                    &json!({
                        "dbPath": self.db_path,
                        "conversationId": chat_id,
                        "messageId": message_id,
                    }),
                )
                .await?;
                if let Some(msg) = res.get("recalledMessage").filter(|v| !v.is_null()).cloned() {
                    let hydrated = self.projection.hydrate_message_value(
                        self.cache,
                        self.profiles,
                        self.db_path,
                        self.self_open_id,
                        self.self_avatar_url,
                        msg,
                    );
                    events.push(json!({
                        "type": "message.updated",
                        "channel": "lark",
                        "conversationId": chat_id,
                        "message": hydrated,
                    }));
                }
                if let Some(conv) = res.get("updatedConversation").filter(|v| !v.is_null()) {
                    events.push(json!({
                        "type": "conversations.updated",
                        "channel": "lark",
                        "conversations": [conv],
                    }));
                }
            }
            "im.message.message_edited_v1" => {
                let raw_edit = event
                    .get("message")
                    .filter(|v| v.is_object())
                    .unwrap_or(event);
                let message_id = opt_str(raw_edit, "message_id").unwrap_or("");
                if message_id.is_empty() {
                    return Ok(json!({ "events": [] }));
                }
                let existing = self
                    .find_cached_message_by_id(message_id, opt_str(raw_edit, "chat_id"))
                    .await;

                let fetched_raw = match self.ensure_access_token(&mut sync).await {
                    Ok((token, _, _)) => handle_directory_action(
                        self.http,
                        "messages.getDetail",
                        &json!({
                            "apiOrigin": self.api_origin,
                            "accessToken": token,
                            "messageId": message_id,
                        }),
                    )
                    .await
                    .ok()
                    .and_then(|d| {
                        d.get("items")
                            .and_then(Value::as_array)
                            .and_then(|arr| arr.first())
                            .filter(|item| opt_str(item, "message_id").is_some())
                            .cloned()
                    }),
                    Err(_) => None,
                };

                let chat_id = fetched_raw
                    .as_ref()
                    .and_then(|r| opt_str(r, "chat_id"))
                    .or_else(|| opt_str(raw_edit, "chat_id"))
                    .or_else(|| existing.as_ref().and_then(|m| opt_str(m, "conversationId")))
                    .unwrap_or("")
                    .to_string();
                if chat_id.is_empty() {
                    return Ok(build_sync_events_result(events, &sync));
                }

                let has_fallback_fields = raw_edit
                    .pointer("/body/content")
                    .and_then(Value::as_str)
                    .is_some()
                    || raw_edit.get("content").and_then(Value::as_str).is_some()
                    || raw_edit.get("message_type").and_then(Value::as_str).is_some()
                    || raw_edit.get("msg_type").and_then(Value::as_str).is_some();

                let raw_source = if let Some(fr) = fetched_raw {
                    fr
                } else if has_fallback_fields {
                    let mut fb = Map::new();
                    fb.insert("message_id".to_string(), json!(message_id));
                    fb.insert("chat_id".to_string(), json!(chat_id));
                    for k in ["root_id", "parent_id", "thread_id", "update_time", "sender_type"] {
                        if let Some(v) = raw_edit.get(k).filter(|v| !v.is_null()) {
                            fb.insert(k.to_string(), v.clone());
                        }
                    }
                    let mt = raw_edit
                        .get("message_type")
                        .or_else(|| raw_edit.get("msg_type"))
                        .and_then(Value::as_str)
                        .unwrap_or("text");
                    fb.insert("msg_type".to_string(), json!(mt));
                    let create_time = opt_str(raw_edit, "create_time")
                        .map(ToString::to_string)
                        .unwrap_or_else(|| {
                            existing
                                .as_ref()
                                .and_then(|e| e.get("createdAt"))
                                .and_then(Value::as_i64)
                                .unwrap_or_else(now_ms)
                                .to_string()
                        });
                    fb.insert("create_time".to_string(), json!(create_time));
                    fb.insert("updated".to_string(), json!(true));
                    if let Some(sid) = opt_str(raw_edit, "sender_id")
                        .or_else(|| existing.as_ref().and_then(|e| opt_str(e, "senderId")))
                    {
                        fb.insert("sender_id".to_string(), json!(sid));
                    }
                    if let Some(s) = raw_edit.get("sender").filter(|v| !v.is_null()) {
                        fb.insert("sender".to_string(), s.clone());
                    }
                    let content = raw_edit
                        .pointer("/body/content")
                        .or_else(|| raw_edit.get("content"))
                        .and_then(Value::as_str)
                        .unwrap_or("{}");
                    fb.insert("content".to_string(), json!(content));
                    if let Some(m) = raw_edit.get("mentions").filter(|v| !v.is_null()) {
                        fb.insert("mentions".to_string(), m.clone());
                    }
                    Value::Object(fb)
                } else {
                    return Ok(build_sync_events_result(events, &sync));
                };

                let existing_ts = existing
                    .as_ref()
                    .and_then(|e| {
                        e.get("updatedAt")
                            .or_else(|| e.get("createdAt"))
                            .and_then(Value::as_i64)
                    })
                    .unwrap_or(0);
                let src_update_ms = raw_source
                    .get("update_time")
                    .and_then(Value::as_str)
                    .map(|s| parse_timestamp_ms(Some(s)))
                    .unwrap_or(0);
                let edit_now = src_update_ms.max(now_ms()).max(existing_ts + 1);

                let mut raw_edited = raw_source.as_object().cloned().unwrap_or_default();
                raw_edited.insert("updated".to_string(), json!(true));
                raw_edited.insert("update_time".to_string(), json!(edit_now.to_string()));
                let proj_source = if existing
                    .as_ref()
                    .and_then(|e| e.get("threadOnly"))
                    .and_then(Value::as_bool)
                    == Some(false)
                {
                    "chat"
                } else {
                    "ws"
                };

                let Some(projected) = self
                    .project_raw_messages(
                        &chat_id,
                        &[Value::Object(raw_edited)],
                        proj_source,
                        true,
                        true,
                        true,
                        &mut sync,
                    )
                    .await?
                    .into_iter()
                    .next()
                else {
                    return Ok(build_sync_events_result(events, &sync));
                };

                let mut upd_obj = projected.as_object().cloned().unwrap_or_default();
                if let Some(ref ex) = existing {
                    if let Some(ca) = ex.get("createdAt").and_then(Value::as_i64).filter(|&v| v > 0) {
                        upd_obj.insert("createdAt".to_string(), json!(ca));
                    }
                    if opt_str(&Value::Object(upd_obj.clone()), "threadId").is_none()
                        && let Some(tid) = opt_str(ex, "threadId")
                    {
                        upd_obj.insert("threadId".to_string(), json!(tid));
                    }
                    if let Some(trc) = ex.get("threadReplyCount").filter(|v| !v.is_null()) {
                        upd_obj.insert("threadReplyCount".to_string(), trc.clone());
                    }
                    if let Some(tlr) = ex.get("threadLatestReply").filter(|v| !v.is_null()) {
                        upd_obj.insert("threadLatestReply".to_string(), tlr.clone());
                    }
                }
                let proj_updated_at = upd_obj.get("updatedAt").and_then(Value::as_i64).unwrap_or(0);
                upd_obj.insert("updatedAt".to_string(), json!(proj_updated_at.max(edit_now)));

                let mut updated = Value::Object(upd_obj);
                let needs_quote = updated.get("quote").is_none_or(Value::is_null)
                    || updated
                        .get("quoteChain")
                        .and_then(Value::as_array)
                        .is_none_or(Vec::is_empty);
                if opt_str(&updated, "parentId").is_some() && needs_quote {
                    let enriched = self
                        .enrich_quotes_and_threads(&chat_id, vec![updated.clone()], &mut sync)
                        .await;
                    if let Some(first) = enriched.into_iter().next() {
                        updated = first;
                    }
                }
                if !has_message_changed(existing.as_ref(), &updated) {
                    return Ok(build_sync_events_result(events, &sync));
                }

                self.upsert_message_values(std::slice::from_ref(&updated), false)?;
                events.push(json!({
                    "type": "message.updated",
                    "channel": "lark",
                    "conversationId": chat_id,
                    "message": updated,
                }));
                if let Ok((Some(conv), true)) = sync_preview_from_cache(
                    self.cache,
                    self.profiles,
                    self.db_path,
                    &chat_id,
                    &TouchInfo {
                        title: None,
                        chat_mode: None,
                        avatar_url: None,
                        preview: None,
                        force_preview: true,
                    },
                ) {
                    events.push(json!({
                        "type": "conversations.updated",
                        "channel": "lark",
                        "conversations": [conv],
                    }));
                }
            }
            "im.message.reaction.created_v1" | "im.message.reaction.deleted_v1" => {
                let res = self
                    .reactions
                    .handle_action(
                        self.http,
                        self.cache,
                        self.auth,
                        self.profiles,
                        "reactions.applyWsEvent",
                        &json!({
                            "dbPath": self.db_path,
                            "filePath": self.file_path,
                            "apiOrigin": self.api_origin,
                            "accountsOrigin": self.accounts_origin,
                            "selfOpenId": self.self_open_id,
                            "eventType": event_type,
                            "event": event,
                        }),
                    )
                    .await?;
                absorb_creds_from_res(&res, &mut sync);
                if let Some(msg) = res.get("updatedMessage").filter(|v| !v.is_null()).cloned() {
                    let hydrated = self.projection.hydrate_message_value(
                        self.cache,
                        self.profiles,
                        self.db_path,
                        self.self_open_id,
                        self.self_avatar_url,
                        msg,
                    );
                    if let Some(cid) = opt_str(&hydrated, "conversationId") {
                        events.push(json!({
                            "type": "message.updated",
                            "channel": "lark",
                            "conversationId": cid,
                            "message": hydrated,
                        }));
                    }
                }
            }
            _ => {}
        }

        Ok(build_sync_events_result(events, &sync))
    }

    async fn poll_active_conversation(&self, conv_id: &str) -> Result<Value, String> {
        let prev_rows = self.get_cached_messages(conv_id, None).await;
        let prev_by_id: HashMap<String, Value> = prev_rows
            .into_iter()
            .filter_map(|m| {
                let mid = opt_str(&m, "messageId")?.to_string();
                Some((mid, m))
            })
            .collect();

        let res = self
            .projection
            .handle_action(
                self.http,
                self.cache,
                self.auth,
                self.profiles,
                self.reactions,
                "messages.listAndSync",
                &json!({
                    "dbPath": self.db_path,
                    "filePath": self.file_path,
                    "apiOrigin": self.api_origin,
                    "accountsOrigin": self.accounts_origin,
                    "selfOpenId": self.self_open_id,
                    "selfAvatarUrl": self.self_avatar_url,
                    "conversationId": conv_id,
                    "limit": 25,
                    "reactionLimit": 10,
                    "reactionMinIntervalMs": 3500,
                    "reactionThrottleEpoch": self.reaction_throttle_epoch,
                    "threadThrottleEpoch": self.thread_throttle_epoch,
                }),
            )
            .await?;

        let mut events: Vec<Value> = Vec::new();
        if let Some(conv) = res.get("updatedConversation").filter(|v| !v.is_null()) {
            events.push(json!({
                "type": "conversations.updated",
                "channel": "lark",
                "conversations": [conv],
            }));
        }
        if let Some(topics) = res.get("topics").filter(|v| !v.is_null()) {
            events.push(json!({
                "type": "topics.updated",
                "channel": "lark",
                "topics": topics,
            }));
        }

        let latest = res
            .get("messages")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let changed: Vec<Value> = latest
            .into_iter()
            .filter(|m| {
                let mid = opt_str(m, "messageId").unwrap_or("");
                has_message_changed(prev_by_id.get(mid), m)
            })
            .collect();
        if !changed.is_empty() {
            events.push(json!({
                "type": "messages.appended",
                "channel": "lark",
                "conversationId": conv_id,
                "messages": changed,
            }));
        }

        let mut out = Map::new();
        out.insert("events".to_string(), Value::Array(events));
        for k in ["profiles", "tenantApps", "changedConversations", "creds"] {
            if let Some(v) = res.get(k) {
                out.insert(k.to_string(), v.clone());
            }
        }
        Ok(Value::Object(out))
    }

    async fn poll_user_global_messages(&self) -> Result<Value, String> {
        let creds = load_credentials(self.file_path);
        let connected = creds.get("connected").and_then(Value::as_bool) == Some(true);
        let auth_mode = opt_str(&creds, "authMode").unwrap_or("bot");
        if !connected || auth_mode != "user" {
            return Ok(json!({ "events": [] }));
        }

        let now = now_ms();
        let cursor_ms = {
            let mut st = self
                .state_arc
                .lock()
                .map_err(|_| "lark sync mutex poisoned".to_string())?;
            if !st.global_sync_cursor_loaded {
                st.global_sync_cursor_loaded = true;
                let persisted = self
                    .cache
                    .get_meta_value(self.db_path, "last_global_sync_ms")
                    .ok()
                    .flatten()
                    .and_then(|s| s.parse::<i64>().ok())
                    .unwrap_or(0);
                st.last_global_sync_ms = if persisted > 0 {
                    persisted.min(now).max(now - MAX_GLOBAL_CATCHUP_MS)
                } else {
                    now - 5 * 60_000
                };
            }
            st.last_global_sync_ms
        };

        let mut sync = SyncAccumulator::default();
        let (token, _, fresh_creds) = self.ensure_access_token(&mut sync).await?;
        let eff_self_open_id = self.resolved_self_open_id(Some(&fresh_creds));
        let since_iso = format_iso_utc_ms((cursor_ms - 10_000).max(0));
        let now_iso = format_iso_utc_ms(now);

        let search_res = handle_directory_action(
            self.http,
            "messages.pollRecent",
            &json!({
                "apiOrigin": self.api_origin,
                "accessToken": token,
                "startIso": since_iso,
                "endIso": now_iso,
            }),
        )
        .await?;

        let search_items = search_res
            .get("items")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let mut p2p_search_chats = HashSet::new();
        for item in search_items {
            if let Some(meta) = item.get("meta_data")
                && meta.get("is_p2p_chat").and_then(Value::as_bool) == Some(true)
                && let Some(cid) = opt_str(meta, "chat_id")
            {
                p2p_search_chats.insert(cid.to_string());
            }
        }
        let message_ids: Vec<String> = extract_search_message_ids(search_items)
            .into_iter()
            .take(50)
            .collect();
        if message_ids.is_empty() {
            return Ok(build_sync_events_result(Vec::new(), &sync));
        }

        let mget_res = handle_openapi_action(
            self.http,
            "messages.mget",
            &json!({
                "apiOrigin": self.api_origin,
                "accessToken": token,
                "messageIds": message_ids,
            }),
        )
        .await?;
        let items = mget_res
            .get("items")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        if items.is_empty() {
            return Ok(build_sync_events_result(Vec::new(), &sync));
        }

        self.collect_and_remember_inline_profiles(&items, false, &eff_self_open_id, &mut sync);

        let mut chat_order: Vec<String> = Vec::new();
        let mut by_chat: HashMap<String, Vec<Value>> = HashMap::new();
        let mut max_ts = cursor_ms;
        for item in items {
            let Some(cid) = opt_str(&item, "chat_id").map(ToString::to_string) else {
                continue;
            };
            let ts = parse_timestamp_ms(item.get("create_time").and_then(Value::as_str));
            if ts > max_ts {
                max_ts = ts;
            }
            if !by_chat.contains_key(&cid) {
                chat_order.push(cid.clone());
            }
            by_chat.entry(cid).or_default().push(item);
        }

        let mut cached_convs: HashMap<String, Value> = HashMap::new();
        for row in self.cache.list_all_conversation_rows(self.db_path)? {
            if !row.payload_json.is_empty()
                && let Ok(parsed) = serde_json::from_str::<Value>(&row.payload_json)
            {
                cached_convs.insert(row.conversation_id, parsed);
            }
        }
        let unknown_chat_ids: Vec<String> = chat_order
            .iter()
            .filter(|id| !cached_convs.contains_key(*id))
            .take(50)
            .cloned()
            .collect();
        let mut queried_chats: HashMap<String, Value> = HashMap::new();
        if !unknown_chat_ids.is_empty()
            && let Ok(batch_res) = handle_directory_action(
                self.http,
                "chats.batchQuery",
                &json!({
                    "apiOrigin": self.api_origin,
                    "accessToken": token,
                    "chatIds": unknown_chat_ids,
                }),
            )
            .await
        {
            let mut peer_ids = Vec::new();
            if let Some(arr) = batch_res.get("items").and_then(Value::as_array) {
                for c in arr {
                    if let Some(cid) = opt_str(c, "chat_id") {
                        queried_chats.insert(cid.to_string(), c.clone());
                        if let Some(pid) = opt_str(c, "p2p_target_id") {
                            peer_ids.push(pid.to_string());
                        }
                    }
                }
            }
            if !peer_ids.is_empty() {
                let rctx = self.rctx(&eff_self_open_id);
                let _ = self
                    .profiles
                    .resolve_user_names_in_place(&rctx, &peer_ids, &mut sync)
                    .await;
            }
        }

        let mut events: Vec<Value> = Vec::new();
        let mut updated_convs: Vec<Value> = Vec::new();
        let mut all_changed: Vec<Value> = Vec::new();

        for cid in chat_order {
            let raw_list = &by_chat[&cid];
            let existing_msgs = self.get_cached_messages(&cid, None).await;
            let prev_by_id: HashMap<String, Value> = existing_msgs
                .into_iter()
                .filter_map(|m| {
                    let mid = opt_str(&m, "messageId")?.to_string();
                    Some((mid, m))
                })
                .collect();
            let mut projected = self
                .project_raw_messages(&cid, raw_list, "search", false, true, true, &mut sync)
                .await?;
            projected.sort_by_key(|m| m.get("createdAt").and_then(Value::as_i64).unwrap_or(0));
            let mut changed: Vec<Value> = projected
                .iter()
                .filter(|m| {
                    let mid = opt_str(m, "messageId").unwrap_or("");
                    has_message_changed(prev_by_id.get(mid), m)
                })
                .cloned()
                .collect();
            if changed.is_empty() {
                continue;
            }

            changed = self.enrich_quotes_and_threads(&cid, changed, &mut sync).await;
            self.upsert_message_values(&changed, false)?;
            all_changed.extend(changed.iter().cloned());

            let changed_ids: Vec<String> = changed
                .iter()
                .filter_map(|m| opt_str(m, "messageId").map(ToString::to_string))
                .collect();
            events.push(json!({
                "type": "messages.appended",
                "channel": "lark",
                "conversationId": cid,
                "messages": changed,
            }));
            self.push_thread_root_rollup(&cid, &changed, Some(&changed_ids), &mut events);

            let chat_meta = queried_chats.get(&cid);
            let mode_raw = chat_meta
                .and_then(|c| opt_str(c, "chat_mode"))
                .unwrap_or("")
                .to_ascii_lowercase();
            let chat_mode = if mode_raw == "p2p" || mode_raw == "single" {
                "p2p".to_string()
            } else if mode_raw == "topic" {
                "topic".to_string()
            } else if p2p_search_chats.contains(&cid) {
                "p2p".to_string()
            } else {
                cached_convs
                    .get(&cid)
                    .and_then(|c| opt_str(c, "chatMode"))
                    .map(ToString::to_string)
                    .unwrap_or_else(|| if chat_meta.is_some() { "group" } else { "p2p" }.to_string())
            };

            let peer_msg_sender = projected.iter().find_map(|m| {
                if m.get("mine").and_then(Value::as_bool) == Some(true) {
                    return None;
                }
                let s = opt_str(m, "senderName")?;
                if !is_raw_im_identifier(s) {
                    Some(s.to_string())
                } else {
                    None
                }
            });
            let cached_peer_name = chat_meta
                .and_then(|c| opt_str(c, "p2p_target_id"))
                .and_then(|pid| self.profiles.lookup_user_name(self.db_path, pid));
            let title = chat_meta
                .and_then(|c| opt_str(c, "name"))
                .map(ToString::to_string)
                .or_else(|| {
                    if chat_mode == "p2p" {
                        cached_peer_name.or(peer_msg_sender)
                    } else {
                        None
                    }
                })
                .or_else(|| {
                    cached_convs
                        .get(&cid)
                        .and_then(|c| opt_str(c, "title"))
                        .map(ToString::to_string)
                })
                .unwrap_or_else(|| cid.clone());
            let avatar_url = chat_meta
                .and_then(|c| opt_str(c, "avatar"))
                .map(ToString::to_string);

            if let Ok((Some(conv), _)) = sync_preview_from_cache(
                self.cache,
                self.profiles,
                self.db_path,
                &cid,
                &TouchInfo {
                    title: Some(&title),
                    chat_mode: Some(&chat_mode),
                    avatar_url: avatar_url.as_deref(),
                    preview: None,
                    force_preview: false,
                },
            ) {
                updated_convs.push(conv);
            }
        }

        if let Ok(mut st) = self.state_arc.lock() {
            st.last_global_sync_ms = max_ts;
        }
        let _ = self
            .cache
            .set_meta_value(self.db_path, "last_global_sync_ms", &max_ts.to_string());

        if !updated_convs.is_empty() {
            events.push(json!({
                "type": "conversations.updated",
                "channel": "lark",
                "conversations": updated_convs,
            }));
        }
        self.push_topics_if_relevant(&all_changed, &mut events).await;

        Ok(build_sync_events_result(events, &sync))
    }
}

fn extract_search_message_ids(items: &[Value]) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for item in items {
        let raw_id = if let Some(s) = item.as_str() {
            s.trim()
        } else {
            opt_str(item, "id")
                .or_else(|| item.pointer("/meta_data/message_id").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty()))
                .or_else(|| opt_str(item, "message_id"))
                .unwrap_or("")
        };
        if !raw_id.is_empty() && seen.insert(raw_id.to_string()) {
            out.push(raw_id.to_string());
        }
    }
    out
}

fn has_topic_activity(messages: &[Value]) -> bool {
    messages.iter().any(|m| {
        opt_str(m, "threadId").is_some()
            || opt_str(m, "rootId").is_some()
            || m.get("threadReplyCount")
                .and_then(Value::as_i64)
                .unwrap_or(0)
                > 0
            || m.get("threadLatestReply").is_some_and(|v| !v.is_null())
    })
}

fn build_sent_raw_message(
    raw_data: Option<&Value>,
    conversation_id: &str,
    reply_to_message_id: Option<&str>,
    msg_type: &str,
    content_json: &str,
    idempotency_key: &str,
    eff_self_open_id: &str,
) -> Value {
    if let Some(d) = raw_data
        && opt_str(d, "message_id").is_some()
        && let Some(mut obj) = d.as_object().cloned()
    {
        if opt_str(d, "msg_type").is_none() {
            obj.insert("msg_type".to_string(), json!(msg_type));
        }
        let has_content = d
            .pointer("/body/content")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.is_empty())
            || d.get("content")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.is_empty());
        if !has_content {
            obj.insert("content".to_string(), json!(content_json));
        }
        return Value::Object(obj);
    }

    let mut obj = Map::new();
    obj.insert("message_id".to_string(), json!(idempotency_key));
    obj.insert("chat_id".to_string(), json!(conversation_id));
    if let Some(rid) = reply_to_message_id {
        obj.insert("parent_id".to_string(), json!(rid));
    }
    obj.insert("msg_type".to_string(), json!(msg_type));
    obj.insert("create_time".to_string(), json!(now_ms().to_string()));
    let sender_id = if eff_self_open_id.is_empty() {
        "self"
    } else {
        eff_self_open_id
    };
    obj.insert("sender_id".to_string(), json!(sender_id));
    obj.insert("content".to_string(), json!(content_json));
    Value::Object(obj)
}

fn absorb_creds_from_res(res: &Value, sync: &mut SyncAccumulator) {
    if let Some(creds) = res.get("creds").filter(|v| v.is_object()) {
        sync.latest_creds = Some(creds.clone());
    }
}

fn merge_sync_fields(src: &Value, sync: &SyncAccumulator, out: &mut Map<String, Value>) {
    sync.merge_into(out);
    for k in ["profiles", "tenantApps", "changedConversations"] {
        if !out.contains_key(k)
            && let Some(v) = src.get(k)
        {
            out.insert(k.to_string(), v.clone());
        }
    }
    if !out.contains_key("creds")
        && let Some(v) = src.get("creds")
    {
        out.insert("creds".to_string(), v.clone());
    }
}

fn build_sync_events_result(events: Vec<Value>, sync: &SyncAccumulator) -> Value {
    let mut out = Map::new();
    out.insert("events".to_string(), Value::Array(events));
    sync.merge_into(&mut out);
    Value::Object(out)
}
