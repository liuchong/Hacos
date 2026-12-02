use crate::auth_bridge::LarkAuthBridgeService;
use crate::cache::{CachedUserRow, LarkCacheService};
use crate::cache_ops::{is_lark_shared_webhook_app_id, is_raw_im_identifier};
use crate::credentials::{load_credentials, save_credentials};
use crate::directory::handle_directory_action;
use crate::openapi::handle_openapi_action;
use regex::Regex;
use reqwest::Client;
use serde_json::{Map, Value, json};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

const MAX_PROFILE_LOOKUPS_PER_LIST: usize = 10;
const MAX_USER_AVATAR_SEARCHES_PER_PASS: usize = 12;
const USER_SEARCH_AVATAR_RECHECK_MS: i64 = 10 * 60_000;
const CHAT_MEMBERS_RECHECK_MS: i64 = 10 * 60_000;
const TENANT_APP_CATALOG_TTL_MS: i64 = 15 * 60_000;
const BOT_APP_INFO_RECHECK_MS: i64 = 10 * 60_000;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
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

fn entity_kind_rank(kind: &str) -> Option<u8> {
    match kind {
        "system" => Some(0),
        "user" => Some(1),
        "bot" => Some(2),
        "webhook" => Some(3),
        "agent" => Some(4),
        _ => None,
    }
}

pub(crate) fn merge_entity_kind(prev: Option<&str>, next: Option<&str>) -> Option<String> {
    match (prev, next) {
        (None, None) => None,
        (None, Some(n)) => Some(n.to_string()),
        (Some(p), None) => Some(p.to_string()),
        (Some(p), Some(n)) => {
            let rp = entity_kind_rank(p).unwrap_or(0);
            let rn = entity_kind_rank(n).unwrap_or(0);
            Some(if rn >= rp { n } else { p }.to_string())
        }
    }
}

fn normalize_stored_entity_kind(raw: &str) -> Option<&'static str> {
    match raw {
        "user" => Some("user"),
        "bot" => Some("bot"),
        "agent" => Some("agent"),
        "webhook" => Some("webhook"),
        "system" => Some("system"),
        _ => None,
    }
}

pub(crate) fn pick_raw_sender_name(sender: Option<&Value>) -> Option<String> {
    let s = sender?;
    for ptr in [
        "/sender_i18n_names/zh_cn",
        "/sender_i18n_names/en_us",
        "/sender_name",
        "/name",
    ] {
        if let Some(val) = s
            .pointer(ptr)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|t| !t.is_empty())
        {
            return Some(val.to_string());
        }
    }
    None
}

pub(crate) fn infer_p2p_target_kind(raw_type: Option<&str>, cached_kind: Option<&str>) -> Option<&'static str> {
    let normalized = raw_type.map(|s| s.trim().to_ascii_lowercase());
    let n = normalized.as_deref().unwrap_or("");
    if n == "agent" || cached_kind == Some("agent") {
        Some("agent")
    } else if n == "bot" || cached_kind == Some("bot") || cached_kind == Some("webhook") {
        Some("bot")
    } else if n == "user" || cached_kind == Some("user") {
        Some("user")
    } else {
        None
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ProfileEntryInput {
    pub user_id: String,
    pub name: Option<String>,
    pub avatar_url: Option<String>,
    pub kind: Option<String>,
    pub open_bot_id: Option<String>,
}

impl ProfileEntryInput {
    fn from_value(v: &Value) -> Option<Self> {
        let user_id = opt_str(v, "userId")?.to_string();
        Some(Self {
            user_id,
            name: opt_str(v, "name").map(ToString::to_string),
            avatar_url: opt_str(v, "avatarUrl").map(ToString::to_string),
            kind: opt_str(v, "kind").map(ToString::to_string),
            open_bot_id: opt_str(v, "openBotId").map(ToString::to_string),
        })
    }
}

#[derive(Debug, Clone)]
struct ChatMemberEntry {
    user_id: String,
    name: Option<String>,
    kind: String,
}

#[derive(Debug, Clone)]
struct TenantAppEntry {
    app_id: String,
    name: Option<String>,
    avatar_url: Option<String>,
}

#[derive(Default)]
struct ProfileDbInner {
    initialized: bool,
    self_profile_refresh_attempted: bool,
    user_name_cache: HashMap<String, String>,
    user_avatar_cache: HashMap<String, String>,
    user_kind_cache: HashMap<String, String>,
    user_open_bot_cache: HashMap<String, String>,
    user_avatar_searched_at: HashMap<String, i64>,
    fetched_members_at: HashMap<String, i64>,
    chat_members_by_conv: HashMap<String, Vec<ChatMemberEntry>>,
    contact_user_api_denied: bool,
    bot_app_info_denied: bool,
    bot_search_disabled: bool,
    bot_search_checked_names: HashSet<String>,
    bot_app_info_tried_at: HashMap<String, i64>,
    tenant_app_by_id: HashMap<String, TenantAppEntry>,
    tenant_apps_by_name: HashMap<String, Vec<TenantAppEntry>>,
    tenant_app_catalog_loaded_at: i64,
    tenant_app_catalog_disabled: bool,
}

impl ProfileDbInner {
    fn index_tenant_app(
        &mut self,
        app_id: &str,
        app_name: Option<&str>,
        avatar_url: Option<&str>,
        i18n: &[(Option<String>, Option<String>)],
    ) {
        let app_id = app_id.trim();
        if app_id.is_empty() || is_lark_shared_webhook_app_id(app_id) {
            return;
        }
        let clean_avatar = avatar_url
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        let zh_name = i18n.iter().find_map(|(k, n)| {
            if k.as_deref() == Some("zh_cn") {
                n.as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToString::to_string)
            } else {
                None
            }
        });
        let primary_name = zh_name.or_else(|| {
            app_name
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
        });
        let entry = TenantAppEntry {
            app_id: app_id.to_string(),
            name: primary_name,
            avatar_url: clean_avatar,
        };
        self.tenant_app_by_id
            .insert(app_id.to_string(), entry.clone());

        let mut candidate_names = HashSet::new();
        if let Some(nm) = app_name.map(str::trim).filter(|s| !s.is_empty()) {
            candidate_names.insert(nm.to_ascii_lowercase());
        }
        for (_, nm_opt) in i18n {
            if let Some(nm) = nm_opt.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                candidate_names.insert(nm.to_ascii_lowercase());
            }
        }
        for key in candidate_names {
            let bucket = self.tenant_apps_by_name.entry(key).or_default();
            if !bucket.iter().any(|b| b.app_id == app_id) {
                bucket.push(entry.clone());
            }
        }
    }

    fn lookup_unique_tenant_app_by_name(&self, name: Option<&str>) -> Option<(Option<String>, Option<String>, String)> {
        let key = name?.trim().to_ascii_lowercase();
        if key.is_empty() {
            return None;
        }
        let entries = self.tenant_apps_by_name.get(&key)?;
        if entries.is_empty() {
            return None;
        }
        let with_avatar: Vec<&TenantAppEntry> = entries
            .iter()
            .filter(|e| e.avatar_url.as_deref().is_some_and(|a| !a.is_empty()))
            .collect();
        if with_avatar.is_empty() {
            return None;
        }
        let unique_avatars: HashSet<&str> = with_avatar
            .iter()
            .filter_map(|e| e.avatar_url.as_deref())
            .collect();
        if unique_avatars.len() != 1 {
            return None;
        }
        let first = with_avatar.first()?;
        let avatar_url = first.avatar_url.clone()?;
        let app_id = if with_avatar.len() == 1 {
            Some(first.app_id.clone())
        } else {
            None
        };
        Some((app_id, first.name.clone(), avatar_url))
    }

    fn export_tenant_apps(&self) -> Value {
        let by_id: Vec<Value> = self
            .tenant_app_by_id
            .values()
            .map(|e| {
                let mut m = Map::new();
                m.insert("appId".to_string(), json!(e.app_id));
                if let Some(ref nm) = e.name {
                    m.insert("name".to_string(), json!(nm));
                }
                if let Some(ref av) = e.avatar_url {
                    m.insert("avatarUrl".to_string(), json!(av));
                }
                Value::Object(m)
            })
            .collect();
        let mut by_name = Map::new();
        for (k, list) in &self.tenant_apps_by_name {
            let items: Vec<Value> = list
                .iter()
                .map(|e| {
                    let mut m = Map::new();
                    m.insert("appId".to_string(), json!(e.app_id));
                    if let Some(ref nm) = e.name {
                        m.insert("name".to_string(), json!(nm));
                    }
                    if let Some(ref av) = e.avatar_url {
                        m.insert("avatarUrl".to_string(), json!(av));
                    }
                    Value::Object(m)
                })
                .collect();
            by_name.insert(k.clone(), Value::Array(items));
        }
        json!({
            "byId": by_id,
            "byName": Value::Object(by_name),
        })
    }
}

struct ProfileDbHandle {
    inner: Mutex<ProfileDbInner>,
    catalog_lock: tokio::sync::Mutex<()>,
}

impl Default for ProfileDbHandle {
    fn default() -> Self {
        Self {
            inner: Mutex::new(ProfileDbInner::default()),
            catalog_lock: tokio::sync::Mutex::new(()),
        }
    }
}

#[derive(Default)]
pub(crate) struct SyncAccumulator {
    profiles: Vec<Value>,
    tenant_apps: Option<Value>,
    changed_conversations: Vec<Value>,
    pub(crate) latest_creds: Option<Value>,
}

impl SyncAccumulator {
    fn to_json_fields(&self, map: &mut Map<String, Value>) {
        map.insert("profiles".to_string(), Value::Array(self.profiles.clone()));
        if let Some(ref ta) = self.tenant_apps {
            map.insert("tenantApps".to_string(), ta.clone());
        }
        if !self.changed_conversations.is_empty() {
            map.insert(
                "changedConversations".to_string(),
                Value::Array(self.changed_conversations.clone()),
            );
        }
        if let Some(ref creds) = self.latest_creds {
            map.insert("creds".to_string(), creds.clone());
        }
    }

    pub(crate) fn merge_into(&self, out: &mut Map<String, Value>) {
        self.to_json_fields(out);
    }
}

pub(crate) struct ProfileRuntimeCtx<'a> {
    pub http: &'a Client,
    pub cache: &'a LarkCacheService,
    pub auth: &'a LarkAuthBridgeService,
    pub db_path: &'a str,
    pub file_path: &'a str,
    pub api_origin: &'a str,
    pub accounts_origin: &'a str,
    pub self_open_id: &'a str,
}

fn open_id_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"ou_[a-zA-Z0-9_-]+").expect("valid open_id regex"))
}

struct ProfileCallCtx<'a> {
    http: &'a Client,
    cache: &'a LarkCacheService,
    auth: &'a LarkAuthBridgeService,
    handle: &'a Arc<ProfileDbHandle>,
    db_path: &'a str,
    file_path: &'a str,
    api_origin: &'a str,
    accounts_origin: &'a str,
    self_open_id: &'a str,
}

#[derive(Default)]
pub struct LarkProfileService {
    dbs: Mutex<HashMap<PathBuf, Arc<ProfileDbHandle>>>,
}

impl LarkProfileService {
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

    fn handle_for(&self, cache: &LarkCacheService, db_path: &str) -> Result<Arc<ProfileDbHandle>, String> {
        let key = PathBuf::from(db_path);
        let handle = {
            let mut guard = self
                .dbs
                .lock()
                .map_err(|_| "lark profile mutex poisoned".to_string())?;
            if let Some(existing) = guard.get(&key) {
                Arc::clone(existing)
            } else {
                let created = Arc::new(ProfileDbHandle::default());
                guard.insert(key, Arc::clone(&created));
                created
            }
        };

        let needs_init = {
            let inner = handle
                .inner
                .lock()
                .map_err(|_| "lark profile inner mutex poisoned".to_string())?;
            !inner.initialized
        };
        if needs_init {
            let users = cache.load_all_users(db_path)?;
            let mut inner = handle
                .inner
                .lock()
                .map_err(|_| "lark profile inner mutex poisoned".to_string())?;
            if !inner.initialized {
                for row in users {
                    if row.user_id.is_empty() {
                        continue;
                    }
                    let is_shared_webhook = is_lark_shared_webhook_app_id(&row.user_id);
                    if !is_shared_webhook
                        && !row.name.is_empty()
                        && !is_raw_im_identifier(&row.name)
                    {
                        inner
                            .user_name_cache
                            .insert(row.user_id.clone(), row.name);
                    }
                    if !is_shared_webhook && !row.avatar_url.is_empty() {
                        inner
                            .user_avatar_cache
                            .insert(row.user_id.clone(), row.avatar_url);
                    }
                    let kind = if is_shared_webhook {
                        Some("webhook")
                    } else {
                        normalize_stored_entity_kind(&row.entity_kind)
                    };
                    if let Some(k) = kind {
                        inner
                            .user_kind_cache
                            .insert(row.user_id.clone(), k.to_string());
                    }
                    if !is_shared_webhook && !row.open_bot_id.is_empty() {
                        inner
                            .user_open_bot_cache
                            .insert(row.user_id, row.open_bot_id);
                    }
                }
                inner.initialized = true;
            }
        }
        Ok(handle)
    }

    fn get_existing_handle(&self, db_path: &str) -> Option<Arc<ProfileDbHandle>> {
        self.dbs
            .lock()
            .ok()
            .and_then(|guard| guard.get(&PathBuf::from(db_path)).cloned())
    }

    pub(crate) fn ensure_hydrated(
        &self,
        cache: &LarkCacheService,
        db_path: &str,
    ) -> Result<(), String> {
        let _ = self.handle_for(cache, db_path)?;
        Ok(())
    }

    pub(crate) fn lookup_user_name(&self, db_path: &str, user_id: &str) -> Option<String> {
        let uid = user_id.trim();
        if uid.is_empty() {
            return None;
        }
        let handle = self.get_existing_handle(db_path)?;
        let inner = handle.inner.lock().ok()?;
        inner.user_name_cache.get(uid).cloned()
    }

    pub(crate) fn lookup_user_avatar(&self, db_path: &str, user_id: &str) -> Option<String> {
        let uid = user_id.trim();
        if uid.is_empty() {
            return None;
        }
        let handle = self.get_existing_handle(db_path)?;
        let inner = handle.inner.lock().ok()?;
        inner.user_avatar_cache.get(uid).cloned()
    }

    pub(crate) fn lookup_user_kind(&self, db_path: &str, user_id: &str) -> Option<String> {
        let uid = user_id.trim();
        if uid.is_empty() {
            return None;
        }
        let handle = self.get_existing_handle(db_path)?;
        let inner = handle.inner.lock().ok()?;
        inner.user_kind_cache.get(uid).cloned()
    }

    pub(crate) fn lookup_user_open_bot(&self, db_path: &str, user_id: &str) -> Option<String> {
        let uid = user_id.trim();
        if uid.is_empty() {
            return None;
        }
        let handle = self.get_existing_handle(db_path)?;
        let inner = handle.inner.lock().ok()?;
        inner.user_open_bot_cache.get(uid).cloned()
    }

    pub(crate) fn has_user_name(&self, db_path: &str, user_id: &str) -> bool {
        self.lookup_user_name(db_path, user_id).is_some()
    }

    pub(crate) fn lookup_tenant_app_avatar_by_id(
        &self,
        db_path: &str,
        app_id: &str,
    ) -> Option<String> {
        let handle = self.get_existing_handle(db_path)?;
        let inner = handle.inner.lock().ok()?;
        inner
            .tenant_app_by_id
            .get(app_id.trim())
            .and_then(|e| e.avatar_url.clone())
    }

    pub(crate) fn lookup_unique_tenant_app_avatar_by_name(
        &self,
        db_path: &str,
        name: &str,
    ) -> Option<String> {
        let handle = self.get_existing_handle(db_path)?;
        let inner = handle.inner.lock().ok()?;
        inner
            .lookup_unique_tenant_app_by_name(Some(name))
            .map(|(_, _, av)| av)
    }

    pub(crate) fn resolve_cached_sender_name(
        &self,
        db_path: &str,
        sender_id: Option<&str>,
        current_name: Option<&str>,
        mine: bool,
        open_bot_id: Option<&str>,
    ) -> Option<String> {
        if let Some(bot_id) = open_bot_id.map(str::trim).filter(|s| !s.is_empty())
            && let Some(resolved_bot) = self.lookup_user_name(db_path, bot_id)
        {
            return Some(resolved_bot);
        }
        let current_trimmed = current_name.map(str::trim).unwrap_or("");
        let id_candidate = sender_id
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| {
                if !current_trimmed.is_empty() && is_raw_im_identifier(current_trimmed) {
                    current_trimmed
                } else {
                    ""
                }
            });
        if mine && (current_trimmed.is_empty() || is_raw_im_identifier(current_trimmed)) {
            return Some("我".to_string());
        }
        if !id_candidate.is_empty()
            && !is_lark_shared_webhook_app_id(id_candidate)
            && let Some(resolved) = self.lookup_user_name(db_path, id_candidate)
        {
            return Some(resolved);
        }
        current_name.map(ToString::to_string)
    }

    pub(crate) fn replace_open_ids_in_text(&self, db_path: &str, raw: &str) -> String {
        if raw.is_empty() || !raw.contains("ou_") {
            return raw.to_string();
        }
        let Some(handle) = self.get_existing_handle(db_path) else {
            return raw.to_string();
        };
        let Ok(inner) = handle.inner.lock() else {
            return raw.to_string();
        };
        open_id_regex()
            .replace_all(raw, |caps: &regex::Captures<'_>| {
                let id = caps.get(0).map(|m| m.as_str()).unwrap_or("");
                inner
                    .user_name_cache
                    .get(id)
                    .cloned()
                    .unwrap_or_else(|| id.to_string())
            })
            .into_owned()
    }

    pub(crate) async fn resolve_chat_members_in_place(
        &self,
        rctx: &ProfileRuntimeCtx<'_>,
        conversation_id: &str,
        sync: &mut SyncAccumulator,
    ) -> Result<(), String> {
        let handle = self.handle_for(rctx.cache, rctx.db_path)?;
        let ctx = ProfileCallCtx {
            http: rctx.http,
            cache: rctx.cache,
            auth: rctx.auth,
            handle: &handle,
            db_path: rctx.db_path,
            file_path: rctx.file_path,
            api_origin: rctx.api_origin,
            accounts_origin: rctx.accounts_origin,
            self_open_id: rctx.self_open_id,
        };
        resolve_chat_members(&ctx, conversation_id, sync).await
    }

    pub(crate) async fn resolve_user_names_in_place(
        &self,
        rctx: &ProfileRuntimeCtx<'_>,
        ids: &[String],
        sync: &mut SyncAccumulator,
    ) -> Result<(), String> {
        let handle = self.handle_for(rctx.cache, rctx.db_path)?;
        let ctx = ProfileCallCtx {
            http: rctx.http,
            cache: rctx.cache,
            auth: rctx.auth,
            handle: &handle,
            db_path: rctx.db_path,
            file_path: rctx.file_path,
            api_origin: rctx.api_origin,
            accounts_origin: rctx.accounts_origin,
            self_open_id: rctx.self_open_id,
        };
        resolve_user_names(&ctx, ids, sync).await
    }

    pub(crate) fn remember_profiles_in_place(
        &self,
        cache: &LarkCacheService,
        db_path: &str,
        entries: &[ProfileEntryInput],
        sync: &mut SyncAccumulator,
    ) -> Result<(), String> {
        let handle = self.handle_for(cache, db_path)?;
        remember_user_profiles(cache, &handle, db_path, entries, sync)
    }

    pub(crate) async fn ensure_tenant_app_catalog_in_place(
        &self,
        rctx: &ProfileRuntimeCtx<'_>,
        sync: &mut SyncAccumulator,
    ) {
        let Ok(handle) = self.handle_for(rctx.cache, rctx.db_path) else {
            return;
        };
        let ctx = ProfileCallCtx {
            http: rctx.http,
            cache: rctx.cache,
            auth: rctx.auth,
            handle: &handle,
            db_path: rctx.db_path,
            file_path: rctx.file_path,
            api_origin: rctx.api_origin,
            accounts_origin: rctx.accounts_origin,
            self_open_id: rctx.self_open_id,
        };
        ensure_tenant_app_catalog(&ctx, sync).await;
    }

    pub(crate) async fn resolve_bot_profiles_in_place(
        &self,
        rctx: &ProfileRuntimeCtx<'_>,
        app_ids: &[String],
        bot_names: &[String],
        sync: &mut SyncAccumulator,
    ) -> Result<(), String> {
        let handle = self.handle_for(rctx.cache, rctx.db_path)?;
        let ctx = ProfileCallCtx {
            http: rctx.http,
            cache: rctx.cache,
            auth: rctx.auth,
            handle: &handle,
            db_path: rctx.db_path,
            file_path: rctx.file_path,
            api_origin: rctx.api_origin,
            accounts_origin: rctx.accounts_origin,
            self_open_id: rctx.self_open_id,
        };
        resolve_bot_profiles(&ctx, app_ids, bot_names, sync).await
    }

    pub(crate) async fn resolve_for_raw_messages_in_place(
        &self,
        rctx: &ProfileRuntimeCtx<'_>,
        conversation_id: &str,
        raw_items: &[Value],
        already_mget_ids: &HashSet<String>,
        sync: &mut SyncAccumulator,
    ) -> Result<Map<String, Value>, String> {
        let handle = self.handle_for(rctx.cache, rctx.db_path)?;
        let ctx = ProfileCallCtx {
            http: rctx.http,
            cache: rctx.cache,
            auth: rctx.auth,
            handle: &handle,
            db_path: rctx.db_path,
            file_path: rctx.file_path,
            api_origin: rctx.api_origin,
            accounts_origin: rctx.accounts_origin,
            self_open_id: rctx.self_open_id,
        };
        resolve_for_raw_messages(&ctx, conversation_id, raw_items, already_mget_ids, sync).await
    }

    pub async fn handle_action(
        &self,
        http: &Client,
        cache: &LarkCacheService,
        auth: &LarkAuthBridgeService,
        action: &str,
        payload: &Value,
    ) -> Result<Value, String> {
        let db_path = req_str(payload, "dbPath")?;
        if action == "profiles.resetSelfRefresh" {
            if let Ok(guard) = self.dbs.lock()
                && let Some(handle) = guard.get(&PathBuf::from(db_path))
                && let Ok(mut inner) = handle.inner.lock()
            {
                inner.self_profile_refresh_attempted = false;
            }
            return Ok(json!({ "ok": true }));
        }

        let handle = self.handle_for(cache, db_path)?;
        let mut sync = SyncAccumulator::default();

        if action == "profiles.remember" {
            let entries: Vec<ProfileEntryInput> = payload
                .get("entries")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(ProfileEntryInput::from_value)
                        .collect()
                })
                .unwrap_or_default();
            remember_user_profiles(cache, &handle, db_path, &entries, &mut sync)?;
            let mut out = Map::new();
            out.insert("ok".to_string(), json!(true));
            sync.to_json_fields(&mut out);
            return Ok(Value::Object(out));
        }

        let file_path = payload
            .get("filePath")
            .and_then(Value::as_str)
            .unwrap_or("");
        let api_origin = payload
            .get("apiOrigin")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim_end_matches('/');
        let accounts_origin = payload
            .get("accountsOrigin")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim_end_matches('/');
        let self_open_id = payload
            .get("selfOpenId")
            .and_then(Value::as_str)
            .unwrap_or("");

        let ctx = ProfileCallCtx {
            http,
            cache,
            auth,
            handle: &handle,
            db_path,
            file_path,
            api_origin,
            accounts_origin,
            self_open_id,
        };

        match action {
            "profiles.resolveChatMembers" => {
                let conv_id = req_str(payload, "conversationId")?;
                resolve_chat_members(&ctx, conv_id, &mut sync).await?;
                let mut out = Map::new();
                out.insert("ok".to_string(), json!(true));
                sync.to_json_fields(&mut out);
                Ok(Value::Object(out))
            }
            "profiles.listConversationMembers" => {
                let conv_id = req_str(payload, "conversationId")?;
                let query = payload.get("query").and_then(Value::as_str);
                let members =
                    list_conversation_members(&ctx, conv_id, query, &mut sync).await?;
                let mut out = Map::new();
                out.insert("members".to_string(), Value::Array(members));
                sync.to_json_fields(&mut out);
                Ok(Value::Object(out))
            }
            "profiles.ensureTenantAppCatalog" => {
                ensure_tenant_app_catalog(&ctx, &mut sync).await;
                let mut out = Map::new();
                out.insert("ok".to_string(), json!(true));
                sync.to_json_fields(&mut out);
                Ok(Value::Object(out))
            }
            "profiles.resolveBotProfiles" => {
                let app_ids = str_vec(payload.get("appIds"));
                let bot_names = str_vec(payload.get("botNames"));
                resolve_bot_profiles(&ctx, &app_ids, &bot_names, &mut sync).await?;
                let mut out = Map::new();
                out.insert("ok".to_string(), json!(true));
                sync.to_json_fields(&mut out);
                Ok(Value::Object(out))
            }
            "profiles.resolveUserNames" => {
                let ids = str_vec(payload.get("ids"));
                resolve_user_names(&ctx, &ids, &mut sync).await?;
                let mut out = Map::new();
                out.insert("ok".to_string(), json!(true));
                sync.to_json_fields(&mut out);
                Ok(Value::Object(out))
            }
            "profiles.resolveForRawMessages" => {
                let conv_id = payload
                    .get("conversationId")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let raw_items = payload
                    .get("rawItems")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let already_mget: HashSet<String> = str_vec(payload.get("alreadyMgetIds"))
                    .into_iter()
                    .collect();
                let sender_patches = resolve_for_raw_messages(
                    &ctx,
                    conv_id,
                    &raw_items,
                    &already_mget,
                    &mut sync,
                )
                .await?;
                let mut out = Map::new();
                out.insert("senderPatches".to_string(), Value::Object(sender_patches));
                sync.to_json_fields(&mut out);
                Ok(Value::Object(out))
            }
            "profiles.refreshOwnAppBot" => {
                refresh_own_app_bot_profile(&ctx, &mut sync).await;
                let mut out = Map::new();
                out.insert("ok".to_string(), json!(true));
                sync.to_json_fields(&mut out);
                Ok(Value::Object(out))
            }
            "profiles.refreshSelfProfile" => {
                let (avatar_url, account_updated) =
                    refresh_self_avatar_if_missing(&ctx, &mut sync).await;
                let mut out = Map::new();
                if let Some(av) = avatar_url {
                    out.insert("avatarUrl".to_string(), Value::String(av));
                }
                out.insert("accountUpdated".to_string(), json!(account_updated));
                sync.to_json_fields(&mut out);
                Ok(Value::Object(out))
            }
            other => Err(format!("unknown lark profile action: {other}")),
        }
    }
}

fn str_vec(v: Option<&Value>) -> Vec<String> {
    v.and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|item| item.as_str().map(ToString::to_string))
                .collect()
        })
        .unwrap_or_default()
}

fn remember_user_profiles(
    cache: &LarkCacheService,
    handle: &Arc<ProfileDbHandle>,
    db_path: &str,
    entries: &[ProfileEntryInput],
    sync: &mut SyncAccumulator,
) -> Result<(), String> {
    if entries.is_empty() {
        return Ok(());
    }
    let to_persist: Vec<CachedUserRow> = {
        let mut inner = handle
            .inner
            .lock()
            .map_err(|_| "lark profile inner mutex poisoned".to_string())?;
        let mut persist = Vec::new();
        for entry in entries {
            let user_id = entry.user_id.trim();
            if !user_id.starts_with("ou_") && !user_id.starts_with("cli_") {
                continue;
            }
            if is_lark_shared_webhook_app_id(user_id) {
                let changed = inner
                    .user_kind_cache
                    .get(user_id)
                    .map(String::as_str)
                    != Some("webhook");
                inner
                    .user_kind_cache
                    .insert(user_id.to_string(), "webhook".to_string());
                if changed {
                    sync.profiles.push(json!({
                        "userId": user_id,
                        "entityKind": "webhook",
                    }));
                }
                continue;
            }

            let name = entry.name.as_deref().map(str::trim).unwrap_or("");
            let avatar_url = entry.avatar_url.as_deref().map(str::trim).unwrap_or("");
            let open_bot_id = entry.open_bot_id.as_deref().map(str::trim).unwrap_or("");
            let valid_name = if !name.is_empty() && !is_raw_im_identifier(name) {
                name
            } else {
                ""
            };
            let next_kind = merge_entity_kind(
                inner.user_kind_cache.get(user_id).map(String::as_str),
                entry.kind.as_deref(),
            );
            let name_changed = !valid_name.is_empty()
                && inner.user_name_cache.get(user_id).map(String::as_str) != Some(valid_name);
            let avatar_changed = !avatar_url.is_empty()
                && inner.user_avatar_cache.get(user_id).map(String::as_str) != Some(avatar_url);
            let kind_changed = next_kind.as_deref().is_some_and(|nk| {
                inner.user_kind_cache.get(user_id).map(String::as_str) != Some(nk)
            });
            let open_bot_changed = !open_bot_id.is_empty()
                && inner.user_open_bot_cache.get(user_id).map(String::as_str)
                    != Some(open_bot_id);

            if !name_changed && !avatar_changed && !kind_changed && !open_bot_changed {
                continue;
            }
            if name_changed {
                inner
                    .user_name_cache
                    .insert(user_id.to_string(), valid_name.to_string());
            }
            if avatar_changed {
                inner
                    .user_avatar_cache
                    .insert(user_id.to_string(), avatar_url.to_string());
            }
            if kind_changed && let Some(ref nk) = next_kind {
                inner
                    .user_kind_cache
                    .insert(user_id.to_string(), nk.clone());
            }
            if open_bot_changed {
                inner
                    .user_open_bot_cache
                    .insert(user_id.to_string(), open_bot_id.to_string());
            }

            let row = CachedUserRow {
                user_id: user_id.to_string(),
                name: if !valid_name.is_empty() {
                    valid_name.to_string()
                } else {
                    inner
                        .user_name_cache
                        .get(user_id)
                        .cloned()
                        .unwrap_or_default()
                },
                avatar_url: if !avatar_url.is_empty() {
                    avatar_url.to_string()
                } else {
                    inner
                        .user_avatar_cache
                        .get(user_id)
                        .cloned()
                        .unwrap_or_default()
                },
                entity_kind: next_kind
                    .clone()
                    .or_else(|| inner.user_kind_cache.get(user_id).cloned())
                    .unwrap_or_default(),
                open_bot_id: if !open_bot_id.is_empty() {
                    open_bot_id.to_string()
                } else {
                    inner
                        .user_open_bot_cache
                        .get(user_id)
                        .cloned()
                        .unwrap_or_default()
                },
            };
            sync.profiles.push(json!({
                "userId": row.user_id,
                "name": row.name,
                "avatarUrl": row.avatar_url,
                "entityKind": row.entity_kind,
                "openBotId": row.open_bot_id,
            }));
            persist.push(row);

            let target_open_bot_id = if user_id.starts_with("cli_") {
                if !open_bot_id.is_empty() {
                    open_bot_id.to_string()
                } else {
                    inner
                        .user_open_bot_cache
                        .get(user_id)
                        .cloned()
                        .unwrap_or_default()
                }
            } else {
                String::new()
            };
            if !target_open_bot_id.is_empty()
                && !avatar_url.is_empty()
                && inner
                    .user_avatar_cache
                    .get(&target_open_bot_id)
                    .map(String::as_str)
                    != Some(avatar_url)
            {
                inner
                    .user_avatar_cache
                    .insert(target_open_bot_id.clone(), avatar_url.to_string());
                let mapped_kind = merge_entity_kind(
                    inner
                        .user_kind_cache
                        .get(&target_open_bot_id)
                        .map(String::as_str),
                    next_kind.as_deref(),
                );
                if let Some(ref mk) = mapped_kind {
                    inner
                        .user_kind_cache
                        .insert(target_open_bot_id.clone(), mk.clone());
                }
                if !valid_name.is_empty() && !inner.user_name_cache.contains_key(&target_open_bot_id)
                {
                    inner
                        .user_name_cache
                        .insert(target_open_bot_id.clone(), valid_name.to_string());
                }
                let mapped_row = CachedUserRow {
                    user_id: target_open_bot_id.clone(),
                    name: inner
                        .user_name_cache
                        .get(&target_open_bot_id)
                        .cloned()
                        .unwrap_or_else(|| valid_name.to_string()),
                    avatar_url: avatar_url.to_string(),
                    entity_kind: mapped_kind
                        .or_else(|| inner.user_kind_cache.get(&target_open_bot_id).cloned())
                        .unwrap_or_default(),
                    open_bot_id: String::new(),
                };
                sync.profiles.push(json!({
                    "userId": mapped_row.user_id,
                    "name": mapped_row.name,
                    "avatarUrl": mapped_row.avatar_url,
                    "entityKind": mapped_row.entity_kind,
                    "openBotId": mapped_row.open_bot_id,
                }));
                persist.push(mapped_row);
            }
        }
        persist
    };

    if !to_persist.is_empty() {
        cache.upsert_users_batch(db_path, now_ms(), &to_persist)?;
    }
    Ok(())
}

async fn ensure_access_token(
    ctx: &ProfileCallCtx<'_>,
    sync: &mut SyncAccumulator,
) -> Result<(String, String), String> {
    let res = ctx
        .auth
        .ensure_access_token_json(ctx.http, ctx.file_path, ctx.api_origin, ctx.accounts_origin)
        .await?;
    if let Some(creds) = res.get("creds") {
        sync.latest_creds = Some(creds.clone());
    }
    let token = res
        .get("token")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let auth_mode = res
        .get("authMode")
        .and_then(Value::as_str)
        .unwrap_or("bot")
        .to_string();
    Ok((token, auth_mode))
}

async fn ensure_tenant_access_token(
    ctx: &ProfileCallCtx<'_>,
    sync: &mut SyncAccumulator,
) -> Result<String, String> {
    let res = ctx
        .auth
        .ensure_tenant_access_token_json(
            ctx.http,
            ctx.file_path,
            ctx.api_origin,
            ctx.accounts_origin,
        )
        .await?;
    if let Some(creds) = res.get("creds") {
        sync.latest_creds = Some(creds.clone());
    }
    Ok(res
        .get("token")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string())
}

async fn resolve_chat_members(
    ctx: &ProfileCallCtx<'_>,
    conversation_id: &str,
    sync: &mut SyncAccumulator,
) -> Result<(), String> {
    if conversation_id.is_empty() {
        return Ok(());
    }
    let now = now_ms();
    {
        let mut inner = ctx
            .handle
            .inner
            .lock()
            .map_err(|_| "lark profile inner mutex poisoned".to_string())?;
        let prev = inner
            .fetched_members_at
            .get(conversation_id)
            .copied()
            .unwrap_or(0);
        if now - prev < CHAT_MEMBERS_RECHECK_MS {
            return Ok(());
        }
        inner
            .fetched_members_at
            .insert(conversation_id.to_string(), now);
    }

    let (token, _) = ensure_access_token(ctx, sync).await?;
    let dir_res = handle_directory_action(
        ctx.http,
        "chats.members",
        &json!({
            "apiOrigin": ctx.api_origin,
            "accessToken": token,
            "conversationId": conversation_id,
        }),
    )
    .await
    .ok();

    let mut profiles: Vec<ProfileEntryInput> = Vec::new();
    let mut bot_names: Vec<String> = Vec::new();

    if let Some(ref res) = dir_res {
        if let Some(members) = res.get("members").and_then(Value::as_array) {
            for item in members {
                if let Some(mid) = opt_str(item, "member_id") {
                    let is_agent = item
                        .get("is_agent")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    profiles.push(ProfileEntryInput {
                        user_id: mid.to_string(),
                        name: opt_str(item, "name").map(ToString::to_string),
                        avatar_url: None,
                        kind: Some(if is_agent { "agent" } else { "user" }.to_string()),
                        open_bot_id: None,
                    });
                }
            }
        }
        if let Some(bots) = res.get("bots").and_then(Value::as_array) {
            for bot in bots {
                let Some(bot_id) = opt_str(bot, "bot_id") else {
                    continue;
                };
                let bot_name = opt_str(bot, "bot_name").map(ToString::to_string);
                let is_agent = bot
                    .get("is_agent")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                if let Some(ref bn) = bot_name {
                    bot_names.push(bn.clone());
                }
                profiles.push(ProfileEntryInput {
                    user_id: bot_id.to_string(),
                    name: bot_name,
                    avatar_url: None,
                    kind: Some(if is_agent { "agent" } else { "bot" }.to_string()),
                    open_bot_id: None,
                });
            }
        }
    }

    if !profiles.is_empty() {
        {
            let mut conv_members = Vec::new();
            let mut seen_ids = HashSet::new();
            for p in &profiles {
                if p.user_id.is_empty() || !seen_ids.insert(p.user_id.clone()) {
                    continue;
                }
                let kind = match p.kind.as_deref() {
                    Some("agent") => "agent",
                    Some("bot") => "bot",
                    _ => "user",
                }
                .to_string();
                conv_members.push(ChatMemberEntry {
                    user_id: p.user_id.clone(),
                    name: p.name.clone(),
                    kind,
                });
            }
            let mut inner = ctx
                .handle
                .inner
                .lock()
                .map_err(|_| "lark profile inner mutex poisoned".to_string())?;
            inner
                .chat_members_by_conv
                .insert(conversation_id.to_string(), conv_members);
        }

        remember_user_profiles(ctx.cache, ctx.handle, ctx.db_path, &profiles, sync)?;

        let avatar_candidates: Vec<(String, String)> = profiles
            .iter()
            .filter_map(|p| {
                if p.kind.as_deref() == Some("user") {
                    p.name.clone().map(|nm| (p.user_id.clone(), nm))
                } else {
                    None
                }
            })
            .collect();
        resolve_user_avatars_via_search(ctx, &avatar_candidates, sync).await?;

        if !bot_names.is_empty() {
            resolve_bot_profiles(ctx, &[], &bot_names, sync).await?;
        }
    }
    Ok(())
}

async fn list_conversation_members(
    ctx: &ProfileCallCtx<'_>,
    conversation_id: &str,
    query: Option<&str>,
    sync: &mut SyncAccumulator,
) -> Result<Vec<Value>, String> {
    if conversation_id.is_empty() {
        return Ok(Vec::new());
    }
    let _ = resolve_chat_members(ctx, conversation_id, sync).await;
    let conv_json = ctx
        .cache
        .get_conversation_payload(ctx.db_path, conversation_id)?
        .and_then(|raw| serde_json::from_str::<Value>(&raw).ok());
    let is_p2p = conv_json
        .as_ref()
        .and_then(|c| c.get("type").and_then(Value::as_str))
        == Some("p2p");

    let mut members: Vec<Value> = Vec::new();
    let mut seen_ids: HashSet<String> = HashSet::new();
    if !is_p2p {
        members.push(json!({
            "kind": "all",
            "userId": "all",
            "displayName": "所有人",
            "subtitle": "通知群内全部成员",
        }));
    }

    {
        let inner = ctx
            .handle
            .inner
            .lock()
            .map_err(|_| "lark profile inner mutex poisoned".to_string())?;
        if let Some(entries) = inner.chat_members_by_conv.get(conversation_id) {
            for entry in entries {
                let uid = entry.user_id.trim();
                if uid.is_empty() || !seen_ids.insert(uid.to_string()) {
                    continue;
                }
                let display_name = inner
                    .user_name_cache
                    .get(uid)
                    .cloned()
                    .or_else(|| entry.name.clone())
                    .unwrap_or_else(|| uid.to_string());
                let avatar_url = inner.user_avatar_cache.get(uid).cloned();
                let mut obj = Map::new();
                obj.insert("kind".to_string(), json!(entry.kind));
                obj.insert("userId".to_string(), json!(uid));
                obj.insert("displayName".to_string(), json!(display_name));
                if let Some(av) = avatar_url {
                    obj.insert("avatarUrl".to_string(), json!(av));
                }
                members.push(Value::Object(obj));
            }
        }

        if is_p2p
            && members.is_empty()
            && let Some(ref conv) = conv_json
            && let Some(uid) = opt_str(conv, "p2pTargetId")
        {
            let display_name = inner
                .user_name_cache
                .get(uid)
                .cloned()
                .or_else(|| opt_str(conv, "title").map(ToString::to_string))
                .unwrap_or_else(|| uid.to_string());
            let avatar_url = opt_str(conv, "avatarUrl")
                .map(ToString::to_string)
                .or_else(|| inner.user_avatar_cache.get(uid).cloned());
            let target_kind = opt_str(conv, "p2pTargetKind").unwrap_or("user");
            let mut obj = Map::new();
            obj.insert("kind".to_string(), json!(target_kind));
            obj.insert("userId".to_string(), json!(uid));
            obj.insert("displayName".to_string(), json!(display_name));
            if let Some(av) = avatar_url {
                obj.insert("avatarUrl".to_string(), json!(av));
            }
            members.push(Value::Object(obj));
        }
    }

    let q = query.map(str::trim).unwrap_or("").to_ascii_lowercase();
    if q.is_empty() {
        return Ok(members);
    }
    Ok(members
        .into_iter()
        .filter(|m| {
            let kind = m.get("kind").and_then(Value::as_str).unwrap_or("");
            if kind == "all" {
                return "所有人".contains(&q) || "all".contains(&q) || "全体".contains(&q);
            }
            let dn = m
                .get("displayName")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_ascii_lowercase();
            let uid = m
                .get("userId")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_ascii_lowercase();
            dn.contains(&q) || uid.contains(&q)
        })
        .collect())
}

async fn resolve_user_avatars_via_search(
    ctx: &ProfileCallCtx<'_>,
    entries: &[(String, String)],
    sync: &mut SyncAccumulator,
) -> Result<(), String> {
    if entries.is_empty() || ctx.file_path.is_empty() {
        return Ok(());
    }
    let creds = load_credentials(ctx.file_path);
    let connected = creds
        .get("connected")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let auth_mode = opt_str(&creds, "authMode").unwrap_or("bot");
    if !connected || auth_mode != "user" {
        return Ok(());
    }

    let now = now_ms();
    let query_names: Vec<String> = {
        let mut inner = ctx
            .handle
            .inner
            .lock()
            .map_err(|_| "lark profile inner mutex poisoned".to_string())?;
        let mut seen_queries: HashSet<String> = HashSet::new();
        let mut list: Vec<String> = Vec::new();
        for (raw_id, entry_name) in entries {
            let user_id = raw_id.trim();
            if !user_id.starts_with("ou_") || user_id == ctx.self_open_id {
                continue;
            }
            if matches!(
                inner.user_kind_cache.get(user_id).map(String::as_str),
                Some("bot" | "agent" | "webhook")
            ) {
                continue;
            }
            if inner.user_avatar_cache.contains_key(user_id) {
                continue;
            }
            let last_tried = inner
                .user_avatar_searched_at
                .get(user_id)
                .copied()
                .unwrap_or(0);
            if now - last_tried < USER_SEARCH_AVATAR_RECHECK_MS {
                continue;
            }
            let name = {
                let en = entry_name.trim();
                if !en.is_empty() {
                    en.to_string()
                } else {
                    inner
                        .user_name_cache
                        .get(user_id)
                        .map(String::as_str)
                        .unwrap_or("")
                        .trim()
                        .to_string()
                }
            };
            if name.is_empty() || is_raw_im_identifier(&name) {
                continue;
            }
            inner
                .user_avatar_searched_at
                .insert(user_id.to_string(), now);
            if seen_queries.insert(name.clone()) {
                list.push(name);
                if list.len() >= MAX_USER_AVATAR_SEARCHES_PER_PASS {
                    break;
                }
            }
        }
        list
    };

    if query_names.is_empty() {
        return Ok(());
    }

    let Ok((token, _)) = ensure_access_token(ctx, sync).await else {
        return Ok(());
    };
    let search_res = handle_directory_action(
        ctx.http,
        "users.searchAvatars",
        &json!({
            "apiOrigin": ctx.api_origin,
            "accessToken": token,
            "queryNames": query_names,
        }),
    )
    .await
    .ok();

    if let Some(arr) = search_res
        .as_ref()
        .and_then(|v| v.get("resolved"))
        .and_then(Value::as_array)
    {
        let resolved: Vec<ProfileEntryInput> = arr
            .iter()
            .filter_map(ProfileEntryInput::from_value)
            .collect();
        if !resolved.is_empty() {
            remember_user_profiles(ctx.cache, ctx.handle, ctx.db_path, &resolved, sync)?;
        }
    }
    Ok(())
}

async fn ensure_tenant_app_catalog(ctx: &ProfileCallCtx<'_>, sync: &mut SyncAccumulator) {
    let _cat_guard = ctx.handle.catalog_lock.lock().await;
    let now = now_ms();
    let skip = {
        let Ok(inner) = ctx.handle.inner.lock() else {
            return;
        };
        inner.tenant_app_catalog_disabled
            || (inner.tenant_app_catalog_loaded_at > 0
                && now - inner.tenant_app_catalog_loaded_at < TENANT_APP_CATALOG_TTL_MS)
    };
    if skip || ctx.file_path.is_empty() {
        return;
    }

    let creds = load_credentials(ctx.file_path);
    let connected = creds
        .get("connected")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let has_app_creds =
        opt_str(&creds, "appId").is_some() && opt_str(&creds, "appSecret").is_some();
    if !connected || !has_app_creds {
        return;
    }

    let Ok(token) = ensure_tenant_access_token(ctx, sync).await else {
        return;
    };
    let catalog_res = handle_directory_action(
        ctx.http,
        "apps.listCatalog",
        &json!({
            "apiOrigin": ctx.api_origin,
            "accessToken": token,
        }),
    )
    .await
    .unwrap_or_else(|_| json!({ "apps": [], "disabled": false, "failed": true }));

    if catalog_res
        .get("disabled")
        .and_then(Value::as_bool)
        .unwrap_or(false)
        && let Ok(mut inner) = ctx.handle.inner.lock()
    {
        inner.tenant_app_catalog_disabled = true;
    }
    if catalog_res
        .get("failed")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return;
    }

    let loaded = catalog_res
        .get("apps")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let has_loaded = !loaded.is_empty();
    if let Ok(mut inner) = ctx.handle.inner.lock() {
        if has_loaded {
            inner.tenant_app_by_id.clear();
            inner.tenant_apps_by_name.clear();
            for app in &loaded {
                let Some(aid) = opt_str(app, "app_id") else {
                    continue;
                };
                let app_name = opt_str(app, "app_name");
                let avatar_url = opt_str(app, "avatar_url");
                let i18n: Vec<(Option<String>, Option<String>)> = app
                    .get("i18n")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .map(|item| {
                                (
                                    opt_str(item, "i18n_key").map(ToString::to_string),
                                    opt_str(item, "name").map(ToString::to_string),
                                )
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                inner.index_tenant_app(aid, app_name, avatar_url, &i18n);
            }
            sync.tenant_apps = Some(inner.export_tenant_apps());
        }
        inner.tenant_app_catalog_loaded_at = now_ms();
    }

    if has_loaded {
        let _ = backfill_cached_bots_from_tenant_catalog(ctx, sync);
    }
}

fn backfill_cached_bots_from_tenant_catalog(
    ctx: &ProfileCallCtx<'_>,
    sync: &mut SyncAccumulator,
) -> Result<(), String> {
    let updates: Vec<ProfileEntryInput> = {
        let inner = ctx
            .handle
            .inner
            .lock()
            .map_err(|_| "lark profile inner mutex poisoned".to_string())?;
        if inner.tenant_app_by_id.is_empty() {
            return Ok(());
        }
        let mut out = Vec::new();
        let mut known_cli_ids: HashSet<String> = HashSet::new();
        for id in inner
            .user_kind_cache
            .keys()
            .chain(inner.user_name_cache.keys())
            .chain(inner.user_open_bot_cache.keys())
        {
            if id.starts_with("cli_") && !is_lark_shared_webhook_app_id(id) {
                known_cli_ids.insert(id.clone());
            }
        }
        for cli_id in known_cli_ids {
            let Some(app) = inner.tenant_app_by_id.get(&cli_id) else {
                continue;
            };
            let Some(ref av) = app.avatar_url else {
                continue;
            };
            if av.is_empty() {
                continue;
            }
            let mapped_open_bot_id = inner.user_open_bot_cache.get(&cli_id).map(String::as_str);
            let needs_cli = inner.user_avatar_cache.get(&cli_id).map(String::as_str) != Some(av);
            let needs_mapped = mapped_open_bot_id.is_some_and(|oid| {
                inner.user_avatar_cache.get(oid).map(String::as_str) != Some(av)
            });
            if needs_cli || needs_mapped {
                let name = if !inner.user_name_cache.contains_key(&cli_id) {
                    app.name.clone()
                } else {
                    None
                };
                let kind = if inner.user_kind_cache.get(&cli_id).map(String::as_str) == Some("agent")
                {
                    "agent"
                } else {
                    "bot"
                };
                out.push(ProfileEntryInput {
                    user_id: cli_id,
                    name,
                    avatar_url: Some(av.clone()),
                    kind: Some(kind.to_string()),
                    open_bot_id: None,
                });
            }
        }
        for (ou_id, kind) in &inner.user_kind_cache {
            if !ou_id.starts_with("ou_") || (kind != "bot" && kind != "agent") {
                continue;
            }
            if inner.user_avatar_cache.contains_key(ou_id) {
                continue;
            }
            let cached_name = inner.user_name_cache.get(ou_id).map(String::as_str);
            if let Some((_, _, av)) = inner.lookup_unique_tenant_app_by_name(cached_name) {
                out.push(ProfileEntryInput {
                    user_id: ou_id.clone(),
                    name: None,
                    avatar_url: Some(av),
                    kind: Some(kind.clone()),
                    open_bot_id: None,
                });
            }
        }
        out
    };

    if !updates.is_empty() {
        remember_user_profiles(ctx.cache, ctx.handle, ctx.db_path, &updates, sync)?;
    }
    refresh_cached_p2p_bot_conversations(ctx, sync)
}

fn refresh_cached_p2p_bot_conversations(
    ctx: &ProfileCallCtx<'_>,
    sync: &mut SyncAccumulator,
) -> Result<(), String> {
    let raw_convs = ctx.cache.list_all_conversation_payloads(ctx.db_path)?;
    let now = now_ms();
    let mut profile_updates: Vec<ProfileEntryInput> = Vec::new();
    let mut conv_updates: Vec<(String, Option<String>, String, i64)> = Vec::new();
    let mut changed_convs: Vec<Value> = Vec::new();

    for (_, payload_json) in raw_convs {
        let Ok(conv) = serde_json::from_str::<Value>(&payload_json) else {
            continue;
        };
        if opt_str(&conv, "type") != Some("p2p") {
            continue;
        }
        let Some(conv_id) = opt_str(&conv, "conversationId") else {
            continue;
        };
        let mut next_peer_id = opt_str(&conv, "p2pTargetId").map(ToString::to_string);
        let mut next_peer_kind = opt_str(&conv, "p2pTargetKind").map(ToString::to_string);

        if next_peer_id.is_none() {
            let msg_payloads = ctx
                .cache
                .list_messages_by_conv_desc(ctx.db_path, conv_id, 10, None)?;
            for raw_msg in msg_payloads {
                let Ok(msg) = serde_json::from_str::<Value>(&raw_msg) else {
                    continue;
                };
                let sender_id = opt_str(&msg, "senderId").unwrap_or("");
                let open_bot_id = opt_str(&msg, "openBotId").unwrap_or("");
                let mine = msg.get("mine").and_then(Value::as_bool).unwrap_or(false);
                if mine || (!ctx.self_open_id.is_empty() && sender_id == ctx.self_open_id) {
                    continue;
                }
                if is_lark_shared_webhook_app_id(sender_id) {
                    continue;
                }
                let msg_kind = opt_str(&msg, "senderKind").unwrap_or("");
                let looks_bot = msg_kind == "bot"
                    || msg_kind == "agent"
                    || sender_id.starts_with("cli_")
                    || !open_bot_id.is_empty();
                if !looks_bot {
                    continue;
                }
                let candidate_peer = if !open_bot_id.is_empty() {
                    open_bot_id
                } else {
                    sender_id
                };
                if candidate_peer.is_empty() {
                    continue;
                }
                let peer_kind = if msg_kind == "agent" { "agent" } else { "bot" };
                next_peer_id = Some(candidate_peer.to_string());
                next_peer_kind = Some(peer_kind.to_string());

                if sender_id.starts_with("cli_")
                    && let Ok(inner) = ctx.handle.inner.lock()
                    && let Some(app) = inner.tenant_app_by_id.get(sender_id)
                    && let Some(ref av) = app.avatar_url
                    && !av.is_empty()
                    && inner.user_avatar_cache.get(sender_id).map(String::as_str)
                        != Some(av.as_str())
                {
                    profile_updates.push(ProfileEntryInput {
                        user_id: sender_id.to_string(),
                        name: if !inner.user_name_cache.contains_key(sender_id) {
                            app.name.clone()
                        } else {
                            None
                        },
                        avatar_url: Some(av.clone()),
                        kind: Some(peer_kind.to_string()),
                        open_bot_id: if open_bot_id.is_empty() {
                            None
                        } else {
                            Some(open_bot_id.to_string())
                        },
                    });
                }
                break;
            }
        }

        let mut next_avatar = opt_str(&conv, "avatarUrl").map(ToString::to_string);
        {
            let inner = ctx
                .handle
                .inner
                .lock()
                .map_err(|_| "lark profile inner mutex poisoned".to_string())?;
            if next_peer_kind.is_none()
                && let Some(ref pid) = next_peer_id
            {
                next_peer_kind = infer_p2p_target_kind(
                    None,
                    inner.user_kind_cache.get(pid).map(String::as_str),
                )
                .map(ToString::to_string);
            }
            if next_avatar.is_none()
                && let Some(ref pid) = next_peer_id
            {
                next_avatar = inner.user_avatar_cache.get(pid).cloned().or_else(|| {
                    if pid.starts_with("cli_") {
                        inner
                            .tenant_app_by_id
                            .get(pid)
                            .and_then(|a| a.avatar_url.clone())
                    } else {
                        None
                    }
                });
            }
            if next_avatar.is_none()
                && matches!(next_peer_kind.as_deref(), Some("bot" | "agent"))
                && let Some((_, _, av)) =
                    inner.lookup_unique_tenant_app_by_name(opt_str(&conv, "title"))
            {
                next_avatar = Some(av.clone());
                if let Some(ref pid) = next_peer_id
                    && !inner.user_avatar_cache.contains_key(pid)
                {
                    profile_updates.push(ProfileEntryInput {
                        user_id: pid.clone(),
                        name: None,
                        avatar_url: Some(av),
                        kind: next_peer_kind.clone(),
                        open_bot_id: None,
                    });
                }
            }
        }

        let peer_changed = next_peer_id
            .as_deref()
            .is_some_and(|p| opt_str(&conv, "p2pTargetId") != Some(p));
        let kind_changed = next_peer_kind
            .as_deref()
            .is_some_and(|k| opt_str(&conv, "p2pTargetKind") != Some(k));
        let avatar_changed = next_avatar
            .as_deref()
            .is_some_and(|a| opt_str(&conv, "avatarUrl") != Some(a));
        if !peer_changed && !kind_changed && !avatar_changed {
            continue;
        }

        let mut updated = conv.clone();
        if let Some(obj) = updated.as_object_mut() {
            if let Some(ref pid) = next_peer_id {
                obj.insert("p2pTargetId".to_string(), Value::String(pid.clone()));
            }
            if let Some(ref pk) = next_peer_kind {
                obj.insert("p2pTargetKind".to_string(), Value::String(pk.clone()));
            }
            if let Some(ref av) = next_avatar {
                obj.insert("avatarUrl".to_string(), Value::String(av.clone()));
            }
        }
        let encoded = serde_json::to_string(&updated).map_err(|e| e.to_string())?;
        let av_str = updated
            .get("avatarUrl")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        conv_updates.push((conv_id.to_string(), Some(av_str), encoded, now));
        changed_convs.push(updated);
    }

    if !conv_updates.is_empty() {
        ctx.cache
            .update_conversation_payloads(ctx.db_path, &conv_updates)?;
    }
    if !profile_updates.is_empty() {
        remember_user_profiles(ctx.cache, ctx.handle, ctx.db_path, &profile_updates, sync)?;
    }
    if !changed_convs.is_empty() {
        sync.changed_conversations.extend(changed_convs);
    }
    Ok(())
}

async fn resolve_bot_profiles(
    ctx: &ProfileCallCtx<'_>,
    app_ids: &[String],
    bot_names: &[String],
    sync: &mut SyncAccumulator,
) -> Result<(), String> {
    if ctx.file_path.is_empty() {
        return Ok(());
    }
    let creds = load_credentials(ctx.file_path);
    if !creds
        .get("connected")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return Ok(());
    }

    ensure_tenant_app_catalog(ctx, sync).await;

    let now = now_ms();
    let app_batch: Vec<String> = {
        let mut inner = ctx
            .handle
            .inner
            .lock()
            .map_err(|_| "lark profile inner mutex poisoned".to_string())?;
        let has_app_creds =
            opt_str(&creds, "appId").is_some() && opt_str(&creds, "appSecret").is_some();
        if inner.bot_app_info_denied || !has_app_creds {
            Vec::new()
        } else {
            let mut seen = HashSet::new();
            let mut batch = Vec::new();
            for raw in app_ids {
                let id = raw.trim();
                if !id.starts_with("cli_") || is_lark_shared_webhook_app_id(id) {
                    continue;
                }
                if !seen.insert(id.to_string()) {
                    continue;
                }
                if inner.user_avatar_cache.contains_key(id)
                    || inner
                        .tenant_app_by_id
                        .get(id)
                        .and_then(|a| a.avatar_url.as_deref())
                        .is_some_and(|s| !s.is_empty())
                {
                    continue;
                }
                let last_tried = inner.bot_app_info_tried_at.get(id).copied().unwrap_or(0);
                if now - last_tried < BOT_APP_INFO_RECHECK_MS {
                    continue;
                }
                inner.bot_app_info_tried_at.insert(id.to_string(), now);
                batch.push(id.to_string());
                if batch.len() >= 10 {
                    break;
                }
            }
            batch
        }
    };

    if !app_batch.is_empty()
        && let Ok(token) = ensure_tenant_access_token(ctx, sync).await
        && let Ok(res) = handle_directory_action(
            ctx.http,
            "apps.getBatch",
            &json!({
                "apiOrigin": ctx.api_origin,
                "accessToken": token,
                "appIds": app_batch,
            }),
        )
        .await
    {
        let denied = res
            .get("denied")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let apps = res
            .get("apps")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let mut updates = Vec::new();
        {
            let mut inner = ctx
                .handle
                .inner
                .lock()
                .map_err(|_| "lark profile inner mutex poisoned".to_string())?;
            if denied {
                inner.bot_app_info_denied = true;
            }
            let mut updated_catalog = false;
            for item in &apps {
                let Some(aid) = opt_str(item, "appId") else {
                    continue;
                };
                let av = opt_str(item, "avatarUrl").map(ToString::to_string);
                let nm = opt_str(item, "appName").map(ToString::to_string);
                if av.is_some() || nm.is_some() {
                    inner.index_tenant_app(aid, nm.as_deref(), av.as_deref(), &[]);
                    updated_catalog = true;
                    let kind = if inner.user_kind_cache.get(aid).map(String::as_str)
                        == Some("agent")
                    {
                        "agent"
                    } else {
                        "bot"
                    };
                    updates.push(ProfileEntryInput {
                        user_id: aid.to_string(),
                        name: if !inner.user_name_cache.contains_key(aid) {
                            nm
                        } else {
                            None
                        },
                        avatar_url: av,
                        kind: Some(kind.to_string()),
                        open_bot_id: None,
                    });
                }
            }
            if updated_catalog {
                sync.tenant_apps = Some(inner.export_tenant_apps());
            }
        }
        if !updates.is_empty() {
            remember_user_profiles(ctx.cache, ctx.handle, ctx.db_path, &updates, sync)?;
        }
    }

    if !bot_names.is_empty() {
        let name_backfills: Vec<ProfileEntryInput> = {
            let inner = ctx
                .handle
                .inner
                .lock()
                .map_err(|_| "lark profile inner mutex poisoned".to_string())?;
            if inner.tenant_apps_by_name.is_empty() {
                Vec::new()
            } else {
                let mut out = Vec::new();
                for (ou_id, kind) in &inner.user_kind_cache {
                    if !ou_id.starts_with("ou_") || (kind != "bot" && kind != "agent") {
                        continue;
                    }
                    if inner.user_avatar_cache.contains_key(ou_id) {
                        continue;
                    }
                    let cached_name = inner.user_name_cache.get(ou_id).map(String::as_str);
                    if let Some((_, _, av)) = inner.lookup_unique_tenant_app_by_name(cached_name) {
                        out.push(ProfileEntryInput {
                            user_id: ou_id.clone(),
                            name: None,
                            avatar_url: Some(av),
                            kind: Some(kind.clone()),
                            open_bot_id: None,
                        });
                    }
                }
                out
            }
        };
        if !name_backfills.is_empty() {
            remember_user_profiles(ctx.cache, ctx.handle, ctx.db_path, &name_backfills, sync)?;
        }
    }

    let auth_mode = opt_str(&creds, "authMode").unwrap_or("bot");
    let has_search_bot_scope = creds
        .get("userScope")
        .and_then(Value::as_str)
        .unwrap_or("")
        .split_whitespace()
        .any(|s| s == "search:bot");
    if auth_mode == "user" && has_search_bot_scope {
        let pending_names: Vec<String> = {
            let mut inner = ctx
                .handle
                .inner
                .lock()
                .map_err(|_| "lark profile inner mutex poisoned".to_string())?;
            if inner.bot_search_disabled {
                Vec::new()
            } else {
                let mut seen = HashSet::new();
                let mut list = Vec::new();
                for raw in bot_names {
                    let n = raw.trim();
                    if n.is_empty()
                        || is_raw_im_identifier(n)
                        || inner.bot_search_checked_names.contains(n)
                    {
                        continue;
                    }
                    if seen.insert(n.to_string()) {
                        inner.bot_search_checked_names.insert(n.to_string());
                        list.push(n.to_string());
                        if list.len() >= 5 {
                            break;
                        }
                    }
                }
                list
            }
        };
        if !pending_names.is_empty()
            && let Ok((token, _)) = ensure_access_token(ctx, sync).await
            && let Ok(res) = handle_directory_action(
                ctx.http,
                "bots.searchBatch",
                &json!({
                    "apiOrigin": ctx.api_origin,
                    "accessToken": token,
                    "queries": pending_names,
                }),
            )
            .await
        {
            let disabled = res
                .get("disabled")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let bots = res
                .get("bots")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let agent_updates: Vec<ProfileEntryInput> = {
                let mut inner = ctx
                    .handle
                    .inner
                    .lock()
                    .map_err(|_| "lark profile inner mutex poisoned".to_string())?;
                if disabled {
                    inner.bot_search_disabled = true;
                }
                let mut out = Vec::new();
                for item in &bots {
                    let bid = opt_str(item, "openId").map(ToString::to_string);
                    let app_id = opt_str(item, "appId").map(ToString::to_string);
                    let nm = opt_str(item, "name").map(ToString::to_string);
                    let kind = if item
                        .get("isAgent")
                        .and_then(Value::as_bool)
                        .unwrap_or(false)
                    {
                        "agent"
                    } else {
                        "bot"
                    };
                    let av = opt_str(item, "avatarUrl")
                        .map(ToString::to_string)
                        .or_else(|| {
                            app_id.as_deref().and_then(|aid| {
                                inner
                                    .tenant_app_by_id
                                    .get(aid)
                                    .and_then(|a| a.avatar_url.clone())
                            })
                        })
                        .or_else(|| {
                            nm.as_deref().and_then(|n| {
                                inner
                                    .lookup_unique_tenant_app_by_name(Some(n))
                                    .map(|(_, _, av)| av)
                            })
                        });
                    if let Some(ref b) = bid {
                        out.push(ProfileEntryInput {
                            user_id: b.clone(),
                            name: nm.clone(),
                            avatar_url: av.clone(),
                            kind: Some(kind.to_string()),
                            open_bot_id: None,
                        });
                    }
                    if let Some(ref aid) = app_id
                        && (bid.is_some() || av.is_some() || nm.is_some())
                    {
                        out.push(ProfileEntryInput {
                            user_id: aid.clone(),
                            name: if !inner.user_name_cache.contains_key(aid) {
                                nm
                            } else {
                                None
                            },
                            avatar_url: av,
                            kind: Some(kind.to_string()),
                            open_bot_id: bid,
                        });
                    }
                }
                out
            };
            if !agent_updates.is_empty() {
                remember_user_profiles(ctx.cache, ctx.handle, ctx.db_path, &agent_updates, sync)?;
            }
        }
    }
    Ok(())
}

async fn resolve_user_names(
    ctx: &ProfileCallCtx<'_>,
    ids: &[String],
    sync: &mut SyncAccumulator,
) -> Result<(), String> {
    let mut seen = HashSet::new();
    let mut filtered_ids = Vec::new();
    for raw in ids {
        let id = raw.trim();
        if id.starts_with("ou_") && id != ctx.self_open_id && seen.insert(id.to_string()) {
            filtered_ids.push(id.to_string());
        }
    }
    if filtered_ids.is_empty() {
        return Ok(());
    }

    let (missing_profiles, human_missing_name, contact_denied) = {
        let inner = ctx
            .handle
            .inner
            .lock()
            .map_err(|_| "lark profile inner mutex poisoned".to_string())?;
        let mut mp = Vec::new();
        let mut hmn = Vec::new();
        for id in &filtered_ids {
            if !inner.user_name_cache.contains_key(id)
                || !inner.user_avatar_cache.contains_key(id)
            {
                mp.push(id.clone());
            }
            if !inner.user_name_cache.contains_key(id)
                && !matches!(
                    inner.user_kind_cache.get(id).map(String::as_str),
                    Some("bot" | "agent" | "webhook")
                )
            {
                hmn.push(id.clone());
            }
        }
        (mp, hmn, inner.contact_user_api_denied)
    };

    if !missing_profiles.is_empty() || (contact_denied && !human_missing_name.is_empty()) {
        let (token, _) = ensure_access_token(ctx, sync).await?;
        let lookup_slice: Vec<String> = missing_profiles
            .into_iter()
            .take(MAX_PROFILE_LOOKUPS_PER_LIST)
            .collect();
        if let Ok(batch_res) = handle_directory_action(
            ctx.http,
            "users.resolveBatch",
            &json!({
                "apiOrigin": ctx.api_origin,
                "accessToken": token,
                "missingProfileIds": lookup_slice,
                "humanMissingNameIds": human_missing_name,
                "contactUserApiDenied": contact_denied,
                "maxLookups": MAX_PROFILE_LOOKUPS_PER_LIST,
            }),
        )
        .await
        {
            if batch_res
                .get("contactUserApiDenied")
                .and_then(Value::as_bool)
                .unwrap_or(false)
                && let Ok(mut inner) = ctx.handle.inner.lock()
            {
                inner.contact_user_api_denied = true;
            }
            if let Some(arr) = batch_res.get("resolved").and_then(Value::as_array) {
                let resolved: Vec<ProfileEntryInput> = arr
                    .iter()
                    .filter_map(ProfileEntryInput::from_value)
                    .collect();
                if !resolved.is_empty() {
                    remember_user_profiles(ctx.cache, ctx.handle, ctx.db_path, &resolved, sync)?;
                }
            }
        }
    }

    let avatar_search_entries: Vec<(String, String)> = {
        let inner = ctx
            .handle
            .inner
            .lock()
            .map_err(|_| "lark profile inner mutex poisoned".to_string())?;
        filtered_ids
            .iter()
            .filter(|id| !inner.user_avatar_cache.contains_key(id.as_str()))
            .filter_map(|id| {
                inner
                    .user_name_cache
                    .get(id.as_str())
                    .filter(|nm| !nm.is_empty())
                    .map(|nm| (id.clone(), nm.clone()))
            })
            .collect()
    };
    if !avatar_search_entries.is_empty() {
        resolve_user_avatars_via_search(ctx, &avatar_search_entries, sync).await?;
    }
    Ok(())
}

async fn resolve_sender_names_via_mget(
    ctx: &ProfileCallCtx<'_>,
    message_ids: &[String],
    sync: &mut SyncAccumulator,
) -> Result<Map<String, Value>, String> {
    let mut seen = HashSet::new();
    let mut unique_ids = Vec::new();
    for id in message_ids {
        let trimmed = id.trim();
        if !trimmed.is_empty() && seen.insert(trimmed.to_string()) {
            unique_ids.push(trimmed.to_string());
            if unique_ids.len() >= 25 {
                break;
            }
        }
    }
    let mut sender_patches = Map::new();
    if unique_ids.is_empty() {
        return Ok(sender_patches);
    }

    let (token, _) = ensure_access_token(ctx, sync).await?;
    let Ok(res) = handle_openapi_action(
        ctx.http,
        "messages.mget",
        &json!({
            "apiOrigin": ctx.api_origin,
            "accessToken": token,
            "messageIds": unique_ids,
        }),
    )
    .await
    else {
        return Ok(sender_patches);
    };

    let mut profiles = Vec::new();
    for item in res
        .get("items")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[])
    {
        if let Some(mid) = opt_str(item, "message_id")
            && let Some(sender) = item.get("sender").filter(|v| v.is_object())
        {
            sender_patches.insert(mid.to_string(), sender.clone());
        }
        let sender = item.get("sender");
        let raw_id = sender
            .and_then(|s| opt_str(s, "id"))
            .or_else(|| opt_str(item, "sender_id"))
            .unwrap_or("");
        let open_bot_id = sender.and_then(|s| opt_str(s, "open_bot_id"));
        let sender_name = pick_raw_sender_name(sender);
        let is_webhook = is_lark_shared_webhook_app_id(raw_id);
        let is_app = is_webhook
            || sender.and_then(|s| opt_str(s, "sender_type")) == Some("app")
            || sender.and_then(|s| opt_str(s, "id_type")) == Some("app_id")
            || raw_id.starts_with("cli_")
            || open_bot_id.is_some();
        let is_agent = sender
            .and_then(|s| s.get("is_agent"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let kind = if is_agent {
            "agent"
        } else if is_webhook {
            "webhook"
        } else if is_app {
            "bot"
        } else {
            "user"
        };
        if let Some(obid) = open_bot_id {
            profiles.push(ProfileEntryInput {
                user_id: obid.to_string(),
                name: sender_name.clone(),
                avatar_url: None,
                kind: Some(kind.to_string()),
                open_bot_id: None,
            });
        }
        if !raw_id.is_empty() && !is_webhook {
            profiles.push(ProfileEntryInput {
                user_id: raw_id.to_string(),
                name: sender_name,
                avatar_url: None,
                kind: Some(kind.to_string()),
                open_bot_id: open_bot_id.map(ToString::to_string),
            });
        }
    }
    if !profiles.is_empty() {
        remember_user_profiles(ctx.cache, ctx.handle, ctx.db_path, &profiles, sync)?;
    }
    Ok(sender_patches)
}

async fn resolve_for_raw_messages(
    ctx: &ProfileCallCtx<'_>,
    conversation_id: &str,
    raw_items: &[Value],
    already_mget_ids: &HashSet<String>,
    sync: &mut SyncAccumulator,
) -> Result<Map<String, Value>, String> {
    if raw_items.is_empty() {
        return Ok(Map::new());
    }

    let mut inline_profiles: Vec<ProfileEntryInput> = Vec::new();
    let mut mention_profiles: Vec<ProfileEntryInput> = Vec::new();
    let mut mget_message_ids: Vec<String> = Vec::new();
    let mut mget_seen: HashSet<String> = HashSet::new();
    let mut bot_app_ids: Vec<String> = Vec::new();
    let mut bot_names: Vec<String> = Vec::new();

    {
        let inner = ctx
            .handle
            .inner
            .lock()
            .map_err(|_| "lark profile inner mutex poisoned".to_string())?;
        for item in raw_items {
            let sender = item.get("sender");
            let raw_id = sender
                .and_then(|s| opt_str(s, "id"))
                .or_else(|| opt_str(item, "sender_id"))
                .unwrap_or("");
            let open_bot_id = sender.and_then(|s| opt_str(s, "open_bot_id"));
            let sender_name = pick_raw_sender_name(sender);
            let is_webhook = is_lark_shared_webhook_app_id(raw_id);
            let is_app = is_webhook
                || sender.and_then(|s| opt_str(s, "sender_type")) == Some("app")
                || sender.and_then(|s| opt_str(s, "id_type")) == Some("app_id")
                || raw_id.starts_with("cli_")
                || open_bot_id.is_some();
            let is_agent = sender
                .and_then(|s| s.get("is_agent"))
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let kind = if is_agent {
                "agent"
            } else if is_webhook {
                "webhook"
            } else if is_app {
                "bot"
            } else {
                "user"
            };
            if let Some(obid) = open_bot_id {
                inline_profiles.push(ProfileEntryInput {
                    user_id: obid.to_string(),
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
                    user_id: raw_id.to_string(),
                    name: sender_name.clone(),
                    avatar_url: None,
                    kind: Some(kind.to_string()),
                    open_bot_id: open_bot_id.map(ToString::to_string),
                });
            }
            if raw_id.starts_with("cli_") && !is_webhook {
                bot_app_ids.push(raw_id.to_string());
            }
            if matches!(kind, "agent" | "bot")
                && let Some(ref sn) = sender_name
            {
                bot_names.push(sn.clone());
            }
            let has_name_or_cache = sender_name.is_some()
                || open_bot_id.is_some_and(|ob| inner.user_name_cache.contains_key(ob))
                || (!is_webhook && !raw_id.is_empty() && inner.user_name_cache.contains_key(raw_id));
            if let Some(mid) = opt_str(item, "message_id")
                && !already_mget_ids.contains(mid)
                && is_app
                && ((is_webhook && open_bot_id.is_none()) || !has_name_or_cache)
                && mget_seen.insert(mid.to_string())
            {
                mget_message_ids.push(mid.to_string());
            }

            if let Some(mentions) = item.get("mentions").and_then(Value::as_array) {
                for m in mentions {
                    let mid_opt = match m.get("id") {
                        Some(Value::String(s)) => Some(s.trim()),
                        Some(Value::Object(obj)) => obj
                            .get("open_id")
                            .and_then(Value::as_str)
                            .map(str::trim),
                        _ => None,
                    }
                    .filter(|s| !s.is_empty());
                    let mname_opt = opt_str(m, "name");
                    if let (Some(uid), Some(nm)) = (mid_opt, mname_opt) {
                        mention_profiles.push(ProfileEntryInput {
                            user_id: uid.to_string(),
                            name: Some(nm.to_string()),
                            avatar_url: None,
                            kind: None,
                            open_bot_id: None,
                        });
                    }
                }
            }
        }
    }

    if !inline_profiles.is_empty() {
        remember_user_profiles(ctx.cache, ctx.handle, ctx.db_path, &inline_profiles, sync)?;
    }
    if !mention_profiles.is_empty() {
        remember_user_profiles(ctx.cache, ctx.handle, ctx.db_path, &mention_profiles, sync)?;
    }

    let any_needs_human_lookup = {
        let inner = ctx
            .handle
            .inner
            .lock()
            .map_err(|_| "lark profile inner mutex poisoned".to_string())?;
        raw_items.iter().any(|item| {
            let id = item
                .get("sender")
                .and_then(|s| s.get("id").and_then(Value::as_str))
                .or_else(|| item.get("sender_id").and_then(Value::as_str))
                .unwrap_or("");
            id.starts_with("ou_")
                && id != ctx.self_open_id
                && !inner.user_name_cache.contains_key(id)
        })
    };
    if any_needs_human_lookup && !conversation_id.is_empty() {
        resolve_chat_members(ctx, conversation_id, sync).await?;
    }

    let (unresolved_sender_ids, missing_avatar_sender_ids, extra_lookup_user_ids) = {
        let inner = ctx
            .handle
            .inner
            .lock()
            .map_err(|_| "lark profile inner mutex poisoned".to_string())?;
        let mut unresolved = Vec::new();
        let mut missing_av = Vec::new();
        let mut extra = Vec::new();
        for item in raw_items {
            let sender_id = item
                .get("sender")
                .and_then(|s| s.get("id").and_then(Value::as_str))
                .or_else(|| item.get("sender_id").and_then(Value::as_str))
                .unwrap_or("");
            if sender_id.starts_with("ou_")
                && sender_id != ctx.self_open_id
                && !inner.user_avatar_cache.contains_key(sender_id)
            {
                missing_av.push(sender_id.to_string());
            }
            if sender_id.starts_with("ou_")
                && sender_id != ctx.self_open_id
                && !inner.user_name_cache.contains_key(sender_id)
            {
                unresolved.push(sender_id.to_string());
                if let Some(mid) = opt_str(item, "message_id")
                    && mget_seen.insert(mid.to_string())
                {
                    mget_message_ids.push(mid.to_string());
                }
            }

            let mtype = opt_str(item, "msg_type")
                .unwrap_or("")
                .to_ascii_lowercase();
            if mtype == "share_user" || mtype == "system" {
                let raw_content = item
                    .pointer("/body/content")
                    .and_then(Value::as_str)
                    .or_else(|| item.get("content").and_then(Value::as_str))
                    .unwrap_or("{}");
                if let Ok(parsed) = serde_json::from_str::<Value>(raw_content) {
                    if mtype == "share_user" {
                        if let Some(uid) = parsed.get("user_id").and_then(Value::as_str)
                            && uid.starts_with("ou_")
                        {
                            extra.push(uid.to_string());
                        }
                    } else {
                        for key in ["from_user", "to_chatters"] {
                            match parsed.get(key) {
                                Some(Value::Array(arr)) => {
                                    for c in arr {
                                        if let Some(s) = c.as_str()
                                            && s.starts_with("ou_")
                                        {
                                            extra.push(s.to_string());
                                        }
                                    }
                                }
                                Some(Value::String(s)) if s.starts_with("ou_") => {
                                    extra.push(s.clone());
                                }
                                _ => {}
                            }
                        }
                    }
                }
            }
        }
        (unresolved, missing_av, extra)
    };

    let sender_patches = if !mget_message_ids.is_empty() {
        resolve_sender_names_via_mget(ctx, &mget_message_ids, sync).await?
    } else {
        Map::new()
    };

    let still_missing: Vec<String> = {
        let inner = ctx
            .handle
            .inner
            .lock()
            .map_err(|_| "lark profile inner mutex poisoned".to_string())?;
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for id in unresolved_sender_ids
            .into_iter()
            .filter(|id| !inner.user_name_cache.contains_key(id))
            .chain(missing_avatar_sender_ids)
            .chain(extra_lookup_user_ids.into_iter().filter(|id| {
                !inner.user_name_cache.contains_key(id)
                    || !inner.user_avatar_cache.contains_key(id)
            }))
        {
            if seen.insert(id.clone()) {
                out.push(id);
            }
        }
        out
    };
    if !still_missing.is_empty() {
        resolve_user_names(ctx, &still_missing, sync).await?;
    }

    for item in raw_items {
        let mid = opt_str(item, "message_id");
        let patched_sender = mid.and_then(|m| sender_patches.get(m));
        let sender = patched_sender.or_else(|| item.get("sender"));
        let is_bot_or_agent = sender.is_some_and(|s| {
            opt_str(s, "sender_type") == Some("app")
                || s.get("is_agent")
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
        });
        if is_bot_or_agent && let Some(nm) = pick_raw_sender_name(sender) {
            bot_names.push(nm);
        }
    }
    if !bot_app_ids.is_empty() || !bot_names.is_empty() {
        resolve_bot_profiles(ctx, &bot_app_ids, &bot_names, sync).await?;
    }

    Ok(sender_patches)
}

async fn refresh_own_app_bot_profile(ctx: &ProfileCallCtx<'_>, sync: &mut SyncAccumulator) {
    if ctx.file_path.is_empty() {
        return;
    }
    let creds = load_credentials(ctx.file_path);
    let Some(app_id) = opt_str(&creds, "appId").map(ToString::to_string) else {
        return;
    };
    if opt_str(&creds, "appSecret").is_none() {
        return;
    }
    let Ok(token) = ensure_tenant_access_token(ctx, sync).await else {
        return;
    };
    let Ok(res) = handle_directory_action(
        ctx.http,
        "bots.getInfo",
        &json!({
            "apiOrigin": ctx.api_origin,
            "accessToken": token,
        }),
    )
    .await
    else {
        return;
    };
    let avatar_url = opt_str(&res, "avatarUrl").map(ToString::to_string);
    let bot_open_id = opt_str(&res, "openId").map(ToString::to_string);
    let app_name = opt_str(&res, "appName").map(ToString::to_string);
    if avatar_url.is_none() && bot_open_id.is_none() && app_name.is_none() {
        return;
    }

    let mut entries = vec![ProfileEntryInput {
        user_id: app_id,
        name: app_name.clone(),
        avatar_url: avatar_url.clone(),
        kind: Some("bot".to_string()),
        open_bot_id: bot_open_id.clone(),
    }];
    if let Some(ref oid) = bot_open_id {
        entries.push(ProfileEntryInput {
            user_id: oid.clone(),
            name: app_name.clone(),
            avatar_url: avatar_url.clone(),
            kind: Some("bot".to_string()),
            open_bot_id: None,
        });
    }
    let _ = remember_user_profiles(ctx.cache, ctx.handle, ctx.db_path, &entries, sync);

    let mut cur = load_credentials(ctx.file_path);
    let connected = cur
        .get("connected")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let needs_oid = bot_open_id.is_some() && opt_str(&cur, "botOpenId").is_none();
    let needs_av = avatar_url.is_some() && opt_str(&cur, "botAvatarUrl").is_none();
    if connected && (needs_oid || needs_av) {
        if let Some(map) = cur.as_object_mut() {
            if let Some(oid) = bot_open_id {
                map.insert("botOpenId".to_string(), Value::String(oid));
            }
            if let Some(nm) = app_name {
                map.insert("botName".to_string(), Value::String(nm));
            }
            if let Some(av) = avatar_url {
                map.insert("botAvatarUrl".to_string(), Value::String(av));
            }
        }
        if save_credentials(ctx.file_path, &cur).is_ok() {
            sync.latest_creds = Some(cur);
        }
    }
}

async fn refresh_self_avatar_if_missing(
    ctx: &ProfileCallCtx<'_>,
    sync: &mut SyncAccumulator,
) -> (Option<String>, bool) {
    if ctx.file_path.is_empty() {
        return (None, false);
    }
    let already_attempted = {
        let Ok(mut inner) = ctx.handle.inner.lock() else {
            return (None, false);
        };
        if inner.self_profile_refresh_attempted {
            true
        } else {
            inner.self_profile_refresh_attempted = true;
            false
        }
    };
    if already_attempted {
        return (None, false);
    }

    let creds = load_credentials(ctx.file_path);
    let auth_mode = opt_str(&creds, "authMode").unwrap_or("bot").to_string();
    let app_id = opt_str(&creds, "appId").map(ToString::to_string);
    let has_app_secret = opt_str(&creds, "appSecret").is_some();

    let needs_own_app_bot = if let Some(ref aid) = app_id
        && has_app_secret
    {
        let cached_has_avatar = ctx
            .handle
            .inner
            .lock()
            .is_ok_and(|inner| inner.user_avatar_cache.contains_key(aid));
        opt_str(&creds, "botAvatarUrl").is_none() || !cached_has_avatar
    } else {
        false
    };
    if needs_own_app_bot {
        refresh_own_app_bot_profile(ctx, sync).await;
    }

    let fresh_creds = load_credentials(ctx.file_path);
    if auth_mode == "bot" {
        if opt_str(&fresh_creds, "botAvatarUrl").is_some() {
            return (None, false);
        }
        let Some(tenant_token) = opt_str(&fresh_creds, "tenantAccessToken").map(ToString::to_string)
        else {
            return (None, false);
        };
        let Ok(res) = handle_directory_action(
            ctx.http,
            "bots.getInfo",
            &json!({
                "apiOrigin": ctx.api_origin,
                "accessToken": tenant_token,
            }),
        )
        .await
        else {
            return (None, false);
        };
        let Some(avatar_url) = opt_str(&res, "avatarUrl").map(ToString::to_string) else {
            return (None, false);
        };
        let mut cur = load_credentials(ctx.file_path);
        if !cur
            .get("connected")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            return (None, false);
        }
        let bot_open_id = opt_str(&res, "openId")
            .or_else(|| opt_str(&cur, "botOpenId"))
            .map(ToString::to_string);
        let app_name = opt_str(&res, "appName").map(ToString::to_string);
        let fallback_name = app_name
            .clone()
            .or_else(|| opt_str(&cur, "botName").map(ToString::to_string));
        let cur_app_id = opt_str(&cur, "appId").map(ToString::to_string);
        if let Some(map) = cur.as_object_mut() {
            if let Some(ref oid) = bot_open_id {
                map.insert("botOpenId".to_string(), Value::String(oid.clone()));
            }
            if let Some(ref nm) = app_name {
                map.insert("botName".to_string(), Value::String(nm.clone()));
            }
            map.insert("botAvatarUrl".to_string(), Value::String(avatar_url.clone()));
        }
        if save_credentials(ctx.file_path, &cur).is_ok() {
            sync.latest_creds = Some(cur);
        }
        if let Some(oid) = bot_open_id {
            let mut entries = vec![ProfileEntryInput {
                user_id: oid.clone(),
                name: fallback_name.clone(),
                avatar_url: Some(avatar_url.clone()),
                kind: Some("bot".to_string()),
                open_bot_id: None,
            }];
            if let Some(aid) = cur_app_id {
                entries.push(ProfileEntryInput {
                    user_id: aid,
                    name: fallback_name,
                    avatar_url: Some(avatar_url.clone()),
                    kind: Some("bot".to_string()),
                    open_bot_id: Some(oid),
                });
            }
            let _ = remember_user_profiles(ctx.cache, ctx.handle, ctx.db_path, &entries, sync);
        }
        return (Some(avatar_url), true);
    }

    if opt_str(&fresh_creds, "userAvatarUrl").is_some() {
        return (None, false);
    }
    let Some(user_token) = opt_str(&fresh_creds, "userAccessToken").map(ToString::to_string) else {
        return (None, false);
    };
    let Ok(res) = handle_directory_action(
        ctx.http,
        "users.getSelfInfo",
        &json!({
            "apiOrigin": ctx.api_origin,
            "accessToken": user_token,
        }),
    )
    .await
    else {
        return (None, false);
    };
    let Some(avatar_url) = opt_str(&res, "avatarUrl").map(ToString::to_string) else {
        return (None, false);
    };
    let mut cur = load_credentials(ctx.file_path);
    if !cur
        .get("connected")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return (None, false);
    }
    let user_open_id = opt_str(&res, "openId")
        .or_else(|| opt_str(&cur, "userOpenId"))
        .map(ToString::to_string);
    let user_name = opt_str(&res, "name").map(ToString::to_string);
    let fallback_name = user_name
        .clone()
        .or_else(|| opt_str(&cur, "userDisplayName").map(ToString::to_string));
    if let Some(map) = cur.as_object_mut() {
        if let Some(ref oid) = user_open_id {
            map.insert("userOpenId".to_string(), Value::String(oid.clone()));
        }
        if let Some(ref nm) = user_name {
            map.insert("userDisplayName".to_string(), Value::String(nm.clone()));
        }
        map.insert(
            "userAvatarUrl".to_string(),
            Value::String(avatar_url.clone()),
        );
    }
    if save_credentials(ctx.file_path, &cur).is_ok() {
        sync.latest_creds = Some(cur);
    }
    if let Some(oid) = user_open_id {
        let entries = vec![ProfileEntryInput {
            user_id: oid,
            name: fallback_name,
            avatar_url: Some(avatar_url.clone()),
            kind: Some("user".to_string()),
            open_bot_id: None,
        }];
        let _ = remember_user_profiles(ctx.cache, ctx.handle, ctx.db_path, &entries, sync);
    }
    (Some(avatar_url), true)
}
