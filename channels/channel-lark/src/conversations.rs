use crate::auth_bridge::LarkAuthBridgeService;
use crate::cache::{CachedConversationUpsert, LarkCacheService};
use crate::cache_ops::{clean_lark_html_text, is_raw_im_identifier};
use crate::credentials::load_credentials;
use crate::openapi::handle_openapi_action;
use crate::profiles::{
    LarkProfileService, ProfileEntryInput, ProfileRuntimeCtx, SyncAccumulator, infer_p2p_target_kind,
};
use reqwest::Client;
use serde_json::{Map, Value, json};
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::time::{SystemTime, UNIX_EPOCH};

const MAX_CONVERSATION_PREVIEW_LENGTH: usize = 140;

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

fn collapse_whitespace(raw: &str) -> String {
    raw.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn take_chars(s: &str, max: usize) -> String {
    s.chars().take(max).collect()
}

fn message_kind_preview_label(kind: &str) -> Option<&'static str> {
    match kind {
        "image" => Some("[图片]"),
        "audio" => Some("[语音消息]"),
        "video" => Some("[视频]"),
        "merge_forward" => Some("[合并转发聊天记录]"),
        "sticker" => Some("[表情]"),
        "share_chat" => Some("[群名片]"),
        "share_user" => Some("[个人名片]"),
        "location" => Some("[位置]"),
        "calendar" => Some("[日程]"),
        "todo" => Some("[任务]"),
        "vote" => Some("[投票]"),
        "hongbao" => Some("[红包]"),
        "folder" => Some("[云文件夹]"),
        "system" => Some("[系统消息]"),
        _ => None,
    }
}

pub(crate) fn is_thread_only_message(msg: &Value) -> bool {
    if let Some(explicit) = msg.get("threadOnly").and_then(Value::as_bool) {
        return explicit;
    }
    let tid = msg
        .get("threadId")
        .and_then(Value::as_str)
        .unwrap_or("");
    let rid = msg.get("rootId").and_then(Value::as_str).unwrap_or("");
    let mid = msg
        .get("messageId")
        .and_then(Value::as_str)
        .unwrap_or("");
    !tid.is_empty() && !rid.is_empty() && rid != mid
}

pub(crate) fn format_im_message_preview(msg: &Value) -> String {
    let status = msg.get("status").and_then(Value::as_str).unwrap_or("");
    let kind = msg.get("kind").and_then(Value::as_str).unwrap_or("");
    if status == "recalled" || kind == "recalled" {
        return "消息已撤回".to_string();
    }
    let text = msg.get("text").and_then(Value::as_str).unwrap_or("");
    let normalized = collapse_whitespace(&clean_lark_html_text(text));
    let mut preview = take_chars(&normalized, MAX_CONVERSATION_PREVIEW_LENGTH);
    if preview.is_empty() {
        if kind == "file" {
            let file_name = msg
                .get("attachments")
                .and_then(Value::as_array)
                .and_then(|a| a.first())
                .and_then(|att| att.get("name"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            preview = match file_name {
                Some(nm) => take_chars(&format!("[文件] {nm}"), MAX_CONVERSATION_PREVIEW_LENGTH),
                None => "[文件]".to_string(),
            };
        } else if kind == "audio"
            && let Some(tr) = msg
                .get("transcription")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        {
            preview = take_chars(&format!("[语音] {tr}"), MAX_CONVERSATION_PREVIEW_LENGTH);
        } else if let Some(call_status) = msg
            .pointer("/meta/call/status")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            preview = take_chars(call_status, MAX_CONVERSATION_PREVIEW_LENGTH);
        } else {
            preview = message_kind_preview_label(kind)
                .unwrap_or("")
                .to_string();
        }
    }
    if !preview.is_empty() && is_thread_only_message(msg) && !preview.starts_with("[话题]") {
        return take_chars(&format!("[话题] {preview}"), MAX_CONVERSATION_PREVIEW_LENGTH);
    }
    preview
}

fn compare_messages_latest_first(a: &Value, b: &Value) -> Ordering {
    let ca = a.get("createdAt").and_then(Value::as_i64).unwrap_or(0);
    let cb = b.get("createdAt").and_then(Value::as_i64).unwrap_or(0);
    if ca != cb {
        return cb.cmp(&ca);
    }
    let sa = a.get("seq").and_then(Value::as_i64).unwrap_or(0);
    let sb = b.get("seq").and_then(Value::as_i64).unwrap_or(0);
    if sa != sb {
        return sb.cmp(&sa);
    }
    let ma = a
        .get("messageId")
        .and_then(Value::as_str)
        .unwrap_or("");
    let mb = b
        .get("messageId")
        .and_then(Value::as_str)
        .unwrap_or("");
    mb.cmp(ma)
}

pub(crate) fn derive_conversation_preview(messages: &[Value]) -> Option<Value> {
    if messages.is_empty() {
        return None;
    }
    let mut latest = &messages[0];
    for candidate in &messages[1..] {
        if compare_messages_latest_first(candidate, latest) == Ordering::Less {
            latest = candidate;
        }
    }
    let preview = format_im_message_preview(latest);
    if preview.is_empty() {
        return None;
    }
    let created_at = latest.get("createdAt").and_then(Value::as_i64).unwrap_or(0);
    let sender_name = latest
        .get("senderName")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let mut out = Map::new();
    out.insert("lastMessagePreview".to_string(), json!(preview));
    out.insert("lastMessageAt".to_string(), json!(created_at));
    if let Some(sn) = sender_name {
        out.insert("lastSenderName".to_string(), json!(sn));
    }
    Some(Value::Object(out))
}

#[derive(Clone)]
struct PreviewValue {
    last_message_preview: String,
    last_message_at: i64,
    last_sender_name: Option<String>,
}

impl PreviewValue {
    fn from_value(v: &Value) -> Option<Self> {
        let preview = v
            .get("lastMessagePreview")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("")
            .to_string();
        let at = v
            .get("lastMessageAt")
            .and_then(Value::as_i64)
            .unwrap_or(0);
        if preview.is_empty() && at <= 0 {
            return None;
        }
        let sender = opt_str(v, "lastSenderName").map(ToString::to_string);
        Some(Self {
            last_message_preview: preview,
            last_message_at: at,
            last_sender_name: sender,
        })
    }

    fn to_json(&self) -> Value {
        let mut out = Map::new();
        out.insert(
            "lastMessagePreview".to_string(),
            json!(self.last_message_preview),
        );
        out.insert("lastMessageAt".to_string(), json!(self.last_message_at));
        if let Some(ref sn) = self.last_sender_name {
            out.insert("lastSenderName".to_string(), json!(sn));
        }
        Value::Object(out)
    }
}

fn pick_newest_preview(candidates: &[Option<&Value>]) -> Option<PreviewValue> {
    let mut best: Option<PreviewValue> = None;
    for cand_opt in candidates {
        let Some(cand_val) = cand_opt else {
            continue;
        };
        let Some(cand) = PreviewValue::from_value(cand_val) else {
            continue;
        };
        let Some(ref cur) = best else {
            best = Some(cand);
            continue;
        };
        if cand.last_message_at > cur.last_message_at {
            best = Some(cand);
        } else if cand.last_message_at == cur.last_message_at
            && (!cand.last_message_preview.is_empty() || cur.last_message_preview.is_empty())
        {
            let is_new_placeholder = cand.last_message_preview == "[卡片消息]";
            let is_best_rich =
                !cur.last_message_preview.is_empty() && cur.last_message_preview != "[卡片消息]";
            if is_new_placeholder && is_best_rich {
                continue;
            }
            let resolved_sender = cand.last_sender_name.clone().or_else(|| {
                if cand.last_message_preview == cur.last_message_preview {
                    cur.last_sender_name.clone()
                } else {
                    None
                }
            });
            best = Some(PreviewValue {
                last_message_preview: cand.last_message_preview,
                last_message_at: cand.last_message_at,
                last_sender_name: resolved_sender,
            });
        }
    }
    best
}

fn apply_conversation_preview(
    conv: &Value,
    preview_opt: Option<&Value>,
    force: bool,
) -> Value {
    let Some(preview_val) = preview_opt else {
        return conv.clone();
    };
    let preview_text = preview_val
        .get("lastMessagePreview")
        .and_then(Value::as_str)
        .unwrap_or("");
    let preview_at = preview_val
        .get("lastMessageAt")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let preview_sender = preview_val
        .get("lastSenderName")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());

    let current_at = conv
        .get("lastMessageAt")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    if !force && current_at > 0 && preview_at < current_at {
        return conv.clone();
    }
    let current_preview = conv
        .get("lastMessagePreview")
        .and_then(Value::as_str);
    let current_sender = conv.get("lastSenderName").and_then(Value::as_str);
    if current_preview == Some(preview_text)
        && conv.get("lastMessageAt").and_then(Value::as_i64) == Some(preview_at)
        && current_sender == preview_sender
    {
        return conv.clone();
    }
    let mut obj = conv.as_object().cloned().unwrap_or_default();
    obj.remove("lastSenderName");
    obj.insert("lastMessagePreview".to_string(), json!(preview_text));
    obj.insert("lastMessageAt".to_string(), json!(preview_at));
    if let Some(sn) = preview_sender {
        obj.insert("lastSenderName".to_string(), json!(sn));
    }
    Value::Object(obj)
}

fn sort_lark_conversations(list: &mut [Value]) {
    list.sort_by(|a, b| {
        let pa = i64::from(a.get("pinned").and_then(Value::as_bool).unwrap_or(false));
        let pb = i64::from(b.get("pinned").and_then(Value::as_bool).unwrap_or(false));
        let pin_cmp = pb.cmp(&pa);
        if pin_cmp != Ordering::Equal {
            return pin_cmp;
        }
        let ta = a.get("lastMessageAt").and_then(Value::as_i64).unwrap_or(0);
        let tb = b.get("lastMessageAt").and_then(Value::as_i64).unwrap_or(0);
        tb.cmp(&ta)
    });
}

fn hydrate_preview_message(msg: &mut Value, profiles: &LarkProfileService, db_path: &str) {
    let sender_id = msg.get("senderId").and_then(Value::as_str);
    let current_name = msg.get("senderName").and_then(Value::as_str);
    let mine = msg.get("mine").and_then(Value::as_bool).unwrap_or(false);
    let open_bot_id = msg.get("openBotId").and_then(Value::as_str);
    let next_sender = profiles.resolve_cached_sender_name(
        db_path,
        sender_id,
        current_name,
        mine,
        open_bot_id,
    );
    let kind = msg.get("kind").and_then(Value::as_str).unwrap_or("");
    let next_text = msg.get("text").and_then(Value::as_str).map(|t| {
        let cleaned = clean_lark_html_text(t);
        if kind == "system" {
            profiles.replace_open_ids_in_text(db_path, &cleaned)
        } else {
            cleaned
        }
    });
    if let Some(obj) = msg.as_object_mut() {
        if let Some(sn) = next_sender
            && !sn.is_empty()
        {
            obj.insert("senderName".to_string(), json!(sn));
        }
        if let Some(txt) = next_text {
            obj.insert("text".to_string(), json!(txt));
        }
    }
}

fn load_latest_cached_previews(
    cache: &LarkCacheService,
    profiles: &LarkProfileService,
    db_path: &str,
    conversation_id: Option<&str>,
) -> Result<HashMap<String, Value>, String> {
    let rows = cache.list_latest_message_previews(db_path, conversation_id)?;
    let mut grouped: HashMap<String, Vec<Value>> = HashMap::new();
    for (cid, payload_json) in rows {
        if cid.is_empty() || payload_json.is_empty() {
            continue;
        }
        if let Ok(mut parsed) = serde_json::from_str::<Value>(&payload_json) {
            hydrate_preview_message(&mut parsed, profiles, db_path);
            grouped.entry(cid).or_default().push(parsed);
        }
    }
    let mut previews = HashMap::new();
    for (cid, msgs) in grouped {
        if let Some(p) = derive_conversation_preview(&msgs) {
            previews.insert(cid, p);
        }
    }
    Ok(previews)
}

fn hydrate_cached_conversation(
    conv: &Value,
    latest_preview: Option<&Value>,
    profiles: &LarkProfileService,
    db_path: &str,
) -> (Value, bool) {
    let orig_last_sender = conv.get("lastSenderName").and_then(Value::as_str);
    let resolved_last_sender = orig_last_sender.and_then(|s| {
        profiles.resolve_cached_sender_name(db_path, None, Some(s), false, None)
    });
    let orig_title = conv.get("title").and_then(Value::as_str);
    let resolved_title = orig_title.map(|t| {
        if is_raw_im_identifier(t) {
            profiles
                .lookup_user_name(db_path, t.trim())
                .unwrap_or_else(|| t.to_string())
        } else {
            t.to_string()
        }
    });
    let orig_preview = conv.get("lastMessagePreview").and_then(Value::as_str);
    let resolved_preview_text =
        orig_preview.map(|p| collapse_whitespace(&clean_lark_html_text(p)));

    let conv_type = conv.get("type").and_then(Value::as_str).unwrap_or("");
    let peer_id = opt_str(conv, "p2pTargetId").unwrap_or("");
    let orig_target_kind = conv.get("p2pTargetKind").and_then(Value::as_str);
    let resolved_target_kind = if conv_type == "p2p" && !peer_id.is_empty() {
        let cached_kind = profiles.lookup_user_kind(db_path, peer_id);
        infer_p2p_target_kind(orig_target_kind, cached_kind.as_deref())
            .or(orig_target_kind)
            .map(ToString::to_string)
    } else {
        orig_target_kind.map(ToString::to_string)
    };

    let orig_avatar = opt_str(conv, "avatarUrl").map(ToString::to_string);
    let resolved_avatar = orig_avatar.clone().or_else(|| {
        if conv_type == "p2p" && !peer_id.is_empty() {
            profiles
                .lookup_user_avatar(db_path, peer_id)
                .or_else(|| {
                    if peer_id.starts_with("cli_") {
                        profiles.lookup_tenant_app_avatar_by_id(db_path, peer_id)
                    } else {
                        None
                    }
                })
        } else {
            None
        }
    }).or_else(|| {
        if conv_type == "p2p"
            && matches!(resolved_target_kind.as_deref(), Some("bot" | "agent"))
            && let Some(ref rt) = resolved_title
        {
            profiles.lookup_unique_tenant_app_avatar_by_name(db_path, rt)
        } else {
            None
        }
    });

    let base_changed = resolved_last_sender.as_deref() != orig_last_sender
        || resolved_title.as_deref() != orig_title
        || resolved_preview_text.as_deref() != orig_preview
        || resolved_avatar != orig_avatar
        || resolved_target_kind.as_deref() != orig_target_kind;

    let base = if base_changed {
        let mut obj = conv.as_object().cloned().unwrap_or_default();
        if let Some(rt) = resolved_title {
            obj.insert("title".to_string(), json!(rt));
        }
        if let Some(av) = resolved_avatar {
            obj.insert("avatarUrl".to_string(), json!(av));
        }
        if let Some(tk) = resolved_target_kind {
            obj.insert("p2pTargetKind".to_string(), json!(tk));
        }
        if let Some(pt) = resolved_preview_text {
            obj.insert("lastMessagePreview".to_string(), json!(pt));
        }
        if let Some(ls) = resolved_last_sender
            && !ls.is_empty()
        {
            obj.insert("lastSenderName".to_string(), json!(ls));
        }
        Value::Object(obj)
    } else {
        conv.clone()
    };

    let next = apply_conversation_preview(&base, latest_preview, false);
    let changed = next != *conv;
    (next, changed)
}

fn parse_optional_count(raw: Option<&Value>) -> Option<i64> {
    let val = raw?;
    if let Some(n) = val.as_i64() {
        return Some(n);
    }
    if let Some(f) = val.as_f64()
        && f.is_finite()
    {
        return Some(f as i64);
    }
    if let Some(s) = val.as_str().map(str::trim).filter(|s| !s.is_empty())
        && let Ok(n) = s.parse::<f64>()
        && n.is_finite()
    {
        return Some(n as i64);
    }
    None
}

fn merge_chat_entries(items: &mut Vec<Value>, discovered: &[Value]) -> HashSet<String> {
    let mut seen = HashSet::new();
    for item in items.iter() {
        if let Some(cid) = opt_str(item, "chat_id") {
            seen.insert(cid.to_string());
        }
    }
    for entry in discovered {
        let Some(cid) = opt_str(entry, "chat_id") else {
            continue;
        };
        if seen.insert(cid.to_string()) {
            items.push(entry.clone());
        } else if let Some(discovered_peer) = opt_str(entry, "p2p_target_id")
            && let Some(existing) = items
                .iter_mut()
                .find(|c| opt_str(c, "chat_id") == Some(cid))
            && opt_str(existing, "p2p_target_id").is_none()
            && let Some(obj) = existing.as_object_mut()
        {
            obj.insert("p2p_target_id".to_string(), json!(discovered_peer));
        }
    }
    seen
}

fn conversation_upsert_row(conv: &Value, updated_at: i64) -> Option<CachedConversationUpsert> {
    let cid = opt_str(conv, "conversationId")?.to_string();
    let conv_type = conv
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("group")
        .to_string();
    let title = conv
        .get("title")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let avatar_url = conv
        .get("avatarUrl")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let bound = conv
        .get("boundProjectDirectory")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let payload_json = serde_json::to_string(conv).ok()?;
    Some(CachedConversationUpsert {
        conversation_id: cid,
        conv_type,
        title,
        avatar_url,
        bound_project_directory: bound,
        payload_json,
        updated_at,
    })
}

fn touch_conversation(
    cache: &LarkCacheService,
    db_path: &str,
    conv_id: &str,
    info: &TouchInfo<'_>,
) -> Result<(Value, bool), String> {
    let existing = cache
        .get_conversation_payload(db_path, conv_id)?
        .and_then(|raw| serde_json::from_str::<Value>(&raw).ok());
    let chat_mode = info
        .chat_mode
        .or_else(|| existing.as_ref().and_then(|e| opt_str(e, "chatMode")))
        .unwrap_or("group");
    let conv_type = if chat_mode == "p2p" { "p2p" } else { "group" };
    let existing_title = existing
        .as_ref()
        .and_then(|e| opt_str(e, "title"))
        .unwrap_or(conv_id);
    let next_title = info
        .title
        .filter(|s| !s.is_empty())
        .unwrap_or(existing_title);

    let mut base_obj = existing
        .as_ref()
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_else(|| {
            let mut m = Map::new();
            m.insert("channel".to_string(), json!("lark"));
            m.insert("conversationId".to_string(), json!(conv_id));
            m.insert("unreadCount".to_string(), json!(0));
            m
        });
    base_obj.insert("chatMode".to_string(), json!(chat_mode));
    base_obj.insert("type".to_string(), json!(conv_type));
    base_obj.insert("title".to_string(), json!(next_title));
    if let Some(av) = info.avatar_url.filter(|s| !s.is_empty()) {
        base_obj.insert("avatarUrl".to_string(), json!(av));
    }
    let conv = apply_conversation_preview(
        &Value::Object(base_obj),
        info.preview,
        info.force_preview,
    );

    let changed = match existing.as_ref() {
        None => true,
        Some(prev) => {
            prev.get("title").and_then(Value::as_str) != conv.get("title").and_then(Value::as_str)
                || prev.get("chatMode").and_then(Value::as_str)
                    != conv.get("chatMode").and_then(Value::as_str)
                || prev.get("type").and_then(Value::as_str)
                    != conv.get("type").and_then(Value::as_str)
                || prev.get("avatarUrl").and_then(Value::as_str).unwrap_or("")
                    != conv.get("avatarUrl").and_then(Value::as_str).unwrap_or("")
                || prev
                    .get("lastMessagePreview")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    != conv
                        .get("lastMessagePreview")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                || prev.get("lastMessageAt").and_then(Value::as_i64).unwrap_or(0)
                    != conv.get("lastMessageAt").and_then(Value::as_i64).unwrap_or(0)
                || prev
                    .get("lastSenderName")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    != conv
                        .get("lastSenderName")
                        .and_then(Value::as_str)
                        .unwrap_or("")
        }
    };

    if changed && let Some(row) = conversation_upsert_row(&conv, now_ms()) {
        cache.upsert_conversations_batch(db_path, &[row])?;
    }
    Ok((conv, changed))
}

pub(crate) struct TouchInfo<'a> {
    pub title: Option<&'a str>,
    pub chat_mode: Option<&'a str>,
    pub avatar_url: Option<&'a str>,
    pub preview: Option<&'a Value>,
    pub force_preview: bool,
}

pub(crate) fn sync_preview_from_cache(
    cache: &LarkCacheService,
    profiles: &LarkProfileService,
    db_path: &str,
    conv_id: &str,
    info: &TouchInfo<'_>,
) -> Result<(Option<Value>, bool), String> {
    let preview_map = load_latest_cached_previews(cache, profiles, db_path, Some(conv_id))?;
    let preview = preview_map.get(conv_id);
    if preview.is_none()
        && info.title.is_none()
        && info.chat_mode.is_none()
        && info.avatar_url.is_none()
    {
        return Ok((None, false));
    }
    let touch_arg = TouchInfo {
        title: info.title,
        chat_mode: info.chat_mode,
        avatar_url: info.avatar_url,
        preview,
        force_preview: info.force_preview,
    };
    let (conv, changed) = touch_conversation(cache, db_path, conv_id, &touch_arg)?;
    Ok((Some(conv), changed))
}

pub async fn handle_action(
    http: &Client,
    cache: &LarkCacheService,
    auth: &LarkAuthBridgeService,
    profiles: &LarkProfileService,
    action: &str,
    payload: &Value,
) -> Result<Value, String> {
    let db_path = req_str(payload, "dbPath")?;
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

    match action {
        "conversations.setMuted" => {
            let conv_id = req_str(payload, "conversationId")?;
            let muted = payload
                .get("muted")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let creds = load_credentials(file_path);
            let connected = creds
                .get("connected")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let auth_mode = opt_str(&creds, "authMode").unwrap_or("bot");
            let sync = SyncAccumulator::default();
            let mut synced_to_remote = false;
            if connected
                && auth_mode == "user"
                && let Ok(token_res) = auth
                    .ensure_access_token_json(http, file_path, api_origin, accounts_origin)
                    .await
            {
                let token = token_res
                    .get("token")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                if let Ok(res) = handle_openapi_action(
                    http,
                    "chats.mute.set",
                    &json!({
                        "apiOrigin": api_origin,
                        "accessToken": token,
                        "conversationId": conv_id,
                        "muted": muted,
                    }),
                )
                .await
                {
                    synced_to_remote = res
                        .get("syncedToRemote")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                }
            }
            if let Some(raw) = cache.get_conversation_payload(db_path, conv_id)?
                && let Ok(mut parsed) = serde_json::from_str::<Value>(&raw)
                && let Some(obj) = parsed.as_object_mut()
            {
                obj.insert("muted".to_string(), json!(muted));
                if let Ok(encoded) = serde_json::to_string(&parsed) {
                    let _ = cache.update_conversation_payloads(
                        db_path,
                        &[(conv_id.to_string(), None, encoded, now_ms())],
                    );
                }
            }
            let mut out = Map::new();
            out.insert("muted".to_string(), json!(muted));
            out.insert("syncedToRemote".to_string(), json!(synced_to_remote));
            sync.merge_into(&mut out);
            Ok(Value::Object(out))
        }
        "conversations.setPinned" => {
            let conv_id = req_str(payload, "conversationId")?;
            let pinned = payload
                .get("pinned")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let creds = load_credentials(file_path);
            let connected = creds
                .get("connected")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let auth_mode = opt_str(&creds, "authMode").unwrap_or("bot");
            let mut synced_to_remote = false;
            if connected
                && auth_mode == "user"
                && let Ok(token_res) = auth
                    .ensure_access_token_json(http, file_path, api_origin, accounts_origin)
                    .await
            {
                let token = token_res
                    .get("token")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                if let Ok(res) = handle_openapi_action(
                    http,
                    "chats.pin.set",
                    &json!({
                        "apiOrigin": api_origin,
                        "accessToken": token,
                        "conversationId": conv_id,
                        "pinned": pinned,
                    }),
                )
                .await
                {
                    synced_to_remote = res
                        .get("syncedToRemote")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                }
            }
            let mut updated_conv: Option<Value> = None;
            if let Some(raw) = cache.get_conversation_payload(db_path, conv_id)?
                && let Ok(mut parsed) = serde_json::from_str::<Value>(&raw)
                && let Some(obj) = parsed.as_object_mut()
            {
                obj.insert("pinned".to_string(), json!(pinned));
                if let Ok(encoded) = serde_json::to_string(&parsed) {
                    let _ = cache.update_conversation_payloads(
                        db_path,
                        &[(conv_id.to_string(), None, encoded, now_ms())],
                    );
                    updated_conv = Some(parsed);
                }
            }
            Ok(json!({
                "pinned": pinned,
                "syncedToRemote": synced_to_remote,
                "updatedConversation": updated_conv,
            }))
        }
        "conversations.touch" => {
            let conv_id = req_str(payload, "conversationId")?;
            let info = TouchInfo {
                title: opt_str(payload, "title"),
                chat_mode: opt_str(payload, "chatMode"),
                avatar_url: opt_str(payload, "avatarUrl"),
                preview: payload.get("preview").filter(|v| v.is_object()),
                force_preview: payload
                    .get("forcePreview")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
            };
            let (conv, changed) = touch_conversation(cache, db_path, conv_id, &info)?;
            Ok(json!({ "conv": conv, "changed": changed }))
        }
        "conversations.syncPreviewFromCache" => {
            profiles.ensure_hydrated(cache, db_path)?;
            let conv_id = req_str(payload, "conversationId")?;
            let info = TouchInfo {
                title: opt_str(payload, "title"),
                chat_mode: opt_str(payload, "chatMode"),
                avatar_url: opt_str(payload, "avatarUrl"),
                preview: None,
                force_preview: payload
                    .get("force")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
            };
            let (conv, changed) =
                sync_preview_from_cache(cache, profiles, db_path, conv_id, &info)?;
            Ok(json!({ "conv": conv, "changed": changed }))
        }
        "conversations.hydrateCachedList" => {
            let creds = load_credentials(file_path);
            let connected = creds
                .get("connected")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if !connected {
                return Ok(json!({ "conversations": [] }));
            }
            profiles.ensure_hydrated(cache, db_path)?;
            let conv_rows = cache.list_all_conversation_rows(db_path)?;
            let cached_previews = load_latest_cached_previews(cache, profiles, db_path, None)?;
            let mut items: Vec<Value> = Vec::new();
            for row in conv_rows {
                if row.payload_json.is_empty() {
                    continue;
                }
                if let Ok(parsed) = serde_json::from_str::<Value>(&row.payload_json) {
                    let (hydrated, _) = hydrate_cached_conversation(
                        &parsed,
                        cached_previews.get(&row.conversation_id),
                        profiles,
                        db_path,
                    );
                    items.push(hydrated);
                }
            }
            sort_lark_conversations(&mut items);
            Ok(json!({ "conversations": items }))
        }
        "conversations.recallMessage" => {
            profiles.ensure_hydrated(cache, db_path)?;
            let conv_id = req_str(payload, "conversationId")?;
            let message_id = req_str(payload, "messageId")?;
            let token_res = auth
                .ensure_access_token_json(http, file_path, api_origin, accounts_origin)
                .await?;
            let token = token_res
                .get("token")
                .and_then(Value::as_str)
                .unwrap_or("");
            handle_openapi_action(
                http,
                "messages.recall",
                &json!({
                    "apiOrigin": api_origin,
                    "accessToken": token,
                    "messageId": message_id,
                }),
            )
            .await?;
            mark_cached_message_recalled(cache, profiles, db_path, conv_id, message_id, false)
        }
        "conversations.applyWsRecalled" => {
            profiles.ensure_hydrated(cache, db_path)?;
            let conv_id = req_str(payload, "conversationId")?;
            let message_id = req_str(payload, "messageId")?;
            mark_cached_message_recalled(cache, profiles, db_path, conv_id, message_id, true)
        }
        "conversations.finalizeList" => {
            let rctx = ProfileRuntimeCtx {
                http,
                cache,
                auth,
                db_path,
                file_path,
                api_origin,
                accounts_origin,
                self_open_id,
            };
            finalize_conversation_list(&rctx, profiles, payload).await
        }
        other => Err(format!("unknown lark conversations action: {other}")),
    }
}

fn mark_cached_message_recalled(
    cache: &LarkCacheService,
    profiles: &LarkProfileService,
    db_path: &str,
    conv_id: &str,
    message_id: &str,
    skip_if_already_recalled: bool,
) -> Result<Value, String> {
    let Some(raw) = cache.get_message_payload_in_conv(db_path, conv_id, message_id)? else {
        return Ok(json!({ "recalledMessage": null, "updatedConversation": null }));
    };
    let Ok(mut msg) = serde_json::from_str::<Value>(&raw) else {
        return Ok(json!({ "recalledMessage": null, "updatedConversation": null }));
    };
    if skip_if_already_recalled
        && msg.get("status").and_then(Value::as_str) == Some("recalled")
    {
        return Ok(json!({ "recalledMessage": null, "updatedConversation": null }));
    }
    if let Some(obj) = msg.as_object_mut() {
        obj.insert("kind".to_string(), json!("recalled"));
        obj.insert("status".to_string(), json!("recalled"));
        obj.insert("text".to_string(), json!("消息已撤回"));
    }
    let created_at = msg.get("createdAt").and_then(Value::as_i64).unwrap_or(0);
    let seq = msg.get("seq").and_then(Value::as_i64).unwrap_or(0);
    let encoded = serde_json::to_string(&msg).map_err(|e| e.to_string())?;
    cache.upsert_messages_batch(
        db_path,
        &[(
            message_id.to_string(),
            conv_id.to_string(),
            created_at,
            seq,
            encoded,
        )],
        false,
    )?;
    let (updated_conv, changed) = sync_preview_from_cache(
        cache,
        profiles,
        db_path,
        conv_id,
        &TouchInfo {
            title: None,
            chat_mode: None,
            avatar_url: None,
            preview: None,
            force_preview: true,
        },
    )?;
    Ok(json!({
        "recalledMessage": msg,
        "updatedConversation": if changed { updated_conv } else { None },
    }))
}

async fn finalize_conversation_list(
    rctx: &ProfileRuntimeCtx<'_>,
    profiles: &LarkProfileService,
    payload: &Value,
) -> Result<Value, String> {
    profiles.ensure_hydrated(rctx.cache, rctx.db_path)?;
    let creds = load_credentials(rctx.file_path);
    let auth_mode = opt_str(&creds, "authMode")
        .unwrap_or("bot")
        .to_string();

    let mut sync = SyncAccumulator::default();
    profiles
        .ensure_tenant_app_catalog_in_place(rctx, &mut sync)
        .await;

    let mut items = payload
        .get("items")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let discovered = payload
        .get("discoveredChats")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let recent_meta_obj = payload
        .get("recentMeta")
        .and_then(Value::as_object);
    let seen_chat_ids = merge_chat_entries(&mut items, discovered);

    let mut peer_ids: Vec<String> = Vec::new();
    let mut peer_profiles: Vec<ProfileEntryInput> = Vec::new();
    let mut p2p_app_ids: Vec<String> = Vec::new();
    let mut p2p_bot_names: Vec<String> = Vec::new();

    for item in &items {
        let is_p2p = item
            .get("chat_mode")
            .and_then(Value::as_str)
            .is_some_and(|m| m.eq_ignore_ascii_case("p2p"));
        if !is_p2p {
            continue;
        }
        let pid = opt_str(item, "p2p_target_id")
            .or_else(|| opt_str(item, "owner_id"))
            .unwrap_or("");
        if !pid.is_empty() {
            peer_ids.push(pid.to_string());
        }
        let raw_t = item
            .get("p2p_target_type")
            .and_then(Value::as_str)
            .map(|s| s.trim().to_ascii_lowercase());
        let p_kind = match raw_t.as_deref() {
            Some("agent") => Some("agent"),
            Some("bot") => Some("bot"),
            Some("user") => Some("user"),
            _ => None,
        };
        if !pid.is_empty()
            && let Some(k) = p_kind
        {
            peer_profiles.push(ProfileEntryInput {
                user_id: pid.to_string(),
                name: opt_str(item, "name").map(ToString::to_string),
                avatar_url: None,
                kind: Some(k.to_string()),
                open_bot_id: None,
            });
        }
    }

    if !peer_ids.is_empty() {
        profiles
            .resolve_user_names_in_place(rctx, &peer_ids, &mut sync)
            .await?;
    }
    if !peer_profiles.is_empty() {
        profiles.remember_profiles_in_place(rctx.cache, rctx.db_path, &peer_profiles, &mut sync)?;
    }

    profiles
        .ensure_tenant_app_catalog_in_place(rctx, &mut sync)
        .await;

    for item in &items {
        let is_p2p = item
            .get("chat_mode")
            .and_then(Value::as_str)
            .is_some_and(|m| m.eq_ignore_ascii_case("p2p"));
        if !is_p2p {
            continue;
        }
        let pid = opt_str(item, "p2p_target_id")
            .or_else(|| opt_str(item, "owner_id"))
            .unwrap_or("");
        let cached_kind = if pid.is_empty() {
            None
        } else {
            profiles.lookup_user_kind(rctx.db_path, pid)
        };
        let kind = infer_p2p_target_kind(
            item.get("p2p_target_type").and_then(Value::as_str),
            cached_kind.as_deref(),
        );
        if pid.starts_with("cli_") {
            p2p_app_ids.push(pid.to_string());
        }
        if matches!(kind, Some("bot" | "agent")) {
            let bot_name = opt_str(item, "name")
                .map(ToString::to_string)
                .or_else(|| {
                    item.pointer("/i18n_names/zh_cn")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(ToString::to_string)
                })
                .or_else(|| {
                    if pid.is_empty() {
                        None
                    } else {
                        profiles.lookup_user_name(rctx.db_path, pid)
                    }
                });
            if let Some(bn) = bot_name {
                p2p_bot_names.push(bn);
            }
        }
    }
    if !p2p_app_ids.is_empty() || !p2p_bot_names.is_empty() {
        let _ = profiles
            .resolve_bot_profiles_in_place(rctx, &p2p_app_ids, &p2p_bot_names, &mut sync)
            .await;
    }

    let binding_rows = rctx.cache.list_all_conversation_rows(rctx.db_path)?;
    struct SavedBinding {
        project: Option<String>,
        cursor: i64,
        cached: Option<Value>,
    }
    let mut bindings: HashMap<String, SavedBinding> = HashMap::new();
    let mut binding_order: Vec<String> = Vec::new();
    for row in binding_rows {
        let cached = if row.payload_json.is_empty() {
            None
        } else {
            serde_json::from_str::<Value>(&row.payload_json).ok()
        };
        if !bindings.contains_key(&row.conversation_id) {
            binding_order.push(row.conversation_id.clone());
        }
        bindings.insert(
            row.conversation_id,
            SavedBinding {
                project: (!row.bound_project_directory.is_empty())
                    .then_some(row.bound_project_directory),
                cursor: row.sync_cursor,
                cached,
            },
        );
    }

    let cached_msg_previews =
        load_latest_cached_previews(rctx.cache, profiles, rctx.db_path, None)?;

    let mut mute_target_ids: Vec<String> = Vec::new();
    let mut mute_seen: HashSet<String> = HashSet::new();
    for item in &items {
        if let Some(cid) = opt_str(item, "chat_id")
            && mute_seen.insert(cid.to_string())
        {
            mute_target_ids.push(cid.to_string());
        }
    }
    if auth_mode == "user" {
        for cid in &binding_order {
            if !seen_chat_ids.contains(cid)
                && bindings.get(cid).is_some_and(|b| {
                    b.cached
                        .as_ref()
                        .and_then(|c| c.get("type").and_then(Value::as_str))
                        == Some("p2p")
                })
                && mute_seen.insert(cid.clone())
            {
                mute_target_ids.push(cid.clone());
            }
        }
    }

    let (remote_mute_map, pinned_chat_ids) = if auth_mode == "user"
        && let Ok(token_res) = rctx
            .auth
            .ensure_access_token_json(
                rctx.http,
                rctx.file_path,
                rctx.api_origin,
                rctx.accounts_origin,
            )
            .await
    {
        let token = token_res
            .get("token")
            .and_then(Value::as_str)
            .unwrap_or("");
        let mute_fut = async {
            let mut map = HashMap::new();
            if mute_target_ids.is_empty() {
                return map;
            }
            if let Ok(res) = handle_openapi_action(
                rctx.http,
                "chats.mute.batchQuery",
                &json!({
                    "apiOrigin": rctx.api_origin,
                    "accessToken": token,
                    "chatIds": mute_target_ids,
                }),
            )
            .await
                && let Some(obj) = res.get("muteMap").and_then(Value::as_object)
            {
                for (cid, v) in obj {
                    if let Some(b) = v.as_bool() {
                        map.insert(cid.clone(), b);
                    }
                }
            }
            map
        };
        let pin_fut = async {
            let Ok(res) = handle_openapi_action(
                rctx.http,
                "chats.pin.list",
                &json!({
                    "apiOrigin": rctx.api_origin,
                    "accessToken": token,
                }),
            )
            .await
            else {
                return None;
            };
            if !res.get("ok").and_then(Value::as_bool).unwrap_or(false) {
                return None;
            }
            let set: HashSet<String> = res
                .get("pinnedChatIds")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(ToString::to_string))
                        .collect()
                })
                .unwrap_or_default();
            Some(set)
        };
        tokio::join!(mute_fut, pin_fut)
    } else {
        (HashMap::new(), None)
    };

    let now = now_ms();
    let mut upsert_rows: Vec<CachedConversationUpsert> = Vec::new();
    let mut fresh: Vec<Value> = Vec::new();

    for item in &items {
        let Some(chat_id) = item.get("chat_id").and_then(Value::as_str) else {
            continue;
        };
        let saved = bindings.get(chat_id);
        let saved_cached = saved.and_then(|s| s.cached.as_ref());
        let extra = recent_meta_obj.and_then(|m| m.get(chat_id));

        let mode_raw = item
            .get("chat_mode")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_ascii_lowercase();
        let group_msg_type = item
            .get("group_message_type")
            .and_then(Value::as_str)
            .unwrap_or("");
        let chat_mode = if mode_raw == "p2p" || mode_raw == "single" {
            "p2p"
        } else if mode_raw == "topic" || group_msg_type == "thread" {
            "topic"
        } else {
            "group"
        };
        let conv_type = if chat_mode == "p2p" { "p2p" } else { "group" };
        let peer_id = if chat_mode == "p2p" {
            item.get("p2p_target_id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    item.get("owner_id")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                })
                .or_else(|| {
                    saved_cached
                        .and_then(|c| c.get("p2pTargetId").and_then(Value::as_str))
                        .filter(|s| !s.is_empty())
                })
                .unwrap_or("")
        } else {
            ""
        };
        let extra_peer_name = extra
            .and_then(|e| e.get("peerName").and_then(Value::as_str))
            .filter(|s| !s.is_empty());
        let peer_name = if !peer_id.is_empty() {
            profiles
                .lookup_user_name(rctx.db_path, peer_id)
                .or_else(|| extra_peer_name.map(ToString::to_string))
        } else {
            extra_peer_name.map(ToString::to_string)
        };
        let p2p_target_kind = if chat_mode == "p2p" {
            let cached_kind = if !peer_id.is_empty() {
                profiles.lookup_user_kind(rctx.db_path, peer_id)
            } else {
                None
            };
            infer_p2p_target_kind(
                item.get("p2p_target_type").and_then(Value::as_str),
                cached_kind.as_deref(),
            )
            .or_else(|| {
                saved_cached.and_then(|c| c.get("p2pTargetKind").and_then(Value::as_str))
            })
        } else {
            None
        };

        let title = item
            .get("name")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .or_else(|| {
                item.pointer("/i18n_names/zh_cn")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(ToString::to_string)
            })
            .or(peer_name)
            .or_else(|| {
                item.get("description")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(ToString::to_string)
            })
            .unwrap_or_else(|| chat_id.to_string());

        let peer_avatar_url = (!peer_id.is_empty())
            .then(|| profiles.lookup_user_avatar(rctx.db_path, peer_id))
            .flatten()
            .or_else(|| {
                if !peer_id.is_empty() && peer_id.starts_with("cli_") {
                    profiles.lookup_tenant_app_avatar_by_id(rctx.db_path, peer_id)
                } else {
                    None
                }
            })
            .or_else(|| {
                if chat_mode == "p2p" && matches!(p2p_target_kind, Some("bot" | "agent")) {
                    profiles.lookup_unique_tenant_app_avatar_by_name(rctx.db_path, &title)
                } else {
                    None
                }
            });

        let extra_preview = extra.and_then(|e| e.get("preview"));
        let preview = pick_newest_preview(&[
            saved_cached,
            cached_msg_previews.get(chat_id),
            extra_preview,
        ]);
        let hydrated_preview_sender = preview.as_ref().and_then(|p| {
            p.last_sender_name.as_deref().and_then(|sn| {
                profiles.resolve_cached_sender_name(rctx.db_path, None, Some(sn), false, None)
            })
        });

        let muted = remote_mute_map
            .get(chat_id)
            .copied()
            .or_else(|| saved_cached.and_then(|c| c.get("muted").and_then(Value::as_bool)));
        let pinned = if let Some(ref set) = pinned_chat_ids {
            Some(set.contains(chat_id))
        } else {
            saved_cached.and_then(|c| c.get("pinned").and_then(Value::as_bool))
        };
        let chat_tag = match item.get("chat_tag").and_then(Value::as_str) {
            Some("no_tag") => None,
            Some(tag) if !tag.is_empty() => Some(tag.to_string()),
            _ => saved_cached
                .and_then(|c| c.get("chatTag").and_then(Value::as_str))
                .filter(|s| !s.is_empty())
                .map(ToString::to_string),
        };

        let subtitle = item
            .get("description")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                saved_cached
                    .and_then(|c| c.get("subtitle").and_then(Value::as_str))
                    .filter(|s| !s.is_empty())
            });
        let avatar_url = item
            .get("avatar")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .or(peer_avatar_url)
            .or_else(|| {
                saved_cached
                    .and_then(|c| c.get("avatarUrl").and_then(Value::as_str))
                    .filter(|s| !s.is_empty())
                    .map(ToString::to_string)
            });

        let external = item
            .get("external")
            .and_then(Value::as_bool)
            .or_else(|| saved_cached.and_then(|c| c.get("external").and_then(Value::as_bool)));
        let user_count = saved_cached.and_then(|c| parse_optional_count(c.get("userCount")));
        let bot_count = saved_cached.and_then(|c| parse_optional_count(c.get("botCount")));
        let agent_count = saved_cached.and_then(|c| parse_optional_count(c.get("agentCount")));
        let participant_count =
            saved_cached.and_then(|c| parse_optional_count(c.get("participantCount")));
        let chat_status = item
            .get("chat_status")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                saved_cached
                    .and_then(|c| c.get("chatStatus").and_then(Value::as_str))
                    .filter(|s| !s.is_empty())
            });
        let owner_id = item
            .get("owner_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                saved_cached
                    .and_then(|c| c.get("ownerId").and_then(Value::as_str))
                    .filter(|s| !s.is_empty())
            });
        let restricted_mode = saved_cached
            .and_then(|c| c.get("restrictedMode").and_then(Value::as_bool));
        let pinned_msg_count =
            saved_cached.and_then(|c| parse_optional_count(c.get("pinnedMessageCount")));
        let pinned_msgs = saved_cached.and_then(|c| c.get("pinnedMessages")).cloned();

        let mut obj = Map::new();
        obj.insert("channel".to_string(), json!("lark"));
        obj.insert("conversationId".to_string(), json!(chat_id));
        obj.insert("type".to_string(), json!(conv_type));
        obj.insert("chatMode".to_string(), json!(chat_mode));
        obj.insert("title".to_string(), json!(title));
        if let Some(sub) = subtitle {
            obj.insert("subtitle".to_string(), json!(sub));
        }
        if let Some(ref av) = avatar_url {
            obj.insert("avatarUrl".to_string(), json!(av));
        }
        obj.insert(
            "unreadCount".to_string(),
            json!(
                saved_cached
                    .and_then(|c| c.get("unreadCount").and_then(Value::as_i64))
                    .unwrap_or(0)
            ),
        );
        if let Some(p) = pinned {
            obj.insert("pinned".to_string(), json!(p));
        }
        if let Some(m) = muted {
            obj.insert("muted".to_string(), json!(m));
        }
        if !peer_id.is_empty() {
            obj.insert("p2pTargetId".to_string(), json!(peer_id));
        }
        if let Some(tk) = p2p_target_kind {
            obj.insert("p2pTargetKind".to_string(), json!(tk));
        }
        if let Some(ext) = external {
            obj.insert("external".to_string(), json!(ext));
        }
        if let Some(uc) = user_count {
            obj.insert("userCount".to_string(), json!(uc));
        }
        if let Some(bc) = bot_count {
            obj.insert("botCount".to_string(), json!(bc));
        }
        if let Some(ac) = agent_count {
            obj.insert("agentCount".to_string(), json!(ac));
        }
        if let Some(pc) = participant_count {
            obj.insert("participantCount".to_string(), json!(pc));
        }
        if let Some(ref ct) = chat_tag {
            obj.insert("chatTag".to_string(), json!(ct));
        }
        if let Some(cs) = chat_status {
            obj.insert("chatStatus".to_string(), json!(cs));
        }
        if let Some(oid) = owner_id {
            obj.insert("ownerId".to_string(), json!(oid));
        }
        if let Some(rm) = restricted_mode {
            obj.insert("restrictedMode".to_string(), json!(rm));
        }
        if let Some(pmc) = pinned_msg_count {
            obj.insert("pinnedMessageCount".to_string(), json!(pmc));
        }
        if let Some(pm) = pinned_msgs {
            obj.insert("pinnedMessages".to_string(), pm);
        }
        if let Some(ref p) = preview {
            obj.insert(
                "lastMessagePreview".to_string(),
                json!(p.last_message_preview),
            );
            obj.insert("lastMessageAt".to_string(), json!(p.last_message_at));
        }
        if let Some(sn) = hydrated_preview_sender.filter(|s| !s.is_empty()) {
            obj.insert("lastSenderName".to_string(), json!(sn));
        }
        obj.insert(
            "syncCursor".to_string(),
            json!(saved.map_or(0, |s| s.cursor)),
        );
        if let Some(proj) = saved.and_then(|s| s.project.as_deref()) {
            obj.insert("boundProjectDirectory".to_string(), json!(proj));
        }

        let conv_val = Value::Object(obj);
        if let Some(row) = conversation_upsert_row(&conv_val, now) {
            upsert_rows.push(row);
        }
        fresh.push(conv_val);
    }

    if !upsert_rows.is_empty() {
        rctx.cache
            .upsert_conversations_batch(rctx.db_path, &upsert_rows)?;
    }

    if auth_mode == "user" {
        let mut payload_updates: Vec<(String, Option<String>, String, i64)> = Vec::new();
        for chat_id in &binding_order {
            if seen_chat_ids.contains(chat_id) {
                continue;
            }
            let Some(entry) = bindings.get(chat_id) else {
                continue;
            };
            let Some(ref cached_conv) = entry.cached else {
                continue;
            };
            if cached_conv.get("type").and_then(Value::as_str) != Some("p2p") {
                continue;
            }
            let (mut hydrated, mut changed) = hydrate_cached_conversation(
                cached_conv,
                cached_msg_previews.get(chat_id),
                profiles,
                rctx.db_path,
            );
            let remote_muted = remote_mute_map.get(chat_id).copied();
            let remote_pinned = pinned_chat_ids.as_ref().map(|s| s.contains(chat_id));
            let cur_muted = hydrated.get("muted").and_then(Value::as_bool);
            let cur_pinned = hydrated.get("pinned").and_then(Value::as_bool);
            if remote_muted.is_some_and(|rm| cur_muted != Some(rm))
                || remote_pinned.is_some_and(|rp| cur_pinned != Some(rp))
            {
                if let Some(obj) = hydrated.as_object_mut() {
                    if let Some(rm) = remote_muted {
                        obj.insert("muted".to_string(), json!(rm));
                    }
                    if let Some(rp) = remote_pinned {
                        obj.insert("pinned".to_string(), json!(rp));
                    }
                }
                changed = true;
            }
            if changed && let Ok(encoded) = serde_json::to_string(&hydrated) {
                let av = hydrated
                    .get("avatarUrl")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                payload_updates.push((chat_id.clone(), Some(av), encoded, now));
            }
            fresh.push(hydrated);
        }
        if !payload_updates.is_empty() {
            rctx.cache
                .update_conversation_payloads(rctx.db_path, &payload_updates)?;
        }
    }

    sort_lark_conversations(&mut fresh);
    let missing_preview_ids: Vec<String> = fresh
        .iter()
        .filter_map(|c| {
            let has_preview = c
                .get("lastMessagePreview")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.is_empty());
            if has_preview {
                None
            } else {
                opt_str(c, "conversationId").map(ToString::to_string)
            }
        })
        .collect();

    let mut out = Map::new();
    out.insert("conversations".to_string(), Value::Array(fresh));
    out.insert(
        "missingPreviewIds".to_string(),
        json!(missing_preview_ids),
    );
    sync.merge_into(&mut out);
    Ok(Value::Object(out))
}

#[allow(dead_code)]
fn _unused_preview_json(v: &Value) -> Option<Value> {
    PreviewValue::from_value(v).map(|p| p.to_json())
}
