use crate::auth_bridge::LarkAuthBridgeService;
use crate::cache::LarkCacheService;
use crate::cache_ops::{
    clean_lark_html_text, handle_thread_roots_rollup, handle_topics_summarize,
    is_lark_shared_webhook_app_id, is_raw_im_identifier,
};
use crate::conversations::{
    TouchInfo, is_thread_only_message, sync_preview_from_cache,
};
use crate::directory::handle_directory_action;
use crate::emoji::parse_standalone_emoji_message;
use crate::message_parser::{
    attachments_equal, build_quote_chain, flatten_merge_forward_tree, has_message_changed,
    normalize_lark_thread_visibility, parse_lark_interactive_card, parse_lark_message_content,
    parse_timestamp_ms, pick_raw_sender_name, preserve_richer_card, replace_mentions,
};
use crate::openapi::handle_openapi_action;
use crate::profiles::{LarkProfileService, ProfileRuntimeCtx, SyncAccumulator};
use crate::reactions::{LarkReactionService, normalize_reactions};
use reqwest::Client;
use serde_json::{Map, Value, json};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

const MAX_QUOTES_FETCH_PER_LIST: usize = 5;
const MAX_THREADS_FETCH_PER_LIST: usize = 6;
const THREAD_RECHECK_INTERVAL_MS: i64 = 30_000;
const MISSING_QUOTE_RECHECK_MS: i64 = 5 * 60_000;
const CHAT_META_RECHECK_MS: i64 = 3 * 60_000;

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

fn collapse_ws_slice(raw: &str, max_chars: usize) -> String {
    let collapsed: String = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    collapsed.chars().take(max_chars).collect()
}

fn parse_optional_count(val: Option<&Value>) -> Option<i64> {
    let val = val?;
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

#[derive(Clone, Default)]
struct ChatMetaEntry {
    name: Option<String>,
    avatar_url: Option<String>,
    description: Option<String>,
}

#[derive(Default)]
struct ProjectionDbState {
    chat_meta_loaded: bool,
    chat_meta_cache: HashMap<String, ChatMetaEntry>,
    checked_thread_at: HashMap<String, i64>,
    thread_throttle_epoch: u64,
    missing_quote_checked_at: HashMap<String, i64>,
    chat_detail_checked_at: HashMap<String, i64>,
}

#[derive(Default)]
pub struct LarkProjectionService {
    dbs: Mutex<HashMap<PathBuf, Arc<Mutex<ProjectionDbState>>>>,
}

struct HydrateCtx<'a> {
    cache: &'a LarkCacheService,
    profiles: &'a LarkProfileService,
    state_arc: &'a Arc<Mutex<ProjectionDbState>>,
    db_path: &'a str,
    self_open_id: &'a str,
    self_avatar_url: &'a str,
}

impl HydrateCtx<'_> {
    fn ensure_chat_meta_seeded(&self) {
        let already_loaded = self
            .state_arc
            .lock()
            .map(|st| st.chat_meta_loaded)
            .unwrap_or(true);
        if already_loaded {
            return;
        }
        let rows = self.cache.list_all_conversation_rows(self.db_path).unwrap_or_default();
        if let Ok(mut st) = self.state_arc.lock()
            && !st.chat_meta_loaded
        {
            for row in rows {
                if row.payload_json.is_empty() {
                    continue;
                }
                if let Ok(parsed) = serde_json::from_str::<Value>(&row.payload_json) {
                    st.chat_meta_cache.insert(
                        row.conversation_id,
                        ChatMetaEntry {
                            name: opt_str(&parsed, "title").map(ToString::to_string),
                            avatar_url: opt_str(&parsed, "avatarUrl").map(ToString::to_string),
                            description: opt_str(&parsed, "subtitle").map(ToString::to_string),
                        },
                    );
                }
            }
            st.chat_meta_loaded = true;
        }
    }

    fn get_chat_meta(&self, chat_id: &str) -> Option<ChatMetaEntry> {
        self.ensure_chat_meta_seeded();
        let st = self.state_arc.lock().ok()?;
        st.chat_meta_cache.get(chat_id).cloned()
    }

    fn resolve_sender_entity_kind(
        &self,
        sender_id: &str,
        open_bot_id: Option<&str>,
        msg_kind: Option<&str>,
        raw_sender_type: Option<&str>,
        is_agent: Option<bool>,
    ) -> String {
        if msg_kind == Some("system") {
            return "system".to_string();
        }
        let open_bot_kind =
            open_bot_id.and_then(|id| self.profiles.lookup_user_kind(self.db_path, id));
        let sender_kind = if sender_id.is_empty() {
            None
        } else {
            self.profiles.lookup_user_kind(self.db_path, sender_id)
        };
        if is_agent == Some(true)
            || open_bot_kind.as_deref() == Some("agent")
            || sender_kind.as_deref() == Some("agent")
        {
            return "agent".to_string();
        }
        if is_lark_shared_webhook_app_id(sender_id) {
            return "webhook".to_string();
        }
        let cached_kind = open_bot_kind.or(sender_kind);
        if let Some(ref k) = cached_kind
            && (k == "webhook" || k == "bot")
        {
            return k.clone();
        }
        if raw_sender_type == Some("app")
            || sender_id.starts_with("cli_")
            || open_bot_id.is_some_and(|s| !s.is_empty())
        {
            return "bot".to_string();
        }
        "user".to_string()
    }

    fn hydrate_message_names(&self, msg: Value) -> Value {
        let mut changed = false;
        let msg_obj = match msg.as_object() {
            Some(o) => o,
            None => return msg,
        };
        let sender_id = msg_obj
            .get("senderId")
            .and_then(Value::as_str)
            .unwrap_or("");
        let sender_name = msg_obj.get("senderName").and_then(Value::as_str);
        let mine = msg_obj
            .get("mine")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let orig_open_bot = msg_obj.get("openBotId").and_then(Value::as_str);

        let next_sender_name = self.profiles.resolve_cached_sender_name(
            self.db_path,
            Some(sender_id),
            sender_name,
            mine,
            orig_open_bot,
        );
        if let Some(ref ns) = next_sender_name
            && !ns.is_empty()
            && Some(ns.as_str()) != sender_name
        {
            changed = true;
        }

        let cached_open_bot = if orig_open_bot.is_none_or(str::is_empty)
            && !sender_id.is_empty()
            && !is_lark_shared_webhook_app_id(sender_id)
        {
            self.profiles.lookup_user_open_bot(self.db_path, sender_id)
        } else {
            None
        };
        let effective_open_bot: Option<String> = orig_open_bot
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .or(cached_open_bot);
        if effective_open_bot.as_deref() != orig_open_bot && effective_open_bot.is_some() {
            changed = true;
        }

        let cached_avatar = effective_open_bot
            .as_deref()
            .and_then(|id| self.profiles.lookup_user_avatar(self.db_path, id))
            .or_else(|| {
                if !is_lark_shared_webhook_app_id(sender_id) {
                    self.profiles.lookup_user_avatar(self.db_path, sender_id)
                } else {
                    None
                }
            })
            .or_else(|| {
                if mine && !self.self_avatar_url.is_empty() {
                    Some(self.self_avatar_url.to_string())
                } else {
                    None
                }
            });
        let orig_avatar = msg_obj.get("senderAvatarUrl").and_then(Value::as_str);
        let next_sender_avatar = orig_avatar
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .or(cached_avatar);
        if next_sender_avatar.as_deref() != orig_avatar && next_sender_avatar.is_some() {
            changed = true;
        }

        let msg_kind = msg_obj.get("kind").and_then(Value::as_str).unwrap_or("");
        let resolved_kind = self.resolve_sender_entity_kind(
            sender_id,
            effective_open_bot.as_deref(),
            Some(msg_kind),
            None,
            None,
        );
        let orig_sender_kind = msg_obj.get("senderKind").and_then(Value::as_str);
        let next_sender_kind = if orig_sender_kind == Some("agent") {
            Some("agent".to_string())
        } else if resolved_kind != "user" {
            Some(resolved_kind)
        } else {
            orig_sender_kind.map(ToString::to_string)
        };
        if next_sender_kind.as_deref() != orig_sender_kind && next_sender_kind.is_some() {
            changed = true;
        }

        let status = msg_obj.get("status").and_then(Value::as_str).unwrap_or("");
        let raw_content = msg_obj.get("rawContent").and_then(Value::as_str);
        let mut next_card = msg_obj.get("card").filter(|v| !v.is_null()).cloned();
        let mut next_attachments = msg_obj.get("attachments").filter(|v| !v.is_null()).cloned();
        let mut next_post = msg_obj.get("post").filter(|v| !v.is_null()).cloned();
        let mut next_meta = msg_obj.get("meta").filter(|v| !v.is_null()).cloned();
        let mut next_doc_links = msg_obj.get("docLinks").filter(|v| !v.is_null()).cloned();
        let orig_text = msg_obj.get("text").and_then(Value::as_str).unwrap_or("");
        let mut next_text = clean_lark_html_text(orig_text);
        if msg_kind == "system" {
            next_text = self.profiles.replace_open_ids_in_text(self.db_path, &next_text);
        }

        if status != "recalled"
            && let Some(rc) = raw_content.filter(|s| !s.is_empty())
        {
            let needs_rich_backfill = (msg_kind == "post" && next_post.is_none())
                || (matches!(
                    msg_kind,
                    "share_chat"
                        | "share_user"
                        | "location"
                        | "calendar"
                        | "todo"
                        | "vote"
                        | "hongbao"
                        | "folder"
                ) && next_meta.is_none())
                || (msg_kind == "sticker"
                    && next_attachments
                        .as_ref()
                        .and_then(Value::as_array)
                        .is_none_or(Vec::is_empty))
                || (next_doc_links.is_none()
                    && matches!(msg_kind, "text" | "post" | "markdown" | "folder"));

            if needs_rich_backfill {
                let effective_type = if msg_kind == "markdown" && next_card.is_some() {
                    "interactive"
                } else {
                    msg_kind
                };
                let reparsed = parse_lark_message_content(effective_type, rc, false);
                if reparsed.post.is_some() && next_post.is_none() {
                    next_post = reparsed.post;
                    changed = true;
                }
                if reparsed.meta.is_some() && next_meta.is_none() {
                    next_meta = reparsed.meta;
                    changed = true;
                }
                if let Some(dl) = reparsed.doc_links
                    && !dl.is_empty()
                    && next_doc_links.is_none()
                {
                    next_doc_links = Some(Value::Array(dl));
                    changed = true;
                }
                if !reparsed.attachments.is_empty()
                    && next_attachments
                        .as_ref()
                        .and_then(Value::as_array)
                        .is_none_or(Vec::is_empty)
                {
                    next_attachments = Some(Value::Array(reparsed.attachments));
                    changed = true;
                }
                if msg_kind == "system" && !reparsed.text.is_empty() && reparsed.text != next_text {
                    next_text = self
                        .profiles
                        .replace_open_ids_in_text(self.db_path, &reparsed.text);
                }
            }
        }

        if let Some(uid) = next_meta
            .as_ref()
            .and_then(|m| m.pointer("/shareUser/userId"))
            .and_then(Value::as_str)
            .map(ToString::to_string)
            .filter(|s| !s.is_empty())
        {
            let u_name = self.profiles.lookup_user_name(self.db_path, &uid);
            let u_av = self.profiles.lookup_user_avatar(self.db_path, &uid);
            let prev_name = next_meta
                .as_ref()
                .and_then(|m| m.pointer("/shareUser/name"))
                .and_then(Value::as_str);
            let prev_av = next_meta
                .as_ref()
                .and_then(|m| m.pointer("/shareUser/avatarUrl"))
                .and_then(Value::as_str);
            let name_diff = u_name.as_deref().is_some_and(|n| Some(n) != prev_name);
            let av_diff = u_av.as_deref().is_some_and(|a| Some(a) != prev_av);
            if (name_diff || av_diff)
                && let Some(meta_obj) = next_meta.as_mut().and_then(Value::as_object_mut)
                && let Some(su) = meta_obj.get_mut("shareUser").and_then(Value::as_object_mut)
            {
                if let Some(n) = u_name {
                    su.insert("name".to_string(), json!(n));
                }
                if let Some(a) = u_av {
                    su.insert("avatarUrl".to_string(), json!(a));
                }
                changed = true;
            }
        }

        if let Some(cid) = next_meta
            .as_ref()
            .and_then(|m| m.pointer("/shareChat/chatId"))
            .and_then(Value::as_str)
            .map(ToString::to_string)
            .filter(|s| !s.is_empty())
            && let Some(c_meta) = self.get_chat_meta(&cid)
        {
            let prev_name = next_meta
                .as_ref()
                .and_then(|m| m.pointer("/shareChat/name"))
                .and_then(Value::as_str);
            let prev_av = next_meta
                .as_ref()
                .and_then(|m| m.pointer("/shareChat/avatarUrl"))
                .and_then(Value::as_str);
            if (c_meta.name.as_deref() != prev_name || c_meta.avatar_url.as_deref() != prev_av)
                && let Some(meta_obj) = next_meta.as_mut().and_then(Value::as_object_mut)
                && let Some(sc) = meta_obj.get_mut("shareChat").and_then(Value::as_object_mut)
            {
                if let Some(n) = c_meta.name {
                    sc.insert("name".to_string(), json!(n));
                }
                if let Some(a) = c_meta.avatar_url {
                    sc.insert("avatarUrl".to_string(), json!(a));
                }
                if let Some(d) = c_meta.description {
                    sc.insert("description".to_string(), json!(d));
                }
                changed = true;
            }
        }

        let card_is_rich = next_card
            .as_ref()
            .and_then(|c| c.get("isRich"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if status != "recalled"
            && msg_kind == "markdown"
            && let Some(rc) = raw_content.filter(|s| !s.is_empty())
        {
            if !card_is_rich {
                let upgraded = parse_lark_interactive_card(rc);
                let up_rich = upgraded
                    .card
                    .get("isRich")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let is_better_card = up_rich
                    || next_card.is_none()
                    || (upgraded.text != "[卡片消息]"
                        && (next_text == "[卡片消息]" || upgraded.text.len() > next_text.len()));
                if is_better_card {
                    let had_card = next_card.is_some();
                    next_card = Some(upgraded.card);
                    changed = true;
                    if !upgraded.text.is_empty()
                        && (next_text == "[卡片消息]" || up_rich || !had_card)
                        && (upgraded.text.len() >= next_text.len() || next_text == "[卡片消息]")
                    {
                        next_text = upgraded.text;
                    }
                    let mut rebuilt = upgraded.attachments;
                    if let Some(arr) = next_attachments.as_ref().and_then(Value::as_array) {
                        for att in arr {
                            if att.get("kind").and_then(Value::as_str) != Some("image") {
                                rebuilt.push(att.clone());
                            }
                        }
                    }
                    let rebuilt_val = Value::Array(rebuilt.clone());
                    if !attachments_equal(next_attachments.as_ref(), Some(&rebuilt_val)) {
                        next_attachments = if rebuilt.is_empty() {
                            None
                        } else {
                            Some(rebuilt_val)
                        };
                    }
                }
            } else if next_attachments
                .as_ref()
                .and_then(Value::as_array)
                .is_some_and(|a| !a.is_empty())
                && rc.contains("json_attachment")
            {
                let reparsed_card = parse_lark_interactive_card(rc);
                let mut rebuilt = reparsed_card.attachments;
                if let Some(arr) = next_attachments.as_ref().and_then(Value::as_array) {
                    for att in arr {
                        if att.get("kind").and_then(Value::as_str) != Some("image") {
                            rebuilt.push(att.clone());
                        }
                    }
                }
                let rebuilt_val = Value::Array(rebuilt.clone());
                if !attachments_equal(next_attachments.as_ref(), Some(&rebuilt_val)) {
                    next_attachments = if rebuilt.is_empty() {
                        None
                    } else {
                        Some(rebuilt_val)
                    };
                    let new_body = reparsed_card.card.get("body").and_then(Value::as_str);
                    let cur_body = next_card
                        .as_ref()
                        .and_then(|c| c.get("body"))
                        .and_then(Value::as_str);
                    if new_body.is_some() && new_body != cur_body {
                        next_card = Some(reparsed_card.card);
                    }
                    changed = true;
                }
            } else if let Some(cur_actions) = next_card
                .as_ref()
                .and_then(|c| c.get("actions"))
                .and_then(Value::as_array)
                && cur_actions.iter().any(|a| {
                    a.get("url").is_none_or(Value::is_null)
                        && a.get("style").is_none_or(Value::is_null)
                        && a.get("isCallback").is_none_or(Value::is_null)
                })
                && (rc.contains("pcURL")
                    || rc.contains("pc_url")
                    || rc.contains("action_request")
                    || rc.contains("danger")
                    || rc.contains("primary"))
            {
                let reparsed_card = parse_lark_interactive_card(rc);
                let rep_actions = reparsed_card.card.get("actions").cloned();
                let cur_json = serde_json::to_string(cur_actions).unwrap_or_default();
                let next_json = rep_actions
                    .as_ref()
                    .and_then(|v| serde_json::to_string(v).ok())
                    .unwrap_or_else(|| "[]".to_string());
                if cur_json != next_json {
                    if let Some(card_obj) = next_card.as_mut().and_then(Value::as_object_mut)
                        && let Some(acts) = rep_actions
                    {
                        card_obj.insert("actions".to_string(), acts);
                    }
                    changed = true;
                }
            }
        }

        if next_text != orig_text {
            changed = true;
        }

        let mut next_quote = msg_obj.get("quote").filter(|v| !v.is_null()).cloned();
        if let Some(q) = next_quote.as_mut().and_then(Value::as_object_mut) {
            let q_sid = q
                .get("senderId")
                .and_then(Value::as_str)
                .map(ToString::to_string);
            let q_sname = q
                .get("senderName")
                .and_then(Value::as_str)
                .map(ToString::to_string);
            let q_prev = q.get("preview").and_then(Value::as_str).map(ToString::to_string);
            let resolved_name = self.profiles.resolve_cached_sender_name(
                self.db_path,
                q_sid.as_deref(),
                q_sname.as_deref(),
                false,
                None,
            );
            let cleaned_prev = q_prev.as_deref().map(clean_lark_html_text);
            if resolved_name.as_deref().is_some_and(|rn| Some(rn) != q_sname.as_deref())
                || cleaned_prev != q_prev
            {
                if let Some(rn) = resolved_name.filter(|s| !s.is_empty()) {
                    q.insert("senderName".to_string(), json!(rn));
                }
                if let Some(cp) = cleaned_prev {
                    q.insert("preview".to_string(), json!(cp));
                }
                changed = true;
            }
        }

        let mut next_quote_chain = msg_obj.get("quoteChain").filter(|v| !v.is_null()).cloned();
        if let Some(chain_arr) = next_quote_chain.as_mut().and_then(Value::as_array_mut)
            && !chain_arr.is_empty()
        {
            for node in chain_arr.iter_mut() {
                if let Some(no) = node.as_object_mut() {
                    let n_sid = no
                        .get("senderId")
                        .and_then(Value::as_str)
                        .map(ToString::to_string);
                    let n_sname = no
                        .get("senderName")
                        .and_then(Value::as_str)
                        .map(ToString::to_string);
                    let n_prev = no.get("preview").and_then(Value::as_str).map(ToString::to_string);
                    let resolved_name = self.profiles.resolve_cached_sender_name(
                        self.db_path,
                        n_sid.as_deref(),
                        n_sname.as_deref(),
                        false,
                        None,
                    );
                    let cleaned_prev = n_prev.as_deref().map(clean_lark_html_text);
                    if resolved_name.as_deref().is_some_and(|rn| Some(rn) != n_sname.as_deref())
                        || cleaned_prev != n_prev
                    {
                        if let Some(rn) = resolved_name.filter(|s| !s.is_empty()) {
                            no.insert("senderName".to_string(), json!(rn));
                        }
                        if let Some(cp) = cleaned_prev {
                            no.insert("preview".to_string(), json!(cp));
                        }
                        changed = true;
                    }
                }
            }
        }

        let mut next_latest_reply = msg_obj
            .get("threadLatestReply")
            .filter(|v| !v.is_null())
            .cloned();
        if let Some(lr) = next_latest_reply.as_mut().and_then(Value::as_object_mut) {
            let r_sname = lr
                .get("senderName")
                .and_then(Value::as_str)
                .map(ToString::to_string);
            let r_text = lr.get("text").and_then(Value::as_str).map(ToString::to_string);
            let resolved_name = self.profiles.resolve_cached_sender_name(
                self.db_path,
                None,
                r_sname.as_deref(),
                false,
                None,
            );
            let cleaned_text = r_text.as_deref().map(clean_lark_html_text);
            if resolved_name.as_deref().is_some_and(|rn| Some(rn) != r_sname.as_deref())
                || cleaned_text != r_text
            {
                if let Some(rn) = resolved_name.filter(|s| !s.is_empty()) {
                    lr.insert("senderName".to_string(), json!(rn));
                }
                if let Some(ct) = cleaned_text {
                    lr.insert("text".to_string(), json!(ct));
                }
                changed = true;
            }
        }

        let mut next_reactions = msg_obj.get("reactions").filter(|v| !v.is_null()).cloned();
        if let Some(rx_arr) = next_reactions.as_mut().and_then(Value::as_array_mut)
            && !rx_arr.is_empty()
        {
            for rx in rx_arr.iter_mut() {
                if let Some(users_arr) = rx.get_mut("users").and_then(Value::as_array_mut) {
                    for u in users_arr.iter_mut() {
                        if let Some(uo) = u.as_object_mut() {
                            let cur_name = uo.get("name").and_then(Value::as_str);
                            if cur_name.is_some_and(|n| !n.is_empty() && !is_raw_im_identifier(n)) {
                                continue;
                            }
                            let uid = uo
                                .get("id")
                                .and_then(Value::as_str)
                                .map(ToString::to_string);
                            let cur_owned = cur_name.map(ToString::to_string);
                            if let Some(resolved) = self.profiles.resolve_cached_sender_name(
                                self.db_path,
                                uid.as_deref(),
                                cur_owned.as_deref(),
                                false,
                                None,
                            ) && Some(resolved.as_str()) != cur_owned.as_deref()
                            {
                                uo.insert("name".to_string(), json!(resolved));
                                changed = true;
                            }
                        }
                    }
                }
            }
        }

        if !changed {
            return msg;
        }

        let mut out = msg_obj.clone();
        if let Some(ns) = next_sender_name.filter(|s| !s.is_empty()) {
            out.insert("senderName".to_string(), json!(ns));
        }
        if let Some(av) = next_sender_avatar.filter(|s| !s.is_empty()) {
            out.insert("senderAvatarUrl".to_string(), json!(av));
        }
        if let Some(sk) = next_sender_kind.filter(|s| !s.is_empty()) {
            out.insert("senderKind".to_string(), json!(sk));
        }
        if let Some(eb) = effective_open_bot.filter(|s| !s.is_empty()) {
            out.insert("openBotId".to_string(), json!(eb));
        }
        out.insert("text".to_string(), json!(next_text));
        if let Some(c) = next_card {
            out.insert("card".to_string(), c);
        }
        if let Some(p) = next_post {
            out.insert("post".to_string(), p);
        }
        if let Some(m) = next_meta {
            out.insert("meta".to_string(), m);
        }
        if let Some(dl) = next_doc_links {
            out.insert("docLinks".to_string(), dl);
        }
        if let Some(rx) = next_reactions {
            out.insert("reactions".to_string(), rx);
        }
        if let Some(q) = next_quote {
            out.insert("quote".to_string(), q);
        }
        if let Some(qc) = next_quote_chain {
            out.insert("quoteChain".to_string(), qc);
        }
        if let Some(lr) = next_latest_reply {
            out.insert("threadLatestReply".to_string(), lr);
        }
        if let Some(att_val) = next_attachments
            && att_val.as_array().is_some_and(|a| !a.is_empty())
        {
            out.insert("attachments".to_string(), att_val);
        } else {
            out.remove("attachments");
        }
        Value::Object(out)
    }

    fn project_message(&self, raw: &Value, fallback_conv_id: &str) -> Value {
        let conv_id = opt_str(raw, "chat_id").unwrap_or(fallback_conv_id);
        let content_raw = raw
            .pointer("/body/content")
            .and_then(Value::as_str)
            .or_else(|| raw.get("content").and_then(Value::as_str))
            .unwrap_or("{}");
        let msg_type = opt_str(raw, "msg_type").unwrap_or("text");
        let deleted = raw.get("deleted").and_then(Value::as_bool).unwrap_or(false);
        let parsed = parse_lark_message_content(msg_type, content_raw, deleted);
        let mentions = raw.get("mentions").and_then(Value::as_array).map(Vec::as_slice);

        let mut text = replace_mentions(&parsed.text, mentions);
        if parsed.kind == "system" {
            text = self.profiles.replace_open_ids_in_text(self.db_path, &text);
        }

        let next_card = parsed.card.map(|mut card_val| {
            if let Some(obj) = card_val.as_object_mut() {
                if let Some(t) = obj.get("title").and_then(Value::as_str).map(ToString::to_string) {
                    obj.insert("title".to_string(), json!(replace_mentions(&t, mentions)));
                }
                if let Some(s) = obj
                    .get("subtitle")
                    .and_then(Value::as_str)
                    .map(ToString::to_string)
                {
                    obj.insert("subtitle".to_string(), json!(replace_mentions(&s, mentions)));
                }
                if let Some(b) = obj.get("body").and_then(Value::as_str).map(ToString::to_string) {
                    obj.insert("body".to_string(), json!(replace_mentions(&b, mentions)));
                }
                if let Some(notes) = obj.get("notes").and_then(Value::as_array).cloned() {
                    let mapped: Vec<Value> = notes
                        .into_iter()
                        .map(|n| {
                            if let Some(ns) = n.as_str() {
                                json!(replace_mentions(ns, mentions))
                            } else {
                                n
                            }
                        })
                        .collect();
                    obj.insert("notes".to_string(), Value::Array(mapped));
                }
            }
            card_val
        });

        let mut next_meta = parsed.meta;
        if let Some(uid) = next_meta
            .as_ref()
            .and_then(|m| m.pointer("/shareUser/userId"))
            .and_then(Value::as_str)
            .map(ToString::to_string)
            .filter(|s| !s.is_empty())
        {
            let prev_name = next_meta
                .as_ref()
                .and_then(|m| m.pointer("/shareUser/name"))
                .and_then(Value::as_str)
                .map(ToString::to_string);
            let u_name = self
                .profiles
                .lookup_user_name(self.db_path, &uid)
                .or(prev_name);
            let u_av = self.profiles.lookup_user_avatar(self.db_path, &uid);
            let mut su = Map::new();
            su.insert("userId".to_string(), json!(uid));
            if let Some(ref un) = u_name {
                su.insert("name".to_string(), json!(un));
                text = format!("[个人名片] {un}");
            }
            if let Some(ref av) = u_av {
                su.insert("avatarUrl".to_string(), json!(av));
            }
            if let Some(meta_obj) = next_meta.as_mut().and_then(Value::as_object_mut) {
                meta_obj.insert("shareUser".to_string(), Value::Object(su));
            }
        }

        if let Some(cid) = next_meta
            .as_ref()
            .and_then(|m| m.pointer("/shareChat/chatId"))
            .and_then(Value::as_str)
            .map(ToString::to_string)
            .filter(|s| !s.is_empty())
            && let Some(c_meta) = self.get_chat_meta(&cid)
        {
            let prev_name = next_meta
                .as_ref()
                .and_then(|m| m.pointer("/shareChat/name"))
                .and_then(Value::as_str)
                .map(ToString::to_string);
            let final_name = c_meta.name.or(prev_name);
            let mut sc = Map::new();
            sc.insert("chatId".to_string(), json!(cid));
            if let Some(ref nm) = final_name {
                sc.insert("name".to_string(), json!(nm));
                text = format!("[群名片] {nm}");
            }
            if let Some(av) = c_meta.avatar_url {
                sc.insert("avatarUrl".to_string(), json!(av));
            }
            if let Some(desc) = c_meta.description {
                sc.insert("description".to_string(), json!(desc));
            }
            if let Some(meta_obj) = next_meta.as_mut().and_then(Value::as_object_mut) {
                meta_obj.insert("shareChat".to_string(), Value::Object(sc));
            }
        }

        let sender_obj = raw.get("sender");
        let raw_sender_id = sender_obj
            .and_then(|s| opt_str(s, "id"))
            .or_else(|| opt_str(raw, "sender_id"))
            .unwrap_or("");
        let open_bot_id = sender_obj
            .and_then(|s| opt_str(s, "open_bot_id"))
            .map(ToString::to_string)
            .or_else(|| {
                if !raw_sender_id.is_empty() && !is_lark_shared_webhook_app_id(raw_sender_id) {
                    self.profiles
                        .lookup_user_open_bot(self.db_path, raw_sender_id)
                } else {
                    None
                }
            });
        let mine = !raw_sender_id.is_empty()
            && !self.self_open_id.is_empty()
            && raw_sender_id == self.self_open_id;
        let inline_sender_name = pick_raw_sender_name(sender_obj);
        let sender_name = inline_sender_name
            .or_else(|| {
                open_bot_id
                    .as_deref()
                    .and_then(|id| self.profiles.lookup_user_name(self.db_path, id))
            })
            .or_else(|| {
                if !raw_sender_id.is_empty() && !is_lark_shared_webhook_app_id(raw_sender_id) {
                    self.profiles.lookup_user_name(self.db_path, raw_sender_id)
                } else {
                    None
                }
            })
            .unwrap_or_else(|| {
                if mine {
                    "我".to_string()
                } else if !raw_sender_id.is_empty() {
                    raw_sender_id.to_string()
                } else {
                    "飞书用户".to_string()
                }
            });
        let sender_avatar_url = open_bot_id
            .as_deref()
            .and_then(|id| self.profiles.lookup_user_avatar(self.db_path, id))
            .or_else(|| {
                if !raw_sender_id.is_empty() && !is_lark_shared_webhook_app_id(raw_sender_id) {
                    self.profiles
                        .lookup_user_avatar(self.db_path, raw_sender_id)
                } else {
                    None
                }
            })
            .or_else(|| {
                if mine && !self.self_avatar_url.is_empty() {
                    Some(self.self_avatar_url.to_string())
                } else {
                    None
                }
            });
        let raw_sender_type = sender_obj
            .and_then(|s| opt_str(s, "sender_type"))
            .or_else(|| opt_str(raw, "sender_type"));
        let is_agent = sender_obj
            .and_then(|s| s.get("is_agent"))
            .and_then(Value::as_bool);
        let sender_kind = self.resolve_sender_entity_kind(
            raw_sender_id,
            open_bot_id.as_deref(),
            Some(&parsed.kind),
            raw_sender_type,
            is_agent,
        );

        let created_at = parse_timestamp_ms(raw.get("create_time").and_then(Value::as_str));
        let parsed_updated_at = raw
            .get("update_time")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(|s| parse_timestamp_ms(Some(s)))
            .unwrap_or(0);
        let updated_flag = raw.get("updated").and_then(Value::as_bool).unwrap_or(false);
        let updated_at = if updated_flag || parsed_updated_at > created_at {
            Some(if parsed_updated_at > created_at {
                parsed_updated_at
            } else {
                created_at + 1
            })
        } else {
            None
        };

        let raw_reactions = raw
            .get("reactions")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let reactions = normalize_reactions(raw_reactions, self.self_open_id, |id| {
            self.profiles.lookup_user_name(self.db_path, id)
        });

        let mut msg = Map::new();
        msg.insert("channel".to_string(), json!("lark"));
        msg.insert("conversationId".to_string(), json!(conv_id));
        msg.insert(
            "messageId".to_string(),
            json!(raw.get("message_id").and_then(Value::as_str).unwrap_or("")),
        );
        if let Some(tid) = opt_str(raw, "thread_id") {
            msg.insert("threadId".to_string(), json!(tid));
        }
        if let Some(rid) = opt_str(raw, "root_id") {
            msg.insert("rootId".to_string(), json!(rid));
        }
        if let Some(pid) = opt_str(raw, "parent_id") {
            msg.insert("parentId".to_string(), json!(pid));
        }
        msg.insert("senderId".to_string(), json!(raw_sender_id));
        msg.insert("senderName".to_string(), json!(sender_name));
        if let Some(av) = sender_avatar_url {
            msg.insert("senderAvatarUrl".to_string(), json!(av));
        }
        msg.insert("senderKind".to_string(), json!(sender_kind));
        if let Some(obid) = open_bot_id {
            msg.insert("openBotId".to_string(), json!(obid));
        }
        msg.insert("mine".to_string(), json!(mine));
        msg.insert("kind".to_string(), json!(parsed.kind));
        msg.insert("text".to_string(), json!(text));
        msg.insert("createdAt".to_string(), json!(created_at));
        if let Some(ua) = updated_at {
            msg.insert("updatedAt".to_string(), json!(ua));
        }
        msg.insert(
            "status".to_string(),
            json!(if deleted { "recalled" } else { "sent" }),
        );
        msg.insert("attachments".to_string(), Value::Array(parsed.attachments));
        if let Some(c) = next_card {
            msg.insert("card".to_string(), c);
        }
        if let Some(p) = parsed.post {
            msg.insert("post".to_string(), p);
        }
        if let Some(m) = next_meta {
            msg.insert("meta".to_string(), m);
        }
        if let Some(dl) = parsed.doc_links
            && !dl.is_empty()
        {
            msg.insert("docLinks".to_string(), Value::Array(dl));
        }
        msg.insert("reactions".to_string(), Value::Array(reactions));
        msg.insert("rawContent".to_string(), json!(content_raw));

        let mut msg_val = Value::Object(msg);
        if !deleted
            && let Some(big_items) = parse_standalone_emoji_message(&msg_val)
            && let Some(obj) = msg_val.as_object_mut()
        {
            obj.insert("bigEmoji".to_string(), json!({ "items": big_items }));
        }
        msg_val
    }
}

impl LarkProjectionService {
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

    fn state_for(&self, db_path: &str) -> Result<Arc<Mutex<ProjectionDbState>>, String> {
        let key = PathBuf::from(db_path);
        let mut guard = self
            .dbs
            .lock()
            .map_err(|_| "lark projection mutex poisoned".to_string())?;
        if let Some(existing) = guard.get(&key) {
            return Ok(Arc::clone(existing));
        }
        let created = Arc::new(Mutex::new(ProjectionDbState::default()));
        guard.insert(key, Arc::clone(&created));
        Ok(created)
    }

    pub(crate) fn record_conversations(&self, db_path: &str, conversations: &[Value]) {
        if conversations.is_empty() {
            return;
        }
        let Ok(state_arc) = self.state_for(db_path) else {
            return;
        };
        if let Ok(mut st) = state_arc.lock() {
            for conv in conversations {
                if let Some(cid) = opt_str(conv, "conversationId") {
                    st.chat_meta_cache.insert(
                        cid.to_string(),
                        ChatMetaEntry {
                            name: opt_str(conv, "title").map(ToString::to_string),
                            avatar_url: opt_str(conv, "avatarUrl").map(ToString::to_string),
                            description: opt_str(conv, "subtitle").map(ToString::to_string),
                        },
                    );
                }
            }
            st.chat_meta_loaded = true;
        }
    }

    pub(crate) fn hydrate_message_value(
        &self,
        cache: &LarkCacheService,
        profiles: &LarkProfileService,
        db_path: &str,
        self_open_id: &str,
        self_avatar_url: &str,
        msg: Value,
    ) -> Value {
        let Ok(state_arc) = self.state_for(db_path) else {
            return msg;
        };
        let _ = profiles.ensure_hydrated(cache, db_path);
        let hctx = HydrateCtx {
            cache,
            profiles,
            state_arc: &state_arc,
            db_path,
            self_open_id,
            self_avatar_url,
        };
        hctx.hydrate_message_names(msg)
    }

    fn load_cached_messages_internal(
        &self,
        hctx: &HydrateCtx<'_>,
        conversation_id: &str,
        message_ids: Option<&[String]>,
    ) -> Result<Vec<Value>, String> {
        let payloads = hctx
            .cache
            .get_messages_by_ids(hctx.db_path, conversation_id, message_ids)?;
        let mut out = Vec::with_capacity(payloads.len());
        for p in payloads {
            if let Ok(parsed) = serde_json::from_str::<Value>(&p) {
                out.push(hctx.hydrate_message_names(parsed));
            }
        }
        Ok(out)
    }

    async fn ensure_access_token(
        rctx: &ProfileRuntimeCtx<'_>,
        sync: &mut SyncAccumulator,
    ) -> Result<String, String> {
        let res = rctx
            .auth
            .ensure_access_token_json(
                rctx.http,
                rctx.file_path,
                rctx.api_origin,
                rctx.accounts_origin,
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

    async fn hydrate_raw_interactive_cards(
        rctx: &ProfileRuntimeCtx<'_>,
        raw_items: &mut [Value],
        cached_by_id: &HashMap<String, Value>,
        sync: &mut SyncAccumulator,
    ) -> HashSet<String> {
        let mut fetched_ids = HashSet::new();
        if raw_items.is_empty() {
            return fetched_ids;
        }
        let mut needs_fetch_ids: Vec<String> = Vec::new();
        let mut idx_by_id: HashMap<String, usize> = HashMap::new();

        for (idx, raw) in raw_items.iter().enumerate() {
            let Some(mid) = opt_str(raw, "message_id") else {
                continue;
            };
            if raw.get("deleted").and_then(Value::as_bool).unwrap_or(false) {
                continue;
            }
            if !opt_str(raw, "msg_type")
                .unwrap_or("")
                .eq_ignore_ascii_case("interactive")
            {
                continue;
            }
            let content_raw = raw
                .pointer("/body/content")
                .and_then(Value::as_str)
                .or_else(|| raw.get("content").and_then(Value::as_str))
                .unwrap_or("");
            if parse_lark_interactive_card(content_raw)
                .card
                .get("isRich")
                .and_then(Value::as_bool)
                .unwrap_or(false)
            {
                continue;
            }
            if let Some(cached) = cached_by_id.get(mid) {
                let raw_updated_at = raw
                    .get("update_time")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(|s| parse_timestamp_ms(Some(s)))
                    .unwrap_or(0);
                let cached_ts = cached
                    .get("updatedAt")
                    .and_then(Value::as_i64)
                    .or_else(|| cached.get("createdAt").and_then(Value::as_i64))
                    .unwrap_or(0);
                let raw_updated = raw.get("updated").and_then(Value::as_bool).unwrap_or(false);
                let is_edited_on_server =
                    (raw_updated && (raw_updated_at == 0 || raw_updated_at > cached_ts))
                        || raw_updated_at > cached_ts;
                let cached_is_rich = cached
                    .pointer("/card/isRich")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let cached_has_raw = cached
                    .get("rawContent")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty());
                if cached_is_rich && cached_has_raw && !is_edited_on_server {
                    continue;
                }
            }
            if !idx_by_id.contains_key(mid) {
                idx_by_id.insert(mid.to_string(), idx);
                needs_fetch_ids.push(mid.to_string());
            }
        }

        if needs_fetch_ids.is_empty() {
            return fetched_ids;
        }
        for id in &needs_fetch_ids {
            fetched_ids.insert(id.clone());
        }

        let Ok(token) = Self::ensure_access_token(rctx, sync).await else {
            return fetched_ids;
        };
        let Ok(mget_res) = handle_openapi_action(
            rctx.http,
            "messages.mget",
            &json!({
                "apiOrigin": rctx.api_origin,
                "accessToken": token,
                "messageIds": needs_fetch_ids,
            }),
        )
        .await
        else {
            return fetched_ids;
        };

        if let Some(items) = mget_res.get("items").and_then(Value::as_array) {
            for fetched in items {
                let Some(f_id) = opt_str(fetched, "message_id") else {
                    continue;
                };
                let Some(&target_idx) = idx_by_id.get(f_id) else {
                    continue;
                };
                let target = &mut raw_items[target_idx];
                let Some(target_obj) = target.as_object_mut() else {
                    continue;
                };
                let rich_content = fetched
                    .pointer("/body/content")
                    .and_then(Value::as_str)
                    .or_else(|| fetched.get("content").and_then(Value::as_str));
                if let Some(rc) = rich_content.filter(|s| !s.is_empty()) {
                    if let Some(body) = target_obj.get_mut("body").and_then(Value::as_object_mut) {
                        body.insert("content".to_string(), json!(rc));
                    } else {
                        target_obj.insert("content".to_string(), json!(rc));
                    }
                }
                if let Some(f_sender) = fetched.get("sender").and_then(Value::as_object) {
                    let mut merged_sender = target_obj
                        .get("sender")
                        .and_then(Value::as_object)
                        .cloned()
                        .unwrap_or_default();
                    for (k, v) in f_sender {
                        merged_sender.insert(k.clone(), v.clone());
                    }
                    let f_st = f_sender.get("sender_type").cloned();
                    target_obj.insert("sender".to_string(), Value::Object(merged_sender));
                    if target_obj
                        .get("sender_type")
                        .and_then(Value::as_str)
                        .is_none_or(str::is_empty)
                        && let Some(st) = f_st
                    {
                        target_obj.insert("sender_type".to_string(), st);
                    }
                }
                if let Some(f_mentions) = fetched
                    .get("mentions")
                    .and_then(Value::as_array)
                    .filter(|a| !a.is_empty())
                {
                    let empty_mentions = target_obj
                        .get("mentions")
                        .and_then(Value::as_array)
                        .is_none_or(Vec::is_empty);
                    if empty_mentions {
                        target_obj
                            .insert("mentions".to_string(), Value::Array(f_mentions.clone()));
                    }
                }
            }
        }
        fetched_ids
    }

    fn apply_sender_patches(raw_items: &mut [Value], patches: &Map<String, Value>) {
        if patches.is_empty() {
            return;
        }
        for target in raw_items.iter_mut() {
            let Some(mid) = target.get("message_id").and_then(Value::as_str).map(ToString::to_string) else {
                continue;
            };
            let Some(patch) = patches.get(&mid).and_then(Value::as_object) else {
                continue;
            };
            let Some(target_obj) = target.as_object_mut() else {
                continue;
            };
            let mut merged = target_obj
                .get("sender")
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_default();
            for (k, v) in patch {
                merged.insert(k.clone(), v.clone());
            }
            target_obj.insert("sender".to_string(), Value::Object(merged));
            if target_obj
                .get("sender_type")
                .and_then(Value::as_str)
                .is_none_or(str::is_empty)
                && let Some(st) = patch.get("sender_type")
            {
                target_obj.insert("sender_type".to_string(), st.clone());
            }
        }
    }

    fn upsert_message_values(
        cache: &LarkCacheService,
        db_path: &str,
        messages: &[Value],
    ) -> Result<(), String> {
        if messages.is_empty() {
            return Ok(());
        }
        let mut rows = Vec::with_capacity(messages.len());
        for msg in messages {
            let mid = msg
                .get("messageId")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let cid = msg
                .get("conversationId")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            if mid.is_empty() || cid.is_empty() {
                continue;
            }
            let created_at = msg.get("createdAt").and_then(Value::as_i64).unwrap_or(0);
            let seq = msg.get("seq").and_then(Value::as_i64).unwrap_or(0);
            let encoded = serde_json::to_string(msg).map_err(|e| e.to_string())?;
            rows.push((mid, cid, created_at, seq, encoded));
        }
        cache.upsert_messages_batch(db_path, &rows, false)
    }

    #[allow(clippy::too_many_arguments)]
    async fn enrich_quotes_and_threads(
        &self,
        rctx: &ProfileRuntimeCtx<'_>,
        hctx: &HydrateCtx<'_>,
        conversation_id: &str,
        messages: &mut [Value],
        req_thread_epoch: u64,
        sync: &mut SyncAccumulator,
    ) -> Result<(), String> {
        if messages.is_empty() {
            return Ok(());
        }
        let cached = self.load_cached_messages_internal(hctx, conversation_id, None)?;
        let mut by_id: HashMap<String, Value> = HashMap::new();
        for m in cached {
            if let Some(mid) = opt_str(&m, "messageId") {
                by_id.insert(mid.to_string(), m);
            }
        }
        for m in messages.iter() {
            if let Some(mid) = opt_str(m, "messageId") {
                by_id.insert(mid.to_string(), m.clone());
            }
        }

        let mut fetched_ancestors: Vec<Value> = Vec::new();
        let mut attempted_parents: HashSet<String> = HashSet::new();
        let mut frontier: Vec<Value> = messages.to_vec();
        let mut quote_budget = MAX_QUOTES_FETCH_PER_LIST;
        let quote_now = now_ms();

        for _depth in 0..6 {
            if frontier.is_empty() || quote_budget == 0 {
                break;
            }
            let missing_ids: Vec<String> = {
                let st = hctx
                    .state_arc
                    .lock()
                    .map_err(|_| "lark projection mutex poisoned".to_string())?;
                let mut seen = HashSet::new();
                let mut list = Vec::new();
                for m in &frontier {
                    if m.get("kind").and_then(Value::as_str) == Some("merge_forward") {
                        continue;
                    }
                    let Some(pid) = opt_str(m, "parentId") else {
                        continue;
                    };
                    if by_id.contains_key(pid)
                        || attempted_parents.contains(pid)
                        || !seen.insert(pid.to_string())
                    {
                        continue;
                    }
                    let last_checked = st.missing_quote_checked_at.get(pid).copied().unwrap_or(0);
                    if quote_now - last_checked >= MISSING_QUOTE_RECHECK_MS {
                        list.push(pid.to_string());
                    }
                }
                list
            };
            if missing_ids.is_empty() {
                break;
            }

            let mut next_frontier: Vec<Value> = Vec::new();
            for parent_id in missing_ids {
                if quote_budget == 0 {
                    break;
                }
                attempted_parents.insert(parent_id.clone());
                quote_budget -= 1;

                let token = match Self::ensure_access_token(rctx, sync).await {
                    Ok(t) => t,
                    Err(_) => break,
                };
                let detail = handle_directory_action(
                    rctx.http,
                    "messages.getDetail",
                    &json!({
                        "apiOrigin": rctx.api_origin,
                        "accessToken": token,
                        "messageId": parent_id,
                    }),
                )
                .await
                .ok();
                let raw_parent = detail
                    .as_ref()
                    .and_then(|d| d.get("items"))
                    .and_then(Value::as_array)
                    .and_then(|arr| arr.first())
                    .filter(|p| opt_str(p, "message_id").is_some())
                    .cloned();
                let Some(raw_parent) = raw_parent else {
                    if let Ok(mut st) = hctx.state_arc.lock() {
                        st.missing_quote_checked_at.insert(parent_id, now_ms());
                    }
                    continue;
                };
                if let Ok(mut st) = hctx.state_arc.lock() {
                    st.missing_quote_checked_at.remove(&parent_id);
                }

                let mut raw_vec = vec![raw_parent];
                let fetched_set =
                    Self::hydrate_raw_interactive_cards(rctx, &mut raw_vec, &by_id, sync).await;
                let patches = hctx
                    .profiles
                    .resolve_for_raw_messages_in_place(
                        rctx,
                        conversation_id,
                        &raw_vec,
                        &fetched_set,
                        sync,
                    )
                    .await?;
                Self::apply_sender_patches(&mut raw_vec, &patches);

                let raw_p = &raw_vec[0];
                let rp_id = opt_str(raw_p, "message_id").unwrap_or("");
                let prev_existing = by_id.get(rp_id).cloned();
                let projected = normalize_lark_thread_visibility(
                    preserve_richer_card(
                        prev_existing.as_ref(),
                        hctx.project_message(raw_p, conversation_id),
                    ),
                    prev_existing.as_ref(),
                    "search",
                );
                if let Some(pid) = opt_str(&projected, "messageId") {
                    by_id.insert(pid.to_string(), projected.clone());
                }
                fetched_ancestors.push(projected.clone());
                next_frontier.push(projected);
            }
            frontier = next_frontier;
        }

        for ancestor in &mut fetched_ancestors {
            let has_parent = ancestor
                .get("parentId")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.is_empty());
            let is_mf = ancestor.get("kind").and_then(Value::as_str) == Some("merge_forward");
            if has_parent && !is_mf {
                let chain = build_quote_chain(ancestor, &by_id, 6);
                if !chain.is_empty()
                    && let Some(obj) = ancestor.as_object_mut()
                {
                    let last = chain.last().cloned().unwrap_or(Value::Null);
                    obj.insert("quoteChain".to_string(), Value::Array(chain));
                    obj.insert("quote".to_string(), last);
                }
            }
        }
        for msg in messages.iter_mut() {
            let has_parent = msg
                .get("parentId")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.is_empty());
            let is_mf = msg.get("kind").and_then(Value::as_str) == Some("merge_forward");
            if has_parent && !is_mf {
                let chain = build_quote_chain(msg, &by_id, 6);
                if !chain.is_empty()
                    && let Some(obj) = msg.as_object_mut()
                {
                    let last = chain.last().cloned().unwrap_or(Value::Null);
                    obj.insert("quoteChain".to_string(), Value::Array(chain));
                    obj.insert("quote".to_string(), last);
                }
            }
        }

        if !fetched_ancestors.is_empty() {
            Self::upsert_message_values(hctx.cache, hctx.db_path, &fetched_ancestors)?;
        }

        let mut thread_replies_by_root: HashMap<String, Vec<Value>> = HashMap::new();
        for msg in by_id.values() {
            let tid = msg.get("threadId").and_then(Value::as_str).unwrap_or("");
            let rid = msg.get("rootId").and_then(Value::as_str).unwrap_or("");
            let mid = msg.get("messageId").and_then(Value::as_str).unwrap_or("");
            if !tid.is_empty() && !rid.is_empty() && rid != mid {
                thread_replies_by_root
                    .entry(rid.to_string())
                    .or_default()
                    .push(msg.clone());
            }
        }

        for (root_id, replies) in thread_replies_by_root {
            let Some(root_msg) = messages
                .iter_mut()
                .find(|m| opt_str(m, "messageId") == Some(root_id.as_str()))
            else {
                continue;
            };
            let mut ordered = replies;
            ordered.sort_by_key(|m| m.get("createdAt").and_then(Value::as_i64).unwrap_or(0));
            let latest = ordered.last().cloned();
            let prev_count = root_msg
                .get("threadReplyCount")
                .and_then(Value::as_i64)
                .unwrap_or(0);
            if let Some(obj) = root_msg.as_object_mut() {
                obj.insert(
                    "threadReplyCount".to_string(),
                    json!(prev_count.max(ordered.len() as i64)),
                );
                if let Some(l) = latest {
                    let l_ts = l.get("createdAt").and_then(Value::as_i64).unwrap_or(0);
                    let cur_ts = obj
                        .get("threadLatestReply")
                        .and_then(|v| v.get("createdAt"))
                        .and_then(Value::as_i64);
                    if cur_ts.is_none_or(|cts| l_ts >= cts) {
                        obj.insert(
                            "threadLatestReply".to_string(),
                            json!({
                                "senderName": l.get("senderName").and_then(Value::as_str).unwrap_or(""),
                                "text": l.get("text").and_then(Value::as_str).unwrap_or(""),
                                "createdAt": l_ts,
                            }),
                        );
                    }
                }
            }
        }

        let now = now_ms();
        let thread_targets: Vec<usize> = {
            let mut st = hctx
                .state_arc
                .lock()
                .map_err(|_| "lark projection mutex poisoned".to_string())?;
            if req_thread_epoch != st.thread_throttle_epoch {
                st.checked_thread_at.clear();
                st.thread_throttle_epoch = req_thread_epoch;
            }
            let mut idxs = Vec::new();
            for (idx, msg) in messages.iter().enumerate() {
                if idxs.len() >= MAX_THREADS_FETCH_PER_LIST {
                    break;
                }
                let Some(tid) = opt_str(msg, "threadId") else {
                    continue;
                };
                let rid = msg.get("rootId").and_then(Value::as_str).unwrap_or("");
                let mid = msg.get("messageId").and_then(Value::as_str).unwrap_or("");
                if !rid.is_empty() && rid != mid {
                    continue;
                }
                let last_checked = st.checked_thread_at.get(tid).copied().unwrap_or(0);
                if now - last_checked < THREAD_RECHECK_INTERVAL_MS {
                    continue;
                }
                st.checked_thread_at.insert(tid.to_string(), now);
                idxs.push(idx);
            }
            idxs
        };

        let mut fetched_thread_replies: Vec<Value> = Vec::new();
        for idx in thread_targets {
            let root_id = messages[idx]
                .get("messageId")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let thread_id = messages[idx]
                .get("threadId")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let Ok(token) = Self::ensure_access_token(rctx, sync).await else {
                continue;
            };
            let Ok(thread_res) = handle_openapi_action(
                rctx.http,
                "messages.threadList",
                &json!({
                    "apiOrigin": rctx.api_origin,
                    "accessToken": token,
                    "threadId": thread_id,
                    "sortType": "ByCreateTimeDesc",
                    "limit": 20,
                }),
            )
            .await
            else {
                continue;
            };
            let mut raw_items: Vec<Value> = thread_res
                .get("items")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter(|item| {
                            opt_str(item, "message_id")
                                .is_some_and(|mid| mid != root_id.as_str())
                        })
                        .cloned()
                        .collect()
                })
                .unwrap_or_default();
            if raw_items.is_empty() {
                continue;
            }

            let fetched_set =
                Self::hydrate_raw_interactive_cards(rctx, &mut raw_items, &by_id, sync).await;
            let patches = hctx
                .profiles
                .resolve_for_raw_messages_in_place(
                    rctx,
                    conversation_id,
                    &raw_items,
                    &fetched_set,
                    sync,
                )
                .await?;
            Self::apply_sender_patches(&mut raw_items, &patches);

            let mut projected_replies: Vec<Value> = raw_items
                .iter()
                .map(|item| {
                    let mid = opt_str(item, "message_id").unwrap_or("");
                    let prev = by_id.get(mid);
                    normalize_lark_thread_visibility(
                        preserve_richer_card(prev, hctx.project_message(item, conversation_id)),
                        prev,
                        "thread",
                    )
                })
                .collect();
            projected_replies
                .sort_by_key(|m| m.get("createdAt").and_then(Value::as_i64).unwrap_or(0));

            let prev_count = messages[idx]
                .get("threadReplyCount")
                .and_then(Value::as_i64)
                .unwrap_or(0);
            let latest = projected_replies.last().cloned();
            if let Some(obj) = messages[idx].as_object_mut() {
                obj.insert(
                    "threadReplyCount".to_string(),
                    json!(prev_count.max(projected_replies.len() as i64)),
                );
                if let Some(l) = latest {
                    obj.insert(
                        "threadLatestReply".to_string(),
                        json!({
                            "senderName": l.get("senderName").and_then(Value::as_str).unwrap_or(""),
                            "text": l.get("text").and_then(Value::as_str).unwrap_or(""),
                            "createdAt": l.get("createdAt").and_then(Value::as_i64).unwrap_or(0),
                        }),
                    );
                }
            }
            fetched_thread_replies.extend(projected_replies);
        }

        if !fetched_thread_replies.is_empty() {
            Self::upsert_message_values(hctx.cache, hctx.db_path, &fetched_thread_replies)?;
        }
        Ok(())
    }

    fn summarize_topics_hydrated(
        &self,
        hctx: &HydrateCtx<'_>,
        limit: usize,
        scan_limit: i64,
    ) -> Result<Vec<Value>, String> {
        let res = handle_topics_summarize(
            hctx.cache,
            &json!({
                "dbPath": hctx.db_path,
                "limit": limit,
                "scanLimit": scan_limit,
            }),
        )?;
        let topics = res
            .get("topics")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let mut out = Vec::with_capacity(topics.len());
        for mut topic in topics {
            if let Some(obj) = topic.as_object_mut() {
                if let Some(root_msg) = obj.remove("rootMessage") {
                    obj.insert(
                        "rootMessage".to_string(),
                        hctx.hydrate_message_names(root_msg),
                    );
                }
                if let Some(title) = obj
                    .get("conversationTitle")
                    .and_then(Value::as_str)
                    .map(ToString::to_string)
                    && is_raw_im_identifier(&title)
                    && let Some(resolved) = hctx
                        .profiles
                        .lookup_user_name(hctx.db_path, title.trim())
                {
                    obj.insert("conversationTitle".to_string(), json!(resolved));
                }
            }
            out.push(topic);
        }
        Ok(out)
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

    #[allow(clippy::too_many_arguments)]
    pub async fn handle_action(
        &self,
        http: &Client,
        cache: &LarkCacheService,
        auth: &LarkAuthBridgeService,
        profiles: &LarkProfileService,
        reactions: &LarkReactionService,
        action: &str,
        payload: &Value,
    ) -> Result<Value, String> {
        let db_path = req_str(payload, "dbPath")?;
        let state_arc = self.state_for(db_path)?;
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
        let self_avatar_url = payload
            .get("selfAvatarUrl")
            .and_then(Value::as_str)
            .unwrap_or("");

        profiles.ensure_hydrated(cache, db_path)?;
        let hctx = HydrateCtx {
            cache,
            profiles,
            state_arc: &state_arc,
            db_path,
            self_open_id,
            self_avatar_url,
        };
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
        let mut sync = SyncAccumulator::default();

        match action {
            "messages.listCached" => {
                let conv_id = req_str(payload, "conversationId")?;
                let limit = payload
                    .get("limit")
                    .and_then(Value::as_i64)
                    .unwrap_or(50)
                    .clamp(1, 100) as usize;
                let scan_limit = (limit * 4).min(300) as i64;
                let before_ms = payload.get("beforeTimeMs").and_then(Value::as_i64);
                let payloads =
                    cache.list_messages_by_conv_desc(db_path, conv_id, scan_limit, before_ms)?;
                let mut hydrated: Vec<Value> = Vec::new();
                let mut cleaned_rows: Vec<Value> = Vec::new();
                for pjson in payloads {
                    if pjson.is_empty() {
                        continue;
                    }
                    let Ok(parsed_row) = serde_json::from_str::<Value>(&pjson) else {
                        continue;
                    };
                    let msg = hctx.hydrate_message_names(parsed_row.clone());
                    if !attachments_equal(parsed_row.get("attachments"), msg.get("attachments")) {
                        cleaned_rows.push(msg.clone());
                    }
                    if !is_thread_only_message(&msg) {
                        hydrated.push(msg);
                        if hydrated.len() >= limit {
                            break;
                        }
                    }
                }
                if !cleaned_rows.is_empty() {
                    Self::upsert_message_values(cache, db_path, &cleaned_rows)?;
                }
                hydrated.sort_by_key(|m| m.get("createdAt").and_then(Value::as_i64).unwrap_or(0));
                Ok(json!({ "messages": hydrated }))
            }
            "messages.getCached" => {
                let conv_id = req_str(payload, "conversationId")?;
                let filter_ids: Option<Vec<String>> = payload
                    .get("messageIds")
                    .and_then(Value::as_array)
                    .filter(|arr| !arr.is_empty())
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|v| v.as_str().map(ToString::to_string))
                            .collect()
                    });
                let msgs =
                    self.load_cached_messages_internal(&hctx, conv_id, filter_ids.as_deref())?;
                Ok(json!({ "messages": msgs }))
            }
            "messages.findCachedById" => {
                let message_id = req_str(payload, "messageId")?;
                let chat_id = opt_str(payload, "chatId");
                if let Some(cid) = chat_id {
                    let list = self.load_cached_messages_internal(
                        &hctx,
                        cid,
                        Some(&[message_id.to_string()]),
                    )?;
                    if let Some(found) = list.into_iter().next() {
                        return Ok(json!({ "message": found }));
                    }
                }
                if let Some(raw) = cache.get_message_payload(db_path, message_id)?
                    && let Ok(parsed) = serde_json::from_str::<Value>(&raw)
                {
                    return Ok(json!({ "message": hctx.hydrate_message_names(parsed) }));
                }
                Ok(json!({ "message": Value::Null }))
            }
            "messages.listTopicsCached" => {
                let limit = payload
                    .get("limit")
                    .and_then(Value::as_u64)
                    .unwrap_or(100)
                    .max(1) as usize;
                let scan_limit = payload
                    .get("scanLimit")
                    .and_then(Value::as_i64)
                    .unwrap_or(1000);
                let topics = self.summarize_topics_hydrated(&hctx, limit, scan_limit)?;
                Ok(json!({ "topics": topics }))
            }
            "messages.hydrateRawAndProject" => {
                let conv_id = payload
                    .get("conversationId")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let source = opt_str(payload, "source").unwrap_or("ws");
                let do_hydrate_cards = payload
                    .get("hydrateCards")
                    .and_then(Value::as_bool)
                    .unwrap_or(true);
                let do_resolve_names = payload
                    .get("resolveNames")
                    .and_then(Value::as_bool)
                    .unwrap_or(true);
                let use_cached_existing = payload
                    .get("useCachedExisting")
                    .and_then(Value::as_bool)
                    .unwrap_or(true);
                let mut raw_items = payload
                    .get("rawItems")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();

                let mut cached_by_id: HashMap<String, Value> = HashMap::new();
                if use_cached_existing && !conv_id.is_empty() && !raw_items.is_empty() {
                    let raw_ids: Vec<String> = raw_items
                        .iter()
                        .filter_map(|i| opt_str(i, "message_id").map(ToString::to_string))
                        .collect();
                    if !raw_ids.is_empty() {
                        for m in
                            self.load_cached_messages_internal(&hctx, conv_id, Some(&raw_ids))?
                        {
                            if let Some(mid) = opt_str(&m, "messageId") {
                                cached_by_id.insert(mid.to_string(), m);
                            }
                        }
                    }
                }

                let mut already_mget: HashSet<String> = payload
                    .get("alreadyMgetIds")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|v| v.as_str().map(ToString::to_string))
                            .collect()
                    })
                    .unwrap_or_default();
                if do_hydrate_cards {
                    let fetched = Self::hydrate_raw_interactive_cards(
                        &rctx,
                        &mut raw_items,
                        &cached_by_id,
                        &mut sync,
                    )
                    .await;
                    already_mget.extend(fetched);
                }
                if do_resolve_names && !raw_items.is_empty() {
                    let patches = profiles
                        .resolve_for_raw_messages_in_place(
                            &rctx,
                            conv_id,
                            &raw_items,
                            &already_mget,
                            &mut sync,
                        )
                        .await?;
                    Self::apply_sender_patches(&mut raw_items, &patches);
                }

                let messages: Vec<Value> = raw_items
                    .iter()
                    .map(|item| {
                        let mid = opt_str(item, "message_id").unwrap_or("");
                        let prev = cached_by_id.get(mid);
                        let base = hctx.project_message(item, conv_id);
                        let merged = if use_cached_existing {
                            preserve_richer_card(prev, base)
                        } else {
                            base
                        };
                        if source == "none" {
                            merged
                        } else {
                            normalize_lark_thread_visibility(merged, prev, source)
                        }
                    })
                    .collect();

                let mut out = Map::new();
                out.insert("messages".to_string(), Value::Array(messages));
                sync.merge_into(&mut out);
                Ok(Value::Object(out))
            }
            "messages.enrichQuotesAndThreads" => {
                let conv_id = req_str(payload, "conversationId")?;
                let mut messages = payload
                    .get("messages")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let req_thread_epoch = payload
                    .get("threadThrottleEpoch")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                self.enrich_quotes_and_threads(
                    &rctx,
                    &hctx,
                    conv_id,
                    &mut messages,
                    req_thread_epoch,
                    &mut sync,
                )
                .await?;
                let mut out = Map::new();
                out.insert("messages".to_string(), Value::Array(messages));
                sync.merge_into(&mut out);
                Ok(Value::Object(out))
            }
            "messages.listAndSync" => {
                let conv_id = req_str(payload, "conversationId")?;
                let limit = payload
                    .get("limit")
                    .and_then(Value::as_i64)
                    .unwrap_or(50)
                    .clamp(1, 50);
                let before_ms = payload
                    .get("beforeTimeMs")
                    .and_then(Value::as_i64)
                    .filter(|&v| v > 0);
                let reaction_limit = payload
                    .get("reactionLimit")
                    .and_then(Value::as_u64)
                    .unwrap_or(12) as usize;
                let reaction_min_interval = payload
                    .get("reactionMinIntervalMs")
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                let reaction_epoch = payload
                    .get("reactionThrottleEpoch")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                let thread_epoch = payload
                    .get("threadThrottleEpoch")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);

                let token = Self::ensure_access_token(&rctx, &mut sync).await?;
                let mut list_params = Map::new();
                list_params.insert("apiOrigin".to_string(), json!(api_origin));
                list_params.insert("accessToken".to_string(), json!(token));
                list_params.insert("conversationId".to_string(), json!(conv_id));
                list_params.insert("limit".to_string(), json!(limit));
                if let Some(bt) = before_ms {
                    list_params.insert("beforeTimeMs".to_string(), json!(bt));
                }
                let list_res = handle_openapi_action(
                    http,
                    "messages.list",
                    &Value::Object(list_params),
                )
                .await?;
                let mut raw_items = list_res
                    .get("items")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();

                let raw_ids: Vec<String> = raw_items
                    .iter()
                    .filter_map(|i| opt_str(i, "message_id").map(ToString::to_string))
                    .collect();
                let existing_cached = if raw_ids.is_empty() {
                    Vec::new()
                } else {
                    self.load_cached_messages_internal(&hctx, conv_id, Some(&raw_ids))?
                };
                let cached_by_id: HashMap<String, Value> = existing_cached
                    .into_iter()
                    .filter_map(|m| {
                        let id = opt_str(&m, "messageId")?.to_string();
                        Some((id, m))
                    })
                    .collect();

                let mget_fetched_ids = Self::hydrate_raw_interactive_cards(
                    &rctx,
                    &mut raw_items,
                    &cached_by_id,
                    &mut sync,
                )
                .await;
                let patches = profiles
                    .resolve_for_raw_messages_in_place(
                        &rctx,
                        conv_id,
                        &raw_items,
                        &mget_fetched_ids,
                        &mut sync,
                    )
                    .await?;
                Self::apply_sender_patches(&mut raw_items, &patches);

                let mut projected: Vec<Value> = raw_items
                    .iter()
                    .map(|item| {
                        let mid = opt_str(item, "message_id").unwrap_or("");
                        let prev = cached_by_id.get(mid);
                        normalize_lark_thread_visibility(
                            preserve_richer_card(prev, hctx.project_message(item, conv_id)),
                            prev,
                            "chat",
                        )
                    })
                    .collect();

                let empty_map = HashMap::new();
                for msg in &mut projected {
                    let is_mf = msg.get("kind").and_then(Value::as_str) == Some("merge_forward");
                    let empty_children = msg
                        .get("mergeForwardChildren")
                        .and_then(Value::as_array)
                        .is_none_or(Vec::is_empty);
                    if is_mf && empty_children {
                        let mid = opt_str(msg, "messageId").unwrap_or("").to_string();
                        if mid.is_empty() {
                            continue;
                        }
                        if let Ok(det_token) = Self::ensure_access_token(&rctx, &mut sync).await
                            && let Ok(detail) = handle_directory_action(
                                http,
                                "messages.getDetail",
                                &json!({
                                    "apiOrigin": api_origin,
                                    "accessToken": det_token,
                                    "messageId": mid,
                                }),
                            )
                            .await
                            && let Some(mut det_items) =
                                detail.get("items").and_then(Value::as_array).cloned()
                            && !det_items.is_empty()
                        {
                            let det_mget = Self::hydrate_raw_interactive_cards(
                                &rctx,
                                &mut det_items,
                                &empty_map,
                                &mut sync,
                            )
                            .await;
                            let det_patches = profiles
                                .resolve_for_raw_messages_in_place(
                                    &rctx,
                                    conv_id,
                                    &det_items,
                                    &det_mget,
                                    &mut sync,
                                )
                                .await?;
                            Self::apply_sender_patches(&mut det_items, &det_patches);
                            let children: Vec<Value> = det_items
                                .iter()
                                .filter(|c| opt_str(c, "message_id") != Some(mid.as_str()))
                                .map(|c| hctx.project_message(c, conv_id))
                                .collect();
                            let mut root_copy = msg.clone();
                            if let Some(ro) = root_copy.as_object_mut() {
                                ro.insert(
                                    "mergeForwardChildren".to_string(),
                                    Value::Array(children.clone()),
                                );
                            }
                            let mut combined = Vec::with_capacity(1 + children.len());
                            combined.push(root_copy);
                            combined.extend(children);
                            let flattened = flatten_merge_forward_tree(&mid, &combined, 6);
                            if let Some(mo) = msg.as_object_mut() {
                                mo.insert(
                                    "mergeForwardChildren".to_string(),
                                    Value::Array(flattened),
                                );
                            }
                        }
                    }
                }

                self.enrich_quotes_and_threads(
                    &rctx,
                    &hctx,
                    conv_id,
                    &mut projected,
                    thread_epoch,
                    &mut sync,
                )
                .await?;

                if let Ok(rx_updates) = reactions
                    .hydrate_in_place(
                        &rctx,
                        &projected,
                        reaction_limit,
                        reaction_min_interval,
                        reaction_epoch,
                        profiles,
                        &mut sync,
                    )
                    .await
                {
                    for msg in &mut projected {
                        if let Some(mid) = opt_str(msg, "messageId")
                            && let Some(next_rx) = rx_updates.get(mid)
                            && let Some(mo) = msg.as_object_mut()
                        {
                            mo.insert("reactions".to_string(), Value::Array(next_rx.clone()));
                        }
                    }
                }

                let changed_to_persist: Vec<Value> = projected
                    .iter()
                    .filter(|m| {
                        let prev = opt_str(m, "messageId").and_then(|id| cached_by_id.get(id));
                        has_message_changed(prev, m)
                    })
                    .cloned()
                    .collect();

                let mut updated_conv: Option<Value> = None;
                let mut topics_out: Option<Vec<Value>> = None;
                if !changed_to_persist.is_empty() {
                    Self::upsert_message_values(cache, db_path, &changed_to_persist)?;
                    let (conv, changed) = sync_preview_from_cache(
                        cache,
                        profiles,
                        db_path,
                        conv_id,
                        &TouchInfo {
                            title: None,
                            chat_mode: None,
                            avatar_url: None,
                            preview: None,
                            force_preview: false,
                        },
                    )?;
                    if changed {
                        updated_conv = conv;
                    }
                    if Self::has_topic_activity(&changed_to_persist) {
                        topics_out = self.summarize_topics_hydrated(&hctx, 100, 1000).ok();
                    }
                }

                projected.sort_by_key(|m| m.get("createdAt").and_then(Value::as_i64).unwrap_or(0));

                let mut out = Map::new();
                out.insert("messages".to_string(), Value::Array(projected));
                if let Some(uc) = updated_conv {
                    out.insert("updatedConversation".to_string(), uc);
                }
                if let Some(tp) = topics_out {
                    out.insert("topics".to_string(), Value::Array(tp));
                }
                sync.merge_into(&mut out);
                Ok(Value::Object(out))
            }
            "messages.listThreadAndSync" => {
                let conv_id = req_str(payload, "conversationId")?;
                let mut target_thread_id = req_str(payload, "threadId")?.to_string();
                if !target_thread_id.starts_with("omt_") {
                    let cached = self.load_cached_messages_internal(&hctx, conv_id, None)?;
                    if let Some(root) = cached
                        .iter()
                        .find(|m| opt_str(m, "messageId") == Some(target_thread_id.as_str()))
                        && let Some(tid) = opt_str(root, "threadId")
                    {
                        target_thread_id = tid.to_string();
                    } else {
                        let mut filtered: Vec<Value> = cached
                            .into_iter()
                            .filter(|m| {
                                opt_str(m, "messageId") == Some(target_thread_id.as_str())
                                    || opt_str(m, "rootId") == Some(target_thread_id.as_str())
                                    || opt_str(m, "parentId") == Some(target_thread_id.as_str())
                            })
                            .collect();
                        filtered.sort_by_key(|m| {
                            m.get("createdAt").and_then(Value::as_i64).unwrap_or(0)
                        });
                        let mut out = Map::new();
                        out.insert("messages".to_string(), Value::Array(filtered));
                        sync.merge_into(&mut out);
                        return Ok(Value::Object(out));
                    }
                }

                let reaction_epoch = payload
                    .get("reactionThrottleEpoch")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                let thread_epoch = payload
                    .get("threadThrottleEpoch")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                let token = Self::ensure_access_token(&rctx, &mut sync).await?;
                let res = handle_openapi_action(
                    http,
                    "messages.threadList",
                    &json!({
                        "apiOrigin": api_origin,
                        "accessToken": token,
                        "threadId": target_thread_id,
                    }),
                )
                .await?;
                let mut raw_items = res
                    .get("items")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let raw_ids: Vec<String> = raw_items
                    .iter()
                    .filter_map(|i| opt_str(i, "message_id").map(ToString::to_string))
                    .collect();
                let existing_cached = if raw_ids.is_empty() {
                    Vec::new()
                } else {
                    self.load_cached_messages_internal(&hctx, conv_id, Some(&raw_ids))?
                };
                let cached_by_id: HashMap<String, Value> = existing_cached
                    .into_iter()
                    .filter_map(|m| {
                        let id = opt_str(&m, "messageId")?.to_string();
                        Some((id, m))
                    })
                    .collect();

                let mget_fetched = Self::hydrate_raw_interactive_cards(
                    &rctx,
                    &mut raw_items,
                    &cached_by_id,
                    &mut sync,
                )
                .await;
                let patches = profiles
                    .resolve_for_raw_messages_in_place(
                        &rctx,
                        conv_id,
                        &raw_items,
                        &mget_fetched,
                        &mut sync,
                    )
                    .await?;
                Self::apply_sender_patches(&mut raw_items, &patches);

                let mut projected: Vec<Value> = raw_items
                    .iter()
                    .map(|item| {
                        let mid = opt_str(item, "message_id").unwrap_or("");
                        let prev = cached_by_id.get(mid);
                        normalize_lark_thread_visibility(
                            preserve_richer_card(prev, hctx.project_message(item, conv_id)),
                            prev,
                            "thread",
                        )
                    })
                    .collect();

                self.enrich_quotes_and_threads(
                    &rctx,
                    &hctx,
                    conv_id,
                    &mut projected,
                    thread_epoch,
                    &mut sync,
                )
                .await?;

                if let Ok(rx_updates) = reactions
                    .hydrate_in_place(&rctx, &projected, 12, 0, reaction_epoch, profiles, &mut sync)
                    .await
                {
                    for msg in &mut projected {
                        if let Some(mid) = opt_str(msg, "messageId")
                            && let Some(next_rx) = rx_updates.get(mid)
                            && let Some(mo) = msg.as_object_mut()
                        {
                            mo.insert("reactions".to_string(), Value::Array(next_rx.clone()));
                        }
                    }
                }

                Self::upsert_message_values(cache, db_path, &projected)?;
                let topics_out = if Self::has_topic_activity(&projected) {
                    self.summarize_topics_hydrated(&hctx, 100, 1000).ok()
                } else {
                    None
                };
                projected.sort_by_key(|m| m.get("createdAt").and_then(Value::as_i64).unwrap_or(0));

                let mut out = Map::new();
                out.insert("messages".to_string(), Value::Array(projected));
                if let Some(tp) = topics_out {
                    out.insert("topics".to_string(), Value::Array(tp));
                }
                sync.merge_into(&mut out);
                Ok(Value::Object(out))
            }
            "conversations.enrichMetadataAndPins" => {
                let conv_id = req_str(payload, "conversationId")?;
                let now = now_ms();
                {
                    let mut st = state_arc
                        .lock()
                        .map_err(|_| "lark projection mutex poisoned".to_string())?;
                    let prev = st.chat_detail_checked_at.get(conv_id).copied().unwrap_or(0);
                    if now - prev < CHAT_META_RECHECK_MS {
                        return Ok(json!({ "skipped": true }));
                    }
                    st.chat_detail_checked_at.insert(conv_id.to_string(), now);
                }

                let existing: Option<Value> = cache
                    .get_conversation_payload(db_path, conv_id)?
                    .and_then(|raw| serde_json::from_str::<Value>(&raw).ok());

                let det_token = Self::ensure_access_token(&rctx, &mut sync).await?;
                let detail_payload = handle_directory_action(
                    http,
                    "chats.getDetail",
                    &json!({
                        "apiOrigin": api_origin,
                        "accessToken": det_token,
                        "conversationId": conv_id,
                        "includePins": existing.as_ref().and_then(|e| e.get("type")).and_then(Value::as_str) != Some("p2p"),
                        "pinsPageSize": 20,
                    }),
                )
                .await
                .ok();
                let chat_data = detail_payload
                    .as_ref()
                    .and_then(|d| d.get("chat"))
                    .filter(|v| v.is_object());
                let pin_items = detail_payload
                    .as_ref()
                    .and_then(|d| d.get("pins"))
                    .and_then(Value::as_array);

                let is_group_or_unknown = existing
                    .as_ref()
                    .and_then(|e| e.get("type"))
                    .and_then(Value::as_str)
                    == Some("group")
                    || (existing.is_none()
                        && chat_data.and_then(|c| c.get("chat_mode")).and_then(Value::as_str)
                            != Some("p2p"));
                if is_group_or_unknown {
                    let _ = profiles
                        .resolve_chat_members_in_place(&rctx, conv_id, &mut sync)
                        .await;
                }

                let existing_pins = existing
                    .as_ref()
                    .and_then(|e| e.get("pinnedMessages"))
                    .cloned();
                let existing_pin_count = existing
                    .as_ref()
                    .and_then(|e| e.get("pinnedMessageCount"))
                    .and_then(Value::as_i64);

                let mut pinned_messages: Option<Value> = existing_pins.clone();
                let mut pinned_message_count: Option<i64> = existing_pin_count;
                let mut changed_pinned_msgs: Vec<Value> = Vec::new();

                if let Some(pins) = pin_items {
                    let top_pins: Vec<&Value> = pins
                        .iter()
                        .filter(|p| opt_str(p, "message_id").is_some())
                        .take(10)
                        .collect();
                    pinned_message_count = Some(pins.len() as i64);
                    let pin_ids: Vec<String> = top_pins
                        .iter()
                        .filter_map(|p| opt_str(p, "message_id").map(ToString::to_string))
                        .collect();
                    let cached_msgs =
                        self.load_cached_messages_internal(&hctx, conv_id, None)?;
                    let mut msg_by_id: HashMap<String, Value> = cached_msgs
                        .iter()
                        .filter_map(|m| opt_str(m, "messageId").map(|id| (id.to_string(), m.clone())))
                        .collect();
                    let missing_pin_ids: Vec<String> = pin_ids
                        .iter()
                        .filter(|id| !msg_by_id.contains_key(*id))
                        .cloned()
                        .collect();
                    if !missing_pin_ids.is_empty()
                        && let Ok(p_token) = Self::ensure_access_token(&rctx, &mut sync).await
                        && let Ok(mget_res) = handle_openapi_action(
                            http,
                            "messages.mget",
                            &json!({
                                "apiOrigin": api_origin,
                                "accessToken": p_token,
                                "messageIds": missing_pin_ids,
                            }),
                        )
                        .await
                        && let Some(items) = mget_res.get("items").and_then(Value::as_array)
                    {
                        for raw in items {
                            if opt_str(raw, "message_id").is_none() {
                                continue;
                            }
                            let projected = hctx.project_message(raw, conv_id);
                            if let Some(mid) = opt_str(&projected, "messageId") {
                                msg_by_id.insert(mid.to_string(), projected);
                            }
                        }
                    }

                    let mut pin_summaries = Vec::with_capacity(top_pins.len());
                    for pin in &top_pins {
                        let mid = opt_str(pin, "message_id").unwrap_or("");
                        let linked = msg_by_id.get(mid);
                        let op_id = opt_str(pin, "operator_id");
                        let op_name = op_id.and_then(|oid| {
                            profiles.lookup_user_name(db_path, oid).or_else(|| {
                                if oid == self_open_id {
                                    Some("我".to_string())
                                } else {
                                    None
                                }
                            })
                        });
                        let mut ps = Map::new();
                        ps.insert("messageId".to_string(), json!(mid));
                        ps.insert("conversationId".to_string(), json!(conv_id));
                        if let Some(oid) = op_id {
                            ps.insert("operatorId".to_string(), json!(oid));
                        }
                        if let Some(onm) = op_name {
                            ps.insert("operatorName".to_string(), json!(onm));
                        }
                        ps.insert(
                            "pinnedAt".to_string(),
                            json!(parse_timestamp_ms(
                                pin.get("create_time").and_then(Value::as_str)
                            )),
                        );
                        if let Some(l) = linked {
                            if let Some(sn) = opt_str(l, "senderName") {
                                ps.insert("senderName".to_string(), json!(sn));
                            }
                            if let Some(txt) = opt_str(l, "text") {
                                let preview = collapse_ws_slice(&clean_lark_html_text(txt), 140);
                                ps.insert("preview".to_string(), json!(preview));
                            }
                            if let Some(ca) = l.get("createdAt").and_then(Value::as_i64) {
                                ps.insert("createdAt".to_string(), json!(ca));
                            }
                        }
                        pin_summaries.push(Value::Object(ps));
                    }
                    pinned_messages = Some(Value::Array(pin_summaries));

                    let pinned_set: HashSet<String> = pin_ids.into_iter().collect();
                    for mut m in cached_msgs {
                        let mid = opt_str(&m, "messageId").unwrap_or("");
                        let should_be_pinned = pinned_set.contains(mid);
                        let cur_pinned = m
                            .get("pinned")
                            .and_then(Value::as_bool)
                            .unwrap_or(false);
                        if cur_pinned != should_be_pinned {
                            if let Some(obj) = m.as_object_mut() {
                                obj.insert("pinned".to_string(), json!(should_be_pinned));
                            }
                            changed_pinned_msgs.push(m);
                        }
                    }
                    if !changed_pinned_msgs.is_empty() {
                        Self::upsert_message_values(cache, db_path, &changed_pinned_msgs)?;
                    }
                }

                if chat_data.is_none()
                    && pinned_messages == existing_pins
                    && pinned_message_count == existing_pin_count
                {
                    let mut out = Map::new();
                    out.insert(
                        "updatedPinnedMessages".to_string(),
                        Value::Array(changed_pinned_msgs),
                    );
                    sync.merge_into(&mut out);
                    return Ok(Value::Object(out));
                }

                let mode_raw = chat_data
                    .and_then(|c| c.get("chat_mode"))
                    .and_then(Value::as_str)
                    .or_else(|| existing.as_ref().and_then(|e| e.get("chatMode")).and_then(Value::as_str))
                    .unwrap_or("")
                    .to_ascii_lowercase();
                let chat_mode = if mode_raw == "p2p" || mode_raw == "single" {
                    "p2p"
                } else if mode_raw == "topic"
                    || chat_data
                        .and_then(|c| c.get("group_message_type"))
                        .and_then(Value::as_str)
                        == Some("thread")
                {
                    "topic"
                } else {
                    existing
                        .as_ref()
                        .and_then(|e| e.get("chatMode"))
                        .and_then(Value::as_str)
                        .unwrap_or("group")
                };
                let conv_type = if chat_mode == "p2p" { "p2p" } else { "group" };
                let user_count = chat_data
                    .and_then(|c| parse_optional_count(c.get("user_count")))
                    .or_else(|| existing.as_ref().and_then(|e| e.get("userCount")).and_then(Value::as_i64));
                let bot_count = chat_data
                    .and_then(|c| parse_optional_count(c.get("bot_count")))
                    .or_else(|| existing.as_ref().and_then(|e| e.get("botCount")).and_then(Value::as_i64));
                let agent_count = chat_data
                    .and_then(|c| parse_optional_count(c.get("agent_count")))
                    .or_else(|| existing.as_ref().and_then(|e| e.get("agentCount")).and_then(Value::as_i64));
                let participant_count = if user_count.is_some()
                    || bot_count.is_some()
                    || agent_count.is_some()
                {
                    Some(user_count.unwrap_or(0) + bot_count.unwrap_or(0) + agent_count.unwrap_or(0))
                } else {
                    existing
                        .as_ref()
                        .and_then(|e| e.get("participantCount"))
                        .and_then(Value::as_i64)
                };
                let raw_tag = chat_data.and_then(|c| c.get("chat_tag")).and_then(Value::as_str);
                let chat_tag = match raw_tag {
                    Some("no_tag") => None,
                    Some(t) if !t.is_empty() => Some(t.to_string()),
                    _ => existing
                        .as_ref()
                        .and_then(|e| e.get("chatTag"))
                        .and_then(Value::as_str)
                        .map(ToString::to_string),
                };
                let restricted_mode = chat_data
                    .and_then(|c| c.pointer("/restricted_mode_setting/status"))
                    .and_then(Value::as_bool)
                    .or_else(|| {
                        existing
                            .as_ref()
                            .and_then(|e| e.get("restrictedMode"))
                            .and_then(Value::as_bool)
                    });

                let mut next_obj = existing
                    .as_ref()
                    .and_then(Value::as_object)
                    .cloned()
                    .unwrap_or_else(|| {
                        let mut m = Map::new();
                        m.insert("channel".to_string(), json!("lark"));
                        m.insert("conversationId".to_string(), json!(conv_id));
                        m.insert(
                            "title".to_string(),
                            json!(
                                chat_data
                                    .and_then(|c| opt_str(c, "name"))
                                    .unwrap_or(conv_id)
                            ),
                        );
                        m.insert("unreadCount".to_string(), json!(0));
                        m
                    });
                next_obj.insert("type".to_string(), json!(conv_type));
                next_obj.insert("chatMode".to_string(), json!(chat_mode));
                if let Some(nm) = chat_data.and_then(|c| opt_str(c, "name")) {
                    next_obj.insert("title".to_string(), json!(nm));
                }
                if let Some(desc) = chat_data.and_then(|c| opt_str(c, "description")) {
                    next_obj.insert("subtitle".to_string(), json!(desc));
                }
                if let Some(av) = chat_data.and_then(|c| opt_str(c, "avatar")) {
                    next_obj.insert("avatarUrl".to_string(), json!(av));
                }
                if let Some(ext) = chat_data
                    .and_then(|c| c.get("external"))
                    .and_then(Value::as_bool)
                {
                    next_obj.insert("external".to_string(), json!(ext));
                }
                if let Some(uc) = user_count {
                    next_obj.insert("userCount".to_string(), json!(uc));
                }
                if let Some(bc) = bot_count {
                    next_obj.insert("botCount".to_string(), json!(bc));
                }
                if let Some(ac) = agent_count {
                    next_obj.insert("agentCount".to_string(), json!(ac));
                }
                if let Some(pc) = participant_count {
                    next_obj.insert("participantCount".to_string(), json!(pc));
                }
                if let Some(ref ct) = chat_tag {
                    next_obj.insert("chatTag".to_string(), json!(ct));
                } else {
                    next_obj.remove("chatTag");
                }
                if let Some(cs) = chat_data.and_then(|c| opt_str(c, "chat_status")) {
                    next_obj.insert("chatStatus".to_string(), json!(cs));
                }
                if let Some(oid) = chat_data.and_then(|c| opt_str(c, "owner_id")) {
                    next_obj.insert("ownerId".to_string(), json!(oid));
                }
                if let Some(rm) = restricted_mode {
                    next_obj.insert("restrictedMode".to_string(), json!(rm));
                }
                if let Some(pmc) = pinned_message_count {
                    next_obj.insert("pinnedMessageCount".to_string(), json!(pmc));
                }
                if let Some(pm) = pinned_messages {
                    next_obj.insert("pinnedMessages".to_string(), pm);
                }

                let next_conv = Value::Object(next_obj);
                let title = next_conv
                    .get("title")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let avatar_url = next_conv
                    .get("avatarUrl")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let bound_proj = next_conv
                    .get("boundProjectDirectory")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let encoded = serde_json::to_string(&next_conv).map_err(|e| e.to_string())?;
                cache.upsert_conversations_batch(
                    db_path,
                    &[crate::cache::CachedConversationUpsert {
                        conversation_id: conv_id.to_string(),
                        conv_type: conv_type.to_string(),
                        title,
                        avatar_url,
                        bound_project_directory: bound_proj,
                        payload_json: encoded,
                        updated_at: now_ms(),
                    }],
                )?;
                self.record_conversations(db_path, std::slice::from_ref(&next_conv));

                let mut out = Map::new();
                out.insert("updatedConversation".to_string(), next_conv);
                out.insert(
                    "updatedPinnedMessages".to_string(),
                    Value::Array(changed_pinned_msgs),
                );
                sync.merge_into(&mut out);
                Ok(Value::Object(out))
            }
            other => Err(format!("unknown lark projection action: {other}")),
        }
    }
}

#[allow(dead_code)]
fn _unused_rollup_link(
    cache: &LarkCacheService,
    payload: &Value,
) -> Result<Value, String> {
    handle_thread_roots_rollup(cache, payload)
}
