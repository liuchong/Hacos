use crate::cache::LarkCacheService;
use regex::Regex;
use serde_json::{Map, Value, json};
use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;

/// Optional shared custom webhook bot application ID configured via
/// `LARK_SHARED_WEBHOOK_APP_ID`.
pub(crate) fn lark_shared_webhook_app_id() -> Option<&'static str> {
    static APP_ID: OnceLock<Option<String>> = OnceLock::new();
    APP_ID
        .get_or_init(|| {
            std::env::var("LARK_SHARED_WEBHOOK_APP_ID")
                .ok()
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        })
        .as_deref()
}

pub(crate) fn is_lark_shared_webhook_app_id(id: &str) -> bool {
    !id.is_empty() && lark_shared_webhook_app_id() == Some(id)
}

pub(crate) fn is_raw_im_identifier(value: &str) -> bool {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return false;
    }
    let Some(rest) = ["ou_", "cli_", "oc_", "om_", "omt_", "on_"]
        .iter()
        .find_map(|prefix| trimmed.strip_prefix(prefix))
    else {
        return false;
    };
    !rest.is_empty()
        && rest
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn at_tag_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r#"(?is)<at\s+(?:user_id|id)=["']([^"']+)["'][^>]*>([\s\S]*?)</at>"#)
            .expect("valid <at> decode regex")
    })
}

fn has_html_tag_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?i)</?p(?:\s[^>]*)?>|<br\s*/?>").expect("valid html tag detect regex")
    })
}

fn p_sep_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"(?i)</p>\s*<p[^>]*>").expect("valid </p><p> regex"))
}

fn br_tag_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"(?i)<br\s*/?>").expect("valid <br> regex"))
}

fn p_tag_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"(?i)</?p(?:\s[^>]*)?>").expect("valid <p> regex"))
}

pub(crate) fn clean_lark_html_text(raw: &str) -> String {
    let with_mentions = if raw.to_ascii_lowercase().contains("<at") {
        at_tag_regex()
            .replace_all(raw, |caps: &regex::Captures<'_>| {
                let clean_id = caps.get(1).map(|m| m.as_str().trim()).unwrap_or("");
                let clean_inner = caps.get(2).map(|m| m.as_str().trim()).unwrap_or("");
                if clean_id == "all" || clean_id == "AtAllTag" {
                    let label = if !clean_inner.is_empty()
                        && !clean_inner.eq_ignore_ascii_case("all")
                    {
                        clean_inner
                    } else {
                        "所有人"
                    };
                    format!("@{label}")
                } else {
                    let label = if clean_inner.is_empty() {
                        clean_id
                    } else {
                        clean_inner
                    };
                    format!("@{label}")
                }
            })
            .into_owned()
    } else {
        raw.to_string()
    };

    if !has_html_tag_regex().is_match(&with_mentions) {
        return with_mentions;
    }

    let step1 = p_sep_regex().replace_all(&with_mentions, "\n");
    let step2 = br_tag_regex().replace_all(&step1, "\n");
    let step3 = p_tag_regex().replace_all(&step2, "");
    step3
        .replace("&nbsp;", " ")
        .replace("&NBSP;", " ")
        .replace("&amp;", "&")
        .replace("&AMP;", "&")
        .replace("&lt;", "<")
        .replace("&LT;", "<")
        .replace("&gt;", ">")
        .replace("&GT;", ">")
        .replace("&quot;", "\"")
        .replace("&QUOT;", "\"")
        .trim()
        .to_string()
}

fn non_empty_str<'a>(v: &'a Value, key: &str) -> Option<&'a str> {
    v.get(key).and_then(Value::as_str).filter(|s| !s.is_empty())
}

fn msg_created_at(v: &Value) -> i64 {
    v.get("createdAt").and_then(Value::as_i64).unwrap_or(0)
}

fn resolve_sender_name_from_map(
    users_by_id: &HashMap<String, String>,
    open_bot_by_id: &HashMap<String, String>,
    sender_id: Option<&str>,
    current_name: Option<&str>,
    mine: bool,
    open_bot_id: Option<&str>,
) -> Option<String> {
    if let Some(bot_id) = open_bot_id.map(str::trim).filter(|s| !s.is_empty())
        && let Some(name) = users_by_id.get(bot_id)
    {
        return Some(name.clone());
    }
    let sid_trimmed = sender_id.map(str::trim).filter(|s| !s.is_empty());
    if let Some(sid) = sid_trimmed
        && !is_lark_shared_webhook_app_id(sid)
        && let Some(bot_id) = open_bot_by_id.get(sid)
        && let Some(name) = users_by_id.get(bot_id)
    {
        return Some(name.clone());
    }
    let current_trimmed = current_name.map(str::trim).unwrap_or("");
    if mine && (current_trimmed.is_empty() || is_raw_im_identifier(current_trimmed)) {
        return Some("我".to_string());
    }
    let id_candidate = sid_trimmed.or_else(|| {
        if !current_trimmed.is_empty() && is_raw_im_identifier(current_trimmed) {
            Some(current_trimmed)
        } else {
            None
        }
    });
    if let Some(id) = id_candidate
        && !is_lark_shared_webhook_app_id(id)
        && let Some(name) = users_by_id.get(id)
    {
        return Some(name.clone());
    }
    current_name.map(ToString::to_string)
}

pub(crate) fn handle_thread_roots_rollup(
    cache: &LarkCacheService,
    payload: &Value,
) -> Result<Value, String> {
    let db_path = req_str(payload, "dbPath")?;
    let conv_id = req_str(payload, "conversationId")?;
    let replies = payload
        .get("replies")
        .and_then(Value::as_array)
        .ok_or_else(|| "missing 'replies' array".to_string())?;
    let already_updated: HashSet<String> = payload
        .get("alreadyUpdatedIds")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(ToString::to_string))
                .collect()
        })
        .unwrap_or_default();

    let mut grouped: HashMap<String, Vec<Value>> = HashMap::new();
    let mut group_order: Vec<String> = Vec::new();
    for reply in replies {
        let Some(thread_id) = non_empty_str(reply, "threadId") else {
            continue;
        };
        if thread_id.is_empty() {
            continue;
        }
        let Some(root_id) = non_empty_str(reply, "rootId") else {
            continue;
        };
        let msg_id = reply.get("messageId").and_then(Value::as_str).unwrap_or("");
        if root_id == msg_id || already_updated.contains(root_id) {
            continue;
        }
        if !grouped.contains_key(root_id) {
            group_order.push(root_id.to_string());
        }
        grouped
            .entry(root_id.to_string())
            .or_default()
            .push(reply.clone());
    }

    if grouped.is_empty() {
        return Ok(json!({ "updatedRoots": [] }));
    }

    let raw_rows = cache.list_all_messages_for_conv_asc(db_path, conv_id)?;
    let mut cached_msgs: Vec<Value> = Vec::with_capacity(raw_rows.len());
    let mut cached_by_id: HashMap<String, Value> = HashMap::new();
    for (mid, pjson) in raw_rows {
        if let Ok(parsed) = serde_json::from_str::<Value>(&pjson) {
            cached_by_id.insert(mid, parsed.clone());
            cached_msgs.push(parsed);
        }
    }

    let mut updated_roots: Vec<Value> = Vec::new();
    let mut upsert_rows: Vec<(String, String, i64, i64, String)> = Vec::new();

    for root_id in group_order {
        let Some(root_msg) = cached_by_id.get(&root_id) else {
            continue;
        };
        let incoming = grouped.get(&root_id).map(Vec::as_slice).unwrap_or(&[]);

        let mut all_replies: Vec<&Value> = cached_msgs
            .iter()
            .filter(|m| {
                m.get("rootId").and_then(Value::as_str) == Some(root_id.as_str())
                    && m.get("messageId").and_then(Value::as_str) != Some(root_id.as_str())
            })
            .collect();
        all_replies.sort_by_key(|m| msg_created_at(m));

        let latest: Option<Value> = if let Some(last_cached) = all_replies.last() {
            Some((*last_cached).clone())
        } else {
            let mut inc_sorted: Vec<&Value> = incoming.iter().collect();
            inc_sorted.sort_by_key(|m| msg_created_at(m));
            inc_sorted.last().map(|v| (*v).clone())
        };

        let existing_thread_id = non_empty_str(root_msg, "threadId").map(ToString::to_string);
        let incoming_thread_id = incoming
            .first()
            .and_then(|m| non_empty_str(m, "threadId"))
            .map(ToString::to_string);
        let next_thread_id = existing_thread_id.clone().or(incoming_thread_id);

        let existing_count = root_msg
            .get("threadReplyCount")
            .and_then(Value::as_i64)
            .unwrap_or(0);
        let next_count = existing_count.max(all_replies.len() as i64);

        let existing_latest_ts = root_msg
            .pointer("/threadLatestReply/createdAt")
            .and_then(Value::as_i64);
        let latest_changed = latest.as_ref().is_some_and(|l| {
            existing_latest_ts.is_none_or(|prev_ts| msg_created_at(l) > prev_ts)
        });

        if existing_thread_id == next_thread_id && existing_count == next_count && !latest_changed {
            continue;
        }

        let mut next_root = root_msg.clone();
        if let Some(obj) = next_root.as_object_mut() {
            if let Some(ref tid) = next_thread_id {
                obj.insert("threadId".to_string(), Value::String(tid.clone()));
            }
            obj.insert("threadReplyCount".to_string(), json!(next_count));
            if let Some(ref l) = latest {
                obj.insert(
                    "threadLatestReply".to_string(),
                    json!({
                        "senderName": l.get("senderName").and_then(Value::as_str).unwrap_or(""),
                        "text": l.get("text").and_then(Value::as_str).unwrap_or(""),
                        "createdAt": msg_created_at(l),
                    }),
                );
            }
        }
        let encoded = serde_json::to_string(&next_root).map_err(|e| e.to_string())?;
        let created_at = msg_created_at(&next_root);
        let seq = next_root.get("seq").and_then(Value::as_i64).unwrap_or(0);
        upsert_rows.push((root_id, conv_id.to_string(), created_at, seq, encoded));
        updated_roots.push(next_root);
    }

    if !upsert_rows.is_empty() {
        cache.upsert_messages_batch(db_path, &upsert_rows, false)?;
    }

    Ok(json!({ "updatedRoots": updated_roots }))
}

pub(crate) fn handle_topics_summarize(
    cache: &LarkCacheService,
    payload: &Value,
) -> Result<Value, String> {
    let db_path = req_str(payload, "dbPath")?;
    let limit = payload
        .get("limit")
        .and_then(Value::as_i64)
        .unwrap_or(100)
        .max(1) as usize;
    let scan_limit = payload
        .get("scanLimit")
        .and_then(Value::as_i64)
        .unwrap_or(1000);

    let bundle = cache.list_topic_candidate_bundle(db_path, scan_limit)?;
    let cached_users = cache.load_all_users(db_path)?;

    let mut users_by_id: HashMap<String, String> = HashMap::new();
    let mut open_bot_by_id: HashMap<String, String> = HashMap::new();
    for u in cached_users {
        if u.user_id.is_empty() || is_lark_shared_webhook_app_id(&u.user_id) {
            continue;
        }
        if !u.name.is_empty() && !is_raw_im_identifier(&u.name) {
            users_by_id.insert(u.user_id.clone(), u.name);
        }
        if !u.open_bot_id.is_empty() {
            open_bot_by_id.insert(u.user_id, u.open_bot_id);
        }
    }

    let mut cached_convs: HashMap<String, Value> = HashMap::new();
    for raw_conv in bundle.conversation_payloads {
        if let Ok(parsed) = serde_json::from_str::<Value>(&raw_conv)
            && let Some(cid) = non_empty_str(&parsed, "conversationId")
        {
            cached_convs.insert(cid.to_string(), parsed);
        }
    }

    let mut by_conv: HashMap<String, HashMap<String, Value>> = HashMap::new();
    for (conv_id, pjson) in bundle
        .topic_rows
        .into_iter()
        .chain(bundle.root_rows)
    {
        if conv_id.is_empty() || pjson.is_empty() {
            continue;
        }
        let Ok(parsed) = serde_json::from_str::<Value>(&pjson) else {
            continue;
        };
        let Some(mid) = parsed.get("messageId").and_then(Value::as_str) else {
            continue;
        };
        if mid.is_empty() {
            continue;
        }
        by_conv
            .entry(conv_id)
            .or_default()
            .insert(mid.to_string(), parsed);
    }

    let mut topics: Vec<Value> = Vec::new();
    for (conversation_id, by_msg_id) in by_conv {
        let conv = cached_convs.get(&conversation_id);
        let conv_title = conv
            .and_then(|c| non_empty_str(c, "title"))
            .map(|t| {
                if is_raw_im_identifier(t) {
                    users_by_id
                        .get(t.trim())
                        .cloned()
                        .unwrap_or_else(|| t.to_string())
                } else {
                    t.to_string()
                }
            })
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| conversation_id.clone());
        let conv_type = conv
            .and_then(|c| non_empty_str(c, "type"))
            .unwrap_or("group")
            .to_string();
        let chat_mode = conv
            .and_then(|c| non_empty_str(c, "chatMode"))
            .map(ToString::to_string);

        let mut buckets: HashMap<String, Vec<&Value>> = HashMap::new();
        for msg in by_msg_id.values() {
            let msg_id = msg.get("messageId").and_then(Value::as_str).unwrap_or("");
            let root_id = non_empty_str(msg, "rootId");
            let thread_id = non_empty_str(msg, "threadId");
            let reply_count = msg
                .get("threadReplyCount")
                .and_then(Value::as_i64)
                .unwrap_or(0);
            let has_latest = msg.get("threadLatestReply").is_some_and(|v| !v.is_null());
            let is_participant = thread_id.is_some()
                || reply_count > 0
                || has_latest
                || root_id.is_some_and(|rid| rid != msg_id);
            if !is_participant {
                continue;
            }
            let root_thread_id =
                root_id.and_then(|rid| by_msg_id.get(rid).and_then(|rm| non_empty_str(rm, "threadId")));
            let resolved_thread_id = thread_id
                .or(root_thread_id)
                .or(root_id)
                .unwrap_or(msg_id)
                .to_string();
            buckets.entry(resolved_thread_id).or_default().push(msg);
        }

        for (thread_id, mut group) in buckets {
            group.sort_by_key(|m| msg_created_at(m));
            let referenced_root_id = group
                .iter()
                .find_map(|m| {
                    let mid = m.get("messageId").and_then(Value::as_str).unwrap_or("");
                    non_empty_str(m, "rootId").filter(|rid| *rid != mid)
                });
            let Some(root_message) = group
                .iter()
                .copied()
                .find(|m| {
                    let mid = m.get("messageId").and_then(Value::as_str).unwrap_or("");
                    let rid = non_empty_str(m, "rootId");
                    rid.is_none() || rid == Some(mid)
                })
                .or_else(|| referenced_root_id.and_then(|rid| by_msg_id.get(rid)))
                .or_else(|| group.first().copied())
            else {
                continue;
            };
            let root_mid = root_message
                .get("messageId")
                .and_then(Value::as_str)
                .unwrap_or("");
            let replies: Vec<&Value> = group
                .iter()
                .copied()
                .filter(|m| m.get("messageId").and_then(Value::as_str) != Some(root_mid))
                .collect();

            let latest_from_replies = replies.last().map(|r| {
                let s_name = resolve_sender_name_from_map(
                    &users_by_id,
                    &open_bot_by_id,
                    non_empty_str(r, "senderId"),
                    non_empty_str(r, "senderName"),
                    r.get("mine").and_then(Value::as_bool).unwrap_or(false),
                    non_empty_str(r, "openBotId"),
                )
                .unwrap_or_default();
                let raw_text = r.get("text").and_then(Value::as_str).unwrap_or("");
                json!({
                    "senderName": s_name,
                    "text": clean_lark_html_text(raw_text),
                    "createdAt": msg_created_at(r),
                })
            });

            let root_latest = root_message
                .get("threadLatestReply")
                .filter(|v| v.is_object())
                .map(|lr| {
                    let s_name = resolve_sender_name_from_map(
                        &users_by_id,
                        &open_bot_by_id,
                        None,
                        non_empty_str(lr, "senderName"),
                        false,
                        None,
                    )
                    .unwrap_or_default();
                    let raw_text = lr.get("text").and_then(Value::as_str).unwrap_or("");
                    json!({
                        "senderName": s_name,
                        "text": clean_lark_html_text(raw_text),
                        "createdAt": msg_created_at(lr),
                    })
                });

            let latest_reply = match (latest_from_replies, root_latest) {
                (Some(from_rep), Some(from_root)) => {
                    if msg_created_at(&from_rep) >= msg_created_at(&from_root) {
                        Some(from_rep)
                    } else {
                        Some(from_root)
                    }
                }
                (Some(from_rep), None) => Some(from_rep),
                (None, Some(from_root)) => Some(from_root),
                (None, None) => None,
            };

            let root_count = root_message
                .get("threadReplyCount")
                .and_then(Value::as_i64)
                .unwrap_or(0);
            let reply_count = root_count
                .max(replies.len() as i64)
                .max(if latest_reply.is_some() { 1 } else { 0 });
            let latest_ts = latest_reply.as_ref().map(msg_created_at).unwrap_or(0);
            let last_activity_at = msg_created_at(root_message).max(latest_ts);

            let mut item = Map::new();
            item.insert("channel".to_string(), json!("lark"));
            item.insert(
                "conversationId".to_string(),
                Value::String(conversation_id.clone()),
            );
            item.insert("conversationTitle".to_string(), Value::String(conv_title.clone()));
            item.insert("conversationType".to_string(), Value::String(conv_type.clone()));
            if let Some(ref mode) = chat_mode {
                item.insert("chatMode".to_string(), Value::String(mode.clone()));
            }
            item.insert("threadId".to_string(), Value::String(thread_id));
            item.insert("rootMessage".to_string(), root_message.clone());
            item.insert("replyCount".to_string(), json!(reply_count));
            if let Some(lr) = latest_reply {
                item.insert("latestReply".to_string(), lr);
            }
            item.insert("lastActivityAt".to_string(), json!(last_activity_at));
            topics.push(Value::Object(item));
        }
    }

    topics.sort_by_key(|t| {
        std::cmp::Reverse(
            t.get("lastActivityAt")
                .and_then(Value::as_i64)
                .unwrap_or(0),
        )
    });
    topics.truncate(limit);

    Ok(json!({ "topics": topics }))
}

fn req_str<'a>(v: &'a Value, key: &str) -> Result<&'a str, String> {
    v.get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| format!("missing required string '{key}'"))
}
