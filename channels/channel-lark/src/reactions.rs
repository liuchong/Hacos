use crate::auth_bridge::LarkAuthBridgeService;
use crate::cache::LarkCacheService;
use crate::openapi::handle_openapi_action;
use crate::profiles::{LarkProfileService, ProfileRuntimeCtx, SyncAccumulator};
use reqwest::Client;
use serde_json::{Map, Value, json};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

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

#[derive(Default)]
struct ReactionDbState {
    read_forbidden: bool,
    checked_at: HashMap<String, i64>,
    throttle_epoch: u64,
}

#[derive(Default)]
pub struct LarkReactionService {
    dbs: Mutex<HashMap<PathBuf, Arc<Mutex<ReactionDbState>>>>,
}

pub(crate) struct ReactionDeltaInput<'a> {
    pub action: &'a str,
    pub emoji: &'a str,
    pub reaction_id: Option<&'a str>,
    pub operator_id: Option<&'a str>,
    pub operator_name: Option<&'a str>,
    pub self_open_id: Option<&'a str>,
    pub is_self: Option<bool>,
}

pub(crate) fn normalize_reactions(
    raw: &[Value],
    self_open_id: &str,
    resolve_name: impl Fn(&str) -> Option<String>,
) -> Vec<Value> {
    if raw.is_empty() {
        return Vec::new();
    }

    #[derive(Clone)]
    struct Bucket {
        emoji: String,
        count: i64,
        mine: bool,
        reaction_id: Option<String>,
        users: Vec<(String, Option<String>)>,
    }

    let mut order: Vec<String> = Vec::new();
    let mut by_emoji: HashMap<String, Bucket> = HashMap::new();

    for item in raw {
        let Some(emoji) = item
            .pointer("/reaction_type/emoji_type")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let operator_id = item
            .pointer("/operator/operator_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        let raw_rid = item
            .get("reaction_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());

        let bucket = by_emoji.entry(emoji.to_string()).or_insert_with(|| {
            order.push(emoji.to_string());
            Bucket {
                emoji: emoji.to_string(),
                count: 0,
                mine: false,
                reaction_id: None,
                users: Vec::new(),
            }
        });

        bucket.count += 1;
        if !operator_id.is_empty() {
            let resolved_name = resolve_name(operator_id).or_else(|| {
                if !self_open_id.is_empty() && operator_id == self_open_id {
                    Some("我".to_string())
                } else {
                    None
                }
            });
            if !bucket.users.iter().any(|(id, _)| id == operator_id) {
                bucket.users.push((operator_id.to_string(), resolved_name));
            }
        }
        if !operator_id.is_empty() && !self_open_id.is_empty() && operator_id == self_open_id {
            bucket.mine = true;
            if let Some(rid) = raw_rid {
                bucket.reaction_id = Some(rid.to_string());
            }
        } else if bucket.reaction_id.is_none()
            && let Some(rid) = raw_rid
        {
            bucket.reaction_id = Some(rid.to_string());
        }
    }

    order
        .into_iter()
        .filter_map(|key| by_emoji.remove(&key))
        .map(|b| {
            let mut obj = Map::new();
            obj.insert("emoji".to_string(), json!(b.emoji));
            obj.insert("count".to_string(), json!(b.count));
            obj.insert("mine".to_string(), json!(b.mine));
            if let Some(rid) = b.reaction_id {
                obj.insert("reactionId".to_string(), json!(rid));
            }
            if !b.users.is_empty() {
                let users_json: Vec<Value> = b
                    .users
                    .into_iter()
                    .map(|(id, name)| {
                        let mut u = Map::new();
                        u.insert("id".to_string(), json!(id));
                        if let Some(nm) = name {
                            u.insert("name".to_string(), json!(nm));
                        }
                        Value::Object(u)
                    })
                    .collect();
                obj.insert("users".to_string(), Value::Array(users_json));
            }
            Value::Object(obj)
        })
        .collect()
}

pub(crate) fn reactions_equal(a: &[Value], b: &[Value]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b.iter()).all(|(ra, rb)| {
        ra.get("emoji").and_then(Value::as_str) == rb.get("emoji").and_then(Value::as_str)
            && ra.get("count").and_then(Value::as_i64) == rb.get("count").and_then(Value::as_i64)
            && ra.get("mine").and_then(Value::as_bool).unwrap_or(false)
                == rb.get("mine").and_then(Value::as_bool).unwrap_or(false)
            && ra.get("reactionId").and_then(Value::as_str).unwrap_or("")
                == rb.get("reactionId").and_then(Value::as_str).unwrap_or("")
            && ra
                .get("users")
                .and_then(Value::as_array)
                .map_or(0, Vec::len)
                == rb
                    .get("users")
                    .and_then(Value::as_array)
                    .map_or(0, Vec::len)
    })
}

pub(crate) fn apply_lark_reaction_delta(
    current: &[Value],
    delta: &ReactionDeltaInput<'_>,
) -> Vec<Value> {
    let emoji = delta.emoji.trim();
    let mut list: Vec<Value> = current.to_vec();
    if emoji.is_empty() {
        return list;
    }

    let idx = list.iter().position(|item| {
        item.get("emoji")
            .and_then(Value::as_str)
            .is_some_and(|e| e.eq_ignore_ascii_case(emoji))
    });

    let operator_id = delta.operator_id.map(str::trim).filter(|s| !s.is_empty());
    let self_open_id = delta.self_open_id.map(str::trim).filter(|s| !s.is_empty());
    let is_self = delta
        .is_self
        .unwrap_or_else(|| match (operator_id, self_open_id) {
            (Some(op), Some(me)) => op == me,
            _ => false,
        });
    let reaction_id = delta.reaction_id.map(str::trim).filter(|s| !s.is_empty());
    let operator_name = delta.operator_name.map(str::trim).filter(|s| !s.is_empty());

    if delta.action == "add" {
        let Some(pos) = idx else {
            let mut created = Map::new();
            created.insert("emoji".to_string(), json!(emoji));
            created.insert("count".to_string(), json!(1));
            created.insert("mine".to_string(), json!(is_self));
            if let Some(rid) = reaction_id {
                created.insert("reactionId".to_string(), json!(rid));
            }
            if let Some(op) = operator_id {
                let mut u = Map::new();
                u.insert("id".to_string(), json!(op));
                if let Some(nm) = operator_name {
                    u.insert("name".to_string(), json!(nm));
                }
                created.insert("users".to_string(), Value::Array(vec![Value::Object(u)]));
            }
            list.push(Value::Object(created));
            return list;
        };

        let existing = list[pos].clone();
        let existing_rid = existing
            .get("reactionId")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty());
        let existing_mine = existing
            .get("mine")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let existing_count = existing.get("count").and_then(Value::as_i64).unwrap_or(0);
        let mut next_users: Vec<Value> = existing
            .get("users")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();

        let has_same_rid = reaction_id.is_some() && existing_rid == reaction_id;
        let has_same_operator = operator_id.is_some_and(|op| {
            next_users
                .iter()
                .any(|u| u.get("id").and_then(Value::as_str) == Some(op))
        });
        let already_optimistic_self = is_self && existing_mine;

        if let Some(op) = operator_id {
            if let Some(u_idx) = next_users
                .iter()
                .position(|u| u.get("id").and_then(Value::as_str) == Some(op))
            {
                let has_name = next_users[u_idx]
                    .get("name")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty());
                if !has_name
                    && let Some(nm) = operator_name
                    && let Some(obj) = next_users[u_idx].as_object_mut()
                {
                    obj.insert("name".to_string(), json!(nm));
                }
            } else {
                let mut u = Map::new();
                u.insert("id".to_string(), json!(op));
                if let Some(nm) = operator_name {
                    u.insert("name".to_string(), json!(nm));
                }
                next_users.push(Value::Object(u));
            }
        }

        let duplicate = has_same_rid || has_same_operator || already_optimistic_self;
        let next_count = if duplicate {
            existing_count
        } else {
            existing_count + 1
        };
        let next_rid = if is_self {
            reaction_id.or(existing_rid)
        } else {
            existing_rid.or(reaction_id)
        };

        let mut next_obj = existing.as_object().cloned().unwrap_or_default();
        next_obj.insert("count".to_string(), json!(next_count));
        next_obj.insert("mine".to_string(), json!(existing_mine || is_self));
        if let Some(rid) = next_rid {
            next_obj.insert("reactionId".to_string(), json!(rid));
        } else {
            next_obj.remove("reactionId");
        }
        if !next_users.is_empty() {
            next_obj.insert("users".to_string(), Value::Array(next_users));
        }
        list[pos] = Value::Object(next_obj);
        return list;
    }

    // action == "remove"
    let Some(pos) = idx else {
        return list;
    };
    let existing = list[pos].clone();
    let existing_mine = existing
        .get("mine")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if is_self && !existing_mine {
        return list;
    }
    let existing_count = existing.get("count").and_then(Value::as_i64).unwrap_or(0);
    let prev_users: Vec<Value> = existing
        .get("users")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if !is_self
        && let Some(op) = operator_id
        && (prev_users.len() as i64) >= existing_count
        && !prev_users
            .iter()
            .any(|u| u.get("id").and_then(Value::as_str) == Some(op))
    {
        return list;
    }

    let next_users: Vec<Value> = if let Some(op) = operator_id {
        prev_users
            .into_iter()
            .filter(|u| u.get("id").and_then(Value::as_str) != Some(op))
            .collect()
    } else {
        prev_users
    };
    let next_count = (existing_count - 1).max(0);
    if next_count <= 0 {
        list.remove(pos);
        return list;
    }

    let next_mine = if is_self { false } else { existing_mine };
    let existing_rid = existing
        .get("reactionId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    let next_rid = if is_self || (reaction_id.is_some() && existing_rid == reaction_id) {
        None
    } else {
        existing_rid.map(ToString::to_string)
    };

    let mut next_obj = existing.as_object().cloned().unwrap_or_default();
    next_obj.insert("count".to_string(), json!(next_count));
    next_obj.insert("mine".to_string(), json!(next_mine));
    if let Some(rid) = next_rid {
        next_obj.insert("reactionId".to_string(), json!(rid));
    } else {
        next_obj.remove("reactionId");
    }
    if next_users.is_empty() {
        next_obj.remove("users");
    } else {
        next_obj.insert("users".to_string(), Value::Array(next_users));
    }
    list[pos] = Value::Object(next_obj);
    list
}

fn find_cached_message(
    cache: &LarkCacheService,
    db_path: &str,
    message_id: &str,
    conversation_id: Option<&str>,
) -> Result<Option<Value>, String> {
    if let Some(cid) = conversation_id.map(str::trim).filter(|s| !s.is_empty())
        && let Some(raw) = cache.get_message_payload_in_conv(db_path, cid, message_id)?
        && let Ok(parsed) = serde_json::from_str::<Value>(&raw)
    {
        return Ok(Some(parsed));
    }
    if let Some(raw) = cache.get_message_payload(db_path, message_id)?
        && let Ok(parsed) = serde_json::from_str::<Value>(&raw)
    {
        return Ok(Some(parsed));
    }
    Ok(None)
}

fn upsert_single_cached_message(cache: &LarkCacheService, db_path: &str, msg: &Value) -> Result<(), String> {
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
        return Ok(());
    }
    let created_at = msg.get("createdAt").and_then(Value::as_i64).unwrap_or(0);
    let seq = msg.get("seq").and_then(Value::as_i64).unwrap_or(0);
    let encoded = serde_json::to_string(msg).map_err(|e| e.to_string())?;
    cache.upsert_messages_batch(db_path, &[(mid, cid, created_at, seq, encoded)], false)
}

impl LarkReactionService {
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

    fn state_for(&self, db_path: &str) -> Result<Arc<Mutex<ReactionDbState>>, String> {
        let key = PathBuf::from(db_path);
        let mut guard = self
            .dbs
            .lock()
            .map_err(|_| "lark reactions mutex poisoned".to_string())?;
        if let Some(existing) = guard.get(&key) {
            return Ok(Arc::clone(existing));
        }
        let created = Arc::new(Mutex::new(ReactionDbState::default()));
        guard.insert(key, Arc::clone(&created));
        Ok(created)
    }

    pub async fn handle_action(
        &self,
        http: &Client,
        cache: &LarkCacheService,
        auth: &LarkAuthBridgeService,
        profiles: &LarkProfileService,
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

        profiles.ensure_hydrated(cache, db_path)?;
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
            "reactions.hydrate" => {
                self.handle_hydrate(&rctx, &state_arc, payload, profiles, &mut sync)
                    .await
            }
            "reactions.toggle" => {
                self.handle_toggle(&rctx, &state_arc, payload, profiles, &mut sync)
                    .await
            }
            "reactions.applyWsEvent" => {
                self.handle_apply_ws_event(&rctx, &state_arc, payload, profiles, &mut sync)
                    .await
            }
            other => Err(format!("unknown lark reactions action: {other}")),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn hydrate_in_place(
        &self,
        rctx: &ProfileRuntimeCtx<'_>,
        messages: &[Value],
        limit: usize,
        min_interval_ms: i64,
        req_epoch: u64,
        profiles: &LarkProfileService,
        sync: &mut SyncAccumulator,
    ) -> Result<HashMap<String, Vec<Value>>, String> {
        let state_arc = self.state_for(rctx.db_path)?;
        let res = self
            .hydrate_inner(
                rctx,
                &state_arc,
                messages,
                limit.max(1),
                min_interval_ms,
                req_epoch,
                profiles,
                sync,
            )
            .await?;
        let mut by_id = HashMap::new();
        for item in res {
            if let Some(mid) = item.get("messageId").and_then(Value::as_str)
                && let Some(rx) = item.get("reactions").and_then(Value::as_array)
            {
                by_id.insert(mid.to_string(), rx.clone());
            }
        }
        Ok(by_id)
    }

    async fn handle_hydrate(
        &self,
        rctx: &ProfileRuntimeCtx<'_>,
        state_arc: &Arc<Mutex<ReactionDbState>>,
        payload: &Value,
        profiles: &LarkProfileService,
        sync: &mut SyncAccumulator,
    ) -> Result<Value, String> {
        let limit = payload
            .get("limit")
            .and_then(Value::as_u64)
            .unwrap_or(12)
            .max(1) as usize;
        let min_interval_ms = payload
            .get("minIntervalMs")
            .and_then(Value::as_i64)
            .unwrap_or(4_000);
        let req_epoch = payload
            .get("throttleEpoch")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let raw_msgs = payload
            .get("messages")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();

        let updates = self
            .hydrate_inner(
                rctx,
                state_arc,
                &raw_msgs,
                limit,
                min_interval_ms,
                req_epoch,
                profiles,
                sync,
            )
            .await?;

        let mut out = Map::new();
        out.insert("updates".to_string(), Value::Array(updates));
        sync.merge_into(&mut out);
        Ok(Value::Object(out))
    }

    #[allow(clippy::too_many_arguments)]
    async fn hydrate_inner(
        &self,
        rctx: &ProfileRuntimeCtx<'_>,
        state_arc: &Arc<Mutex<ReactionDbState>>,
        raw_msgs: &[Value],
        limit: usize,
        min_interval_ms: i64,
        req_epoch: u64,
        profiles: &LarkProfileService,
        sync: &mut SyncAccumulator,
    ) -> Result<Vec<Value>, String> {
        if raw_msgs.is_empty() {
            return Ok(Vec::new());
        }

        let now = now_ms();
        let candidates: Vec<(String, i64, Option<String>)> = {
            let mut st = state_arc
                .lock()
                .map_err(|_| "lark reaction state mutex poisoned".to_string())?;
            if req_epoch != st.throttle_epoch {
                st.checked_at.clear();
                st.throttle_epoch = req_epoch;
            }
            if st.read_forbidden {
                return Ok(Vec::new());
            }
            let mut filtered: Vec<(String, i64, Option<String>)> = raw_msgs
                .iter()
                .filter_map(|m| {
                    if m.get("status").and_then(Value::as_str) == Some("recalled") {
                        return None;
                    }
                    let mid = opt_str(m, "messageId")?;
                    if mid.starts_with("local_") {
                        return None;
                    }
                    let created_at = m.get("createdAt").and_then(Value::as_i64).unwrap_or(0);
                    let conv_id = opt_str(m, "conversationId").map(ToString::to_string);
                    Some((mid.to_string(), created_at, conv_id))
                })
                .collect();
            filtered.sort_by_key(|a| std::cmp::Reverse(a.1));
            filtered
                .into_iter()
                .filter(|(mid, _, _)| {
                    now - st.checked_at.get(mid).copied().unwrap_or(0) >= min_interval_ms
                })
                .take(limit)
                .collect()
        };

        if candidates.is_empty() {
            return Ok(Vec::new());
        }

        let token = match rctx
            .auth
            .ensure_access_token_json(
                rctx.http,
                rctx.file_path,
                rctx.api_origin,
                rctx.accounts_origin,
            )
            .await
        {
            Ok(res) => res
                .get("token")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            Err(_) => {
                return Ok(Vec::new());
            }
        };

        let message_ids: Vec<&str> = candidates.iter().map(|(id, _, _)| id.as_str()).collect();
        let Ok(batch) = handle_openapi_action(
            rctx.http,
            "reactions.listBatch",
            &json!({
                "apiOrigin": rctx.api_origin,
                "accessToken": token,
                "messageIds": message_ids,
            }),
        )
        .await
        else {
            return Ok(Vec::new());
        };

        let forbidden = batch
            .get("forbidden")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let results_obj = batch
            .get("results")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();

        let checked_at = now_ms();
        {
            let mut st = state_arc
                .lock()
                .map_err(|_| "lark reaction state mutex poisoned".to_string())?;
            if forbidden {
                st.read_forbidden = true;
            }
            for mid in results_obj.keys() {
                st.checked_at.insert(mid.clone(), checked_at);
            }
        }

        if results_obj.is_empty() {
            return Ok(Vec::new());
        }

        let mut unknown_operator_ids: Vec<String> = Vec::new();
        for val in results_obj.values() {
            if let Some(arr) = val.as_array() {
                for item in arr {
                    if let Some(op_id) = item
                        .pointer("/operator/operator_id")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| {
                            !s.is_empty()
                                && s.starts_with("ou_")
                                && *s != rctx.self_open_id
                                && !profiles.has_user_name(rctx.db_path, s)
                        })
                    {
                        unknown_operator_ids.push(op_id.to_string());
                    }
                }
            }
        }

        if !unknown_operator_ids.is_empty() {
            if let Some(conv_id) = candidates.iter().find_map(|(_, _, c)| c.as_deref()) {
                let _ = profiles
                    .resolve_chat_members_in_place(rctx, conv_id, sync)
                    .await;
            }
            let still_missing: Vec<String> = unknown_operator_ids
                .into_iter()
                .filter(|id| !profiles.has_user_name(rctx.db_path, id))
                .collect();
            if !still_missing.is_empty() {
                let _ = profiles
                    .resolve_user_names_in_place(rctx, &still_missing, sync)
                    .await;
            }
        }

        let mut updates: Vec<Value> = Vec::new();
        for (mid, _, _) in &candidates {
            let Some(items_val) = results_obj.get(mid) else {
                continue;
            };
            let items = items_val.as_array().map(Vec::as_slice).unwrap_or(&[]);
            let normalized = normalize_reactions(items, rctx.self_open_id, |id| {
                profiles.lookup_user_name(rctx.db_path, id)
            });
            updates.push(json!({
                "messageId": mid,
                "reactions": normalized,
            }));
        }

        Ok(updates)
    }

    async fn handle_toggle(
        &self,
        rctx: &ProfileRuntimeCtx<'_>,
        state_arc: &Arc<Mutex<ReactionDbState>>,
        payload: &Value,
        profiles: &LarkProfileService,
        sync: &mut SyncAccumulator,
    ) -> Result<Value, String> {
        let conversation_id = opt_str(payload, "conversationId").unwrap_or("");
        let message_id = req_str(payload, "messageId")?;
        let emoji = req_str(payload, "emoji")?;
        let add = payload.get("add").and_then(Value::as_bool).unwrap_or(false);
        let explicit_rid = opt_str(payload, "reactionId").map(ToString::to_string);
        let fallback_base_code = opt_str(payload, "fallbackBaseCode")
            .map(ToString::to_string)
            .or_else(|| crate::emoji::resolve_lark_emoji_fallback_base_code(emoji));

        if add {
            let token_res = rctx
                .auth
                .ensure_access_token_json(
                    rctx.http,
                    rctx.file_path,
                    rctx.api_origin,
                    rctx.accounts_origin,
                )
                .await?;
            let token = token_res
                .get("token")
                .and_then(Value::as_str)
                .unwrap_or("");
            let res = handle_openapi_action(
                rctx.http,
                "reactions.add",
                &json!({
                    "apiOrigin": rctx.api_origin,
                    "accessToken": token,
                    "messageId": message_id,
                    "emoji": emoji,
                    "fallbackBaseCode": fallback_base_code,
                }),
            )
            .await?;

            if let Ok(mut st) = state_arc.lock() {
                st.checked_at.insert(message_id.to_string(), now_ms());
            }

            let updated_message = if let Some(mut existing) = find_cached_message(
                rctx.cache,
                rctx.db_path,
                message_id,
                (!conversation_id.is_empty()).then_some(conversation_id),
            )? {
                let sent_emoji = opt_str(&res, "sentEmoji").unwrap_or(emoji);
                let rid = opt_str(&res, "reactionId");
                let self_name = if !rctx.self_open_id.is_empty() {
                    profiles
                        .lookup_user_name(rctx.db_path, rctx.self_open_id)
                        .unwrap_or_else(|| "我".to_string())
                } else {
                    "我".to_string()
                };
                let cur_reactions = existing
                    .get("reactions")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let next_reactions = apply_lark_reaction_delta(
                    &cur_reactions,
                    &ReactionDeltaInput {
                        action: "add",
                        emoji: sent_emoji,
                        reaction_id: rid,
                        operator_id: (!rctx.self_open_id.is_empty())
                            .then_some(rctx.self_open_id),
                        operator_name: Some(&self_name),
                        self_open_id: (!rctx.self_open_id.is_empty())
                            .then_some(rctx.self_open_id),
                        is_self: Some(true),
                    },
                );
                if let Some(obj) = existing.as_object_mut() {
                    obj.insert("reactions".to_string(), Value::Array(next_reactions));
                }
                upsert_single_cached_message(rctx.cache, rctx.db_path, &existing)?;
                Some(existing)
            } else {
                None
            };

            let mut out = Map::new();
            out.insert(
                "updatedMessage".to_string(),
                updated_message.unwrap_or(Value::Null),
            );
            sync.merge_into(&mut out);
            return Ok(Value::Object(out));
        }

        let existing_opt = find_cached_message(
            rctx.cache,
            rctx.db_path,
            message_id,
            (!conversation_id.is_empty()).then_some(conversation_id),
        )?;
        let known_rid = explicit_rid.or_else(|| {
            existing_opt
                .as_ref()
                .and_then(|msg| msg.get("reactions").and_then(Value::as_array))
                .and_then(|arr| {
                    arr.iter().find_map(|r| {
                        let e_ok = r
                            .get("emoji")
                            .and_then(Value::as_str)
                            .is_some_and(|e| e.eq_ignore_ascii_case(emoji));
                        let mine_ok = r.get("mine").and_then(Value::as_bool).unwrap_or(false);
                        if e_ok && mine_ok {
                            r.get("reactionId")
                                .and_then(Value::as_str)
                                .map(ToString::to_string)
                        } else {
                            None
                        }
                    })
                })
        });

        let token_res = rctx
            .auth
            .ensure_access_token_json(
                rctx.http,
                rctx.file_path,
                rctx.api_origin,
                rctx.accounts_origin,
            )
            .await?;
        let token = token_res
            .get("token")
            .and_then(Value::as_str)
            .unwrap_or("");
        let del_res = handle_openapi_action(
            rctx.http,
            "reactions.delete",
            &json!({
                "apiOrigin": rctx.api_origin,
                "accessToken": token,
                "messageId": message_id,
                "reactionId": known_rid,
                "emoji": emoji,
                "selfOpenId": (!rctx.self_open_id.is_empty()).then_some(rctx.self_open_id),
            }),
        )
        .await?;

        let deleted = del_res
            .get("deleted")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let deleted_rid = opt_str(&del_res, "reactionId");
        let updated_message = if deleted && let Some(del_rid) = deleted_rid {
            if let Ok(mut st) = state_arc.lock() {
                st.checked_at.insert(message_id.to_string(), now_ms());
            }
            if let Some(mut existing) = existing_opt {
                let cur_reactions = existing
                    .get("reactions")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let next_reactions = apply_lark_reaction_delta(
                    &cur_reactions,
                    &ReactionDeltaInput {
                        action: "remove",
                        emoji,
                        reaction_id: Some(del_rid),
                        operator_id: (!rctx.self_open_id.is_empty())
                            .then_some(rctx.self_open_id),
                        operator_name: None,
                        self_open_id: (!rctx.self_open_id.is_empty())
                            .then_some(rctx.self_open_id),
                        is_self: Some(true),
                    },
                );
                if let Some(obj) = existing.as_object_mut() {
                    obj.insert("reactions".to_string(), Value::Array(next_reactions));
                }
                upsert_single_cached_message(rctx.cache, rctx.db_path, &existing)?;
                Some(existing)
            } else {
                None
            }
        } else {
            None
        };

        let mut out = Map::new();
        out.insert(
            "updatedMessage".to_string(),
            updated_message.unwrap_or(Value::Null),
        );
        sync.merge_into(&mut out);
        Ok(Value::Object(out))
    }

    async fn handle_apply_ws_event(
        &self,
        rctx: &ProfileRuntimeCtx<'_>,
        state_arc: &Arc<Mutex<ReactionDbState>>,
        payload: &Value,
        profiles: &LarkProfileService,
        sync: &mut SyncAccumulator,
    ) -> Result<Value, String> {
        let event_type = req_str(payload, "eventType")?;
        let event = payload.get("event").unwrap_or(&Value::Null);
        let Some(message_id) = opt_str(event, "message_id") else {
            return Ok(json!({ "updatedMessage": null }));
        };
        let Some(emoji) = event
            .pointer("/reaction_type/emoji_type")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return Ok(json!({ "updatedMessage": null }));
        };

        let chat_id_opt = opt_str(event, "chat_id");
        let Some(mut existing) =
            find_cached_message(rctx.cache, rctx.db_path, message_id, chat_id_opt)?
        else {
            return Ok(json!({ "updatedMessage": null }));
        };
        if existing.get("status").and_then(Value::as_str) == Some("recalled") {
            return Ok(json!({ "updatedMessage": null }));
        }

        let operator_id = event
            .pointer("/user_id/open_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                event
                    .pointer("/user_id/user_id")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            })
            .or_else(|| {
                event
                    .pointer("/operator/operator_id")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            })
            .or_else(|| opt_str(event, "app_id"));

        if let Some(op) = operator_id
            && op.starts_with("ou_")
            && op != rctx.self_open_id
            && !profiles.has_user_name(rctx.db_path, op)
        {
            if let Some(cid) = opt_str(&existing, "conversationId") {
                let _ = profiles
                    .resolve_chat_members_in_place(rctx, cid, sync)
                    .await;
            }
            if !profiles.has_user_name(rctx.db_path, op) {
                let _ = profiles
                    .resolve_user_names_in_place(rctx, &[op.to_string()], sync)
                    .await;
            }
        }

        let operator_name = operator_id.and_then(|op| {
            profiles.lookup_user_name(rctx.db_path, op).or_else(|| {
                if op == rctx.self_open_id {
                    Some("我".to_string())
                } else {
                    None
                }
            })
        });
        let delta_action = if event_type == "im.message.reaction.created_v1" {
            "add"
        } else {
            "remove"
        };
        let cur_reactions = existing
            .get("reactions")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let next_reactions = apply_lark_reaction_delta(
            &cur_reactions,
            &ReactionDeltaInput {
                action: delta_action,
                emoji,
                reaction_id: opt_str(event, "reaction_id"),
                operator_id,
                operator_name: operator_name.as_deref(),
                self_open_id: (!rctx.self_open_id.is_empty()).then_some(rctx.self_open_id),
                is_self: None,
            },
        );

        if reactions_equal(&cur_reactions, &next_reactions) {
            let mut out = Map::new();
            out.insert("updatedMessage".to_string(), Value::Null);
            sync.merge_into(&mut out);
            return Ok(Value::Object(out));
        }

        if let Some(obj) = existing.as_object_mut() {
            obj.insert("reactions".to_string(), Value::Array(next_reactions));
        }
        if let Ok(mut st) = state_arc.lock() {
            st.checked_at.insert(message_id.to_string(), now_ms());
        }
        upsert_single_cached_message(rctx.cache, rctx.db_path, &existing)?;

        let mut out = Map::new();
        out.insert("updatedMessage".to_string(), existing);
        sync.merge_into(&mut out);
        Ok(Value::Object(out))
    }
}

#[allow(dead_code)]
fn _unused_hashset_marker() -> usize {
    HashSet::<String>::new().len()
}
