use crate::auth_bridge::send_lark_json;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STD;
use futures_util::future::join_all;
use reqwest::{Client, Method};
use serde_json::{Map, Value, json};
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use tokio::sync::{Mutex, Semaphore};

static PART_SEQ: AtomicU64 = AtomicU64::new(1);

fn encode_multipart_form(fields: &[(&str, &str)], file_field: &str, file_name: &str, mime_type: &str, file_bytes: &[u8]) -> (String, Vec<u8>) {
    let seq = PART_SEQ.fetch_add(1, Ordering::Relaxed);
    let boundary = format!("----ChannelMultipartBoundary{seq}");
    let mut body = Vec::with_capacity(file_bytes.len() + 512);

    for (k, v) in fields {
        body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
        body.extend_from_slice(
            format!("Content-Disposition: form-data; name=\"{k}\"\r\n\r\n{v}\r\n").as_bytes(),
        );
    }

    let safe_name = file_name.replace('"', "_");
    body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
    body.extend_from_slice(
        format!(
            "Content-Disposition: form-data; name=\"{file_field}\"; filename=\"{safe_name}\"\r\nContent-Type: {mime_type}\r\n\r\n"
        )
        .as_bytes(),
    );
    body.extend_from_slice(file_bytes);
    body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());

    (format!("multipart/form-data; boundary={boundary}"), body)
}

fn decode_upload_bytes(payload: &Value) -> Result<Vec<u8>, String> {
    if let Some(b64) = payload.get("bytesBase64").and_then(Value::as_str) {
        return BASE64_STD
            .decode(b64)
            .map_err(|e| format!("invalid bytesBase64: {e}"));
    }
    if let Some(file_path) = payload
        .get("filePath")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        return std::fs::read(file_path).map_err(|e| format!("failed to read upload file: {e}"));
    }
    Err("missing bytesBase64 or filePath".to_string())
}

pub(crate) async fn upload_image_bytes(
    http: &Client,
    api_origin: &str,
    access_token: &str,
    file_name: &str,
    mime_type: &str,
    bytes: &[u8],
) -> Result<String, String> {
    let origin = api_origin.trim_end_matches('/');
    let (content_type, body) = encode_multipart_form(
        &[("image_type", "message")],
        "image",
        file_name,
        mime_type,
        bytes,
    );
    let url = format!("{origin}/open-apis/im/v1/images");
    let uploaded = send_lark_json(
        http.post(url)
            .header("authorization", format!("Bearer {access_token}"))
            .header("accept", "application/json")
            .header("content-type", content_type)
            .body(body),
        false,
    )
    .await?;
    uploaded
        .get("data")
        .and_then(|d| d.get("image_key"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .ok_or_else(|| format!("上传图片失败: {file_name}"))
}

pub(crate) struct FileUploadMeta<'a> {
    pub file_name: &'a str,
    pub file_type: &'a str,
    pub mime_type: &'a str,
    pub duration_ms: Option<f64>,
}

pub(crate) async fn upload_file_bytes(
    http: &Client,
    api_origin: &str,
    access_token: &str,
    meta: FileUploadMeta<'_>,
    bytes: &[u8],
) -> Result<String, String> {
    let origin = api_origin.trim_end_matches('/');
    let dur_str = meta
        .duration_ms
        .filter(|v| v.is_finite() && *v > 0.0)
        .map(|v| (v.round() as i64).to_string());
    let mut fields = vec![("file_type", meta.file_type), ("file_name", meta.file_name)];
    if let Some(ref d) = dur_str {
        fields.push(("duration", d.as_str()));
    }
    let (content_type, body) = encode_multipart_form(&fields, "file", meta.file_name, meta.mime_type, bytes);
    let url = format!("{origin}/open-apis/im/v1/files");
    let uploaded = send_lark_json(
        http.post(url)
            .header("authorization", format!("Bearer {access_token}"))
            .header("accept", "application/json")
            .header("content-type", content_type)
            .body(body),
        false,
    )
    .await?;
    uploaded
        .get("data")
        .and_then(|d| d.get("file_key"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .ok_or_else(|| format!("上传文件失败: {}", meta.file_name))
}

pub async fn handle_openapi_action(
    http: &Client,
    action: &str,
    payload: &Value,
) -> Result<Value, String> {
    let api_origin = req_str(payload, "apiOrigin")?.trim_end_matches('/');
    let access_token = req_str(payload, "accessToken")?;

    match action {
        "media.uploadImage" => {
            let file_name = req_str(payload, "fileName")?;
            let mime_type = payload
                .get("mimeType")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or("image/png");
            let bytes = decode_upload_bytes(payload)?;
            let key = upload_image_bytes(http, api_origin, access_token, file_name, mime_type, &bytes)
                .await?;
            Ok(json!({ "imageKey": key }))
        }
        "media.uploadFile" => {
            let file_name = req_str(payload, "fileName")?;
            let file_type = req_str(payload, "fileType")?;
            let mime_type = payload
                .get("mimeType")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or("application/octet-stream");
            let bytes = decode_upload_bytes(payload)?;
            let duration_ms = payload.get("durationMs").and_then(Value::as_f64);
            let key = upload_file_bytes(
                http,
                api_origin,
                access_token,
                FileUploadMeta {
                    file_name,
                    file_type,
                    mime_type,
                    duration_ms,
                },
                &bytes,
            )
            .await?;
            Ok(json!({ "fileKey": key }))
        }
        "messages.recall" => {
            let message_id = req_str(payload, "messageId")?;
            let url = format!(
                "{api_origin}/open-apis/im/v1/messages/{}",
                urlencoding::encode(message_id)
            );
            let _ = send_lark_json(
                http.delete(url)
                    .header("authorization", format!("Bearer {access_token}"))
                    .header("accept", "application/json"),
                false,
            )
            .await?;
            Ok(json!({ "ok": true }))
        }
        "reactions.add" => {
            let message_id = req_str(payload, "messageId")?;
            let emoji = req_str(payload, "emoji")?;
            let fallback_base = payload
                .get("fallbackBaseCode")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty() && *s != emoji);
            let url = format!(
                "{api_origin}/open-apis/im/v1/messages/{}/reactions",
                urlencoding::encode(message_id)
            );
            let mut sent_emoji = emoji;
            let res = match send_lark_json(
                http.post(&url)
                    .header("authorization", format!("Bearer {access_token}"))
                    .header("accept", "application/json")
                    .json(&json!({ "reaction_type": { "emoji_type": sent_emoji } })),
                false,
            )
            .await
            {
                Ok(v) => v,
                Err(first_err) => {
                    if let Some(base) = fallback_base {
                        sent_emoji = base;
                        send_lark_json(
                            http.post(&url)
                                .header("authorization", format!("Bearer {access_token}"))
                                .header("accept", "application/json")
                                .json(&json!({ "reaction_type": { "emoji_type": sent_emoji } })),
                            false,
                        )
                        .await?
                    } else {
                        return Err(first_err);
                    }
                }
            };
            let reaction_id = res
                .get("data")
                .and_then(|d| d.get("reaction_id"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            Ok(json!({
                "reactionId": reaction_id,
                "sentEmoji": sent_emoji,
            }))
        }
        "reactions.delete" => {
            let message_id = req_str(payload, "messageId")?;
            let mut reaction_id = payload
                .get("reactionId")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string);

            if reaction_id.is_none()
                && let Some(emoji) = payload
                    .get("emoji")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
            {
                let self_open_id = payload
                    .get("selfOpenId")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty());
                let list_url = format!(
                    "{api_origin}/open-apis/im/v1/messages/{}/reactions?user_id_type=open_id&reaction_type={}&page_size=50",
                    urlencoding::encode(message_id),
                    urlencoding::encode(emoji)
                );
                if let Ok(list_res) = send_lark_json(
                    http.get(list_url)
                        .header("authorization", format!("Bearer {access_token}"))
                        .header("accept", "application/json"),
                    false,
                )
                .await
                    && let Some(items) = list_res
                        .get("data")
                        .and_then(|d| d.get("items"))
                        .and_then(Value::as_array)
                {
                    let matched = items.iter().find(|item| {
                        let has_rid = item
                            .get("reaction_id")
                            .and_then(Value::as_str)
                            .is_some_and(|s| !s.trim().is_empty());
                        if !has_rid {
                            return false;
                        }
                        if let Some(self_id) = self_open_id {
                            item.get("operator")
                                .and_then(|o| o.get("operator_id"))
                                .and_then(Value::as_str)
                                == Some(self_id)
                        } else {
                            item.get("reaction_type")
                                .and_then(|r| r.get("emoji_type"))
                                .and_then(Value::as_str)
                                .is_some_and(|e| e.eq_ignore_ascii_case(emoji))
                        }
                    });
                    reaction_id = matched
                        .and_then(|m| m.get("reaction_id"))
                        .and_then(Value::as_str)
                        .map(|s| s.trim().to_string());
                }
            }

            if let Some(ref rid) = reaction_id {
                let del_url = format!(
                    "{api_origin}/open-apis/im/v1/messages/{}/reactions/{}",
                    urlencoding::encode(message_id),
                    urlencoding::encode(rid)
                );
                let _ = send_lark_json(
                    http.delete(del_url)
                        .header("authorization", format!("Bearer {access_token}"))
                        .header("accept", "application/json"),
                    false,
                )
                .await?;
                Ok(json!({ "deleted": true, "reactionId": rid }))
            } else {
                Ok(json!({ "deleted": false }))
            }
        }
        "openapi.request" => {
            let method_str = req_str(payload, "method")?.to_ascii_uppercase();
            let method = Method::from_bytes(method_str.as_bytes())
                .map_err(|_| format!("unsupported HTTP method '{method_str}'"))?;
            let path_with_query = req_str(payload, "pathWithQuery")?;
            let allow_oauth_error = payload
                .get("allowOAuthError")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let url = format!("{api_origin}{path_with_query}");
            let mut req = http
                .request(method, url)
                .header("authorization", format!("Bearer {access_token}"))
                .header("accept", "application/json");
            if let Some(body) = payload.get("body")
                && !body.is_null()
            {
                req = req.json(body);
            }
            send_lark_json(req, allow_oauth_error).await
        }
        "messages.send" => {
            let receive_id = req_str(payload, "receiveId")?;
            let msg_type = req_str(payload, "msgType")?;
            let content_json = req_content_json(payload)?;
            let uuid = req_str(payload, "uuid")?;
            let url = format!("{api_origin}/open-apis/im/v1/messages?receive_id_type=chat_id");
            let res = send_lark_json(
                http.post(url)
                    .header("authorization", format!("Bearer {access_token}"))
                    .header("accept", "application/json")
                    .json(&json!({
                        "receive_id": receive_id,
                        "msg_type": msg_type,
                        "content": content_json,
                        "uuid": uuid,
                    })),
                false,
            )
            .await?;
            Ok(json!({ "data": res.get("data").cloned().unwrap_or(Value::Null) }))
        }
        "messages.reply" => {
            let reply_to_id = req_str(payload, "replyToMessageId")?;
            let msg_type = req_str(payload, "msgType")?;
            let content_json = req_content_json(payload)?;
            let reply_in_thread = payload
                .get("replyInThread")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let uuid = req_str(payload, "uuid")?;
            let url = format!(
                "{api_origin}/open-apis/im/v1/messages/{}/reply",
                urlencoding::encode(reply_to_id)
            );
            let res = send_lark_json(
                http.post(url)
                    .header("authorization", format!("Bearer {access_token}"))
                    .header("accept", "application/json")
                    .json(&json!({
                        "msg_type": msg_type,
                        "content": content_json,
                        "reply_in_thread": reply_in_thread,
                        "uuid": uuid,
                    })),
                false,
            )
            .await?;
            Ok(json!({ "data": res.get("data").cloned().unwrap_or(Value::Null) }))
        }
        "messages.list" => {
            let conversation_id = req_str(payload, "conversationId")?;
            let limit = payload
                .get("limit")
                .and_then(Value::as_i64)
                .unwrap_or(50)
                .clamp(1, 50);
            let end_time_sec = payload
                .get("beforeTimeMs")
                .and_then(Value::as_f64)
                .filter(|v| v.is_finite() && *v > 0.0)
                .map(|v| ((v / 1000.0).floor() as i64).max(1));
            let end_time_q = end_time_sec
                .map(|sec| format!("&end_time={sec}"))
                .unwrap_or_default();
            let url = format!(
                "{api_origin}/open-apis/im/v1/messages?container_id_type=chat&container_id={}&sort_type=ByCreateTimeDesc&page_size={}{}",
                urlencoding::encode(conversation_id),
                limit,
                end_time_q
            );
            let res = send_lark_json(
                http.get(url)
                    .header("authorization", format!("Bearer {access_token}"))
                    .header("accept", "application/json"),
                false,
            )
            .await?;
            let data = res.get("data");
            Ok(json!({
                "items": data.and_then(|d| d.get("items")).cloned().unwrap_or_else(|| json!([])),
                "hasMore": data.and_then(|d| d.get("has_more")).and_then(Value::as_bool).unwrap_or(false),
                "pageToken": data.and_then(|d| d.get("page_token")).cloned().unwrap_or(Value::Null),
            }))
        }
        "messages.threadList" => {
            let thread_id = req_str(payload, "threadId")?;
            let sort_type = payload
                .get("sortType")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or("ByCreateTimeAsc");
            let limit = payload
                .get("limit")
                .and_then(Value::as_i64)
                .unwrap_or(50)
                .clamp(1, 50);
            let url = format!(
                "{api_origin}/open-apis/im/v1/messages?container_id_type=thread&container_id={}&sort_type={}&page_size={}",
                urlencoding::encode(thread_id),
                urlencoding::encode(sort_type),
                limit
            );
            let res = send_lark_json(
                http.get(url)
                    .header("authorization", format!("Bearer {access_token}"))
                    .header("accept", "application/json"),
                false,
            )
            .await?;
            let data = res.get("data");
            Ok(json!({
                "items": data.and_then(|d| d.get("items")).cloned().unwrap_or_else(|| json!([])),
                "hasMore": data.and_then(|d| d.get("has_more")).and_then(Value::as_bool).unwrap_or(false),
                "pageToken": data.and_then(|d| d.get("page_token")).cloned().unwrap_or(Value::Null),
            }))
        }
        "messages.mget" => {
            let message_ids = collect_unique_strings(payload.get("messageIds"));
            let mut items: Vec<Value> = Vec::new();
            for chunk in message_ids.chunks(50) {
                let mut url = format!(
                    "{api_origin}/open-apis/im/v1/messages/mget?user_id_type=open_id&with_sender_name=true&card_msg_content_type=raw_card_content"
                );
                for id in chunk {
                    url.push_str("&message_ids=");
                    url.push_str(&urlencoding::encode(id));
                }
                if let Ok(res) = send_lark_json(
                    http.get(url)
                        .header("authorization", format!("Bearer {access_token}"))
                        .header("accept", "application/json"),
                    false,
                )
                .await
                    && let Some(chunk_items) = res
                        .get("data")
                        .and_then(|d| d.get("items"))
                        .and_then(Value::as_array)
                {
                    items.extend(chunk_items.iter().cloned());
                }
            }
            Ok(json!({ "items": items }))
        }
        "chats.mute.batchQuery" => {
            let unique = collect_unique_strings(payload.get("chatIds"));
            if unique.is_empty() {
                return Ok(json!({ "muteMap": {} }));
            }
            let chunks: Vec<Vec<String>> = unique.chunks(10).map(|c| c.to_vec()).collect();
            let sem = Arc::new(Semaphore::new(3));
            let mute_map = Arc::new(Mutex::new(Map::new()));
            let url = format!("{api_origin}/open-apis/im/v1/chat_user_setting/batch_query");

            let tasks = chunks.into_iter().map(|chunk| {
                let sem = Arc::clone(&sem);
                let mute_map = Arc::clone(&mute_map);
                let http = http.clone();
                let url = url.clone();
                let token = access_token.to_string();
                async move {
                    let _permit = sem.acquire().await.ok()?;
                    let res = send_lark_json(
                        http.post(url)
                            .header("authorization", format!("Bearer {token}"))
                            .header("accept", "application/json")
                            .json(&json!({ "chat_ids": chunk })),
                        false,
                    )
                    .await
                    .ok()?;
                    let items = res
                        .get("data")
                        .and_then(|d| d.get("items"))
                        .and_then(Value::as_array)?;
                    let mut guard = mute_map.lock().await;
                    for item in items {
                        if let (Some(cid), Some(muted)) = (
                            item.get("chat_id").and_then(Value::as_str),
                            item.get("is_muted").and_then(Value::as_bool),
                        ) {
                            guard.insert(cid.to_string(), Value::Bool(muted));
                        }
                    }
                    Some(())
                }
            });
            join_all(tasks).await;
            let final_map = mute_map.lock().await.clone();
            Ok(json!({ "muteMap": Value::Object(final_map) }))
        }
        "chats.mute.set" => {
            let conversation_id = req_str(payload, "conversationId")?;
            let muted = payload
                .get("muted")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let url = format!("{api_origin}/open-apis/im/v1/chat_user_setting/batch_update");
            let synced_to_remote = match send_lark_json(
                http.post(url)
                    .header("authorization", format!("Bearer {access_token}"))
                    .header("accept", "application/json")
                    .json(&json!({
                        "chat_settings": [{ "chat_id": conversation_id, "is_muted": muted }]
                    })),
                false,
            )
            .await
            {
                Ok(res) => {
                    let invalid = res
                        .get("data")
                        .and_then(|d| d.get("invalid_ids"))
                        .and_then(Value::as_array);
                    !invalid.is_some_and(|arr| {
                        arr.iter()
                            .any(|item| item.get("id").and_then(Value::as_str) == Some(conversation_id))
                    })
                }
                Err(_) => false,
            };
            Ok(json!({ "syncedToRemote": synced_to_remote }))
        }
        "chats.pin.list" => {
            let mut seen = HashSet::new();
            let mut pinned = Vec::new();
            let mut page_token: Option<String> = None;
            for page in 0..3 {
                let mut url = format!("{api_origin}/open-apis/im/v2/feed_shortcuts?page_size=50");
                if let Some(ref pt) = page_token {
                    url.push_str("&page_token=");
                    url.push_str(&urlencoding::encode(pt));
                }
                let res = match send_lark_json(
                    http.get(url)
                        .header("authorization", format!("Bearer {access_token}"))
                        .header("accept", "application/json"),
                    false,
                )
                .await
                {
                    Ok(v) => v,
                    Err(_) => {
                        if page == 0 {
                            return Ok(json!({ "ok": false, "pinnedChatIds": [] }));
                        }
                        break;
                    }
                };
                let data = res.get("data");
                let items = data
                    .and_then(|d| d.get("items").or_else(|| d.get("shortcuts")))
                    .and_then(Value::as_array);
                if let Some(arr) = items {
                    for item in arr {
                        if let Some(cid) = item
                            .get("feed_card_id")
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            && seen.insert(cid.to_string())
                        {
                            pinned.push(cid.to_string());
                        }
                    }
                }
                let has_more = data
                    .and_then(|d| d.get("has_more"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let next_token = data
                    .and_then(|d| d.get("page_token"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToString::to_string);
                if !has_more || next_token.is_none() {
                    break;
                }
                page_token = next_token;
            }
            Ok(json!({ "ok": true, "pinnedChatIds": pinned }))
        }
        "chats.pin.set" => {
            let conversation_id = req_str(payload, "conversationId")?;
            let pinned = payload
                .get("pinned")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let (path, body) = if pinned {
                (
                    "/open-apis/im/v2/feed_shortcuts",
                    json!({
                        "is_header": true,
                        "shortcuts": [{ "feed_card_id": conversation_id, "type": 1 }]
                    }),
                )
            } else {
                (
                    "/open-apis/im/v2/feed_shortcuts/remove",
                    json!({
                        "shortcuts": [{ "feed_card_id": conversation_id, "type": 1 }]
                    }),
                )
            };
            let url = format!("{api_origin}{path}");
            let synced_to_remote = match send_lark_json(
                http.post(url)
                    .header("authorization", format!("Bearer {access_token}"))
                    .header("accept", "application/json")
                    .json(&body),
                false,
            )
            .await
            {
                Ok(res) => {
                    let failed = res
                        .get("data")
                        .and_then(|d| d.get("failed_shortcuts"))
                        .and_then(Value::as_array);
                    !failed.is_some_and(|arr| {
                        arr.iter().any(|item| {
                            item.get("shortcut")
                                .and_then(|s| s.get("feed_card_id"))
                                .or_else(|| item.get("feed_card_id"))
                                .and_then(Value::as_str)
                                .map(str::trim)
                                == Some(conversation_id)
                        })
                    })
                }
                Err(_) => false,
            };
            Ok(json!({ "syncedToRemote": synced_to_remote }))
        }
        "reactions.listBatch" => {
            let message_ids = collect_unique_strings(payload.get("messageIds"));
            if message_ids.is_empty() {
                return Ok(json!({ "results": {}, "forbidden": false }));
            }
            let sem = Arc::new(Semaphore::new(4));
            let forbidden = Arc::new(AtomicBool::new(false));
            let results = Arc::new(Mutex::new(Map::new()));

            let tasks = message_ids.into_iter().map(|mid| {
                let sem = Arc::clone(&sem);
                let forbidden = Arc::clone(&forbidden);
                let results = Arc::clone(&results);
                let http = http.clone();
                let api_origin = api_origin.to_string();
                let token = access_token.to_string();
                async move {
                    if forbidden.load(Ordering::Relaxed) {
                        return;
                    }
                    let Ok(_permit) = sem.acquire().await else {
                        return;
                    };
                    if forbidden.load(Ordering::Relaxed) {
                        return;
                    }
                    let url = format!(
                        "{api_origin}/open-apis/im/v1/messages/{}/reactions?user_id_type=open_id&page_size=50",
                        urlencoding::encode(&mid)
                    );
                    let resp = match http
                        .get(url)
                        .header("authorization", format!("Bearer {token}"))
                        .header("accept", "application/json")
                        .send()
                        .await
                    {
                        Ok(r) => r,
                        Err(_) => return,
                    };
                    let status_code = resp.status().as_u16();
                    let text = match resp.text().await {
                        Ok(t) => t,
                        Err(_) => return,
                    };
                    let body: Value = serde_json::from_str(&text).unwrap_or_else(|_| json!({}));
                    let code = body.get("code").and_then(Value::as_i64).unwrap_or(0);
                    if status_code == 403 || code == 99991679 || code == 99991672 {
                        forbidden.store(true, Ordering::Relaxed);
                        return;
                    }
                    if !(200..300).contains(&status_code) || code != 0 {
                        return;
                    }
                    let items = body
                        .get("data")
                        .and_then(|d| d.get("items"))
                        .cloned()
                        .unwrap_or_else(|| json!([]));
                    results.lock().await.insert(mid, items);
                }
            });
            join_all(tasks).await;
            let out_results = results.lock().await.clone();
            Ok(json!({
                "results": Value::Object(out_results),
                "forbidden": forbidden.load(Ordering::Relaxed),
            }))
        }
        other => Err(format!("unknown lark openapi action: {other}")),
    }
}

fn collect_unique_strings(v: Option<&Value>) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    if let Some(arr) = v.and_then(Value::as_array) {
        for item in arr {
            if let Some(s) = item.as_str().map(str::trim).filter(|s| !s.is_empty())
                && seen.insert(s.to_string())
            {
                out.push(s.to_string());
            }
        }
    }
    out
}

fn req_content_json(v: &Value) -> Result<String, String> {
    match v.get("contentJson") {
        Some(Value::String(s)) if !s.is_empty() => Ok(s.clone()),
        Some(other) if !other.is_null() => serde_json::to_string(other).map_err(|e| e.to_string()),
        _ => Err("missing required 'contentJson'".to_string()),
    }
}

fn req_str<'a>(v: &'a Value, key: &str) -> Result<&'a str, String> {
    v.get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| format!("missing required string '{key}'"))
}
