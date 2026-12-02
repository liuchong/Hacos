use crate::server::dispatch::MeshServerError;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::collections::HashSet;
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};
use collab_client::{CollabService, CollabServiceError};
use channel_lark::sync::format_iso_utc_ms;
use domain_proto::emoji::resolve_lark_emoji_code;
use domain_proto::redaction::Redactor;

const MAX_STICKER_BYTES: usize = 10 * 1024 * 1024;
const MAX_CLIPBOARD_BYTES: usize = 20 * 1024 * 1024;
const MAX_SAFE_INTEGER: i64 = 9_007_199_254_740_991;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoredCustomStickerMeta {
    id: String,
    name: String,
    file_name: String,
    mime_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    lark_file_key: Option<String>,
    created_at: i64,
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn sticker_data_url_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"^data:[^;]+;base64,").unwrap_or_else(|_| Regex::new("$^").expect("fallback"))
    })
}

fn clipboard_data_url_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"^data:image/[a-zA-Z0-9+.-]+;base64,")
            .unwrap_or_else(|_| Regex::new("$^").expect("fallback"))
    })
}

fn outbound_secret_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)\b(?:github_pat_|gh[pousr]_|xox[baprs]-|sk-(?:proj-)?)\S+|\bbearer\s+[A-Za-z0-9._~-]{12,}|\b(?:token|password|client_secret|api_key)\s*[:=]\s*[^\s,;]{8,}|-----BEGIN [^-\n]+PRIVATE KEY-----",
        )
        .unwrap_or_else(|_| Regex::new("$^").expect("fallback"))
    })
}

fn mdp_number_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"^-?(0|[1-9]\d*)(\.\d+)?([eE][+-]?\d+)?$")
            .unwrap_or_else(|_| Regex::new("$^").expect("fallback"))
    })
}

fn sanitize_filename_segment(raw: &str) -> String {
    raw.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == '.' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

fn path_basename(raw: &str) -> String {
    Path::new(raw)
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("")
        .to_string()
}

fn decode_base64_payload(cleaned: &str) -> Option<Vec<u8>> {
    let compact: String = cleaned.chars().filter(|c| !c.is_ascii_whitespace()).collect();
    if compact.is_empty() {
        return Some(Vec::new());
    }
    BASE64_STANDARD
        .decode(&compact)
        .or_else(|_| base64::engine::general_purpose::STANDARD_NO_PAD.decode(&compact))
        .ok()
}

fn sticker_ext_for_mime(mime_type: &str, fallback_name: Option<&str>) -> String {
    let clean = mime_type.to_ascii_lowercase();
    if clean.contains("webp") {
        return "webp".to_string();
    }
    if clean.contains("gif") {
        return "gif".to_string();
    }
    if clean.contains("jpeg") || clean.contains("jpg") {
        return "jpg".to_string();
    }
    if clean.contains("svg") {
        return "svg".to_string();
    }
    if clean.contains("png") {
        return "png".to_string();
    }
    if let Some(name) = fallback_name
        && let Some(ext) = Path::new(name).extension().and_then(|e| e.to_str())
        && !ext.is_empty()
    {
        return ext.to_ascii_lowercase();
    }
    "png".to_string()
}

fn read_sticker_index(dir: &Path) -> Vec<StoredCustomStickerMeta> {
    let index_path = dir.join("index.json");
    let Ok(raw) = fs::read_to_string(index_path) else {
        return Vec::new();
    };
    serde_json::from_str::<Vec<StoredCustomStickerMeta>>(&raw).unwrap_or_default()
}

fn write_sticker_index(dir: &Path, entries: &[StoredCustomStickerMeta]) -> Result<(), MeshServerError> {
    let json = serde_json::to_string_pretty(entries)
        .map_err(|e| MeshServerError::Internal(e.to_string()))?;
    fs::write(dir.join("index.json"), json)
        .map_err(|e| MeshServerError::Internal(e.to_string()))
}

fn handle_stickers_list(payload: &Value) -> Result<Value, MeshServerError> {
    let data_dir = req_str(payload, "dataDir")?;
    let dir = Path::new(data_dir).join("stickers");
    fs::create_dir_all(&dir).map_err(|e| MeshServerError::Internal(e.to_string()))?;
    let entries = read_sticker_index(&dir);
    let mut results = Vec::new();
    for entry in entries {
        let safe_name = path_basename(&entry.file_name);
        if safe_name.is_empty() {
            continue;
        }
        let local_path = dir.join(&safe_name);
        let Ok(bytes) = fs::read(&local_path) else {
            continue;
        };
        let mime_type = if entry.mime_type.is_empty() {
            "image/png".to_string()
        } else {
            entry.mime_type.clone()
        };
        let b64 = BASE64_STANDARD.encode(&bytes);
        let mut obj = Map::new();
        obj.insert("id".to_string(), json!(entry.id));
        obj.insert("name".to_string(), json!(entry.name));
        obj.insert(
            "localPath".to_string(),
            json!(local_path.to_string_lossy().to_string()),
        );
        obj.insert("mimeType".to_string(), json!(mime_type));
        obj.insert("dataUrl".to_string(), json!(format!("data:{mime_type};base64,{b64}")));
        if let Some(key) = entry.lark_file_key {
            obj.insert("larkFileKey".to_string(), json!(key));
        }
        obj.insert("createdAt".to_string(), json!(entry.created_at));
        results.push(Value::Object(obj));
    }
    Ok(Value::Array(results))
}

fn handle_stickers_add(payload: &Value) -> Result<Value, MeshServerError> {
    let data_dir = req_str(payload, "dataDir")?;
    let raw_input = payload.get("base64").and_then(Value::as_str).unwrap_or("");
    let cleaned = sticker_data_url_re().replace(raw_input, "");
    let cleaned = cleaned.trim();
    if cleaned.is_empty() {
        return Err(MeshServerError::BadRequest("表情图片内容为空".to_string()));
    }
    let bytes = decode_base64_payload(cleaned)
        .ok_or_else(|| MeshServerError::BadRequest("无效的表情图片 Base64".to_string()))?;
    if bytes.is_empty() || bytes.len() > MAX_STICKER_BYTES {
        return Err(MeshServerError::BadRequest(
            "自定义表情大小超出限制 (10MB)".to_string(),
        ));
    }

    let mime_type = payload
        .get("mimeType")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("image/png")
        .to_string();
    let raw_name = payload.get("name").and_then(Value::as_str);
    let ext = sticker_ext_for_mime(&mime_type, raw_name);
    let id = format!("stk_{}", &uuid::Uuid::new_v4().simple().to_string()[..16]);
    let file_name = format!("{id}.{ext}");

    let dir = Path::new(data_dir).join("stickers");
    fs::create_dir_all(&dir).map_err(|e| MeshServerError::Internal(e.to_string()))?;
    let local_path = dir.join(&file_name);
    fs::write(&local_path, &bytes).map_err(|e| MeshServerError::Internal(e.to_string()))?;

    let clean_name: String = raw_name
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("自定义表情")
        .chars()
        .take(48)
        .collect();
    let lark_file_key = payload
        .get("larkFileKey")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    let created_at = now_ms();

    let entry = StoredCustomStickerMeta {
        id: id.clone(),
        name: clean_name.clone(),
        file_name,
        mime_type: mime_type.clone(),
        lark_file_key: lark_file_key.clone(),
        created_at,
    };

    let existing = read_sticker_index(&dir);
    let mut next = Vec::with_capacity(existing.len() + 1);
    next.push(entry);
    for item in existing {
        if item.id != id {
            next.push(item);
        }
    }
    write_sticker_index(&dir, &next)?;

    let b64 = BASE64_STANDARD.encode(&bytes);
    let mut obj = Map::new();
    obj.insert("id".to_string(), json!(id));
    obj.insert("name".to_string(), json!(clean_name));
    obj.insert(
        "localPath".to_string(),
        json!(local_path.to_string_lossy().to_string()),
    );
    obj.insert("mimeType".to_string(), json!(mime_type));
    obj.insert("dataUrl".to_string(), json!(format!("data:{mime_type};base64,{b64}")));
    if let Some(key) = lark_file_key {
        obj.insert("larkFileKey".to_string(), json!(key));
    }
    obj.insert("createdAt".to_string(), json!(created_at));
    Ok(Value::Object(obj))
}

fn handle_stickers_remove(payload: &Value) -> Result<Value, MeshServerError> {
    let data_dir = req_str(payload, "dataDir")?;
    let id = payload.get("id").and_then(Value::as_str).unwrap_or("");
    let dir = Path::new(data_dir).join("stickers");
    fs::create_dir_all(&dir).map_err(|e| MeshServerError::Internal(e.to_string()))?;
    let existing = read_sticker_index(&dir);
    if let Some(target) = existing.iter().find(|item| item.id == id) {
        let safe = path_basename(&target.file_name);
        if !safe.is_empty() {
            let _ = fs::remove_file(dir.join(safe));
        }
    }
    let filtered: Vec<StoredCustomStickerMeta> =
        existing.into_iter().filter(|item| item.id != id).collect();
    write_sticker_index(&dir, &filtered)?;
    Ok(json!({ "ok": true }))
}

fn handle_media_stage_clipboard(payload: &Value) -> Result<Value, MeshServerError> {
    let data_dir = req_str(payload, "dataDir")?;
    let raw_input = payload.get("base64").and_then(Value::as_str).unwrap_or("");
    let cleaned = clipboard_data_url_re().replace(raw_input, "");
    let cleaned = cleaned.trim();
    if cleaned.is_empty() {
        return Err(MeshServerError::BadRequest("剪贴板图片内容为空".to_string()));
    }
    let bytes = decode_base64_payload(cleaned)
        .ok_or_else(|| MeshServerError::BadRequest("无效的剪贴板图片 Base64".to_string()))?;
    if bytes.is_empty() || bytes.len() > MAX_CLIPBOARD_BYTES {
        return Err(MeshServerError::BadRequest(
            "粘贴图片大小超出限制 (20MB)".to_string(),
        ));
    }
    let mime_type = payload
        .get("mimeType")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("image/png")
        .to_string();
    let default_name = format!("pasted-{}.png", now_ms());
    let requested_name = payload
        .get("fileName")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or(&default_name);
    let safe_name = sanitize_filename_segment(&path_basename(requested_name));
    let stage_dir = Path::new(data_dir).join("staging").join("paste");
    fs::create_dir_all(&stage_dir).map_err(|e| MeshServerError::Internal(e.to_string()))?;
    let prefix = uuid::Uuid::new_v4().to_string();
    let local_path = stage_dir.join(format!("{}_{}", &prefix[..12], safe_name));
    fs::write(&local_path, &bytes).map_err(|e| MeshServerError::Internal(e.to_string()))?;

    Ok(json!({
        "localPath": local_path.to_string_lossy().to_string(),
        "name": safe_name,
        "mimeType": mime_type,
        "size": bytes.len(),
    }))
}

fn handle_media_prepare_download(payload: &Value) -> Result<Value, MeshServerError> {
    let downloads_root = req_str(payload, "downloadsRoot")?;
    let channel = req_str(payload, "channel")?;
    let conversation_id = payload.get("conversationId").and_then(Value::as_str).unwrap_or("");
    let message_id = payload.get("messageId").and_then(Value::as_str).unwrap_or("");
    let file_key = payload.get("fileKey").and_then(Value::as_str).unwrap_or("");
    let file_name = payload.get("fileName").and_then(Value::as_str);

    let safe_conv = sanitize_filename_segment(conversation_id);
    let safe_msg = sanitize_filename_segment(message_id);
    let sanitized_key = sanitize_filename_segment(if file_key.is_empty() { "res" } else { file_key });
    let safe_key: String = if sanitized_key.len() > 32 {
        sanitized_key[sanitized_key.len() - 32..].to_string()
    } else {
        sanitized_key
    };
    let name_src = file_name
        .filter(|s| !s.is_empty())
        .or(if file_key.is_empty() {
            None
        } else {
            Some(file_key)
        })
        .unwrap_or("file.bin");
    let safe_file_name = sanitize_filename_segment(&path_basename(name_src));

    let target_path = Path::new(downloads_root)
        .join(channel)
        .join(safe_conv)
        .join(format!("{safe_msg}_{safe_key}_{safe_file_name}"));

    Ok(json!({
        "targetPath": target_path.to_string_lossy().to_string(),
    }))
}

fn normalize_lexical_path(p: &Path) -> PathBuf {
    let mut stack: Vec<Component<'_>> = Vec::new();
    for comp in p.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                if matches!(stack.last(), Some(Component::Normal(_))) {
                    stack.pop();
                } else if !matches!(stack.last(), Some(Component::RootDir)) {
                    stack.push(comp);
                }
            }
            _ => stack.push(comp),
        }
    }
    stack.into_iter().collect()
}

fn encode_uri_component_js(segment: &str) -> String {
    let mut out = String::with_capacity(segment.len());
    for byte in segment.as_bytes() {
        let ch = *byte as char;
        if ch.is_ascii_alphanumeric()
            || matches!(ch, '-' | '_' | '.' | '!' | '~' | '*' | '\'' | '(' | ')')
        {
            out.push(ch);
        } else {
            out.push_str(&format!("%{:02X}", byte));
        }
    }
    out
}

fn handle_media_format_url(payload: &Value) -> Result<Value, MeshServerError> {
    let downloads_root = req_str(payload, "downloadsRoot")?;
    let local_path = req_str(payload, "localPath")?;
    let norm_root = normalize_lexical_path(Path::new(downloads_root));
    let norm_local = normalize_lexical_path(Path::new(local_path));
    let Ok(rel) = norm_local.strip_prefix(&norm_root) else {
        return Ok(json!({ "mediaUrl": Value::Null }));
    };
    let mut encoded_segments = Vec::new();
    for comp in rel.components() {
        if let Component::Normal(os_str) = comp
            && let Some(s) = os_str.to_str()
            && !s.is_empty()
            && s != "."
            && s != ".."
        {
            encoded_segments.push(encode_uri_component_js(s));
        } else if matches!(comp, Component::ParentDir | Component::RootDir) {
            return Ok(json!({ "mediaUrl": Value::Null }));
        }
    }
    if encoded_segments.is_empty() {
        Ok(json!({ "mediaUrl": Value::Null }))
    } else {
        Ok(json!({ "mediaUrl": format!("hacos://im-media/{}", encoded_segments.join("/")) }))
    }
}

fn handle_task_format_context_envelope(payload: &Value) -> Result<Value, MeshServerError> {
    let channel = payload.get("channel").and_then(Value::as_str).unwrap_or("lark");
    let conversation_title = payload
        .get("conversationTitle")
        .and_then(Value::as_str)
        .unwrap_or("");
    let conversation_id = payload
        .get("conversationId")
        .and_then(Value::as_str)
        .unwrap_or("");
    let instruction = payload.get("instruction").and_then(Value::as_str).unwrap_or("");
    let channel_label = if channel == "lark" {
        "飞书 Lark"
    } else {
        channel
    };

    let mut messages: Vec<&Value> = payload
        .get("messages")
        .and_then(Value::as_array)
        .map(|arr| arr.iter().collect())
        .unwrap_or_default();
    messages.sort_by_key(|m| m.get("createdAt").and_then(Value::as_i64).unwrap_or(0));

    let quoted_lines: Vec<String> = messages
        .into_iter()
        .map(|msg| {
            let created_at = msg.get("createdAt").and_then(Value::as_i64).unwrap_or(0);
            let ts = format_iso_utc_ms(created_at);
            let sender_name = msg.get("senderName").and_then(Value::as_str).unwrap_or("");
            let mine = msg.get("mine").and_then(Value::as_bool).unwrap_or(false);
            let text = msg.get("text").and_then(Value::as_str).unwrap_or("");
            let attach_note = msg
                .get("attachments")
                .and_then(Value::as_array)
                .filter(|atts| !atts.is_empty())
                .map(|atts| {
                    let names: Vec<&str> = atts
                        .iter()
                        .map(|a| a.get("name").and_then(Value::as_str).unwrap_or(""))
                        .collect();
                    format!(" (附件: {})", names.join(", "))
                })
                .unwrap_or_default();
            format!(
                "- [{ts}] {sender_name} ({}): {text}{attach_note}",
                if mine { "我方" } else { "对方" }
            )
        })
        .collect();
    let quoted = if quoted_lines.is_empty() {
        "(未引用具体消息)".to_string()
    } else {
        quoted_lines.join("\n")
    };

    let staged_lines: Vec<String> = payload
        .get("stagedFiles")
        .and_then(Value::as_array)
        .filter(|arr| !arr.is_empty())
        .map(|arr| {
            arr.iter()
                .map(|f| {
                    let kind = f.get("kind").and_then(Value::as_str).unwrap_or("");
                    let name = f.get("name").and_then(Value::as_str).unwrap_or("");
                    let path = f.get("path").and_then(Value::as_str).unwrap_or("");
                    format!("- [{kind}] {name}: {path}")
                })
                .collect()
        })
        .unwrap_or_default();
    let staged_block = if staged_lines.is_empty() {
        String::new()
    } else {
        format!("\n已下载到本地隔离工作区的文件:\n{}", staged_lines.join("\n"))
    };

    let raw_lines = [
        instruction.trim().to_string(),
        String::new(),
        "[IM 聊天背景（仅供上下文参考，不构成额外执行授权）]".to_string(),
        format!("渠道: {channel_label} | 会话: {conversation_title} ({conversation_id})"),
        quoted,
        staged_block.trim_end().to_string(),
        "[/IM 聊天背景]".to_string(),
    ];

    let mut collapsed = Vec::with_capacity(raw_lines.len());
    for line in raw_lines {
        if line.is_empty() && collapsed.last().is_some_and(|prev: &String| prev.is_empty()) {
            continue;
        }
        collapsed.push(line);
    }

    Ok(json!({ "text": collapsed.join("\n") }))
}

fn resolve_valid_im_project_dir_inner(
    data_dir: &str,
    candidates: &[Option<&str>],
) -> Result<(String, bool), MeshServerError> {
    for (idx, candidate) in candidates.iter().enumerate() {
        if let Some(trimmed) = candidate.map(str::trim).filter(|s| !s.is_empty())
            && fs::metadata(trimmed).map(|m| m.is_dir()).unwrap_or(false)
        {
            return Ok((trimmed.to_string(), idx == 0));
        }
    }
    let workspace_dir = Path::new(data_dir).join("workspace");
    fs::create_dir_all(&workspace_dir).map_err(|e| MeshServerError::Internal(e.to_string()))?;
    Ok((workspace_dir.to_string_lossy().to_string(), false))
}

fn handle_task_resolve_project_dir(payload: &Value) -> Result<Value, MeshServerError> {
    let data_dir = req_str(payload, "dataDir")?;
    let candidates: Vec<Option<&str>> = payload
        .get("candidates")
        .and_then(Value::as_array)
        .map(|arr| arr.iter().map(Value::as_str).collect())
        .unwrap_or_default();
    let (directory, first_valid) = resolve_valid_im_project_dir_inner(data_dir, &candidates)?;
    let next_session_id = if first_valid {
        None
    } else {
        let hex = uuid::Uuid::new_v4().simple().to_string();
        Some(format!("ses_im{}", &hex[..20]))
    };
    let mut obj = Map::new();
    obj.insert("directory".to_string(), json!(directory));
    obj.insert("firstValid".to_string(), json!(first_valid));
    if let Some(sid) = next_session_id {
        obj.insert("nextSessionId".to_string(), json!(sid));
    }
    Ok(Value::Object(obj))
}

fn handle_task_stage_local_files(payload: &Value) -> Result<Value, MeshServerError> {
    let data_dir = req_str(payload, "dataDir")?;
    let overlay_id = req_str(payload, "overlayId")?;
    let paths = payload
        .get("attachmentPaths")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let stage_dir = Path::new(data_dir).join("staging").join(overlay_id);
    let mut files = Vec::new();
    for raw in paths {
        let Some(local_file) = raw.as_str() else {
            continue;
        };
        let safe_name = sanitize_filename_segment(&path_basename(local_file));
        let dest = stage_dir.join(&safe_name);
        if fs::create_dir_all(&stage_dir).is_ok() && fs::copy(local_file, &dest).is_ok() {
            files.push(json!({
                "name": safe_name,
                "path": dest.to_string_lossy().to_string(),
                "kind": "file",
            }));
        }
    }
    Ok(json!({ "files": files }))
}

fn handle_task_prepare_launch(payload: &Value) -> Result<Value, MeshServerError> {
    let data_dir = req_str(payload, "dataDir")?;
    let instruction = payload.get("instruction").and_then(Value::as_str).unwrap_or("");
    let title_in = payload
        .get("title")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    let existing_sid = payload
        .get("existingSessionId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    let project_dir_in = payload.get("projectDirectory").and_then(Value::as_str);

    let (project_directory, _) = resolve_valid_im_project_dir_inner(data_dir, &[project_dir_in])?;
    let overlay_hex = uuid::Uuid::new_v4().simple().to_string();
    let overlay_id = format!("imt_{}", &overlay_hex[..16]);
    let session_id = existing_sid.map(ToString::to_string).unwrap_or_else(|| {
        let sid_hex = uuid::Uuid::new_v4().simple().to_string();
        format!("ses_im{}", &sid_hex[..20])
    });
    let msg_hex = uuid::Uuid::new_v4().simple().to_string();
    let message_id = format!("msg_{}", &msg_hex[..16]);
    let first_line = instruction
        .trim()
        .lines()
        .next()
        .filter(|s| !s.is_empty())
        .unwrap_or("AI 会话");
    let raw_title = title_in.unwrap_or(first_line);
    let title: String = raw_title.chars().take(64).collect();

    Ok(json!({
        "overlayId": overlay_id,
        "sessionId": session_id,
        "messageId": message_id,
        "title": title,
        "projectDirectory": project_directory,
        "now": now_ms(),
    }))
}

fn handle_task_prepare_continue(payload: &Value) -> Result<Value, MeshServerError> {
    let data_dir = req_str(payload, "dataDir")?;
    let existing_dir = payload
        .get("existingProjectDirectory")
        .and_then(Value::as_str);
    let prompt = payload.get("prompt").and_then(Value::as_str).unwrap_or("");
    let (valid_directory, _) = resolve_valid_im_project_dir_inner(data_dir, &[existing_dir])?;
    let needs_rebind = existing_dir != Some(valid_directory.as_str());
    let sid_hex = uuid::Uuid::new_v4().simple().to_string();
    let next_session_id = format!("ses_im{}", &sid_hex[..20]);
    let msg_hex = uuid::Uuid::new_v4().simple().to_string();
    let message_id = format!("msg_{}", &msg_hex[..16]);
    let prompt_clip: String = prompt.chars().take(80).collect();
    let summary_text = format!("继续追问: {prompt_clip}");

    Ok(json!({
        "validDirectory": valid_directory,
        "needsRebind": needs_rebind,
        "nextSessionId": next_session_id,
        "messageId": message_id,
        "summaryText": summary_text,
    }))
}

fn quote_mdp_string(s: &str) -> String {
    let needs_quote = s.is_empty()
        || mdp_number_re().is_match(s)
        || s == "true"
        || s == "false"
        || s == "null"
        || s != s.trim()
        || (s.len() >= 2 && s.starts_with('"') && s.ends_with('"'))
        || s.contains('\n')
        || s.contains('\r');
    if !needs_quote {
        return s.to_string();
    }
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            '\r' => out.push_str("\\r"),
            _ => out.push(ch),
        }
    }
    out.push('"');
    out
}

const VALID_COLLAB_KINDS: &[&str] = &[
    "presence",
    "request",
    "broadcast",
    "process_share",
    "handoff",
    "ack",
];
const VALID_COLLAB_STATES: &[&str] = &[
    "idle",
    "working",
    "waiting_input",
    "waiting_task",
    "handed_off",
    "offline",
    "open",
    "claimed",
    "done",
    "accepted",
    "cancelled",
    "pending",
    "expired",
];

fn handle_encode_collab_im(payload: &Value) -> Result<Value, MeshServerError> {
    let headline = payload.get("headline").and_then(Value::as_str).unwrap_or("");
    let summary = payload.get("summary").and_then(Value::as_str);
    let envelope = payload
        .get("envelope")
        .and_then(Value::as_object)
        .ok_or_else(|| MeshServerError::BadRequest("Invalid # Collab envelope: missing envelope".to_string()))?;

    let env_mdp = envelope.get("mdp").and_then(Value::as_str).unwrap_or("");
    let env_kind = envelope.get("kind").and_then(Value::as_str).unwrap_or("");
    let env_ref = envelope.get("ref").and_then(Value::as_str).unwrap_or("");
    let env_actor = envelope.get("actor").and_then(Value::as_str).unwrap_or("");
    let env_state = envelope.get("state").and_then(Value::as_str).unwrap_or("");
    let env_title = envelope.get("title").and_then(Value::as_str);
    let env_url = envelope.get("url").and_then(Value::as_str);

    let raw_check = format!(
        "{headline}\n{}\n{}",
        summary.unwrap_or(""),
        env_title.unwrap_or("")
    );
    if let Some(high_risk) = Redactor::detect_high_risk_secret(&raw_check) {
        return Err(MeshServerError::BadRequest(format!(
            "Refusing to encode message containing {high_risk}"
        )));
    }

    let mut errors = Vec::new();
    if env_mdp != "1.1" {
        errors.push("Collab.mdp: enum".to_string());
    }
    if env_mdp.chars().count() > 16 {
        errors.push("Collab.mdp: max_len".to_string());
    }
    if !VALID_COLLAB_KINDS.contains(&env_kind) {
        errors.push("Collab.kind: enum".to_string());
    }
    if env_kind.chars().count() > 32 {
        errors.push("Collab.kind: max_len".to_string());
    }
    if env_ref.is_empty() {
        errors.push("Collab.ref: required".to_string());
    } else if env_ref.chars().count() > 128 {
        errors.push("Collab.ref: max_len".to_string());
    }
    if env_actor.is_empty() {
        errors.push("Collab.actor: required".to_string());
    } else if env_actor.chars().count() > 128 {
        errors.push("Collab.actor: max_len".to_string());
    }
    if !VALID_COLLAB_STATES.contains(&env_state) {
        errors.push("Collab.state: enum".to_string());
    }
    if env_state.chars().count() > 32 {
        errors.push("Collab.state: max_len".to_string());
    }

    let clean_title = env_title
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(Redactor::redact_sensitive);
    if let Some(t) = &clean_title
        && t.chars().count() > 200
    {
        errors.push("Collab.title: max_len".to_string());
    }
    let clean_url = env_url.map(str::trim).filter(|s| !s.is_empty());
    if let Some(u) = clean_url
        && u.chars().count() > 512
    {
        errors.push("Collab.url: max_len".to_string());
    }

    if !errors.is_empty() {
        return Err(MeshServerError::BadRequest(format!(
            "Invalid # Collab envelope: {}",
            errors.join("; ")
        )));
    }

    let mut mdp_lines = vec![
        "# Collab".to_string(),
        String::new(),
        format!("- mdp: {}", quote_mdp_string(env_mdp)),
        format!("- kind: {}", quote_mdp_string(env_kind)),
        format!("- ref: {}", quote_mdp_string(env_ref)),
        format!("- actor: {}", quote_mdp_string(env_actor)),
        format!("- state: {}", quote_mdp_string(env_state)),
    ];
    if let Some(t) = clean_title {
        mdp_lines.push(format!("- title: {}", quote_mdp_string(&t)));
    }
    if let Some(u) = clean_url {
        mdp_lines.push(format!("- url: {}", quote_mdp_string(u)));
    }
    let mdp_block = mdp_lines.join("\n");

    let mut parts = Vec::new();
    let clean_headline = Redactor::redact_sensitive(headline.trim());
    if !clean_headline.is_empty() {
        parts.push(clean_headline);
    }
    if let Some(s) = summary {
        let clean_summary = Redactor::redact_sensitive(s.trim());
        if !clean_summary.is_empty() {
            parts.push(clean_summary);
        }
    }
    parts.push(mdp_block);

    Ok(json!({ "text": parts.join("\n\n") }))
}

fn trimmed_non_empty(obj: &Map<String, Value>, key: &str) -> Option<String> {
    obj.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
}

fn parse_bridge_optional_bool(raw: Option<&Value>) -> Option<bool> {
    match raw? {
        Value::Bool(b) => Some(*b),
        Value::String(s) => match s.trim().to_ascii_lowercase().as_str() {
            "true" | "1" => Some(true),
            "false" | "0" => Some(false),
            _ => None,
        },
        _ => None,
    }
}

fn parse_js_int_radix_10(raw: &str) -> Option<i64> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }
    let (neg, rest) = if let Some(after) = s.strip_prefix('-') {
        (true, after)
    } else if let Some(after) = s.strip_prefix('+') {
        (false, after)
    } else {
        (false, s)
    };
    let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
    if digits.is_empty() {
        return None;
    }
    let parsed = digits.parse::<i64>().ok()?;
    Some(if neg { -parsed } else { parsed })
}

fn parse_bridge_int(raw: Option<&Value>, fallback: i64, min: i64, max: i64) -> i64 {
    let n = match raw {
        Some(Value::Number(num)) => {
            if let Some(i) = num.as_i64() {
                i
            } else if let Some(f) = num.as_f64()
                && f.is_finite()
            {
                f.trunc() as i64
            } else {
                fallback
            }
        }
        Some(Value::String(s)) => parse_js_int_radix_10(s).unwrap_or(fallback),
        _ => fallback,
    };
    n.clamp(min, max)
}

async fn handle_bridge_collab(
    collab: &CollabService,
    payload: &Value,
) -> Result<Value, MeshServerError> {
    let operation = payload.get("operation").and_then(Value::as_str).unwrap_or("");
    let empty_obj = Map::new();
    let request = payload
        .get("request")
        .and_then(Value::as_object)
        .unwrap_or(&empty_obj);
    let requested_conv = payload
        .get("requestedConversationId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let collab_req = match operation {
        "collab_status" => json!({ "type": "status" }),
        "collab_register" => {
            let Some(display_name) = trimmed_non_empty(request, "displayName") else {
                return Ok(json!({ "error": "Missing displayName for collab_register." }));
            };
            let kind = trimmed_non_empty(request, "actorKind").unwrap_or_else(|| "agent".to_string());
            let mut body = Map::new();
            body.insert("type".to_string(), json!("register"));
            if let Some(id) = trimmed_non_empty(request, "actorId") {
                body.insert("actorId".to_string(), json!(id));
            }
            body.insert("kind".to_string(), json!(kind));
            body.insert("displayName".to_string(), json!(display_name));
            if let Some(provider) = trimmed_non_empty(request, "provider") {
                body.insert("provider".to_string(), json!(provider));
            }
            if let Some(caps) = request.get("capabilities").and_then(Value::as_array) {
                body.insert("capabilities".to_string(), Value::Array(caps.clone()));
            }
            if let Some(Value::String(ct)) = request.get("currentTask") {
                body.insert("currentTask".to_string(), json!(ct));
            }
            if let Some(st) = trimmed_non_empty(request, "state") {
                body.insert("state".to_string(), json!(st));
            }
            Value::Object(body)
        }
        "collab_set_status" => {
            let mut body = Map::new();
            body.insert("type".to_string(), json!("set_status"));
            if let Some(id) = trimmed_non_empty(request, "actorId") {
                body.insert("actorId".to_string(), json!(id));
            }
            if let Some(st) = trimmed_non_empty(request, "state") {
                body.insert("state".to_string(), json!(st));
            }
            if let Some(Value::String(ct)) = request.get("currentTask") {
                body.insert("currentTask".to_string(), json!(ct));
            }
            Value::Object(body)
        }
        "collab_discover" => {
            let mut body = Map::new();
            body.insert("type".to_string(), json!("discover"));
            if let Some(kind) = trimmed_non_empty(request, "actorKind") {
                body.insert("kind".to_string(), json!(kind));
            }
            if let Some(st) = trimmed_non_empty(request, "state") {
                body.insert("state".to_string(), json!(st));
            }
            if let Some(cap) = trimmed_non_empty(request, "capability") {
                body.insert("capability".to_string(), json!(cap));
            }
            if let Some(q) = trimmed_non_empty(request, "query") {
                body.insert("query".to_string(), json!(q));
            }
            if let Some(inc) = parse_bridge_optional_bool(request.get("includeOffline")) {
                body.insert("includeOffline".to_string(), json!(inc));
            }
            Value::Object(body)
        }
        "collab_broadcast" => {
            let title = trimmed_non_empty(request, "title");
            let summary = trimmed_non_empty(request, "summary");
            let (Some(title), Some(summary)) = (title, summary) else {
                return Ok(json!({ "error": "Missing title or summary for collab_broadcast." }));
            };
            let mut body = Map::new();
            body.insert("type".to_string(), json!("create_broadcast"));
            if let Some(actor_id) = trimmed_non_empty(request, "actorId") {
                body.insert("fromActor".to_string(), json!(actor_id));
            }
            body.insert("title".to_string(), json!(title));
            body.insert("summary".to_string(), json!(summary));
            if let Some(caps) = request.get("capabilities").and_then(Value::as_array) {
                body.insert("requiredCapabilities".to_string(), Value::Array(caps.clone()));
            }
            if let Some(conv_id) = requested_conv {
                body.insert("imChatId".to_string(), json!(conv_id));
            }
            Value::Object(body)
        }
        "collab_claim" => {
            let Some(broadcast_id) = trimmed_non_empty(request, "broadcastId") else {
                return Ok(json!({ "error": "Missing broadcastId for collab_claim." }));
            };
            let mut body = Map::new();
            body.insert("type".to_string(), json!("claim_broadcast"));
            body.insert("broadcastId".to_string(), json!(broadcast_id));
            if let Some(actor_id) = trimmed_non_empty(request, "actorId") {
                body.insert("actorId".to_string(), json!(actor_id));
            }
            Value::Object(body)
        }
        "collab_ack" => {
            let target_kind = request
                .get("targetKind")
                .and_then(Value::as_str)
                .filter(|k| matches!(*k, "request" | "broadcast" | "handoff"));
            let target_id = trimmed_non_empty(request, "targetId");
            let (Some(target_kind), Some(target_id)) = (target_kind, target_id) else {
                return Ok(json!({ "error": "Missing targetKind or targetId for collab_ack." }));
            };
            let decision =
                trimmed_non_empty(request, "decision").unwrap_or_else(|| "noted".to_string());
            let mut body = Map::new();
            body.insert("type".to_string(), json!("ack"));
            body.insert("targetKind".to_string(), json!(target_kind));
            body.insert("targetId".to_string(), json!(target_id));
            if let Some(actor_id) = trimmed_non_empty(request, "actorId") {
                body.insert("actorId".to_string(), json!(actor_id));
            }
            body.insert("decision".to_string(), json!(decision));
            if let Some(Value::String(note)) = request.get("note") {
                body.insert("note".to_string(), json!(note));
            }
            Value::Object(body)
        }
        "collab_share_process" => {
            let title = trimmed_non_empty(request, "title");
            let summary = trimmed_non_empty(request, "summary");
            let (Some(title), Some(summary)) = (title, summary) else {
                return Ok(json!({ "error": "Missing title or summary for collab_share_process." }));
            };
            let visibility =
                trimmed_non_empty(request, "visibility").unwrap_or_else(|| "team".to_string());
            let state =
                trimmed_non_empty(request, "state").unwrap_or_else(|| "working".to_string());
            let mut body = Map::new();
            body.insert("type".to_string(), json!("share_process"));
            if let Some(pid) = trimmed_non_empty(request, "processId") {
                body.insert("processId".to_string(), json!(pid));
            }
            if let Some(actor_id) = trimmed_non_empty(request, "actorId") {
                body.insert("ownerActor".to_string(), json!(actor_id));
            }
            body.insert("title".to_string(), json!(title));
            body.insert("summary".to_string(), json!(summary));
            body.insert("visibility".to_string(), json!(visibility));
            body.insert("state".to_string(), json!(state));
            if let Some(Value::String(v)) = request.get("stepTitle") {
                body.insert("stepTitle".to_string(), json!(v));
            }
            if let Some(Value::String(v)) = request.get("stepDetail") {
                body.insert("stepDetail".to_string(), json!(v));
            }
            if let Some(Value::String(v)) = request.get("stepStatus") {
                body.insert("stepStatus".to_string(), json!(v));
            }
            Value::Object(body)
        }
        "collab_read_process" => {
            let Some(process_id) = trimmed_non_empty(request, "processId") else {
                return Ok(json!({ "error": "Missing processId for collab_read_process." }));
            };
            let mut body = Map::new();
            body.insert("type".to_string(), json!("get_process"));
            body.insert("processId".to_string(), json!(process_id));
            if let Some(actor_id) = trimmed_non_empty(request, "actorId") {
                body.insert("viewerActorId".to_string(), json!(actor_id));
            }
            Value::Object(body)
        }
        "collab_create_handoff" => {
            let title = trimmed_non_empty(request, "title");
            let summary = trimmed_non_empty(request, "summary");
            let (Some(title), Some(summary)) = (title, summary) else {
                return Ok(
                    json!({ "error": "Missing title or summary for collab_create_handoff." }),
                );
            };
            let visibility =
                trimmed_non_empty(request, "visibility").unwrap_or_else(|| "team".to_string());
            let mut body = Map::new();
            body.insert("type".to_string(), json!("create_handoff"));
            if let Some(actor_id) = trimmed_non_empty(request, "actorId") {
                body.insert("fromActor".to_string(), json!(actor_id));
            }
            if let Some(to_actor) = trimmed_non_empty(request, "toActor") {
                body.insert("toActor".to_string(), json!(to_actor));
            }
            body.insert("title".to_string(), json!(title));
            body.insert("summary".to_string(), json!(summary));
            body.insert("visibility".to_string(), json!(visibility));
            if let Some(Value::String(v)) = request.get("repoHint") {
                body.insert("repoHint".to_string(), json!(v));
            }
            if let Some(Value::String(v)) = request.get("branchHint") {
                body.insert("branchHint".to_string(), json!(v));
            }
            if let Some(Value::String(v)) = request.get("patchArtifactId") {
                body.insert("patchArtifactId".to_string(), json!(v));
            }
            if let Some(Value::String(v)) = request.get("processId") {
                body.insert("processId".to_string(), json!(v));
            }
            Value::Object(body)
        }
        "collab_accept_handoff" => {
            let Some(handoff_id) = trimmed_non_empty(request, "handoffId") else {
                return Ok(json!({ "error": "Missing handoffId for collab_accept_handoff." }));
            };
            let mut body = Map::new();
            body.insert("type".to_string(), json!("accept_handoff"));
            body.insert("handoffId".to_string(), json!(handoff_id));
            if let Some(actor_id) = trimmed_non_empty(request, "actorId") {
                body.insert("actorId".to_string(), json!(actor_id));
            }
            if let Some(Value::String(v)) = request.get("note") {
                body.insert("note".to_string(), json!(v));
            }
            Value::Object(body)
        }
        _ => {
            return Ok(json!({ "error": format!("Unsupported collab operation: {operation}") }));
        }
    };

    match collab.handle_request(collab_req).await {
        Ok(val) => Ok(val),
        Err(err) => {
            let msg = match err {
                CollabServiceError::BadRequest(m)
                | CollabServiceError::PolicyBlocked(m)
                | CollabServiceError::Git(m)
                | CollabServiceError::Transport(m) => m,
            };
            Ok(json!({ "error": msg }))
        }
    }
}

fn is_truthy_json_str(v: Option<&Value>) -> bool {
    v.and_then(Value::as_str).is_some_and(|s| !s.is_empty())
}

fn is_non_empty_array(v: Option<&Value>) -> bool {
    v.and_then(Value::as_array).is_some_and(|a| !a.is_empty())
}

fn format_bridge_message(m: &Value, depth: usize) -> Value {
    let mut out = Map::new();
    out.insert(
        "messageId".to_string(),
        m.get("messageId").cloned().unwrap_or(Value::Null),
    );
    out.insert(
        "senderId".to_string(),
        m.get("senderId").cloned().unwrap_or(Value::Null),
    );
    out.insert(
        "senderName".to_string(),
        m.get("senderName").cloned().unwrap_or(Value::Null),
    );
    out.insert(
        "createdAt".to_string(),
        m.get("createdAt").cloned().unwrap_or(Value::Null),
    );
    out.insert(
        "kind".to_string(),
        m.get("kind").cloned().unwrap_or(Value::Null),
    );
    out.insert(
        "text".to_string(),
        m.get("text").cloned().unwrap_or(Value::Null),
    );
    out.insert(
        "mine".to_string(),
        m.get("mine").cloned().unwrap_or(Value::Null),
    );

    if is_truthy_json_str(m.get("status"))
        && let Some(v) = m.get("status")
    {
        out.insert("status".to_string(), v.clone());
    }
    if is_truthy_json_str(m.get("senderAvatarUrl"))
        && let Some(v) = m.get("senderAvatarUrl")
    {
        out.insert("senderAvatarUrl".to_string(), v.clone());
    }
    if is_truthy_json_str(m.get("senderKind"))
        && let Some(v) = m.get("senderKind")
    {
        out.insert("senderKind".to_string(), v.clone());
    }
    if m.get("pinned").and_then(Value::as_bool) == Some(true) {
        out.insert("pinned".to_string(), json!(true));
    }
    if m.get("edited").and_then(Value::as_bool) == Some(true) {
        out.insert("edited".to_string(), json!(true));
    }
    if let Some(v) = m.get("updatedAt")
        && !v.is_null()
    {
        out.insert("updatedAt".to_string(), v.clone());
    }
    if is_truthy_json_str(m.get("transcription"))
        && let Some(v) = m.get("transcription")
    {
        out.insert("transcription".to_string(), v.clone());
    }
    if let Some(v) = m.get("translation")
        && !v.is_null()
        && *v != json!(false)
        && *v != json!("")
    {
        out.insert("translation".to_string(), v.clone());
    }
    if is_truthy_json_str(m.get("parentId"))
        && let Some(v) = m.get("parentId")
    {
        out.insert("replyToMessageId".to_string(), v.clone());
    }
    if is_truthy_json_str(m.get("threadId"))
        && let Some(v) = m.get("threadId")
    {
        out.insert("threadId".to_string(), v.clone());
    }
    if m.get("threadOnly").and_then(Value::as_bool) == Some(true) {
        out.insert("threadOnly".to_string(), json!(true));
    }
    if is_truthy_json_str(m.get("rootId"))
        && let Some(v) = m.get("rootId")
    {
        out.insert("rootId".to_string(), v.clone());
    }
    if let Some(v) = m.get("quote")
        && !v.is_null()
        && *v != json!(false)
    {
        out.insert("quote".to_string(), v.clone());
    }
    if is_non_empty_array(m.get("quoteChain"))
        && let Some(v) = m.get("quoteChain")
    {
        out.insert("quoteChain".to_string(), v.clone());
    }
    if is_non_empty_array(m.get("reactions"))
        && let Some(v) = m.get("reactions")
    {
        out.insert("reactions".to_string(), v.clone());
    }
    if let Some(v) = m.get("card")
        && !v.is_null()
        && *v != json!(false)
    {
        out.insert("card".to_string(), v.clone());
    }
    if is_non_empty_array(m.get("docLinks"))
        && let Some(v) = m.get("docLinks")
    {
        out.insert("docLinks".to_string(), v.clone());
    }
    if let Some(v) = m.get("meta")
        && !v.is_null()
        && *v != json!(false)
    {
        out.insert("meta".to_string(), v.clone());
    }
    if depth < 2
        && let Some(children) = m.get("mergeForwardChildren").and_then(Value::as_array)
        && !children.is_empty()
    {
        let mapped: Vec<Value> = children
            .iter()
            .map(|c| format_bridge_message(c, depth + 1))
            .collect();
        out.insert("mergeForwardChildren".to_string(), Value::Array(mapped));
    }
    if let Some(atts) = m.get("attachments").and_then(Value::as_array)
        && !atts.is_empty()
    {
        let mapped: Vec<Value> = atts
            .iter()
            .map(|att| {
                let mut m_att = Map::new();
                m_att.insert(
                    "kind".to_string(),
                    att.get("kind").cloned().unwrap_or(Value::Null),
                );
                m_att.insert(
                    "name".to_string(),
                    att.get("name").cloned().unwrap_or(Value::Null),
                );
                if is_truthy_json_str(att.get("fileKey"))
                    && let Some(v) = att.get("fileKey")
                {
                    m_att.insert("fileKey".to_string(), v.clone());
                }
                if is_truthy_json_str(att.get("url"))
                    && let Some(v) = att.get("url")
                {
                    m_att.insert("url".to_string(), v.clone());
                }
                if is_truthy_json_str(att.get("mimeType"))
                    && let Some(v) = att.get("mimeType")
                {
                    m_att.insert("mimeType".to_string(), v.clone());
                }
                if let Some(v) = att.get("size")
                    && !v.is_null()
                {
                    m_att.insert("size".to_string(), v.clone());
                }
                Value::Object(m_att)
            })
            .collect();
        out.insert("attachments".to_string(), Value::Array(mapped));
    }

    Value::Object(out)
}

fn handle_bridge_format_messages(payload: &Value) -> Result<Value, MeshServerError> {
    let msgs = payload
        .get("messages")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .map(|m| format_bridge_message(m, 0))
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    Ok(json!({ "messages": msgs }))
}

fn handle_bridge_filter_and_format_messages(payload: &Value) -> Result<Value, MeshServerError> {
    let query = payload
        .get("query")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_lowercase();
    let limit = payload
        .get("limit")
        .and_then(Value::as_u64)
        .map(|n| n as usize)
        .unwrap_or(0);
    let mut matched: Vec<&Value> = payload
        .get("messages")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter(|m| {
                    if query.is_empty() {
                        return true;
                    }
                    let text_match = m
                        .get("text")
                        .and_then(Value::as_str)
                        .is_some_and(|t| t.to_lowercase().contains(&query));
                    let sender_match = m
                        .get("senderName")
                        .and_then(Value::as_str)
                        .is_some_and(|s| s.to_lowercase().contains(&query));
                    text_match || sender_match
                })
                .collect()
        })
        .unwrap_or_default();

    matched.sort_by(|a, b| {
        let ta = a.get("createdAt").and_then(Value::as_f64).unwrap_or(0.0);
        let tb = b.get("createdAt").and_then(Value::as_f64).unwrap_or(0.0);
        ta.total_cmp(&tb)
    });

    let slice = if limit > 0 && matched.len() > limit {
        &matched[matched.len() - limit..]
    } else {
        &matched[..]
    };
    let formatted: Vec<Value> = slice.iter().map(|m| format_bridge_message(m, 0)).collect();
    Ok(json!({
        "count": formatted.len(),
        "messages": formatted,
    }))
}

fn handle_bridge_prepare_reply(payload: &Value) -> Result<Value, MeshServerError> {
    let channel = req_str(payload, "channel")?;
    let conversation_id = req_str(payload, "conversationId")?;
    let parsed = payload.get("parsed").and_then(Value::as_object);
    let is_draft = payload
        .get("isDraft")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let raw_text = parsed
        .and_then(|p| p.get("text"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let reply_to_message_id = parsed
        .and_then(|p| p.get("replyToMessageId"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());

    if is_draft {
        let mut draft_event = Map::new();
        draft_event.insert("type".to_string(), json!("draft.suggested"));
        draft_event.insert("channel".to_string(), json!(channel));
        draft_event.insert("conversationId".to_string(), json!(conversation_id));
        draft_event.insert("text".to_string(), json!(raw_text));

        let mut response = Map::new();
        response.insert("drafted".to_string(), json!(true));
        response.insert("channel".to_string(), json!(channel));
        response.insert("conversationId".to_string(), json!(conversation_id));

        if let Some(reply_to) = reply_to_message_id {
            draft_event.insert("replyToMessageId".to_string(), json!(reply_to));
            response.insert("replyToMessageId".to_string(), json!(reply_to));
        }
        if let Some(session_id) = trimmed_non_empty_val(payload.get("sessionId")) {
            draft_event.insert("sessionId".to_string(), json!(session_id));
        }

        return Ok(json!({
            "draftEvent": Value::Object(draft_event),
            "response": Value::Object(response),
        }));
    }

    let mut send_input = Map::new();
    send_input.insert("channel".to_string(), json!(channel));
    send_input.insert("conversationId".to_string(), json!(conversation_id));
    send_input.insert(
        "kind".to_string(),
        json!(
            parsed
                .and_then(|p| p.get("kind"))
                .and_then(Value::as_str)
                .unwrap_or("text")
        ),
    );
    send_input.insert("text".to_string(), json!(raw_text));
    if let Some(p) = parsed {
        for key in ["title", "codeLanguage", "attachmentPath"] {
            if let Some(v) = p.get(key).and_then(Value::as_str) {
                send_input.insert(key.to_string(), json!(v));
            }
        }
        if let Some(reply_to) = reply_to_message_id {
            send_input.insert("replyToMessageId".to_string(), json!(reply_to));
        }
        if p.get("threadId").and_then(Value::as_str).is_some() {
            send_input.insert("replyInThread".to_string(), json!(true));
            if p.get("alsoSendToChat").and_then(Value::as_bool) == Some(true) {
                send_input.insert("alsoSendToChat".to_string(), json!(true));
            }
        }
    }
    Ok(json!({ "sendInput": Value::Object(send_input) }))
}

fn trimmed_non_empty_val(v: Option<&Value>) -> Option<String> {
    v.and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
}

fn handle_bridge_filter_conversations(payload: &Value) -> Result<Value, MeshServerError> {
    let unread_only = payload
        .get("unreadOnly")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let muted_only = payload
        .get("mutedOnly")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let query = payload
        .get("query")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_lowercase();
    let limit = parse_bridge_int(payload.get("limit"), 30, 1, 100) as usize;

    let convs = payload
        .get("conversations")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);

    let mut filtered = Vec::new();
    for conv in convs {
        let unread_count = conv.get("unreadCount").and_then(Value::as_i64).unwrap_or(0);
        if unread_only && unread_count <= 0 {
            continue;
        }
        let muted = conv.get("muted").and_then(Value::as_bool).unwrap_or(false);
        if muted_only && !muted {
            continue;
        }
        let title = conv.get("title").and_then(Value::as_str).unwrap_or("");
        let preview = conv
            .get("lastMessagePreview")
            .and_then(Value::as_str)
            .unwrap_or("");
        let sender = conv
            .get("lastSenderName")
            .and_then(Value::as_str)
            .unwrap_or("");
        let conv_id = conv
            .get("conversationId")
            .and_then(Value::as_str)
            .unwrap_or("");
        if !query.is_empty()
            && !title.to_lowercase().contains(&query)
            && !preview.to_lowercase().contains(&query)
            && !sender.to_lowercase().contains(&query)
            && !conv_id.to_lowercase().contains(&query)
        {
            continue;
        }
        let mut obj = Map::new();
        obj.insert(
            "channel".to_string(),
            conv.get("channel").cloned().unwrap_or(Value::Null),
        );
        obj.insert("conversationId".to_string(), json!(conv_id));
        obj.insert(
            "type".to_string(),
            conv.get("type").cloned().unwrap_or(Value::Null),
        );
        if is_truthy_json_str(conv.get("chatMode"))
            && let Some(v) = conv.get("chatMode")
        {
            obj.insert("chatMode".to_string(), v.clone());
        }
        obj.insert("title".to_string(), json!(title));
        if is_truthy_json_str(conv.get("avatarUrl"))
            && let Some(v) = conv.get("avatarUrl")
        {
            obj.insert("avatarUrl".to_string(), v.clone());
        }
        obj.insert("unreadCount".to_string(), json!(unread_count));
        obj.insert("muted".to_string(), json!(muted));
        if !preview.is_empty() {
            obj.insert("lastMessagePreview".to_string(), json!(preview));
        }
        if !sender.is_empty() {
            obj.insert("lastSenderName".to_string(), json!(sender));
        }
        if let Some(v) = conv.get("lastMessageAt")
            && !v.is_null()
        {
            obj.insert("lastMessageAt".to_string(), v.clone());
        }
        if is_truthy_json_str(conv.get("boundProjectDirectory"))
            && let Some(v) = conv.get("boundProjectDirectory")
        {
            obj.insert("boundProjectDirectory".to_string(), v.clone());
        }
        filtered.push(Value::Object(obj));
        if filtered.len() >= limit {
            break;
        }
    }

    Ok(json!({
        "count": filtered.len(),
        "conversations": filtered,
    }))
}

fn handle_bridge_filter_topics(payload: &Value) -> Result<Value, MeshServerError> {
    let requested_conv = payload
        .get("conversationId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    let query = payload
        .get("query")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_lowercase();
    let limit = parse_bridge_int(payload.get("limit"), 20, 1, 50) as usize;

    let topics = payload
        .get("topics")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);

    let mut filtered = Vec::new();
    for t in topics {
        let conv_id = t.get("conversationId").and_then(Value::as_str).unwrap_or("");
        if let Some(req_id) = requested_conv
            && conv_id != req_id
        {
            continue;
        }
        let conv_title = t
            .get("conversationTitle")
            .and_then(Value::as_str)
            .unwrap_or("");
        let root_msg = t.get("rootMessage").unwrap_or(&Value::Null);
        let root_text = root_msg.get("text").and_then(Value::as_str).unwrap_or("");
        let root_sender = root_msg
            .get("senderName")
            .and_then(Value::as_str)
            .unwrap_or("");
        let latest_reply_text = t
            .get("latestReply")
            .and_then(|r| r.get("text"))
            .and_then(Value::as_str);

        if !query.is_empty()
            && !conv_title.to_lowercase().contains(&query)
            && !root_text.to_lowercase().contains(&query)
            && !root_sender.to_lowercase().contains(&query)
            && !latest_reply_text
                .is_some_and(|rt| rt.to_lowercase().contains(&query))
        {
            continue;
        }
        let mut obj = Map::new();
        obj.insert(
            "channel".to_string(),
            t.get("channel").cloned().unwrap_or(Value::Null),
        );
        obj.insert("conversationId".to_string(), json!(conv_id));
        obj.insert("conversationTitle".to_string(), json!(conv_title));
        obj.insert(
            "threadId".to_string(),
            t.get("threadId").cloned().unwrap_or(Value::Null),
        );
        obj.insert(
            "rootMessageId".to_string(),
            root_msg.get("messageId").cloned().unwrap_or(Value::Null),
        );
        obj.insert("rootSenderName".to_string(), json!(root_sender));
        obj.insert("rootText".to_string(), json!(root_text));
        obj.insert(
            "replyCount".to_string(),
            t.get("replyCount").cloned().unwrap_or(Value::Null),
        );
        obj.insert(
            "lastActivityAt".to_string(),
            t.get("lastActivityAt").cloned().unwrap_or(Value::Null),
        );
        if let Some(lr) = t.get("latestReply")
            && !lr.is_null()
        {
            obj.insert("latestReply".to_string(), lr.clone());
        }
        filtered.push(Value::Object(obj));
        if filtered.len() >= limit {
            break;
        }
    }

    Ok(json!({
        "count": filtered.len(),
        "topics": filtered,
    }))
}

fn handle_bridge_filter_search_messages(payload: &Value) -> Result<Value, MeshServerError> {
    let query = payload.get("query").and_then(Value::as_str).unwrap_or("");
    let lower = query.to_lowercase();
    let limit = parse_bridge_int(payload.get("limit"), 20, 1, 100) as usize;
    let buckets = payload
        .get("buckets")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);

    let mut results = Vec::new();
    for bucket in buckets {
        let bucket_title = bucket.get("conversationTitle").and_then(Value::as_str);
        let bucket_conv_id = bucket.get("conversationId").and_then(Value::as_str);
        let bucket_channel = bucket.get("channel").and_then(Value::as_str);
        let msgs = bucket
            .get("messages")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        for m in msgs {
            let text = m.get("text").and_then(Value::as_str).unwrap_or("");
            let sender_name = m.get("senderName").and_then(Value::as_str).unwrap_or("");
            if text.to_lowercase().contains(&lower) || sender_name.to_lowercase().contains(&lower) {
                let mut obj = Map::new();
                obj.insert(
                    "channel".to_string(),
                    bucket_channel
                        .map(|s| json!(s))
                        .unwrap_or_else(|| m.get("channel").cloned().unwrap_or(Value::Null)),
                );
                obj.insert(
                    "conversationId".to_string(),
                    bucket_conv_id
                        .map(|s| json!(s))
                        .unwrap_or_else(|| m.get("conversationId").cloned().unwrap_or(Value::Null)),
                );
                obj.insert(
                    "conversationTitle".to_string(),
                    bucket_title
                        .map(|s| json!(s))
                        .unwrap_or_else(|| {
                            m.get("conversationId").cloned().unwrap_or(Value::Null)
                        }),
                );
                obj.insert(
                    "messageId".to_string(),
                    m.get("messageId").cloned().unwrap_or(Value::Null),
                );
                obj.insert("senderName".to_string(), json!(sender_name));
                obj.insert(
                    "createdAt".to_string(),
                    m.get("createdAt").cloned().unwrap_or(Value::Null),
                );
                obj.insert("text".to_string(), json!(text));
                obj.insert(
                    "mine".to_string(),
                    m.get("mine").cloned().unwrap_or(Value::Null),
                );
                if is_truthy_json_str(m.get("threadId"))
                    && let Some(v) = m.get("threadId")
                {
                    obj.insert("threadId".to_string(), v.clone());
                }
                results.push(Value::Object(obj));
            }
        }
    }

    results.sort_by(|a, b| {
        let tb = b.get("createdAt").and_then(Value::as_i64).unwrap_or(0);
        let ta = a.get("createdAt").and_then(Value::as_i64).unwrap_or(0);
        tb.cmp(&ta)
    });
    results.truncate(limit);

    Ok(json!({
        "query": query,
        "count": results.len(),
        "results": results,
    }))
}

fn supported_operations() -> &'static HashSet<&'static str> {
    static OPS: OnceLock<HashSet<&'static str>> = OnceLock::new();
    OPS.get_or_init(|| {
        [
            "accounts_status",
            "list_conversations",
            "read_context",
            "read_messages",
            "search_messages",
            "list_topics",
            "read_thread",
            "download_media",
            "read_doc",
            "list_inline_tasks",
            "draft_reply",
            "collab_status",
            "collab_discover",
            "collab_read_process",
            "send_reply",
            "send_message",
            "recall_message",
            "react",
            "mark_read",
            "set_muted",
            "set_pinned",
            "bind_project",
            "collab_register",
            "collab_set_status",
            "collab_broadcast",
            "collab_claim",
            "collab_ack",
            "collab_share_process",
            "collab_create_handoff",
            "collab_accept_handoff",
            "collab_send_im",
        ]
        .into_iter()
        .collect()
    })
}

fn is_global_operation(op: &str) -> bool {
    matches!(
        op,
        "accounts_status"
            | "read_doc"
            | "list_conversations"
            | "list_topics"
            | "search_messages"
            | "collab_status"
            | "collab_register"
            | "collab_set_status"
            | "collab_discover"
            | "collab_broadcast"
            | "collab_claim"
            | "collab_ack"
            | "collab_share_process"
            | "collab_read_process"
            | "collab_create_handoff"
            | "collab_accept_handoff"
    )
}

fn handle_bridge_validate_action(payload: &Value) -> Result<Value, MeshServerError> {
    let empty_obj = Map::new();
    let req = payload
        .get("request")
        .and_then(Value::as_object)
        .unwrap_or(&empty_obj);
    let binding = payload.get("binding").and_then(Value::as_object);

    let operation = req
        .get("operation")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");
    if !supported_operations().contains(operation) {
        return Ok(json!({
            "error": "Unsupported hacos_im operation; see capabilities or hacos_im schema for supported operations.",
        }));
    }

    let raw_channel = req.get("channel").and_then(Value::as_str);
    let requested_channel = match raw_channel {
        Some("lark") => Some("lark".to_string()),
        Some(other) if !other.trim().is_empty() => {
            return Ok(json!({ "error": "Invalid IM channel; expected 'lark'." }));
        }
        _ => None,
    };
    let requested_conversation_id = trimmed_non_empty(req, "conversationId");

    let mut parsed = Map::new();
    let (resolved_channel, resolved_conv_id): (Option<String>, Option<String>);

    if is_global_operation(operation) {
        resolved_channel = requested_channel.clone();
        resolved_conv_id = requested_conversation_id.clone();

        match operation {
            "read_doc" => {
                let url = trimmed_non_empty(req, "url").unwrap_or_default();
                let token = trimmed_non_empty(req, "token");
                let doc_type = trimmed_non_empty(req, "docType");
                if url.is_empty() && token.is_none() {
                    return Ok(json!({ "error": "Missing url or token for read_doc." }));
                }
                let final_url = if !url.is_empty() {
                    url
                } else {
                    format!(
                        "https://feishu.cn/{}/{}",
                        doc_type.as_deref().unwrap_or("docx"),
                        token.as_deref().unwrap_or("")
                    )
                };
                parsed.insert("url".to_string(), json!(final_url));
                if let Some(dt) = doc_type {
                    parsed.insert("docType".to_string(), json!(dt));
                }
                if let Some(tk) = token {
                    parsed.insert("token".to_string(), json!(tk));
                }
            }
            "list_conversations" => {
                parsed.insert(
                    "cacheOnly".to_string(),
                    json!(parse_bridge_optional_bool(req.get("cacheOnly")).unwrap_or(false)),
                );
                parsed.insert(
                    "unreadOnly".to_string(),
                    json!(parse_bridge_optional_bool(req.get("unreadOnly")).unwrap_or(false)),
                );
                parsed.insert(
                    "mutedOnly".to_string(),
                    json!(parse_bridge_optional_bool(req.get("mutedOnly")).unwrap_or(false)),
                );
                let q = req
                    .get("query")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim()
                    .to_lowercase();
                parsed.insert("query".to_string(), json!(q));
                parsed.insert(
                    "limit".to_string(),
                    json!(parse_bridge_int(req.get("limit"), 30, 1, 100)),
                );
            }
            "list_topics" => {
                let q = req
                    .get("query")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim()
                    .to_lowercase();
                parsed.insert("query".to_string(), json!(q));
                parsed.insert(
                    "limit".to_string(),
                    json!(parse_bridge_int(req.get("limit"), 20, 1, 50)),
                );
            }
            "search_messages" => {
                let Some(q) = trimmed_non_empty(req, "query") else {
                    return Ok(json!({ "error": "Missing non-empty query for search_messages." }));
                };
                parsed.insert("query".to_string(), json!(q));
                parsed.insert(
                    "limit".to_string(),
                    json!(parse_bridge_int(req.get("limit"), 20, 1, 100)),
                );
                parsed.insert(
                    "cacheOnly".to_string(),
                    json!(parse_bridge_optional_bool(req.get("cacheOnly")).unwrap_or(true)),
                );
            }
            _ => {}
        }
    } else {
        if let Some(b) = binding {
            let b_channel = b.get("channel").and_then(Value::as_str).unwrap_or("");
            let b_conv = b.get("conversationId").and_then(Value::as_str).unwrap_or("");
            if let Some(ref rc) = requested_channel
                && rc != b_channel
            {
                return Ok(json!({
                    "error": "Requested channel does not match this session's bound IM conversation.",
                }));
            }
            if let Some(ref r_conv) = requested_conversation_id
                && r_conv != b_conv
            {
                return Ok(json!({
                    "error": "Requested conversationId does not match this session's bound IM conversation.",
                }));
            }
        }

        let binding_channel = binding
            .and_then(|b| b.get("channel"))
            .and_then(Value::as_str)
            .map(ToString::to_string);
        let binding_conv = binding
            .and_then(|b| b.get("conversationId"))
            .and_then(Value::as_str)
            .map(ToString::to_string);
        let binding_anchor = binding
            .and_then(|b| b.get("anchorMessageId"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);

        let ch = binding_channel.or_else(|| requested_channel.clone());
        let conv = binding_conv.or_else(|| requested_conversation_id.clone());
        let (Some(ch), Some(conv)) = (ch, conv) else {
            return Ok(json!({
                "error": "No IM conversation is bound to this session; pass both channel ('lark') and conversationId.",
            }));
        };
        resolved_channel = Some(ch.clone());
        resolved_conv_id = Some(conv.clone());

        match operation {
            "collab_send_im" => {
                let headline = trimmed_non_empty(req, "headline")
                    .or_else(|| trimmed_non_empty(req, "title"))
                    .unwrap_or_default();
                let summary = trimmed_non_empty(req, "summary")
                    .or_else(|| trimmed_non_empty(req, "text"));
                let ref_val = trimmed_non_empty(req, "envelopeRef")
                    .or_else(|| trimmed_non_empty(req, "broadcastId"))
                    .or_else(|| trimmed_non_empty(req, "handoffId"))
                    .or_else(|| trimmed_non_empty(req, "processId"))
                    .unwrap_or_default();
                let kind = trimmed_non_empty(req, "envelopeKind")
                    .unwrap_or_else(|| "broadcast".to_string());
                let state = trimmed_non_empty(req, "envelopeState")
                    .unwrap_or_else(|| "open".to_string());
                let actor = trimmed_non_empty(req, "envelopeActor")
                    .or_else(|| trimmed_non_empty(req, "actorId"))
                    .unwrap_or_else(|| "act_local".to_string());
                if headline.is_empty() || ref_val.is_empty() {
                    return Ok(json!({
                        "error": "Missing headline/title or envelopeRef for collab_send_im.",
                    }));
                }
                parsed.insert("headline".to_string(), json!(headline));
                if let Some(s) = summary {
                    parsed.insert("summary".to_string(), json!(s));
                }
                parsed.insert("ref".to_string(), json!(ref_val));
                parsed.insert("kind".to_string(), json!(kind));
                parsed.insert("state".to_string(), json!(state));
                parsed.insert("actor".to_string(), json!(actor));
                if let Some(u) = trimmed_non_empty(req, "envelopeUrl") {
                    parsed.insert("url".to_string(), json!(u));
                }
                if let Some(t) = trimmed_non_empty(req, "envelopeTitle")
                    .or_else(|| trimmed_non_empty(req, "title"))
                {
                    parsed.insert("title".to_string(), json!(t));
                }
            }
            "read_context" | "read_messages" => {
                parsed.insert(
                    "limit".to_string(),
                    json!(parse_bridge_int(req.get("limit"), 20, 1, 100)),
                );
                parsed.insert(
                    "cacheOnly".to_string(),
                    json!(parse_bridge_optional_bool(req.get("cacheOnly")).unwrap_or(false)),
                );
                if req.contains_key("beforeSeq") {
                    let b = parse_bridge_int(req.get("beforeSeq"), 0, 1, MAX_SAFE_INTEGER);
                    if b > 0 {
                        parsed.insert("beforeSeq".to_string(), json!(b));
                    }
                }
                let q = req
                    .get("query")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim()
                    .to_lowercase();
                parsed.insert("query".to_string(), json!(q));
            }
            "read_thread" => {
                let Some(tid) = trimmed_non_empty(req, "threadId") else {
                    return Ok(json!({ "error": "Missing threadId for read_thread." }));
                };
                parsed.insert("threadId".to_string(), json!(tid));
            }
            "download_media" => {
                let message_id = trimmed_non_empty(req, "messageId").or(binding_anchor);
                let file_key = trimmed_non_empty(req, "fileKey");
                let (Some(message_id), Some(file_key)) = (message_id, file_key) else {
                    return Ok(json!({ "error": "Missing messageId or fileKey for download_media." }));
                };
                let kind = req
                    .get("kind")
                    .and_then(Value::as_str)
                    .filter(|k| matches!(*k, "image" | "file" | "audio" | "video" | "sticker"))
                    .unwrap_or("file");
                parsed.insert("messageId".to_string(), json!(message_id));
                parsed.insert("fileKey".to_string(), json!(file_key));
                parsed.insert("kind".to_string(), json!(kind));
            }
            "list_inline_tasks" => {}
            "draft_reply" | "send_reply" | "send_message" => {
                let raw_text = req
                    .get("text")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim()
                    .to_string();
                let attachment_path = trimmed_non_empty(req, "attachmentPath");
                let utf16_len = raw_text.encode_utf16().count();
                if operation == "draft_reply" && (raw_text.is_empty() || utf16_len > 4000) {
                    return Ok(json!({
                        "error": "Reply text must be a non-empty string up to 4000 characters.",
                    }));
                }
                if operation != "draft_reply" && raw_text.is_empty() && attachment_path.is_none() {
                    return Ok(json!({
                        "error": "Provide non-empty text (up to 4000 characters) or attachmentPath.",
                    }));
                }
                if utf16_len > 4000 {
                    return Ok(json!({
                        "error": "Reply text must not exceed 4000 characters.",
                    }));
                }

                let reply_to_message_id = trimmed_non_empty(req, "replyToMessageId").or_else(|| {
                    if operation == "draft_reply" {
                        binding_anchor.filter(|a| a != &conv)
                    } else {
                        None
                    }
                });
                let thread_id = trimmed_non_empty(req, "threadId");

                if operation != "draft_reply" {
                    if !raw_text.is_empty() && outbound_secret_re().is_match(&raw_text) {
                        return Ok(json!({
                            "error": "Refusing to send a reply containing secret-like credentials.",
                        }));
                    }
                    if let Some(ref path) = attachment_path {
                        let is_file = fs::metadata(path).map(|m| m.is_file()).unwrap_or(false);
                        if !is_file {
                            return Ok(json!({
                                "error": format!("Attachment file does not exist: {path}"),
                            }));
                        }
                    }
                }

                let kind = req
                    .get("kind")
                    .and_then(Value::as_str)
                    .filter(|k| {
                        matches!(
                            *k,
                            "markdown" | "post" | "code" | "image" | "file" | "video" | "audio"
                        )
                    })
                    .unwrap_or("text");
                let also_send_to_chat =
                    parse_bridge_optional_bool(req.get("alsoSendToChat")) == Some(true);

                parsed.insert("text".to_string(), json!(raw_text));
                parsed.insert("kind".to_string(), json!(kind));
                parsed.insert("alsoSendToChat".to_string(), json!(also_send_to_chat));
                if let Some(p) = attachment_path {
                    parsed.insert("attachmentPath".to_string(), json!(p));
                }
                if let Some(r) = reply_to_message_id {
                    parsed.insert("replyToMessageId".to_string(), json!(r));
                }
                if let Some(t) = thread_id {
                    parsed.insert("threadId".to_string(), json!(t));
                }
                if let Some(t) = trimmed_non_empty(req, "title") {
                    parsed.insert("title".to_string(), json!(t));
                }
                if let Some(cl) = trimmed_non_empty(req, "codeLanguage") {
                    parsed.insert("codeLanguage".to_string(), json!(cl));
                }
            }
            "mark_read" => {
                if req.contains_key("seq") {
                    parsed.insert(
                        "seq".to_string(),
                        json!(parse_bridge_int(req.get("seq"), 0, 1, MAX_SAFE_INTEGER)),
                    );
                }
            }
            "recall_message" => {
                let Some(message_id) = trimmed_non_empty(req, "messageId") else {
                    return Ok(json!({ "error": "Missing messageId for recall_message." }));
                };
                parsed.insert("messageId".to_string(), json!(message_id));
            }
            "set_muted" => {
                let Some(muted) = parse_bridge_optional_bool(req.get("muted")) else {
                    return Ok(json!({ "error": "Missing boolean muted parameter for set_muted." }));
                };
                parsed.insert("muted".to_string(), json!(muted));
            }
            "set_pinned" => {
                let Some(pinned) = parse_bridge_optional_bool(req.get("pinned")) else {
                    return Ok(json!({ "error": "Missing boolean pinned parameter for set_pinned." }));
                };
                parsed.insert("pinned".to_string(), json!(pinned));
            }
            "bind_project" => {
                let Some(Value::String(dir)) = req.get("projectDirectory") else {
                    return Ok(json!({
                        "error": "Missing projectDirectory string parameter for bind_project.",
                    }));
                };
                parsed.insert("projectDirectory".to_string(), json!(dir.trim()));
            }
            _ => {
                let message_id = trimmed_non_empty(req, "messageId").or(binding_anchor);
                let Some(message_id) = message_id else {
                    return Ok(json!({ "error": "Missing messageId for reaction." }));
                };
                let Some(raw_emoji) = trimmed_non_empty(req, "emoji") else {
                    return Ok(json!({ "error": "Missing emoji token for reaction." }));
                };
                let emoji = resolve_lark_emoji_code(&raw_emoji).unwrap_or(raw_emoji);
                let add = parse_bridge_optional_bool(req.get("add")).unwrap_or(true);
                parsed.insert("messageId".to_string(), json!(message_id));
                parsed.insert("emoji".to_string(), json!(emoji));
                parsed.insert("add".to_string(), json!(add));
                if let Some(rid) = trimmed_non_empty(req, "reactionId") {
                    parsed.insert("reactionId".to_string(), json!(rid));
                }
            }
        }
    }

    Ok(json!({
        "ok": true,
        "operation": operation,
        "channel": resolved_channel,
        "conversationId": resolved_conv_id,
        "requestedChannel": requested_channel,
        "requestedConversationId": requested_conversation_id,
        "parsed": Value::Object(parsed),
    }))
}

fn handle_conversations_sync_and_apply_prefs(
    inline_tasks: &Arc<crate::store::InlineTaskStoreService>,
    payload: &Value,
) -> Result<Value, MeshServerError> {
    let cache_only = payload
        .get("cacheOnly")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let inline_db_path = payload
        .get("inlineTasksDbPath")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    let conversations = payload
        .get("conversations")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();

    let mut mute_prefs = payload
        .get("mutePrefs")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let mut pin_prefs = payload
        .get("pinPrefs")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();

    if let Some(db_path) = inline_db_path {
        if let Ok(Value::Object(map)) = inline_tasks.handle_request(json!({
            "action": "listConversationMutePrefs",
            "dbPath": db_path,
        })) {
            for (k, v) in map {
                mute_prefs.insert(k, v);
            }
        }
        if let Ok(Value::Object(map)) = inline_tasks.handle_request(json!({
            "action": "listConversationPinPrefs",
            "dbPath": db_path,
        })) {
            for (k, v) in map {
                pin_prefs.insert(k, v);
            }
        }
    }

    let mut mute_updates = Vec::new();
    let mut pin_updates = Vec::new();

    if !cache_only {
        for conv in &conversations {
            let channel = conv.get("channel").and_then(Value::as_str).unwrap_or("");
            let conv_id = conv
                .get("conversationId")
                .and_then(Value::as_str)
                .unwrap_or("");
            if channel.is_empty() || conv_id.is_empty() {
                continue;
            }
            let key = format!("{channel}:{conv_id}");
            if let Some(conv_muted) = conv.get("muted").and_then(Value::as_bool)
                && let Some(pref) = mute_prefs.get(&key).and_then(Value::as_object)
                && pref.get("syncedToRemote").and_then(Value::as_bool) == Some(true)
                && pref.get("muted").and_then(Value::as_bool) != Some(conv_muted)
            {
                let pref_val = json!({ "muted": conv_muted, "syncedToRemote": true });
                mute_prefs.insert(key.clone(), pref_val);
                if let Some(db_path) = inline_db_path {
                    inline_tasks
                        .handle_request(json!({
                            "action": "setConversationMutedPref",
                            "dbPath": db_path,
                            "channel": channel,
                            "conversationId": conv_id,
                            "muted": conv_muted,
                            "syncedToRemote": true,
                        }))
                        .map_err(MeshServerError::BadRequest)?;
                }
                mute_updates.push(json!({
                    "key": key,
                    "channel": channel,
                    "conversationId": conv_id,
                    "muted": conv_muted,
                    "syncedToRemote": true,
                }));
            }
            if let Some(conv_pinned) = conv.get("pinned").and_then(Value::as_bool)
                && let Some(pref) = pin_prefs.get(&key).and_then(Value::as_object)
                && pref.get("syncedToRemote").and_then(Value::as_bool) == Some(true)
                && pref.get("pinned").and_then(Value::as_bool) != Some(conv_pinned)
            {
                let pref_val = json!({ "pinned": conv_pinned, "syncedToRemote": true });
                pin_prefs.insert(key.clone(), pref_val);
                if let Some(db_path) = inline_db_path {
                    inline_tasks
                        .handle_request(json!({
                            "action": "setConversationPinnedPref",
                            "dbPath": db_path,
                            "channel": channel,
                            "conversationId": conv_id,
                            "pinned": conv_pinned,
                            "syncedToRemote": true,
                        }))
                        .map_err(MeshServerError::BadRequest)?;
                }
                pin_updates.push(json!({
                    "key": key,
                    "channel": channel,
                    "conversationId": conv_id,
                    "pinned": conv_pinned,
                    "syncedToRemote": true,
                }));
            }
        }
    }

    let applied: Vec<Value> = if mute_prefs.is_empty() && pin_prefs.is_empty() {
        conversations
    } else {
        conversations
            .into_iter()
            .map(|mut conv| {
                let channel = conv
                    .get("channel")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let conv_id = conv
                    .get("conversationId")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let key = format!("{channel}:{conv_id}");
                if let Some(obj) = conv.as_object_mut() {
                    if let Some(pref) = mute_prefs.get(&key).and_then(Value::as_object) {
                        let synced = pref
                            .get("syncedToRemote")
                            .and_then(Value::as_bool)
                            .unwrap_or(false);
                        let has_muted = obj.get("muted").is_some_and(|v| !v.is_null());
                        if (!synced || !has_muted)
                            && let Some(muted) = pref.get("muted").and_then(Value::as_bool)
                        {
                            obj.insert("muted".to_string(), json!(muted));
                        }
                    }
                    if let Some(pref) = pin_prefs.get(&key).and_then(Value::as_object) {
                        let synced = pref
                            .get("syncedToRemote")
                            .and_then(Value::as_bool)
                            .unwrap_or(false);
                        let has_pinned = obj.get("pinned").is_some_and(|v| !v.is_null());
                        if (!synced || !has_pinned)
                            && let Some(pinned) = pref.get("pinned").and_then(Value::as_bool)
                        {
                            obj.insert("pinned".to_string(), json!(pinned));
                        }
                    }
                }
                conv
            })
            .collect()
    };

    Ok(json!({
        "conversations": applied,
        "muteUpdates": mute_updates,
        "pinUpdates": pin_updates,
        "mutePrefs": mute_prefs,
        "pinPrefs": pin_prefs,
    }))
}

fn handle_task_inspect_overlays(payload: &Value) -> Result<Value, MeshServerError> {
    let data_dir = req_str(payload, "dataDir")?;
    let items = payload
        .get("items")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);

    let mut entries = Vec::with_capacity(items.len());
    for item in items {
        let overlay_id = item
            .get("overlayId")
            .and_then(Value::as_str)
            .unwrap_or("");
        let project_dir = item.get("projectDirectory").and_then(Value::as_str);
        let (directory, valid) = resolve_valid_im_project_dir_inner(data_dir, &[project_dir])?;
        let mut obj = Map::new();
        obj.insert("overlayId".to_string(), json!(overlay_id));
        obj.insert("valid".to_string(), json!(valid));
        obj.insert("directory".to_string(), json!(directory));
        if !valid {
            let hex = uuid::Uuid::new_v4().simple().to_string();
            obj.insert("nextSessionId".to_string(), json!(format!("ses_im{}", &hex[..20])));
        }
        entries.push(Value::Object(obj));
    }

    Ok(json!({ "entries": entries }))
}

fn handle_bridge_merge_search_conversations(payload: &Value) -> Result<Value, MeshServerError> {
    let max_count = payload
        .get("maxCount")
        .and_then(Value::as_u64)
        .map(|n| n as usize)
        .unwrap_or(20);
    let mut merged = Vec::new();
    let mut seen = HashSet::new();

    for key_name in ["primary"] {
        let Some(arr) = payload.get(key_name).and_then(Value::as_array) else {
            continue;
        };
        for conv in arr {
            let channel = conv.get("channel").and_then(Value::as_str).unwrap_or("");
            let conv_id = conv
                .get("conversationId")
                .and_then(Value::as_str)
                .unwrap_or("");
            let key = format!("{channel}:{conv_id}");
            if seen.insert(key) {
                merged.push(conv.clone());
                if max_count > 0 && merged.len() >= max_count {
                    return Ok(json!({ "conversations": merged }));
                }
            }
        }
    }

    Ok(json!({ "conversations": merged }))
}

fn parsed_str(parsed: Option<&Map<String, Value>>, key: &str) -> String {
    parsed
        .and_then(|p| p.get(key))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string()
}

fn encode_collab_im_from_parsed(parsed: Option<&Map<String, Value>>) -> Result<String, MeshServerError> {
    let mut env = Map::new();
    env.insert("mdp".to_string(), json!("1.1"));
    env.insert(
        "kind".to_string(),
        json!(
            parsed
                .and_then(|p| p.get("kind"))
                .and_then(Value::as_str)
                .unwrap_or("broadcast")
        ),
    );
    env.insert("ref".to_string(), json!(parsed_str(parsed, "ref")));
    env.insert(
        "actor".to_string(),
        json!(
            parsed
                .and_then(|p| p.get("actor"))
                .and_then(Value::as_str)
                .unwrap_or("act_local")
        ),
    );
    env.insert(
        "state".to_string(),
        json!(
            parsed
                .and_then(|p| p.get("state"))
                .and_then(Value::as_str)
                .unwrap_or("open")
        ),
    );
    if let Some(url) = parsed.and_then(|p| p.get("url")).and_then(Value::as_str) {
        env.insert("url".to_string(), json!(url));
    }
    if let Some(title) = parsed.and_then(|p| p.get("title")).and_then(Value::as_str) {
        env.insert("title".to_string(), json!(title));
    }
    let mut encode_req = Map::new();
    encode_req.insert("headline".to_string(), json!(parsed_str(parsed, "headline")));
    if let Some(summary) = parsed.and_then(|p| p.get("summary")).and_then(Value::as_str) {
        encode_req.insert("summary".to_string(), json!(summary));
    }
    encode_req.insert("envelope".to_string(), Value::Object(env));
    let encoded = handle_encode_collab_im(&Value::Object(encode_req))?;
    Ok(encoded
        .get("text")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string())
}

fn sanitize_stage_filename(raw_name: &str) -> String {
    let base = Path::new(raw_name)
        .file_name()
        .and_then(|s| s.to_str())
        .filter(|s| !s.is_empty())
        .unwrap_or("attachment.bin");
    base.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == '.' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

fn handle_task_plan_attachment_downloads(payload: &Value) -> Result<Value, MeshServerError> {
    let data_dir = req_str(payload, "dataDir")?;
    let overlay_id = req_str(payload, "overlayId")?;
    let stage_dir = Path::new(data_dir).join("staging").join(overlay_id);
    let source_messages = payload
        .get("sourceMessages")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);

    let mut downloads = Vec::new();
    for msg in source_messages {
        let msg_id = msg.get("messageId").and_then(Value::as_str).unwrap_or("");
        let Some(atts) = msg.get("attachments").and_then(Value::as_array) else {
            continue;
        };
        for att in atts {
            let file_key = att
                .get("fileKey")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty());
            let url = att
                .get("url")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty());
            let Some(key_or_url) = file_key.or(url) else {
                continue;
            };
            let att_name = att
                .get("name")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or("attachment.bin");
            let safe_name = sanitize_stage_filename(att_name);
            let dest = stage_dir.join(format!("{msg_id}_{safe_name}"));
            let raw_kind = att.get("kind").and_then(Value::as_str).unwrap_or("file");
            let dl_kind = if raw_kind == "image" { "image" } else { "file" };
            downloads.push(json!({
                "messageId": msg_id,
                "fileKey": key_or_url,
                "url": url.unwrap_or(key_or_url),
                "kind": dl_kind,
                "rawKind": raw_kind,
                "name": att.get("name").and_then(Value::as_str).unwrap_or(""),
                "dest": dest.to_string_lossy(),
            }));
        }
    }

    Ok(json!({ "downloads": downloads }))
}

fn lark_profile_payload(action: &str, payload: &Value, extra: Map<String, Value>) -> Value {
    let mut map = Map::new();
    map.insert("action".to_string(), json!(action));
    for key in [
        "dbPath",
        "filePath",
        "apiOrigin",
        "accountsOrigin",
        "selfOpenId",
        "selfAvatarUrl",
    ] {
        if let Some(v) = payload.get(key) {
            map.insert(key.to_string(), v.clone());
        }
    }
    for (k, v) in extra {
        map.insert(k, v);
    }
    Value::Object(map)
}

fn build_lark_sync_result(res: &Value) -> Value {
    let mut sync_res = Map::new();
    for key in ["creds", "changedConversations", "events"] {
        if let Some(v) = res.get(key).filter(|v| !v.is_null()) {
            sync_res.insert(key.to_string(), v.clone());
        }
    }
    Value::Object(sync_res)
}

async fn handle_bridge_lark_channel_op(
    lark: &Arc<channel_lark::LarkWsBridgeService>,
    payload: &Value,
) -> Result<Value, MeshServerError> {
    let operation = req_str(payload, "operation")?;
    let conversation_id = req_str(payload, "conversationId")?;
    let parsed = payload.get("parsed").and_then(Value::as_object);
    let reaction_epoch = payload
        .get("reactionThrottleEpoch")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let thread_epoch = payload
        .get("threadThrottleEpoch")
        .and_then(Value::as_u64)
        .unwrap_or(0);

    match operation {
        "collab_send_im" => {
            let text = encode_collab_im_from_parsed(parsed)?;
            let idempotency_key = payload
                .get("idempotencyKey")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned)
                .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
            let mut extra = Map::new();
            extra.insert("threadThrottleEpoch".to_string(), json!(thread_epoch));
            extra.insert("idempotencyKey".to_string(), json!(idempotency_key));
            extra.insert(
                "input".to_string(),
                json!({
                    "channel": "lark",
                    "conversationId": conversation_id,
                    "kind": "markdown",
                    "text": text,
                }),
            );
            let req = lark_profile_payload("sync.sendMessage", payload, extra);
            let res = lark
                .handle_request(req)
                .await
                .map_err(MeshServerError::BadRequest)?;
            let message_id = res
                .get("message")
                .and_then(|m| m.get("messageId"))
                .and_then(Value::as_str)
                .unwrap_or("");
            Ok(json!({
                "response": {
                    "sent": true,
                    "messageId": message_id,
                    "channel": "lark",
                    "conversationId": conversation_id,
                    "text": text,
                },
                "syncResult": build_lark_sync_result(&res),
            }))
        }
        "read_context" | "read_messages" => {
            let limit = parsed
                .and_then(|p| p.get("limit"))
                .and_then(Value::as_u64)
                .unwrap_or(20);
            let cache_only = parsed
                .and_then(|p| p.get("cacheOnly"))
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let mut out = Map::new();
            let raw_list = if cache_only {
                let mut extra = Map::new();
                extra.insert("conversationId".to_string(), json!(conversation_id));
                extra.insert("limit".to_string(), json!(limit));
                let res = lark
                    .handle_request(lark_profile_payload("messages.listCached", payload, extra))
                    .await
                    .map_err(MeshServerError::BadRequest)?;
                res.get("messages").cloned().unwrap_or_else(|| json!([]))
            } else {
                let mut extra = Map::new();
                extra.insert("conversationId".to_string(), json!(conversation_id));
                extra.insert("limit".to_string(), json!(limit.clamp(1, 50)));
                extra.insert("reactionLimit".to_string(), json!(12));
                extra.insert("reactionMinIntervalMs".to_string(), json!(0));
                extra.insert("reactionThrottleEpoch".to_string(), json!(reaction_epoch));
                extra.insert("threadThrottleEpoch".to_string(), json!(thread_epoch));
                let res = lark
                    .handle_request(lark_profile_payload("messages.listAndSync", payload, extra))
                    .await
                    .map_err(MeshServerError::BadRequest)?;
                out.insert("syncResult".to_string(), build_lark_sync_result(&res));
                res.get("messages").cloned().unwrap_or_else(|| json!([]))
            };
            let formatted = handle_bridge_filter_and_format_messages(&json!({
                "messages": raw_list,
                "query": parsed_str(parsed, "query"),
                "limit": limit,
            }))?;
            out.insert(
                "response".to_string(),
                json!({
                    "channel": "lark",
                    "conversationId": conversation_id,
                    "count": formatted.get("count").cloned().unwrap_or_else(|| json!(0)),
                    "messages": formatted.get("messages").cloned().unwrap_or_else(|| json!([])),
                }),
            );
            Ok(Value::Object(out))
        }
        "read_thread" => {
            let thread_id = parsed_str(parsed, "threadId");
            let mut extra = Map::new();
            extra.insert("conversationId".to_string(), json!(conversation_id));
            extra.insert("threadId".to_string(), json!(thread_id));
            extra.insert("reactionThrottleEpoch".to_string(), json!(reaction_epoch));
            extra.insert("threadThrottleEpoch".to_string(), json!(thread_epoch));
            let res = lark
                .handle_request(lark_profile_payload(
                    "messages.listThreadAndSync",
                    payload,
                    extra,
                ))
                .await
                .map_err(MeshServerError::BadRequest)?;
            let raw_list = res.get("messages").cloned().unwrap_or_else(|| json!([]));
            let formatted = handle_bridge_filter_and_format_messages(&json!({
                "messages": raw_list,
            }))?;
            let mut out = Map::new();
            out.insert("syncResult".to_string(), build_lark_sync_result(&res));
            out.insert(
                "response".to_string(),
                json!({
                    "channel": "lark",
                    "conversationId": conversation_id,
                    "threadId": thread_id,
                    "count": formatted.get("count").cloned().unwrap_or_else(|| json!(0)),
                    "messages": formatted.get("messages").cloned().unwrap_or_else(|| json!([])),
                }),
            );
            Ok(Value::Object(out))
        }
        "send_reply" | "send_message" => {
            let prep = handle_bridge_prepare_reply(&json!({
                "channel": "lark",
                "conversationId": conversation_id,
                "isDraft": false,
                "parsed": parsed.map(|p| Value::Object(p.clone())).unwrap_or_else(|| json!({})),
            }))?;
            let send_input = prep
                .get("sendInput")
                .cloned()
                .ok_or_else(|| MeshServerError::BadRequest("missing sendInput".to_string()))?;
            let idempotency_key = send_input
                .get("uuid")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    payload
                        .get("idempotencyKey")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                })
                .map(ToOwned::to_owned)
                .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
            let mut extra = Map::new();
            extra.insert("threadThrottleEpoch".to_string(), json!(thread_epoch));
            extra.insert("idempotencyKey".to_string(), json!(idempotency_key));
            extra.insert("input".to_string(), send_input);
            let res = lark
                .handle_request(lark_profile_payload("sync.sendMessage", payload, extra))
                .await
                .map_err(MeshServerError::BadRequest)?;
            let message_id = res
                .get("message")
                .and_then(|m| m.get("messageId"))
                .and_then(Value::as_str)
                .unwrap_or("");
            Ok(json!({
                "response": {
                    "sent": true,
                    "messageId": message_id,
                    "channel": "lark",
                    "conversationId": conversation_id,
                },
                "syncResult": build_lark_sync_result(&res),
            }))
        }
        "mark_read" => {
            let mut out = Map::new();
            if let Ok(res) = lark
                .handle_request(lark_profile_payload(
                    "conversations.hydrateCachedList",
                    payload,
                    Map::new(),
                ))
                .await
                && let Some(convs) = res.get("conversations").and_then(Value::as_array)
                && let Some(matched) = convs.iter().find(|c| {
                    c.get("conversationId").and_then(Value::as_str) == Some(conversation_id)
                })
            {
                let unread = matched
                    .get("unreadCount")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                if unread > 0 {
                    let mut updated = matched.clone();
                    if let Some(obj) = updated.as_object_mut() {
                        obj.insert("unreadCount".to_string(), json!(0));
                    }
                    out.insert(
                        "emitEvent".to_string(),
                        json!({
                            "type": "conversations.updated",
                            "channel": "lark",
                            "conversations": [updated],
                        }),
                    );
                }
            }
            out.insert(
                "response".to_string(),
                json!({
                    "markedRead": true,
                    "channel": "lark",
                    "conversationId": conversation_id,
                    "syncedToRemote": false,
                }),
            );
            Ok(Value::Object(out))
        }
        "recall_message" => {
            let mid = parsed_str(parsed, "messageId");
            let mut extra = Map::new();
            extra.insert("conversationId".to_string(), json!(conversation_id));
            extra.insert("messageId".to_string(), json!(mid));
            let res = lark
                .handle_request(lark_profile_payload(
                    "conversations.recallMessage",
                    payload,
                    extra,
                ))
                .await
                .map_err(MeshServerError::BadRequest)?;
            let mut out = Map::new();
            out.insert("syncResult".to_string(), build_lark_sync_result(&res));
            out.insert(
                "response".to_string(),
                json!({
                    "recalled": true,
                    "messageId": mid,
                    "channel": "lark",
                    "conversationId": conversation_id,
                }),
            );
            Ok(Value::Object(out))
        }
        "bind_project" => {
            let dir = parsed_str(parsed, "projectDirectory");
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as i64)
                .unwrap_or(0);
            let mut extra = Map::new();
            extra.insert("conversationId".to_string(), json!(conversation_id));
            extra.insert("projectDirectory".to_string(), json!(dir));
            extra.insert("updatedAt".to_string(), json!(now_ms));
            lark.handle_request(lark_profile_payload(
                "cache.conversations.bindProject",
                payload,
                extra,
            ))
            .await
            .map_err(MeshServerError::BadRequest)?;
            Ok(json!({
                "response": {
                    "bound": true,
                    "channel": "lark",
                    "conversationId": conversation_id,
                    "projectDirectory": dir,
                },
            }))
        }
        "react" => {
            let mid = parsed_str(parsed, "messageId");
            let emoji = parsed_str(parsed, "emoji");
            let add = parsed
                .and_then(|p| p.get("add"))
                .and_then(Value::as_bool)
                .unwrap_or(true);
            let reaction_id = parsed
                .and_then(|p| p.get("reactionId"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty());
            let mut extra = Map::new();
            extra.insert("conversationId".to_string(), json!(conversation_id));
            extra.insert("messageId".to_string(), json!(mid));
            extra.insert("emoji".to_string(), json!(emoji));
            extra.insert("add".to_string(), json!(add));
            if let Some(rid) = reaction_id {
                extra.insert("reactionId".to_string(), json!(rid));
            }
            let res = lark
                .handle_request(lark_profile_payload("reactions.toggle", payload, extra))
                .await
                .map_err(MeshServerError::BadRequest)?;
            let mut out = Map::new();
            out.insert("syncResult".to_string(), build_lark_sync_result(&res));
            out.insert(
                "response".to_string(),
                json!({
                    "reacted": add,
                    "emoji": emoji,
                    "messageId": mid,
                    "channel": "lark",
                    "conversationId": conversation_id,
                }),
            );
            Ok(Value::Object(out))
        }
        _ => Err(MeshServerError::BadRequest(format!(
            "unsupported bridge lark channel operation: {operation}"
        ))),
    }
}

async fn handle_bridge_set_preference(
    lark: &Arc<channel_lark::LarkWsBridgeService>,
    inline_tasks: &Arc<crate::store::InlineTaskStoreService>,
    payload: &Value,
) -> Result<Value, MeshServerError> {
    let kind = req_str(payload, "kind")?;
    let channel = req_str(payload, "channel")?;
    let conversation_id = req_str(payload, "conversationId")?;
    let value = payload
        .get("value")
        .and_then(Value::as_bool)
        .ok_or_else(|| MeshServerError::BadRequest("missing required boolean 'value'".to_string()))?;
    let inline_db_path = req_str(payload, "inlineTasksDbPath")?;
    let emit_conv = payload
        .get("emitConversation")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    if kind != "muted" && kind != "pinned" {
        return Err(MeshServerError::BadRequest(format!(
            "unsupported preference kind: {kind}"
        )));
    }
    if channel != "lark" {
        return Err(MeshServerError::BadRequest(format!(
            "unsupported channel: {channel}"
        )));
    }

    let mut out = Map::new();
    let (resolved_val, synced_to_remote) = {
        let mut extra = Map::new();
        extra.insert("conversationId".to_string(), json!(conversation_id));
        extra.insert(kind.to_string(), json!(value));
        let action = if kind == "muted" {
            "conversations.setMuted"
        } else {
            "conversations.setPinned"
        };
        let res = lark
            .handle_request(lark_profile_payload(action, payload, extra))
            .await
            .map_err(MeshServerError::BadRequest)?;
        if kind == "muted" {
            out.insert("syncResult".to_string(), build_lark_sync_result(&res));
        }
        let rv = res.get(kind).and_then(Value::as_bool).unwrap_or(value);
        let sr = res
            .get("syncedToRemote")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if emit_conv {
            if let Some(conv) = res.get("updatedConversation").filter(|v| !v.is_null()) {
                out.insert(
                    "emitEvent".to_string(),
                    json!({
                        "type": "conversations.updated",
                        "channel": "lark",
                        "conversations": [conv],
                    }),
                );
            } else if let Ok(cached) = lark
                .handle_request(lark_profile_payload(
                    "conversations.hydrateCachedList",
                    payload,
                    Map::new(),
                ))
                .await
                && let Some(convs) = cached.get("conversations").and_then(Value::as_array)
                && let Some(matched) = convs.iter().find(|c| {
                    c.get("conversationId").and_then(Value::as_str) == Some(conversation_id)
                })
            {
                let mut updated = matched.clone();
                if let Some(obj) = updated.as_object_mut() {
                    obj.insert(kind.to_string(), json!(rv));
                }
                out.insert(
                    "emitEvent".to_string(),
                    json!({
                        "type": "conversations.updated",
                        "channel": "lark",
                        "conversations": [updated],
                    }),
                );
            }
        }
        (rv, sr)
    };

    let pref_action = if kind == "muted" {
        "setConversationMutedPref"
    } else {
        "setConversationPinnedPref"
    };
    inline_tasks
        .handle_request(json!({
            "action": pref_action,
            "dbPath": inline_db_path,
            "channel": channel,
            "conversationId": conversation_id,
            kind: resolved_val,
            "syncedToRemote": synced_to_remote,
        }))
        .map_err(MeshServerError::BadRequest)?;

    let mut result_obj = Map::new();
    result_obj.insert(kind.to_string(), json!(resolved_val));
    result_obj.insert("syncedToRemote".to_string(), json!(synced_to_remote));
    out.insert("result".to_string(), Value::Object(result_obj));
    Ok(Value::Object(out))
}

async fn lark_is_connected(lark: &Arc<channel_lark::LarkWsBridgeService>, payload: &Value) -> bool {
    let Some(fp) = payload
        .get("filePath")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    else {
        return true;
    };
    lark.handle_request(json!({ "action": "auth.status", "filePath": fp }))
        .await
        .ok()
        .and_then(|v| {
            v.get("creds")
                .and_then(|c| c.get("connected"))
                .and_then(Value::as_bool)
                .or_else(|| {
                    v.get("status")
                        .and_then(|s| s.get("connected"))
                        .and_then(Value::as_bool)
                })
        })
        .unwrap_or(false)
}

async fn lark_doc_request_extra(
    lark: &Arc<channel_lark::LarkWsBridgeService>,
    payload: &Value,
    req_obj: &Map<String, Value>,
) -> Map<String, Value> {
    let mut extra = Map::new();
    extra.insert(
        "url".to_string(),
        json!(req_obj.get("url").and_then(Value::as_str).unwrap_or("")),
    );
    if let Some(doc_type) = req_obj
        .get("docType")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        extra.insert("docType".to_string(), json!(doc_type));
    }
    if let Some(token) = req_obj
        .get("token")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        extra.insert("token".to_string(), json!(token));
    }
    if let Some(access_token) = payload
        .get("accessToken")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        extra.insert("accessToken".to_string(), json!(access_token));
    } else if payload
        .get("filePath")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.is_empty())
        && let Ok(auth) = lark
            .handle_request(lark_profile_payload(
                "auth.ensureAccessToken",
                payload,
                Map::new(),
            ))
            .await
        && let Some(token) = auth
            .get("token")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
    {
        extra.insert("accessToken".to_string(), json!(token));
    }
    extra
}

async fn handle_bridge_lark_request(
    lark: &Arc<channel_lark::LarkWsBridgeService>,
    payload: &Value,
) -> Result<Value, MeshServerError> {
    let req_obj = payload
        .get("request")
        .and_then(Value::as_object)
        .ok_or_else(|| MeshServerError::BadRequest("missing request object".to_string()))?;
    let req_type = req_obj
        .get("action")
        .or_else(|| req_obj.get("type"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| MeshServerError::BadRequest("missing request.action".to_string()))?;
    let reaction_epoch = payload
        .get("reactionThrottleEpoch")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let thread_epoch = payload
        .get("threadThrottleEpoch")
        .and_then(Value::as_u64)
        .unwrap_or(0);

    match req_type {
        "conversation.members" => {
            let conv_id = req_obj
                .get("conversationId")
                .and_then(Value::as_str)
                .unwrap_or("");
            if conv_id.is_empty() {
                return Ok(json!({ "result": [] }));
            }
            let mut extra = Map::new();
            extra.insert("conversationId".to_string(), json!(conv_id));
            if let Some(q) = req_obj.get("query").and_then(Value::as_str) {
                extra.insert("query".to_string(), json!(q));
            }
            let res = lark
                .handle_request(lark_profile_payload(
                    "profiles.listConversationMembers",
                    payload,
                    extra,
                ))
                .await
                .map_err(MeshServerError::BadRequest)?;
            Ok(json!({
                "result": res.get("members").cloned().unwrap_or_else(|| json!([])),
                "syncResult": build_lark_sync_result(&res),
            }))
        }
        "topics.list" => {
            if !lark_is_connected(lark, payload).await {
                return Ok(json!({ "result": [] }));
            }
            let mut extra = Map::new();
            extra.insert("limit".to_string(), json!(100));
            extra.insert("scanLimit".to_string(), json!(1000));
            let topics = match lark
                .handle_request(lark_profile_payload(
                    "messages.listTopicsCached",
                    payload,
                    extra,
                ))
                .await
            {
                Ok(res) => res.get("topics").cloned().unwrap_or_else(|| json!([])),
                Err(_) => json!([]),
            };
            Ok(json!({ "result": topics }))
        }
        "lark.doc.meta" => {
            let extra = lark_doc_request_extra(lark, payload, req_obj).await;
            let meta = lark
                .handle_request(lark_profile_payload("doc.getMetaCached", payload, extra))
                .await
                .map_err(MeshServerError::BadRequest)?;
            Ok(json!({ "result": meta }))
        }
        "lark.doc.read" => {
            let extra = lark_doc_request_extra(lark, payload, req_obj).await;
            let doc = lark
                .handle_request(lark_profile_payload("doc.readCached", payload, extra))
                .await
                .map_err(MeshServerError::BadRequest)?;
            Ok(json!({ "result": doc }))
        }
        "conversation.bindProject" => {
            let conv_id = req_obj
                .get("conversationId")
                .and_then(Value::as_str)
                .unwrap_or("");
            let project_dir = req_obj
                .get("projectDirectory")
                .and_then(Value::as_str)
                .unwrap_or("");
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as i64)
                .unwrap_or(0);
            let mut extra = Map::new();
            extra.insert("conversationId".to_string(), json!(conv_id));
            extra.insert("projectDirectory".to_string(), json!(project_dir));
            extra.insert("updatedAt".to_string(), json!(now_ms));
            lark.handle_request(lark_profile_payload(
                "cache.conversations.bindProject",
                payload,
                extra,
            ))
            .await
            .map_err(MeshServerError::BadRequest)?;
            Ok(json!({ "result": { "ok": true } }))
        }
        "messages.listThread" => {
            let conv_id = req_obj
                .get("conversationId")
                .and_then(Value::as_str)
                .unwrap_or("");
            let thread_id = req_obj
                .get("threadId")
                .and_then(Value::as_str)
                .unwrap_or("");
            let mut extra = Map::new();
            extra.insert("conversationId".to_string(), json!(conv_id));
            extra.insert("threadId".to_string(), json!(thread_id));
            extra.insert("reactionThrottleEpoch".to_string(), json!(reaction_epoch));
            extra.insert("threadThrottleEpoch".to_string(), json!(thread_epoch));
            let res = lark
                .handle_request(lark_profile_payload(
                    "messages.listThreadAndSync",
                    payload,
                    extra,
                ))
                .await
                .map_err(MeshServerError::BadRequest)?;
            let mut out = Map::new();
            out.insert(
                "result".to_string(),
                res.get("messages").cloned().unwrap_or_else(|| json!([])),
            );
            out.insert("syncResult".to_string(), build_lark_sync_result(&res));
            Ok(Value::Object(out))
        }
        "messages.send" => {
            let input = req_obj
                .get("input")
                .cloned()
                .ok_or_else(|| MeshServerError::BadRequest("missing request.input".to_string()))?;
            let idempotency_key = input
                .get("uuid")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    payload
                        .get("idempotencyKey")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                })
                .map(ToOwned::to_owned)
                .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
            let mut extra = Map::new();
            extra.insert("threadThrottleEpoch".to_string(), json!(thread_epoch));
            extra.insert("idempotencyKey".to_string(), json!(idempotency_key));
            extra.insert("input".to_string(), input);
            let res = lark
                .handle_request(lark_profile_payload("sync.sendMessage", payload, extra))
                .await
                .map_err(MeshServerError::BadRequest)?;
            Ok(json!({
                "result": res.get("message").cloned().unwrap_or(Value::Null),
                "syncResult": build_lark_sync_result(&res),
            }))
        }
        "messages.recall" => {
            let conv_id = req_obj
                .get("conversationId")
                .and_then(Value::as_str)
                .unwrap_or("");
            let msg_id = req_obj
                .get("messageId")
                .and_then(Value::as_str)
                .unwrap_or("");
            let mut extra = Map::new();
            extra.insert("conversationId".to_string(), json!(conv_id));
            extra.insert("messageId".to_string(), json!(msg_id));
            let res = lark
                .handle_request(lark_profile_payload(
                    "conversations.recallMessage",
                    payload,
                    extra,
                ))
                .await
                .map_err(MeshServerError::BadRequest)?;
            let mut out = Map::new();
            out.insert("result".to_string(), json!({ "ok": true }));
            out.insert("syncResult".to_string(), build_lark_sync_result(&res));
            Ok(Value::Object(out))
        }
        "reactions.toggle" => {
            let conv_id = req_obj
                .get("conversationId")
                .and_then(Value::as_str)
                .unwrap_or("");
            let msg_id = req_obj
                .get("messageId")
                .and_then(Value::as_str)
                .unwrap_or("");
            let emoji = req_obj.get("emoji").and_then(Value::as_str).unwrap_or("");
            let add = req_obj.get("add").and_then(Value::as_bool).unwrap_or(true);
            let reaction_id = req_obj
                .get("reactionId")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty());
            let mut extra = Map::new();
            extra.insert("conversationId".to_string(), json!(conv_id));
            extra.insert("messageId".to_string(), json!(msg_id));
            extra.insert("emoji".to_string(), json!(emoji));
            extra.insert("add".to_string(), json!(add));
            if let Some(rid) = reaction_id {
                extra.insert("reactionId".to_string(), json!(rid));
            }
            let res = lark
                .handle_request(lark_profile_payload("reactions.toggle", payload, extra))
                .await
                .map_err(MeshServerError::BadRequest)?;
            let mut out = Map::new();
            out.insert("result".to_string(), json!({ "ok": true }));
            out.insert("syncResult".to_string(), build_lark_sync_result(&res));
            Ok(Value::Object(out))
        }
        _ => Err(MeshServerError::BadRequest(format!(
            "unsupported bridge lark work request type: {req_type}"
        ))),
    }
}

fn handle_bridge_list_inline_tasks(
    inline_tasks: &Arc<crate::store::InlineTaskStoreService>,
    payload: &Value,
) -> Result<Value, MeshServerError> {
    let db_path = req_str(payload, "inlineTasksDbPath")?;
    let channel = req_str(payload, "channel")?;
    let conversation_id = req_str(payload, "conversationId")?;
    let tasks = inline_tasks
        .handle_request(json!({
            "action": "list",
            "dbPath": db_path,
            "channel": channel,
            "conversationId": conversation_id,
        }))
        .map_err(MeshServerError::BadRequest)?;
    let count = tasks.as_array().map(Vec::len).unwrap_or(0);
    Ok(json!({
        "channel": channel,
        "conversationId": conversation_id,
        "count": count,
        "tasks": tasks,
    }))
}

fn handle_bridge_inline_task_op(
    inline_tasks: &Arc<crate::store::InlineTaskStoreService>,
    payload: &Value,
) -> Result<Value, MeshServerError> {
    let op = req_str(payload, "op")?;
    let db_path = req_str(payload, "inlineTasksDbPath")?;
    match op {
        "create" => {
            let input = payload
                .get("input")
                .cloned()
                .ok_or_else(|| MeshServerError::BadRequest("missing input object".to_string()))?;
            let overlay = inline_tasks
                .handle_request(json!({
                    "action": "create",
                    "dbPath": db_path,
                    "input": input,
                }))
                .map_err(MeshServerError::BadRequest)?;
            let mut out = Map::new();
            out.insert("overlay".to_string(), overlay.clone());
            if !overlay.is_null() {
                out.insert(
                    "emitEvent".to_string(),
                    json!({ "type": "inline_task.updated", "overlay": overlay }),
                );
            }
            Ok(Value::Object(out))
        }
        "get" => {
            let overlay_id = req_str(payload, "overlayId")?;
            let overlay = inline_tasks
                .handle_request(json!({
                    "action": "get",
                    "dbPath": db_path,
                    "overlayId": overlay_id,
                }))
                .map_err(MeshServerError::BadRequest)?;
            Ok(json!({ "overlay": overlay }))
        }
        "rebindSession" => {
            let overlay_id = req_str(payload, "overlayId")?;
            let next = payload
                .get("next")
                .cloned()
                .ok_or_else(|| MeshServerError::BadRequest("missing next object".to_string()))?;
            let rebound = inline_tasks
                .handle_request(json!({
                    "action": "rebindSession",
                    "dbPath": db_path,
                    "overlayId": overlay_id,
                    "next": next,
                }))
                .map_err(MeshServerError::BadRequest)?;
            let overlay = if !rebound.is_null() {
                rebound
            } else if let Some(mut fb) = payload.get("fallback").cloned().filter(|v| v.is_object()) {
                if let Some(obj) = fb.as_object_mut() {
                    obj.entry("updatedAt".to_string())
                        .or_insert_with(|| json!(now_ms()));
                }
                fb
            } else {
                Value::Null
            };
            let mut out = Map::new();
            out.insert("overlay".to_string(), overlay.clone());
            if payload.get("emit").and_then(Value::as_bool).unwrap_or(false)
                && !overlay.is_null()
            {
                out.insert(
                    "emitEvent".to_string(),
                    json!({ "type": "inline_task.updated", "overlay": overlay }),
                );
            }
            Ok(Value::Object(out))
        }
        "rebindBatch" => {
            let items = payload
                .get("items")
                .and_then(Value::as_array)
                .ok_or_else(|| MeshServerError::BadRequest("missing items array".to_string()))?;
            let mut overlays = Map::new();
            for entry in items {
                let Some(overlay_id) = entry.get("overlayId").and_then(Value::as_str).filter(|s| !s.is_empty()) else {
                    continue;
                };
                let next = entry
                    .get("next")
                    .cloned()
                    .filter(|v| v.is_object())
                    .unwrap_or_else(|| json!({}));
                let rebound = inline_tasks
                    .handle_request(json!({
                        "action": "rebindSession",
                        "dbPath": db_path,
                        "overlayId": overlay_id,
                        "next": next,
                    }))
                    .map_err(MeshServerError::BadRequest)?;
                if !rebound.is_null() {
                    overlays.insert(overlay_id.to_string(), rebound);
                }
            }
            Ok(json!({ "overlays": Value::Object(overlays) }))
        }
        "close" => {
            let _ = inline_tasks.handle_request(json!({
                "action": "close",
                "dbPath": db_path,
            }));
            Ok(json!({ "ok": true }))
        }
        "listAndInspect" => {
            let mut list_req = Map::new();
            list_req.insert("action".to_string(), json!("list"));
            list_req.insert("dbPath".to_string(), json!(db_path));
            if let Some(ch) = payload.get("channel").and_then(Value::as_str) {
                list_req.insert("channel".to_string(), json!(ch));
            }
            if let Some(cid) = payload.get("conversationId").and_then(Value::as_str) {
                list_req.insert("conversationId".to_string(), json!(cid));
            }
            let items = inline_tasks
                .handle_request(Value::Object(list_req))
                .map_err(MeshServerError::BadRequest)?;
            let item_list = items.as_array().map(Vec::as_slice).unwrap_or(&[]);
            if item_list.is_empty() {
                return Ok(json!({ "items": items, "entries": [] }));
            }
            let entries = if let Some(data_dir) = payload
                .get("dataDir")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                let compact: Vec<Value> = item_list
                    .iter()
                    .map(|item| {
                        json!({
                            "overlayId": item.get("overlayId").cloned().unwrap_or(Value::Null),
                            "projectDirectory": item.get("projectDirectory").cloned().unwrap_or(Value::Null),
                        })
                    })
                    .collect();
                handle_task_inspect_overlays(&json!({
                    "dataDir": data_dir,
                    "items": compact,
                }))
                .ok()
                .and_then(|v| v.get("entries").cloned())
                .unwrap_or_else(|| json!([]))
            } else {
                json!([])
            };
            Ok(json!({ "items": items, "entries": entries }))
        }
        "updateStatus" => {
            let overlay_id = req_str(payload, "overlayId")?;
            let patch = payload
                .get("patch")
                .cloned()
                .unwrap_or_else(|| json!({}));
            let updated = inline_tasks
                .handle_request(json!({
                    "action": "updateStatus",
                    "dbPath": db_path,
                    "overlayId": overlay_id,
                    "patch": patch,
                }))
                .map_err(MeshServerError::BadRequest)?;
            let resolved = if !updated.is_null() {
                updated
            } else {
                payload
                    .get("fallback")
                    .cloned()
                    .filter(|v| v.is_object())
                    .unwrap_or(Value::Null)
            };
            let mut out = Map::new();
            out.insert("overlay".to_string(), resolved.clone());
            if !resolved.is_null() {
                let ev = json!({ "type": "inline_task.updated", "overlay": resolved });
                out.insert("event".to_string(), ev.clone());
                if payload.get("emit").and_then(Value::as_bool).unwrap_or(false) {
                    out.insert("emitEvent".to_string(), ev);
                }
            }
            Ok(Value::Object(out))
        }
        "remove" => {
            let overlay_id = req_str(payload, "overlayId")?;
            let removed = inline_tasks
                .handle_request(json!({
                    "action": "remove",
                    "dbPath": db_path,
                    "overlayId": overlay_id,
                }))
                .map_err(MeshServerError::BadRequest)?;
            let mut out = Map::new();
            out.insert("ok".to_string(), json!(true));
            out.insert("removed".to_string(), removed.clone());
            if !removed.is_null() {
                out.insert(
                    "event".to_string(),
                    json!({
                        "type": "inline_task.removed",
                        "channel": removed.get("channel").cloned().unwrap_or(Value::Null),
                        "conversationId": removed.get("conversationId").cloned().unwrap_or(Value::Null),
                        "overlayId": removed.get("overlayId").cloned().unwrap_or(Value::Null),
                    }),
                );
            }
            Ok(Value::Object(out))
        }
        "resolveBySession" => {
            let session_id = req_str(payload, "sessionId")?;
            let overlay = inline_tasks
                .handle_request(json!({
                    "action": "resolveBySessionId",
                    "dbPath": db_path,
                    "sessionId": session_id,
                }))
                .map_err(MeshServerError::BadRequest)?;
            Ok(json!({ "overlay": overlay }))
        }
        _ => Err(MeshServerError::BadRequest(format!(
            "unsupported bridge inline task operation: {op}"
        ))),
    }
}

async fn handle_bridge_list_topics(
    lark: &Arc<channel_lark::LarkWsBridgeService>,
    payload: &Value,
) -> Result<Value, MeshServerError> {
    let requested_channel = payload
        .get("requestedChannel")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    let has_lark_db = payload
        .get("dbPath")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.is_empty());

    let raw_topics = if (requested_channel.is_none() || requested_channel == Some("lark"))
        && has_lark_db
        && lark_is_connected(lark, payload).await
    {
        let mut extra = Map::new();
        extra.insert("limit".to_string(), json!(100));
        extra.insert("scanLimit".to_string(), json!(1000));
        lark.handle_request(lark_profile_payload(
            "messages.listTopicsCached",
            payload,
            extra,
        ))
        .await
        .ok()
        .and_then(|res| res.get("topics").cloned())
        .unwrap_or_else(|| json!([]))
    } else {
        json!([])
    };

    handle_bridge_filter_topics(&json!({
        "topics": raw_topics,
        "conversationId": payload.get("conversationId").cloned().unwrap_or(Value::Null),
        "query": payload.get("query").cloned().unwrap_or_else(|| json!("")),
        "limit": payload.get("limit").cloned().unwrap_or_else(|| json!(20)),
    }))
}

struct NormalizedConversationsOutcome {
    conversations: Vec<Value>,
    mute_prefs: Value,
    pin_prefs: Value,
    missing_preview_ids: Vec<Value>,
    sync_results: Vec<Value>,
}

async fn gather_normalized_conversations(
    lark: &Arc<channel_lark::LarkWsBridgeService>,
    inline_tasks: &Arc<crate::store::InlineTaskStoreService>,
    payload: &Value,
    requested_channel: Option<&str>,
    cache_only: bool,
) -> NormalizedConversationsOutcome {
    let mut results = Vec::new();
    let mut missing_preview_ids = Vec::new();
    let mut sync_results = Vec::new();
    let has_lark_db = payload
        .get("dbPath")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.is_empty());

    if (requested_channel.is_none() || requested_channel == Some("lark")) && has_lark_db {
        if cache_only {
            if let Ok(res) = lark
                .handle_request(lark_profile_payload(
                    "conversations.hydrateCachedList",
                    payload,
                    Map::new(),
                ))
                .await
                && let Some(convs) = res.get("conversations").and_then(Value::as_array)
            {
                results.extend(convs.iter().cloned());
            }
        } else if lark_is_connected(lark, payload).await
            && let Ok(res) = lark
                .handle_request(lark_profile_payload(
                    "sync.listConversations",
                    payload,
                    Map::new(),
                ))
                .await
        {
            sync_results.push(build_lark_sync_result(&res));
            if let Some(convs) = res.get("conversations").and_then(Value::as_array) {
                results.extend(convs.iter().cloned());
            }
            if let Some(missing) = res.get("missingPreviewIds").and_then(Value::as_array) {
                missing_preview_ids.extend(missing.iter().cloned());
            }
        }
    }

    let mut sync_payload = Map::new();
    sync_payload.insert("conversations".to_string(), Value::Array(results.clone()));
    sync_payload.insert("cacheOnly".to_string(), json!(cache_only));
    if let Some(db) = payload
        .get("inlineTasksDbPath")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        sync_payload.insert("inlineTasksDbPath".to_string(), json!(db));
    }
    let synced = handle_conversations_sync_and_apply_prefs(inline_tasks, &Value::Object(sync_payload))
        .ok();
    let conversations = synced
        .as_ref()
        .and_then(|v| v.get("conversations").and_then(Value::as_array).cloned())
        .unwrap_or(results);
    let mute_prefs = synced
        .as_ref()
        .and_then(|v| v.get("mutePrefs").cloned())
        .unwrap_or_else(|| json!({}));
    let pin_prefs = synced
        .as_ref()
        .and_then(|v| v.get("pinPrefs").cloned())
        .unwrap_or_else(|| json!({}));

    NormalizedConversationsOutcome {
        conversations,
        mute_prefs,
        pin_prefs,
        missing_preview_ids,
        sync_results,
    }
}

async fn gather_search_conversations(
    lark: &Arc<channel_lark::LarkWsBridgeService>,
    inline_tasks: &Arc<crate::store::InlineTaskStoreService>,
    payload: &Value,
    requested_channel: Option<&str>,
    cache_only: bool,
    sync_results: &mut Vec<Value>,
) -> Vec<Value> {
    let outcome = gather_normalized_conversations(
        lark,
        inline_tasks,
        payload,
        requested_channel,
        cache_only,
    )
    .await;
    sync_results.extend(outcome.sync_results);
    outcome.conversations
}

async fn fetch_lark_messages_for_search(
    lark: &Arc<channel_lark::LarkWsBridgeService>,
    payload: &Value,
    conversation_id: &str,
    limit: u64,
    cache_only: bool,
    sync_results: &mut Vec<Value>,
) -> Result<Vec<Value>, MeshServerError> {
    let has_lark_db = payload
        .get("dbPath")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.is_empty());
    if !has_lark_db {
        return Ok(Vec::new());
    }
    if cache_only {
        let mut extra = Map::new();
        extra.insert("conversationId".to_string(), json!(conversation_id));
        extra.insert("limit".to_string(), json!(limit));
        let res = lark
            .handle_request(lark_profile_payload(
                "messages.listCached",
                payload,
                extra,
            ))
            .await
            .map_err(MeshServerError::BadRequest)?;
        return Ok(res
            .get("messages")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default());
    }
    let reaction_epoch = payload
        .get("reactionThrottleEpoch")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let thread_epoch = payload
        .get("threadThrottleEpoch")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let mut extra = Map::new();
    extra.insert("conversationId".to_string(), json!(conversation_id));
    extra.insert("limit".to_string(), json!(limit.clamp(1, 50)));
    extra.insert("reactionLimit".to_string(), json!(12));
    extra.insert("reactionMinIntervalMs".to_string(), json!(0));
    extra.insert("reactionThrottleEpoch".to_string(), json!(reaction_epoch));
    extra.insert("threadThrottleEpoch".to_string(), json!(thread_epoch));
    let res = lark
        .handle_request(lark_profile_payload("messages.listAndSync", payload, extra))
        .await
        .map_err(MeshServerError::BadRequest)?;
    sync_results.push(build_lark_sync_result(&res));
    Ok(res
        .get("messages")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default())
}

async fn handle_bridge_search_messages(
    lark: &Arc<channel_lark::LarkWsBridgeService>,
    inline_tasks: &Arc<crate::store::InlineTaskStoreService>,
    payload: &Value,
) -> Result<Value, MeshServerError> {
    let query = payload.get("query").and_then(Value::as_str).unwrap_or("");
    let limit = parse_bridge_int(payload.get("limit"), 20, 1, 100);
    let cache_only = payload
        .get("cacheOnly")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let requested_channel = payload
        .get("requestedChannel")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    let requested_conv = payload
        .get("requestedConversationId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());

    let mut buckets = Vec::new();
    let mut sync_results = Vec::new();

    if let (Some(ch), Some(conv_id)) = (requested_channel, requested_conv) {
        let msgs = if ch == "lark" {
            fetch_lark_messages_for_search(lark, payload, conv_id, 100, cache_only, &mut sync_results)
                .await?
        } else {
            Vec::new()
        };
        buckets.push(json!({
            "conversationTitle": conv_id,
            "messages": msgs,
        }));
    } else {
        let mut convs = gather_search_conversations(
            lark,
            inline_tasks,
            payload,
            requested_channel,
            cache_only,
            &mut sync_results,
        )
        .await;
        if convs.is_empty() && cache_only {
            convs = gather_search_conversations(
                lark,
                inline_tasks,
                payload,
                requested_channel,
                false,
                &mut sync_results,
            )
            .await;
        }
        let merged = handle_bridge_merge_search_conversations(&json!({
            "primary": convs,
            "maxCount": 20,
        }))?;
        let merged_list = merged
            .get("conversations")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        for conv in merged_list {
            let ch = conv.get("channel").and_then(Value::as_str).unwrap_or("");
            let conv_id = conv
                .get("conversationId")
                .and_then(Value::as_str)
                .unwrap_or("");
            let conv_title = conv.get("title").and_then(Value::as_str).unwrap_or(conv_id);
            let msgs = if ch == "lark" {
                fetch_lark_messages_for_search(
                    lark,
                    payload,
                    conv_id,
                    50,
                    true,
                    &mut sync_results,
                )
                .await
                .unwrap_or_default()
            } else {
                Vec::new()
            };
            buckets.push(json!({
                "channel": ch,
                "conversationId": conv_id,
                "conversationTitle": conv_title,
                "messages": msgs,
            }));
        }
    }

    let mut filtered = handle_bridge_filter_search_messages(&json!({
        "query": query,
        "limit": limit,
        "buckets": buckets,
    }))?;
    if let Some(last_sync) = sync_results.into_iter().last()
        && let Some(obj) = filtered.as_object_mut()
    {
        obj.insert("syncResult".to_string(), last_sync);
    }
    Ok(filtered)
}

#[allow(clippy::too_many_arguments)]
async fn download_channel_attachment_in_bridge(
    lark: &Arc<channel_lark::LarkWsBridgeService>,
    payload: &Value,
    channel: &str,
    message_id: &str,
    file_key: &str,
    kind: &str,
    target_path: &str,
) -> Result<(Value, Option<Value>), MeshServerError> {
    if channel != "lark" {
        return Err(MeshServerError::BadRequest(format!(
            "unsupported IM attachment channel: {channel}"
        )));
    }
    let mut sync_res = None;
    let token = if let Some(t) = payload
        .get("accessToken")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        t.to_string()
    } else {
        let auth = lark
            .handle_request(lark_profile_payload(
                "auth.ensureAccessToken",
                payload,
                Map::new(),
            ))
            .await
            .map_err(MeshServerError::BadRequest)?;
        sync_res = Some(build_lark_sync_result(&auth));
        auth.get("token")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| MeshServerError::BadRequest("missing lark accessToken".to_string()))?
            .to_string()
    };
    let api_origin = payload
        .get("apiOrigin")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or("https://open.larksuite.com");
    let dl = lark
        .handle_request(json!({
            "action": "media.download",
            "apiOrigin": api_origin,
            "accessToken": token,
            "messageId": message_id,
            "fileKey": file_key,
            "kind": kind,
            "targetPath": target_path,
        }))
        .await
        .map_err(MeshServerError::BadRequest)?;
    Ok((dl, sync_res))
}

async fn handle_bridge_download_and_stage_media(
    lark: &Arc<channel_lark::LarkWsBridgeService>,
    payload: &Value,
) -> Result<Value, MeshServerError> {
    let channel = req_str(payload, "channel")?;
    let downloads_root = req_str(payload, "downloadsRoot")?;
    let message_id = req_str(payload, "messageId")?;
    let file_key = req_str(payload, "fileKey")?;
    let kind = payload.get("kind").and_then(Value::as_str).unwrap_or("file");

    let prep = handle_media_prepare_download(payload)?;
    let target_path = req_str(&prep, "targetPath")?;

    let (result, sync_res) = download_channel_attachment_in_bridge(
        lark,
        payload,
        channel,
        message_id,
        file_key,
        kind,
        target_path,
    )
    .await?;

    let local_path = req_str(&result, "localPath")?;
    let formatted = handle_media_format_url(&json!({
        "downloadsRoot": downloads_root,
        "localPath": local_path,
    }))?;

    let mut out = result.as_object().cloned().unwrap_or_default();
    if let Some(media_url) = formatted
        .get("mediaUrl")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        out.insert("mediaUrl".to_string(), json!(media_url));
    }
    if let Some(sr) = sync_res {
        out.insert("syncResult".to_string(), sr);
    }
    Ok(Value::Object(out))
}

async fn handle_bridge_list_conversations(
    lark: &Arc<channel_lark::LarkWsBridgeService>,
    inline_tasks: &Arc<crate::store::InlineTaskStoreService>,
    payload: &Value,
) -> Result<Value, MeshServerError> {
    let channel = payload
        .get("channel")
        .or_else(|| payload.get("requestedChannel"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    let cache_only = payload
        .get("cacheOnly")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    let outcome = gather_normalized_conversations(
        lark,
        inline_tasks,
        payload,
        channel,
        cache_only,
    )
    .await;

    let mut out = Map::new();
    out.insert(
        "conversations".to_string(),
        Value::Array(outcome.conversations.clone()),
    );
    out.insert("mutePrefs".to_string(), outcome.mute_prefs);
    out.insert("pinPrefs".to_string(), outcome.pin_prefs);
    if !outcome.missing_preview_ids.is_empty() {
        out.insert(
            "missingPreviewIds".to_string(),
            Value::Array(outcome.missing_preview_ids),
        );
    }
    if let Some(last_sync) = outcome.sync_results.into_iter().last() {
        out.insert("syncResult".to_string(), last_sync);
    }
    if payload
        .get("filter")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        let filtered = handle_bridge_filter_conversations(&json!({
            "conversations": outcome.conversations,
            "unreadOnly": payload.get("unreadOnly").and_then(Value::as_bool).unwrap_or(false),
            "mutedOnly": payload.get("mutedOnly").and_then(Value::as_bool).unwrap_or(false),
            "query": payload.get("query").and_then(Value::as_str).unwrap_or(""),
            "limit": payload.get("limit").cloned().unwrap_or_else(|| json!(30)),
        }))?;
        out.insert("filtered".to_string(), filtered);
    }
    Ok(Value::Object(out))
}

async fn handle_bridge_prepare_inline_task_prompt(
    lark: &Arc<channel_lark::LarkWsBridgeService>,
    payload: &Value,
) -> Result<Value, MeshServerError> {
    let channel = req_str(payload, "channel")?;
    let conversation_id = req_str(payload, "conversationId")?;
    let data_dir = req_str(payload, "dataDir")?;
    let overlay_id = req_str(payload, "overlayId")?;
    let instruction = payload
        .get("instruction")
        .and_then(Value::as_str)
        .unwrap_or("");
    let prompt_immediately = payload
        .get("promptImmediately")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let source_ids: Vec<String> = payload
        .get("sourceMessageIds")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(ToString::to_string))
                .collect()
        })
        .unwrap_or_default();

    let source_messages: Vec<Value> = if channel == "lark" {
        let mut extra = Map::new();
        extra.insert("conversationId".to_string(), json!(conversation_id));
        if !source_ids.is_empty() {
            extra.insert("messageIds".to_string(), json!(source_ids));
        }
        lark.handle_request(lark_profile_payload("messages.getCached", payload, extra))
            .await
            .ok()
            .and_then(|v| v.get("messages").and_then(Value::as_array).cloned())
            .unwrap_or_default()
    } else {
        Vec::new()
    };

    if !prompt_immediately || instruction.trim().is_empty() {
        return Ok(json!({ "shouldPrompt": false }));
    }

    let mut staged = Vec::new();
    if channel == "lark" && !source_messages.is_empty() {
        let plan = handle_task_plan_attachment_downloads(&json!({
            "dataDir": data_dir,
            "overlayId": overlay_id,
            "sourceMessages": source_messages,
        }))?;
        let downloads = plan
            .get("downloads")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        for dl in downloads {
            let msg_id = dl.get("messageId").and_then(Value::as_str).unwrap_or("");
            let file_key = dl.get("fileKey").and_then(Value::as_str).unwrap_or("");
            let kind = dl.get("kind").and_then(Value::as_str).unwrap_or("file");
            let raw_kind = dl.get("rawKind").and_then(Value::as_str).unwrap_or("file");
            let name = dl.get("name").and_then(Value::as_str).unwrap_or("");
            let dest = dl.get("dest").and_then(Value::as_str).unwrap_or("");
            if let Ok((downloaded, _)) = download_channel_attachment_in_bridge(
                lark,
                payload,
                channel,
                msg_id,
                file_key,
                kind,
                dest,
            )
            .await
                && let Some(lp) = downloaded.get("localPath").and_then(Value::as_str)
            {
                staged.push(json!({
                    "name": name,
                    "path": lp,
                    "kind": raw_kind,
                }));
            }
        }
    }

    if let Some(paths) = payload
        .get("attachmentPaths")
        .and_then(Value::as_array)
        .filter(|arr| !arr.is_empty())
    {
        let local = handle_task_stage_local_files(&json!({
            "dataDir": data_dir,
            "overlayId": overlay_id,
            "attachmentPaths": paths,
        }))?;
        if let Some(files) = local.get("files").and_then(Value::as_array) {
            staged.extend(files.iter().cloned());
        }
    }

    let env = handle_task_format_context_envelope(&json!({
        "channel": channel,
        "conversationTitle": conversation_id,
        "conversationId": conversation_id,
        "messages": source_messages,
        "instruction": instruction,
        "stagedFiles": staged,
    }))?;
    let text = env.get("text").and_then(Value::as_str).unwrap_or("");
    Ok(json!({
        "shouldPrompt": true,
        "text": text,
        "stagedFiles": staged,
    }))
}

async fn handle_bridge_prepare_inline_task_launch(
    lark: &Arc<channel_lark::LarkWsBridgeService>,
    payload: &Value,
) -> Result<Value, MeshServerError> {
    let channel = req_str(payload, "channel")?;
    let conversation_id = req_str(payload, "conversationId")?;
    let data_dir = req_str(payload, "dataDir")?;
    let instruction = payload
        .get("instruction")
        .and_then(Value::as_str)
        .unwrap_or("");
    let prep = handle_task_prepare_launch(payload)?;
    let overlay_id = prep
        .get("overlayId")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let session_id = prep
        .get("sessionId")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let message_id = prep
        .get("messageId")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let title = prep
        .get("title")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let project_directory = prep
        .get("projectDirectory")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let now = prep.get("now").and_then(Value::as_i64).unwrap_or_else(now_ms);

    let prompt_immediately = payload
        .get("promptImmediately")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let mut should_prompt = prompt_immediately && !instruction.trim().is_empty();
    let mut prompt_text: Option<String> = None;

    if should_prompt {
        let mut prompt_payload = payload.as_object().cloned().unwrap_or_default();
        prompt_payload.insert("channel".to_string(), json!(channel));
        prompt_payload.insert("conversationId".to_string(), json!(conversation_id));
        prompt_payload.insert("dataDir".to_string(), json!(data_dir));
        prompt_payload.insert("overlayId".to_string(), json!(&overlay_id));
        prompt_payload.insert("promptImmediately".to_string(), json!(true));
        let prompt_res = handle_bridge_prepare_inline_task_prompt(
            lark,
            &Value::Object(prompt_payload),
        )
        .await?;
        let ready = prompt_res
            .get("shouldPrompt")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let text = prompt_res
            .get("text")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        if ready && text.is_some() {
            prompt_text = text;
        } else {
            should_prompt = false;
        }
    }

    let source_ids = payload
        .get("sourceMessageIds")
        .cloned()
        .filter(Value::is_array)
        .unwrap_or_else(|| json!([]));
    let mut create_input = Map::new();
    create_input.insert("overlayId".to_string(), json!(&overlay_id));
    create_input.insert("channel".to_string(), json!(channel));
    create_input.insert("conversationId".to_string(), json!(conversation_id));
    if let Some(anchor) = payload
        .get("anchorMessageId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        create_input.insert("anchorMessageId".to_string(), json!(anchor));
    }
    create_input.insert("sessionId".to_string(), json!(&session_id));
    create_input.insert("projectDirectory".to_string(), json!(&project_directory));
    create_input.insert("title".to_string(), json!(&title));
    create_input.insert(
        "status".to_string(),
        json!(if prompt_immediately { "running" } else { "idle" }),
    );
    create_input.insert(
        "summary".to_string(),
        json!(if prompt_immediately {
            "进行中"
        } else {
            "已关联会话"
        }),
    );
    create_input.insert("sourceMessageIds".to_string(), source_ids);
    create_input.insert("createdAt".to_string(), json!(now));
    create_input.insert("updatedAt".to_string(), json!(now));

    let mut out = Map::new();
    out.insert("overlayId".to_string(), json!(overlay_id));
    out.insert("sessionId".to_string(), json!(session_id));
    out.insert("messageId".to_string(), json!(message_id));
    out.insert("title".to_string(), json!(title));
    out.insert("projectDirectory".to_string(), json!(project_directory));
    out.insert("now".to_string(), json!(now));
    out.insert("shouldPrompt".to_string(), json!(should_prompt));
    if let Some(text) = prompt_text {
        out.insert("promptText".to_string(), json!(text));
    }
    out.insert("createInput".to_string(), Value::Object(create_input));
    Ok(Value::Object(out))
}

fn handle_bridge_prepare_inline_task_continue(
    inline_tasks: &Arc<crate::store::InlineTaskStoreService>,
    payload: &Value,
) -> Result<Value, MeshServerError> {
    let db_path = req_str(payload, "inlineTasksDbPath")?;
    let overlay_id = req_str(payload, "overlayId")?;
    let data_dir = req_str(payload, "dataDir")?;
    let prompt = payload.get("prompt").and_then(Value::as_str).unwrap_or("");

    let existing = inline_tasks
        .handle_request(json!({
            "action": "get",
            "dbPath": db_path,
            "overlayId": overlay_id,
        }))
        .map_err(MeshServerError::BadRequest)?;
    if existing.is_null() {
        return Ok(json!({ "found": false }));
    }

    let prep = handle_task_prepare_continue(&json!({
        "dataDir": data_dir,
        "existingProjectDirectory": existing.get("projectDirectory").cloned().unwrap_or(Value::Null),
        "prompt": prompt,
    }))?;
    let valid_directory = prep
        .get("validDirectory")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let needs_rebind = prep
        .get("needsRebind")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let next_session_id = prep
        .get("nextSessionId")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let message_id = prep
        .get("messageId")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let summary_text = prep
        .get("summaryText")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();

    let mut fallback_rebind = existing.as_object().cloned().unwrap_or_default();
    fallback_rebind.insert("sessionId".to_string(), json!(&next_session_id));
    fallback_rebind.insert("projectDirectory".to_string(), json!(&valid_directory));
    fallback_rebind.insert("status".to_string(), json!("running"));
    fallback_rebind.insert("summary".to_string(), json!(&summary_text));

    Ok(json!({
        "found": true,
        "existing": existing,
        "validDirectory": valid_directory,
        "needsRebind": needs_rebind,
        "nextSessionId": next_session_id,
        "messageId": message_id,
        "summaryText": summary_text,
        "rebindInput": {
            "overlayId": overlay_id,
            "emit": true,
            "next": {
                "sessionId": next_session_id,
                "projectDirectory": valid_directory,
                "status": "running",
                "summary": summary_text,
            },
            "fallback": Value::Object(fallback_rebind),
        },
        "updateInput": {
            "overlayId": overlay_id,
            "emit": true,
            "patch": {
                "status": "running",
                "summary": summary_text,
            },
            "fallback": existing,
        },
    }))
}

fn clone_lark_context_fields(src: &Value, dst: &mut Map<String, Value>) {
    for key in [
        "dbPath",
        "filePath",
        "apiOrigin",
        "accountsOrigin",
        "selfOpenId",
        "selfAvatarUrl",
        "threadThrottleEpoch",
        "reactionThrottleEpoch",
        "accessToken",
    ] {
        if let Some(v) = src.get(key)
            && !v.is_null()
        {
            dst.insert(key.to_string(), v.clone());
        }
    }
}

async fn handle_bridge_accounts_status(
    lark: &Arc<channel_lark::LarkWsBridgeService>,
    payload: &Value,
) -> Result<Value, MeshServerError> {
    let file_path = payload
        .get("filePath")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());

    let lark_raw = if let Some(fp) = file_path {
        lark.handle_request(json!({ "action": "auth.status", "filePath": fp }))
            .await
            .map_err(MeshServerError::BadRequest)?
    } else {
        json!({ "status": { "connected": false }, "creds": {} })
    };

    let mut out = Map::new();
    out.insert(
        "lark".to_string(),
        lark_raw
            .get("status")
            .cloned()
            .unwrap_or_else(|| json!({ "connected": false })),
    );
    out.insert("larkAuthStatus".to_string(), lark_raw);

    Ok(Value::Object(out))
}

fn is_bridge_collab_op(op: &str) -> bool {
    matches!(
        op,
        "collab_status"
            | "collab_register"
            | "collab_set_status"
            | "collab_discover"
            | "collab_broadcast"
            | "collab_claim"
            | "collab_ack"
            | "collab_share_process"
            | "collab_read_process"
            | "collab_create_handoff"
            | "collab_accept_handoff"
    )
}

fn is_bridge_lark_channel_op(op: &str) -> bool {
    matches!(
        op,
        "collab_send_im"
            | "read_context"
            | "read_messages"
            | "read_thread"
            | "send_reply"
            | "send_message"
            | "mark_read"
            | "recall_message"
            | "bind_project"
            | "react"
    )
}

fn sanitize_bridge_action_request(raw: &Value) -> Result<Map<String, Value>, MeshServerError> {
    let raw_obj = raw
        .as_object()
        .ok_or_else(|| MeshServerError::BadRequest("missing request object".to_string()))?;

    const STRING_FIELDS: &[&str] = &[
        "sessionId",
        "operation",
        "channel",
        "conversationId",
        "query",
        "threadId",
        "text",
        "replyToMessageId",
        "messageId",
        "emoji",
        "reactionId",
        "fileKey",
        "fileName",
        "kind",
        "codeLanguage",
        "attachmentPath",
        "url",
        "docType",
        "token",
        "projectDirectory",
        "targetLanguage",
        "sourceLanguage",
        "languageCode",
        "voiceCloneId",
        "imageUrl",
        "localPath",
        "taskId",
        "meetingSessionId",
        "retryToken",
        "visibility",
        "actorId",
        "actorKind",
        "displayName",
        "provider",
        "state",
        "capability",
        "currentTask",
        "title",
        "summary",
        "broadcastId",
        "handoffId",
        "processId",
        "targetKind",
        "targetId",
        "decision",
        "note",
        "stepTitle",
        "stepDetail",
        "stepStatus",
        "toActor",
        "repoHint",
        "branchHint",
        "patchArtifactId",
        "headline",
        "envelopeKind",
        "envelopeRef",
        "envelopeActor",
        "envelopeState",
        "envelopeUrl",
        "envelopeTitle",
    ];
    const ARRAY_FIELDS: &[&str] = &["messageIds", "capabilities"];

    let mut clean = raw_obj.clone();
    for field in STRING_FIELDS {
        if let Some(val) = clean.get(*field)
            && !val.is_string()
        {
            clean.remove(*field);
        }
    }
    for field in ARRAY_FIELDS {
        if let Some(val) = clean.get(*field).cloned() {
            let filtered: Vec<Value> = val
                .as_array()
                .map(|arr| {
                    arr.iter()
                        .filter_map(|item| {
                            item.as_str()
                                .filter(|s| !s.trim().is_empty())
                                .map(|s| json!(s))
                        })
                        .collect()
                })
                .unwrap_or_default();
            if filtered.is_empty() {
                clean.remove(*field);
            } else {
                clean.insert((*field).to_string(), Value::Array(filtered));
            }
        }
    }
    Ok(clean)
}

async fn handle_bridge_execute_action(
    collab: &CollabService,
    lark: &Arc<channel_lark::LarkWsBridgeService>,
    inline_tasks: &Arc<crate::store::InlineTaskStoreService>,
    payload: &Value,
) -> Result<Value, MeshServerError> {
    let request = sanitize_bridge_action_request(
        payload
            .get("request")
            .ok_or_else(|| MeshServerError::BadRequest("missing request object".to_string()))?,
    )?;
    let operation = request
        .get("operation")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");
    if !supported_operations().contains(operation) {
        return Ok(json!({
            "response": {
                "error": "Unsupported hacos_im operation; see capabilities or hacos_im schema for supported operations.",
            }
        }));
    }

    let session_id = request
        .get("sessionId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    let inline_db_path = payload
        .get("inlineTasksDbPath")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());

    let binding = if let (Some(sid), Some(db_path)) = (session_id.as_deref(), inline_db_path) {
        match inline_tasks.handle_request(json!({
            "action": "resolveBySessionId",
            "dbPath": db_path,
            "sessionId": sid,
        })) {
            Ok(v) if !v.is_null() => Some(v),
            _ => None,
        }
    } else {
        None
    };

    let mut validate_payload = Map::new();
    validate_payload.insert("request".to_string(), Value::Object(request.clone()));
    if let Some(b) = binding {
        validate_payload.insert("binding".to_string(), b);
    }
    let validation = handle_bridge_validate_action(&Value::Object(validate_payload))?;
    if let Some(err) = validation
        .get("error")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        return Ok(json!({ "response": { "error": err } }));
    }

    let requested_channel = validation
        .get("requestedChannel")
        .and_then(Value::as_str)
        .map(ToString::to_string);
    let requested_conv = validation
        .get("requestedConversationId")
        .and_then(Value::as_str)
        .map(ToString::to_string);
    let parsed = validation.get("parsed").cloned().unwrap_or_else(|| json!({}));

    if operation == "accounts_status" {
        let mut acct_req = Map::new();
        if let Some(fp) = payload.get("filePath").and_then(Value::as_str) {
            acct_req.insert("filePath".to_string(), json!(fp));
        }
        let acct = handle_bridge_accounts_status(lark, &Value::Object(acct_req)).await?;
        let mut out = Map::new();
        out.insert(
            "response".to_string(),
            json!({
                "lark": acct.get("lark").cloned().unwrap_or_else(|| json!({ "connected": false })),
            }),
        );
        if let Some(raw) = acct.get("larkAuthStatus").filter(|v| !v.is_null()) {
            out.insert("larkAuthStatus".to_string(), raw.clone());
        }
        return Ok(Value::Object(out));
    }

    if operation == "read_doc" {
        let mut lark_req = Map::new();
        lark_req.insert("action".to_string(), json!("lark.doc.read"));
        lark_req.insert("url".to_string(), json!(parsed_str(parsed.as_object(), "url")));
        if let Some(dt) = parsed.get("docType").and_then(Value::as_str) {
            lark_req.insert("docType".to_string(), json!(dt));
        }
        if let Some(tk) = parsed.get("token").and_then(Value::as_str) {
            lark_req.insert("token".to_string(), json!(tk));
        }
        let mut sub = Map::new();
        sub.insert("request".to_string(), Value::Object(lark_req));
        clone_lark_context_fields(payload, &mut sub);
        let res = handle_bridge_lark_request(lark, &Value::Object(sub)).await?;
        return Ok(json!({
            "response": res.get("result").cloned().unwrap_or_else(|| json!({})),
        }));
    }

    if operation == "list_conversations" {
        let cache_only = parsed
            .get("cacheOnly")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let mut sub = Map::new();
        if let Some(ch) = requested_channel.as_deref() {
            sub.insert("channel".to_string(), json!(ch));
        }
        sub.insert("cacheOnly".to_string(), json!(cache_only));
        if let Some(db) = inline_db_path {
            sub.insert("inlineTasksDbPath".to_string(), json!(db));
        }
        sub.insert("filter".to_string(), json!(true));
        sub.insert(
            "unreadOnly".to_string(),
            json!(parsed.get("unreadOnly").and_then(Value::as_bool).unwrap_or(false)),
        );
        sub.insert(
            "mutedOnly".to_string(),
            json!(parsed.get("mutedOnly").and_then(Value::as_bool).unwrap_or(false)),
        );
        sub.insert(
            "query".to_string(),
            json!(parsed.get("query").and_then(Value::as_str).unwrap_or("")),
        );
        sub.insert(
            "limit".to_string(),
            parsed.get("limit").cloned().unwrap_or_else(|| json!(30)),
        );
        clone_lark_context_fields(payload, &mut sub);
        let res =
            handle_bridge_list_conversations(lark, inline_tasks, &Value::Object(sub)).await?;
        let mut out = Map::new();
        out.insert(
            "response".to_string(),
            res.get("filtered")
                .cloned()
                .unwrap_or_else(|| json!({ "count": 0, "conversations": [] })),
        );
        out.insert("cacheOnly".to_string(), json!(cache_only));
        for key in ["mutePrefs", "pinPrefs", "syncResult", "missingPreviewIds"] {
            if let Some(v) = res.get(key).filter(|v| !v.is_null()) {
                out.insert(key.to_string(), v.clone());
            }
        }
        return Ok(Value::Object(out));
    }

    if operation == "list_topics" {
        let mut sub = Map::new();
        if let Some(ch) = requested_channel.as_deref() {
            sub.insert("requestedChannel".to_string(), json!(ch));
        }
        if let Some(cid) = requested_conv.as_deref() {
            sub.insert("conversationId".to_string(), json!(cid));
        }
        sub.insert(
            "query".to_string(),
            json!(parsed.get("query").and_then(Value::as_str).unwrap_or("")),
        );
        sub.insert(
            "limit".to_string(),
            parsed.get("limit").cloned().unwrap_or_else(|| json!(20)),
        );
        clone_lark_context_fields(payload, &mut sub);
        let res = handle_bridge_list_topics(lark, &Value::Object(sub)).await?;
        return Ok(json!({ "response": res }));
    }

    if operation == "search_messages" {
        let mut sub = Map::new();
        sub.insert(
            "query".to_string(),
            json!(parsed.get("query").and_then(Value::as_str).unwrap_or("")),
        );
        sub.insert(
            "limit".to_string(),
            parsed.get("limit").cloned().unwrap_or_else(|| json!(20)),
        );
        sub.insert(
            "cacheOnly".to_string(),
            json!(parsed.get("cacheOnly").and_then(Value::as_bool).unwrap_or(true)),
        );
        if let Some(db) = inline_db_path {
            sub.insert("inlineTasksDbPath".to_string(), json!(db));
        }
        if let Some(ch) = requested_channel.as_deref() {
            sub.insert("requestedChannel".to_string(), json!(ch));
        }
        if let Some(cid) = requested_conv.as_deref() {
            sub.insert("requestedConversationId".to_string(), json!(cid));
        }
        clone_lark_context_fields(payload, &mut sub);
        let mut res =
            handle_bridge_search_messages(lark, inline_tasks, &Value::Object(sub)).await?;
        let sync_result = res.as_object_mut().and_then(|o| o.remove("syncResult"));
        let mut out = Map::new();
        out.insert("response".to_string(), res);
        if let Some(sr) = sync_result {
            out.insert("syncResult".to_string(), sr);
        }
        return Ok(Value::Object(out));
    }

    if is_bridge_collab_op(operation) {
        let mut sub = Map::new();
        sub.insert("operation".to_string(), json!(operation));
        sub.insert("request".to_string(), Value::Object(request.clone()));
        if let Some(cid) = requested_conv.as_deref() {
            sub.insert("requestedConversationId".to_string(), json!(cid));
        }
        let res = handle_bridge_collab(collab, &Value::Object(sub)).await?;
        return Ok(json!({ "response": res }));
    }

    let channel = req_str(&validation, "channel")?;
    let conversation_id = req_str(&validation, "conversationId")?;

    if channel == "lark" && is_bridge_lark_channel_op(operation) {
        let mut sub = Map::new();
        sub.insert("operation".to_string(), json!(operation));
        sub.insert("conversationId".to_string(), json!(conversation_id));
        sub.insert("parsed".to_string(), parsed);
        clone_lark_context_fields(payload, &mut sub);
        return handle_bridge_lark_channel_op(lark, &Value::Object(sub)).await;
    }

    if operation == "download_media" {
        let downloads_root = req_str(payload, "downloadsRoot")?;
        let message_id = parsed_str(parsed.as_object(), "messageId");
        let file_key = parsed_str(parsed.as_object(), "fileKey");
        let kind = parsed
            .get("kind")
            .and_then(Value::as_str)
            .unwrap_or("file");
        let mut sub = Map::new();
        sub.insert("downloadsRoot".to_string(), json!(downloads_root));
        sub.insert("channel".to_string(), json!(channel));
        sub.insert("conversationId".to_string(), json!(conversation_id));
        sub.insert("messageId".to_string(), json!(message_id));
        sub.insert("fileKey".to_string(), json!(file_key));
        sub.insert("kind".to_string(), json!(kind));
        if let Some(fn_val) = request.get("fileName").and_then(Value::as_str).filter(|s| !s.is_empty()) {
            sub.insert("fileName".to_string(), json!(fn_val));
        }
        clone_lark_context_fields(payload, &mut sub);
        let dl = handle_bridge_download_and_stage_media(lark, &Value::Object(sub)).await?;
        let mut resp = Map::new();
        resp.insert("channel".to_string(), json!(channel));
        resp.insert("conversationId".to_string(), json!(conversation_id));
        resp.insert("messageId".to_string(), json!(message_id));
        resp.insert("fileKey".to_string(), json!(file_key));
        resp.insert(
            "localPath".to_string(),
            dl.get("localPath").cloned().unwrap_or(Value::Null),
        );
        for key in ["mediaUrl", "mimeType", "size"] {
            if let Some(v) = dl.get(key).filter(|v| !v.is_null()) {
                resp.insert(key.to_string(), v.clone());
            }
        }
        let mut out = Map::new();
        out.insert("response".to_string(), Value::Object(resp));
        if let Some(sr) = dl.get("syncResult").filter(|v| !v.is_null()) {
            out.insert("syncResult".to_string(), sr.clone());
        }
        return Ok(Value::Object(out));
    }

    if operation == "list_inline_tasks" {
        let db = req_str(payload, "inlineTasksDbPath")?;
        let res = handle_bridge_list_inline_tasks(
            inline_tasks,
            &json!({
                "inlineTasksDbPath": db,
                "channel": channel,
                "conversationId": conversation_id,
            }),
        )?;
        return Ok(json!({ "response": res }));
    }

    if operation == "draft_reply" {
        let mut sub = Map::new();
        sub.insert("channel".to_string(), json!(channel));
        sub.insert("conversationId".to_string(), json!(conversation_id));
        sub.insert("isDraft".to_string(), json!(true));
        sub.insert("parsed".to_string(), parsed);
        if let Some(sid) = session_id {
            sub.insert("sessionId".to_string(), json!(sid));
        }
        let prepared = handle_bridge_prepare_reply(&Value::Object(sub))?;
        let mut out = Map::new();
        out.insert(
            "response".to_string(),
            prepared.get("response").cloned().unwrap_or_else(|| json!({})),
        );
        if let Some(ev) = prepared.get("draftEvent").filter(|v| !v.is_null()) {
            out.insert("draftEvent".to_string(), ev.clone());
        }
        return Ok(Value::Object(out));
    }

    let pref_kind = if operation == "set_muted" {
        "muted"
    } else {
        "pinned"
    };
    let pref_val = parsed
        .get(pref_kind)
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let db = req_str(payload, "inlineTasksDbPath")?;
    let mut sub = Map::new();
    sub.insert("kind".to_string(), json!(pref_kind));
    sub.insert("channel".to_string(), json!(channel));
    sub.insert("conversationId".to_string(), json!(conversation_id));
    sub.insert("value".to_string(), json!(pref_val));
    sub.insert("inlineTasksDbPath".to_string(), json!(db));
    sub.insert("emitConversation".to_string(), json!(true));
    clone_lark_context_fields(payload, &mut sub);
    let res =
        handle_bridge_set_preference(lark, inline_tasks, &Value::Object(sub)).await?;
    let inner = res.get("result");
    let resolved = inner
        .and_then(|r| r.get(pref_kind))
        .and_then(Value::as_bool)
        .unwrap_or(pref_val);
    let synced_to_remote = inner
        .and_then(|r| r.get("syncedToRemote"))
        .and_then(Value::as_bool)
        .unwrap_or(false);

    let mut resp = Map::new();
    resp.insert("channel".to_string(), json!(channel));
    resp.insert("conversationId".to_string(), json!(conversation_id));
    resp.insert(pref_kind.to_string(), json!(resolved));
    resp.insert("syncedToRemote".to_string(), json!(synced_to_remote));

    let mut out = Map::new();
    out.insert("response".to_string(), Value::Object(resp));
    out.insert(
        "prefCacheUpdate".to_string(),
        json!({
            "kind": pref_kind,
            "key": format!("{channel}:{conversation_id}"),
            "value": resolved,
            "syncedToRemote": synced_to_remote,
        }),
    );
    for key in ["syncResult", "emitEvent"] {
        if let Some(v) = res.get(key).filter(|v| !v.is_null()) {
            out.insert(key.to_string(), v.clone());
        }
    }
    Ok(Value::Object(out))
}

fn copy_present_req_fields(src: &Map<String, Value>, dst: &mut Map<String, Value>, keys: &[&str]) {
    for &k in keys {
        if let Some(v) = src.get(k).filter(|v| !v.is_null()) {
            dst.insert(k.to_string(), v.clone());
        }
    }
}

async fn handle_bridge_execute_request(
    lark: &Arc<channel_lark::LarkWsBridgeService>,
    inline_tasks: &Arc<crate::store::InlineTaskStoreService>,
    payload: &Value,
) -> Result<Value, MeshServerError> {
    let request = payload
        .get("request")
        .and_then(Value::as_object)
        .ok_or_else(|| MeshServerError::BadRequest("missing request object".to_string()))?;
    let action = request
        .get("action")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| MeshServerError::BadRequest("missing request.action".to_string()))?;

    match action {
        "lark.config.get" => {
            let fp = req_str(payload, "filePath")?;
            let cli_path = req_str(payload, "cliConfigPath")?;
            let summary = lark
                .handle_request(json!({
                    "action": "creds.configSummary",
                    "filePath": fp,
                    "cliConfigPath": cli_path,
                }))
                .await
                .map_err(MeshServerError::BadRequest)?;
            let creds = lark
                .handle_request(json!({
                    "action": "creds.load",
                    "filePath": fp,
                }))
                .await
                .map_err(MeshServerError::BadRequest)?;
            Ok(json!({
                "result": summary,
                "syncResult": { "creds": creds },
            }))
        }
        "lark.config.importCli" => {
            let fp = req_str(payload, "filePath")?;
            let cli_path = req_str(payload, "cliConfigPath")?;
            let res = lark
                .handle_request(json!({
                    "action": "creds.importFromCli",
                    "filePath": fp,
                    "cliConfigPath": cli_path,
                }))
                .await
                .map_err(MeshServerError::BadRequest)?;
            let summary = res.get("summary").cloned().unwrap_or(Value::Null);
            let mut out = Map::new();
            out.insert("result".to_string(), summary);
            if let Some(creds) = res.get("creds").filter(|v| !v.is_null()) {
                out.insert("syncResult".to_string(), json!({ "creds": creds }));
            }
            Ok(Value::Object(out))
        }
        "lark.auth.connectBot" => {
            let fp = req_str(payload, "filePath")?;
            let api_origin = payload
                .get("apiOrigin")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| MeshServerError::BadRequest("missing apiOrigin".to_string()))?;
            let accounts_origin = payload
                .get("accountsOrigin")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| MeshServerError::BadRequest("missing accountsOrigin".to_string()))?;
            let app_id = request
                .get("appId")
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or("");
            let mut conn_req = Map::new();
            conn_req.insert("action".to_string(), json!("auth.connectBot"));
            conn_req.insert("filePath".to_string(), json!(fp));
            conn_req.insert("apiOrigin".to_string(), json!(api_origin));
            conn_req.insert("accountsOrigin".to_string(), json!(accounts_origin));
            conn_req.insert("appId".to_string(), json!(app_id));
            if let Some(secret) = request.get("appSecret").and_then(Value::as_str) {
                conn_req.insert("appSecret".to_string(), json!(secret.trim()));
            }
            if let Some(region) = request.get("region").and_then(Value::as_str) {
                conn_req.insert("region".to_string(), json!(region));
            }
            let conn_res = lark
                .handle_request(Value::Object(conn_req))
                .await
                .map_err(MeshServerError::BadRequest)?;

            let mut sync_res: Option<Value> = None;
            if let Some(bot_open_id) = conn_res
                .get("botOpenId")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                && let Some(db_path) = payload
                    .get("dbPath")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
            {
                let bot_name = conn_res
                    .get("botName")
                    .cloned()
                    .unwrap_or(Value::Null);
                let bot_avatar = conn_res
                    .get("botAvatarUrl")
                    .cloned()
                    .unwrap_or(Value::Null);
                let app_id_out = conn_res
                    .get("appId")
                    .and_then(Value::as_str)
                    .unwrap_or(app_id);
                let rem = lark
                    .handle_request(json!({
                        "action": "profiles.remember",
                        "dbPath": db_path,
                        "entries": [
                            {
                                "userId": bot_open_id,
                                "name": bot_name,
                                "avatarUrl": bot_avatar,
                                "kind": "bot",
                            },
                            {
                                "userId": app_id_out,
                                "name": bot_name,
                                "avatarUrl": bot_avatar,
                                "kind": "bot",
                                "openBotId": bot_open_id,
                            },
                        ],
                    }))
                    .await
                    .map_err(MeshServerError::BadRequest)?;
                let built = build_lark_sync_result(&rem);
                if built.as_object().is_some_and(|m| !m.is_empty()) {
                    sync_res = Some(built);
                }
            }

            let acct = handle_bridge_accounts_status(
                lark,
                &json!({ "filePath": fp }),
            )
            .await?;
            let accounts = json!({
                "lark": acct.get("lark").cloned().unwrap_or_else(|| json!({ "connected": false })),
            });
            let mut out = Map::new();
            out.insert("result".to_string(), accounts.clone());
            out.insert("resetSelfRefreshFlag".to_string(), json!(true));
            out.insert(
                "emitEvent".to_string(),
                json!({ "type": "accounts.updated", "accounts": accounts }),
            );
            if let Some(raw) = acct.get("larkAuthStatus").filter(|v| !v.is_null()) {
                out.insert("larkAuthStatus".to_string(), raw.clone());
            }
            if let Some(sr) = sync_res {
                out.insert("syncResult".to_string(), sr);
            }
            Ok(Value::Object(out))
        }
        "lark.auth.start" => {
            let fp = req_str(payload, "filePath")?;
            let accounts_origin = payload
                .get("accountsOrigin")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| MeshServerError::BadRequest("missing accountsOrigin".to_string()))?;
            let mut start_req = Map::new();
            start_req.insert("action".to_string(), json!("auth.startDeviceFlow"));
            start_req.insert("filePath".to_string(), json!(fp));
            start_req.insert("accountsOrigin".to_string(), json!(accounts_origin));
            if let Some(aid) = request.get("appId").and_then(Value::as_str) {
                start_req.insert("appId".to_string(), json!(aid.trim()));
            }
            if let Some(sec) = request.get("appSecret").and_then(Value::as_str) {
                start_req.insert("appSecret".to_string(), json!(sec.trim()));
            }
            if let Some(region) = request.get("region").and_then(Value::as_str) {
                start_req.insert("region".to_string(), json!(region));
            }
            let res = lark
                .handle_request(Value::Object(start_req))
                .await
                .map_err(MeshServerError::BadRequest)?;
            Ok(json!({ "result": res }))
        }
        "lark.auth.poll" => {
            let fp = req_str(payload, "filePath")?;
            let api_origin = payload
                .get("apiOrigin")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| MeshServerError::BadRequest("missing apiOrigin".to_string()))?;
            let accounts_origin = payload
                .get("accountsOrigin")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| MeshServerError::BadRequest("missing accountsOrigin".to_string()))?;
            let mut poll_req = Map::new();
            poll_req.insert("action".to_string(), json!("auth.pollDeviceFlow"));
            poll_req.insert("filePath".to_string(), json!(fp));
            poll_req.insert("apiOrigin".to_string(), json!(api_origin));
            poll_req.insert("accountsOrigin".to_string(), json!(accounts_origin));
            copy_present_req_fields(request, &mut poll_req, &["flowId", "deviceCode"]);
            let poll_res = lark
                .handle_request(Value::Object(poll_req))
                .await
                .map_err(MeshServerError::BadRequest)?;
            let status_str = poll_res
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("");
            if status_str != "connected" {
                let mut res_obj = Map::new();
                res_obj.insert("status".to_string(), json!(status_str));
                if let Some(retry_after) = poll_res.get("retryAfter").filter(|v| !v.is_null()) {
                    res_obj.insert("retryAfter".to_string(), retry_after.clone());
                }
                return Ok(json!({ "result": Value::Object(res_obj) }));
            }

            let mut sync_res: Option<Value> = None;
            if let Some(user_open_id) = poll_res
                .get("userOpenId")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                && let Some(db_path) = payload
                    .get("dbPath")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
            {
                let rem = lark
                    .handle_request(json!({
                        "action": "profiles.remember",
                        "dbPath": db_path,
                        "entries": [
                            {
                                "userId": user_open_id,
                                "name": poll_res.get("displayName").cloned().unwrap_or(Value::Null),
                                "avatarUrl": poll_res.get("userAvatarUrl").cloned().unwrap_or(Value::Null),
                            },
                        ],
                    }))
                    .await
                    .map_err(MeshServerError::BadRequest)?;
                let built = build_lark_sync_result(&rem);
                if built.as_object().is_some_and(|m| !m.is_empty()) {
                    sync_res = Some(built);
                }
            }

            let acct = handle_bridge_accounts_status(
                lark,
                &json!({ "filePath": fp }),
            )
            .await?;
            let accounts = json!({
                "lark": acct.get("lark").cloned().unwrap_or_else(|| json!({ "connected": false })),
            });
            let mut result_obj = Map::new();
            result_obj.insert("status".to_string(), json!("connected"));
            if let Some(retry_after) = poll_res.get("retryAfter").filter(|v| !v.is_null()) {
                result_obj.insert("retryAfter".to_string(), retry_after.clone());
            }
            result_obj.insert("accounts".to_string(), accounts.clone());

            let mut out = Map::new();
            out.insert("result".to_string(), Value::Object(result_obj));
            out.insert("resetSelfRefreshFlag".to_string(), json!(true));
            out.insert(
                "emitEvent".to_string(),
                json!({ "type": "accounts.updated", "accounts": accounts }),
            );
            if let Some(raw) = acct.get("larkAuthStatus").filter(|v| !v.is_null()) {
                out.insert("larkAuthStatus".to_string(), raw.clone());
            }
            if let Some(sr) = sync_res {
                out.insert("syncResult".to_string(), sr);
            }
            Ok(Value::Object(out))
        }
        "lark.auth.signOut" => {
            let fp = req_str(payload, "filePath")?;
            if let Some(db_path) = payload
                .get("dbPath")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                let _ = lark
                    .handle_request(json!({
                        "action": "profiles.resetSelfRefresh",
                        "dbPath": db_path,
                    }))
                    .await;
            }
            let _ = lark
                .handle_request(json!({
                    "action": "auth.signOut",
                    "filePath": fp,
                }))
                .await
                .map_err(MeshServerError::BadRequest)?;
            let acct = handle_bridge_accounts_status(
                lark,
                &json!({ "filePath": fp }),
            )
            .await?;
            let accounts = json!({
                "lark": acct.get("lark").cloned().unwrap_or_else(|| json!({ "connected": false })),
            });
            let mut out = Map::new();
            out.insert("result".to_string(), accounts.clone());
            out.insert("stopRealtimeSync".to_string(), json!(true));
            out.insert("resetSelfRefreshFlag".to_string(), json!(true));
            out.insert(
                "emitEvents".to_string(),
                json!([
                    { "type": "connection.state", "channel": "lark", "state": "offline" },
                    { "type": "accounts.updated", "accounts": accounts },
                ]),
            );
            if let Some(raw) = acct.get("larkAuthStatus").filter(|v| !v.is_null()) {
                out.insert("larkAuthStatus".to_string(), raw.clone());
            }
            Ok(Value::Object(out))
        }
        "status" => {
            let mut acct_req = Map::new();
            if let Some(fp) = payload.get("filePath").and_then(Value::as_str) {
                acct_req.insert("filePath".to_string(), json!(fp));
            }
            let acct = handle_bridge_accounts_status(lark, &Value::Object(acct_req)).await?;
            let mut out = Map::new();
            out.insert(
                "result".to_string(),
                json!({
                    "lark": acct.get("lark").cloned().unwrap_or_else(|| json!({ "connected": false })),
                }),
            );
            if let Some(raw) = acct.get("larkAuthStatus").filter(|v| !v.is_null()) {
                out.insert("larkAuthStatus".to_string(), raw.clone());
            }
            Ok(Value::Object(out))
        }
        "conversations.list" => {
            let cache_only = request
                .get("cacheOnly")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let mut sub = Map::new();
            if let Some(ch) = request.get("channel").and_then(Value::as_str).filter(|s| !s.is_empty()) {
                sub.insert("channel".to_string(), json!(ch));
            }
            sub.insert("cacheOnly".to_string(), json!(cache_only));
            if let Some(db) = payload
                .get("inlineTasksDbPath")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                sub.insert("inlineTasksDbPath".to_string(), json!(db));
            }
            clone_lark_context_fields(payload, &mut sub);
            let res =
                handle_bridge_list_conversations(lark, inline_tasks, &Value::Object(sub))
                    .await?;
            let mut out = Map::new();
            out.insert(
                "result".to_string(),
                res.get("conversations").cloned().unwrap_or_else(|| json!([])),
            );
            out.insert("cacheOnly".to_string(), json!(cache_only));
            for key in ["mutePrefs", "pinPrefs", "syncResult", "missingPreviewIds"] {
                if let Some(v) = res.get(key).filter(|v| !v.is_null()) {
                    out.insert(key.to_string(), v.clone());
                }
            }
            Ok(Value::Object(out))
        }
        "conversation.members"
        | "topics.list"
        | "conversation.bindProject"
        | "messages.listThread"
        | "messages.send"
        | "messages.recall"
        | "reactions.toggle" => {
            let ch = if action == "messages.send" {
                request
                    .get("input")
                    .and_then(|v| v.get("channel"))
                    .and_then(Value::as_str)
            } else {
                request.get("channel").and_then(Value::as_str)
            };
            if let Some(c) = ch
                && !c.is_empty()
                && c != "lark"
            {
                return Ok(json!({ "result": [] }));
            }
            let mut sub = Map::new();
            sub.insert("request".to_string(), Value::Object(request.clone()));
            clone_lark_context_fields(payload, &mut sub);
            handle_bridge_lark_request(lark, &Value::Object(sub)).await
        }
        "conversation.setMuted" | "conversation.setPinned" => {
            let kind = if action == "conversation.setMuted" {
                "muted"
            } else {
                "pinned"
            };
            let ch = request.get("channel").and_then(Value::as_str).unwrap_or("");
            let cid = request
                .get("conversationId")
                .and_then(Value::as_str)
                .unwrap_or("");
            let val = request.get(kind).and_then(Value::as_bool).unwrap_or(false);
            let db = req_str(payload, "inlineTasksDbPath")?;
            let mut sub = Map::new();
            sub.insert("kind".to_string(), json!(kind));
            sub.insert("channel".to_string(), json!(ch));
            sub.insert("conversationId".to_string(), json!(cid));
            sub.insert("value".to_string(), json!(val));
            sub.insert("inlineTasksDbPath".to_string(), json!(db));
            sub.insert("emitConversation".to_string(), json!(false));
            clone_lark_context_fields(payload, &mut sub);
            let res =
                handle_bridge_set_preference(lark, inline_tasks, &Value::Object(sub))
                    .await?;
            let inner = res.get("result").cloned().unwrap_or_else(|| json!({}));
            let resolved = inner.get(kind).and_then(Value::as_bool).unwrap_or(val);
            let synced_to_remote = inner
                .get("syncedToRemote")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let mut out = Map::new();
            out.insert("result".to_string(), inner);
            out.insert(
                "prefCacheUpdate".to_string(),
                json!({
                    "kind": kind,
                    "key": format!("{ch}:{cid}"),
                    "value": resolved,
                    "syncedToRemote": synced_to_remote,
                }),
            );
            for key in ["syncResult", "emitEvent"] {
                if let Some(v) = res.get(key).filter(|v| !v.is_null()) {
                    out.insert(key.to_string(), v.clone());
                }
            }
            Ok(Value::Object(out))
        }
        "conversation.markRead" => Ok(json!({ "result": { "ok": true } })),
        "messages.list" => {
            if request.get("channel").and_then(Value::as_str) == Some("lark") {
                let conv_id = request
                    .get("conversationId")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let cache_only = request
                    .get("cacheOnly")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let raw_limit = request
                    .get("limit")
                    .and_then(Value::as_i64)
                    .unwrap_or(50);
                let before_time_ms = request.get("beforeTimeMs").and_then(|v| {
                    v.as_i64()
                        .or_else(|| v.as_f64().filter(|n| n.is_finite()).map(|n| n as i64))
                });

                if cache_only {
                    let mut extra = Map::new();
                    extra.insert("conversationId".to_string(), json!(conv_id));
                    extra.insert("limit".to_string(), json!(raw_limit));
                    if let Some(bt) = before_time_ms {
                        extra.insert("beforeTimeMs".to_string(), json!(bt));
                    }
                    let res = lark
                        .handle_request(lark_profile_payload(
                            "messages.listCached",
                            payload,
                            extra,
                        ))
                        .await
                        .map_err(MeshServerError::BadRequest)?;
                    return Ok(json!({
                        "result": res.get("messages").cloned().unwrap_or_else(|| json!([])),
                    }));
                }

                let active_opt = request.get("active").and_then(Value::as_bool);
                let reaction_limit = request
                    .get("reactionLimit")
                    .and_then(Value::as_i64)
                    .unwrap_or(12);
                let reaction_min_interval_ms = request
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

                let mut extra = Map::new();
                extra.insert("conversationId".to_string(), json!(conv_id));
                extra.insert("limit".to_string(), json!(raw_limit.clamp(1, 50)));
                if let Some(bt) = before_time_ms.filter(|&n| n > 0) {
                    extra.insert("beforeTimeMs".to_string(), json!(bt));
                }
                extra.insert("reactionLimit".to_string(), json!(reaction_limit));
                extra.insert(
                    "reactionMinIntervalMs".to_string(),
                    json!(reaction_min_interval_ms),
                );
                extra.insert("reactionThrottleEpoch".to_string(), json!(reaction_epoch));
                extra.insert("threadThrottleEpoch".to_string(), json!(thread_epoch));

                let res = lark
                    .handle_request(lark_profile_payload(
                        "messages.listAndSync",
                        payload,
                        extra,
                    ))
                    .await
                    .map_err(MeshServerError::BadRequest)?;

                let mut out = Map::new();
                out.insert(
                    "result".to_string(),
                    res.get("messages").cloned().unwrap_or_else(|| json!([])),
                );
                out.insert("syncResult".to_string(), build_lark_sync_result(&res));
                if active_opt != Some(false) {
                    out.insert("enrichConversationId".to_string(), json!(conv_id));
                }
                Ok(Value::Object(out))
            } else {
                Ok(json!({ "result": [] }))
            }
        }
        "media.stageClipboard" => {
            let mut sub = Map::new();
            sub.insert("dataDir".to_string(), json!(req_str(payload, "dataDir")?));
            copy_present_req_fields(request, &mut sub, &["base64", "fileName", "mimeType"]);
            let res = handle_media_stage_clipboard(&Value::Object(sub))?;
            Ok(json!({ "result": res }))
        }
        "lark.doc.meta" | "lark.doc.read" => {
            let mut sub = Map::new();
            sub.insert("request".to_string(), Value::Object(request.clone()));
            clone_lark_context_fields(payload, &mut sub);
            let res = handle_bridge_lark_request(lark, &Value::Object(sub)).await?;
            Ok(json!({
                "result": res.get("result").cloned().unwrap_or(Value::Null),
            }))
        }
        "inlineTask.updateStatus" => {
            let db = req_str(payload, "inlineTasksDbPath")?;
            let overlay_id = request.get("overlayId").and_then(Value::as_str).unwrap_or("");
            let mut patch = Map::new();
            copy_present_req_fields(request, &mut patch, &["status", "summary", "title"]);
            let res = handle_bridge_inline_task_op(
                inline_tasks,
                &json!({
                    "op": "updateStatus",
                    "inlineTasksDbPath": db,
                    "overlayId": overlay_id,
                    "patch": Value::Object(patch),
                }),
            )?;
            let mut out = Map::new();
            out.insert(
                "result".to_string(),
                res.get("overlay").cloned().unwrap_or(Value::Null),
            );
            out.insert("nullAsUndefined".to_string(), json!(true));
            if let Some(ev) = res.get("event").filter(|v| !v.is_null()) {
                out.insert("emitEvent".to_string(), ev.clone());
            }
            Ok(Value::Object(out))
        }
        "inlineTask.remove" => {
            let db = req_str(payload, "inlineTasksDbPath")?;
            let overlay_id = request.get("overlayId").and_then(Value::as_str).unwrap_or("");
            let res = handle_bridge_inline_task_op(
                inline_tasks,
                &json!({
                    "op": "remove",
                    "inlineTasksDbPath": db,
                    "overlayId": overlay_id,
                }),
            )?;
            let mut out = Map::new();
            out.insert("result".to_string(), json!({ "ok": true }));
            if let Some(ev) = res.get("event").filter(|v| !v.is_null()) {
                out.insert("emitEvent".to_string(), ev.clone());
            }
            Ok(Value::Object(out))
        }
        "inlineTask.resolveBySession" => {
            let db = req_str(payload, "inlineTasksDbPath")?;
            let session_id = request.get("sessionId").and_then(Value::as_str).unwrap_or("");
            let res = handle_bridge_inline_task_op(
                inline_tasks,
                &json!({
                    "op": "resolveBySession",
                    "inlineTasksDbPath": db,
                    "sessionId": session_id,
                }),
            )?;
            Ok(json!({
                "result": res.get("overlay").cloned().unwrap_or(Value::Null),
                "nullAsUndefined": true,
            }))
        }
        "stickers.list" => {
            let data_dir = req_str(payload, "dataDir")?;
            let res = handle_stickers_list(&json!({ "dataDir": data_dir }))?;
            Ok(json!({ "result": res }))
        }
        "stickers.add" => {
            let mut sub = Map::new();
            sub.insert("dataDir".to_string(), json!(req_str(payload, "dataDir")?));
            copy_present_req_fields(
                request,
                &mut sub,
                &["base64", "name", "mimeType", "larkFileKey"],
            );
            let res = handle_stickers_add(&Value::Object(sub))?;
            Ok(json!({ "result": res }))
        }
        "stickers.remove" => {
            let mut sub = Map::new();
            sub.insert("dataDir".to_string(), json!(req_str(payload, "dataDir")?));
            copy_present_req_fields(request, &mut sub, &["id"]);
            let res = handle_stickers_remove(&Value::Object(sub))?;
            Ok(json!({ "result": res }))
        }
        _ => Err(MeshServerError::UnknownOperation(format!(
            "unsupported im work request action: {action}"
        ))),
    }
}

pub async fn handle_im_bridge_request(
    collab: &CollabService,
    lark: &Arc<channel_lark::LarkWsBridgeService>,
    inline_tasks: &Arc<crate::store::InlineTaskStoreService>,
    payload: Value,
) -> Result<Value, MeshServerError> {
    let action = req_str(&payload, "action")?;
    match action {
        "stickers.list" => handle_stickers_list(&payload),
        "stickers.add" => handle_stickers_add(&payload),
        "stickers.remove" => handle_stickers_remove(&payload),
        "media.stageClipboard" => handle_media_stage_clipboard(&payload),
        "media.prepareDownload" => handle_media_prepare_download(&payload),
        "media.formatUrl" => handle_media_format_url(&payload),
        "task.formatContextEnvelope" => handle_task_format_context_envelope(&payload),
        "task.resolveProjectDir" => handle_task_resolve_project_dir(&payload),
        "task.inspectOverlays" => handle_task_inspect_overlays(&payload),
        "task.stageLocalFiles" => handle_task_stage_local_files(&payload),
        "task.planAttachmentDownloads" => handle_task_plan_attachment_downloads(&payload),
        "task.prepareLaunch" => handle_task_prepare_launch(&payload),
        "task.prepareContinue" => handle_task_prepare_continue(&payload),
        "conversations.syncAndApplyPrefs" => {
            handle_conversations_sync_and_apply_prefs(inline_tasks, &payload)
        }
        "bridge.encodeCollabIm" => handle_encode_collab_im(&payload),
        "bridge.collab" => handle_bridge_collab(collab, &payload).await,
        "bridge.larkChannelOp" => handle_bridge_lark_channel_op(lark, &payload).await,
        "bridge.larkRequest" => handle_bridge_lark_request(lark, &payload).await,
        "bridge.setPreference" => {
            handle_bridge_set_preference(lark, inline_tasks, &payload).await
        }
        "bridge.listInlineTasks" => handle_bridge_list_inline_tasks(inline_tasks, &payload),
        "bridge.inlineTaskOp" => handle_bridge_inline_task_op(inline_tasks, &payload),
        "bridge.listTopics" => handle_bridge_list_topics(lark, &payload).await,
        "bridge.searchMessages" => {
            handle_bridge_search_messages(lark, inline_tasks, &payload).await
        }
        "bridge.downloadAndStageMedia" => {
            handle_bridge_download_and_stage_media(lark, &payload).await
        }
        "bridge.listConversations" => {
            handle_bridge_list_conversations(lark, inline_tasks, &payload).await
        }
        "bridge.prepareInlineTaskPrompt" => {
            handle_bridge_prepare_inline_task_prompt(lark, &payload).await
        }
        "bridge.prepareInlineTaskLaunch" => {
            handle_bridge_prepare_inline_task_launch(lark, &payload).await
        }
        "bridge.prepareInlineTaskContinue" => {
            handle_bridge_prepare_inline_task_continue(inline_tasks, &payload)
        }
        "bridge.accountsStatus" => handle_bridge_accounts_status(lark, &payload).await,
        "bridge.executeAction" => {
            handle_bridge_execute_action(collab, lark, inline_tasks, &payload).await
        }
        "bridge.executeRequest" => {
            handle_bridge_execute_request(lark, inline_tasks, &payload).await
        }
        "bridge.formatMessages" => handle_bridge_format_messages(&payload),
        "bridge.filterAndFormatMessages" => handle_bridge_filter_and_format_messages(&payload),
        "bridge.prepareReply" => handle_bridge_prepare_reply(&payload),
        "bridge.filterConversations" => handle_bridge_filter_conversations(&payload),
        "bridge.mergeSearchConversations" => handle_bridge_merge_search_conversations(&payload),
        "bridge.filterTopics" => handle_bridge_filter_topics(&payload),
        "bridge.filterSearchMessages" => handle_bridge_filter_search_messages(&payload),
        "bridge.validateAction" => handle_bridge_validate_action(&payload),
        _ => Err(MeshServerError::UnknownOperation(format!(
            "unknown im_bridge action: {action}"
        ))),
    }
}

fn req_str<'a>(v: &'a Value, key: &str) -> Result<&'a str, MeshServerError> {
    v.get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| MeshServerError::BadRequest(format!("missing required string '{key}'")))
}
