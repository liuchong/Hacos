use crate::openapi::{FileUploadMeta, upload_file_bytes, upload_image_bytes};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STD;
use regex::Regex;
use reqwest::Client;
use serde_json::{Map, Value, json};
use std::path::Path;
use std::sync::LazyLock;

static FN_STAR_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)filename\*=UTF-8''([^;\s]+)").expect("valid fn* regex"));
static FN_PLAIN_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"(?i)filename="?([^";\n]+)"?"#).expect("valid fn regex"));
static DATA_URL_IMAGE_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^data:image/[a-zA-Z0-9+.-]+;base64,").expect("valid data url regex")
});

const FALLBACK_VIDEO_COVER_PNG_B64: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==";

const CONTENT_TYPE_TO_EXT: &[(&str, &str)] = &[
    ("image/png", ".png"),
    ("image/jpeg", ".jpg"),
    ("image/jpg", ".jpg"),
    ("image/gif", ".gif"),
    ("image/webp", ".webp"),
    ("image/svg+xml", ".svg"),
    ("video/mp4", ".mp4"),
    ("video/quicktime", ".mov"),
    ("video/webm", ".webm"),
    ("audio/opus", ".opus"),
    ("audio/ogg", ".ogg"),
    ("audio/mpeg", ".mp3"),
    ("audio/mp4", ".m4a"),
    ("audio/wav", ".wav"),
    ("audio/x-wav", ".wav"),
    ("application/pdf", ".pdf"),
];

pub fn mime_from_file_name(file_name: &str) -> &'static str {
    let lower = file_name.to_ascii_lowercase();
    if lower.ends_with(".png") {
        "image/png"
    } else if lower.ends_with(".jpg") || lower.ends_with(".jpeg") {
        "image/jpeg"
    } else if lower.ends_with(".gif") {
        "image/gif"
    } else if lower.ends_with(".webp") {
        "image/webp"
    } else if lower.ends_with(".mp4") {
        "video/mp4"
    } else if lower.ends_with(".mov") {
        "video/quicktime"
    } else if lower.ends_with(".webm") {
        "video/webm"
    } else if lower.ends_with(".mkv") {
        "video/x-matroska"
    } else if lower.ends_with(".avi") {
        "video/x-msvideo"
    } else if lower.ends_with(".opus") {
        "audio/opus"
    } else if lower.ends_with(".ogg") {
        "audio/ogg"
    } else if lower.ends_with(".mp3") {
        "audio/mpeg"
    } else if lower.ends_with(".m4a") {
        "audio/mp4"
    } else if lower.ends_with(".wav") {
        "audio/wav"
    } else if lower.ends_with(".pdf") {
        "application/pdf"
    } else if lower.ends_with(".doc") || lower.ends_with(".docx") {
        "application/msword"
    } else if lower.ends_with(".xls") || lower.ends_with(".xlsx") {
        "application/vnd.ms-excel"
    } else if lower.ends_with(".ppt") || lower.ends_with(".pptx") {
        "application/vnd.ms-powerpoint"
    } else {
        "application/octet-stream"
    }
}

fn infer_ext_from_headers(
    content_type: Option<&str>,
    content_disposition: Option<&str>,
    kind: &str,
) -> (String, Option<String>) {
    let ct = content_type
        .unwrap_or("")
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if !ct.is_empty()
        && let Some((_, ext)) = CONTENT_TYPE_TO_EXT.iter().find(|(mime, _)| *mime == ct)
    {
        return ((*ext).to_string(), Some(ct));
    }

    if let Some(cd) = content_disposition {
        let raw_name = FN_STAR_RE
            .captures(cd)
            .and_then(|c| c.get(1))
            .and_then(|m| urlencoding::decode(m.as_str()).ok().map(|s| s.into_owned()))
            .or_else(|| {
                FN_PLAIN_RE
                    .captures(cd)
                    .and_then(|c| c.get(1))
                    .map(|m| m.as_str().to_string())
            });
        if let Some(name) = raw_name
            && let Some(ext_os) = Path::new(&name).extension().and_then(|e| e.to_str())
        {
            let ext = format!(".{}", ext_os.to_ascii_lowercase());
            if ext.len() <= 10 {
                return (ext, if ct.is_empty() { None } else { Some(ct) });
            }
        }
    }

    let mime_opt = if ct.is_empty() { None } else { Some(ct) };
    let default_ext = match kind {
        "image" | "sticker" => ".png",
        "video" => ".mp4",
        "audio" => ".opus",
        _ => "",
    };
    (default_ext.to_string(), mime_opt)
}

fn dot_ext_lower(path_str: &str) -> String {
    match Path::new(path_str).extension().and_then(|e| e.to_str()) {
        Some(ext) if !ext.is_empty() => format!(".{}", ext.to_ascii_lowercase()),
        _ => String::new(),
    }
}

fn resolve_cached_media_file(target_path: &str) -> Option<Value> {
    let path = Path::new(target_path);
    let cur_ext = dot_ext_lower(target_path);
    let direct_meta = std::fs::metadata(path).ok();
    if let Some(ref st) = direct_meta
        && st.is_file()
        && st.len() > 0
        && !cur_ext.is_empty()
        && cur_ext != ".bin"
    {
        return Some(json!({ "localPath": target_path, "size": st.len() }));
    }

    if cur_ext.is_empty() || cur_ext == ".bin" {
        let dir = path.parent()?;
        let base_name = path.file_name()?.to_str()?;
        let stem = if cur_ext.is_empty() {
            base_name
        } else {
            &base_name[..base_name.len().saturating_sub(cur_ext.len())]
        };
        let prefix = format!("{stem}.");
        if let Ok(entries) = std::fs::read_dir(dir) {
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().into_owned();
                if !name.starts_with(&prefix) || name.ends_with(".bin") {
                    continue;
                }
                let candidate = dir.join(&name);
                if let Ok(st) = std::fs::metadata(&candidate)
                    && st.is_file()
                    && st.len() > 0
                {
                    let cand_str = candidate.to_string_lossy().into_owned();
                    return Some(json!({
                        "localPath": cand_str,
                        "mimeType": mime_from_file_name(&cand_str),
                        "size": st.len(),
                    }));
                }
            }
        }
        if let Some(st) = direct_meta
            && st.is_file()
            && st.len() > 0
        {
            return Some(json!({ "localPath": target_path, "size": st.len() }));
        }
    }
    None
}

pub async fn download_media_attachment(http: &Client, payload: &Value) -> Result<Value, String> {
    let api_origin = req_str(payload, "apiOrigin")?;
    let access_token = req_str(payload, "accessToken")?;
    let message_id = req_str(payload, "messageId")?;
    let file_key = req_str(payload, "fileKey")?;
    let kind = req_str(payload, "kind")?;
    let target_path = req_str(payload, "targetPath")?;

    if let Some(cached) = resolve_cached_media_file(target_path) {
        return Ok(cached);
    }

    let origin = api_origin.trim_end_matches('/');
    let build_url = |media_type: &str| {
        format!(
            "{origin}/open-apis/im/v1/messages/{}/resources/{}?type={media_type}",
            urlencoding::encode(message_id),
            urlencoding::encode(file_key),
        )
    };

    let primary_type = if kind == "image" { "image" } else { "file" };
    let mut resp = http
        .get(build_url(primary_type))
        .bearer_auth(access_token)
        .send()
        .await
        .map_err(|e| format!("资源下载失败 ({e})"))?;

    if !resp.status().is_success() && kind == "sticker" && matches!(resp.status().as_u16(), 400 | 404)
    {
        resp = http
            .get(build_url("image"))
            .bearer_auth(access_token)
            .send()
            .await
            .map_err(|e| format!("资源下载失败 ({e})"))?;
    }

    if !resp.status().is_success() {
        return Err(format!("资源下载失败 (HTTP {})", resp.status().as_u16()));
    }

    let ct_header = resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .map(ToString::to_string);
    let cd_header = resp
        .headers()
        .get("content-disposition")
        .and_then(|v| v.to_str().ok())
        .map(ToString::to_string);
    let bytes = resp
        .bytes()
        .await
        .map_err(|e| format!("资源读取失败 ({e})"))?;

    let (inferred_ext, inferred_mime) =
        infer_ext_from_headers(ct_header.as_deref(), cd_header.as_deref(), kind);
    let cur_ext = dot_ext_lower(target_path);
    let final_path = if (cur_ext.is_empty() || cur_ext == ".bin") && !inferred_ext.is_empty() {
        let stem = if cur_ext.is_empty() {
            target_path
        } else {
            &target_path[..target_path.len().saturating_sub(cur_ext.len())]
        };
        format!("{stem}{inferred_ext}")
    } else {
        target_path.to_string()
    };

    if let Some(parent) = Path::new(&final_path).parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)
            .map_err(|e| format!("failed to create media dir: {e}"))?;
    }
    std::fs::write(&final_path, &bytes).map_err(|e| format!("failed to write media file: {e}"))?;

    let mime_type = inferred_mime
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| mime_from_file_name(&final_path).to_string());

    let mut out = Map::new();
    out.insert("localPath".to_string(), json!(final_path));
    out.insert("mimeType".to_string(), json!(mime_type));
    out.insert("size".to_string(), json!(bytes.len()));
    Ok(Value::Object(out))
}

fn classify_file_name(file_name: &str) -> (&'static str, &'static str, &'static str) {
    let lower = file_name.to_ascii_lowercase();
    if lower.ends_with(".png") {
        ("image/png", "image", "stream")
    } else if lower.ends_with(".jpg") || lower.ends_with(".jpeg") {
        ("image/jpeg", "image", "stream")
    } else if lower.ends_with(".gif") {
        ("image/gif", "image", "stream")
    } else if lower.ends_with(".webp") {
        ("image/webp", "image", "stream")
    } else if lower.ends_with(".mp4") {
        ("video/mp4", "video", "mp4")
    } else if lower.ends_with(".mov") {
        ("video/quicktime", "video", "stream")
    } else if lower.ends_with(".webm") {
        ("video/webm", "video", "stream")
    } else if lower.ends_with(".mkv") {
        ("video/x-matroska", "video", "stream")
    } else if lower.ends_with(".avi") {
        ("video/x-msvideo", "video", "stream")
    } else if lower.ends_with(".opus") {
        ("audio/opus", "audio", "opus")
    } else if lower.ends_with(".ogg") {
        ("audio/ogg", "audio", "stream")
    } else if lower.ends_with(".mp3") {
        ("audio/mpeg", "audio", "stream")
    } else if lower.ends_with(".m4a") {
        ("audio/mp4", "audio", "stream")
    } else if lower.ends_with(".wav") {
        ("audio/wav", "audio", "stream")
    } else if lower.ends_with(".pdf") {
        ("application/pdf", "file", "pdf")
    } else if lower.ends_with(".doc") || lower.ends_with(".docx") {
        ("application/msword", "file", "doc")
    } else if lower.ends_with(".xls") || lower.ends_with(".xlsx") {
        ("application/vnd.ms-excel", "file", "xls")
    } else if lower.ends_with(".ppt") || lower.ends_with(".pptx") {
        ("application/vnd.ms-powerpoint", "file", "ppt")
    } else {
        ("application/octet-stream", "file", "stream")
    }
}

struct NormalizedAttachment {
    path: String,
    file_name: String,
    mime_type: String,
    kind: String,
    detected_file_type: &'static str,
    duration_ms: Option<f64>,
    video_cover_base64: Option<String>,
    lark_file_key: Option<String>,
}

pub async fn prepare_attachments(http: &Client, payload: &Value) -> Result<Value, String> {
    let raw_list = payload
        .get("attachments")
        .and_then(Value::as_array)
        .filter(|arr| !arr.is_empty())
        .ok_or_else(|| "attachments must not be empty".to_string())?;

    let mut normalized = Vec::with_capacity(raw_list.len());
    for att in raw_list {
        let path = att
            .get("path")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let file_name = att
            .get("name")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .unwrap_or_else(|| {
                Path::new(&path)
                    .file_name()
                    .and_then(|n| n.to_str())
                    .filter(|s| !s.is_empty())
                    .unwrap_or("attachment")
                    .to_string()
            });
        let (detected_mime, detected_kind, detected_file_type) = classify_file_name(&file_name);
        let kind = att
            .get("kind")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or(detected_kind)
            .to_string();
        let mime_type = att
            .get("mimeType")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or(detected_mime)
            .to_string();
        let duration_ms = att.get("durationMs").and_then(Value::as_f64);
        let video_cover_base64 = att
            .get("videoCoverBase64")
            .and_then(Value::as_str)
            .map(ToString::to_string);
        let lark_file_key = att
            .get("larkFileKey")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        normalized.push(NormalizedAttachment {
            path,
            file_name,
            mime_type,
            kind,
            detected_file_type,
            duration_ms,
            video_cover_base64,
            lark_file_key,
        });
    }

    let text = payload.get("text").and_then(Value::as_str).unwrap_or("");
    let title = payload.get("title").and_then(Value::as_str).unwrap_or("");
    let input_kind = payload.get("kind").and_then(Value::as_str).unwrap_or("");
    let all_images = normalized.iter().all(|item| item.kind == "image");
    let should_send_post = all_images
        && (normalized.len() > 1
            || !text.trim().is_empty()
            || !title.trim().is_empty()
            || input_kind == "markdown"
            || input_kind == "post");

    if should_send_post {
        let api_origin = req_str(payload, "apiOrigin")?;
        let access_token = req_str(payload, "accessToken")?;
        let mut image_keys = Vec::with_capacity(normalized.len());
        for item in &normalized {
            let bytes = tokio::fs::read(&item.path)
                .await
                .map_err(|e| format!("读取图片附件失败 ({}): {e}", item.file_name))?;
            let key = upload_image_bytes(
                http,
                api_origin,
                access_token,
                &item.file_name,
                &item.mime_type,
                &bytes,
            )
            .await?;
            image_keys.push(key);
        }
        return Ok(json!({
            "mode": "post",
            "imageKeys": image_keys,
        }));
    }

    let item = &normalized[0];
    if item.kind == "sticker"
        && let Some(ref key) = item.lark_file_key
    {
        return Ok(json!({
            "mode": "direct",
            "msgType": "sticker",
            "content": { "file_key": key },
        }));
    }

    let api_origin = req_str(payload, "apiOrigin")?;
    let access_token = req_str(payload, "accessToken")?;
    let bytes = tokio::fs::read(&item.path)
        .await
        .map_err(|e| format!("读取附件失败 ({}): {e}", item.file_name))?;

    if item.kind == "image" || item.kind == "sticker" {
        let image_key = upload_image_bytes(
            http,
            api_origin,
            access_token,
            &item.file_name,
            &item.mime_type,
            &bytes,
        )
        .await?;
        return Ok(json!({
            "mode": "direct",
            "msgType": "image",
            "content": { "image_key": image_key },
        }));
    }

    if item.kind == "video" && item.detected_file_type == "mp4" {
        let file_key = upload_file_bytes(
            http,
            api_origin,
            access_token,
            FileUploadMeta {
                file_name: &item.file_name,
                file_type: "mp4",
                mime_type: &item.mime_type,
                duration_ms: item.duration_ms,
            },
            &bytes,
        )
        .await?;
        let mut cover_bytes = None;
        if let Some(ref raw_cover) = item.video_cover_base64
            && !raw_cover.trim().is_empty()
        {
            let stripped = DATA_URL_IMAGE_RE.replace(raw_cover, "");
            if let Ok(decoded) = BASE64_STD.decode(stripped.as_bytes())
                && !decoded.is_empty()
            {
                cover_bytes = Some(decoded);
            }
        }
        let cover_buf = match cover_bytes {
            Some(buf) => buf,
            None => BASE64_STD
                .decode(FALLBACK_VIDEO_COVER_PNG_B64)
                .map_err(|e| format!("invalid fallback cover png: {e}"))?,
        };
        let cover_key = upload_image_bytes(
            http,
            api_origin,
            access_token,
            "cover.png",
            "image/png",
            &cover_buf,
        )
        .await?;
        let mut content = Map::new();
        content.insert("file_key".to_string(), json!(file_key));
        content.insert("image_key".to_string(), json!(cover_key));
        content.insert("file_name".to_string(), json!(item.file_name));
        if let Some(d) = item.duration_ms.filter(|v| v.is_finite() && *v > 0.0) {
            content.insert("duration".to_string(), json!(d.round() as i64));
        }
        return Ok(json!({
            "mode": "direct",
            "msgType": "media",
            "content": Value::Object(content),
        }));
    }

    if item.kind == "audio" && item.detected_file_type == "opus" {
        let file_key = upload_file_bytes(
            http,
            api_origin,
            access_token,
            FileUploadMeta {
                file_name: &item.file_name,
                file_type: "opus",
                mime_type: &item.mime_type,
                duration_ms: item.duration_ms,
            },
            &bytes,
        )
        .await?;
        let mut content = Map::new();
        content.insert("file_key".to_string(), json!(file_key));
        if let Some(d) = item.duration_ms.filter(|v| v.is_finite() && *v > 0.0) {
            content.insert("duration".to_string(), json!(d.round() as i64));
        }
        return Ok(json!({
            "mode": "direct",
            "msgType": "audio",
            "content": Value::Object(content),
        }));
    }

    let file_key = upload_file_bytes(
        http,
        api_origin,
        access_token,
        FileUploadMeta {
            file_name: &item.file_name,
            file_type: item.detected_file_type,
            mime_type: &item.mime_type,
            duration_ms: None,
        },
        &bytes,
    )
    .await?;
    Ok(json!({
        "mode": "direct",
        "msgType": "file",
        "content": {
            "file_key": file_key,
            "file_name": item.file_name,
        },
    }))
}

fn req_str<'a>(v: &'a Value, key: &str) -> Result<&'a str, String> {
    v.get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| format!("missing required string '{key}'"))
}
