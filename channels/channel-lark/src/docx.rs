use crate::cache::LarkCacheService;
use regex::Regex;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FeishuDocLink {
    pub doc_type: String,
    pub token: String,
    pub url: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FeishuDocMeta {
    pub doc_type: String,
    pub token: String,
    pub url: String,
    pub title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub obj_token: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub obj_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub update_time: Option<i64>,
    pub can_preview: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub missing_scope: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FeishuDocContent {
    pub doc_type: String,
    pub token: String,
    pub url: String,
    pub title: String,
    pub markdown: String,
    pub raw_text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub block_count: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub missing_scope: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

fn doc_url_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r#"(?i)https?://(?:[a-z0-9-]+\.)*(?:feishu\.cn|larksuite\.com|larkoffice\.com)/(docx|docs|wiki|sheets|base|slides|mindnotes|file|drive/folder)/([a-z0-9_-]{6,})(?:[?#][^\s<>"'()）\]】》」]*)?"#,
        )
        .expect("valid feishu doc URL regex")
    })
}

fn map_url_segment_to_doc_type(segment: &str) -> &'static str {
    match segment.to_ascii_lowercase().as_str() {
        "docx" => "docx",
        "docs" => "doc",
        "wiki" => "wiki",
        "sheets" => "sheet",
        "base" => "bitable",
        "slides" => "slides",
        "mindnotes" => "mindnote",
        "drive/folder" => "folder",
        _ => "file",
    }
}

pub fn default_doc_label(doc_type: &str) -> &'static str {
    match doc_type {
        "docx" | "doc" => "飞书文档",
        "wiki" => "知识库页面",
        "sheet" => "电子表格",
        "bitable" => "多维表格",
        "slides" => "幻灯片",
        "mindnote" => "思维笔记",
        "folder" => "云文件夹",
        _ => "云文件",
    }
}

pub fn extract_feishu_doc_links(sources: &[String]) -> Vec<FeishuDocLink> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    let re = doc_url_regex();
    for src in sources {
        if src.is_empty() {
            continue;
        }
        for cap in re.captures_iter(src) {
            let Some(full) = cap.get(0) else {
                continue;
            };
            let Some(seg) = cap.get(1) else {
                continue;
            };
            let Some(tok) = cap.get(2) else {
                continue;
            };
            let raw_url = full
                .as_str()
                .trim_end_matches(['.', ',', ';', ':', '!', '?', ')', '\'', '"', '】', '》', '」']);
            let doc_type = map_url_segment_to_doc_type(seg.as_str()).to_string();
            let token = tok.as_str().to_string();
            let key = format!("{doc_type}:{token}");
            if seen.insert(key) {
                out.push(FeishuDocLink {
                    doc_type,
                    token,
                    url: raw_url.to_string(),
                });
            }
        }
    }
    out
}

fn render_docx_text_elements(elements: Option<&Value>) -> String {
    let Some(arr) = elements.and_then(Value::as_array) else {
        return String::new();
    };
    let mut out = String::new();
    for raw in arr {
        let Some(el) = raw.as_object() else {
            continue;
        };
        if let Some(text_run) = el.get("text_run").and_then(Value::as_object)
            && let Some(content) = text_run.get("content").and_then(Value::as_str)
        {
            let mut chunk = content.to_string();
            let style = text_run.get("text_element_style").and_then(Value::as_object);
            let inline_code = style
                .and_then(|s| s.get("inline_code"))
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if inline_code && !chunk.is_empty() && !chunk.contains('`') {
                chunk = format!("`{chunk}`");
            } else {
                let bold = style
                    .and_then(|s| s.get("bold"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let strike = style
                    .and_then(|s| s.get("strikethrough"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let italic = style
                    .and_then(|s| s.get("italic"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                if bold && !chunk.trim().is_empty() && !chunk.contains("**") {
                    chunk = format!("**{chunk}**");
                }
                if strike && !chunk.trim().is_empty() && !chunk.contains("~~") {
                    chunk = format!("~~{chunk}~~");
                }
                if italic && !chunk.trim().is_empty() && !chunk.contains('*') {
                    chunk = format!("*{chunk}*");
                }
            }
            if let Some(url) = style
                .and_then(|s| s.get("link"))
                .and_then(Value::as_object)
                .and_then(|l| l.get("url"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|u| !u.is_empty())
            {
                let decoded = urlencoding::decode(url)
                    .map(|c| c.into_owned())
                    .unwrap_or_else(|_| url.to_string());
                let label = if chunk.is_empty() {
                    decoded.as_str()
                } else {
                    chunk.as_str()
                };
                chunk = format!("[{label}]({decoded})");
            }
            out.push_str(&chunk);
            continue;
        }
        if let Some(mention_doc) = el.get("mention_doc").and_then(Value::as_object) {
            let title = mention_doc
                .get("title")
                .and_then(Value::as_str)
                .unwrap_or("飞书文档");
            let url = mention_doc.get("url").and_then(Value::as_str).unwrap_or("");
            if url.is_empty() {
                out.push_str(title);
            } else {
                out.push_str(&format!("[{title}]({url})"));
            }
            continue;
        }
        if let Some(mention_user) = el.get("mention_user").and_then(Value::as_object)
            && let Some(uid) = mention_user.get("user_id").and_then(Value::as_str)
        {
            out.push('@');
            out.push_str(uid);
            continue;
        }
        if let Some(equation) = el.get("equation").and_then(Value::as_object)
            && let Some(content) = equation.get("content").and_then(Value::as_str)
        {
            out.push_str(&format!("`{}`", content.trim()));
        }
    }
    out
}

fn read_block_body(block: &Map<String, Value>) -> Option<&Map<String, Value>> {
    const KEYS: &[&str] = &[
        "page", "text", "heading1", "heading2", "heading3", "heading4", "heading5", "heading6",
        "heading7", "heading8", "heading9", "bullet", "ordered", "code", "quote", "todo",
        "callout",
    ];
    for key in KEYS {
        if let Some(rec) = block.get(*key).and_then(Value::as_object) {
            return Some(rec);
        }
    }
    None
}

pub fn convert_docx_blocks_to_markdown(blocks: &[Value]) -> String {
    let mut by_id = HashMap::new();
    for raw in blocks {
        if let Some(obj) = raw.as_object()
            && let Some(id) = obj.get("block_id").and_then(Value::as_str)
            && !id.is_empty()
        {
            by_id.insert(id.to_string(), obj);
        }
    }
    let mut rendered_ids = HashSet::new();
    let mut lines: Vec<String> = Vec::new();

    for raw in blocks {
        let Some(block) = raw.as_object() else {
            continue;
        };
        let id = block
            .get("block_id")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if !id.is_empty() && rendered_ids.contains(id) {
            continue;
        }
        if !id.is_empty() {
            rendered_ids.insert(id.to_string());
        }
        let block_type = block.get("block_type").and_then(Value::as_i64).unwrap_or(0);
        if block_type == 1 || block_type == 32 {
            continue;
        }
        if block_type == 22 {
            lines.push("---".to_string());
            continue;
        }
        if block_type == 27 {
            let token = block
                .get("image")
                .and_then(Value::as_object)
                .and_then(|im| im.get("token"))
                .and_then(Value::as_str)
                .unwrap_or("");
            if token.is_empty() {
                lines.push("[图片]".to_string());
            } else {
                lines.push(format!("[图片 {token}]"));
            }
            continue;
        }
        if block_type == 31 {
            let col_size = block
                .get("table")
                .and_then(Value::as_object)
                .and_then(|t| t.get("property"))
                .and_then(Value::as_object)
                .and_then(|p| p.get("column_size"))
                .and_then(Value::as_i64)
                .map(|v| v.max(1) as usize)
                .unwrap_or(0);
            let child_ids: Vec<&str> = block
                .get("children")
                .and_then(Value::as_array)
                .map(|arr| arr.iter().filter_map(Value::as_str).collect())
                .unwrap_or_default();
            if col_size > 0 && !child_ids.is_empty() {
                let mut cell_texts = Vec::with_capacity(child_ids.len());
                for cell_id in child_ids {
                    rendered_ids.insert(cell_id.to_string());
                    let cell_block = by_id.get(cell_id).copied();
                    let inner_ids: Vec<&str> = cell_block
                        .and_then(|cb| cb.get("children"))
                        .and_then(Value::as_array)
                        .map(|arr| arr.iter().filter_map(Value::as_str).collect())
                        .unwrap_or_default();
                    let mut parts = Vec::new();
                    for inner_id in inner_ids {
                        rendered_ids.insert(inner_id.to_string());
                        if let Some(inner) = by_id.get(inner_id).copied()
                            && let Some(body) = read_block_body(inner)
                        {
                            let txt = render_docx_text_elements(body.get("elements"));
                            let trimmed = txt.trim();
                            if !trimmed.is_empty() {
                                parts.push(trimmed.to_string());
                            }
                        }
                    }
                    let joined = parts.join(" ").replace('|', "\\|");
                    let trimmed = joined.trim();
                    cell_texts.push(if trimmed.is_empty() {
                        " ".to_string()
                    } else {
                        trimmed.to_string()
                    });
                }
                let mut rows: Vec<&[String]> = Vec::new();
                let mut idx = 0;
                while idx < cell_texts.len() {
                    let end = (idx + col_size).min(cell_texts.len());
                    rows.push(&cell_texts[idx..end]);
                    idx += col_size;
                }
                if let Some(first) = rows.first() {
                    let header: Vec<String> = (0..first.len())
                        .map(|i| {
                            if first[i].is_empty() {
                                " ".to_string()
                            } else {
                                first[i].clone()
                            }
                        })
                        .collect();
                    lines.push(format!("| {} |", header.join(" | ")));
                    let sep = vec!["---"; header.len()];
                    lines.push(format!("| {} |", sep.join(" | ")));
                    for row in rows.iter().skip(1) {
                        let padded: Vec<&str> = (0..col_size)
                            .map(|i| row.get(i).map(String::as_str).unwrap_or(" "))
                            .collect();
                        lines.push(format!("| {} |", padded.join(" | ")));
                    }
                }
            }
            continue;
        }

        let Some(body) = read_block_body(block) else {
            continue;
        };
        let text = render_docx_text_elements(body.get("elements"));
        if (3..=11).contains(&block_type) {
            let level = ((block_type - 2) as usize).min(6);
            let trimmed = text.trim();
            if !trimmed.is_empty() {
                lines.push(format!("{} {trimmed}", "#".repeat(level)));
            }
            continue;
        }
        if block_type == 12 {
            let trimmed = text.trim();
            if !trimmed.is_empty() {
                lines.push(format!("- {trimmed}"));
            }
            continue;
        }
        if block_type == 13 {
            let trimmed = text.trim();
            if !trimmed.is_empty() {
                lines.push(format!("1. {trimmed}"));
            }
            continue;
        }
        if block_type == 14 {
            let lang = body
                .get("style")
                .and_then(Value::as_object)
                .and_then(|s| s.get("language"))
                .and_then(Value::as_str)
                .unwrap_or("");
            lines.push(format!("```{lang}\n{}\n```", text.trim_end()));
            continue;
        }
        if block_type == 15 {
            let trimmed = text.trim();
            if !trimmed.is_empty() {
                let quoted = trimmed
                    .lines()
                    .map(|l| format!("> {l}"))
                    .collect::<Vec<_>>()
                    .join("\n");
                lines.push(quoted);
            }
            continue;
        }
        if block_type == 17 {
            let done = body
                .get("style")
                .and_then(Value::as_object)
                .and_then(|s| s.get("done"))
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let trimmed = text.trim();
            if !trimmed.is_empty() {
                lines.push(format!("- [{}] {trimmed}", if done { "x" } else { " " }));
            }
            continue;
        }
        if block_type == 19 {
            let child_ids: Vec<&str> = block
                .get("children")
                .and_then(Value::as_array)
                .map(|arr| arr.iter().filter_map(Value::as_str).collect())
                .unwrap_or_default();
            let mut inner_lines = Vec::new();
            let trimmed = text.trim();
            if !trimmed.is_empty() {
                inner_lines.push(trimmed.to_string());
            }
            for cid in child_ids {
                rendered_ids.insert(cid.to_string());
                if let Some(cb) = by_id.get(cid).copied()
                    && let Some(c_body) = read_block_body(cb)
                {
                    let c_txt = render_docx_text_elements(c_body.get("elements"));
                    let ct = c_txt.trim();
                    if !ct.is_empty() {
                        inner_lines.push(ct.to_string());
                    }
                }
            }
            if !inner_lines.is_empty() {
                let quoted = inner_lines
                    .into_iter()
                    .map(|l| format!("> {l}"))
                    .collect::<Vec<_>>()
                    .join("\n");
                lines.push(quoted);
            }
            continue;
        }
        if !text.trim().is_empty() {
            lines.push(text.trim_end().to_string());
        }
    }

    let joined = lines.join("\n\n");
    collapse_blank_lines(joined.trim())
}

fn collapse_blank_lines(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut nl_run = 0usize;
    for ch in input.chars() {
        if ch == '\n' {
            nl_run += 1;
            if nl_run <= 2 {
                out.push('\n');
            }
        } else {
            nl_run = 0;
            out.push(ch);
        }
    }
    out
}

fn is_scope_denied_error(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("99991672")
        || lower.contains("99991679")
        || lower.contains("http 403")
        || lower.contains("forbidden")
        || lower.contains("no permission")
        || lower.contains("access denied")
}

fn doc_http_client() -> Result<Client, String> {
    Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(20))
        .build()
        .map_err(|e| format!("failed to build http client: {e}"))
}

async fn request_open_api(
    http: &Client,
    method: reqwest::Method,
    api_origin: &str,
    path_and_query: &str,
    access_token: &str,
    body: Option<Value>,
) -> Result<Value, String> {
    let url = format!("{}{}", api_origin.trim_end_matches('/'), path_and_query);
    let mut req = http
        .request(method, url)
        .header("Authorization", format!("Bearer {access_token}"));
    if let Some(json_body) = body {
        req = req.json(&json_body);
    }
    let resp = req
        .send()
        .await
        .map_err(|e| format!("open api request failed: {e}"))?;
    let status = resp.status();
    let payload: Value = resp
        .json()
        .await
        .unwrap_or_else(|_| Value::Object(Map::new()));
    let code = payload.get("code").and_then(Value::as_i64);
    let msg = payload
        .get("msg")
        .and_then(Value::as_str)
        .map(ToString::to_string);
    if !status.is_success() {
        let code_suffix = code
            .filter(|c| *c != 0)
            .map(|c| format!(" ({c})"))
            .unwrap_or_default();
        return Err(msg
            .map(|m| format!("{m}{code_suffix}"))
            .unwrap_or_else(|| format!("HTTP {}{code_suffix}", status.as_u16())));
    }
    if let Some(c) = code
        && c != 0
    {
        return Err(msg.unwrap_or_else(|| format!("飞书接口返回错误 ({c})")));
    }
    Ok(payload)
}

pub async fn fetch_feishu_doc_meta(
    api_origin: &str,
    access_token: &str,
    url: &str,
    doc_type_hint: Option<&str>,
    token_hint: Option<&str>,
) -> Result<FeishuDocMeta, String> {
    let links = extract_feishu_doc_links(&[url.to_string()]);
    let parsed_link = links.first();
    let doc_type = doc_type_hint
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| parsed_link.map(|l| l.doc_type.as_str()))
        .unwrap_or("docx")
        .to_string();
    let token = token_hint
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| parsed_link.map(|l| l.token.as_str()))
        .unwrap_or("")
        .to_string();
    let normalized_url = parsed_link
        .map(|l| l.url.clone())
        .filter(|u| !u.is_empty())
        .unwrap_or_else(|| url.to_string());
    let fallback_title = default_doc_label(&doc_type).to_string();
    if token.is_empty() {
        return Ok(FeishuDocMeta {
            doc_type,
            token,
            url: normalized_url,
            title: fallback_title,
            obj_token: None,
            obj_type: None,
            update_time: None,
            can_preview: false,
            missing_scope: None,
        });
    }

    let http = doc_http_client()?;
    if doc_type == "wiki" {
        let path = format!(
            "/open-apis/wiki/v2/spaces/get_node?token={}",
            urlencoding::encode(&token)
        );
        match request_open_api(&http, reqwest::Method::GET, api_origin, &path, access_token, None)
            .await
        {
            Ok(res) => {
                let node = res.get("data").and_then(|d| d.get("node"));
                let title = node
                    .and_then(|n| n.get("title"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToString::to_string)
                    .unwrap_or(fallback_title);
                let obj_type = node
                    .and_then(|n| n.get("obj_type"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToString::to_string);
                let obj_token = node
                    .and_then(|n| n.get("obj_token"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToString::to_string);
                let edit_sec = node
                    .and_then(|n| n.get("obj_edit_time"))
                    .and_then(|v| v.as_str().and_then(|s| s.parse::<i64>().ok()).or_else(|| v.as_i64()))
                    .unwrap_or(0);
                let can_preview = obj_type
                    .as_deref()
                    .map(|t| t == "docx" || t == "doc")
                    .unwrap_or(true);
                return Ok(FeishuDocMeta {
                    doc_type,
                    token,
                    url: normalized_url,
                    title,
                    obj_token,
                    obj_type,
                    update_time: if edit_sec > 0 { Some(edit_sec * 1000) } else { None },
                    can_preview,
                    missing_scope: None,
                });
            }
            Err(err) => {
                return Ok(meta_error_fallback(
                    doc_type,
                    token,
                    normalized_url,
                    fallback_title,
                    &err,
                ));
            }
        }
    }

    if doc_type == "docx" || doc_type == "doc" {
        let path = format!("/open-apis/docx/v1/documents/{}", urlencoding::encode(&token));
        match request_open_api(&http, reqwest::Method::GET, api_origin, &path, access_token, None)
            .await
        {
            Ok(res) => {
                let title = res
                    .get("data")
                    .and_then(|d| d.get("document"))
                    .and_then(|doc| doc.get("title"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToString::to_string)
                    .unwrap_or(fallback_title);
                return Ok(FeishuDocMeta {
                    doc_type: doc_type.clone(),
                    token: token.clone(),
                    url: normalized_url,
                    title,
                    obj_token: Some(token),
                    obj_type: Some(doc_type),
                    update_time: None,
                    can_preview: true,
                    missing_scope: None,
                });
            }
            Err(err) => {
                return Ok(meta_error_fallback(
                    doc_type,
                    token,
                    normalized_url,
                    fallback_title,
                    &err,
                ));
            }
        }
    }

    let drive_doc_type = if doc_type == "folder" {
        "folder"
    } else {
        doc_type.as_str()
    };
    let body = json!({
        "request_docs": [{ "doc_token": token, "doc_type": drive_doc_type }],
        "with_url": true,
    });
    match request_open_api(
        &http,
        reqwest::Method::POST,
        api_origin,
        "/open-apis/drive/v1/metas/batch_query",
        access_token,
        Some(body),
    )
    .await
    {
        Ok(res) => {
            let first = res
                .get("data")
                .and_then(|d| d.get("metas"))
                .and_then(Value::as_array)
                .and_then(|arr| arr.first());
            let title = first
                .and_then(|m| m.get("title"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
                .unwrap_or(fallback_title);
            let resolved_url = first
                .and_then(|m| m.get("url"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
                .unwrap_or(normalized_url);
            let mod_sec = first
                .and_then(|m| m.get("latest_modify_time"))
                .and_then(|v| v.as_str().and_then(|s| s.parse::<i64>().ok()).or_else(|| v.as_i64()))
                .unwrap_or(0);
            Ok(FeishuDocMeta {
                doc_type,
                token,
                url: resolved_url,
                title,
                obj_token: None,
                obj_type: None,
                update_time: if mod_sec > 0 { Some(mod_sec * 1000) } else { None },
                can_preview: false,
                missing_scope: None,
            })
        }
        Err(err) => Ok(meta_error_fallback(
            doc_type,
            token,
            normalized_url,
            fallback_title,
            &err,
        )),
    }
}

fn meta_error_fallback(
    doc_type: String,
    token: String,
    url: String,
    fallback_title: String,
    err: &str,
) -> FeishuDocMeta {
    if is_scope_denied_error(err) {
        FeishuDocMeta {
            doc_type,
            token,
            url,
            title: fallback_title,
            obj_token: None,
            obj_type: None,
            update_time: None,
            can_preview: false,
            missing_scope: Some(true),
        }
    } else {
        let can_preview = doc_type == "docx" || doc_type == "doc" || doc_type == "wiki";
        FeishuDocMeta {
            doc_type,
            token,
            url,
            title: fallback_title,
            obj_token: None,
            obj_type: None,
            update_time: None,
            can_preview,
            missing_scope: None,
        }
    }
}

pub async fn fetch_feishu_doc_content(
    api_origin: &str,
    access_token: &str,
    url: &str,
    doc_type_hint: Option<&str>,
    token_hint: Option<&str>,
) -> Result<FeishuDocContent, String> {
    let meta = fetch_feishu_doc_meta(api_origin, access_token, url, doc_type_hint, token_hint).await?;
    fetch_docx_content_for_meta(api_origin, access_token, meta).await
}

fn now_ms_i64() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

const DOC_META_CACHE_TTL_MS: i64 = 10 * 60 * 1000;

#[derive(Deserialize)]
struct CachedDocMetaEntry {
    #[serde(rename = "cachedAt")]
    cached_at: i64,
    meta: FeishuDocMeta,
}

fn fallback_doc_meta(
    doc_type: String,
    token: String,
    url: String,
    can_preview: bool,
) -> FeishuDocMeta {
    let title = default_doc_label(&doc_type).to_string();
    FeishuDocMeta {
        doc_type,
        token,
        url,
        title,
        obj_token: None,
        obj_type: None,
        update_time: None,
        can_preview,
        missing_scope: None,
    }
}

pub async fn get_feishu_doc_meta_cached(
    cache: &LarkCacheService,
    payload: &Value,
) -> Result<FeishuDocMeta, String> {
    let db_path = payload
        .get("dbPath")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "missing string 'dbPath'".to_string())?;
    let url = payload
        .get("url")
        .and_then(Value::as_str)
        .ok_or_else(|| "missing string 'url'".to_string())?;
    let doc_type_hint = payload.get("docType").and_then(Value::as_str);
    let token_hint = payload.get("token").and_then(Value::as_str);

    let links = extract_feishu_doc_links(&[url.to_string()]);
    let parsed_link = links.first();
    let doc_type = doc_type_hint
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| parsed_link.map(|l| l.doc_type.as_str()))
        .unwrap_or("docx")
        .to_string();
    let token = token_hint
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| parsed_link.map(|l| l.token.as_str()))
        .unwrap_or("")
        .to_string();
    let normalized_url = parsed_link
        .map(|l| l.url.clone())
        .filter(|u| !u.is_empty())
        .unwrap_or_else(|| url.to_string());
    if token.is_empty() {
        return Ok(fallback_doc_meta(doc_type, token, normalized_url, false));
    }

    let cache_key = format!("doc_meta:{doc_type}:{token}");
    if let Ok(Some(raw)) = cache.get_meta_value(db_path, &cache_key)
        && let Ok(entry) = serde_json::from_str::<CachedDocMetaEntry>(&raw)
        && now_ms_i64() - entry.cached_at < DOC_META_CACHE_TTL_MS
        && entry.meta.missing_scope != Some(true)
    {
        return Ok(entry.meta);
    }

    let api_origin = payload
        .get("apiOrigin")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let access_token = payload
        .get("accessToken")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());

    if let (Some(origin), Some(tok)) = (api_origin, access_token)
        && let Ok(meta) = fetch_feishu_doc_meta(
            origin,
            tok,
            &normalized_url,
            Some(&doc_type),
            Some(&token),
        )
        .await
    {
        if meta.missing_scope != Some(true)
            && let Ok(encoded) = serde_json::to_string(&json!({
                "cachedAt": now_ms_i64(),
                "meta": &meta,
            }))
        {
            let _ = cache.set_meta_value(db_path, &cache_key, &encoded);
        }
        return Ok(meta);
    }

    let can_preview = matches!(doc_type.as_str(), "docx" | "doc" | "wiki");
    Ok(fallback_doc_meta(
        doc_type,
        token,
        normalized_url,
        can_preview,
    ))
}

pub async fn read_feishu_doc_cached(
    cache: &LarkCacheService,
    payload: &Value,
) -> Result<FeishuDocContent, String> {
    let meta = get_feishu_doc_meta_cached(cache, payload).await?;
    if meta.missing_scope.unwrap_or(false) {
        return Ok(FeishuDocContent {
            doc_type: meta.doc_type,
            token: meta.token,
            url: meta.url,
            title: meta.title,
            markdown: String::new(),
            raw_text: String::new(),
            block_count: None,
            missing_scope: Some(true),
            error: Some("当前飞书授权缺少文档只读权限（docx:document:readonly / wiki:wiki:readonly），请在账号设置中重新授权或在飞书中打开。".to_string()),
        });
    }

    let target_type = meta
        .obj_type
        .as_deref()
        .filter(|s| !s.is_empty())
        .unwrap_or(&meta.doc_type);
    let target_token = meta
        .obj_token
        .as_deref()
        .filter(|s| !s.is_empty())
        .unwrap_or(&meta.token);
    if target_token.is_empty() || (target_type != "docx" && target_type != "doc") {
        let label = default_doc_label(&meta.doc_type);
        return Ok(FeishuDocContent {
            doc_type: meta.doc_type,
            token: meta.token,
            url: meta.url,
            title: meta.title,
            markdown: format!("此类型为 **{label}**，暂不支持应用内渲染全文，请点击「在飞书中打开」查看。"),
            raw_text: String::new(),
            block_count: None,
            missing_scope: None,
            error: None,
        });
    }

    let Some(api_origin) = payload
        .get("apiOrigin")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return Ok(FeishuDocContent {
            doc_type: meta.doc_type,
            token: meta.token,
            url: meta.url,
            title: meta.title,
            markdown: String::new(),
            raw_text: String::new(),
            block_count: None,
            missing_scope: None,
            error: Some("missing apiOrigin or accessToken".to_string()),
        });
    };
    let Some(access_token) = payload
        .get("accessToken")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return Ok(FeishuDocContent {
            doc_type: meta.doc_type,
            token: meta.token,
            url: meta.url,
            title: meta.title,
            markdown: String::new(),
            raw_text: String::new(),
            block_count: None,
            missing_scope: None,
            error: Some("missing apiOrigin or accessToken".to_string()),
        });
    };

    match fetch_docx_content_for_meta(api_origin, access_token, meta.clone()).await {
        Ok(content) => Ok(content),
        Err(err) => Ok(FeishuDocContent {
            doc_type: meta.doc_type,
            token: meta.token,
            url: meta.url,
            title: meta.title,
            markdown: String::new(),
            raw_text: String::new(),
            block_count: None,
            missing_scope: None,
            error: Some(err),
        }),
    }
}

async fn fetch_docx_content_for_meta(
    api_origin: &str,
    access_token: &str,
    meta: FeishuDocMeta,
) -> Result<FeishuDocContent, String> {
    if meta.missing_scope.unwrap_or(false) {
        return Ok(FeishuDocContent {
            doc_type: meta.doc_type,
            token: meta.token,
            url: meta.url,
            title: meta.title,
            markdown: String::new(),
            raw_text: String::new(),
            block_count: None,
            missing_scope: Some(true),
            error: Some("当前飞书授权缺少文档只读权限（docx:document:readonly / wiki:wiki:readonly），请在账号设置中重新授权或在飞书中打开。".to_string()),
        });
    }

    let target_type = meta.obj_type.as_deref().unwrap_or(&meta.doc_type);
    let target_token = meta.obj_token.as_deref().unwrap_or(&meta.token);
    if target_token.is_empty() || (target_type != "docx" && target_type != "doc") {
        let label = default_doc_label(&meta.doc_type);
        return Ok(FeishuDocContent {
            doc_type: meta.doc_type,
            token: meta.token,
            url: meta.url,
            title: meta.title,
            markdown: format!("此类型为 **{label}**，暂不支持应用内渲染全文，请点击「在飞书中打开」查看。"),
            raw_text: String::new(),
            block_count: None,
            missing_scope: None,
            error: None,
        });
    }

    let http = doc_http_client()?;
    let mut blocks = Vec::new();
    let mut page_token: Option<String> = None;
    for _page in 0..4 {
        let mut query = format!(
            "/open-apis/docx/v1/documents/{}/blocks?page_size=500",
            urlencoding::encode(target_token)
        );
        if let Some(pt) = page_token.as_deref() {
            query.push_str("&page_token=");
            query.push_str(&urlencoding::encode(pt));
        }
        match request_open_api(&http, reqwest::Method::GET, api_origin, &query, access_token, None)
            .await
        {
            Ok(res) => {
                if let Some(items) = res
                    .get("data")
                    .and_then(|d| d.get("items"))
                    .and_then(Value::as_array)
                {
                    blocks.extend(items.iter().cloned());
                }
                let has_more = res
                    .get("data")
                    .and_then(|d| d.get("has_more"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let next_pt = res
                    .get("data")
                    .and_then(|d| d.get("page_token"))
                    .and_then(Value::as_str)
                    .map(ToString::to_string)
                    .filter(|s| !s.is_empty());
                if !has_more || next_pt.is_none() {
                    break;
                }
                page_token = next_pt;
            }
            Err(err) => {
                if is_scope_denied_error(&err) {
                    return Ok(FeishuDocContent {
                        doc_type: meta.doc_type,
                        token: meta.token,
                        url: meta.url,
                        title: meta.title,
                        markdown: String::new(),
                        raw_text: String::new(),
                        block_count: None,
                        missing_scope: Some(true),
                        error: Some("当前飞书授权缺少文档只读权限，请在账号设置中重新授权或在飞书中打开。".to_string()),
                    });
                }
                return Ok(FeishuDocContent {
                    doc_type: meta.doc_type,
                    token: meta.token,
                    url: meta.url,
                    title: meta.title,
                    markdown: String::new(),
                    raw_text: String::new(),
                    block_count: None,
                    missing_scope: None,
                    error: Some(err),
                });
            }
        }
    }

    let raw_path = format!(
        "/open-apis/docx/v1/documents/{}/raw_content",
        urlencoding::encode(target_token)
    );
    let raw_text = request_open_api(
        &http,
        reqwest::Method::GET,
        api_origin,
        &raw_path,
        access_token,
        None,
    )
    .await
    .ok()
    .and_then(|v| {
        v.get("data")
            .and_then(|d| d.get("content"))
            .and_then(Value::as_str)
            .map(|s| s.trim().to_string())
    })
    .unwrap_or_default();

    let converted = convert_docx_blocks_to_markdown(&blocks);
    let markdown = if converted.is_empty() {
        raw_text.clone()
    } else {
        converted
    };
    let final_raw = if raw_text.is_empty() {
        markdown.clone()
    } else {
        raw_text
    };

    Ok(FeishuDocContent {
        doc_type: meta.doc_type,
        token: meta.token,
        url: meta.url,
        title: meta.title,
        markdown,
        raw_text: final_raw,
        block_count: Some(blocks.len()),
        missing_scope: None,
        error: None,
    })
}
