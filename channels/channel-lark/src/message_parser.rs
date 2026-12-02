use crate::cache_ops::clean_lark_html_text;
use crate::docx::extract_feishu_doc_links;
use crate::reactions::reactions_equal;
use regex::{Captures, Regex};
use serde_json::{Map, Value, json};
use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn as_obj(value: &Value) -> Option<&Map<String, Value>> {
    value.as_object()
}

fn card_md_image_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(!\[[^\]]*\]\()([^)\s]+)(\))").expect("valid card md image regex")
    })
}

fn whitespace_trim_edges_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"^(\s*)([\s\S]*?)(\s*)$").expect("valid wrapStyledText regex")
    })
}

fn triple_nl_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"\n{3,}").expect("valid triple nl regex"))
}

fn collapse_whitespace(raw: &str) -> String {
    raw.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn parse_optional_number(raw: Option<&Value>) -> Option<f64> {
    let val = raw?;
    if let Some(n) = val.as_f64()
        && n.is_finite()
    {
        return Some(n);
    }
    if let Some(s) = val.as_str().map(str::trim).filter(|s| !s.is_empty())
        && let Ok(n) = s.parse::<f64>()
        && n.is_finite()
    {
        return Some(n);
    }
    None
}

fn parse_optional_int(raw: Option<&Value>) -> Option<i64> {
    parse_optional_number(raw).map(|n| n as i64)
}

pub(crate) fn parse_lark_timestamp_ms_val(raw: Option<&Value>) -> Option<i64> {
    let n = parse_optional_number(raw)?;
    if n <= 0.0 {
        return None;
    }
    Some(if n > 10_000_000_000.0 {
        n as i64
    } else {
        (n * 1000.0) as i64
    })
}

pub(crate) fn parse_timestamp_ms(raw: Option<&str>) -> i64 {
    let num = raw
        .unwrap_or("")
        .trim()
        .parse::<f64>()
        .ok()
        .filter(|n| n.is_finite() && *n > 0.0);
    match num {
        Some(n) if n > 10_000_000_000.0 => n as i64,
        Some(n) => (n * 1000.0) as i64,
        None => now_ms(),
    }
}

pub(crate) fn replace_mentions(text: &str, mentions: Option<&[Value]>) -> String {
    let Some(list) = mentions else {
        return text.to_string();
    };
    if list.is_empty() {
        return text.to_string();
    }
    let mut next = text.to_string();
    for m in list {
        if let Some(key) = m.get("key").and_then(Value::as_str).filter(|s| !s.is_empty())
            && let Some(name) = m.get("name").and_then(Value::as_str).filter(|s| !s.is_empty())
        {
            next = next.replace(key, &format!("@{name}"));
        }
    }
    next
}

pub(crate) fn pick_raw_sender_name(sender: Option<&Value>) -> Option<String> {
    let s = sender?.as_object()?;
    for ptr in [
        "/sender_i18n_names/zh_cn",
        "/sender_i18n_names/en_us",
        "/sender_name",
        "/name",
    ] {
        if let Some(val) = Value::Object(s.clone())
            .pointer(ptr)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
        {
            return Some(val.to_string());
        }
    }
    None
}

pub(crate) struct ParsedPost {
    pub text: String,
    pub post: Value,
    pub attachments: Vec<Value>,
    pub urls: Vec<String>,
}

pub(crate) fn parse_lark_post_node(node: &Value) -> Option<ParsedPost> {
    let record = as_obj(node)?;
    let content = record.get("content")?.as_array()?;
    let title = record
        .get("title")
        .and_then(Value::as_str)
        .map(|s| clean_lark_html_text(s).trim().to_string())
        .unwrap_or_default();

    let mut lines: Vec<String> = Vec::new();
    if !title.is_empty() {
        lines.push(title.clone());
    }

    let mut paragraphs: Vec<Value> = Vec::new();
    let mut attachments: Vec<Value> = Vec::new();
    let mut urls: Vec<String> = Vec::new();
    let mut seen_keys: HashSet<String> = HashSet::new();

    for row in content {
        let Some(row_arr) = row.as_array() else {
            continue;
        };
        let mut parts: Vec<String> = Vec::new();
        let mut row_elements: Vec<Value> = Vec::new();
        for item in row_arr {
            let Some(elem) = as_obj(item) else {
                continue;
            };
            let tag = elem.get("tag").and_then(Value::as_str).unwrap_or("");
            let style: Option<Vec<Value>> = elem.get("style").and_then(Value::as_array).map(|arr| {
                arr.iter()
                    .filter_map(|s| s.as_str().map(|v| Value::String(v.to_string())))
                    .collect()
            });
            match tag {
                "text" => {
                    let txt = elem.get("text").and_then(Value::as_str).unwrap_or("");
                    if !txt.is_empty() {
                        parts.push(txt.to_string());
                        let mut out = Map::new();
                        out.insert("tag".to_string(), json!("text"));
                        out.insert("text".to_string(), json!(txt));
                        if let Some(ref st) = style
                            && !st.is_empty()
                        {
                            out.insert("style".to_string(), Value::Array(st.clone()));
                        }
                        if let Some(un) = elem.get("unescape").and_then(Value::as_bool) {
                            out.insert("unescape".to_string(), json!(un));
                        }
                        row_elements.push(Value::Object(out));
                    }
                }
                "a" => {
                    let txt = elem.get("text").and_then(Value::as_str).unwrap_or("");
                    let href = elem
                        .get("href")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .unwrap_or("");
                    let label = if !txt.is_empty() { txt } else { href };
                    if !label.is_empty() {
                        parts.push(label.to_string());
                    }
                    if !href.is_empty() {
                        urls.push(href.to_string());
                    }
                    if !label.is_empty() || !href.is_empty() {
                        let mut out = Map::new();
                        out.insert("tag".to_string(), json!("a"));
                        out.insert("text".to_string(), json!(label));
                        out.insert("href".to_string(), json!(href));
                        if let Some(ref st) = style
                            && !st.is_empty()
                        {
                            out.insert("style".to_string(), Value::Array(st.clone()));
                        }
                        row_elements.push(Value::Object(out));
                    }
                }
                "at" => {
                    let user_id = elem.get("user_id").and_then(Value::as_str);
                    let raw_name = elem
                        .get("user_name")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .unwrap_or("");
                    let name = if user_id == Some("all")
                        && (raw_name.is_empty() || raw_name.eq_ignore_ascii_case("all"))
                    {
                        "所有人"
                    } else if !raw_name.is_empty() {
                        raw_name
                    } else {
                        user_id.unwrap_or("")
                    };
                    if !name.is_empty() {
                        parts.push(format!("@{name}"));
                        let mut out = Map::new();
                        out.insert("tag".to_string(), json!("at"));
                        if let Some(uid) = user_id.filter(|s| !s.is_empty()) {
                            out.insert("userId".to_string(), json!(uid));
                        }
                        out.insert("userName".to_string(), json!(name));
                        if let Some(ref st) = style
                            && !st.is_empty()
                        {
                            out.insert("style".to_string(), Value::Array(st.clone()));
                        }
                        row_elements.push(Value::Object(out));
                    }
                }
                "img" => {
                    let image_key = elem
                        .get("image_key")
                        .and_then(Value::as_str)
                        .or_else(|| elem.get("img_key").and_then(Value::as_str))
                        .map(str::trim)
                        .unwrap_or("");
                    let width = elem.get("width").and_then(Value::as_i64);
                    let height = elem.get("height").and_then(Value::as_i64);
                    parts.push("[图片]".to_string());
                    if !image_key.is_empty() {
                        let mut out = Map::new();
                        out.insert("tag".to_string(), json!("img"));
                        out.insert("imageKey".to_string(), json!(image_key));
                        if let Some(w) = width {
                            out.insert("width".to_string(), json!(w));
                        }
                        if let Some(h) = height {
                            out.insert("height".to_string(), json!(h));
                        }
                        row_elements.push(Value::Object(out));

                        let seen_key = format!("image:{image_key}");
                        if seen_keys.insert(seen_key) {
                            let mut att = Map::new();
                            att.insert("kind".to_string(), json!("image"));
                            att.insert("name".to_string(), json!("image.png"));
                            att.insert("fileKey".to_string(), json!(image_key));
                            if let Some(w) = width {
                                att.insert("width".to_string(), json!(w));
                            }
                            if let Some(h) = height {
                                att.insert("height".to_string(), json!(h));
                            }
                            attachments.push(Value::Object(att));
                        }
                    }
                }
                "media" => {
                    let file_key = elem
                        .get("file_key")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .unwrap_or("");
                    let image_key = elem
                        .get("image_key")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty());
                    let file_name = elem
                        .get("file_name")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty());
                    let duration_ms = elem.get("duration").and_then(Value::as_i64);
                    parts.push("[媒体]".to_string());
                    if !file_key.is_empty() {
                        let mut out = Map::new();
                        out.insert("tag".to_string(), json!("media"));
                        out.insert("fileKey".to_string(), json!(file_key));
                        if let Some(ik) = image_key {
                            out.insert("imageKey".to_string(), json!(ik));
                        }
                        if let Some(fnm) = file_name {
                            out.insert("fileName".to_string(), json!(fnm));
                        }
                        if let Some(dur) = duration_ms {
                            out.insert("durationMs".to_string(), json!(dur));
                        }
                        row_elements.push(Value::Object(out));

                        let seen_key = format!("video:{file_key}");
                        if seen_keys.insert(seen_key) {
                            let mut att = Map::new();
                            att.insert("kind".to_string(), json!("video"));
                            att.insert("name".to_string(), json!(file_name.unwrap_or("video.mp4")));
                            att.insert("fileKey".to_string(), json!(file_key));
                            if let Some(ik) = image_key {
                                att.insert("coverKey".to_string(), json!(ik));
                            }
                            if let Some(dur) = duration_ms {
                                att.insert("durationMs".to_string(), json!(dur));
                            }
                            attachments.push(Value::Object(att));
                        }
                    }
                }
                "md" => {
                    let md_text = elem.get("text").and_then(Value::as_str).unwrap_or("");
                    if !md_text.is_empty() {
                        parts.push(md_text.to_string());
                        urls.push(md_text.to_string());
                        row_elements.push(json!({ "tag": "md", "text": md_text }));
                    }
                }
                "code_block" => {
                    let language = elem.get("language").and_then(Value::as_str);
                    let code_text = elem.get("text").and_then(Value::as_str).unwrap_or("");
                    if !code_text.is_empty() {
                        parts.push(format!(
                            "```{}\n{}\n```",
                            language.unwrap_or(""),
                            code_text
                        ));
                        let mut out = Map::new();
                        out.insert("tag".to_string(), json!("code_block"));
                        if let Some(lang) = language.filter(|s| !s.is_empty()) {
                            out.insert("language".to_string(), json!(lang));
                        }
                        out.insert("text".to_string(), json!(code_text));
                        row_elements.push(Value::Object(out));
                    }
                }
                "emotion" => {
                    let emoji_type = elem
                        .get("emoji_type")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .unwrap_or("");
                    if !emoji_type.is_empty() {
                        parts.push(format!("[{emoji_type}]"));
                        row_elements.push(json!({ "tag": "emotion", "emojiType": emoji_type }));
                    }
                }
                "hr" => {
                    parts.push("---".to_string());
                    row_elements.push(json!({ "tag": "hr" }));
                }
                _ => {}
            }
        }
        if !parts.is_empty() {
            lines.push(parts.concat());
        }
        if !row_elements.is_empty() {
            paragraphs.push(Value::Array(row_elements));
        }
    }

    let text = lines.join("\n").trim().to_string();
    if text.is_empty() && paragraphs.is_empty() {
        return None;
    }
    let mut post_obj = Map::new();
    if !title.is_empty() {
        post_obj.insert("title".to_string(), json!(title));
    }
    post_obj.insert("paragraphs".to_string(), Value::Array(paragraphs));

    Some(ParsedPost {
        text: if text.is_empty() {
            "[富文本消息]".to_string()
        } else {
            text
        },
        post: Value::Object(post_obj),
        attachments,
        urls,
    })
}

fn format_card_datetime(prop: &Map<String, Value>) -> String {
    if let Some(fb) = prop
        .get("fallbackText")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return fb.to_string();
    }
    if let Some(fb_std) = prop
        .get("fallback_text")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return fb_std.to_string();
    }
    let ms_val = prop.get("milliseconds").or_else(|| prop.get("timestamp"));
    if let Some(ms) = parse_optional_number(ms_val)
        && ms > 0.0
    {
        let normalized_ms = if ms < 1e12 { ms * 1000.0 } else { ms };
        return (normalized_ms as i64).to_string();
    }
    String::new()
}

fn pick_direct_card_url(node: Option<&Map<String, Value>>) -> Option<String> {
    let rec = node?;
    for key in [
        "pc_url",
        "pcURL",
        "url",
        "href",
        "default_url",
        "android_url",
        "androidURL",
        "ios_url",
        "iosURL",
    ] {
        if let Some(s) = rec
            .get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
        {
            return Some(s.to_string());
        }
    }
    None
}

fn read_card_url(node: &Map<String, Value>) -> Option<String> {
    if let Some(direct) = pick_direct_card_url(Some(node)) {
        return Some(direct);
    }
    if let Some(multi) = node.get("multi_url").and_then(Value::as_object)
        && let Some(u) = pick_direct_card_url(Some(multi))
    {
        return Some(u);
    }
    if let Some(actions) = node.get("actions").and_then(Value::as_array) {
        for entry in actions {
            let Some(rec) = entry.as_object() else {
                continue;
            };
            if let Some(u) = pick_direct_card_url(rec.get("action").and_then(Value::as_object))
                .or_else(|| pick_direct_card_url(Some(rec)))
            {
                return Some(u);
            }
        }
    }
    if let Some(behaviors) = node.get("behaviors").and_then(Value::as_array) {
        for entry in behaviors {
            let Some(rec) = entry.as_object() else {
                continue;
            };
            if let Some(u) = pick_direct_card_url(rec.get("action").and_then(Value::as_object))
                .or_else(|| pick_direct_card_url(Some(rec)))
            {
                return Some(u);
            }
        }
    }
    None
}

fn wrap_styled_text(raw: &str, text_style: Option<&Value>) -> String {
    if raw.trim().is_empty() {
        return raw.to_string();
    }
    let Some(attrs) = text_style
        .and_then(Value::as_object)
        .and_then(|s| s.get("attributes"))
        .and_then(Value::as_array)
    else {
        return raw.to_string();
    };
    let Some(caps) = whitespace_trim_edges_regex().captures(raw) else {
        return raw.to_string();
    };
    let lead = caps.get(1).map(|m| m.as_str()).unwrap_or("");
    let core = caps.get(2).map(|m| m.as_str()).unwrap_or("");
    let trail = caps.get(3).map(|m| m.as_str()).unwrap_or("");
    if core.is_empty() {
        return raw.to_string();
    }
    let has_attr = |name: &str| attrs.iter().any(|v| v.as_str() == Some(name));
    if has_attr("bold") && !core.contains("**") && !core.contains('\n') {
        format!("{lead}**{core}**{trail}")
    } else if has_attr("italic") && !core.contains('*') && !core.contains('\n') {
        format!("{lead}*{core}*{trail}")
    } else if has_attr("strikethrough") && !core.contains("~~") && !core.contains('\n') {
        format!("{lead}~~{core}~~{trail}")
    } else {
        raw.to_string()
    }
}

pub(crate) struct ParsedCard {
    pub text: String,
    pub card: Value,
    pub attachments: Vec<Value>,
}

struct CardCtx {
    attachments: Vec<Value>,
    seen_images: HashSet<String>,
    attachment_image_by_id: HashMap<String, String>,
    notes: Vec<String>,
    actions: Vec<Value>,
}

impl CardCtx {
    fn add_image_key(&mut self, key_val: Option<&Value>) {
        let Some(k) = key_val.and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty()) else {
            return;
        };
        if self.seen_images.insert(k.to_string()) {
            self.attachments.push(json!({
                "kind": "image",
                "name": "image.png",
                "fileKey": k,
            }));
        }
    }

    fn resolve_card_image_key(&self, raw_ref: Option<&Value>) -> Option<String> {
        let trimmed = raw_ref
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())?;
        Some(
            self.attachment_image_by_id
                .get(trimmed)
                .cloned()
                .unwrap_or_else(|| trimmed.to_string()),
        )
    }

    fn rewrite_card_markdown_image_ids(&self, input: &str) -> String {
        if self.attachment_image_by_id.is_empty() || !input.contains("![") {
            return input.to_string();
        }
        card_md_image_regex()
            .replace_all(input, |caps: &Captures<'_>| {
                let prefix = caps.get(1).map(|m| m.as_str()).unwrap_or("");
                let r = caps.get(2).map(|m| m.as_str()).unwrap_or("");
                let suffix = caps.get(3).map(|m| m.as_str()).unwrap_or("");
                if let Some(mapped) = self.attachment_image_by_id.get(r.trim()) {
                    format!("{prefix}{mapped}{suffix}")
                } else {
                    caps.get(0).map(|m| m.as_str()).unwrap_or("").to_string()
                }
            })
            .into_owned()
    }

    fn render_inline_or_block(&mut self, node: &Value, depth: usize, inline_only: bool) -> String {
        if depth > 16 || node.is_null() {
            return String::new();
        }
        if let Some(s) = node.as_str() {
            return clean_lark_html_text(s);
        }
        if let Some(arr) = node.as_array() {
            let parts: Vec<String> = arr
                .iter()
                .map(|item| self.render_inline_or_block(item, depth + 1, inline_only))
                .collect();
            return parts.join(if inline_only { "" } else { "\n" });
        }
        let Some(rec) = node.as_object() else {
            return String::new();
        };
        let tag = rec.get("tag").and_then(Value::as_str).unwrap_or("");
        let prop = rec.get("property").and_then(Value::as_object).unwrap_or(rec);

        match tag {
            "br" => return "\n".to_string(),
            "hr" => return "\n---\n".to_string(),
            "standard_icon" | "custom_icon" | "overflow" => return String::new(),
            "code_span" => {
                let code = prop.get("content").and_then(Value::as_str).unwrap_or("");
                return if code.is_empty() {
                    String::new()
                } else {
                    format!("`{code}`")
                };
            }
            "code_block" | "code" => {
                let lang = prop.get("language").and_then(Value::as_str).unwrap_or("");
                let raw_code = prop
                    .get("content")
                    .and_then(Value::as_str)
                    .map(ToString::to_string)
                    .or_else(|| prop.get("code").and_then(Value::as_str).map(ToString::to_string))
                    .unwrap_or_else(|| {
                        prop.get("elements")
                            .map(|els| self.render_inline_or_block(els, depth + 1, true))
                            .unwrap_or_default()
                    });
                return if raw_code.is_empty() {
                    String::new()
                } else {
                    format!("\n```{lang}\n{}\n```\n", raw_code.trim_end())
                };
            }
            "local_datetime" => return format_card_datetime(prop),
            "at" => {
                let name = prop
                    .get("user_name")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .or_else(|| prop.get("userName").and_then(Value::as_str).filter(|s| !s.is_empty()))
                    .or_else(|| prop.get("user_id").and_then(Value::as_str).filter(|s| !s.is_empty()))
                    .unwrap_or("");
                return if name.is_empty() {
                    String::new()
                } else {
                    format!("@{name}")
                };
            }
            "img" | "image" => {
                let key_raw = prop
                    .get("img_key")
                    .or_else(|| prop.get("image_key"))
                    .or_else(|| prop.get("imageID"))
                    .or_else(|| prop.get("image_id"));
                if let Some(resolved) = self.resolve_card_image_key(key_raw) {
                    self.add_image_key(Some(&Value::String(resolved)));
                    return String::new();
                }
                return if inline_only {
                    String::new()
                } else {
                    "[图片]".to_string()
                };
            }
            "img_combination" => {
                let img_list = prop
                    .get("img_list")
                    .and_then(Value::as_array)
                    .or_else(|| prop.get("imgList").and_then(Value::as_array));
                if let Some(list) = img_list {
                    for item in list {
                        let Some(img_rec) = item.as_object() else {
                            continue;
                        };
                        let img_prop = img_rec
                            .get("property")
                            .and_then(Value::as_object)
                            .unwrap_or(img_rec);
                        let key_raw = img_prop
                            .get("img_key")
                            .or_else(|| img_prop.get("image_key"))
                            .or_else(|| img_prop.get("imageID"))
                            .or_else(|| img_prop.get("image_id"));
                        if let Some(resolved) = self.resolve_card_image_key(key_raw) {
                            self.add_image_key(Some(&Value::String(resolved)));
                        }
                    }
                }
                return String::new();
            }
            "a" | "link" => {
                let url = read_card_url(prop);
                let label = prop
                    .get("text")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(ToString::to_string)
                    .or_else(|| {
                        prop.get("content")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                            .map(ToString::to_string)
                    })
                    .unwrap_or_else(|| {
                        prop.get("elements")
                            .map(|e| self.render_inline_or_block(e, depth + 1, true))
                            .unwrap_or_default()
                    });
                let clean_label = clean_lark_html_text(&label).trim().to_string();
                if let Some(ref u) = url
                    && !clean_label.is_empty()
                    && clean_label != *u
                {
                    return format!("[{clean_label}]({u})");
                }
                return if !clean_label.is_empty() {
                    clean_label
                } else {
                    url.unwrap_or_default()
                };
            }
            "list" => {
                let Some(items) = prop.get("items").and_then(Value::as_array) else {
                    return String::new();
                };
                let mut lines: Vec<String> = Vec::new();
                let mut ol_idx = 0usize;
                for item in items {
                    let Some(item_rec) = item.as_object() else {
                        continue;
                    };
                    let item_prop = item_rec
                        .get("property")
                        .and_then(Value::as_object)
                        .unwrap_or(item_rec);
                    let level = item_prop
                        .get("level")
                        .and_then(Value::as_i64)
                        .unwrap_or(0)
                        .clamp(0, 4) as usize;
                    let is_ordered = item_prop.get("type").and_then(Value::as_str) == Some("ol");
                    if is_ordered {
                        ol_idx += 1;
                    } else {
                        ol_idx = 0;
                    }
                    let bullet = if is_ordered {
                        format!("{ol_idx}. ")
                    } else {
                        "• ".to_string()
                    };
                    let content_val = item_prop
                        .get("elements")
                        .or_else(|| item_prop.get("content"))
                        .or_else(|| item_rec.get("content"))
                        .unwrap_or(&Value::Null);
                    let item_text = self
                        .render_inline_or_block(content_val, depth + 1, true)
                        .trim()
                        .to_string();
                    if !item_text.is_empty() {
                        lines.push(format!("{}{bullet}{item_text}", "  ".repeat(level)));
                    }
                }
                return if lines.is_empty() {
                    String::new()
                } else {
                    format!("\n{}\n", lines.join("\n"))
                };
            }
            "button" => {
                let text_node = prop
                    .get("text")
                    .or_else(|| prop.get("content"))
                    .or_else(|| prop.get("elements"))
                    .unwrap_or(&Value::Null);
                let label = self
                    .render_inline_or_block(text_node, depth + 1, true)
                    .trim()
                    .to_string();
                let url = read_card_url(prop);
                let raw_type = prop
                    .get("type")
                    .and_then(Value::as_str)
                    .map(|s| s.trim().to_ascii_lowercase())
                    .unwrap_or_default();
                let style = if raw_type.contains("danger") {
                    "danger"
                } else if raw_type.contains("primary") {
                    "primary"
                } else {
                    "default"
                };
                let prop_actions = prop
                    .get("actions")
                    .and_then(Value::as_array)
                    .map(Vec::as_slice)
                    .unwrap_or(&[]);
                let prop_behaviors = prop
                    .get("behaviors")
                    .and_then(Value::as_array)
                    .map(Vec::as_slice)
                    .unwrap_or(&[]);
                let is_callback = url.is_none()
                    && (prop_actions.iter().any(|entry| {
                        entry
                            .as_object()
                            .and_then(|r| r.get("type"))
                            .and_then(Value::as_str)
                            .is_some_and(|t| t == "action_request" || t == "callback")
                    }) || prop_behaviors.iter().any(|entry| {
                        entry
                            .as_object()
                            .and_then(|r| r.get("type"))
                            .and_then(Value::as_str)
                            == Some("callback")
                    }) || prop.contains_key("value"));
                if !label.is_empty() && !inline_only {
                    let mut act = Map::new();
                    act.insert("label".to_string(), json!(label));
                    if let Some(ref u) = url {
                        act.insert("url".to_string(), json!(u));
                    }
                    if style != "default" {
                        act.insert("style".to_string(), json!(style));
                    }
                    if is_callback {
                        act.insert("isCallback".to_string(), json!(true));
                    }
                    self.actions.push(Value::Object(act));
                }
                return if inline_only { label } else { String::new() };
            }
            "action" => {
                if let Some(act_list) = prop.get("actions").and_then(Value::as_array) {
                    for act in act_list {
                        let _ = self.render_inline_or_block(act, depth + 1, false);
                    }
                }
                return String::new();
            }
            "note" => {
                let mut note_parts = Vec::new();
                if let Some(els) = prop.get("elements").and_then(Value::as_array) {
                    for el in els {
                        let part = self
                            .render_inline_or_block(el, depth + 1, true)
                            .trim()
                            .to_string();
                        if !part.is_empty() {
                            note_parts.push(part);
                        }
                    }
                }
                let note_text = note_parts.join(" ");
                if !note_text.is_empty() && !inline_only {
                    self.notes.push(note_text);
                }
                return String::new();
            }
            "plain_text" | "lark_md" | "md" | "text" | "markdown" => {
                let raw_str_val = prop
                    .get("content")
                    .and_then(Value::as_str)
                    .map(clean_lark_html_text)
                    .or_else(|| prop.get("text").and_then(Value::as_str).map(clean_lark_html_text))
                    .unwrap_or_default();
                let str_val = if raw_str_val.is_empty() {
                    String::new()
                } else {
                    self.rewrite_card_markdown_image_ids(&raw_str_val)
                };
                if !str_val.is_empty() {
                    return wrap_styled_text(&str_val, prop.get("textStyle"));
                }
                if let Some(els) = prop.get("elements").and_then(Value::as_array) {
                    let inner: String = els
                        .iter()
                        .map(|el| self.render_inline_or_block(el, depth + 1, true))
                        .collect();
                    return if tag == "plain_text" {
                        wrap_styled_text(&inner, prop.get("textStyle"))
                    } else {
                        inner
                    };
                }
                if let Some(md_els) = prop.get("markdownElements").and_then(Value::as_array) {
                    return md_els
                        .iter()
                        .map(|el| self.render_inline_or_block(el, depth + 1, true))
                        .collect();
                }
                return String::new();
            }
            "div" => {
                let mut sections: Vec<String> = Vec::new();
                if let Some(t) = prop.get("text") {
                    let main_text = self
                        .render_inline_or_block(t, depth + 1, true)
                        .trim()
                        .to_string();
                    if !main_text.is_empty() {
                        sections.push(main_text);
                    }
                }
                if let Some(fields) = prop.get("fields").and_then(Value::as_array) {
                    for field in fields {
                        let Some(f_rec) = field.as_object() else {
                            continue;
                        };
                        let f_prop = f_rec
                            .get("property")
                            .and_then(Value::as_object)
                            .unwrap_or(f_rec);
                        let ft = if let Some(t) = f_prop.get("text") {
                            self.render_inline_or_block(t, depth + 1, true)
                        } else {
                            self.render_inline_or_block(
                                &Value::Object(f_prop.clone()),
                                depth + 1,
                                true,
                            )
                        }
                        .trim()
                        .to_string();
                        if !ft.is_empty() {
                            sections.push(ft);
                        }
                    }
                }
                if let Some(extra) = prop.get("extra") {
                    let extra_text = self
                        .render_inline_or_block(extra, depth + 1, false)
                        .trim()
                        .to_string();
                    if !extra_text.is_empty() {
                        sections.push(extra_text);
                    }
                }
                return sections.join("\n");
            }
            "column_set" | "column" => {
                let cols = prop
                    .get("columns")
                    .and_then(Value::as_array)
                    .or_else(|| prop.get("elements").and_then(Value::as_array));
                let Some(list) = cols else {
                    return String::new();
                };
                let parts: Vec<String> = list
                    .iter()
                    .map(|c| self.render_inline_or_block(c, depth + 1, false).trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect();
                return parts.join("\n");
            }
            "collapsible_panel" => {
                let header_node = prop
                    .get("header")
                    .and_then(Value::as_object)
                    .and_then(|h| h.get("title"))
                    .or_else(|| prop.get("header"))
                    .unwrap_or(&Value::Null);
                let panel_header = self
                    .render_inline_or_block(header_node, depth + 1, true)
                    .trim()
                    .to_string();
                let panel_body = prop
                    .get("elements")
                    .map(|e| self.render_inline_or_block(e, depth + 1, false).trim().to_string())
                    .unwrap_or_default();
                let parts: Vec<String> = [panel_header, panel_body]
                    .into_iter()
                    .filter(|s| !s.is_empty())
                    .collect();
                return parts.join("\n");
            }
            "callout" | "blockquote" => {
                let inner_node = prop
                    .get("elements")
                    .or_else(|| prop.get("content"))
                    .or_else(|| prop.get("text"))
                    .unwrap_or(&Value::Null);
                let inner = self
                    .render_inline_or_block(inner_node, depth + 1, false)
                    .trim()
                    .to_string();
                return if inner.is_empty() {
                    String::new()
                } else {
                    inner
                        .split('\n')
                        .map(|line| format!("> {line}"))
                        .collect::<Vec<_>>()
                        .join("\n")
                };
            }
            "table" => {
                let col_defs: Vec<&Map<String, Value>> = prop
                    .get("columns")
                    .and_then(Value::as_array)
                    .map(|arr| arr.iter().filter_map(Value::as_object).collect())
                    .unwrap_or_default();
                let rows = prop
                    .get("rows")
                    .and_then(Value::as_array)
                    .map(Vec::as_slice)
                    .unwrap_or(&[]);
                let col_names: Vec<&str> = col_defs
                    .iter()
                    .map(|c| c.get("name").and_then(Value::as_str).unwrap_or(""))
                    .collect();
                let header_labels: Vec<String> = col_defs
                    .iter()
                    .map(|c| {
                        let raw = c
                            .get("display_name")
                            .and_then(Value::as_str)
                            .or_else(|| c.get("name").and_then(Value::as_str))
                            .unwrap_or("");
                        let cleaned = collapse_whitespace(&raw.replace('|', "\\|"));
                        if cleaned.is_empty() {
                            " ".to_string()
                        } else {
                            cleaned
                        }
                    })
                    .collect();
                if header_labels.is_empty() {
                    return String::new();
                }
                let mut md_rows = vec![
                    format!("| {} |", header_labels.join(" | ")),
                    format!(
                        "| {} |",
                        header_labels
                            .iter()
                            .map(|_| "---")
                            .collect::<Vec<_>>()
                            .join(" | ")
                    ),
                ];
                for r in rows {
                    let Some(row_rec) = r.as_object() else {
                        continue;
                    };
                    let cells: Vec<String> = col_names
                        .iter()
                        .map(|col_key| {
                            let raw_cell = if col_key.is_empty() {
                                None
                            } else {
                                row_rec.get(*col_key)
                            };
                            let rendered = match raw_cell {
                                Some(Value::String(s)) => s.clone(),
                                Some(Value::Number(n)) => n.to_string(),
                                Some(Value::Bool(b)) => b.to_string(),
                                Some(v) => self.render_inline_or_block(v, depth + 1, true),
                                None => String::new(),
                            };
                            let cleaned =
                                collapse_whitespace(&clean_lark_html_text(&rendered).replace('|', "\\|"));
                            if cleaned.is_empty() {
                                " ".to_string()
                            } else {
                                cleaned
                            }
                        })
                        .collect();
                    md_rows.push(format!("| {} |", cells.join(" | ")));
                }
                return format!("\n{}\n", md_rows.join("\n"));
            }
            "person" | "person_list" => {
                let names: Vec<String> = if let Some(persons) = prop.get("persons").and_then(Value::as_array)
                {
                    persons
                        .iter()
                        .filter_map(|p| {
                            p.as_object()
                                .and_then(|pr| pr.get("name"))
                                .and_then(Value::as_str)
                                .filter(|s| !s.is_empty())
                                .map(ToString::to_string)
                        })
                        .collect()
                } else if let Some(n) = prop.get("name").and_then(Value::as_str).filter(|s| !s.is_empty())
                {
                    vec![n.to_string()]
                } else {
                    Vec::new()
                };
                return names
                    .into_iter()
                    .map(|n| format!("@{n}"))
                    .collect::<Vec<_>>()
                    .join(" ");
            }
            _ => {}
        }

        if let Some(els) = prop.get("elements").filter(|v| v.is_array()) {
            return self.render_inline_or_block(els, depth + 1, inline_only);
        }
        if let Some(s) = prop.get("content").and_then(Value::as_str) {
            return self.rewrite_card_markdown_image_ids(&clean_lark_html_text(s));
        }
        if let Some(s) = prop.get("text").and_then(Value::as_str) {
            return self.rewrite_card_markdown_image_ids(&clean_lark_html_text(s));
        }
        if let Some(t) = prop.get("text").filter(|v| v.is_object()) {
            return self.render_inline_or_block(t, depth + 1, true);
        }
        String::new()
    }
}

pub(crate) fn parse_lark_interactive_card(raw_content: &str) -> ParsedCard {
    let fallback = || ParsedCard {
        text: "[卡片消息]".to_string(),
        card: json!({ "body": "", "isRich": false }),
        attachments: Vec::new(),
    };
    let Ok(parsed_val) = serde_json::from_str::<Value>(raw_content) else {
        return fallback();
    };
    let Some(parsed) = parsed_val.as_object() else {
        return fallback();
    };

    let mut attachment_image_by_id = HashMap::new();
    if let Some(images_rec) = parsed
        .get("json_attachment")
        .and_then(Value::as_object)
        .and_then(|a| a.get("images"))
        .and_then(Value::as_object)
    {
        for (img_id, val) in images_rec {
            if let Some(img_obj) = val.as_object() {
                let raw_key = img_obj
                    .get("origin_key")
                    .or_else(|| img_obj.get("image_key"))
                    .or_else(|| img_obj.get("img_key"))
                    .or_else(|| img_obj.get("key"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                if let Some(k) = raw_key {
                    attachment_image_by_id.insert(img_id.clone(), k.to_string());
                }
            }
        }
    }

    let mut ctx = CardCtx {
        attachments: Vec::new(),
        seen_images: HashSet::new(),
        attachment_image_by_id,
        notes: Vec::new(),
        actions: Vec::new(),
    };

    let inner_card_val: Option<Value>;
    let mut is_rich_source = false;
    let root: &Map<String, Value> = if let Some(json_card_str) =
        parsed.get("json_card").and_then(Value::as_str)
    {
        if let Ok(inner_v) = serde_json::from_str::<Value>(json_card_str)
            && inner_v.is_object()
        {
            is_rich_source = true;
            inner_card_val = Some(inner_v);
            inner_card_val
                .as_ref()
                .and_then(Value::as_object)
                .unwrap_or(parsed)
        } else {
            parsed
        }
    } else {
        if parsed.get("header").is_some_and(|v| !v.is_null())
            || parsed.get("body").is_some_and(|v| !v.is_null())
            || parsed.get("schema").and_then(Value::as_str) == Some("2.0")
            || parsed
                .get("elements")
                .and_then(Value::as_array)
                .is_some_and(|els| els.iter().any(Value::is_object))
        {
            is_rich_source = true;
        }
        parsed
    };

    let header_node = root.get("header").and_then(Value::as_object);
    let header_prop = header_node.map(|h| h.get("property").and_then(Value::as_object).unwrap_or(h));
    let template = header_prop
        .and_then(|hp| hp.get("template"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);

    let title = if let Some(hp) = header_prop {
        hp.get("title")
            .map(|t| ctx.render_inline_or_block(t, 0, true).replace("**", "").trim().to_string())
            .unwrap_or_default()
    } else {
        root.get("title")
            .and_then(Value::as_str)
            .map(|s| clean_lark_html_text(s).trim().to_string())
            .unwrap_or_default()
    };

    let subtitle = header_prop
        .and_then(|hp| hp.get("subtitle"))
        .map(|s| ctx.render_inline_or_block(s, 0, true).trim().to_string())
        .filter(|s| !s.is_empty());

    let body_prop = root
        .get("body")
        .and_then(Value::as_object)
        .map(|b| b.get("property").and_then(Value::as_object).unwrap_or(b));
    let raw_elements: &[Value] = body_prop
        .and_then(|bp| bp.get("elements"))
        .and_then(Value::as_array)
        .or_else(|| root.get("elements").and_then(Value::as_array))
        .map(Vec::as_slice)
        .unwrap_or(&[]);

    let mut block_texts: Vec<String> = Vec::new();
    if !raw_elements.is_empty() && raw_elements.iter().all(Value::is_array) {
        for row in raw_elements {
            let Some(row_arr) = row.as_array() else {
                continue;
            };
            let mut parts: Vec<String> = Vec::new();
            for tok in row_arr {
                let Some(t_rec) = tok.as_object() else {
                    continue;
                };
                let t_tag = t_rec.get("tag").and_then(Value::as_str).unwrap_or("");
                if t_tag == "standard_icon" || t_tag == "custom_icon" {
                    continue;
                }
                if t_tag == "img" || t_tag == "image" {
                    let key_raw = t_rec
                        .get("image_key")
                        .or_else(|| t_rec.get("img_key"))
                        .or_else(|| t_rec.get("imageID"))
                        .or_else(|| t_rec.get("image_id"));
                    if let Some(resolved) = ctx.resolve_card_image_key(key_raw) {
                        ctx.add_image_key(Some(&Value::String(resolved)));
                    }
                    continue;
                }
                if t_tag == "button" {
                    let _ = ctx.render_inline_or_block(tok, 0, false);
                    continue;
                }
                parts.push(ctx.render_inline_or_block(tok, 0, true));
            }
            let line = parts.concat().trim().to_string();
            if !line.is_empty() {
                block_texts.push(line);
            }
        }
        if !block_texts.is_empty() {
            is_rich_source = true;
        }
    } else {
        for el in raw_elements {
            let rendered = ctx.render_inline_or_block(el, 0, false);
            let collapsed = triple_nl_regex().replace_all(&rendered, "\n\n").trim().to_string();
            if !collapsed.is_empty() {
                block_texts.push(collapsed);
            }
        }
    }

    let body_joined = block_texts.join("\n\n");
    let body = triple_nl_regex()
        .replace_all(&body_joined, "\n\n")
        .trim()
        .to_string();

    let config_rec = root.get("config").and_then(Value::as_object);
    let card_link = config_rec
        .and_then(|c| c.get("cardLink").or_else(|| c.get("card_link")))
        .or_else(|| root.get("cardLink").or_else(|| root.get("card_link")))
        .and_then(Value::as_object);
    let card_url = card_link.and_then(read_card_url);

    let mut card_obj = Map::new();
    if !title.is_empty() {
        card_obj.insert("title".to_string(), json!(title));
    }
    if let Some(ref sub) = subtitle {
        card_obj.insert("subtitle".to_string(), json!(sub));
    }
    if let Some(ref tpl) = template {
        card_obj.insert("template".to_string(), json!(tpl));
    }
    card_obj.insert("body".to_string(), json!(body));
    if !ctx.notes.is_empty() {
        card_obj.insert("notes".to_string(), json!(ctx.notes));
    }
    if !ctx.actions.is_empty() {
        card_obj.insert("actions".to_string(), Value::Array(ctx.actions.clone()));
    }
    if let Some(ref cu) = card_url {
        card_obj.insert("cardUrl".to_string(), json!(cu));
    }
    card_obj.insert("isRich".to_string(), json!(is_rich_source));

    let mut text_parts: Vec<String> = Vec::new();
    if !title.trim().is_empty() {
        text_parts.push(title);
    }
    if let Some(ref sub) = subtitle
        && !sub.trim().is_empty()
    {
        text_parts.push(sub.clone());
    }
    if !body.trim().is_empty() {
        text_parts.push(body);
    }
    for n in &ctx.notes {
        if !n.trim().is_empty() {
            text_parts.push(n.clone());
        }
    }

    let text = if !text_parts.is_empty() {
        text_parts.join("\n")
    } else if !ctx.actions.is_empty() {
        ctx.actions
            .iter()
            .filter_map(|a| a.get("label").and_then(Value::as_str))
            .map(|l| format!("[{l}]"))
            .collect::<Vec<_>>()
            .join(" ")
    } else {
        "[卡片消息]".to_string()
    };

    ParsedCard {
        text,
        card: Value::Object(card_obj),
        attachments: ctx.attachments,
    }
}

fn format_lark_system_template(parsed: &Map<String, Value>) -> String {
    let mut tpl = parsed
        .get("template")
        .and_then(Value::as_str)
        .map(|s| clean_lark_html_text(s).trim().to_string())
        .unwrap_or_default();

    let extract_str_list = |val: Option<&Value>| -> Vec<String> {
        let Some(v) = val else {
            return Vec::new();
        };
        if let Some(arr) = v.as_array() {
            arr.iter()
                .filter_map(|item| {
                    item.as_str()
                        .filter(|s| !s.trim().is_empty())
                        .map(ToString::to_string)
                })
                .collect()
        } else if let Some(s) = v.as_str().map(str::trim).filter(|s| !s.is_empty()) {
            vec![s.to_string()]
        } else {
            Vec::new()
        }
    };

    let from_list = extract_str_list(parsed.get("from_user"));
    let to_list = extract_str_list(parsed.get("to_chatters"));
    let divider_text = parsed
        .get("divider_text")
        .and_then(|d| {
            d.as_object()
                .and_then(|o| o.get("text"))
                .and_then(Value::as_str)
                .map(str::trim)
                .or_else(|| d.as_str().map(str::trim))
        })
        .unwrap_or("");

    if tpl.is_empty() {
        return if !divider_text.is_empty() {
            divider_text.to_string()
        } else {
            "[系统消息]".to_string()
        };
    }
    let from_rep = if from_list.is_empty() {
        "成员".to_string()
    } else {
        from_list.join("、")
    };
    let to_rep = if to_list.is_empty() {
        "成员".to_string()
    } else {
        to_list.join("、")
    };
    tpl = tpl.replace("{from_user}", &from_rep);
    tpl = tpl.replace("{to_chatters}", &to_rep);
    tpl = tpl.replace("{divider_text}", divider_text);
    let out = tpl.trim().to_string();
    if out.is_empty() {
        "[系统消息]".to_string()
    } else {
        out
    }
}

pub(crate) struct ParsedMessageContent {
    pub kind: String,
    pub text: String,
    pub attachments: Vec<Value>,
    pub card: Option<Value>,
    pub post: Option<Value>,
    pub meta: Option<Value>,
    pub doc_links: Option<Vec<Value>>,
}

fn doc_links_to_option(sources: &[String]) -> Option<Vec<Value>> {
    let links = extract_feishu_doc_links(sources);
    if links.is_empty() {
        None
    } else {
        serde_json::to_value(links)
            .ok()
            .and_then(|v| v.as_array().cloned())
    }
}

pub(crate) fn parse_lark_message_content(
    msg_type: &str,
    raw_content: &str,
    deleted: bool,
) -> ParsedMessageContent {
    if deleted {
        return ParsedMessageContent {
            kind: "recalled".to_string(),
            text: "消息已撤回".to_string(),
            attachments: Vec::new(),
            card: None,
            post: None,
            meta: None,
            doc_links: None,
        };
    }

    let parsed_val = match serde_json::from_str::<Value>(raw_content) {
        Ok(v) if v.is_object() => v,
        _ => {
            return ParsedMessageContent {
                kind: "text".to_string(),
                text: raw_content.to_string(),
                attachments: Vec::new(),
                card: None,
                post: None,
                meta: None,
                doc_links: doc_links_to_option(&[raw_content.to_string()]),
            };
        }
    };
    let parsed = parsed_val.as_object().expect("checked is_object");

    match msg_type {
        "text" => {
            let text = parsed
                .get("text")
                .and_then(Value::as_str)
                .map(clean_lark_html_text)
                .unwrap_or_else(|| raw_content.to_string());
            let doc_links = doc_links_to_option(std::slice::from_ref(&text));
            ParsedMessageContent {
                kind: "text".to_string(),
                text,
                attachments: Vec::new(),
                card: None,
                post: None,
                meta: None,
                doc_links,
            }
        }
        "post" => {
            if let Some(direct) = parse_lark_post_node(&parsed_val) {
                let mut srcs = vec![direct.text.clone()];
                srcs.extend(direct.urls);
                return ParsedMessageContent {
                    kind: "post".to_string(),
                    text: direct.text,
                    attachments: direct.attachments,
                    card: None,
                    post: Some(direct.post),
                    meta: None,
                    doc_links: doc_links_to_option(&srcs),
                };
            }
            for locale_val in parsed.values() {
                if let Some(localized) = parse_lark_post_node(locale_val) {
                    let mut srcs = vec![localized.text.clone()];
                    srcs.extend(localized.urls);
                    return ParsedMessageContent {
                        kind: "post".to_string(),
                        text: localized.text,
                        attachments: localized.attachments,
                        card: None,
                        post: Some(localized.post),
                        meta: None,
                        doc_links: doc_links_to_option(&srcs),
                    };
                }
            }
            ParsedMessageContent {
                kind: "post".to_string(),
                text: "[富文本消息]".to_string(),
                attachments: Vec::new(),
                card: None,
                post: None,
                meta: None,
                doc_links: None,
            }
        }
        "image" => {
            let key = parsed.get("image_key").and_then(Value::as_str).unwrap_or("");
            let width = parse_optional_int(parsed.get("width"));
            let height = parse_optional_int(parsed.get("height"));
            let attachments = if !key.is_empty() {
                let mut att = Map::new();
                att.insert("kind".to_string(), json!("image"));
                att.insert("name".to_string(), json!("image.png"));
                att.insert("fileKey".to_string(), json!(key));
                if let Some(w) = width {
                    att.insert("width".to_string(), json!(w));
                }
                if let Some(h) = height {
                    att.insert("height".to_string(), json!(h));
                }
                vec![Value::Object(att)]
            } else {
                Vec::new()
            };
            ParsedMessageContent {
                kind: "image".to_string(),
                text: "[图片]".to_string(),
                attachments,
                card: None,
                post: None,
                meta: None,
                doc_links: None,
            }
        }
        "file" => {
            let key = parsed.get("file_key").and_then(Value::as_str).unwrap_or("");
            let name = parsed
                .get("file_name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("file.bin");
            let size = parse_optional_int(parsed.get("file_size").or_else(|| parsed.get("size")));
            let attachments = if !key.is_empty() {
                let mut att = Map::new();
                att.insert("kind".to_string(), json!("file"));
                att.insert("name".to_string(), json!(name));
                att.insert("fileKey".to_string(), json!(key));
                if let Some(sz) = size {
                    att.insert("size".to_string(), json!(sz));
                }
                vec![Value::Object(att)]
            } else {
                Vec::new()
            };
            ParsedMessageContent {
                kind: "file".to_string(),
                text: format!("[文件] {name}"),
                attachments,
                card: None,
                post: None,
                meta: None,
                doc_links: None,
            }
        }
        "audio" => {
            let key = parsed.get("file_key").and_then(Value::as_str).unwrap_or("");
            let duration_ms = parse_optional_int(parsed.get("duration"));
            let attachments = if !key.is_empty() {
                let mut att = Map::new();
                att.insert("kind".to_string(), json!("audio"));
                att.insert("name".to_string(), json!("voice.opus"));
                att.insert("fileKey".to_string(), json!(key));
                if let Some(d) = duration_ms {
                    att.insert("durationMs".to_string(), json!(d));
                }
                vec![Value::Object(att)]
            } else {
                Vec::new()
            };
            ParsedMessageContent {
                kind: "audio".to_string(),
                text: "[语音消息]".to_string(),
                attachments,
                card: None,
                post: None,
                meta: None,
                doc_links: None,
            }
        }
        "media" | "video" => {
            let key = parsed.get("file_key").and_then(Value::as_str).unwrap_or("");
            let cover_key = parsed
                .get("image_key")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let name = parsed
                .get("file_name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("video.mp4");
            let duration_ms = parse_optional_int(parsed.get("duration"));
            let width = parse_optional_int(parsed.get("width"));
            let height = parse_optional_int(parsed.get("height"));
            let attachments = if !key.is_empty() {
                let mut att = Map::new();
                att.insert("kind".to_string(), json!("video"));
                att.insert("name".to_string(), json!(name));
                att.insert("fileKey".to_string(), json!(key));
                if let Some(ck) = cover_key {
                    att.insert("coverKey".to_string(), json!(ck));
                }
                if let Some(d) = duration_ms {
                    att.insert("durationMs".to_string(), json!(d));
                }
                if let Some(w) = width {
                    att.insert("width".to_string(), json!(w));
                }
                if let Some(h) = height {
                    att.insert("height".to_string(), json!(h));
                }
                vec![Value::Object(att)]
            } else {
                Vec::new()
            };
            ParsedMessageContent {
                kind: "video".to_string(),
                text: format!("[视频] {name}"),
                attachments,
                card: None,
                post: None,
                meta: None,
                doc_links: None,
            }
        }
        "merge_forward" => ParsedMessageContent {
            kind: "merge_forward".to_string(),
            text: "[合并转发聊天记录]".to_string(),
            attachments: Vec::new(),
            card: None,
            post: None,
            meta: None,
            doc_links: None,
        },
        "sticker" => {
            let key = parsed.get("file_key").and_then(Value::as_str).unwrap_or("");
            let attachments = if !key.is_empty() {
                vec![json!({ "kind": "sticker", "name": "sticker.png", "fileKey": key })]
            } else {
                Vec::new()
            };
            ParsedMessageContent {
                kind: "sticker".to_string(),
                text: "[表情]".to_string(),
                attachments,
                card: None,
                post: None,
                meta: None,
                doc_links: None,
            }
        }
        "share_chat" => {
            let chat_id = parsed
                .get("chat_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or("");
            let name = parsed
                .get("name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let meta = if !chat_id.is_empty() {
                let mut sc = Map::new();
                sc.insert("chatId".to_string(), json!(chat_id));
                if let Some(n) = name {
                    sc.insert("name".to_string(), json!(n));
                }
                Some(json!({ "shareChat": Value::Object(sc) }))
            } else {
                None
            };
            ParsedMessageContent {
                kind: "share_chat".to_string(),
                text: name
                    .map(|n| format!("[群名片] {n}"))
                    .unwrap_or_else(|| "[群名片]".to_string()),
                attachments: Vec::new(),
                card: None,
                post: None,
                meta,
                doc_links: None,
            }
        }
        "share_user" => {
            let user_id = parsed
                .get("user_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or("");
            let name = parsed
                .get("name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let meta = if !user_id.is_empty() {
                let mut su = Map::new();
                su.insert("userId".to_string(), json!(user_id));
                if let Some(n) = name {
                    su.insert("name".to_string(), json!(n));
                }
                Some(json!({ "shareUser": Value::Object(su) }))
            } else {
                None
            };
            ParsedMessageContent {
                kind: "share_user".to_string(),
                text: name
                    .map(|n| format!("[个人名片] {n}"))
                    .unwrap_or_else(|| "[个人名片]".to_string()),
                attachments: Vec::new(),
                card: None,
                post: None,
                meta,
                doc_links: None,
            }
        }
        "location" => {
            let name = parsed
                .get("name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("位置分享");
            let val_to_str = |v: Option<&Value>| -> Option<String> {
                match v? {
                    Value::String(s) => Some(s.clone()),
                    Value::Number(n) => Some(n.to_string()),
                    Value::Bool(b) => Some(b.to_string()),
                    _ => None,
                }
            };
            let longitude = val_to_str(parsed.get("longitude"));
            let latitude = val_to_str(parsed.get("latitude"));
            let address = parsed
                .get("address")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let mut loc = Map::new();
            loc.insert("name".to_string(), json!(name));
            if let Some(lon) = longitude {
                loc.insert("longitude".to_string(), json!(lon));
            }
            if let Some(lat) = latitude {
                loc.insert("latitude".to_string(), json!(lat));
            }
            if let Some(addr) = address {
                loc.insert("address".to_string(), json!(addr));
            }
            ParsedMessageContent {
                kind: "location".to_string(),
                text: format!("[位置] {name}"),
                attachments: Vec::new(),
                card: None,
                post: None,
                meta: Some(json!({ "location": Value::Object(loc) })),
                doc_links: None,
            }
        }
        "calendar" | "share_calendar_event" | "general_calendar" => {
            let summary = parsed
                .get("summary")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    parsed
                        .get("title")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                })
                .unwrap_or("日程邀请");
            let start_time = parse_lark_timestamp_ms_val(parsed.get("start_time"));
            let end_time = parse_lark_timestamp_ms_val(parsed.get("end_time"));
            let description = parsed
                .get("description")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let url = parsed
                .get("url")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let location = parsed
                .get("location")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let mut cal = Map::new();
            cal.insert("summary".to_string(), json!(summary));
            if let Some(st) = start_time {
                cal.insert("startTime".to_string(), json!(st));
            }
            if let Some(et) = end_time {
                cal.insert("endTime".to_string(), json!(et));
            }
            if let Some(desc) = description {
                cal.insert("description".to_string(), json!(desc));
            }
            if let Some(u) = url {
                cal.insert("url".to_string(), json!(u));
            }
            if let Some(loc) = location {
                cal.insert("location".to_string(), json!(loc));
            }
            ParsedMessageContent {
                kind: "calendar".to_string(),
                text: format!("[日程] {summary}"),
                attachments: Vec::new(),
                card: None,
                post: None,
                meta: Some(json!({ "calendar": Value::Object(cal) })),
                doc_links: None,
            }
        }
        "todo" => {
            let summary = parsed
                .get("summary")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    parsed
                        .get("title")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                })
                .unwrap_or("待办任务");
            let due_time = parse_lark_timestamp_ms_val(parsed.get("due_time"));
            let task_id = parsed
                .get("task_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let completed = parsed.get("completed").and_then(Value::as_bool);
            let mut td = Map::new();
            td.insert("summary".to_string(), json!(summary));
            if let Some(dt) = due_time {
                td.insert("dueTime".to_string(), json!(dt));
            }
            if let Some(tid) = task_id {
                td.insert("taskId".to_string(), json!(tid));
            }
            if let Some(c) = completed {
                td.insert("completed".to_string(), json!(c));
            }
            ParsedMessageContent {
                kind: "todo".to_string(),
                text: format!("[任务] {summary}"),
                attachments: Vec::new(),
                card: None,
                post: None,
                meta: Some(json!({ "todo": Value::Object(td) })),
                doc_links: None,
            }
        }
        "vote" => {
            let topic = parsed
                .get("topic")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    parsed
                        .get("title")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                })
                .unwrap_or("投票");
            let options: Option<Vec<String>> = parsed.get("options").and_then(Value::as_array).map(|arr| {
                arr.iter()
                    .filter_map(|o| o.as_str().filter(|s| !s.trim().is_empty()).map(ToString::to_string))
                    .collect()
            });
            let vote_id = parsed
                .get("vote_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let mut vo = Map::new();
            vo.insert("topic".to_string(), json!(topic));
            if let Some(opts) = options
                && !opts.is_empty()
            {
                vo.insert("options".to_string(), json!(opts));
            }
            if let Some(vid) = vote_id {
                vo.insert("voteId".to_string(), json!(vid));
            }
            ParsedMessageContent {
                kind: "vote".to_string(),
                text: format!("[投票] {topic}"),
                attachments: Vec::new(),
                card: None,
                post: None,
                meta: Some(json!({ "vote": Value::Object(vo) })),
                doc_links: None,
            }
        }
        "hongbao" => {
            let note = parsed
                .get("text")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("恭喜发财，大吉大利");
            ParsedMessageContent {
                kind: "hongbao".to_string(),
                text: format!("[红包] {note}"),
                attachments: Vec::new(),
                card: None,
                post: None,
                meta: Some(json!({ "hongbao": { "text": note } })),
                doc_links: None,
            }
        }
        "folder" => {
            let name = parsed
                .get("name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("云文档文件夹");
            let token = parsed
                .get("token")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let url = parsed
                .get("url")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let doc_links = doc_links_to_option(&[url.unwrap_or("").to_string()]);
            let mut fo = Map::new();
            fo.insert("name".to_string(), json!(name));
            if let Some(t) = token {
                fo.insert("token".to_string(), json!(t));
            }
            if let Some(u) = url {
                fo.insert("url".to_string(), json!(u));
            }
            ParsedMessageContent {
                kind: "folder".to_string(),
                text: format!("[云文件夹] {name}"),
                attachments: Vec::new(),
                card: None,
                post: None,
                meta: Some(json!({ "folder": Value::Object(fo) })),
                doc_links,
            }
        }
        "interactive" => {
            let interactive = parse_lark_interactive_card(raw_content);
            let mut sources = vec![interactive.text.clone()];
            if let Some(cu) = interactive.card.get("cardUrl").and_then(Value::as_str) {
                sources.push(cu.to_string());
            }
            if let Some(acts) = interactive.card.get("actions").and_then(Value::as_array) {
                for a in acts {
                    if let Some(u) = a.get("url").and_then(Value::as_str) {
                        sources.push(u.to_string());
                    }
                }
            }
            ParsedMessageContent {
                kind: "markdown".to_string(),
                text: interactive.text,
                attachments: interactive.attachments,
                card: Some(interactive.card),
                post: None,
                meta: None,
                doc_links: doc_links_to_option(&sources),
            }
        }
        "system" => ParsedMessageContent {
            kind: "system".to_string(),
            text: format_lark_system_template(parsed),
            attachments: Vec::new(),
            card: None,
            post: None,
            meta: None,
            doc_links: None,
        },
        _ => {
            let fallback_text = parsed
                .get("text")
                .and_then(Value::as_str)
                .map(clean_lark_html_text)
                .unwrap_or_else(|| raw_content.to_string());
            let doc_links = doc_links_to_option(std::slice::from_ref(&fallback_text));
            ParsedMessageContent {
                kind: "text".to_string(),
                text: fallback_text,
                attachments: Vec::new(),
                card: None,
                post: None,
                meta: None,
                doc_links,
            }
        }
    }
}

pub(crate) fn flatten_merge_forward_tree(
    root_message_id: &str,
    messages: &[Value],
    max_depth: usize,
) -> Vec<Value> {
    let mut by_parent: HashMap<String, Vec<Value>> = HashMap::new();
    let mut by_id: HashMap<String, Value> = HashMap::new();

    for msg in messages {
        let Some(mid) = msg.get("messageId").and_then(Value::as_str) else {
            continue;
        };
        by_id.insert(mid.to_string(), msg.clone());
        let parent_key = msg
            .get("parentId")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .or_else(|| msg.get("rootId").and_then(Value::as_str).filter(|s| !s.is_empty()))
            .unwrap_or("");
        if !parent_key.is_empty() && mid != root_message_id {
            by_parent
                .entry(parent_key.to_string())
                .or_default()
                .push(msg.clone());
        }
    }

    let mut visited = HashSet::new();
    visited.insert(root_message_id.to_string());
    let mut flat = Vec::new();

    fn walk(
        parent_id: &str,
        embedded: Option<&Vec<Value>>,
        depth: usize,
        max_depth: usize,
        by_parent: &HashMap<String, Vec<Value>>,
        visited: &mut HashSet<String>,
        flat: &mut Vec<Value>,
    ) {
        if depth > max_depth {
            return;
        }
        let mut direct_children: Vec<Value> = Vec::new();
        if let Some(group) = by_parent.get(parent_id) {
            direct_children.extend(group.iter().cloned());
        }
        if let Some(emb) = embedded {
            direct_children.extend(emb.iter().cloned());
        }
        direct_children.sort_by(|a, b| {
            let ca = a.get("createdAt").and_then(Value::as_i64).unwrap_or(0);
            let cb = b.get("createdAt").and_then(Value::as_i64).unwrap_or(0);
            if ca != cb {
                return ca.cmp(&cb);
            }
            let ma = a.get("messageId").and_then(Value::as_str).unwrap_or("");
            let mb = b.get("messageId").and_then(Value::as_str).unwrap_or("");
            ma.cmp(mb)
        });

        for child in direct_children {
            let mid = child
                .get("messageId")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            if mid.is_empty() || !visited.insert(mid.clone()) {
                continue;
            }
            let child_emb = child
                .get("mergeForwardChildren")
                .and_then(Value::as_array)
                .cloned();
            flat.push(child);
            walk(
                &mid,
                child_emb.as_ref(),
                depth + 1,
                max_depth,
                by_parent,
                visited,
                flat,
            );
        }
    }

    let root_embedded = by_id
        .get(root_message_id)
        .and_then(|r| r.get("mergeForwardChildren"))
        .and_then(Value::as_array)
        .cloned();
    walk(
        root_message_id,
        root_embedded.as_ref(),
        1,
        max_depth,
        &by_parent,
        &mut visited,
        &mut flat,
    );
    flat
}

pub(crate) fn build_quote_chain(
    message: &Value,
    by_id: &HashMap<String, Value>,
    max_depth: usize,
) -> Vec<Value> {
    let has_parent = message
        .get("parentId")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.is_empty());
    if !has_parent {
        if let Some(qc) = message
            .get("quoteChain")
            .and_then(Value::as_array)
            .filter(|a| !a.is_empty())
        {
            return qc.clone();
        }
        if let Some(q) = message.get("quote").filter(|v| v.is_object()) {
            return vec![q.clone()];
        }
        return Vec::new();
    }

    let mut chain: Vec<Value> = Vec::new();
    let mut visited = HashSet::new();
    if let Some(mid) = message.get("messageId").and_then(Value::as_str) {
        visited.insert(mid.to_string());
    }
    let mut cur = message;

    let prepend = |chain: &mut Vec<Value>, items: Vec<Value>| {
        if !items.is_empty() {
            chain.splice(0..0, items);
        }
    };

    for _ in 0..max_depth {
        let parent_id = cur
            .get("parentId")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty());
        let Some(pid) = parent_id else {
            if let Some(qc) = cur
                .get("quoteChain")
                .and_then(Value::as_array)
                .filter(|a| !a.is_empty())
            {
                let unseen: Vec<Value> = qc
                    .iter()
                    .filter(|item| {
                        item.get("messageId")
                            .and_then(Value::as_str)
                            .is_some_and(|id| !visited.contains(id))
                    })
                    .cloned()
                    .collect();
                prepend(&mut chain, unseen);
            } else if let Some(q) = cur.get("quote").filter(|v| v.is_object())
                && q.get("messageId")
                    .and_then(Value::as_str)
                    .is_some_and(|id| !visited.contains(id))
            {
                prepend(&mut chain, vec![q.clone()]);
            }
            break;
        };
        if visited.contains(pid) {
            break;
        }
        visited.insert(pid.to_string());

        if let Some(parent) = by_id.get(pid) {
            prepend(
                &mut chain,
                vec![json!({
                    "messageId": parent.get("messageId").and_then(Value::as_str).unwrap_or(""),
                    "senderId": parent.get("senderId").and_then(Value::as_str).unwrap_or(""),
                    "senderName": parent.get("senderName").and_then(Value::as_str).unwrap_or(""),
                    "preview": parent.get("text").and_then(Value::as_str).unwrap_or(""),
                    "createdAt": parent.get("createdAt").and_then(Value::as_i64).unwrap_or(0),
                })],
            );
            cur = parent;
            continue;
        }

        if let Some(qc) = cur
            .get("quoteChain")
            .and_then(Value::as_array)
            .filter(|a| !a.is_empty())
        {
            let unseen: Vec<Value> = qc
                .iter()
                .filter(|item| {
                    item.get("messageId")
                        .and_then(Value::as_str)
                        .is_some_and(|id| !visited.contains(id) || id == pid)
                })
                .cloned()
                .collect();
            if !unseen.is_empty() {
                prepend(&mut chain, unseen);
                break;
            }
        }

        if let Some(q) = cur.get("quote").filter(|v| v.is_object())
            && q.get("messageId")
                .and_then(Value::as_str)
                .is_some_and(|id| id == pid || !visited.contains(id))
        {
            prepend(&mut chain, vec![q.clone()]);
        } else {
            prepend(
                &mut chain,
                vec![json!({ "messageId": pid, "preview": "引用消息" })],
            );
        }
        break;
    }

    chain
}

pub(crate) fn attachments_equal(a: Option<&Value>, b: Option<&Value>) -> bool {
    let list_a = a.and_then(Value::as_array).map(Vec::as_slice).unwrap_or(&[]);
    let list_b = b.and_then(Value::as_array).map(Vec::as_slice).unwrap_or(&[]);
    if list_a.len() != list_b.len() {
        return false;
    }
    list_a.iter().zip(list_b.iter()).all(|(aa, bb)| {
        aa.get("kind").and_then(Value::as_str) == bb.get("kind").and_then(Value::as_str)
            && aa.get("fileKey").and_then(Value::as_str).unwrap_or("")
                == bb.get("fileKey").and_then(Value::as_str).unwrap_or("")
            && aa.get("name").and_then(Value::as_str) == bb.get("name").and_then(Value::as_str)
    })
}

pub(crate) fn is_prev_card_richer(prev: &Value, next: &Value) -> bool {
    let Some(prev_card) = prev.get("card").filter(|v| v.is_object()) else {
        return false;
    };
    let next_card = next.get("card").and_then(Value::as_object);
    let prev_rich = prev_card
        .get("isRich")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let next_rich = next_card
        .and_then(|c| c.get("isRich"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if prev_rich && !next_rich {
        return true;
    }
    if next_rich {
        return false;
    }
    let next_text = next.get("text").and_then(Value::as_str).unwrap_or("");
    let prev_text = prev.get("text").and_then(Value::as_str).unwrap_or("");
    if next_text == "[卡片消息]" && prev_text != "[卡片消息]" && !prev_text.is_empty() {
        return true;
    }
    let prev_len = prev_card
        .get("title")
        .and_then(Value::as_str)
        .map(str::len)
        .unwrap_or(0)
        + prev_card
            .get("body")
            .and_then(Value::as_str)
            .map(str::len)
            .unwrap_or(0);
    let next_len = next_card
        .and_then(|c| c.get("title"))
        .and_then(Value::as_str)
        .map(str::len)
        .unwrap_or(0)
        + next_card
            .and_then(|c| c.get("body"))
            .and_then(Value::as_str)
            .map(str::len)
            .unwrap_or(0);
    prev_len > next_len && next_len == 0
}

pub(crate) fn preserve_richer_card(prev: Option<&Value>, mut next: Value) -> Value {
    let Some(prev) = prev else {
        return next;
    };
    if next.get("status").and_then(Value::as_str) == Some("recalled")
        || prev.get("status").and_then(Value::as_str) == Some("recalled")
    {
        return next;
    }
    let prev_updated = prev
        .get("updatedAt")
        .and_then(Value::as_i64)
        .unwrap_or_else(|| prev.get("createdAt").and_then(Value::as_i64).unwrap_or(0));
    let next_is_newer_edit = next
        .get("updatedAt")
        .and_then(Value::as_i64)
        .unwrap_or(0)
        > prev_updated;
    let rich_card = !next_is_newer_edit && is_prev_card_richer(prev, &next);
    let keep_merge_children = next.get("kind").and_then(Value::as_str) == Some("merge_forward")
        && !next_is_newer_edit
        && next
            .get("mergeForwardChildren")
            .and_then(Value::as_array)
            .is_none_or(Vec::is_empty)
        && prev
            .get("mergeForwardChildren")
            .and_then(Value::as_array)
            .is_some_and(|a| !a.is_empty());
    let keep_prev_reactions = next
        .get("reactions")
        .and_then(Value::as_array)
        .is_none_or(Vec::is_empty)
        && prev
            .get("reactions")
            .and_then(Value::as_array)
            .is_some_and(|a| !a.is_empty());
    let keep_prev_merge_text = !next_is_newer_edit
        && prev.get("kind").and_then(Value::as_str) == Some("merge_forward")
        && next.get("kind").and_then(Value::as_str) == Some("merge_forward")
        && prev
            .get("text")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.is_empty())
        && prev.get("text") != next.get("text");

    if !rich_card && !keep_merge_children && !keep_prev_reactions && !keep_prev_merge_text {
        return next;
    }

    if let Some(obj) = next.as_object_mut() {
        if keep_prev_merge_text && let Some(t) = prev.get("text").cloned() {
            obj.insert("text".to_string(), t);
        }
        if rich_card {
            for k in ["kind", "text", "card", "attachments", "docLinks"] {
                if let Some(v) = prev.get(k).cloned() {
                    obj.insert(k.to_string(), v);
                }
            }
            if let Some(rc) = prev.get("rawContent").cloned() {
                obj.insert("rawContent".to_string(), rc);
            }
        }
        if keep_merge_children && let Some(mfc) = prev.get("mergeForwardChildren").cloned() {
            obj.insert("mergeForwardChildren".to_string(), mfc);
        }
        if keep_prev_reactions && let Some(rx) = prev.get("reactions").cloned() {
            obj.insert("reactions".to_string(), rx);
        }
        if let Some(pinned) = prev.get("pinned").filter(|v| !v.is_null()).cloned()
            && obj.get("pinned").is_none_or(Value::is_null)
        {
            obj.insert("pinned".to_string(), pinned);
        }
    }
    next
}

pub(crate) fn normalize_lark_thread_visibility(
    mut msg: Value,
    prev: Option<&Value>,
    source: &str,
) -> Value {
    let target = if source == "chat"
        || prev
            .and_then(|p| p.get("threadOnly"))
            .and_then(Value::as_bool)
            == Some(false)
    {
        false
    } else {
        let tid = msg.get("threadId").and_then(Value::as_str).unwrap_or("");
        let rid = msg.get("rootId").and_then(Value::as_str).unwrap_or("");
        let mid = msg.get("messageId").and_then(Value::as_str).unwrap_or("");
        !tid.is_empty() && !rid.is_empty() && rid != mid
    };
    if msg.get("threadOnly").and_then(Value::as_bool) != Some(target)
        && let Some(obj) = msg.as_object_mut()
    {
        obj.insert("threadOnly".to_string(), json!(target));
    }
    msg
}

pub(crate) fn has_message_changed(prev: Option<&Value>, next: &Value) -> bool {
    let Some(prev) = prev else {
        return true;
    };
    fn str_field<'a>(v: &'a Value, k: &str) -> &'a str {
        v.get(k).and_then(Value::as_str).unwrap_or("")
    }
    fn card_str_field<'a>(c: Option<&'a Map<String, Value>>, k: &str) -> &'a str {
        c.and_then(|m| m.get(k))
            .and_then(Value::as_str)
            .unwrap_or("")
    }
    let b = |v: &Value, k: &str| v.get(k).and_then(Value::as_bool).unwrap_or(false);
    let i = |v: &Value, k: &str| v.get(k).and_then(Value::as_i64).unwrap_or(0);
    let arr_len = |v: Option<&Value>| v.and_then(Value::as_array).map_or(0, Vec::len);

    let prev_card = prev.get("card").and_then(Value::as_object);
    let next_card = next.get("card").and_then(Value::as_object);
    let ca_len = |c: Option<&Map<String, Value>>, k: &str| {
        c.and_then(|m| m.get(k))
            .and_then(Value::as_array)
            .map_or(0, Vec::len)
    };
    let cb = |c: Option<&Map<String, Value>>, k: &str| {
        c.and_then(|m| m.get(k))
            .and_then(Value::as_bool)
            .unwrap_or(false)
    };

    str_field(prev, "status") != str_field(next, "status")
        || i(prev, "updatedAt") != i(next, "updatedAt")
        || str_field(prev, "senderName") != str_field(next, "senderName")
        || str_field(prev, "senderAvatarUrl") != str_field(next, "senderAvatarUrl")
        || str_field(prev, "senderKind") != str_field(next, "senderKind")
        || str_field(prev, "openBotId") != str_field(next, "openBotId")
        || b(prev, "pinned") != b(next, "pinned")
        || str_field(prev, "text") != str_field(next, "text")
        || str_field(prev, "kind") != str_field(next, "kind")
        || b(prev, "mine") != b(next, "mine")
        || b(prev, "threadOnly") != b(next, "threadOnly")
        || str_field(prev, "threadId") != str_field(next, "threadId")
        || i(prev, "threadReplyCount") != i(next, "threadReplyCount")
        || prev
            .pointer("/threadLatestReply/createdAt")
            .and_then(Value::as_i64)
            .unwrap_or(0)
            != next
                .pointer("/threadLatestReply/createdAt")
                .and_then(Value::as_i64)
                .unwrap_or(0)
        || prev
            .pointer("/quote/messageId")
            .and_then(Value::as_str)
            .unwrap_or("")
            != next
                .pointer("/quote/messageId")
                .and_then(Value::as_str)
                .unwrap_or("")
        || prev
            .pointer("/quote/preview")
            .and_then(Value::as_str)
            .unwrap_or("")
            != next
                .pointer("/quote/preview")
                .and_then(Value::as_str)
                .unwrap_or("")
        || arr_len(prev.get("quoteChain")) != arr_len(next.get("quoteChain"))
        || card_str_field(prev_card, "title") != card_str_field(next_card, "title")
        || card_str_field(prev_card, "subtitle") != card_str_field(next_card, "subtitle")
        || card_str_field(prev_card, "body") != card_str_field(next_card, "body")
        || ca_len(prev_card, "notes") != ca_len(next_card, "notes")
        || ca_len(prev_card, "actions") != ca_len(next_card, "actions")
        || cb(prev_card, "isRich") != cb(next_card, "isRich")
        || prev
            .pointer("/post/paragraphs")
            .and_then(Value::as_array)
            .map_or(0, Vec::len)
            != next
                .pointer("/post/paragraphs")
                .and_then(Value::as_array)
                .map_or(0, Vec::len)
        || arr_len(prev.get("docLinks")) != arr_len(next.get("docLinks"))
        || arr_len(prev.get("mergeForwardChildren")) != arr_len(next.get("mergeForwardChildren"))
        || prev.get("meta").is_some_and(|v| !v.is_null())
            != next.get("meta").is_some_and(|v| !v.is_null())
        || !attachments_equal(prev.get("attachments"), next.get("attachments"))
        || !reactions_equal(
            prev.get("reactions").and_then(Value::as_array).map(Vec::as_slice).unwrap_or(&[]),
            next.get("reactions").and_then(Value::as_array).map(Vec::as_slice).unwrap_or(&[]),
        )
}
