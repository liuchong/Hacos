use crate::media::prepare_attachments;
use regex::Regex;
use reqwest::Client;
use serde_json::{Map, Value, json};
use std::collections::HashSet;
use std::sync::OnceLock;
use domain_proto::im::{
    FencedCodeSegment, normalize_lark_code_language, normalize_lark_post_markdown,
    split_fenced_code_segments,
};

fn existing_at_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"(?is)<at\b[^>]*>[\s\S]*?</at>").expect("valid existing <at> regex"))
}

fn pipe_table_block_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?m)^[ \t]*\|?[^\n]+\|[ \t]*\n[ \t]*\|?[ \t]*:?-{3,}:?")
            .expect("valid pipe table block regex")
    })
}

fn markdown_table_separator_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?m)^[ \t]*\|?[ \t]*:?-{3,}:?[ \t]*(?:\|[ \t]*:?-{3,}:?[ \t]*)+\|?[ \t]*$")
            .expect("valid markdown table separator regex")
    })
}

fn is_all_mention_target(target: &Value) -> bool {
    let kind = target.get("kind").and_then(Value::as_str).unwrap_or("");
    let user_id = target.get("userId").and_then(Value::as_str).unwrap_or("");
    kind == "all" || user_id == "all" || user_id == "AtAllTag"
}

fn mention_display_name(target: &Value) -> &str {
    target
        .get("displayName")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("")
}

fn mention_user_id(target: &Value) -> &str {
    target
        .get("userId")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("")
}

fn normalize_mention_key(target: &Value) -> String {
    if is_all_mention_target(target) {
        return "all".to_string();
    }
    let kind = target.get("kind").and_then(Value::as_str).unwrap_or("");
    format!("{kind}:{}:{}", mention_user_id(target), mention_display_name(target))
}

fn candidate_tokens_for_mention(target: &Value) -> Vec<String> {
    let name = mention_display_name(target);
    if is_all_mention_target(target) {
        let mut seen = HashSet::new();
        let mut tokens = Vec::new();
        for base in ["@所有人", "@All", "@all"] {
            if seen.insert(base.to_string()) {
                tokens.push(base.to_string());
            }
        }
        if !name.is_empty() {
            let custom = format!("@{name}");
            if seen.insert(custom.clone()) {
                tokens.push(custom);
            }
        }
        tokens.sort_by_key(|a| std::cmp::Reverse(a.encode_utf16().count()));
        return tokens;
    }
    if name.is_empty() {
        Vec::new()
    } else {
        vec![format!("@{name}")]
    }
}

fn escape_lark_xml(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

struct MentionMatch<'a> {
    start: usize,
    end: usize,
    raw: String,
    target: &'a Value,
}

enum MentionSegment<'a> {
    Text(&'a str),
    Mention { raw: String, target: &'a Value },
}

fn collect_mention_matches<'a>(text: &str, mentions: &'a [Value]) -> Vec<MentionMatch<'a>> {
    if text.is_empty() || mentions.is_empty() {
        return Vec::new();
    }
    let mut deduped: Vec<&Value> = Vec::new();
    let mut seen = HashSet::new();
    for m in mentions {
        let key = normalize_mention_key(m);
        if seen.insert(key) {
            deduped.push(m);
        }
    }

    let protected_ranges: Vec<(usize, usize)> = existing_at_regex()
        .find_iter(text)
        .map(|m| (m.start(), m.end()))
        .collect();

    let mut candidates: Vec<(String, &Value)> = Vec::new();
    for target in deduped {
        for token in candidate_tokens_for_mention(target) {
            candidates.push((token, target));
        }
    }
    candidates.sort_by_key(|a| std::cmp::Reverse(a.0.encode_utf16().count()));

    let mut taken: Vec<MentionMatch<'a>> = Vec::new();
    for (token, target) in candidates {
        let mut from = 0;
        while from < text.len() {
            let Some(rel) = text[from..].find(&token) else {
                break;
            };
            let idx = from + rel;
            let end = idx + token.len();
            let overlaps = protected_ranges
                .iter()
                .any(|&(s, e)| idx < e && end > s)
                || taken.iter().any(|m| idx < m.end && end > m.start);
            if !overlaps {
                taken.push(MentionMatch {
                    start: idx,
                    end,
                    raw: token.clone(),
                    target,
                });
            }
            from = end;
        }
    }
    taken.sort_by_key(|m| m.start);
    taken
}

fn tokenize_text_with_mentions<'a>(text: &'a str, mentions: &'a [Value]) -> Vec<MentionSegment<'a>> {
    let matches = collect_mention_matches(text, mentions);
    if matches.is_empty() {
        return vec![MentionSegment::Text(text)];
    }
    let mut segments = Vec::new();
    let mut cursor = 0;
    for m in matches {
        if m.start > cursor {
            segments.push(MentionSegment::Text(&text[cursor..m.start]));
        }
        segments.push(MentionSegment::Mention {
            raw: m.raw,
            target: m.target,
        });
        cursor = m.end;
    }
    if cursor < text.len() {
        segments.push(MentionSegment::Text(&text[cursor..]));
    }
    segments
}

pub fn prune_stale_mentions(text: &str, mentions: &[Value]) -> Vec<Value> {
    let matches = collect_mention_matches(text, mentions);
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for m in matches {
        let key = normalize_mention_key(m.target);
        if seen.insert(key) {
            out.push(m.target.clone());
        }
    }
    out
}

pub fn apply_lark_text_mentions(text: &str, mentions: &[Value]) -> String {
    let segments = tokenize_text_with_mentions(text, mentions);
    if segments.len() == 1 && matches!(segments[0], MentionSegment::Text(_)) {
        return text.to_string();
    }
    let mut out = String::new();
    for seg in segments {
        match seg {
            MentionSegment::Text(t) => out.push_str(t),
            MentionSegment::Mention { raw, target } => {
                if is_all_mention_target(target) {
                    out.push_str(r#"<at user_id="all">所有人</at>"#);
                } else {
                    let uid = mention_user_id(target);
                    if uid.is_empty() {
                        out.push_str(&raw);
                    } else {
                        let name = mention_display_name(target);
                        let effective_name = if name.is_empty() { uid } else { name };
                        out.push_str(&format!(
                            r#"<at user_id="{}">{}</at>"#,
                            escape_lark_xml(uid),
                            escape_lark_xml(effective_name)
                        ));
                    }
                }
            }
        }
    }
    out
}

pub fn apply_lark_markdown_mentions(markdown: &str, mentions: &[Value]) -> String {
    let segments = tokenize_text_with_mentions(markdown, mentions);
    if segments.len() == 1 && matches!(segments[0], MentionSegment::Text(_)) {
        return markdown.to_string();
    }
    let mut out = String::new();
    for seg in segments {
        match seg {
            MentionSegment::Text(t) => out.push_str(t),
            MentionSegment::Mention { raw, target } => {
                if is_all_mention_target(target) {
                    out.push_str(r#"<at id="all"></at>"#);
                } else {
                    let uid = mention_user_id(target);
                    if uid.is_empty() {
                        out.push_str(&raw);
                    } else {
                        out.push_str(&format!(r#"<at id="{}"></at>"#, escape_lark_xml(uid)));
                    }
                }
            }
        }
    }
    out
}

fn append_lark_plain_text_paragraphs(content: &mut Vec<Value>, text: &str, mentions: &[Value]) {
    for line in text.split('\n') {
        if line.is_empty() {
            continue;
        }
        let mut elements = Vec::new();
        for seg in tokenize_text_with_mentions(line, mentions) {
            match seg {
                MentionSegment::Text(t) => {
                    if !t.is_empty() {
                        elements.push(json!({ "tag": "text", "text": t }));
                    }
                }
                MentionSegment::Mention { raw, target } => {
                    if is_all_mention_target(target) {
                        elements.push(json!({
                            "tag": "at",
                            "user_id": "all",
                            "user_name": "所有人",
                        }));
                    } else {
                        let uid = mention_user_id(target);
                        if !uid.is_empty() {
                            let name = mention_display_name(target);
                            elements.push(json!({
                                "tag": "at",
                                "user_id": uid,
                                "user_name": if name.is_empty() { uid } else { name },
                            }));
                        } else {
                            elements.push(json!({ "tag": "text", "text": raw }));
                        }
                    }
                }
            }
        }
        if !elements.is_empty() {
            content.push(Value::Array(elements));
        }
    }
}

fn wrap_post_zh_cn(title: Option<&str>, content: Vec<Value>) -> Value {
    let mut zh_cn = Map::new();
    if let Some(t) = title.map(str::trim).filter(|s| !s.is_empty()) {
        zh_cn.insert("title".to_string(), json!(t));
    }
    zh_cn.insert("content".to_string(), Value::Array(content));
    json!({ "zh_cn": Value::Object(zh_cn) })
}

pub fn build_lark_code_block_post_content(
    code: &str,
    caption: Option<&str>,
    language: Option<&str>,
    title: Option<&str>,
    mentions: &[Value],
) -> Value {
    let mut content = Vec::new();
    if let Some(cap) = caption.filter(|s| !s.trim().is_empty()) {
        append_lark_plain_text_paragraphs(&mut content, cap, mentions);
    }
    content.push(json!([{
        "tag": "code_block",
        "language": normalize_lark_code_language(language),
        "text": code,
    }]));
    wrap_post_zh_cn(title, content)
}

pub fn build_lark_markdown_post_content(
    markdown: &str,
    title: Option<&str>,
    image_keys: &[String],
    mentions: &[Value],
) -> Value {
    let mut content = Vec::new();
    if !markdown.trim().is_empty() {
        for seg in split_fenced_code_segments(markdown) {
            match seg {
                FencedCodeSegment::Code { language, text } => {
                    content.push(json!([{
                        "tag": "code_block",
                        "language": normalize_lark_code_language(language.as_deref()),
                        "text": text,
                    }]));
                }
                FencedCodeSegment::Text(prose) => {
                    let normalized = normalize_lark_post_markdown(&prose);
                    if !normalized.is_empty() {
                        content.push(json!([{
                            "tag": "md",
                            "text": apply_lark_markdown_mentions(&normalized, mentions),
                        }]));
                    }
                }
            }
        }
    }
    for key in image_keys {
        let trimmed = key.trim();
        if !trimmed.is_empty() {
            content.push(json!([{ "tag": "img", "image_key": trimmed }]));
        }
    }
    if content.is_empty() {
        content.push(json!([{ "tag": "text", "text": "" }]));
    }
    wrap_post_zh_cn(title, content)
}

pub fn build_lark_plain_post_content(
    text: &str,
    image_keys: &[String],
    title: Option<&str>,
    mentions: &[Value],
) -> Value {
    let mut content = Vec::new();
    for seg in split_fenced_code_segments(text) {
        match seg {
            FencedCodeSegment::Code { language, text } => {
                content.push(json!([{
                    "tag": "code_block",
                    "language": normalize_lark_code_language(language.as_deref()),
                    "text": text,
                }]));
            }
            FencedCodeSegment::Text(prose) => {
                append_lark_plain_text_paragraphs(&mut content, &prose, mentions);
            }
        }
    }
    for key in image_keys {
        let trimmed = key.trim();
        if !trimmed.is_empty() {
            content.push(json!([{ "tag": "img", "image_key": trimmed }]));
        }
    }
    if content.is_empty() {
        content.push(json!([{ "tag": "text", "text": "" }]));
    }
    wrap_post_zh_cn(title, content)
}

pub fn build_lark_markdown_card_content(
    markdown: &str,
    title: Option<&str>,
    mentions: &[Value],
) -> Value {
    let encoded = apply_lark_markdown_mentions(markdown, mentions);
    let has_table = markdown_table_separator_regex().is_match(&encoded);
    let mut root = Map::new();
    root.insert("schema".to_string(), json!("2.0"));
    root.insert(
        "config".to_string(),
        json!({ "width_mode": if has_table { "fill" } else { "default" } }),
    );
    if let Some(t) = title.map(str::trim).filter(|s| !s.is_empty()) {
        root.insert(
            "header".to_string(),
            json!({ "title": { "tag": "plain_text", "content": t } }),
        );
    }
    root.insert(
        "body".to_string(),
        json!({ "elements": [{ "tag": "markdown", "content": encoded }] }),
    );
    Value::Object(root)
}

pub async fn prepare_send_message(http: &Client, payload: &Value) -> Result<Value, String> {
    let text = payload.get("text").and_then(Value::as_str).unwrap_or("");
    let title = payload.get("title").and_then(Value::as_str);
    let kind = payload.get("kind").and_then(Value::as_str);
    let code_language = payload.get("codeLanguage").and_then(Value::as_str);
    let auth_mode = payload
        .get("authMode")
        .and_then(Value::as_str)
        .unwrap_or("bot");
    let mentions: Vec<Value> = payload
        .get("mentions")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let active_mentions = prune_stale_mentions(text, &mentions);
    let has_attachments = payload
        .get("attachments")
        .and_then(Value::as_array)
        .is_some_and(|arr| !arr.is_empty());

    let (msg_type, content): (String, Value) = if has_attachments {
        let prepared = prepare_attachments(http, payload).await?;
        let mode = prepared.get("mode").and_then(Value::as_str).unwrap_or("");
        if mode == "post" {
            let image_keys: Vec<String> = prepared
                .get("imageKeys")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(ToString::to_string))
                        .collect()
                })
                .unwrap_or_default();
            let built = if kind == Some("markdown") {
                build_lark_markdown_post_content(text, title, &image_keys, &active_mentions)
            } else {
                build_lark_plain_post_content(text, &image_keys, title, &active_mentions)
            };
            ("post".to_string(), built)
        } else {
            let mt = prepared
                .get("msgType")
                .and_then(Value::as_str)
                .ok_or_else(|| "missing msgType in prepared direct attachment".to_string())?
                .to_string();
            let content = prepared
                .get("content")
                .cloned()
                .ok_or_else(|| "missing content in prepared direct attachment".to_string())?;
            (mt, content)
        }
    } else if kind == Some("code") {
        (
            "post".to_string(),
            build_lark_code_block_post_content(text, None, code_language, title, &active_mentions),
        )
    } else if kind == Some("markdown") {
        let has_pipe_table = pipe_table_block_regex().is_match(&text.replace("\r\n", "\n"));
        if auth_mode == "bot" && has_pipe_table {
            (
                "interactive".to_string(),
                build_lark_markdown_card_content(text, title, &active_mentions),
            )
        } else {
            (
                "post".to_string(),
                build_lark_markdown_post_content(text, title, &[], &active_mentions),
            )
        }
    } else if kind == Some("post")
        || split_fenced_code_segments(text)
            .iter()
            .any(|seg| matches!(seg, FencedCodeSegment::Code { .. }))
    {
        (
            "post".to_string(),
            build_lark_plain_post_content(text, &[], title, &active_mentions),
        )
    } else {
        let formatted = if active_mentions.is_empty() {
            text.to_string()
        } else {
            apply_lark_text_mentions(text, &active_mentions)
        };
        ("text".to_string(), json!({ "text": formatted }))
    };

    let content_json = serde_json::to_string(&content).map_err(|e| e.to_string())?;
    Ok(json!({
        "msgType": msg_type,
        "content": content,
        "contentJson": content_json,
        "activeMentions": active_mentions,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_mentions_code_markdown_cards_and_prunes_stale() {
        let alice = json!({ "kind": "user", "userId": "ou_alice", "displayName": "Alice" });
        let bob = json!({ "kind": "user", "userId": "ou_bob", "displayName": "Bob" });
        let all = json!({ "kind": "all", "userId": "all", "displayName": "所有人" });

        let text = "hi @Alice and @所有人 already <at user_id=\"all\">所有人</at>";
        let pruned = prune_stale_mentions(text, &[alice.clone(), bob.clone(), all.clone()]);
        assert_eq!(pruned.len(), 2);
        assert_eq!(
            apply_lark_text_mentions(text, &pruned),
            "hi <at user_id=\"ou_alice\">Alice</at> and <at user_id=\"all\">所有人</at> already <at user_id=\"all\">所有人</at>"
        );

        let md = "## Heading\n\n| ColA | ColB |\n| :--- | ---: |\n| 1 | @Alice |";
        let card = build_lark_markdown_card_content(md, Some("Report"), &[alice]);
        assert_eq!(card["schema"], "2.0");
        assert_eq!(card["config"]["width_mode"], "fill");
        assert_eq!(card["header"]["title"]["content"], "Report");
        assert!(
            card["body"]["elements"][0]["content"]
                .as_str()
                .expect("markdown card body string")
                .contains(r#"<at id="ou_alice"></at>"#)
        );
    }
}
