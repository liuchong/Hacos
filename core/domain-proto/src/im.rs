use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ImChannel {
    Lark,
}

impl ImChannel {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Lark => "lark",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ImIdentityKind {
    User,
    Bot,
}

impl ImIdentityKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Bot => "bot",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ImMentionKind {
    All,
    User,
    Bot,
    Agent,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImMentionTarget {
    pub kind: ImMentionKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_id: Option<String>,
    pub display_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImConversationMember {
    pub id: String,
    pub display_name: String,
    pub kind: ImMentionKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avatar_url: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImSendMessageInput {
    pub channel: ImChannel,
    pub conversation_id: String,
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code_language: Option<String>,
    #[serde(default)]
    pub mentions: Vec<ImMentionTarget>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reply_to_message_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImBigEmojiItem {
    pub kind: String,
    pub token: String,
    pub raw: String,
    pub label: String,
    pub animation: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImReaction {
    pub reaction_id: String,
    pub emoji_type: String,
    pub operator_id: String,
    pub by_service: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NormalizedEvent {
    pub event_id: String,
    pub channel: ImChannel,
    pub connection_id: String,
    pub principal_id: String,
    pub conversation_id: String,
    /// e.g. "p2p" | "group"
    pub chat_type: String,
    pub message_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub root_message_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_message_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    pub sender_id: String,
    pub sender_name: String,
    /// e.g. "message", "reaction", "pin", "edit", "recall"
    pub event_kind: String,
    pub text: String,
    #[serde(default)]
    pub mentions: Vec<ImMentionTarget>,
    #[serde(default)]
    pub direct_mention_self: bool,
    #[serde(default)]
    pub mention_all: bool,
    #[serde(default)]
    pub replied_to_self: bool,
    #[serde(default)]
    pub thread_root_by_self: bool,
    #[serde(default)]
    pub thread_mentioned_self: bool,
    #[serde(default)]
    pub thread_participated_by_self: bool,
    /// e.g. "human" | "bot" | "webhook" | "system" | "echo"
    pub trigger_kind: String,
    pub created_at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub big_emoji: Option<Vec<ImBigEmojiItem>>,
    #[serde(default = "default_null_value")]
    pub raw_json: Value,
}

fn default_null_value() -> Value {
    Value::Null
}

/// Normalizes a language alias (e.g. `rs`, `ts`, `py`) to a Feishu/Lark `code_block.language` enum value.
pub fn normalize_lark_code_language(raw: Option<&str>) -> String {
    let cleaned = raw.unwrap_or("").trim().to_ascii_lowercase();
    match cleaned.as_str() {
        "" | "text" | "txt" | "plain" | "plain_text" | "plaintext" => "PLAIN_TEXT".to_string(),
        "ts" | "tsx" | "typescript" => "TYPESCRIPT".to_string(),
        "js" | "jsx" | "mjs" | "cjs" | "javascript" => "JAVASCRIPT".to_string(),
        "rs" | "rust" => "RUST".to_string(),
        "py" | "python" | "python3" => "PYTHON".to_string(),
        "go" | "golang" => "GO".to_string(),
        "java" => "JAVA".to_string(),
        "cpp" | "c++" | "cc" | "cxx" => "CPP".to_string(),
        "c" | "h" => "C".to_string(),
        "cs" | "csharp" | "c#" | "c_sharp" => "C_SHARP".to_string(),
        "sh" | "bash" | "zsh" => "BASH".to_string(),
        "shell" | "console" | "terminal" => "SHELL".to_string(),
        "json" | "jsonc" => "JSON".to_string(),
        "yml" | "yaml" => "YAML".to_string(),
        "sql" | "mysql" | "postgres" | "postgresql" | "sqlite" => "SQL".to_string(),
        "html" | "htm" => "HTML".to_string(),
        "css" | "scss" | "less" => "CSS".to_string(),
        "xml" | "svg" => "XML".to_string(),
        "swift" => "SWIFT".to_string(),
        "kt" | "kts" | "kotlin" => "KOTLIN".to_string(),
        "php" => "PHP".to_string(),
        "rb" | "ruby" => "RUBY".to_string(),
        "proto" | "protobuf" => "PROTOBUF".to_string(),
        "docker" | "dockerfile" => "DOCKERFILE".to_string(),
        "md" | "markdown" => "MARKDOWN".to_string(),
        "diff" | "patch" => "DIFF".to_string(),
        other => {
            let norm: String = other
                .chars()
                .map(|c| if c.is_ascii_alphanumeric() { c.to_ascii_uppercase() } else { '_' })
                .collect();
            let trimmed = norm.trim_matches('_');
            if trimmed.is_empty() {
                "PLAIN_TEXT".to_string()
            } else {
                trimmed.to_string()
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FencedCodeSegment {
    Text(String),
    Code { language: Option<String>, text: String },
}

/// Splits text/Markdown into prose segments and complete fenced code blocks.
pub fn split_fenced_code_segments(input: &str) -> Vec<FencedCodeSegment> {
    if !input.contains("```") && !input.contains("~~~") {
        return if input.is_empty() {
            Vec::new()
        } else {
            vec![FencedCodeSegment::Text(input.to_string())]
        };
    }
    let normalized = input.replace("\r\n", "\n");
    let lines: Vec<&str> = normalized.split('\n').collect();
    let mut out = Vec::new();
    let mut text_buf: Vec<&str> = Vec::new();
    let mut i = 0;

    let flush_text = |buf: &mut Vec<&str>, dest: &mut Vec<FencedCodeSegment>| {
        if buf.is_empty() {
            return;
        }
        let joined = buf.join("\n");
        if !joined.is_empty() {
            dest.push(FencedCodeSegment::Text(joined));
        }
        buf.clear();
    };

    while i < lines.len() {
        let line = lines[i];
        let trimmed_start = line.trim_start();
        let fence_char = if trimmed_start.starts_with("```") {
            Some('`')
        } else if trimmed_start.starts_with("~~~") {
            Some('~')
        } else {
            None
        };
        if let Some(fc) = fence_char {
            let fence_len = trimmed_start.chars().take_while(|&c| c == fc).count();
            let rest = trimmed_start[fence_len..].trim();
            let valid_info = rest
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '+' | '#' | '.' | '-'));
            if fence_len >= 3 && valid_info {
                let mut close_idx = None;
                for (j, candidate) in lines.iter().enumerate().skip(i + 1) {
                    let t = candidate.trim();
                    if t.len() >= fence_len && t.chars().all(|c| c == fc) {
                        close_idx = Some(j);
                        break;
                    }
                }
                if let Some(end) = close_idx {
                    flush_text(&mut text_buf, &mut out);
                    let lang = if rest.is_empty() {
                        None
                    } else {
                        Some(rest.to_string())
                    };
                    out.push(FencedCodeSegment::Code {
                        language: lang,
                        text: lines[i + 1..end].join("\n"),
                    });
                    i = end + 1;
                    continue;
                }
            }
        }
        text_buf.push(line);
        i += 1;
    }
    flush_text(&mut text_buf, &mut out);
    out
}

/// Normalizes prose Markdown for Feishu `post` `md` rendering.
pub fn normalize_lark_post_markdown(markdown: &str) -> String {
    let normalized = markdown.replace("\r\n", "\n");
    let has_top_heading = normalized.lines().any(|l| {
        let hashes = l.chars().take_while(|&c| c == '#').count();
        (1..=3).contains(&hashes) && l[hashes..].starts_with([' ', '\t'])
    });
    let rewritten: Vec<String> = normalized
        .lines()
        .map(|line| {
            if !has_top_heading {
                return line.to_string();
            }
            let hashes = line.chars().take_while(|&c| c == '#').count();
            if hashes == 1 && line[1..].starts_with([' ', '\t']) {
                format!("####{}", &line[1..])
            } else if (hashes == 2 || hashes == 3) && line[hashes..].starts_with([' ', '\t']) {
                format!("#####{}", &line[hashes..])
            } else {
                line.to_string()
            }
        })
        .collect();
    let mut spaced: Vec<String> = Vec::with_capacity(rewritten.len());
    for line in rewritten {
        if let Some(prev) = spaced.last() {
            let prev_h = prev.chars().take_while(|&c| c == '#').count();
            let cur_h = line.chars().take_while(|&c| c == '#').count();
            if (1..=6).contains(&prev_h)
                && prev[prev_h..].starts_with([' ', '\t'])
                && (1..=6).contains(&cur_h)
                && line[cur_h..].starts_with([' ', '\t'])
            {
                spaced.push(String::new());
            }
        }
        spaced.push(line);
    }
    let joined = spaced.join("\n");
    let mut compact = String::with_capacity(joined.len());
    let mut nl_run = 0usize;
    for ch in joined.chars() {
        if ch == '\n' {
            nl_run += 1;
            if nl_run <= 2 {
                compact.push(ch);
            }
        } else {
            nl_run = 0;
            compact.push(ch);
        }
    }
    compact.trim().to_string()
}

fn is_standalone_unicode_emoji_scalar(ch: char) -> bool {
    let cp = ch as u32;
    matches!(
        cp,
        0x2600..=0x27BF
            | 0x1F300..=0x1FAFF
            | 0x231A..=0x23FF
            | 0x2B50
            | 0x2B55
            | 0x203C
            | 0x2049
            | 0x25AA..=0x25FE
    )
}

fn is_emoji_modifier_or_joiner(ch: char) -> bool {
    let cp = ch as u32;
    cp == 0xFE0F || cp == 0x200D || (0x1F3FB..=0x1F3FF).contains(&cp)
}

fn emoji_animation_for_token(token: &str) -> &'static str {
    let lower = token.to_ascii_lowercase();
    if lower.contains("heart") || lower.contains("love") || lower.contains("kiss") || token == "❤️" || token == "❤" {
        "heartbeat"
    } else if lower.contains("wave") || lower.contains("clap") || lower.contains("applause") || token == "👏" || token == "👋" {
        "wave"
    } else if lower.contains("fire") || lower.contains("party") || lower.contains("gogo") || token == "🔥" || token == "🎉" || token == "🚀" {
        "sparkle"
    } else if lower.contains("angry") || lower.contains("sob") || lower.contains("cry") || token == "😡" || token == "😭" {
        "shake"
    } else if lower.contains("sleep") || lower.contains("coffee") || token == "😴" || token == "☕" {
        "float"
    } else {
        "bounce"
    }
}

/// Detects pure 1..3 emoji messages (Lark `[Tag]` tokens and/or Unicode emojis) across Lark channel events.
pub fn detect_standalone_big_emojis(text: &str) -> Option<Vec<ImBigEmojiItem>> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return None;
    }
    let mut items = Vec::new();
    let chars: Vec<char> = trimmed.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        let ch = chars[i];
        if ch.is_whitespace() {
            i += 1;
            continue;
        }
        if ch == '[' {
            let mut end = None;
            for (idx, &c) in chars.iter().enumerate().skip(i + 1) {
                if c == '[' || c == '\n' {
                    break;
                }
                if c == ']' {
                    end = Some(idx);
                    break;
                }
            }
            let close = end?;
            let inner: String = chars[i + 1..close].iter().collect();
            let inner_t = inner.trim();
            if inner_t.is_empty()
                || matches!(
                    inner_t,
                    "图片" | "文件" | "视频" | "语音" | "表情" | "卡片消息" | "非文本消息" | "富文本消息"
                )
            {
                return None;
            }
            items.push(ImBigEmojiItem {
                kind: "hd_lark".to_string(),
                token: inner_t.to_string(),
                raw: format!("[{inner_t}]"),
                label: inner_t.to_string(),
                animation: emoji_animation_for_token(inner_t).to_string(),
            });
            i = close + 1;
        } else if is_standalone_unicode_emoji_scalar(ch) {
            let start = i;
            i += 1;
            while i < chars.len()
                && (is_emoji_modifier_or_joiner(chars[i])
                    || (i > start
                        && chars[i - 1] == '\u{200D}'
                        && is_standalone_unicode_emoji_scalar(chars[i])))
            {
                i += 1;
            }
            let raw: String = chars[start..i].iter().collect();
            items.push(ImBigEmojiItem {
                kind: "unicode".to_string(),
                token: raw.clone(),
                raw: raw.clone(),
                label: raw.clone(),
                animation: emoji_animation_for_token(&raw).to_string(),
            });
        } else {
            return None;
        }
        if items.len() > 3 {
            return None;
        }
    }
    if (1..=3).contains(&items.len()) {
        Some(items)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_standalone_emojis_in_lark_and_unicode() {
        let single_lark = detect_standalone_big_emojis("[赞]").expect("single lark emoji");
        assert_eq!(single_lark.len(), 1);
        assert_eq!(single_lark[0].kind, "hd_lark");
        assert_eq!(single_lark[0].raw, "[赞]");

        let multi_unicode = detect_standalone_big_emojis("❤️ 🎉 🚀").expect("multi unicode");
        assert_eq!(multi_unicode.len(), 3);
        assert_eq!(multi_unicode[0].animation, "heartbeat");
        assert_eq!(multi_unicode[1].animation, "sparkle");

        assert!(detect_standalone_big_emojis("收到 👍").is_none());
        assert!(detect_standalone_big_emojis("123").is_none());
        assert!(detect_standalone_big_emojis("👍 👍 👍 👍").is_none());
        assert!(detect_standalone_big_emojis("[图片]").is_none());
    }
}
