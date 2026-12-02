//! WeChat messaging gateway adapter, webhook verification, article parser, and delivery sink.

use std::{sync::Arc, time::Duration};

use agent_protocol::ChatScope;
use async_trait::async_trait;
use job_queue::ProactiveDeliverySink;
use llm_gateway::ToolDefinition;
use regex::Regex;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha1::{Digest, Sha1};
use thiserror::Error;
use tool_runtime::{RuntimeTool, ToolAccess, ToolContext, ToolError, ToolOutcome};
use url::Url;

#[derive(Debug, Error)]
pub enum WechatError {
    #[error("wechat webhook signature verification failed")]
    Unauthorized,
    #[error("invalid wechat payload: {0}")]
    Invalid(String),
    #[error("wechat http error: {0}")]
    Http(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InboundWechatMessage {
    pub msg_id: String,
    pub from_user: String,
    pub to_user: String,
    pub msg_type: String,
    pub content: String,
    pub scope: ChatScope,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WechatArticle {
    pub title: String,
    pub author: String,
    pub text: String,
}

/// Verifies standard WeChat Official Account SHA-1 signature over sorted `[token, timestamp, nonce]`.
pub fn verify_signature(token: &str, timestamp: &str, nonce: &str, signature: &str) -> bool {
    if token.is_empty() || timestamp.is_empty() || nonce.is_empty() || signature.len() != 40 {
        return false;
    }
    let mut parts = [token, timestamp, nonce];
    parts.sort_unstable();
    let mut hasher = Sha1::new();
    for part in parts {
        hasher.update(part.as_bytes());
    }
    let expected = hex::encode(hasher.finalize());
    constant_time_eq(
        expected.as_bytes(),
        signature.to_ascii_lowercase().as_bytes(),
    )
}

/// Parses an inbound XML or JSON WeChat message envelope and classifies `ChatScope`.
pub fn parse_inbound_message(raw: &str) -> Result<InboundWechatMessage, WechatError> {
    let trimmed = raw.trim();
    if trimmed.starts_with('{') {
        let value: Value =
            serde_json::from_str(trimmed).map_err(|err| WechatError::Invalid(err.to_string()))?;
        let from_user = value
            .get("from_user")
            .or_else(|| value.get("FromUserName"))
            .and_then(Value::as_str)
            .ok_or_else(|| WechatError::Invalid("missing from_user".into()))?
            .to_string();
        let to_user = value
            .get("to_user")
            .or_else(|| value.get("ToUserName"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let msg_type = value
            .get("msg_type")
            .or_else(|| value.get("MsgType"))
            .and_then(Value::as_str)
            .unwrap_or("text")
            .to_string();
        let content = value
            .get("content")
            .or_else(|| value.get("Content"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let msg_id = value
            .get("msg_id")
            .or_else(|| value.get("MsgId"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let chat_id = value
            .get("chat_id")
            .and_then(Value::as_str)
            .map(ToString::to_string);
        let scope = classify_wechat_scope(&from_user, chat_id.as_deref());
        return Ok(InboundWechatMessage {
            msg_id,
            from_user,
            to_user,
            msg_type,
            content,
            scope,
        });
    }

    let from_user = extract_xml_tag(trimmed, "FromUserName")
        .ok_or_else(|| WechatError::Invalid("missing FromUserName tag".into()))?;
    let to_user = extract_xml_tag(trimmed, "ToUserName").unwrap_or_default();
    let msg_type = extract_xml_tag(trimmed, "MsgType").unwrap_or_else(|| "text".into());
    let content = extract_xml_tag(trimmed, "Content").unwrap_or_default();
    let msg_id = extract_xml_tag(trimmed, "MsgId").unwrap_or_default();
    let chat_id = extract_xml_tag(trimmed, "ChatId");
    let scope = classify_wechat_scope(&from_user, chat_id.as_deref());

    Ok(InboundWechatMessage {
        msg_id,
        from_user,
        to_user,
        msg_type,
        content,
        scope,
    })
}

fn classify_wechat_scope(from_user: &str, chat_id: Option<&str>) -> ChatScope {
    if let Some(group_id) = chat_id.filter(|id| !id.trim().is_empty()) {
        ChatScope::PublicGroup {
            chat_id: group_id.to_string(),
        }
    } else if from_user.ends_with("@chatroom") {
        ChatScope::PublicGroup {
            chat_id: from_user.to_string(),
        }
    } else {
        ChatScope::P2P {
            owner: from_user.to_string(),
            chat_id: from_user.to_string(),
        }
    }
}

fn extract_xml_tag(xml: &str, tag: &str) -> Option<String> {
    let pattern = format!(
        r"(?s)<{0}>\s*(?:<!\[CDATA\[(.*?)\]\]>|([^<]*))\s*</{0}>",
        regex::escape(tag)
    );
    let re = Regex::new(&pattern).ok()?;
    let caps = re.captures(xml)?;
    caps.get(1)
        .or_else(|| caps.get(2))
        .map(|m| m.as_str().trim().to_string())
}

/// Extracts structured title, author, and clean readable body text from a WeChat article HTML page.
pub fn extract_article_markdown(html: &str) -> Result<WechatArticle, WechatError> {
    if html.trim().is_empty() {
        return Err(WechatError::Invalid("empty article HTML".into()));
    }
    let title = extract_first(
        html,
        r#"(?is)<h1[^>]*id=["']activity-name["'][^>]*>(.*?)</h1>"#,
    )
    .or_else(|| {
        extract_first(
            html,
            r#"(?is)<meta[^>]*property=["']og:title["'][^>]*content=["']([^"']+)["']"#,
        )
    })
    .or_else(|| extract_first(html, r#"(?is)<title[^>]*>(.*?)</title>"#))
    .unwrap_or_default();
    let author = extract_first(
        html,
        r#"(?is)<a[^>]*id=["']js_name["'][^>]*>(.*?)</a>"#,
    )
    .or_else(|| {
        extract_first(
            html,
            r#"(?is)<meta[^>]*name=["']author["'][^>]*content=["']([^"']+)["']"#,
        )
    })
    .unwrap_or_default();
    let body_fragment = extract_first(
        html,
        r#"(?is)<div[^>]*id=["']js_content["'][^>]*>(.*?)</div>\s*(?:<script|</section|</article|<div[^>]*id=["']js_tags)"#,
    )
    .unwrap_or_else(|| html.to_string());

    let text = clean_html_text(&body_fragment);
    if title.is_empty() && text.is_empty() {
        return Err(WechatError::Invalid("no readable article content found".into()));
    }
    Ok(WechatArticle { title, author, text })
}

fn extract_first(input: &str, pattern: &str) -> Option<String> {
    let re = Regex::new(pattern).ok()?;
    let caps = re.captures(input)?;
    for idx in 1..caps.len() {
        if let Some(m) = caps.get(idx) {
            let clean = clean_html_text(m.as_str());
            if !clean.is_empty() {
                return Some(clean);
            }
        }
    }
    None
}

fn clean_html_text(input: &str) -> String {
    let stripped_scripts = Regex::new(r"(?is)<script[^>]*>.*?</script>|<style[^>]*>.*?</style>")
        .map(|re| re.replace_all(input, " ").into_owned())
        .unwrap_or_else(|_| input.to_string());
    let tags = Regex::new(r"<[^>]+>")
        .map(|re| re.replace_all(&stripped_scripts, " ").into_owned())
        .unwrap_or(stripped_scripts);
    let collapsed = tags.split_whitespace().collect::<Vec<_>>().join(" ");
    collapsed
        .replace("&nbsp;", " ")
        .replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .trim()
        .to_string()
}

/// Outbound HTTP adapter for sending messages to a WeChat gateway endpoint.
#[derive(Clone)]
pub struct WechatClient {
    http: Client,
    api_origin: String,
    access_token: String,
}

impl WechatClient {
    pub fn new(
        api_origin: impl Into<String>,
        access_token: impl Into<String>,
    ) -> Result<Self, WechatError> {
        let parsed: Url = api_origin
            .into()
            .parse()
            .map_err(|err| WechatError::Invalid(format!("api_origin: {err}")))?;
        let http = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(10))
            .build()
            .map_err(|err| WechatError::Http(err.to_string()))?;
        Ok(Self {
            http,
            api_origin: parsed.as_str().trim_end_matches('/').to_string(),
            access_token: access_token.into(),
        })
    }

    pub async fn fetch_article(&self, article_url: &str) -> Result<WechatArticle, WechatError> {
        let resp = self
            .http
            .get(article_url)
            .send()
            .await
            .map_err(|err| WechatError::Http(err.to_string()))?;
        if !resp.status().is_success() {
            return Err(WechatError::Http(format!("status {}", resp.status())));
        }
        let html = resp
            .text()
            .await
            .map_err(|err| WechatError::Http(err.to_string()))?;
        extract_article_markdown(&html)
    }

    pub async fn send_text(&self, recipient: &str, text: &str) -> Result<Value, WechatError> {
        let url = format!(
            "{}/cgi-bin/message/custom/send?access_token={}",
            self.api_origin, self.access_token
        );
        let resp = self
            .http
            .post(&url)
            .json(&json!({
                "touser": recipient,
                "msgtype": "text",
                "text": { "content": text },
            }))
            .send()
            .await
            .map_err(|err| WechatError::Http(err.to_string()))?;
        let status = resp.status();
        let body: Value = resp
            .json()
            .await
            .map_err(|err| WechatError::Http(err.to_string()))?;
        let errcode = body.get("errcode").and_then(Value::as_i64).unwrap_or(0);
        if !status.is_success() || errcode != 0 {
            return Err(WechatError::Http(format!("wechat api error {body}")));
        }
        Ok(body)
    }
}

pub struct WechatDeliverySink {
    client: Arc<WechatClient>,
}

impl WechatDeliverySink {
    pub fn new(client: Arc<WechatClient>) -> Self {
        Self { client }
    }
}

#[async_trait]
impl ProactiveDeliverySink for WechatDeliverySink {
    async fn deliver(
        &self,
        _channel: &str,
        recipient: &str,
        body: Value,
        _idempotency_key: &str,
    ) -> Result<Value, String> {
        let text = body
            .get("text")
            .or_else(|| body.get("message"))
            .and_then(Value::as_str)
            .map(ToString::to_string)
            .unwrap_or_else(|| body.to_string());
        self.client
            .send_text(recipient, &text)
            .await
            .map_err(|err| err.to_string())
    }
}

pub struct WechatArticleReadTool {
    client: Arc<WechatClient>,
}

impl WechatArticleReadTool {
    pub fn new(client: Arc<WechatClient>) -> Self {
        Self { client }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadArticleArgs {
    url: String,
}

#[async_trait]
impl RuntimeTool for WechatArticleReadTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "wechat_read_article".into(),
            description: "Fetch and parse a public WeChat article URL into structured text."
                .into(),
            input_schema: json!({
                "type": "object",
                "properties": { "url": { "type": "string" } },
                "required": ["url"],
                "additionalProperties": false
            }),
        }
    }

    fn access(&self) -> ToolAccess {
        ToolAccess::ReadOnly
    }

    async fn invoke(&self, _context: &ToolContext, args: Value) -> Result<ToolOutcome, ToolError> {
        let input: ReadArticleArgs = serde_json::from_value(args).map_err(|_| ToolError::Invalid)?;
        let article = self
            .client
            .fetch_article(&input.url)
            .await
            .map_err(|err| ToolError::Execution(err.to_string()))?;
        serde_json::to_value(article)
            .map(ToolOutcome::value)
            .map_err(|err| ToolError::Execution(err.to_string()))
    }
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut diff = 0u8;
    for (a, b) in left.iter().zip(right.iter()) {
        diff |= a ^ b;
    }
    diff == 0
}
