//! Web snapshot fetcher, pure-Rust PDF reader (`lopdf`), minimal CDP client, webhook verifier, and sink.

use std::{
    net::IpAddr,
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use hmac::{Hmac, Mac};
use job_queue::ProactiveDeliverySink;
use llm_gateway::ToolDefinition;
use lopdf::Document;
use regex::Regex;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::Sha256;
use thiserror::Error;
use tokio_tungstenite::{connect_async, tungstenite::Message as WsMessage};
use tool_runtime::{RuntimeTool, ToolAccess, ToolContext, ToolError, ToolOutcome};
use url::{Host, Url};
use zeroize::Zeroizing;

const MAX_RESPONSE_BYTES: usize = 2 * 1024 * 1024;

#[derive(Debug, Error)]
pub enum WebError {
    #[error("url rejected by SSRF guard: {0}")]
    BlockedUrl(String),
    #[error("web http error: {0}")]
    Http(String),
    #[error("pdf extraction failed: {0}")]
    Pdf(String),
    #[error("cdp error: {0}")]
    Cdp(String),
    #[error("webhook signature invalid")]
    Unauthorized,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WebSnapshot {
    pub url: String,
    pub status: u16,
    pub title: String,
    pub text: String,
    pub truncated: bool,
}

/// Validates a target URL and blocks private/loopback/link-local addresses unless explicitly allowed for local testing.
pub fn validate_target_url(raw_url: &str, allow_loopback: bool) -> Result<Url, WebError> {
    let url: Url = raw_url
        .parse()
        .map_err(|err| WebError::BlockedUrl(format!("invalid url: {err}")))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(WebError::BlockedUrl("unsupported scheme".into()));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(WebError::BlockedUrl("credentials in URL are disallowed".into()));
    }
    let Some(host) = url.host() else {
        return Err(WebError::BlockedUrl("missing host".into()));
    };
    match host {
        Host::Domain(domain) => {
            let lower = domain.to_ascii_lowercase();
            let is_localhost = lower == "localhost" || lower.ends_with(".localhost");
            if is_localhost && !allow_loopback {
                return Err(WebError::BlockedUrl("localhost blocked".into()));
            }
            if lower.ends_with(".internal") || lower.ends_with(".local") {
                return Err(WebError::BlockedUrl("internal host blocked".into()));
            }
        }
        Host::Ipv4(ip) => check_ip(IpAddr::V4(ip), allow_loopback)?,
        Host::Ipv6(ip) => check_ip(IpAddr::V6(ip), allow_loopback)?,
    }
    Ok(url)
}

fn check_ip(ip: IpAddr, allow_loopback: bool) -> Result<(), WebError> {
    if ip.is_loopback() && allow_loopback {
        return Ok(());
    }
    let blocked = match ip {
        IpAddr::V4(v4) => {
            v4.is_private()
                || v4.is_loopback()
                || v4.is_link_local()
                || v4.is_broadcast()
                || v4.is_unspecified()
                || v4.is_multicast()
                || v4.octets()[0] == 100 && (64..=127).contains(&v4.octets()[1])
        }
        IpAddr::V6(v6) => {
            v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                || v6.is_unique_local()
                || v6.is_unicast_link_local()
        }
    };
    if blocked {
        return Err(WebError::BlockedUrl(format!("private or loopback IP {ip}")));
    }
    Ok(())
}

/// Fetches bounded HTML snapshots with SSRF checks.
#[derive(Clone)]
pub struct WebSnapshotFetcher {
    http: Client,
    allow_loopback: bool,
    max_bytes: usize,
}

impl WebSnapshotFetcher {
    pub fn new(allow_loopback: bool) -> Result<Self, WebError> {
        let http = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(15))
            .build()
            .map_err(|err| WebError::Http(err.to_string()))?;
        Ok(Self {
            http,
            allow_loopback,
            max_bytes: MAX_RESPONSE_BYTES,
        })
    }

    pub async fn fetch(&self, raw_url: &str) -> Result<WebSnapshot, WebError> {
        let url = validate_target_url(raw_url, self.allow_loopback)?;
        let mut resp = self
            .http
            .get(url.clone())
            .send()
            .await
            .map_err(|err| WebError::Http(err.to_string()))?;
        let status = resp.status().as_u16();
        let mut buf = Vec::new();
        let mut truncated = false;
        while let Some(chunk) = resp
            .chunk()
            .await
            .map_err(|err| WebError::Http(err.to_string()))?
        {
            if buf.len().saturating_add(chunk.len()) > self.max_bytes {
                let remaining = self.max_bytes.saturating_sub(buf.len());
                buf.extend_from_slice(&chunk[..remaining]);
                truncated = true;
                break;
            }
            buf.extend_from_slice(&chunk);
        }
        let html = String::from_utf8_lossy(&buf).into_owned();
        let title = extract_html_title(&html);
        let text = strip_html(&html);
        Ok(WebSnapshot {
            url: url.to_string(),
            status,
            title,
            text,
            truncated,
        })
    }
}

fn extract_html_title(html: &str) -> String {
    Regex::new(r"(?is)<title[^>]*>(.*?)</title>")
        .ok()
        .and_then(|re| re.captures(html))
        .and_then(|caps| caps.get(1))
        .map(|m| strip_html(m.as_str()))
        .unwrap_or_default()
}

fn strip_html(html: &str) -> String {
    let no_script = Regex::new(r"(?is)<script[^>]*>.*?</script>|<style[^>]*>.*?</style>")
        .map(|re| re.replace_all(html, " ").into_owned())
        .unwrap_or_else(|_| html.to_string());
    let no_tags = Regex::new(r"<[^>]+>")
        .map(|re| re.replace_all(&no_script, " ").into_owned())
        .unwrap_or(no_script);
    no_tags.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Extracts plain text across all pages of a PDF document using pure-Rust `lopdf`.
pub fn extract_pdf_text(pdf_bytes: &[u8]) -> Result<String, WebError> {
    let doc = Document::load_mem(pdf_bytes).map_err(|err| WebError::Pdf(err.to_string()))?;
    let pages = doc.get_pages();
    if pages.is_empty() {
        return Err(WebError::Pdf("document contains zero pages".into()));
    }
    let page_numbers: Vec<u32> = pages.keys().copied().collect();
    let text = doc
        .extract_text(&page_numbers)
        .map_err(|err| WebError::Pdf(err.to_string()))?;
    Ok(text.split_whitespace().collect::<Vec<_>>().join(" "))
}

/// Minimal Chrome DevTools Protocol (CDP) WebSocket JSON-RPC client.
pub struct CdpClient;

impl CdpClient {
    pub async fn eval(ws_url: &str, expression: &str) -> Result<Value, WebError> {
        let (mut stream, _) = connect_async(ws_url)
            .await
            .map_err(|err| WebError::Cdp(err.to_string()))?;
        let req = json!({
            "id": 1,
            "method": "Runtime.evaluate",
            "params": {
                "expression": expression,
                "returnByValue": true,
            }
        });
        stream
            .send(WsMessage::Text(req.to_string().into()))
            .await
            .map_err(|err| WebError::Cdp(err.to_string()))?;

        while let Some(frame) = stream.next().await {
            let msg = frame.map_err(|err| WebError::Cdp(err.to_string()))?;
            if let WsMessage::Text(text) = msg {
                let parsed: Value =
                    serde_json::from_str(&text).map_err(|err| WebError::Cdp(err.to_string()))?;
                if parsed.get("id").and_then(Value::as_i64) == Some(1) {
                    if let Some(err) = parsed.get("error") {
                        return Err(WebError::Cdp(err.to_string()));
                    }
                    return Ok(parsed.get("result").cloned().unwrap_or(Value::Null));
                }
            }
        }
        Err(WebError::Cdp("CDP socket closed without response".into()))
    }
}

/// Verifies an HMAC-SHA256 hex webhook signature (`sha256=<hex>` or raw `<hex>`).
pub fn verify_webhook_hmac(secret: &Zeroizing<Vec<u8>>, body: &[u8], header_sig: &str) -> bool {
    let sig_hex = header_sig.strip_prefix("sha256=").unwrap_or(header_sig);
    let Ok(provided) = hex::decode(sig_hex) else {
        return false;
    };
    let Ok(mut mac) = Hmac::<Sha256>::new_from_slice(secret.as_slice()) else {
        return false;
    };
    mac.update(body);
    mac.verify_slice(&provided).is_ok()
}

/// Delivers proactive JSON notifications to an outbound web callback endpoint.
pub struct WebDeliverySink {
    http: Client,
    endpoint: Url,
    secret: Option<Zeroizing<Vec<u8>>>,
}

impl WebDeliverySink {
    pub fn new(
        endpoint: Url,
        secret: Option<Zeroizing<Vec<u8>>>,
    ) -> Result<Self, WebError> {
        let http = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(10))
            .build()
            .map_err(|err| WebError::Http(err.to_string()))?;
        Ok(Self {
            http,
            endpoint,
            secret,
        })
    }
}

#[async_trait]
impl ProactiveDeliverySink for WebDeliverySink {
    async fn deliver(
        &self,
        _channel: &str,
        recipient: &str,
        body: Value,
        idempotency_key: &str,
    ) -> Result<Value, String> {
        let payload = serde_json::to_vec(&json!({
            "recipient": recipient,
            "idempotency_key": idempotency_key,
            "body": body,
        }))
        .map_err(|err| err.to_string())?;
        let mut req = self
            .http
            .post(self.endpoint.clone())
            .header("content-type", "application/json");
        if let Some(secret) = &self.secret
            && let Ok(mut mac) = Hmac::<Sha256>::new_from_slice(secret.as_slice())
        {
            mac.update(&payload);
            let sig = format!("sha256={}", hex::encode(mac.finalize().into_bytes()));
            req = req.header("x-web-signature-256", sig);
        }
        let resp = req.body(payload).send().await.map_err(|err| err.to_string())?;
        let status = resp.status();
        if !status.is_success() {
            return Err(format!("web webhook returned HTTP {status}"));
        }
        Ok(json!({ "delivered": true, "status": status.as_u16() }))
    }
}

pub struct WebReadTool {
    fetcher: Arc<WebSnapshotFetcher>,
}

impl WebReadTool {
    pub fn new(fetcher: Arc<WebSnapshotFetcher>) -> Self {
        Self { fetcher }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WebReadArgs {
    url: String,
}

#[async_trait]
impl RuntimeTool for WebReadTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "web_snapshot".into(),
            description: "Fetch a public HTTP/HTTPS web page safely into normalized text.".into(),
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
        let input: WebReadArgs = serde_json::from_value(args).map_err(|_| ToolError::Invalid)?;
        let snapshot = self
            .fetcher
            .fetch(&input.url)
            .await
            .map_err(|err| ToolError::Execution(err.to_string()))?;
        serde_json::to_value(snapshot)
            .map(ToolOutcome::value)
            .map_err(|err| ToolError::Execution(err.to_string()))
    }
}
