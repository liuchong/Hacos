use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::{LarkApiClient, LarkError};
use domain_proto::im::ImIdentityKind;

pub const DEFAULT_STREAM_MIN_INTERVAL_MS: u64 = 200;
const MAIN_ELEMENT_ID: &str = "main_text";

/// Builds a Lark CardKit 2.0 markdown card JSON structure.
pub fn build_markdown_card(title: &str, content: &str, streaming_mode: bool) -> Value {
    json!({
        "schema": "2.0",
        "header": {
            "title": {
                "tag": "plain_text",
                "content": title,
            },
        },
        "config": {
            "streaming_mode": streaming_mode,
            "summary": { "content": "" },
            "streaming_config": {
                "print_frequency_ms": { "default": 50 },
                "print_step": { "default": 2 },
                "print_strategy": "fast",
            },
        },
        "body": {
            "elements": [
                {
                    "tag": "markdown",
                    "content": content,
                    "element_id": MAIN_ELEMENT_ID,
                }
            ]
        }
    })
}

/// Builds a status summary CardKit 2.0 card (for proactive notifications or alerts).
pub fn build_status_card(title: &str, status_badge: &str, markdown_body: &str) -> Value {
    let body = if status_badge.trim().is_empty() {
        markdown_body.to_string()
    } else {
        format!("**[{status_badge}]**\n\n{markdown_body}")
    };
    build_markdown_card(title, &body, false)
}

/// Builds a structured PR review notification card in CardKit 2.0 format.
pub fn build_pr_review_card(
    repository: &str,
    pr_number: u64,
    summary: &str,
    blockers: usize,
    warnings: usize,
    pr_url: Option<&str>,
) -> Value {
    let mut text = format!(
        "**Repository**: `{repository}`\n**Pull Request**: #{pr_number}\n**Blockers**: {blockers} | **Warnings**: {warnings}\n\n{summary}"
    );
    if let Some(url) = pr_url.filter(|u| !u.trim().is_empty()) {
        text.push_str(&format!("\n\n[Open Pull Request]({url})"));
    }
    build_markdown_card(&format!("PR Review #{pr_number}"), &text, false)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeliveryReceipt {
    pub message_id: String,
    pub card_id: Option<String>,
    pub used_fallback_text: bool,
    pub update_count: usize,
}

#[derive(Debug, Clone)]
pub enum CardTarget {
    ReplyMessage { message_id: String },
    Chat { chat_id: String },
}

/// HTTP wrapper over Lark CardKit v1 + IM fallback endpoints.
#[derive(Clone)]
pub struct LarkCardClient {
    http: Client,
    api_origin: String,
    client: Arc<LarkApiClient>,
    connection_id: String,
    identity: ImIdentityKind,
}

impl LarkCardClient {
    pub fn new(
        api_origin: impl Into<String>,
        client: Arc<LarkApiClient>,
        connection_id: impl Into<String>,
        identity: ImIdentityKind,
    ) -> Result<Self, LarkError> {
        let http = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(10))
            .build()
            .map_err(|err| LarkError::Http(err.to_string()))?;
        Ok(Self {
            http,
            api_origin: api_origin.into().trim_end_matches('/').to_string(),
            client,
            connection_id: connection_id.into(),
            identity,
        })
    }

    async fn bearer(&self) -> Result<String, LarkError> {
        self.client
            .resolve_bearer_token(&self.connection_id, self.identity)
            .await
    }

    async fn post_json(&self, path: &str, body: &Value) -> Result<Value, LarkError> {
        let token = self.bearer().await?;
        let url = format!("{}{}", self.api_origin, path);
        let resp = self
            .http
            .post(&url)
            .bearer_auth(token)
            .json(body)
            .send()
            .await
            .map_err(|err| LarkError::Http(err.to_string()))?;
        let status = resp.status();
        let data: Value = resp
            .json()
            .await
            .map_err(|err| LarkError::Codec(err.to_string()))?;
        check_lark_response(status.is_success(), &data)?;
        Ok(data)
    }

    async fn put_json(&self, path: &str, body: &Value) -> Result<Value, LarkError> {
        let token = self.bearer().await?;
        let url = format!("{}{}", self.api_origin, path);
        let resp = self
            .http
            .put(&url)
            .bearer_auth(token)
            .json(body)
            .send()
            .await
            .map_err(|err| LarkError::Http(err.to_string()))?;
        let status = resp.status();
        let data: Value = resp
            .json()
            .await
            .map_err(|err| LarkError::Codec(err.to_string()))?;
        check_lark_response(status.is_success(), &data)?;
        Ok(data)
    }

    async fn patch_json(&self, path: &str, body: &Value) -> Result<Value, LarkError> {
        let token = self.bearer().await?;
        let url = format!("{}{}", self.api_origin, path);
        let resp = self
            .http
            .patch(&url)
            .bearer_auth(token)
            .json(body)
            .send()
            .await
            .map_err(|err| LarkError::Http(err.to_string()))?;
        let status = resp.status();
        let data: Value = resp
            .json()
            .await
            .map_err(|err| LarkError::Codec(err.to_string()))?;
        check_lark_response(status.is_success(), &data)?;
        Ok(data)
    }

    pub async fn create_card(&self, card_json: &Value) -> Result<String, LarkError> {
        let body = json!({
            "type": "card_json",
            "data": serde_json::to_string(card_json).map_err(|err| LarkError::Codec(err.to_string()))?,
        });
        let data = self.post_json("/open-apis/cardkit/v1/cards", &body).await?;
        data.pointer("/data/card_id")
            .and_then(Value::as_str)
            .filter(|id| !id.trim().is_empty())
            .map(ToString::to_string)
            .ok_or_else(|| LarkError::Codec("missing card_id in CardKit create response".into()))
    }

    pub async fn update_card_element(
        &self,
        card_id: &str,
        element_id: &str,
        content: &str,
        sequence: u64,
    ) -> Result<(), LarkError> {
        let path = format!("/open-apis/cardkit/v1/cards/{card_id}/elements/{element_id}/content");
        let body = json!({
            "content": content,
            "sequence": sequence,
        });
        let _ = self.put_json(&path, &body).await?;
        Ok(())
    }

    pub async fn close_streaming_card(
        &self,
        card_id: &str,
        sequence: u64,
        summary: Option<&str>,
    ) -> Result<(), LarkError> {
        let mut config = serde_json::Map::new();
        config.insert("streaming_mode".into(), json!(false));
        if let Some(summary) = summary.filter(|s| !s.trim().is_empty()) {
            let trimmed: String = summary.chars().take(200).collect();
            config.insert("summary".into(), json!({ "content": trimmed }));
        }
        let settings = serde_json::to_string(&json!({ "config": config }))
            .map_err(|err| LarkError::Codec(err.to_string()))?;
        let path = format!("/open-apis/cardkit/v1/cards/{card_id}/settings");
        let body = json!({
            "settings": settings,
            "sequence": sequence,
            "uuid": Uuid::new_v4().simple().to_string(),
        });
        let _ = self.patch_json(&path, &body).await?;
        Ok(())
    }

    pub async fn send_card_message(
        &self,
        target: &CardTarget,
        card_id: &str,
        idempotency_key: Option<&str>,
    ) -> Result<String, LarkError> {
        let content = serde_json::to_string(&json!({
            "type": "card",
            "data": { "card_id": card_id },
        }))
        .map_err(|err| LarkError::Codec(err.to_string()))?;
        self.send_im_payload(target, "interactive", &content, idempotency_key)
            .await
    }

    pub async fn send_plain_text_message(
        &self,
        target: &CardTarget,
        text: &str,
        idempotency_key: Option<&str>,
    ) -> Result<String, LarkError> {
        let content = serde_json::to_string(&json!({ "text": text }))
            .map_err(|err| LarkError::Codec(err.to_string()))?;
        self.send_im_payload(target, "text", &content, idempotency_key)
            .await
    }

    async fn send_im_payload(
        &self,
        target: &CardTarget,
        msg_type: &str,
        content: &str,
        idempotency_key: Option<&str>,
    ) -> Result<String, LarkError> {
        let mut payload = serde_json::Map::new();
        payload.insert("msg_type".into(), json!(msg_type));
        payload.insert("content".into(), json!(content));
        if let Some(uuid) = idempotency_key.filter(|k| !k.trim().is_empty()) {
            let bounded: String = uuid.chars().take(50).collect();
            payload.insert("uuid".into(), json!(bounded));
        }
        let path = match target {
            CardTarget::ReplyMessage { message_id } => {
                format!("/open-apis/im/v1/messages/{message_id}/reply")
            }
            CardTarget::Chat { chat_id } => {
                payload.insert("receive_id".into(), json!(chat_id));
                "/open-apis/im/v1/messages?receive_id_type=chat_id".to_string()
            }
        };
        let resp = self.post_json(&path, &Value::Object(payload)).await?;
        resp.pointer("/data/message_id")
            .and_then(Value::as_str)
            .map(ToString::to_string)
            .ok_or_else(|| LarkError::Codec("missing message_id in IM send response".into()))
    }
}

/// Manages a streaming CardKit session enforcing `>= 200ms` update cadence and plain-text fallback.
pub struct StreamingCardController {
    client: LarkCardClient,
    target: CardTarget,
    title: String,
    min_interval: Duration,
    card_id: Option<String>,
    message_id: Option<String>,
    sequence: u64,
    accumulated: String,
    dirty: bool,
    last_flush_at: Option<Instant>,
    flush_instants: Vec<Instant>,
    fell_back_to_text: bool,
}

impl StreamingCardController {
    pub fn new(
        client: LarkCardClient,
        target: CardTarget,
        title: impl Into<String>,
        min_interval: Duration,
    ) -> Self {
        let floor = Duration::from_millis(DEFAULT_STREAM_MIN_INTERVAL_MS);
        Self {
            client,
            target,
            title: title.into(),
            min_interval: min_interval.max(floor),
            card_id: None,
            message_id: None,
            sequence: 0,
            accumulated: String::new(),
            dirty: false,
            last_flush_at: None,
            flush_instants: Vec::new(),
            fell_back_to_text: false,
        }
    }

    pub fn card_id(&self) -> Option<&str> {
        self.card_id.as_deref()
    }

    pub fn flush_instants(&self) -> &[Instant] {
        &self.flush_instants
    }

    pub fn fell_back_to_text(&self) -> bool {
        self.fell_back_to_text
    }

    fn next_seq(&mut self) -> u64 {
        self.sequence = self.sequence.saturating_add(1);
        self.sequence
    }

    pub async fn start(&mut self, initial_text: &str) -> Result<(), LarkError> {
        let card = build_markdown_card(&self.title, initial_text, true);
        match self.client.create_card(&card).await {
            Ok(card_id) => match self.client.send_card_message(&self.target, &card_id, None).await {
                Ok(message_id) => {
                    self.card_id = Some(card_id);
                    self.message_id = Some(message_id);
                    self.accumulated = initial_text.to_string();
                    self.last_flush_at = Some(Instant::now());
                    Ok(())
                }
                Err(_) => {
                    self.fell_back_to_text = true;
                    self.accumulated = initial_text.to_string();
                    Ok(())
                }
            },
            Err(_) => {
                self.fell_back_to_text = true;
                self.accumulated = initial_text.to_string();
                Ok(())
            }
        }
    }

    /// Appends a streaming delta and flushes to CardKit only if `>= min_interval` has elapsed.
    pub async fn push_delta(&mut self, delta: &str) -> Result<bool, LarkError> {
        if delta.is_empty() {
            return Ok(false);
        }
        self.accumulated.push_str(delta);
        self.dirty = true;
        if self.fell_back_to_text {
            return Ok(false);
        }
        let elapsed_ok = match self.last_flush_at {
            Some(prev) => prev.elapsed() >= self.min_interval,
            None => true,
        };
        if !elapsed_ok {
            return Ok(false);
        }
        self.flush_card_now().await
    }

    async fn flush_card_now(&mut self) -> Result<bool, LarkError> {
        let Some(card_id) = self.card_id.clone() else {
            self.fell_back_to_text = true;
            return Ok(false);
        };
        let seq = self.next_seq();
        match self
            .client
            .update_card_element(&card_id, MAIN_ELEMENT_ID, &self.accumulated, seq)
            .await
        {
            Ok(()) => {
                let now = Instant::now();
                self.last_flush_at = Some(now);
                self.flush_instants.push(now);
                self.dirty = false;
                Ok(true)
            }
            Err(_) => {
                self.fell_back_to_text = true;
                Ok(false)
            }
        }
    }

    /// Flushes any pending text (respecting `min_interval` before the final flush) and closes streaming mode.
    pub async fn finish(mut self, summary: Option<&str>) -> Result<DeliveryReceipt, LarkError> {
        if !self.fell_back_to_text {
            if self.dirty {
                if let Some(last) = self.last_flush_at {
                    let elapsed = last.elapsed();
                    if elapsed < self.min_interval {
                        tokio::time::sleep(self.min_interval.saturating_sub(elapsed)).await;
                    }
                }
                let _ = self.flush_card_now().await;
            }
            if !self.fell_back_to_text
                && let Some(card_id) = self.card_id.clone()
            {
                let seq = self.next_seq();
                if self
                    .client
                    .close_streaming_card(&card_id, seq, summary)
                    .await
                    .is_err()
                {
                    self.fell_back_to_text = true;
                }
            }
        }

        if self.fell_back_to_text {
            let text = if self.accumulated.trim().is_empty() {
                summary.unwrap_or("(empty)").to_string()
            } else {
                self.accumulated.clone()
            };
            let msg_id = self
                .client
                .send_plain_text_message(&self.target, &text, None)
                .await?;
            return Ok(DeliveryReceipt {
                message_id: msg_id,
                card_id: self.card_id,
                used_fallback_text: true,
                update_count: self.flush_instants.len(),
            });
        }

        Ok(DeliveryReceipt {
            message_id: self.message_id.unwrap_or_default(),
            card_id: self.card_id,
            used_fallback_text: false,
            update_count: self.flush_instants.len(),
        })
    }
}

fn check_lark_response(http_ok: bool, body: &Value) -> Result<(), LarkError> {
    let code = body.get("code").and_then(Value::as_i64).unwrap_or(0);
    if !http_ok || code != 0 {
        let msg = body
            .get("msg")
            .and_then(Value::as_str)
            .unwrap_or("lark card api error")
            .to_string();
        return Err(LarkError::Api {
            code: if code == 0 { -1 } else { code },
            msg,
        });
    }
    Ok(())
}
