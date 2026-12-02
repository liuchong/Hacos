use std::collections::BTreeSet;

use agent_protocol::ChatScope;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::LarkError;

const MAX_WEBHOOK_SKEW_SECS: u64 = 300;

#[derive(Debug, Clone, Default)]
pub struct LarkWebhookConfig {
    pub verification_token: Option<String>,
    pub encrypt_key: Option<String>,
    /// Server-side authoritative allowlist for group chats marked as privacy groups.
    pub privacy_groups: BTreeSet<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum LarkWebhookOutcome {
    Challenge { challenge: String },
    InboundMessage(InboundLarkMessage),
    Ignored { event_type: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InboundLarkMessage {
    pub event_id: String,
    pub message_id: String,
    pub chat_id: String,
    pub sender_open_id: String,
    pub is_human: bool,
    pub scope: ChatScope,
    pub text: String,
}

/// Verifies Lark webhook authenticity and stamps an immutable `ChatScope` from signed metadata.
pub struct LarkWebhookVerifier {
    config: LarkWebhookConfig,
}

impl LarkWebhookVerifier {
    pub fn new(config: LarkWebhookConfig) -> Self {
        Self { config }
    }

    pub fn verify_and_classify(
        &self,
        headers: &[(String, String)],
        raw_body: &[u8],
        now_secs: u64,
    ) -> Result<LarkWebhookOutcome, LarkError> {
        if let Some(encrypt_key) = self
            .config
            .encrypt_key
            .as_deref()
            .filter(|k| !k.is_empty())
        {
            let timestamp = header_value(headers, "x-lark-request-timestamp").ok_or_else(|| {
                LarkError::Codec("missing x-lark-request-timestamp header".into())
            })?;
            let nonce = header_value(headers, "x-lark-request-nonce")
                .ok_or_else(|| LarkError::Codec("missing x-lark-request-nonce header".into()))?;
            let signature = header_value(headers, "x-lark-signature")
                .ok_or_else(|| LarkError::Codec("missing x-lark-signature header".into()))?;
            let ts = timestamp
                .parse::<u64>()
                .map_err(|_| LarkError::Codec("invalid webhook timestamp".into()))?;
            if ts.abs_diff(now_secs) > MAX_WEBHOOK_SKEW_SECS {
                return Err(LarkError::Codec("expired lark webhook timestamp".into()));
            }
            let expected = compute_lark_signature(timestamp, nonce, encrypt_key, raw_body);
            if !constant_time_eq(expected.as_bytes(), signature.to_ascii_lowercase().as_bytes()) {
                return Err(LarkError::Api {
                    code: 401,
                    msg: "invalid lark webhook signature".into(),
                });
            }
        }

        let payload: Value =
            serde_json::from_slice(raw_body).map_err(|err| LarkError::Codec(err.to_string()))?;

        if let Some(expected_token) = self
            .config
            .verification_token
            .as_deref()
            .filter(|t| !t.is_empty())
        {
            let token = payload
                .pointer("/header/token")
                .or_else(|| payload.get("token"))
                .and_then(Value::as_str)
                .unwrap_or("");
            if !constant_time_eq(expected_token.as_bytes(), token.as_bytes()) {
                return Err(LarkError::Api {
                    code: 401,
                    msg: "invalid lark verification token".into(),
                });
            }
        }

        if let Some(challenge) = payload
            .get("challenge")
            .and_then(Value::as_str)
            .filter(|_| payload.get("type").and_then(Value::as_str) == Some("url_verification"))
        {
            return Ok(LarkWebhookOutcome::Challenge {
                challenge: challenge.to_string(),
            });
        }

        let event_type = payload
            .pointer("/header/event_type")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        if event_type != "im.message.receive_v1" {
            return Ok(LarkWebhookOutcome::Ignored { event_type });
        }

        let event_id = payload
            .pointer("/header/event_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let chat_id = payload
            .pointer("/event/message/chat_id")
            .and_then(Value::as_str)
            .ok_or_else(|| LarkError::Codec("missing event.message.chat_id".into()))?
            .to_string();
        let message_id = payload
            .pointer("/event/message/message_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let chat_type = payload
            .pointer("/event/message/chat_type")
            .and_then(Value::as_str)
            .unwrap_or("group");
        let sender_type = payload
            .pointer("/event/sender/sender_type")
            .and_then(Value::as_str)
            .unwrap_or("app");
        let sender_open_id = payload
            .pointer("/event/sender/sender_id/open_id")
            .or_else(|| payload.pointer("/event/sender/sender_id/user_id"))
            .and_then(Value::as_str)
            .ok_or_else(|| LarkError::Codec("missing event.sender.sender_id".into()))?
            .to_string();

        let scope = classify_chat_scope(
            chat_type,
            &chat_id,
            &sender_open_id,
            &self.config.privacy_groups,
        );

        let content_raw = payload
            .pointer("/event/message/content")
            .and_then(Value::as_str)
            .unwrap_or("{}");
        let content_json: Value = serde_json::from_str(content_raw).unwrap_or_else(|_| json!({}));
        let text = content_json
            .get("text")
            .and_then(Value::as_str)
            .unwrap_or(content_raw)
            .to_string();

        Ok(LarkWebhookOutcome::InboundMessage(InboundLarkMessage {
            event_id,
            message_id,
            chat_id,
            sender_open_id,
            is_human: sender_type.eq_ignore_ascii_case("user"),
            scope,
            text,
        }))
    }
}

pub fn compute_lark_signature(timestamp: &str, nonce: &str, encrypt_key: &str, body: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(timestamp.as_bytes());
    hasher.update(nonce.as_bytes());
    hasher.update(encrypt_key.as_bytes());
    hasher.update(body);
    hex::encode(hasher.finalize())
}

fn classify_chat_scope(
    chat_type: &str,
    chat_id: &str,
    sender_open_id: &str,
    privacy_groups: &BTreeSet<String>,
) -> ChatScope {
    if chat_type.eq_ignore_ascii_case("p2p") {
        ChatScope::P2P {
            owner: sender_open_id.to_string(),
            chat_id: chat_id.to_string(),
        }
    } else if privacy_groups.contains(chat_id) {
        ChatScope::PrivacyGroup {
            chat_id: chat_id.to_string(),
        }
    } else {
        ChatScope::PublicGroup {
            chat_id: chat_id.to_string(),
        }
    }
}

fn header_value<'a>(headers: &'a [(String, String)], target: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(target))
        .map(|(_, v)| v.as_str())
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
