use async_trait::async_trait;
use job_queue::ProactiveDeliverySink;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::cards::{CardTarget, LarkCardClient, build_markdown_card, build_status_card};

/// Routes scheduled / heartbeat proactive notifications to Lark chats or message threads.
pub struct LarkDeliverySink {
    cards: LarkCardClient,
}

impl LarkDeliverySink {
    pub fn new(cards: LarkCardClient) -> Self {
        Self { cards }
    }
}

#[derive(Deserialize)]
struct DeliveryPayload {
    title: Option<String>,
    text: Option<String>,
    markdown: Option<String>,
    status_badge: Option<String>,
    reply_to_message_id: Option<String>,
    #[serde(default)]
    prefer_card: bool,
}

#[async_trait]
impl ProactiveDeliverySink for LarkDeliverySink {
    async fn deliver(
        &self,
        _channel: &str,
        recipient: &str,
        body: Value,
        idempotency_key: &str,
    ) -> Result<Value, String> {
        let parsed: DeliveryPayload = serde_json::from_value(body.clone()).unwrap_or(DeliveryPayload {
            title: None,
            text: body.get("message").and_then(Value::as_str).map(ToString::to_string),
            markdown: None,
            status_badge: None,
            reply_to_message_id: None,
            prefer_card: false,
        });
        let target = match parsed.reply_to_message_id.filter(|id| !id.trim().is_empty()) {
            Some(message_id) => CardTarget::ReplyMessage { message_id },
            None => CardTarget::Chat {
                chat_id: recipient.to_string(),
            },
        };
        let content = parsed
            .markdown
            .or(parsed.text)
            .unwrap_or_else(|| body.to_string());

        if parsed.prefer_card || parsed.title.is_some() {
            let title = parsed.title.unwrap_or_else(|| "Notification".into());
            let card_json = match parsed.status_badge.as_deref() {
                Some(badge) if !badge.trim().is_empty() => build_status_card(&title, badge, &content),
                _ => build_markdown_card(&title, &content, false),
            };
            if let Ok(card_id) = self.cards.create_card(&card_json).await
                && let Ok(message_id) = self
                    .cards
                    .send_card_message(&target, &card_id, Some(idempotency_key))
                    .await
            {
                return Ok(json!({
                    "delivered": true,
                    "mode": "card",
                    "card_id": card_id,
                    "message_id": message_id,
                }));
            }
        }

        let message_id = self
            .cards
            .send_plain_text_message(&target, &content, Some(idempotency_key))
            .await
            .map_err(|err| err.to_string())?;
        Ok(json!({
            "delivered": true,
            "mode": "text",
            "message_id": message_id,
        }))
    }
}
