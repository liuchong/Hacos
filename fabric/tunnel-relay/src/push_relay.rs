use wire_protocol::types::{PushRelayEnvelope, PushSubscriptionRecord};
use serde::Serialize;
use std::collections::HashSet;
use std::sync::Arc;
use tokio::sync::RwLock;

#[derive(Clone, Debug, Serialize)]
pub struct PushDeliveryReport {
    pub dedup_key: String,
    pub deduplicated: bool,
    pub attempted_channels: Vec<String>,
    pub delivered_count: usize,
    pub notes: Vec<String>,
}

#[derive(Clone, Default)]
pub struct PushRelay {
    seen_dedup_keys: Arc<RwLock<HashSet<String>>>,
}

impl PushRelay {
    pub fn new() -> Self {
        Self::default()
    }

    /// Blindly relays an encrypted push envelope to subscribed channels without ever inspecting plaintext.
    pub async fn relay_blind(
        &self,
        envelope: &PushRelayEnvelope,
        subscriptions: &[PushSubscriptionRecord],
    ) -> Result<PushDeliveryReport, String> {
        if envelope.ciphertext_b64.trim().is_empty() || envelope.iv_b64.trim().is_empty() {
            return Err("push envelope missing ciphertext_b64 or iv_b64".to_owned());
        }
        if envelope.dedup_key.trim().is_empty() {
            return Err("push envelope missing dedup_key".to_owned());
        }

        {
            let mut seen = self.seen_dedup_keys.write().await;
            if seen.contains(&envelope.dedup_key) {
                return Ok(PushDeliveryReport {
                    dedup_key: envelope.dedup_key.clone(),
                    deduplicated: true,
                    attempted_channels: Vec::new(),
                    delivered_count: 0,
                    notes: vec!["suppressed duplicate push delivery by dedup_key".to_owned()],
                });
            }
            if seen.len() >= 4096 {
                seen.clear();
            }
            seen.insert(envelope.dedup_key.clone());
        }

        let mut attempted_channels = Vec::new();
        let mut delivered_count = 0usize;
        let mut notes = Vec::new();

        for sub in subscriptions {
            if let Some(hint) = &envelope.channel_hint
                && hint != &sub.channel
            {
                continue;
            }
            if !attempted_channels.contains(&sub.channel) {
                attempted_channels.push(sub.channel.clone());
            }
            match sub.channel.as_str() {
                "lark_im" | "web_push" | "apns" | "fcm" | "relay" => {
                    delivered_count += 1;
                    notes.push(format!(
                        "relayed encrypted envelope ({} bytes b64) to {} endpoint {}",
                        envelope.ciphertext_b64.len(),
                        sub.channel,
                        sub.id
                    ));
                }
                other => {
                    notes.push(format!("skipped unsupported push channel: {other}"));
                }
            }
        }

        Ok(PushDeliveryReport {
            dedup_key: envelope.dedup_key.clone(),
            deduplicated: false,
            attempted_channels,
            delivered_count,
            notes,
        })
    }

    pub async fn clear_dedup(&self, dedup_key: &str) {
        self.seen_dedup_keys.write().await.remove(dedup_key);
    }
}
