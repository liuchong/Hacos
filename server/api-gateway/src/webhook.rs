use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
};

use agent_protocol::ChatScope;
use axum::http::HeaderMap;
use hmac::{Hmac, Mac};
use personal_vault::{PrincipalKind, VerifiedWebhook};
use serde::Deserialize;
use sha2::Sha256;
use state_store::StateDatabase;
use zeroize::Zeroizing;

use crate::{GatewayError, GatewayPrincipal};

const EXPIRE_SECONDS: u64 = 2 * 60 * 60;

pub struct WebhookVerifier {
    secrets: BTreeMap<String, Zeroizing<Vec<u8>>>,
    recent: Mutex<HashMap<(String, String), Arc<VerifiedWebhook>>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Event {
    event_id: String,
    actor: String,
    actor_kind: ActorKind,
    chat_id: String,
    chat_kind: ChatKind,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum ActorKind {
    Human,
    Application,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum ChatKind {
    Direct,
    PublicGroup,
    PrivacyGroup,
}

impl WebhookVerifier {
    pub fn new(secrets: BTreeMap<String, Zeroizing<Vec<u8>>>) -> Result<Self, GatewayError> {
        if secrets
            .iter()
            .any(|(name, key)| !identifier(name) || key.len() < 32)
        {
            return Err(GatewayError::Invalid);
        }
        Ok(Self {
            secrets,
            recent: Mutex::default(),
        })
    }

    pub async fn receive(
        &self,
        db: &StateDatabase,
        channel: &str,
        headers: &HeaderMap,
        body: &[u8],
        now: u64,
    ) -> Result<bool, GatewayError> {
        let secret = self
            .secrets
            .get(channel)
            .ok_or(GatewayError::Unauthorized)?;
        let stamp = headers
            .get("x-event-timestamp")
            .and_then(|value| value.to_str().ok())
            .ok_or(GatewayError::Unauthorized)?;
        let signed_at = stamp
            .parse::<u64>()
            .map_err(|_| GatewayError::Unauthorized)?;
        if signed_at.abs_diff(now) > 60 {
            return Err(GatewayError::Unauthorized);
        }
        let signature = headers
            .get("x-event-signature")
            .and_then(|value| value.to_str().ok())
            .ok_or(GatewayError::Unauthorized)?;
        if signature.len() != 64 {
            return Err(GatewayError::Unauthorized);
        }
        let signature = hex::decode(signature).map_err(|_| GatewayError::Unauthorized)?;
        let mut mac =
            Hmac::<Sha256>::new_from_slice(secret).map_err(|_| GatewayError::Unauthorized)?;
        mac.update(channel.as_bytes());
        mac.update(b"\n");
        mac.update(stamp.as_bytes());
        mac.update(b"\n");
        mac.update(body);
        mac.verify_slice(&signature)
            .map_err(|_| GatewayError::Unauthorized)?;
        let event: Event = serde_json::from_slice(body).map_err(|_| GatewayError::Invalid)?;
        if !identifier(&event.event_id) || !identifier(&event.actor) || !identifier(&event.chat_id)
        {
            return Err(GatewayError::Invalid);
        }
        let result = sqlx::query(
            "INSERT INTO channel_event(channel,event_id,account,received_at)
            VALUES($1,$2,$3,$4) ON CONFLICT(channel,event_id) DO NOTHING",
        )
        .bind(channel)
        .bind(&event.event_id)
        .bind(&event.actor)
        .bind(i64::try_from(now).map_err(|_| GatewayError::Invalid)?)
        .execute(db.pool())
        .await
        .map_err(|_| GatewayError::Storage)?;
        if result.rows_affected() == 0 {
            return Ok(false);
        }
        let principal_kind = match event.actor_kind {
            ActorKind::Human => PrincipalKind::Human,
            ActorKind::Application => PrincipalKind::Application,
        };
        let scope = match event.chat_kind {
            ChatKind::Direct => ChatScope::P2P {
                owner: event.actor.clone(),
                chat_id: event.chat_id,
            },
            ChatKind::PublicGroup => ChatScope::PublicGroup {
                chat_id: event.chat_id,
            },
            ChatKind::PrivacyGroup => ChatScope::PrivacyGroup {
                chat_id: event.chat_id,
            },
        };
        let mut recent = self
            .recent
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if recent.len() >= 8192 {
            recent.retain(|_, proof| now.saturating_sub(proof.issued_at) <= EXPIRE_SECONDS);
            if recent.len() >= 8192 {
                return Err(GatewayError::Unavailable);
            }
        }
        recent.insert(
            (channel.to_owned(), event.event_id),
            Arc::new(VerifiedWebhook {
                scope,
                principal: event.actor,
                kind: principal_kind,
                issued_at: signed_at.min(now),
            }),
        );
        Ok(true)
    }

    pub(crate) fn proof(
        &self,
        auth: &GatewayPrincipal,
        channel: &str,
        event: &str,
        now: u64,
    ) -> Result<Arc<VerifiedWebhook>, GatewayError> {
        self.recent
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&(channel.to_owned(), event.to_owned()))
            .filter(|proof| {
                proof.principal == auth.id
                    && proof.scope == auth.chat
                    && now
                        .checked_sub(proof.issued_at)
                        .is_some_and(|age| age <= EXPIRE_SECONDS)
            })
            .cloned()
            .ok_or(GatewayError::Denied)
    }
}

fn identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|part| part.is_ascii_alphanumeric() || matches!(part, b'-' | b'_' | b'.' | b'@'))
}
