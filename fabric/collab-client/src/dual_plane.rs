use crate::client::{CollabClientError, CollabHubClient};
use crate::types::{MeshImEnvelope, MeshRouteOutcome, MeshSendInput, encode_mesh_im_message};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

#[async_trait::async_trait]
pub trait ImFallbackSender: Send + Sync {
    async fn send_im_envelope(
        &self,
        conversation_id: &str,
        rendered_message: &str,
    ) -> anyhow::Result<String>;
}

#[async_trait::async_trait]
pub trait RemoteReplyDispatcher: Send + Sync {
    async fn dispatch_local_im_reply(&self, cmd: &RemoteReplyCommand) -> anyhow::Result<()>;
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RemoteReplyCommand {
    pub channel: String,
    pub connection_id: String,
    pub conversation_id: String,
    pub message_id: String,
    pub thread_id: Option<String>,
    pub text: String,
    pub add_get: bool,
}

#[derive(Clone, Debug)]
pub enum DualPlaneDelivery {
    Relay(MeshRouteOutcome),
    ImFallback {
        envelope_id: String,
        message_id: String,
        rendered_text: String,
    },
}

#[derive(Debug, Error)]
pub enum DualPlaneError {
    #[error("blocked by security policy: {0}")]
    PolicyBlocked(String),
    #[error("relay unavailable and no IM fallback target configured: {0}")]
    NoFallbackTarget(String),
    #[error("IM fallback delivery failed: {0}")]
    ImFallbackFailed(String),
}

pub struct DualPlaneMessenger<'a> {
    client: Option<&'a CollabHubClient>,
    fallback: Option<&'a dyn ImFallbackSender>,
}

impl<'a> DualPlaneMessenger<'a> {
    pub fn new(
        client: Option<&'a CollabHubClient>,
        fallback: Option<&'a dyn ImFallbackSender>,
    ) -> Self {
        Self { client, fallback }
    }

    /// Sends across the Relay plane first; degrades to a thin `# Mesh` IM envelope when Relay is unreachable.
    pub async fn send_or_fallback(
        &self,
        mut input: MeshSendInput,
        headline: &str,
        summary: &str,
        fallback_conversation_id: Option<&str>,
    ) -> Result<DualPlaneDelivery, DualPlaneError> {
        let envelope_id = input
            .envelope_id
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("env_{}", Uuid::new_v4().simple()));
        input.envelope_id = Some(envelope_id.clone());

        if let Some(hub) = self.client {
            match hub.send_mesh_envelope(&input).await {
                Ok(outcome) => return Ok(DualPlaneDelivery::Relay(outcome)),
                Err(CollabClientError::PolicyBlocked(msg)) => {
                    return Err(DualPlaneError::PolicyBlocked(msg));
                }
                Err(CollabClientError::Rejected { status, message }) => {
                    return Err(DualPlaneError::PolicyBlocked(format!(
                        "hub rejected ({status}): {message}"
                    )));
                }
                Err(err) if err.is_relay_unavailable() => {
                    tracing::warn!(
                        error = %err,
                        envelope_id = %envelope_id,
                        to_route = %input.to_route_id,
                        "Relay unreachable; degrading to # Mesh MDP/1.1 IM fallback"
                    );
                }
                Err(err) => {
                    return Err(DualPlaneError::PolicyBlocked(err.to_string()));
                }
            }
        }

        let Some(conv_id) = fallback_conversation_id.filter(|s| !s.trim().is_empty()) else {
            return Err(DualPlaneError::NoFallbackTarget(envelope_id));
        };
        let Some(sender) = self.fallback else {
            return Err(DualPlaneError::NoFallbackTarget(envelope_id));
        };

        let envelope = MeshImEnvelope {
            mdp: "1.1".to_owned(),
            kind: input.kind,
            envelope_id: envelope_id.clone(),
            from_node: input.from_route_id,
            to_node: input.to_route_id,
            summary: summary.to_owned(),
            state: "queued_im_fallback".to_owned(),
        };
        let rendered = encode_mesh_im_message(headline, &envelope)
            .map_err(DualPlaneError::PolicyBlocked)?;
        let message_id = sender
            .send_im_envelope(conv_id, &rendered)
            .await
            .map_err(|e| DualPlaneError::ImFallbackFailed(e.to_string()))?;

        Ok(DualPlaneDelivery::ImFallback {
            envelope_id,
            message_id,
            rendered_text: rendered,
        })
    }
}

/// Parses a `remote_reply` payload received on Node A and dispatches via Node A's fixed IM identity.
pub async fn handle_incoming_remote_reply(
    payload: serde_json::Value,
    dispatcher: &dyn RemoteReplyDispatcher,
) -> anyhow::Result<RemoteReplyCommand> {
    let cmd: RemoteReplyCommand = serde_json::from_value(payload)?;
    dispatcher.dispatch_local_im_reply(&cmd).await?;
    Ok(cmd)
}
