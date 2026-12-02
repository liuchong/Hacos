use crate::types::{
    AcquireClaimInput, ClusterEventClaimRecord, IssueRemoteReplyTokenInput, MeshRouteOutcome,
    MeshSendInput, MeshTopologyNodeSummary, ReleaseClaimInput, RemoteReplyDispatchInput,
    RemoteReplyDispatchResponse, RemoteReplyTokenRecord, UpsertMeshTopologyInput,
    scrub_and_check_value,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::time::Duration;
use thiserror::Error;
use domain_proto::redaction::Redactor;

#[derive(Debug, Error)]
pub enum CollabClientError {
    #[error("transport error: {0}")]
    Transport(#[from] reqwest::Error),
    #[error("policy rejected ({status}): {message}")]
    Rejected { status: u16, message: String },
    #[error("hub server error ({status}): {message}")]
    ServerError { status: u16, message: String },
    #[error("protocol decode error: {0}")]
    Decode(String),
    #[error("outbound redaction guard blocked payload: {0}")]
    PolicyBlocked(String),
}

impl CollabClientError {
    /// Returns true when Relay transport or upstream availability failed and IM fallback is allowed.
    pub fn is_relay_unavailable(&self) -> bool {
        matches!(self, Self::Transport(_) | Self::ServerError { .. })
    }
}

#[derive(Clone, Debug)]
pub enum ClaimOutcome {
    Acquired(ClusterEventClaimRecord),
    Conflict(String),
}

#[derive(Clone, Debug)]
pub struct CollabHubClient {
    base_url: String,
    token: String,
    http: reqwest::Client,
}

#[derive(Deserialize)]
struct ErrorBody {
    #[serde(default)]
    error: String,
}

impl CollabHubClient {
    pub fn new(base_url: &str, bearer_token: &str) -> Self {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            base_url: base_url.trim_end_matches('/').to_owned(),
            token: bearer_token.to_owned(),
            http,
        }
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    async fn post_json<B: Serialize, R: DeserializeOwned>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<R, CollabClientError> {
        let url = format!("{}{}", self.base_url, path);
        let resp = self
            .http
            .post(&url)
            .bearer_auth(&self.token)
            .json(body)
            .send()
            .await?;
        let status = resp.status();
        let text = resp.text().await?;
        if status.is_success() {
            return serde_json::from_str(&text)
                .map_err(|e| CollabClientError::Decode(format!("{e}: {text}")));
        }
        let msg = serde_json::from_str::<ErrorBody>(&text)
            .ok()
            .map(|e| e.error)
            .filter(|m| !m.is_empty())
            .unwrap_or(text);
        if status.is_server_error() {
            Err(CollabClientError::ServerError {
                status: status.as_u16(),
                message: msg,
            })
        } else {
            Err(CollabClientError::Rejected {
                status: status.as_u16(),
                message: msg,
            })
        }
    }

    pub async fn send_mesh_envelope(
        &self,
        input: &MeshSendInput,
    ) -> Result<MeshRouteOutcome, CollabClientError> {
        #[derive(Deserialize)]
        struct Resp {
            outcome: MeshRouteOutcome,
        }
        let clean_payload =
            scrub_and_check_value(&input.payload).map_err(CollabClientError::PolicyBlocked)?;
        let clean_input = MeshSendInput {
            payload: clean_payload,
            ..input.clone()
        };
        let resp: Resp = self.post_json("/mesh/send", &clean_input).await?;
        Ok(resp.outcome)
    }

    pub async fn ack_mesh_mailbox(&self, envelope_id: &str) -> Result<bool, CollabClientError> {
        #[derive(Deserialize)]
        struct Resp {
            acked: bool,
        }
        let resp: Resp = self
            .post_json("/mesh/mailbox/ack", &json!({ "envelope_id": envelope_id }))
            .await?;
        Ok(resp.acked)
    }

    pub async fn acquire_cluster_claim(
        &self,
        input: &AcquireClaimInput,
    ) -> Result<ClaimOutcome, CollabClientError> {
        #[derive(Deserialize)]
        struct Resp {
            claim: ClusterEventClaimRecord,
        }
        let url = format!("{}/mesh/claims/acquire", self.base_url);
        let resp = self
            .http
            .post(&url)
            .bearer_auth(&self.token)
            .json(input)
            .send()
            .await?;
        let status = resp.status();
        let text = resp.text().await?;
        if status.is_success() {
            let parsed: Resp = serde_json::from_str(&text)
                .map_err(|e| CollabClientError::Decode(format!("{e}: {text}")))?;
            return Ok(ClaimOutcome::Acquired(parsed.claim));
        }
        let msg = serde_json::from_str::<ErrorBody>(&text)
            .ok()
            .map(|e| e.error)
            .filter(|m| !m.is_empty())
            .unwrap_or(text);
        if status.as_u16() == 409 {
            return Ok(ClaimOutcome::Conflict(msg));
        }
        if status.is_server_error() {
            Err(CollabClientError::ServerError {
                status: status.as_u16(),
                message: msg,
            })
        } else {
            Err(CollabClientError::Rejected {
                status: status.as_u16(),
                message: msg,
            })
        }
    }

    pub async fn release_cluster_claim(
        &self,
        input: &ReleaseClaimInput,
    ) -> Result<bool, CollabClientError> {
        #[derive(Deserialize)]
        struct Resp {
            released: bool,
        }
        let resp: Resp = self.post_json("/mesh/claims/release", input).await?;
        Ok(resp.released)
    }

    pub async fn report_topology(
        &self,
        input: &UpsertMeshTopologyInput,
    ) -> Result<MeshTopologyNodeSummary, CollabClientError> {
        #[derive(Deserialize)]
        struct Resp {
            node: MeshTopologyNodeSummary,
        }
        let serialized = serde_json::to_value(input)
            .map_err(|e| CollabClientError::Decode(e.to_string()))?;
        let scrubbed_val =
            scrub_and_check_value(&serialized).map_err(CollabClientError::PolicyBlocked)?;
        let clean_input: UpsertMeshTopologyInput = serde_json::from_value(scrubbed_val)
            .map_err(|e| CollabClientError::Decode(e.to_string()))?;
        let resp: Resp = self.post_json("/mesh/topology/report", &clean_input).await?;
        Ok(resp.node)
    }

    pub async fn fetch_topology_snapshot(
        &self,
    ) -> Result<Vec<MeshTopologyNodeSummary>, CollabClientError> {
        #[derive(Deserialize)]
        struct Resp {
            nodes: Vec<MeshTopologyNodeSummary>,
        }
        let resp: Resp = self
            .post_json("/mesh/topology/snapshot", &Value::Object(Default::default()))
            .await?;
        Ok(resp.nodes)
    }

    pub async fn issue_remote_reply_token(
        &self,
        input: &IssueRemoteReplyTokenInput,
    ) -> Result<RemoteReplyTokenRecord, CollabClientError> {
        #[derive(Deserialize)]
        struct Resp {
            token: RemoteReplyTokenRecord,
        }
        let resp: Resp = self.post_json("/mesh/remote-reply/issue", input).await?;
        Ok(resp.token)
    }

    pub async fn dispatch_remote_reply(
        &self,
        input: &RemoteReplyDispatchInput,
    ) -> Result<RemoteReplyDispatchResponse, CollabClientError> {
        if let Some(kind) = Redactor::detect_high_risk_secret(&input.text) {
            return Err(CollabClientError::PolicyBlocked(format!(
                "high-risk credential blocked ({kind})"
            )));
        }
        let clean_input = RemoteReplyDispatchInput {
            text: Redactor::redact_sensitive(&input.text),
            ..input.clone()
        };
        self.post_json("/mesh/remote-reply/dispatch", &clean_input)
            .await
    }
}
