use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;
use crate::store::{MeshStore, StoreError};
use domain_proto::mesh::{BusyPolicy, DispatchContext};
use domain_proto::Redactor;

#[derive(Debug, Error)]
pub enum InternalBridgeError {
    #[error("store error: {0}")]
    Store(#[from] StoreError),
    #[error("blocked outbound secret: {0}")]
    BlockedSecret(&'static str),
    #[error("target session not found: {0}")]
    SessionNotFound(String),
    #[error("busy_input_unsupported: target session '{0}' does not support mid-turn steer")]
    BusyInputUnsupported(String),
    #[error("target session '{0}' rejected input while busy")]
    BusyRejected(String),
    #[error("internal transport error: {0}")]
    Transport(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InternalSessionInfo {
    pub session_id: String,
    pub title: String,
    pub directory: String,
    pub harness_id: String,
    pub mid_turn_steer: bool,
    pub busy: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_session_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InternalSendRequest {
    pub from_agent_id: String,
    pub to_session_id: String,
    pub text: String,
    pub busy_policy: BusyPolicy,
    pub root_delivery_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reply_context_id: Option<String>,
    pub summary: String,
    pub payload_json: Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InternalSendResult {
    pub mode: InternalSendOutcome,
    pub dispatch_context_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InternalSendOutcome {
    Immediate,
    Steered,
    Queued,
}

#[async_trait]
pub trait InternalSessionTransport: Send + Sync {
    async fn list_sessions(&self) -> Result<Vec<InternalSessionInfo>, InternalBridgeError>;
    async fn get_session(
        &self,
        session_id: &str,
    ) -> Result<Option<InternalSessionInfo>, InternalBridgeError>;
    async fn deliver_immediate(
        &self,
        session_id: &str,
        text: &str,
        dispatch_context_id: &str,
    ) -> Result<(), InternalBridgeError>;
    async fn deliver_steer(
        &self,
        session_id: &str,
        text: &str,
        dispatch_context_id: &str,
    ) -> Result<(), InternalBridgeError>;
    async fn deliver_queue(
        &self,
        session_id: &str,
        text: &str,
        dispatch_context_id: &str,
    ) -> Result<(), InternalBridgeError>;
}

pub struct LoopbackHttpSessionTransport {
    base_url: String,
    auth_header: Option<String>,
    http: reqwest::Client,
}

impl LoopbackHttpSessionTransport {
    pub fn new(base_url: String, auth_header: Option<String>) -> Result<Self, InternalBridgeError> {
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| InternalBridgeError::Transport(e.to_string()))?;
        Ok(Self {
            base_url: base_url.trim_end_matches('/').to_string(),
            auth_header,
            http,
        })
    }

    async fn post_deliver(
        &self,
        session_id: &str,
        delivery_mode: &str,
        text: &str,
        dispatch_context_id: &str,
    ) -> Result<(), InternalBridgeError> {
        let url = format!("{}/api/session/{session_id}/message", self.base_url);
        let mut req = self.http.post(&url).json(&json!({
            "mode": delivery_mode,
            "text": text,
            "dispatchContextId": dispatch_context_id,
        }));
        if let Some(auth) = &self.auth_header {
            req = req.header("authorization", auth);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| InternalBridgeError::Transport(e.to_string()))?;
        if !resp.status().is_success() {
            return Err(InternalBridgeError::Transport(format!(
                "loopback session POST {url} returned {}",
                resp.status()
            )));
        }
        Ok(())
    }
}

#[async_trait]
impl InternalSessionTransport for LoopbackHttpSessionTransport {
    async fn list_sessions(&self) -> Result<Vec<InternalSessionInfo>, InternalBridgeError> {
        let url = format!("{}/api/session", self.base_url);
        let mut req = self.http.get(&url);
        if let Some(auth) = &self.auth_header {
            req = req.header("authorization", auth);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| InternalBridgeError::Transport(e.to_string()))?;
        if !resp.status().is_success() {
            return Err(InternalBridgeError::Transport(format!(
                "loopback GET {url} returned {}",
                resp.status()
            )));
        }
        resp.json::<Vec<InternalSessionInfo>>()
            .await
            .map_err(|e| InternalBridgeError::Transport(e.to_string()))
    }

    async fn get_session(
        &self,
        session_id: &str,
    ) -> Result<Option<InternalSessionInfo>, InternalBridgeError> {
        Ok(self
            .list_sessions()
            .await?
            .into_iter()
            .find(|s| s.session_id == session_id))
    }

    async fn deliver_immediate(
        &self,
        session_id: &str,
        text: &str,
        dispatch_context_id: &str,
    ) -> Result<(), InternalBridgeError> {
        self.post_deliver(session_id, "immediate", text, dispatch_context_id)
            .await
    }

    async fn deliver_steer(
        &self,
        session_id: &str,
        text: &str,
        dispatch_context_id: &str,
    ) -> Result<(), InternalBridgeError> {
        self.post_deliver(session_id, "steer", text, dispatch_context_id)
            .await
    }

    async fn deliver_queue(
        &self,
        session_id: &str,
        text: &str,
        dispatch_context_id: &str,
    ) -> Result<(), InternalBridgeError> {
        self.post_deliver(session_id, "queue", text, dispatch_context_id)
            .await
    }
}

pub struct InternalMeshBridge<T: InternalSessionTransport> {
    store: MeshStore,
    transport: Arc<T>,
}

impl<T: InternalSessionTransport> InternalMeshBridge<T> {
    pub fn new(store: MeshStore, transport: Arc<T>) -> Self {
        Self { store, transport }
    }

    pub async fn list_sessions(&self) -> Result<Vec<InternalSessionInfo>, InternalBridgeError> {
        self.transport.list_sessions().await
    }

    pub async fn send_message(
        &self,
        req: InternalSendRequest,
    ) -> Result<InternalSendResult, InternalBridgeError> {
        if let Some(secret) = Redactor::detect_high_risk_secret(&req.text) {
            return Err(InternalBridgeError::BlockedSecret(secret));
        }
        let info = self
            .transport
            .get_session(&req.to_session_id)
            .await?
            .ok_or_else(|| InternalBridgeError::SessionNotFound(req.to_session_id.clone()))?;

        let ctx_id = format!("dctx_{}", uuid::Uuid::new_v4().simple());
        let dctx = DispatchContext {
            context_id: ctx_id.clone(),
            from_agent_id: req.from_agent_id.clone(),
            to_agent_id: req.to_session_id.clone(),
            root_delivery_id: req.root_delivery_id.clone(),
            reply_context_id: req.reply_context_id.clone(),
            summary: req.summary.clone(),
            payload_json: req.payload_json.clone(),
            created_at: now_ms(),
        };

        let outcome = if !info.busy {
            self.store.insert_dispatch_context(&dctx)?;
            self.transport
                .deliver_immediate(&req.to_session_id, &req.text, &ctx_id)
                .await?;
            InternalSendOutcome::Immediate
        } else {
            match req.busy_policy {
                BusyPolicy::Steer => {
                    if !info.mid_turn_steer {
                        return Err(InternalBridgeError::BusyInputUnsupported(req.to_session_id));
                    }
                    self.store.insert_dispatch_context(&dctx)?;
                    self.transport
                        .deliver_steer(&req.to_session_id, &req.text, &ctx_id)
                        .await?;
                    InternalSendOutcome::Steered
                }
                BusyPolicy::Queue => {
                    self.store.insert_dispatch_context(&dctx)?;
                    self.transport
                        .deliver_queue(&req.to_session_id, &req.text, &ctx_id)
                        .await?;
                    InternalSendOutcome::Queued
                }
                BusyPolicy::Reject => {
                    return Err(InternalBridgeError::BusyRejected(req.to_session_id));
                }
            }
        };

        Ok(InternalSendResult {
            mode: outcome,
            dispatch_context_id: ctx_id,
        })
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}
