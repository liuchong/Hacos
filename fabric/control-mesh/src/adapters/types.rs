use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;
use domain_proto::mesh::BusyPolicy;

#[derive(Debug, Error)]
pub enum AdapterError {
    #[error("steer is unsupported on provider '{provider}'")]
    SteerUnsupported { provider: String },
    #[error("blocked outbound secret material: {0}")]
    BlockedSecret(&'static str),
    #[error("process uid mismatch for pid {pid}: expected {expected}, got {actual}")]
    UidMismatch { pid: u32, expected: u32, actual: u32 },
    #[error("external instance offline or unreachable: {0}")]
    InstanceOffline(String),
    #[error("external delivery {delivery_id} entered unknown state; run read-first reconciliation")]
    UnknownNeedsReconcile { delivery_id: String },
    #[error("external adapter transport error: {0}")]
    Transport(String),
    #[error("store error: {0}")]
    Store(#[from] crate::store::StoreError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExternalProvider {
    CodexDesktop,
    CursorDesktop,
    Antigravity,
    ClaudeLocal,
    #[serde(rename = "opencode_desktop")]
    OpenCodeDesktop,
    KimiDshPiAcp,
}

impl ExternalProvider {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CodexDesktop => "codex_desktop",
            Self::CursorDesktop => "cursor_desktop",
            Self::Antigravity => "antigravity",
            Self::ClaudeLocal => "claude_local",
            Self::OpenCodeDesktop => "opencode_desktop",
            Self::KimiDshPiAcp => "kimi_dsh_pi_acp",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExternalInstanceInfo {
    pub instance_id: String,
    pub provider: ExternalProvider,
    pub pid: u32,
    pub uid: u32,
    pub instance_epoch: i64,
    pub endpoint_url: String,
    pub supports_mid_turn_steer: bool,
    pub healthy: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExternalSessionInfo {
    pub session_id: String,
    pub directory: String,
    pub title: String,
    pub busy: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExternalSessionProbe {
    pub session_id: String,
    pub alive: bool,
    pub busy: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExternalMessage {
    pub message_id: String,
    pub role: String,
    pub text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    pub created_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExternalSendRequest {
    pub instance_id: String,
    pub session_id: String,
    pub text: String,
    pub mode: BusyPolicy,
    pub idempotency_key: String,
    #[serde(default)]
    pub metadata: Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "status")]
pub enum ExternalSendOutcome {
    Accepted {
        #[serde(rename = "messageId", alias = "message_id")]
        message_id: String,
    },
    Queued,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExternalSendReport {
    pub delivery_id: String,
    pub outcome: ExternalSendOutcome,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExternalTurnStatus {
    pub busy: bool,
    pub completed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_message_id: Option<String>,
}
