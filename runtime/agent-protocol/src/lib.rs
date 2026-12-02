//! Commands and durable events shared by the runtime and its callers.

use std::{collections::BTreeSet, path::PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SessionId(pub String);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TurnId(pub Uuid);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ApprovalId(pub Uuid);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CancellationReason {
    User,
    Deadline,
    Shutdown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "decision", rename_all = "snake_case", deny_unknown_fields)]
pub enum ApprovalDecision {
    AllowOnce,
    Deny { reason: String },
    CancelTurn,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum SubmissionOp {
    Start {
        turn_id: TurnId,
        profile: String,
        text: String,
    },
    Steer {
        turn_id: TurnId,
        text: String,
    },
    Cancel {
        turn_id: TurnId,
        reason: CancellationReason,
    },
    Approve {
        turn_id: TurnId,
        approval_id: ApprovalId,
        decision: ApprovalDecision,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Submission {
    pub session_id: SessionId,
    pub operation: SubmissionOp,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SandboxMode {
    #[default]
    ReadOnly,
    WorkspaceWrite,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ChatScope {
    P2P { owner: String, chat_id: String },
    PublicGroup { chat_id: String },
    PrivacyGroup { chat_id: String },
    FederatedPublic { chat_id: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspacePolicy {
    /// Trusted, canonical workspace directory selected by the server.
    pub root: PathBuf,
    pub sandbox: SandboxMode,
    /// Exact TLS hostnames granted to the host-side egress service.
    pub network_hosts: BTreeSet<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TokenUsage {
    pub input: u64,
    pub cached_input: u64,
    pub output: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolCall {
    pub call_id: String,
    pub name: String,
    pub arguments: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolResult {
    pub call_id: String,
    pub output: Value,
    pub failed: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "data", rename_all = "snake_case")]
pub enum ItemKind {
    UserMessage(String),
    AssistantMessage(String),
    ToolCall(ToolCall),
    ToolResult(ToolResult),
    ContextSummary(String),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TurnEvent {
    Started {
        profile: String,
    },
    Delta {
        text: String,
    },
    ItemAdded {
        item: ItemKind,
    },
    ApprovalRequested {
        approval_id: ApprovalId,
        call_id: String,
        summary: String,
    },
    ApprovalResolved {
        approval_id: ApprovalId,
        decision: ApprovalDecision,
    },
    Steered,
    ContextCompacted {
        removed_items: usize,
        summary: String,
    },
    Usage {
        usage: TokenUsage,
    },
    WorkspaceChanged {
        diff: String,
    },
    Completed,
    Cancelled {
        reason: CancellationReason,
    },
    Failed {
        message: String,
    },
}

/// Sequence numbers increase within a session and remain stable during replay.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TurnEventRecord {
    pub session_id: SessionId,
    pub turn_id: TurnId,
    pub seq: u64,
    pub at_unix_ms: u64,
    pub event: TurnEvent,
}
