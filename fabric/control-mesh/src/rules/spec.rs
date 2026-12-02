use serde::{Deserialize, Serialize};
use thiserror::Error;
use domain_proto::im::ImChannel;
use domain_proto::mesh::ContextPolicy;

pub const MAX_RULE_BRANCHES: usize = 64;
pub const MAX_PREDICATE_DEPTH: usize = 16;

#[derive(Debug, Error)]
pub enum RuleValidationError {
    #[error("rule_spec must contain between 1 and {max} branches (got {got})")]
    BranchCountOutOfRange { max: usize, got: usize },
    #[error("predicate nesting depth exceeds maximum {max} (got {got})")]
    DepthExceeded { max: usize, got: usize },
    #[error("branch '{branch_id}' has empty id or regex error: {reason}")]
    InvalidBranch { branch_id: String, reason: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AddressedReason {
    Reply,
    ThreadRoot,
    ThreadMention,
    ThreadParticipation,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TextScope {
    Full,
    FirstLine,
    AnyLine,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MatchMode {
    Regex,
    Prefix,
    Contains,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", content = "args", rename_all = "snake_case")]
pub enum Predicate {
    All(Vec<Predicate>),
    Any(Vec<Predicate>),
    Not(Box<Predicate>),
    Channel(ImChannel),
    ConnectionId(String),
    ChatId(String),
    Dm(bool),
    EventKinds(Vec<String>),
    SenderId(String),
    Mentions {
        direct_self: Option<bool>,
        mention_all: Option<bool>,
        user_id: Option<String>,
    },
    AddressedSelf {
        allowed_reasons: Option<Vec<AddressedReason>>,
    },
    Text {
        pattern: String,
        scope: TextScope,
        mode: MatchMode,
    },
    TriggerKind(Vec<String>),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RuleBranch {
    pub id: String,
    pub name: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    pub predicate: Predicate,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instruction_override: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_mode: Option<String>,
    #[serde(default)]
    pub context_policy: ContextPolicy,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RuleSpec {
    pub branches: Vec<RuleBranch>,
}

fn default_true() -> bool {
    true
}
