use crate::mdp;
use crate::redaction::redact_sensitive;
use crate::schemas::validate_mdp_document;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ProtocolError {
    #[error("MDP encode error: {0}")]
    Encode(String),
    #[error("MDS validation error: {0}")]
    Validation(String),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActorKind {
    Human,
    Bot,
    Agent,
    Session,
    Task,
}

impl ActorKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Human => "human",
            Self::Bot => "bot",
            Self::Agent => "agent",
            Self::Session => "session",
            Self::Task => "task",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActorState {
    Idle,
    Working,
    WaitingInput,
    WaitingTask,
    HandedOff,
    Offline,
}

impl ActorState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Working => "working",
            Self::WaitingInput => "waiting_input",
            Self::WaitingTask => "waiting_task",
            Self::HandedOff => "handed_off",
            Self::Offline => "offline",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CollabKind {
    Presence,
    Request,
    Broadcast,
    ProcessShare,
    Handoff,
    Ack,
}

impl CollabKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Presence => "presence",
            Self::Request => "request",
            Self::Broadcast => "broadcast",
            Self::ProcessShare => "process_share",
            Self::Handoff => "handoff",
            Self::Ack => "ack",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Visibility {
    Private,
    Participants,
    Team,
    Public,
}

impl Visibility {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Private => "private",
            Self::Participants => "participants",
            Self::Team => "team",
            Self::Public => "public",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BroadcastState {
    Open,
    Claimed,
    Done,
    Cancelled,
    Expired,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProcessStepStatus {
    Pending,
    InProgress,
    Done,
    Blocked,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HandoffState {
    Open,
    Accepted,
    Cancelled,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AckDecision {
    Accepted,
    Rejected,
    Done,
    Noted,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ActorRecord {
    pub actor_id: String,
    pub team_id: String,
    pub owner_user_id: String,
    pub kind: ActorKind,
    pub display_name: String,
    pub provider: Option<String>,
    pub state: ActorState,
    pub capabilities: Vec<String>,
    pub current_task: Option<String>,
    pub heartbeat_ttl_sec: i64,
    pub lease_expires_at: String,
    pub updated_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TeamRecord {
    pub team_id: String,
    pub name: String,
    pub slug: String,
    pub created_by: String,
    pub created_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BroadcastRecord {
    pub broadcast_id: String,
    pub team_id: String,
    pub from_actor: String,
    pub title: String,
    pub summary: String,
    pub required_capabilities: Vec<String>,
    pub state: BroadcastState,
    pub claimed_by: Option<String>,
    pub lease_expires_at: Option<String>,
    pub im_chat_id: Option<String>,
    pub im_message_id: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProcessStepRecord {
    pub step_id: String,
    pub seq: i64,
    pub title: String,
    pub detail: Option<String>,
    pub status: ProcessStepStatus,
    pub created_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProcessRecord {
    pub process_id: String,
    pub team_id: String,
    pub owner_actor: String,
    pub title: String,
    pub summary: String,
    pub visibility: Visibility,
    pub state: String,
    pub participant_actors: Vec<String>,
    pub steps: Vec<ProcessStepRecord>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HandoffRecord {
    pub handoff_id: String,
    pub team_id: String,
    pub from_actor: String,
    pub to_actor: Option<String>,
    pub accepted_by: Option<String>,
    pub title: String,
    pub summary: String,
    pub visibility: Visibility,
    pub state: HandoffState,
    pub participant_actors: Vec<String>,
    pub repo_hint: Option<String>,
    pub branch_hint: Option<String>,
    pub patch_artifact_id: Option<String>,
    pub process_id: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ArtifactRecord {
    pub artifact_id: String,
    pub team_id: String,
    pub owner_actor: String,
    pub kind: String,
    pub title: String,
    pub content_type: String,
    pub visibility: Visibility,
    pub participant_actors: Vec<String>,
    pub body: String,
    pub created_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AckRecord {
    pub ack_id: String,
    pub target_kind: String,
    pub target_id: String,
    pub actor_id: String,
    pub decision: AckDecision,
    pub note: Option<String>,
    pub created_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CollabEvent {
    pub event_id: String,
    pub event_type: String,
    pub team_id: String,
    pub actor_id: Option<String>,
    pub target_id: String,
    pub payload: Value,
    pub created_at: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CollabEnvelope {
    pub mdp: String,
    pub kind: String,
    pub r#ref: String,
    pub actor: String,
    pub state: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ParsedImMessage {
    pub prose: String,
    pub envelope: CollabEnvelope,
}

/// Encodes a human-first IM message followed by a validated thin `# Collab` MDP/1.1 section.
pub fn encode_im_message(
    headline: &str,
    summary: Option<&str>,
    envelope: &CollabEnvelope,
) -> Result<String, ProtocolError> {
    let mut section = Map::new();
    section.insert("mdp".into(), Value::String(envelope.mdp.clone()));
    section.insert("kind".into(), Value::String(envelope.kind.clone()));
    section.insert("ref".into(), Value::String(envelope.r#ref.clone()));
    section.insert("actor".into(), Value::String(envelope.actor.clone()));
    section.insert("state".into(), Value::String(envelope.state.clone()));
    if let Some(title) = envelope.title.as_ref().filter(|s| !s.trim().is_empty()) {
        section.insert(
            "title".into(),
            Value::String(redact_sensitive(title.trim())),
        );
    }
    if let Some(url) = envelope.url.as_ref().filter(|s| !s.trim().is_empty()) {
        section.insert("url".into(), Value::String(url.trim().to_owned()));
    }

    let mut root = Map::new();
    root.insert("Collab".into(), Value::Object(section));
    let mdp_block =
        mdp::encode(&Value::Object(root)).map_err(|err| ProtocolError::Encode(err.to_string()))?;
    let report =
        validate_mdp_document("collab-envelope", &mdp_block).map_err(ProtocolError::Validation)?;
    if !report.ok {
        return Err(ProtocolError::Validation(
            report
                .errors
                .into_iter()
                .map(|e| {
                    format!(
                        "{}: {} (expected {}, got {})",
                        e.path, e.rule, e.expected, e.actual
                    )
                })
                .collect::<Vec<_>>()
                .join("; "),
        ));
    }

    let clean_headline = redact_sensitive(headline.trim());
    let clean_summary = summary
        .map(|s| redact_sensitive(s.trim()))
        .filter(|s| !s.is_empty());

    let mut out = String::new();
    if !clean_headline.is_empty() {
        out.push_str(&clean_headline);
    }
    if let Some(sum) = clean_summary {
        if !out.is_empty() {
            out.push_str("\n\n");
        }
        out.push_str(&sum);
    }
    if !out.is_empty() {
        out.push_str("\n\n");
    }
    out.push_str(mdp_block.trim_end());
    Ok(out)
}

/// Parses an IM message containing a thin `# Collab` MDP/1.1 envelope.
pub fn parse_im_message(message: &str) -> Option<ParsedImMessage> {
    let idx = message
        .lines()
        .enumerate()
        .find(|(_, line)| line.trim() == "# Collab")
        .map(|(idx, _)| idx)?;

    let lines: Vec<&str> = message.lines().collect();
    let prose = lines[..idx].join("\n").trim().to_owned();
    let mdp_part = lines[idx..].join("\n");
    let report = validate_mdp_document("collab-envelope", &mdp_part).ok()?;
    if !report.ok {
        return None;
    }
    let parsed = mdp::parse(&mdp_part).ok()?;
    let collab_val = parsed.get("Collab")?.clone();
    let envelope: CollabEnvelope = serde_json::from_value(collab_val).ok()?;
    Some(ParsedImMessage { prose, envelope })
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TunnelFrame {
    Register {
        route_id: String,
        #[serde(default)]
        node_name: Option<String>,
        #[serde(default)]
        device_id: Option<String>,
        #[serde(default)]
        capabilities: Vec<String>,
    },
    Registered {
        route_id: String,
        public_url: String,
    },
    HttpReq {
        stream_id: String,
        method: String,
        path: String,
        #[serde(default)]
        headers: Vec<(String, String)>,
        #[serde(default)]
        body_b64: Option<String>,
    },
    HttpResHead {
        stream_id: String,
        status: u16,
        #[serde(default)]
        headers: Vec<(String, String)>,
    },
    HttpResChunk {
        stream_id: String,
        chunk_b64: String,
        done: bool,
    },
    WsOpen {
        stream_id: String,
        path: String,
        #[serde(default)]
        headers: Vec<(String, String)>,
    },
    WsData {
        stream_id: String,
        is_binary: bool,
        payload_b64: String,
    },
    WsClose {
        stream_id: String,
        #[serde(default)]
        code: Option<u16>,
        #[serde(default)]
        reason: Option<String>,
    },
    ImDispatch {
        dispatch_id: String,
        channel: String,
        conversation_id: String,
        sender_id: String,
        text: String,
        #[serde(default)]
        session_id: Option<String>,
        #[serde(default)]
        action_kind: Option<String>,
        #[serde(default)]
        metadata: Value,
    },
    ImResult {
        dispatch_id: String,
        ok: bool,
        summary: String,
        #[serde(default)]
        detail: Option<String>,
    },
    Ping {
        ts: i64,
    },
    Pong {
        ts: i64,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TunnelRouteRecord {
    pub route_id: String,
    pub team_id: String,
    pub user_id: String,
    pub node_name: String,
    pub device_id: Option<String>,
    pub status: String,
    pub capabilities: Vec<String>,
    pub last_seen_at: String,
    pub created_at: String,
    pub revoked_at: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TunnelPairingRecord {
    pub route_id: String,
    pub team_id: String,
    pub user_id: String,
    pub created_at: String,
    pub expires_at: String,
    pub redeemed_at: Option<String>,
    pub redeemed_by: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PushSubscriptionRecord {
    pub id: String,
    pub team_id: String,
    pub user_id: String,
    pub route_id: Option<String>,
    pub channel: String,
    pub endpoint: String,
    pub token_or_keys_json: String,
    pub device_label: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ImBridgeBindingRecord {
    pub binding_id: String,
    pub team_id: String,
    pub user_id: String,
    pub channel: String,
    pub conversation_id: String,
    pub route_id: String,
    pub enabled: bool,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PushRelayEnvelope {
    pub ciphertext_b64: String,
    pub iv_b64: String,
    #[serde(default)]
    pub ephemeral_pubkey_b64: Option<String>,
    #[serde(default)]
    pub tag_b64: Option<String>,
    pub event_type: String,
    #[serde(default)]
    pub session_id: Option<String>,
    pub dedup_key: String,
    #[serde(default)]
    pub channel_hint: Option<String>,
}

/// Scrubs sensitive header values from tunnel telemetry or audit diagnostics.
pub fn redact_tunnel_headers(headers: &[(String, String)]) -> Vec<(String, String)> {
    headers
        .iter()
        .map(|(k, v)| {
            let lower = k.to_ascii_lowercase();
            let sensitive = lower == "authorization"
                || lower == "cookie"
                || lower == "set-cookie"
                || lower == "x-api-key"
                || lower == "proxy-authorization";
            if sensitive {
                (k.clone(), "[REDACTED]".to_owned())
            } else {
                (k.clone(), redact_sensitive(v))
            }
        })
        .collect()
}
