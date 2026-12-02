use serde::{Deserialize, Serialize};
use serde_json::Value;
use domain_proto::redaction::Redactor;

/// Wire-compatible tunnel frame variants shared with `hacos-hub`.
#[derive(Clone, Debug, Serialize, Deserialize)]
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
        team_id: String,
        user_id: String,
        public_base_url: Option<String>,
    },
    Ping {
        ts: i64,
    },
    Pong {
        ts: i64,
    },
    MeshEnvelope {
        envelope_id: String,
        from_route_id: String,
        to_route_id: String,
        kind: String,
        #[serde(default)]
        reply_token_id: Option<String>,
        #[serde(default)]
        payload: Value,
        created_at_ms: i64,
    },
    MeshAck {
        envelope_id: String,
        from_route_id: String,
        ok: bool,
        #[serde(default)]
        detail: Option<String>,
    },
    MeshTopologyReport {
        route_id: String,
        node_name: String,
        #[serde(default)]
        capabilities: Vec<String>,
        #[serde(default)]
        subscription_groups: Vec<String>,
        #[serde(default)]
        agent_count: u32,
        reported_at_ms: i64,
    },
    Error {
        message: String,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct MeshSendInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub envelope_id: Option<String>,
    pub from_route_id: String,
    pub to_route_id: String,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_token_id: Option<String>,
    #[serde(default)]
    pub payload: Value,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct MeshMailboxRecord {
    pub envelope_id: String,
    pub team_id: String,
    pub from_route_id: String,
    pub to_route_id: String,
    pub kind: String,
    pub reply_token_id: Option<String>,
    pub payload: Value,
    pub status: String,
    pub created_at: String,
    pub acked_at: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "delivery", rename_all = "snake_case")]
pub enum MeshRouteOutcome {
    Delivered { envelope_id: String },
    Queued { record: Box<MeshMailboxRecord> },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct AcquireClaimInput {
    pub channel: String,
    pub native_event_id: String,
    pub group_id: String,
    pub holder_route_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_ttl_sec: Option<i64>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ReleaseClaimInput {
    pub channel: String,
    pub native_event_id: String,
    pub group_id: String,
    pub holder_route_id: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ClusterEventClaimRecord {
    pub claim_id: String,
    pub team_id: String,
    pub channel: String,
    pub native_event_id: String,
    pub group_id: String,
    pub holder_route_id: String,
    pub lease_expires_at: String,
    pub created_at: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct UpsertMeshTopologyInput {
    pub route_id: String,
    pub node_name: String,
    #[serde(default)]
    pub capabilities: Vec<String>,
    #[serde(default)]
    pub subscription_groups: Vec<String>,
    #[serde(default)]
    pub agent_count: u32,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct MeshTopologyNodeSummary {
    pub route_id: String,
    pub team_id: String,
    pub node_name: String,
    pub capabilities: Vec<String>,
    pub subscription_groups: Vec<String>,
    pub agent_count: u32,
    pub online: bool,
    pub updated_at: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct IssueRemoteReplyTokenInput {
    pub origin_route_id: String,
    pub channel: String,
    pub connection_id: String,
    pub conversation_id: String,
    pub message_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_sec: Option<i64>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RemoteReplyTokenRecord {
    pub token_id: String,
    pub team_id: String,
    pub origin_route_id: String,
    pub channel: String,
    pub connection_id: String,
    pub conversation_id: String,
    pub message_id: String,
    pub thread_id: Option<String>,
    pub expires_at: String,
    pub created_at: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RemoteReplyDispatchInput {
    pub token_id: String,
    pub from_route_id: String,
    pub text: String,
    #[serde(default)]
    pub add_get: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RemoteReplyDispatchResponse {
    pub origin_route_id: String,
    pub outcome: MeshRouteOutcome,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MeshImEnvelope {
    pub mdp: String,
    pub kind: String,
    pub envelope_id: String,
    pub from_node: String,
    pub to_node: String,
    pub summary: String,
    pub state: String,
}

/// Blocks high-risk credentials and scrubs local machine paths before leaving the node.
pub fn scrub_and_check_value(payload: &Value) -> Result<Value, String> {
    let raw = serde_json::to_string(payload).map_err(|e| format!("codec error: {e}"))?;
    if let Some(kind) = Redactor::detect_high_risk_secret(&raw) {
        return Err(format!("high-risk credential blocked ({kind})"));
    }
    let scrubbed = Redactor::redact_sensitive(&raw);
    serde_json::from_str(&scrubbed).map_err(|e| format!("redaction codec error: {e}"))
}

/// Encodes a thin human-readable `# Mesh` MDP/1.1 envelope for IM fallback.
pub fn encode_mesh_im_message(headline: &str, envelope: &MeshImEnvelope) -> Result<String, String> {
    if let Some(kind) = Redactor::detect_high_risk_secret(headline)
        .or_else(|| Redactor::detect_high_risk_secret(&envelope.summary))
    {
        return Err(format!("high-risk credential blocked ({kind})"));
    }
    let clean_headline = Redactor::redact_sensitive(headline);
    let clean_summary = Redactor::redact_sensitive(&envelope.summary);
    let mdp_body = serde_json::json!({
        "mdp": "1.1",
        "Mesh": {
            "mdp": "1.1",
            "kind": envelope.kind,
            "envelope_id": envelope.envelope_id,
            "from_node": envelope.from_node,
            "to_node": envelope.to_node,
            "summary": clean_summary,
            "state": envelope.state,
        }
    });
    let json_text =
        serde_json::to_string_pretty(&mdp_body).map_err(|e| format!("codec error: {e}"))?;
    Ok(format!("{clean_headline}\n\n# Mesh\n```json\n{json_text}\n```"))
}

/// Extracts human prose and a structured `# Mesh` MDP/1.1 envelope from an IM message.
pub fn parse_mesh_im_message(message: &str) -> Option<(String, MeshImEnvelope)> {
    let (prose, rest) = message.split_once("\n\n# Mesh\n")?;
    let trimmed = rest.trim();
    let inner = trimmed
        .strip_prefix("```json")
        .and_then(|s| s.strip_suffix("```"))
        .map(str::trim)
        .unwrap_or(trimmed);
    let val: Value = serde_json::from_str(inner).ok()?;
    let mesh_val = val.get("Mesh")?.clone();
    let env: MeshImEnvelope = serde_json::from_value(mesh_val).ok()?;
    Some((prose.trim().to_owned(), env))
}
