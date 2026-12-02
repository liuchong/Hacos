use serde::{Deserialize, Serialize};
use serde_json::Value;
use domain_proto::im::{ImChannel, ImIdentityKind};
use domain_proto::mesh::{
    BusyPolicy, ContextPolicy, DeliveryMode, DeliveryState, EdgeKind, GroupRoutingStrategy,
    SubscriptionState, SupervisionState, TargetKind, WorkMarkState,
};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MeshAgentRecord {
    pub agent_id: String,
    pub scope: String,
    pub provider: String,
    pub instance_id: String,
    pub instance_epoch: i64,
    pub native_session_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub node_route_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub directory: Option<String>,
    pub title: String,
    pub capabilities_json: Value,
    pub state: String,
    pub last_seen_at: i64,
    pub metadata_json: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImConnectionRecord {
    pub connection_id: String,
    pub channel: ImChannel,
    pub identity_kind: ImIdentityKind,
    pub display_name: String,
    pub account_ref: String,
    pub app_id: String,
    pub open_id: String,
    pub status: String,
    pub config_json: Value,
    pub secret_ref: String,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubscriptionGroupRecord {
    pub group_id: String,
    pub name: String,
    pub strategy: GroupRoutingStrategy,
    pub member_agent_ids: Vec<String>,
    pub cursor_index: i64,
    pub enabled: bool,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubscriptionRecord {
    pub target_key: String,
    pub target_kind: TargetKind,
    pub target_id: String,
    pub state: SubscriptionState,
    pub revision: i64,
    pub delivery_mode: DeliveryMode,
    pub busy_policy: BusyPolicy,
    pub rules_json: Value,
    pub default_instruction: String,
    pub default_context_policy: ContextPolicy,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionRuleRecord {
    pub target_key: String,
    pub revision: i64,
    pub markdown_text: String,
    pub reply_routes_json: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub opening_template_id: Option<String>,
    pub updated_at: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpeningTemplateRecord {
    pub template_id: String,
    pub name: String,
    pub category: String,
    pub description: String,
    pub instruction_markdown: String,
    pub default_rules_json: Value,
    pub updated_at: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeliveryRecord {
    pub delivery_id: String,
    pub origin: String,
    pub target_key: String,
    pub target_agent_id: String,
    pub source_event_id: String,
    pub idempotency_key: String,
    pub delivery_seq: i64,
    pub state: DeliveryState,
    pub reply_context_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dispatch_context_id: Option<String>,
    pub payload_json: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkMarkRecord {
    pub mark_id: String,
    pub channel: ImChannel,
    pub connection_id: String,
    pub conversation_id: String,
    pub message_id: String,
    pub emoji_type: String,
    pub reaction_id: String,
    pub ref_delivery_ids: Vec<String>,
    pub state: WorkMarkState,
    pub lease_expires_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TriggerFilterRecord {
    pub filter_id: String,
    pub scope: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sender_pattern: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub keyword_pattern: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub channel_filter: Option<String>,
    pub enabled: bool,
    pub updated_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecipientOptoutRecord {
    pub target_type: String,
    pub principal_id: String,
    pub channel: ImChannel,
    pub reason: String,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionSupervisionRecord {
    pub target_key: String,
    pub state: SupervisionState,
    pub idle_threshold_sec: i64,
    pub resume_prompt: String,
    pub max_retries: i64,
    pub retry_count: i64,
    pub next_check_at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_resumed_at: Option<i64>,
    pub updated_at: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MeshEdgeRecord {
    pub edge_id: String,
    pub kind: EdgeKind,
    pub source_node_id: String,
    pub target_node_id: String,
    pub ref_id: String,
    pub enabled: bool,
    pub metadata_json: Value,
    pub updated_at: i64,
}
