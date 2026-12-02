use crate::server::auth::{ClientPrincipal, MeshAuthPolicy};
use crate::server::catalog::find_operation;
use async_trait::async_trait;
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;
use tokio::sync::broadcast;
use url::Url;
use collab_client::{
    CollabService, CollabServiceError, CollabServiceOptions, ensure_hub_health,
    load_tunnel_hub_config, public_route_url,
};
use channel_lark::LarkWsBridgeService;
use shared_rooms::RoomService;
use crate::adapters::{AdapterManager, ExternalProvider, ExternalSendRequest};
use crate::delivery::{DeliveryEngine, ImActionPort, TargetDispatchPort};
use crate::rules::{PreviewContext, RuleSpec, preview_subscription, validate_rule_spec};
use crate::store::{
    InlineTaskStoreService, MeshStore, SessionRuleRecord, SubscriptionRecord,
};
use crate::supervise::{SupervisionDispatchPort, SupervisorEngine};
use crate::topology::TopologyService;
use domain_proto::im::{ImChannel, ImIdentityKind, ImMentionTarget};
use domain_proto::mesh::{
    BusyPolicy, ContextPolicy, DeliveryMode, DispatchContext, EdgeKind, SubscriptionState,
    TargetKind,
};

#[derive(Debug, Error)]
pub enum MeshServerError {
    #[error("forbidden: {0}")]
    Forbidden(String),
    #[error("unknown operation: {0}")]
    UnknownOperation(String),
    #[error("bad request: {0}")]
    BadRequest(String),
    #[error("conflict: {0}")]
    Conflict(String),
    #[error("internal error: {0}")]
    Internal(String),
}

impl MeshServerError {
    pub fn status_code(&self) -> StatusCode {
        match self {
            Self::Forbidden(_) => StatusCode::FORBIDDEN,
            Self::UnknownOperation(_) => StatusCode::NOT_FOUND,
            Self::BadRequest(_) => StatusCode::BAD_REQUEST,
            Self::Conflict(_) => StatusCode::CONFLICT,
            Self::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }
}

#[async_trait]
pub trait InternalSendPort: Send + Sync {
    async fn send_internal(
        &self,
        from_agent_id: &str,
        to_session_id: &str,
        text: &str,
        busy_policy: BusyPolicy,
        reply_context_id: Option<String>,
        summary: String,
    ) -> Result<Value, MeshServerError>;
}

#[async_trait]
pub trait ImBridgeActionHandler: Send + Sync {
    async fn handle_im_rpc(&self, action: &str, payload: Value) -> Result<Value, String>;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum ServerNotification {
    ToolsListChanged,
    OperationExecuted { operation: String, principal_id: String },
}

pub struct MeshServerState {
    pub store: MeshStore,
    pub topology: TopologyService,
    pub adapters: Arc<AdapterManager>,
    pub auth: Arc<MeshAuthPolicy>,
    pub internal_port: Option<Arc<dyn InternalSendPort>>,
    pub delivery_engine: Option<Arc<dyn DeliveryFacade>>,
    pub supervisor_port: Option<Arc<dyn SupervisionDispatchPort>>,
    pub im_bridge: Option<Arc<dyn ImBridgeActionHandler>>,
    pub collab: Arc<CollabService>,
    pub lark: Arc<LarkWsBridgeService>,
    pub inline_tasks: Arc<InlineTaskStoreService>,
    pub rooms: Arc<RoomService>,
    pub notifications_tx: broadcast::Sender<ServerNotification>,
}

#[async_trait]
pub trait DeliveryFacade: Send + Sync {
    async fn reply_with_context(
        &self,
        reply_context_id: &str,
        delivery_id: Option<&str>,
        text: &str,
        mentions: &[ImMentionTarget],
        add_get: bool,
    ) -> Result<String, String>;
    async fn acknowledge_delivery(&self, delivery_id: &str, add_get: bool) -> Result<(), String>;
    async fn complete_delivery(&self, delivery_id: &str, no_reply: bool) -> Result<(), String>;
    async fn replay_events(&self, target_key: &str, event_ids: &[String]) -> Result<Vec<String>, String>;
}

#[async_trait]
impl<I, T> DeliveryFacade for DeliveryEngine<I, T>
where
    I: ImActionPort + 'static,
    T: TargetDispatchPort + 'static,
{
    async fn reply_with_context(
        &self,
        reply_context_id: &str,
        delivery_id: Option<&str>,
        text: &str,
        mentions: &[ImMentionTarget],
        add_get: bool,
    ) -> Result<String, String> {
        DeliveryEngine::reply_with_context(self, reply_context_id, delivery_id, text, mentions, add_get)
            .await
            .map_err(|e| e.to_string())
    }

    async fn acknowledge_delivery(&self, delivery_id: &str, add_get: bool) -> Result<(), String> {
        DeliveryEngine::acknowledge_delivery(self, delivery_id, add_get)
            .await
            .map_err(|e| e.to_string())
    }

    async fn complete_delivery(&self, delivery_id: &str, no_reply: bool) -> Result<(), String> {
        DeliveryEngine::complete_delivery(self, delivery_id, no_reply)
            .await
            .map_err(|e| e.to_string())
    }

    async fn replay_events(&self, target_key: &str, event_ids: &[String]) -> Result<Vec<String>, String> {
        DeliveryEngine::replay_events(self, target_key, event_ids)
            .await
            .map_err(|e| e.to_string())
    }
}

impl MeshServerState {
    pub fn new(
        store: MeshStore,
        adapters: Arc<AdapterManager>,
        auth: Arc<MeshAuthPolicy>,
    ) -> Self {
        let topology = TopologyService::new(store.clone());
        let (notifications_tx, _) = broadcast::channel(128);
        let collab = Arc::new(CollabService::new(CollabServiceOptions::default()));
        let lark = Arc::new(LarkWsBridgeService::new());
        let inline_tasks = Arc::new(InlineTaskStoreService::new());
        let rooms = Arc::new(RoomService::new());
        Self {
            store,
            topology,
            adapters,
            auth,
            internal_port: None,
            delivery_engine: None,
            supervisor_port: None,
            im_bridge: None,
            collab,
            lark,
            inline_tasks,
            rooms,
            notifications_tx,
        }
    }

    pub fn with_collab(mut self, collab: Arc<CollabService>) -> Self {
        self.collab = collab;
        self
    }

    pub fn with_rooms(mut self, rooms: Arc<RoomService>) -> Self {
        self.rooms = rooms;
        self
    }

    pub fn notify_tools_changed(&self) {
        let _ = self
            .notifications_tx
            .send(ServerNotification::ToolsListChanged);
    }

    pub async fn dispatch_operation(
        &self,
        principal: &ClientPrincipal,
        op_or_tool: &str,
        params: Value,
    ) -> Result<Value, MeshServerError> {
        let spec = find_operation(op_or_tool)
            .ok_or_else(|| MeshServerError::UnknownOperation(op_or_tool.to_string()))?;
        if !spec.read_only && !principal.role.can_write() {
            return Err(MeshServerError::Forbidden(format!(
                "role '{}' cannot invoke write operation '{}'",
                principal.role.as_str(),
                spec.name
            )));
        }

        let res = match spec.name {
            "status" => {
                let connections = self
                    .store
                    .list_im_connections()
                    .map_err(|e| MeshServerError::Internal(e.to_string()))?;
                let agents = self
                    .store
                    .list_mesh_agents()
                    .map_err(|e| MeshServerError::Internal(e.to_string()))?;
                let subs = self
                    .store
                    .list_subscriptions()
                    .map_err(|e| MeshServerError::Internal(e.to_string()))?;
                let edges = self
                    .store
                    .list_edges()
                    .map_err(|e| MeshServerError::Internal(e.to_string()))?;
                Ok(json!({
                    "service": domain_proto::BRAND.daemon_bin,
                    "role": principal.role.as_str(),
                    "principalId": principal.principal_id,
                    "connections": connections.len(),
                    "agents": agents.len(),
                    "subscriptions": subs.len(),
                    "edges": edges.len(),
                }))
            }
            "discover" => {
                let external = self
                    .adapters
                    .discover_all()
                    .await
                    .map_err(|e| MeshServerError::Internal(e.to_string()))?;
                let stored = self
                    .store
                    .list_mesh_agents()
                    .map_err(|e| MeshServerError::Internal(e.to_string()))?;
                let ext_json: Vec<Value> = external
                    .into_iter()
                    .map(|d| {
                        json!({
                            "agentId": d.agent_id,
                            "instanceId": d.instance.instance_id,
                            "provider": d.instance.provider,
                            "pid": d.instance.pid,
                            "uid": d.instance.uid,
                            "instanceEpoch": d.instance.instance_epoch,
                            "endpointUrl": d.instance.endpoint_url,
                            "directory": d.session.directory,
                            "nativeSessionId": d.session.session_id,
                            "title": d.session.title,
                            "busy": d.session.busy,
                        })
                    })
                    .collect();
                Ok(json!({
                    "external": ext_json,
                    "storedAgents": stored,
                }))
            }
            "send" => {
                let target_kind = params
                    .get("targetKind")
                    .and_then(Value::as_str)
                    .unwrap_or("internal_session");
                let text = req_str(&params, "text")?;
                let policy = match params.get("busyPolicy").and_then(Value::as_str) {
                    Some("steer") => BusyPolicy::Steer,
                    Some("reject") => BusyPolicy::Reject,
                    _ => BusyPolicy::Queue,
                };
                if target_kind == "external_agent" || params.get("instanceId").is_some() {
                    let instance_id = params
                        .get("instanceId")
                        .and_then(Value::as_str)
                        .or_else(|| {
                            params
                                .get("instance")
                                .and_then(|v| v.get("instanceId"))
                                .and_then(Value::as_str)
                        })
                        .ok_or_else(|| MeshServerError::BadRequest("missing instanceId".to_string()))?;
                    let provider_filter = match params
                        .get("provider")
                        .cloned()
                        .or_else(|| params.get("instance").and_then(|v| v.get("provider")).cloned())
                    {
                        Some(v) => Some(
                            serde_json::from_value::<ExternalProvider>(v)
                                .map_err(|e| MeshServerError::BadRequest(e.to_string()))?,
                        ),
                        None => None,
                    };
                    let expected_epoch = params
                        .get("instanceEpoch")
                        .and_then(Value::as_i64)
                        .or_else(|| {
                            params
                                .get("instance")
                                .and_then(|v| v.get("instanceEpoch"))
                                .and_then(Value::as_i64)
                        });
                    let session_id = req_str(&params, "sessionId")?;
                    let explicit_idem = params.get("idempotencyKey").and_then(Value::as_str);
                    let send_req = ExternalSendRequest {
                        instance_id: instance_id.to_string(),
                        session_id: session_id.to_string(),
                        text: text.to_string(),
                        mode: policy,
                        idempotency_key: explicit_idem
                            .map(ToString::to_string)
                            .unwrap_or_else(|| format!("req_{}", uuid::Uuid::new_v4().simple())),
                        metadata: json!({}),
                    };
                    if explicit_idem.is_some()
                        && let Some(replayed) = self
                            .adapters
                            .replay_idempotent_delivery(
                                provider_filter,
                                instance_id,
                                expected_epoch,
                                &send_req,
                            )
                            .map_err(|e| MeshServerError::BadRequest(e.to_string()))?
                    {
                        return serde_json::to_value(&replayed)
                            .map_err(|e| MeshServerError::Internal(e.to_string()));
                    }
                    let inst = self
                        .adapters
                        .resolve_registered_instance(provider_filter, instance_id, expected_epoch)
                        .await
                        .map_err(|e| MeshServerError::BadRequest(e.to_string()))?;
                    let report = self
                        .adapters
                        .send_message(&inst, &send_req)
                        .await
                        .map_err(|e| MeshServerError::BadRequest(e.to_string()))?;
                    serde_json::to_value(&report)
                        .map_err(|e| MeshServerError::Internal(e.to_string()))
                } else {
                    let port = self.internal_port.as_ref().ok_or_else(|| {
                        MeshServerError::Internal("internal_port not wired".to_string())
                    })?;
                    let from_agent_id = params
                        .get("fromAgentId")
                        .and_then(Value::as_str)
                        .unwrap_or(&principal.principal_id);
                    let to_session_id = req_str(&params, "sessionId")?;
                    let rc_id = params
                        .get("replyContextId")
                        .and_then(Value::as_str)
                        .map(ToString::to_string);
                    let summary = params
                        .get("summary")
                        .and_then(Value::as_str)
                        .unwrap_or("mesh dispatch")
                        .to_string();
                    port.send_internal(
                        from_agent_id,
                        to_session_id,
                        text,
                        policy,
                        rc_id,
                        summary,
                    )
                    .await
                }
            }
            "read" => {
                let conv = params
                    .get("conversationId")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let limit = params.get("limit").and_then(Value::as_u64).unwrap_or(20) as usize;
                let events = self
                    .store
                    .list_recent_im_events(conv, limit)
                    .map_err(|e| MeshServerError::Internal(e.to_string()))?;
                Ok(json!({ "events": events }))
            }
            "create" => {
                Ok(json!({
                    "created": true,
                    "id": format!("grp_{}", uuid::Uuid::new_v4().simple())
                }))
            }
            "sub.list" => {
                let subs = self
                    .store
                    .list_subscriptions()
                    .map_err(|e| MeshServerError::Internal(e.to_string()))?;
                Ok(json!({ "subscriptions": subs }))
            }
            "sub.upsert" => {
                let target_key = req_str(&params, "targetKey")?.to_string();
                let target_id = req_str(&params, "targetId")?.to_string();
                let expected_revision = params.get("expectedRevision").and_then(Value::as_i64);
                let rules_val = params
                    .get("rules")
                    .cloned()
                    .ok_or_else(|| MeshServerError::BadRequest("missing rules".to_string()))?;
                let spec: RuleSpec = serde_json::from_value(rules_val.clone())
                    .map_err(|e| MeshServerError::BadRequest(e.to_string()))?;
                validate_rule_spec(&spec)
                    .map_err(|e| MeshServerError::BadRequest(e.to_string()))?;
                let now = now_ms();
                let rec = SubscriptionRecord {
                    target_key,
                    target_kind: TargetKind::InternalSession,
                    target_id,
                    state: SubscriptionState::Active,
                    revision: 1,
                    delivery_mode: DeliveryMode::Push,
                    busy_policy: BusyPolicy::Queue,
                    rules_json: rules_val,
                    default_instruction: params
                        .get("defaultInstruction")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                    default_context_policy: ContextPolicy::default(),
                    created_at: now,
                    updated_at: now,
                };
                match self.store.upsert_subscription(rec, expected_revision) {
                    Ok(saved) => serde_json::to_value(saved)
                        .map_err(|e| MeshServerError::Internal(e.to_string())),
                    Err(crate::store::StoreError::RevisionConflict { expected, actual }) => {
                        Err(MeshServerError::Conflict(format!(
                            "revision conflict: expected {expected}, actual {actual}"
                        )))
                    }
                    Err(e) => Err(MeshServerError::Internal(e.to_string())),
                }
            }
            "sub.preview" => {
                let target_key = req_str(&params, "targetKey")?;
                let conv_id = params
                    .get("conversationId")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let sub = self
                    .store
                    .get_subscription(target_key)
                    .map_err(|e| MeshServerError::Internal(e.to_string()))?
                    .ok_or_else(|| MeshServerError::BadRequest("subscription not found".to_string()))?;
                let spec: RuleSpec = serde_json::from_value(sub.rules_json)
                    .map_err(|e| MeshServerError::Internal(e.to_string()))?;
                let events = self
                    .store
                    .list_recent_im_events(conv_id, 20)
                    .map_err(|e| MeshServerError::Internal(e.to_string()))?;
                let preview = preview_subscription(
                    &spec,
                    &events,
                    &PreviewContext {
                        target_key: sub.target_key,
                        target_id: sub.target_id,
                        default_channel: ImChannel::Lark,
                        default_identity_kind: ImIdentityKind::Bot,
                    },
                );
                Ok(json!({ "preview": preview }))
            }
            "rules.get" => {
                let target_key = req_str(&params, "targetKey")?;
                let rec = self
                    .store
                    .get_session_rules(target_key)
                    .map_err(|e| MeshServerError::Internal(e.to_string()))?;
                Ok(json!({ "rules": rec }))
            }
            "rules.upsert" => {
                let target_key = req_str(&params, "targetKey")?.to_string();
                let markdown_text = req_str(&params, "markdownText")?.to_string();
                let expected_revision = params.get("expectedRevision").and_then(Value::as_i64);
                let saved = self
                    .store
                    .upsert_session_rules(
                        SessionRuleRecord {
                            target_key,
                            revision: 1,
                            markdown_text,
                            reply_routes_json: json!([]),
                            opening_template_id: params
                                .get("openingTemplateId")
                                .and_then(Value::as_str)
                                .map(ToString::to_string),
                            updated_at: now_ms(),
                        },
                        expected_revision,
                    )
                    .map_err(|e| MeshServerError::Conflict(e.to_string()))?;
                serde_json::to_value(saved).map_err(|e| MeshServerError::Internal(e.to_string()))
            }
            "reply" => {
                let facade = self.delivery_engine.as_ref().ok_or_else(|| {
                    MeshServerError::Internal("delivery_engine not wired".to_string())
                })?;
                let rc_id = req_str(&params, "replyContextId")?;
                let text = req_str(&params, "text")?;
                let del_id = params.get("deliveryId").and_then(Value::as_str);
                let add_get = params.get("addGet").and_then(Value::as_bool).unwrap_or(true);
                let msg_id = facade
                    .reply_with_context(rc_id, del_id, text, &[], add_get)
                    .await
                    .map_err(MeshServerError::BadRequest)?;
                Ok(json!({ "messageId": msg_id }))
            }
            "acknowledge" => {
                let facade = self.delivery_engine.as_ref().ok_or_else(|| {
                    MeshServerError::Internal("delivery_engine not wired".to_string())
                })?;
                let del_id = req_str(&params, "deliveryId")?;
                let add_get = params.get("addGet").and_then(Value::as_bool).unwrap_or(true);
                facade
                    .acknowledge_delivery(del_id, add_get)
                    .await
                    .map_err(MeshServerError::BadRequest)?;
                Ok(json!({ "acknowledged": true }))
            }
            "complete" => {
                let facade = self.delivery_engine.as_ref().ok_or_else(|| {
                    MeshServerError::Internal("delivery_engine not wired".to_string())
                })?;
                let del_id = req_str(&params, "deliveryId")?;
                let no_reply = params.get("noReply").and_then(Value::as_bool).unwrap_or(true);
                facade
                    .complete_delivery(del_id, no_reply)
                    .await
                    .map_err(MeshServerError::BadRequest)?;
                Ok(json!({ "completed": true }))
            }
            "replay" => {
                let facade = self.delivery_engine.as_ref().ok_or_else(|| {
                    MeshServerError::Internal("delivery_engine not wired".to_string())
                })?;
                let target_key = req_str(&params, "targetKey")?;
                let ids: Vec<String> = serde_json::from_value(
                    params.get("eventIds").cloned().unwrap_or_else(|| json!([])),
                )
                .map_err(|e| MeshServerError::BadRequest(e.to_string()))?;
                let out = facade
                    .replay_events(target_key, &ids)
                    .await
                    .map_err(MeshServerError::BadRequest)?;
                Ok(json!({ "replayedDeliveryIds": out }))
            }
            "supervise.start" => {
                let port = self.supervisor_port.as_ref().ok_or_else(|| {
                    MeshServerError::Internal("supervisor_port not wired".to_string())
                })?;
                let target_key = req_str(&params, "targetKey")?;
                let prompt = params
                    .get("resumePrompt")
                    .and_then(Value::as_str)
                    .unwrap_or("Continue remaining steps.");
                let idle_sec = params
                    .get("idleThresholdSec")
                    .and_then(Value::as_i64)
                    .unwrap_or(60);
                let max_retries = params.get("maxRetries").and_then(Value::as_i64).unwrap_or(3);
                let eng = SupervisorEngine::new(self.store.clone(), Arc::clone(port));
                let rec = eng
                    .start_supervision(target_key, idle_sec, prompt, max_retries)
                    .map_err(|e| MeshServerError::Internal(e.to_string()))?;
                serde_json::to_value(rec).map_err(|e| MeshServerError::Internal(e.to_string()))
            }
            "supervise.cancel" => {
                let port = self.supervisor_port.as_ref().ok_or_else(|| {
                    MeshServerError::Internal("supervisor_port not wired".to_string())
                })?;
                let target_key = req_str(&params, "targetKey")?;
                let eng = SupervisorEngine::new(self.store.clone(), Arc::clone(port));
                eng.cancel_supervision(target_key)
                    .map_err(|e| MeshServerError::Internal(e.to_string()))?;
                Ok(json!({ "cancelled": true }))
            }
            "topology.snapshot" => {
                let snap = self
                    .topology
                    .snapshot()
                    .map_err(|e| MeshServerError::Internal(e.to_string()))?;
                serde_json::to_value(snap).map_err(|e| MeshServerError::Internal(e.to_string()))
            }
            "topology.connect" => {
                let source = req_str(&params, "sourceNodeId")?.to_string();
                let target = req_str(&params, "targetNodeId")?.to_string();
                let ref_id = req_str(&params, "refId")?.to_string();
                let edge_id = params
                    .get("edgeId")
                    .and_then(Value::as_str)
                    .map(ToString::to_string);
                let kind = match params.get("kind").and_then(Value::as_str) {
                    Some("reply_route") => EdgeKind::ReplyRoute,
                    Some("agent_link") => EdgeKind::AgentLink,
                    Some("remote_mesh") => EdgeKind::RemoteMesh,
                    _ => EdgeKind::Subscription,
                };
                let edge = self
                    .topology
                    .connect_edge(edge_id, kind, source, target, ref_id, json!({}))
                    .map_err(|e| MeshServerError::Internal(e.to_string()))?;
                serde_json::to_value(edge).map_err(|e| MeshServerError::Internal(e.to_string()))
            }
            "topology.toggle" => {
                let edge_id = req_str(&params, "edgeId")?;
                let enabled = params
                    .get("enabled")
                    .and_then(Value::as_bool)
                    .ok_or_else(|| MeshServerError::BadRequest("missing enabled".to_string()))?;
                let edge = self
                    .topology
                    .toggle_edge(edge_id, enabled)
                    .map_err(|e| MeshServerError::BadRequest(e.to_string()))?;
                serde_json::to_value(edge).map_err(|e| MeshServerError::Internal(e.to_string()))
            }
            "topology.rewire" => {
                let edge_id = req_str(&params, "edgeId")?;
                let new_target = req_str(&params, "newTargetNodeId")?;
                let migrate = if let Some(ctx_val) = params.get("migrateContext") {
                    Some(
                        serde_json::from_value::<DispatchContext>(ctx_val.clone())
                            .map_err(|e| MeshServerError::BadRequest(e.to_string()))?,
                    )
                } else {
                    None
                };
                let edge = self
                    .topology
                    .rewire_edge(edge_id, new_target, migrate.as_ref())
                    .map_err(|e| MeshServerError::BadRequest(e.to_string()))?;
                serde_json::to_value(edge).map_err(|e| MeshServerError::Internal(e.to_string()))
            }
            "im.accounts" => {
                let conns = self
                    .store
                    .list_im_connections()
                    .map_err(|e| MeshServerError::Internal(e.to_string()))?;
                Ok(json!({ "accounts": conns }))
            }
            "im_tasks.request" => self
                .inline_tasks
                .handle_request(params)
                .map_err(MeshServerError::BadRequest),
            "lark.request" => self
                .lark
                .handle_request(params)
                .await
                .map_err(MeshServerError::BadRequest),
            "im_bridge.request" => {
                crate::server::im_bridge::handle_im_bridge_request(
                    &self.collab,
                    &self.lark,
                    &self.inline_tasks,
                    params,
                )
                .await
            }
            "collab.request" => self
                .collab
                .handle_request(params)
                .await
                .map_err(|err| match err {
                    CollabServiceError::BadRequest(msg)
                    | CollabServiceError::PolicyBlocked(msg)
                    | CollabServiceError::Git(msg) => MeshServerError::BadRequest(msg),
                    CollabServiceError::Transport(msg) => MeshServerError::BadRequest(msg),
                }),
            "collab.status" => self
                .collab
                .handle_request(json!({ "type": "status" }))
                .await
                .map_err(|err| MeshServerError::Internal(err.to_string())),
            "rooms.request" => self
                .rooms
                .handle_request(params)
                .await
                .map_err(MeshServerError::BadRequest),
            "rooms.status" => Ok(self.rooms.get_status().await),
            "browser.request" => crate::server::browser_workspace::handle_browser_request(params).await,
            "tunnel.ensure" => {
                let cfg = load_tunnel_hub_config().ok_or_else(|| {
                    MeshServerError::BadRequest(
                        "Remote tunnel requires Hacos Hub credentials (~/.hacos/collab/config.json or HACOS_TUNNEL_HUB_URL/HACOS_TUNNEL_TOKEN)."
                            .to_string(),
                    )
                })?;
                let hostname = ensure_hub_health(&cfg)
                    .await
                    .map_err(|e| MeshServerError::BadRequest(e.to_string()))?;
                Ok(json!({ "hostname": hostname, "hubUrl": cfg.hub_url }))
            }
            "tunnel.public_url" => {
                let route = req_str(&params, "route")?;
                let cfg = load_tunnel_hub_config();
                let url = cfg.as_ref().map(|c| {
                    let full = public_route_url(&c.hub_url, route);
                    let host = Url::parse(&full)
                        .ok()
                        .and_then(|u| u.host_str().map(ToString::to_string));
                    (full, host)
                });
                match url {
                    Some((u, host)) => Ok(json!({ "url": u, "hostname": host })),
                    None => Ok(json!({ "url": Value::Null, "hostname": Value::Null })),
                }
            }
            _ => Err(MeshServerError::UnknownOperation(spec.name.to_string())),
        }?;

        let _ = self
            .notifications_tx
            .send(ServerNotification::OperationExecuted {
                operation: spec.name.to_string(),
                principal_id: principal.principal_id.clone(),
            });
        Ok(res)
    }
}

fn req_str<'a>(v: &'a Value, key: &str) -> Result<&'a str, MeshServerError> {
    v.get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| MeshServerError::BadRequest(format!("missing required string '{key}'")))
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}
