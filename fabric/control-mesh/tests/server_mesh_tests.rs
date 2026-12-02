use async_trait::async_trait;
use serde_json::{Value, json};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
use hacos_cli::{DaemonTarget, invoke_gepo_op, send_mcp_jsonrpc};
use control_mesh::adapters::AdapterManager;
use control_mesh::delivery::{
    DeliveryEngine, DeliveryError, ImActionPort, IngestOutcome, TargetDispatchOutcome,
    TargetDispatchPort, WORKING_EMOJI,
};
use control_mesh::internal::{
    InternalBridgeError, InternalMeshBridge, InternalSendRequest, InternalSessionInfo,
    InternalSessionTransport,
};
use control_mesh::rules::{MatchMode, Predicate, RuleBranch, RuleSpec, TextScope};
use control_mesh::server::dispatch::InternalSendPort;
use control_mesh::server::{
    ClientRole, MeshAuthPolicy, MeshServerError, MeshServerState, build_mesh_router,
    start_mesh_uds_server,
};
use control_mesh::store::{MeshStore, SubscriptionRecord};
use domain_proto::im::{ImChannel, ImIdentityKind, ImMentionTarget, NormalizedEvent};
use domain_proto::mesh::{BusyPolicy, ContextPolicy};

struct MeshTestImPort {
    sent_replies: Mutex<Vec<(ImChannel, String, ImIdentityKind, String)>>,
    added_reactions: Mutex<Vec<(String, String)>>,
    removed_reactions: Mutex<Vec<(String, String)>>,
}

impl MeshTestImPort {
    fn new() -> Self {
        Self {
            sent_replies: Mutex::new(Vec::new()),
            added_reactions: Mutex::new(Vec::new()),
            removed_reactions: Mutex::new(Vec::new()),
        }
    }
}

#[async_trait]
impl ImActionPort for MeshTestImPort {
    async fn send_message(
        &self,
        channel: ImChannel,
        connection_id: &str,
        identity_kind: ImIdentityKind,
        _conversation_id: &str,
        _reply_to_message_id: Option<&str>,
        text: &str,
        _mentions: &[ImMentionTarget],
    ) -> Result<String, DeliveryError> {
        self.sent_replies.lock().expect("r").push((
            channel,
            connection_id.to_string(),
            identity_kind,
            text.to_string(),
        ));
        Ok(format!("om_im_reply_{}", self.sent_replies.lock().expect("r").len()))
    }

    async fn add_reaction(
        &self,
        _channel: ImChannel,
        _connection_id: &str,
        _identity_kind: ImIdentityKind,
        _conversation_id: &str,
        message_id: &str,
        emoji_type: &str,
    ) -> Result<String, DeliveryError> {
        let mut g = self.added_reactions.lock().expect("a");
        let rid = format!("react_{}_{}", emoji_type, g.len() + 1);
        g.push((message_id.to_string(), rid.clone()));
        Ok(rid)
    }

    async fn remove_reaction(
        &self,
        _channel: ImChannel,
        _connection_id: &str,
        _identity_kind: ImIdentityKind,
        _conversation_id: &str,
        message_id: &str,
        reaction_id: &str,
    ) -> Result<(), DeliveryError> {
        self.removed_reactions
            .lock()
            .expect("d")
            .push((message_id.to_string(), reaction_id.to_string()));
        Ok(())
    }
}

struct LoopTransport {
    delivered: Mutex<Vec<(String, String, String)>>,
}

#[async_trait]
impl InternalSessionTransport for LoopTransport {
    async fn list_sessions(&self) -> Result<Vec<InternalSessionInfo>, InternalBridgeError> {
        Ok(vec![InternalSessionInfo {
            session_id: "int_sess_1".to_string(),
            title: "Main Native".to_string(),
            directory: "/repo".to_string(),
            harness_id: "native".to_string(),
            mid_turn_steer: true,
            busy: false,
            parent_session_id: None,
        }])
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
        ctx_id: &str,
    ) -> Result<(), InternalBridgeError> {
        self.delivered.lock().expect("d").push((
            session_id.to_string(),
            text.to_string(),
            ctx_id.to_string(),
        ));
        Ok(())
    }
    async fn deliver_steer(
        &self,
        session_id: &str,
        text: &str,
        ctx_id: &str,
    ) -> Result<(), InternalBridgeError> {
        self.deliver_immediate(session_id, text, ctx_id).await
    }
    async fn deliver_queue(
        &self,
        session_id: &str,
        text: &str,
        ctx_id: &str,
    ) -> Result<(), InternalBridgeError> {
        self.deliver_immediate(session_id, text, ctx_id).await
    }
}

struct BridgeDispatchAdapter {
    bridge: Arc<InternalMeshBridge<LoopTransport>>,
}

#[async_trait]
impl TargetDispatchPort for BridgeDispatchAdapter {
    async fn dispatch_wakeup(
        &self,
        _sub: &SubscriptionRecord,
        target_agent_id: &str,
        envelope: &control_mesh::rules::WakeupEnvelope,
    ) -> Result<TargetDispatchOutcome, DeliveryError> {
        self.bridge
            .send_message(InternalSendRequest {
                from_agent_id: "im_ingest".to_string(),
                to_session_id: target_agent_id.to_string(),
                text: envelope.rendered_mdp.clone(),
                busy_policy: BusyPolicy::Queue,
                root_delivery_id: envelope.delivery_id.clone(),
                reply_context_id: Some(envelope.reply_context.reply_context_id.clone()),
                summary: "Wakeup internal session".to_string(),
                payload_json: json!({}),
            })
            .await
            .map_err(|e| DeliveryError::DispatchPort(e.to_string()))?;
        Ok(TargetDispatchOutcome::Accepted)
    }
}

#[async_trait]
impl InternalSendPort for BridgeDispatchAdapter {
    async fn send_internal(
        &self,
        from_agent_id: &str,
        to_session_id: &str,
        text: &str,
        busy_policy: BusyPolicy,
        reply_context_id: Option<String>,
        summary: String,
    ) -> Result<Value, MeshServerError> {
        let res = self
            .bridge
            .send_message(InternalSendRequest {
                from_agent_id: from_agent_id.to_string(),
                to_session_id: to_session_id.to_string(),
                text: text.to_string(),
                busy_policy,
                root_delivery_id: "mesh_send".to_string(),
                reply_context_id,
                summary,
                payload_json: json!({}),
            })
            .await
            .map_err(|e| MeshServerError::BadRequest(e.to_string()))?;
        serde_json::to_value(res).map_err(|e| MeshServerError::Internal(e.to_string()))
    }
}

fn temp_sock_dir() -> PathBuf {
    let dir = PathBuf::from(format!("/tmp/iw_s_{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("mkdir");
    dir
}

#[tokio::test]
async fn gepo_mcp_uds_cli_surface_parity_plan_mode_403_and_end_to_end_im_roundtrip() {
    let store = MeshStore::open_in_memory().expect("store");
    let im_port = Arc::new(MeshTestImPort::new());
    let transport = Arc::new(LoopTransport {
        delivered: Mutex::new(Vec::new()),
    });
    let bridge = Arc::new(InternalMeshBridge::new(store.clone(), transport.clone()));
    let dispatch_adapter = Arc::new(BridgeDispatchAdapter {
        bridge: Arc::clone(&bridge),
    });
    let engine = Arc::new(DeliveryEngine::new(
        store.clone(),
        im_port.clone(),
        dispatch_adapter.clone(),
    ));
    engine.register_connection_identity("conn_bot_a", ImIdentityKind::Bot);

    let auth = Arc::new(MeshAuthPolicy::with_admin_token("secret-admin"));
    auth.register_token("plan-readonly", "plan-agent", ClientRole::PlanReadOnly);
    let adapters = Arc::new(AdapterManager::new(store.clone()));

    let mut state = MeshServerState::new(store.clone(), adapters, auth);
    state.internal_port = Some(dispatch_adapter);
    state.delivery_engine = Some(engine.clone());
    let state = Arc::new(state);

    // Start both TCP server & mesh.sock UDS server
    let sock_dir = temp_sock_dir();
    let mesh_sock = sock_dir.join("mesh.sock");
    let uds_handle = start_mesh_uds_server(&mesh_sock, build_mesh_router(Arc::clone(&state), true))
        .await
        .expect("uds start");

    let tcp_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let tcp_addr = tcp_listener.local_addr().expect("addr");
    let tcp_router = build_mesh_router(Arc::clone(&state), false);
    let tcp_handle = tokio::spawn(async move {
        let _ = axum::serve(tcp_listener, tcp_router).await;
    });

    let tcp_url = format!("http://{tcp_addr}");
    let http = reqwest::Client::new();

    // GEPO discovery & catalog parity with MCP tools/list
    let disco: Value = http
        .get(format!("{tcp_url}/.well-known/gepo"))
        .send()
        .await
        .expect("gepo")
        .json()
        .await
        .expect("json");
    assert_eq!(disco["gepo"], "0.2");

    let catalog: Value = http
        .get(format!("{tcp_url}/mesh/?.gepo"))
        .send()
        .await
        .expect("cat")
        .json()
        .await
        .expect("json");
    let ops = catalog["operations"].as_array().expect("ops");

    let (mcp_st, mcp_tools) = send_mcp_jsonrpc(
        &DaemonTarget::UnixSocket(mesh_sock.clone()),
        Some("secret-admin"),
        json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }),
    )
    .await
    .expect("mcp tools/list");
    assert_eq!(mcp_st, 200);
    assert_eq!(
        mcp_tools["result"]["tools"].as_array().expect("tools").len(),
        ops.len()
    );

    // PlanReadOnly / invalid token gets 403 Forbidden on mutating ops
    let (denied_status, _) = invoke_gepo_op(
        &DaemonTarget::HttpUrl(tcp_url.clone()),
        Some("plan-readonly"),
        "sub.upsert",
        json!({ "targetKey": "denied" }),
    )
    .await
    .expect("call");
    assert_eq!(denied_status, 403);

    // Register subscription via CLI client over mesh.sock UDS
    let sub_spec = RuleSpec {
        branches: vec![RuleBranch {
            id: "b_mesh".to_string(),
            name: "Trigger session".to_string(),
            enabled: true,
            predicate: Predicate::Text {
                pattern: "build".to_string(),
                scope: TextScope::Full,
                mode: MatchMode::Contains,
            },
            instruction_override: None,
            reply_mode: None,
            context_policy: ContextPolicy::default(),
        }],
    };
    let (up_st, up_val) = invoke_gepo_op(
        &DaemonTarget::UnixSocket(mesh_sock.clone()),
        Some("secret-admin"),
        "sub.upsert",
        json!({
            "targetKey": "sub_int_1",
            "targetId": "int_sess_1",
            "rules": sub_spec,
        }),
    )
    .await
    .expect("sub upsert");
    assert_eq!(up_st, 200);
    assert_eq!(up_val["data"]["revision"], 1);

    // Mock IM -> DeliveryEngine -> InternalMeshBridge -> MCP tools/call reply -> fixed Bot identity + Typing removed + Get added
    let ev = NormalizedEvent {
        event_id: "ev_e2e_1".to_string(),
        channel: ImChannel::Lark,
        connection_id: "conn_bot_a".to_string(),
        principal_id: "cli_bot_a".to_string(),
        conversation_id: "oc_team".to_string(),
        chat_type: "group".to_string(),
        message_id: "om_src_1".to_string(),
        root_message_id: None,
        parent_message_id: None,
        thread_id: None,
        sender_id: "ou_human".to_string(),
        sender_name: "Lead".to_string(),
        event_kind: "message".to_string(),
        text: "please trigger build pipeline".to_string(),
        mentions: vec![],
        direct_mention_self: true,
        mention_all: false,
        replied_to_self: false,
        thread_root_by_self: false,
        thread_mentioned_self: false,
        thread_participated_by_self: false,
        trigger_kind: "human".to_string(),
        created_at_ms: 1_700_000_000,
        big_emoji: None,
        raw_json: json!({}),
    };
    let IngestOutcome::Dispatched { delivery_ids } =
        engine.ingest_event(ev).await.expect("ingest")
    else {
        panic!("expected Dispatched");
    };
    assert_eq!(delivery_ids.len(), 1);
    assert_eq!(transport.delivered.lock().expect("d").len(), 1);
    assert_eq!(im_port.added_reactions.lock().expect("a").len(), 1); // Typing added

    // Call MCP `mesh_send` internal -> internal and then `mesh_reply` back to fixed IM Bot connection!
    let (send_st, _) = send_mcp_jsonrpc(
        &DaemonTarget::HttpUrl(tcp_url.clone()),
        Some("secret-admin"),
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "mesh_send",
                "arguments": {
                    "sessionId": "int_sess_1",
                    "text": "Internal follow-up from mesh",
                    "busyPolicy": "queue"
                }
            }
        }),
    )
    .await
    .expect("mcp send");
    assert_eq!(send_st, 200);
    assert_eq!(transport.delivered.lock().expect("d").len(), 2);

    let (rep_st, _) = send_mcp_jsonrpc(
        &DaemonTarget::UnixSocket(mesh_sock.clone()),
        Some("secret-admin"),
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "mesh_reply",
                "arguments": {
                    "replyContextId": "rc_conn_bot_a_oc_team_om_src_1",
                    "deliveryId": delivery_ids[0],
                    "text": "Pipeline green!",
                    "addGet": true
                }
            }
        }),
    )
    .await
    .expect("mcp reply");
    assert_eq!(rep_st, 200);

    // Fixed identity reply + Typing removed + Get added!
    {
        let replies = im_port.sent_replies.lock().expect("r");
        assert_eq!(replies[0].1, "conn_bot_a");
        assert_eq!(replies[0].2, ImIdentityKind::Bot);
        assert_eq!(im_port.removed_reactions.lock().expect("rm").len(), 1);
        assert_eq!(im_port.added_reactions.lock().expect("add").len(), 2);
        assert!(im_port.added_reactions.lock().expect("add")[0].1.contains(WORKING_EMOJI));
    }

    uds_handle.shutdown().await;
    tcp_handle.abort();
    let _ = std::fs::remove_dir_all(&sock_dir);
}
