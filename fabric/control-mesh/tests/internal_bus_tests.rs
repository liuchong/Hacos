use async_trait::async_trait;
use serde_json::json;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use control_mesh::internal::{
    InternalBridgeError, InternalMeshBridge, InternalSendOutcome, InternalSendRequest,
    InternalSessionInfo, InternalSessionTransport,
};
use control_mesh::store::MeshStore;
use domain_proto::mesh::BusyPolicy;

struct MockInternalTransport {
    sessions: HashMap<String, InternalSessionInfo>,
    delivered: Mutex<Vec<(String, String, String, String)>>, // (session_id, mode, text, ctx_id)
}

#[async_trait]
impl InternalSessionTransport for MockInternalTransport {
    async fn list_sessions(&self) -> Result<Vec<InternalSessionInfo>, InternalBridgeError> {
        Ok(self.sessions.values().cloned().collect())
    }
    async fn get_session(
        &self,
        session_id: &str,
    ) -> Result<Option<InternalSessionInfo>, InternalBridgeError> {
        Ok(self.sessions.get(session_id).cloned())
    }
    async fn deliver_immediate(
        &self,
        session_id: &str,
        text: &str,
        dispatch_context_id: &str,
    ) -> Result<(), InternalBridgeError> {
        self.delivered.lock().expect("lock").push((
            session_id.to_string(),
            "immediate".to_string(),
            text.to_string(),
            dispatch_context_id.to_string(),
        ));
        Ok(())
    }
    async fn deliver_steer(
        &self,
        session_id: &str,
        text: &str,
        dispatch_context_id: &str,
    ) -> Result<(), InternalBridgeError> {
        self.delivered.lock().expect("lock").push((
            session_id.to_string(),
            "steer".to_string(),
            text.to_string(),
            dispatch_context_id.to_string(),
        ));
        Ok(())
    }
    async fn deliver_queue(
        &self,
        session_id: &str,
        text: &str,
        dispatch_context_id: &str,
    ) -> Result<(), InternalBridgeError> {
        self.delivered.lock().expect("lock").push((
            session_id.to_string(),
            "queue".to_string(),
            text.to_string(),
            dispatch_context_id.to_string(),
        ));
        Ok(())
    }
}

#[tokio::test]
async fn internal_mesh_bridge_routes_steer_queue_and_persists_dispatch_context() {
    let mut sessions = HashMap::new();
    sessions.insert(
        "sess_b".to_string(),
        InternalSessionInfo {
            session_id: "sess_b".to_string(),
            title: "Steerable B".to_string(),
            directory: "/repo".to_string(),
            harness_id: "codex".to_string(),
            mid_turn_steer: true,
            busy: true,
            parent_session_id: None,
        },
    );
    sessions.insert(
        "sess_c".to_string(),
        InternalSessionInfo {
            session_id: "sess_c".to_string(),
            title: "Queue-only C".to_string(),
            directory: "/repo".to_string(),
            harness_id: "claude".to_string(),
            mid_turn_steer: false,
            busy: true,
            parent_session_id: None,
        },
    );

    let store = MeshStore::open_in_memory().expect("store");
    let transport = Arc::new(MockInternalTransport {
        sessions,
        delivered: Mutex::new(Vec::new()),
    });
    let bridge = InternalMeshBridge::new(store.clone(), transport.clone());

    // A -> B (midTurnSteer=true, busy): Steered in-turn
    let res_b = bridge
        .send_message(InternalSendRequest {
            from_agent_id: "sess_a".to_string(),
            to_session_id: "sess_b".to_string(),
            text: "Please check regression tests".to_string(),
            busy_policy: BusyPolicy::Steer,
            root_delivery_id: "del_root_1".to_string(),
            reply_context_id: Some("rc_1".to_string()),
            summary: "Handover B".to_string(),
            payload_json: json!({ "priority": "high" }),
        })
        .await
        .expect("steer b");
    assert_eq!(res_b.mode, InternalSendOutcome::Steered);
    let saved_ctx = store
        .get_dispatch_context(&res_b.dispatch_context_id)
        .expect("get ctx")
        .expect("present");
    assert_eq!(saved_ctx.from_agent_id, "sess_a");
    assert_eq!(saved_ctx.reply_context_id.as_deref(), Some("rc_1"));

    // A -> C (midTurnSteer=false, Steer requested): explicit BusyInputUnsupported
    let err_c = bridge
        .send_message(InternalSendRequest {
            from_agent_id: "sess_a".to_string(),
            to_session_id: "sess_c".to_string(),
            text: "Cannot interrupt".to_string(),
            busy_policy: BusyPolicy::Steer,
            root_delivery_id: "del_root_2".to_string(),
            reply_context_id: None,
            summary: "Handover C fail".to_string(),
            payload_json: json!({}),
        })
        .await
        .expect_err("steer unsupported on C");
    assert!(matches!(err_c, InternalBridgeError::BusyInputUnsupported(_)));

    // A -> C with Queue: Queued cleanly
    let res_c = bridge
        .send_message(InternalSendRequest {
            from_agent_id: "sess_a".to_string(),
            to_session_id: "sess_c".to_string(),
            text: "Queued follow-up".to_string(),
            busy_policy: BusyPolicy::Queue,
            root_delivery_id: "del_root_3".to_string(),
            reply_context_id: None,
            summary: "Handover C queue".to_string(),
            payload_json: json!({}),
        })
        .await
        .expect("queue c");
    assert_eq!(res_c.mode, InternalSendOutcome::Queued);
}
