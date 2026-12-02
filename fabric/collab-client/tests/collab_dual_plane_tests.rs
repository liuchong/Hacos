use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::post;
use axum::{Json, Router};
use serde_json::{Value, json};
use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
use collab_client::dual_plane::handle_incoming_remote_reply;
use collab_client::{
    AcquireClaimInput, ClaimOutcome, CollabClientError, CollabHubClient, DualPlaneDelivery,
    DualPlaneError, DualPlaneMessenger, ImFallbackSender, IssueRemoteReplyTokenInput,
    MeshSendInput, ReleaseClaimInput, RemoteReplyCommand, RemoteReplyDispatchInput,
    RemoteReplyDispatcher, UpsertMeshTopologyInput, parse_mesh_im_message,
};

#[derive(Default)]
struct MockHubState {
    claims: Mutex<HashSet<String>>,
    nodes: Mutex<Vec<Value>>,
    acked: Mutex<Vec<String>>,
}

async fn spawn_mock_hub() -> (SocketAddr, Arc<MockHubState>, tokio::task::JoinHandle<()>) {
    let state = Arc::new(MockHubState::default());
    let app = Router::new()
        .route("/mesh/send", post(mock_send))
        .route("/mesh/mailbox/ack", post(mock_ack))
        .route("/mesh/claims/acquire", post(mock_acquire))
        .route("/mesh/claims/release", post(mock_release))
        .route("/mesh/topology/report", post(mock_report))
        .route("/mesh/topology/snapshot", post(mock_snapshot))
        .route("/mesh/remote-reply/issue", post(mock_issue))
        .route("/mesh/remote-reply/dispatch", post(mock_dispatch))
        .with_state(Arc::clone(&state));
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind mock");
    let addr = listener.local_addr().expect("addr");
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (addr, state, handle)
}

async fn mock_send(Json(body): Json<Value>) -> Json<Value> {
    let eid = body["envelope_id"]
        .as_str()
        .unwrap_or("env_auto")
        .to_owned();
    Json(json!({
        "ok": true,
        "outcome": { "delivery": "delivered", "envelope_id": eid }
    }))
}

async fn mock_ack(State(s): State<Arc<MockHubState>>, Json(body): Json<Value>) -> Json<Value> {
    let eid = body["envelope_id"].as_str().unwrap_or("").to_owned();
    s.acked.lock().expect("lock").push(eid);
    Json(json!({ "ok": true, "acked": true }))
}

async fn mock_acquire(
    State(s): State<Arc<MockHubState>>,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    let key = format!(
        "{}:{}:{}",
        body["channel"].as_str().unwrap_or(""),
        body["native_event_id"].as_str().unwrap_or(""),
        body["group_id"].as_str().unwrap_or("")
    );
    let mut claims = s.claims.lock().expect("lock");
    if claims.contains(&key) {
        return (
            StatusCode::CONFLICT,
            Json(json!({ "ok": false, "error": "claim already active" })),
        );
    }
    claims.insert(key);
    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "claim": {
                "claim_id": "clm_1",
                "team_id": "team_default",
                "channel": body["channel"],
                "native_event_id": body["native_event_id"],
                "group_id": body["group_id"],
                "holder_route_id": body["holder_route_id"],
                "lease_expires_at": "2099-01-01T00:00:00Z",
                "created_at": "2026-11-26T00:00:00Z"
            }
        })),
    )
}

async fn mock_release(
    State(s): State<Arc<MockHubState>>,
    Json(body): Json<Value>,
) -> Json<Value> {
    let key = format!(
        "{}:{}:{}",
        body["channel"].as_str().unwrap_or(""),
        body["native_event_id"].as_str().unwrap_or(""),
        body["group_id"].as_str().unwrap_or("")
    );
    let removed = s.claims.lock().expect("lock").remove(&key);
    Json(json!({ "ok": true, "released": removed }))
}

async fn mock_report(State(s): State<Arc<MockHubState>>, Json(body): Json<Value>) -> Json<Value> {
    let summary = json!({
        "route_id": body["route_id"],
        "team_id": "team_default",
        "node_name": body["node_name"],
        "capabilities": body["capabilities"],
        "subscription_groups": body["subscription_groups"],
        "agent_count": body["agent_count"],
        "online": true,
        "updated_at": "2026-11-26T00:00:00Z"
    });
    s.nodes.lock().expect("lock").push(summary.clone());
    Json(json!({ "ok": true, "node": summary }))
}

async fn mock_snapshot(State(s): State<Arc<MockHubState>>) -> Json<Value> {
    let nodes = s.nodes.lock().expect("lock").clone();
    Json(json!({ "ok": true, "nodes": nodes }))
}

async fn mock_issue(Json(body): Json<Value>) -> Json<Value> {
    Json(json!({
        "ok": true,
        "token": {
            "token_id": "rrt_123",
            "team_id": "team_default",
            "origin_route_id": body["origin_route_id"],
            "channel": body["channel"],
            "connection_id": body["connection_id"],
            "conversation_id": body["conversation_id"],
            "message_id": body["message_id"],
            "thread_id": body["thread_id"],
            "expires_at": "2099-01-01T00:00:00Z",
            "created_at": "2026-11-26T00:00:00Z"
        }
    }))
}

async fn mock_dispatch() -> Json<Value> {
    Json(json!({
        "ok": true,
        "origin_route_id": "rt_node_a",
        "outcome": { "delivery": "delivered", "envelope_id": "env_reply_1" }
    }))
}

struct RecordingImFallback {
    sent: Mutex<Vec<(String, String)>>,
}

#[async_trait::async_trait]
impl ImFallbackSender for RecordingImFallback {
    async fn send_im_envelope(
        &self,
        conversation_id: &str,
        rendered_message: &str,
    ) -> anyhow::Result<String> {
        self.sent
            .lock()
            .expect("lock")
            .push((conversation_id.to_owned(), rendered_message.to_owned()));
        Ok("om_fallback_msg_1".to_owned())
    }
}

struct RecordingReplyDispatcher {
    replies: Mutex<Vec<RemoteReplyCommand>>,
}

#[async_trait::async_trait]
impl RemoteReplyDispatcher for RecordingReplyDispatcher {
    async fn dispatch_local_im_reply(&self, cmd: &RemoteReplyCommand) -> anyhow::Result<()> {
        self.replies.lock().expect("lock").push(cmd.clone());
        Ok(())
    }
}

#[tokio::test]
async fn test_client_claims_redaction_and_dual_plane_fallback() {
    let (addr, hub_state, handle) = spawn_mock_hub().await;
    let client = CollabHubClient::new(&format!("http://{addr}"), "test-token");

    // Topology report scrubs local home paths client-side BEFORE network transport
    let reported = client
        .report_topology(&UpsertMeshTopologyInput {
            route_id: "rt_node_a".to_owned(),
            node_name: "Studio /Users/alice/dev".to_owned(),
            capabilities: vec!["mesh".to_owned(), "path=/home/bob/bin".to_owned()],
            subscription_groups: vec!["grp_ops".to_owned()],
            agent_count: 4,
        })
        .await
        .expect("report topology");
    assert_eq!(reported.node_name, "Studio <local-home>/dev");
    assert_eq!(reported.capabilities[1], "path=<local-home>/bin");

    let snap = client.fetch_topology_snapshot().await.expect("snapshot");
    assert_eq!(snap.len(), 1);

    // High-risk secret blocked on client before network send
    let blocked = client
        .send_mesh_envelope(&MeshSendInput {
            envelope_id: None,
            from_route_id: "rt_node_a".to_owned(),
            to_route_id: "rt_node_b".to_owned(),
            kind: "handoff".to_owned(),
            reply_token_id: None,
            payload: json!({ "api_key": "sk-live-secret1234567890abcdef" }),
        })
        .await;
    assert!(matches!(blocked, Err(CollabClientError::PolicyBlocked(_))));

    // Cluster dedup claim + 409 conflict + release + mailbox ack
    let first = client
        .acquire_cluster_claim(&AcquireClaimInput {
            channel: "lark".to_owned(),
            native_event_id: "om_evt_1".to_owned(),
            group_id: "grp_ops".to_owned(),
            holder_route_id: "rt_node_a".to_owned(),
            lease_ttl_sec: Some(300),
        })
        .await
        .expect("first acquire");
    assert!(matches!(first, ClaimOutcome::Acquired(_)));

    let second = client
        .acquire_cluster_claim(&AcquireClaimInput {
            channel: "lark".to_owned(),
            native_event_id: "om_evt_1".to_owned(),
            group_id: "grp_ops".to_owned(),
            holder_route_id: "rt_node_b".to_owned(),
            lease_ttl_sec: Some(300),
        })
        .await
        .expect("second acquire");
    assert!(matches!(second, ClaimOutcome::Conflict(_)));

    assert!(
        client
            .release_cluster_claim(&ReleaseClaimInput {
                channel: "lark".to_owned(),
                native_event_id: "om_evt_1".to_owned(),
                group_id: "grp_ops".to_owned(),
                holder_route_id: "rt_node_a".to_owned(),
            })
            .await
            .expect("release")
    );
    assert!(client.ack_mesh_mailbox("env_1").await.expect("ack"));
    assert_eq!(hub_state.acked.lock().expect("lock").len(), 1);

    // Issue + dispatch remote reply + Node A incoming handler
    let tok = client
        .issue_remote_reply_token(&IssueRemoteReplyTokenInput {
            origin_route_id: "rt_node_a".to_owned(),
            channel: "lark".to_owned(),
            connection_id: "conn_1".to_owned(),
            conversation_id: "oc_1".to_owned(),
            message_id: "om_1".to_owned(),
            thread_id: Some("omt_1".to_owned()),
            ttl_sec: None,
        })
        .await
        .expect("issue token");
    assert_eq!(tok.token_id, "rrt_123");

    let disp = client
        .dispatch_remote_reply(&RemoteReplyDispatchInput {
            token_id: tok.token_id,
            from_route_id: "rt_node_b".to_owned(),
            text: "Build done under /Users/alice/app".to_owned(),
            add_get: true,
        })
        .await
        .expect("dispatch reply");
    assert_eq!(disp.origin_route_id, "rt_node_a");

    let dispatcher = RecordingReplyDispatcher {
        replies: Mutex::new(Vec::new()),
    };
    handle_incoming_remote_reply(
        json!({
            "channel": "lark",
            "connection_id": "conn_1",
            "conversation_id": "oc_1",
            "message_id": "om_1",
            "thread_id": "omt_1",
            "text": "Remote done",
            "add_get": true
        }),
        &dispatcher,
    )
    .await
    .expect("incoming remote reply");
    assert_eq!(dispatcher.replies.lock().expect("lock").len(), 1);

    // Dual-plane Relay online -> uses Relay (no IM fallback)
    let fallback = RecordingImFallback {
        sent: Mutex::new(Vec::new()),
    };
    let online_messenger = DualPlaneMessenger::new(Some(&client), Some(&fallback));
    let relay_res = online_messenger
        .send_or_fallback(
            MeshSendInput {
                envelope_id: Some("env_relay_ok".to_owned()),
                from_route_id: "rt_node_a".to_owned(),
                to_route_id: "rt_node_b".to_owned(),
                kind: "handoff".to_owned(),
                reply_token_id: None,
                payload: json!({ "task": "lint" }),
            },
            "Lint task dispatched",
            "Run cargo clippy",
            Some("oc_mesh_group"),
        )
        .await
        .expect("relay send");
    assert!(matches!(relay_res, DualPlaneDelivery::Relay(_)));
    assert!(fallback.sent.lock().expect("lock").is_empty());

    // Relay down -> automatic # Mesh MDP/1.1 IM fallback
    handle.abort();
    let dead_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let dead_addr = dead_listener.local_addr().expect("dead addr");
    drop(dead_listener);
    let dead_client = CollabHubClient::new(&format!("http://{dead_addr}"), "test-token");
    let degraded_messenger = DualPlaneMessenger::new(Some(&dead_client), Some(&fallback));

    let fb_res = degraded_messenger
        .send_or_fallback(
            MeshSendInput {
                envelope_id: Some("env_fb_1".to_owned()),
                from_route_id: "rt_node_a".to_owned(),
                to_route_id: "rt_node_b".to_owned(),
                kind: "handoff".to_owned(),
                reply_token_id: None,
                payload: json!({ "task": "deploy" }),
            },
            "Fallback handoff from Studio A to /Users/alice/proj",
            "Deploy package",
            Some("oc_mesh_group"),
        )
        .await
        .expect("im fallback send");

    match fb_res {
        DualPlaneDelivery::ImFallback {
            envelope_id,
            message_id,
            rendered_text,
        } => {
            assert_eq!(envelope_id, "env_fb_1");
            assert_eq!(message_id, "om_fallback_msg_1");
            let (headline, parsed) = parse_mesh_im_message(&rendered_text).expect("parse fallback");
            assert_eq!(headline, "Fallback handoff from Studio A to <local-home>/proj");
            assert_eq!(parsed.envelope_id, "env_fb_1");
            assert_eq!(parsed.to_node, "rt_node_b");
        }
        DualPlaneDelivery::Relay(_) => panic!("expected IM fallback when relay down"),
    }

    // Policy block must NOT degrade to IM fallback
    let blocked_fb = degraded_messenger
        .send_or_fallback(
            MeshSendInput {
                envelope_id: None,
                from_route_id: "rt_node_a".to_owned(),
                to_route_id: "rt_node_b".to_owned(),
                kind: "handoff".to_owned(),
                reply_token_id: None,
                payload: json!({ "token": "cli_abcdef1234567890" }),
            },
            "Blocked",
            "Secret",
            Some("oc_mesh_group"),
        )
        .await;
    assert!(matches!(blocked_fb, Err(DualPlaneError::PolicyBlocked(_))));
}
