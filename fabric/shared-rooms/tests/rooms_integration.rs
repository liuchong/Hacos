use axum::extract::ws::{Message as WsMessage, WebSocket, WebSocketUpgrade};
use axum::extract::State;
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::StreamExt;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::process::Command;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, oneshot};
use shared_rooms::{
    EffectiveRoomAuth, RoomService, detect_local_capabilities, execute_room_node_tool,
};

#[derive(Default)]
struct HubState {
    tool_result: Mutex<Option<Value>>,
    tool_tx: Mutex<Option<oneshot::Sender<Value>>>,
}

async fn start_mock_rooms_hub() -> (String, Arc<HubState>) {
    let st = Arc::new(HubState::default());
    let app = Router::new()
        .route(
            "/work/rooms/node/ws",
            get(
                |ws: WebSocketUpgrade, State(s): State<Arc<HubState>>| async move {
                    ws.on_upgrade(move |socket| handle_ws(socket, s))
                },
            ),
        )
        .route(
            "/work/rooms",
            get(|| async {
                Json(json!({
                    "rooms": [{ "room_id": "rm_rust", "title": "Rust Room" }],
                    "pending_invites": []
                }))
            }),
        )
        .route(
            "/work/rooms/{id}/nodes",
            get(|| async {
                Json(json!({ "nodes": [{ "node_id": "node_peer", "display_name": "Peer Rig" }] }))
            }),
        )
        .route(
            "/work/rooms/{id}/turns/local/lease",
            post(|Json(_): Json<Value>| async {
                Json(json!({
                    "lease": { "turn_id": "turn_1", "lease_epoch": 1 },
                    "context_bundle": { "room_id": "rm_rust", "title": "Rust Room" }
                }))
            }),
        )
        .with_state(Arc::clone(&st));

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind hub");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), st)
}

async fn handle_ws(mut socket: WebSocket, st: Arc<HubState>) {
    while let Some(Ok(msg)) = socket.next().await {
        if let WsMessage::Text(text) = msg
            && let Ok(frame) = serde_json::from_str::<Value>(&text)
        {
            match frame.get("type").and_then(Value::as_str) {
                Some("auth") => {
                    let nid = frame
                        .get("node_id")
                        .and_then(Value::as_str)
                        .unwrap_or("node_1");
                    let _ = socket
                        .send(WsMessage::Text(
                            json!({ "type": "ready", "node_id": nid, "open_id": "ou_rust" })
                                .to_string()
                                .into(),
                        ))
                        .await;
                    let _ = socket
                        .send(WsMessage::Text(
                            json!({
                                "type": "room.invite.received",
                                "invite": { "invite_token": "inv_1", "room_id": "rm_rust", "room_title": "Rust Room" }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await;
                    let _ = socket
                        .send(WsMessage::Text(
                            json!({
                                "type": "room.tool.request",
                                "call_id": "call_rust_1",
                                "room_id": "rm_rust",
                                "project_key": "demo",
                                "tool_name": "room_read",
                                "arguments": { "path": "spec.md" }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await;
                }
                Some("room.tool.result") => {
                    if let Some(res) = frame.get("result") {
                        *st.tool_result.lock().await = Some(res.clone());
                        if let Some(tx) = st.tool_tx.lock().await.take() {
                            let _ = tx.send(res.clone());
                        }
                    }
                }
                _ => {}
            }
        }
    }
}

#[tokio::test]
async fn rooms_capabilities_patch_and_hub_ws_roundtrip() {
    let caps = detect_local_capabilities(true).await;
    assert!(!caps.os.is_empty());
    assert_eq!(
        caps.harnesses
            .iter()
            .map(|h| h.harness_id.as_str())
            .collect::<Vec<_>>(),
        vec![
            "native",
            "cloud",
            "codex",
            "claude",
            "pi",
            "agy",
            "acp"
        ]
    );

    let root_a = std::env::temp_dir().join(format!("iw_wr_a_{}", uuid::Uuid::new_v4().simple()));
    let root_b = std::env::temp_dir().join(format!("iw_wr_b_{}", uuid::Uuid::new_v4().simple()));
    for dir in [&root_a, &root_b] {
        std::fs::create_dir_all(dir).expect("mkdir");
        assert!(Command::new("git").args(["init"]).current_dir(dir).status().expect("git").success());
        assert!(Command::new("git").args(["config", "user.name", "Test"]).current_dir(dir).status().expect("git").success());
        assert!(Command::new("git").args(["config", "user.email", "test@example.com"]).current_dir(dir).status().expect("git").success());
        std::fs::write(dir.join("spec.md"), "# Spec v1\n").expect("write");
        assert!(Command::new("git").args(["add", "."]).current_dir(dir).status().expect("git").success());
        assert!(Command::new("git").args(["commit", "-m", "init"]).current_dir(dir).status().expect("git").success());
    }

    let mut dirs_a = HashMap::new();
    dirs_a.insert("demo".to_string(), root_a.display().to_string());
    let auth_a = EffectiveRoomAuth {
        room_id: "rm_rust".to_string(),
        auth_mode: "scoped".to_string(),
        remote_read: "allow".to_string(),
        remote_write: "allow".to_string(),
        project_dirs: dirs_a.clone(),
    };
    let mut dirs_b = HashMap::new();
    dirs_b.insert("demo".to_string(), root_b.display().to_string());
    let auth_b = EffectiveRoomAuth {
        room_id: "rm_rust".to_string(),
        auth_mode: "scoped".to_string(),
        remote_read: "allow".to_string(),
        remote_write: "allow".to_string(),
        project_dirs: dirs_b,
    };

    let denied = execute_room_node_tool(&auth_a, "unauthorized", "room_read", &json!({ "path": "spec.md" })).await;
    assert_eq!(denied["ok"], false);
    let escaped = execute_room_node_tool(&auth_a, "demo", "room_read", &json!({ "path": "../etc/passwd" })).await;
    assert_eq!(escaped["ok"], false);

    let read_res = execute_room_node_tool(&auth_a, "demo", "room_read", &json!({ "path": "spec.md" })).await;
    assert_eq!(read_res["ok"], true);
    let edit_res = execute_room_node_tool(
        &auth_a,
        "demo",
        "room_edit",
        &json!({
            "path": "spec.md",
            "revision": read_res["revision"],
            "old_text": "Spec v1",
            "new_text": "Spec v2",
        }),
    )
    .await;
    assert_eq!(edit_res["ok"], true);
    let patch = execute_room_node_tool(&auth_a, "demo", "room_export_patch", &json!({})).await;
    assert_eq!(patch["ok"], true);
    let applied = execute_room_node_tool(
        &auth_b,
        "demo",
        "room_apply_patch",
        &json!({ "diff": patch["diff"] }),
    )
    .await;
    assert_eq!(applied["ok"], true);
    assert_eq!(
        std::fs::read_to_string(root_b.join("spec.md")).expect("read b"),
        "# Spec v2\n"
    );

    // Hub WS + HTTP roundtrip
    let (origin, hub_state) = start_mock_rooms_hub().await;
    let (tx, rx) = oneshot::channel();
    *hub_state.tool_tx.lock().await = Some(tx);

    let svc = RoomService::new();
    let mut events = svc.subscribe();
    svc.configure(json!({
        "origin": origin,
        "deviceToken": "tok_rust_dev",
        "heartbeatIntervalMs": 200,
        "authByRoom": {
            "rm_rust": auth_a,
        },
    }))
    .await
    .expect("configure");
    let status = svc.connect().await.expect("connect");
    assert_eq!(status["connected"], true);
    assert_eq!(status["openId"], "ou_rust");

    let tool_reply = tokio::time::timeout(std::time::Duration::from_secs(3), rx)
        .await
        .expect("timeout")
        .expect("recv");
    assert_eq!(tool_reply["ok"], true);
    assert_eq!(tool_reply["text"], "# Spec v2\n");

    let mut saw_invite = false;
    for _ in 0..5 {
        if let Ok(Ok(ev)) = tokio::time::timeout(std::time::Duration::from_millis(500), events.recv()).await
            && ev.get("type").and_then(Value::as_str) == Some("room.invite.received")
        {
            saw_invite = true;
            break;
        }
    }
    assert!(saw_invite);

    let bridge_nodes = svc
        .handle_request(json!({ "operation": "bridge.action", "bridgeOperation": "nodes", "roomId": "rm_rust" }))
        .await
        .expect("nodes");
    assert_eq!(bridge_nodes["ok"], true);
    assert_eq!(bridge_nodes["nodes"][0]["node_id"], "node_peer");

    svc.dispose().await;
    let _ = std::fs::remove_dir_all(&root_a);
    let _ = std::fs::remove_dir_all(&root_b);
}
