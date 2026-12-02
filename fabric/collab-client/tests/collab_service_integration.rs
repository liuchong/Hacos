use axum::extract::ws::{Message as WsMessage, WebSocketUpgrade};
use axum::extract::State;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{Value, json};
use std::process::Command;
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
use tokio::time::{Duration, timeout};
use collab_client::{CollabService, CollabServiceOptions};

#[derive(Default)]
struct MockHubState {
    calls: Mutex<Vec<(String, Value)>>,
    last_patch_body: Mutex<String>,
}

async fn mock_post(
    State(state): State<Arc<MockHubState>>,
    axum::extract::OriginalUri(uri): axum::extract::OriginalUri,
    Json(body): Json<Value>,
) -> Json<Value> {
    let path = uri.path().to_string();
    state
        .calls
        .lock()
        .expect("calls mutex")
        .push((path.clone(), body.clone()));

    match path.as_str() {
        "/auth/whoami" => Json(json!({
            "ok": true,
            "auth": { "user_id": "user_alice", "team_id": "team_demo_core" }
        })),
        "/actors/register" | "/actors/heartbeat" => Json(json!({
            "ok": true,
            "actor": {
                "actor_id": body.get("actor_id").and_then(Value::as_str).unwrap_or("act_local"),
                "team_id": "team_demo_core",
                "owner_user_id": "user_alice",
                "kind": body.get("kind").and_then(Value::as_str).unwrap_or("agent"),
                "display_name": body.get("display_name").and_then(Value::as_str).unwrap_or("Local"),
                "state": body.get("state").and_then(Value::as_str).unwrap_or("idle"),
                "capabilities": body.get("capabilities").cloned().unwrap_or_else(|| json!([])),
                "heartbeat_ttl_sec": 90,
                "lease_expires_at": "2099-01-01T00:00:00Z",
                "updated_at": "2026-11-29T00:00:00Z"
            }
        })),
        "/actors/discover" => Json(json!({
            "ok": true,
            "actors": [{ "actor_id": "act_local", "state": "idle" }]
        })),
        "/broadcasts/create" | "/broadcasts/claim" => Json(json!({
            "ok": true,
            "broadcast": {
                "broadcast_id": "bc_1",
                "title": body.get("title").and_then(Value::as_str).unwrap_or("t"),
                "state": if path == "/broadcasts/claim" { "claimed" } else { "open" }
            }
        })),
        "/broadcasts/list" => Json(json!({ "ok": true, "broadcasts": [{ "broadcast_id": "bc_1" }] })),
        "/broadcasts/ack" => Json(json!({ "ok": true, "ack": { "ack_id": "ack_1" } })),
        "/processes/share" | "/processes/append-step" | "/processes/get" => Json(json!({
            "ok": true,
            "process": { "process_id": "proc_1", "state": "working", "steps": [] },
            "view_url": "https://hub.example/p/proc_1"
        })),
        "/processes/list" => Json(json!({ "ok": true, "processes": [{ "process_id": "proc_1" }] })),
        "/handoffs/create" | "/handoffs/accept" => Json(json!({
            "ok": true,
            "handoff": { "handoff_id": "hof_1", "state": "open", "patch_artifact_id": "art_patch_1" },
            "view_url": "https://hub.example/h/hof_1"
        })),
        "/handoffs/get" => Json(json!({
            "ok": true,
            "handoff": {
                "handoff_id": "hof_1",
                "state": "open",
                "patch_artifact_id": "art_patch_1"
            }
        })),
        "/handoffs/list" => Json(json!({ "ok": true, "handoffs": [{ "handoff_id": "hof_1" }] })),
        "/artifacts/upload" => {
            let patch = body
                .get("body")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            *state.last_patch_body.lock().expect("patch mutex") = patch.clone();
            Json(json!({
                "ok": true,
                "artifact": {
                    "artifact_id": "art_patch_1",
                    "kind": body.get("kind").and_then(Value::as_str).unwrap_or("text"),
                    "body": patch
                }
            }))
        }
        "/artifacts/get" => {
            let patch = state.last_patch_body.lock().expect("patch mutex").clone();
            Json(json!({
                "ok": true,
                "artifact": {
                    "artifact_id": "art_patch_1",
                    "kind": "git_patch",
                    "body": patch
                }
            }))
        }
        _ => Json(json!({ "ok": false, "error": format!("unhandled {path}") })),
    }
}

async fn mock_ws(ws: WebSocketUpgrade) -> impl IntoResponse {
    ws.on_upgrade(|mut socket| async move {
        let ev = json!({
            "type": "event",
            "event": {
                "event_id": "ev_ws_1",
                "event_type": "broadcast.created",
                "team_id": "team_demo_core",
                "target_id": "bc_1",
                "payload": {},
                "created_at": "2026-11-29T00:00:00Z"
            }
        });
        let _ = socket.send(WsMessage::Text(ev.to_string().into())).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
    })
}

fn run_git(dir: &std::path::Path, args: &[&str]) {
    let status = Command::new("git")
        .args(args)
        .current_dir(dir)
        .status()
        .expect("spawn git");
    assert!(status.success(), "git {:?} failed", args);
}

#[tokio::test]
async fn collab_service_handles_all_ops_ws_events_redaction_and_git_patch() {
    let hub_state = Arc::new(MockHubState::default());
    let app = Router::new()
        .route("/ws", get(mock_ws))
        .fallback(post(mock_post))
        .with_state(Arc::clone(&hub_state));
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock hub");
    let addr = listener.local_addr().expect("hub addr");
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let tmp = std::env::temp_dir().join(format!("iw_collab_int_{}", uuid::Uuid::new_v4().simple()));
    let cfg_path = tmp.join("collab").join("config.json");
    let repo_dir = tmp.join("repo");
    let target_repo = tmp.join("target");
    std::fs::create_dir_all(&repo_dir).expect("mkdir repo");
    std::fs::create_dir_all(&target_repo).expect("mkdir target");

    run_git(&repo_dir, &["init"]);
    run_git(&repo_dir, &["config", "user.email", "test@example.com"]);
    run_git(&repo_dir, &["config", "user.name", "Tester"]);
    std::fs::write(repo_dir.join("note.txt"), "hello\n").expect("write note");
    run_git(&repo_dir, &["add", "note.txt"]);
    run_git(&repo_dir, &["commit", "-m", "init"]);
    run_git(
        &tmp,
        &[
            "clone",
            repo_dir.to_str().expect("repo str"),
            target_repo.to_str().expect("target str"),
        ],
    );
    std::fs::write(
        repo_dir.join("note.txt"),
        "hello\nfrom /Users/alice/dev\n",
    )
    .expect("dirty note");

    let service = CollabService::new(CollabServiceOptions {
        config_path: cfg_path.clone(),
        disable_websocket: false,
        disable_heartbeat: true,
    });
    let mut events_rx = service.subscribe();

    let snap = service
        .handle_request(json!({
            "type": "configure",
            "hubUrl": format!("http://{addr}"),
            "token": "tok_collab_test"
        }))
        .await
        .expect("configure");
    assert_eq!(snap.get("connected").and_then(Value::as_bool), Some(true));
    assert_eq!(
        snap.get("teamId").and_then(Value::as_str),
        Some("team_demo_core")
    );

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&cfg_path)
            .expect("cfg meta")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);
    }

    let mut seen_hub_event = false;
    let mut seen_ws_connected = false;
    for _ in 0..8 {
        if let Ok(Ok(ev)) = timeout(Duration::from_millis(500), events_rx.recv()).await {
            if ev.get("type").and_then(Value::as_str) == Some("ws.state")
                && ev.get("connected").and_then(Value::as_bool) == Some(true)
            {
                seen_ws_connected = true;
            }
            if ev.get("type").and_then(Value::as_str) == Some("hub.event") {
                seen_hub_event = true;
            }
            if seen_ws_connected && seen_hub_event {
                break;
            }
        }
    }
    assert!(seen_ws_connected, "expected ws.state connected=true");
    assert!(seen_hub_event, "expected hub.event from mock ws");

    service
        .handle_request(json!({
            "type": "register",
            "kind": "agent",
            "displayName": "Rust Actor",
            "capabilities": ["rust"]
        }))
        .await
        .expect("register");

    for req in [
        json!({ "type": "status" }),
        json!({ "type": "set_status", "state": "working", "currentTask": "testing" }),
        json!({ "type": "discover", "query": "Rust" }),
        json!({ "type": "create_broadcast", "title": "t", "summary": "s" }),
        json!({ "type": "list_broadcasts" }),
        json!({ "type": "claim_broadcast", "broadcastId": "bc_1" }),
        json!({ "type": "ack", "targetKind": "broadcast", "targetId": "bc_1", "decision": "noted" }),
        json!({ "type": "share_process", "title": "p", "summary": "s", "visibility": "team", "state": "working" }),
        json!({ "type": "append_process_step", "processId": "proc_1", "title": "step", "status": "done" }),
        json!({ "type": "get_process", "processId": "proc_1" }),
        json!({ "type": "list_processes" }),
        json!({ "type": "create_handoff", "title": "h", "summary": "s", "visibility": "team" }),
        json!({ "type": "get_handoff", "handoffId": "hof_1" }),
        json!({ "type": "list_handoffs" }),
        json!({ "type": "accept_handoff", "handoffId": "hof_1" }),
    ] {
        service.handle_request(req).await.expect("collab op");
    }

    let exported = service
        .handle_request(json!({
            "type": "export_git_patch",
            "cwd": repo_dir.to_str().expect("repo str")
        }))
        .await
        .expect("export_git_patch");
    let body = exported
        .get("artifact")
        .and_then(|a| a.get("body"))
        .and_then(Value::as_str)
        .expect("patch body");
    assert!(!body.contains("/Users/alice"));
    assert!(body.contains("<local-home>"));

    let uploaded = service
        .handle_request(json!({
            "type": "upload_artifact",
            "kind": "log",
            "title": "clean",
            "visibility": "team",
            "body": "path=/Users/bob/project"
        }))
        .await
        .expect("upload clean");
    assert!(
        uploaded
            .get("artifact")
            .and_then(|a| a.get("body"))
            .and_then(Value::as_str)
            .expect("uploaded body")
            .contains("<local-home>")
    );

    let fetched = service
        .handle_request(json!({ "type": "get_artifact", "artifactId": "art_patch_1" }))
        .await
        .expect("get_artifact");
    assert!(fetched.get("artifact").is_some());

    // Re-export diff so target_repo applies the actual git patch cleanly
    service
        .handle_request(json!({
            "type": "export_git_patch",
            "cwd": repo_dir.to_str().expect("repo str")
        }))
        .await
        .expect("re-export git patch");

    let applied = service
        .handle_request(json!({
            "type": "apply_handoff_patch",
            "handoffId": "hof_1",
            "cwd": target_repo.to_str().expect("target str")
        }))
        .await
        .expect("apply_handoff_patch");
    assert_eq!(applied.get("applied").and_then(Value::as_bool), Some(true));
    let target_text = std::fs::read_to_string(target_repo.join("note.txt")).expect("read target");
    assert!(target_text.contains("<local-home>"));

    let blocked = service
        .handle_request(json!({
            "type": "upload_artifact",
            "kind": "log",
            "title": "secret",
            "visibility": "team",
            "body": "-----BEGIN PRIVATE KEY-----\nabcdef\n"
        }))
        .await;
    assert!(blocked.is_err());

    service.shutdown().await;
    srv.abort();
    let _ = std::fs::remove_dir_all(&tmp);
}
