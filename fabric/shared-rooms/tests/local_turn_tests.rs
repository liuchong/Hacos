use axum::extract::{Path, State};
use axum::routing::post;
use axum::{Json, Router};
use serde_json::{Map, Value, json};
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
use shared_rooms::RoomService;
use shared_rooms::local_turn::{
    SidecarStepOutcome, evaluate_sidecar_messages, format_local_context_prompt,
    resolve_harness_model, resolve_local_directory,
};

#[test]
fn harness_directory_and_context_prompt_helpers_match_contract() {
    assert_eq!(
        resolve_harness_model(Some("codex"), None, None, None),
        (
            Some("harness-codex".to_string()),
            Some("gpt-5.4".to_string()),
            "codex/gpt-5.4".to_string(),
        )
    );
    assert_eq!(
        resolve_harness_model(None, Some("openai"), Some("gpt-5"), None),
        (
            Some("openai".to_string()),
            Some("gpt-5".to_string()),
            "openai/gpt-5".to_string(),
        )
    );

    let mut project_dirs = Map::new();
    project_dirs.insert("demo".to_string(), json!("/repo/demo"));
    let mut inherited = Map::new();
    inherited.insert("alt".to_string(), json!("/repo/alt"));
    assert_eq!(
        resolve_local_directory(
            None,
            Some("demo"),
            &project_dirs,
            &inherited,
            "/fallback"
        ),
        "/repo/demo"
    );
    assert_eq!(
        resolve_local_directory(
            None,
            Some("missing"),
            &Map::new(),
            &inherited,
            "/fallback"
        ),
        "/repo/alt"
    );
    assert_eq!(
        resolve_local_directory(Some("/explicit"), None, &project_dirs, &inherited, "/fallback"),
        "/explicit"
    );

    let bundle = json!({
        "room_id": "rm_1",
        "title": "Design Room",
        "checkpoint_text": "Checked specs",
        "projects": [{ "project_key": "demo", "default_branch": "master" }],
        "online_nodes": [{ "node_id": "n1", "display_name": "Mac", "capabilities": ["codex"] }],
        "recent_events": [
            { "event_type": "user_message", "actor_name": "Alice", "payload": { "text": "hi" } },
            { "event_type": "assistant_final", "runner_kind": "codex", "model_label": "gpt-5", "payload": { "text": "done" } }
        ]
    });
    let prompt = format_local_context_prompt(&bundle, "Run check", Some("demo"));
    assert!(prompt.contains("<shared_room_context room_id=\"rm_1\" title=\"Design Room\">"));
    assert!(prompt.contains("- demo (master)"));
    assert!(prompt.contains("hacos_room"));
    assert!(prompt.ends_with("[Target project: demo]\n\nRun check"));
}

#[test]
fn evaluate_sidecar_messages_handles_deltas_completion_and_errors() {
    let msgs1 = vec![
        json!({ "type": "user", "id": "msg_u1" }),
        json!({
            "type": "assistant",
            "id": "ast_1",
            "model": { "providerID": "openai", "id": "gpt-5" },
            "content": [{ "type": "text", "text": "Halfway " }]
        }),
    ];
    let step1 = evaluate_sidecar_messages(&msgs1, "msg_u1", "", "hacos-native");
    assert_eq!(
        step1,
        SidecarStepOutcome {
            done: false,
            model_label: "openai/gpt-5".to_string(),
            sent_text: "Halfway ".to_string(),
            text_delta: Some("Halfway ".to_string()),
            fail_error: None,
            final_text: None,
        }
    );

    let msgs2 = vec![
        json!({ "type": "user", "id": "msg_u1" }),
        json!({
            "type": "assistant",
            "id": "ast_1",
            "model": { "providerID": "openai", "id": "gpt-5" },
            "time": { "completed": 12345 },
            "content": [{ "type": "text", "text": "Halfway Done!" }]
        }),
    ];
    let step2 = evaluate_sidecar_messages(&msgs2, "msg_u1", &step1.sent_text, &step1.model_label);
    assert!(step2.done);
    assert_eq!(step2.text_delta.as_deref(), Some("Done!"));
    assert_eq!(step2.final_text.as_deref(), Some("Halfway Done!"));

    let msgs_err = vec![
        json!({ "type": "user", "id": "msg_u2" }),
        json!({
            "type": "assistant",
            "error": { "message": "sidecar boom" },
            "content": []
        }),
    ];
    let step_err = evaluate_sidecar_messages(&msgs_err, "msg_u2", "", "local/m");
    assert!(step_err.done);
    assert_eq!(step_err.fail_error.as_deref(), Some("sidecar boom"));
}

#[derive(Default)]
struct MockHubState {
    leased_actions: Vec<String>,
    events: Vec<Value>,
}

async fn handle_lease(
    State(st): State<Arc<Mutex<MockHubState>>>,
    Path(_room_id): Path<String>,
    Json(body): Json<Value>,
) -> Json<Value> {
    let action = body["action"].as_str().unwrap_or("").to_string();
    st.lock().expect("lock").leased_actions.push(action.clone());
    if action == "acquire" {
        Json(json!({
            "lease": { "turn_id": "turn_mock_1", "lease_epoch": 3 },
            "context_bundle": {
                "room_id": "rm_live",
                "title": "Live Room",
                "projects": [{ "project_key": "demo", "default_branch": "main" }],
                "online_nodes": [],
                "recent_events": []
            }
        }))
    } else {
        Json(json!({ "ok": true }))
    }
}

async fn handle_events(
    State(st): State<Arc<Mutex<MockHubState>>>,
    Path(_room_id): Path<String>,
    Json(body): Json<Value>,
) -> Json<Value> {
    st.lock().expect("lock").events.push(body);
    Json(json!({ "ok": true }))
}

#[tokio::test]
async fn room_service_prepare_step_finish_drive_local_turn() {
    let hub_state = Arc::new(Mutex::new(MockHubState::default()));
    let app = Router::new()
        .route("/work/rooms/{room_id}/turns/local/lease", post(handle_lease))
        .route("/work/rooms/{room_id}/turns/local/events", post(handle_events))
        .with_state(Arc::clone(&hub_state));

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind listener");
    let addr = listener.local_addr().expect("local addr");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let service = RoomService::new();
    service
        .configure(json!({
            "origin": format!("http://{addr}"),
            "deviceToken": "dev_tok_1234567890",
            "displayName": "test-node",
        }))
        .await
        .expect("configure");

    let prep = service
        .handle_request(json!({
            "operation": "turns.local.prepare",
            "roomId": "rm_live",
            "prompt": "Check peer rig",
            "projectKey": "demo",
            "providerID": "openai",
            "modelID": "gpt-5",
            "projectDirs": { "demo": "/tmp/demo" }
        }))
        .await
        .expect("prepare");
    assert_eq!(prep["turnId"], "turn_mock_1");
    assert_eq!(prep["leaseEpoch"], 3);
    assert_eq!(prep["directory"], "/tmp/demo");
    assert_eq!(prep["modelLabel"], "openai/gpt-5");
    assert!(prep["fullPrompt"].as_str().expect("prompt").contains("<shared_room_context"));

    let step = service
        .handle_request(json!({
            "operation": "turns.local.step",
            "roomId": "rm_live",
            "turnId": prep["turnId"],
            "leaseEpoch": prep["leaseEpoch"],
            "nodeId": prep["nodeId"],
            "modelLabel": prep["modelLabel"],
            "userMessageId": prep["userMessageId"],
            "sentText": "",
            "messages": [
                { "type": "user", "id": prep["userMessageId"] },
                {
                    "type": "assistant",
                    "id": "ast_1",
                    "model": { "providerID": "openai", "id": "gpt-5" },
                    "time": { "completed": 999 },
                    "content": [{ "type": "text", "text": "All clear" }]
                }
            ]
        }))
        .await
        .expect("step");
    assert_eq!(step["done"], true);
    assert_eq!(step["sentText"], "All clear");

    service
        .handle_request(json!({
            "operation": "turns.local.finish",
            "roomId": "rm_live",
            "turnId": prep["turnId"],
            "leaseEpoch": prep["leaseEpoch"],
            "nodeId": prep["nodeId"],
        }))
        .await
        .expect("finish");

    let guard = hub_state.lock().expect("lock");
    assert_eq!(guard.leased_actions, vec!["acquire", "release"]);
    assert_eq!(guard.events.len(), 2);
    assert_eq!(guard.events[0]["event_type"], "text_delta");
    assert_eq!(guard.events[1]["event_type"], "assistant_final");
}
