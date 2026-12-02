use axum::body::Bytes;
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STD;
use serde_json::{Value, json};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::net::TcpListener;
use channel_lark::LarkWsBridgeService;

fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "iw_lark_oauth_test_{}_{}_{}",
        label,
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    std::fs::create_dir_all(&dir).expect("create test temp dir");
    dir
}

#[derive(Default)]
struct MockLarkState {
    token_polls: AtomicUsize,
    add_reaction_attempts: AtomicUsize,
    recalled: AtomicUsize,
    deleted_reactions: AtomicUsize,
}

async fn mock_tenant_token() -> Json<Value> {
    Json(json!({
        "code": 0,
        "tenant_access_token": "t-tenant-001",
        "expire": 7200
    }))
}

async fn mock_bot_info() -> Json<Value> {
    Json(json!({
        "code": 0,
        "bot": {
            "open_id": "ou_bot_99",
            "app_name": "BridgeBot",
            "avatar_url": "https://cdn.example.com/bot.png"
        }
    }))
}

async fn mock_device_auth() -> Json<Value> {
    Json(json!({
        "device_code": "dev_code_1",
        "user_code": "USER-1234",
        "verification_uri_complete": "https://accounts.example.com/verify?code=USER-1234",
        "expires_in": 300,
        "interval": 2
    }))
}

async fn mock_oauth_token(
    State(state): State<Arc<MockLarkState>>,
    body: Bytes,
) -> (StatusCode, Json<Value>) {
    let form = String::from_utf8_lossy(&body);
    if form.contains("grant_type=refresh_token") {
        return (
            StatusCode::OK,
            Json(json!({
                "access_token": "u-refreshed-2",
                "refresh_token": "rt-rotated-2",
                "expires_in": 3600,
                "scope": "im:message offline_access"
            })),
        );
    }
    let poll = state.token_polls.fetch_add(1, Ordering::Relaxed);
    if poll == 0 {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "authorization_pending" })),
        );
    }
    (
        StatusCode::OK,
        Json(json!({
            "access_token": "u-access-1",
            "refresh_token": "rt-initial-1",
            "expires_in": 3600,
            "scope": "im:message offline_access"
        })),
    )
}

async fn mock_user_info() -> Json<Value> {
    Json(json!({
        "code": 0,
        "data": {
            "open_id": "ou_user_77",
            "name": "User A",
            "avatar_url": "https://cdn.example.com/u77.png"
        }
    }))
}

async fn mock_upload_image(body: Bytes) -> Json<Value> {
    let text = String::from_utf8_lossy(&body);
    assert!(text.contains("name=\"image_type\""));
    assert!(text.contains("message"));
    assert!(text.contains("filename=\"shot.png\""));
    Json(json!({
        "code": 0,
        "data": { "image_key": "img_v3_uploaded" }
    }))
}

async fn mock_upload_file(body: Bytes) -> Json<Value> {
    let text = String::from_utf8_lossy(&body);
    assert!(text.contains("name=\"file_type\""));
    assert!(text.contains("opus"));
    assert!(text.contains("name=\"duration\""));
    assert!(text.contains("1500"));
    Json(json!({
        "code": 0,
        "data": { "file_key": "file_v3_uploaded" }
    }))
}

async fn mock_recall(State(state): State<Arc<MockLarkState>>) -> Json<Value> {
    state.recalled.fetch_add(1, Ordering::Relaxed);
    Json(json!({ "code": 0, "data": {} }))
}

async fn mock_reactions_add(
    State(state): State<Arc<MockLarkState>>,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    let attempt = state.add_reaction_attempts.fetch_add(1, Ordering::Relaxed);
    let emoji = body
        .get("reaction_type")
        .and_then(|r| r.get("emoji_type"))
        .and_then(Value::as_str)
        .unwrap_or("");
    if attempt == 0 && emoji == "THUMBSUP_SKIN" {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "code": 230001, "msg": "unsupported emoji" })),
        );
    }
    (
        StatusCode::OK,
        Json(json!({ "code": 0, "data": { "reaction_id": "rx_900" } })),
    )
}

async fn mock_reactions_list() -> Json<Value> {
    Json(json!({
        "code": 0,
        "data": {
            "items": [
                {
                    "reaction_id": "rx_lookup_1",
                    "reaction_type": { "emoji_type": "OK" },
                    "operator": { "operator_id": "ou_user_77" }
                }
            ]
        }
    }))
}

async fn mock_reactions_delete(State(state): State<Arc<MockLarkState>>) -> Json<Value> {
    state.deleted_reactions.fetch_add(1, Ordering::Relaxed);
    Json(json!({ "code": 0, "data": {} }))
}

#[tokio::test]
async fn lark_oauth_openapi_and_topics_work_end_to_end() {
    let dir = temp_dir("e2e");
    let creds_path = dir.join("lark-credentials.json");
    let db_path = dir.join("lark-cache.sqlite");
    let creds_str = creds_path.to_string_lossy().to_string();
    let db_str = db_path.to_string_lossy().to_string();

    let state = Arc::new(MockLarkState::default());
    let app = Router::new()
        .route(
            "/open-apis/auth/v3/tenant_access_token/internal",
            post(mock_tenant_token),
        )
        .route("/open-apis/bot/v3/info", get(mock_bot_info))
        .route("/oauth/v1/device_authorization", post(mock_device_auth))
        .route("/oauth/v3/token", post(mock_oauth_token))
        .route("/open-apis/authen/v1/user_info", get(mock_user_info))
        .route("/open-apis/im/v1/images", post(mock_upload_image))
        .route("/open-apis/im/v1/files", post(mock_upload_file))
        .route("/open-apis/im/v1/messages/{mid}", delete(mock_recall))
        .route(
            "/open-apis/im/v1/messages/{mid}/reactions",
            post(mock_reactions_add).get(mock_reactions_list),
        )
        .route(
            "/open-apis/im/v1/messages/{mid}/reactions/{rid}",
            delete(mock_reactions_delete),
        )
        .with_state(Arc::clone(&state));

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock lark http");
    let addr = listener.local_addr().expect("mock local addr");
    let origin = format!("http://{addr}");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let svc = Arc::new(LarkWsBridgeService::new());

    // 1. connectBot
    let bot_res = svc
        .handle_request(json!({
            "action": "auth.connectBot",
            "filePath": creds_str,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "appId": "cli_test_app",
            "appSecret": "sec_123",
            "region": "feishu",
        }))
        .await
        .expect("connectBot");
    assert_eq!(bot_res["botOpenId"], "ou_bot_99");
    assert_eq!(bot_res["botName"], "BridgeBot");

    let tok_res = svc
        .handle_request(json!({
            "action": "auth.ensureTenantAccessToken",
            "filePath": creds_str,
            "apiOrigin": origin,
            "accountsOrigin": origin,
        }))
        .await
        .expect("ensureTenantAccessToken");
    assert_eq!(tok_res["token"], "t-tenant-001");

    // 2. device flow start -> pending -> connected -> refreshUserToken -> signOut
    let flow = svc
        .handle_request(json!({
            "action": "auth.startDeviceFlow",
            "filePath": creds_str,
            "apiOrigin": origin,
            "accountsOrigin": origin,
        }))
        .await
        .expect("startDeviceFlow");
    let flow_id = flow["flowId"].as_str().expect("flowId").to_string();

    let poll1 = svc
        .handle_request(json!({
            "action": "auth.pollDeviceFlow",
            "filePath": creds_str,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "flowId": flow_id,
        }))
        .await
        .expect("poll pending");
    assert_eq!(poll1["status"], "authorization_pending");

    let poll2 = svc
        .handle_request(json!({
            "action": "auth.pollDeviceFlow",
            "filePath": creds_str,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "flowId": flow_id,
        }))
        .await
        .expect("poll connected");
    assert_eq!(poll2["status"], "connected");
    assert_eq!(poll2["userOpenId"], "ou_user_77");

    let refreshed = svc
        .handle_request(json!({
            "action": "auth.refreshUserToken",
            "filePath": creds_str,
            "accountsOrigin": origin,
        }))
        .await
        .expect("refreshUserToken");
    assert_eq!(refreshed["creds"]["userAccessToken"], "u-refreshed-2");
    assert_eq!(refreshed["creds"]["userRefreshToken"], "rt-rotated-2");

    // 3. media upload + recall + reactions add/delete
    let img_up = svc
        .handle_request(json!({
            "action": "media.uploadImage",
            "apiOrigin": origin,
            "accessToken": "t-tenant-001",
            "fileName": "shot.png",
            "mimeType": "image/png",
            "bytesBase64": BASE64_STD.encode(b"fake-png-bytes"),
        }))
        .await
        .expect("uploadImage");
    assert_eq!(img_up["imageKey"], "img_v3_uploaded");

    let file_up = svc
        .handle_request(json!({
            "action": "media.uploadFile",
            "apiOrigin": origin,
            "accessToken": "t-tenant-001",
            "fileName": "voice.opus",
            "fileType": "opus",
            "mimeType": "audio/opus",
            "durationMs": 1500,
            "bytesBase64": BASE64_STD.encode(b"fake-opus"),
        }))
        .await
        .expect("uploadFile");
    assert_eq!(file_up["fileKey"], "file_v3_uploaded");

    svc.handle_request(json!({
        "action": "messages.recall",
        "apiOrigin": origin,
        "accessToken": "u-refreshed-2",
        "messageId": "om_123",
    }))
    .await
    .expect("recall");
    assert_eq!(state.recalled.load(Ordering::Relaxed), 1);

    let add_rx = svc
        .handle_request(json!({
            "action": "reactions.add",
            "apiOrigin": origin,
            "accessToken": "u-refreshed-2",
            "messageId": "om_123",
            "emoji": "THUMBSUP_SKIN",
            "fallbackBaseCode": "THUMBSUP",
        }))
        .await
        .expect("reactions.add");
    assert_eq!(add_rx["reactionId"], "rx_900");
    assert_eq!(add_rx["sentEmoji"], "THUMBSUP");

    let del_rx = svc
        .handle_request(json!({
            "action": "reactions.delete",
            "apiOrigin": origin,
            "accessToken": "u-refreshed-2",
            "messageId": "om_123",
            "emoji": "OK",
            "selfOpenId": "ou_user_77",
        }))
        .await
        .expect("reactions.delete");
    assert_eq!(del_rx["deleted"], true);
    assert_eq!(del_rx["reactionId"], "rx_lookup_1");
    assert_eq!(state.deleted_reactions.load(Ordering::Relaxed), 1);

    // 4. cache.topics.list returns missing root messages & conversations together
    svc.handle_request(json!({ "action": "cache.init", "dbPath": db_str }))
        .await
        .expect("cache.init");
    svc.handle_request(json!({
        "action": "cache.conversations.upsertBatch",
        "dbPath": db_str,
        "rows": [
            { "conversationId": "oc_topic", "updatedAt": 200, "payloadJson": "{\"conversationId\":\"oc_topic\",\"title\":\"Topic Group\"}" }
        ]
    }))
    .await
    .expect("upsert conv");
    svc.handle_request(json!({
        "action": "cache.messages.upsertBatch",
        "dbPath": db_str,
        "rows": [
            { "messageId": "om_root", "conversationId": "oc_topic", "createdAt": 100, "seq": 1, "payloadJson": "{\"messageId\":\"om_root\",\"text\":\"root\"}" },
            { "messageId": "om_reply", "conversationId": "oc_topic", "createdAt": 200, "seq": 2, "payloadJson": "{\"messageId\":\"om_reply\",\"rootId\":\"om_root\",\"threadId\":\"omt_1\",\"text\":\"reply\"}" }
        ]
    }))
    .await
    .expect("upsert msgs");

    let topics = svc
        .handle_request(json!({
            "action": "cache.topics.list",
            "dbPath": db_str,
            "scanLimit": 500,
        }))
        .await
        .expect("cache.topics.list");
    assert_eq!(topics["rows"].as_array().map(Vec::len), Some(1));
    assert_eq!(topics["rootRows"].as_array().map(Vec::len), Some(1));
    assert_eq!(topics["conversations"].as_array().map(Vec::len), Some(1));

    let signed_out = svc
        .handle_request(json!({
            "action": "auth.signOut",
            "filePath": creds_str,
        }))
        .await
        .expect("signOut");
    assert_eq!(signed_out["creds"]["connected"], false);

    // 5. Composite auth.*AndSync lifecycle ops combine auth, profile persistence, and status
    let bot_synced = svc
        .handle_request(json!({
            "action": "auth.connectBotAndSync",
            "filePath": creds_str,
            "dbPath": db_str,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "appId": "cli_test_app",
            "appSecret": "cli_test_secret",
            "region": "lark",
        }))
        .await
        .expect("connectBotAndSync");
    assert_eq!(bot_synced["authStatus"]["status"]["connected"], true);
    assert_eq!(bot_synced["authStatus"]["status"]["authMode"], "bot");
    assert!(bot_synced["syncResult"].is_object());

    let sign_out_synced = svc
        .handle_request(json!({
            "action": "auth.signOutAndStatus",
            "filePath": creds_str,
            "dbPath": db_str,
        }))
        .await
        .expect("signOutAndStatus");
    assert_eq!(sign_out_synced["authStatus"]["status"]["connected"], false);

    // 6. profiles.refreshSelfProfile attaches authStatus whenever accountUpdated is true
    let _rebot = svc
        .handle_request(json!({
            "action": "auth.connectBotAndSync",
            "filePath": creds_str,
            "dbPath": db_str,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "appId": "cli_test_app",
            "appSecret": "cli_test_secret",
            "region": "lark",
        }))
        .await
        .expect("reconnect bot");
    let refreshed = svc
        .handle_request(json!({
            "action": "profiles.refreshSelfProfile",
            "filePath": creds_str,
            "dbPath": db_str,
            "apiOrigin": origin,
            "accountsOrigin": origin,
        }))
        .await
        .expect("profiles.refreshSelfProfile");
    if refreshed.get("accountUpdated").and_then(|v| v.as_bool()) == Some(true) {
        assert_eq!(refreshed["authStatus"]["status"]["connected"], true);
    }

    svc.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}
