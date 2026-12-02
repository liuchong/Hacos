#![allow(clippy::unwrap_used)]

use axum::extract::{Path, Query};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::net::TcpListener;
use channel_lark::LarkWsBridgeService;

#[derive(Default)]
struct ProjectionMockState {
    mget_calls: Arc<AtomicUsize>,
    thread_list_calls: Arc<AtomicUsize>,
    chat_detail_calls: Arc<AtomicUsize>,
}

async fn spawn_mock_server(
    state: Arc<ProjectionMockState>,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock server");
    let addr = listener.local_addr().expect("mock addr");

    let s_mget = Arc::clone(&state);
    let s_det = Arc::clone(&state);

    let app = Router::new()
        .route(
            "/open-apis/auth/v3/tenant_access_token/internal",
            post(|| async {
                Json(json!({
                    "code": 0,
                    "tenant_access_token": "t-mock-tenant",
                    "expire": 7200
                }))
            }),
        )
        .route(
            "/open-apis/im/v1/messages",
            get(move |Query(params): Query<HashMap<String, String>>| {
                let s_tl = Arc::clone(&state);
                async move {
                    let container_type = params
                        .get("container_id_type")
                        .map(String::as_str)
                        .unwrap_or("chat");
                    let container_id = params
                        .get("container_id")
                        .map(String::as_str)
                        .unwrap_or("");
                    if container_type == "thread" {
                        s_tl.thread_list_calls.fetch_add(1, Ordering::Relaxed);
                        return Json(json!({
                            "code": 0,
                            "data": {
                                "items": [
                                    {
                                        "message_id": "om_root_1",
                                        "chat_id": "oc_chat_1",
                                        "thread_id": container_id,
                                        "msg_type": "text",
                                        "create_time": "1700000100000",
                                        "sender": { "id": "ou_alice", "name": "Alice" },
                                        "body": { "content": r#"{"text":"root msg"}"# }
                                    },
                                    {
                                        "message_id": "om_reply_1",
                                        "chat_id": "oc_chat_1",
                                        "thread_id": container_id,
                                        "root_id": "om_root_1",
                                        "parent_id": "om_root_1",
                                        "msg_type": "text",
                                        "create_time": "1700000200000",
                                        "sender": { "id": "ou_bob", "name": "Bob" },
                                        "body": { "content": r#"{"text":"thread reply one"}"# }
                                    }
                                ]
                            }
                        }));
                    }

                    Json(json!({
                        "code": 0,
                        "data": {
                            "items": [
                                {
                                    "message_id": "om_root_1",
                                    "chat_id": container_id,
                                    "thread_id": "omt_thread_1",
                                    "msg_type": "interactive",
                                    "create_time": "1700000100000",
                                    "sender": { "id": "ou_alice", "name": "Alice" },
                                    "body": { "content": r#"{"title":"请升级飞书客户端"}"# }
                                },
                                {
                                    "message_id": "om_child_1",
                                    "chat_id": container_id,
                                    "parent_id": "om_missing_ancestor_1",
                                    "msg_type": "text",
                                    "create_time": "1700000150000",
                                    "sender": { "id": "ou_bob", "name": "Bob" },
                                    "body": { "content": r#"{"text":"👍"}"# }
                                }
                            ]
                        }
                    }))
                }
            }),
        )
        .route(
            "/open-apis/im/v1/messages/mget",
            get(move |Query(params): Query<HashMap<String, String>>| {
                let s_m = Arc::clone(&s_mget);
                async move {
                    s_m.mget_calls.fetch_add(1, Ordering::Relaxed);
                    let raw_ids = params.get("message_ids").cloned().unwrap_or_default();
                    let mut items = Vec::new();
                    if raw_ids.contains("om_root_1") {
                        items.push(json!({
                            "message_id": "om_root_1",
                            "chat_id": "oc_chat_1",
                            "thread_id": "omt_thread_1",
                            "msg_type": "interactive",
                            "create_time": "1700000100000",
                            "sender": { "id": "ou_alice", "name": "Alice" },
                            "body": {
                                "content": serde_json::to_string(&json!({
                                    "schema": "2.0",
                                    "header": { "title": { "tag": "plain_text", "content": "Deploy Ready" }, "template": "blue" },
                                    "body": {
                                        "elements": [
                                            { "tag": "markdown", "content": "Image ![pic](img_ref_1) ready" },
                                            { "tag": "button", "text": { "tag": "plain_text", "content": "Open" }, "type": "primary", "pcURL": "https://example.invalid/deploy" }
                                        ]
                                    },
                                    "json_attachment": {
                                        "images": {
                                            "img_ref_1": { "origin_key": "img_v3_real_1" }
                                        }
                                    }
                                })).unwrap()
                            }
                        }));
                    }
                    if raw_ids.contains("om_pin_1") {
                        items.push(json!({
                            "message_id": "om_pin_1",
                            "chat_id": "oc_chat_1",
                            "msg_type": "text",
                            "create_time": "1700000050000",
                            "sender": { "id": "ou_alice", "name": "Alice" },
                            "body": { "content": r#"{"text":"pinned announcement"}"# }
                        }));
                    }
                    Json(json!({ "code": 0, "data": { "items": items } }))
                }
            }),
        )
        .route(
            "/open-apis/im/v1/messages/{message_id}",
            get(move |Path(mid): Path<String>| async move {
                if mid == "om_missing_ancestor_1" {
                    return Json(json!({
                        "code": 0,
                        "data": {
                            "items": [
                                {
                                    "message_id": "om_missing_ancestor_1",
                                    "chat_id": "oc_chat_1",
                                    "msg_type": "post",
                                    "create_time": "1700000090000",
                                    "sender": { "id": "ou_carol", "name": "Carol" },
                                    "body": {
                                        "content": serde_json::to_string(&json!({
                                            "zh_cn": {
                                                "title": "Design Spec",
                                                "content": [[
                                                    { "tag": "text", "text": "See " },
                                                    { "tag": "a", "text": "Doc", "href": "https://open.feishu.cn/docx/doxcn123456" },
                                                    { "tag": "emotion", "emoji_type": "THUMBSUP" }
                                                ]]
                                            }
                                        })).unwrap()
                                    }
                                }
                            ]
                        }
                    }));
                }
                Json(json!({ "code": 0, "data": { "items": [] } }))
            }),
        )
        .route(
            "/open-apis/im/v1/messages/{message_id}/reactions",
            get(|| async { Json(json!({ "code": 0, "data": { "items": [] } })) }),
        )
        .route(
            "/open-apis/im/v1/chats/{chat_id}",
            get(move || {
                let s_d = Arc::clone(&s_det);
                async move {
                    s_d.chat_detail_calls.fetch_add(1, Ordering::Relaxed);
                    Json(json!({
                        "code": 0,
                        "data": {
                            "chat_id": "oc_chat_1",
                            "name": "Mesh Group",
                            "description": "Core room",
                            "chat_mode": "group",
                            "user_count": "12",
                            "bot_count": "2"
                        }
                    }))
                }
            }),
        )
        .route(
            "/open-apis/im/v1/chats/{chat_id}/top_notice/get",
            get(|| async { Json(json!({ "code": 0, "data": {} })) }),
        )
        .route(
            "/open-apis/im/v1/pins",
            get(|| async {
                Json(json!({
                    "code": 0,
                    "data": {
                        "items": [
                            {
                                "message_id": "om_pin_1",
                                "chat_id": "oc_chat_1",
                                "operator_id": "ou_alice",
                                "create_time": "1700000300000"
                            }
                        ]
                    }
                }))
            }),
        )
        .route(
            "/open-apis/im/v1/chats/{chat_id}/members",
            get(|| async { Json(json!({ "code": 0, "data": { "items": [], "has_more": false } })) }),
        )
        .route(
            "/open-apis/im/v1/chats/{chat_id}/members/bots",
            get(|| async { Json(json!({ "code": 0, "data": { "items": [] } })) }),
        );

    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), handle)
}

#[tokio::test]
async fn projection_hydrates_cards_big_emoji_quotes_threads_and_pins() {
    let dir = std::env::temp_dir().join(format!(
        "hacos-im-lark-proj-test-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("cache.sqlite");
    let creds_path = dir.join("creds.json");
    std::fs::write(
        &creds_path,
        serde_json::to_string(&json!({
            "connected": true,
            "authMode": "bot",
            "region": "lark",
            "appId": "cli_test_app",
            "appSecret": "sec_test_app",
            "botOpenId": "ou_self_bot"
        }))
        .unwrap(),
    )
    .unwrap();

    let state = Arc::new(ProjectionMockState::default());
    let (origin, srv) = spawn_mock_server(Arc::clone(&state)).await;
    let svc = Arc::new(LarkWsBridgeService::new());

    let db_str = db_path.to_str().unwrap();
    let creds_str = creds_path.to_str().unwrap();

    svc.handle_request(json!({
        "action": "cache.init",
        "dbPath": db_str
    }))
    .await
    .unwrap();

    // 1. Project via raw items including post + system template + bigEmoji + interactive card
    let projected = svc
        .handle_request(json!({
            "action": "messages.hydrateRawAndProject",
            "dbPath": db_str,
            "filePath": creds_str,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "selfOpenId": "ou_self_bot",
            "conversationId": "oc_chat_1",
            "source": "chat",
            "hydrateCards": false,
            "resolveNames": false,
            "rawItems": [
                {
                    "message_id": "om_emoji_only",
                    "chat_id": "oc_chat_1",
                    "msg_type": "text",
                    "create_time": "1700000010000",
                    "sender": { "id": "ou_alice", "name": "Alice" },
                    "body": { "content": r#"{"text":"[赞] 🔥"}"# }
                },
                {
                    "message_id": "om_sys_1",
                    "chat_id": "oc_chat_1",
                    "msg_type": "system",
                    "create_time": "1700000020000",
                    "body": { "content": r#"{"template":"{from_user} invited {to_chatters}","from_user":["Alice"],"to_chatters":["Bob"]}"# }
                }
            ]
        }))
        .await
        .unwrap();

    let proj_msgs = projected.get("messages").and_then(Value::as_array).unwrap();
    assert_eq!(proj_msgs.len(), 2);
    assert_eq!(proj_msgs[0]["bigEmoji"]["items"][0]["token"], "THUMBSUP");
    assert_eq!(proj_msgs[0]["bigEmoji"]["items"][1]["token"], "Fire");
    assert_eq!(proj_msgs[0]["bigEmoji"]["items"][1]["animation"], "sparkle");
    assert_eq!(proj_msgs[1]["kind"], "system");
    assert_eq!(proj_msgs[1]["text"], "Alice invited Bob");

    // 2. Full listAndSync pipeline: mget card hydration + quote ancestor fetch + thread fetch + bigEmoji
    let synced = svc
        .handle_request(json!({
            "action": "messages.listAndSync",
            "dbPath": db_str,
            "filePath": creds_str,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "selfOpenId": "ou_self_bot",
            "conversationId": "oc_chat_1",
            "limit": 50,
            "reactionLimit": 12,
            "reactionMinIntervalMs": 0,
            "reactionThrottleEpoch": 0,
            "threadThrottleEpoch": 0
        }))
        .await
        .unwrap();

    let msgs = synced.get("messages").and_then(Value::as_array).unwrap();
    assert_eq!(msgs.len(), 2);

    let root = &msgs[0];
    assert_eq!(root["messageId"], "om_root_1");
    assert_eq!(root["card"]["title"], "Deploy Ready");
    assert_eq!(root["card"]["isRich"], true);
    assert_eq!(root["card"]["actions"][0]["style"], "primary");
    assert_eq!(
        root["card"]["actions"][0]["url"],
        "https://example.invalid/deploy"
    );
    assert!(
        root["card"]["body"]
            .as_str()
            .unwrap()
            .contains("img_v3_real_1")
    );
    assert_eq!(root["threadReplyCount"], 1);
    assert_eq!(root["threadLatestReply"]["text"], "thread reply one");

    let child = &msgs[1];
    assert_eq!(child["messageId"], "om_child_1");
    assert_eq!(child["bigEmoji"]["items"][0]["kind"], "hd_lark");
    assert_eq!(child["bigEmoji"]["items"][0]["token"], "THUMBSUP");
    assert_eq!(child["quote"]["messageId"], "om_missing_ancestor_1");
    assert_eq!(child["quote"]["senderName"], "Carol");
    assert!(
        child["quote"]["preview"]
            .as_str()
            .unwrap()
            .contains("Design Spec")
    );
    assert_eq!(child["quoteChain"].as_array().unwrap().len(), 1);
    assert_eq!(state.mget_calls.load(Ordering::Relaxed), 1);
    assert_eq!(state.thread_list_calls.load(Ordering::Relaxed), 1);

    // 3. Cached listing filters threadOnly messages and keeps sorted chronological order
    let cached_list = svc
        .handle_request(json!({
            "action": "messages.listCached",
            "dbPath": db_str,
            "conversationId": "oc_chat_1",
            "limit": 50
        }))
        .await
        .unwrap();
    let cached_msgs = cached_list.get("messages").and_then(Value::as_array).unwrap();
    assert_eq!(cached_msgs.len(), 3); // om_missing_ancestor_1, om_root_1, om_child_1 (om_reply_1 is threadOnly)
    assert!(!cached_msgs.iter().any(|m| m["messageId"] == "om_reply_1"));

    // 4. threadThrottleEpoch reset triggers re-fetch
    let _ = svc
        .handle_request(json!({
            "action": "messages.enrichQuotesAndThreads",
            "dbPath": db_str,
            "filePath": creds_str,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "selfOpenId": "ou_self_bot",
            "conversationId": "oc_chat_1",
            "threadThrottleEpoch": 1,
            "messages": [msgs[0].clone()]
        }))
        .await
        .unwrap();
    assert_eq!(state.thread_list_calls.load(Ordering::Relaxed), 2);

    // 5. Enrich metadata and pins
    let enriched = svc
        .handle_request(json!({
            "action": "conversations.enrichMetadataAndPins",
            "dbPath": db_str,
            "filePath": creds_str,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "selfOpenId": "ou_self_bot",
            "conversationId": "oc_chat_1"
        }))
        .await
        .unwrap();
    assert_eq!(enriched["updatedConversation"]["title"], "Mesh Group");
    assert_eq!(enriched["updatedConversation"]["participantCount"], 14);
    assert_eq!(enriched["updatedConversation"]["pinnedMessageCount"], 1);
    assert_eq!(
        enriched["updatedConversation"]["pinnedMessages"][0]["preview"],
        "pinned announcement"
    );
    assert_eq!(enriched["events"][0]["type"], "conversations.updated");
    assert_eq!(state.chat_detail_calls.load(Ordering::Relaxed), 1);

    // Second call within 3m throttle skips
    let skipped = svc
        .handle_request(json!({
            "action": "conversations.enrichMetadataAndPins",
            "dbPath": db_str,
            "filePath": creds_str,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "selfOpenId": "ou_self_bot",
            "conversationId": "oc_chat_1"
        }))
        .await
        .unwrap();
    assert_eq!(skipped["skipped"], true);
    assert_eq!(state.chat_detail_calls.load(Ordering::Relaxed), 1);

    svc.shutdown().await;
    srv.abort();
    let _ = std::fs::remove_dir_all(&dir);
}
