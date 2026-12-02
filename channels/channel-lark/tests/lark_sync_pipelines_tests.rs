#![allow(clippy::unwrap_used)]

use axum::extract::Query;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::net::TcpListener;
use channel_lark::LarkWsBridgeService;
use channel_lark::sync::format_iso_utc_ms;

#[derive(Default)]
struct SyncMockState {
    latest_batch_calls: Arc<AtomicUsize>,
    sent_payloads: Arc<std::sync::Mutex<Vec<Value>>>,
    edit_detail_calls: Arc<AtomicUsize>,
}

async fn spawn_sync_mock(
    state: Arc<SyncMockState>,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind sync mock");
    let addr = listener.local_addr().expect("mock addr");

    let s_list = Arc::clone(&state);
    let s_post = Arc::clone(&state);
    let s_detail = Arc::clone(&state);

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
            "/open-apis/im/v1/chats",
            get(|| async {
                Json(json!({
                    "code": 0,
                    "data": {
                        "items": [
                            {
                                "chat_id": "oc_group_1",
                                "name": "研发群",
                                "chat_mode": "group"
                            }
                        ]
                    }
                }))
            }),
        )
        .route(
            "/open-apis/im/v1/chats/batch_query",
            get(|| async {
                Json(json!({
                    "code": 0,
                    "data": {
                        "items": [
                            {
                                "chat_id": "oc_dm_new",
                                "chat_mode": "p2p",
                                "p2p_target_id": "ou_peer_dm"
                            }
                        ]
                    }
                }))
            }),
        )
        .route(
            "/open-apis/im/v1/messages/search",
            post(|| async {
                Json(json!({
                    "code": 0,
                    "data": {
                        "items": ["om_dm_1", "om_global_1"]
                    }
                }))
            }),
        )
        .route(
            "/open-apis/search/v2/message",
            post(|| async {
                Json(json!({
                    "code": 0,
                    "data": {
                        "items": ["om_dm_1", "om_global_1"]
                    }
                }))
            }),
        )
        .route(
            "/open-apis/im/v1/messages/mget",
            get(|| async {
                Json(json!({
                    "code": 0,
                    "data": {
                        "items": [
                            {
                                "message_id": "om_dm_1",
                                "chat_id": "oc_dm_new",
                                "msg_type": "text",
                                "create_time": "1700000100000",
                                "sender": { "id": "ou_peer_dm", "name": "Member D", "sender_type": "user" },
                                "body": { "content": r#"{"text":"私聊首条消息"}"# }
                            },
                            {
                                "message_id": "om_global_1",
                                "chat_id": "oc_group_1",
                                "thread_id": "omt_sync_1",
                                "msg_type": "text",
                                "create_time": "1700000200000",
                                "sender": { "id": "ou_alice", "name": "Alice", "sender_type": "user" },
                                "body": { "content": r#"{"text":"群聊搜索命中"}"# }
                            }
                        ]
                    }
                }))
            }),
        )
        .route(
            "/open-apis/im/v1/messages",
            get(move |Query(params): Query<HashMap<String, String>>| {
                let s = Arc::clone(&s_list);
                async move {
                    let cid = params.get("container_id").map(String::as_str).unwrap_or("");
                    let page_size = params.get("page_size").map(String::as_str).unwrap_or("");
                    if page_size == "1" {
                        s.latest_batch_calls.fetch_add(1, Ordering::Relaxed);
                        if cid == "oc_empty_1" {
                            return Json(json!({ "code": 0, "data": { "items": [] } }));
                        }
                        return Json(json!({
                            "code": 0,
                            "data": {
                                "items": [
                                    {
                                        "message_id": "om_bg_1",
                                        "chat_id": cid,
                                        "msg_type": "text",
                                        "create_time": "1700000300000",
                                        "sender": { "id": "ou_bob", "name": "Bob", "sender_type": "user" },
                                        "body": { "content": r#"{"text":"后台补全预览"}"# }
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
                                    "message_id": "om_poll_1",
                                    "chat_id": cid,
                                    "msg_type": "text",
                                    "create_time": "1700000400000",
                                    "sender": { "id": "ou_alice", "name": "Alice", "sender_type": "user" },
                                    "body": { "content": r#"{"text":"活跃轮询新消息"}"# }
                                }
                            ]
                        }
                    }))
                }
            })
            .post(move |Json(body): Json<Value>| {
                let s = Arc::clone(&s_post);
                async move {
                    let count = {
                        let mut guard = s.sent_payloads.lock().unwrap();
                        guard.push(body.clone());
                        guard.len()
                    };
                    Json(json!({
                        "code": 0,
                        "data": {
                            "message_id": format!("om_sent_{count}"),
                            "msg_type": body.get("msg_type").cloned().unwrap_or(json!("text")),
                            "create_time": "1700000500000",
                            "body": { "content": body.get("content").cloned().unwrap_or(json!("{}")) }
                        }
                    }))
                }
            }),
        )
        .route(
            "/open-apis/im/v1/messages/om_poll_1/reply",
            post(|Json(body): Json<Value>| async move {
                Json(json!({
                    "code": 0,
                    "data": {
                        "message_id": "om_thread_reply_1",
                        "chat_id": "oc_group_1",
                        "parent_id": "om_poll_1",
                        "root_id": "om_poll_1",
                        "thread_id": "omt_sync_1",
                        "msg_type": body.get("msg_type").cloned().unwrap_or(json!("text")),
                        "create_time": "1700000450000",
                        "body": { "content": body.get("content").cloned().unwrap_or(json!("{}")) }
                    }
                }))
            }),
        )
        .route(
            "/open-apis/im/v1/messages/om_ws_1",
            get(move || {
                let s = Arc::clone(&s_detail);
                async move {
                    s.edit_detail_calls.fetch_add(1, Ordering::Relaxed);
                    Json(json!({
                        "code": 0,
                        "data": {
                            "items": [
                                {
                                    "message_id": "om_ws_1",
                                    "chat_id": "oc_group_1",
                                    "msg_type": "text",
                                    "create_time": "1700000600000",
                                    "update_time": "1700000610000",
                                    "updated": true,
                                    "sender": { "id": "ou_alice", "name": "Alice" },
                                    "body": { "content": r#"{"text":"已编辑后的内容"}"# }
                                }
                            ]
                        }
                    }))
                }
            }),
        )
        .route(
            "/open-apis/im/v1/messages/{message_id}/reactions",
            get(|| async { Json(json!({ "code": 0, "data": { "items": [] } })) }),
        )
        .route(
            "/open-apis/im/v1/chats/{chat_id}",
            get(|| async { Json(json!({ "code": 0, "data": { "name": "研发群" } })) }),
        )
        .route(
            "/open-apis/im/v1/chats/{chat_id}/members",
            get(|| async { Json(json!({ "code": 0, "data": { "items": [] } })) }),
        )
        .route(
            "/open-apis/im/v1/pins",
            get(|| async { Json(json!({ "code": 0, "data": { "items": [] } })) }),
        )
        .route(
            "/open-apis/im/v1/chats/mute/is_muted",
            post(|| async { Json(json!({ "code": 0, "data": { "is_muted": false } })) }),
        )
        .route(
            "/open-apis/application/v6/applications",
            get(|| async { Json(json!({ "code": 0, "data": { "items": [] } })) }),
        );

    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), handle)
}

#[test]
fn format_iso_utc_ms_matches_epoch_and_sample_date() {
    assert_eq!(format_iso_utc_ms(0), "1970-01-01T00:00:00.000Z");
    assert_eq!(
        format_iso_utc_ms(1_700_000_000_123),
        "2023-11-14T22:13:20.123Z"
    );
}

#[tokio::test]
async fn sync_pipelines_cover_list_hydrate_send_ws_and_polling() {
    let dir = std::env::temp_dir().join(format!(
        "channel_sync_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("mkdir");
    let db_path = dir.join("lark-cache.sqlite").to_string_lossy().into_owned();
    let creds_path = dir.join("lark-creds.json").to_string_lossy().into_owned();
    let state = Arc::new(SyncMockState::default());
    let (origin, srv_handle) = spawn_sync_mock(Arc::clone(&state)).await;

    std::fs::write(
        &creds_path,
        serde_json::to_string(&json!({
            "connected": true,
            "authMode": "user",
            "region": "lark",
            "appId": "cli_sync_test",
            "appSecret": "sec_sync_test",
            "userOpenId": "ou_me",
            "userDisplayName": "我",
            "userAccessToken": "u-tok-sync",
            "userTokenExpiresAt": 4_102_444_800_000_i64
        }))
        .unwrap(),
    )
    .unwrap();

    let svc = Arc::new(LarkWsBridgeService::new());
    svc.handle_request(json!({
        "action": "cache.init",
        "dbPath": db_path,
    }))
    .await
    .expect("cache.init");

    // 1. sync.listConversations (chats.list + user search discovery + finalizeList)
    let list_res = svc
        .handle_request(json!({
            "action": "sync.listConversations",
            "dbPath": db_path,
            "filePath": creds_path,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "selfOpenId": "ou_me",
            "selfAvatarUrl": ""
        }))
        .await
        .expect("sync.listConversations");
    let convs = list_res["conversations"].as_array().unwrap();
    assert!(convs.iter().any(|c| c["conversationId"] == "oc_group_1"));
    assert!(convs.iter().any(|c| c["conversationId"] == "oc_dm_new" && c["title"] == "Member D"));
    let list_events = list_res["events"].as_array().unwrap();
    assert!(list_events.iter().any(|e| e["type"] == "messages.appended" && e["conversationId"] == "oc_dm_new"));
    assert!(list_events.iter().any(|e| e["type"] == "topics.updated"));

    // 2. sync.hydrateMissingPreviews + 5m cooldown for empty chats
    let hyd_res = svc
        .handle_request(json!({
            "action": "sync.hydrateMissingPreviews",
            "dbPath": db_path,
            "filePath": creds_path,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "selfOpenId": "ou_me",
            "selfAvatarUrl": "",
            "chatIds": ["oc_bg_1", "oc_empty_1"]
        }))
        .await
        .expect("sync.hydrateMissingPreviews");
    let hyd_events = hyd_res["events"].as_array().unwrap();
    assert!(hyd_events.iter().any(|e| e["type"] == "messages.appended" && e["conversationId"] == "oc_bg_1"));
    assert!(hyd_events.iter().any(|e| e["type"] == "conversations.updated"));
    let calls_before = state.latest_batch_calls.load(Ordering::Relaxed);
    let _ = svc
        .handle_request(json!({
            "action": "sync.hydrateMissingPreviews",
            "dbPath": db_path,
            "filePath": creds_path,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "selfOpenId": "ou_me",
            "selfAvatarUrl": "",
            "chatIds": ["oc_empty_1"]
        }))
        .await
        .expect("cooldown recheck");
    assert_eq!(state.latest_batch_calls.load(Ordering::Relaxed), calls_before);

    // 3. sync.pollActiveConversation picks up om_poll_1 and second call emits 0 new messages
    let poll_res = svc
        .handle_request(json!({
            "action": "sync.pollActiveConversation",
            "dbPath": db_path,
            "filePath": creds_path,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "selfOpenId": "ou_me",
            "selfAvatarUrl": "",
            "conversationId": "oc_group_1",
            "reactionThrottleEpoch": 0,
            "threadThrottleEpoch": 0
        }))
        .await
        .expect("sync.pollActiveConversation");
    assert!(poll_res["events"].as_array().unwrap().iter().any(|e| e["type"] == "messages.appended"));

    let poll_again = svc
        .handle_request(json!({
            "action": "sync.pollActiveConversation",
            "dbPath": db_path,
            "filePath": creds_path,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "selfOpenId": "ou_me",
            "selfAvatarUrl": "",
            "conversationId": "oc_group_1",
            "reactionThrottleEpoch": 1,
            "threadThrottleEpoch": 0
        }))
        .await
        .expect("sync.pollActiveConversation repeat");
    assert!(
        !poll_again["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["type"] == "messages.appended")
    );

    // 4. sync.sendMessage replyInThread + alsoSendToChat
    let send_res = svc
        .handle_request(json!({
            "action": "sync.sendMessage",
            "dbPath": db_path,
            "filePath": creds_path,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "selfOpenId": "ou_me",
            "selfAvatarUrl": "",
            "threadThrottleEpoch": 0,
            "idempotencyKey": "key_sync_send_1",
            "input": {
                "conversationId": "oc_group_1",
                "text": "线程回复并同步群聊",
                "replyToMessageId": "om_poll_1",
                "replyInThread": true,
                "alsoSendToChat": true
            }
        }))
        .await
        .expect("sync.sendMessage");
    assert_eq!(send_res["message"]["messageId"], "om_thread_reply_1");
    assert_eq!(send_res["message"]["threadOnly"], true);
    assert_eq!(send_res["message"]["quote"]["messageId"], "om_poll_1");
    let send_events = send_res["events"].as_array().unwrap();
    let appended_count = send_events
        .iter()
        .filter(|e| e["type"] == "messages.appended")
        .count();
    assert_eq!(appended_count, 2);

    // 5. sync.handleWsEvent receive_v1, message_edited_v1, reaction.created_v1, recalled_v1
    let ws_recv = svc
        .handle_request(json!({
            "action": "sync.handleWsEvent",
            "dbPath": db_path,
            "filePath": creds_path,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "selfOpenId": "ou_me",
            "selfAvatarUrl": "",
            "threadThrottleEpoch": 0,
            "envelope": {
                "header": { "event_type": "im.message.receive_v1" },
                "event": {
                    "message": {
                        "message_id": "om_ws_1",
                        "chat_id": "oc_group_1",
                        "chat_type": "group",
                        "message_type": "text",
                        "create_time": "1700000600000",
                        "content": r#"{"text":"初始WS消息"}"#
                    },
                    "sender": {
                        "sender_id": { "open_id": "ou_alice" },
                        "sender_type": "user"
                    }
                }
            }
        }))
        .await
        .expect("ws receive_v1");
    assert!(ws_recv["events"].as_array().unwrap().iter().any(|e| e["type"] == "messages.appended"));

    let ws_edit = svc
        .handle_request(json!({
            "action": "sync.handleWsEvent",
            "dbPath": db_path,
            "filePath": creds_path,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "selfOpenId": "ou_me",
            "selfAvatarUrl": "",
            "threadThrottleEpoch": 0,
            "envelope": {
                "header": { "event_type": "im.message.message_edited_v1" },
                "event": { "message_id": "om_ws_1" }
            }
        }))
        .await
        .expect("ws message_edited_v1");
    assert!(
        ws_edit["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["type"] == "message.updated" && e["message"]["text"] == "已编辑后的内容")
    );
    assert_eq!(state.edit_detail_calls.load(Ordering::Relaxed), 1);

    let ws_rx = svc
        .handle_request(json!({
            "action": "sync.handleWsEvent",
            "dbPath": db_path,
            "filePath": creds_path,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "selfOpenId": "ou_me",
            "selfAvatarUrl": "",
            "threadThrottleEpoch": 0,
            "envelope": {
                "header": { "event_type": "im.message.reaction.created_v1" },
                "event": {
                    "reaction_id": "rx_ws_sync",
                    "message_id": "om_ws_1",
                    "user_id": { "open_id": "ou_alice" },
                    "reaction_type": { "emoji_type": "THUMBSUP" }
                }
            }
        }))
        .await
        .expect("ws reaction.created_v1");
    assert!(ws_rx["events"].as_array().unwrap().iter().any(|e| e["type"] == "message.updated"));

    let ws_recall = svc
        .handle_request(json!({
            "action": "sync.handleWsEvent",
            "dbPath": db_path,
            "filePath": creds_path,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "selfOpenId": "ou_me",
            "selfAvatarUrl": "",
            "threadThrottleEpoch": 0,
            "envelope": {
                "header": { "event_type": "im.message.recalled_v1" },
                "event": { "message_id": "om_ws_1", "chat_id": "oc_group_1" }
            }
        }))
        .await
        .expect("ws recalled_v1");
    assert!(
        ws_recall["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["type"] == "message.updated" && e["message"]["status"] == "recalled")
    );

    // 6. sync.pollUserGlobalMessages persists cursor
    let global_res = svc
        .handle_request(json!({
            "action": "sync.pollUserGlobalMessages",
            "dbPath": db_path,
            "filePath": creds_path,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "selfOpenId": "ou_me",
            "selfAvatarUrl": "",
            "threadThrottleEpoch": 0
        }))
        .await
        .expect("sync.pollUserGlobalMessages");
    assert!(global_res.get("events").and_then(Value::as_array).is_some());
    let cursor_meta = svc
        .handle_request(json!({
            "action": "cache.meta.get",
            "dbPath": db_path,
            "key": "last_global_sync_ms"
        }))
        .await
        .expect("cache.meta.get");
    assert!(cursor_meta["value"].as_str().is_some());

    svc.shutdown().await;
    srv_handle.abort();
    let _ = std::fs::remove_dir_all(&dir);
}
