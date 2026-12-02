use axum::extract::Path;
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
use channel_lark::LarkWsBridgeService;

#[derive(Default)]
struct ReactionServerState {
    mode: Arc<Mutex<String>>,
    reactions_list_calls: Arc<AtomicUsize>,
    added_reactions: Arc<Mutex<Vec<(String, String)>>>,
    deleted_reaction_ids: Arc<Mutex<Vec<String>>>,
    recalled_ids: Arc<Mutex<Vec<String>>>,
    mute_calls: Arc<Mutex<Vec<(String, bool)>>>,
    pin_calls: Arc<Mutex<Vec<(String, bool)>>>,
    pin_ok: Arc<AtomicBool>,
}

async fn spawn_mock_lark_server(
    state: Arc<ReactionServerState>,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock server");
    let addr = listener.local_addr().expect("mock addr");

    let s_list = Arc::clone(&state);
    let s_add = Arc::clone(&state);
    let s_del = Arc::clone(&state);
    let s_recall = Arc::clone(&state);
    let s_mute = Arc::clone(&state);
    let s_pin_set = Arc::clone(&state);
    let s_pin_unpin = Arc::clone(&state);
    let s_pin_list = Arc::clone(&state);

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
            "/open-apis/application/v6/applications",
            get(|| async {
                Json(json!({
                    "code": 0,
                    "data": {
                        "app_list": [
                            {
                                "app_id": "cli_approval_bot",
                                "app_name": "ApprovalBot",
                                "avatar_url": "https://cdn.invalid/approval.png",
                                "i18n": []
                            }
                        ],
                        "has_more": false
                    }
                }))
            }),
        )
        .route(
            "/open-apis/application/v6/applications/{app_id}",
            get(move |Path(aid): Path<String>| async move {
                Json(json!({
                    "code": 0,
                    "data": {
                        "app": {
                            "app_name": format!("App {aid}"),
                            "avatar_url": format!("https://cdn.invalid/{aid}.png")
                        }
                    }
                }))
            }),
        )
        .route(
            "/open-apis/im/v1/chats/{chat_id}/members",
            get(|| async {
                Json(json!({
                    "code": 0,
                    "data": {
                        "items": [
                            { "member_id": "ou_member_a", "name": "Alice" }
                        ],
                        "has_more": false
                    }
                }))
            }),
        )
        .route(
            "/open-apis/im/v1/chats/{chat_id}/members/bots",
            get(|| async { Json(json!({ "code": 0, "data": { "items": [] } })) }),
        )
        .route(
            "/open-apis/contact/v3/users/{user_id}",
            get(move |Path(uid): Path<String>| async move {
                let name = if uid == "ou_peer_1" {
                    "Peer One".to_string()
                } else {
                    format!("User {uid}")
                };
                Json(json!({
                    "code": 0,
                    "data": {
                        "user": {
                            "name": name,
                            "avatar": { "avatar_240": format!("https://cdn.invalid/{uid}.png") }
                        }
                    }
                }))
            }),
        )
        .route(
            "/open-apis/search/v1/user",
            get(|| async { Json(json!({ "code": 0, "data": { "users": [] } })) }),
        )
        .route(
            "/open-apis/im/v1/messages/{message_id}/reactions",
            get(move |Path(mid): Path<String>| {
                let st = Arc::clone(&s_list);
                async move {
                    st.reactions_list_calls.fetch_add(1, Ordering::SeqCst);
                    let mode = st.mode.lock().map(|g| g.clone()).unwrap_or_default();
                    if mode == "forbidden" {
                        return Json(json!({ "code": 99991679, "msg": "Unauthorized" }));
                    }
                    let items = if mode == "cleared" {
                        json!([])
                    } else if mid == "om_rx_1" {
                        json!([
                            {
                                "reaction_id": "rx_1",
                                "reaction_type": { "emoji_type": "THUMBSUP" },
                                "operator": { "operator_id": "ou_member_a" }
                            }
                        ])
                    } else {
                        json!([])
                    };
                    Json(json!({ "code": 0, "data": { "items": items } }))
                }
            })
            .post(move |Path(mid): Path<String>, Json(body): Json<Value>| {
                let st = Arc::clone(&s_add);
                async move {
                    let emoji = body
                        .pointer("/reaction_type/emoji_type")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    if let Ok(mut g) = st.added_reactions.lock() {
                        g.push((mid, emoji));
                    }
                    Json(json!({ "code": 0, "data": { "reaction_id": "rx_self_created_99" } }))
                }
            }),
        )
        .route(
            "/open-apis/im/v1/messages/{message_id}/reactions/{reaction_id}",
            delete(move |Path((_mid, rid)): Path<(String, String)>| {
                let st = Arc::clone(&s_del);
                async move {
                    if let Ok(mut g) = st.deleted_reaction_ids.lock() {
                        g.push(rid);
                    }
                    Json(json!({ "code": 0, "data": {} }))
                }
            }),
        )
        .route(
            "/open-apis/im/v1/messages/{message_id}",
            delete(move |Path(mid): Path<String>| {
                let st = Arc::clone(&s_recall);
                async move {
                    if let Ok(mut g) = st.recalled_ids.lock() {
                        g.push(mid);
                    }
                    Json(json!({ "code": 0, "data": {} }))
                }
            }),
        )
        .route(
            "/open-apis/im/v1/chat_user_setting/batch_query",
            post(|| async {
                Json(json!({
                    "code": 0,
                    "data": {
                        "items": [
                            { "chat_id": "oc_group_a", "is_muted": true },
                            { "chat_id": "oc_cached_p2p", "is_muted": false }
                        ]
                    }
                }))
            }),
        )
        .route(
            "/open-apis/im/v1/chat_user_setting/batch_update",
            post(move |Json(body): Json<Value>| {
                let st = Arc::clone(&s_mute);
                async move {
                    if let Some(arr) = body.get("chat_settings").and_then(Value::as_array) {
                        for entry in arr {
                            let cid = entry
                                .get("chat_id")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string();
                            let muted = entry
                                .get("is_muted")
                                .and_then(Value::as_bool)
                                .unwrap_or(false);
                            if let Ok(mut g) = st.mute_calls.lock() {
                                g.push((cid, muted));
                            }
                        }
                    }
                    Json(json!({ "code": 0, "data": { "invalid_ids": [] } }))
                }
            }),
        )
        .route(
            "/open-apis/im/v2/feed_shortcuts",
            get(move || {
                let st = Arc::clone(&s_pin_list);
                async move {
                    if !st.pin_ok.load(Ordering::SeqCst) {
                        return Json(json!({ "code": 99991679, "msg": "denied" }));
                    }
                    Json(json!({
                        "code": 0,
                        "data": {
                            "has_more": false,
                            "shortcuts": [{ "feed_card_id": "oc_group_b" }]
                        }
                    }))
                }
            })
            .post(move |Json(body): Json<Value>| {
                let st = Arc::clone(&s_pin_set);
                async move {
                    if let Some(cid) = body
                        .pointer("/shortcuts/0/feed_card_id")
                        .and_then(Value::as_str)
                        && let Ok(mut g) = st.pin_calls.lock()
                    {
                        g.push((cid.to_string(), true));
                    }
                    Json(json!({ "code": 0, "data": { "failed_shortcuts": [] } }))
                }
            }),
        )
        .route(
            "/open-apis/im/v2/feed_shortcuts/remove",
            post(move |Json(body): Json<Value>| {
                let st = Arc::clone(&s_pin_unpin);
                async move {
                    if let Some(cid) = body
                        .pointer("/shortcuts/0/feed_card_id")
                        .and_then(Value::as_str)
                        && let Ok(mut g) = st.pin_calls.lock()
                    {
                        g.push((cid.to_string(), false));
                    }
                    Json(json!({ "code": 0, "data": { "failed_shortcuts": [] } }))
                }
            }),
        );

    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), handle)
}

#[tokio::test]
async fn lark_reactions_hydrate_toggle_and_ws_work_end_to_end() {
    let state = Arc::new(ReactionServerState::default());
    state.pin_ok.store(true, Ordering::SeqCst);
    let (origin, server) = spawn_mock_lark_server(Arc::clone(&state)).await;
    let svc = Arc::new(LarkWsBridgeService::new());

    let temp =
        std::env::temp_dir().join(format!("iw_lark_reactions_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&temp);
    std::fs::create_dir_all(&temp).expect("mkdir temp");
    let db_path = temp.join("lark-cache.sqlite").to_string_lossy().to_string();
    let creds_path = temp.join("lark-creds.json").to_string_lossy().to_string();

    let now_future = 9_999_999_999_999_i64;
    svc.handle_request(json!({
        "action": "creds.save",
        "filePath": creds_path,
        "creds": {
            "connected": true,
            "appId": "cli_test_app",
            "appSecret": "sec_test_app",
            "region": "lark",
            "authMode": "user",
            "userAccessToken": "u-tok-1",
            "userTokenExpiresAt": now_future,
            "userOpenId": "ou_me",
            "tenantAccessToken": "t-tok-1",
            "tenantTokenExpiresAt": now_future,
        }
    }))
    .await
    .expect("creds.save");

    svc.handle_request(json!({
        "action": "cache.messages.upsertBatch",
        "dbPath": db_path,
        "rows": [
            {
                "messageId": "om_rx_1",
                "conversationId": "oc_rx_room",
                "createdAt": 1000,
                "seq": 1,
                "payloadJson": json!({
                    "channel": "lark",
                    "conversationId": "oc_rx_room",
                    "messageId": "om_rx_1",
                    "senderId": "ou_me",
                    "senderName": "我",
                    "mine": true,
                    "kind": "text",
                    "text": "hello",
                    "createdAt": 1000,
                    "status": "sent"
                }).to_string()
            },
            {
                "messageId": "om_rx_2",
                "conversationId": "oc_rx_room",
                "createdAt": 2000,
                "seq": 2,
                "payloadJson": json!({
                    "channel": "lark",
                    "conversationId": "oc_rx_room",
                    "messageId": "om_rx_2",
                    "senderId": "ou_me",
                    "senderName": "我",
                    "mine": true,
                    "kind": "text",
                    "text": "world",
                    "createdAt": 2000,
                    "status": "sent"
                }).to_string()
            }
        ]
    }))
    .await
    .expect("upsertBatch");

    // Step 1: Hydrate resolves unknown operator name via chats.members and returns normalized reactions
    let hydrate_1 = svc
        .handle_request(json!({
            "action": "reactions.hydrate",
            "dbPath": db_path,
            "filePath": creds_path,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "selfOpenId": "ou_me",
            "limit": 10,
            "minIntervalMs": 4000,
            "throttleEpoch": 0,
            "messages": [
                { "messageId": "om_rx_1", "conversationId": "oc_rx_room", "status": "sent", "createdAt": 1000 },
                { "messageId": "local_tmp", "conversationId": "oc_rx_room", "status": "sent", "createdAt": 3000 }
            ]
        }))
        .await
        .expect("hydrate_1");
    let updates_1 = hydrate_1["updates"].as_array().expect("updates_1 array");
    assert_eq!(updates_1.len(), 1);
    assert_eq!(updates_1[0]["reactions"][0]["emoji"], "THUMBSUP");
    assert_eq!(
        updates_1[0]["reactions"][0]["users"][0]["name"],
        "Alice"
    );
    let calls_after_1 = state.reactions_list_calls.load(Ordering::SeqCst);
    assert_eq!(calls_after_1, 1);

    // Step 2: Immediate second hydrate at same epoch is throttled
    let hydrate_throttled = svc
        .handle_request(json!({
            "action": "reactions.hydrate",
            "dbPath": db_path,
            "filePath": creds_path,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "selfOpenId": "ou_me",
            "limit": 10,
            "minIntervalMs": 60_000,
            "throttleEpoch": 0,
            "messages": [
                { "messageId": "om_rx_1", "conversationId": "oc_rx_room", "status": "sent", "createdAt": 1000 }
            ]
        }))
        .await
        .expect("hydrate_throttled");
    assert_eq!(
        hydrate_throttled["updates"]
            .as_array()
            .expect("array")
            .len(),
        0
    );
    assert_eq!(state.reactions_list_calls.load(Ordering::SeqCst), 1);

    // Step 3: Bumping throttleEpoch resets throttle and reflects cleared server state
    if let Ok(mut mode) = state.mode.lock() {
        *mode = "cleared".to_string();
    }
    let hydrate_reset = svc
        .handle_request(json!({
            "action": "reactions.hydrate",
            "dbPath": db_path,
            "filePath": creds_path,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "selfOpenId": "ou_me",
            "limit": 10,
            "minIntervalMs": 60_000,
            "throttleEpoch": 1,
            "messages": [
                { "messageId": "om_rx_1", "conversationId": "oc_rx_room", "status": "sent", "createdAt": 1000 }
            ]
        }))
        .await
        .expect("hydrate_reset");
    assert_eq!(
        hydrate_reset["updates"][0]["reactions"]
            .as_array()
            .expect("empty reactions")
            .len(),
        0
    );

    // Step 4: WS created_v1 & deleted_v1 without chat_id
    let ws_add = svc
        .handle_request(json!({
            "action": "reactions.applyWsEvent",
            "dbPath": db_path,
            "filePath": creds_path,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "selfOpenId": "ou_me",
            "eventType": "im.message.reaction.created_v1",
            "event": {
                "reaction_id": "rx_ws_1",
                "message_id": "om_rx_1",
                "user_id": { "open_id": "ou_member_a" },
                "reaction_type": { "emoji_type": "LGTM" }
            }
        }))
        .await
        .expect("ws_add");
    assert_eq!(ws_add["updatedMessage"]["reactions"][0]["emoji"], "LGTM");
    assert_eq!(
        ws_add["updatedMessage"]["reactions"][0]["users"][0]["name"],
        "Alice"
    );

    let ws_del = svc
        .handle_request(json!({
            "action": "reactions.applyWsEvent",
            "dbPath": db_path,
            "filePath": creds_path,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "selfOpenId": "ou_me",
            "eventType": "im.message.reaction.deleted_v1",
            "event": {
                "reaction_id": "rx_ws_1",
                "message_id": "om_rx_1",
                "user_id": { "open_id": "ou_member_a" },
                "reaction_type": { "emoji_type": "LGTM" }
            }
        }))
        .await
        .expect("ws_del");
    assert_eq!(
        ws_del["updatedMessage"]["reactions"]
            .as_array()
            .expect("empty after del")
            .len(),
        0
    );

    // Step 5: toggleReaction add stores reactionId in SQLite; remove DELETEs using stored reactionId
    let toggle_add = svc
        .handle_request(json!({
            "action": "reactions.toggle",
            "dbPath": db_path,
            "filePath": creds_path,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "selfOpenId": "ou_me",
            "conversationId": "oc_rx_room",
            "messageId": "om_rx_2",
            "emoji": "DONE",
            "add": true
        }))
        .await
        .expect("toggle_add");
    assert_eq!(
        toggle_add["updatedMessage"]["reactions"][0]["reactionId"],
        "rx_self_created_99"
    );
    assert_eq!(
        toggle_add["updatedMessage"]["reactions"][0]["mine"],
        true
    );
    assert_eq!(toggle_add["events"][0]["type"], "message.updated");
    assert_eq!(toggle_add["events"][0]["conversationId"], "oc_rx_room");

    let toggle_remove = svc
        .handle_request(json!({
            "action": "reactions.toggle",
            "dbPath": db_path,
            "filePath": creds_path,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "selfOpenId": "ou_me",
            "conversationId": "oc_rx_room",
            "messageId": "om_rx_2",
            "emoji": "DONE",
            "add": false
        }))
        .await
        .expect("toggle_remove");
    assert_eq!(
        toggle_remove["updatedMessage"]["reactions"]
            .as_array()
            .expect("removed")
            .len(),
        0
    );
    assert_eq!(
        state
            .deleted_reaction_ids
            .lock()
            .expect("del lock")
            .as_slice(),
        &["rx_self_created_99".to_string()]
    );

    // Step 6: Forbidden code sets sticky forbidden flag
    if let Ok(mut mode) = state.mode.lock() {
        *mode = "forbidden".to_string();
    }
    let _ = svc
        .handle_request(json!({
            "action": "reactions.hydrate",
            "dbPath": db_path,
            "filePath": creds_path,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "selfOpenId": "ou_me",
            "throttleEpoch": 2,
            "messages": [
                { "messageId": "om_rx_1", "conversationId": "oc_rx_room", "status": "sent", "createdAt": 1000 }
            ]
        }))
        .await
        .expect("forbidden hit");
    let count_before_sticky = state.reactions_list_calls.load(Ordering::SeqCst);
    let _ = svc
        .handle_request(json!({
            "action": "reactions.hydrate",
            "dbPath": db_path,
            "filePath": creds_path,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "selfOpenId": "ou_me",
            "throttleEpoch": 3,
            "messages": [
                { "messageId": "om_rx_2", "conversationId": "oc_rx_room", "status": "sent", "createdAt": 2000 }
            ]
        }))
        .await
        .expect("sticky skip");
    assert_eq!(
        state.reactions_list_calls.load(Ordering::SeqCst),
        count_before_sticky
    );

    svc.shutdown().await;
    server.abort();
    let _ = std::fs::remove_dir_all(&temp);
}

#[tokio::test]
async fn lark_conversations_prefs_recall_preview_and_finalize_list_work_end_to_end() {
    let state = Arc::new(ReactionServerState::default());
    state.pin_ok.store(true, Ordering::SeqCst);
    let (origin, server) = spawn_mock_lark_server(Arc::clone(&state)).await;
    let svc = Arc::new(LarkWsBridgeService::new());

    let temp =
        std::env::temp_dir().join(format!("iw_lark_convs_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&temp);
    std::fs::create_dir_all(&temp).expect("mkdir temp");
    let db_path = temp.join("lark-cache.sqlite").to_string_lossy().to_string();
    let creds_path = temp.join("lark-creds.json").to_string_lossy().to_string();

    let now_future = 9_999_999_999_999_i64;
    svc.handle_request(json!({
        "action": "creds.save",
        "filePath": creds_path,
        "creds": {
            "connected": true,
            "appId": "cli_test_app",
            "appSecret": "sec_test_app",
            "region": "lark",
            "authMode": "user",
            "userAccessToken": "u-tok-1",
            "userTokenExpiresAt": now_future,
            "userOpenId": "ou_me",
            "tenantAccessToken": "t-tok-1",
            "tenantTokenExpiresAt": now_future,
        }
    }))
    .await
    .expect("creds.save");

    // Seed an offline cached P2P bot conversation whose avatar should backfill from tenant catalog,
    // and a cached message for oc_group_a so preview derives cleanly.
    svc.handle_request(json!({
        "action": "cache.conversations.upsertBatch",
        "dbPath": db_path,
        "rows": [
            {
                "conversationId": "oc_cached_p2p",
                "type": "p2p",
                "title": "ApprovalBot",
                "payloadJson": json!({
                    "channel": "lark",
                    "conversationId": "oc_cached_p2p",
                    "type": "p2p",
                    "chatMode": "p2p",
                    "title": "ApprovalBot",
                    "unreadCount": 0,
                    "p2pTargetId": "cli_approval_bot",
                    "p2pTargetKind": "bot",
                    "lastMessageAt": 1500,
                    "lastMessagePreview": "Approved"
                }).to_string(),
                "updatedAt": 1500
            }
        ]
    }))
    .await
    .expect("seed conv");

    svc.handle_request(json!({
        "action": "cache.messages.upsertBatch",
        "dbPath": db_path,
        "rows": [
            {
                "messageId": "om_ga_1",
                "conversationId": "oc_group_a",
                "createdAt": 3000,
                "seq": 1,
                "payloadJson": json!({
                    "channel": "lark",
                    "conversationId": "oc_group_a",
                    "messageId": "om_ga_1",
                    "senderId": "ou_peer_1",
                    "senderName": "Peer One",
                    "mine": false,
                    "kind": "text",
                    "text": "latest msg in A",
                    "createdAt": 3000,
                    "status": "sent"
                }).to_string()
            }
        ]
    }))
    .await
    .expect("seed msg");

    let finalized = svc
        .handle_request(json!({
            "action": "conversations.finalizeList",
            "dbPath": db_path,
            "filePath": creds_path,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "selfOpenId": "ou_me",
            "items": [
                {
                    "chat_id": "oc_group_a",
                    "chat_mode": "group",
                    "name": "Group A"
                },
                {
                    "chat_id": "oc_group_b",
                    "chat_mode": "group",
                    "name": "Group B (No Preview)"
                }
            ],
            "discoveredChats": [
                {
                    "chat_id": "oc_p2p_new",
                    "chat_mode": "p2p",
                    "p2p_target_id": "ou_peer_1"
                }
            ],
            "recentMeta": {
                "oc_p2p_new": {
                    "preview": {
                        "lastMessagePreview": "ping",
                        "lastMessageAt": 2500,
                        "lastSenderName": "ou_peer_1"
                    }
                }
            }
        }))
        .await
        .expect("finalizeList");

    let convs = finalized["conversations"]
        .as_array()
        .expect("conversations array");
    assert_eq!(convs.len(), 4);
    // Pinned oc_group_b must come first
    assert_eq!(convs[0]["conversationId"], "oc_group_b");
    assert_eq!(convs[0]["pinned"], true);

    let by_id: HashMap<&str, &Value> = convs
        .iter()
        .filter_map(|c| c["conversationId"].as_str().map(|id| (id, c)))
        .collect();
    assert_eq!(by_id["oc_group_a"]["muted"], true);
    assert_eq!(
        by_id["oc_group_a"]["lastMessagePreview"],
        "latest msg in A"
    );
    assert_eq!(by_id["oc_p2p_new"]["title"], "Peer One");
    assert_eq!(by_id["oc_p2p_new"]["lastSenderName"], "Peer One");
    assert_eq!(
        by_id["oc_cached_p2p"]["avatarUrl"],
        "https://cdn.invalid/approval.png"
    );

    let missing_previews = finalized["missingPreviewIds"]
        .as_array()
        .expect("missingPreviewIds");
    assert!(missing_previews.iter().any(|v| v == "oc_group_b"));

    // Mute and pin update remote & SQLite
    let mute_res = svc
        .handle_request(json!({
            "action": "conversations.setMuted",
            "dbPath": db_path,
            "filePath": creds_path,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "conversationId": "oc_group_a",
            "muted": false
        }))
        .await
        .expect("setMuted");
    assert_eq!(mute_res["muted"], false);
    assert_eq!(mute_res["syncedToRemote"], true);

    let pin_res = svc
        .handle_request(json!({
            "action": "conversations.setPinned",
            "dbPath": db_path,
            "filePath": creds_path,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "conversationId": "oc_group_a",
            "pinned": true
        }))
        .await
        .expect("setPinned");
    assert_eq!(pin_res["pinned"], true);
    assert_eq!(pin_res["syncedToRemote"], true);
    assert_eq!(pin_res["updatedConversation"]["pinned"], true);

    // hydrateCachedList reflects SQLite mutations & sorting
    let cached_list = svc
        .handle_request(json!({
            "action": "conversations.hydrateCachedList",
            "dbPath": db_path,
            "filePath": creds_path,
        }))
        .await
        .expect("hydrateCachedList");
    let cached_arr = cached_list["conversations"]
        .as_array()
        .expect("cached_arr");
    let ga_cached = cached_arr
        .iter()
        .find(|c| c["conversationId"] == "oc_group_a")
        .expect("ga_cached");
    assert_eq!(ga_cached["muted"], false);
    assert_eq!(ga_cached["pinned"], true);

    // Recall updates message & forces conversation preview to 消息已撤回
    let recall_res = svc
        .handle_request(json!({
            "action": "conversations.recallMessage",
            "dbPath": db_path,
            "filePath": creds_path,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "conversationId": "oc_group_a",
            "messageId": "om_ga_1"
        }))
        .await
        .expect("recallMessage");
    assert_eq!(recall_res["recalledMessage"]["status"], "recalled");
    assert_eq!(recall_res["recalledMessage"]["text"], "消息已撤回");
    assert_eq!(
        recall_res["updatedConversation"]["lastMessagePreview"],
        "消息已撤回"
    );
    assert_eq!(recall_res["events"][0]["type"], "message.updated");
    assert_eq!(recall_res["events"][1]["type"], "conversations.updated");
    assert_eq!(
        state.recalled_ids.lock().expect("recall lock").as_slice(),
        &["om_ga_1".to_string()]
    );

    // WS recall skip when already recalled
    let ws_recall_dup = svc
        .handle_request(json!({
            "action": "conversations.applyWsRecalled",
            "dbPath": db_path,
            "conversationId": "oc_group_a",
            "messageId": "om_ga_1"
        }))
        .await
        .expect("ws recall dup");
    assert!(ws_recall_dup["recalledMessage"].is_null());

    svc.shutdown().await;
    server.abort();
    let _ = std::fs::remove_dir_all(&temp);
}
