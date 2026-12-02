use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, atomic::{AtomicBool, Ordering}};
use tokio::net::TcpListener;
use channel_lark::LarkWsBridgeService;

#[derive(Default)]
struct DirMockState {
    apps_forbidden: AtomicBool,
}

async fn start_dir_mock_server() -> (String, Arc<DirMockState>) {
    let state = Arc::new(DirMockState::default());

    let app = Router::new()
        .route(
            "/open-apis/im/v1/chats",
            get(|Query(params): Query<HashMap<String, String>>| async move {
                if params.get("page_token").map(String::as_str) == Some("c_p2") {
                    return Json(json!({
                        "code": 0,
                        "data": {
                            "items": [
                                { "chat_id": "oc_1", "name": "dup" },
                                { "chat_id": "oc_2", "name": "second" }
                            ],
                            "has_more": false
                        }
                    }));
                }
                Json(json!({
                    "code": 0,
                    "data": {
                        "items": [{ "chat_id": "oc_1", "name": "first" }],
                        "has_more": true,
                        "page_token": "c_p2"
                    }
                }))
            }),
        )
        .route(
            "/open-apis/im/v1/chats/batch_query",
            post(|Json(body): Json<Value>| async move {
                let ids = body["chat_ids"].as_array().cloned().unwrap_or_default();
                let items: Vec<Value> = ids
                    .into_iter()
                    .filter_map(|id| id.as_str().map(|s| json!({ "chat_id": s, "chat_mode": "group" })))
                    .collect();
                Json(json!({ "code": 0, "data": { "items": items } }))
            }),
        )
        .route(
            "/open-apis/im/v1/chats/{chat_id}",
            get(|Path(chat_id): Path<String>| async move {
                Json(json!({ "code": 0, "data": { "chat_id": chat_id, "name": "Room Alpha", "chat_mode": "group" } }))
            }),
        )
        .route(
            "/open-apis/im/v1/pins",
            get(|| async {
                Json(json!({ "code": 0, "data": { "items": [{ "message_id": "om_pinned_1", "chat_id": "oc_alpha" }] } }))
            }),
        )
        .route(
            "/open-apis/im/v1/chats/oc_alpha/members",
            get(|Query(params): Query<HashMap<String, String>>| async move {
                if params.get("page_token").map(String::as_str) == Some("m_p2") {
                    return Json(json!({
                        "code": 0,
                        "data": { "items": [{ "member_id": "ou_m2", "name": "Bob" }], "has_more": false }
                    }));
                }
                Json(json!({
                    "code": 0,
                    "data": {
                        "items": [{ "member_id": "ou_m1", "name": "Alice" }],
                        "has_more": true,
                        "page_token": "m_p2"
                    }
                }))
            }),
        )
        .route(
            "/open-apis/im/v1/chats/oc_alpha/members/bots",
            get(|| async {
                Json(json!({ "code": 0, "data": { "items": [{ "bot_id": "cli_b1", "bot_name": "Helper", "is_agent": true }] } }))
            }),
        )
        .route(
            "/open-apis/contact/v3/users/{user_id}",
            get(|Path(user_id): Path<String>| async move {
                if user_id == "ou_denied" {
                    return (
                        StatusCode::FORBIDDEN,
                        Json(json!({ "code": 99991679, "msg": "denied" })),
                    );
                }
                (
                    StatusCode::OK,
                    Json(json!({
                        "code": 0,
                        "data": {
                            "user": {
                                "name": "User Ok",
                                "avatar": { "avatar_240": "https://cdn.mock/u.png" }
                            }
                        }
                    })),
                )
            }),
        )
        .route(
            "/open-apis/contact/v3/users/basic_batch",
            post(|Json(body): Json<Value>| async move {
                let ids = body["user_ids"].as_array().cloned().unwrap_or_default();
                let users: Vec<Value> = ids
                    .into_iter()
                    .filter_map(|id| id.as_str().map(|s| json!({ "user_id": s, "name": format!("Batch-{s}") })))
                    .collect();
                Json(json!({ "code": 0, "data": { "users": users } }))
            }),
        )
        .route(
            "/open-apis/search/v1/user",
            get(|Query(params): Query<HashMap<String, String>>| async move {
                let q = params.get("query").cloned().unwrap_or_default();
                Json(json!({
                    "code": 0,
                    "data": {
                        "users": [{
                            "open_id": "ou_s1",
                            "name": q,
                            "avatar": { "avatar_72": "https://cdn.mock/s1.png" }
                        }]
                    }
                }))
            }),
        )
        .route(
            "/open-apis/application/v6/applications",
            get(|State(st): State<Arc<DirMockState>>| async move {
                if st.apps_forbidden.load(Ordering::Relaxed) {
                    return (
                        StatusCode::FORBIDDEN,
                        Json(json!({ "code": 99991672, "msg": "app scope missing" })),
                    );
                }
                (
                    StatusCode::OK,
                    Json(json!({
                        "code": 0,
                        "data": {
                            "app_list": [{ "app_id": "cli_1", "app_name": "BotOne", "avatar_url": "https://cdn.mock/bot.png" }],
                            "has_more": false
                        }
                    })),
                )
            }),
        )
        .route(
            "/open-apis/im/v1/messages/search",
            post(|Query(params): Query<HashMap<String, String>>, Json(body): Json<Value>| async move {
                if body.pointer("/filter/time_range").is_some()
                    && params.get("page_size").map(String::as_str) == Some("50")
                {
                    if body.pointer("/filter/time_range/start").and_then(Value::as_str) == Some("trigger-fallback") {
                        return (
                            StatusCode::FORBIDDEN,
                            Json(json!({ "code": 99991679, "msg": "time range rejected" })),
                        );
                    }
                    return (
                        StatusCode::OK,
                        Json(json!({
                            "code": 0,
                            "data": { "items": [{ "message_id": "om_range_1", "meta_data": { "is_p2p_chat": true, "chat_id": "oc_p2p_1" } }] }
                        })),
                    );
                }
                let is_p2p = body.get("filter").and_then(|f| f.get("chat_type")).and_then(Value::as_str) == Some("p2p");
                if is_p2p {
                    (
                        StatusCode::OK,
                        Json(json!({ "code": 0, "data": { "items": [{ "message_id": "om_p2p_1" }] } })),
                    )
                } else {
                    (
                        StatusCode::OK,
                        Json(json!({ "code": 0, "data": { "items": [{ "message_id": "om_all_1" }] } })),
                    )
                }
            }),
        )
        .route(
            "/open-apis/im/v1/messages",
            get(|Query(params): Query<HashMap<String, String>>| async move {
                let chat_id = params.get("container_id").cloned().unwrap_or_default();
                if chat_id == "oc_empty" {
                    return Json(json!({ "code": 0, "data": { "items": [] } }));
                }
                Json(json!({
                    "code": 0,
                    "data": { "items": [{ "message_id": format!("om_latest_{chat_id}"), "chat_id": chat_id }] }
                }))
            }),
        )
        .route(
            "/open-apis/bot/v3/info",
            get(|| async {
                Json(json!({
                    "code": 0,
                    "bot": { "open_id": "ou_bot_self", "app_name": "SelfBot", "avatar_url": "https://cdn.mock/selfbot.png" }
                }))
            }),
        )
        .route(
            "/open-apis/authen/v1/user_info",
            get(|| async {
                Json(json!({
                    "code": 0,
                    "data": { "open_id": "ou_me", "name": "Self User", "avatar_url": "https://cdn.mock/me.png" }
                }))
            }),
        )
        .route(
            "/open-apis/application/v6/applications/{app_id}",
            get(|Path(app_id): Path<String>| async move {
                if app_id == "cli_denied" {
                    return (
                        StatusCode::FORBIDDEN,
                        Json(json!({ "code": 99991672, "msg": "app read forbidden" })),
                    );
                }
                (
                    StatusCode::OK,
                    Json(json!({
                        "code": 0,
                        "data": { "app": { "app_name": format!("App-{app_id}"), "avatar_url": format!("https://cdn.mock/{app_id}.png") } }
                    })),
                )
            }),
        )
        .route(
            "/open-apis/bot/v4/bot/search",
            post(|Json(body): Json<Value>| async move {
                let query = body.get("query").and_then(Value::as_str).unwrap_or("");
                if query == "forbid_search" {
                    return (
                        StatusCode::FORBIDDEN,
                        Json(json!({ "code": 403, "msg": "search forbidden" })),
                    );
                }
                (
                    StatusCode::OK,
                    Json(json!({
                        "code": 0,
                        "data": {
                            "items": [
                                {
                                    "open_id": "ou_agent_1",
                                    "app_id": "cli_agent_1",
                                    "is_agent": true,
                                    "display_info": "{\"title\":\"AgentStr\",\"avatar\":{\"avatar_72\":\"https://cdn.mock/agent1.png\"}}"
                                },
                                {
                                    "bot_id": "ou_bot_2",
                                    "name": "BotObj",
                                    "meta_data": { "app_id": "cli_bot_2", "is_agent": false },
                                    "display_info": { "avatar_url": "https://cdn.mock/bot2.png" }
                                }
                            ]
                        }
                    })),
                )
            }),
        )
        .route(
            "/open-apis/im/v1/messages/{msg_id}",
            get(|Path(msg_id): Path<String>| async move {
                Json(json!({ "code": 0, "data": { "items": [{ "message_id": msg_id, "msg_type": "text" }] } }))
            }),
        )
        .with_state(Arc::clone(&state));

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind dir mock listener");
    let addr = listener.local_addr().expect("read dir mock addr");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), state)
}

#[tokio::test]
async fn lark_directory_chats_members_users_apps_and_search_actions_work() {
    let (origin, st) = start_dir_mock_server().await;
    let svc = Arc::new(LarkWsBridgeService::new());

    let listed = svc
        .handle_request(json!({
            "action": "chats.list",
            "apiOrigin": origin,
            "accessToken": "tok"
        }))
        .await
        .expect("chats.list succeeds");
    assert_eq!(listed["items"].as_array().expect("items").len(), 2);

    let batch = svc
        .handle_request(json!({
            "action": "chats.batchQuery",
            "apiOrigin": origin,
            "accessToken": "tok",
            "chatIds": ["oc_1", "oc_2"]
        }))
        .await
        .expect("chats.batchQuery succeeds");
    assert_eq!(batch["items"].as_array().expect("items").len(), 2);

    let detail = svc
        .handle_request(json!({
            "action": "chats.getDetail",
            "apiOrigin": origin,
            "accessToken": "tok",
            "conversationId": "oc_alpha",
            "includePins": true,
            "pinsPageSize": 20
        }))
        .await
        .expect("chats.getDetail succeeds");
    assert_eq!(detail["chat"]["name"], json!("Room Alpha"));
    assert_eq!(detail["pins"][0]["message_id"], json!("om_pinned_1"));

    let members = svc
        .handle_request(json!({
            "action": "chats.members",
            "apiOrigin": origin,
            "accessToken": "tok",
            "conversationId": "oc_alpha"
        }))
        .await
        .expect("chats.members succeeds");
    assert_eq!(members["members"].as_array().expect("members").len(), 2);
    assert_eq!(members["bots"][0]["bot_id"], json!("cli_b1"));

    let users_ok = svc
        .handle_request(json!({
            "action": "users.resolveBatch",
            "apiOrigin": origin,
            "accessToken": "tok",
            "missingProfileIds": ["ou_ok"],
            "humanMissingNameIds": [],
            "contactUserApiDenied": false
        }))
        .await
        .expect("users.resolveBatch direct succeeds");
    assert_eq!(users_ok["contactUserApiDenied"], json!(false));
    assert_eq!(users_ok["resolved"][0]["avatarUrl"], json!("https://cdn.mock/u.png"));

    let users_fb = svc
        .handle_request(json!({
            "action": "users.resolveBatch",
            "apiOrigin": origin,
            "accessToken": "tok",
            "missingProfileIds": ["ou_denied"],
            "humanMissingNameIds": ["ou_denied", "ou_h2"],
            "contactUserApiDenied": false
        }))
        .await
        .expect("users.resolveBatch fallback succeeds");
    assert_eq!(users_fb["contactUserApiDenied"], json!(true));
    assert_eq!(users_fb["resolved"].as_array().expect("resolved").len(), 2);

    let searched = svc
        .handle_request(json!({
            "action": "users.searchAvatars",
            "apiOrigin": origin,
            "accessToken": "tok",
            "queryNames": ["Alice"]
        }))
        .await
        .expect("users.searchAvatars succeeds");
    assert_eq!(searched["resolved"][0]["userId"], json!("ou_s1"));

    let apps_ok = svc
        .handle_request(json!({
            "action": "apps.listCatalog",
            "apiOrigin": origin,
            "accessToken": "tok"
        }))
        .await
        .expect("apps.listCatalog succeeds");
    assert_eq!(apps_ok["disabled"], json!(false));
    assert_eq!(apps_ok["apps"][0]["app_id"], json!("cli_1"));

    st.apps_forbidden.store(true, Ordering::Relaxed);
    let apps_err = svc
        .handle_request(json!({
            "action": "apps.listCatalog",
            "apiOrigin": origin,
            "accessToken": "tok"
        }))
        .await
        .expect("apps.listCatalog surfaces disabled flag");
    assert_eq!(apps_err["disabled"], json!(true));
    assert_eq!(apps_err["failed"], json!(true));

    let recent = svc
        .handle_request(json!({
            "action": "messages.searchRecent",
            "apiOrigin": origin,
            "accessToken": "tok"
        }))
        .await
        .expect("messages.searchRecent succeeds");
    assert_eq!(recent["p2pItems"][0]["message_id"], json!("om_p2p_1"));
    assert_eq!(recent["allItems"][0]["message_id"], json!("om_all_1"));

    let msg_detail = svc
        .handle_request(json!({
            "action": "messages.getDetail",
            "apiOrigin": origin,
            "accessToken": "tok",
            "messageId": "om_root_9"
        }))
        .await
        .expect("messages.getDetail succeeds");
    assert_eq!(msg_detail["items"][0]["message_id"], json!("om_root_9"));

    let bot_info = svc
        .handle_request(json!({
            "action": "bots.getInfo",
            "apiOrigin": origin,
            "accessToken": "tok"
        }))
        .await
        .expect("bots.getInfo succeeds");
    assert_eq!(bot_info["openId"], json!("ou_bot_self"));
    assert_eq!(bot_info["appName"], json!("SelfBot"));
    assert_eq!(bot_info["avatarUrl"], json!("https://cdn.mock/selfbot.png"));

    let self_user = svc
        .handle_request(json!({
            "action": "users.getSelfInfo",
            "apiOrigin": origin,
            "accessToken": "tok"
        }))
        .await
        .expect("users.getSelfInfo succeeds");
    assert_eq!(self_user["openId"], json!("ou_me"));
    assert_eq!(self_user["name"], json!("Self User"));
    assert_eq!(self_user["avatarUrl"], json!("https://cdn.mock/me.png"));

    let app_batch = svc
        .handle_request(json!({
            "action": "apps.getBatch",
            "apiOrigin": origin,
            "accessToken": "tok",
            "appIds": ["cli_ok_1", "cli_denied", "cli_skipped"]
        }))
        .await
        .expect("apps.getBatch succeeds");
    assert_eq!(app_batch["denied"], json!(true));
    assert_eq!(app_batch["apps"].as_array().expect("apps").len(), 1);
    assert_eq!(app_batch["apps"][0]["appId"], json!("cli_ok_1"));

    let bot_search = svc
        .handle_request(json!({
            "action": "bots.searchBatch",
            "apiOrigin": origin,
            "accessToken": "tok",
            "queries": ["helper", "forbid_search", "after"]
        }))
        .await
        .expect("bots.searchBatch succeeds");
    assert_eq!(bot_search["disabled"], json!(true));
    assert_eq!(bot_search["bots"].as_array().expect("bots").len(), 2);
    assert_eq!(bot_search["bots"][0]["name"], json!("AgentStr"));
    assert_eq!(bot_search["bots"][0]["isAgent"], json!(true));
    assert_eq!(bot_search["bots"][0]["avatarUrl"], json!("https://cdn.mock/agent1.png"));
    assert_eq!(bot_search["bots"][1]["openId"], json!("ou_bot_2"));
    assert_eq!(bot_search["bots"][1]["appId"], json!("cli_bot_2"));

    let latest = svc
        .handle_request(json!({
            "action": "messages.latestBatch",
            "apiOrigin": origin,
            "accessToken": "tok",
            "chatIds": ["oc_first", "oc_empty", "oc_third"],
            "concurrency": 2
        }))
        .await
        .expect("messages.latestBatch succeeds");
    let latest_items = latest["items"].as_array().expect("latest items");
    assert_eq!(latest_items.len(), 3);
    assert_eq!(latest_items[0]["chatId"], json!("oc_first"));
    assert_eq!(latest_items[0]["message"]["message_id"], json!("om_latest_oc_first"));
    assert_eq!(latest_items[1]["chatId"], json!("oc_empty"));
    assert!(latest_items[1]["message"].is_null());
    assert_eq!(latest_items[2]["chatId"], json!("oc_third"));
    assert_eq!(latest_items[2]["message"]["message_id"], json!("om_latest_oc_third"));

    let poll_primary = svc
        .handle_request(json!({
            "action": "messages.pollRecent",
            "apiOrigin": origin,
            "accessToken": "tok",
            "startIso": "2026-11-29T00:00:00Z",
            "endIso": "2026-11-29T01:00:00Z"
        }))
        .await
        .expect("messages.pollRecent primary succeeds");
    assert_eq!(poll_primary["items"][0]["message_id"], json!("om_range_1"));

    let poll_fallback = svc
        .handle_request(json!({
            "action": "messages.pollRecent",
            "apiOrigin": origin,
            "accessToken": "tok",
            "startIso": "trigger-fallback",
            "endIso": "2026-11-29T01:00:00Z"
        }))
        .await
        .expect("messages.pollRecent fallback succeeds");
    assert_eq!(poll_fallback["items"][0]["message_id"], json!("om_all_1"));
}
