use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
use channel_lark::LarkWsBridgeService;

#[derive(Default)]
struct MockState {
    mget_batches: Mutex<Vec<usize>>,
    mute_batches: Mutex<Vec<Vec<String>>>,
    sent_requests: Mutex<Vec<Value>>,
    pin_list_forbidden: std::sync::atomic::AtomicBool,
}

async fn start_mock_server() -> (String, Arc<MockState>) {
    let state = Arc::new(MockState::default());

    let app = Router::new()
        .route(
            "/open-apis/im/v1/echo",
            get(|| async { Json(json!({ "code": 0, "data": { "pong": true } })) }).post(
                |Json(body): Json<Value>| async move {
                    Json(json!({ "code": 0, "data": { "echo": body } }))
                },
            ),
        )
        .route(
            "/open-apis/im/v1/err_code",
            get(|| async { Json(json!({ "code": 99991672, "msg": "scope missing" })) }),
        )
        .route(
            "/open-apis/im/v1/http403",
            get(|| async { (StatusCode::FORBIDDEN, Json(json!({}))) }),
        )
        .route(
            "/open-apis/im/v1/messages",
            get(
                |Query(params): Query<HashMap<String, String>>| async move {
                    let container_type = params.get("container_id_type").cloned().unwrap_or_default();
                    let page_size = params.get("page_size").cloned().unwrap_or_default();
                    Json(json!({
                        "code": 0,
                        "data": {
                            "items": [{ "message_id": "om_listed_1", "container_type": container_type, "page_size": page_size }],
                            "has_more": true,
                            "page_token": "pt_next"
                        }
                    }))
                },
            )
            .post(|State(st): State<Arc<MockState>>, Json(body): Json<Value>| async move {
                st.sent_requests.lock().expect("lock sent_requests").push(body.clone());
                Json(json!({ "code": 0, "data": { "message_id": "om_sent_1", "uuid": body.get("uuid") } }))
            }),
        )
        .route(
            "/open-apis/im/v1/messages/om_parent/reply",
            post(|State(st): State<Arc<MockState>>, Json(body): Json<Value>| async move {
                st.sent_requests.lock().expect("lock sent_requests").push(body.clone());
                Json(json!({ "code": 0, "data": { "message_id": "om_reply_1", "reply_in_thread": body.get("reply_in_thread") } }))
            }),
        )
        .route(
            "/open-apis/im/v1/messages/mget",
            get(|State(st): State<Arc<MockState>>, req: axum::extract::Request| async move {
                let query = req.uri().query().unwrap_or("");
                let ids: Vec<String> = url::form_urlencoded::parse(query.as_bytes())
                    .filter(|(k, _)| k == "message_ids")
                    .map(|(_, v)| v.into_owned())
                    .collect();
                st.mget_batches.lock().expect("lock mget_batches").push(ids.len());
                let items: Vec<Value> = ids
                    .into_iter()
                    .map(|id| json!({ "message_id": id }))
                    .collect();
                Json(json!({ "code": 0, "data": { "items": items } }))
            }),
        )
        .route(
            "/open-apis/im/v1/chat_user_setting/batch_query",
            post(|State(st): State<Arc<MockState>>, Json(body): Json<Value>| async move {
                let ids: Vec<String> = body
                    .get("chat_ids")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(Value::as_str)
                            .map(ToString::to_string)
                            .collect()
                    })
                    .unwrap_or_default();
                st.mute_batches.lock().expect("lock mute_batches").push(ids.clone());
                let items: Vec<Value> = ids
                    .into_iter()
                    .map(|cid| json!({ "chat_id": cid, "is_muted": cid.ends_with('1') }))
                    .collect();
                Json(json!({ "code": 0, "data": { "items": items } }))
            }),
        )
        .route(
            "/open-apis/im/v1/chat_user_setting/batch_update",
            post(|Json(body): Json<Value>| async move {
                let cid = body["chat_settings"][0]["chat_id"].as_str().unwrap_or("");
                if cid == "oc_invalid" {
                    Json(json!({ "code": 0, "data": { "invalid_ids": [{ "id": "oc_invalid" }] } }))
                } else {
                    Json(json!({ "code": 0, "data": { "invalid_ids": [] } }))
                }
            }),
        )
        .route(
            "/open-apis/im/v2/feed_shortcuts",
            get(
                |State(st): State<Arc<MockState>>, Query(params): Query<HashMap<String, String>>| async move {
                    if st.pin_list_forbidden.load(std::sync::atomic::Ordering::Relaxed) {
                        return (StatusCode::FORBIDDEN, Json(json!({ "code": 99991672, "msg": "forbidden" })));
                    }
                    if params.get("page_token").map(String::as_str) == Some("p2") {
                        return (
                            StatusCode::OK,
                            Json(json!({
                                "code": 0,
                                "data": {
                                    "items": [{ "feed_card_id": "oc_pin_2" }],
                                    "has_more": false
                                }
                            })),
                        );
                    }
                    (
                        StatusCode::OK,
                        Json(json!({
                            "code": 0,
                            "data": {
                                "items": [{ "feed_card_id": "oc_pin_1" }],
                                "has_more": true,
                                "page_token": "p2"
                            }
                        })),
                    )
                },
            )
            .post(|Json(body): Json<Value>| async move {
                let cid = body["shortcuts"][0]["feed_card_id"].as_str().unwrap_or("");
                if cid == "oc_fail_pin" {
                    Json(json!({ "code": 0, "data": { "failed_shortcuts": [{ "feed_card_id": "oc_fail_pin" }] } }))
                } else {
                    Json(json!({ "code": 0, "data": { "failed_shortcuts": [] } }))
                }
            }),
        )
        .route(
            "/open-apis/im/v2/feed_shortcuts/remove",
            post(|| async { Json(json!({ "code": 0, "data": { "failed_shortcuts": [] } })) }),
        )
        .route(
            "/open-apis/im/v1/messages/om_r1/reactions",
            get(|| async {
                Json(json!({
                    "code": 0,
                    "data": { "items": [{ "reaction_id": "rx_1", "reaction_type": { "emoji_type": "THUMBSUP" } }] }
                }))
            }),
        )
        .route(
            "/open-apis/im/v1/messages/om_r_403/reactions",
            get(|| async {
                (
                    StatusCode::FORBIDDEN,
                    Json(json!({ "code": 99991679, "msg": "forbidden" })),
                )
            }),
        )
        .with_state(Arc::clone(&state));

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock listener");
    let addr = listener.local_addr().expect("read mock listener addr");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), state)
}

#[tokio::test]
async fn openapi_generic_messages_chats_and_reactions_actions_work() {
    let (origin, st) = start_mock_server().await;
    let svc = Arc::new(LarkWsBridgeService::new());

    // 1. openapi.request GET/POST/Error
    let got = svc
        .handle_request(json!({
            "action": "openapi.request",
            "method": "GET",
            "apiOrigin": origin,
            "accessToken": "tok_1",
            "pathWithQuery": "/open-apis/im/v1/echo"
        }))
        .await
        .expect("openapi.request GET succeeds");
    assert_eq!(got["data"]["pong"], json!(true));

    let posted = svc
        .handle_request(json!({
            "action": "openapi.request",
            "method": "POST",
            "apiOrigin": origin,
            "accessToken": "tok_1",
            "pathWithQuery": "/open-apis/im/v1/echo",
            "body": { "hello": "lark" }
        }))
        .await
        .expect("openapi.request POST succeeds");
    assert_eq!(posted["data"]["echo"]["hello"], json!("lark"));

    let err_code = svc
        .handle_request(json!({
            "action": "openapi.request",
            "method": "GET",
            "apiOrigin": origin,
            "accessToken": "tok_1",
            "pathWithQuery": "/open-apis/im/v1/err_code"
        }))
        .await
        .expect_err("non-zero Lark code propagates error");
    assert!(err_code.contains("scope missing"));

    let err_403 = svc
        .handle_request(json!({
            "action": "openapi.request",
            "method": "GET",
            "apiOrigin": origin,
            "accessToken": "tok_1",
            "pathWithQuery": "/open-apis/im/v1/http403"
        }))
        .await
        .expect_err("HTTP 403 propagates status error");
    assert!(err_403.contains("HTTP 403"));

    // 2. messages.send, messages.reply, messages.list, messages.threadList, messages.mget
    let sent = svc
        .handle_request(json!({
            "action": "messages.send",
            "apiOrigin": origin,
            "accessToken": "tok_1",
            "receiveId": "oc_1",
            "msgType": "text",
            "contentJson": "{\"text\":\"hi\"}",
            "uuid": "u_1"
        }))
        .await
        .expect("messages.send succeeds");
    assert_eq!(sent["data"]["message_id"], json!("om_sent_1"));

    let replied = svc
        .handle_request(json!({
            "action": "messages.reply",
            "apiOrigin": origin,
            "accessToken": "tok_1",
            "replyToMessageId": "om_parent",
            "msgType": "text",
            "contentJson": "{\"text\":\"re\"}",
            "replyInThread": true,
            "uuid": "u_2"
        }))
        .await
        .expect("messages.reply succeeds");
    assert_eq!(replied["data"]["message_id"], json!("om_reply_1"));
    assert_eq!(replied["data"]["reply_in_thread"], json!(true));

    let listed = svc
        .handle_request(json!({
            "action": "messages.list",
            "apiOrigin": origin,
            "accessToken": "tok_1",
            "conversationId": "oc_1",
            "limit": 99
        }))
        .await
        .expect("messages.list succeeds");
    assert_eq!(listed["items"][0]["container_type"], json!("chat"));
    assert_eq!(listed["items"][0]["page_size"], json!("50"));
    assert_eq!(listed["hasMore"], json!(true));

    let threaded = svc
        .handle_request(json!({
            "action": "messages.threadList",
            "apiOrigin": origin,
            "accessToken": "tok_1",
            "threadId": "omt_1"
        }))
        .await
        .expect("messages.threadList succeeds");
    assert_eq!(threaded["items"][0]["container_type"], json!("thread"));

    let ids_75: Vec<String> = (0..75).map(|i| format!("om_{i}")).collect();
    let mget = svc
        .handle_request(json!({
            "action": "messages.mget",
            "apiOrigin": origin,
            "accessToken": "tok_1",
            "messageIds": ids_75
        }))
        .await
        .expect("messages.mget succeeds");
    assert_eq!(mget["items"].as_array().expect("items array").len(), 75);
    assert_eq!(*st.mget_batches.lock().expect("lock mget"), vec![50, 25]);

    // 3. chats.mute.batchQuery & chats.mute.set
    let chat_ids_12: Vec<String> = (0..12).map(|i| format!("oc_{i}")).collect();
    let muted_q = svc
        .handle_request(json!({
            "action": "chats.mute.batchQuery",
            "apiOrigin": origin,
            "accessToken": "tok_1",
            "chatIds": chat_ids_12
        }))
        .await
        .expect("chats.mute.batchQuery succeeds");
    assert_eq!(muted_q["muteMap"]["oc_1"], json!(true));
    assert_eq!(muted_q["muteMap"]["oc_2"], json!(false));
    assert_eq!(st.mute_batches.lock().expect("lock mute").len(), 2);

    let mute_ok = svc
        .handle_request(json!({
            "action": "chats.mute.set",
            "apiOrigin": origin,
            "accessToken": "tok_1",
            "conversationId": "oc_1",
            "muted": true
        }))
        .await
        .expect("chats.mute.set succeeds");
    assert_eq!(mute_ok["syncedToRemote"], json!(true));

    let mute_invalid = svc
        .handle_request(json!({
            "action": "chats.mute.set",
            "apiOrigin": origin,
            "accessToken": "tok_1",
            "conversationId": "oc_invalid",
            "muted": true
        }))
        .await
        .expect("chats.mute.set handles invalid_ids");
    assert_eq!(mute_invalid["syncedToRemote"], json!(false));

    // 4. chats.pin.list & chats.pin.set
    let pins = svc
        .handle_request(json!({
            "action": "chats.pin.list",
            "apiOrigin": origin,
            "accessToken": "tok_1"
        }))
        .await
        .expect("chats.pin.list succeeds");
    assert_eq!(pins["ok"], json!(true));
    assert_eq!(pins["pinnedChatIds"], json!(["oc_pin_1", "oc_pin_2"]));

    st.pin_list_forbidden
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let pins_err = svc
        .handle_request(json!({
            "action": "chats.pin.list",
            "apiOrigin": origin,
            "accessToken": "tok_1"
        }))
        .await
        .expect("chats.pin.list returns ok=false on page 0 error");
    assert_eq!(pins_err["ok"], json!(false));

    let pin_set_ok = svc
        .handle_request(json!({
            "action": "chats.pin.set",
            "apiOrigin": origin,
            "accessToken": "tok_1",
            "conversationId": "oc_1",
            "pinned": true
        }))
        .await
        .expect("chats.pin.set succeeds");
    assert_eq!(pin_set_ok["syncedToRemote"], json!(true));

    let pin_set_fail = svc
        .handle_request(json!({
            "action": "chats.pin.set",
            "apiOrigin": origin,
            "accessToken": "tok_1",
            "conversationId": "oc_fail_pin",
            "pinned": true
        }))
        .await
        .expect("chats.pin.set detects failed_shortcuts");
    assert_eq!(pin_set_fail["syncedToRemote"], json!(false));

    // 5. reactions.listBatch
    let rx_ok = svc
        .handle_request(json!({
            "action": "reactions.listBatch",
            "apiOrigin": origin,
            "accessToken": "tok_1",
            "messageIds": ["om_r1"]
        }))
        .await
        .expect("reactions.listBatch succeeds");
    assert_eq!(rx_ok["forbidden"], json!(false));
    assert_eq!(rx_ok["results"]["om_r1"][0]["reaction_id"], json!("rx_1"));

    let rx_403 = svc
        .handle_request(json!({
            "action": "reactions.listBatch",
            "apiOrigin": origin,
            "accessToken": "tok_1",
            "messageIds": ["om_r_403"]
        }))
        .await
        .expect("reactions.listBatch sets forbidden=true");
    assert_eq!(rx_403["forbidden"], json!(true));
}
