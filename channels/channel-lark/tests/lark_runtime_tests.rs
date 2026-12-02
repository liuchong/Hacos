use async_trait::async_trait;
use axum::extract::ws::{Message as WsMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{Path as AxPath, State};
use axum::response::IntoResponse;
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::Notify;
use channel_lark::{
    LarkApiClient, LarkConnectionConfig, LarkConnectionPool, LarkEchoRecorder, LarkError,
    LarkEventSink, LarkRegionOrigins, LarkWsEventEnvelope, OAuthTokenStore, PBBP2_METHOD_DATA,
    Pbbp2Frame, Pbbp2Header, StoredLarkCredentials, encode_pbbp2_frame,
};
use domain_proto::im::{
    ImChannel, ImIdentityKind, ImMentionKind, ImMentionTarget, NormalizedEvent,
    ImSendMessageInput,
};

#[derive(Default)]
struct MockLarkState {
    oauth_refresh_count: AtomicUsize,
    sent_messages: Mutex<Vec<Value>>,
    ws_acks: Mutex<Vec<Vec<u8>>>,
}

async fn mock_oauth_refresh(
    State(st): State<Arc<MockLarkState>>,
    Json(_body): Json<Value>,
) -> Json<Value> {
    let n = st.oauth_refresh_count.fetch_add(1, Ordering::SeqCst) + 1;
    Json(json!({
        "code": 0,
        "data": {
            "access_token": format!("u-access-{n}"),
            "refresh_token": format!("u-refresh-{n}"),
            "expires_in": 7200
        }
    }))
}

async fn mock_tenant_token(Json(_body): Json<Value>) -> Json<Value> {
    Json(json!({
        "code": 0,
        "tenant_access_token": "t-bot-token",
        "expire": 7200
    }))
}

async fn mock_send_msg(
    State(st): State<Arc<MockLarkState>>,
    Json(body): Json<Value>,
) -> Json<Value> {
    let mut guard = st.sent_messages.lock().expect("sent lock");
    let id = format!("om_sent_{}", guard.len() + 1);
    guard.push(body);
    Json(json!({
        "code": 0,
        "data": { "message_id": id }
    }))
}

async fn mock_members(AxPath(_chat_id): AxPath<String>) -> Json<Value> {
    Json(json!({
        "code": 0,
        "data": {
            "items": [
                { "member_id": "ou_alice", "name": "Alice", "member_type": "user" },
                { "member_id": "cli_bot_1", "name": "BotOne", "member_type": "app" }
            ]
        }
    }))
}

async fn mock_reaction_add(AxPath(_msg_id): AxPath<String>) -> Json<Value> {
    Json(json!({
        "code": 0,
        "data": { "reaction_id": "react_svc_99" }
    }))
}

async fn mock_reaction_del(AxPath((_msg_id, _rid)): AxPath<(String, String)>) -> Json<Value> {
    Json(json!({ "code": 0 }))
}

async fn mock_ws(
    ws: WebSocketUpgrade,
    State((st, app_label)): State<(Arc<MockLarkState>, String)>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_mock_ws(socket, st, app_label))
}

async fn handle_mock_ws(mut socket: WebSocket, st: Arc<MockLarkState>, app_label: String) {
    let payload = serde_json::to_vec(&LarkWsEventEnvelope {
        schema: Some("2.0".to_string()),
        header: Some(channel_lark::pool::LarkWsHeader {
            event_id: Some(format!("ev_{app_label}")),
            event_type: Some("im.message.receive_v1".to_string()),
            create_time: Some(if app_label == "user_conn" {
                "1700000100".to_string()
            } else {
                "1700000200".to_string()
            }),
            app_id: Some(app_label.clone()),
            tenant_key: None,
        }),
        event: Some(json!({
            "sender": {
                "sender_id": { "open_id": "ou_sender" },
                "sender_type": "user"
            },
            "message": {
                "message_id": format!("om_{app_label}_1"),
                "chat_id": "oc_group_1",
                "chat_type": "group",
                "content": serde_json::to_string(&json!({ "text": format!("hello {app_label}") })).expect("json"),
                "create_time": if app_label == "user_conn" { "1700000100" } else { "1700000200" }
            }
        })),
    })
    .expect("ws envelope");

    // Split payload into 2 chunks to verify ChunkAssembler!
    let mid = payload.len() / 2;
    for (seq, part) in [&payload[..mid], &payload[mid..]].iter().enumerate() {
        let frame = encode_pbbp2_frame(&Pbbp2Frame {
            seq_id: (seq + 1) as u64,
            log_id: 1,
            service: 42,
            method: PBBP2_METHOD_DATA,
            headers: vec![
                Pbbp2Header {
                    key: "type".to_string(),
                    value: "event".to_string(),
                },
                Pbbp2Header {
                    key: "message_id".to_string(),
                    value: format!("chunk_{app_label}"),
                },
                Pbbp2Header {
                    key: "sum".to_string(),
                    value: "2".to_string(),
                },
                Pbbp2Header {
                    key: "seq".to_string(),
                    value: seq.to_string(),
                },
            ],
            payload_encoding: None,
            payload_type: None,
            payload: Some(part.to_vec()),
            log_id_new: None,
        });
        if socket.send(WsMessage::Binary(frame.into())).await.is_err() {
            return;
        }
    }
    while let Some(Ok(msg)) = socket.recv().await {
        if let WsMessage::Binary(b) = msg {
            st.ws_acks.lock().expect("ack").push(b.to_vec());
            break;
        }
    }
}

struct TestRecorder {
    echoes: Mutex<Vec<(ImChannel, String, String)>>,
}

#[async_trait]
impl LarkEchoRecorder for TestRecorder {
    async fn record_echo(&self, channel: ImChannel, connection_id: &str, message_id: &str) {
        self.echoes
            .lock()
            .expect("echo")
            .push((channel, connection_id.to_string(), message_id.to_string()));
    }
}

struct TestSink {
    events: Mutex<Vec<NormalizedEvent>>,
    notify: Notify,
}

#[async_trait]
impl LarkEventSink for TestSink {
    async fn on_event(&self, event: NormalizedEvent) {
        self.events.lock().expect("ev").push(event);
        self.notify.notify_waiters();
    }
}

#[tokio::test]
async fn lark_multi_identity_concurrent_ws_oauth_single_lock_and_secret_block() {
    let state = Arc::new(MockLarkState::default());
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");

    let app = Router::new()
        .route("/open-apis/authen/v2/oauth/token", post(mock_oauth_refresh))
        .route(
            "/open-apis/auth/v3/tenant_access_token/internal",
            post(mock_tenant_token),
        )
        .route("/open-apis/im/v1/messages", post(mock_send_msg))
        .route("/open-apis/im/v1/chats/{chat_id}/members", get(mock_members))
        .route(
            "/open-apis/im/v1/messages/{msg_id}/reactions",
            post(mock_reaction_add),
        )
        .route(
            "/open-apis/im/v1/messages/{msg_id}/reactions/{rid}",
            delete(mock_reaction_del),
        )
        .route(
            "/ws/user",
            get({
                let s = Arc::clone(&state);
                move |ws| mock_ws(ws, State((Arc::clone(&s), "user_conn".to_string())))
            }),
        )
        .route(
            "/ws/bot",
            get({
                let s = Arc::clone(&state);
                move |ws| mock_ws(ws, State((Arc::clone(&s), "bot_conn".to_string())))
            }),
        )
        .with_state(Arc::clone(&state));

    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve");
    });

    let origin = format!("http://{addr}");
    let oauth_store = Arc::new(OAuthTokenStore::new(None));
    oauth_store
        .put_initial(StoredLarkCredentials {
            connection_id: "lark_user".to_string(),
            app_id: "app_user".to_string(),
            app_secret: "sec_user".to_string(),
            user_refresh_token: Some("refresh_initial".to_string()),
            user_token_expires_at: Some(0), // expired => triggers refresh
            ..Default::default()
        })
        .await
        .expect("put user");
    oauth_store
        .put_initial(StoredLarkCredentials {
            connection_id: "lark_bot".to_string(),
            app_id: "app_bot".to_string(),
            app_secret: "sec_bot".to_string(),
            ..Default::default()
        })
        .await
        .expect("put bot");

    let echo = Arc::new(TestRecorder {
        echoes: Mutex::new(Vec::new()),
    });
    let api = Arc::new(
        LarkApiClient::new(
            LarkRegionOrigins {
                api_origin: origin.clone(),
                accounts_origin: origin,
            },
            Arc::clone(&oauth_store),
            Some(echo.clone()),
        )
        .expect("api"),
    );

    // 8 concurrent OAuth token resolutions -> single-write-lock refreshes EXACTLY once!
    let mut joins = Vec::new();
    for _ in 0..8 {
        let a = Arc::clone(&api);
        joins.push(tokio::spawn(async move {
            a.resolve_bearer_token("lark_user", ImIdentityKind::User)
                .await
                .expect("tok")
        }));
    }
    for j in joins {
        assert_eq!(j.await.expect("join"), "u-access-1");
    }
    assert_eq!(state.oauth_refresh_count.load(Ordering::SeqCst), 1);

    // Outbound secret guard blocks high-risk keys before hitting HTTP.
    let blocked = api
        .send_message(
            "lark_bot",
            ImIdentityKind::Bot,
            &ImSendMessageInput {
                channel: ImChannel::Lark,
                conversation_id: "oc_group_1".to_string(),
                text: "-----BEGIN RSA PRIVATE KEY-----\nMIIEow...".to_string(),
                kind: None,
                title: None,
                code_language: None,
                mentions: vec![],
                reply_to_message_id: None,
                thread_id: None,
            },
        )
        .await
        .expect_err("must block PEM private key");
    assert!(matches!(blocked, LarkError::BlockedSecret(_)));
    assert!(state.sent_messages.lock().expect("s").is_empty());

    // Normal send formats <at> tags and registers echo_index immediately.
    let sent = api
        .send_message(
            "lark_bot",
            ImIdentityKind::Bot,
            &ImSendMessageInput {
                channel: ImChannel::Lark,
                conversation_id: "oc_group_1".to_string(),
                text: "@Alice check status".to_string(),
                kind: None,
                title: None,
                code_language: None,
                mentions: vec![ImMentionTarget {
                    kind: ImMentionKind::User,
                    user_id: Some("ou_alice".to_string()),
                    display_name: "Alice".to_string(),
                }],
                reply_to_message_id: None,
                thread_id: None,
            },
        )
        .await
        .expect("normal send");
    assert_eq!(sent.message_id, "om_sent_1");
    assert_eq!(echo.echoes.lock().expect("e").len(), 1);
    let sent_payload = state.sent_messages.lock().expect("s")[0].clone();
    assert!(sent_payload["content"]
        .as_str()
        .expect("content")
        .contains("<at user_id=\\\"ou_alice\\\">Alice</at>"));

    // Concurrent multi-identity PBBP2 WS connections keep independent cursors & principalIds.
    let sink = Arc::new(TestSink {
        events: Mutex::new(Vec::new()),
        notify: Notify::new(),
    });
    let pool = LarkConnectionPool::new(Arc::clone(&api), sink.clone());
    pool.start_connection(LarkConnectionConfig {
        connection_id: "lark_user".to_string(),
        principal_id: "ou_human_me".to_string(),
        identity_kind: ImIdentityKind::User,
        app_id: "app_user".to_string(),
        app_secret: "sec_user".to_string(),
        direct_ws_url: Some(format!("ws://{addr}/ws/user?service_id=42")),
    })
    .await
    .expect("start user");
    pool.start_connection(LarkConnectionConfig {
        connection_id: "lark_bot".to_string(),
        principal_id: "cli_bot_me".to_string(),
        identity_kind: ImIdentityKind::Bot,
        app_id: "app_bot".to_string(),
        app_secret: "sec_bot".to_string(),
        direct_ws_url: Some(format!("ws://{addr}/ws/bot?service_id=42")),
    })
    .await
    .expect("start bot");

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if sink.events.lock().expect("ev").len() >= 2 {
                break;
            }
            sink.notify.notified().await;
        }
    })
    .await
    .expect("receive both ws events");

    let user_snap = pool.snapshot("lark_user").await.expect("user snap");
    let bot_snap = pool.snapshot("lark_bot").await.expect("bot snap");
    assert_eq!(user_snap.principal_id, "ou_human_me");
    assert_eq!(bot_snap.principal_id, "cli_bot_me");
    assert_eq!(user_snap.cursor, 1700000100);
    assert_eq!(bot_snap.cursor, 1700000200);

    pool.stop_connection("lark_user").await;
    pool.stop_connection("lark_bot").await;
}
