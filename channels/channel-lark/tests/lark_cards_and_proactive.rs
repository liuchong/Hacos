use std::{
    collections::{BTreeSet, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use agent_protocol::{ChatScope, SandboxMode, SessionId, WorkspacePolicy};
use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    routing::{get, patch, post, put},
};
use channel_lark::{
    CardTarget, LarkApiClient, LarkCardClient, LarkDeliverySink, LarkReadDocxTool,
    LarkRegionOrigins, LarkWebhookConfig, LarkWebhookOutcome, LarkWebhookVerifier,
    OAuthTokenStore, StoredLarkCredentials, StreamingCardController, compute_lark_signature,
};
use domain_proto::im::ImIdentityKind;
use job_queue::ProactiveDeliverySink;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tool_runtime::{RuntimeTool, ToolContext};

#[derive(Default)]
struct MockLarkState {
    fail_card_create: bool,
    card_updates: Vec<(String, Instant)>,
    plain_texts: Vec<String>,
    closed_cards: Vec<String>,
}

async fn start_mock_lark() -> (String, Arc<Mutex<MockLarkState>>, tokio::task::JoinHandle<()>) {
    let state = Arc::new(Mutex::new(MockLarkState::default()));
    let app = Router::new()
        .route(
            "/open-apis/auth/v3/tenant_access_token/internal",
            post(|| async {
                Json(json!({ "code": 0, "tenant_access_token": "tenant-tok-1", "expire": 7200 }))
            }),
        )
        .route(
            "/open-apis/cardkit/v1/cards",
            post(|State(st): State<Arc<Mutex<MockLarkState>>>| async move {
                if st.lock().unwrap_or_else(|e| e.into_inner()).fail_card_create {
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(json!({ "code": 999, "msg": "cardkit unavailable" })),
                    );
                }
                (
                    StatusCode::OK,
                    Json(json!({ "code": 0, "data": { "card_id": "card_mock_1" } })),
                )
            }),
        )
        .route(
            "/open-apis/cardkit/v1/cards/{card_id}/elements/{element_id}/content",
            put(
                |State(st): State<Arc<Mutex<MockLarkState>>>,
                 Json(body): Json<Value>| async move {
                    let content = body
                        .get("content")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    st.lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .card_updates
                        .push((content, Instant::now()));
                    Json(json!({ "code": 0 }))
                },
            ),
        )
        .route(
            "/open-apis/cardkit/v1/cards/{card_id}/settings",
            patch(
                |State(st): State<Arc<Mutex<MockLarkState>>>,
                 Path(card_id): Path<String>| async move {
                    st.lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .closed_cards
                        .push(card_id);
                    Json(json!({ "code": 0 }))
                },
            ),
        )
        .route(
            "/open-apis/im/v1/messages",
            post(
                |State(st): State<Arc<Mutex<MockLarkState>>>,
                 Json(body): Json<Value>| async move {
                    let msg_type = body.get("msg_type").and_then(Value::as_str).unwrap_or("");
                    if msg_type == "text" {
                        let content = body.get("content").and_then(Value::as_str).unwrap_or("");
                        st.lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .plain_texts
                            .push(content.to_string());
                    }
                    Json(json!({ "code": 0, "data": { "message_id": "om_sent_1" } }))
                },
            ),
        )
        .route(
            "/open-apis/docx/v1/documents/{token}",
            get(|Path(token): Path<String>| async move {
                Json(json!({
                    "code": 0,
                    "data": { "document": { "document_id": token, "title": "Design Note" } }
                }))
            }),
        )
        .route(
            "/open-apis/docx/v1/documents/{token}/blocks",
            get(|Path(token): Path<String>| async move {
                Json(json!({
                    "code": 0,
                    "data": {
                        "has_more": false,
                        "items": [
                            { "block_id": token, "block_type": 1, "parent_id": "", "children": ["b2"], "page": { "elements": [{ "text_run": { "content": "Design Note" } }] } },
                            { "block_id": "b2", "block_type": 2, "parent_id": token, "children": [], "text": { "elements": [{ "text_run": { "content": "Docx body ok" } }] } }
                        ]
                    }
                }))
            }),
        )
        .with_state(Arc::clone(&state));

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), state, handle)
}

#[tokio::test]
async fn streaming_cards_throttle_fallback_docx_webhook_scope_and_proactive_sink()
-> Result<(), Box<dyn std::error::Error>> {
    let temp = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR"))?;
    let (origin, state, server) = start_mock_lark().await;

    let oauth = Arc::new(OAuthTokenStore::new(Some(temp.path().to_path_buf())));
    oauth
        .put_initial(StoredLarkCredentials {
            connection_id: "conn-1".into(),
            app_id: "cli_test".into(),
            app_secret: "secret_test".into(),
            ..Default::default()
        })
        .await?;

    let client = Arc::new(LarkApiClient::new(
        LarkRegionOrigins {
            api_origin: origin.clone(),
            accounts_origin: origin.clone(),
        },
        Arc::clone(&oauth),
        None,
    )?);

    // 1. StreamingCardController enforces >=200ms throttling and closes streaming cleanly.
    let card_client = LarkCardClient::new(origin.clone(), Arc::clone(&client), "conn-1", ImIdentityKind::Bot)?;
    let mut ctrl = StreamingCardController::new(
        card_client.clone(),
        CardTarget::Chat {
            chat_id: "oc_chat_1".into(),
        },
        "Stream Reply",
        Duration::from_millis(200),
    );
    ctrl.start("Init ").await?;
    assert!(!ctrl.push_delta("a").await?); // throttled (<200ms since start)
    assert!(!ctrl.push_delta("b").await?); // throttled
    tokio::time::sleep(Duration::from_millis(215)).await;
    assert!(ctrl.push_delta("c").await?); // flushed >=200ms after start
    let receipt = ctrl.finish(Some("Done")).await?;
    assert!(!receipt.used_fallback_text);
    assert!(receipt.update_count >= 1);

    // 2. Fallback to plain text when CardKit fails.
    state.lock().unwrap_or_else(|e| e.into_inner()).fail_card_create = true;
    let mut fallback = StreamingCardController::new(
        card_client.clone(),
        CardTarget::Chat {
            chat_id: "oc_chat_1".into(),
        },
        "Stream Fallback",
        Duration::from_millis(200),
    );
    fallback.start("Hello ").await?;
    let _ = fallback.push_delta("Fallback!").await?;
    let fb_receipt = fallback.finish(None).await?;
    assert!(fb_receipt.used_fallback_text);
    assert!(
        state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .plain_texts
            .iter()
            .any(|msg| msg.contains("Hello Fallback!"))
    );

    // 3. ProactiveDeliverySink routes scheduled message cleanly.
    state.lock().unwrap_or_else(|e| e.into_inner()).fail_card_create = false;
    let sink = LarkDeliverySink::new(card_client);
    let delivered = sink
        .deliver(
            "lark",
            "oc_chat_1",
            json!({ "title": "Digest", "text": "Daily summary", "prefer_card": true }),
            "sched-key-1",
        )
        .await?;
    assert_eq!(delivered["delivered"], json!(true));
    assert_eq!(delivered["mode"], json!("card"));

    // 4. ReadOnly Docx RuntimeTool works end-to-end.
    let docx_tool = LarkReadDocxTool::new(Arc::clone(&client), &origin, "conn-1", ImIdentityKind::Bot)?;
    let tool_ctx = ToolContext {
        session: SessionId("s1".into()),
        chat: ChatScope::P2P {
            owner: "ou_1".into(),
            chat_id: "oc_p2p".into(),
        },
        workspace: WorkspacePolicy {
            root: temp.path().to_path_buf(),
            sandbox: SandboxMode::ReadOnly,
            network_hosts: BTreeSet::new(),
        },
        allowed_tools: Arc::new(BTreeSet::from(["lark_read_docx".into()])),
    };
    let doc_out = docx_tool
        .invoke(&tool_ctx, json!({ "doc_type": "docx", "token": "doxcnTest12" }))
        .await?;
    assert!(doc_out.value["markdown"].as_str().unwrap_or("").contains("Docx body ok"));

    // 5. WebhookVerifier verifies signature and stamps immutable ChatScope.
    let verifier = LarkWebhookVerifier::new(LarkWebhookConfig {
        verification_token: Some("vtok-1".into()),
        encrypt_key: Some("enc-key-1".into()),
        privacy_groups: BTreeSet::from(["oc_priv".into()]),
    });
    let now_secs = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
    let event_body = serde_json::to_vec(&json!({
        "header": { "event_id": "ev1", "event_type": "im.message.receive_v1", "token": "vtok-1" },
        "event": {
            "sender": { "sender_type": "user", "sender_id": { "open_id": "ou_alice" } },
            "message": { "message_id": "om_1", "chat_id": "oc_priv", "chat_type": "group", "content": "{\"text\":\"hi\"}" }
        }
    }))?;
    let sig = compute_lark_signature(&now_secs.to_string(), "n1", "enc-key-1", &event_body);
    let headers = vec![
        ("X-Lark-Request-Timestamp".into(), now_secs.to_string()),
        ("X-Lark-Request-Nonce".into(), "n1".into()),
        ("X-Lark-Signature".into(), sig),
    ];
    let outcome = verifier.verify_and_classify(&headers, &event_body, now_secs)?;
    match outcome {
        LarkWebhookOutcome::InboundMessage(msg) => {
            assert!(msg.is_human);
            assert_eq!(msg.scope, ChatScope::PrivacyGroup { chat_id: "oc_priv".into() });
        }
        other => panic!("unexpected outcome: {other:?}"),
    }

    // Wrong signature rejected.
    let bad_headers = vec![
        ("X-Lark-Request-Timestamp".into(), now_secs.to_string()),
        ("X-Lark-Request-Nonce".into(), "n1".into()),
        ("X-Lark-Signature".into(), "0".repeat(64)),
    ];
    assert!(verifier.verify_and_classify(&bad_headers, &event_body, now_secs).is_err());

    let _unused: VecDeque<()> = VecDeque::new();
    server.abort();
    Ok(())
}
