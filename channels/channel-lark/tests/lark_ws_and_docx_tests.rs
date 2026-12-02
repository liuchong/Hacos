use axum::extract::ws::{Message as WsMessage, WebSocket, WebSocketUpgrade};
use axum::extract::State;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::Notify;
use channel_lark::{
    LarkWsBridgeService, PBBP2_METHOD_DATA, Pbbp2Frame, Pbbp2Header, convert_docx_blocks_to_markdown,
    decode_pbbp2_frame, encode_pbbp2_frame, extract_feishu_doc_links,
};

struct MockWsDocState {
    acks: Mutex<Vec<Vec<u8>>>,
    ws_base: Mutex<String>,
    notify: Notify,
}

impl Default for MockWsDocState {
    fn default() -> Self {
        Self {
            acks: Mutex::new(Vec::new()),
            ws_base: Mutex::new(String::new()),
            notify: Notify::new(),
        }
    }
}

async fn ws_endpoint(State(st): State<Arc<MockWsDocState>>) -> Json<Value> {
    let base = st.ws_base.lock().expect("lock").clone();
    Json(json!({
        "code": 0,
        "data": {
            "URL": format!("{base}/ws/v2?service_id=9"),
            "ClientConfig": { "PingInterval": 120, "ReconnectInterval": 2 }
        }
    }))
}

async fn ws_upgrade(
    ws: WebSocketUpgrade,
    State(st): State<Arc<MockWsDocState>>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| serve_ws(socket, st))
}

async fn serve_ws(mut socket: WebSocket, st: Arc<MockWsDocState>) {
    let payload = serde_json::to_vec(&json!({
        "schema": "2.0",
        "header": { "event_id": "ev_rust_ws_1", "event_type": "im.message.receive_v1" },
        "event": { "message": { "message_id": "om_ws_1", "chat_id": "oc_1" } }
    }))
    .expect("json");
    let frame = encode_pbbp2_frame(&Pbbp2Frame {
        seq_id: 77,
        log_id: 88,
        service: 9,
        method: PBBP2_METHOD_DATA,
        headers: vec![
            Pbbp2Header {
                key: "type".to_string(),
                value: "event".to_string(),
            },
            Pbbp2Header {
                key: "message_id".to_string(),
                value: "ev_rust_ws_1".to_string(),
            },
        ],
        payload_encoding: None,
        payload_type: None,
        payload: Some(payload),
        log_id_new: Some("log_ws_1".to_string()),
    });
    if socket.send(WsMessage::Binary(frame.into())).await.is_ok()
        && let Some(Ok(WsMessage::Binary(ack_bytes))) = socket.recv().await
    {
        st.acks.lock().expect("lock").push(ack_bytes.to_vec());
        st.notify.notify_one();
    }
    let _ = tokio::time::timeout(Duration::from_secs(2), socket.recv()).await;
}

async fn docx_doc_meta() -> Json<Value> {
    Json(json!({
        "code": 0,
        "data": { "document": { "title": "Rust Cutover Spec", "revision_id": 3 } }
    }))
}

async fn docx_doc_blocks() -> Json<Value> {
    Json(json!({
        "code": 0,
        "data": {
            "has_more": false,
            "items": [
                { "block_id": "root", "block_type": 1 },
                { "block_id": "h1", "block_type": 3, "heading1": { "elements": [{ "text_run": { "content": "Architecture" } }] } },
                { "block_id": "p1", "block_type": 2, "text": { "elements": [{ "text_run": { "content": "Rust runtime", "text_element_style": { "bold": true } } }] } },
                { "block_id": "c1", "block_type": 14, "code": { "style": { "language": "rust" }, "elements": [{ "text_run": { "content": "fn main() {}" } }] } }
            ]
        }
    }))
}

async fn docx_doc_raw() -> Json<Value> {
    Json(json!({ "code": 0, "data": { "content": "Architecture\nRust runtime" } }))
}

#[tokio::test]
async fn lark_ws_bridge_and_feishu_docx_roundtrip() {
    let st = Arc::new(MockWsDocState::default());
    let app = Router::new()
        .route("/callback/ws/endpoint", post(ws_endpoint))
        .route("/ws/v2", get(ws_upgrade))
        .route("/open-apis/docx/v1/documents/{token}", get(docx_doc_meta))
        .route(
            "/open-apis/docx/v1/documents/{token}/blocks",
            get(docx_doc_blocks),
        )
        .route(
            "/open-apis/docx/v1/documents/{token}/raw_content",
            get(docx_doc_raw),
        )
        .with_state(Arc::clone(&st));

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    *st.ws_base.lock().expect("lock") = format!("ws://{addr}");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let origin = format!("http://{addr}");

    let svc = Arc::new(LarkWsBridgeService::new());
    let mut rx = svc.subscribe();

    let started = svc
        .handle_request(json!({
            "action": "ws.start",
            "key": "lark:cli_test",
            "appId": "cli_test",
            "appSecret": "sec_test",
            "apiOrigin": origin,
        }))
        .await
        .expect("ws.start");
    assert_eq!(started["ok"], json!(true));

    tokio::time::timeout(Duration::from_secs(3), st.notify.notified())
        .await
        .expect("ws ack timeout");

    {
        let acks = st.acks.lock().expect("lock");
        assert_eq!(acks.len(), 1);
        let ack_frame = decode_pbbp2_frame(&acks[0]).expect("decode ack");
        assert_eq!(ack_frame.seq_id, 77);
        assert_eq!(ack_frame.payload.as_deref(), Some(&b"{\"code\":200}"[..]));
    }

    let mut saw_connected = false;
    let mut saw_event = false;
    for _ in 0..8 {
        if let Ok(Ok(ev)) = tokio::time::timeout(Duration::from_secs(2), rx.recv()).await {
            if ev["kind"] == "state" && ev["state"] == "connected" {
                saw_connected = true;
            }
            if ev["kind"] == "event"
                && ev["envelope"]["event"]["message"]["message_id"] == "om_ws_1"
            {
                saw_event = true;
                break;
            }
        }
    }
    assert!(saw_connected);
    assert!(saw_event);

    let doc = svc
        .handle_request(json!({
            "action": "doc.read",
            "apiOrigin": origin,
            "accessToken": "tok_test",
            "url": "https://tenant.feishu.cn/docx/DocxToken12345"
        }))
        .await
        .expect("doc.read");
    assert_eq!(doc["title"], json!("Rust Cutover Spec"));
    assert_eq!(doc["blockCount"], json!(4));
    assert!(
        doc["markdown"]
            .as_str()
            .unwrap_or("")
            .contains("# Architecture")
    );
    assert!(
        doc["markdown"]
            .as_str()
            .unwrap_or("")
            .contains("**Rust runtime**")
    );

    let links = extract_feishu_doc_links(&[
        "See https://company.feishu.cn/wiki/WikiToken999?from=im.".to_string(),
    ]);
    assert_eq!(links.len(), 1);
    assert_eq!(links[0].doc_type, "wiki");
    assert_eq!(links[0].token, "WikiToken999");

    let direct_md = convert_docx_blocks_to_markdown(&[]);
    assert_eq!(direct_md, "");

    svc.shutdown().await;
}
