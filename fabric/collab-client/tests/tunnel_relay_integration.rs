use axum::extract::ws::{Message as WsMessage, WebSocketUpgrade};
use axum::extract::State;
use axum::http::header::CONTENT_TYPE;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};
use tokio::time::{Duration, Instant};
use collab_client::{
    LocalTargetImBridge, TunnelConnectOptions, TunnelHubConfig, TunnelImDispatch, connect_direct,
    encode_binary_http_chunk, ensure_hub_health, public_route_url,
};

type HeaderList = Vec<(String, String)>;
type HeadEntry = (u16, HeaderList);

#[derive(Default)]
struct MockRelayState {
    relay_tx: Mutex<Option<mpsc::UnboundedSender<WsMessage>>>,
    heads: Mutex<HashMap<String, HeadEntry>>,
    chunks: Mutex<HashMap<String, Vec<u8>>>,
    done_streams: Mutex<HashMap<String, bool>>,
    im_results: Mutex<Vec<Value>>,
    ws_echoes: Mutex<Vec<String>>,
    pong_ts: Mutex<Option<i64>>,
}

async fn wait_for_cond<F: FnMut() -> bool>(label: &str, dur: Duration, mut pred: F) {
    let deadline = Instant::now() + dur;
    while Instant::now() < deadline {
        if pred() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for {label}");
}

async fn local_target_http_echo(uri: axum::http::Uri) -> impl IntoResponse {
    let full = uri
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| "/".to_string());
    (
        [(CONTENT_TYPE, "application/json")],
        json!({ "ok": true, "path": full }).to_string(),
    )
}

async fn local_target_ws(ws: WebSocketUpgrade) -> impl IntoResponse {
    ws.on_upgrade(|mut sock| async move {
        while let Some(Ok(msg)) = sock.next().await {
            match msg {
                WsMessage::Text(txt) => {
                    let reply = format!("echo:{txt}");
                    if sock.send(WsMessage::Text(reply.into())).await.is_err() {
                        break;
                    }
                }
                WsMessage::Close(_) => break,
                _ => {}
            }
        }
    })
}

async fn relay_ws(ws: WebSocketUpgrade, State(state): State<Arc<MockRelayState>>) -> Response {
    ws.on_upgrade(move |socket| async move {
        let (mut write, mut read) = socket.split();
        let (tx, mut rx) = mpsc::unbounded_channel::<WsMessage>();
        *state.relay_tx.lock().expect("relay tx") = Some(tx);

        let writer = tokio::spawn(async move {
            while let Some(m) = rx.recv().await {
                if write.send(m).await.is_err() {
                    break;
                }
            }
        });

        while let Some(Ok(msg)) = read.next().await {
            match msg {
                WsMessage::Text(txt) => {
                    let Ok(val) = serde_json::from_str::<Value>(txt.as_str()) else {
                        continue;
                    };
                    match val.get("type").and_then(Value::as_str) {
                        Some("register") => {
                            let route = val
                                .get("route_id")
                                .and_then(Value::as_str)
                                .unwrap_or("rt_test");
                            if let Some(tx) = state.relay_tx.lock().expect("relay tx").as_ref() {
                                let _ = tx.send(WsMessage::Text(
                                    json!({
                                        "type": "registered",
                                        "route_id": route,
                                        "public_url": format!("https://hub.example/t/{route}")
                                    })
                                    .to_string()
                                    .into(),
                                ));
                            }
                        }
                        Some("pong") => {
                            *state.pong_ts.lock().expect("pong mutex") =
                                val.get("ts").and_then(Value::as_i64);
                        }
                        Some("http_res_head") => {
                            let sid = val
                                .get("stream_id")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string();
                            let status = val.get("status").and_then(Value::as_u64).unwrap_or(500) as u16;
                            let headers = val
                                .get("headers")
                                .and_then(Value::as_array)
                                .map(|arr| {
                                    arr.iter()
                                        .filter_map(|item| {
                                            let pair = item.as_array()?;
                                            Some((
                                                pair.first()?.as_str()?.to_string(),
                                                pair.get(1)?.as_str()?.to_string(),
                                            ))
                                        })
                                        .collect()
                                })
                                .unwrap_or_default();
                            state.heads.lock().expect("heads").insert(sid, (status, headers));
                        }
                        Some("ws_data") => {
                            if let Some(b64) = val.get("payload_b64").and_then(Value::as_str) {
                                state.ws_echoes.lock().expect("ws_echoes").push(b64.to_string());
                            }
                        }
                        Some("im_result") => {
                            state.im_results.lock().expect("im_results").push(val);
                        }
                        _ => {}
                    }
                }
                WsMessage::Binary(bin) => {
                    if bin.len() >= 4 && bin[0] == 0x01 {
                        let id_len = ((bin[1] as usize) << 8) | (bin[2] as usize);
                        if bin.len() >= 4 + id_len {
                            let sid = String::from_utf8_lossy(&bin[3..3 + id_len]).into_owned();
                            let done = bin[3 + id_len] == 0x01;
                            let payload = &bin[4 + id_len..];
                            state
                                .chunks
                                .lock()
                                .expect("chunks")
                                .entry(sid.clone())
                                .or_default()
                                .extend_from_slice(payload);
                            if done {
                                state.done_streams.lock().expect("done").insert(sid, true);
                            }
                        }
                    }
                }
                WsMessage::Close(_) => break,
                _ => {}
            }
        }
        writer.abort();
    })
}

#[test]
fn encodes_binary_0x01_chunk_frame_compatibly() {
    let frame = encode_binary_http_chunk("s1", b"abc", false);
    assert_eq!(&frame[..6], &[0x01, 0x00, 0x02, b's', b'1', 0x00]);
    assert_eq!(&frame[6..], b"abc");

    let done_frame = encode_binary_http_chunk("s1", b"", true);
    assert_eq!(done_frame, vec![0x01, 0x00, 0x02, b's', b'1', 0x01]);
}

#[tokio::test]
async fn tunnel_relay_proxies_http_ws_im_and_health_check() {
    let target_app = Router::new()
        .route("/api/echo", get(local_target_http_echo))
        .route("/ws/chat", get(local_target_ws))
        .route(
            "/api/session/{sid}/permission/{rid}/reply",
            post(|Json(body): Json<Value>| async move { Json(json!({ "ok": true, "body": body })) }),
        );
    let target_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind target");
    let target_addr = target_listener.local_addr().expect("target addr");
    let target_srv = tokio::spawn(async move {
        let _ = axum::serve(target_listener, target_app).await;
    });

    let relay_state = Arc::new(MockRelayState::default());
    let relay_app = Router::new()
        .route("/tunnel/node/ws", get(relay_ws))
        .route("/health/ping", post(|| async { Json(json!({ "ok": true })) }))
        .with_state(Arc::clone(&relay_state));
    let relay_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind relay");
    let relay_addr = relay_listener.local_addr().expect("relay addr");
    let relay_srv = tokio::spawn(async move {
        let _ = axum::serve(relay_listener, relay_app).await;
    });

    let hub_url = format!("http://{relay_addr}");
    assert_eq!(
        public_route_url(&hub_url, "rt_1"),
        format!("{hub_url}/t/rt_1")
    );
    let host = ensure_hub_health(&TunnelHubConfig {
        hub_url: hub_url.clone(),
        token: "tok".to_string(),
        route_id: Some("rt_1".to_string()),
    })
    .await
    .expect("hub health");
    assert_eq!(host, "127.0.0.1");

    let seen_url = Arc::new(Mutex::new(None::<String>));
    let seen_url_cb = Arc::clone(&seen_url);
    let im_bridge = Arc::new(LocalTargetImBridge::with_http_target(
        &format!("http://{target_addr}"),
        Some("hacos:secret"),
    ));

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let tunnel_task = tokio::spawn(connect_direct(
        TunnelConnectOptions {
            hub_url,
            token: "tok_relay".to_string(),
            route: "rt_test".to_string(),
            target: format!("http://{target_addr}"),
            node_name: Some("UnitTestNode".to_string()),
            device_id: Some("dev_1".to_string()),
            capabilities: vec!["harness".to_string()],
            on_url: Some(Arc::new(move |u| {
                if let Some(v) = u {
                    *seen_url_cb.lock().expect("url mutex") = Some(v);
                }
            })),
            im_handler: Some(im_bridge.clone()),
        },
        shutdown_rx,
    ));

    wait_for_cond("tunnel register", Duration::from_secs(3), || {
        seen_url.lock().expect("url mutex").is_some()
            && relay_state.relay_tx.lock().expect("relay tx").is_some()
    })
    .await;

    assert_eq!(
        seen_url.lock().expect("url mutex").as_deref(),
        Some("https://hub.example/t/rt_test")
    );

    let tx = relay_state
        .relay_tx
        .lock()
        .expect("relay tx")
        .clone()
        .expect("relay sender");

    // Ping/Pong
    tx.send(WsMessage::Text(json!({ "type": "ping", "ts": 12345 }).to_string().into()))
        .expect("send ping");
    wait_for_cond("pong", Duration::from_secs(2), || {
        *relay_state.pong_ts.lock().expect("pong") == Some(12345)
    })
    .await;

    // HTTP proxy + 0x01 binary chunking
    tx.send(WsMessage::Text(
        json!({
            "type": "http_req",
            "stream_id": "s_http",
            "method": "GET",
            "path": "/api/echo?x=1",
            "headers": [["accept-encoding", "gzip, br"]]
        })
        .to_string()
        .into(),
    ))
    .expect("send http_req");
    wait_for_cond("http response", Duration::from_secs(2), || {
        relay_state
            .done_streams
            .lock()
            .expect("done")
            .get("s_http")
            .copied()
            == Some(true)
    })
    .await;
    let raw_bytes = relay_state
        .chunks
        .lock()
        .expect("chunks")
        .get("s_http")
        .cloned()
        .expect("http body bytes");
    let json_body: Value = serde_json::from_slice(&raw_bytes).expect("parse echo json");
    assert_eq!(json_body.get("ok").and_then(Value::as_bool), Some(true));
    assert_eq!(
        json_body.get("path").and_then(Value::as_str),
        Some("/api/echo?x=1")
    );

    // WebSocket open + data echo
    tx.send(WsMessage::Text(
        json!({ "type": "ws_open", "stream_id": "s_ws", "path": "/ws/chat" })
            .to_string()
            .into(),
    ))
    .expect("send ws_open");
    tokio::time::sleep(Duration::from_millis(80)).await;
    tx.send(WsMessage::Text(
        json!({
            "type": "ws_data",
            "stream_id": "s_ws",
            "is_binary": false,
            "payload_b64": "aGVsbG8="
        })
        .to_string()
        .into(),
    ))
    .expect("send ws_data");
    wait_for_cond("ws echo", Duration::from_secs(2), || {
        !relay_state.ws_echoes.lock().expect("ws_echoes").is_empty()
    })
    .await;

    // IM dispatch + duplicate idempotency
    tx.send(WsMessage::Text(
        json!({
            "type": "im_dispatch",
            "dispatch_id": "disp_1",
            "channel": "lark",
            "conversation_id": "conv_1",
            "sender_id": "u_1",
            "text": "/im-action approve per_99",
            "session_id": "ses_1",
            "action_kind": "approve"
        })
        .to_string()
        .into(),
    ))
    .expect("send im_dispatch");
    wait_for_cond("im_result", Duration::from_secs(2), || {
        !relay_state.im_results.lock().expect("im_results").is_empty()
    })
    .await;
    let im_res = relay_state.im_results.lock().expect("im_results")[0].clone();
    assert_eq!(im_res.get("ok").and_then(Value::as_bool), Some(true));
    assert!(
        im_res
            .get("summary")
            .and_then(Value::as_str)
            .unwrap_or("")
            .contains("per_99")
    );

    // Direct bridge idempotency check
    let dup = im_bridge
        .handle(TunnelImDispatch {
            dispatch_id: "disp_dup".to_string(),
            channel: "lark".to_string(),
            conversation_id: "c".to_string(),
            sender_id: "u".to_string(),
            text: "/stop".to_string(),
            session_id: None,
            action_kind: None,
            metadata: None,
        })
        .await;
    assert!(!dup.ok);

    let _ = shutdown_tx.send(true);
    let _ = tunnel_task.await;
    relay_srv.abort();
    target_srv.abort();
}
