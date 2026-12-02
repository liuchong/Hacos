#![forbid(unsafe_code)]
#![deny(clippy::unwrap_used, clippy::todo, clippy::dbg_macro)]

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use hacos_server::{HubState, build_router};
use wire_protocol::types::{TunnelFrame, redact_tunnel_headers};
use state_store::CollabStore;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::net::SocketAddr;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::{connect_async, tungstenite::Message};

fn encode_binary_http_chunk(stream_id: &str, payload: &[u8], done: bool) -> Vec<u8> {
    let id_bytes = stream_id.as_bytes();
    let mut out = Vec::with_capacity(4 + id_bytes.len() + payload.len());
    out.push(0x01);
    out.extend_from_slice(&(id_bytes.len() as u16).to_be_bytes());
    out.extend_from_slice(id_bytes);
    out.push(if done { 0x01 } else { 0x00 });
    out.extend_from_slice(payload);
    out
}

async fn spawn_hub() -> (SocketAddr, String, tokio::task::JoinHandle<()>) {
    let store = CollabStore::open_in_memory().expect("open store");
    store
        .seed_defaults(Some("hub-test-admin-token"))
        .expect("seed defaults");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind hub");
    let addr = listener.local_addr().expect("hub addr");
    let state = HubState::new(store, Some(format!("http://{addr}")));
    let app = build_router(state);
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (addr, "hub-test-admin-token".to_owned(), handle)
}

async fn http_raw(
    addr: SocketAddr,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: Option<&str>,
) -> (u16, String, String) {
    let mut stream = TcpStream::connect(addr).await.expect("connect hub");
    let payload = body.unwrap_or("");
    let auth_hdr = token
        .map(|t| format!("Authorization: Bearer {t}\r\n"))
        .unwrap_or_default();
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n{auth_hdr}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{payload}",
        payload.len()
    );
    stream
        .write_all(req.as_bytes())
        .await
        .expect("write request");
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.expect("read response");
    let raw = String::from_utf8_lossy(&buf).into_owned();
    let (head, raw_body) = raw.split_once("\r\n\r\n").unwrap_or((&raw, ""));
    let status = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    let is_chunked = head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked");
    let resp_body = if is_chunked {
        decode_chunked_body(raw_body)
    } else {
        raw_body.to_owned()
    };
    (status, head.to_owned(), resp_body)
}

async fn http_raw_with_headers(
    addr: SocketAddr,
    method: &str,
    path: &str,
    extra_headers: &[(&str, &str)],
) -> (u16, String, String) {
    let mut stream = TcpStream::connect(addr).await.expect("connect hub");
    let mut header_block = String::new();
    for (k, v) in extra_headers {
        header_block.push_str(&format!("{k}: {v}\r\n"));
    }
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n{header_block}\r\n"
    );
    stream
        .write_all(req.as_bytes())
        .await
        .expect("write request");
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.expect("read response");
    let raw = String::from_utf8_lossy(&buf).into_owned();
    let (head, raw_body) = raw.split_once("\r\n\r\n").unwrap_or((&raw, ""));
    let status = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    let is_chunked = head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked");
    let resp_body = if is_chunked {
        decode_chunked_body(raw_body)
    } else {
        raw_body.to_owned()
    };
    (status, head.to_owned(), resp_body)
}

fn decode_chunked_body(mut raw: &str) -> String {
    let mut out = String::new();
    while let Some((size_line, rest)) = raw.split_once("\r\n") {
        let hex_part = size_line.split(';').next().unwrap_or("").trim();
        let Ok(len) = usize::from_str_radix(hex_part, 16) else {
            break;
        };
        if len == 0 {
            break;
        }
        if rest.len() < len {
            out.push_str(rest);
            break;
        }
        out.push_str(&rest[..len]);
        raw = rest[len..].strip_prefix("\r\n").unwrap_or(&rest[len..]);
    }
    out
}

#[tokio::test]
async fn tunnel_proxy_sse_ws_pairing_push_and_im_bridge_e2e() {
    let (addr, token, hub_task) = spawn_hub().await;

    // 1. Verify header redaction guard
    let scrubbed = redact_tunnel_headers(&[
        ("Authorization".to_owned(), "Bearer secret-123".to_owned()),
        ("X-Custom".to_owned(), "ok".to_owned()),
    ]);
    assert_eq!(scrubbed[0].1, "[REDACTED]");
    assert_eq!(scrubbed[1].1, "ok");

    // 2. Connect simulated desktop node over /tunnel/node/ws
    let ws_url = format!("ws://{addr}/tunnel/node/ws?token={token}");
    let (ws_stream, _) = connect_async(&ws_url).await.expect("connect node ws");
    let (mut node_tx, mut node_rx) = ws_stream.split();

    let reg = TunnelFrame::Register {
        route_id: "rt_e2e_node".to_owned(),
        node_name: Some("Mac Studio Dev".to_owned()),
        device_id: Some("mac_01".to_owned()),
        capabilities: vec!["harness".to_owned(), "push".to_owned()],
    };
    node_tx
        .send(Message::Text(
            serde_json::to_string(&reg).expect("encode").into(),
        ))
        .await
        .expect("send register");

    let reg_ack_raw = node_rx
        .next()
        .await
        .expect("ack msg")
        .expect("ack ok")
        .into_text()
        .expect("ack text");
    let reg_ack: TunnelFrame = serde_json::from_str(&reg_ack_raw).expect("parse ack");
    assert!(matches!(
        reg_ack,
        TunnelFrame::Registered { ref route_id, ref public_url }
            if route_id == "rt_e2e_node" && public_url.ends_with("/t/rt_e2e_node")
    ));

    // Spawn node frame handler responding to HTTP, SSE, WS, and IM dispatches
    let node_task = tokio::spawn(async move {
        while let Some(Ok(msg)) = node_rx.next().await {
            let Message::Text(txt) = msg else {
                continue;
            };
            let Ok(frame) = serde_json::from_str::<TunnelFrame>(&txt) else {
                continue;
            };
            match frame {
                TunnelFrame::HttpReq {
                    stream_id,
                    method,
                    path,
                    headers,
                    body_b64,
                } => {
                    if method == "OPTIONS" {
                        let req_origin = headers
                            .iter()
                            .find(|(k, _)| k.eq_ignore_ascii_case("origin"))
                            .map(|(_, v)| v.as_str())
                            .filter(|o| domain_proto::is_allowed_cors_origin(o, &[]));
                        let mut opt_headers = vec![
                            (
                                "access-control-allow-headers".to_owned(),
                                "authorization,content-type".to_owned(),
                            ),
                            (
                                "access-control-allow-methods".to_owned(),
                                "GET, HEAD, PUT, PATCH, POST, DELETE".to_owned(),
                            ),
                        ];
                        if let Some(origin) = req_origin {
                            opt_headers
                                .push(("access-control-allow-origin".to_owned(), origin.to_owned()));
                        }
                        let head = TunnelFrame::HttpResHead {
                            stream_id: stream_id.clone(),
                            status: 204,
                            headers: opt_headers,
                        };
                        let chunk = TunnelFrame::HttpResChunk {
                            stream_id,
                            chunk_b64: String::new(),
                            done: true,
                        };
                        let _ = node_tx
                            .send(Message::Text(
                                serde_json::to_string(&head).expect("json").into(),
                            ))
                            .await;
                        let _ = node_tx
                            .send(Message::Text(
                                serde_json::to_string(&chunk).expect("json").into(),
                            ))
                            .await;
                    } else if path.starts_with("/api/binary") {
                        let head = TunnelFrame::HttpResHead {
                            stream_id: stream_id.clone(),
                            status: 200,
                            headers: vec![(
                                "content-type".to_owned(),
                                "application/octet-stream".to_owned(),
                            )],
                        };
                        let _ = node_tx
                            .send(Message::Text(
                                serde_json::to_string(&head).expect("json").into(),
                            ))
                            .await;
                        let part1 = encode_binary_http_chunk(&stream_id, b"bin-part-1:", false);
                        let part2 = encode_binary_http_chunk(&stream_id, b"bin-part-2", true);
                        let _ = node_tx.send(Message::Binary(part1.into())).await;
                        let _ = node_tx.send(Message::Binary(part2.into())).await;
                    } else if path.starts_with("/api/events") {
                        let head = TunnelFrame::HttpResHead {
                            stream_id: stream_id.clone(),
                            status: 200,
                            headers: vec![(
                                "content-type".to_owned(),
                                "text/event-stream".to_owned(),
                            )],
                        };
                        let _ = node_tx
                            .send(Message::Text(
                                serde_json::to_string(&head).expect("json").into(),
                            ))
                            .await;
                        for idx in 1..=2 {
                            let chunk = TunnelFrame::HttpResChunk {
                                stream_id: stream_id.clone(),
                                chunk_b64: STANDARD.encode(format!("data: step-{idx}\n\n")),
                                done: idx == 2,
                            };
                            let _ = node_tx
                                .send(Message::Text(
                                    serde_json::to_string(&chunk).expect("json").into(),
                                ))
                                .await;
                        }
                    } else {
                        let req_text = body_b64
                            .and_then(|b| STANDARD.decode(b).ok())
                            .map(|v| String::from_utf8_lossy(&v).into_owned())
                            .unwrap_or_default();
                        let resp_json = json!({
                            "proxied": true,
                            "method": method,
                            "path": path,
                            "echo": req_text,
                        })
                        .to_string();
                        let mut resp_headers =
                            vec![("content-type".to_owned(), "application/json".to_owned())];
                        if let Some(origin) = headers
                            .iter()
                            .find(|(k, _)| k.eq_ignore_ascii_case("origin"))
                            .map(|(_, v)| v.as_str())
                            .filter(|o| domain_proto::is_allowed_cors_origin(o, &[]))
                        {
                            resp_headers
                                .push(("access-control-allow-origin".to_owned(), origin.to_owned()));
                        }
                        let head = TunnelFrame::HttpResHead {
                            stream_id: stream_id.clone(),
                            status: 200,
                            headers: resp_headers,
                        };
                        let chunk = TunnelFrame::HttpResChunk {
                            stream_id,
                            chunk_b64: STANDARD.encode(resp_json.as_bytes()),
                            done: true,
                        };
                        let _ = node_tx
                            .send(Message::Text(
                                serde_json::to_string(&head).expect("json").into(),
                            ))
                            .await;
                        let _ = node_tx
                            .send(Message::Text(
                                serde_json::to_string(&chunk).expect("json").into(),
                            ))
                            .await;
                    }
                }
                TunnelFrame::WsOpen { stream_id, .. } => {
                    let welcome = TunnelFrame::WsData {
                        stream_id,
                        is_binary: false,
                        payload_b64: STANDARD.encode("ws-ready"),
                    };
                    let _ = node_tx
                        .send(Message::Text(
                            serde_json::to_string(&welcome).expect("json").into(),
                        ))
                        .await;
                }
                TunnelFrame::WsData {
                    stream_id,
                    is_binary,
                    payload_b64,
                } => {
                    let raw = STANDARD.decode(&payload_b64).unwrap_or_default();
                    let echoed = format!("ws-echo:{}", String::from_utf8_lossy(&raw));
                    let reply = TunnelFrame::WsData {
                        stream_id: stream_id.clone(),
                        is_binary,
                        payload_b64: STANDARD.encode(echoed.as_bytes()),
                    };
                    let _ = node_tx
                        .send(Message::Text(
                            serde_json::to_string(&reply).expect("json").into(),
                        ))
                        .await;
                    let close = TunnelFrame::WsClose {
                        stream_id,
                        code: Some(1000),
                        reason: Some("done".to_owned()),
                    };
                    let _ = node_tx
                        .send(Message::Text(
                            serde_json::to_string(&close).expect("json").into(),
                        ))
                        .await;
                }
                TunnelFrame::ImDispatch {
                    dispatch_id,
                    text,
                    action_kind,
                    ..
                } => {
                    let res = TunnelFrame::ImResult {
                        dispatch_id,
                        ok: true,
                        summary: format!(
                            "Approved action={} text={}",
                            action_kind.unwrap_or_else(|| "cmd".to_owned()),
                            text
                        ),
                        detail: Some("handled".to_owned()),
                    };
                    let _ = node_tx
                        .send(Message::Text(
                            serde_json::to_string(&res).expect("json").into(),
                        ))
                        .await;
                }
                _ => {}
            }
        }
    });

    // 3. Proxy standard HTTP POST with query string through /t/rt_e2e_node/*
    let (st, _, body) = http_raw(
        addr,
        "POST",
        "/t/rt_e2e_node/api/session?dir=work",
        None,
        Some("{\"hello\":\"world\"}"),
    )
    .await;
    assert_eq!(st, 200);
    let parsed: Value = serde_json::from_str(&body).expect("json body");
    assert_eq!(parsed["proxied"], true);
    assert_eq!(parsed["path"], "/api/session?dir=work");

    // 3b. Tunnel proxy preserves upstream CORS boundary without duplicating headers or exposing untrusted origins
    let (st_opt, head_opt, _) = http_raw_with_headers(
        addr,
        "OPTIONS",
        "/t/rt_e2e_node/api/info",
        &[
            ("Origin", "https://localhost"),
            ("Access-Control-Request-Method", "GET"),
            (
                "Access-Control-Request-Headers",
                "authorization,content-type",
            ),
        ],
    )
    .await;
    assert_eq!(st_opt, 204);
    let opt_lower = head_opt.to_ascii_lowercase();
    assert_eq!(
        opt_lower
            .lines()
            .filter(|l| l.starts_with("access-control-allow-origin:"))
            .count(),
        1
    );
    assert!(opt_lower.contains("access-control-allow-origin: https://localhost"));
    assert!(opt_lower.contains("access-control-allow-headers: authorization,content-type"));
    assert!(!opt_lower.contains("access-control-allow-headers: *"));

    let (st_cap_opt, head_cap_opt, _) = http_raw_with_headers(
        addr,
        "OPTIONS",
        "/t/rt_e2e_node/api/v1/sessions",
        &[
            ("Origin", "capacitor://localhost"),
            ("Access-Control-Request-Method", "GET"),
            ("Access-Control-Request-Headers", "authorization"),
        ],
    )
    .await;
    assert_eq!(st_cap_opt, 204);
    let cap_lower = head_cap_opt.to_ascii_lowercase();
    assert!(cap_lower.contains("access-control-allow-origin: capacitor://localhost"));
    assert!(cap_lower.contains("access-control-allow-headers: authorization"));

    let (st_evil_opt, head_evil_opt, _) = http_raw_with_headers(
        addr,
        "OPTIONS",
        "/t/rt_e2e_node/api/info",
        &[
            ("Origin", "https://evil.example.com"),
            ("Access-Control-Request-Method", "GET"),
        ],
    )
    .await;
    assert_eq!(st_evil_opt, 204);
    assert!(
        !head_evil_opt
            .to_ascii_lowercase()
            .contains("access-control-allow-origin:")
    );

    let (st_cors_get, head_cors_get, _) = http_raw_with_headers(
        addr,
        "GET",
        "/t/rt_e2e_node/api/info",
        &[("Origin", "https://localhost")],
    )
    .await;
    assert_eq!(st_cors_get, 200);
    let get_lower = head_cors_get.to_ascii_lowercase();
    assert_eq!(
        get_lower
            .lines()
            .filter(|l| l.starts_with("access-control-allow-origin:"))
            .count(),
        1
    );
    assert!(get_lower.contains("access-control-allow-origin: https://localhost"));

    // 3c. Hub-native routes enforce CORS origin allowlist instead of mirroring untrusted origins or '*'
    let (st_hub_opt, head_hub_opt, _) = http_raw_with_headers(
        addr,
        "OPTIONS",
        "/tunnel/nodes",
        &[
            ("Origin", "https://localhost"),
            ("Access-Control-Request-Method", "GET"),
            ("Access-Control-Request-Headers", "authorization"),
        ],
    )
    .await;
    assert!(st_hub_opt == 200 || st_hub_opt == 204);
    let hub_opt_lower = head_hub_opt.to_ascii_lowercase();
    assert!(hub_opt_lower.contains("access-control-allow-origin: https://localhost"));
    assert!(hub_opt_lower.contains("access-control-allow-headers: authorization"));
    assert!(!hub_opt_lower.contains("access-control-allow-headers: *"));

    let (_st_hub_evil, head_hub_evil, _) = http_raw_with_headers(
        addr,
        "OPTIONS",
        "/tunnel/nodes",
        &[
            ("Origin", "https://evil.example.com"),
            ("Access-Control-Request-Method", "GET"),
            ("Access-Control-Request-Headers", "authorization"),
        ],
    )
    .await;
    assert!(
        !head_hub_evil
            .to_ascii_lowercase()
            .contains("access-control-allow-origin:")
    );

    // 4. Proxy SSE stream through /t/rt_e2e_node/api/events
    let (st_sse, head_sse, body_sse) =
        http_raw(addr, "GET", "/t/rt_e2e_node/api/events", None, None).await;
    assert_eq!(st_sse, 200);
    assert!(head_sse.to_ascii_lowercase().contains("text/event-stream"));
    assert!(body_sse.contains("data: step-1"));
    assert!(body_sse.contains("data: step-2"));

    // 4b. Proxy compact 0x01 binary HTTP chunks through /t/rt_e2e_node/api/binary
    let (st_bin, _, body_bin) =
        http_raw(addr, "GET", "/t/rt_e2e_node/api/binary", None, None).await;
    assert_eq!(st_bin, 200);
    assert_eq!(body_bin, "bin-part-1:bin-part-2");

    // 5. Proxy public WebSocket through /t/rt_e2e_node/ws/live
    let pub_ws_url = format!("ws://{addr}/t/rt_e2e_node/ws/live");
    let (pub_ws, _) = connect_async(&pub_ws_url).await.expect("connect public ws");
    let (mut pub_tx, mut pub_rx) = pub_ws.split();
    let msg1 = pub_rx
        .next()
        .await
        .expect("welcome")
        .expect("ok")
        .into_text()
        .expect("text");
    assert_eq!(msg1, "ws-ready");
    pub_tx
        .send(Message::Text("ping-mob".into()))
        .await
        .expect("send ping-mob");
    let msg2 = pub_rx
        .next()
        .await
        .expect("echo")
        .expect("ok")
        .into_text()
        .expect("text");
    assert_eq!(msg2, "ws-echo:ping-mob");

    // 6. Discovery /tunnel/nodes
    let (st_nodes, _, body_nodes) =
        http_raw(addr, "GET", "/tunnel/nodes", Some(&token), None).await;
    assert_eq!(st_nodes, 200);
    let nodes_val: Value = serde_json::from_str(&body_nodes).expect("nodes json");
    assert_eq!(nodes_val["routes"][0]["route_id"], "rt_e2e_node");
    assert_eq!(nodes_val["routes"][0]["status"], "online");

    // 7. Pairing create + single-use redeem + anti-replay
    let (st_pc, _, body_pc) = http_raw(
        addr,
        "POST",
        "/tunnel/pair/create",
        Some(&token),
        Some("{\"route_id\":\"rt_e2e_node\",\"ttl_sec\":120}"),
    )
    .await;
    assert_eq!(st_pc, 200);
    let pc_val: Value = serde_json::from_str(&body_pc).expect("pair create");
    let code = pc_val["code"].as_str().expect("code");

    let redeem_req = json!({ "code": code, "redeemed_by": "iphone-16" }).to_string();
    let (st_r1, _, _) =
        http_raw(addr, "POST", "/tunnel/pair/redeem", None, Some(&redeem_req)).await;
    assert_eq!(st_r1, 200);
    let (st_r2, _, _) =
        http_raw(addr, "POST", "/tunnel/pair/redeem", None, Some(&redeem_req)).await;
    assert_eq!(st_r2, 409);

    // 8. Lark IM binding + action dispatch
    let bind_req = json!({
        "channel": "lark_im",
        "conversation_id": "im_room_1",
        "route_id": "rt_e2e_node"
    })
    .to_string();
    let (st_bind, _, _) = http_raw(
        addr,
        "POST",
        "/tunnel/im/bind",
        Some(&token),
        Some(&bind_req),
    )
    .await;
    assert_eq!(st_bind, 200);

    let act_req = json!({
        "channel": "lark_im",
        "conversation_id": "im_room_1",
        "sender_id": "user_alice",
        "action": "approve",
        "target_id": "per_123"
    })
    .to_string();
    let (st_act, _, body_act) = http_raw(
        addr,
        "POST",
        "/tunnel/im/action",
        Some(&token),
        Some(&act_req),
    )
    .await;
    assert_eq!(st_act, 200);
    let act_val: Value = serde_json::from_str(&body_act).expect("action json");
    assert_eq!(act_val["dispatch"]["ok"], true);
    assert!(
        act_val["dispatch"]["summary"]
            .as_str()
            .expect("summary")
            .contains("approve")
    );

    // 9. Push register, blind send with dedup, and clear
    let push_reg = json!({
        "route_id": "rt_e2e_node",
        "channel": "lark_im",
        "endpoint": "lark-im://conv/im_room_1",
        "token_or_keys_json": "{\"p256dh\":\"pub123\"}",
        "device_label": "Hacos Mobile"
    })
    .to_string();
    let (st_pr, _, _) = http_raw(
        addr,
        "POST",
        "/push/register",
        Some(&token),
        Some(&push_reg),
    )
    .await;
    assert_eq!(st_pr, 200);

    let push_send = json!({
        "route_id": "rt_e2e_node",
        "envelope": {
            "ciphertext_b64": "Y2lwaGVydGV4dA==",
            "iv_b64": "aXYxMjM=",
            "event_type": "permission.asked",
            "session_id": "ses_1",
            "dedup_key": "perm:per_123"
        }
    })
    .to_string();
    let (st_ps1, _, body_ps1) =
        http_raw(addr, "POST", "/push/send", Some(&token), Some(&push_send)).await;
    assert_eq!(st_ps1, 200);
    let ps1_val: Value = serde_json::from_str(&body_ps1).expect("ps1");
    assert_eq!(ps1_val["report"]["deduplicated"], false);
    assert_eq!(ps1_val["report"]["delivered_count"], 1);

    let (st_ps2, _, body_ps2) =
        http_raw(addr, "POST", "/push/send", Some(&token), Some(&push_send)).await;
    assert_eq!(st_ps2, 200);
    let ps2_val: Value = serde_json::from_str(&body_ps2).expect("ps2");
    assert_eq!(ps2_val["report"]["deduplicated"], true);

    let (st_pclear, _, _) = http_raw(
        addr,
        "POST",
        "/push/clear",
        Some(&token),
        Some("{\"dedup_key\":\"perm:per_123\"}"),
    )
    .await;
    assert_eq!(st_pclear, 200);

    // 10. Revoke route drops WS and returns 410 Gone
    let (st_rev, _, _) = http_raw(
        addr,
        "POST",
        "/tunnel/routes/revoke",
        Some(&token),
        Some("{\"route_id\":\"rt_e2e_node\"}"),
    )
    .await;
    assert_eq!(st_rev, 200);

    let (st_after, _, _) = http_raw(addr, "GET", "/t/rt_e2e_node/api/session", None, None).await;
    assert_eq!(st_after, 410);

    node_task.abort();
    hub_task.abort();
}
