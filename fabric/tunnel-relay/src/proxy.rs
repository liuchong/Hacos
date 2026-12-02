use crate::frame::{
    collect_forward_headers, decode_b64, deserialize_frame, encode_b64, is_hop_by_hop_header,
    serialize_frame,
};
use crate::registry::{HttpStreamSink, OnlineRouteInfo, RegisteredNode, TunnelRegistry};
use axum::body::Body;
use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use wire_protocol::types::TunnelFrame;
use state_store::{AuthContext, CollabStore, StoreError, UpsertTunnelRouteInput};
use futures_util::{SinkExt, Stream, StreamExt};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use thiserror::Error;
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

#[derive(Debug, Error)]
pub enum TunnelProxyError {
    #[error("route not found")]
    NotFound,
    #[error("route revoked")]
    Revoked,
    #[error("route offline")]
    Offline,
    #[error("upstream tunnel timeout")]
    Timeout,
    #[error("tunnel protocol error: {0}")]
    Protocol(String),
}

struct ChunkStream {
    rx: mpsc::Receiver<Result<Bytes, std::io::Error>>,
}

impl Stream for ChunkStream {
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.rx.poll_recv(cx)
    }
}

pub fn build_public_route_url(public_base_url: Option<&str>, route_id: &str) -> String {
    match public_base_url {
        Some(base) => format!("{}/t/{route_id}", base.trim_end_matches('/')),
        None => format!("/t/{route_id}"),
    }
}

pub async fn handle_node_ws(
    socket: WebSocket,
    auth: AuthContext,
    initial_route_id: Option<String>,
    public_base_url: Option<String>,
    registry: TunnelRegistry,
    store: CollabStore,
) {
    let (mut ws_tx, mut ws_rx) = socket.split();

    let first_msg = match tokio::time::timeout(Duration::from_secs(15), ws_rx.next()).await {
        Ok(Some(Ok(msg))) => msg,
        _ => {
            let _ = ws_tx.close().await;
            return;
        }
    };

    let reg_input = match first_msg {
        Message::Text(txt) => match deserialize_frame(&txt) {
            Ok(TunnelFrame::Register {
                route_id,
                node_name,
                device_id,
                capabilities,
            }) => UpsertTunnelRouteInput {
                route_id,
                node_name,
                device_id,
                capabilities,
            },
            _ => {
                let _ = ws_tx.close().await;
                return;
            }
        },
        _ => {
            if let Some(rid) = initial_route_id {
                UpsertTunnelRouteInput {
                    route_id: rid,
                    node_name: None,
                    device_id: None,
                    capabilities: Vec::new(),
                }
            } else {
                let _ = ws_tx.close().await;
                return;
            }
        }
    };

    let route_rec = match store.upsert_tunnel_route(&auth, reg_input) {
        Ok(r) => r,
        Err(err) => {
            let err_frame = TunnelFrame::ImResult {
                dispatch_id: "register".to_owned(),
                ok: false,
                summary: err.to_string(),
                detail: None,
            };
            if let Ok(txt) = serialize_frame(&err_frame) {
                let _ = ws_tx.send(Message::Text(txt.into())).await;
            }
            let _ = ws_tx.close().await;
            return;
        }
    };

    let route_id = route_rec.route_id.clone();
    let (outbound_tx, mut outbound_rx) = mpsc::channel::<TunnelFrame>(256);
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();

    let node = registry
        .register(
            OnlineRouteInfo {
                route_id: route_id.clone(),
                team_id: route_rec.team_id,
                user_id: route_rec.user_id,
                node_name: route_rec.node_name,
                device_id: route_rec.device_id,
                capabilities: route_rec.capabilities,
            },
            outbound_tx,
            shutdown_tx,
        )
        .await;

    let ack = TunnelFrame::Registered {
        route_id: route_id.clone(),
        public_url: build_public_route_url(public_base_url.as_deref(), &route_id),
    };
    if let Ok(txt) = serialize_frame(&ack)
        && ws_tx.send(Message::Text(txt.into())).await.is_err()
    {
        if registry.unregister_if_same(&route_id, &node).await {
            let _ = store.mark_tunnel_route_offline(&route_id);
        }
        return;
    }

    loop {
        tokio::select! {
            _ = &mut shutdown_rx => {
                let _ = ws_tx.close().await;
                break;
            }
            outbound = outbound_rx.recv() => {
                match outbound {
                    Some(frame) => {
                        match serialize_frame(&frame) {
                            Ok(txt) => {
                                if ws_tx.send(Message::Text(txt.into())).await.is_err() {
                                    break;
                                }
                            }
                            Err(err) => {
                                tracing::warn!("failed to serialize tunnel frame: {err}");
                            }
                        }
                    }
                    None => break,
                }
            }
            inbound = ws_rx.next() => {
                match inbound {
                    Some(Ok(Message::Text(txt))) => {
                        match deserialize_frame(&txt) {
                            Ok(frame) => handle_node_frame(&node, frame).await,
                            Err(err) => tracing::warn!("invalid tunnel frame from node: {err}"),
                        }
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        if ws_tx.send(Message::Pong(payload)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Pong(_))) => {}
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                    Some(Ok(Message::Binary(bin))) => {
                        handle_node_binary_frame(&node, bin).await;
                    }
                }
            }
        }
    }

    if registry.unregister_if_same(&route_id, &node).await {
        let _ = store.mark_tunnel_route_offline(&route_id);
    }
}

/// Handles compact binary tunnel frames from a node:
/// `[0x01][stream_id_len: u16 BE][stream_id UTF-8][flags: u8 (0x01 = done)][raw bytes]`
async fn handle_node_binary_frame(node: &Arc<RegisteredNode>, bin: Bytes) {
    if bin.len() < 4 || bin[0] != 0x01 {
        tracing::warn!("ignoring unknown binary tunnel frame (len={})", bin.len());
        return;
    }
    let id_len = u16::from_be_bytes([bin[1], bin[2]]) as usize;
    if bin.len() < 4 + id_len {
        tracing::warn!("truncated binary http chunk frame");
        return;
    }
    let Ok(stream_id) = std::str::from_utf8(&bin[3..3 + id_len]) else {
        tracing::warn!("invalid utf-8 stream_id in binary http chunk frame");
        return;
    };
    let flags = bin[3 + id_len];
    let done = (flags & 0x01) != 0;
    let payload = bin.slice((4 + id_len)..);

    let chunk_tx = {
        let mut streams = node.http_streams.write().await;
        if done {
            streams.remove(stream_id).map(|s| s.chunk_tx)
        } else {
            streams.get(stream_id).map(|s| s.chunk_tx.clone())
        }
    };
    if let Some(tx) = chunk_tx
        && !payload.is_empty()
    {
        let _ = tx.send(Ok(payload)).await;
    }
}

async fn handle_node_frame(node: &Arc<RegisteredNode>, frame: TunnelFrame) {
    match frame {
        TunnelFrame::HttpResHead {
            stream_id,
            status,
            headers,
        } => {
            let mut streams = node.http_streams.write().await;
            if let Some(sink) = streams.get_mut(&stream_id)
                && let Some(head_tx) = sink.head_tx.take()
            {
                let _ = head_tx.send((status, headers));
            }
        }
        TunnelFrame::HttpResChunk {
            stream_id,
            chunk_b64,
            done,
        } => {
            let chunk_tx = {
                let mut streams = node.http_streams.write().await;
                if done {
                    streams.remove(&stream_id).map(|s| s.chunk_tx)
                } else {
                    streams.get(&stream_id).map(|s| s.chunk_tx.clone())
                }
            };
            if let Some(tx) = chunk_tx
                && !chunk_b64.is_empty()
            {
                match decode_b64(&chunk_b64) {
                    Ok(raw) if !raw.is_empty() => {
                        let _ = tx.send(Ok(Bytes::from(raw))).await;
                    }
                    Ok(_) => {}
                    Err(err) => {
                        let _ = tx
                            .send(Err(std::io::Error::new(
                                std::io::ErrorKind::InvalidData,
                                format!("invalid base64 chunk: {err}"),
                            )))
                            .await;
                    }
                }
            }
        }
        frame @ (TunnelFrame::WsData { .. } | TunnelFrame::WsClose { .. }) => {
            let stream_id = match &frame {
                TunnelFrame::WsData { stream_id, .. } => stream_id.clone(),
                TunnelFrame::WsClose { stream_id, .. } => stream_id.clone(),
                _ => return,
            };
            let ws_tx = {
                let mut guard = node.ws_streams.write().await;
                if matches!(frame, TunnelFrame::WsClose { .. }) {
                    guard.remove(&stream_id)
                } else {
                    guard.get(&stream_id).cloned()
                }
            };
            if let Some(tx) = ws_tx {
                let _ = tx.send(frame).await;
            }
        }
        TunnelFrame::ImResult {
            ref dispatch_id, ..
        } => {
            if let Some(waiter) = node.im_waiters.write().await.remove(dispatch_id) {
                let _ = waiter.send(frame);
            }
        }
        TunnelFrame::Ping { ts } => {
            let _ = node.send_frame(TunnelFrame::Pong { ts }).await;
        }
        _ => {}
    }
}

async fn resolve_active_node(
    route_id: &str,
    registry: &TunnelRegistry,
    store: &CollabStore,
) -> Result<Arc<RegisteredNode>, StatusCode> {
    match store.get_tunnel_route(route_id) {
        Ok(Some(rec)) => {
            if rec.revoked_at.is_some() || rec.status == "revoked" {
                return Err(StatusCode::GONE);
            }
        }
        Ok(None) => return Err(StatusCode::NOT_FOUND),
        Err(StoreError::NotFound(_)) => return Err(StatusCode::NOT_FOUND),
        Err(_) => return Err(StatusCode::INTERNAL_SERVER_ERROR),
    }

    registry
        .get_node(route_id)
        .await
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)
}

#[allow(clippy::too_many_arguments)]
pub async fn proxy_http_request(
    route_id: String,
    forward_path: String,
    method: Method,
    headers: HeaderMap,
    body: Bytes,
    registry: TunnelRegistry,
    store: CollabStore,
) -> Response {
    let node = match resolve_active_node(&route_id, &registry, &store).await {
        Ok(n) => n,
        Err(status) => {
            return (
                status,
                axum::Json(serde_json::json!({
                    "ok": false,
                    "error": match status {
                        StatusCode::GONE => "tunnel route revoked",
                        StatusCode::NOT_FOUND => "unknown tunnel route",
                        _ => "tunnel node offline",
                    }
                })),
            )
                .into_response();
        }
    };

    let stream_id = format!("http_{}", Uuid::new_v4().simple());
    let (head_tx, head_rx) = oneshot::channel();
    let (chunk_tx, chunk_rx) = mpsc::channel(64);
    node.http_streams.write().await.insert(
        stream_id.clone(),
        HttpStreamSink {
            head_tx: Some(head_tx),
            chunk_tx,
        },
    );

    let req_frame = TunnelFrame::HttpReq {
        stream_id: stream_id.clone(),
        method: method.as_str().to_owned(),
        path: forward_path,
        headers: collect_forward_headers(&headers),
        body_b64: if body.is_empty() {
            None
        } else {
            Some(encode_b64(&body))
        },
    };

    if node.send_frame(req_frame).await.is_err() {
        node.http_streams.write().await.remove(&stream_id);
        return (
            StatusCode::BAD_GATEWAY,
            axum::Json(serde_json::json!({ "ok": false, "error": "failed to forward request to tunnel node" })),
        )
            .into_response();
    }

    let (status_u16, res_headers) =
        match tokio::time::timeout(Duration::from_secs(30), head_rx).await {
            Ok(Ok(head)) => head,
            _ => {
                node.http_streams.write().await.remove(&stream_id);
                return (
                    StatusCode::GATEWAY_TIMEOUT,
                    axum::Json(
                        serde_json::json!({ "ok": false, "error": "tunnel response head timeout" }),
                    ),
                )
                    .into_response();
            }
        };

    let status = StatusCode::from_u16(status_u16).unwrap_or(StatusCode::BAD_GATEWAY);
    let mut builder = Response::builder().status(status);
    for (k, v) in res_headers {
        if is_hop_by_hop_header(&k) {
            continue;
        }
        if let (Ok(name), Ok(val)) = (
            HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(&v),
        ) {
            builder = builder.header(name, val);
        }
    }

    match builder.body(Body::from_stream(ChunkStream { rx: chunk_rx })) {
        Ok(resp) => resp,
        Err(_) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            "failed to build proxied response",
        )
            .into_response(),
    }
}

pub async fn proxy_ws_upgrade(
    ws: WebSocketUpgrade,
    route_id: String,
    forward_path: String,
    headers: HeaderMap,
    registry: TunnelRegistry,
    store: CollabStore,
) -> Response {
    let node = match resolve_active_node(&route_id, &registry, &store).await {
        Ok(n) => n,
        Err(status) => {
            return (
                status,
                axum::Json(serde_json::json!({ "ok": false, "error": "tunnel route unavailable for websocket" })),
            )
                .into_response();
        }
    };

    let req_headers = collect_forward_headers(&headers);
    ws.on_upgrade(move |socket| run_public_ws_bridge(socket, node, forward_path, req_headers))
}

async fn run_public_ws_bridge(
    socket: WebSocket,
    node: Arc<RegisteredNode>,
    forward_path: String,
    req_headers: Vec<(String, String)>,
) {
    let stream_id = format!("ws_{}", Uuid::new_v4().simple());
    let (tx, mut rx) = mpsc::channel::<TunnelFrame>(128);
    node.ws_streams.write().await.insert(stream_id.clone(), tx);

    if node
        .send_frame(TunnelFrame::WsOpen {
            stream_id: stream_id.clone(),
            path: forward_path,
            headers: req_headers,
        })
        .await
        .is_err()
    {
        node.ws_streams.write().await.remove(&stream_id);
        return;
    }

    let (mut pub_tx, mut pub_rx) = socket.split();

    loop {
        tokio::select! {
            from_node = rx.recv() => {
                match from_node {
                    Some(TunnelFrame::WsData { is_binary, payload_b64, .. }) => {
                        match decode_b64(&payload_b64) {
                            Ok(bytes) => {
                                let msg = if is_binary {
                                    Message::Binary(Bytes::from(bytes))
                                } else {
                                    match String::from_utf8(bytes) {
                                        Ok(s) => Message::Text(s.into()),
                                        Err(_) => break,
                                    }
                                };
                                if pub_tx.send(msg).await.is_err() {
                                    break;
                                }
                            }
                            Err(_) => break,
                        }
                    }
                    Some(TunnelFrame::WsClose { code, reason, .. }) => {
                        let frame = code.map(|c| CloseFrame {
                            code: c,
                            reason: reason.unwrap_or_default().into(),
                        });
                        let _ = pub_tx.send(Message::Close(frame)).await;
                        break;
                    }
                    Some(_) => {}
                    None => break,
                }
            }
            from_client = pub_rx.next() => {
                match from_client {
                    Some(Ok(Message::Text(txt))) => {
                        if node.send_frame(TunnelFrame::WsData {
                            stream_id: stream_id.clone(),
                            is_binary: false,
                            payload_b64: encode_b64(txt.as_bytes()),
                        }).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Binary(bin))) => {
                        if node.send_frame(TunnelFrame::WsData {
                            stream_id: stream_id.clone(),
                            is_binary: true,
                            payload_b64: encode_b64(&bin),
                        }).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Ping(p))) => {
                        let _ = pub_tx.send(Message::Pong(p)).await;
                    }
                    Some(Ok(Message::Pong(_))) => {}
                    Some(Ok(Message::Close(cf))) => {
                        let _ = node.send_frame(TunnelFrame::WsClose {
                            stream_id: stream_id.clone(),
                            code: cf.as_ref().map(|c| c.code),
                            reason: cf.map(|c| c.reason.to_string()),
                        }).await;
                        break;
                    }
                    Some(Err(_)) | None => {
                        let _ = node.send_frame(TunnelFrame::WsClose {
                            stream_id: stream_id.clone(),
                            code: None,
                            reason: None,
                        }).await;
                        break;
                    }
                }
            }
        }
    }

    node.ws_streams.write().await.remove(&stream_id);
}
