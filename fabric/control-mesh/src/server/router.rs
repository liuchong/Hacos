use crate::server::catalog::OPERATION_CATALOG;
use crate::server::dispatch::{MeshServerState, ServerNotification};
use axum::extract::ws::{Message as WsMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{Extension, Path as AxPath, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{Value, json};
use std::convert::Infallible;
use std::sync::Arc;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::BroadcastStream;
use crate::topology::TopologyDeltaEvent;

#[derive(Debug, Clone, Copy)]
pub struct UdsLocalOrigin(pub bool);

pub fn build_mesh_router(state: Arc<MeshServerState>, is_uds_local: bool) -> Router {
    Router::new()
        .route("/.well-known/gepo", get(gepo_discovery))
        .route("/mesh/", get(gepo_catalog))
        .route("/mesh/.gepo", get(gepo_catalog))
        .route("/mesh/{op}", post(handle_gepo_op))
        .route("/mcp", post(handle_mcp_post).get(handle_mcp_sse))
        .route("/api/mesh/ws", get(handle_ws))
        .route("/api/collab/events", get(handle_collab_sse))
        .route("/api/lark/events", get(handle_lark_sse))
        .route("/api/rooms/events", get(handle_rooms_sse))
        .layer(Extension(UdsLocalOrigin(is_uds_local)))
        .with_state(state)
}

async fn gepo_discovery() -> Json<Value> {
    Json(json!({
        "gepo": "0.2",
        "service": "agent-mesh",
        "catalog": "/mesh/?.gepo",
        "mcpEndpoint": "/mcp",
        "wsEndpoint": "/api/mesh/ws",
    }))
}

async fn gepo_catalog() -> Json<Value> {
    let ops: Vec<Value> = OPERATION_CATALOG
        .iter()
        .map(|op| {
            json!({
                "name": op.name,
                "path": format!("/mesh/{}", op.name),
                "method": "POST",
                "mcpTool": op.mcp_tool_name,
                "description": op.description,
                "readOnly": op.read_only,
                "inputSchema": op.input_schema(),
            })
        })
        .collect();
    Json(json!({
        "gepo": "0.2",
        "service": "agent-mesh",
        "operations": ops,
    }))
}

async fn handle_gepo_op(
    State(state): State<Arc<MeshServerState>>,
    Extension(UdsLocalOrigin(is_uds)): Extension<UdsLocalOrigin>,
    headers: HeaderMap,
    AxPath(op): AxPath<String>,
    Json(payload): Json<Value>,
) -> Response {
    let principal = match state.auth.authenticate(&headers, is_uds) {
        Ok(p) => p,
        Err((code, msg)) => return (code, Json(json!({ "error": msg }))).into_response(),
    };
    match state.dispatch_operation(&principal, &op, payload).await {
        Ok(result) => (StatusCode::OK, Json(json!({ "ok": true, "data": result }))).into_response(),
        Err(err) => (
            err.status_code(),
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

async fn handle_mcp_post(
    State(state): State<Arc<MeshServerState>>,
    Extension(UdsLocalOrigin(is_uds)): Extension<UdsLocalOrigin>,
    headers: HeaderMap,
    Json(req): Json<Value>,
) -> Response {
    let principal = match state.auth.authenticate(&headers, is_uds) {
        Ok(p) => p,
        Err((code, msg)) => return (code, Json(json!({ "error": msg }))).into_response(),
    };
    let id = req.get("id").cloned().unwrap_or(Value::Null);
    let method = req.get("method").and_then(Value::as_str).unwrap_or("");
    let params = req.get("params").cloned().unwrap_or_else(|| json!({}));

    match method {
        "initialize" => (
            StatusCode::OK,
            Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "protocolVersion": "2025-03-26",
                    "capabilities": {
                        "tools": { "listChanged": true }
                    },
                    "serverInfo": {
                        "name": "agent-mesh",
                        "version": env!("CARGO_PKG_VERSION")
                    }
                }
            })),
        )
            .into_response(),
        "tools/list" => {
            let tools: Vec<Value> = OPERATION_CATALOG
                .iter()
                .map(|op| {
                    json!({
                        "name": op.mcp_tool_name,
                        "description": op.description,
                        "inputSchema": op.input_schema(),
                    })
                })
                .collect();
            (
                StatusCode::OK,
                Json(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": { "tools": tools }
                })),
            )
                .into_response()
        }
        "tools/call" => {
            let name = params.get("name").and_then(Value::as_str).unwrap_or("");
            let args = params.get("arguments").cloned().unwrap_or_else(|| json!({}));
            match state.dispatch_operation(&principal, name, args).await {
                Ok(data) => (
                    StatusCode::OK,
                    Json(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "content": [{
                                "type": "text",
                                "text": serde_json::to_string(&data).unwrap_or_default()
                            }],
                            "structuredContent": data
                        }
                    })),
                )
                    .into_response(),
                Err(err) => (
                    err.status_code(),
                    Json(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": {
                            "code": -32001,
                            "message": err.to_string(),
                        }
                    })),
                )
                    .into_response(),
            }
        }
        _ => (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": { "code": -32601, "message": format!("unknown method: {method}") }
            })),
        )
            .into_response(),
    }
}

async fn handle_mcp_sse(
    State(state): State<Arc<MeshServerState>>,
) -> Sse<impl futures_util::Stream<Item = Result<SseEvent, Infallible>>> {
    let rx = state.notifications_tx.subscribe();
    let stream = BroadcastStream::new(rx).filter_map(|msg| match msg {
        Ok(ServerNotification::ToolsListChanged) => {
            let payload = json!({
                "jsonrpc": "2.0",
                "method": "notifications/tools/list_changed"
            });
            Some(Ok(SseEvent::default().data(payload.to_string())))
        }
        Ok(other) => serde_json::to_string(&other)
            .ok()
            .map(|s| Ok(SseEvent::default().data(s))),
        Err(_) => None,
    });
    Sse::new(stream).keep_alive(KeepAlive::default())
}

async fn handle_ws(ws: WebSocketUpgrade, State(state): State<Arc<MeshServerState>>) -> Response {
    ws.on_upgrade(move |socket| serve_ws(socket, state))
}

async fn handle_collab_sse(
    State(state): State<Arc<MeshServerState>>,
    Extension(UdsLocalOrigin(is_uds)): Extension<UdsLocalOrigin>,
    headers: HeaderMap,
) -> Response {
    if let Err((code, msg)) = state.auth.authenticate(&headers, is_uds) {
        return (code, Json(json!({ "error": msg }))).into_response();
    }
    let rx = state.collab.subscribe();
    let stream = BroadcastStream::new(rx).filter_map(|msg| match msg {
        Ok(val) => serde_json::to_string(&val)
            .ok()
            .map(|s| Ok::<SseEvent, Infallible>(SseEvent::default().data(s))),
        Err(_) => None,
    });
    Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response()
}

async fn handle_lark_sse(
    State(state): State<Arc<MeshServerState>>,
    Extension(UdsLocalOrigin(is_uds)): Extension<UdsLocalOrigin>,
    headers: HeaderMap,
) -> Response {
    if let Err((code, msg)) = state.auth.authenticate(&headers, is_uds) {
        return (code, Json(json!({ "error": msg }))).into_response();
    }
    let rx = state.lark.subscribe();
    let stream = BroadcastStream::new(rx).filter_map(|msg| match msg {
        Ok(val) => serde_json::to_string(&val)
            .ok()
            .map(|s| Ok::<SseEvent, Infallible>(SseEvent::default().data(s))),
        Err(_) => None,
    });
    Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response()
}

async fn handle_rooms_sse(
    State(state): State<Arc<MeshServerState>>,
    Extension(UdsLocalOrigin(is_uds)): Extension<UdsLocalOrigin>,
    headers: HeaderMap,
) -> Response {
    if let Err((code, msg)) = state.auth.authenticate(&headers, is_uds) {
        return (code, Json(json!({ "error": msg }))).into_response();
    }
    let rx = state.rooms.subscribe();
    let stream = BroadcastStream::new(rx).filter_map(|msg| match msg {
        Ok(val) => serde_json::to_string(&val)
            .ok()
            .map(|s| Ok::<SseEvent, Infallible>(SseEvent::default().data(s))),
        Err(_) => None,
    });
    Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response()
}

async fn serve_ws(mut socket: WebSocket, state: Arc<MeshServerState>) {
    let mut rx = state.topology.subscribe();
    while let Ok(delta) = rx.recv().await {
        if let Ok(text) = serde_json::to_string::<TopologyDeltaEvent>(&delta)
            && socket.send(WsMessage::Text(text.into())).await.is_err()
        {
            break;
        }
    }
}
