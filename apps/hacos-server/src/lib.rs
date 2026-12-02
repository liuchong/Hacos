pub mod catalog;
pub mod delivery;

use axum::body::Bytes;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{FromRequestParts, Path, Query, Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri, header};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{any, get, post};
use axum::{Json, Router};
use catalog::{catalog_operations, service_title};
use domain_proto::{cors_origins_from_env, is_allowed_cors_origin, normalize_origin};
use wire_protocol::gepo_def::{ApiPair, discovery_markdown, path_index_markdown};
use wire_protocol::schemas::{get_schema_source, list_schemas, validate_mdp_document};
use wire_protocol::types::{
    BroadcastState, CollabEnvelope, CollabEvent, PushRelayEnvelope, encode_im_message,
    parse_im_message,
};
use state_store::{
    AcceptHandoffInput, AppendProcessStepInput, AuthContext, ClaimBroadcastInput, CollabStore,
    CreateAckInput, CreateBroadcastInput, CreateHandoffInput, CreateTunnelPairingInput,
    DiscoverActorsFilter, HeartbeatActorInput, IssueTokenInput, RegisterActorInput,
    RegisterPushSubscriptionInput, StoreError, UploadArtifactInput, UpsertImBridgeBindingInput,
    UpsertProcessInput,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast;
use tower_http::cors::{AllowHeaders, AllowMethods, AllowOrigin, CorsLayer};
use tunnel_relay::{
    ImActionRequest, ImDispatchRequest, PushRelay, TunnelRegistry, dispatch_im_action,
    dispatch_im_command, handle_node_ws, proxy_http_request, proxy_ws_upgrade,
};

#[derive(Clone)]
pub struct HubState {
    pub store: CollabStore,
    pub events_tx: broadcast::Sender<CollabEvent>,
    pub public_base_url: Option<String>,
    pub tunnel_registry: TunnelRegistry,
    pub push_relay: PushRelay,
    ops: Arc<Vec<ApiPair>>,
}

impl HubState {
    pub fn new(store: CollabStore, public_base_url: Option<String>) -> Self {
        let (events_tx, _) = broadcast::channel(512);
        Self {
            store,
            events_tx,
            public_base_url: public_base_url.map(|u| u.trim_end_matches('/').to_owned()),
            tunnel_registry: TunnelRegistry::new(),
            push_relay: PushRelay::new(),
            ops: Arc::new(catalog_operations()),
        }
    }

    fn emit(&self, event: CollabEvent) {
        let _ = self.events_tx.send(event);
    }

    pub fn view_url(&self, kind: &str, id: &str) -> Option<String> {
        let base = self.public_base_url.as_ref()?;
        match kind {
            "process_share" => Some(format!("{base}/view/processes/{id}")),
            "handoff" => Some(format!("{base}/view/handoffs/{id}")),
            _ => None,
        }
    }
}

pub fn build_router(state: HubState) -> Router {
    let mut allowed = cors_origins_from_env();
    if let Some(base) = state.public_base_url.as_deref()
        && let Some(origin) = normalize_origin(base)
    {
        allowed.push(origin);
    }
    let extra_origins = Arc::new(allowed);

    let cors = CorsLayer::new()
        .allow_origin(AllowOrigin::predicate(move |origin: &HeaderValue, _| {
            origin
                .to_str()
                .is_ok_and(|s| is_allowed_cors_origin(s, &extra_origins))
        }))
        .allow_methods(AllowMethods::list([
            Method::GET,
            Method::POST,
            Method::PUT,
            Method::PATCH,
            Method::DELETE,
            Method::HEAD,
            Method::OPTIONS,
        ]))
        .allow_headers(AllowHeaders::list([
            header::AUTHORIZATION,
            header::CONTENT_TYPE,
            header::ACCEPT,
            HeaderName::from_static("last-event-id"),
            HeaderName::from_static("x-request-id"),
        ]))
        .max_age(Duration::from_secs(86_400));

    let hub_routes = Router::new()
        .route("/ws", get(ws_handler))
        .route("/tunnel/node/ws", get(tunnel_node_ws_handler))
        .route("/tunnel/nodes", get(tunnel_nodes_handler))
        .route("/tunnel/im/dispatch", post(tunnel_im_dispatch_handler))
        .route("/tunnel/im/action", post(tunnel_im_action_handler))
        .route("/view/processes/{id}", get(view_process_html))
        .route("/view/handoffs/{id}", get(view_handoff_html))
        .route("/.well-known/gepo", get(gepo_root_markdown))
        .route("/.gepo", get(gepo_root_markdown))
        .route("/", get(root_handler))
        .route("/{*tail}", any(dispatch_gepo_path))
        .layer(cors);

    Router::new()
        .route("/t/{route_id}", any(tunnel_proxy_root_handler))
        .route("/t/{route_id}/{*path}", any(tunnel_proxy_path_handler))
        .merge(hub_routes)
        .with_state(state)
}

async fn gepo_root_markdown(State(state): State<HubState>) -> Response {
    markdown_response(discovery_markdown(&service_title(), &state.ops))
}

async fn root_handler(State(state): State<HubState>, _uri: Uri) -> Response {
    markdown_response(discovery_markdown(&service_title(), &state.ops))
}

async fn dispatch_gepo_path(
    State(state): State<HubState>,
    method: axum::http::Method,
    headers: HeaderMap,
    uri: Uri,
    Path(tail): Path<String>,
    body: Bytes,
) -> Response {
    let norm_path = format!("/{}", tail.trim_matches('/'));

    if method == axum::http::Method::GET {
        // GEPO 0.2 directory / capability index on `GET /<dir>?.gepo` or `GET /<op>`
        let has_gepo_query = uri
            .query()
            .is_some_and(|q| q == ".gepo" || q.split('&').any(|part| part == ".gepo"));
        if has_gepo_query {
            return match path_index_markdown(&service_title(), &state.ops, &norm_path) {
                Some(md) => markdown_response(md),
                None => json_error(
                    StatusCode::NOT_FOUND,
                    format!("unknown GEPO path: {norm_path}"),
                ),
            };
        }
        if let Some(op) = state.ops.iter().find(|entry| entry.path == norm_path) {
            return markdown_response(op.usage_markdown());
        }
        return match path_index_markdown(&service_title(), &state.ops, &norm_path) {
            Some(md) => markdown_response(md),
            None => json_error(
                StatusCode::NOT_FOUND,
                format!("unknown GEPO path: {norm_path}"),
            ),
        };
    }

    if method != axum::http::Method::POST {
        return json_error(
            StatusCode::METHOD_NOT_ALLOWED,
            "GEPO endpoints accept GET (discovery/usage) and POST (invoke)".to_owned(),
        );
    }

    let payload: Value = if body.is_empty() {
        Value::Object(Default::default())
    } else {
        match serde_json::from_slice(&body) {
            Ok(v) => v,
            Err(err) => return json_error(StatusCode::BAD_REQUEST, format!("invalid JSON: {err}")),
        }
    };

    match norm_path.as_str() {
        "/health/ping" => Json(json!({
            "ok": true,
            "service": domain_proto::BRAND.server_bin,
            "version": env!("CARGO_PKG_VERSION"),
            "gepo": "0.2",
        }))
        .into_response(),
        "/mdp/schemas" => handle_mdp_schemas(payload),
        "/mdp/validate" => handle_mdp_validate(payload),
        "/mdp/parse-envelope" => handle_mdp_parse_envelope(payload),
        "/tunnel/pair/redeem" => {
            #[derive(Deserialize)]
            struct Req {
                code: String,
                redeemed_by: Option<String>,
            }
            let req: Req = match decode_payload(payload) {
                Ok(v) => v,
                Err(r) => return r,
            };
            match state
                .store
                .redeem_tunnel_pairing(&req.code, req.redeemed_by.as_deref())
            {
                Ok(pairing) => Json(json!({ "ok": true, "pairing": pairing })).into_response(),
                Err(e) => store_err_response(e),
            }
        }
        _ => {
            let auth = match authenticate_headers(&state.store, &headers) {
                Ok(a) => a,
                Err(resp) => return resp,
            };
            handle_authenticated_op(&state, &auth, &norm_path, payload).await
        }
    }
}

async fn handle_authenticated_op(
    state: &HubState,
    auth: &AuthContext,
    path: &str,
    payload: Value,
) -> Response {
    match path {
        "/auth/whoami" => Json(json!({ "ok": true, "auth": auth })).into_response(),
        "/auth/issue-token" => {
            let input: IssueTokenInput = match decode_payload(payload) {
                Ok(v) => v,
                Err(r) => return r,
            };
            match state.store.issue_token(auth, input) {
                Ok((token, metadata)) => {
                    Json(json!({ "ok": true, "token": token, "metadata": metadata }))
                        .into_response()
                }
                Err(e) => store_err_response(e),
            }
        }
        "/teams/create" => {
            #[derive(Deserialize)]
            struct Req {
                name: String,
                slug: String,
            }
            let input: Req = match decode_payload(payload) {
                Ok(v) => v,
                Err(r) => return r,
            };
            match state.store.create_team(auth, &input.name, &input.slug) {
                Ok(team) => Json(json!({ "ok": true, "team": team })).into_response(),
                Err(e) => store_err_response(e),
            }
        }
        "/teams/list" => match state.store.list_teams(auth) {
            Ok(teams) => Json(json!({ "ok": true, "teams": teams })).into_response(),
            Err(e) => store_err_response(e),
        },
        "/actors/register" => {
            let input: RegisterActorInput = match decode_payload(payload) {
                Ok(v) => v,
                Err(r) => return r,
            };
            match state.store.register_actor(auth, input) {
                Ok((actor, ev)) => {
                    state.emit(ev);
                    Json(json!({ "ok": true, "actor": actor })).into_response()
                }
                Err(e) => store_err_response(e),
            }
        }
        "/actors/heartbeat" => {
            let input: HeartbeatActorInput = match decode_payload(payload) {
                Ok(v) => v,
                Err(r) => return r,
            };
            match state.store.heartbeat_actor(auth, input) {
                Ok((actor, ev)) => {
                    state.emit(ev);
                    Json(json!({ "ok": true, "actor": actor })).into_response()
                }
                Err(e) => store_err_response(e),
            }
        }
        "/actors/discover" => {
            let filter: DiscoverActorsFilter = match decode_payload(payload) {
                Ok(v) => v,
                Err(r) => return r,
            };
            match state.store.discover_actors(auth, filter) {
                Ok(actors) => Json(json!({ "ok": true, "actors": actors })).into_response(),
                Err(e) => store_err_response(e),
            }
        }
        "/broadcasts/create" => {
            let input: CreateBroadcastInput = match decode_payload(payload) {
                Ok(v) => v,
                Err(r) => return r,
            };
            match state.store.create_broadcast(auth, input) {
                Ok((broadcast, ev)) => {
                    state.emit(ev);
                    Json(json!({ "ok": true, "broadcast": broadcast })).into_response()
                }
                Err(e) => store_err_response(e),
            }
        }
        "/broadcasts/list" => {
            #[derive(Default, Deserialize)]
            struct Req {
                state: Option<BroadcastState>,
            }
            let req: Req = match decode_payload(payload) {
                Ok(v) => v,
                Err(r) => return r,
            };
            match state.store.list_broadcasts(auth, req.state) {
                Ok(broadcasts) => {
                    Json(json!({ "ok": true, "broadcasts": broadcasts })).into_response()
                }
                Err(e) => store_err_response(e),
            }
        }
        "/broadcasts/claim" => {
            let input: ClaimBroadcastInput = match decode_payload(payload) {
                Ok(v) => v,
                Err(r) => return r,
            };
            match state.store.claim_broadcast(auth, input) {
                Ok((broadcast, ev)) => {
                    state.emit(ev);
                    Json(json!({ "ok": true, "broadcast": broadcast })).into_response()
                }
                Err(e) => store_err_response(e),
            }
        }
        "/broadcasts/ack" => {
            let input: CreateAckInput = match decode_payload(payload) {
                Ok(v) => v,
                Err(r) => return r,
            };
            match state.store.create_ack(auth, input) {
                Ok((ack, ev)) => {
                    state.emit(ev);
                    Json(json!({ "ok": true, "ack": ack })).into_response()
                }
                Err(e) => store_err_response(e),
            }
        }
        "/processes/share" => {
            let input: UpsertProcessInput = match decode_payload(payload) {
                Ok(v) => v,
                Err(r) => return r,
            };
            match state.store.upsert_process(auth, input) {
                Ok((process, ev)) => {
                    state.emit(ev);
                    let url = state.view_url("process_share", &process.process_id);
                    Json(json!({ "ok": true, "process": process, "view_url": url })).into_response()
                }
                Err(e) => store_err_response(e),
            }
        }
        "/processes/append-step" => {
            let input: AppendProcessStepInput = match decode_payload(payload) {
                Ok(v) => v,
                Err(r) => return r,
            };
            match state.store.append_process_step(auth, input) {
                Ok((process, ev)) => {
                    state.emit(ev);
                    Json(json!({ "ok": true, "process": process })).into_response()
                }
                Err(e) => store_err_response(e),
            }
        }
        "/processes/get" => {
            #[derive(Deserialize)]
            struct Req {
                process_id: String,
                viewer_actor_id: Option<String>,
            }
            let req: Req = match decode_payload(payload) {
                Ok(v) => v,
                Err(r) => return r,
            };
            match state
                .store
                .get_process(auth, &req.process_id, req.viewer_actor_id.as_deref())
            {
                Ok(process) => {
                    let url = state.view_url("process_share", &process.process_id);
                    Json(json!({ "ok": true, "process": process, "view_url": url })).into_response()
                }
                Err(e) => store_err_response(e),
            }
        }
        "/processes/list" => {
            #[derive(Default, Deserialize)]
            struct Req {
                viewer_actor_id: Option<String>,
            }
            let req: Req = match decode_payload(payload) {
                Ok(v) => v,
                Err(r) => return r,
            };
            match state
                .store
                .list_processes(auth, req.viewer_actor_id.as_deref())
            {
                Ok(processes) => {
                    Json(json!({ "ok": true, "processes": processes })).into_response()
                }
                Err(e) => store_err_response(e),
            }
        }
        "/handoffs/create" => {
            let input: CreateHandoffInput = match decode_payload(payload) {
                Ok(v) => v,
                Err(r) => return r,
            };
            match state.store.create_handoff(auth, input) {
                Ok((handoff, ev)) => {
                    state.emit(ev);
                    let url = state.view_url("handoff", &handoff.handoff_id);
                    Json(json!({ "ok": true, "handoff": handoff, "view_url": url })).into_response()
                }
                Err(e) => store_err_response(e),
            }
        }
        "/handoffs/get" => {
            #[derive(Deserialize)]
            struct Req {
                handoff_id: String,
                viewer_actor_id: Option<String>,
            }
            let req: Req = match decode_payload(payload) {
                Ok(v) => v,
                Err(r) => return r,
            };
            match state
                .store
                .get_handoff(auth, &req.handoff_id, req.viewer_actor_id.as_deref())
            {
                Ok(handoff) => {
                    let url = state.view_url("handoff", &handoff.handoff_id);
                    Json(json!({ "ok": true, "handoff": handoff, "view_url": url })).into_response()
                }
                Err(e) => store_err_response(e),
            }
        }
        "/handoffs/list" => {
            #[derive(Default, Deserialize)]
            struct Req {
                viewer_actor_id: Option<String>,
            }
            let req: Req = match decode_payload(payload) {
                Ok(v) => v,
                Err(r) => return r,
            };
            match state
                .store
                .list_handoffs(auth, req.viewer_actor_id.as_deref())
            {
                Ok(handoffs) => Json(json!({ "ok": true, "handoffs": handoffs })).into_response(),
                Err(e) => store_err_response(e),
            }
        }
        "/handoffs/accept" => {
            let input: AcceptHandoffInput = match decode_payload(payload) {
                Ok(v) => v,
                Err(r) => return r,
            };
            match state.store.accept_handoff(auth, input) {
                Ok((handoff, ev)) => {
                    state.emit(ev);
                    Json(json!({ "ok": true, "handoff": handoff })).into_response()
                }
                Err(e) => store_err_response(e),
            }
        }
        "/artifacts/upload" => {
            let input: UploadArtifactInput = match decode_payload(payload) {
                Ok(v) => v,
                Err(r) => return r,
            };
            match state.store.upload_artifact(auth, input) {
                Ok(artifact) => Json(json!({ "ok": true, "artifact": artifact })).into_response(),
                Err(e) => store_err_response(e),
            }
        }
        "/artifacts/get" => {
            #[derive(Deserialize)]
            struct Req {
                artifact_id: String,
                viewer_actor_id: Option<String>,
            }
            let req: Req = match decode_payload(payload) {
                Ok(v) => v,
                Err(r) => return r,
            };
            match state
                .store
                .get_artifact(auth, &req.artifact_id, req.viewer_actor_id.as_deref())
            {
                Ok(artifact) => Json(json!({ "ok": true, "artifact": artifact })).into_response(),
                Err(e) => store_err_response(e),
            }
        }
        "/mdp/encode-envelope" => handle_mdp_encode_envelope(payload),
        "/tunnel/routes/list" => {
            #[derive(Default, Deserialize)]
            struct Req {
                #[serde(default = "default_true")]
                same_user_only: bool,
            }
            fn default_true() -> bool {
                true
            }
            let req: Req = match decode_payload(payload) {
                Ok(v) => v,
                Err(r) => return r,
            };
            list_routes_response(state, auth, req.same_user_only).await
        }
        "/tunnel/routes/revoke" => {
            #[derive(Deserialize)]
            struct Req {
                route_id: String,
            }
            let req: Req = match decode_payload(payload) {
                Ok(v) => v,
                Err(r) => return r,
            };
            match state.store.revoke_tunnel_route(auth, &req.route_id) {
                Ok(route) => {
                    state.tunnel_registry.drop_route(&req.route_id).await;
                    Json(json!({ "ok": true, "route": route })).into_response()
                }
                Err(e) => store_err_response(e),
            }
        }
        "/tunnel/pair/create" => {
            let input: CreateTunnelPairingInput = match decode_payload(payload) {
                Ok(v) => v,
                Err(r) => return r,
            };
            match state.store.create_tunnel_pairing(auth, input) {
                Ok((code, pairing)) => {
                    Json(json!({ "ok": true, "code": code, "pairing": pairing })).into_response()
                }
                Err(e) => store_err_response(e),
            }
        }
        "/tunnel/im/bind" => {
            let input: UpsertImBridgeBindingInput = match decode_payload(payload) {
                Ok(v) => v,
                Err(r) => return r,
            };
            match state.store.upsert_im_bridge_binding(auth, input) {
                Ok(binding) => Json(json!({ "ok": true, "binding": binding })).into_response(),
                Err(e) => store_err_response(e),
            }
        }
        "/push/register" => {
            let input: RegisterPushSubscriptionInput = match decode_payload(payload) {
                Ok(v) => v,
                Err(r) => return r,
            };
            match state.store.register_push_subscription(auth, input) {
                Ok(subscription) => {
                    Json(json!({ "ok": true, "subscription": subscription })).into_response()
                }
                Err(e) => store_err_response(e),
            }
        }
        "/push/send" => {
            #[derive(Deserialize)]
            struct Req {
                route_id: Option<String>,
                envelope: PushRelayEnvelope,
            }
            let req: Req = match decode_payload(payload) {
                Ok(v) => v,
                Err(r) => return r,
            };
            let subs = match state
                .store
                .list_push_subscriptions(auth, req.route_id.as_deref())
            {
                Ok(s) => s,
                Err(e) => return store_err_response(e),
            };
            match state.push_relay.relay_blind(&req.envelope, &subs).await {
                Ok(report) => Json(json!({ "ok": true, "report": report })).into_response(),
                Err(err) => json_error(StatusCode::BAD_REQUEST, err),
            }
        }
        "/push/clear" => {
            #[derive(Deserialize)]
            struct Req {
                dedup_key: String,
            }
            let req: Req = match decode_payload(payload) {
                Ok(v) => v,
                Err(r) => return r,
            };
            state.push_relay.clear_dedup(&req.dedup_key).await;
            Json(json!({ "ok": true, "dedup_key": req.dedup_key })).into_response()
        }
        _ => json_error(
            StatusCode::NOT_FOUND,
            format!("unknown GEPO operation: {path}"),
        ),
    }
}

async fn list_routes_response(
    state: &HubState,
    auth: &AuthContext,
    same_user_only: bool,
) -> Response {
    match state.store.list_tunnel_routes(auth, same_user_only) {
        Ok(mut routes) => {
            for r in &mut routes {
                if state.tunnel_registry.is_online(&r.route_id).await && r.revoked_at.is_none() {
                    r.status = "online".to_owned();
                } else if r.revoked_at.is_some() {
                    r.status = "revoked".to_owned();
                } else {
                    r.status = "offline".to_owned();
                }
            }
            Json(json!({ "ok": true, "routes": routes })).into_response()
        }
        Err(e) => store_err_response(e),
    }
}

async fn tunnel_node_ws_handler(
    ws: WebSocketUpgrade,
    State(state): State<HubState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let auth = match authenticate_headers_or_query(&state.store, &headers, &query) {
        Ok(a) => a,
        Err(r) => return r,
    };
    let route_id = query.get("route_id").cloned();
    let public_base = state.public_base_url.clone();
    let registry = state.tunnel_registry.clone();
    let store = state.store.clone();
    ws.on_upgrade(move |socket| {
        handle_node_ws(socket, auth, route_id, public_base, registry, store)
    })
}

async fn tunnel_nodes_handler(
    State(state): State<HubState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let auth = match authenticate_headers_or_query(&state.store, &headers, &query) {
        Ok(a) => a,
        Err(r) => return r,
    };
    let same_user_only = query.get("same_user_only").is_none_or(|v| v != "false");
    list_routes_response(&state, &auth, same_user_only).await
}

async fn tunnel_proxy_root_handler(
    State(state): State<HubState>,
    Path(route_id): Path<String>,
    req: Request,
) -> Response {
    let query_suffix = req
        .uri()
        .query()
        .map(|q| format!("/?{q}"))
        .unwrap_or_else(|| "/".to_owned());
    dispatch_tunnel_proxy_request(state, route_id, query_suffix, req).await
}

async fn tunnel_proxy_path_handler(
    State(state): State<HubState>,
    Path((route_id, path)): Path<(String, String)>,
    req: Request,
) -> Response {
    let norm = format!("/{}", path.trim_start_matches('/'));
    let forward_path = match req.uri().query() {
        Some(q) => format!("{norm}?{q}"),
        None => norm,
    };
    dispatch_tunnel_proxy_request(state, route_id, forward_path, req).await
}

async fn dispatch_tunnel_proxy_request(
    state: HubState,
    route_id: String,
    forward_path: String,
    req: Request,
) -> Response {
    let (mut parts, body) = req.into_parts();
    let is_ws = parts
        .headers
        .get(header::UPGRADE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));
    if is_ws {
        return match WebSocketUpgrade::from_request_parts(&mut parts, &state).await {
            Ok(ws_upgrade) => {
                proxy_ws_upgrade(
                    ws_upgrade,
                    route_id,
                    forward_path,
                    parts.headers,
                    state.tunnel_registry.clone(),
                    state.store.clone(),
                )
                .await
            }
            Err(err) => err.into_response(),
        };
    }

    let bytes = match axum::body::to_bytes(body, 16 * 1024 * 1024).await {
        Ok(b) => b,
        Err(_) => {
            return json_error(
                StatusCode::PAYLOAD_TOO_LARGE,
                "request body too large".to_owned(),
            );
        }
    };
    proxy_http_request(
        route_id,
        forward_path,
        parts.method,
        parts.headers,
        bytes,
        state.tunnel_registry,
        state.store,
    )
    .await
}

async fn tunnel_im_dispatch_handler(
    State(state): State<HubState>,
    headers: HeaderMap,
    Json(req): Json<ImDispatchRequest>,
) -> Response {
    let auth = match authenticate_headers(&state.store, &headers) {
        Ok(a) => a,
        Err(r) => return r,
    };
    match dispatch_im_command(&auth, req, &state.tunnel_registry, &state.store).await {
        Ok(resp) => Json(json!({ "ok": true, "dispatch": resp })).into_response(),
        Err(err) => json_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn tunnel_im_action_handler(
    State(state): State<HubState>,
    headers: HeaderMap,
    Json(req): Json<ImActionRequest>,
) -> Response {
    let auth = match authenticate_headers(&state.store, &headers) {
        Ok(a) => a,
        Err(r) => return r,
    };
    match dispatch_im_action(&auth, req, &state.tunnel_registry, &state.store).await {
        Ok(resp) => Json(json!({ "ok": true, "dispatch": resp })).into_response(),
        Err(err) => json_error(StatusCode::BAD_REQUEST, err),
    }
}

fn handle_mdp_schemas(payload: Value) -> Response {
    #[derive(Default, Deserialize)]
    struct Req {
        name: Option<String>,
    }
    let req: Req = match decode_payload(payload) {
        Ok(v) => v,
        Err(r) => return r,
    };
    if let Some(name) = req.name {
        return match get_schema_source(&name) {
            Some(src) => {
                Json(json!({ "ok": true, "name": name, "schema_mdp": src })).into_response()
            }
            None => json_error(StatusCode::NOT_FOUND, format!("unknown schema: {name}")),
        };
    }
    Json(json!({ "ok": true, "schemas": list_schemas() })).into_response()
}

fn handle_mdp_validate(payload: Value) -> Response {
    #[derive(Deserialize)]
    struct Req {
        schema_name: String,
        mdp_text: String,
    }
    let req: Req = match decode_payload(payload) {
        Ok(v) => v,
        Err(r) => return r,
    };
    match validate_mdp_document(&req.schema_name, &req.mdp_text) {
        Ok(report) => Json(json!({ "ok": true, "report": report })).into_response(),
        Err(err) => json_error(StatusCode::BAD_REQUEST, err),
    }
}

fn handle_mdp_encode_envelope(payload: Value) -> Response {
    #[derive(Deserialize)]
    struct Req {
        headline: String,
        summary: Option<String>,
        envelope: CollabEnvelope,
    }
    let req: Req = match decode_payload(payload) {
        Ok(v) => v,
        Err(r) => return r,
    };
    match encode_im_message(&req.headline, req.summary.as_deref(), &req.envelope) {
        Ok(message) => Json(json!({ "ok": true, "message": message })).into_response(),
        Err(err) => json_error(StatusCode::BAD_REQUEST, err.to_string()),
    }
}

fn handle_mdp_parse_envelope(payload: Value) -> Response {
    #[derive(Deserialize)]
    struct Req {
        message: String,
    }
    let req: Req = match decode_payload(payload) {
        Ok(v) => v,
        Err(r) => return r,
    };
    match parse_im_message(&req.message) {
        Some(parsed) => Json(json!({ "ok": true, "parsed": parsed })).into_response(),
        None => json_error(
            StatusCode::BAD_REQUEST,
            "message does not contain a valid # Collab MDP/1.1 section".to_owned(),
        ),
    }
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    State(state): State<HubState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let token = extract_bearer(&headers).or_else(|| query.get("token").cloned());
    let Some(raw_token) = token else {
        return json_error(StatusCode::UNAUTHORIZED, "missing bearer token".to_owned());
    };
    let auth = match state.store.verify_token(&raw_token) {
        Ok(a) => a,
        Err(e) => return store_err_response(e),
    };
    let rx = state.events_tx.subscribe();
    ws.on_upgrade(move |socket| run_ws_loop(socket, auth, rx))
}

async fn run_ws_loop(
    mut socket: WebSocket,
    auth: AuthContext,
    mut rx: broadcast::Receiver<CollabEvent>,
) {
    let welcome = json!({
        "type": "hello",
        "team_id": auth.team_id,
        "user_id": auth.user_id,
    });
    if socket
        .send(Message::Text(welcome.to_string().into()))
        .await
        .is_err()
    {
        return;
    }

    loop {
        tokio::select! {
            recv = rx.recv() => {
                match recv {
                    Ok(ev) => {
                        if !auth.is_admin && ev.team_id != auth.team_id {
                            continue;
                        }
                        let payload = json!({ "type": "event", "event": ev });
                        if socket.send(Message::Text(payload.to_string().into())).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
            incoming = socket.recv() => {
                match incoming {
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Ok(Message::Ping(p))) => {
                        if socket.send(Message::Pong(p)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(_)) => {}
                    Some(Err(_)) => break,
                }
            }
        }
    }
}

async fn view_process_html(
    State(state): State<HubState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let auth = match authenticate_headers_or_query(&state.store, &headers, &query) {
        Ok(a) => a,
        Err(r) => return r,
    };
    let viewer = query.get("actor_id").map(String::as_str);
    let proc_rec = match state.store.get_process(&auth, &id, viewer) {
        Ok(p) => p,
        Err(e) => return store_err_response(e),
    };
    let mut steps_html = String::new();
    for s in &proc_rec.steps {
        steps_html.push_str(&format!(
            "<li><strong>#{} {}</strong> <code>{:?}</code><div>{}</div></li>",
            s.seq,
            escape_html(&s.title),
            s.status,
            escape_html(s.detail.as_deref().unwrap_or("")),
        ));
    }
    let html = format!(
        "<!doctype html><html><head><meta charset=\"utf-8\"><title>{}</title><style>body{{font-family:-apple-system,sans-serif;max-width:760px;margin:32px auto;padding:0 16px;line-height:1.6}}code{{background:#f3f4f6;padding:2px 6px;border-radius:4px}}</style></head><body><h1>{}</h1><p><strong>Owner:</strong> <code>{}</code> | <strong>State:</strong> <code>{}</code> | <strong>Visibility:</strong> <code>{:?}</code></p><p>{}</p><h2>Steps</h2><ol>{}</ol></body></html>",
        escape_html(&proc_rec.title),
        escape_html(&proc_rec.title),
        escape_html(&proc_rec.owner_actor),
        escape_html(&proc_rec.state),
        proc_rec.visibility,
        escape_html(&proc_rec.summary),
        steps_html,
    );
    Html(html).into_response()
}

async fn view_handoff_html(
    State(state): State<HubState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let auth = match authenticate_headers_or_query(&state.store, &headers, &query) {
        Ok(a) => a,
        Err(r) => return r,
    };
    let viewer = query.get("actor_id").map(String::as_str);
    let hof = match state.store.get_handoff(&auth, &id, viewer) {
        Ok(h) => h,
        Err(e) => return store_err_response(e),
    };
    let html = format!(
        "<!doctype html><html><head><meta charset=\"utf-8\"><title>{}</title><style>body{{font-family:-apple-system,sans-serif;max-width:760px;margin:32px auto;padding:0 16px;line-height:1.6}}code{{background:#f3f4f6;padding:2px 6px;border-radius:4px}}</style></head><body><h1>{}</h1><p><strong>From:</strong> <code>{}</code> | <strong>To:</strong> <code>{}</code> | <strong>State:</strong> <code>{:?}</code></p><p>{}</p><p><strong>Repo:</strong> <code>{}</code> | <strong>Branch:</strong> <code>{}</code></p></body></html>",
        escape_html(&hof.title),
        escape_html(&hof.title),
        escape_html(&hof.from_actor),
        escape_html(hof.to_actor.as_deref().unwrap_or("open")),
        hof.state,
        escape_html(&hof.summary),
        escape_html(hof.repo_hint.as_deref().unwrap_or("-")),
        escape_html(hof.branch_hint.as_deref().unwrap_or("-")),
    );
    Html(html).into_response()
}

#[allow(clippy::result_large_err)]
fn authenticate_headers(store: &CollabStore, headers: &HeaderMap) -> Result<AuthContext, Response> {
    let token = extract_bearer(headers).ok_or_else(|| {
        json_error(
            StatusCode::UNAUTHORIZED,
            "missing Authorization Bearer token".to_owned(),
        )
    })?;
    store.verify_token(&token).map_err(store_err_response)
}

#[allow(clippy::result_large_err)]
fn authenticate_headers_or_query(
    store: &CollabStore,
    headers: &HeaderMap,
    query: &HashMap<String, String>,
) -> Result<AuthContext, Response> {
    let token = extract_bearer(headers)
        .or_else(|| query.get("token").cloned())
        .ok_or_else(|| json_error(StatusCode::UNAUTHORIZED, "missing bearer token".to_owned()))?;
    store.verify_token(&token).map_err(store_err_response)
}

fn extract_bearer(headers: &HeaderMap) -> Option<String> {
    let raw = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix("Bearer ") {
        return Some(rest.trim().to_owned());
    }
    if let Some(rest) = trimmed.strip_prefix("bearer ") {
        return Some(rest.trim().to_owned());
    }
    None
}

#[allow(clippy::result_large_err)]
fn decode_payload<T: serde::de::DeserializeOwned>(payload: Value) -> Result<T, Response> {
    serde_json::from_value(payload).map_err(|err| {
        json_error(
            StatusCode::BAD_REQUEST,
            format!("invalid request body: {err}"),
        )
    })
}

fn markdown_response(body: String) -> Response {
    let mut resp = (StatusCode::OK, body).into_response();
    if let Ok(val) = HeaderValue::from_str("text/markdown; charset=utf-8") {
        resp.headers_mut().insert(header::CONTENT_TYPE, val);
    }
    resp
}

fn json_error(status: StatusCode, error: String) -> Response {
    (status, Json(json!({ "ok": false, "error": error }))).into_response()
}

fn store_err_response(err: StoreError) -> Response {
    let status = match &err {
        StoreError::Unauthorized(_) => StatusCode::UNAUTHORIZED,
        StoreError::Forbidden(_) => StatusCode::FORBIDDEN,
        StoreError::NotFound(_) => StatusCode::NOT_FOUND,
        StoreError::Conflict(_) => StatusCode::CONFLICT,
        StoreError::InvalidInput(_) | StoreError::Json(_) => StatusCode::BAD_REQUEST,
        StoreError::Db(_) => StatusCode::INTERNAL_SERVER_ERROR,
    };
    json_error(status, err.to_string())
}

fn escape_html(input: &str) -> String {
    input
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    fn test_app() -> (Router, String) {
        let store = CollabStore::open_in_memory().expect("open store");
        store
            .seed_defaults(Some("bootstrap-admin-token"))
            .expect("seed defaults");
        let state = HubState::new(store, Some("https://collab.example.com".to_owned()));
        (build_router(state), "bootstrap-admin-token".to_owned())
    }

    async fn call_json(
        app: &Router,
        method: &str,
        uri: &str,
        token: Option<&str>,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let mut builder = Request::builder().method(method).uri(uri);
        if let Some(t) = token {
            builder = builder.header(header::AUTHORIZATION, format!("Bearer {t}"));
        }
        let req_body = match body {
            Some(v) => Body::from(v.to_string()),
            None => Body::empty(),
        };
        let req = builder.body(req_body).expect("build request");
        let resp = app.clone().oneshot(req).await.expect("oneshot");
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .expect("body bytes");
        let val = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()));
        (status, val)
    }

    #[tokio::test]
    async fn gepo_discovery_and_full_collab_workflow() {
        let (app, admin_tok) = test_app();

        // 1. GEPO discovery & directory index
        let (st, root_doc) = call_json(&app, "GET", "/?.gepo", None, None).await;
        assert_eq!(st, StatusCode::OK);
        let root_md = root_doc.as_str().expect("markdown text");
        assert!(root_md.contains("GEPO 0.2. Index of `/`"));
        assert!(root_md.contains("- `/actors` (directory)"));

        let (st, usage_doc) = call_json(&app, "GET", "/actors/register", None, None).await;
        assert_eq!(st, StatusCode::OK);
        assert!(
            usage_doc
                .as_str()
                .expect("usage md")
                .contains("POST `/actors/register`")
        );

        // 2. Register actor, create broadcast, claim it
        let (st, reg_resp) = call_json(
            &app,
            "POST",
            "/actors/register",
            Some(&admin_tok),
            Some(json!({
                "actor_id": "act_codex",
                "kind": "agent",
                "display_name": "Codex Worker",
                "provider": "codex",
                "capabilities": ["rust", "ts"],
                "state": "waiting_task"
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(reg_resp["actor"]["actor_id"], "act_codex");

        let (st, brd_resp) = call_json(
            &app,
            "POST",
            "/broadcasts/create",
            Some(&admin_tok),
            Some(json!({
                "from_actor": "act_codex",
                "title": "Build IM bridge card",
                "summary": "Render MDP collab message in Hacos"
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let brd_id = brd_resp["broadcast"]["broadcast_id"]
            .as_str()
            .expect("brd id")
            .to_owned();

        let (st, claim_resp) = call_json(
            &app,
            "POST",
            "/broadcasts/claim",
            Some(&admin_tok),
            Some(json!({ "broadcast_id": brd_id, "actor_id": "act_codex" })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(claim_resp["broadcast"]["state"], "claimed");

        // 3. Share process, upload redacted patch, create & accept handoff
        let (st, proc_resp) = call_json(
            &app,
            "POST",
            "/processes/share",
            Some(&admin_tok),
            Some(json!({
                "owner_actor": "act_codex",
                "title": "Build process",
                "summary": "Implementing Rust GEPO hub",
                "visibility": "team",
                "state": "working",
                "step_title": "Protocol done",
                "step_status": "done"
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let proc_id = proc_resp["process"]["process_id"]
            .as_str()
            .expect("proc id")
            .to_owned();

        let (st, art_resp) = call_json(
            &app,
            "POST",
            "/artifacts/upload",
            Some(&admin_tok),
            Some(json!({
                "owner_actor": "act_codex",
                "kind": "git_patch",
                "title": "patch.diff",
                "visibility": "team",
                "body": "diff --git a/src/lib.rs b/src/lib.rs\n+// ok\n"
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let art_id = art_resp["artifact"]["artifact_id"]
            .as_str()
            .expect("art id")
            .to_owned();

        let (st, hof_resp) = call_json(
            &app,
            "POST",
            "/handoffs/create",
            Some(&admin_tok),
            Some(json!({
                "from_actor": "act_codex",
                "title": "Review PR patch",
                "summary": "Ready for UI hookup",
                "visibility": "team",
                "patch_artifact_id": art_id,
                "process_id": proc_id
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let hof_id = hof_resp["handoff"]["handoff_id"]
            .as_str()
            .expect("hof id")
            .to_owned();

        let (st, acc_resp) = call_json(
            &app,
            "POST",
            "/handoffs/accept",
            Some(&admin_tok),
            Some(json!({ "handoff_id": hof_id, "actor_id": "act_codex", "note": "On it" })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(acc_resp["handoff"]["state"], "accepted");
    }
}
