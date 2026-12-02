//! HTTP, SSE and WebSocket entry points for the authenticated workspace runtime.

mod webhook;

use std::{
    collections::{BTreeMap, BTreeSet},
    convert::Infallible,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use agent_engine::{AgentEngine, AgentSession, RequestContext};
use agent_protocol::{
    ChatScope, SessionId, Submission, SubmissionOp, TurnEventRecord, TurnId, WorkspacePolicy,
};
use axum::{
    Extension, Json, Router,
    body::Bytes,
    extract::{
        DefaultBodyLimit, Path, Query, Request, State,
        ws::{Message, WebSocketUpgrade},
    },
    http::{HeaderMap, StatusCode, header::AUTHORIZATION},
    middleware::{self, Next},
    response::{
        IntoResponse, Response, Sse,
        sse::{Event, KeepAlive},
    },
    routing::{get, post, put},
};
use domain_proto::BrandMetadata;
use federation_hub::PeerRouter;
use job_queue::{DynamicScheduleRegistry, ScheduleRequest};
use kb_gateway::{KnowledgeGateway, KnowledgePrincipal};
use personal_vault::ScopedExecutionBroker;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use shared_rooms::cloud::{CloudRoomError, CloudRooms, RoomPatch};
use state_store::{DatabaseError, StateDatabase};
use thiserror::Error;
use tokio::sync::broadcast::error::RecvError;
use tower_http::trace::TraceLayer;
use uuid::Uuid;
use zeroize::Zeroizing;

pub use webhook::WebhookVerifier;

#[derive(Debug, Error)]
pub enum GatewayError {
    #[error("invalid request")]
    Invalid,
    #[error("authorization required")]
    Unauthorized,
    #[error("operation outside the authenticated scope")]
    Denied,
    #[error("record conflicts with current state")]
    Conflict,
    #[error("workspace service is unavailable")]
    Unavailable,
    #[error("workspace operation failed")]
    Storage,
}

impl IntoResponse for GatewayError {
    fn into_response(self) -> Response {
        let status = match self {
            Self::Invalid => StatusCode::BAD_REQUEST,
            Self::Unauthorized => StatusCode::UNAUTHORIZED,
            Self::Denied => StatusCode::FORBIDDEN,
            Self::Conflict => StatusCode::CONFLICT,
            Self::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
            Self::Storage => StatusCode::INTERNAL_SERVER_ERROR,
        };
        (status, Json(json!({"error":self.to_string()}))).into_response()
    }
}

#[derive(Clone)]
pub struct GatewayPrincipal {
    pub id: String,
    pub chat: ChatScope,
    pub workspace: WorkspacePolicy,
    pub profiles: BTreeSet<String>,
}

pub struct AccessRegistry(BTreeMap<[u8; 32], GatewayPrincipal>);

impl AccessRegistry {
    pub fn new(entries: Vec<(Zeroizing<String>, GatewayPrincipal)>) -> Result<Self, GatewayError> {
        let mut principals = BTreeMap::new();
        for (token, principal) in entries {
            if !(32..=512).contains(&token.len())
                || token.bytes().any(|byte| !byte.is_ascii_graphic())
                || principal.id.trim().is_empty()
                || principal.profiles.is_empty()
                || principals
                    .insert(Sha256::digest(token.as_bytes()).into(), principal)
                    .is_some()
            {
                return Err(GatewayError::Invalid);
            }
        }
        Ok(Self(principals))
    }

    fn resolve(&self, headers: &HeaderMap) -> Option<GatewayPrincipal> {
        let token = headers
            .get(AUTHORIZATION)?
            .to_str()
            .ok()?
            .strip_prefix("Bearer ")?;
        if !(32..=512).contains(&token.len()) {
            return None;
        }
        let digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        self.0.get(&digest).cloned()
    }
}

pub struct GatewayServices {
    pub brand: BrandMetadata,
    pub database: StateDatabase,
    pub engine: Arc<AgentEngine>,
    pub access: AccessRegistry,
    pub webhooks: WebhookVerifier,
    pub rooms: CloudRooms,
    pub federation: Option<PeerRouter>,
    pub mcp: Option<(String, ChatScope, Router)>,
    pub knowledge: Option<Arc<KnowledgeGateway>>,
    pub execution: Option<Arc<ScopedExecutionBroker>>,
    pub schedules: Option<DynamicScheduleRegistry>,
}

#[derive(Clone)]
pub struct ApiGateway(Arc<GatewayServices>);

impl ApiGateway {
    pub fn new(services: GatewayServices) -> Self {
        Self(Arc::new(services))
    }

    pub fn router(&self) -> Router {
        let mut public = Router::new()
            .route("/health", get(health))
            .route("/webhooks/{channel}", post(webhook))
            .with_state(self.clone());
        let mut protected = Router::new()
            .route("/runtime/{session}/turns", post(turn))
            .route("/runtime/{session}/events", get(events))
            .route("/runtime/{session}/ws", get(websocket))
            .route("/runtime/{session}/submissions", post(submit))
            .route("/rooms", post(create_room))
            .route("/rooms/{room}", get(read_room).patch(patch_room))
            .route("/rooms/{room}/events", get(room_events))
            .route("/rooms/{room}/members", put(add_member))
            .route("/personal/execute", post(execute))
            .route("/personal/credentials", put(store_credential))
            .route("/schedules", get(schedules).post(save_schedule))
            .with_state(self.clone());
        if let Some(knowledge) = &self.0.knowledge {
            public = public.merge(knowledge.callback_route());
            protected = protected.nest("/knowledge", knowledge.protected_routes());
        }
        if let Some((owner, chat, route)) = &self.0.mcp {
            protected = protected.merge(route.clone().layer(middleware::from_fn_with_state(
                (owner.clone(), chat.clone()),
                require_mcp_owner,
            )));
        }
        if let Some(federation) = &self.0.federation {
            public = public.merge(federation.clone().router());
        }
        public
            .merge(
                protected.route_layer(middleware::from_fn_with_state(self.clone(), authenticate)),
            )
            .layer(DefaultBodyLimit::max(256 * 1024))
            .layer(TraceLayer::new_for_http())
    }

    async fn session(
        &self,
        principal: &GatewayPrincipal,
        id: String,
        profile: &str,
    ) -> Result<Arc<AgentSession>, GatewayError> {
        if !principal.profiles.contains(profile) {
            return Err(GatewayError::Denied);
        }
        let id = SessionId(id);
        self.0
            .database
            .bind_session(&id, &principal.chat, profile, now_i64())
            .await
            .map_err(database_error)?;
        self.0
            .engine
            .open_session(
                id,
                profile,
                principal.workspace.clone(),
                principal.chat.clone(),
            )
            .await
            .map_err(|_| GatewayError::Conflict)
    }
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn now_i64() -> i64 {
    i64::try_from(now()).unwrap_or(i64::MAX)
}

fn database_error(error: DatabaseError) -> GatewayError {
    match error {
        DatabaseError::Invalid => GatewayError::Invalid,
        DatabaseError::Denied => GatewayError::Denied,
        DatabaseError::Conflict => GatewayError::Conflict,
        _ => GatewayError::Storage,
    }
}

fn room_error(error: CloudRoomError) -> GatewayError {
    match error {
        CloudRoomError::Invalid => GatewayError::Invalid,
        CloudRoomError::Denied => GatewayError::Denied,
        CloudRoomError::Conflict => GatewayError::Conflict,
        _ => GatewayError::Storage,
    }
}

async fn authenticate(
    State(gateway): State<ApiGateway>,
    mut request: Request,
    next: Next,
) -> Result<Response, GatewayError> {
    let principal = gateway
        .0
        .access
        .resolve(request.headers())
        .ok_or(GatewayError::Unauthorized)?;
    request
        .extensions_mut()
        .insert(KnowledgePrincipal(principal.id.clone()));
    request.extensions_mut().insert(principal);
    Ok(next.run(request).await)
}

async fn require_mcp_owner(
    State((owner, chat)): State<(String, ChatScope)>,
    Extension(principal): Extension<GatewayPrincipal>,
    request: Request,
    next: Next,
) -> Result<Response, GatewayError> {
    if owner != principal.id || chat != principal.chat {
        return Err(GatewayError::Denied);
    }
    Ok(next.run(request).await)
}

async fn health(State(gateway): State<ApiGateway>) -> Json<Value> {
    Json(json!({"ok":true,"service":gateway.0.brand.server_bin}))
}

async fn webhook(
    State(gateway): State<ApiGateway>,
    Path(channel): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<(StatusCode, Json<Value>), GatewayError> {
    let accepted = gateway
        .0
        .webhooks
        .receive(&gateway.0.database, &channel, &headers, &body, now())
        .await?;
    Ok((StatusCode::ACCEPTED, Json(json!({"accepted":accepted}))))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TurnRequest {
    profile: String,
    text: String,
}

#[tracing::instrument(name = "runtime.turn", skip_all, fields(session = %id))]
async fn turn(
    State(gateway): State<ApiGateway>,
    Extension(principal): Extension<GatewayPrincipal>,
    Path(id): Path<String>,
    Json(input): Json<TurnRequest>,
) -> Result<Json<Vec<TurnEventRecord>>, GatewayError> {
    let session = gateway.session(&principal, id, &input.profile).await?;
    let turn_id = TurnId(Uuid::new_v4());
    let result = gateway
        .0
        .engine
        .run_turn(&session, turn_id, input.text, RequestContext::default())
        .await;
    let mut collected = Vec::new();
    for event in gateway
        .0
        .engine
        .replay(&session, 0)
        .await
        .map_err(|_| GatewayError::Storage)?
    {
        gateway
            .0
            .database
            .record_event(&principal.chat, &event)
            .await
            .map_err(database_error)?;
        if event.turn_id == turn_id {
            collected.push(event);
        }
    }
    if collected.is_empty() && result.is_err() {
        return Err(GatewayError::Conflict);
    }
    Ok(Json(collected))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SubmissionRequest {
    profile: String,
    operation: SubmissionOp,
}

async fn submit(
    State(gateway): State<ApiGateway>,
    Extension(principal): Extension<GatewayPrincipal>,
    Path(id): Path<String>,
    Json(input): Json<SubmissionRequest>,
) -> Result<StatusCode, GatewayError> {
    if matches!(input.operation, SubmissionOp::Start { .. }) {
        return Err(GatewayError::Invalid);
    }
    let session = gateway.session(&principal, id, &input.profile).await?;
    gateway
        .0
        .engine
        .submit(
            &session,
            Submission {
                session_id: session.id().clone(),
                operation: input.operation,
            },
            RequestContext::default(),
        )
        .await
        .map_err(|_| GatewayError::Conflict)?;
    Ok(StatusCode::ACCEPTED)
}

#[derive(Deserialize)]
struct EventQuery {
    profile: String,
    #[serde(default)]
    after: u64,
}

async fn event_feed(
    gateway: ApiGateway,
    principal: GatewayPrincipal,
    id: String,
    query: EventQuery,
) -> Result<
    (
        Vec<TurnEventRecord>,
        tokio::sync::broadcast::Receiver<TurnEventRecord>,
        Arc<AgentSession>,
    ),
    GatewayError,
> {
    let session = gateway.session(&principal, id, &query.profile).await?;
    let receiver = session.subscribe();
    let history = gateway
        .0
        .engine
        .replay(&session, query.after)
        .await
        .map_err(|_| GatewayError::Storage)?;
    Ok((history, receiver, session))
}

async fn events(
    State(gateway): State<ApiGateway>,
    Extension(principal): Extension<GatewayPrincipal>,
    Path(id): Path<String>,
    Query(query): Query<EventQuery>,
) -> Result<Response, GatewayError> {
    let after = query.after;
    let (history, mut receiver, session) = event_feed(gateway, principal, id, query).await?;
    let events = async_stream::stream! {
        let _session = session;
        let mut seen = after;
        for entry in history {
            seen = entry.seq;
            if let Ok(event) = Event::default().id(seen.to_string()).json_data(entry) {
                yield Ok::<_,Infallible>(event);
            }
        }
        while let Ok(entry) = receiver.recv().await {
            if entry.seq <= seen { continue; }
            seen = entry.seq;
            if let Ok(event) = Event::default().id(seen.to_string()).json_data(entry) {
                yield Ok::<_,Infallible>(event);
            }
        }
    };
    Ok(Sse::new(events)
        .keep_alive(KeepAlive::default())
        .into_response())
}

async fn websocket(
    State(gateway): State<ApiGateway>,
    Extension(principal): Extension<GatewayPrincipal>,
    Path(id): Path<String>,
    Query(query): Query<EventQuery>,
    upgrade: WebSocketUpgrade,
) -> Result<Response, GatewayError> {
    let after = query.after;
    let (history, mut receiver, session) = event_feed(gateway, principal, id, query).await?;
    Ok(upgrade
        .on_upgrade(move |mut socket| async move {
            let _session = session;
            let mut seen = after;
            for event in history {
                seen = event.seq;
                let Ok(encoded) = serde_json::to_string(&event) else {
                    return;
                };
                if socket.send(Message::Text(encoded.into())).await.is_err() {
                    return;
                }
            }
            loop {
                tokio::select! {
                    event = receiver.recv() => match event {
                        Ok(entry) if entry.seq > seen => {
                            seen = entry.seq;
                            let Ok(encoded) = serde_json::to_string(&entry) else { break; };
                            if socket.send(Message::Text(encoded.into())).await.is_err() { break; }
                        }
                        Ok(_) => {}
                        Err(RecvError::Closed | RecvError::Lagged(_)) => break,
                    },
                    input = socket.recv() => match input {
                        None | Some(Ok(Message::Close(_))) | Some(Err(_)) => break,
                        _ => {}
                    }
                }
            }
        })
        .into_response())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateRoom {
    title: String,
}

async fn create_room(
    State(gateway): State<ApiGateway>,
    Extension(principal): Extension<GatewayPrincipal>,
    Json(input): Json<CreateRoom>,
) -> Result<Json<Value>, GatewayError> {
    let room = gateway
        .0
        .rooms
        .create(&principal.id, &input.title, now_i64())
        .await
        .map_err(room_error)?;
    Ok(Json(json!(room)))
}

async fn read_room(
    State(gateway): State<ApiGateway>,
    Extension(principal): Extension<GatewayPrincipal>,
    Path(id): Path<String>,
) -> Result<Json<Value>, GatewayError> {
    Ok(Json(json!(
        gateway
            .0
            .rooms
            .read(&principal.id, &id)
            .await
            .map_err(room_error)?
    )))
}

async fn patch_room(
    State(gateway): State<ApiGateway>,
    Extension(principal): Extension<GatewayPrincipal>,
    Path(id): Path<String>,
    Json(input): Json<RoomPatch>,
) -> Result<Json<Value>, GatewayError> {
    Ok(Json(json!(
        gateway
            .0
            .rooms
            .patch(&principal.id, &id, input, now_i64())
            .await
            .map_err(room_error)?
    )))
}

#[derive(Deserialize)]
struct RoomEvents {
    #[serde(default)]
    after: i64,
}

async fn room_events(
    State(gateway): State<ApiGateway>,
    Extension(principal): Extension<GatewayPrincipal>,
    Path(id): Path<String>,
    Query(query): Query<RoomEvents>,
) -> Result<Json<Value>, GatewayError> {
    Ok(Json(json!(
        gateway
            .0
            .rooms
            .events(&principal.id, &id, query.after)
            .await
            .map_err(room_error)?
    )))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RoomMember {
    principal: String,
    role: String,
}

async fn add_member(
    State(gateway): State<ApiGateway>,
    Extension(principal): Extension<GatewayPrincipal>,
    Path(id): Path<String>,
    Json(input): Json<RoomMember>,
) -> Result<StatusCode, GatewayError> {
    gateway
        .0
        .rooms
        .set_member(&principal.id, &id, &input.principal, &input.role, now_i64())
        .await
        .map_err(room_error)?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PersonalWork {
    channel: String,
    webhook_event: String,
    credential_kind: String,
    credential_id: String,
    operation: String,
    input: Value,
}

async fn execute(
    State(gateway): State<ApiGateway>,
    Extension(principal): Extension<GatewayPrincipal>,
    Json(work): Json<PersonalWork>,
) -> Result<Json<Value>, GatewayError> {
    let broker = gateway
        .0
        .execution
        .as_ref()
        .ok_or(GatewayError::Unavailable)?;
    let now = now();
    let proof = gateway
        .0
        .webhooks
        .proof(&principal, &work.channel, &work.webhook_event, now)?;
    let outcome = broker
        .run(
            &proof,
            now,
            &work.credential_kind,
            &work.credential_id,
            &work.operation,
            work.input,
        )
        .await
        .map_err(|error| match error {
            personal_vault::VaultError::Denied | personal_vault::VaultError::Missing => {
                GatewayError::Denied
            }
            personal_vault::VaultError::Invalid => GatewayError::Invalid,
            _ => GatewayError::Storage,
        })?;
    Ok(Json(outcome))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CredentialInput {
    channel: String,
    webhook_event: String,
    credential_kind: String,
    credential_id: String,
    credential: String,
}

async fn store_credential(
    State(gateway): State<ApiGateway>,
    Extension(principal): Extension<GatewayPrincipal>,
    Json(input): Json<CredentialInput>,
) -> Result<StatusCode, GatewayError> {
    let broker = gateway
        .0
        .execution
        .as_ref()
        .ok_or(GatewayError::Unavailable)?;
    let now = now();
    let proof = gateway
        .0
        .webhooks
        .proof(&principal, &input.channel, &input.webhook_event, now)?;
    broker
        .store(
            &proof,
            now,
            &input.credential_kind,
            &input.credential_id,
            Zeroizing::new(input.credential.into_bytes()),
        )
        .await
        .map_err(|error| match error {
            personal_vault::VaultError::Denied => GatewayError::Denied,
            personal_vault::VaultError::Invalid => GatewayError::Invalid,
            _ => GatewayError::Storage,
        })?;
    Ok(StatusCode::NO_CONTENT)
}

async fn schedules(
    State(gateway): State<ApiGateway>,
    Extension(principal): Extension<GatewayPrincipal>,
) -> Result<Json<Value>, GatewayError> {
    let schedules = gateway
        .0
        .schedules
        .as_ref()
        .ok_or(GatewayError::Unavailable)?;
    let entries = schedules
        .list(&principal.chat)
        .await
        .map_err(|_| GatewayError::Denied)?;
    Ok(Json(json!(entries)))
}

async fn save_schedule(
    State(gateway): State<ApiGateway>,
    Extension(principal): Extension<GatewayPrincipal>,
    Json(mut schedule): Json<ScheduleRequest>,
) -> Result<Json<Value>, GatewayError> {
    let schedules = gateway
        .0
        .schedules
        .as_ref()
        .ok_or(GatewayError::Unavailable)?;
    if schedule.kind != "curate_memory" {
        return Err(GatewayError::Denied);
    }
    schedule.payload = serde_json::to_value(&principal.chat).map_err(|_| GatewayError::Storage)?;
    let entry = schedules
        .save(&principal.chat, schedule, now_i64())
        .await
        .map_err(|error| match error {
            job_queue::QueueError::Denied => GatewayError::Denied,
            job_queue::QueueError::Invalid => GatewayError::Invalid,
            _ => GatewayError::Storage,
        })?;
    Ok(Json(json!(entry)))
}
