//! Unified local daemon (`hacosd`): owns SQLite WAL state, workspace sessions, local reader,
//! PTY daemon, control mesh, Lark optimistic queue, HTTP/SSE/WS routes, and 5+1 UDS sockets.

use std::convert::Infallible;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::extract::ws::{Message as WsMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{Extension, Path as AxPath, Query, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use channel_lark::{OptimisticMessageQueue, OptimisticSendStatus};
use control_mesh::adapters::{
    AdapterManager, AntigravityAdapter, ClaudeLocalAdapter, CodexAdapter, CursorAdapter,
    ExternalProvider, KimiDshPiAcpAdapter, OpenCodeAdapter, RegisteredEndpoint,
};
use control_mesh::server::auth::ClientPrincipal;
use control_mesh::server::router::UdsLocalOrigin;
use control_mesh::server::uds::UdsServerHandle;
use control_mesh::server::{
    MeshAuthPolicy, MeshServerState, build_mesh_router, start_im_uds_server,
    start_mesh_uds_server,
};
use control_mesh::store::MeshStore;
use domain_proto::{BRAND, cors_origins_from_env, is_allowed_cors_origin};
use domain_proto::generated_api::{
    FilePreviewRequest, ImActionRequest, PermissionReply, QuestionReply, SCHEMA_DIGEST, TurnRequest,
};
use futures_util::{SinkExt, StreamExt};
use local_reader::{LocalReader, ReaderError};
use pty_daemon::{ProcessMode, PtyError, PtyManager, PtySpawnSpec};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tower_http::cors::{AllowHeaders, AllowMethods, AllowOrigin, CorsLayer};
use workspace_session::{
    CreateSessionInput, SessionError, WorkspaceSessionManager, WorkspaceStore,
};

#[derive(Debug, Clone)]
pub struct HacosdConfig {
    pub data_dir: PathBuf,
    pub listen: String,
    pub token: Option<String>,
    pub hub_url: Option<String>,
    pub hub_token: Option<String>,
}

#[derive(Debug, Clone)]
pub struct SocketPaths {
    pub mesh_sock: PathBuf,
    pub control_sock: PathBuf,
    pub im_sock: PathBuf,
    pub browser_sock: PathBuf,
    pub room_sock: PathBuf,
    pub model_sock: PathBuf,
    pub info_path: PathBuf,
}

impl SocketPaths {
    pub fn from_data_dir(data_dir: &Path) -> Self {
        let state_dir = data_dir.join("state");
        let desktop_dir = data_dir.join("desktop");
        Self {
            mesh_sock: state_dir.join("mesh.sock"),
            control_sock: desktop_dir.join("control.sock"),
            im_sock: desktop_dir.join("im.sock"),
            browser_sock: desktop_dir.join("browser.sock"),
            room_sock: desktop_dir.join("room.sock"),
            model_sock: desktop_dir.join("model.sock"),
            info_path: state_dir.join("daemon.json"),
        }
    }
}

pub struct HacosdApp {
    pub state: Arc<DaemonState>,
    pub local_addr: SocketAddr,
    pub url: String,
    pub sockets: SocketPaths,
    pub token: String,
    http_shutdown: Option<oneshot::Sender<()>>,
    http_task: Option<JoinHandle<()>>,
    uds_handles: Vec<UdsServerHandle>,
}

impl HacosdApp {
    pub async fn shutdown(mut self) {
        if let Some(tx) = self.http_shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(task) = self.http_task.take() {
            let _ = task.await;
        }
        for handle in self.uds_handles.drain(..) {
            handle.shutdown().await;
        }
        self.state.mesh.lark.shutdown().await;
        self.state.mesh.inline_tasks.close_all();
        self.state.rooms.dispose().await;
        self.state.collab.shutdown().await;
    }
}

pub struct DaemonState {
    pub data_dir: PathBuf,
    pub mesh: Arc<MeshServerState>,
    pub sessions: Arc<WorkspaceSessionManager>,
    pub pty: PtyManager,
    pub im_queue: OptimisticMessageQueue,
    pub collab: Arc<collab_client::CollabService>,
    pub rooms: Arc<shared_rooms::RoomService>,
    pub sockets: SocketPaths,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ConfiguredMeshEndpoint {
    provider: ExternalProvider,
    instance_id: String,
    pid: u32,
    endpoint_url: String,
    #[serde(default)]
    supports_mid_turn_steer: bool,
    #[serde(default)]
    instance_epoch_override: Option<i64>,
}

async fn load_configured_mesh_endpoints(
    data_dir: &Path,
    adapters: &AdapterManager,
) -> anyhow::Result<()> {
    let path = data_dir.join("mesh-endpoints.json");
    if !path.is_file() {
        return Ok(());
    }
    let raw = std::fs::read_to_string(&path)?;
    let entries: Vec<ConfiguredMeshEndpoint> = serde_json::from_str(&raw)?;
    for entry in entries {
        adapters
            .register_endpoint(
                entry.provider,
                RegisteredEndpoint {
                    instance_id: entry.instance_id,
                    pid: entry.pid,
                    endpoint_url: entry.endpoint_url,
                    supports_mid_turn_steer: entry.supports_mid_turn_steer,
                    instance_epoch_override: entry.instance_epoch_override,
                },
            )
            .await?;
    }
    Ok(())
}

pub fn seed_mesh_store(data_dir: &Path) -> anyhow::Result<MeshStore> {
    let db_path = data_dir.join("mesh.sqlite");
    let store = MeshStore::open(&db_path)?;
    for tpl in control_mesh::rules::builtin_opening_templates() {
        store.upsert_opening_template(&control_mesh::store::OpeningTemplateRecord {
            template_id: tpl.template_id.to_string(),
            name: tpl.name.to_string(),
            category: tpl.category.to_string(),
            description: tpl.description.to_string(),
            instruction_markdown: tpl.instruction_markdown.to_string(),
            default_rules_json: serde_json::to_value(&tpl.default_rule_spec)?,
            updated_at: 0,
        })?;
    }
    Ok(store)
}

pub async fn start_hacosd(config: HacosdConfig) -> anyhow::Result<HacosdApp> {
    let store = seed_mesh_store(&config.data_dir)?;
    let ws_store = Arc::new(WorkspaceStore::open(&config.data_dir.join("workspace.sqlite"))?);
    let sessions = Arc::new(WorkspaceSessionManager::new(ws_store));
    let pty = PtyManager::new();
    let im_queue = OptimisticMessageQueue::new();

    let token = config
        .token
        .unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string());
    let auth = Arc::new(MeshAuthPolicy::with_admin_token(&token));
    let adapters = Arc::new(AdapterManager::new(store.clone()));
    let _hub_client = config
        .hub_url
        .as_deref()
        .filter(|u| !u.trim().is_empty())
        .zip(config.hub_token.as_deref().filter(|t| !t.trim().is_empty()))
        .map(|(url, tok)| Arc::new(collab_client::CollabHubClient::new(url, tok)));

    let timeout = Duration::from_secs(5);
    adapters
        .register_adapter(Arc::new(CodexAdapter::new(timeout)?))
        .await;
    adapters
        .register_adapter(Arc::new(CursorAdapter::new(timeout)?))
        .await;
    adapters
        .register_adapter(Arc::new(AntigravityAdapter::new(timeout)?))
        .await;
    adapters
        .register_adapter(Arc::new(ClaudeLocalAdapter::new(timeout)?))
        .await;
    adapters
        .register_adapter(Arc::new(OpenCodeAdapter::new(timeout)?))
        .await;
    adapters
        .register_adapter(Arc::new(KimiDshPiAcpAdapter::new(timeout)?))
        .await;

    load_configured_mesh_endpoints(&config.data_dir, &adapters).await?;

    let collab = Arc::new(collab_client::CollabService::new(
        collab_client::CollabServiceOptions::from_data_dir(&config.data_dir),
    ));
    let rooms = Arc::new(shared_rooms::RoomService::new());
    let mesh = Arc::new(
        MeshServerState::new(store, adapters, auth)
            .with_collab(Arc::clone(&collab))
            .with_rooms(Arc::clone(&rooms)),
    );

    let sockets = SocketPaths::from_data_dir(&config.data_dir);
    let daemon_state = Arc::new(DaemonState {
        data_dir: config.data_dir.clone(),
        mesh: Arc::clone(&mesh),
        sessions,
        pty,
        im_queue,
        collab,
        rooms,
        sockets: sockets.clone(),
    });

    let tcp_router = build_hacosd_router(Arc::clone(&daemon_state), false);
    let uds_router = build_hacosd_router(Arc::clone(&daemon_state), true);
    let mesh_uds_router = build_mesh_router(Arc::clone(&mesh), true);

    let mut uds_handles = Vec::with_capacity(6);
    uds_handles.push(start_mesh_uds_server(&sockets.mesh_sock, mesh_uds_router).await?);
    uds_handles.push(start_im_uds_server(&sockets.im_sock, Arc::clone(&mesh)).await?);
    uds_handles.push(start_mesh_uds_server(&sockets.control_sock, uds_router.clone()).await?);
    uds_handles.push(start_mesh_uds_server(&sockets.browser_sock, uds_router.clone()).await?);
    uds_handles.push(start_mesh_uds_server(&sockets.room_sock, uds_router.clone()).await?);
    uds_handles.push(start_mesh_uds_server(&sockets.model_sock, uds_router).await?);

    let listener = TcpListener::bind(&config.listen).await?;
    let local_addr = listener.local_addr()?;
    let url = format!("http://{local_addr}");

    if let Some(parent) = sockets.info_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let started_at = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    let info_json = serde_json::to_vec_pretty(&json!({
        "service": BRAND.daemon_bin,
        "pid": std::process::id(),
        "url": url,
        "schemaDigest": SCHEMA_DIGEST,
        "meshSock": sockets.mesh_sock.display().to_string(),
        "controlSock": sockets.control_sock.display().to_string(),
        "imSock": sockets.im_sock.display().to_string(),
        "browserSock": sockets.browser_sock.display().to_string(),
        "roomSock": sockets.room_sock.display().to_string(),
        "modelSock": sockets.model_sock.display().to_string(),
        "token": token,
        "startedAt": started_at,
    }))?;
    std::fs::write(&sockets.info_path, info_json)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&sockets.info_path, std::fs::Permissions::from_mode(0o600));
    }

    let (http_shutdown, shutdown_rx) = oneshot::channel::<()>();
    let http_task = tokio::spawn(async move {
        let _ = axum::serve(listener, tcp_router)
            .with_graceful_shutdown(async {
                let _ = shutdown_rx.await;
            })
            .await;
    });

    Ok(HacosdApp {
        state: daemon_state,
        local_addr,
        url,
        sockets,
        token,
        http_shutdown: Some(http_shutdown),
        http_task: Some(http_task),
        uds_handles,
    })
}

pub fn build_hacosd_router(state: Arc<DaemonState>, is_uds_local: bool) -> Router {
    let mesh_router = build_mesh_router(Arc::clone(&state.mesh), is_uds_local);
    let workspace_router = Router::new()
        .route("/health", get(handle_health))
        .route(
            "/api/v1/sessions",
            get(handle_list_sessions).post(handle_create_session),
        )
        .route("/api/v1/sessions/{id}", get(handle_get_session))
        .route("/api/v1/sessions/{id}/prompt", post(handle_prompt_session))
        .route("/api/v1/sessions/{id}/abort", post(handle_abort_session))
        .route(
            "/api/v1/sessions/{id}/permissions/{pid}/reply",
            post(handle_reply_permission),
        )
        .route(
            "/api/v1/sessions/{id}/questions/{qid}/reply",
            post(handle_reply_question),
        )
        .route(
            "/api/v1/workspaces",
            get(handle_list_workspaces).post(handle_register_workspace),
        )
        .route("/api/v1/reader/preview", post(handle_reader_preview))
        .route("/api/v1/pty", get(handle_pty_list).post(handle_pty_spawn))
        .route(
            "/api/v1/pty/{id}",
            get(handle_pty_get).delete(handle_pty_kill),
        )
        .route("/api/v1/pty/{id}/write", post(handle_pty_write))
        .route("/api/v1/pty/{id}/resize", post(handle_pty_resize))
        .route("/api/v1/pty/{id}/ws", get(handle_pty_ws))
        .route("/api/v1/events", get(handle_events_sse))
        .route("/api/v1/uds/{channel}", post(handle_uds_channel_rpc))
        .route("/api/im/request", post(handle_im_request))
        .route("/api/collab/rpc", post(handle_collab_rpc))
        .route("/api/rooms/rpc", post(handle_rooms_rpc))
        .layer(Extension(UdsLocalOrigin(is_uds_local)))
        .with_state(state);

    let router = workspace_router.merge(mesh_router);
    if is_uds_local {
        router
    } else {
        let extra_origins = Arc::new(cors_origins_from_env());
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
        router.layer(cors)
    }
}

fn authenticate(
    state: &DaemonState,
    headers: &HeaderMap,
    is_uds: bool,
) -> Result<ClientPrincipal, Box<Response>> {
    state.mesh.auth.authenticate(headers, is_uds).map_err(|(code, msg)| {
        Box::new((code, Json(json!({ "ok": false, "error": msg }))).into_response())
    })
}

fn session_err_response(err: SessionError) -> Response {
    let status = match &err {
        SessionError::NotFound(_)
        | SessionError::PermissionNotFound(_)
        | SessionError::QuestionNotFound(_) => StatusCode::NOT_FOUND,
        SessionError::Invalid(_) => StatusCode::BAD_REQUEST,
        SessionError::Store(_) | SessionError::TurnFailed(_) => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (status, Json(json!({ "ok": false, "error": err.to_string() }))).into_response()
}

fn reader_err_response(err: ReaderError) -> Response {
    let status = match &err {
        ReaderError::OutsideRoot(_) | ReaderError::SymlinkEscape(_) | ReaderError::BlockedUrl(_) => {
            StatusCode::FORBIDDEN
        }
        ReaderError::NotFound(_) => StatusCode::NOT_FOUND,
        ReaderError::TooLarge { .. } => StatusCode::PAYLOAD_TOO_LARGE,
        ReaderError::InvalidRoot(_) | ReaderError::IsDirectory(_) => StatusCode::BAD_REQUEST,
        ReaderError::Io(_) => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (status, Json(json!({ "ok": false, "error": err.to_string() }))).into_response()
}

fn pty_err_response(err: PtyError) -> Response {
    let status = match &err {
        PtyError::NotFound(_) => StatusCode::NOT_FOUND,
        PtyError::InvalidRequest(_) => StatusCode::BAD_REQUEST,
        PtyError::Exited(_) => StatusCode::CONFLICT,
        PtyError::Io(_) => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (status, Json(json!({ "ok": false, "error": err.to_string() }))).into_response()
}

async fn handle_health() -> Json<Value> {
    Json(json!({
        "status": "ok",
        "service": BRAND.daemon_bin,
        "schemaDigest": SCHEMA_DIGEST,
    }))
}

async fn handle_list_sessions(
    State(state): State<Arc<DaemonState>>,
    Extension(UdsLocalOrigin(is_uds)): Extension<UdsLocalOrigin>,
    headers: HeaderMap,
) -> Response {
    if let Err(resp) = authenticate(&state, &headers, is_uds) {
        return *resp;
    }
    match state.sessions.list_sessions() {
        Ok(list) => Json(json!({ "sessions": list })).into_response(),
        Err(e) => session_err_response(e),
    }
}

async fn handle_create_session(
    State(state): State<Arc<DaemonState>>,
    Extension(UdsLocalOrigin(is_uds)): Extension<UdsLocalOrigin>,
    headers: HeaderMap,
    Json(input): Json<CreateSessionInput>,
) -> Response {
    if let Err(resp) = authenticate(&state, &headers, is_uds) {
        return *resp;
    }
    match state.sessions.create_session(input) {
        Ok(session) => (StatusCode::CREATED, Json(session)).into_response(),
        Err(e) => session_err_response(e),
    }
}

async fn handle_get_session(
    State(state): State<Arc<DaemonState>>,
    Extension(UdsLocalOrigin(is_uds)): Extension<UdsLocalOrigin>,
    headers: HeaderMap,
    AxPath(id): AxPath<String>,
) -> Response {
    if let Err(resp) = authenticate(&state, &headers, is_uds) {
        return *resp;
    }
    match state.sessions.get_session_detail(&id) {
        Ok(detail) => Json(detail).into_response(),
        Err(e) => session_err_response(e),
    }
}

#[derive(Debug, Deserialize)]
struct PromptBody {
    prompt: String,
    #[serde(default)]
    model_id: Option<String>,
    #[serde(default)]
    provider_id: Option<String>,
    #[serde(default)]
    mode: Option<String>,
}

async fn handle_prompt_session(
    State(state): State<Arc<DaemonState>>,
    Extension(UdsLocalOrigin(is_uds)): Extension<UdsLocalOrigin>,
    headers: HeaderMap,
    AxPath(id): AxPath<String>,
    Json(body): Json<PromptBody>,
) -> Response {
    if let Err(resp) = authenticate(&state, &headers, is_uds) {
        return *resp;
    }
    let req = TurnRequest {
        session_id: id,
        prompt: body.prompt,
        model_id: body.model_id,
        provider_id: body.provider_id,
        mode: body.mode,
    };
    match state.sessions.prompt_session(req).await {
        Ok(detail) => Json(detail).into_response(),
        Err(e) => session_err_response(e),
    }
}

async fn handle_abort_session(
    State(state): State<Arc<DaemonState>>,
    Extension(UdsLocalOrigin(is_uds)): Extension<UdsLocalOrigin>,
    headers: HeaderMap,
    AxPath(id): AxPath<String>,
) -> Response {
    if let Err(resp) = authenticate(&state, &headers, is_uds) {
        return *resp;
    }
    match state.sessions.abort_session(&id).await {
        Ok(session) => Json(session).into_response(),
        Err(e) => session_err_response(e),
    }
}

async fn handle_reply_permission(
    State(state): State<Arc<DaemonState>>,
    Extension(UdsLocalOrigin(is_uds)): Extension<UdsLocalOrigin>,
    headers: HeaderMap,
    AxPath((id, pid)): AxPath<(String, String)>,
    Json(reply): Json<PermissionReply>,
) -> Response {
    if let Err(resp) = authenticate(&state, &headers, is_uds) {
        return *resp;
    }
    match state.sessions.reply_permission(&id, &pid, reply).await {
        Ok(rec) => Json(rec).into_response(),
        Err(e) => session_err_response(e),
    }
}

async fn handle_reply_question(
    State(state): State<Arc<DaemonState>>,
    Extension(UdsLocalOrigin(is_uds)): Extension<UdsLocalOrigin>,
    headers: HeaderMap,
    AxPath((id, qid)): AxPath<(String, String)>,
    Json(reply): Json<QuestionReply>,
) -> Response {
    if let Err(resp) = authenticate(&state, &headers, is_uds) {
        return *resp;
    }
    match state.sessions.reply_question(&id, &qid, reply).await {
        Ok(rec) => Json(rec).into_response(),
        Err(e) => session_err_response(e),
    }
}

async fn handle_list_workspaces(
    State(state): State<Arc<DaemonState>>,
    Extension(UdsLocalOrigin(is_uds)): Extension<UdsLocalOrigin>,
    headers: HeaderMap,
) -> Response {
    if let Err(resp) = authenticate(&state, &headers, is_uds) {
        return *resp;
    }
    match state.sessions.list_workspaces() {
        Ok(workspaces) => Json(json!({ "workspaces": workspaces })).into_response(),
        Err(e) => session_err_response(e),
    }
}

#[derive(Debug, Deserialize)]
struct RegisterWorkspaceBody {
    root_path: String,
}

async fn handle_register_workspace(
    State(state): State<Arc<DaemonState>>,
    Extension(UdsLocalOrigin(is_uds)): Extension<UdsLocalOrigin>,
    headers: HeaderMap,
    Json(body): Json<RegisterWorkspaceBody>,
) -> Response {
    if let Err(resp) = authenticate(&state, &headers, is_uds) {
        return *resp;
    }
    match state
        .sessions
        .register_workspace(Path::new(&body.root_path))
    {
        Ok(ws) => Json(ws).into_response(),
        Err(e) => session_err_response(e),
    }
}

async fn handle_reader_preview(
    State(state): State<Arc<DaemonState>>,
    Extension(UdsLocalOrigin(is_uds)): Extension<UdsLocalOrigin>,
    headers: HeaderMap,
    Json(req): Json<FilePreviewRequest>,
) -> Response {
    if let Err(resp) = authenticate(&state, &headers, is_uds) {
        return *resp;
    }
    match LocalReader::read_preview(&req) {
        Ok(preview) => Json(preview).into_response(),
        Err(e) => reader_err_response(e),
    }
}

async fn handle_pty_list(
    State(state): State<Arc<DaemonState>>,
    Extension(UdsLocalOrigin(is_uds)): Extension<UdsLocalOrigin>,
    headers: HeaderMap,
) -> Response {
    if let Err(resp) = authenticate(&state, &headers, is_uds) {
        return *resp;
    }
    Json(json!({ "ptys": state.pty.list().await })).into_response()
}

#[derive(Debug, Deserialize)]
struct ApiPtySpawnBody {
    command: String,
    #[serde(default)]
    args: Vec<String>,
    cwd: PathBuf,
    #[serde(default)]
    cols: Option<u16>,
    #[serde(default)]
    rows: Option<u16>,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    mode: Option<ProcessMode>,
}

async fn handle_pty_spawn(
    State(state): State<Arc<DaemonState>>,
    Extension(UdsLocalOrigin(is_uds)): Extension<UdsLocalOrigin>,
    headers: HeaderMap,
    Json(body): Json<ApiPtySpawnBody>,
) -> Response {
    if let Err(resp) = authenticate(&state, &headers, is_uds) {
        return *resp;
    }
    let spec = PtySpawnSpec {
        command: body.command,
        args: body.args,
        cwd: body.cwd,
        env: std::collections::HashMap::new(),
        cols: body.cols.unwrap_or(100),
        rows: body.rows.unwrap_or(30),
        title: body.title.unwrap_or_else(|| "terminal".to_string()),
        mode: body.mode.unwrap_or(ProcessMode::Pty),
    };
    match state.pty.spawn(spec).await {
        Ok(summary) => (StatusCode::CREATED, Json(summary)).into_response(),
        Err(e) => pty_err_response(e),
    }
}

async fn handle_pty_get(
    State(state): State<Arc<DaemonState>>,
    Extension(UdsLocalOrigin(is_uds)): Extension<UdsLocalOrigin>,
    headers: HeaderMap,
    AxPath(id): AxPath<String>,
) -> Response {
    if let Err(resp) = authenticate(&state, &headers, is_uds) {
        return *resp;
    }
    match state.pty.snapshot(&id, None).await {
        Ok(snap) => Json(snap).into_response(),
        Err(e) => pty_err_response(e),
    }
}

#[derive(Debug, Deserialize)]
struct PtyWriteBody {
    #[serde(default)]
    data: Option<String>,
    #[serde(default)]
    data_b64: Option<String>,
}

async fn handle_pty_write(
    State(state): State<Arc<DaemonState>>,
    Extension(UdsLocalOrigin(is_uds)): Extension<UdsLocalOrigin>,
    headers: HeaderMap,
    AxPath(id): AxPath<String>,
    Json(body): Json<PtyWriteBody>,
) -> Response {
    if let Err(resp) = authenticate(&state, &headers, is_uds) {
        return *resp;
    }
    let bytes = if let Some(b64) = body.data_b64 {
        use base64::Engine;
        match base64::engine::general_purpose::STANDARD.decode(&b64) {
            Ok(b) => b,
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "ok": false, "error": e.to_string() })),
                )
                    .into_response();
            }
        }
    } else {
        body.data.unwrap_or_default().into_bytes()
    };
    match state.pty.write(&id, &bytes).await {
        Ok(()) => Json(json!({ "ok": true, "written": bytes.len() })).into_response(),
        Err(e) => pty_err_response(e),
    }
}

#[derive(Debug, Deserialize)]
struct PtyResizeBody {
    cols: u16,
    rows: u16,
}

async fn handle_pty_resize(
    State(state): State<Arc<DaemonState>>,
    Extension(UdsLocalOrigin(is_uds)): Extension<UdsLocalOrigin>,
    headers: HeaderMap,
    AxPath(id): AxPath<String>,
    Json(body): Json<PtyResizeBody>,
) -> Response {
    if let Err(resp) = authenticate(&state, &headers, is_uds) {
        return *resp;
    }
    match state.pty.resize(&id, body.cols, body.rows).await {
        Ok(summary) => Json(summary).into_response(),
        Err(e) => pty_err_response(e),
    }
}

async fn handle_pty_kill(
    State(state): State<Arc<DaemonState>>,
    Extension(UdsLocalOrigin(is_uds)): Extension<UdsLocalOrigin>,
    headers: HeaderMap,
    AxPath(id): AxPath<String>,
) -> Response {
    if let Err(resp) = authenticate(&state, &headers, is_uds) {
        return *resp;
    }
    match state.pty.kill(&id).await {
        Ok(summary) => Json(summary).into_response(),
        Err(e) => pty_err_response(e),
    }
}

async fn handle_pty_ws(
    State(state): State<Arc<DaemonState>>,
    Extension(UdsLocalOrigin(is_uds)): Extension<UdsLocalOrigin>,
    headers: HeaderMap,
    AxPath(id): AxPath<String>,
    ws: WebSocketUpgrade,
) -> Response {
    if let Err(resp) = authenticate(&state, &headers, is_uds) {
        return *resp;
    }
    ws.on_upgrade(move |socket| serve_pty_ws(state, id, socket))
}

async fn serve_pty_ws(state: Arc<DaemonState>, id: String, mut socket: WebSocket) {
    let Ok(snap) = state.pty.snapshot(&id, None).await else {
        let _ = socket.close().await;
        return;
    };
    if let Ok(payload) = serde_json::to_string(&snap) {
        let _ = socket.send(WsMessage::Text(payload.into())).await;
    }
    let Ok(mut rx) = state.pty.subscribe(&id).await else {
        let _ = socket.close().await;
        return;
    };
    let (mut sink, mut stream) = socket.split();
    let forward = tokio::spawn(async move {
        while let Ok(chunk) = rx.recv().await {
            if let Ok(txt) = serde_json::to_string(&chunk)
                && sink.send(WsMessage::Text(txt.into())).await.is_err()
            {
                break;
            }
        }
    });
    while let Some(Ok(msg)) = stream.next().await {
        match msg {
            WsMessage::Text(txt) => {
                let _ = state.pty.write(&id, txt.as_bytes()).await;
            }
            WsMessage::Binary(bin) => {
                let _ = state.pty.write(&id, &bin).await;
            }
            WsMessage::Close(_) => break,
            _ => {}
        }
    }
    forward.abort();
}

#[derive(Debug, Deserialize)]
struct EventsQuery {
    #[serde(rename = "lastSeq")]
    last_seq: Option<i64>,
}

async fn handle_events_sse(
    State(state): State<Arc<DaemonState>>,
    Extension(UdsLocalOrigin(is_uds)): Extension<UdsLocalOrigin>,
    headers: HeaderMap,
    Query(query): Query<EventsQuery>,
) -> Response {
    if let Err(resp) = authenticate(&state, &headers, is_uds) {
        return *resp;
    }
    let header_seq = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<i64>().ok());
    let after_seq = query.last_seq.or(header_seq);

    let (replay, rx) = state.sessions.subscribe_events(after_seq);
    let replay_stream = tokio_stream::iter(replay.into_iter().filter_map(|ev| {
        let id_str = ev.seq.to_string();
        serde_json::to_string(&ev)
            .ok()
            .map(|data| Ok::<SseEvent, Infallible>(SseEvent::default().id(id_str).event("workspace").data(data)))
    }));
    let live_stream = tokio_stream::StreamExt::filter_map(
        tokio_stream::wrappers::BroadcastStream::new(rx),
        |res| {
            let Ok(ev) = res else {
                return None;
            };
            let id_str = ev.seq.to_string();
            serde_json::to_string(&ev)
                .ok()
                .map(|data| Ok::<SseEvent, Infallible>(SseEvent::default().id(id_str).event("workspace").data(data)))
        },
    );
    let combined = tokio_stream::StreamExt::chain(replay_stream, live_stream);
    Sse::new(combined)
        .keep_alive(KeepAlive::default())
        .into_response()
}

#[derive(Debug, Deserialize)]
struct UdsRpcBody {
    method: String,
    #[serde(default)]
    payload: Value,
}

async fn handle_uds_channel_rpc(
    State(state): State<Arc<DaemonState>>,
    Extension(UdsLocalOrigin(is_uds)): Extension<UdsLocalOrigin>,
    headers: HeaderMap,
    AxPath(channel): AxPath<String>,
    Json(body): Json<UdsRpcBody>,
) -> Response {
    let principal = match authenticate(&state, &headers, is_uds) {
        Ok(p) => p,
        Err(resp) => return *resp,
    };
    let res: Result<Value, String> = match channel.as_str() {
        "control" => state
            .mesh
            .dispatch_operation(&principal, &body.method, body.payload)
            .await
            .map_err(|e| e.to_string()),
        "im" => {
            if let Some(handler) = &state.mesh.im_bridge {
                handler.handle_im_rpc(&body.method, body.payload).await
            } else {
                Ok(json!({
                    "channel": "im",
                    "method": body.method,
                    "accounts": state.mesh.store.list_im_connections().unwrap_or_default(),
                }))
            }
        }
        "browser" => {
            if body.method == "tabs.list" {
                Ok(json!({ "channel": "browser", "tabs": [] }))
            } else {
                state
                    .mesh
                    .dispatch_operation(&principal, &format!("browser.{}", body.method), body.payload)
                    .await
                    .or_else(|_| Ok(json!({ "channel": "browser", "method": body.method, "ok": true })))
            }
        }
        "room" => Ok(json!({
            "channel": "room",
            "method": body.method,
            "ok": true,
        })),
        "model" => Ok(json!({
            "channel": "model",
            "method": body.method,
            "providers": ["anthropic", "openai", "google", "local"],
        })),
        other => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "ok": false, "error": format!("unknown UDS channel: {other}") })),
            )
                .into_response();
        }
    };

    match res {
        Ok(data) => Json(json!({ "ok": true, "channel": channel, "data": data })).into_response(),
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err })),
        )
            .into_response(),
    }
}

fn enrich_lark_payload(data_dir: &Path, action: &str, conversation_id: Option<String>, raw: Value) -> Value {
    let im_dir = data_dir.join("im");
    let _ = std::fs::create_dir_all(&im_dir);
    let db_path = im_dir.join("lark-cache.sqlite");
    let file_path = im_dir.join("lark-credentials.json");
    let home = std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| data_dir.to_path_buf());
    let cli_config_path = home.join(".lark-cli").join("config.json");

    let mut map = match raw {
        Value::Object(m) => m,
        _ => serde_json::Map::new(),
    };
    map.insert("action".to_string(), json!(action));
    if let Some(cid) = conversation_id
        && !cid.is_empty()
        && !map.contains_key("conversationId")
    {
        map.insert("conversationId".to_string(), json!(cid));
    }
    if !map.contains_key("dataDir") {
        map.insert("dataDir".to_string(), json!(im_dir.display().to_string()));
    }
    if !map.contains_key("dbPath") {
        map.insert("dbPath".to_string(), json!(db_path.display().to_string()));
    }
    if !map.contains_key("filePath") {
        map.insert("filePath".to_string(), json!(file_path.display().to_string()));
    }
    if !map.contains_key("cliConfigPath") {
        map.insert(
            "cliConfigPath".to_string(),
            json!(cli_config_path.display().to_string()),
        );
    }

    let saved = channel_lark::credentials::load_credentials(&file_path.display().to_string());
    let region = map
        .get("region")
        .and_then(Value::as_str)
        .or_else(|| saved.get("region").and_then(Value::as_str))
        .unwrap_or("lark")
        .to_string();
    if !map.contains_key("apiOrigin") {
        map.insert(
            "apiOrigin".to_string(),
            json!(channel_lark::auth_bridge::default_api_origin(&region)),
        );
    }
    if !map.contains_key("accountsOrigin") {
        map.insert(
            "accountsOrigin".to_string(),
            json!(channel_lark::auth_bridge::default_accounts_origin(&region)),
        );
    }
    if !map.contains_key("selfOpenId")
        && let Some(oid) = saved
            .get("openId")
            .or_else(|| saved.get("selfOpenId"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
    {
        map.insert("selfOpenId".to_string(), json!(oid));
    }
    if !map.contains_key("selfAvatarUrl")
        && let Some(url) = saved
            .get("avatarUrl")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
    {
        map.insert("selfAvatarUrl".to_string(), json!(url));
    }
    Value::Object(map)
}

async fn handle_im_request(
    State(state): State<Arc<DaemonState>>,
    Extension(UdsLocalOrigin(is_uds)): Extension<UdsLocalOrigin>,
    headers: HeaderMap,
    Json(req): Json<ImActionRequest>,
) -> Response {
    let principal = match authenticate(&state, &headers, is_uds) {
        Ok(p) => p,
        Err(resp) => return *resp,
    };
    let payload = req.payload.unwrap_or_else(|| json!({}));
    match req.action.as_str() {
        "queue.enqueue" => {
            let chat_id = req.conversation_id.unwrap_or_else(|| "default".to_string());
            let content = payload
                .get("content")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let client_id = payload
                .get("client_msg_id")
                .and_then(Value::as_str)
                .map(ToString::to_string);
            let entry = state.im_queue.enqueue(chat_id, None, None, "text", content, client_id);
            Json(json!({ "ok": true, "entry": entry })).into_response()
        }
        "queue.ack" => {
            let cid = payload.get("client_msg_id").and_then(Value::as_str).unwrap_or("");
            let sid = payload.get("server_msg_id").and_then(Value::as_str).unwrap_or("");
            match state.im_queue.ack_from_server(cid, sid) {
                Some(entry) => Json(json!({ "ok": true, "entry": entry })).into_response(),
                None => (
                    StatusCode::NOT_FOUND,
                    Json(json!({ "ok": false, "error": "client_msg_id not found" })),
                )
                    .into_response(),
            }
        }
        "queue.list" => {
            let chat_id = req.conversation_id.unwrap_or_else(|| "default".to_string());
            let list: Vec<_> = state
                .im_queue
                .list_for_chat(&chat_id)
                .into_iter()
                .map(|e| {
                    let pending = matches!(
                        e.status,
                        OptimisticSendStatus::Pending | OptimisticSendStatus::InFlight
                    );
                    json!({ "entry": e, "pending": pending })
                })
                .collect();
            Json(json!({ "ok": true, "items": list })).into_response()
        }
        other => {
            if let Some(handler) = &state.mesh.im_bridge {
                match handler.handle_im_rpc(other, payload).await {
                    Ok(data) => Json(json!({ "ok": true, "data": data })).into_response(),
                    Err(err) => (
                        StatusCode::BAD_REQUEST,
                        Json(json!({ "ok": false, "error": err })),
                    )
                        .into_response(),
                }
            } else {
                let enriched = enrich_lark_payload(&state.data_dir, other, req.conversation_id, payload);
                let op = if other.starts_with("bridge.")
                    || other.starts_with("stickers.")
                    || other.starts_with("task.")
                    || other == "media.stageClipboard"
                    || other == "media.prepareDownload"
                    || other == "media.formatUrl"
                    || other == "conversations.syncAndApplyPrefs"
                {
                    "im_bridge.request"
                } else {
                    "lark.request"
                };
                match state.mesh.dispatch_operation(&principal, op, enriched).await {
                    Ok(data) => Json(json!({ "ok": true, "data": data })).into_response(),
                    Err(err) => (
                        err.status_code(),
                        Json(json!({ "ok": false, "error": err.to_string() })),
                    )
                        .into_response(),
                }
            }
        }
    }
}

#[derive(Debug, Deserialize)]
struct GenericRpcBody {
    #[serde(default)]
    method: Option<String>,
    #[serde(default)]
    op: Option<String>,
    #[serde(default)]
    payload: Value,
}

async fn handle_collab_rpc(
    State(state): State<Arc<DaemonState>>,
    Extension(UdsLocalOrigin(is_uds)): Extension<UdsLocalOrigin>,
    headers: HeaderMap,
    Json(body): Json<GenericRpcBody>,
) -> Response {
    let principal = match authenticate(&state, &headers, is_uds) {
        Ok(p) => p,
        Err(resp) => return *resp,
    };
    let op = body
        .method
        .or(body.op)
        .unwrap_or_else(|| "collab.status".to_string());
    match state
        .mesh
        .dispatch_operation(&principal, &op, body.payload)
        .await
    {
        Ok(data) => Json(json!({ "ok": true, "data": data })).into_response(),
        Err(_) => Json(json!({ "ok": true, "service": "collab", "op": op })).into_response(),
    }
}

async fn handle_rooms_rpc(
    State(state): State<Arc<DaemonState>>,
    Extension(UdsLocalOrigin(is_uds)): Extension<UdsLocalOrigin>,
    headers: HeaderMap,
    Json(body): Json<GenericRpcBody>,
) -> Response {
    let principal = match authenticate(&state, &headers, is_uds) {
        Ok(p) => p,
        Err(resp) => return *resp,
    };
    let op = body
        .method
        .or(body.op)
        .unwrap_or_else(|| "rooms.status".to_string());
    match state
        .mesh
        .dispatch_operation(&principal, &op, body.payload)
        .await
    {
        Ok(data) => Json(json!({ "ok": true, "data": data })).into_response(),
        Err(_) => Json(json!({ "ok": true, "service": "shared-rooms", "op": op })).into_response(),
    }
}
