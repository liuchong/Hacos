//! Runs curated MCP tools with bounded transport and request lifetimes.

mod http;
mod stdio;

use std::{
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
    path::Path,
    process::Stdio,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use agent_protocol::ToolCall;
use async_trait::async_trait;
use axum::Router;
use llm_gateway::ToolDefinition;
use rmcp::{
    ErrorData, RoleClient, RoleServer, ServerHandler, ServiceExt,
    model::{
        CallToolRequestParams, CallToolResult, ListToolsResult, PaginatedRequestParams,
        ServerCapabilities, ServerInfo, Tool,
    },
    service::{RequestContext, RunningService},
    transport::{
        async_rw::AsyncRwTransport,
        streamable_http_client::{
            StreamableHttpClientTransport, StreamableHttpClientTransportConfig,
        },
        streamable_http_server::{
            StreamableHttpServerConfig, StreamableHttpService, session::local::LocalSessionManager,
        },
    },
};
use serde_json::{Value, json};
use thiserror::Error;
use tokio::{
    process::Command,
    sync::{Mutex, RwLock},
};
use tool_runtime::{
    PluginManifest, RuntimeTool, ToolAccess, ToolContext, ToolError, ToolExecutor, ToolOutcome,
    ToolRegistry, valid_tool_name,
};
use tower_http::limit::RequestBodyLimitLayer;
use url::{Host, Url};
use uuid::Uuid;

use crate::{
    http::BoundedHttp,
    stdio::{BoundedReader, ChildGuard},
};

#[derive(Debug, Clone, Copy)]
pub struct McpLimits {
    pub timeout: Duration,
    pub result_bytes: usize,
    pub wire_bytes: usize,
}

#[derive(Debug, Error)]
pub enum McpError {
    #[error("MCP remote or tool is not configured")]
    Denied,
    #[error("MCP connection already exists")]
    Exists,
    #[error("MCP transport failed")]
    Transport,
    #[error("MCP request exceeded its deadline")]
    Deadline,
    #[error("MCP response exceeded its configured limit")]
    OutputLimit,
    #[error("MCP tool returned an error")]
    Tool,
    #[error("MCP configuration is invalid")]
    Configuration,
}

struct Connection {
    service: RunningService<RoleClient, ()>,
    child: Mutex<Option<ChildGuard>>,
    overflowed: Arc<AtomicBool>,
}

impl Connection {
    fn new(
        service: RunningService<RoleClient, ()>,
        child: Option<ChildGuard>,
        overflowed: Arc<AtomicBool>,
    ) -> Self {
        Self {
            service,
            child: Mutex::new(child),
            overflowed,
        }
    }
}

pub struct McpClientManager {
    limits: McpLimits,
    connections: RwLock<BTreeMap<String, Arc<Connection>>>,
    http: reqwest::Client,
}

impl McpClientManager {
    pub fn new(limits: McpLimits) -> Result<Self, McpError> {
        if limits.timeout.is_zero()
            || limits.result_bytes == 0
            || limits.result_bytes >= limits.wire_bytes
        {
            return Err(McpError::Configuration);
        }
        let http = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(limits.timeout)
            .build()
            .map_err(|_| McpError::Configuration)?;
        Ok(Self {
            limits,
            connections: RwLock::default(),
            http,
        })
    }

    async fn insert(&self, name: &str, connection: Connection) -> Result<(), McpError> {
        match self.connections.write().await.entry(name.to_owned()) {
            Entry::Occupied(_) => Err(McpError::Exists),
            Entry::Vacant(entry) => {
                entry.insert(Arc::new(connection));
                Ok(())
            }
        }
    }

    pub async fn connect_stdio(
        &self,
        name: &str,
        executable: &Path,
        args: &[String],
        workdir: &Path,
    ) -> Result<(), McpError> {
        if !valid_tool_name(name) || !executable.is_absolute() || !workdir.is_absolute() {
            return Err(McpError::Configuration);
        }
        let root = Path::new(std::path::MAIN_SEPARATOR_STR);
        let path = std::env::join_paths([root.join("usr/bin"), root.join("bin")])
            .map_err(|_| McpError::Configuration)?;
        let mut command = Command::new(executable);
        command
            .args(args)
            .current_dir(workdir)
            .env_clear()
            .env("PATH", path)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        #[cfg(unix)]
        command.process_group(0);
        let mut child = command.spawn().map_err(|_| McpError::Transport)?;
        let io = child.stdout.take().zip(child.stdin.take());
        let guard = ChildGuard::new(child);
        let (stdout, stdin) = io.ok_or(McpError::Transport)?;
        let overflowed = Arc::new(AtomicBool::new(false));
        let stdout = BoundedReader::new(stdout, self.limits.wire_bytes, Arc::clone(&overflowed));
        let transport = AsyncRwTransport::new_client(stdout, stdin);
        let service = tokio::time::timeout(self.limits.timeout, ().serve(transport))
            .await
            .map_err(|_| McpError::Deadline)?
            .map_err(|_| McpError::Transport)?;
        self.insert(name, Connection::new(service, Some(guard), overflowed))
            .await
    }

    pub async fn connect_http(
        &self,
        name: &str,
        url: &Url,
        bearer: Option<&str>,
    ) -> Result<(), McpError> {
        let local = match url.host() {
            Some(Host::Ipv4(ip)) => ip.is_loopback(),
            Some(Host::Ipv6(ip)) => ip.is_loopback(),
            _ => false,
        };
        if !valid_tool_name(name)
            || url.host().is_none()
            || !(url.scheme() == "https" || (url.scheme() == "http" && local))
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
        {
            return Err(McpError::Configuration);
        }
        let mut config = StreamableHttpClientTransportConfig::with_uri(url.as_str().to_owned());
        config.allow_stateless = true;
        config.channel_buffer_capacity = 8;
        if let Some(token) = bearer {
            config = config.auth_header(token);
        }
        let overflowed = Arc::new(AtomicBool::new(false));
        let http = BoundedHttp {
            client: self.http.clone(),
            wire_limit: self.limits.wire_bytes,
            overflowed: Arc::clone(&overflowed),
        };
        let transport = StreamableHttpClientTransport::with_client(http, config);
        let service = tokio::time::timeout(self.limits.timeout, ().serve(transport))
            .await
            .map_err(|_| McpError::Deadline)?
            .map_err(|_| McpError::Transport)?;
        self.insert(name, Connection::new(service, None, overflowed))
            .await
    }

    async fn get(&self, name: &str) -> Result<Arc<Connection>, McpError> {
        self.connections
            .read()
            .await
            .get(name)
            .cloned()
            .ok_or(McpError::Denied)
    }

    pub async fn disconnect(&self, name: &str) {
        let connection = self.connections.write().await.remove(name);
        if let Some(connection) = connection {
            Self::shutdown(connection).await;
        }
    }

    async fn stop_current(&self, name: &str, connection: &Arc<Connection>) {
        let mut entries = self.connections.write().await;
        if entries
            .get(name)
            .is_some_and(|current| Arc::ptr_eq(current, connection))
        {
            entries.remove(name);
        }
        drop(entries);
        let child = connection.child.lock().await.take();
        if let Some(child) = child {
            child.terminate().await;
        }
    }

    async fn shutdown(connection: Arc<Connection>) {
        let child = connection.child.lock().await.take();
        if let Some(child) = child {
            child.terminate().await;
        }
        if let Ok(connection) = Arc::try_unwrap(connection) {
            let _ = tokio::time::timeout(Duration::from_secs(1), connection.service.cancel()).await;
        }
    }

    pub async fn list(&self, remote: &str) -> Result<Vec<Tool>, McpError> {
        let connection = self.get(remote).await?;
        let deadline = tokio::time::Instant::now() + self.limits.timeout;
        let mut tools = Vec::new();
        let mut request = None;
        let mut cursors = BTreeSet::new();
        for _ in 0..16 {
            let result =
                tokio::time::timeout_at(deadline, connection.service.list_tools(request)).await;
            if connection.overflowed.load(Ordering::Acquire) {
                self.stop_current(remote, &connection).await;
                return Err(McpError::OutputLimit);
            }
            let list = match result {
                Ok(Ok(result)) => result,
                Ok(Err(_)) => return Err(McpError::Transport),
                Err(_) => {
                    self.stop_current(remote, &connection).await;
                    return Err(McpError::Deadline);
                }
            };
            if tools.len() + list.tools.len() > 128 {
                return Err(McpError::OutputLimit);
            }
            tools.extend(list.tools);
            let Some(cursor) = list.next_cursor else {
                return Ok(tools);
            };
            if cursor.len() > 1024 || !cursors.insert(cursor.clone()) {
                return Err(McpError::OutputLimit);
            }
            request = Some(PaginatedRequestParams::default().with_cursor(Some(cursor)));
        }
        Err(McpError::OutputLimit)
    }

    pub async fn call(&self, remote: &str, tool: &str, args: Value) -> Result<Value, McpError> {
        let connection = self.get(remote).await?;
        let args = args.as_object().ok_or(McpError::Configuration)?;
        if serde_json::to_vec(args)
            .map_err(|_| McpError::Configuration)?
            .len()
            > self.limits.wire_bytes
        {
            return Err(McpError::OutputLimit);
        }
        let request = CallToolRequestParams::new(tool.to_owned()).with_arguments(args.clone());
        let result =
            tokio::time::timeout(self.limits.timeout, connection.service.call_tool(request)).await;
        if connection.overflowed.load(Ordering::Acquire) {
            self.stop_current(remote, &connection).await;
            return Err(McpError::OutputLimit);
        }
        let result = match result {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => return Err(McpError::Transport),
            Err(_) => {
                self.stop_current(remote, &connection).await;
                return Err(McpError::Deadline);
            }
        };
        if result.is_error == Some(true) {
            return Err(McpError::Tool);
        }
        let value = result
            .structured_content
            .unwrap_or_else(|| json!({"content": result.content}));
        if serde_json::to_vec(&value)
            .map_err(|_| McpError::Transport)?
            .len()
            > self.limits.result_bytes
        {
            return Err(McpError::OutputLimit);
        }
        tracing::info!(remote, tool, "MCP tool completed");
        Ok(value)
    }

    pub async fn register_plugin(
        self: &Arc<Self>,
        registry: &mut ToolRegistry,
        plugin: &PluginManifest,
        read_only: &BTreeSet<String>,
    ) -> Result<(), ToolError> {
        let tools = self
            .list(&plugin.remote)
            .await
            .map_err(|error| ToolError::Execution(error.to_string()))?;
        for tool in tools
            .into_iter()
            .filter(|tool| plugin.tools.contains(tool.name.as_ref()))
        {
            let remote_name = tool.name.to_string();
            let name = format!("{}_{}", plugin.name, remote_name);
            let definition = ToolDefinition {
                name,
                description: tool
                    .description
                    .map_or_else(String::new, |value| value.into_owned()),
                input_schema: Value::Object((*tool.input_schema).clone()),
            };
            let access = if read_only.contains(&remote_name) {
                ToolAccess::ReadOnly
            } else {
                ToolAccess::Mutating
            };
            registry.register(Arc::new(RemoteTool {
                manager: Arc::clone(self),
                definition,
                remote: plugin.remote.clone(),
                remote_name,
                access,
            }))?;
        }
        Ok(())
    }
}

struct RemoteTool {
    manager: Arc<McpClientManager>,
    definition: ToolDefinition,
    remote: String,
    remote_name: String,
    access: ToolAccess,
}

#[async_trait]
impl RuntimeTool for RemoteTool {
    fn definition(&self) -> ToolDefinition {
        self.definition.clone()
    }
    fn access(&self) -> ToolAccess {
        self.access
    }

    async fn invoke(&self, _context: &ToolContext, args: Value) -> Result<ToolOutcome, ToolError> {
        self.manager
            .call(&self.remote, &self.remote_name, args)
            .await
            .map(ToolOutcome::value)
            .map_err(|error| match error {
                McpError::Deadline => ToolError::Deadline,
                McpError::OutputLimit => ToolError::OutputLimit,
                error => ToolError::Execution(error.to_string()),
            })
    }
}

#[derive(Clone)]
pub struct McpServerRouter {
    tools: Arc<ToolExecutor>,
    context: ToolContext,
    limits: McpLimits,
}

impl McpServerRouter {
    pub fn new(tools: Arc<ToolExecutor>, context: ToolContext, limits: McpLimits) -> Self {
        Self {
            tools,
            context,
            limits,
        }
    }

    /// The gateway must authenticate the caller before routing to this scoped server.
    pub fn http_router(self, config: StreamableHttpServerConfig) -> Router {
        let wire_bytes = self.limits.wire_bytes;
        let factory = move || Ok(self.clone());
        let service =
            StreamableHttpService::new(factory, Arc::new(LocalSessionManager::default()), config);
        Router::new()
            .route_service("/mcp", service)
            .layer(RequestBodyLimitLayer::new(wire_bytes))
    }
}

impl ServerHandler for McpServerRouter {
    fn get_info(&self) -> ServerInfo {
        ServerInfo::new(ServerCapabilities::builder().enable_tools().build())
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        let tools = self
            .tools
            .registry()
            .definitions(&self.context)
            .into_iter()
            .filter(|definition| {
                matches!(
                    self.tools
                        .registry()
                        .access(&self.context, &definition.name),
                    Ok(ToolAccess::ReadOnly)
                )
            })
            .filter_map(|definition| {
                Some(Tool::new(
                    definition.name,
                    definition.description,
                    definition.input_schema.as_object()?.clone(),
                ))
            })
            .collect();
        Ok(ListToolsResult {
            tools,
            ..Default::default()
        })
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let call = ToolCall {
            call_id: Uuid::new_v4().to_string(),
            name: request.name.into_owned(),
            arguments: Value::Object(request.arguments.unwrap_or_default()),
        };
        let result = tokio::time::timeout(
            self.limits.timeout,
            self.tools.invoke(&self.context, call, false),
        )
        .await
        .map_err(|_| ErrorData::internal_error("tool deadline exceeded", None))?
        .map_err(|error| ErrorData::invalid_params(error.to_string(), None))?;
        if serde_json::to_vec(&result.0.output)
            .map_err(|_| ErrorData::internal_error("cannot encode tool output", None))?
            .len()
            > self.limits.result_bytes
        {
            return Err(ErrorData::internal_error(
                "tool output exceeded its limit",
                None,
            ));
        }
        tracing::info!(scope = "mcp", "local tool completed");
        Ok(CallToolResult::structured(result.0.output))
    }
}
