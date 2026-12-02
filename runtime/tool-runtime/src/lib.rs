//! Discovers, authorizes and executes the runtime's curated tools.

mod builtins;
mod extension;

use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::Arc,
};

use agent_protocol::{ChatScope, SessionId, ToolCall, ToolResult, WorkspacePolicy};
use async_trait::async_trait;
use llm_gateway::ToolDefinition;
use patch_engine::AppliedFile;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use thiserror::Error;
use uuid::Uuid;

pub use builtins::{ApplyPatchTool, CodeModeHost, GixGitTool, UnifiedExecTool};
pub use extension::{HookDispatcher, PluginManifest, PluginManifestLoader, ToolHook};

#[derive(Debug, Error)]
pub enum ToolError {
    #[error("tool is not available under this execution profile")]
    Denied,
    #[error("invalid tool arguments")]
    Invalid,
    #[error("tool execution failed: {0}")]
    Execution(String),
    #[error("tool output exceeded the configured limit")]
    OutputLimit,
    #[error("tool invocation exceeded its deadline")]
    Deadline,
    #[error("tool registry contains a duplicate or invalid name")]
    InvalidName,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolAccess {
    ReadOnly,
    Mutating,
}

#[derive(Clone)]
pub struct ToolContext {
    pub session: SessionId,
    pub chat: ChatScope,
    pub workspace: WorkspacePolicy,
    pub allowed_tools: Arc<BTreeSet<String>>,
}

#[derive(Default)]
pub struct ToolOutcome {
    pub value: Value,
    pub changes: Vec<AppliedFile>,
}

impl ToolOutcome {
    pub fn value(value: Value) -> Self {
        Self {
            value,
            changes: Vec::new(),
        }
    }
}

#[async_trait]
pub trait RuntimeTool: Send + Sync {
    fn definition(&self) -> ToolDefinition;
    fn access(&self) -> ToolAccess;
    async fn invoke(&self, context: &ToolContext, args: Value) -> Result<ToolOutcome, ToolError>;
}

struct RegisteredTool {
    tool: Arc<dyn RuntimeTool>,
    definition: ToolDefinition,
}

#[derive(Default)]
pub struct ToolRegistry {
    tools: BTreeMap<String, RegisteredTool>,
}

pub fn valid_tool_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

impl ToolRegistry {
    pub fn register(&mut self, tool: Arc<dyn RuntimeTool>) -> Result<(), ToolError> {
        let definition = tool.definition();
        if !valid_tool_name(&definition.name) || self.tools.contains_key(&definition.name) {
            return Err(ToolError::InvalidName);
        }
        self.tools
            .insert(definition.name.clone(), RegisteredTool { tool, definition });
        Ok(())
    }

    pub fn definitions(&self, context: &ToolContext) -> Vec<ToolDefinition> {
        self.tools
            .values()
            .filter(|entry| context.allowed_tools.contains(&entry.definition.name))
            .map(|entry| entry.definition.clone())
            .collect()
    }

    fn lookup(&self, context: &ToolContext, name: &str) -> Result<&RegisteredTool, ToolError> {
        if !context.allowed_tools.contains(name) {
            return Err(ToolError::Denied);
        }
        self.tools.get(name).ok_or(ToolError::Denied)
    }

    pub fn access(&self, context: &ToolContext, name: &str) -> Result<ToolAccess, ToolError> {
        self.lookup(context, name).map(|entry| entry.tool.access())
    }
}

pub struct SpillStore {
    root: PathBuf,
    max_bytes: usize,
}

impl SpillStore {
    pub fn new(root: PathBuf, max_bytes: usize) -> Self {
        Self { root, max_bytes }
    }

    fn session_dir(&self, session: &SessionId) -> PathBuf {
        self.root
            .join(hex::encode(Sha256::digest(session.0.as_bytes())))
    }

    async fn put(&self, session: &SessionId, bytes: &[u8]) -> Result<Uuid, ToolError> {
        use tokio::io::AsyncWriteExt as _;
        if bytes.len() > self.max_bytes {
            return Err(ToolError::OutputLimit);
        }
        let directory = self.session_dir(session);
        tokio::fs::create_dir_all(&directory)
            .await
            .map_err(storage_error)?;
        let id = Uuid::new_v4();
        let mut options = tokio::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        options.mode(0o600);
        let path = directory.join(id.to_string());
        let mut file = options.open(&path).await.map_err(storage_error)?;
        if let Err(error) = file.write_all(bytes).await {
            drop(file);
            let _ = tokio::fs::remove_file(path).await;
            return Err(storage_error(error));
        }
        Ok(id)
    }

    pub async fn take(&self, session: &SessionId, id: Uuid) -> Result<Vec<u8>, ToolError> {
        use tokio::io::AsyncReadExt as _;
        let path = self.session_dir(session).join(id.to_string());
        let file = tokio::fs::File::open(&path).await.map_err(storage_error)?;
        let mut result = Vec::new();
        file.take((self.max_bytes as u64).saturating_add(1))
            .read_to_end(&mut result)
            .await
            .map_err(storage_error)?;
        if result.len() > self.max_bytes {
            return Err(ToolError::OutputLimit);
        }
        tokio::fs::remove_file(path).await.map_err(storage_error)?;
        Ok(result)
    }
}

fn storage_error(_: std::io::Error) -> ToolError {
    ToolError::Execution("tool output storage failed".into())
}

pub struct ToolExecutor {
    registry: ToolRegistry,
    hooks: HookDispatcher,
    spill: Option<SpillStore>,
    inline_bytes: usize,
}

impl ToolExecutor {
    pub fn new(
        registry: ToolRegistry,
        hooks: HookDispatcher,
        spill: Option<SpillStore>,
        inline_bytes: usize,
    ) -> Self {
        Self {
            registry,
            hooks,
            spill,
            inline_bytes,
        }
    }

    pub fn registry(&self) -> &ToolRegistry {
        &self.registry
    }

    #[tracing::instrument(name = "runtime.tool", skip_all, fields(tool = %call.name))]
    pub async fn invoke(
        &self,
        context: &ToolContext,
        call: ToolCall,
        allow_mutation: bool,
    ) -> Result<(ToolResult, Vec<AppliedFile>), ToolError> {
        let entry = self.registry.lookup(context, &call.name)?;
        if entry.tool.access() == ToolAccess::Mutating && !allow_mutation {
            return Err(ToolError::Denied);
        }
        if !call.arguments.is_object() {
            return Err(ToolError::Invalid);
        }
        self.hooks.before(context, &call).await?;
        let name = call.name;
        let outcome = entry.tool.invoke(context, call.arguments).await;
        self.hooks.after(context, &name, outcome.is_ok()).await;
        let ToolOutcome { mut value, changes } = outcome?;
        let bytes = serde_json::to_vec(&value).map_err(|_| ToolError::OutputLimit)?;
        if bytes.len() > self.inline_bytes {
            let spill = match &self.spill {
                Some(spill) => spill.put(&context.session, &bytes).await.ok(),
                None => None,
            };
            let end = self.inline_bytes.saturating_div(8).min(bytes.len());
            value = json!({
                "truncated": true,
                "bytes": bytes.len(),
                "preview": String::from_utf8_lossy(&bytes[..end]),
                "spill_id": spill,
            });
        }
        Ok((
            ToolResult {
                call_id: call.call_id,
                output: value,
                failed: false,
            },
            changes,
        ))
    }
}

/// Produces a single unified diff from the earliest and latest states of each touched path.
#[derive(Default)]
pub struct TurnDiffTracker(BTreeMap<PathBuf, AppliedFile>);

impl TurnDiffTracker {
    pub fn record(&mut self, changes: Vec<AppliedFile>) {
        for change in changes {
            if let Some(existing) = self.0.get_mut(&change.path) {
                existing.after = change.after;
            } else {
                self.0.insert(change.path.clone(), change);
            }
        }
    }

    pub fn paths(&self) -> impl Iterator<Item = &Path> {
        self.0
            .values()
            .filter(|change| change.before != change.after)
            .map(|change| change.path.as_path())
    }

    pub fn unified_diff(&self) -> String {
        let mut diff = String::new();
        for change in self
            .0
            .values()
            .filter(|change| change.before != change.after)
        {
            let path = change.path.display();
            let before = change.before.as_deref().unwrap_or_default();
            let after = change.after.as_deref().unwrap_or_default();
            let old = change
                .before
                .as_ref()
                .map_or_else(|| "/dev/null".to_owned(), |_| format!("a/{path}"));
            let new = change
                .after
                .as_ref()
                .map_or_else(|| "/dev/null".to_owned(), |_| format!("b/{path}"));
            diff.push_str(
                &similar::TextDiff::from_lines(before, after)
                    .unified_diff()
                    .header(&old, &new)
                    .to_string(),
            );
        }
        diff
    }
}
