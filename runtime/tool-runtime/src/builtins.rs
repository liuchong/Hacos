use std::{collections::BTreeMap, path::PathBuf, sync::Arc};

use agent_protocol::SandboxMode;
use async_trait::async_trait;
use llm_gateway::ToolDefinition;
use patch_engine::{PatchDocument, apply_patch_in_root};
use sandbox_exec::{CommandRequest, SandboxExecutor};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{RuntimeTool, ToolAccess, ToolContext, ToolError, ToolOutcome, ToolRegistry};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PatchInput {
    patch: String,
}

pub struct ApplyPatchTool;

#[async_trait]
impl RuntimeTool for ApplyPatchTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "apply_patch".into(),
            description: "Apply a context patch to files inside the workspace.".into(),
            input_schema: json!({"type":"object","properties":{"patch":{"type":"string"}},"required":["patch"],"additionalProperties":false}),
        }
    }

    fn access(&self) -> ToolAccess {
        ToolAccess::Mutating
    }

    async fn invoke(&self, context: &ToolContext, args: Value) -> Result<ToolOutcome, ToolError> {
        if context.workspace.sandbox != SandboxMode::WorkspaceWrite {
            return Err(ToolError::Denied);
        }
        let input: PatchInput = serde_json::from_value(args).map_err(|_| ToolError::Invalid)?;
        let root = context.workspace.root.clone();
        tokio::task::spawn_blocking(move || {
            let patch = PatchDocument::parse(&input.patch)
                .map_err(|error| ToolError::Execution(error.to_string()))?;
            let changes = apply_patch_in_root(&root, &patch)
                .map_err(|error| ToolError::Execution(error.to_string()))?;
            let paths: Vec<_> = changes.iter().map(|change| &change.path).collect();
            Ok(ToolOutcome {
                value: json!({"paths": paths}),
                changes,
            })
        })
        .await
        .map_err(|_| ToolError::Execution("patch worker failed".into()))?
    }
}

pub struct UnifiedExecTool {
    executor: SandboxExecutor,
}

impl UnifiedExecTool {
    pub fn new(executor: SandboxExecutor) -> Self {
        Self { executor }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExecInput {
    program: PathBuf,
    args: Vec<String>,
}

#[async_trait]
impl RuntimeTool for UnifiedExecTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "run_command".into(),
            description:
                "Run an approved executable with explicit arguments in the workspace sandbox."
                    .into(),
            input_schema: json!({"type":"object","properties":{
                "program":{"type":"string"}, "args":{"type":"array","items":{"type":"string"}}
            },"required":["program","args"],"additionalProperties":false}),
        }
    }

    fn access(&self) -> ToolAccess {
        ToolAccess::Mutating
    }

    async fn invoke(&self, context: &ToolContext, args: Value) -> Result<ToolOutcome, ToolError> {
        if context.workspace.root != self.executor.workspace_root()
            || context.workspace.sandbox != self.executor.mode()
        {
            return Err(ToolError::Denied);
        }
        let input: ExecInput = serde_json::from_value(args).map_err(|_| ToolError::Invalid)?;
        let result = self
            .executor
            .run(CommandRequest {
                program: input.program,
                args: input.args,
                env: BTreeMap::new(),
            })
            .await
            .map_err(|error| ToolError::Execution(error.to_string()))?;
        Ok(ToolOutcome::value(json!({
            "exit_code": result.status.code(),
            "stdout": String::from_utf8_lossy(&result.stdout),
            "stderr": String::from_utf8_lossy(&result.stderr),
        })))
    }
}

pub struct GixGitTool;

#[async_trait]
impl RuntimeTool for GixGitTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "git_head".into(),
            description: "Read the current Git commit and reference in the workspace.".into(),
            input_schema: json!({"type":"object","additionalProperties":false}),
        }
    }

    fn access(&self) -> ToolAccess {
        ToolAccess::ReadOnly
    }

    async fn invoke(&self, context: &ToolContext, args: Value) -> Result<ToolOutcome, ToolError> {
        if !args.as_object().is_some_and(serde_json::Map::is_empty) {
            return Err(ToolError::Invalid);
        }
        let root = context.workspace.root.clone();
        tokio::task::spawn_blocking(move || {
            let git_path = root.join(".git");
            let metadata = git_path.symlink_metadata().map_err(|_| ToolError::Denied)?;
            if !metadata.is_dir() || metadata.is_symlink() {
                return Err(ToolError::Denied);
            }
            let repo = gix::open_opts(&root, gix::open::Options::isolated())
                .map_err(|_| ToolError::Execution("cannot open workspace Git metadata".into()))?;
            let head = repo
                .head()
                .map_err(|_| ToolError::Execution("cannot read workspace Git reference".into()))?;
            let reference = head.referent_name().map(ToString::to_string);
            let commit = head.id().map(|id| id.to_string());
            Ok(ToolOutcome::value(
                json!({"commit": commit, "reference": reference}),
            ))
        })
        .await
        .map_err(|_| ToolError::Execution("Git worker failed".into()))?
    }
}

pub struct CodeModeHost {
    tools: Arc<ToolRegistry>,
    limit: usize,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CodeInput {
    calls: Vec<CodeStep>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CodeStep {
    tool: String,
    args: Value,
}

impl CodeModeHost {
    pub fn new(tools: Arc<ToolRegistry>, limit: usize) -> Self {
        Self {
            tools,
            limit: limit.min(32),
        }
    }
}

#[async_trait]
impl RuntimeTool for CodeModeHost {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "run_tool_batch".into(),
            description: "Execute a bounded batch of approved read-only tool calls in order."
                .into(),
            input_schema: json!({"type":"object","properties":{"calls":{"type":"array","items":{
                "type":"object","properties":{"tool":{"type":"string"},"args":{"type":"object"}},"required":["tool","args"],"additionalProperties":false
            }}},"required":["calls"],"additionalProperties":false}),
        }
    }

    fn access(&self) -> ToolAccess {
        ToolAccess::ReadOnly
    }

    async fn invoke(&self, context: &ToolContext, args: Value) -> Result<ToolOutcome, ToolError> {
        let input: CodeInput = serde_json::from_value(args).map_err(|_| ToolError::Invalid)?;
        if input.calls.is_empty() || input.calls.len() > self.limit {
            return Err(ToolError::Invalid);
        }
        let mut approved = Vec::with_capacity(input.calls.len());
        for step in input.calls {
            let entry = self.tools.lookup(context, &step.tool)?;
            if entry.tool.access() != ToolAccess::ReadOnly
                || step.tool == "run_tool_batch"
                || !step.args.is_object()
            {
                return Err(ToolError::Denied);
            }
            approved.push((entry, step.args));
        }
        let mut result = Vec::with_capacity(approved.len());
        let mut total = 0usize;
        for (entry, args) in approved {
            let outcome = entry.tool.invoke(context, args).await?;
            let bytes = serde_json::to_vec(&outcome.value).map_err(|_| ToolError::OutputLimit)?;
            total = total.saturating_add(bytes.len());
            if total > 1024 * 1024 {
                return Err(ToolError::OutputLimit);
            }
            result.push(outcome.value);
        }
        Ok(ToolOutcome::value(Value::Array(result)))
    }
}
