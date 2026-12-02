use std::{collections::BTreeSet, io::Read, path::Path, sync::Arc, time::Duration};

use agent_protocol::ToolCall;
use async_trait::async_trait;
use serde::Deserialize;

use crate::{ToolContext, ToolError, valid_tool_name};

#[async_trait]
pub trait ToolHook: Send + Sync {
    async fn before(&self, context: &ToolContext, call: &ToolCall) -> Result<(), ToolError>;
    async fn after(&self, context: &ToolContext, name: &str, succeeded: bool);
}

#[derive(Default)]
pub struct HookDispatcher {
    hooks: Vec<Arc<dyn ToolHook>>,
}

impl HookDispatcher {
    pub fn new(hooks: Vec<Arc<dyn ToolHook>>) -> Self {
        Self { hooks }
    }

    pub(crate) async fn before(
        &self,
        context: &ToolContext,
        call: &ToolCall,
    ) -> Result<(), ToolError> {
        for hook in &self.hooks {
            tokio::time::timeout(Duration::from_secs(2), hook.before(context, call))
                .await
                .map_err(|_| ToolError::Deadline)??;
        }
        Ok(())
    }

    pub(crate) async fn after(&self, context: &ToolContext, name: &str, succeeded: bool) {
        for hook in &self.hooks {
            if tokio::time::timeout(Duration::from_secs(2), hook.after(context, name, succeeded))
                .await
                .is_err()
            {
                tracing::warn!(tool = name, "tool audit hook exceeded deadline");
            }
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PluginManifest {
    pub name: String,
    pub remote: String,
    pub tools: BTreeSet<String>,
}

pub struct PluginManifestLoader;

impl PluginManifestLoader {
    pub fn read(
        path: &Path,
        configured_remotes: &BTreeSet<String>,
    ) -> Result<PluginManifest, ToolError> {
        const LIMIT: u64 = 64 * 1024;
        let metadata = path.symlink_metadata().map_err(|_| ToolError::Invalid)?;
        if !metadata.is_file() || metadata.is_symlink() || metadata.len() > LIMIT {
            return Err(ToolError::Invalid);
        }
        let file = std::fs::File::open(path).map_err(|_| ToolError::Invalid)?;
        let mut bytes = Vec::new();
        file.take(LIMIT + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| ToolError::Invalid)?;
        if bytes.len() as u64 > LIMIT {
            return Err(ToolError::Invalid);
        }
        let manifest: PluginManifest =
            serde_json::from_slice(&bytes).map_err(|_| ToolError::Invalid)?;
        if !valid_tool_name(&manifest.name)
            || !configured_remotes.contains(&manifest.remote)
            || manifest.tools.is_empty()
            || manifest.tools.iter().any(|name| !valid_tool_name(name))
        {
            return Err(ToolError::Invalid);
        }
        Ok(manifest)
    }
}
