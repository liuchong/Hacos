use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::Arc,
};

use agent_protocol::{ItemKind, SandboxMode, ToolCall, WorkspacePolicy};
use patch_engine::PatchDocument;
use sha2::{Digest, Sha256};

use crate::EngineError;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MutationPolicy {
    Deny,
    RequireApproval,
    AllowCurated,
}

pub struct ExecutionProfile {
    pub name: String,
    pub instructions: String,
    pub allowed_tools: Arc<BTreeSet<String>>,
    pub sandbox: SandboxMode,
    pub mutations: MutationPolicy,
    pub max_model_rounds: usize,
    pub max_tool_calls: usize,
    pub max_output_tokens: u32,
    pub context_bytes: usize,
    pub safety: L1SafetyInvariants,
}

pub struct ExecutionProfileRegistry(BTreeMap<String, Arc<ExecutionProfile>>);

impl ExecutionProfileRegistry {
    pub fn new(profiles: Vec<ExecutionProfile>) -> Result<Self, EngineError> {
        let mut entries = BTreeMap::new();
        for profile in profiles {
            if profile.name.is_empty()
                || profile.instructions.trim().is_empty()
                || !(1..=64).contains(&profile.max_model_rounds)
                || !(1..=128).contains(&profile.max_tool_calls)
                || profile.max_output_tokens == 0
                || !(1024..=4 * 1024 * 1024).contains(&profile.context_bytes)
                || entries
                    .insert(profile.name.clone(), Arc::new(profile))
                    .is_some()
            {
                return Err(EngineError::InvalidProfile);
            }
        }
        Ok(Self(entries))
    }

    pub(crate) fn get(&self, name: &str) -> Result<Arc<ExecutionProfile>, EngineError> {
        self.0.get(name).cloned().ok_or(EngineError::InvalidProfile)
    }
}

#[derive(Debug, Clone)]
pub struct L1SafetyInvariants {
    pub max_changed_files: usize,
    pub max_removed_files: usize,
    pub max_removed_share_percent: usize,
}

impl L1SafetyInvariants {
    pub fn verify_impact(&self, affected: usize, removed: usize) -> bool {
        affected <= self.max_changed_files
            && removed <= self.max_removed_files
            && removed <= affected
            && removed.saturating_mul(100)
                <= affected.saturating_mul(self.max_removed_share_percent)
    }
}

pub struct GuardianReviewer;

impl GuardianReviewer {
    pub(crate) fn requires_approval(
        profile: &ExecutionProfile,
        workspace: &WorkspacePolicy,
        call: &ToolCall,
        access: tool_runtime::ToolAccess,
    ) -> Result<bool, EngineError> {
        if access == tool_runtime::ToolAccess::ReadOnly {
            return Ok(false);
        }
        if profile.mutations == MutationPolicy::Deny {
            return Err(EngineError::ToolDenied);
        }
        if call.name == "apply_patch" {
            let source = call.arguments["patch"]
                .as_str()
                .ok_or(EngineError::ToolDenied)?;
            let patch = PatchDocument::parse(source).map_err(|_| EngineError::ToolDenied)?;
            let (changed, removed) = patch.impact();
            if workspace.sandbox != SandboxMode::WorkspaceWrite
                || !profile.safety.verify_impact(changed, removed)
            {
                return Err(EngineError::ToolDenied);
            }
        }
        Ok(profile.mutations == MutationPolicy::RequireApproval)
    }
}

#[derive(Default, Clone)]
pub struct RequestContext {
    pub channel: String,
    pub locale: String,
    pub skills: Vec<String>,
    pub memory: Vec<String>,
}

pub struct PromptAssembler;

impl PromptAssembler {
    pub fn assemble(profile: &ExecutionProfile, context: &RequestContext) -> (String, String) {
        let dynamic = format!(
            "<request_context>\n<channel>{}</channel>\n<locale>{}</locale>\n<skills>{}</skills>\n<memory>{}</memory>\n</request_context>",
            escape(&context.channel),
            escape(&context.locale),
            escape(&context.skills.join("\n")),
            escape(&context.memory.join("\n")),
        );
        (profile.instructions.clone(), dynamic)
    }
}

fn escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

#[derive(Default)]
pub struct LoopGuard {
    seen: BTreeMap<[u8; 32], u8>,
}

impl LoopGuard {
    pub fn record(&mut self, call: &ToolCall) -> Result<(), EngineError> {
        let fingerprint = Sha256::digest(format!("{}\0{}", call.name, call.arguments)).into();
        let repeats = self.seen.entry(fingerprint).or_default();
        *repeats = repeats.saturating_add(1);
        if *repeats >= 3 {
            return Err(EngineError::LoopDetected);
        }
        Ok(())
    }
}

pub struct ContextCompactor;

impl ContextCompactor {
    pub(crate) fn compact(history: &[ItemKind], limit: usize) -> Option<(usize, String)> {
        let mut bytes = 0usize;
        let mut boundary = 0;
        for (index, item) in history.iter().enumerate().rev() {
            bytes = bytes.saturating_add(serde_json::to_vec(item).ok()?.len());
            if matches!(
                item,
                ItemKind::UserMessage(_) | ItemKind::AssistantMessage(_)
            ) && bytes <= limit / 2
            {
                boundary = index;
            }
        }
        if bytes <= limit || boundary == 0 {
            return None;
        }
        let mut retained = VecDeque::new();
        let mut used = 0usize;
        for item in history[..boundary].iter().rev() {
            let line = match item {
                ItemKind::ContextSummary(summary) => summary.clone(),
                ItemKind::ToolResult(result) => {
                    format!("Tool result {}: {}", result.call_id, result.output)
                }
                ItemKind::UserMessage(text) => format!("User: {text}"),
                _ => continue,
            };
            let cap = (limit / 3).min(4096);
            let remaining = cap.saturating_sub(used);
            if remaining < 16 {
                break;
            }
            let end = line.floor_char_boundary(line.len().min(remaining - 1));
            retained.push_front(line[..end].to_owned());
            used += end + 1;
        }
        let summary = retained.into_iter().collect::<Vec<_>>().join("\n");
        Some((boundary, summary))
    }
}

#[derive(Debug, Clone)]
pub struct RoleNode {
    pub name: String,
    pub profile: String,
    pub after: BTreeSet<String>,
}

pub struct RoleDagCoordinator;

impl RoleDagCoordinator {
    pub fn ordered(
        nodes: Vec<RoleNode>,
        profiles: &ExecutionProfileRegistry,
    ) -> Result<Vec<RoleNode>, EngineError> {
        let mut pending = BTreeMap::new();
        for node in nodes {
            profiles.get(&node.profile)?;
            if node.name.is_empty() || pending.insert(node.name.clone(), node).is_some() {
                return Err(EngineError::InvalidRoles);
            }
        }
        let mut complete = BTreeSet::new();
        let mut ordered = Vec::with_capacity(pending.len());
        while !pending.is_empty() {
            let next = pending
                .iter()
                .find(|(_, node)| node.after.is_subset(&complete))
                .map(|(name, _)| name.clone())
                .ok_or(EngineError::InvalidRoles)?;
            let node = pending.remove(&next).ok_or(EngineError::InvalidRoles)?;
            complete.insert(next);
            ordered.push(node);
        }
        Ok(ordered)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_destructive_changes_above_either_impact_bound() {
        let safety = L1SafetyInvariants {
            max_changed_files: 6,
            max_removed_files: 2,
            max_removed_share_percent: 40,
        };
        assert!(safety.verify_impact(5, 2));
        assert!(!safety.verify_impact(7, 0));
        assert!(!safety.verify_impact(3, 2));
        assert!(!safety.verify_impact(6, 3));
    }
}
