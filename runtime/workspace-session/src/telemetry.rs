//! L0–L5 hierarchical context budget & telemetry hooks (Q15).

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContextTier {
    L0System,
    L1Tools,
    L2Skills,
    L3Memory,
    L4History,
    L5ActiveTurn,
}

impl ContextTier {
    pub fn label(self) -> &'static str {
        match self {
            Self::L0System => "L0 System & Role",
            Self::L1Tools => "L1 Tool Definitions",
            Self::L2Skills => "L2 Active Skills",
            Self::L3Memory => "L3 Scoped Memory",
            Self::L4History => "L4 Conversation History",
            Self::L5ActiveTurn => "L5 Current Turn",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ContextTierUsage {
    pub tier: ContextTier,
    pub label: String,
    pub tokens: u64,
    pub budget_tokens: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ContextTelemetrySnapshot {
    pub session_id: String,
    pub window_tokens: u64,
    pub total_tokens: u64,
    pub compaction_recommended: bool,
    pub tiers: Vec<ContextTierUsage>,
}

pub fn estimate_tokens(text: &str) -> u64 {
    if text.is_empty() {
        return 0;
    }
    (text.chars().count() as u64).div_ceil(4)
}

#[derive(Debug, Clone)]
pub struct TelemetryInputs<'a> {
    pub session_id: &'a str,
    pub system_prompt: &'a str,
    pub tool_count: usize,
    pub skill_tokens: u64,
    pub memory_tokens: u64,
    pub history_tokens: u64,
    pub active_turn_tokens: u64,
    pub window_tokens: u64,
}

pub fn build_context_telemetry(inputs: TelemetryInputs<'_>) -> ContextTelemetrySnapshot {
    let l0 = estimate_tokens(inputs.system_prompt).max(128);
    let l1 = (inputs.tool_count as u64) * 140;
    let window = inputs.window_tokens.max(16_384);
    let tiers = vec![
        ContextTierUsage {
            tier: ContextTier::L0System,
            label: ContextTier::L0System.label().to_string(),
            tokens: l0,
            budget_tokens: 4_000,
        },
        ContextTierUsage {
            tier: ContextTier::L1Tools,
            label: ContextTier::L1Tools.label().to_string(),
            tokens: l1,
            budget_tokens: 8_000,
        },
        ContextTierUsage {
            tier: ContextTier::L2Skills,
            label: ContextTier::L2Skills.label().to_string(),
            tokens: inputs.skill_tokens,
            budget_tokens: 12_000,
        },
        ContextTierUsage {
            tier: ContextTier::L3Memory,
            label: ContextTier::L3Memory.label().to_string(),
            tokens: inputs.memory_tokens,
            budget_tokens: 16_000,
        },
        ContextTierUsage {
            tier: ContextTier::L4History,
            label: ContextTier::L4History.label().to_string(),
            tokens: inputs.history_tokens,
            budget_tokens: window.saturating_mul(60) / 100,
        },
        ContextTierUsage {
            tier: ContextTier::L5ActiveTurn,
            label: ContextTier::L5ActiveTurn.label().to_string(),
            tokens: inputs.active_turn_tokens,
            budget_tokens: 16_000,
        },
    ];
    let total_tokens: u64 = tiers.iter().map(|t| t.tokens).sum();
    let compaction_recommended = total_tokens * 100 >= window * 80;
    ContextTelemetrySnapshot {
        session_id: inputs.session_id.to_string(),
        window_tokens: window,
        total_tokens,
        compaction_recommended,
        tiers,
    }
}
