use crate::rules::spec::{
    AddressedReason, MAX_PREDICATE_DEPTH, MAX_RULE_BRANCHES, MatchMode, Predicate, RuleBranch,
    RuleSpec, RuleValidationError, TextScope,
};
use regex::Regex;
use serde::{Deserialize, Serialize};
use domain_proto::im::{ImChannel, ImIdentityKind, NormalizedEvent};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RuleMatchResult {
    pub matched: bool,
    pub matched_branch_ids: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub addressed_reason: Option<AddressedReason>,
    pub trace: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PreviewContext {
    pub target_key: String,
    pub target_id: String,
    pub default_channel: ImChannel,
    pub default_identity_kind: ImIdentityKind,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DryRunPreviewItem {
    pub event_id: String,
    pub message_id: String,
    pub matched: bool,
    pub matched_branch_ids: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub addressed_reason: Option<AddressedReason>,
    pub routed_target_id: String,
    pub fixed_identity_kind: ImIdentityKind,
    pub trace: Vec<String>,
}

pub fn validate_rule_spec(spec: &RuleSpec) -> Result<(), RuleValidationError> {
    let count = spec.branches.len();
    if count == 0 || count > MAX_RULE_BRANCHES {
        return Err(RuleValidationError::BranchCountOutOfRange {
            max: MAX_RULE_BRANCHES,
            got: count,
        });
    }
    for branch in &spec.branches {
        if branch.id.trim().is_empty() {
            return Err(RuleValidationError::InvalidBranch {
                branch_id: branch.id.clone(),
                reason: "branch id must not be empty".to_string(),
            });
        }
        validate_predicate(&branch.id, &branch.predicate, 1)?;
    }
    Ok(())
}

fn validate_predicate(
    branch_id: &str,
    predicate: &Predicate,
    depth: usize,
) -> Result<(), RuleValidationError> {
    if depth > MAX_PREDICATE_DEPTH {
        return Err(RuleValidationError::DepthExceeded {
            max: MAX_PREDICATE_DEPTH,
            got: depth,
        });
    }
    match predicate {
        Predicate::All(items) | Predicate::Any(items) => {
            if items.is_empty() {
                return Err(RuleValidationError::InvalidBranch {
                    branch_id: branch_id.to_string(),
                    reason: "all/any predicate list must not be empty".to_string(),
                });
            }
            for item in items {
                validate_predicate(branch_id, item, depth + 1)?;
            }
        }
        Predicate::Not(inner) => validate_predicate(branch_id, inner, depth + 1)?,
        Predicate::Text { pattern, mode, .. } => {
            if *mode == MatchMode::Regex {
                Regex::new(pattern).map_err(|e| RuleValidationError::InvalidBranch {
                    branch_id: branch_id.to_string(),
                    reason: e.to_string(),
                })?;
            }
        }
        Predicate::Channel(_)
        | Predicate::ConnectionId(_)
        | Predicate::ChatId(_)
        | Predicate::Dm(_)
        | Predicate::EventKinds(_)
        | Predicate::SenderId(_)
        | Predicate::Mentions { .. }
        | Predicate::AddressedSelf { .. }
        | Predicate::TriggerKind(_) => {}
    }
    Ok(())
}

/// Strict priority: `Reply > ThreadRoot > ThreadMention > ThreadParticipation`.
pub fn resolve_addressed_self(event: &NormalizedEvent) -> Option<AddressedReason> {
    if event.replied_to_self {
        Some(AddressedReason::Reply)
    } else if event.thread_root_by_self {
        Some(AddressedReason::ThreadRoot)
    } else if event.thread_mentioned_self {
        Some(AddressedReason::ThreadMention)
    } else if event.thread_participated_by_self {
        Some(AddressedReason::ThreadParticipation)
    } else {
        None
    }
}

pub fn evaluate_rule_spec(spec: &RuleSpec, event: &NormalizedEvent) -> RuleMatchResult {
    let addressed = resolve_addressed_self(event);
    let mut matched_branch_ids = Vec::new();
    let mut trace = Vec::new();
    for branch in &spec.branches {
        if !branch.enabled {
            trace.push(format!("branch:{} disabled", branch.id));
            continue;
        }
        if eval_predicate(&branch.predicate, event, addressed) {
            trace.push(format!("branch:{} MATCHED", branch.id));
            matched_branch_ids.push(branch.id.clone());
        } else {
            trace.push(format!("branch:{} missed", branch.id));
        }
    }
    RuleMatchResult {
        matched: !matched_branch_ids.is_empty(),
        matched_branch_ids,
        addressed_reason: addressed,
        trace,
    }
}

pub fn first_matching_branch<'a>(
    spec: &'a RuleSpec,
    event: &NormalizedEvent,
) -> Option<&'a RuleBranch> {
    let addressed = resolve_addressed_self(event);
    spec.branches
        .iter()
        .find(|branch| branch.enabled && eval_predicate(&branch.predicate, event, addressed))
}

/// Pure zero-side-effect dry-run evaluation against historical events.
pub fn preview_subscription(
    spec: &RuleSpec,
    events: &[NormalizedEvent],
    ctx: &PreviewContext,
) -> Vec<DryRunPreviewItem> {
    events
        .iter()
        .map(|ev| {
            let res = evaluate_rule_spec(spec, ev);
            DryRunPreviewItem {
                event_id: ev.event_id.clone(),
                message_id: ev.message_id.clone(),
                matched: res.matched,
                matched_branch_ids: res.matched_branch_ids,
                addressed_reason: res.addressed_reason,
                routed_target_id: ctx.target_id.clone(),
                fixed_identity_kind: ctx.default_identity_kind,
                trace: res.trace,
            }
        })
        .collect()
}

fn eval_predicate(
    pred: &Predicate,
    event: &NormalizedEvent,
    addressed: Option<AddressedReason>,
) -> bool {
    match pred {
        Predicate::All(items) => items
            .iter()
            .all(|p| eval_predicate(p, event, addressed)),
        Predicate::Any(items) => items
            .iter()
            .any(|p| eval_predicate(p, event, addressed)),
        Predicate::Not(inner) => !eval_predicate(inner, event, addressed),
        Predicate::Channel(ch) => event.channel == *ch,
        Predicate::ConnectionId(id) => event.connection_id == *id,
        Predicate::ChatId(chat) => event.conversation_id == *chat,
        Predicate::Dm(expected) => (event.chat_type == "p2p") == *expected,
        Predicate::EventKinds(kinds) => kinds.iter().any(|k| k == &event.event_kind),
        Predicate::SenderId(sender) => event.sender_id == *sender,
        Predicate::Mentions {
            direct_self,
            mention_all,
            user_id,
        } => {
            if let Some(req_self) = direct_self
                && event.direct_mention_self != *req_self
            {
                return false;
            }
            if let Some(req_all) = mention_all
                && event.mention_all != *req_all
            {
                return false;
            }
            if let Some(uid) = user_id
                && !event
                    .mentions
                    .iter()
                    .any(|m| m.user_id.as_deref() == Some(uid.as_str()))
            {
                return false;
            }
            true
        }
        Predicate::AddressedSelf { allowed_reasons } => match addressed {
            None => false,
            Some(reason) => match allowed_reasons {
                None => true,
                Some(list) => list.contains(&reason),
            },
        },
        Predicate::Text {
            pattern,
            scope,
            mode,
        } => match_text(&event.text, pattern, *scope, *mode),
        Predicate::TriggerKind(kinds) => kinds.iter().any(|k| k == &event.trigger_kind),
    }
}

fn match_text(text: &str, pattern: &str, scope: TextScope, mode: MatchMode) -> bool {
    let matcher = |segment: &str| -> bool {
        match mode {
            MatchMode::Contains => segment.contains(pattern),
            MatchMode::Prefix => segment.starts_with(pattern),
            MatchMode::Regex => Regex::new(pattern)
                .map(|re| re.is_match(segment))
                .unwrap_or(false),
        }
    };
    match scope {
        TextScope::Full => matcher(text),
        TextScope::FirstLine => {
            let first = text.lines().next().unwrap_or("");
            matcher(first)
        }
        TextScope::AnyLine => text.lines().any(matcher),
    }
}
