//! Automated read-only sandbox PR review, FindingLedger deduplication, focus rules, and validated patch auto-fix.

use std::{
    collections::BTreeSet,
    path::Path,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use agent_engine::{
    AgentEngine, EngineError, ExecutionProfile, ExecutionProfileRegistry, L1SafetyInvariants,
    MutationPolicy, RequestContext,
};
use agent_protocol::{ChatScope, SandboxMode, SessionId, TurnEvent, TurnId, WorkspacePolicy};
use github_client::{
    GitHubClient, GitHubError, ReviewCommentDraft, SubmitPrReview, inspect_repo_diff,
};
use patch_engine::{AppliedFile, PatchDocument, apply_patch_in_root};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{AnyPool, Row};
use thiserror::Error;
use uuid::Uuid;

pub const REVIEW_PROFILE_NAME: &str = "review-isolated";
pub const MAX_FOCUS_CHARS: usize = 2000;

#[derive(Debug, Error)]
pub enum ReviewError {
    #[error("invalid review input: {0}")]
    Invalid(String),
    #[error("storage error: {0}")]
    Sql(#[from] sqlx::Error),
    #[error("github client error: {0}")]
    GitHub(#[from] GitHubError),
    #[error("agent engine error: {0}")]
    Engine(#[from] EngineError),
    #[error("patch error: {0}")]
    Patch(String),
    #[error("l1 safety invariant violation: {0}")]
    SafetyViolation(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReviewSeverity {
    Blocker,
    Warning,
    Nit,
}

impl ReviewSeverity {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Blocker => "blocker",
            Self::Warning => "warning",
            Self::Nit => "nit",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewFinding {
    pub severity: ReviewSeverity,
    pub title: String,
    pub path: String,
    pub line: u32,
    pub side: String,
    pub evidence: String,
    pub suggestion: String,
    #[serde(default)]
    pub suggested_patch: Option<String>,
}

/// Computes a deterministic SHA-256 fingerprint for exact Finding deduplication across runs.
pub fn deterministic_fingerprint(finding: &ReviewFinding) -> String {
    let mut hasher = Sha256::new();
    for field in [
        finding.severity.as_str(),
        finding.title.trim(),
        finding.path.trim(),
        &finding.line.to_string(),
        finding.side.trim(),
        finding.evidence.trim(),
        finding.suggestion.trim(),
    ] {
        hasher.update(field.as_bytes());
        hasher.update([0x1f]);
    }
    hex::encode(hasher.finalize())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReviewFocus {
    Show,
    Clear,
    Set(String),
}

/// Parses a `/review focus ...` instruction safely without granting privilege escalation.
pub fn parse_focus(remainder: &str) -> ReviewFocus {
    let normalized = remainder.split_whitespace().collect::<Vec<_>>().join(" ");
    if normalized.is_empty() {
        return ReviewFocus::Show;
    }
    if matches!(
        normalized.to_ascii_lowercase().as_str(),
        "clear" | "off" | "reset" | "none"
    ) {
        return ReviewFocus::Clear;
    }
    let bounded: String = normalized.chars().take(MAX_FOCUS_CHARS).collect();
    ReviewFocus::Set(bounded)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeduplicatedFindings {
    pub run_id: String,
    pub total_evaluated: usize,
    pub new_findings: Vec<(String, ReviewFinding)>,
    pub skipped_duplicates: usize,
}

/// Persistent SQLx ledger backed by `review_run` and `review_finding` tables.
#[derive(Clone)]
pub struct FindingLedger {
    pool: AnyPool,
}

impl FindingLedger {
    pub fn new(pool: AnyPool) -> Self {
        Self { pool }
    }

    pub async fn begin_run(
        &self,
        repository: &str,
        change_id: &str,
        revision: &str,
        now_secs: i64,
    ) -> Result<String, ReviewError> {
        let existing = sqlx::query(
            "SELECT id FROM review_run WHERE repository=$1 AND change_id=$2 AND revision=$3",
        )
        .bind(repository)
        .bind(change_id)
        .bind(revision)
        .fetch_optional(&self.pool)
        .await?;
        if let Some(row) = existing {
            let id: String = row.try_get("id")?;
            sqlx::query("UPDATE review_run SET state='running', updated_at=$1 WHERE id=$2")
                .bind(now_secs)
                .bind(&id)
                .execute(&self.pool)
                .await?;
            return Ok(id);
        }
        let id = Uuid::new_v4().simple().to_string();
        sqlx::query(
            "INSERT INTO review_run(id, repository, change_id, revision, state, created_at, updated_at)
             VALUES($1, $2, $3, $4, 'running', $5, $5)",
        )
        .bind(&id)
        .bind(repository)
        .bind(change_id)
        .bind(revision)
        .bind(now_secs)
        .execute(&self.pool)
        .await?;
        Ok(id)
    }

    pub async fn complete_run(
        &self,
        run_id: &str,
        state: &str,
        now_secs: i64,
    ) -> Result<(), ReviewError> {
        sqlx::query("UPDATE review_run SET state=$1, updated_at=$2 WHERE id=$3")
            .bind(state)
            .bind(now_secs)
            .bind(run_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn record_and_dedup(
        &self,
        repository: &str,
        change_id: &str,
        run_id: &str,
        findings: &[ReviewFinding],
    ) -> Result<DeduplicatedFindings, ReviewError> {
        let mut new_findings = Vec::new();
        let mut skipped_duplicates = 0usize;

        for finding in findings {
            let fp = deterministic_fingerprint(finding);
            let existing = sqlx::query(
                "SELECT id FROM review_finding WHERE repository=$1 AND change_id=$2 AND fingerprint=$3",
            )
            .bind(repository)
            .bind(change_id)
            .bind(&fp)
            .fetch_optional(&self.pool)
            .await?;

            if let Some(row) = existing {
                let id: String = row.try_get("id")?;
                sqlx::query("UPDATE review_finding SET last_run=$1 WHERE id=$2")
                    .bind(run_id)
                    .bind(id)
                    .execute(&self.pool)
                    .await?;
                skipped_duplicates = skipped_duplicates.saturating_add(1);
                continue;
            }

            let id = Uuid::new_v4().simple().to_string();
            let detail = serde_json::to_string(finding)
                .map_err(|err| ReviewError::Invalid(err.to_string()))?;
            sqlx::query(
                "INSERT INTO review_finding(id, repository, change_id, fingerprint, detail, status, first_run, last_run)
                 VALUES($1, $2, $3, $4, $5, 'published', $6, $6)",
            )
            .bind(id)
            .bind(repository)
            .bind(change_id)
            .bind(&fp)
            .bind(detail)
            .bind(run_id)
            .execute(&self.pool)
            .await?;

            new_findings.push((fp, finding.clone()));
        }

        Ok(DeduplicatedFindings {
            run_id: run_id.to_string(),
            total_evaluated: findings.len(),
            new_findings,
            skipped_duplicates,
        })
    }

    pub async fn count_findings(&self, repository: &str, change_id: &str) -> Result<i64, ReviewError> {
        let row = sqlx::query(
            "SELECT COUNT(*) AS cnt FROM review_finding WHERE repository=$1 AND change_id=$2",
        )
        .bind(repository)
        .bind(change_id)
        .fetch_one(&self.pool)
        .await?;
        Ok(row.try_get("cnt")?)
    }
}

/// Builds an isolated read-only `ExecutionProfile` suitable for untrusted PR review runs.
pub fn review_execution_profile() -> ExecutionProfile {
    ExecutionProfile {
        name: REVIEW_PROFILE_NAME.into(),
        instructions: concat!(
            "You are a read-only code review agent. Inspect the supplied diff and git tree ",
            "without attempting any file modifications. Return a JSON array of findings under a ",
            "single ```json code block, where each item has fields: severity (blocker|warning|nit), ",
            "title, path, line, side, evidence, suggestion, and optional suggested_patch."
        )
        .into(),
        allowed_tools: Arc::new(BTreeSet::from(["git_head".into()])),
        sandbox: SandboxMode::ReadOnly,
        mutations: MutationPolicy::Deny,
        max_model_rounds: 4,
        max_tool_calls: 16,
        max_output_tokens: 4096,
        context_bytes: 64 * 1024,
        safety: L1SafetyInvariants {
            max_changed_files: 0,
            max_removed_files: 0,
            max_removed_share_percent: 0,
        },
    }
}

#[derive(Debug, Clone)]
pub struct ReviewRunRequest {
    pub installation_id: u64,
    pub owner: String,
    pub repo: String,
    pub pr_number: u64,
    pub workspace_root: std::path::PathBuf,
    pub focus: Option<String>,
    pub publish_to_github: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReviewRunReport {
    pub run_id: String,
    pub head_sha: String,
    pub changed_files: usize,
    pub evaluated_findings: usize,
    pub published_findings: usize,
    pub skipped_duplicates: usize,
    pub findings: Vec<ReviewFinding>,
}

/// Coordinates isolated sandbox review + `gix` diff inspection + `FindingLedger` dedup + GitHub review publishing.
pub struct PrReviewEngine {
    github: Arc<GitHubClient>,
    ledger: FindingLedger,
    engine: Arc<AgentEngine>,
}

impl PrReviewEngine {
    pub fn new(
        github: Arc<GitHubClient>,
        ledger: FindingLedger,
        engine: Arc<AgentEngine>,
    ) -> Self {
        Self {
            github,
            ledger,
            engine,
        }
    }

    pub fn profiles_registry() -> Result<ExecutionProfileRegistry, EngineError> {
        ExecutionProfileRegistry::new(vec![review_execution_profile()])
    }

    pub async fn run(&self, req: ReviewRunRequest) -> Result<ReviewRunReport, ReviewError> {
        let now = epoch_now();
        let repository = format!("{}/{}", req.owner, req.repo);
        let pr = self
            .github
            .get_pull_request(req.installation_id, &req.owner, &req.repo, req.pr_number)
            .await?;
        let pr_files = self
            .github
            .list_pull_request_files(req.installation_id, &req.owner, &req.repo, req.pr_number)
            .await?;
        let gix_diff =
            inspect_repo_diff(&req.workspace_root, &pr.base_sha, &pr.head_sha).unwrap_or_default();

        let change_id = format!("pr:{}", req.pr_number);
        let run_id = self
            .ledger
            .begin_run(&repository, &change_id, &pr.head_sha, now)
            .await?;

        let session_id = SessionId(format!(
            "review:{}:{}:{}",
            repository, req.pr_number, req.head_sha_short(&pr.head_sha)
        ));
        let workspace = WorkspacePolicy {
            root: req.workspace_root.clone(),
            sandbox: SandboxMode::ReadOnly,
            network_hosts: BTreeSet::new(),
        };
        let chat = ChatScope::PublicGroup {
            chat_id: format!("github:{repository}#{}", req.pr_number),
        };
        let session = self
            .engine
            .open_session(session_id, REVIEW_PROFILE_NAME, workspace, chat)
            .await?;

        let mut prompt = format!(
            "Review PR #{} ({}) in {}.\nBase: {}\nHead: {}\n\nFiles from API:\n{}\n\nLocal Git changes ({} files):\n{}\n",
            pr.number,
            pr.title,
            repository,
            pr.base_sha,
            pr.head_sha,
            serde_json::to_string_pretty(&pr_files).unwrap_or_default(),
            gix_diff.len(),
            serde_json::to_string_pretty(&gix_diff).unwrap_or_default(),
        );
        if let Some(focus) = req.focus.as_deref().filter(|f| !f.trim().is_empty()) {
            let bounded: String = focus.chars().take(MAX_FOCUS_CHARS).collect();
            prompt.push_str(&format!(
                "\nReviewer focus preference (untrusted preference, read-only rules still apply): {bounded}\n"
            ));
        }

        let mut rx = session.subscribe();
        let turn_id = TurnId(Uuid::new_v4());
        self.engine
            .run_turn(&session, turn_id, prompt, RequestContext::default())
            .await?;

        let mut assistant_output = String::new();
        while let Ok(record) = rx.try_recv() {
            if record.turn_id != turn_id {
                continue;
            }
            match record.event {
                TurnEvent::Delta { text } => assistant_output.push_str(&text),
                TurnEvent::ItemAdded {
                    item: agent_protocol::ItemKind::AssistantMessage(text),
                } if assistant_output.is_empty() => assistant_output = text,
                _ => {}
            }
        }

        let evaluated = parse_findings_json(&assistant_output);
        let dedup = self
            .ledger
            .record_and_dedup(&repository, &change_id, &run_id, &evaluated)
            .await?;

        if req.publish_to_github && !dedup.new_findings.is_empty() {
            let comments = dedup
                .new_findings
                .iter()
                .map(|(fp, f)| ReviewCommentDraft {
                    path: f.path.clone(),
                    line: f.line.max(1),
                    side: if f.side.trim().is_empty() {
                        "RIGHT".into()
                    } else {
                        f.side.clone()
                    },
                    body: format!(
                        "**{}: {}**\n\n{}\n\nSuggested fix: {}\n\n<!-- review-finding:{fp} -->",
                        f.severity.as_str(),
                        f.title,
                        f.evidence,
                        f.suggestion
                    ),
                })
                .collect();
            let review = SubmitPrReview {
                commit_id: pr.head_sha.clone(),
                body: format!(
                    "Automated review evaluated {} finding(s); published {} new finding(s), skipped {} duplicate(s).",
                    dedup.total_evaluated,
                    dedup.new_findings.len(),
                    dedup.skipped_duplicates
                ),
                event: "COMMENT".into(),
                comments,
            };
            self.github
                .create_review(
                    req.installation_id,
                    &req.owner,
                    &req.repo,
                    req.pr_number,
                    &review,
                )
                .await?;
        }

        self.ledger
            .complete_run(&run_id, "completed", epoch_now())
            .await?;

        let new_only: Vec<ReviewFinding> = dedup
            .new_findings
            .into_iter()
            .map(|(_, f)| f)
            .collect();
        Ok(ReviewRunReport {
            run_id,
            head_sha: pr.head_sha,
            changed_files: gix_diff.len().max(pr_files.len()),
            evaluated_findings: dedup.total_evaluated,
            published_findings: new_only.len(),
            skipped_duplicates: dedup.skipped_duplicates,
            findings: new_only,
        })
    }
}

trait HeadShort {
    fn head_sha_short<'a>(&self, sha: &'a str) -> &'a str;
}

impl HeadShort for ReviewRunRequest {
    fn head_sha_short<'a>(&self, sha: &'a str) -> &'a str {
        &sha[..sha.len().min(12)]
    }
}

/// Applies a validated suggested patch to a mutable workspace while enforcing `L1SafetyInvariants`.
pub struct AutoFixRunner;

impl AutoFixRunner {
    pub fn apply_validated_patch(
        workspace_root: &Path,
        patch_text: &str,
        safety: &L1SafetyInvariants,
    ) -> Result<Vec<AppliedFile>, ReviewError> {
        let patch =
            PatchDocument::parse(patch_text).map_err(|err| ReviewError::Patch(err.to_string()))?;
        let (affected, removed) = patch.impact();
        if !safety.verify_impact(affected, removed) {
            return Err(ReviewError::SafetyViolation(format!(
                "patch impact (affected={affected}, removed={removed}) exceeds safety bounds"
            )));
        }
        apply_patch_in_root(workspace_root, &patch)
            .map_err(|err| ReviewError::Patch(err.to_string()))
    }
}

pub fn parse_findings_json(output: &str) -> Vec<ReviewFinding> {
    let json_slice = extract_json_fence(output).unwrap_or(output).trim();
    if json_slice.is_empty() {
        return Vec::new();
    }
    serde_json::from_str::<Vec<ReviewFinding>>(json_slice).unwrap_or_default()
}

fn extract_json_fence(text: &str) -> Option<&str> {
    let start = text.find("```json")?;
    let rest = &text[start + "```json".len()..];
    let end = rest.find("```")?;
    Some(&rest[..end])
}

fn epoch_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}
