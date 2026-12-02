use std::{
    collections::BTreeSet,
    fs,
    path::Path,
    process::Command,
    sync::{Arc, Mutex},
    time::Duration,
};

use agent_engine::{
    AgentEngine, CheckpointStore, L1SafetyInvariants, RolloutStore,
};
use agent_protocol::{ChatScope, SandboxMode, WorkspacePolicy};
use async_trait::async_trait;
use axum::{
    Json, Router,
    extract::State,
    routing::{get, post},
};
use futures_util::stream;
use github_client::{GitHubAppConfig, GitHubClient};
use llm_gateway::{
    AuthCooldown, BudgetLimiter, CircuitBreaker, CompletionRequest, CompletionStream,
    ModelGateway, ProviderAdapter, ProviderError, ProviderEvent, StreamGuard,
};
use pr_review::{
    AutoFixRunner, FindingLedger, PrReviewEngine, ReviewFocus, ReviewRunRequest, parse_focus,
};
use serde_json::{Value, json};
use state_store::StateDatabase;
use tokio::net::TcpListener;
use tool_runtime::{ApplyPatchTool, GixGitTool, HookDispatcher, ToolExecutor, ToolRegistry};
use url::Url;
use zeroize::Zeroizing;

fn generate_test_rsa_pem(dir: &Path) -> Result<String, Box<dyn std::error::Error>> {
    let key_path = dir.join("app_key.pem");
    let status = Command::new("openssl")
        .args(["genpkey", "-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048", "-out"])
        .arg(&key_path)
        .status()?;
    if !status.success() {
        return Err("openssl genpkey failed".into());
    }
    Ok(fs::read_to_string(key_path)?)
}

fn git_run(repo: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .current_dir(repo)
        .args(args)
        .output()
        .expect("run git");
    assert!(
        out.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

struct ReviewMockLlm {
    finding_json: String,
}

#[async_trait]
impl ProviderAdapter for ReviewMockLlm {
    async fn stream_completion(
        &self,
        _request: &CompletionRequest,
    ) -> Result<CompletionStream, ProviderError> {
        let reply = format!("```json\n{}\n```", self.finding_json);
        Ok(Box::pin(stream::iter([
            Ok(ProviderEvent::Text(reply)),
            Ok(ProviderEvent::End),
        ])))
    }

    async fn models_catalog(&self) -> Result<Vec<String>, ProviderError> {
        Ok(vec!["review-model".into()])
    }
}

#[derive(Default)]
struct MockGitHubState {
    base_sha: String,
    head_sha: String,
    posted_reviews: Vec<Value>,
}

#[tokio::test]
async fn pr_review_sandbox_ledger_dedup_and_validated_autofix()
-> Result<(), Box<dyn std::error::Error>> {
    let temp = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR"))?;
    let pem = generate_test_rsa_pem(temp.path())?;

    // 1. Create a real temporary Git repository with base + buggy head commit.
    let repo_dir = temp.path().join("repo");
    fs::create_dir_all(repo_dir.join("src"))?;
    git_run(&repo_dir, &["init"]);
    git_run(&repo_dir, &["config", "user.email", "ci@example.com"]);
    git_run(&repo_dir, &["config", "user.name", "CI"]);
    fs::write(
        repo_dir.join("src/calc.rs"),
        "pub fn divide(a: i32, b: i32) -> i32 { if b == 0 { 0 } else { a / b } }\n",
    )?;
    git_run(&repo_dir, &["add", "."]);
    git_run(&repo_dir, &["commit", "--no-gpg-sign", "-m", "base"]);
    let base_sha = git_run(&repo_dir, &["rev-parse", "HEAD"]);

    fs::write(
        repo_dir.join("src/calc.rs"),
        "pub fn divide(a: i32, b: i32) -> i32 { a / b }\n",
    )?;
    git_run(&repo_dir, &["add", "."]);
    git_run(&repo_dir, &["commit", "--no-gpg-sign", "-m", "introduce division bug"]);
    let head_sha = git_run(&repo_dir, &["rev-parse", "HEAD"]);

    // 2. Spin up local Mock GitHub App HTTP Server.
    let gh_state = Arc::new(Mutex::new(MockGitHubState {
        base_sha: base_sha.clone(),
        head_sha: head_sha.clone(),
        posted_reviews: Vec::new(),
    }));
    let app = Router::new()
        .route(
            "/app/installations/{id}/access_tokens",
            post(|| async {
                Json(json!({ "token": "ghs_mock_install_token", "expires_at": "2099-01-01T00:00:00Z" }))
            }),
        )
        .route(
            "/repos/{owner}/{repo}/pulls/{num}",
            get(|State(st): State<Arc<Mutex<MockGitHubState>>>| async move {
                let s = st.lock().unwrap_or_else(|e| e.into_inner());
                Json(json!({
                    "id": 7001,
                    "url": "http://127.0.0.1/repos/org/demo/pulls/7",
                    "number": 7,
                    "title": "Fix calculator",
                    "body": "Refactors divide",
                    "base": { "sha": s.base_sha, "ref": "main" },
                    "head": { "sha": s.head_sha, "ref": "feat/calc" },
                    "html_url": "https://example.com/org/demo/pull/7"
                }))
            }),
        )
        .route(
            "/repos/{owner}/{repo}/pulls/{num}/files",
            get(|| async {
                Json(json!([{
                    "sha": "abc123",
                    "filename": "src/calc.rs",
                    "status": "modified",
                    "additions": 1,
                    "deletions": 1,
                    "changes": 2,
                    "blob_url": "https://example.com/org/demo/blob/abc/src/calc.rs",
                    "raw_url": "https://example.com/org/demo/raw/abc/src/calc.rs",
                    "contents_url": "https://example.com/repos/org/demo/contents/src/calc.rs",
                    "patch": "@@ -1 +1 @@\n-guard zero\n+a / b"
                }]))
            }),
        )
        .route(
            "/repos/{owner}/{repo}/pulls/{num}/reviews",
            post(
                |State(st): State<Arc<Mutex<MockGitHubState>>>, Json(body): Json<Value>| async move {
                    st.lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .posted_reviews
                        .push(body.clone());
                    Json(json!({ "id": 9001, "state": "COMMENTED" }))
                },
            ),
        )
        .with_state(Arc::clone(&gh_state));

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let api_base: Url = format!("http://{}/", listener.local_addr()?).parse()?;
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    // 3. Configure GitHubClient, StateDatabase FindingLedger, and read-only AgentEngine.
    let gh = Arc::new(GitHubClient::new(GitHubAppConfig {
        app_id: 42,
        private_key_pem: Zeroizing::new(pem),
        api_base,
        webhook_secret: Some(Zeroizing::new(b"gh-webhook-secret".to_vec())),
    })?);
    let db = StateDatabase::sqlite(&temp.path().join("review.sqlite"), None).await?;
    let ledger = FindingLedger::new(db.pool().clone());

    let mut registry = ToolRegistry::default();
    registry.register(Arc::new(GixGitTool))?;
    registry.register(Arc::new(ApplyPatchTool))?;
    let executor = Arc::new(ToolExecutor::new(
        registry,
        HookDispatcher::default(),
        None,
        8 * 1024,
    ));

    let finding_json = serde_json::to_string(&json!([{
        "severity": "blocker",
        "title": "Division by zero unchecked",
        "path": "src/calc.rs",
        "line": 1,
        "side": "RIGHT",
        "evidence": "divide(a, 0) panics",
        "suggestion": "Restore b == 0 guard"
    }]))?;
    let gateway = Arc::new(ModelGateway::new(
        vec![Arc::new(ReviewMockLlm { finding_json })],
        StreamGuard {
            idle_timeout: Duration::from_secs(10),
            total_timeout: Duration::from_secs(30),
            event_limit: 128,
        },
        AuthCooldown {
            duration: Duration::from_secs(1),
        },
        CircuitBreaker {
            threshold: 3,
            cooldown: Duration::from_secs(30),
        },
        Arc::new(BudgetLimiter::new(10_000)),
    )?);

    let engine = Arc::new(AgentEngine::new(
        PrReviewEngine::profiles_registry()?,
        gateway,
        executor,
        RolloutStore::new(temp.path().join("rollouts")),
        CheckpointStore::new(temp.path().join("checkpoints")),
        Duration::from_secs(5),
    ));

    assert_eq!(
        parse_focus("focus security checks"),
        ReviewFocus::Set("focus security checks".into())
    );
    let reviewer = PrReviewEngine::new(Arc::clone(&gh), ledger.clone(), engine);

    let req = ReviewRunRequest {
        installation_id: 42,
        owner: "org".into(),
        repo: "demo".into(),
        pr_number: 7,
        workspace_root: repo_dir.clone(),
        focus: Some("Check panic paths".into()),
        publish_to_github: true,
    };

    // Run 1: evaluates & publishes 1 finding without modifying repo files.
    let run1 = reviewer.run(req.clone()).await?;
    assert_eq!(run1.evaluated_findings, 1);
    assert_eq!(run1.published_findings, 1);
    assert_eq!(run1.skipped_duplicates, 0);
    assert_eq!(ledger.count_findings("org/demo", "pr:7").await?, 1);
    assert_eq!(
        gh_state.lock().unwrap_or_else(|e| e.into_inner()).posted_reviews.len(),
        1
    );
    assert_eq!(
        fs::read_to_string(repo_dir.join("src/calc.rs"))?,
        "pub fn divide(a: i32, b: i32) -> i32 { a / b }\n"
    );

    // Run 2 on same PR/diff: FindingLedger deduplicates and posts 0 duplicate comments.
    let run2 = reviewer.run(req).await?;
    assert_eq!(run2.published_findings, 0);
    assert_eq!(run2.skipped_duplicates, 1);
    assert_eq!(ledger.count_findings("org/demo", "pr:7").await?, 1);
    assert_eq!(
        gh_state.lock().unwrap_or_else(|e| e.into_inner()).posted_reviews.len(),
        1
    );

    // AutoFixRunner applies validated patch under L1SafetyInvariants.
    let fix_patch = concat!(
        "*** Begin Patch\n",
        "*** Update File: src/calc.rs\n",
        "@@\n",
        "-pub fn divide(a: i32, b: i32) -> i32 { a / b }\n",
        "+pub fn divide(a: i32, b: i32) -> i32 { if b == 0 { 0 } else { a / b } }\n",
        "*** End Patch\n"
    );
    let safety = L1SafetyInvariants {
        max_changed_files: 2,
        max_removed_files: 0,
        max_removed_share_percent: 0,
    };
    let applied = AutoFixRunner::apply_validated_patch(&repo_dir, fix_patch, &safety)?;
    assert_eq!(applied.len(), 1);
    assert!(fs::read_to_string(repo_dir.join("src/calc.rs"))?.contains("if b == 0"));

    // Over-limit destructive delete blocked by L1SafetyInvariants.
    let destructive_patch = "*** Begin Patch\n*** Delete File: src/calc.rs\n*** End Patch\n";
    assert!(AutoFixRunner::apply_validated_patch(&repo_dir, destructive_patch, &safety).is_err());

    let _ = ChatScope::P2P { owner: "o".into(), chat_id: "c".into() };
    let _ = WorkspacePolicy { root: repo_dir, sandbox: SandboxMode::ReadOnly, network_hosts: BTreeSet::new() };
    srv.abort();
    Ok(())
}
