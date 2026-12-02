use std::{
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

use agent_engine::{
    AgentEngine, CheckpointStore, L1SafetyInvariants, RolloutStore,
};
use anyhow::{Context, bail};
use clap::{Parser, Subcommand};
use domain_proto::BRAND;
use github_client::{GitHubAppConfig, GitHubClient};
use llm_gateway::{
    AuthCooldown, BudgetLimiter, CircuitBreaker, Endpoint, HttpProvider, ModelGateway,
    ProviderAdapter, StreamGuard, WireFormat,
};
use pr_review::{AutoFixRunner, FindingLedger, PrReviewEngine, ReviewRunRequest};
use state_store::StateDatabase;
use tool_runtime::{GixGitTool, HookDispatcher, ToolExecutor, ToolRegistry};
use url::Url;
use zeroize::Zeroizing;

#[derive(Debug, Parser)]
#[command(name = BRAND.review_bin, about = "Isolated pull-request review CLI", version)]
struct ReviewCli {
    #[command(subcommand)]
    cmd: ReviewCommand,
}

#[derive(Debug, Subcommand)]
enum ReviewCommand {
    /// Inspect a repository or pull request in a read-only sandbox and record deduplicated findings.
    Review(Box<ReviewArgs>),
    /// Apply a validated unified context patch within explicit L1 safety bounds.
    ApplyPatch {
        #[arg(long)]
        workspace: PathBuf,
        #[arg(long)]
        patch_file: PathBuf,
        #[arg(long, default_value_t = 8)]
        max_changed_files: usize,
        #[arg(long, default_value_t = 0)]
        max_removed_files: usize,
        #[arg(long, default_value_t = 0)]
        max_removed_share_percent: usize,
    },
}

#[derive(Debug, clap::Args)]
struct ReviewArgs {
    #[arg(long)]
    repo_dir: PathBuf,
    #[arg(long)]
    owner: String,
    #[arg(long)]
    repo: String,
    #[arg(long)]
    pr_number: u64,
    #[arg(long, default_value_t = 1)]
    installation_id: u64,
    #[arg(long, default_value_t = 0)]
    app_id: u64,
    #[arg(long, default_value = "https://api.github.com")]
    api_base: Url,
    #[arg(long)]
    private_key_pem: Option<PathBuf>,
    #[arg(long)]
    db_path: PathBuf,
    #[arg(long, default_value = "https://api.openai.com/v1")]
    model_endpoint: String,
    #[arg(long, default_value = "gpt-5")]
    model: String,
    #[arg(long)]
    focus: Option<String>,
    #[arg(long, default_value_t = false)]
    publish: bool,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = ReviewCli::parse();
    match cli.cmd {
        ReviewCommand::Review(args) => {
            let ReviewArgs {
                repo_dir,
                owner,
                repo,
                pr_number,
                installation_id,
                app_id,
                api_base,
                private_key_pem,
                db_path,
                model_endpoint,
                model,
                focus,
                publish,
            } = *args;
            let pem = match private_key_pem {
                Some(path) => std::fs::read_to_string(&path)
                    .with_context(|| format!("failed reading key at {}", path.display()))?,
                None => std::env::var("GITHUB_APP_PRIVATE_KEY_PEM").unwrap_or_default(),
            };
            if pem.trim().is_empty() {
                bail!("missing GitHub App RSA private key (--private-key-pem or GITHUB_APP_PRIVATE_KEY_PEM)");
            }
            let api_key = std::env::var("REVIEW_MODEL_API_KEY").unwrap_or_default();
            if api_key.trim().is_empty() {
                bail!("missing REVIEW_MODEL_API_KEY");
            }
            let gh = Arc::new(GitHubClient::new(GitHubAppConfig {
                app_id,
                private_key_pem: Zeroizing::new(pem),
                api_base,
                webhook_secret: None,
            })?);
            let db = StateDatabase::sqlite(&db_path, None).await?;
            let ledger = FindingLedger::new(db.pool().clone());

            let mut registry = ToolRegistry::default();
            registry.register(Arc::new(GixGitTool))?;
            let executor = Arc::new(ToolExecutor::new(
                registry,
                HookDispatcher::default(),
                None,
                16 * 1024,
            ));

            let mut credential = http::HeaderValue::from_str(&format!("Bearer {api_key}"))?;
            credential.set_sensitive(true);
            let provider: Arc<dyn ProviderAdapter> = Arc::new(HttpProvider::new(
                Endpoint {
                    model,
                    completion_url: model_endpoint.parse()?,
                    catalog_url: None,
                    embedding_url: None,
                    format: WireFormat::Responses,
                },
                Some(credential),
            )?);
            let gateway = Arc::new(ModelGateway::new(
                vec![provider],
                StreamGuard {
                    idle_timeout: Duration::from_secs(30),
                    total_timeout: Duration::from_secs(180),
                    event_limit: 4096,
                },
                AuthCooldown {
                    duration: Duration::from_secs(10),
                },
                CircuitBreaker {
                    threshold: 3,
                    cooldown: Duration::from_secs(30),
                },
                Arc::new(BudgetLimiter::new(200_000)),
            )?);
            let state_root = db_path
                .parent()
                .map(std::path::Path::to_path_buf)
                .unwrap_or_else(|| PathBuf::from("."));
            let engine = Arc::new(AgentEngine::new(
                PrReviewEngine::profiles_registry()?,
                gateway,
                executor,
                RolloutStore::new(state_root.join("review-rollouts")),
                CheckpointStore::new(state_root.join("review-checkpoints")),
                Duration::from_secs(30),
            ));
            let reviewer = PrReviewEngine::new(gh, ledger, engine);
            let report = reviewer
                .run(ReviewRunRequest {
                    installation_id,
                    owner,
                    repo,
                    pr_number,
                    workspace_root: repo_dir,
                    focus,
                    publish_to_github: publish,
                })
                .await?;
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        ReviewCommand::ApplyPatch {
            workspace,
            patch_file,
            max_changed_files,
            max_removed_files,
            max_removed_share_percent,
        } => {
            let patch_text = std::fs::read_to_string(&patch_file)
                .with_context(|| format!("failed reading patch {}", patch_file.display()))?;
            let safety = L1SafetyInvariants {
                max_changed_files,
                max_removed_files,
                max_removed_share_percent,
            };
            let applied = AutoFixRunner::apply_validated_patch(&workspace, &patch_text, &safety)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "applied_count": applied.len(),
                    "paths": applied.iter().map(|a| &a.path).collect::<Vec<_>>(),
                }))?
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::ReviewCli;
    use clap::CommandFactory;
    use domain_proto::BRAND;

    #[test]
    fn cli_name_tracks_brand_manifest() {
        let cmd = ReviewCli::command();
        assert_eq!(cmd.get_name(), BRAND.review_bin);
    }
}
