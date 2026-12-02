//! GitHub App JWT/webhook authentication, Octocrab API wrapper, and pure-Rust `gix` repository diff reader.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use hmac::{Hmac, Mac};
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use octocrab::Octocrab;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::Sha256;
use thiserror::Error;
use tokio::sync::Mutex;
use url::Url;
use zeroize::Zeroizing;

#[derive(Debug, Error)]
pub enum GitHubError {
    #[error("invalid github configuration: {0}")]
    Config(String),
    #[error("github authentication failed: {0}")]
    Auth(String),
    #[error("github webhook signature invalid")]
    Unauthorized,
    #[error("github api request failed: {0}")]
    Api(String),
    #[error("git repository inspection failed: {0}")]
    Git(String),
}

#[derive(Clone)]
pub struct GitHubAppConfig {
    pub app_id: u64,
    pub private_key_pem: Zeroizing<String>,
    pub api_base: Url,
    pub webhook_secret: Option<Zeroizing<Vec<u8>>>,
}

#[derive(Serialize)]
struct AppJwtClaims {
    iat: u64,
    exp: u64,
    iss: String,
}

/// Mints a short-lived RS256 GitHub App JWT.
pub fn mint_app_jwt(
    app_id: u64,
    private_key_pem: &str,
    now_secs: u64,
) -> Result<Zeroizing<String>, GitHubError> {
    let key = EncodingKey::from_rsa_pem(private_key_pem.as_bytes())
        .map_err(|err| GitHubError::Auth(format!("invalid RSA key: {err}")))?;
    let claims = AppJwtClaims {
        iat: now_secs.saturating_sub(30),
        exp: now_secs.saturating_add(540),
        iss: app_id.to_string(),
    };
    let token = encode(&Header::new(Algorithm::RS256), &claims, &key)
        .map_err(|err| GitHubError::Auth(format!("jwt encode failed: {err}")))?;
    Ok(Zeroizing::new(token))
}

/// Verifies GitHub `X-Hub-Signature-256` (`sha256=<hex>`).
pub fn verify_webhook_signature(secret: &Zeroizing<Vec<u8>>, body: &[u8], header_sig: &str) -> bool {
    let Some(hex_part) = header_sig.strip_prefix("sha256=") else {
        return false;
    };
    let Ok(provided) = hex::decode(hex_part) else {
        return false;
    };
    let Ok(mut mac) = Hmac::<Sha256>::new_from_slice(secret.as_slice()) else {
        return false;
    };
    mac.update(body);
    mac.verify_slice(&provided).is_ok()
}

#[derive(Clone)]
struct CachedToken {
    token: Zeroizing<String>,
    expires_at_secs: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PullRequestMeta {
    pub number: u64,
    pub title: String,
    pub body: String,
    pub base_sha: String,
    pub head_sha: String,
    pub html_url: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PullRequestFile {
    pub filename: String,
    pub status: String,
    pub patch: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReviewCommentDraft {
    pub path: String,
    pub line: u32,
    pub side: String,
    pub body: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubmitPrReview {
    pub commit_id: String,
    pub body: String,
    pub event: String,
    pub comments: Vec<ReviewCommentDraft>,
}

/// Asynchronous GitHub App client wrapping `octocrab` and installation token caching.
pub struct GitHubClient {
    config: GitHubAppConfig,
    http: Client,
    tokens: Arc<Mutex<BTreeMap<u64, CachedToken>>>,
}

impl GitHubClient {
    pub fn new(config: GitHubAppConfig) -> Result<Self, GitHubError> {
        let http = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(20))
            .user_agent("agent-review-client/0.1")
            .build()
            .map_err(|err| GitHubError::Config(err.to_string()))?;
        Ok(Self {
            config,
            http,
            tokens: Arc::new(Mutex::new(BTreeMap::new())),
        })
    }

    pub fn verify_webhook(&self, body: &[u8], signature_header: &str) -> Result<(), GitHubError> {
        let Some(secret) = &self.config.webhook_secret else {
            return Err(GitHubError::Config("missing webhook secret".into()));
        };
        if verify_webhook_signature(secret, body, signature_header) {
            Ok(())
        } else {
            Err(GitHubError::Unauthorized)
        }
    }

    pub async fn installation_token(
        &self,
        installation_id: u64,
    ) -> Result<Zeroizing<String>, GitHubError> {
        let now = epoch_now();
        {
            let cache = self.tokens.lock().await;
            if let Some(entry) = cache.get(&installation_id)
                && entry.expires_at_secs > now.saturating_add(60)
            {
                return Ok(entry.token.clone());
            }
        }

        let jwt = mint_app_jwt(self.config.app_id, &self.config.private_key_pem, now)?;
        let url = format!(
            "{}/app/installations/{installation_id}/access_tokens",
            self.config.api_base.as_str().trim_end_matches('/')
        );
        let resp = self
            .http
            .post(&url)
            .bearer_auth(jwt.as_str())
            .header("accept", "application/vnd.github+json")
            .send()
            .await
            .map_err(|err| GitHubError::Auth(err.to_string()))?;
        let status = resp.status();
        let body: Value = resp
            .json()
            .await
            .map_err(|err| GitHubError::Auth(err.to_string()))?;
        if !status.is_success() {
            return Err(GitHubError::Auth(format!(
                "installation token exchange failed ({status}): {body}"
            )));
        }
        let token = body
            .get("token")
            .and_then(Value::as_str)
            .ok_or_else(|| GitHubError::Auth("missing installation token in response".into()))?;
        let cached = CachedToken {
            token: Zeroizing::new(token.to_string()),
            expires_at_secs: now.saturating_add(3000),
        };
        let result = cached.token.clone();
        self.tokens.lock().await.insert(installation_id, cached);
        Ok(result)
    }

    async fn octocrab_for(&self, installation_id: u64) -> Result<Octocrab, GitHubError> {
        let token = self.installation_token(installation_id).await?;
        Octocrab::builder()
            .base_uri(self.config.api_base.as_str().trim_end_matches('/'))
            .map_err(|err| GitHubError::Config(err.to_string()))?
            .personal_token(token.to_string())
            .build()
            .map_err(|err| GitHubError::Config(err.to_string()))
    }

    pub async fn get_pull_request(
        &self,
        installation_id: u64,
        owner: &str,
        repo: &str,
        pr_number: u64,
    ) -> Result<PullRequestMeta, GitHubError> {
        let client = self.octocrab_for(installation_id).await?;
        let pr = client
            .pulls(owner, repo)
            .get(pr_number)
            .await
            .map_err(|err| GitHubError::Api(err.to_string()))?;
        Ok(PullRequestMeta {
            number: pr.number,
            title: pr.title.unwrap_or_default(),
            body: pr.body.unwrap_or_default(),
            base_sha: pr.base.sha,
            head_sha: pr.head.sha,
            html_url: pr.html_url.map(|u| u.to_string()).unwrap_or_default(),
        })
    }

    pub async fn list_pull_request_files(
        &self,
        installation_id: u64,
        owner: &str,
        repo: &str,
        pr_number: u64,
    ) -> Result<Vec<PullRequestFile>, GitHubError> {
        let client = self.octocrab_for(installation_id).await?;
        let page = client
            .pulls(owner, repo)
            .list_files(pr_number)
            .await
            .map_err(|err| GitHubError::Api(err.to_string()))?;
        Ok(page
            .items
            .into_iter()
            .map(|file| PullRequestFile {
                filename: file.filename,
                status: format!("{:?}", file.status).to_ascii_lowercase(),
                patch: file.patch.unwrap_or_default(),
            })
            .collect())
    }

    pub async fn create_review(
        &self,
        installation_id: u64,
        owner: &str,
        repo: &str,
        pr_number: u64,
        review: &SubmitPrReview,
    ) -> Result<Value, GitHubError> {
        let token = self.installation_token(installation_id).await?;
        let url = format!(
            "{}/repos/{owner}/{repo}/pulls/{pr_number}/reviews",
            self.config.api_base.as_str().trim_end_matches('/')
        );
        let resp = self
            .http
            .post(&url)
            .bearer_auth(token.as_str())
            .header("accept", "application/vnd.github+json")
            .json(&json!({
                "commit_id": review.commit_id,
                "body": review.body,
                "event": review.event,
                "comments": review.comments,
            }))
            .send()
            .await
            .map_err(|err| GitHubError::Api(err.to_string()))?;
        let status = resp.status();
        let body: Value = resp
            .json()
            .await
            .map_err(|err| GitHubError::Api(err.to_string()))?;
        if !status.is_success() {
            return Err(GitHubError::Api(format!(
                "create_review failed ({status}): {body}"
            )));
        }
        Ok(body)
    }

    pub async fn create_issue_comment(
        &self,
        installation_id: u64,
        owner: &str,
        repo: &str,
        pr_number: u64,
        comment_body: &str,
    ) -> Result<Value, GitHubError> {
        let token = self.installation_token(installation_id).await?;
        let url = format!(
            "{}/repos/{owner}/{repo}/issues/{pr_number}/comments",
            self.config.api_base.as_str().trim_end_matches('/')
        );
        let resp = self
            .http
            .post(&url)
            .bearer_auth(token.as_str())
            .header("accept", "application/vnd.github+json")
            .json(&json!({ "body": comment_body }))
            .send()
            .await
            .map_err(|err| GitHubError::Api(err.to_string()))?;
        let status = resp.status();
        let body: Value = resp
            .json()
            .await
            .map_err(|err| GitHubError::Api(err.to_string()))?;
        if !status.is_success() {
            return Err(GitHubError::Api(format!(
                "create_issue_comment failed ({status}): {body}"
            )));
        }
        Ok(body)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangedRepoFile {
    pub path: String,
    pub change_kind: String,
    pub head_content: Option<String>,
}

/// Inspects changed files and blob contents between `base_rev` and `head_rev` via pure-Rust `gix`.
pub fn inspect_repo_diff(
    repo_dir: &Path,
    base_rev: &str,
    head_rev: &str,
) -> Result<Vec<ChangedRepoFile>, GitHubError> {
    let repo = gix::open_opts(repo_dir, gix::open::Options::isolated())
        .map_err(|err| GitHubError::Git(err.to_string()))?;
    let base_tree = resolve_tree(&repo, base_rev)?;
    let head_tree = resolve_tree(&repo, head_rev)?;

    let mut base_entries = BTreeMap::new();
    collect_tree_blobs(&repo, &base_tree, "", &mut base_entries)?;
    let mut head_entries = BTreeMap::new();
    collect_tree_blobs(&repo, &head_tree, "", &mut head_entries)?;

    let mut all_paths = BTreeSet::new();
    all_paths.extend(base_entries.keys().cloned());
    all_paths.extend(head_entries.keys().cloned());

    let mut changes = Vec::new();
    for path in all_paths {
        match (base_entries.get(&path), head_entries.get(&path)) {
            (None, Some(head_id)) => {
                changes.push(ChangedRepoFile {
                    path,
                    change_kind: "added".into(),
                    head_content: read_blob_utf8(&repo, *head_id)?,
                });
            }
            (Some(_), None) => {
                changes.push(ChangedRepoFile {
                    path,
                    change_kind: "deleted".into(),
                    head_content: None,
                });
            }
            (Some(base_id), Some(head_id)) if base_id != head_id => {
                changes.push(ChangedRepoFile {
                    path,
                    change_kind: "modified".into(),
                    head_content: read_blob_utf8(&repo, *head_id)?,
                });
            }
            _ => {}
        }
    }
    Ok(changes)
}

fn resolve_tree<'repo>(
    repo: &'repo gix::Repository,
    rev: &str,
) -> Result<gix::Tree<'repo>, GitHubError> {
    let id = repo
        .rev_parse_single(rev)
        .map_err(|err| GitHubError::Git(format!("rev {rev}: {err}")))?;
    let commit = id
        .object()
        .map_err(|err| GitHubError::Git(err.to_string()))?
        .peel_to_commit()
        .map_err(|err| GitHubError::Git(err.to_string()))?;
    commit
        .tree()
        .map_err(|err| GitHubError::Git(err.to_string()))
}

fn collect_tree_blobs(
    repo: &gix::Repository,
    tree: &gix::Tree<'_>,
    prefix: &str,
    out: &mut BTreeMap<String, gix::ObjectId>,
) -> Result<(), GitHubError> {
    for entry in tree.iter() {
        let entry = entry.map_err(|err| GitHubError::Git(err.to_string()))?;
        let name = String::from_utf8_lossy(entry.filename()).into_owned();
        let full = if prefix.is_empty() {
            name
        } else {
            format!("{prefix}/{name}")
        };
        if entry.mode().is_tree() {
            let sub = repo
                .find_object(entry.object_id())
                .map_err(|err| GitHubError::Git(err.to_string()))?
                .peel_to_tree()
                .map_err(|err| GitHubError::Git(err.to_string()))?;
            collect_tree_blobs(repo, &sub, &full, out)?;
        } else if entry.mode().is_blob() {
            out.insert(full, entry.object_id());
        }
    }
    Ok(())
}

fn read_blob_utf8(repo: &gix::Repository, id: gix::ObjectId) -> Result<Option<String>, GitHubError> {
    let obj = repo
        .find_object(id)
        .map_err(|err| GitHubError::Git(err.to_string()))?;
    let blob = obj
        .try_into_blob()
        .map_err(|err| GitHubError::Git(err.to_string()))?;
    if blob.data.len() > 256 * 1024 || blob.data.contains(&0) {
        return Ok(None);
    }
    Ok(Some(String::from_utf8_lossy(&blob.data).into_owned()))
}

fn epoch_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}
