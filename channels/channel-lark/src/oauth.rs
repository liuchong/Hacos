use crate::client::LarkError;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::Mutex;

const TOKEN_REFRESH_LEEWAY_MS: i64 = 90_000;

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct StoredLarkCredentials {
    pub connection_id: String,
    #[serde(default)]
    pub app_id: String,
    #[serde(default)]
    pub app_secret: String,
    #[serde(default)]
    pub region: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant_access_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant_token_expires_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bot_open_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_access_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_refresh_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_token_expires_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_open_id: Option<String>,
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Thread-safe, single-write-lock store protecting single-use OAuth refresh token rotations.
pub struct OAuthTokenStore {
    root_dir: Option<PathBuf>,
    locks: Mutex<HashMap<String, Arc<Mutex<StoredLarkCredentials>>>>,
}

impl OAuthTokenStore {
    pub fn new(root_dir: Option<PathBuf>) -> Self {
        Self {
            root_dir,
            locks: Mutex::new(HashMap::new()),
        }
    }

    pub async fn put_initial(&self, creds: StoredLarkCredentials) -> Result<(), LarkError> {
        let entry = self.entry_lock(&creds.connection_id).await;
        let mut guard = entry.lock().await;
        *guard = creds.clone();
        self.persist_creds(&guard).await
    }

    pub async fn get(&self, connection_id: &str) -> Result<StoredLarkCredentials, LarkError> {
        let entry = self.entry_lock(connection_id).await;
        let guard = entry.lock().await;
        Ok(guard.clone())
    }

    /// Acquires the per-connection exclusive write lock, re-reads latest tokens, and invokes `refresher`
    /// only if the token is missing or within the expiry leeway. Ensures concurrent callers never issue
    /// duplicate refresh_token exchanges.
    pub async fn ensure_fresh_user_token<F, Fut>(
        &self,
        connection_id: &str,
        refresher: F,
    ) -> Result<String, LarkError>
    where
        F: FnOnce(StoredLarkCredentials) -> Fut,
        Fut: std::future::Future<Output = Result<(String, String, i64), LarkError>>,
    {
        let entry = self.entry_lock(connection_id).await;
        let mut guard = entry.lock().await;
        let now = now_ms();
        if let (Some(tok), Some(exp)) = (&guard.user_access_token, guard.user_token_expires_at)
            && !tok.is_empty() && exp - TOKEN_REFRESH_LEEWAY_MS > now {
                return Ok(tok.clone());
            }
        let snapshot = guard.clone();
        let (access_token, refresh_token, expires_at) = refresher(snapshot).await?;
        guard.user_access_token = Some(access_token.clone());
        guard.user_refresh_token = Some(refresh_token);
        guard.user_token_expires_at = Some(expires_at);
        self.persist_creds(&guard).await?;
        Ok(access_token)
    }

    pub async fn ensure_fresh_tenant_token<F, Fut>(
        &self,
        connection_id: &str,
        refresher: F,
    ) -> Result<String, LarkError>
    where
        F: FnOnce(StoredLarkCredentials) -> Fut,
        Fut: std::future::Future<Output = Result<(String, i64), LarkError>>,
    {
        let entry = self.entry_lock(connection_id).await;
        let mut guard = entry.lock().await;
        let now = now_ms();
        if let (Some(tok), Some(exp)) =
            (&guard.tenant_access_token, guard.tenant_token_expires_at)
            && !tok.is_empty() && exp - TOKEN_REFRESH_LEEWAY_MS > now {
                return Ok(tok.clone());
            }
        let snapshot = guard.clone();
        let (access_token, expires_at) = refresher(snapshot).await?;
        guard.tenant_access_token = Some(access_token.clone());
        guard.tenant_token_expires_at = Some(expires_at);
        self.persist_creds(&guard).await?;
        Ok(access_token)
    }

    async fn entry_lock(&self, connection_id: &str) -> Arc<Mutex<StoredLarkCredentials>> {
        let mut map = self.locks.lock().await;
        if let Some(existing) = map.get(connection_id) {
            return Arc::clone(existing);
        }
        let initial = self
            .load_from_disk_sync(connection_id)
            .unwrap_or_else(|| StoredLarkCredentials {
                connection_id: connection_id.to_string(),
                ..Default::default()
            });
        let arc = Arc::new(Mutex::new(initial));
        map.insert(connection_id.to_string(), Arc::clone(&arc));
        arc
    }

    fn cred_path(&self, connection_id: &str) -> Option<PathBuf> {
        self.root_dir.as_ref().map(|dir| {
            let safe: String = connection_id
                .chars()
                .map(|c| {
                    if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                        c
                    } else {
                        '_'
                    }
                })
                .collect();
            dir.join(format!("{safe}.json"))
        })
    }

    fn load_from_disk_sync(&self, connection_id: &str) -> Option<StoredLarkCredentials> {
        let path = self.cred_path(connection_id)?;
        let raw = std::fs::read_to_string(path).ok()?;
        serde_json::from_str(&raw).ok()
    }

    async fn persist_creds(&self, creds: &StoredLarkCredentials) -> Result<(), LarkError> {
        let Some(path) = self.cred_path(&creds.connection_id) else {
            return Ok(());
        };
        let creds = creds.clone();
        tokio::task::spawn_blocking(move || atomic_write_json(&path, &creds))
            .await
            .map_err(|e| LarkError::Io(e.to_string()))?
    }
}

fn atomic_write_json(path: &Path, creds: &StoredLarkCredentials) -> Result<(), LarkError> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| LarkError::Io(e.to_string()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700));
        }
    }
    let tmp = path.with_extension("json.tmp");
    let body = serde_json::to_vec_pretty(creds).map_err(|e| LarkError::Codec(e.to_string()))?;
    std::fs::write(&tmp, body).map_err(|e| LarkError::Io(e.to_string()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600));
    }
    std::fs::rename(&tmp, path).map_err(|e| LarkError::Io(e.to_string()))?;
    Ok(())
}
