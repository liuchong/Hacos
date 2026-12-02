//! Credential profile storage for `hacos auth {login,logout,list}`.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::Result;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthProfile {
    pub provider: String,
    pub label: String,
    pub token_redacted: String,
    #[serde(skip_serializing)]
    pub token_raw: Option<String>,
    pub updated_at_ms: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AuthStoreFile {
    pub profiles: BTreeMap<String, AuthEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthEntry {
    pub provider: String,
    pub label: String,
    pub token: String,
    pub updated_at_ms: u64,
}

pub fn auth_store_path(data_dir: &Path) -> PathBuf {
    data_dir.join("auth.json")
}

pub fn redact_token(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.len() <= 8 {
        "***".to_string()
    } else {
        format!("{}...{}", &trimmed[..4], &trimmed[trimmed.len() - 4..])
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

pub fn load_auth_store(data_dir: &Path) -> Result<AuthStoreFile> {
    let p = auth_store_path(data_dir);
    if !p.exists() {
        return Ok(AuthStoreFile::default());
    }
    let raw = fs::read_to_string(p)?;
    Ok(serde_json::from_str(&raw).unwrap_or_default())
}

pub fn save_auth_store(data_dir: &Path, store: &AuthStoreFile) -> Result<PathBuf> {
    fs::create_dir_all(data_dir)?;
    let p = auth_store_path(data_dir);
    let data = serde_json::to_vec_pretty(store)?;
    fs::write(&p, data)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&p, fs::Permissions::from_mode(0o600))?;
    }
    Ok(p)
}

pub fn login_profile(
    data_dir: &Path,
    provider: &str,
    label: Option<&str>,
    token: &str,
) -> Result<AuthProfile> {
    let mut store = load_auth_store(data_dir)?;
    let prov = provider.trim().to_ascii_lowercase();
    let lbl = label
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("default")
        .to_string();
    let key = format!("{prov}:{lbl}");
    let updated_at_ms = now_ms();
    store.profiles.insert(
        key,
        AuthEntry {
            provider: prov.clone(),
            label: lbl.clone(),
            token: token.trim().to_string(),
            updated_at_ms,
        },
    );
    save_auth_store(data_dir, &store)?;
    Ok(AuthProfile {
        provider: prov,
        label: lbl,
        token_redacted: redact_token(token),
        token_raw: None,
        updated_at_ms,
    })
}

pub fn logout_profile(data_dir: &Path, provider: &str, label: Option<&str>) -> Result<bool> {
    let mut store = load_auth_store(data_dir)?;
    let prov = provider.trim().to_ascii_lowercase();
    let lbl = label
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("default");
    let key = format!("{prov}:{lbl}");
    let removed = store.profiles.remove(&key).is_some();
    save_auth_store(data_dir, &store)?;
    Ok(removed)
}

pub fn list_profiles(data_dir: &Path) -> Result<Vec<AuthProfile>> {
    let store = load_auth_store(data_dir)?;
    Ok(store
        .profiles
        .into_values()
        .map(|e| AuthProfile {
            provider: e.provider,
            label: e.label,
            token_redacted: redact_token(&e.token),
            token_raw: None,
            updated_at_ms: e.updated_at_ms,
        })
        .collect())
}
