use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::path::Path;
use std::time::Duration;
use tokio::process::Command;
use tokio::sync::RwLock;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HarnessSummary {
    pub harness_id: String,
    pub display_name: String,
    pub available: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LocalCapabilitiesInfo {
    pub os: String,
    pub arch: String,
    pub tags: Vec<String>,
    pub harnesses: Vec<HarnessSummary>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProjectGitSnapshot {
    pub project_key: String,
    pub available: bool,
    pub branch: String,
    pub head_sha: String,
    pub dirty: bool,
}

static CACHED_CAPS: RwLock<Option<LocalCapabilitiesInfo>> = RwLock::const_new(None);

fn node_arch() -> &'static str {
    match std::env::consts::ARCH {
        "aarch64" => "arm64",
        "x86_64" => "x64",
        other => other,
    }
}

fn node_os() -> &'static str {
    if cfg!(target_os = "macos") {
        "macos"
    } else if cfg!(target_os = "windows") {
        "windows"
    } else {
        "linux"
    }
}

async fn run_probe(cmd: &str, args: &[&str], timeout_ms: u64) -> Option<String> {
    let mut command = Command::new(cmd);
    command.args(args);
    command.kill_on_drop(true);
    let fut = command.output();
    let output = tokio::time::timeout(Duration::from_millis(timeout_ms), fut)
        .await
        .ok()?
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&output.stdout);
    Some(
        text.trim()
            .lines()
            .next()
            .unwrap_or_default()
            .trim()
            .to_string(),
    )
}

async fn probe_cli_harness(
    harness_id: &str,
    display_name: &str,
    binary: String,
) -> HarnessSummary {
    if let Some(version) = run_probe(&binary, &["--version"], 2500).await {
        HarnessSummary {
            harness_id: harness_id.to_string(),
            display_name: display_name.to_string(),
            available: true,
            version: (!version.is_empty()).then_some(version),
        }
    } else {
        HarnessSummary {
            harness_id: harness_id.to_string(),
            display_name: display_name.to_string(),
            available: false,
            version: None,
        }
    }
}

pub async fn detect_local_capabilities(refresh: bool) -> LocalCapabilitiesInfo {
    if !refresh && let Some(cached) = CACHED_CAPS.read().await.clone() {
        return cached;
    }

    let os_name = node_os().to_string();
    let arch_name = node_arch().to_string();

    let codex_bin = std::env::var("HACOS_CODEX_BIN").unwrap_or_else(|_| "codex".to_string());
    let claude_bin =
        std::env::var("HACOS_CLAUDE_BIN").unwrap_or_else(|_| "claude".to_string());
    let pi_bin = std::env::var("HACOS_PI_BIN").unwrap_or_else(|_| "pi".to_string());
    let agy_bin = std::env::var("HACOS_AGY_BIN").unwrap_or_else(|_| "agy".to_string());

    let (
        has_docker,
        has_kubectl,
        has_adb,
        has_xcode,
        has_ios_sim,
        codex_h,
        claude_h,
        pi_h,
        agy_h,
        has_gemini,
    ) = tokio::join!(
        run_probe("docker", &["--version"], 2500),
        run_probe("kubectl", &["version", "--client"], 2500),
        run_probe("adb", &["version"], 2500),
        async {
            if cfg!(target_os = "macos") {
                run_probe("xcrun", &["--version"], 2500).await
            } else {
                None
            }
        },
        async {
            if cfg!(target_os = "macos") {
                run_probe("xcrun", &["simctl", "help"], 2500).await
            } else {
                None
            }
        },
        probe_cli_harness("codex", "Codex", codex_bin),
        probe_cli_harness("claude", "Claude Code", claude_bin),
        probe_cli_harness("pi", "Pi", pi_bin),
        probe_cli_harness("agy", "agy", agy_bin),
        run_probe("gemini", &["--version"], 2500),
    );

    let cloud_avail = std::env::var("HACOS_HOME")
        .ok()
        .is_some_and(|v| !v.is_empty())
        && !cfg!(target_os = "windows");

    let harnesses = vec![
        HarnessSummary {
            harness_id: "native".to_string(),
            display_name: "Built-in Native".to_string(),
            available: true,
            version: None,
        },
        HarnessSummary {
            harness_id: "cloud".to_string(),
            display_name: format!("{} Cloud", domain_proto::BRAND.app_name),
            available: cloud_avail,
            version: None,
        },
        codex_h,
        claude_h,
        pi_h,
        agy_h,
        HarnessSummary {
            harness_id: "acp".to_string(),
            display_name: "ACP".to_string(),
            available: has_gemini.is_some(),
            version: None,
        },
    ];

    let mut tag_set = BTreeSet::new();
    tag_set.insert(os_name.clone());
    tag_set.insert(arch_name.clone());
    if has_docker.is_some() {
        tag_set.insert("docker".to_string());
    }
    if has_kubectl.is_some() {
        tag_set.insert("kubectl".to_string());
    }
    if has_adb.is_some() {
        tag_set.insert("android-adb".to_string());
    }
    if has_xcode.is_some() {
        tag_set.insert("xcode".to_string());
    }
    if has_ios_sim.is_some() {
        tag_set.insert("ios-sim".to_string());
    }
    for h in &harnesses {
        if h.available {
            tag_set.insert(format!("harness:{}", h.harness_id));
        }
    }

    let info = LocalCapabilitiesInfo {
        os: os_name,
        arch: arch_name,
        tags: tag_set.into_iter().collect(),
        harnesses,
    };
    *CACHED_CAPS.write().await = Some(info.clone());
    info
}

async fn run_git_probe(dir: &Path, args: &[&str]) -> Option<String> {
    let mut cmd = Command::new("git");
    cmd.args(args).current_dir(dir).kill_on_drop(true);
    let out = tokio::time::timeout(Duration::from_millis(3000), cmd.output())
        .await
        .ok()?
        .ok()?;
    if !out.status.success() {
        return None;
    }
    Some(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

pub async fn probe_project_git_snapshot(project_key: &str, directory: &str) -> ProjectGitSnapshot {
    let Ok(canonical) = tokio::fs::canonicalize(directory).await else {
        return ProjectGitSnapshot {
            project_key: project_key.to_string(),
            available: false,
            branch: String::new(),
            head_sha: String::new(),
            dirty: false,
        };
    };
    let Ok(meta) = tokio::fs::metadata(&canonical).await else {
        return ProjectGitSnapshot {
            project_key: project_key.to_string(),
            available: false,
            branch: String::new(),
            head_sha: String::new(),
            dirty: false,
        };
    };
    if !meta.is_dir() {
        return ProjectGitSnapshot {
            project_key: project_key.to_string(),
            available: false,
            branch: String::new(),
            head_sha: String::new(),
            dirty: false,
        };
    }

    let (branch, head_sha, status) = tokio::join!(
        run_git_probe(&canonical, &["rev-parse", "--abbrev-ref", "HEAD"]),
        run_git_probe(&canonical, &["rev-parse", "--short", "HEAD"]),
        run_git_probe(&canonical, &["status", "--porcelain"]),
    );

    ProjectGitSnapshot {
        project_key: project_key.to_string(),
        available: true,
        branch: branch.unwrap_or_default(),
        head_sha: head_sha.unwrap_or_default(),
        dirty: status.is_some_and(|s| !s.is_empty()),
    }
}
