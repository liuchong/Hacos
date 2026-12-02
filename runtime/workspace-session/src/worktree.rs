//! Workspace inspection and Git worktree support (including plain non-Git folders).

use std::path::{Path, PathBuf};
use std::process::Command;

use domain_proto::generated_api::WorkspaceInfo;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorktreeEntry {
    pub path: String,
    pub head: Option<String>,
    pub branch: Option<String>,
}

pub fn workspace_id_for_path(path: &Path) -> String {
    let canon = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    format!("ws_{:x}", Sha256_prefix(&canon.to_string_lossy()))
}

#[allow(non_snake_case)]
fn Sha256_prefix(input: &str) -> u64 {
    // Stable FNV-1a 64-bit hash to avoid extra crypto dependencies for ID derivation.
    let mut hash: u64 = 0xcbf29ce484222325;
    for b in input.as_bytes() {
        hash ^= *b as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

pub fn inspect_workspace(root: &Path) -> WorkspaceInfo {
    let canon: PathBuf = std::fs::canonicalize(root).unwrap_or_else(|_| root.to_path_buf());
    let name = canon
        .file_name()
        .and_then(|s| s.to_str())
        .filter(|s| !s.is_empty())
        .unwrap_or("workspace")
        .to_string();

    let git_dir = canon.join(".git");
    let is_git = git_dir.exists() || is_git_worktree(&canon);
    let branch = if is_git {
        current_git_branch(&canon)
    } else {
        None
    };

    WorkspaceInfo {
        id: workspace_id_for_path(&canon),
        root_path: canon.display().to_string(),
        name,
        is_git,
        branch,
    }
}

fn is_git_worktree(dir: &Path) -> bool {
    Command::new("git")
        .args(["rev-parse", "--is-inside-work-tree"])
        .current_dir(dir)
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false)
}

fn current_git_branch(dir: &Path) -> Option<String> {
    let out = Command::new("git")
        .args(["rev-parse", "--abbrev-ref", "HEAD"])
        .current_dir(dir)
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if s.is_empty() { None } else { Some(s) }
}

pub fn list_git_worktrees(repo_root: &Path) -> Vec<WorktreeEntry> {
    let Ok(out) = Command::new("git")
        .args(["worktree", "list", "--porcelain"])
        .current_dir(repo_root)
        .output()
    else {
        return Vec::new();
    };
    if !out.status.success() {
        return Vec::new();
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    let mut list = Vec::new();
    let mut cur_path: Option<String> = None;
    let mut cur_head: Option<String> = None;
    let mut cur_branch: Option<String> = None;

    for line in stdout.lines().chain(std::iter::once("")) {
        if line.is_empty() {
            if let Some(path) = cur_path.take() {
                list.push(WorktreeEntry {
                    path,
                    head: cur_head.take(),
                    branch: cur_branch.take(),
                });
            }
            cur_head = None;
            cur_branch = None;
        } else if let Some(rest) = line.strip_prefix("worktree ") {
            cur_path = Some(rest.to_string());
        } else if let Some(rest) = line.strip_prefix("HEAD ") {
            cur_head = Some(rest.to_string());
        } else if let Some(rest) = line.strip_prefix("branch refs/heads/") {
            cur_branch = Some(rest.to_string());
        } else if let Some(rest) = line.strip_prefix("branch ") {
            cur_branch = Some(rest.to_string());
        }
    }
    list
}
