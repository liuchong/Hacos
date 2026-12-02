use crate::capabilities::probe_project_git_snapshot;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeSet, HashMap};
use std::io::Write;
use std::path::{Component, Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;
use uuid::Uuid;

const MAX_FILE: usize = 48_000;
const MAX_FILES: usize = 2_000;
const MAX_OUTPUT: usize = 24_000;
const MAX_EDIT_LEN: usize = 1_800;
const MAX_PATCH_BYTES: usize = 480_000;
const MAX_COMMAND_ARG_LEN: usize = 16_000;
const MAX_COMMAND_TOTAL_LEN: usize = 32_000;

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct EffectiveRoomAuth {
    #[serde(default, alias = "room_id")]
    pub room_id: String,
    #[serde(default, alias = "auth_mode")]
    pub auth_mode: String,
    #[serde(default, alias = "remote_read")]
    pub remote_read: String,
    #[serde(default, alias = "remote_write")]
    pub remote_write: String,
    #[serde(default, alias = "project_dirs")]
    pub project_dirs: HashMap<String, String>,
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    let digest = hasher.finalize();
    let mut out = String::with_capacity(digest.len() * 2);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn is_private_name(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    lower == ".git"
        || lower == ".env"
        || lower.starts_with(".env.")
        || matches!(lower.as_str(), ".npmrc" | ".netrc" | ".ssh" | ".aws")
        || lower.ends_with(".pem")
        || lower.ends_with(".key")
        || lower.ends_with(".p12")
}

fn is_generated_dir(name: &str) -> bool {
    matches!(
        name,
        "node_modules" | ".venv" | "__pycache__" | ".cache" | ".next" | ".turbo"
    )
}

fn validate_relative_path(raw: &str) -> Result<String, String> {
    if raw.is_empty() || raw.contains('\\') || raw.contains('\0') {
        return Err("Expected a project-relative path to an allowed file.".to_string());
    }
    let path = Path::new(raw);
    if path.is_absolute() {
        return Err("Expected a project-relative path to an allowed file.".to_string());
    }
    for part in raw.split('/') {
        if part.is_empty() || part == "." || part == ".." || is_private_name(part) {
            return Err("Expected a project-relative path to an allowed file.".to_string());
        }
    }
    Ok(raw.to_string())
}

fn resolve_path_in_workspace(root: &Path, input: Option<&str>) -> Result<String, String> {
    let raw = input.ok_or_else(|| "Provide a workspace path.".to_string())?;
    let p = Path::new(raw);
    if !p.is_absolute() {
        return validate_relative_path(raw);
    }
    for comp in p.components() {
        if matches!(comp, Component::ParentDir | Component::CurDir) {
            return Err("Use a canonical workspace path.".to_string());
        }
    }
    let rel = p
        .strip_prefix(root)
        .map_err(|_| "Expected a project-relative path to an allowed file.".to_string())?;
    let rel_str = rel
        .to_str()
        .ok_or_else(|| "Expected a UTF-8 relative path.".to_string())?;
    validate_relative_path(rel_str)
}

async fn resolve_directory(root: &Path, input: Option<&str>) -> Result<(String, PathBuf), String> {
    let raw = input.unwrap_or(".");
    if raw == "." || Path::new(raw) == root {
        let canon = tokio::fs::canonicalize(root)
            .await
            .map_err(|_| "Use a directory inside the selected workspace.".to_string())?;
        if canon != root {
            return Err("Use a directory inside the selected workspace.".to_string());
        }
        return Ok((String::new(), root.to_path_buf()));
    }
    let rel = resolve_path_in_workspace(root, Some(raw))?;
    let target = root.join(&rel);
    let sym = tokio::fs::symlink_metadata(&target)
        .await
        .map_err(|_| "Use a directory inside the selected workspace.".to_string())?;
    if sym.file_type().is_symlink() || !sym.is_dir() {
        return Err("Use a directory inside the selected workspace.".to_string());
    }
    let canon = tokio::fs::canonicalize(&target)
        .await
        .map_err(|_| "Use a directory inside the selected workspace.".to_string())?;
    if canon != target || !canon.starts_with(root) {
        return Err("Use a directory inside the selected workspace.".to_string());
    }
    Ok((rel, target))
}

async fn read_project_file(root: &Path, safe_rel: &str) -> Result<(PathBuf, String, String), String> {
    let target = root.join(safe_rel);
    let parent = target
        .parent()
        .ok_or_else(|| "File does not exist in the selected workspace.".to_string())?;
    let canon_parent = tokio::fs::canonicalize(parent)
        .await
        .map_err(|_| "File does not exist in the selected workspace.".to_string())?;
    if canon_parent != parent || !canon_parent.starts_with(root) {
        return Err("Symbolic directories are unavailable.".to_string());
    }
    let sym = tokio::fs::symlink_metadata(&target)
        .await
        .map_err(|_| "File does not exist in the selected workspace.".to_string())?;
    if sym.file_type().is_symlink() || !sym.is_file() {
        return Err("Symbolic links and paths outside the project are unavailable.".to_string());
    }
    let canon = tokio::fs::canonicalize(&target)
        .await
        .map_err(|_| "File does not exist in the selected workspace.".to_string())?;
    if canon != target || !canon.starts_with(root) {
        return Err("Symbolic links and paths outside the project are unavailable.".to_string());
    }
    if sym.len() as usize > MAX_FILE {
        return Err("Only regular text files up to 48 KB are available.".to_string());
    }
    let bytes = tokio::fs::read(&target)
        .await
        .map_err(|e| format!("Failed to read file: {e}"))?;
    if bytes.len() > MAX_FILE || bytes.contains(&0) {
        return Err("File is not bounded UTF-8 text.".to_string());
    }
    let text = String::from_utf8(bytes.clone())
        .map_err(|_| "File is not bounded UTF-8 text.".to_string())?;
    let rev = sha256_hex(&bytes);
    Ok((target, text, rev))
}

fn collect_files_recursive(
    dir: &Path,
    prefix: &str,
    out: &mut BTreeSet<String>,
    truncated: &mut bool,
) {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in rd.flatten() {
        if out.len() >= MAX_FILES {
            *truncated = true;
            return;
        }
        let Ok(ft) = entry.file_type() else {
            continue;
        };
        if ft.is_symlink() {
            continue;
        }
        let name = entry.file_name().to_string_lossy().to_string();
        if is_private_name(&name) {
            continue;
        }
        let rel = if prefix.is_empty() {
            name.clone()
        } else {
            format!("{prefix}/{name}")
        };
        if ft.is_dir() {
            if is_generated_dir(&name) {
                continue;
            }
            collect_files_recursive(&entry.path(), &rel, out, truncated);
        } else if ft.is_file() {
            out.insert(rel);
        }
    }
}

async fn run_git_patch_check_and_apply(root: &Path, diff: &str) -> Result<(), String> {
    for check_only in [true, false] {
        let mut cmd = Command::new("git");
        cmd.arg("apply");
        if check_only {
            cmd.arg("--check");
        }
        cmd.args(["--whitespace=nowarn", "-"])
            .current_dir(root)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let mut child = cmd
            .spawn()
            .map_err(|e| format!("Failed to spawn git apply: {e}"))?;
        if let Some(mut stdin) = child.stdin.take() {
            stdin
                .write_all(diff.as_bytes())
                .await
                .map_err(|e| format!("Failed to write patch to git: {e}"))?;
            stdin
                .shutdown()
                .await
                .map_err(|e| format!("Failed to close git stdin: {e}"))?;
        }
        let output = tokio::time::timeout(Duration::from_secs(15), child.wait_with_output())
            .await
            .map_err(|_| "git apply timed out".to_string())?
            .map_err(|e| format!("git apply failed: {e}"))?;
        if !output.status.success() {
            let mut combined = String::from_utf8_lossy(&output.stdout).to_string();
            combined.push_str(&String::from_utf8_lossy(&output.stderr));
            let msg = combined.trim();
            if check_only {
                return Err(format!(
                    "git apply --check failed: {}",
                    if msg.is_empty() { "conflict" } else { msg }
                ));
            }
            return Err(format!(
                "git apply failed: {}",
                if msg.is_empty() { "apply error" } else { msg }
            ));
        }
    }
    Ok(())
}

async fn run_sandboxed_command(command: &[String], cwd: &Path) -> Value {
    let mut cmd = Command::new(&command[0]);
    cmd.args(&command[1..])
        .current_dir(cwd)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            return json!({ "ok": false, "error": format!("Failed to run command: {e}") });
        }
    };

    let stdout = child.stdout.take();
    let stderr = child.stderr.take();
    let read_stream = |stream: Option<tokio::process::ChildStdout>| async move {
        let mut buf = Vec::new();
        if let Some(mut s) = stream {
            let mut chunk = [0_u8; 4096];
            while let Ok(n) = s.read(&mut chunk).await {
                if n == 0 {
                    break;
                }
                if buf.len() < MAX_OUTPUT {
                    let take = (MAX_OUTPUT - buf.len()).min(n);
                    buf.extend_from_slice(&chunk[..take]);
                }
            }
        }
        buf
    };
    let read_err = |stream: Option<tokio::process::ChildStderr>| async move {
        let mut buf = Vec::new();
        if let Some(mut s) = stream {
            let mut chunk = [0_u8; 4096];
            while let Ok(n) = s.read(&mut chunk).await {
                if n == 0 {
                    break;
                }
                if buf.len() < MAX_OUTPUT {
                    let take = (MAX_OUTPUT - buf.len()).min(n);
                    buf.extend_from_slice(&chunk[..take]);
                }
            }
        }
        buf
    };

    let wait_res = tokio::time::timeout(Duration::from_secs(45), async {
        let (out_b, err_b, status) =
            tokio::join!(read_stream(stdout), read_err(stderr), child.wait());
        (out_b, err_b, status)
    })
    .await;

    match wait_res {
        Ok((out_b, err_b, Ok(status))) => {
            let mut combined = out_b;
            let remaining = MAX_OUTPUT.saturating_sub(combined.len());
            let truncated = err_b.len() > remaining || combined.len() >= MAX_OUTPUT;
            if remaining > 0 {
                let take = err_b.len().min(remaining);
                combined.extend_from_slice(&err_b[..take]);
            }
            json!({
                "ok": true,
                "exit_code": status.code(),
                "output": String::from_utf8_lossy(&combined).to_string(),
                "truncated": truncated,
            })
        }
        Ok((_, _, Err(e))) => json!({ "ok": false, "error": format!("Command failed: {e}") }),
        Err(_) => {
            let _ = child.kill().await;
            json!({
                "ok": true,
                "exit_code": Value::Null,
                "output": "",
                "truncated": false,
                "error": "Command timed out.",
            })
        }
    }
}

pub async fn execute_room_node_tool(
    auth: &EffectiveRoomAuth,
    project_key: &str,
    tool_name: &str,
    args: &Value,
) -> Value {
    let Some(raw_dir) = auth.project_dirs.get(project_key) else {
        return json!({
            "ok": false,
            "error": format!(
                "Project '{}' is not authorized in this room on this machine ({}).",
                project_key, auth.auth_mode
            ),
        });
    };

    let Ok(root) = tokio::fs::canonicalize(raw_dir).await else {
        return json!({
            "ok": false,
            "error": format!("Authorized directory for '{}' is no longer accessible.", project_key),
        });
    };
    let Ok(root_meta) = tokio::fs::metadata(&root).await else {
        return json!({
            "ok": false,
            "error": format!("Authorized directory for '{}' is no longer accessible.", project_key),
        });
    };
    if !root_meta.is_dir() {
        return json!({
            "ok": false,
            "error": format!("Authorized directory for '{}' is no longer accessible.", project_key),
        });
    }

    let args_obj = args.as_object();

    match tool_name {
        "room_export_patch" => {
            let snap = probe_project_git_snapshot(project_key, &root.to_string_lossy()).await;
            let mut diff_out = Command::new("git")
                .args(["diff", "--no-ext-diff", "HEAD"])
                .current_dir(&root)
                .kill_on_drop(true)
                .output()
                .await;
            if !diff_out.as_ref().is_ok_and(|o| o.status.success()) {
                diff_out = Command::new("git")
                    .args(["diff", "--no-ext-diff"])
                    .current_dir(&root)
                    .kill_on_drop(true)
                    .output()
                    .await;
            }
            let Ok(out) = diff_out else {
                return json!({ "ok": false, "error": "Failed to export git diff." });
            };
            let diff = String::from_utf8_lossy(&out.stdout).to_string();
            if diff.trim().is_empty() {
                return json!({ "ok": false, "error": "Working tree has no tracked git diff to export." });
            }
            if diff.len() > MAX_PATCH_BYTES {
                return json!({ "ok": false, "error": "Diff exceeds 480KB patch limit." });
            }
            json!({
                "ok": true,
                "diff": diff,
                "branch": snap.branch,
                "head_sha": snap.head_sha,
            })
        }
        "room_apply_patch" => {
            let diff = args_obj
                .and_then(|o| o.get("diff"))
                .and_then(Value::as_str)
                .unwrap_or("");
            if diff.trim().is_empty() {
                return json!({ "ok": false, "error": "Missing unified patch diff to apply." });
            }
            if diff.len() > MAX_PATCH_BYTES {
                return json!({ "ok": false, "error": "Patch diff exceeds 480KB limit." });
            }
            match run_git_patch_check_and_apply(&root, diff).await {
                Ok(()) => json!({ "ok": true, "applied": true }),
                Err(err) => json!({ "ok": false, "error": err }),
            }
        }
        "room_list" => {
            let raw_path = args_obj.and_then(|o| o.get("path")).and_then(Value::as_str);
            let dir = match resolve_directory(&root, raw_path).await {
                Ok(d) => d,
                Err(e) => return json!({ "ok": false, "error": e }),
            };
            let Ok(mut rd) = tokio::fs::read_dir(&dir.1).await else {
                return json!({ "ok": false, "error": "Failed to list directory." });
            };
            let mut entries = Vec::new();
            let mut truncated = false;
            while let Ok(Some(entry)) = rd.next_entry().await {
                let name = entry.file_name().to_string_lossy().to_string();
                let Ok(ft) = entry.file_type().await else {
                    continue;
                };
                if ft.is_symlink() || is_private_name(&name) {
                    continue;
                }
                if entries.len() == 200 {
                    truncated = true;
                    break;
                }
                entries.push(json!({ "name": name, "directory": ft.is_dir() }));
            }
            json!({ "ok": true, "entries": entries, "truncated": truncated })
        }
        "room_read" => {
            let raw_path = args_obj.and_then(|o| o.get("path")).and_then(Value::as_str);
            let rel = match resolve_path_in_workspace(&root, raw_path) {
                Ok(r) => r,
                Err(e) => return json!({ "ok": false, "error": e }),
            };
            match read_project_file(&root, &rel).await {
                Ok((_, text, revision)) => json!({ "ok": true, "text": text, "revision": revision }),
                Err(e) => json!({ "ok": false, "error": e }),
            }
        }
        "room_create" => {
            let raw_path = args_obj.and_then(|o| o.get("path")).and_then(Value::as_str);
            let rel = match raw_path {
                Some(p) => match validate_relative_path(p) {
                    Ok(r) => r,
                    Err(e) => return json!({ "ok": false, "error": e }),
                },
                None => {
                    return json!({ "ok": false, "error": "Expected a project-relative path to an allowed file." });
                }
            };
            let Some(text) = args_obj.and_then(|o| o.get("text")).and_then(Value::as_str) else {
                return json!({ "ok": false, "error": "Create requires a new path and up to 1800 characters of text." });
            };
            if text.len() > MAX_FILE || text.chars().count() > MAX_EDIT_LEN || text.contains('\0') {
                return json!({ "ok": false, "error": "Create requires a new path and up to 1800 characters of text." });
            }
            let target = root.join(&rel);
            let Some(parent) = target.parent() else {
                return json!({ "ok": false, "error": "Invalid target path." });
            };
            let Ok(canon_parent) = tokio::fs::canonicalize(parent).await else {
                return json!({ "ok": false, "error": "Symbolic directories are unavailable." });
            };
            if canon_parent != parent || !canon_parent.starts_with(&root) {
                return json!({ "ok": false, "error": "Symbolic directories are unavailable." });
            }
            if tokio::fs::symlink_metadata(&target).await.is_ok() {
                return json!({ "ok": false, "error": "Create requires a new path." });
            }
            if let Err(e) = tokio::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&target)
                .await
                .map_err(|e| e.to_string())
            {
                return json!({ "ok": false, "error": e });
            }
            if let Err(e) = tokio::fs::write(&target, text.as_bytes()).await {
                return json!({ "ok": false, "error": e.to_string() });
            }
            json!({
                "ok": true,
                "path": rel,
                "revision": sha256_hex(text.as_bytes()),
                "changed": true,
            })
        }
        "room_edit" => {
            let raw_path = args_obj.and_then(|o| o.get("path")).and_then(Value::as_str);
            let rel = match raw_path {
                Some(p) => match validate_relative_path(p) {
                    Ok(r) => r,
                    Err(e) => return json!({ "ok": false, "error": e }),
                },
                None => {
                    return json!({ "ok": false, "error": "Expected a project-relative path to an allowed file." });
                }
            };
            let Some(old_text) = args_obj.and_then(|o| o.get("old_text")).and_then(Value::as_str)
            else {
                return json!({ "ok": false, "error": "A read revision and exact replacement text are required." });
            };
            let Some(new_text) = args_obj.and_then(|o| o.get("new_text")).and_then(Value::as_str)
            else {
                return json!({ "ok": false, "error": "A read revision and exact replacement text are required." });
            };
            let Some(revision) = args_obj.and_then(|o| o.get("revision")).and_then(Value::as_str)
            else {
                return json!({ "ok": false, "error": "A read revision and exact replacement text are required." });
            };
            if old_text.is_empty()
                || old_text.chars().count() > MAX_EDIT_LEN
                || new_text.chars().count() > MAX_EDIT_LEN
                || revision.len() != 64
                || !revision.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
            {
                return json!({ "ok": false, "error": "A read revision and exact replacement text are required." });
            }
            let (target, existing, cur_rev) = match read_project_file(&root, &rel).await {
                Ok(v) => v,
                Err(e) => return json!({ "ok": false, "error": e }),
            };
            if cur_rev != revision {
                return json!({ "ok": false, "error": "File changed. Read the current revision first." });
            }
            let Some(first_idx) = existing.find(old_text) else {
                return json!({ "ok": false, "error": "The original text must occur exactly once." });
            };
            if existing[first_idx + old_text.len()..].contains(old_text) {
                return json!({ "ok": false, "error": "The original text must occur exactly once." });
            }
            let mut updated =
                String::with_capacity(existing.len() - old_text.len() + new_text.len());
            updated.push_str(&existing[..first_idx]);
            updated.push_str(new_text);
            updated.push_str(&existing[first_idx + old_text.len()..]);
            if updated.len() > MAX_FILE || updated.contains('\0') {
                return json!({ "ok": false, "error": "Edited text exceeds file limits." });
            }
            let Some(parent) = target.parent() else {
                return json!({ "ok": false, "error": "Project path changed." });
            };
            let tmp = parent.join(format!(".room-{}", Uuid::new_v4().simple()));
            let write_res = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&tmp)
                .and_then(|mut f| f.write_all(updated.as_bytes()));
            if let Err(e) = write_res {
                let _ = std::fs::remove_file(&tmp);
                return json!({ "ok": false, "error": format!("Failed to stage edit: {e}") });
            }
            if let Err(e) = std::fs::rename(&tmp, &target) {
                let _ = std::fs::remove_file(&tmp);
                return json!({ "ok": false, "error": format!("Failed to commit edit: {e}") });
            }
            json!({
                "ok": true,
                "path": rel,
                "revision": sha256_hex(updated.as_bytes()),
                "changed": true,
            })
        }
        "room_search" => {
            let Some(query) = args_obj.and_then(|o| o.get("query")).and_then(Value::as_str) else {
                return json!({ "ok": false, "error": "Enter a single-line search term up to 240 characters." });
            };
            if query.is_empty()
                || query.chars().count() > 240
                || query.contains('\r')
                || query.contains('\n')
                || query.contains('\0')
            {
                return json!({ "ok": false, "error": "Enter a single-line search term up to 240 characters." });
            }
            let raw_path = args_obj.and_then(|o| o.get("path")).and_then(Value::as_str);
            let dir = match resolve_directory(&root, raw_path).await {
                Ok(d) => d,
                Err(e) => return json!({ "ok": false, "error": e }),
            };
            let mut paths = BTreeSet::new();
            let mut truncated = false;
            collect_files_recursive(&dir.1, &dir.0, &mut paths, &mut truncated);
            let mut matches = Vec::new();
            let mut scanned = 0usize;
            for p in &paths {
                if scanned >= MAX_FILES || matches.len() >= 40 {
                    break;
                }
                scanned += 1;
                let Ok((_, text, _)) = read_project_file(&root, p).await else {
                    continue;
                };
                for (line_idx, line) in text.lines().enumerate() {
                    if let Some(hit) = line.find(query) {
                        let start = line
                            .char_indices()
                            .map(|(i, _)| i)
                            .rfind(|&i| i <= hit.saturating_sub(60))
                            .unwrap_or(0);
                        let end = line
                            .char_indices()
                            .map(|(i, _)| i)
                            .find(|&i| i >= (hit + 240).min(line.len()))
                            .unwrap_or(line.len());
                        matches.push(json!({
                            "path": p,
                            "line": line_idx + 1,
                            "text": &line[start..end],
                        }));
                        if matches.len() == 40 {
                            break;
                        }
                    }
                }
            }
            let is_truncated = truncated || scanned < paths.len() || matches.len() == 40;
            json!({ "ok": true, "matches": matches, "truncated": is_truncated })
        }
        "room_command" | "room_test" => {
            let Some(obj) = args_obj else {
                return json!({ "ok": false, "error": "Provide an executable and its arguments as a JSON array." });
            };
            if obj.keys().any(|k| k != "command" && k != "path") {
                return json!({ "ok": false, "error": "Provide an executable and its arguments as a JSON array." });
            }
            let Some(arr) = obj.get("command").and_then(Value::as_array) else {
                return json!({ "ok": false, "error": "Provide an executable and its arguments as a JSON array." });
            };
            if arr.is_empty() || arr.len() > 30 {
                return json!({ "ok": false, "error": "Provide an executable and its arguments as a JSON array." });
            }
            let home = std::env::var("HOME").unwrap_or_default();
            let mut cmd_vec = Vec::with_capacity(arr.len());
            let mut total_len = 0usize;
            for item in arr {
                let Some(s) = item.as_str() else {
                    return json!({ "ok": false, "error": "Provide an executable and its arguments as a JSON array." });
                };
                if s.len() > MAX_COMMAND_ARG_LEN || s.contains('\0') {
                    return json!({ "ok": false, "error": "Provide an executable and its arguments as a JSON array." });
                }
                total_len += s.len();
                let expanded = if !home.is_empty() && s.starts_with("~/") {
                    format!("{home}/{}", &s[2..])
                } else {
                    s.to_string()
                };
                cmd_vec.push(expanded);
            }
            if cmd_vec.first().is_none_or(String::is_empty) || total_len > MAX_COMMAND_TOTAL_LEN {
                return json!({ "ok": false, "error": "Provide an executable and its arguments as a JSON array." });
            }
            let raw_path = obj.get("path").and_then(Value::as_str);
            let dir = match resolve_directory(&root, raw_path).await {
                Ok(d) => d,
                Err(e) => return json!({ "ok": false, "error": e }),
            };
            run_sandboxed_command(&cmd_vec, &dir.1).await
        }
        other => json!({ "ok": false, "error": format!("Unsupported remote room tool: {other}") }),
    }
}
