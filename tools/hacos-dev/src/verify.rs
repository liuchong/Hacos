//! Workspace pre-push integrity, security lint, and stack verification orchestrated via `cargo x`.

use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
};

use anyhow::{Context, bail};
use serde::Deserialize;

#[derive(Deserialize)]
struct ManifestFile {
    ui: UiSection,
}

#[derive(Deserialize)]
struct UiSection {
    allowed_js_entries: Vec<String>,
}

fn load_allowed_js_entries(repo_root: &Path) -> anyhow::Result<Vec<String>> {
    let raw = fs::read_to_string(repo_root.join("hacos.manifest.toml"))
        .context("failed reading hacos.manifest.toml")?;
    let parsed: ManifestFile = toml::from_str(&raw)?;
    Ok(parsed.ui.allowed_js_entries)
}

fn run_checked(cwd: &Path, program: &str, args: &[&str]) -> anyhow::Result<()> {
    let status = Command::new(program)
        .args(args)
        .current_dir(cwd)
        .status()?;
    if !status.success() {
        bail!("command failed: {program} {}", args.join(" "));
    }
    Ok(())
}

fn tracked_files(repo_root: &Path) -> anyhow::Result<Vec<String>> {
    let out = Command::new("git")
        .args(["ls-files", "-z"])
        .current_dir(repo_root)
        .output()
        .context("failed to run git ls-files -z")?;
    if !out.status.success() {
        bail!("git ls-files -z failed");
    }
    let files = out
        .stdout
        .split(|&b| b == 0)
        .filter(|s| !s.is_empty())
        .map(|s| String::from_utf8_lossy(s).into_owned())
        .collect();
    Ok(files)
}

fn verify_symlinks_and_file_policy(repo_root: &Path, tracked: &[String]) -> anyhow::Result<()> {
    let canon_root = fs::canonicalize(repo_root)?;
    let allowed_js_entries = load_allowed_js_entries(repo_root)?;
    let mut js_entries = Vec::new();
    let mut js_total_loc = 0usize;

    for rel in tracked {
        let full = repo_root.join(rel);
        let meta = fs::symlink_metadata(&full)
            .with_context(|| format!("tracked path missing on disk: {rel}"))?;

        if meta.file_type().is_symlink() {
            let target = fs::canonicalize(&full)
                .with_context(|| format!("broken symlink tracked in git: {rel}"))?;
            if !target.starts_with(&canon_root) {
                bail!(
                    "symlink escapes repository root: {rel} -> {}",
                    target.display()
                );
            }
        }

        let name = full.file_name().and_then(|s| s.to_str()).unwrap_or_default();
        let lower = rel.to_ascii_lowercase();
        if rel == "bun.lock"
            || rel.contains("node_modules/")
            || rel.starts_with("target/")
            || rel.starts_with("ui/dist")
            || rel.starts_with("sdks/vscode/dist/")
        {
            bail!("build, dependency, or lock artifact must not be tracked in git: {rel}");
        }
        if lower.ends_with(".py")
            || lower.ends_with(".ts")
            || lower.ends_with(".tsx")
            || lower.ends_with(".jsx")
            || lower.ends_with(".mts")
            || lower.ends_with(".cts")
            || (name.starts_with("tsconfig") && name.ends_with(".json"))
            || name.contains("oxlint")
            || name == "turbo.json"
            || (rel != "x.toml" && rel.ends_with("/x.toml"))
        {
            bail!("disallowed source or tooling file in pure-stack workspace: {rel}");
        }

        if lower.ends_with(".js") || lower.ends_with(".mjs") || lower.ends_with(".cjs") {
            if !allowed_js_entries.iter().any(|entry| entry == rel) {
                bail!("unexpected non-manifest JavaScript file: {rel}");
            }
            let body = fs::read_to_string(&full)
                .with_context(|| format!("failed reading JS entry {rel}"))?;
            js_total_loc += body.lines().count();
            js_entries.push(rel.as_str());
        }
    }

    if js_entries.len() > 5 || js_total_loc > 150 {
        bail!(
            "JS boot entry budget exceeded ({} files, {} LOC; max 5 files / 150 LOC)",
            js_entries.len(),
            js_total_loc
        );
    }

    Ok(())
}

fn contains_home_root_literal(text: &str, prefix: &str) -> bool {
    text.match_indices(prefix).any(|(idx, _)| {
        idx == 0
            || !matches!(
                text.as_bytes()[idx - 1],
                b'.' | b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'_' | b'-'
            )
    })
}

fn is_allowed_host_path_line(rel: &str, line: &str) -> bool {
    if rel == "tools/hacos-dev/src/verify.rs" {
        return true;
    }
    if matches!(
        rel,
        "fabric/collab-client/tests/collab_dual_plane_tests.rs"
            | "fabric/collab-client/tests/collab_service_integration.rs"
    ) {
        return true;
    }
    let trimmed = line.trim();
    match rel {
        "core/domain-proto/src/redaction.rs" => matches!(
            trimmed,
            r#"(r"/Users/[A-Za-z0-9._-]+", "<local-home>"),"#
                | r#"(r"/home/[A-Za-z0-9._-]+", "<local-home>"),"#
                | r#"let raw = "Authorization: Bearer abcdef1234567890 path=/Users/tester/work jwt=eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NSJ9.signature123 sk-abcdefghijklmnop";"#
                | r#"assert!(!scrubbed.contains("/Users/tester"));"#
        ),
        "fabric/wire-protocol/src/redaction.rs" => matches!(
            trimmed,
            r#"(r"/Users/[A-Za-z0-9._-]+", "<local-home>"),"#
                | r#"(r"/home/[A-Za-z0-9._-]+", "<local-home>"),"#
        ),
        "fabric/wire-protocol/src/lib.rs" => matches!(
            trimmed,
            r#"let dirty = "token Bearer secretTokenValue123456 at /Users/alice/work/repo and /home/bob/x";"#
                | r#"assert!(!clean.contains("/Users/alice"));"#
                | r#"assert!(!clean.contains("/home/bob"));"#
        ),
        "server/state-store/src/lib.rs" => matches!(
            trimmed,
            r#"summary: "Details at /Users/alice/secret-repo".to_owned(),"#
                | r#"assert!(!priv_proc.summary.contains("/Users/alice"));"#
                | r#"node_name: Some("Workstation at /Users/alice/dev".to_owned()),"#
                | r#"assert!(!route.node_name.contains("/Users/alice"));"#
        ),
        _ => false,
    }
}

fn find_disallowed_host_path_line(rel: &str, text: &str) -> Option<usize> {
    for (idx, line) in text.lines().enumerate() {
        if (contains_home_root_literal(line, "/Users/")
            || contains_home_root_literal(line, "/home/")
            || line.contains("C:\\Users\\")
            || line.contains(".assistant/"))
            && !is_allowed_host_path_line(rel, line)
        {
            return Some(idx + 1);
        }
    }
    None
}

fn verify_host_paths_and_lints(repo_root: &Path, tracked: &[String]) -> anyhow::Result<()> {
    let root_raw = fs::read_to_string(repo_root.join("Cargo.toml"))?;
    let root_toml: toml::Value = toml::from_str(&root_raw)?;
    let ws_lints = root_toml
        .get("workspace")
        .and_then(|w| w.get("lints"))
        .ok_or_else(|| anyhow::anyhow!("root Cargo.toml missing [workspace.lints]"))?;
    if ws_lints
        .get("rust")
        .and_then(|r| r.get("unsafe_code"))
        .and_then(toml::Value::as_str)
        != Some("forbid")
    {
        bail!("root Cargo.toml must forbid workspace.lints.rust.unsafe_code");
    }
    for key in ["unwrap_used", "todo", "dbg_macro"] {
        if ws_lints
            .get("clippy")
            .and_then(|c| c.get(key))
            .and_then(toml::Value::as_str)
            != Some("deny")
        {
            bail!("root Cargo.toml must deny workspace.lints.clippy.{key}");
        }
    }

    let current_user_prefix = std::env::var("HOME")
        .ok()
        .and_then(|h| {
            PathBuf::from(h)
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
        })
        .filter(|u| !u.is_empty() && u != "runner" && u != "unknown");

    for rel in tracked {
        if rel.ends_with("/Cargo.toml") {
            let mut parts = rel.split('/');
            let top = parts.next().unwrap_or_default();
            let member_name = parts.next().unwrap_or_default();
            if top == "apps"
                && !matches!(
                    member_name,
                    "hacos-cli" | "hacos-desktop" | "hacos-review" | "hacos-server" | "hacosd"
                )
            {
                bail!("unexpected non-product crate under apps/: {rel}");
            }
            if matches!(
                top,
                "core" | "runtime" | "fabric" | "channels" | "review" | "edge" | "server" | "apps" | "tools"
            ) {
                let toml_text = fs::read_to_string(repo_root.join(rel))?;
                let parsed: toml::Value = toml::from_str(&toml_text)
                    .with_context(|| format!("invalid Cargo.toml in {rel}"))?;
                let inherits = parsed
                    .get("lints")
                    .and_then(|l| l.get("workspace"))
                    .and_then(toml::Value::as_bool);
                if inherits != Some(true) {
                    bail!("workspace crate {rel} must set [lints] workspace = true");
                }
                if parsed
                    .get("package")
                    .and_then(|p| p.get("metadata"))
                    .and_then(|m| m.get("x"))
                    .is_some()
                {
                    bail!("workspace crate {rel} must not override tasks via [package.metadata.x]");
                }
            }
        }

        let Ok(bytes) = fs::read(repo_root.join(rel)) else {
            continue;
        };
        if bytes.contains(&0) {
            continue;
        }
        let Ok(text) = String::from_utf8(bytes) else {
            continue;
        };

        if let Some(ref user) = current_user_prefix {
            let abs_mac = format!("/Users/{user}");
            let abs_linux = format!("/home/{user}");
            if text.contains(&abs_mac) || text.contains(&abs_linux) {
                bail!("hardcoded operator home path detected in {rel}");
            }
        }

        if let Some(bad_line) = find_disallowed_host_path_line(rel, &text) {
            bail!(
                "unexpected host path or external assistant reference in {rel}:{bad_line}"
            );
        }
    }

    Ok(())
}

/// Runs repository pre-push integrity, Rust lint, asset/codegen parity, and Eliscript UI checks.
pub fn run_check_prepush(repo_root: &Path) -> anyhow::Result<()> {
    let tracked = tracked_files(repo_root)?;
    verify_symlinks_and_file_policy(repo_root, &tracked)?;
    verify_host_paths_and_lints(repo_root, &tracked)?;
    crate::brand_assets::run_brand_assets(repo_root, true)?;
    schema_codegen::generate_all(repo_root, true)?;
    run_checked(
        repo_root,
        "cargo",
        &[
            "clippy",
            "--offline",
            "--locked",
            "--workspace",
            "--all-targets",
            "--features",
            "sandbox-exec/wasm",
            "--",
            "-D",
            "warnings",
        ],
    )?;
    if repo_root.join("ui/run.mjs").exists()
        && (repo_root.join("node_modules/eliscript").exists()
            || repo_root.join("ui/node_modules/eliscript").exists())
    {
        if !repo_root
            .join("ui/elide/packages/compiler/dist/index.mjs")
            .exists()
        {
            run_checked(repo_root, "bun", &["ui/run.mjs", "ui/build/elide-build.eli"])?;
        }
        run_checked(repo_root, "bun", &["ui/run.mjs", "ui/build/i18n-check.eli"])?;
        run_checked(repo_root, "bun", &["ui/run.mjs", "ui/build/lint-elx.eli"])?;
        run_checked(repo_root, "bun", &["ui/run.mjs", "ui/build/check-greys.eli"])?;
        run_checked(
            repo_root,
            "bun",
            &["ui/run.mjs", "ui/build/vscode.eli", "--check"],
        )?;
    } else if std::env::var("HACOS_REQUIRE_UI").as_deref() == Ok("1") {
        bail!("Eliscript UI dependencies missing while HACOS_REQUIRE_UI=1; run `cargo x ui-install`");
    } else {
        eprintln!(
            "hacos-dev check-prepush: skipping UI checks (run `cargo x --no-auto ui-install` to include Eliscript UI checks)"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::find_disallowed_host_path_line;

    #[test]
    fn host_path_exemption_is_restricted_to_exact_known_fixtures() {
        let ok_sample = r#"
fn prod() {}
#[cfg(test)]
mod tests {
    fn sample() {
        summary: "Details at /Users/alice/secret-repo".to_owned(),
        assert!(!priv_proc.summary.contains("/Users/alice"));
    }
}
"#;
        assert_eq!(
            find_disallowed_host_path_line("server/state-store/src/lib.rs", ok_sample),
            None
        );

        let tricky_syntax_leak = r##"
#[cfg(test)]
mod tests {
    fn trick() {
        let ch = '}';
        let raw = r#"}
        "#;
        /* } */
        let p = "/Users/alice/unexpected";
    }
}
fn after_leak() {
    let bad = "/Users/alice/prod";
}
"##;
        assert_eq!(
            find_disallowed_host_path_line("server/state-store/src/lib.rs", tricky_syntax_leak),
            Some(9)
        );
    }
}
