//! Pure Rust workspace binary packager for release distributions.

use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
};

use anyhow::{Context, bail};
use domain_proto::BRAND;

pub fn package_workspace_binaries(
    repo_root: &Path,
    release: bool,
    out_dir: Option<&Path>,
) -> anyhow::Result<PathBuf> {
    let profile = if release { "release" } else { "debug" };
    let target_dir = repo_root.join("target").join(profile);
    let dest_dir = out_dir
        .map(Path::to_path_buf)
        .unwrap_or_else(|| repo_root.join("target/brand-dist"));
    fs::create_dir_all(&dest_dir)?;

    let mut args = vec!["build", "--offline", "--locked"];
    if release {
        args.push("--release");
    }
    for pkg in ["hacos-cli", "hacosd", "hacos-desktop", "hacos-server", "hacos-review"] {
        args.push("-p");
        args.push(pkg);
    }

    let status = Command::new("cargo")
        .args(&args)
        .current_dir(repo_root)
        .status()
        .context("failed spawning cargo build")?;
    if !status.success() {
        bail!("cargo build failed while packaging workspace binaries");
    }

    let mappings = [
        ("hacos", BRAND.cli_bin),
        ("hacosd", BRAND.daemon_bin),
        ("hacos-desktop", BRAND.desktop_bin),
        ("hacos-hub", BRAND.server_bin),
        ("hacos-review", BRAND.review_bin),
    ];
    for (src_name, dst_name) in mappings {
        let src = target_dir.join(src_name);
        if !src.exists() {
            bail!("expected built binary missing: {}", src.display());
        }
        let dst = dest_dir.join(dst_name);
        fs::copy(&src, &dst)?;
    }
    Ok(dest_dir)
}
