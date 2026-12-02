//! Workspace build, verification, and packaging task helper driven by `cargo x`.

mod brand_assets;
mod extract_locales;
mod package;
mod verify;

use std::path::{Path, PathBuf};

use anyhow::Context;
use clap::{Parser, Subcommand};

#[derive(Debug, Parser)]
#[command(name = "hacos-dev", about = "Hacos workspace engineering helper")]
struct DevCli {
    #[command(subcommand)]
    cmd: DevCommand,
}

#[derive(Debug, Subcommand)]
enum DevCommand {
    /// Generate or verify all brand SVGs, PNGs, ICOs, ICNS and `ui/bridge/generated/brand.eli`.
    BrandAssets {
        #[arg(long)]
        check: bool,
    },
    /// Generate or verify Rust DTOs, OpenAPI JSON and `.eli` client bindings from `server/schemas/`.
    Codegen {
        #[arg(long)]
        check: bool,
    },
    /// Extract existing multi-language dictionaries into `ui/locales/*.json` + `ui/locales/index.eli`.
    ExtractLocales,
    /// Run pure-stack pre-push verification checks.
    CheckPrepush,
    /// Build and stage branded release binaries.
    Package {
        #[arg(long)]
        release: bool,
        #[arg(long)]
        out_dir: Option<PathBuf>,
    },
}

fn find_repo_root() -> anyhow::Result<PathBuf> {
    let cwd = std::env::current_dir()?;
    let mut cur: &Path = &cwd;
    loop {
        if cur.join("hacos.manifest.toml").is_file() {
            return Ok(cur.to_path_buf());
        }
        cur = cur
            .parent()
            .context("could not locate hacos.manifest.toml in parent directories")?;
    }
}

fn main() -> anyhow::Result<()> {
    let cli = DevCli::parse();
    let root = find_repo_root()?;
    match cli.cmd {
        DevCommand::BrandAssets { check } => {
            let changed = brand_assets::run_brand_assets(&root, check)?;
            println!(
                "hacos-dev brand-assets: {} ({} files synced)",
                if check { "verified" } else { "ok" },
                changed.len()
            );
        }
        DevCommand::Codegen { check } => {
            let summary = schema_codegen::generate_all(&root, check)?;
            println!(
                "hacos-dev codegen: {} (digest={}, updated={})",
                if check { "verified" } else { "ok" },
                summary.digest,
                summary.written_files.len()
            );
        }
        DevCommand::ExtractLocales => {
            let written = extract_locales::extract_all_locales(&root)?;
            println!(
                "hacos-dev extract-locales: wrote {} files under ui/locales/",
                written.len()
            );
        }
        DevCommand::CheckPrepush => {
            verify::run_check_prepush(&root)?;
            println!("hacos-dev check-prepush: all checks passed");
        }
        DevCommand::Package { release, out_dir } => {
            let dir = package::package_workspace_binaries(&root, release, out_dir.as_deref())?;
            println!("hacos-dev package: staged binaries in {}", dir.display());
        }
    }
    Ok(())
}
