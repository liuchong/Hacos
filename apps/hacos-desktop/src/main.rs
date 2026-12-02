use std::path::PathBuf;
use std::sync::Arc;

use clap::Parser;
use domain_proto::BRAND;
use hacos_desktop::window::{DesktopWindowConfig, run_desktop_gui};
use hacos_desktop::{DaemonSupervisor, DesktopBridgeRouter, DesktopChannel};
use serde_json::json;

#[derive(Debug, Parser)]
#[command(name = BRAND.desktop_bin, about = "Pure Rust Hacos native desktop shell", version)]
struct Args {
    #[arg(long, default_value = "stable")]
    channel: String,
    #[arg(long, env = "HACOS_HOME")]
    data_dir: Option<PathBuf>,
    #[arg(long, env = "HACOSD_BIN")]
    hacosd_bin: Option<PathBuf>,
    #[arg(long, default_value = "http://127.0.0.1:4173")]
    ui_url: String,
    /// Verify profile configuration, attach/start hacosd, check bridge readiness, and exit.
    #[arg(long)]
    headless_check: bool,
}

fn default_home() -> PathBuf {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
}

fn resolve_hacosd_bin(explicit: Option<PathBuf>) -> PathBuf {
    if let Some(p) = explicit {
        return p;
    }
    if let Ok(exe) = std::env::current_exe()
        && let Some(dir) = exe.parent()
    {
        let sibling = dir.join(BRAND.daemon_bin);
        if sibling.exists() {
            return sibling;
        }
    }
    PathBuf::from(BRAND.daemon_bin)
}

fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_target(false)
        .init();

    let args = Args::parse();
    let channel = if std::env::var_os("HACOS_CHANNEL").is_some() {
        DesktopChannel::from_env()
    } else {
        DesktopChannel::parse(&args.channel)
    };
    let data_dir = args
        .data_dir
        .unwrap_or_else(|| channel.profile_data_dir(&default_home()));
    let hacosd_bin = resolve_hacosd_bin(args.hacosd_bin);

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    if args.headless_check {
        let attached = rt.block_on(DaemonSupervisor::attach_if_alive(&data_dir));
        println!(
            "{}",
            json!({
                "status": "ready",
                "channel": channel.id(),
                "title": channel.window_title(),
                "accent": channel.accent_hex(),
                "dataDir": data_dir.display().to_string(),
                "daemonAttached": attached.is_some(),
            })
        );
        return Ok(());
    }

    let attached = rt.block_on(DaemonSupervisor::ensure_running(&data_dir, &hacosd_bin))?;
    let bridge = Arc::new(DesktopBridgeRouter::from_attached(&attached));

    run_desktop_gui(DesktopWindowConfig {
        channel,
        ui_url: args.ui_url,
        bridge,
        runtime: rt.handle().clone(),
    })
}
