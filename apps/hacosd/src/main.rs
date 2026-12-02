use std::path::PathBuf;

use clap::Parser;
use domain_proto::BRAND;
use serde_json::json;
use hacosd::{HacosdConfig, seed_mesh_store, start_hacosd};

#[derive(Debug, Parser)]
#[command(name = BRAND.daemon_bin, about = "Unified Hacos workspace daemon", version)]
struct Args {
    #[arg(long, env = "HACOS_HOME")]
    data_dir: Option<PathBuf>,
    #[arg(long, default_value = "127.0.0.1:4096")]
    listen: String,
    #[arg(long, env = "HACOS_DAEMON_TOKEN")]
    token: Option<String>,
    #[arg(long, env = "HACOS_HUB_URL")]
    hub_url: Option<String>,
    #[arg(long, env = "HACOS_HUB_TOKEN")]
    hub_token: Option<String>,
    /// Initialize mesh.sqlite and builtin presets, print readiness JSON, and exit.
    #[arg(long)]
    check_init: bool,
}

fn default_data_dir() -> PathBuf {
    if let Some(home) = std::env::var_os("HOME") {
        PathBuf::from(home).join(BRAND.data_dir)
    } else {
        PathBuf::from(BRAND.data_dir)
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_target(false)
        .init();

    let args = Args::parse();
    let data_dir = args.data_dir.unwrap_or_else(default_data_dir);

    if args.check_init {
        let _store = seed_mesh_store(&data_dir)?;
        println!(
            "{}",
            json!({
                "status": "ready",
                "service": BRAND.daemon_bin,
                "dbPath": data_dir.join("mesh.sqlite").display().to_string(),
                "workspaceDbPath": data_dir.join("workspace.sqlite").display().to_string(),
                "templatesSeeded": control_mesh::rules::builtin_opening_templates().len(),
            })
        );
        return Ok(());
    }

    let app = start_hacosd(HacosdConfig {
        data_dir,
        listen: args.listen,
        token: args.token,
        hub_url: args.hub_url,
        hub_token: args.hub_token,
    })
    .await?;

    tracing::info!(
        url = %app.url,
        mesh_sock = %app.sockets.mesh_sock.display(),
        control_sock = %app.sockets.control_sock.display(),
        im_sock = %app.sockets.im_sock.display(),
        browser_sock = %app.sockets.browser_sock.display(),
        room_sock = %app.sockets.room_sock.display(),
        model_sock = %app.sockets.model_sock.display(),
        "hacosd listening"
    );

    let _ = tokio::signal::ctrl_c().await;
    app.shutdown().await;
    Ok(())
}
