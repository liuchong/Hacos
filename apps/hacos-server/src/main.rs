mod runtime;

use anyhow::Context;
use clap::Parser;
use hacos_server::{HubState, build_router};
use opentelemetry::trace::TracerProvider;
use opentelemetry_sdk::trace::SdkTracerProvider;
use state_store::CollabStore;
use std::path::PathBuf;
use tokio::net::TcpListener;
use tracing::{info, warn};
use tracing_subscriber::{EnvFilter, layer::SubscriberExt, util::SubscriberInitExt};

#[derive(Debug, Parser)]
#[command(name = domain_proto::BRAND.server_bin, about = "Unified cloud agent server", version)]
struct ServerCli {}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _cli = ServerCli::parse();
    let telemetry = telemetry()?;
    tracing_subscriber::registry()
        .with(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| {
                EnvFilter::new("hacos_server=info,tower_http=info,runtime=info")
            }),
        )
        .with(tracing_subscriber::fmt::layer())
        .with(telemetry.as_ref().map(|provider| {
            tracing_opentelemetry::layer().with_tracer(provider.tracer("workspace-runtime"))
        }))
        .init();

    let bind_addr =
        std::env::var("COLLAB_BIND_ADDR").unwrap_or_else(|_| "127.0.0.1:8080".to_owned());
    let db_path = std::env::var("COLLAB_DB_PATH")
        .map(PathBuf::from)
        .unwrap_or_else(|_| {
            PathBuf::from("data").join(format!("{}.db", domain_proto::BRAND.server_bin))
        });
    let bootstrap_token = std::env::var("COLLAB_BOOTSTRAP_TOKEN").ok();
    let public_base_url = std::env::var("COLLAB_PUBLIC_URL").ok();

    let store = CollabStore::open_file(&db_path)
        .with_context(|| format!("failed opening SQLite DB at {}", db_path.display()))?;
    store
        .seed_defaults(bootstrap_token.as_deref())
        .context("failed seeding default team and bootstrap token")?;

    let state = HubState::new(store.clone(), public_base_url);

    // Background 15-second lease expiry sweeper for stale actor heartbeats & claimed broadcasts.
    let sweeper_state = state.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(15));
        loop {
            interval.tick().await;
            match sweeper_state.store.expire_leases() {
                Ok(events) => {
                    for ev in events {
                        let _ = sweeper_state.events_tx.send(ev);
                    }
                }
                Err(err) => {
                    warn!("lease expiry sweep failed: {err}");
                }
            }
        }
    });

    let runtime = match std::env::var_os("HACOS_SERVER_SETTINGS") {
        Some(settings) => Some(runtime::start(&PathBuf::from(settings)).await?),
        None => None,
    };
    let mut router = build_router(state);
    if let Some(runtime) = &runtime {
        router = router.merge(runtime.router.clone());
    }

    let listener = TcpListener::bind(&bind_addr)
        .await
        .with_context(|| format!("failed binding {bind_addr}"))?;
    info!(%bind_addr, "Collaboration server listening");

    let result = axum::serve(listener, router)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await;
    if let Some(runtime) = runtime {
        runtime.shutdown().await;
    }
    if let Some(provider) = telemetry {
        let _ = provider.shutdown();
    }
    result?;
    Ok(())
}

fn telemetry() -> anyhow::Result<Option<SdkTracerProvider>> {
    if std::env::var_os("OTEL_EXPORTER_OTLP_ENDPOINT").is_none()
        && std::env::var_os("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT").is_none()
    {
        return Ok(None);
    }
    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_http()
        .build()?;
    Ok(Some(
        SdkTracerProvider::builder()
            .with_batch_exporter(exporter)
            .build(),
    ))
}
