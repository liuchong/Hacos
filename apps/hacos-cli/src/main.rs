use anyhow::{Result, anyhow};
use clap::{Parser, Subcommand};
use collab_client::{
    LocalTargetImBridge, TunnelConnectOptions, connect_direct, ensure_hub_health,
    load_tunnel_hub_config, public_route_url, run_tunnel_with_reconnect,
};
use domain_proto::BRAND;
use domain_proto::generated_api::TurnRequest;
use hacos_cli::{
    DaemonTarget, HacosApiClient, build_pairing_uri, discover_daemon_info, install_daemon,
    install_default_skill, invoke_gepo_op, list_profiles, login_profile, logout_profile,
    render_qr_ascii, send_mcp_jsonrpc, status_daemon, status_skill, tui, uninstall_daemon,
    uninstall_skill,
};
use serde_json::{Value, json};
use std::io::Write as _;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::watch;

#[derive(Debug, Parser)]
#[command(name = BRAND.cli_bin, about = "Pure Rust Hacos CLI & terminal workspace UI", version)]
struct Cli {
    #[arg(long)]
    socket: Option<PathBuf>,
    #[arg(long, env = "HACOS_DAEMON_URL")]
    url: Option<String>,
    #[arg(long, env = "HACOS_DAEMON_TOKEN")]
    token: Option<String>,
    #[arg(long, default_value_t = false)]
    json: bool,
    #[command(subcommand)]
    cmd: Option<TopCommand>,
}

#[derive(Debug, Subcommand)]
enum TopCommand {
    /// Run a single non-interactive agent turn against hacosd
    Run {
        prompt: String,
        #[arg(long)]
        session: Option<String>,
        #[arg(long)]
        workspace: Option<PathBuf>,
        #[arg(long)]
        model: Option<String>,
        #[arg(long, default_value = "builder")]
        role: String,
        #[arg(long, default_value = "build")]
        mode: String,
        #[arg(long)]
        attach: Option<String>,
    },
    /// Attach interactive terminal UI to a running hacosd instance or session
    Attach {
        target: Option<String>,
        #[arg(long)]
        session: Option<String>,
    },
    /// Launch interactive Ratatui workspace TUI
    Tui {
        #[arg(long)]
        session: Option<String>,
    },
    /// Manage workspace sessions
    Session {
        #[command(subcommand)]
        op: SessionSubCommand,
    },
    /// Manage local credential profiles
    Auth {
        #[command(subcommand)]
        op: AuthSubCommand,
    },
    /// Inspect available model providers
    Models,
    /// Inspect agent profiles & roles
    Agent {
        #[command(subcommand)]
        op: AgentSubCommand,
    },
    /// Generate pairing URI and QR code for remote or mobile clients
    Pair {
        #[arg(long, default_value_t = false)]
        remote: bool,
        #[arg(long)]
        route: Option<String>,
        #[arg(long)]
        url: Option<String>,
    },
    /// Check CLI / daemon binary version & upgrade channels
    Upgrade {
        #[arg(long, default_value_t = false)]
        check: bool,
    },
    Mesh {
        #[command(subcommand)]
        op: MeshSubCommand,
    },
    Mcp {
        #[command(subcommand)]
        op: McpSubCommand,
    },
    Service {
        #[command(subcommand)]
        op: ServiceSubCommand,
    },
    Skill {
        #[command(subcommand)]
        op: SkillSubCommand,
    },
    Tunnel {
        #[command(subcommand)]
        op: TunnelSubCommand,
    },
    Collab {
        #[arg(long)]
        request_json: String,
    },
}

#[derive(Debug, Subcommand)]
enum SessionSubCommand {
    List,
    Show { id: String },
    Create {
        #[arg(long)]
        workspace: Option<PathBuf>,
        #[arg(long)]
        title: Option<String>,
        #[arg(long, default_value = "builder")]
        role: String,
        #[arg(long, default_value = "build")]
        mode: String,
    },
    Export { id: String },
    Abort { id: String },
}

#[derive(Debug, Subcommand)]
enum AuthSubCommand {
    Login {
        #[arg(long)]
        provider: String,
        #[arg(long)]
        token: String,
        #[arg(long)]
        label: Option<String>,
    },
    Logout {
        #[arg(long)]
        provider: String,
        #[arg(long)]
        label: Option<String>,
    },
    List,
}

#[derive(Debug, Subcommand)]
enum AgentSubCommand {
    List,
    Roles,
}

#[derive(Debug, Subcommand)]
enum TunnelSubCommand {
    Ensure,
    PublicUrl {
        #[arg(long)]
        route: String,
    },
    Run {
        #[arg(long)]
        route: String,
        #[arg(long)]
        target: String,
        #[arg(long, env = "HACOS_TUNNEL_HUB_URL")]
        hub_url: Option<String>,
        #[arg(long, env = "HACOS_TUNNEL_TOKEN")]
        token: Option<String>,
        #[arg(long)]
        node_name: Option<String>,
        #[arg(long)]
        device_id: Option<String>,
        #[arg(long, env = "HACOS_TUNNEL_TARGET_AUTH")]
        target_basic_auth: Option<String>,
        #[arg(long, default_value_t = false)]
        once: bool,
    },
}

#[derive(Debug, Subcommand)]
enum MeshSubCommand {
    Status,
    Discover,
    Send {
        #[arg(long)]
        instance_id: Option<String>,
        #[arg(long)]
        session_id: String,
        #[arg(long)]
        text: String,
        #[arg(long, default_value = "queue")]
        busy_policy: String,
        #[arg(long)]
        idempotency_key: Option<String>,
    },
    Read {
        #[arg(long)]
        conversation_id: String,
        #[arg(long, default_value_t = 20)]
        limit: u64,
    },
    Create,
    Sub,
    Rules {
        #[arg(long)]
        target_key: String,
    },
    Reply {
        #[arg(long)]
        reply_context_id: String,
        #[arg(long)]
        text: String,
    },
    Complete {
        #[arg(long)]
        delivery_id: String,
    },
    Topology,
}

#[derive(Debug, Subcommand)]
enum McpSubCommand {
    Serve,
}

#[derive(Debug, Subcommand)]
enum ServiceSubCommand {
    Daemon {
        #[command(subcommand)]
        action: ServiceAction,
    },
}

#[derive(Debug, Subcommand)]
enum ServiceAction {
    Install {
        #[arg(long)]
        home: Option<PathBuf>,
        #[arg(long, default_value = BRAND.daemon_bin)]
        binary: PathBuf,
        #[arg(long)]
        data_dir: Option<PathBuf>,
    },
    Status {
        #[arg(long)]
        home: Option<PathBuf>,
    },
    Uninstall {
        #[arg(long)]
        home: Option<PathBuf>,
    },
}

#[derive(Debug, Subcommand)]
enum SkillSubCommand {
    Install {
        #[arg(long)]
        home: Option<PathBuf>,
        #[arg(long, default_value_t = false)]
        all: bool,
        #[arg(long)]
        source: Option<PathBuf>,
    },
    Status {
        #[arg(long)]
        home: Option<PathBuf>,
    },
    Uninstall {
        #[arg(long)]
        home: Option<PathBuf>,
    },
}

fn default_home() -> PathBuf {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
}

fn data_dir() -> PathBuf {
    std::env::var_os("HACOS_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| default_home().join(BRAND.data_dir))
}

fn resolve_target(cli: &Cli) -> DaemonTarget {
    if let Some(url) = &cli.url {
        DaemonTarget::HttpUrl(url.clone())
    } else if let Some(sock) = &cli.socket {
        DaemonTarget::UnixSocket(sock.clone())
    } else {
        DaemonTarget::UnixSocket(data_dir().join("state").join("mesh.sock"))
    }
}

fn resolve_api_client(cli: &Cli, attach_override: Option<&str>) -> HacosApiClient {
    if let Some(url) = attach_override.or(cli.url.as_deref()) {
        return HacosApiClient::new(DaemonTarget::HttpUrl(url.to_string()), cli.token.clone());
    }
    if let Some(sock) = cli.socket.as_ref() {
        return HacosApiClient::new(DaemonTarget::UnixSocket(sock.clone()), cli.token.clone());
    }
    HacosApiClient::from_data_dir(&data_dir()).unwrap_or_else(|| {
        HacosApiClient::new(
            DaemonTarget::HttpUrl("http://127.0.0.1:4096".to_string()),
            cli.token.clone(),
        )
    })
}

fn main() -> Result<()> {
    #[cfg(target_os = "linux")]
    {
        let mut args = std::env::args_os().skip(1);
        if args.next().is_some_and(|arg| arg == "sandbox-worker") {
            let policy = args.next().ok_or_else(|| anyhow!("missing sandbox policy"))?;
            let policy = policy.to_str().ok_or_else(|| anyhow!("invalid sandbox policy"))?;
            let program = args.next().ok_or_else(|| anyhow!("missing sandbox executable"))?;
            return sandbox_exec::run_landlock_worker(policy, &program, args).map_err(Into::into);
        }
    }
    run()
}

#[tokio::main]
async fn run() -> Result<()> {
    let cli = Cli::parse();
    let target = resolve_target(&cli);
    let token = cli.token.as_deref();

    let Some(cmd) = &cli.cmd else {
        let client = HacosApiClient::from_data_dir(&data_dir());
        return tui::run_interactive_tui(client, None).await;
    };

    match cmd {
        TopCommand::Tui { session } => {
            let client = Some(resolve_api_client(&cli, None));
            tui::run_interactive_tui(client, session.clone()).await?;
        }
        TopCommand::Attach { target: attach_url, session } => {
            let client = Some(resolve_api_client(&cli, attach_url.as_deref()));
            tui::run_interactive_tui(client, session.clone()).await?;
        }
        TopCommand::Run {
            prompt,
            session,
            workspace,
            model,
            role,
            mode,
            attach,
        } => {
            let api = resolve_api_client(&cli, attach.as_deref());
            let sid = match session.clone() {
                Some(s) => s,
                None => {
                    let ws_root = workspace
                        .as_ref()
                        .map(|p| p.display().to_string());
                    let created = api
                        .create_session(ws_root.as_deref(), Some("CLI Run"), role, mode)
                        .await?;
                    created["id"]
                        .as_str()
                        .ok_or_else(|| anyhow!("missing created session id"))?
                        .to_string()
                }
            };
            let detail = api
                .prompt_session(&TurnRequest {
                    session_id: sid,
                    prompt: prompt.clone(),
                    model_id: model.clone(),
                    provider_id: None,
                    mode: Some(mode.clone()),
                })
                .await?;
            if cli.json {
                println!("{}", serde_json::to_string_pretty(&detail)?);
            } else if let Some(last) = detail
                .get("messages")
                .and_then(Value::as_array)
                .and_then(|arr| arr.last())
            {
                println!("{}", last["content"].as_str().unwrap_or(""));
            }
        }
        TopCommand::Session { op } => {
            let api = resolve_api_client(&cli, None);
            match op {
                SessionSubCommand::List => {
                    println!("{}", serde_json::to_string_pretty(&api.list_sessions().await?)?);
                }
                SessionSubCommand::Show { id } | SessionSubCommand::Export { id } => {
                    println!("{}", serde_json::to_string_pretty(&api.get_session(id).await?)?);
                }
                SessionSubCommand::Create {
                    workspace,
                    title,
                    role,
                    mode,
                } => {
                    let ws = workspace.as_ref().map(|p| p.display().to_string());
                    let created = api
                        .create_session(ws.as_deref(), title.as_deref(), role, mode)
                        .await?;
                    println!("{}", serde_json::to_string_pretty(&created)?);
                }
                SessionSubCommand::Abort { id } => {
                    println!("{}", serde_json::to_string_pretty(&api.abort_session(id).await?)?);
                }
            }
        }
        TopCommand::Auth { op } => {
            let dir = data_dir();
            match op {
                AuthSubCommand::Login {
                    provider,
                    token,
                    label,
                } => {
                    let prof = login_profile(&dir, provider, label.as_deref(), token)?;
                    println!("{}", serde_json::to_string_pretty(&prof)?);
                }
                AuthSubCommand::Logout { provider, label } => {
                    let removed = logout_profile(&dir, provider, label.as_deref())?;
                    println!("{}", json!({ "removed": removed }));
                }
                AuthSubCommand::List => {
                    println!("{}", serde_json::to_string_pretty(&list_profiles(&dir)?)?);
                }
            }
        }
        TopCommand::Models => {
            let api = resolve_api_client(&cli, None);
            match api.uds_call("model", "list", json!({})).await {
                Ok(val) => println!("{}", serde_json::to_string_pretty(&val)?),
                Err(_) => println!(
                    "{}",
                    serde_json::to_string_pretty(&json!({
                        "providers": ["anthropic", "openai", "google", "local"],
                    }))?
                ),
            }
        }
        TopCommand::Agent { op } => match op {
            AgentSubCommand::List | AgentSubCommand::Roles => {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&json!({
                        "roles": ["builder", "planner", "reviewer", "analyst", "coordinator"],
                        "modes": ["build", "plan", "review"],
                    }))?
                );
            }
        },
        TopCommand::Pair { remote, route, url } => {
            let info = discover_daemon_info(&data_dir());
            let endpoint = if let Some(explicit) = url.clone().or_else(|| cli.url.clone()) {
                explicit
            } else if *remote {
                let route_id = route.as_deref().filter(|s| !s.trim().is_empty()).ok_or_else(|| {
                    anyhow!("`hacos pair --remote` requires `--route <route_id>` or an explicit `--url https://<hub>/t/<route_id>`")
                })?;
                let hub_url = load_tunnel_hub_config()
                    .map(|c| c.hub_url)
                    .ok_or_else(|| anyhow!("missing tunnel hub config; pass `--url https://<hub>/t/{route_id}`"))?;
                format!("{}/t/{}", hub_url.trim_end_matches('/'), route_id.trim_start_matches('/'))
            } else {
                let local_url = info
                    .as_ref()
                    .map(|d| d.url.clone())
                    .unwrap_or_else(|| "http://127.0.0.1:4096".to_string());
                if !cli.json
                    && (local_url.contains("127.0.0.1") || local_url.contains("localhost"))
                {
                    eprintln!(
                        "Note: pairing URI points to loopback ({local_url}); use `--url http://<lan-ip>:4096` on Wi-Fi or `adb reverse tcp:4096 tcp:4096` over USB."
                    );
                }
                local_url
            };
            let tok = cli
                .token
                .as_deref()
                .or_else(|| info.as_ref().map(|d| d.token.as_str()));
            let uri = build_pairing_uri(&endpoint, tok);
            let qr = render_qr_ascii(&uri)?;
            if cli.json {
                println!("{}", serde_json::to_string_pretty(&json!({ "uri": uri, "qr": qr }))?);
            } else {
                println!("Pairing URI: {uri}\n{qr}");
            }
        }
        TopCommand::Upgrade { check } => {
            println!(
                "{}",
                serde_json::to_string_pretty(&json!({
                    "binary": BRAND.cli_bin,
                    "version": env!("CARGO_PKG_VERSION"),
                    "checkOnly": check,
                    "repository": BRAND.repository_url,
                }))?
            );
        }
        TopCommand::Mesh { op } => {
            let (gepo_op, payload) = match op {
                MeshSubCommand::Status => ("status", json!({})),
                MeshSubCommand::Discover => ("discover", json!({})),
                MeshSubCommand::Send {
                    instance_id,
                    session_id,
                    text,
                    busy_policy,
                    idempotency_key,
                } => {
                    let mut payload = json!({
                        "sessionId": session_id,
                        "text": text,
                        "busyPolicy": busy_policy,
                    });
                    if let Some(inst_id) = instance_id {
                        payload["targetKind"] = json!("external_agent");
                        payload["instanceId"] = json!(inst_id);
                    }
                    if let Some(idem) = idempotency_key {
                        payload["idempotencyKey"] = json!(idem);
                    }
                    ("send", payload)
                }
                MeshSubCommand::Read {
                    conversation_id,
                    limit,
                } => (
                    "read",
                    json!({ "conversationId": conversation_id, "limit": limit }),
                ),
                MeshSubCommand::Create => ("create", json!({})),
                MeshSubCommand::Sub => ("sub.list", json!({})),
                MeshSubCommand::Rules { target_key } => {
                    ("rules.get", json!({ "targetKey": target_key }))
                }
                MeshSubCommand::Reply {
                    reply_context_id,
                    text,
                } => (
                    "reply",
                    json!({ "replyContextId": reply_context_id, "text": text }),
                ),
                MeshSubCommand::Complete { delivery_id } => {
                    ("complete", json!({ "deliveryId": delivery_id }))
                }
                MeshSubCommand::Topology => ("topology.snapshot", json!({})),
            };
            let (status, val) = invoke_gepo_op(&target, token, gepo_op, payload).await?;
            println!("{}", serde_json::to_string_pretty(&val)?);
            if status >= 400 {
                std::process::exit(1);
            }
        }
        TopCommand::Mcp {
            op: McpSubCommand::Serve,
        } => {
            let stdin = tokio::io::stdin();
            let mut stdout = tokio::io::stdout();
            let mut lines = BufReader::new(stdin).lines();
            while let Some(line) = lines.next_line().await? {
                if line.trim().is_empty() {
                    continue;
                }
                let rpc_req: Value = serde_json::from_str(&line)?;
                let (_status, resp) = send_mcp_jsonrpc(&target, token, rpc_req).await?;
                let mut out = serde_json::to_string(&resp)?;
                out.push('\n');
                stdout.write_all(out.as_bytes()).await?;
                stdout.flush().await?;
            }
        }
        TopCommand::Service {
            op: ServiceSubCommand::Daemon { action },
        } => match action {
            ServiceAction::Install {
                home,
                binary,
                data_dir,
            } => {
                let h = home.clone().unwrap_or_else(default_home);
                let d = data_dir
                    .clone()
                    .unwrap_or_else(|| h.join(BRAND.data_dir));
                let res = install_daemon(&h, binary, &d)?;
                println!("{}", serde_json::to_string_pretty(&res)?);
            }
            ServiceAction::Status { home } => {
                let h = home.clone().unwrap_or_else(default_home);
                let res = status_daemon(&h);
                println!("{}", serde_json::to_string_pretty(&res)?);
            }
            ServiceAction::Uninstall { home } => {
                let h = home.clone().unwrap_or_else(default_home);
                let removed = uninstall_daemon(&h)?;
                println!("{}", json!({ "uninstalled": removed }));
            }
        },
        TopCommand::Skill { op } => match op {
            SkillSubCommand::Install { home, all, source } => {
                let h = home.clone().unwrap_or_else(default_home);
                let summary = install_default_skill(&h, source.as_deref(), *all)?;
                println!("{}", serde_json::to_string_pretty(&summary)?);
            }
            SkillSubCommand::Status { home } => {
                let h = home.clone().unwrap_or_else(default_home);
                let rows: Vec<Value> = status_skill(&h)
                    .into_iter()
                    .map(|(p, ok)| json!({ "path": p.display().to_string(), "linked": ok }))
                    .collect();
                println!("{}", serde_json::to_string_pretty(&rows)?);
            }
            SkillSubCommand::Uninstall { home } => {
                let h = home.clone().unwrap_or_else(default_home);
                let removed = uninstall_skill(&h)?;
                println!("{}", serde_json::to_string_pretty(&removed)?);
            }
        },
        TopCommand::Collab { request_json } => {
            let payload: Value = serde_json::from_str(request_json)?;
            let (status, val) = invoke_gepo_op(&target, token, "collab.request", payload).await?;
            println!("{}", serde_json::to_string_pretty(&val)?);
            if status >= 400 {
                std::process::exit(1);
            }
        }
        TopCommand::Tunnel { op } => match op {
            TunnelSubCommand::Ensure => {
                let cfg = load_tunnel_hub_config().ok_or_else(|| {
                    anyhow!(
                        "Remote tunnel requires Hacos Hub credentials (~/.hacos/collab/config.json or HACOS_TUNNEL_HUB_URL/HACOS_TUNNEL_TOKEN)."
                    )
                })?;
                let hostname = ensure_hub_health(&cfg).await?;
                println!(
                    "{}",
                    serde_json::to_string(&json!({
                        "ok": true,
                        "hostname": hostname,
                        "hubUrl": cfg.hub_url,
                    }))?
                );
            }
            TunnelSubCommand::PublicUrl { route } => {
                let url = load_tunnel_hub_config().map(|c| public_route_url(&c.hub_url, route));
                println!("{}", serde_json::to_string(&json!({ "url": url }))?);
            }
            TunnelSubCommand::Run {
                route,
                target: local_target,
                hub_url,
                token: cli_token,
                node_name,
                device_id,
                target_basic_auth,
                once,
            } => {
                let disk_cfg = load_tunnel_hub_config();
                let resolved_hub = hub_url
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(|s| s.trim_end_matches('/').to_string())
                    .or_else(|| disk_cfg.as_ref().map(|c| c.hub_url.clone()));
                let resolved_token = cli_token
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToString::to_string)
                    .or_else(|| disk_cfg.as_ref().map(|c| c.token.clone()));

                let (Some(hub_base), Some(tok)) = (resolved_hub, resolved_token) else {
                    eprintln!(
                        "remote access tunnel idle: configure ~/.hacos/collab/config.json or HACOS_TUNNEL_HUB_URL / HACOS_TUNNEL_TOKEN"
                    );
                    return Ok(());
                };

                let (shutdown_tx, shutdown_rx) = watch::channel(false);
                tokio::spawn(async move {
                    #[cfg(unix)]
                    {
                        if let Ok(mut sigterm) = tokio::signal::unix::signal(
                            tokio::signal::unix::SignalKind::terminate(),
                        ) {
                            tokio::select! {
                                _ = tokio::signal::ctrl_c() => {}
                                _ = sigterm.recv() => {}
                            }
                        } else {
                            let _ = tokio::signal::ctrl_c().await;
                        }
                    }
                    #[cfg(not(unix))]
                    {
                        let _ = tokio::signal::ctrl_c().await;
                    }
                    let _ = shutdown_tx.send(true);
                });

                let im_bridge: Arc<dyn collab_client::ImDispatchHandler> = Arc::new(
                    LocalTargetImBridge::with_http_target(
                        local_target,
                        target_basic_auth.as_deref(),
                    ),
                );
                let on_url: collab_client::UrlChangeCallback = Arc::new(|url_opt| {
                    let line = serde_json::to_string(&json!({ "type": "url", "url": url_opt }))
                        .unwrap_or_else(|_| "{\"type\":\"url\",\"url\":null}".to_string());
                    let mut out = std::io::stdout().lock();
                    let _ = writeln!(out, "{line}");
                    let _ = out.flush();
                });

                if *once {
                    connect_direct(
                        TunnelConnectOptions {
                            hub_url: hub_base,
                            token: tok,
                            route: route.clone(),
                            target: local_target.clone(),
                            node_name: node_name.clone(),
                            device_id: device_id.clone(),
                            capabilities: vec![
                                "harness".to_string(),
                                "push".to_string(),
                                "im_bridge".to_string(),
                            ],
                            on_url: Some(on_url),
                            im_handler: Some(im_bridge),
                        },
                        shutdown_rx,
                    )
                    .await?;
                } else {
                    run_tunnel_with_reconnect(
                        || TunnelConnectOptions {
                            hub_url: hub_base.clone(),
                            token: tok.clone(),
                            route: route.clone(),
                            target: local_target.clone(),
                            node_name: node_name.clone(),
                            device_id: device_id.clone(),
                            capabilities: vec![
                                "harness".to_string(),
                                "push".to_string(),
                                "im_bridge".to_string(),
                            ],
                            on_url: Some(Arc::clone(&on_url)),
                            im_handler: Some(Arc::clone(&im_bridge)),
                        },
                        shutdown_rx,
                    )
                    .await;
                }
            }
        },
    }
    Ok(())
}
