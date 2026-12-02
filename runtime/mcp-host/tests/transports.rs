use std::{collections::BTreeSet, sync::Arc, time::Duration};

use agent_protocol::{ChatScope, SandboxMode, SessionId, WorkspacePolicy};
use async_trait::async_trait;
use llm_gateway::ToolDefinition;
use mcp_host::{McpClientManager, McpError, McpLimits, McpServerRouter};
use rmcp::{
    ServiceExt,
    transport::{async_rw::AsyncRwTransport, streamable_http_server::StreamableHttpServerConfig},
};
use serde_json::{Value, json};
use tool_runtime::{
    HookDispatcher, RuntimeTool, ToolAccess, ToolContext, ToolError, ToolExecutor, ToolOutcome,
    ToolRegistry,
};

struct Fixture;

#[async_trait]
impl RuntimeTool for Fixture {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "fixture".into(),
            description: "Return a controlled response.".into(),
            input_schema: json!({"type":"object","properties":{"mode":{"type":"string"}}}),
        }
    }

    fn access(&self) -> ToolAccess {
        ToolAccess::ReadOnly
    }

    async fn invoke(&self, _context: &ToolContext, args: Value) -> Result<ToolOutcome, ToolError> {
        let value = match args["mode"].as_str() {
            Some("large") => json!({"text":"x".repeat(4096)}),
            Some("wire") => json!({"text":"x".repeat(32 * 1024)}),
            Some("slow") => {
                tokio::time::sleep(Duration::from_secs(3)).await;
                json!({"text":"slow"})
            }
            _ => json!({"text":"ok"}),
        };
        Ok(ToolOutcome::value(value))
    }
}

fn server() -> Result<McpServerRouter, Box<dyn std::error::Error>> {
    let mut registry = ToolRegistry::default();
    registry.register(Arc::new(Fixture))?;
    let tools = Arc::new(ToolExecutor::new(
        registry,
        HookDispatcher::default(),
        None,
        128 * 1024,
    ));
    let context = ToolContext {
        session: SessionId("fixture".into()),
        chat: ChatScope::PublicGroup {
            chat_id: "room".into(),
        },
        workspace: WorkspacePolicy {
            root: std::env::current_dir()?,
            sandbox: SandboxMode::ReadOnly,
            network_hosts: BTreeSet::new(),
        },
        allowed_tools: Arc::new(BTreeSet::from(["fixture".into()])),
    };
    Ok(McpServerRouter::new(
        tools,
        context,
        McpLimits {
            timeout: Duration::from_secs(4),
            result_bytes: 128 * 1024,
            wire_bytes: 256 * 1024,
        },
    ))
}

#[tokio::test]
#[ignore = "launched by the stdio integration test"]
async fn stdio_fixture_subprocess() -> Result<(), Box<dyn std::error::Error>> {
    let transport = AsyncRwTransport::new_server(tokio::io::stdin(), tokio::io::stdout());
    let service = server()?.serve(transport).await?;
    service.waiting().await?;
    Ok(())
}

fn client() -> Result<McpClientManager, McpError> {
    McpClientManager::new(McpLimits {
        timeout: Duration::from_millis(800),
        result_bytes: 1024,
        wire_bytes: 16 * 1024,
    })
}

#[tokio::test]
async fn stdio_discovers_tools_and_stops_after_a_bounded_response_or_timeout()
-> Result<(), Box<dyn std::error::Error>> {
    let manager = client()?;
    let executable = std::env::current_exe()?;
    let working = std::env::current_dir()?;
    let args = [
        "--ignored".into(),
        "--exact".into(),
        "stdio_fixture_subprocess".into(),
        "--nocapture".into(),
    ];
    manager
        .connect_stdio("fixture", &executable, &args, &working)
        .await?;
    assert_eq!(manager.list("fixture").await?[0].name, "fixture");
    assert_eq!(
        manager.call("fixture", "fixture", json!({})).await?,
        json!({"text":"ok"})
    );
    assert!(matches!(
        manager
            .call("fixture", "fixture", json!({"mode":"large"}))
            .await,
        Err(McpError::OutputLimit)
    ));
    assert!(matches!(
        manager
            .call("fixture", "fixture", json!({"mode":"wire"}))
            .await,
        Err(McpError::OutputLimit)
    ));
    assert!(matches!(
        manager.list("fixture").await,
        Err(McpError::Denied)
    ));
    manager
        .connect_stdio("fixture", &executable, &args, &working)
        .await?;
    assert!(matches!(
        manager
            .call("fixture", "fixture", json!({"mode":"slow"}))
            .await,
        Err(McpError::Deadline)
    ));
    assert!(matches!(
        manager.list("fixture").await,
        Err(McpError::Denied)
    ));
    Ok(())
}

#[tokio::test]
async fn streamable_http_discovers_tools_and_bounds_results()
-> Result<(), Box<dyn std::error::Error>> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}/mcp", listener.local_addr()?).parse()?;
    let mut config = StreamableHttpServerConfig::default();
    config.stateful_mode = false;
    config.json_response = false;
    let router = server()?.http_router(config);
    let daemon = tokio::spawn(async move { axum::serve(listener, router).await });
    let manager = client()?;
    manager.connect_http("fixture", &url, None).await?;
    assert_eq!(manager.list("fixture").await?[0].name, "fixture");
    assert_eq!(
        manager.call("fixture", "fixture", json!({})).await?,
        json!({"text":"ok"})
    );
    assert!(matches!(
        manager
            .call("fixture", "fixture", json!({"mode":"large"}))
            .await,
        Err(McpError::OutputLimit)
    ));
    manager.disconnect("fixture").await;
    daemon.abort();
    let _ = daemon.await;
    Ok(())
}
