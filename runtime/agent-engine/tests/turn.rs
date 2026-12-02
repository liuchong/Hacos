use std::{
    collections::BTreeSet,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use agent_engine::{
    AgentEngine, CheckpointStore, ExecutionProfile, ExecutionProfileRegistry, L1SafetyInvariants,
    MutationPolicy, RequestContext, RolloutStore,
};
use agent_protocol::{
    ChatScope, ItemKind, SandboxMode, SessionId, TurnEvent, TurnId, WorkspacePolicy,
};
use axum::{Json, Router, extract::State, response::IntoResponse, routing::post};
use llm_gateway::{
    AuthCooldown, BudgetLimiter, CircuitBreaker, Endpoint, HttpProvider, ModelGateway, StreamGuard,
    ToolDefinition, WireFormat,
};
use mcp_host::{McpClientManager, McpLimits, McpServerRouter};
use memory_store::MemoryStore;
use serde_json::{Value, json};
use skill_engine::SkillEngine;
use tokio::net::TcpListener;
use tool_runtime::{
    ApplyPatchTool, HookDispatcher, PluginManifest, RuntimeTool, ToolAccess, ToolContext,
    ToolError, ToolExecutor, ToolOutcome, ToolRegistry,
};
use uuid::Uuid;

struct ReadNote;

#[async_trait::async_trait]
impl RuntimeTool for ReadNote {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "read".into(),
            description: "Read a local fixture note.".into(),
            input_schema: json!({"type":"object","additionalProperties":false}),
        }
    }

    fn access(&self) -> ToolAccess {
        ToolAccess::ReadOnly
    }

    async fn invoke(&self, _: &ToolContext, _: Value) -> Result<ToolOutcome, ToolError> {
        Ok(ToolOutcome::value(json!({"note":"mcp acknowledged"})))
    }
}

async fn responder(
    State(calls): State<Arc<AtomicUsize>>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let round = calls.fetch_add(1, Ordering::SeqCst);
    let frames = if round == 0 {
        assert!(
            body["input"][0]["content"]
                .as_str()
                .is_some_and(|context| context.contains("Use short sections."))
        );

        let patch = "*** Begin Patch\n*** Update File: greeting.txt\n@@\n-hello\n+hello from the turn\n*** End Patch";
        vec![
            json!({"type":"response.output_item.added","item":{"type":"function_call","id":"item","call_id":"call-1","name":"apply_patch"}}),
            json!({"type":"response.function_call_arguments.delta","item_id":"item","delta":json!({"patch":patch}).to_string()}),
            json!({"type":"response.output_item.done","item":{"type":"function_call","id":"item","call_id":"call-1","name":"apply_patch"}}),
            json!({"type":"response.output_item.done","item":{"type":"function_call","id":"remote","call_id":"call-2","name":"note_read","arguments":"{}"}}),
        ]
    } else {
        let result = body["input"].as_array().is_some_and(|input| {
            ["greeting.txt", "mcp acknowledged"]
                .into_iter()
                .all(|expected| {
                    input.iter().any(|item| {
                        item["type"] == "function_call_output"
                            && item["output"]
                                .as_str()
                                .is_some_and(|output| output.contains(expected))
                    })
                })
        });
        let result = if result {
            "patched"
        } else {
            "missing tool result"
        };
        vec![json!({"type":"response.output_text.delta","delta":result})]
    };
    let body = frames.into_iter().chain([json!({"type":"response.completed","response":{"usage":{"input_tokens":1,"output_tokens":2}}})])
        .map(|frame| format!("data: {frame}\n\n")).collect::<String>();
    ([("content-type", "text/event-stream")], body)
}

#[tokio::test]
async fn tool_round_trip_produces_durable_diff_and_compaction()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR"))?;
    let workspace = fixture.path().join("workspace");
    std::fs::create_dir(&workspace)?;
    let init = std::process::Command::new("git")
        .args(["init", "--quiet", "--template=", "--initial-branch=main"])
        .current_dir(&workspace)
        .status()?;
    assert!(init.success());
    std::fs::write(workspace.join("greeting.txt"), "hello\n")?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?).parse()?;
    let calls = Arc::new(AtomicUsize::new(0));
    let service = Router::new()
        .route("/", post(responder))
        .with_state(Arc::clone(&calls));
    let server = tokio::spawn(async move { axum::serve(listener, service).await });
    let gateway = Arc::new(ModelGateway::new(
        vec![Arc::new(HttpProvider::new(
            Endpoint {
                completion_url: url,
                model: "fixture".into(),
                catalog_url: None,
                embedding_url: None,
                format: WireFormat::Responses,
            },
            None,
        )?)],
        StreamGuard {
            idle_timeout: Duration::from_secs(3),
            total_timeout: Duration::from_secs(10),
            event_limit: 64,
        },
        AuthCooldown {
            duration: Duration::from_secs(3),
        },
        CircuitBreaker {
            threshold: 1,
            cooldown: Duration::from_secs(3),
        },
        Arc::new(BudgetLimiter::new(4096)),
    )?);
    let mut registry = ToolRegistry::default();
    registry.register(Arc::new(ApplyPatchTool))?;

    let mut remote_tools = ToolRegistry::default();
    remote_tools.register(Arc::new(ReadNote))?;
    let remote_context = ToolContext {
        session: SessionId("tool-fixture".into()),
        chat: ChatScope::PublicGroup {
            chat_id: "fixture".into(),
        },
        workspace: WorkspacePolicy {
            root: workspace.clone(),
            sandbox: SandboxMode::ReadOnly,
            network_hosts: BTreeSet::new(),
        },
        allowed_tools: Arc::new(BTreeSet::from(["read".into()])),
    };
    let limits = McpLimits {
        timeout: Duration::from_secs(3),
        result_bytes: 1024,
        wire_bytes: 16 * 1024,
    };
    let route = McpServerRouter::new(
        Arc::new(ToolExecutor::new(
            remote_tools,
            HookDispatcher::default(),
            None,
            1024,
        )),
        remote_context,
        limits,
    );
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = format!("http://{}/mcp", listener.local_addr()?).parse()?;
    let hosted =
        tokio::spawn(
            async move { axum::serve(listener, route.http_router(Default::default())).await },
        );
    let manager = Arc::new(McpClientManager::new(limits)?);
    manager.connect_http("fixture", &address, None).await?;
    manager
        .register_plugin(
            &mut registry,
            &PluginManifest {
                name: "note".into(),
                remote: "fixture".into(),
                tools: BTreeSet::from(["read".into()]),
            },
            &BTreeSet::from(["read".into()]),
        )
        .await?;
    let profiles = ExecutionProfileRegistry::new(vec![ExecutionProfile {
        name: "edit".into(),
        instructions: "Edit the requested fixture.".into(),
        allowed_tools: Arc::new(BTreeSet::from(["apply_patch".into(), "note_read".into()])),
        sandbox: SandboxMode::WorkspaceWrite,
        mutations: MutationPolicy::AllowCurated,
        max_model_rounds: 4,
        max_tool_calls: 4,
        max_output_tokens: 100,
        context_bytes: 1024,
        safety: L1SafetyInvariants {
            max_changed_files: 3,
            max_removed_files: 0,
            max_removed_share_percent: 0,
        },
    }])?;
    let static_skills = fixture.path().join("skills");
    std::fs::create_dir_all(static_skills.join("format-notes"))?;
    std::fs::write(
        static_skills.join("format-notes").join("SKILL.md"),
        "---\nname: format-notes\ndescription: Format notes\n---\nUse short sections.\n",
    )?;
    let memory = MemoryStore::sqlite(&fixture.path().join("services.sqlite"), None).await?;
    let skills = Arc::new(SkillEngine::new(memory.pool().clone(), &static_skills).await?);
    let engine = AgentEngine::new(
        profiles,
        gateway,
        Arc::new(ToolExecutor::new(
            registry,
            HookDispatcher::default(),
            None,
            1024,
        )),
        RolloutStore::new(fixture.path().join("log")),
        CheckpointStore::new(fixture.path().join("checkpoint")),
        Duration::from_secs(2),
    )
    .with_skills(skills);
    let id = SessionId("patch-fixture".into());
    let policy = WorkspacePolicy {
        root: workspace.clone(),
        sandbox: SandboxMode::ReadOnly,
        network_hosts: BTreeSet::new(),
    };
    let scope = ChatScope::P2P {
        owner: "fixture-user".into(),
        chat_id: "private".into(),
    };
    let session = engine
        .open_session(id.clone(), "edit", policy.clone(), scope.clone())
        .await?;
    let first = TurnId(Uuid::new_v4());
    engine
        .run_turn(
            &session,
            first,
            format!(
                "{}\nUse $format-notes and change the greeting.",
                "setup ".repeat(240)
            ),
            RequestContext::default(),
        )
        .await?;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        std::fs::read_to_string(workspace.join("greeting.txt"))?,
        "hello from the turn\n"
    );
    let initial = engine.replay(&session, 0).await?;
    assert!(initial.iter().any(
        |entry| matches!(&entry.event, TurnEvent::WorkspaceChanged { diff } if
        diff.contains("--- a/greeting.txt") && diff.contains("+hello from the turn"))
    ));
    assert!(
        initial
            .iter()
            .any(|entry| matches!(&entry.event, TurnEvent::Delta { text } if text == "patched"))
    );
    drop(session);
    let session = engine.open_session(id, "edit", policy, scope).await?;
    engine
        .run_turn(
            &session,
            TurnId(Uuid::new_v4()),
            "Summarize".into(),
            RequestContext::default(),
        )
        .await?;
    let replay = engine.replay(&session, 0).await?;
    assert!(replay.iter().any(|entry| matches!(&entry.event, TurnEvent::ItemAdded { item: ItemKind::ToolResult(result) } if !result.failed)));
    assert!(
        replay
            .iter()
            .any(|entry| matches!(&entry.event, TurnEvent::ContextCompacted { summary, .. } if summary.contains("greeting.txt")))
    );
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    manager.disconnect("fixture").await;
    hosted.abort();
    let _ = hosted.await;
    server.abort();
    let _ = server.await;
    Ok(())
}
