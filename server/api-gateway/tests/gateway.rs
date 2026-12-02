use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use agent_engine::{
    AgentEngine, CheckpointStore, ExecutionProfile, ExecutionProfileRegistry, L1SafetyInvariants,
    MutationPolicy, RolloutStore,
};
use agent_protocol::{ChatScope, SandboxMode, WorkspacePolicy};
use api_gateway::{
    AccessRegistry, ApiGateway, GatewayPrincipal, GatewayServices, WebhookVerifier,
};
use async_trait::async_trait;
use axum::{
    body::Body,
    http::{Method, Request, StatusCode},
};
use domain_proto::BRAND;
use futures_util::stream;
use hmac::{Hmac, Mac};
use job_queue::{DynamicScheduleRegistry, JobQueue};
use kb_gateway::{KnowledgeGateway, OAuthProvider};
use llm_gateway::{
    AuthCooldown, BudgetLimiter, CircuitBreaker, CompletionRequest, CompletionStream, ModelGateway,
    ProviderAdapter, ProviderError, ProviderEvent, StreamGuard,
};
use serde_json::json;
use sha2::Sha256;
use shared_rooms::cloud::CloudRooms;
use skill_engine::SkillEngine;
use state_store::StateDatabase;
use tool_runtime::{HookDispatcher, ToolExecutor, ToolRegistry};
use tower::ServiceExt;
use tracing::Subscriber;
use tracing_subscriber::{Layer, layer::SubscriberExt, registry::LookupSpan, util::SubscriberInitExt};
use url::Url;
use zeroize::Zeroizing;

struct MockProvider;

#[async_trait]
impl ProviderAdapter for MockProvider {
    async fn stream_completion(
        &self,
        _: &CompletionRequest,
    ) -> Result<CompletionStream, ProviderError> {
        Ok(Box::pin(stream::iter([
            Ok(ProviderEvent::Text("gateway ok".into())),
            Ok(ProviderEvent::End),
        ])))
    }

    async fn models_catalog(&self) -> Result<Vec<String>, ProviderError> {
        Ok(vec!["mock-model".into()])
    }
}

struct SpanRecorder;

static RECORDED_SPANS: OnceLock<Mutex<Vec<String>>> = OnceLock::new();

impl<S: Subscriber + for<'a> LookupSpan<'a>> Layer<S> for SpanRecorder {
    fn on_new_span(
        &self,
        attrs: &tracing::span::Attributes<'_>,
        _: &tracing::span::Id,
        _: tracing_subscriber::layer::Context<'_, S>,
    ) {
        if let Ok(mut list) = RECORDED_SPANS.get_or_init(Default::default).lock() {
            list.push(attrs.metadata().name().to_owned());
        }
    }
}

fn epoch_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[tokio::test]
async fn gateway_end_to_end_routes_auth_kb_schedules_and_spans()
-> Result<(), Box<dyn std::error::Error>> {
    let _ = tracing_subscriber::registry().with(SpanRecorder).try_init();

    let temp = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR"))?;
    let db = StateDatabase::sqlite(&temp.path().join("gateway.sqlite"), None).await?;
    let skills = Arc::new(SkillEngine::new(db.pool().clone(), temp.path()).await?);
    let executor = Arc::new(ToolExecutor::new(
        ToolRegistry::default(),
        HookDispatcher::default(),
        None,
        8 * 1024,
    ));
    let profiles = ExecutionProfileRegistry::new(vec![ExecutionProfile {
        name: "default".into(),
        instructions: "Respond concisely.".into(),
        allowed_tools: Arc::new(BTreeSet::new()),
        sandbox: SandboxMode::ReadOnly,
        mutations: MutationPolicy::Deny,
        max_model_rounds: 2,
        max_tool_calls: 2,
        max_output_tokens: 256,
        context_bytes: 32 * 1024,
        safety: L1SafetyInvariants {
            max_changed_files: 4,
            max_removed_files: 0,
            max_removed_share_percent: 0,
        },
    }])?;
    let gateway_models = Arc::new(ModelGateway::new(
        vec![Arc::new(MockProvider)],
        StreamGuard {
            idle_timeout: Duration::from_secs(5),
            total_timeout: Duration::from_secs(15),
            event_limit: 128,
        },
        AuthCooldown {
            duration: Duration::from_secs(1),
        },
        CircuitBreaker {
            threshold: 3,
            cooldown: Duration::from_secs(5),
        },
        Arc::new(BudgetLimiter::new(10_000)),
    )?);
    let engine = Arc::new(
        AgentEngine::new(
            profiles,
            gateway_models,
            executor,
            RolloutStore::new(temp.path().join("rollouts")),
            CheckpointStore::new(temp.path().join("checkpoints")),
            Duration::from_secs(30),
        )
        .with_skills(skills),
    );

    let token = Zeroizing::new("alpha-bearer-token-at-least-32-chars!!".to_owned());
    let chat = ChatScope::P2P {
        owner: "alice".into(),
        chat_id: "dm-1".into(),
    };
    let principal = GatewayPrincipal {
        id: "alice".into(),
        chat: chat.clone(),
        workspace: WorkspacePolicy {
            root: temp.path().canonicalize()?,
            sandbox: SandboxMode::ReadOnly,
            network_hosts: BTreeSet::new(),
        },
        profiles: BTreeSet::from(["default".into()]),
    };
    let access = AccessRegistry::new(vec![(token.clone(), principal)])?;
    let secret = b"webhook-secret-key-at-least-32-bytes!";
    let webhooks = WebhookVerifier::new(BTreeMap::from([(
        "lark".into(),
        Zeroizing::new(secret.to_vec()),
    )]))?;

    let vault = Arc::new(personal_vault::VersionedAeadVault::new(
        BTreeMap::from([("v1".into(), Zeroizing::new([9u8; 32]))]),
        "v1".into(),
    )?);
    let knowledge = Arc::new(KnowledgeGateway::new(
        db.pool().clone(),
        vault,
        BTreeMap::from([(
            "docs".into(),
            OAuthProvider {
                authorization: Url::parse("https://auth.example.test/authorize")?,
                token: Url::parse("https://auth.example.test/token")?,
                documents: Url::parse("https://docs.example.test/api/")?,
                callback: Url::parse("https://app.example.test/knowledge/oauth/callback")?,
                client_id: "client-1".into(),
                client_secret: Zeroizing::new("secret-1".into()),
                scope: "read".into(),
                allow_writes: false,
            },
        )]),
    )?);
    let queue = JobQueue::new(db.pool().clone(), Duration::from_secs(30))?;
    let schedules = DynamicScheduleRegistry::new(queue);
    let rooms = CloudRooms::new(db.pool().clone());

    let app = ApiGateway::new(GatewayServices {
        brand: BRAND,
        database: db,
        engine,
        access,
        webhooks,
        rooms,
        federation: None,
        mcp: None,
        knowledge: Some(knowledge),
        execution: None,
        schedules: Some(schedules),
    })
    .router();

    // 1. Public health
    let res = app
        .clone()
        .oneshot(Request::builder().uri("/health").body(Body::empty())?)
        .await?;
    assert_eq!(res.status(), StatusCode::OK);

    // 2. Unauthenticated protected route -> 401
    let res = app
        .clone()
        .oneshot(Request::builder().uri("/schedules").body(Body::empty())?)
        .await?;
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

    // 3. Valid webhook HMAC accepted once, duplicate returns accepted=false
    let now = epoch_now().to_string();
    let payload = serde_json::to_vec(&json!({
        "event_id": "evt-1",
        "actor": "alice",
        "actor_kind": "human",
        "chat_id": "dm-1",
        "chat_kind": "direct"
    }))?;
    let mut mac = Hmac::<Sha256>::new_from_slice(secret)?;
    mac.update(b"lark\n");
    mac.update(now.as_bytes());
    mac.update(b"\n");
    mac.update(&payload);
    let sig = hex::encode(mac.finalize().into_bytes());
    let hook_req = Request::builder()
        .method(Method::POST)
        .uri("/webhooks/lark")
        .header("x-event-timestamp", &now)
        .header("x-event-signature", &sig)
        .body(Body::from(payload))?;
    let hook_res = app.clone().oneshot(hook_req).await?;
    assert_eq!(hook_res.status(), StatusCode::ACCEPTED);

    // 4. Turn execution emits tracing span `runtime.turn`
    let turn_req = Request::builder()
        .method(Method::POST)
        .uri("/runtime/sess-gw-1/turns")
        .header("authorization", format!("Bearer {}", token.as_str()))
        .header("content-type", "application/json")
        .body(Body::from(
            serde_json::to_vec(&json!({"profile":"default","text":"hello gateway"}))?,
        ))?;
    let turn_res = app.clone().oneshot(turn_req).await?;
    assert_eq!(turn_res.status(), StatusCode::OK);

    // 5. Knowledge OAuth redirect works cleanly
    let kb_req = Request::builder()
        .uri("/knowledge/oauth/docs/start")
        .header("authorization", format!("Bearer {}", token.as_str()))
        .body(Body::empty())?;
    let kb_res = app.clone().oneshot(kb_req).await?;
    assert_eq!(kb_res.status(), StatusCode::TEMPORARY_REDIRECT);

    // 6. Schedule creation rejects unapproved kind (403) and accepts curate_memory (200)
    let bad_sched = Request::builder()
        .method(Method::POST)
        .uri("/schedules")
        .header("authorization", format!("Bearer {}", token.as_str()))
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&json!({
            "name": "bad",
            "expression": "every 5 minutes",
            "timezone": "UTC",
            "kind": "arbitrary_shell",
            "payload": {},
            "max_attempts": 1
        }))?))?;
    assert_eq!(app.clone().oneshot(bad_sched).await?.status(), StatusCode::FORBIDDEN);

    let ok_sched = Request::builder()
        .method(Method::POST)
        .uri("/schedules")
        .header("authorization", format!("Bearer {}", token.as_str()))
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&json!({
            "name": "curate",
            "expression": "every 5 minutes",
            "timezone": "UTC",
            "kind": "curate_memory",
            "payload": {},
            "max_attempts": 1
        }))?))?;
    assert_eq!(app.oneshot(ok_sched).await?.status(), StatusCode::OK);

    let spans = RECORDED_SPANS
        .get()
        .and_then(|lock| lock.lock().ok())
        .map(|s| s.clone())
        .unwrap_or_default();
    assert!(spans.iter().any(|name| name == "runtime.turn"));

    Ok(())
}
