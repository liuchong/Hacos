use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex, atomic::{AtomicUsize, Ordering}},
    time::Duration,
};

use agent_engine::{
    AgentEngine, CheckpointStore, ExecutionProfile, ExecutionProfileRegistry, L1SafetyInvariants,
    MutationPolicy, RequestContext, RolloutStore, SessionRepair,
};
use agent_protocol::{
    ChatScope, ItemKind, SandboxMode, SessionId, Submission, SubmissionOp, ToolCall,
    TurnEvent, TurnEventRecord, TurnId, WorkspacePolicy,
};
use async_trait::async_trait;
use axum::{Json, Router, body::Body, http::{Method, Request, StatusCode, Uri}, routing::post};
use channel_lark::{
    CardTarget, LarkApiClient, LarkCardClient, LarkDeliverySink, LarkRegionOrigins,
    OAuthTokenStore, StoredLarkCredentials, StreamingCardController,
};
use hacos_server::delivery::ChannelDeliveryRouter;
use domain_proto::im::ImIdentityKind;
use ed25519_dalek::SigningKey;
use federation_hub::{
    DecisionAggregator, KEY_ID, NONCE, PEER_ID, PeerIdentity, PeerKeyring,
    PeerRouter, SIGNATURE, SigningIdentity, TIMESTAMP,
};
use futures_util::stream;
use job_queue::{
    AutoTriage, DeliveryHandler, DynamicScheduleRegistry, Incident, JobQueue, ScheduleRequest,
};
use llm_gateway::{
    AuthCooldown, BudgetLimiter, CircuitBreaker, CompletionRequest, CompletionStream,
    ModelGateway, ProviderAdapter, ProviderError, ProviderEvent, StreamGuard,
};
use memory_store::{DreamCurator, Observation, ObservationIngest, SemanticConsolidator};
use serde_json::{Value, json};
use state_store::StateDatabase;
use tokio::net::TcpListener;
use tool_runtime::{GixGitTool, HookDispatcher, ToolExecutor, ToolRegistry};
use tower::ServiceExt;
use uuid::Uuid;

fn epoch_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

#[tokio::test]
async fn test_three_tier_memory_dream_and_federation_p2p_isolation()
-> Result<(), Box<dyn std::error::Error>> {
    let temp = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR"))?;
    let db = StateDatabase::sqlite(&temp.path().join("vault_resilience.sqlite"), None).await?;
    let memory = db.memory().clone();

    let p2p_scope = ChatScope::P2P {
        owner: "alice".into(),
        chat_id: "dm-alice".into(),
    };
    let public_scope = ChatScope::PublicGroup {
        chat_id: "pub-general".into(),
    };

    // 1. Ingest private P2P and public group observations.
    ObservationIngest(&memory)
        .record(
            &p2p_scope,
            Observation {
                key: "private_api_secret_note".into(),
                body: "Alice keeps private staging credentials in vault row 9".into(),
                embedding: vec![1.0, 0.0, 0.0, 0.0],
                observed_at: 100,
            },
        )
        .await?;
    ObservationIngest(&memory)
        .record(
            &public_scope,
            Observation {
                key: "release_cadence".into(),
                body: "Team cuts releases on Tuesdays".into(),
                embedding: vec![0.0, 1.0, 0.0, 0.0],
                observed_at: 100,
            },
        )
        .await?;

    // 2. Run Consolidator -> DreamCurator for both scopes.
    assert!(SemanticConsolidator(&memory).consolidate(&p2p_scope).await? >= 1);
    assert!(SemanticConsolidator(&memory).consolidate(&public_scope).await? >= 1);
    let p2p_insights = DreamCurator(&memory).curate(&p2p_scope, 200).await?;
    let pub_insights = DreamCurator(&memory).curate(&public_scope, 200).await?;
    assert_eq!(p2p_insights.len(), 1);
    assert_eq!(pub_insights.len(), 1);

    // 3. Render <knowledge_manifest> & verify get_insight per scope.
    let pub_manifest = DreamCurator(&memory).render_manifest(&public_scope).await?;
    assert!(pub_manifest.contains("<knowledge_manifest>"));
    assert!(pub_manifest.contains("release_cadence"));
    assert!(!pub_manifest.contains("private_api_secret_note"));
    assert!(
        DreamCurator(&memory)
            .get_insight(&public_scope, &p2p_insights[0].id)
            .await?
            .is_none()
    );
    assert!(
        DreamCurator(&memory)
            .get_insight(&p2p_scope, &p2p_insights[0].id)
            .await?
            .is_some()
    );

    // 4. Federation peer router denies access to P2P chat scopes and exposes only authorized public chats.
    let key = SigningKey::from_bytes(&[33u8; 32]);
    let mut ring = PeerKeyring::default();
    let pem = ring_spki_pem(&key);
    ring.insert_pem(
        PeerIdentity {
            id: "peer-1".into(),
            public_chats: BTreeSet::from(["pub-general".into()]),
            can_vote: true,
        },
        "k1".into(),
        &pem,
    )?;
    let ring = Arc::new(ring);
    let decisions = Arc::new(DecisionAggregator::new(db.pool().clone(), Arc::clone(&ring), 1).await?);
    let fed_router = PeerRouter::new(ring, decisions).router();

    let now_u64 = epoch_now() as u64;
    let payload = json!({
        "proposal_id": "prop-resilience",
        "public_chat": "dm-alice",
        "subject": "Exfiltrate private insight",
        "verdict": "approve",
        "rationale": "none"
    });
    let bytes = serde_json::to_vec(&payload)?;
    let req = signed_fed_request(
        &key,
        "peer-1",
        "k1",
        Method::POST,
        "/federation/v1/work/proposals",
        now_u64,
        &bytes,
    )?;
    let resp = fed_router.oneshot(req).await?;
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    let fed_scope = ChatScope::FederatedPublic {
        chat_id: "pub-general".into(),
    };
    let fed_manifest = DreamCurator(&memory).render_manifest(&fed_scope).await?;
    assert!(!fed_manifest.contains("private_api_secret_note"));
    Ok(())
}

struct InteractiveLlm {
    calls: AtomicUsize,
}

#[async_trait]
impl ProviderAdapter for InteractiveLlm {
    async fn stream_completion(
        &self,
        request: &CompletionRequest,
    ) -> Result<CompletionStream, ProviderError> {
        let round = self.calls.fetch_add(1, Ordering::SeqCst);
        let has_steer = request
            .history
            .iter()
            .any(|item| matches!(item, ItemKind::UserMessage(text) if text.contains("focus B")));
        if has_steer {
            return Ok(Box::pin(stream::iter([
                Ok(ProviderEvent::Text("steered to B".into())),
                Ok(ProviderEvent::End),
            ])));
        }
        if round == 0 {
            return Ok(Box::pin(stream::iter([
                Ok(ProviderEvent::Tool(ToolCall {
                    call_id: "c1".into(),
                    name: "git_head".into(),
                    arguments: json!({}),
                })),
                Ok(ProviderEvent::End),
            ])));
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
        Ok(Box::pin(stream::iter([
            Ok(ProviderEvent::Tool(ToolCall {
                call_id: format!("loop-{round}"),
                name: "git_head".into(),
                arguments: json!({}),
            })),
            Ok(ProviderEvent::End),
        ])))
    }

    async fn models_catalog(&self) -> Result<Vec<String>, ProviderError> {
        Ok(vec!["interactive".into()])
    }
}

#[tokio::test]
async fn test_proactive_cron_steer_loopguard_repair_cards_safety_and_autotriage()
-> Result<(), Box<dyn std::error::Error>> {
    let temp = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR"))?;
    let db = StateDatabase::sqlite(&temp.path().join("im_resilience.sqlite"), None).await?;
    let queue = JobQueue::new(db.pool().clone(), Duration::from_secs(30))?;

    // 1. Mock Lark server capturing proactive Cron push and streaming card updates.
    let card_hits = Arc::new(Mutex::new(Vec::<String>::new()));
    let delivered_msgs = Arc::new(Mutex::new(Vec::<Value>::new()));
    let lark_app = Router::new()
        .route(
            "/open-apis/auth/v3/tenant_access_token/internal",
            post(|| async {
                Json(json!({ "code": 0, "tenant_access_token": "tok-resilience", "expire": 7200 }))
            }),
        )
        .route(
            "/open-apis/cardkit/v1/cards",
            post(|| async { Json(json!({ "code": 0, "data": { "card_id": "card-resilience" } })) }),
        )
        .route(
            "/open-apis/cardkit/v1/cards/{id}/elements/{elem}/content",
            axum::routing::put({
                let hits = Arc::clone(&card_hits);
                move |Json(b): Json<Value>| async move {
                    hits.lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .push(b["content"].as_str().unwrap_or("").to_string());
                    Json(json!({ "code": 0 }))
                }
            }),
        )
        .route(
            "/open-apis/cardkit/v1/cards/{id}/settings",
            axum::routing::patch(|| async { Json(json!({ "code": 0 })) }),
        )
        .route(
            "/open-apis/im/v1/messages",
            post({
                let msgs = Arc::clone(&delivered_msgs);
                move |Json(b): Json<Value>| async move {
                    msgs.lock().unwrap_or_else(|e| e.into_inner()).push(b);
                    Json(json!({ "code": 0, "data": { "message_id": "om_resilience_1" } }))
                }
            }),
        );

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let lark_origin = format!("http://{}", listener.local_addr()?);
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, lark_app).await;
    });

    let oauth = Arc::new(OAuthTokenStore::new(Some(temp.path().to_path_buf())));
    oauth
        .put_initial(StoredLarkCredentials {
            connection_id: "c1".into(),
            app_id: "cli_1".into(),
            app_secret: "sec_1".into(),
            ..Default::default()
        })
        .await?;
    let lark_client = Arc::new(LarkApiClient::new(
        LarkRegionOrigins {
            api_origin: lark_origin.clone(),
            accounts_origin: lark_origin.clone(),
        },
        oauth,
        None,
    )?);
    let card_client = LarkCardClient::new(lark_origin, lark_client, "c1", ImIdentityKind::Bot)?;

    // Register natural-language Cron via DynamicScheduleRegistry and run via DeliveryHandler(ChannelDeliveryRouter).
    let schedules = DynamicScheduleRegistry::new(queue.clone());
    let chat = ChatScope::P2P {
        owner: "ou_1".into(),
        chat_id: "oc_1".into(),
    };
    let rec = schedules
        .save(
            &chat,
            ScheduleRequest {
                name: "morning-digest".into(),
                expression: "every 1 minute".into(),
                timezone: "UTC".into(),
                kind: "proactive.deliver".into(),
                payload: json!({
                    "channel": "lark",
                    "recipient": "oc_1",
                    "body": { "title": "Cron Digest", "text": "Proactive heartbeat", "prefer_card": true }
                }),
                max_attempts: 2,
            },
            1_000,
        )
        .await?;
    let due = schedules.enqueue_due(rec.next_at + 1).await?;
    assert_eq!(due.len(), 1);

    let router = ChannelDeliveryRouter::new()
        .with_sink("lark", Arc::new(LarkDeliverySink::new(card_client.clone())));
    let handler = DeliveryHandler(Arc::new(router));
    assert!(queue.run_one(&handler).await?);
    assert_eq!(
        delivered_msgs.lock().unwrap_or_else(|e| e.into_inner()).len(),
        1
    );

    // 2. StreamingCardController >=200ms update throttling.
    let mut stream_ctrl = StreamingCardController::new(
        card_client,
        CardTarget::Chat {
            chat_id: "oc_1".into(),
        },
        "Live",
        Duration::from_millis(200),
    );
    stream_ctrl.start("0").await?;
    assert!(!stream_ctrl.push_delta("1").await?);
    tokio::time::sleep(Duration::from_millis(215)).await;
    assert!(stream_ctrl.push_delta("2").await?);
    let receipt = stream_ctrl.finish(None).await?;
    assert!(!receipt.used_fallback_text);

    // 3. AgentEngine LoopGuard + LiveSteerHandle + SessionRepair across restart.
    let repo = temp.path().join("ws");
    std::fs::create_dir_all(&repo)?;
    let git_ok = std::process::Command::new("git")
        .current_dir(&repo)
        .args(["init"])
        .status()?
        .success();
    assert!(git_ok);

    let mut reg = ToolRegistry::default();
    reg.register(Arc::new(GixGitTool))?;
    let exec = Arc::new(ToolExecutor::new(
        reg,
        HookDispatcher::default(),
        None,
        8 * 1024,
    ));

    let profiles = ExecutionProfileRegistry::new(vec![ExecutionProfile {
        name: "resilient".into(),
        instructions: "System prompt".into(),
        allowed_tools: Arc::new(BTreeSet::from(["git_head".into()])),
        sandbox: SandboxMode::ReadOnly,
        mutations: MutationPolicy::Deny,
        max_model_rounds: 6,
        max_tool_calls: 6,
        max_output_tokens: 1024,
        context_bytes: 32 * 1024,
        safety: L1SafetyInvariants {
            max_changed_files: 3,
            max_removed_files: 0,
            max_removed_share_percent: 0,
        },
    }])?;

    let gateway = Arc::new(ModelGateway::new(
        vec![Arc::new(InteractiveLlm {
            calls: AtomicUsize::new(0),
        })],
        StreamGuard {
            idle_timeout: Duration::from_secs(10),
            total_timeout: Duration::from_secs(30),
            event_limit: 128,
        },
        AuthCooldown {
            duration: Duration::from_secs(1),
        },
        CircuitBreaker {
            threshold: 3,
            cooldown: Duration::from_secs(10),
        },
        Arc::new(BudgetLimiter::new(50_000)),
    )?);

    let rollout_dir = temp.path().join("rollouts");
    let ckpt_dir = temp.path().join("checkpoints");
    let engine = Arc::new(AgentEngine::new(
        profiles,
        Arc::clone(&gateway),
        Arc::clone(&exec),
        RolloutStore::new(rollout_dir.clone()),
        CheckpointStore::new(ckpt_dir.clone()),
        Duration::from_secs(5),
    ));

    let ws_policy = WorkspacePolicy {
        root: repo.clone(),
        sandbox: SandboxMode::ReadOnly,
        network_hosts: BTreeSet::new(),
    };
    let sid = SessionId("sess-resilience".into());
    let session = engine
        .open_session(sid.clone(), "resilient", ws_policy.clone(), chat.clone())
        .await?;

    // Run until LoopGuard breaks repeated identical git_head calls.
    let loop_turn = TurnId(Uuid::new_v4());
    let loop_res = engine
        .run_turn(&session, loop_turn, "loop task".into(), RequestContext::default())
        .await;
    assert!(loop_res.is_err());

    // Simulate dangling interrupted tool call on disk and verify SessionRepair closes it on reopen.
    let crash_rollouts = temp.path().join("rollouts-crash");
    let crash_ckpts = temp.path().join("checkpoints-crash");
    let profiles_crash = ExecutionProfileRegistry::new(vec![ExecutionProfile {
        name: "resilient".into(),
        instructions: "System prompt".into(),
        allowed_tools: Arc::new(BTreeSet::from(["git_head".into()])),
        sandbox: SandboxMode::ReadOnly,
        mutations: MutationPolicy::Deny,
        max_model_rounds: 6,
        max_tool_calls: 6,
        max_output_tokens: 1024,
        context_bytes: 32 * 1024,
        safety: L1SafetyInvariants {
            max_changed_files: 3,
            max_removed_files: 0,
            max_removed_share_percent: 0,
        },
    }])?;
    let engine_crash = Arc::new(AgentEngine::new(
        profiles_crash,
        gateway,
        exec,
        RolloutStore::new(crash_rollouts.clone()),
        CheckpointStore::new(crash_ckpts),
        Duration::from_secs(5),
    ));
    let dangling_sid = SessionId("sess-dangling".into());
    let _pre_open = engine_crash
        .open_session(dangling_sid.clone(), "resilient", ws_policy.clone(), chat.clone())
        .await?;
    drop(_pre_open);
    let binding_file = std::fs::read_dir(&crash_rollouts)?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .find(|p| p.extension().is_some_and(|e| e == "binding"))
        .expect("binding file created");
    let rollout_file = binding_file.with_extension("rollout");
    let interrupted_turn = TurnId(Uuid::new_v4());
    let ev1 = TurnEventRecord {
        session_id: dangling_sid.clone(),
        turn_id: interrupted_turn,
        seq: 1,
        at_unix_ms: 10,
        event: TurnEvent::Started {
            profile: "resilient".into(),
        },
    };
    let ev2 = TurnEventRecord {
        session_id: dangling_sid.clone(),
        turn_id: interrupted_turn,
        seq: 2,
        at_unix_ms: 11,
        event: TurnEvent::ItemAdded {
            item: ItemKind::ToolCall(ToolCall {
                call_id: "orphan-call".into(),
                name: "git_head".into(),
                arguments: json!({}),
            }),
        },
    };
    let crash_bytes = format!(
        "{}\n{}\n",
        serde_json::to_string(&ev1)?,
        serde_json::to_string(&ev2)?
    );
    std::fs::write(&rollout_file, crash_bytes)?;
    let repaired_session = engine_crash
        .open_session(dangling_sid.clone(), "resilient", ws_policy, chat)
        .await?;
    let replayed = engine_crash.replay(&repaired_session, 0).await?;
    assert!(replayed.iter().any(|r| matches!(
        &r.event,
        TurnEvent::ItemAdded { item: ItemKind::ToolResult(tr) } if tr.call_id == "orphan-call" && tr.failed
    )));
    assert!(SessionRepair::missing_results(&[ItemKind::ToolCall(ToolCall {
        call_id: "c9".into(),
        name: "git_head".into(),
        arguments: json!({}),
    })]).len() == 1);

    // 4. Steer via SubmissionOp::Steer sets TurnEvent::Steered on active turn.
    let steer_turn = TurnId(Uuid::new_v4());
    let mut rx = repaired_session.subscribe();
    let run_engine = Arc::clone(&engine_crash);
    let run_sess = Arc::clone(&repaired_session);
    let turn_task = tokio::spawn(async move {
        run_engine
            .run_turn(&run_sess, steer_turn, "start focus A".into(), RequestContext::default())
            .await
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    engine_crash
        .submit(
            &repaired_session,
            Submission {
                session_id: dangling_sid,
                operation: SubmissionOp::Steer {
                    turn_id: steer_turn,
                    text: "focus B".into(),
                },
            },
            RequestContext::default(),
        )
        .await?;
    turn_task.await??;
    let mut saw_steered = false;
    let mut saw_steered_reply = false;
    while let Ok(ev) = rx.try_recv() {
        if ev.turn_id != steer_turn {
            continue;
        }
        match ev.event {
            TurnEvent::Steered => saw_steered = true,
            TurnEvent::Delta { text } if text.contains("steered to B") => saw_steered_reply = true,
            _ => {}
        }
    }
    assert!(saw_steered, "expected TurnEvent::Steered");
    assert!(saw_steered_reply, "expected steered model output");

    // 5. L1SafetyInvariants blocks excess removal share.
    let l1 = L1SafetyInvariants {
        max_changed_files: 5,
        max_removed_files: 1,
        max_removed_share_percent: 25,
    };
    assert!(!l1.verify_impact(2, 1)); // 50% > 25% blocked
    assert!(l1.verify_impact(4, 1)); // 25% <= 25% allowed

    // 6. AutoTriage increments count on duplicate SHA-256 fingerprint without duplicating job.
    let triage = AutoTriage(queue);
    let inc = Incident {
        component: "channel-lark".into(),
        event: "card_timeout".into(),
        error_class: "HttpTimeout".into(),
        location: "cards.rs:110".into(),
    };
    let (fp1, c1) = triage.record(&inc, 5000).await?;
    let (fp2, c2) = triage.record(&inc, 5010).await?;
    assert_eq!(fp1, fp2);
    assert_eq!(c1, 1);
    assert_eq!(c2, 2);

    srv.abort();
    Ok(())
}

fn ring_spki_pem(key: &SigningKey) -> String {
    use ed25519_dalek::pkcs8::EncodePublicKey;
    key.verifying_key()
        .to_public_key_pem(ed25519_dalek::pkcs8::spki::der::pem::LineEnding::LF)
        .expect("spki pem")
}

fn signed_fed_request(
    key: &SigningKey,
    peer_id: &str,
    key_id: &str,
    method: Method,
    uri_str: &str,
    ts: u64,
    body: &[u8],
) -> Result<Request<Body>, Box<dyn std::error::Error>> {
    let signer = SigningIdentity::new(peer_id.into(), key_id.into(), key.clone())?;
    let uri: Uri = uri_str.parse()?;
    let headers = signer.sign(&method, &uri, body, ts)?;
    let mut builder = Request::builder().method(method).uri(uri);
    for name in [PEER_ID, KEY_ID, TIMESTAMP, NONCE, SIGNATURE] {
        if let Some(val) = headers.get(name) {
            builder = builder.header(name, val);
        }
    }
    Ok(builder.body(Body::from(body.to_vec()))?)
}
