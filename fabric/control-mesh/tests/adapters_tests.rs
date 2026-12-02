use axum::extract::{Path as AxPath, State};
use axum::routing::get;
use axum::{Json, Router};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;
use control_mesh::adapters::adapter::RegisteredEndpoint;
use control_mesh::adapters::{
    AdapterError, AdapterManager, CodexAdapter, CursorAdapter, ExternalProvider,
    ExternalSendOutcome, ExternalSendRequest, InstanceEpochRefresher,
};
use control_mesh::store::{DeliveryRecord, MeshAgentRecord, MeshStore};
use domain_proto::mesh::{BusyPolicy, DeliveryState};

#[derive(Default)]
struct StubState {
    epoch: AtomicI64,
    sleep_timeout: AtomicBool,
    land_even_when_timeout: AtomicBool,
    post_count: AtomicUsize,
    messages: Mutex<Vec<Value>>,
}

async fn stub_health(State(st): State<Arc<StubState>>) -> Json<Value> {
    Json(json!({
        "ok": true,
        "instanceEpoch": st.epoch.load(Ordering::SeqCst),
    }))
}

async fn stub_sessions() -> Json<Value> {
    Json(json!([{
        "sessionId": "ext_sess_1",
        "directory": "/workspace/demo",
        "title": "Demo External AI",
        "busy": false,
        "model": "ext-model"
    }]))
}

async fn stub_read_messages(
    State(st): State<Arc<StubState>>,
    AxPath(_sid): AxPath<String>,
) -> Json<Value> {
    Json(Value::Array(st.messages.lock().expect("m").clone()))
}

async fn stub_post_message(
    State(st): State<Arc<StubState>>,
    AxPath(_sid): AxPath<String>,
    Json(body): Json<Value>,
) -> Json<Value> {
    st.post_count.fetch_add(1, Ordering::SeqCst);
    let text = body
        .get("text")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let idk = body
        .get("idempotencyKey")
        .and_then(Value::as_str)
        .map(ToString::to_string);
    if st.land_even_when_timeout.load(Ordering::SeqCst) || !st.sleep_timeout.load(Ordering::SeqCst) {
        let mut g = st.messages.lock().expect("m");
        let mid = format!("msg_{}", g.len() + 1);
        g.push(json!({
            "messageId": mid,
            "role": "user",
            "text": text,
            "idempotencyKey": idk,
            "createdAtMs": 1000
        }));
        if !st.sleep_timeout.load(Ordering::SeqCst) {
            return Json(json!({ "status": "accepted", "messageId": mid }));
        }
    }
    if st.sleep_timeout.load(Ordering::SeqCst) {
        tokio::time::sleep(Duration::from_millis(600)).await;
    }
    Json(json!({ "status": "accepted", "messageId": "late" }))
}

async fn spawn_stub(st: Arc<StubState>) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let app = Router::new()
        .route("/health", get(stub_health))
        .route("/sessions", get(stub_sessions))
        .route(
            "/sessions/{sid}/messages",
            get(stub_read_messages).post(stub_post_message),
        )
        .with_state(st);
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), handle)
}

#[tokio::test]
async fn external_adapters_discover_unknown_reconcile_concurrency_and_epoch_refresh() {
    let st = Arc::new(StubState::default());
    st.epoch.store(100, Ordering::SeqCst);
    let (url1, handle1) = spawn_stub(Arc::clone(&st)).await;

    let store = MeshStore::open_in_memory().expect("store");
    let manager = Arc::new(AdapterManager::new(store.clone()));

    let codex = Arc::new(CodexAdapter::new(Duration::from_millis(250)).expect("codex"));
    codex
        .client()
        .register_endpoint(RegisteredEndpoint {
            instance_id: "codex_1".to_string(),
            pid: std::process::id(),
            endpoint_url: url1,
            supports_mid_turn_steer: true,
            instance_epoch_override: None,
        })
        .await
        .expect("register endpoint");
    let cursor = Arc::new(CursorAdapter::new(Duration::from_millis(250)).expect("cursor"));
    manager.register_adapter(codex.clone()).await;
    manager.register_adapter(cursor.clone()).await;

    // Discover live process with same UID verification & zero UI clicking
    let discovered = manager.discover_all().await.expect("discover");
    assert_eq!(discovered.len(), 1);
    assert_eq!(discovered[0].instance.provider, ExternalProvider::CodexDesktop);
    assert_eq!(discovered[0].instance.pid, std::process::id());
    assert_eq!(discovered[0].instance.instance_epoch, 100);
    assert_eq!(discovered[0].session.directory, "/workspace/demo");

    // Unsupported steer refused cleanly
    let mut non_steer_inst = discovered[0].instance.clone();
    non_steer_inst.provider = ExternalProvider::CursorDesktop;
    non_steer_inst.supports_mid_turn_steer = false;
    let steer_err = manager
        .send_message(
            &non_steer_inst,
            &ExternalSendRequest {
                instance_id: "cursor_1".to_string(),
                session_id: "ext_sess_1".to_string(),
                text: "steer attempt".to_string(),
                mode: BusyPolicy::Steer,
                idempotency_key: "idk_steer_no".to_string(),
                metadata: json!({}),
            },
        )
        .await
        .expect_err("steer must fail");
    assert!(matches!(steer_err, AdapterError::SteerUnsupported { .. }));

    // A11: 4 concurrent writes succeed serially
    let mut joins = Vec::new();
    for i in 0..4 {
        let mgr = Arc::clone(&manager);
        let inst = discovered[0].instance.clone();
        joins.push(tokio::spawn(async move {
            mgr.send_message(
                &inst,
                &ExternalSendRequest {
                    instance_id: inst.instance_id.clone(),
                    session_id: "ext_sess_1".to_string(),
                    text: format!("concurrent msg {i}"),
                    mode: BusyPolicy::Queue,
                    idempotency_key: format!("idk_c_{i}"),
                    metadata: json!({}),
                },
            )
            .await
            .expect("send concurrent")
        }));
    }
    for j in joins {
        let rep = j.await.expect("join");
        assert!(matches!(rep.outcome, ExternalSendOutcome::Accepted { .. }));
    }

    // A11: Timeout triggers DeliveryState::Unknown (no blind retry!) and read-first reconcile confirms landing
    st.sleep_timeout.store(true, Ordering::SeqCst);
    st.land_even_when_timeout.store(true, Ordering::SeqCst);
    let posts_before = st.post_count.load(Ordering::SeqCst);
    let unknown_rep = manager
        .send_message(
            &discovered[0].instance,
            &ExternalSendRequest {
                instance_id: "codex_1".to_string(),
                session_id: "ext_sess_1".to_string(),
                text: "timeout payload".to_string(),
                mode: BusyPolicy::Queue,
                idempotency_key: "idk_timeout_1".to_string(),
                metadata: json!({}),
            },
        )
        .await
        .expect("unknown outcome");
    assert_eq!(unknown_rep.outcome, ExternalSendOutcome::Unknown);
    assert_eq!(st.post_count.load(Ordering::SeqCst), posts_before + 1); // NO blind retry!
    assert_eq!(
        store
            .get_delivery(&unknown_rep.delivery_id)
            .expect("get")
            .expect("some")
            .state,
        DeliveryState::Unknown
    );
    let reconciled = manager
        .reconcile_unknown(&discovered[0].instance, &unknown_rep.delivery_id)
        .await
        .expect("reconcile");
    assert!(reconciled);
    assert_eq!(
        store
            .get_delivery(&unknown_rep.delivery_id)
            .expect("get")
            .expect("some")
            .state,
        DeliveryState::Accepted
    );

    // A12: Stub restarts on new port with epoch=202 while 1 Ready delivery is waiting
    handle1.abort();
    st.sleep_timeout.store(false, Ordering::SeqCst);
    st.land_even_when_timeout.store(false, Ordering::SeqCst);
    st.epoch.store(202, Ordering::SeqCst);
    let (url2, handle2) = spawn_stub(Arc::clone(&st)).await;
    codex
        .client()
        .register_endpoint(RegisteredEndpoint {
            instance_id: "codex_1".to_string(),
            pid: std::process::id(),
            endpoint_url: url2,
            supports_mid_turn_steer: true,
            instance_epoch_override: None,
        })
        .await
        .expect("register endpoint");

    let agent_id = "ext:codex_1:ext_sess_1";
    store
        .upsert_mesh_agent(&MeshAgentRecord {
            agent_id: agent_id.to_string(),
            scope: "external".to_string(),
            provider: "codex_desktop".to_string(),
            instance_id: "codex_1".to_string(),
            instance_epoch: 100,
            native_session_id: "ext_sess_1".to_string(),
            node_route_id: None,
            directory: Some("/workspace/demo".to_string()),
            title: "Demo".to_string(),
            capabilities_json: json!({}),
            state: "online".to_string(),
            last_seen_at: 100,
            metadata_json: json!({}),
        })
        .expect("seed old epoch");

    store
        .insert_delivery_idempotent(&DeliveryRecord {
            delivery_id: "del_ready_flush".to_string(),
            origin: "queue".to_string(),
            target_key: agent_id.to_string(),
            target_agent_id: agent_id.to_string(),
            source_event_id: "ev_q".to_string(),
            idempotency_key: "idk_ready_flush".to_string(),
            delivery_seq: 999,
            state: DeliveryState::Ready,
            reply_context_id: "external".to_string(),
            dispatch_context_id: None,
            payload_json: json!({ "text": "flushed after restart" }),
            error_code: None,
            created_at: 100,
            updated_at: 100,
        })
        .expect("insert ready");

    let refresher = InstanceEpochRefresher::new(store.clone(), Arc::clone(&manager));
    let (epoch_updates, flushed) = refresher.refresh_and_flush_ready().await.expect("refresh");
    assert_eq!(epoch_updates, 1);
    assert_eq!(flushed, 1);
    assert_eq!(
        store
            .get_mesh_agent(agent_id)
            .expect("agent")
            .expect("some")
            .instance_epoch,
        202
    );
    assert_eq!(
        store
            .get_delivery("del_ready_flush")
            .expect("del")
            .expect("some")
            .state,
        DeliveryState::Accepted
    );
    // Re-running flush must NOT duplicate delivery!
    let (_eu2, flushed2) = refresher.refresh_and_flush_ready().await.expect("refresh2");
    assert_eq!(flushed2, 0);

    handle2.abort();
}

#[tokio::test]
async fn concurrent_register_endpoint_enforces_atomic_cross_provider_ownership() {
    let store = MeshStore::open_in_memory().expect("mesh store");
    let manager = Arc::new(AdapterManager::new(store));
    let codex = Arc::new(CodexAdapter::new(Duration::from_secs(5)).expect("codex"));
    let cursor = Arc::new(CursorAdapter::new(Duration::from_secs(5)).expect("cursor"));
    manager.register_adapter(codex).await;
    manager.register_adapter(cursor).await;

    let ep_a = RegisteredEndpoint {
        instance_id: "shared_inst_1".to_string(),
        pid: std::process::id(),
        endpoint_url: "http://127.0.0.1:41001".to_string(),
        supports_mid_turn_steer: true,
        instance_epoch_override: Some(1),
    };
    let ep_b = ep_a.clone();
    let (res_a, res_b) = tokio::join!(
        manager.register_endpoint(ExternalProvider::CodexDesktop, ep_a),
        manager.register_endpoint(ExternalProvider::CursorDesktop, ep_b),
    );
    assert_ne!(res_a.is_ok(), res_b.is_ok());

    let loser = if res_a.is_ok() {
        ExternalProvider::CursorDesktop
    } else {
        ExternalProvider::CodexDesktop
    };
    let retry_loser = manager
        .register_endpoint(
            loser,
            RegisteredEndpoint {
                instance_id: "shared_inst_1".to_string(),
                pid: std::process::id(),
                endpoint_url: "http://127.0.0.1:41002".to_string(),
                supports_mid_turn_steer: true,
                instance_epoch_override: Some(2),
            },
        )
        .await;
    assert!(retry_loser.is_err());
}
