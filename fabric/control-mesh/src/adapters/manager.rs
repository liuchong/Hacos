use crate::adapters::adapter::{ExternalAgentAdapter, RegisteredEndpoint};
use crate::adapters::types::{
    AdapterError, ExternalInstanceInfo, ExternalMessage, ExternalProvider, ExternalSendOutcome,
    ExternalSendReport, ExternalSendRequest, ExternalSessionInfo,
};
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex, RwLock};
use crate::store::{DeliveryRecord, InsertDeliveryOutcome, MeshAgentRecord, MeshStore};
use domain_proto::mesh::{BusyPolicy, DeliveryState};
use domain_proto::Redactor;

#[derive(Debug, Clone)]
pub struct DiscoveredAgent {
    pub agent_id: String,
    pub instance: ExternalInstanceInfo,
    pub session: ExternalSessionInfo,
}

pub struct AdapterManager {
    store: MeshStore,
    adapters: RwLock<HashMap<ExternalProvider, Arc<dyn ExternalAgentAdapter>>>,
    instance_owners: RwLock<HashMap<String, ExternalProvider>>,
    register_lock: Mutex<()>,
    write_locks: Mutex<HashMap<String, Arc<Mutex<()>>>>,
}

impl AdapterManager {
    pub fn new(store: MeshStore) -> Self {
        Self {
            store,
            adapters: RwLock::new(HashMap::new()),
            instance_owners: RwLock::new(HashMap::new()),
            register_lock: Mutex::new(()),
            write_locks: Mutex::new(HashMap::new()),
        }
    }

    pub async fn register_adapter(&self, adapter: Arc<dyn ExternalAgentAdapter>) {
        self.adapters
            .write()
            .await
            .insert(adapter.provider(), adapter);
    }

    pub async fn register_endpoint(
        &self,
        provider: ExternalProvider,
        ep: RegisteredEndpoint,
    ) -> Result<(), AdapterError> {
        let _reg_guard = self.register_lock.lock().await;
        {
            let owners = self.instance_owners.read().await;
            if let Some(&existing) = owners.get(&ep.instance_id)
                && existing != provider
            {
                return Err(AdapterError::Transport(format!(
                    "instanceId '{}' is already registered under provider '{}'",
                    ep.instance_id,
                    existing.as_str()
                )));
            }
        }
        let adapter = self.adapter_for(provider).await?;
        adapter.register_endpoint(ep.clone()).await?;
        self.instance_owners
            .write()
            .await
            .insert(ep.instance_id, provider);
        Ok(())
    }

    async fn adapter_for(
        &self,
        provider: ExternalProvider,
    ) -> Result<Arc<dyn ExternalAgentAdapter>, AdapterError> {
        self.adapters
            .read()
            .await
            .get(&provider)
            .cloned()
            .ok_or_else(|| AdapterError::InstanceOffline(provider.as_str().to_string()))
    }

    async fn session_write_lock(&self, key: &str) -> Arc<Mutex<()>> {
        let mut map = self.write_locks.lock().await;
        Arc::clone(
            map.entry(key.to_string())
                .or_insert_with(|| Arc::new(Mutex::new(()))),
        )
    }

    pub async fn discover_all(&self) -> Result<Vec<DiscoveredAgent>, AdapterError> {
        let adapters: Vec<Arc<dyn ExternalAgentAdapter>> =
            self.adapters.read().await.values().cloned().collect();
        let mut out = Vec::new();
        let now = now_ms();
        for adapter in adapters {
            let Ok(instances) = adapter.discover_instances().await else {
                continue;
            };
            for inst in instances {
                if !inst.healthy {
                    continue;
                }
                let Ok(sessions) = adapter.list_sessions(&inst).await else {
                    continue;
                };
                for sess in sessions {
                    let agent_id = format!("ext:{}:{}", inst.instance_id, sess.session_id);
                    let rec = MeshAgentRecord {
                        agent_id: agent_id.clone(),
                        scope: "external".to_string(),
                        provider: inst.provider.as_str().to_string(),
                        instance_id: inst.instance_id.clone(),
                        instance_epoch: inst.instance_epoch,
                        native_session_id: sess.session_id.clone(),
                        node_route_id: None,
                        directory: Some(sess.directory.clone()),
                        title: sess.title.clone(),
                        capabilities_json: json!({
                            "supportsMidTurnSteer": inst.supports_mid_turn_steer,
                            "pid": inst.pid,
                            "uid": inst.uid,
                            "endpointUrl": inst.endpoint_url,
                        }),
                        state: if sess.busy { "busy" } else { "online" }.to_string(),
                        last_seen_at: now,
                        metadata_json: json!({
                            "model": sess.model,
                            "endpointUrl": inst.endpoint_url,
                        }),
                    };
                    self.store.upsert_mesh_agent(&rec)?;
                    out.push(DiscoveredAgent {
                        agent_id,
                        instance: inst.clone(),
                        session: sess,
                    });
                }
            }
        }
        Ok(out)
    }

    pub async fn resolve_registered_instance(
        &self,
        provider_filter: Option<ExternalProvider>,
        instance_id: &str,
        expected_epoch: Option<i64>,
    ) -> Result<ExternalInstanceInfo, AdapterError> {
        let recorded_owner = self.instance_owners.read().await.get(instance_id).copied();
        if let (Some(owner), Some(expected_provider)) = (recorded_owner, provider_filter)
            && owner != expected_provider
        {
            return Err(AdapterError::InstanceOffline(instance_id.to_string()));
        }

        let candidates: Vec<Arc<dyn ExternalAgentAdapter>> = {
            let guard = self.adapters.read().await;
            if let Some(owner) = recorded_owner {
                guard.get(&owner).cloned().into_iter().collect()
            } else if let Some(filter) = provider_filter {
                guard.get(&filter).cloned().into_iter().collect()
            } else {
                let mut sorted: Vec<(ExternalProvider, Arc<dyn ExternalAgentAdapter>)> =
                    guard.iter().map(|(&k, v)| (k, Arc::clone(v))).collect();
                sorted.sort_by_key(|(p, _)| p.as_str());
                sorted.into_iter().map(|(_, a)| a).collect()
            }
        };

        for adapter in candidates {
            let Ok(instances) = adapter.discover_instances().await else {
                continue;
            };
            if let Some(inst) = instances
                .into_iter()
                .find(|inst| inst.instance_id == instance_id)
            {
                if !inst.healthy {
                    return Err(AdapterError::InstanceOffline(instance_id.to_string()));
                }
                if let Some(exp) = expected_epoch
                    && inst.instance_epoch != exp
                {
                    return Err(AdapterError::InstanceOffline(format!(
                        "instance epoch mismatch for {instance_id}: expected {exp}, got {}",
                        inst.instance_epoch
                    )));
                }
                return Ok(inst);
            }
        }
        Err(AdapterError::InstanceOffline(instance_id.to_string()))
    }

    pub async fn read_messages(
        &self,
        instance: &ExternalInstanceInfo,
        session_id: &str,
        limit: usize,
    ) -> Result<Vec<ExternalMessage>, AdapterError> {
        let adapter = self.adapter_for(instance.provider).await?;
        adapter.read_messages(instance, session_id, limit).await
    }

    pub fn replay_idempotent_delivery(
        &self,
        provider_filter: Option<ExternalProvider>,
        instance_id: &str,
        expected_epoch: Option<i64>,
        req: &ExternalSendRequest,
    ) -> Result<Option<ExternalSendReport>, AdapterError> {
        let Some(existing) = self
            .store
            .get_delivery_by_idempotency_key(&req.idempotency_key)?
        else {
            return Ok(None);
        };
        let report = interpret_existing_delivery(
            existing,
            provider_filter,
            instance_id,
            expected_epoch,
            req,
        )?;
        Ok(Some(report))
    }

    pub async fn send_message(
        &self,
        instance: &ExternalInstanceInfo,
        req: &ExternalSendRequest,
    ) -> Result<ExternalSendReport, AdapterError> {
        if let Some(secret) = Redactor::detect_high_risk_secret(&req.text) {
            return Err(AdapterError::BlockedSecret(secret));
        }
        if req.mode == BusyPolicy::Steer && !instance.supports_mid_turn_steer {
            return Err(AdapterError::SteerUnsupported {
                provider: instance.provider.as_str().to_string(),
            });
        }
        let lock_key = format!("{}:{}", instance.instance_id, req.session_id);
        let lock = self.session_write_lock(&lock_key).await;
        let _guard = lock.lock().await;

        let adapter = self.adapter_for(instance.provider).await?;
        let now = now_ms();
        let agent_id = format!("ext:{}:{}", instance.instance_id, req.session_id);
        let delivery_id = format!("edel_{}", uuid::Uuid::new_v4().simple());
        let base_payload = json!({
            "sessionId": req.session_id,
            "text": req.text,
            "mode": req.mode.as_str(),
            "idempotencyKey": req.idempotency_key,
            "provider": instance.provider.as_str(),
            "instanceEpoch": instance.instance_epoch,
        });
        let rec = DeliveryRecord {
            delivery_id: delivery_id.clone(),
            origin: "external_adapter".to_string(),
            target_key: agent_id.clone(),
            target_agent_id: agent_id.clone(),
            source_event_id: req.idempotency_key.clone(),
            idempotency_key: req.idempotency_key.clone(),
            delivery_seq: now,
            state: DeliveryState::Submitting,
            reply_context_id: "external".to_string(),
            dispatch_context_id: None,
            payload_json: base_payload.clone(),
            error_code: None,
            created_at: now,
            updated_at: now,
        };
        match self.store.insert_delivery_idempotent(&rec)? {
            InsertDeliveryOutcome::Created => {}
            InsertDeliveryOutcome::Duplicate => {
                if let Some(existing) = self
                    .store
                    .get_delivery_by_idempotency_key(&req.idempotency_key)?
                {
                    return interpret_existing_delivery(
                        existing,
                        Some(instance.provider),
                        &instance.instance_id,
                        Some(instance.instance_epoch),
                        req,
                    );
                }
            }
        }

        let outcome = match adapter.send_message(instance, req).await {
            Ok(outcome) => outcome,
            Err(err) => {
                let code = err.to_string();
                let _ = self.store.update_delivery_state(
                    &delivery_id,
                    DeliveryState::Failed,
                    Some(&code),
                    now_ms(),
                );
                return Err(err);
            }
        };
        match &outcome {
            ExternalSendOutcome::Accepted { message_id } => {
                let mut updated_payload = base_payload;
                updated_payload["messageId"] = json!(message_id);
                self.store.update_delivery_result(
                    &delivery_id,
                    DeliveryState::Accepted,
                    &updated_payload,
                    None,
                    now_ms(),
                )?;
            }
            ExternalSendOutcome::Queued => {
                self.store.update_delivery_state(
                    &delivery_id,
                    DeliveryState::Deferred,
                    None,
                    now_ms(),
                )?;
            }
            ExternalSendOutcome::Unknown => {
                // Unknown timeouts NEVER blind-retry; persist explicit Unknown state.
                self.store.update_delivery_state(
                    &delivery_id,
                    DeliveryState::Unknown,
                    Some("unknown_timeout"),
                    now_ms(),
                )?;
            }
        }
        Ok(ExternalSendReport {
            delivery_id,
            outcome,
        })
    }

    /// Reconciles an `Unknown` delivery by strictly calling `read_messages()` FIRST.
    /// Returns `true` if the message already landed (resolving to Accepted without re-sending).
    pub async fn reconcile_unknown(
        &self,
        instance: &ExternalInstanceInfo,
        delivery_id: &str,
    ) -> Result<bool, AdapterError> {
        let Some(del) = self.store.get_delivery(delivery_id)? else {
            return Ok(false);
        };
        let session_id = del
            .payload_json
            .get("sessionId")
            .and_then(|v| v.as_str())
            .unwrap_or(&del.target_agent_id);
        let history = self.read_messages(instance, session_id, 50).await?;
        let landed = history.iter().any(|m| {
            m.idempotency_key.as_deref() == Some(del.idempotency_key.as_str())
                || del
                    .payload_json
                    .get("text")
                    .and_then(|v| v.as_str())
                    .map(|t| m.text == t)
                    .unwrap_or(false)
        });
        if landed {
            self.store
                .update_delivery_state(delivery_id, DeliveryState::Accepted, None, now_ms())?;
            return Ok(true);
        }
        Ok(false)
    }
}

pub struct InstanceEpochRefresher {
    store: MeshStore,
    manager: Arc<AdapterManager>,
}

impl InstanceEpochRefresher {
    pub fn new(store: MeshStore, manager: Arc<AdapterManager>) -> Self {
        Self { store, manager }
    }

    /// Refreshes external instances' `instanceEpoch` and flushes queued `Ready` deliveries once.
    pub async fn refresh_and_flush_ready(&self) -> Result<(usize, usize), AdapterError> {
        let existing_agents: HashMap<String, i64> = self
            .store
            .list_mesh_agents()?
            .into_iter()
            .map(|a| (a.agent_id, a.instance_epoch))
            .collect();

        let discovered = self.manager.discover_all().await?;
        let mut epoch_updates = 0usize;
        let mut by_agent: HashMap<String, DiscoveredAgent> = HashMap::new();
        for item in discovered {
            if let Some(&old_epoch) = existing_agents.get(&item.agent_id)
                && old_epoch != item.instance.instance_epoch
            {
                epoch_updates += 1;
            }
            by_agent.insert(item.agent_id.clone(), item);
        }

        let ready = self
            .store
            .list_deliveries_by_state(DeliveryState::Ready, None)?;
        let mut flushed = 0usize;
        for del in ready {
            let Some(agent) = by_agent.get(&del.target_agent_id) else {
                continue;
            };
            let text = del
                .payload_json
                .get("text")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            if text.is_empty() {
                continue;
            }
            self.store.update_delivery_state(
                &del.delivery_id,
                DeliveryState::Submitting,
                None,
                now_ms(),
            )?;
            let adapter = self.manager.adapter_for(agent.instance.provider).await?;
            let req = ExternalSendRequest {
                instance_id: agent.instance.instance_id.clone(),
                session_id: agent.session.session_id.clone(),
                text: text.to_string(),
                mode: BusyPolicy::Queue,
                idempotency_key: del.idempotency_key.clone(),
                metadata: json!({ "flushedFromDeliveryId": del.delivery_id }),
            };
            match adapter.send_message(&agent.instance, &req).await? {
                ExternalSendOutcome::Accepted { .. } => {
                    self.store.update_delivery_state(
                        &del.delivery_id,
                        DeliveryState::Accepted,
                        None,
                        now_ms(),
                    )?;
                    flushed += 1;
                }
                ExternalSendOutcome::Queued => {
                    self.store.update_delivery_state(
                        &del.delivery_id,
                        DeliveryState::Deferred,
                        None,
                        now_ms(),
                    )?;
                    flushed += 1;
                }
                ExternalSendOutcome::Unknown => {
                    self.store.update_delivery_state(
                        &del.delivery_id,
                        DeliveryState::Unknown,
                        Some("unknown_timeout"),
                        now_ms(),
                    )?;
                }
            }
        }
        Ok((epoch_updates, flushed))
    }
}

fn interpret_existing_delivery(
    existing: DeliveryRecord,
    provider_filter: Option<ExternalProvider>,
    instance_id: &str,
    expected_epoch: Option<i64>,
    req: &ExternalSendRequest,
) -> Result<ExternalSendReport, AdapterError> {
    let expected_agent_id = format!("ext:{instance_id}:{}", req.session_id);
    let same_session = existing
        .payload_json
        .get("sessionId")
        .and_then(|v| v.as_str())
        == Some(req.session_id.as_str());
    let same_text =
        existing.payload_json.get("text").and_then(|v| v.as_str()) == Some(req.text.as_str());
    let same_mode =
        existing.payload_json.get("mode").and_then(|v| v.as_str()) == Some(req.mode.as_str());
    let same_provider = match (
        provider_filter,
        existing.payload_json.get("provider").and_then(|v| v.as_str()),
    ) {
        (Some(p), Some(stored)) => stored == p.as_str(),
        _ => true,
    };
    let same_epoch = match (
        expected_epoch,
        existing
            .payload_json
            .get("instanceEpoch")
            .and_then(|v| v.as_i64()),
    ) {
        (Some(ep), Some(stored)) => stored == ep,
        _ => true,
    };
    if existing.target_agent_id != expected_agent_id
        || !same_session
        || !same_text
        || !same_mode
        || !same_provider
        || !same_epoch
    {
        return Err(AdapterError::Transport(format!(
            "idempotency key '{}' reused with different request parameters",
            req.idempotency_key
        )));
    }
    let outcome = match existing.state {
        DeliveryState::Accepted => {
            let message_id = existing
                .payload_json
                .get("messageId")
                .and_then(|v| v.as_str())
                .unwrap_or(&existing.delivery_id)
                .to_string();
            ExternalSendOutcome::Accepted { message_id }
        }
        DeliveryState::Deferred | DeliveryState::Ready => ExternalSendOutcome::Queued,
        DeliveryState::Submitting | DeliveryState::Unknown => ExternalSendOutcome::Unknown,
        DeliveryState::Failed | DeliveryState::Cancelled => {
            return Err(AdapterError::Transport(format!(
                "delivery '{}' previously failed: {}",
                existing.delivery_id,
                existing.error_code.as_deref().unwrap_or("adapter_error")
            )));
        }
    };
    Ok(ExternalSendReport {
        delivery_id: existing.delivery_id,
        outcome,
    })
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}
