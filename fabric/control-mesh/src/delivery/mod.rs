use async_trait::async_trait;
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;
use crate::rules::{
    RuleSpec, WakeupEnvelope, WakeupEnvelopeInput, build_wakeup_envelope, evaluate_rule_spec,
    first_matching_branch,
};
use crate::store::{
    DeliveryRecord, InsertDeliveryOutcome, MeshStore, SessionRuleRecord, StoreError,
    SubscriptionRecord, TriggerFilterRecord,
};
use domain_proto::im::{ImChannel, ImIdentityKind, ImMentionTarget, NormalizedEvent};
use domain_proto::mesh::{DeliveryState, ReplyContext, TargetKind};
use domain_proto::Redactor;

pub const DEFAULT_WORK_MARK_LEASE_MS: i64 = 30 * 60 * 1000;
pub const MAX_CONTROLLED_REPLAY: usize = 16;
pub const WORKING_EMOJI: &str = "Typing";
pub const GET_EMOJI: &str = "Get";

#[derive(Debug, Error)]
pub enum DeliveryError {
    #[error("store error: {0}")]
    Store(#[from] StoreError),
    #[error("recipient opted out (recipient_opted_out)")]
    RecipientOptedOut,
    #[error("blocked outbound secret: {0}")]
    BlockedSecret(&'static str),
    #[error("replay limit exceeded: requested {requested}, max {max}")]
    ReplayLimitExceeded { max: usize, requested: usize },
    #[error("subscription not found: {0}")]
    SubscriptionNotFound(String),
    #[error("delivery not found: {0}")]
    DeliveryNotFound(String),
    #[error("im port error: {0}")]
    ImPort(String),
    #[error("dispatch port error: {0}")]
    DispatchPort(String),
    #[error("invalid json: {0}")]
    Json(#[from] serde_json::Error),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TargetDispatchOutcome {
    Accepted,
    Deferred,
    Unknown,
    Failed,
}

#[async_trait]
pub trait ImActionPort: Send + Sync {
    #[allow(clippy::too_many_arguments)]
    async fn send_message(
        &self,
        channel: ImChannel,
        connection_id: &str,
        identity_kind: ImIdentityKind,
        conversation_id: &str,
        reply_to_message_id: Option<&str>,
        text: &str,
        mentions: &[ImMentionTarget],
    ) -> Result<String, DeliveryError>;

    async fn add_reaction(
        &self,
        channel: ImChannel,
        connection_id: &str,
        identity_kind: ImIdentityKind,
        conversation_id: &str,
        message_id: &str,
        emoji_type: &str,
    ) -> Result<String, DeliveryError>;

    async fn remove_reaction(
        &self,
        channel: ImChannel,
        connection_id: &str,
        identity_kind: ImIdentityKind,
        conversation_id: &str,
        message_id: &str,
        reaction_id: &str,
    ) -> Result<(), DeliveryError>;
}

#[async_trait]
pub trait TargetDispatchPort: Send + Sync {
    async fn dispatch_wakeup(
        &self,
        sub: &SubscriptionRecord,
        target_agent_id: &str,
        envelope: &WakeupEnvelope,
    ) -> Result<TargetDispatchOutcome, DeliveryError>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IngestOutcome {
    SkippedEcho,
    FilteredByBlacklist,
    Dispatched { delivery_ids: Vec<String> },
}

pub struct DeliveryEngine<I: ImActionPort, T: TargetDispatchPort> {
    store: MeshStore,
    im_port: Arc<I>,
    dispatch_port: Arc<T>,
    identity_lookup: HashMapIdentityResolver,
}

#[derive(Default)]
struct HashMapIdentityResolver {
    kinds: std::sync::RwLock<std::collections::HashMap<String, ImIdentityKind>>,
}

impl HashMapIdentityResolver {
    fn register(&self, connection_id: &str, kind: ImIdentityKind) {
        if let Ok(mut guard) = self.kinds.write() {
            guard.insert(connection_id.to_string(), kind);
        }
    }

    fn resolve(&self, connection_id: &str) -> ImIdentityKind {
        self.kinds
            .read()
            .ok()
            .and_then(|g| g.get(connection_id).copied())
            .unwrap_or(ImIdentityKind::Bot)
    }
}

impl<I: ImActionPort, T: TargetDispatchPort> DeliveryEngine<I, T> {
    pub fn new(store: MeshStore, im_port: Arc<I>, dispatch_port: Arc<T>) -> Self {
        Self {
            store,
            im_port,
            dispatch_port,
            identity_lookup: HashMapIdentityResolver::default(),
        }
    }

    pub fn register_connection_identity(&self, connection_id: &str, kind: ImIdentityKind) {
        self.identity_lookup.register(connection_id, kind);
    }

    pub async fn ingest_event(&self, event: NormalizedEvent) -> Result<IngestOutcome, DeliveryError> {
        let now = now_ms();
        if event.trigger_kind == "echo"
            || self
                .store
                .is_echo(event.channel, &event.connection_id, &event.message_id, now)?
        {
            return Ok(IngestOutcome::SkippedEcho);
        }
        self.store.record_im_event(&event)?;

        if self.matches_trigger_filter(&event)? {
            return Ok(IngestOutcome::FilteredByBlacklist);
        }

        let ids = self.evaluate_and_dispatch(&event, "im_event", None).await?;
        Ok(IngestOutcome::Dispatched { delivery_ids: ids })
    }

    pub async fn replay_events(
        &self,
        target_key: &str,
        event_ids: &[String],
    ) -> Result<Vec<String>, DeliveryError> {
        if event_ids.len() > MAX_CONTROLLED_REPLAY {
            return Err(DeliveryError::ReplayLimitExceeded {
                max: MAX_CONTROLLED_REPLAY,
                requested: event_ids.len(),
            });
        }
        let sub = self
            .store
            .get_subscription(target_key)?
            .ok_or_else(|| DeliveryError::SubscriptionNotFound(target_key.to_string()))?;
        let events = self.store.get_im_events_by_ids(event_ids)?;
        let mut dispatched = Vec::new();
        for ev in events {
            let mut ids = self
                .evaluate_single_subscription(&sub, &ev, "replay", true)
                .await?;
            dispatched.append(&mut ids);
        }
        Ok(dispatched)
    }

    async fn evaluate_and_dispatch(
        &self,
        event: &NormalizedEvent,
        origin: &str,
        only_target_key: Option<&str>,
    ) -> Result<Vec<String>, DeliveryError> {
        let subs = self.store.list_active_subscriptions()?;
        let mut delivery_ids = Vec::new();
        for sub in subs {
            if let Some(only) = only_target_key
                && sub.target_key != only {
                    continue;
                }
            let mut created = self
                .evaluate_single_subscription(&sub, event, origin, false)
                .await?;
            delivery_ids.append(&mut created);
        }
        Ok(delivery_ids)
    }

    async fn evaluate_single_subscription(
        &self,
        sub: &SubscriptionRecord,
        event: &NormalizedEvent,
        origin: &str,
        force_unique_key: bool,
    ) -> Result<Vec<String>, DeliveryError> {
        let spec: RuleSpec = serde_json::from_value(sub.rules_json.clone())?;
        let eval = evaluate_rule_spec(&spec, event);
        if !eval.matched {
            return Ok(Vec::new());
        }
        let branch = first_matching_branch(&spec, event);
        let branch_id = branch
            .map(|b| b.id.as_str())
            .unwrap_or("default");
        let target_agent_id = if sub.target_kind == TargetKind::Group {
            match self.store.select_group_member(&sub.target_id)? {
                Some(member) => member,
                None => return Ok(Vec::new()),
            }
        } else {
            sub.target_id.clone()
        };

        let now = now_ms();
        let identity_kind = self.identity_lookup.resolve(&event.connection_id);
        let reply_context_id = format!(
            "rc_{}_{}_{}",
            event.connection_id, event.conversation_id, event.message_id
        );
        let reply_ctx = ReplyContext {
            reply_context_id: reply_context_id.clone(),
            channel: event.channel,
            connection_id: event.connection_id.clone(),
            conversation_id: event.conversation_id.clone(),
            message_id: event.message_id.clone(),
            thread_id: event.thread_id.clone(),
            root_message_id: event.root_message_id.clone(),
            fixed_identity_kind: identity_kind,
            expires_at: now + 7 * 24 * 3600 * 1000,
            created_at: now,
        };
        self.store.insert_reply_context(&reply_ctx)?;

        let idempotency_key = if force_unique_key {
            format!("replay:{}:{}:{}", sub.target_key, event.event_id, uuid::Uuid::new_v4())
        } else {
            format!("{}:{}:{}", sub.target_key, event.event_id, target_agent_id)
        };
        let delivery_id = format!("del_{}", uuid::Uuid::new_v4().simple());

        let session_rules = self.store.get_session_rules(&sub.target_key)?;
        let opening_instruction = self
            .resolve_opening_instruction(sub, branch.and_then(|b| b.instruction_override.as_deref()), session_rules.as_ref())?;
        let rules_md = session_rules
            .as_ref()
            .map(|r| r.markdown_text.as_str())
            .unwrap_or("");
        let policy = branch
            .map(|b| &b.context_policy)
            .unwrap_or(&sub.default_context_policy);
        let recent = self
            .store
            .list_recent_im_events(&event.conversation_id, policy.recent_limit + 1)?;
        let envelope = build_wakeup_envelope(WakeupEnvelopeInput {
            delivery_id: &delivery_id,
            target_key: &sub.target_key,
            matched_branch_id: branch_id,
            reply_context: &reply_ctx,
            opening_instruction: &opening_instruction,
            session_rules_markdown: rules_md,
            recent_events: &recent,
            trigger_event: event,
            policy,
        });

        let rec = DeliveryRecord {
            delivery_id: delivery_id.clone(),
            origin: origin.to_string(),
            target_key: sub.target_key.clone(),
            target_agent_id: target_agent_id.clone(),
            source_event_id: event.event_id.clone(),
            idempotency_key,
            delivery_seq: now,
            state: DeliveryState::Ready,
            reply_context_id: reply_context_id.clone(),
            dispatch_context_id: None,
            payload_json: serde_json::to_value(&envelope)?,
            error_code: None,
            created_at: now,
            updated_at: now,
        };
        if self.store.insert_delivery_idempotent(&rec)? == InsertDeliveryOutcome::Duplicate {
            return Ok(Vec::new());
        }

        let (mark, needs_add) = self.store.acquire_work_mark_ref(
            event.channel,
            &event.connection_id,
            &event.conversation_id,
            &event.message_id,
            WORKING_EMOJI,
            &delivery_id,
            now,
            DEFAULT_WORK_MARK_LEASE_MS,
        )?;
        if needs_add
            && let Ok(reaction_id) = self
                .im_port
                .add_reaction(
                    event.channel,
                    &event.connection_id,
                    identity_kind,
                    &event.conversation_id,
                    &event.message_id,
                    WORKING_EMOJI,
                )
                .await
            {
                let _ = self.store.set_work_mark_reaction(&mark.mark_id, &reaction_id, now);
            }

        self.store
            .update_delivery_state(&delivery_id, DeliveryState::Submitting, None, now)?;
        match self
            .dispatch_port
            .dispatch_wakeup(sub, &target_agent_id, &envelope)
            .await
        {
            Ok(TargetDispatchOutcome::Accepted) => {
                self.store
                    .update_delivery_state(&delivery_id, DeliveryState::Accepted, None, now_ms())?;
            }
            Ok(TargetDispatchOutcome::Deferred) => {
                self.store
                    .update_delivery_state(&delivery_id, DeliveryState::Deferred, None, now_ms())?;
            }
            Ok(TargetDispatchOutcome::Unknown) => {
                self.store.update_delivery_state(
                    &delivery_id,
                    DeliveryState::Unknown,
                    Some("unknown_timeout"),
                    now_ms(),
                )?;
            }
            Ok(TargetDispatchOutcome::Failed) => {
                self.store.update_delivery_state(
                    &delivery_id,
                    DeliveryState::Failed,
                    Some("dispatch_rejected"),
                    now_ms(),
                )?;
            }
            Err(err) => {
                self.store.update_delivery_state(
                    &delivery_id,
                    DeliveryState::Failed,
                    Some("dispatch_error"),
                    now_ms(),
                )?;
                return Err(err);
            }
        }

        Ok(vec![delivery_id])
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn send_outbound(
        &self,
        channel: ImChannel,
        connection_id: &str,
        target_type: &str,
        recipient_principal_id: &str,
        conversation_id: &str,
        reply_to_message_id: Option<&str>,
        text: &str,
        mentions: &[ImMentionTarget],
    ) -> Result<String, DeliveryError> {
        if self
            .store
            .is_recipient_opted_out(target_type, recipient_principal_id, channel)?
        {
            return Err(DeliveryError::RecipientOptedOut);
        }
        if let Some(secret_kind) = Redactor::detect_high_risk_secret(text) {
            return Err(DeliveryError::BlockedSecret(secret_kind));
        }
        let identity_kind = self.identity_lookup.resolve(connection_id);
        let msg_id = self
            .im_port
            .send_message(
                channel,
                connection_id,
                identity_kind,
                conversation_id,
                reply_to_message_id,
                text,
                mentions,
            )
            .await?;
        let now = now_ms();
        self.store
            .record_echo(channel, connection_id, &msg_id, now + 3600 * 1000)?;
        Ok(msg_id)
    }

    pub async fn reply_with_context(
        &self,
        reply_context_id: &str,
        delivery_id: Option<&str>,
        text: &str,
        mentions: &[ImMentionTarget],
        add_get: bool,
    ) -> Result<String, DeliveryError> {
        let rc = self
            .store
            .get_reply_context(reply_context_id)?
            .ok_or_else(|| DeliveryError::DeliveryNotFound(reply_context_id.to_string()))?;
        if let Some(secret_kind) = Redactor::detect_high_risk_secret(text) {
            return Err(DeliveryError::BlockedSecret(secret_kind));
        }
        let msg_id = self
            .im_port
            .send_message(
                rc.channel,
                &rc.connection_id,
                rc.fixed_identity_kind,
                &rc.conversation_id,
                Some(&rc.message_id),
                text,
                mentions,
            )
            .await?;
        let now = now_ms();
        self.store
            .record_echo(rc.channel, &rc.connection_id, &msg_id, now + 3600 * 1000)?;
        if let Some(del_id) = delivery_id {
            self.finish_delivery_mark(del_id, add_get).await?;
        }
        Ok(msg_id)
    }

    pub async fn complete_delivery(&self, delivery_id: &str, _no_reply: bool) -> Result<(), DeliveryError> {
        self.finish_delivery_mark(delivery_id, false).await
    }

    pub async fn acknowledge_delivery(
        &self,
        delivery_id: &str,
        add_get_reaction: bool,
    ) -> Result<(), DeliveryError> {
        self.finish_delivery_mark(delivery_id, add_get_reaction)
            .await
    }

    async fn finish_delivery_mark(
        &self,
        delivery_id: &str,
        add_get_reaction: bool,
    ) -> Result<(), DeliveryError> {
        let del = self
            .store
            .get_delivery(delivery_id)?
            .ok_or_else(|| DeliveryError::DeliveryNotFound(delivery_id.to_string()))?;
        let rc = self
            .store
            .get_reply_context(&del.reply_context_id)?
            .ok_or_else(|| DeliveryError::DeliveryNotFound(del.reply_context_id.clone()))?;
        let now = now_ms();
        let Some(mark) = self.store.release_work_mark_ref(
            rc.channel,
            &rc.connection_id,
            &rc.conversation_id,
            &rc.message_id,
            WORKING_EMOJI,
            delivery_id,
            now,
        )?
        else {
            return Ok(());
        };
        if mark.ref_delivery_ids.is_empty() {
            if !mark.reaction_id.is_empty() {
                let _ = self
                    .im_port
                    .remove_reaction(
                        rc.channel,
                        &rc.connection_id,
                        rc.fixed_identity_kind,
                        &rc.conversation_id,
                        &rc.message_id,
                        &mark.reaction_id,
                    )
                    .await;
            }
            self.store.mark_work_mark_done(&mark.mark_id, now)?;
        }
        if add_get_reaction {
            let _ = self
                .im_port
                .add_reaction(
                    rc.channel,
                    &rc.connection_id,
                    rc.fixed_identity_kind,
                    &rc.conversation_id,
                    &rc.message_id,
                    GET_EMOJI,
                )
                .await;
        }
        Ok(())
    }

    pub async fn sweep_expired_work_marks(&self, now_ms: i64) -> Result<usize, DeliveryError> {
        let expired = self.store.list_expired_work_marks(now_ms)?;
        let mut cleaned = 0usize;
        for mark in expired {
            let identity_kind = self.identity_lookup.resolve(&mark.connection_id);
            if !mark.reaction_id.is_empty() {
                let _ = self
                    .im_port
                    .remove_reaction(
                        mark.channel,
                        &mark.connection_id,
                        identity_kind,
                        &mark.conversation_id,
                        &mark.message_id,
                        &mark.reaction_id,
                    )
                    .await;
            }
            self.store.mark_work_mark_done(&mark.mark_id, now_ms)?;
            cleaned += 1;
        }
        Ok(cleaned)
    }

    fn resolve_opening_instruction(
        &self,
        sub: &SubscriptionRecord,
        branch_override: Option<&str>,
        session_rules: Option<&SessionRuleRecord>,
    ) -> Result<String, DeliveryError> {
        if let Some(ov) = branch_override
            && !ov.trim().is_empty() {
                return Ok(ov.to_string());
            }
        if !sub.default_instruction.trim().is_empty() {
            return Ok(sub.default_instruction.clone());
        }
        if let Some(sr) = session_rules
            && let Some(tid) = &sr.opening_template_id
                && let Some(tpl) = self.store.get_opening_template(tid)? {
                    return Ok(tpl.instruction_markdown);
                }
        Ok(String::new())
    }

    fn matches_trigger_filter(&self, event: &NormalizedEvent) -> Result<bool, DeliveryError> {
        let filters = self.store.list_enabled_trigger_filters()?;
        Ok(filters.iter().any(|f| filter_matches_event(f, event)))
    }
}

fn filter_matches_event(f: &TriggerFilterRecord, ev: &NormalizedEvent) -> bool {
    if let Some(ch) = &f.channel_filter
        && ch != ev.channel.as_str() {
            return false;
        }
    if let Some(sender_pat) = &f.sender_pattern {
        let matched = Regex::new(sender_pat)
            .map(|re| re.is_match(&ev.sender_id))
            .unwrap_or_else(|_| ev.sender_id.contains(sender_pat));
        if !matched {
            return false;
        }
    }
    if let Some(kw_pat) = &f.keyword_pattern {
        let matched = Regex::new(kw_pat)
            .map(|re| re.is_match(&ev.text))
            .unwrap_or_else(|_| ev.text.contains(kw_pat));
        if !matched {
            return false;
        }
    }
    f.sender_pattern.is_some() || f.keyword_pattern.is_some()
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}
