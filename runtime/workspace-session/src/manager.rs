//! Orchestrates workspace sessions, turn execution, R0–R5 approval gates, questions, and SSE replay.

use std::collections::{HashMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};

use agent_protocol::ItemKind;
use domain_proto::generated_api::{
    PermissionReply, QuestionReply, SessionInfo, TurnRequest, WorkspaceEvent, WorkspaceInfo,
};
use futures_util::StreamExt;
use llm_gateway::{CompletionRequest, ModelGateway, ProviderEvent};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use thiserror::Error;
use tokio::sync::{Mutex, broadcast, oneshot, watch};
use uuid::Uuid;

use crate::store::{
    CronJobRecord, PermissionRecord, QuestionRecord, SessionMessageRecord, StoreError,
    WorkspaceStore, now_unix_ms,
};
use crate::telemetry::{
    ContextTelemetrySnapshot, TelemetryInputs, build_context_telemetry, estimate_tokens,
};
use crate::worktree::inspect_workspace;

const EVENT_REPLAY_LIMIT: usize = 4096;

#[derive(Debug, Error)]
pub enum SessionError {
    #[error("session not found: {0}")]
    NotFound(String),
    #[error("permission request not found: {0}")]
    PermissionNotFound(String),
    #[error("question request not found: {0}")]
    QuestionNotFound(String),
    #[error("invalid request: {0}")]
    Invalid(String),
    #[error("storage error: {0}")]
    Store(#[from] StoreError),
    #[error("turn failed: {0}")]
    TurnFailed(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateSessionInput {
    #[serde(default)]
    pub workspace_id: Option<String>,
    #[serde(default)]
    pub workspace_root: Option<String>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default = "default_role")]
    pub role: String,
    #[serde(default = "default_mode")]
    pub mode: String,
}

fn default_role() -> String {
    "builder".to_string()
}
fn default_mode() -> String {
    "build".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionDetail {
    pub session: SessionInfo,
    pub messages: Vec<SessionMessageRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub telemetry: Option<ContextTelemetrySnapshot>,
    pub permissions: Vec<PermissionRecord>,
    pub questions: Vec<QuestionRecord>,
}

pub struct WorkspaceSessionManager {
    store: Arc<WorkspaceStore>,
    gateway: Option<Arc<ModelGateway>>,
    event_seq: AtomicI64,
    event_replay: StdMutex<VecDeque<WorkspaceEvent>>,
    event_tx: broadcast::Sender<WorkspaceEvent>,
    active_aborts: Mutex<HashMap<String, watch::Sender<bool>>>,
    pending_permissions: Mutex<HashMap<String, oneshot::Sender<PermissionReply>>>,
    pending_questions: Mutex<HashMap<String, oneshot::Sender<QuestionReply>>>,
}

impl WorkspaceSessionManager {
    pub fn new(store: Arc<WorkspaceStore>) -> Self {
        let (event_tx, _) = broadcast::channel(1024);
        Self {
            store,
            gateway: None,
            event_seq: AtomicI64::new(1),
            event_replay: StdMutex::new(VecDeque::with_capacity(256)),
            event_tx,
            active_aborts: Mutex::new(HashMap::new()),
            pending_permissions: Mutex::new(HashMap::new()),
            pending_questions: Mutex::new(HashMap::new()),
        }
    }

    pub fn with_gateway(mut self, gateway: Arc<ModelGateway>) -> Self {
        self.gateway = Some(gateway);
        self
    }

    pub fn emit_event(&self, session_id: Option<&str>, kind: &str, payload: Value) -> WorkspaceEvent {
        let seq = self.event_seq.fetch_add(1, Ordering::Relaxed);
        let ev = WorkspaceEvent {
            seq,
            ts_ms: now_unix_ms(),
            session_id: session_id.map(ToString::to_string),
            kind: kind.to_string(),
            payload,
        };
        if let Ok(mut ring) = self.event_replay.lock() {
            if ring.len() >= EVENT_REPLAY_LIMIT {
                let _ = ring.pop_front();
            }
            ring.push_back(ev.clone());
        }
        let _ = self.event_tx.send(ev.clone());
        ev
    }

    pub fn subscribe_events(
        &self,
        after_seq: Option<i64>,
    ) -> (Vec<WorkspaceEvent>, broadcast::Receiver<WorkspaceEvent>) {
        let rx = self.event_tx.subscribe();
        let replay = self
            .event_replay
            .lock()
            .map(|ring| {
                ring.iter()
                    .filter(|ev| after_seq.map(|s| ev.seq > s).unwrap_or(false))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        (replay, rx)
    }

    pub fn register_workspace(&self, root: &Path) -> Result<WorkspaceInfo, SessionError> {
        let ws = inspect_workspace(root);
        self.store.upsert_workspace(&ws)?;
        self.emit_event(
            None,
            "worktree.change",
            json!({ "workspace": ws }),
        );
        Ok(ws)
    }

    pub fn list_workspaces(&self) -> Result<Vec<WorkspaceInfo>, SessionError> {
        Ok(self.store.list_workspaces()?)
    }

    pub fn list_sessions(&self) -> Result<Vec<SessionInfo>, SessionError> {
        Ok(self.store.list_sessions()?)
    }

    pub fn create_session(&self, input: CreateSessionInput) -> Result<SessionInfo, SessionError> {
        let ws_id = if let Some(root) = input.workspace_root.as_deref() {
            let ws = self.register_workspace(Path::new(root))?;
            ws.id
        } else if let Some(id) = input.workspace_id {
            id
        } else {
            "ws_default".to_string()
        };
        let now = now_unix_ms();
        let session = SessionInfo {
            id: format!("ses_{}", Uuid::new_v4().simple()),
            workspace_id: ws_id,
            title: input.title.or_else(|| Some("New Session".to_string())),
            role: input.role,
            mode: input.mode,
            status: "idle".to_string(),
            created_at: now,
            updated_at: now,
        };
        self.store.insert_session(&session)?;
        self.emit_event(
            Some(&session.id),
            "session.delta",
            json!({ "phase": "created", "session": session }),
        );
        Ok(session)
    }

    pub fn get_session_detail(&self, session_id: &str) -> Result<SessionDetail, SessionError> {
        let session = self
            .store
            .get_session(session_id)?
            .ok_or_else(|| SessionError::NotFound(session_id.to_string()))?;
        let messages = self.store.list_messages(session_id)?;
        let telemetry = self.store.get_telemetry(session_id)?;
        let permissions = self.store.list_permissions(session_id)?;
        let questions = self.store.list_questions(session_id)?;
        Ok(SessionDetail {
            session,
            messages,
            telemetry,
            permissions,
            questions,
        })
    }

    pub async fn abort_session(&self, session_id: &str) -> Result<SessionInfo, SessionError> {
        let session = self
            .store
            .get_session(session_id)?
            .ok_or_else(|| SessionError::NotFound(session_id.to_string()))?;
        if let Some(tx) = self.active_aborts.lock().await.get(session_id) {
            let _ = tx.send(true);
        }
        self.store.update_session_status(session_id, "aborted")?;
        self.emit_event(
            Some(session_id),
            "session.delta",
            json!({ "phase": "aborted", "session_id": session_id }),
        );
        Ok(self.store.get_session(session_id)?.unwrap_or(session))
    }

    pub async fn prompt_session(&self, req: TurnRequest) -> Result<SessionDetail, SessionError> {
        let session = self
            .store
            .get_session(&req.session_id)?
            .ok_or_else(|| SessionError::NotFound(req.session_id.clone()))?;
        if req.prompt.trim().is_empty() {
            return Err(SessionError::Invalid("prompt must not be empty".to_string()));
        }

        let (abort_tx, mut abort_rx) = watch::channel(false);
        self.active_aborts
            .lock()
            .await
            .insert(req.session_id.clone(), abort_tx);
        self.store.update_session_status(&req.session_id, "running")?;

        let user_msg = SessionMessageRecord {
            id: format!("msg_{}", Uuid::new_v4().simple()),
            session_id: req.session_id.clone(),
            role: "user".to_string(),
            content: req.prompt.clone(),
            meta: json!({
                "model_id": req.model_id,
                "provider_id": req.provider_id,
                "mode": req.mode.clone().unwrap_or_else(|| session.mode.clone()),
            }),
            created_at: now_unix_ms(),
        };
        self.store.append_message(&user_msg)?;

        self.emit_event(
            Some(&req.session_id),
            "session.delta",
            json!({ "phase": "user_message", "message": user_msg }),
        );

        let prior_messages = self.store.list_messages(&req.session_id)?;
        let history_tokens: u64 = prior_messages
            .iter()
            .map(|m| estimate_tokens(&m.content))
            .sum();
        let active_tokens = estimate_tokens(&req.prompt);
        let sys_prompt = format!(
            "Hacos runtime role={} mode={}",
            session.role,
            req.mode.as_deref().unwrap_or(&session.mode)
        );
        let telemetry = build_context_telemetry(TelemetryInputs {
            session_id: &req.session_id,
            system_prompt: &sys_prompt,
            tool_count: 4,
            skill_tokens: 256,
            memory_tokens: 128,
            history_tokens,
            active_turn_tokens: active_tokens,
            window_tokens: 128_000,
        });
        self.store.save_telemetry(&telemetry)?;
        self.emit_event(
            Some(&req.session_id),
            "context.telemetry",
            serde_json::to_value(&telemetry).unwrap_or_else(|_| json!({})),
        );

        let reply_text = if let Some(gw) = &self.gateway {
            let mut history = Vec::with_capacity(prior_messages.len());
            for m in &prior_messages {
                if m.role == "assistant" {
                    history.push(ItemKind::AssistantMessage(m.content.clone()));
                } else {
                    history.push(ItemKind::UserMessage(m.content.clone()));
                }
            }
            let comp_req = CompletionRequest {
                system: sys_prompt,
                context: String::new(),
                history,
                tools: Vec::new(),
                max_output_tokens: 4096,
            };
            let mut stream = gw.stream_completion(comp_req);
            let mut buf = String::new();
            loop {
                tokio::select! {
                    _ = abort_rx.changed() => {
                        break;
                    }
                    next_item = stream.next() => {
                        match next_item {
                            Some(Ok(ProviderEvent::Text(delta))) => {
                                buf.push_str(&delta);
                                self.emit_event(
                                    Some(&req.session_id),
                                    "session.delta",
                                    json!({ "phase": "text_delta", "delta": delta }),
                                );
                            }
                            Some(Ok(ProviderEvent::End)) | None => break,
                            Some(Ok(_)) => {}
                            Some(Err(e)) => {
                                self.active_aborts.lock().await.remove(&req.session_id);
                                self.store.update_session_status(&req.session_id, "error")?;
                                return Err(SessionError::TurnFailed(e.to_string()));
                            }
                        }
                    }
                }
            }
            buf
        } else {
            let synthetic = format!(
                "[role:{} mode:{}] Processed request: {}",
                session.role,
                req.mode.as_deref().unwrap_or(&session.mode),
                req.prompt.trim()
            );
            self.emit_event(
                Some(&req.session_id),
                "session.delta",
                json!({ "phase": "text_delta", "delta": synthetic }),
            );
            synthetic
        };

        self.active_aborts.lock().await.remove(&req.session_id);
        let aborted = *abort_rx.borrow();
        let next_status = if aborted { "aborted" } else { "idle" };
        self.store.update_session_status(&req.session_id, next_status)?;

        let assistant_msg = SessionMessageRecord {
            id: format!("msg_{}", Uuid::new_v4().simple()),
            session_id: req.session_id.clone(),
            role: "assistant".to_string(),
            content: reply_text,
            meta: json!({ "aborted": aborted }),
            created_at: now_unix_ms(),
        };
        self.store.append_message(&assistant_msg)?;
        self.emit_event(
            Some(&req.session_id),
            "session.delta",
            json!({ "phase": "turn_complete", "message": assistant_msg, "status": next_status }),
        );

        self.get_session_detail(&req.session_id)
    }

    pub async fn request_permission(
        &self,
        session_id: &str,
        tool_name: &str,
        scope: &str,
    ) -> Result<(PermissionRecord, oneshot::Receiver<PermissionReply>), SessionError> {
        if self.store.get_session(session_id)?.is_none() {
            return Err(SessionError::NotFound(session_id.to_string()));
        }
        let rec = PermissionRecord {
            id: format!("perm_{}", Uuid::new_v4().simple()),
            session_id: session_id.to_string(),
            tool_name: tool_name.to_string(),
            scope: scope.to_string(),
            status: "pending".to_string(),
            decision: None,
            reason: None,
            created_at: now_unix_ms(),
            resolved_at: None,
        };
        self.store.upsert_permission(&rec)?;
        let (tx, rx) = oneshot::channel();
        self.pending_permissions
            .lock()
            .await
            .insert(rec.id.clone(), tx);
        self.emit_event(
            Some(session_id),
            "permission.ask",
            serde_json::to_value(&rec).unwrap_or_else(|_| json!({})),
        );
        Ok((rec, rx))
    }

    pub async fn reply_permission(
        &self,
        session_id: &str,
        perm_id: &str,
        reply: PermissionReply,
    ) -> Result<PermissionRecord, SessionError> {
        let mut perms = self.store.list_permissions(session_id)?;
        let mut target = perms
            .drain(..)
            .find(|p| p.id == perm_id)
            .ok_or_else(|| SessionError::PermissionNotFound(perm_id.to_string()))?;
        target.status = "resolved".to_string();
        target.decision = Some(reply.decision.clone());
        target.reason = reply.reason.clone();
        target.resolved_at = Some(now_unix_ms());
        self.store.upsert_permission(&target)?;
        if let Some(tx) = self.pending_permissions.lock().await.remove(perm_id) {
            let _ = tx.send(reply);
        }
        self.emit_event(
            Some(session_id),
            "session.delta",
            json!({ "phase": "permission_resolved", "permission": target }),
        );
        Ok(target)
    }

    pub async fn request_question(
        &self,
        session_id: &str,
        prompt: &str,
        options: Vec<String>,
    ) -> Result<(QuestionRecord, oneshot::Receiver<QuestionReply>), SessionError> {
        if self.store.get_session(session_id)?.is_none() {
            return Err(SessionError::NotFound(session_id.to_string()));
        }
        let rec = QuestionRecord {
            id: format!("q_{}", Uuid::new_v4().simple()),
            session_id: session_id.to_string(),
            prompt: prompt.to_string(),
            options,
            answers: Vec::new(),
            status: "pending".to_string(),
            created_at: now_unix_ms(),
            resolved_at: None,
        };
        self.store.upsert_question(&rec)?;
        let (tx, rx) = oneshot::channel();
        self.pending_questions
            .lock()
            .await
            .insert(rec.id.clone(), tx);
        self.emit_event(
            Some(session_id),
            "question.ask",
            serde_json::to_value(&rec).unwrap_or_else(|_| json!({})),
        );
        Ok((rec, rx))
    }

    pub async fn reply_question(
        &self,
        session_id: &str,
        question_id: &str,
        reply: QuestionReply,
    ) -> Result<QuestionRecord, SessionError> {
        let mut list = self.store.list_questions(session_id)?;
        let mut target = list
            .drain(..)
            .find(|q| q.id == question_id)
            .ok_or_else(|| SessionError::QuestionNotFound(question_id.to_string()))?;
        target.status = "resolved".to_string();
        target.answers = reply.answers.clone();
        target.resolved_at = Some(now_unix_ms());
        self.store.upsert_question(&target)?;
        if let Some(tx) = self.pending_questions.lock().await.remove(question_id) {
            let _ = tx.send(reply);
        }
        self.emit_event(
            Some(session_id),
            "session.delta",
            json!({ "phase": "question_resolved", "question": target }),
        );
        Ok(target)
    }

    pub fn list_cron_jobs(&self) -> Result<Vec<CronJobRecord>, SessionError> {
        Ok(self.store.list_cron_jobs()?)
    }

    pub fn upsert_cron_job(&self, job: &CronJobRecord) -> Result<(), SessionError> {
        Ok(self.store.upsert_cron_job(job)?)
    }
}
