//! Runs resumable tool-using turns with server-owned execution profiles.

mod persistence;
mod profile;

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex as SyncMutex, Weak},
    time::Duration,
};

use agent_protocol::{
    ApprovalDecision, ApprovalId, CancellationReason, ChatScope, ItemKind, SessionId, Submission,
    SubmissionOp, ToolCall, ToolResult, TurnEvent, TurnEventRecord, TurnId, WorkspacePolicy,
};
use futures_util::StreamExt;
use llm_gateway::{CompletionRequest, ModelGateway, ProviderError, ProviderEvent};
use serde_json::json;
use thiserror::Error;
use tokio::sync::{Mutex, broadcast, mpsc, oneshot, watch};
use tool_runtime::{ToolContext, ToolExecutor, TurnDiffTracker};
use uuid::Uuid;

use persistence::{SessionState, now_ms};

pub use persistence::{CheckpointStore, RolloutStore, SessionRepair};
pub use profile::{
    ContextCompactor, ExecutionProfile, ExecutionProfileRegistry, GuardianReviewer,
    L1SafetyInvariants, LoopGuard, MutationPolicy, PromptAssembler, RequestContext,
    RoleDagCoordinator, RoleNode,
};

const SESSION_TTL_MS: u64 = 30 * 60 * 1000;
const MAX_TURNS: usize = 40;
const MAX_INPUT_BYTES: usize = 64 * 1024;
const MAX_DIFF_BYTES: usize = 1024 * 1024;

#[derive(Debug, Error)]
pub enum EngineError {
    #[error("unknown or invalid execution profile")]
    InvalidProfile,
    #[error("unknown or invalid session binding")]
    InvalidSession,
    #[error("session limit reached")]
    SessionLimit,
    #[error("another turn is running")]
    Busy,
    #[error("turn does not accept this input")]
    StaleTurn,
    #[error("turn input is empty or too large")]
    InvalidInput,
    #[error("approval is no longer pending")]
    StaleApproval,
    #[error("tool is outside execution policy")]
    ToolDenied,
    #[error("automatic protection stopped a repeated tool loop")]
    LoopDetected,
    #[error("model round or tool call limit reached")]
    TurnLimit,
    #[error("role dependency graph is invalid")]
    InvalidRoles,
    #[error("cannot load skills for this chat")]
    Skills,
    #[error("turn was cancelled")]
    Cancelled(CancellationReason),
    #[error("provider failure: {0}")]
    Provider(#[from] ProviderError),
    #[error("cannot update runtime storage")]
    Storage,
    #[error("stored turn sequence is invalid")]
    DamagedRollout,
}

struct ActiveTurn {
    id: TurnId,
    messages: mpsc::Sender<String>,
    cancellation: watch::Sender<Option<CancellationReason>>,
    approvals: SyncMutex<HashMap<ApprovalId, oneshot::Sender<ApprovalDecision>>>,
}

pub struct LiveSteerHandle(Weak<ActiveTurn>);

impl LiveSteerHandle {
    pub fn steer(&self, text: String) -> Result<(), EngineError> {
        check_text(&text)?;
        self.0
            .upgrade()
            .ok_or(EngineError::StaleTurn)?
            .messages
            .try_send(text)
            .map_err(|_| EngineError::StaleTurn)
    }

    pub fn cancel(&self, reason: CancellationReason) -> Result<(), EngineError> {
        self.0
            .upgrade()
            .ok_or(EngineError::StaleTurn)?
            .cancellation
            .send(Some(reason))
            .map_err(|_| EngineError::StaleTurn)
    }

    pub fn approve(&self, id: ApprovalId, decision: ApprovalDecision) -> Result<(), EngineError> {
        let turn = self.0.upgrade().ok_or(EngineError::StaleTurn)?;
        turn.approvals
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&id)
            .ok_or(EngineError::StaleApproval)?
            .send(decision)
            .map_err(|_| EngineError::StaleApproval)
    }
}

pub struct AgentSession {
    id: SessionId,
    workspace: WorkspacePolicy,
    chat: ChatScope,
    profile: Arc<ExecutionProfile>,
    state: Mutex<SessionState>,
    active: SyncMutex<Option<Arc<ActiveTurn>>>,
    events: broadcast::Sender<TurnEventRecord>,
}

impl AgentSession {
    pub fn id(&self) -> &SessionId {
        &self.id
    }

    pub fn subscribe(&self) -> broadcast::Receiver<TurnEventRecord> {
        self.events.subscribe()
    }

    pub fn live(&self, id: TurnId) -> Result<LiveSteerHandle, EngineError> {
        self.active
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .filter(|turn| turn.id == id)
            .map(|turn| LiveSteerHandle(Arc::downgrade(turn)))
            .ok_or(EngineError::StaleTurn)
    }
}

struct TurnSlot<'a> {
    session: &'a AgentSession,
    id: TurnId,
}

impl Drop for TurnSlot<'_> {
    fn drop(&mut self) {
        let mut active = self
            .session
            .active
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if active.as_ref().is_some_and(|turn| turn.id == self.id) {
            active.take();
        }
    }
}

pub struct AgentEngine {
    profiles: ExecutionProfileRegistry,
    sessions: Mutex<HashMap<SessionId, Weak<AgentSession>>>,
    gateway: Arc<ModelGateway>,
    tools: Arc<ToolExecutor>,
    rollout: RolloutStore,
    checkpoints: CheckpointStore,
    approval_timeout: Duration,
    skills: Option<Arc<skill_engine::SkillEngine>>,
}

impl AgentEngine {
    pub fn new(
        profiles: ExecutionProfileRegistry,
        gateway: Arc<ModelGateway>,
        tools: Arc<ToolExecutor>,
        rollout: RolloutStore,
        checkpoints: CheckpointStore,
        approval_timeout: Duration,
    ) -> Self {
        Self {
            profiles,
            sessions: Mutex::default(),
            gateway,
            tools,
            rollout,
            checkpoints,
            approval_timeout,
            skills: None,
        }
    }

    pub fn with_skills(mut self, skills: Arc<skill_engine::SkillEngine>) -> Self {
        self.skills = Some(skills);
        self
    }

    pub async fn open_session(
        &self,
        id: SessionId,
        profile_name: &str,
        mut workspace: WorkspacePolicy,
        chat: ChatScope,
    ) -> Result<Arc<AgentSession>, EngineError> {
        if id.0.trim().is_empty() || id.0.len() > 256 {
            return Err(EngineError::InvalidSession);
        }
        let profile = self.profiles.get(profile_name)?;
        workspace.sandbox = profile.sandbox;
        workspace.root = tokio::fs::canonicalize(&workspace.root)
            .await
            .map_err(|_| EngineError::InvalidSession)?;
        if !workspace.root.is_dir() {
            return Err(EngineError::InvalidSession);
        }
        let mut sessions = self.sessions.lock().await;
        sessions.retain(|_, session| session.strong_count() > 0);
        if let Some(session) = sessions.get(&id).and_then(Weak::upgrade) {
            if session.profile.name != profile_name
                || session.workspace != workspace
                || session.chat != chat
            {
                return Err(EngineError::InvalidSession);
            }
            return Ok(session);
        }
        self.rollout
            .bind(&id, profile_name, &workspace, &chat)
            .await?;
        let events = self.rollout.recover(&id).await?;
        let mut state = self
            .checkpoints
            .load(&id)
            .await
            .filter(|state| {
                usize::try_from(state.seq)
                    .ok()
                    .is_some_and(|seq| seq <= events.len())
            })
            .unwrap_or_default();
        let seq = state.seq;
        for event in events.iter().filter(|event| event.seq > seq) {
            state.record(event)?;
        }
        let (sender, _) = broadcast::channel(128);
        let session = Arc::new(AgentSession {
            id: id.clone(),
            workspace,
            chat,
            profile,
            state: Mutex::new(state),
            active: SyncMutex::default(),
            events: sender,
        });
        {
            let mut state = session.state.lock().await;
            if let Some(interrupted) = state.running {
                self.repair(&session, &mut state, interrupted).await?;
                self.emit(
                    &session,
                    &mut state,
                    interrupted,
                    TurnEvent::Cancelled {
                        reason: CancellationReason::Shutdown,
                    },
                )
                .await?;
            }
        }
        sessions.insert(id, Arc::downgrade(&session));
        Ok(session)
    }

    pub async fn replay(
        &self,
        session: &AgentSession,
        after: u64,
    ) -> Result<Vec<TurnEventRecord>, EngineError> {
        self.rollout.replay(&session.id, after).await
    }

    pub async fn submit(
        &self,
        session: &AgentSession,
        submission: Submission,
        context: RequestContext,
    ) -> Result<(), EngineError> {
        if submission.session_id != session.id {
            return Err(EngineError::InvalidSession);
        }
        match submission.operation {
            SubmissionOp::Start {
                turn_id,
                profile,
                text,
            } => {
                if profile != session.profile.name {
                    return Err(EngineError::InvalidProfile);
                }
                self.run_turn(session, turn_id, text, context).await
            }
            SubmissionOp::Steer { turn_id, text } => session.live(turn_id)?.steer(text),
            SubmissionOp::Cancel { turn_id, reason } => session.live(turn_id)?.cancel(reason),
            SubmissionOp::Approve {
                turn_id,
                approval_id,
                decision,
            } => session.live(turn_id)?.approve(approval_id, decision),
        }
    }

    pub async fn run_turn(
        &self,
        session: &AgentSession,
        id: TurnId,
        text: String,
        mut context: RequestContext,
    ) -> Result<(), EngineError> {
        check_text(&text)?;
        if let Some(skills) = &self.skills {
            for skill in skills
                .select_mentions(&session.chat, &text)
                .await
                .map_err(|_| EngineError::Skills)?
            {
                context.skills.push(format!(
                    "{}: {}\n{}",
                    skill.name, skill.description, skill.body
                ));
            }
        }
        let (messages, steer) = mpsc::channel(8);
        let (cancellation, cancel) = watch::channel(None);
        let turn = Arc::new(ActiveTurn {
            id,
            messages,
            cancellation,
            approvals: SyncMutex::default(),
        });
        {
            let mut active = session
                .active
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if active.is_some() {
                return Err(EngineError::Busy);
            }
            *active = Some(Arc::clone(&turn));
        }
        let _slot = TurnSlot { session, id };
        let mut state = session.state.lock().await;
        if state.turns.len() >= MAX_TURNS
            || (!state.turns.is_empty()
                && now_ms().saturating_sub(state.last_activity) > SESSION_TTL_MS)
        {
            return Err(EngineError::SessionLimit);
        }
        if let Some(interrupted) = state.running {
            self.repair(session, &mut state, interrupted).await?;
            self.emit(
                session,
                &mut state,
                interrupted,
                TurnEvent::Cancelled {
                    reason: CancellationReason::Shutdown,
                },
            )
            .await?;
        }
        if state.turns.contains(&id) {
            return Err(EngineError::StaleTurn);
        }
        self.emit(
            session,
            &mut state,
            id,
            TurnEvent::Started {
                profile: session.profile.name.clone(),
            },
        )
        .await?;
        self.emit(
            session,
            &mut state,
            id,
            TurnEvent::ItemAdded {
                item: ItemKind::UserMessage(text),
            },
        )
        .await?;
        let tool_context = ToolContext {
            session: session.id.clone(),
            chat: session.chat.clone(),
            workspace: session.workspace.clone(),
            allowed_tools: Arc::clone(&session.profile.allowed_tools),
        };
        let mut runner = TurnRunner {
            engine: self,
            session,
            state: &mut state,
            turn,
            steer,
            cancel,
            tool_context,
            diff: TurnDiffTracker::default(),
        };
        let outcome = runner.run(context).await;
        let diff = runner.diff.unified_diff();
        drop(runner);
        self.repair(session, &mut state, id).await?;
        if !diff.is_empty() {
            let diff = if diff.len() > MAX_DIFF_BYTES {
                let end = diff.floor_char_boundary(MAX_DIFF_BYTES);
                format!("{}\n[diff truncated]", &diff[..end])
            } else {
                diff
            };
            self.emit(
                session,
                &mut state,
                id,
                TurnEvent::WorkspaceChanged { diff },
            )
            .await?;
        }
        let terminal = match &outcome {
            Ok(()) => TurnEvent::Completed,
            Err(EngineError::Cancelled(reason)) => TurnEvent::Cancelled {
                reason: reason.clone(),
            },
            Err(error) => TurnEvent::Failed {
                message: error.to_string(),
            },
        };
        self.emit(session, &mut state, id, terminal).await?;
        self.checkpoints.save(&session.id, &state).await?;
        outcome
    }

    async fn emit(
        &self,
        session: &AgentSession,
        state: &mut SessionState,
        id: TurnId,
        event: TurnEvent,
    ) -> Result<(), EngineError> {
        let record = TurnEventRecord {
            session_id: session.id.clone(),
            turn_id: id,
            seq: state.seq + 1,
            at_unix_ms: now_ms(),
            event,
        };
        self.rollout.append(&record).await?;
        state.record(&record)?;
        let _ = session.events.send(record);
        Ok(())
    }

    async fn repair(
        &self,
        session: &AgentSession,
        state: &mut SessionState,
        id: TurnId,
    ) -> Result<(), EngineError> {
        for result in SessionRepair::missing_results(&state.history) {
            self.emit(
                session,
                state,
                id,
                TurnEvent::ItemAdded {
                    item: ItemKind::ToolResult(result),
                },
            )
            .await?;
        }
        Ok(())
    }
}

fn check_text(text: &str) -> Result<(), EngineError> {
    if text.trim().is_empty() || text.len() > MAX_INPUT_BYTES {
        Err(EngineError::InvalidInput)
    } else {
        Ok(())
    }
}

async fn cancelled(
    receiver: &mut watch::Receiver<Option<CancellationReason>>,
) -> CancellationReason {
    loop {
        if let Some(reason) = receiver.borrow_and_update().clone() {
            return reason;
        }
        if receiver.changed().await.is_err() {
            return CancellationReason::Shutdown;
        }
    }
}

struct TurnRunner<'a> {
    engine: &'a AgentEngine,
    session: &'a AgentSession,
    state: &'a mut SessionState,
    turn: Arc<ActiveTurn>,
    steer: mpsc::Receiver<String>,
    cancel: watch::Receiver<Option<CancellationReason>>,
    tool_context: ToolContext,
    diff: TurnDiffTracker,
}

impl TurnRunner<'_> {
    async fn emit(&mut self, event: TurnEvent) -> Result<(), EngineError> {
        self.engine
            .emit(self.session, self.state, self.turn.id, event)
            .await
    }

    async fn add(&mut self, item: ItemKind) -> Result<(), EngineError> {
        self.emit(TurnEvent::ItemAdded { item }).await
    }

    async fn steer(&mut self, text: String) -> Result<(), EngineError> {
        self.emit(TurnEvent::Steered).await?;
        self.add(ItemKind::UserMessage(text)).await
    }

    async fn run(&mut self, context: RequestContext) -> Result<(), EngineError> {
        let profile = Arc::clone(&self.session.profile);
        let (system, context) = PromptAssembler::assemble(&profile, &context);
        if system.len().saturating_add(context.len()) >= profile.context_bytes {
            return Err(EngineError::InvalidInput);
        }
        let mut loop_guard = LoopGuard::default();
        let mut tool_count = 0;
        let mut used_call_ids: HashSet<_> = self
            .state
            .history
            .iter()
            .filter_map(|item| {
                if let ItemKind::ToolCall(call) = item {
                    Some(call.call_id.clone())
                } else {
                    None
                }
            })
            .collect();
        'rounds: for _ in 0..profile.max_model_rounds {
            while let Ok(text) = self.steer.try_recv() {
                self.steer(text).await?;
            }
            if let Some((removed_items, summary)) =
                ContextCompactor::compact(&self.state.history, profile.context_bytes)
            {
                self.emit(TurnEvent::ContextCompacted {
                    removed_items,
                    summary,
                })
                .await?;
            }
            let request = CompletionRequest {
                system: system.clone(),
                context: context.clone(),
                history: self.state.history.clone(),
                tools: self.engine.tools.registry().definitions(&self.tool_context),
                max_output_tokens: profile.max_output_tokens,
            };
            let mut stream = self.engine.gateway.stream_completion(request);
            let mut assistant = String::new();
            let mut calls = Vec::new();
            loop {
                let event = tokio::select! {
                    biased;
                    reason = cancelled(&mut self.cancel) => return Err(EngineError::Cancelled(reason)),
                    steer = self.steer.recv() => {
                        if let Some(text) = steer { self.steer(text).await?; }
                        continue 'rounds;
                    }
                    event = stream.next() => event.ok_or(ProviderError::Protocol)??,
                };
                match event {
                    ProviderEvent::Text(text) => {
                        if assistant.len().saturating_add(text.len()) > MAX_INPUT_BYTES {
                            return Err(EngineError::TurnLimit);
                        }
                        assistant.push_str(&text);
                        self.emit(TurnEvent::Delta { text }).await?;
                    }
                    ProviderEvent::Tool(call) => {
                        tool_count += 1;
                        if tool_count > profile.max_tool_calls {
                            return Err(EngineError::TurnLimit);
                        }
                        if !used_call_ids.insert(call.call_id.clone()) {
                            return Err(ProviderError::Protocol.into());
                        }
                        loop_guard.record(&call)?;
                        calls.push(call);
                    }
                    ProviderEvent::Usage(usage) => self.emit(TurnEvent::Usage { usage }).await?,
                    ProviderEvent::End => break,
                }
            }
            if !assistant.is_empty() {
                self.add(ItemKind::AssistantMessage(assistant)).await?;
            }
            if calls.is_empty() {
                if let Ok(text) = self.steer.try_recv() {
                    self.steer(text).await?;
                    continue;
                }
                return Ok(());
            }
            for call in &calls {
                self.add(ItemKind::ToolCall(call.clone())).await?;
            }
            for call in calls {
                let reason = self.cancel.borrow().clone();
                if let Some(reason) = reason {
                    return Err(EngineError::Cancelled(reason));
                }
                let result = self.execute(call).await?;
                self.add(ItemKind::ToolResult(result)).await?;
            }
        }
        Err(EngineError::TurnLimit)
    }

    async fn execute(&mut self, call: ToolCall) -> Result<ToolResult, EngineError> {
        let call_id = call.call_id.clone();
        let access = self
            .engine
            .tools
            .registry()
            .access(&self.tool_context, &call.name);
        let access = match access {
            Ok(access) => access,
            Err(_) => return Ok(failed(call_id, "tool is outside execution policy")),
        };
        let approval = GuardianReviewer::requires_approval(
            &self.session.profile,
            &self.session.workspace,
            &call,
            access,
        );
        match approval {
            Ok(true) => match self.request_approval(&call).await? {
                ApprovalDecision::AllowOnce => {}
                ApprovalDecision::Deny { .. } => {
                    return Ok(failed(call_id, "tool approval denied"));
                }
                ApprovalDecision::CancelTurn => {
                    return Err(EngineError::Cancelled(CancellationReason::User));
                }
            },
            Ok(false) => {}
            Err(_) => return Ok(failed(call_id, "tool is outside execution policy")),
        }
        match self
            .engine
            .tools
            .invoke(&self.tool_context, call, true)
            .await
        {
            Ok((result, changes)) => {
                self.diff.record(changes);
                Ok(result)
            }
            Err(error) => Ok(failed(call_id, &error.to_string())),
        }
    }

    async fn request_approval(&mut self, call: &ToolCall) -> Result<ApprovalDecision, EngineError> {
        let approval_id = ApprovalId(Uuid::new_v4());
        let (send, mut receive) = oneshot::channel();
        self.turn
            .approvals
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(approval_id, send);
        self.emit(TurnEvent::ApprovalRequested {
            approval_id,
            call_id: call.call_id.clone(),
            summary: call.name.clone(),
        })
        .await?;
        let decision = tokio::select! {
            reason = cancelled(&mut self.cancel) => return Err(EngineError::Cancelled(reason)),
            result = tokio::time::timeout(self.engine.approval_timeout, &mut receive) => {
                result.ok().and_then(Result::ok).unwrap_or_else(|| ApprovalDecision::Deny { reason: "approval expired".into() })
            }
        };
        self.turn
            .approvals
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&approval_id);
        self.emit(TurnEvent::ApprovalResolved {
            approval_id,
            decision: decision.clone(),
        })
        .await?;
        Ok(decision)
    }
}

fn failed(call_id: String, message: &str) -> ToolResult {
    ToolResult {
        call_id,
        output: json!({"error": message}),
        failed: true,
    }
}
