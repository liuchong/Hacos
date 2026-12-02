//! Pure reducer state and transitions for the Hacos terminal workspace UI.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActivePanel {
    Chat,
    Diff,
    Sessions,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TuiSessionItem {
    pub id: String,
    pub title: String,
    pub role: String,
    pub mode: String,
    pub status: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TuiMessageItem {
    pub role: String,
    pub content: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TuiTelemetryBar {
    pub total_tokens: u64,
    pub window_tokens: u64,
    pub tier_summary: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingPermissionModal {
    pub perm_id: String,
    pub session_id: String,
    pub tool_name: String,
    pub scope: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingQuestionModal {
    pub question_id: String,
    pub session_id: String,
    pub prompt: String,
    pub options: Vec<String>,
    pub selected_idx: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TuiAction {
    NextSession,
    PrevSession,
    SelectSession(usize),
    CycleFocus,
    CycleMode,
    ToggleDiff,
    ScrollUp(u16),
    ScrollDown(u16),
    InsertChar(char),
    Backspace,
    InsertNewline,
    SubmitDraft,
    AppendAssistantDelta(String),
    PushMessage(TuiMessageItem),
    SetTelemetry(TuiTelemetryBar),
    OpenPermission(PendingPermissionModal),
    ResolvePermission { decision: String },
    OpenQuestion(PendingQuestionModal),
    QuestionMove(isize),
    ConfirmQuestion,
    Quit,
}

#[derive(Debug, Clone)]
pub struct TuiState {
    pub sessions: Vec<TuiSessionItem>,
    pub active_session_idx: usize,
    pub messages: Vec<TuiMessageItem>,
    pub diff_text: String,
    pub draft_input: String,
    pub mode: String,
    pub role: String,
    pub model: String,
    pub active_panel: ActivePanel,
    pub telemetry: Option<TuiTelemetryBar>,
    pub pending_permission: Option<PendingPermissionModal>,
    pub pending_question: Option<PendingQuestionModal>,
    pub status_message: String,
    pub scroll_offset: u16,
    pub submitted_prompts: Vec<String>,
    pub last_permission_decision: Option<(String, String)>,
    pub last_question_answer: Option<(String, String)>,
    pub should_quit: bool,
}

impl Default for TuiState {
    fn default() -> Self {
        Self {
            sessions: Vec::new(),
            active_session_idx: 0,
            messages: Vec::new(),
            diff_text: String::new(),
            draft_input: String::new(),
            mode: "build".to_string(),
            role: "builder".to_string(),
            model: "default".to_string(),
            active_panel: ActivePanel::Chat,
            telemetry: None,
            pending_permission: None,
            pending_question: None,
            status_message: "Connected to hacosd".to_string(),
            scroll_offset: 0,
            submitted_prompts: Vec::new(),
            last_permission_decision: None,
            last_question_answer: None,
            should_quit: false,
        }
    }
}

impl TuiState {
    pub fn active_session(&self) -> Option<&TuiSessionItem> {
        self.sessions.get(self.active_session_idx)
    }

    pub fn apply(&mut self, action: TuiAction) {
        match action {
            TuiAction::NextSession => {
                if !self.sessions.is_empty() {
                    self.active_session_idx = (self.active_session_idx + 1) % self.sessions.len();
                    self.scroll_offset = 0;
                }
            }
            TuiAction::PrevSession => {
                if !self.sessions.is_empty() {
                    self.active_session_idx = if self.active_session_idx == 0 {
                        self.sessions.len() - 1
                    } else {
                        self.active_session_idx - 1
                    };
                    self.scroll_offset = 0;
                }
            }
            TuiAction::SelectSession(idx) => {
                if idx < self.sessions.len() {
                    self.active_session_idx = idx;
                    self.scroll_offset = 0;
                }
            }
            TuiAction::CycleFocus => {
                self.active_panel = match self.active_panel {
                    ActivePanel::Chat => ActivePanel::Diff,
                    ActivePanel::Diff => ActivePanel::Sessions,
                    ActivePanel::Sessions => ActivePanel::Chat,
                };
            }
            TuiAction::CycleMode => {
                self.mode = match self.mode.as_str() {
                    "build" => "plan".to_string(),
                    "plan" => "review".to_string(),
                    _ => "build".to_string(),
                };
                self.status_message = format!("Mode switched to {}", self.mode);
            }
            TuiAction::ToggleDiff => {
                self.active_panel = if self.active_panel == ActivePanel::Diff {
                    ActivePanel::Chat
                } else {
                    ActivePanel::Diff
                };
            }
            TuiAction::ScrollUp(n) => {
                self.scroll_offset = self.scroll_offset.saturating_sub(n);
            }
            TuiAction::ScrollDown(n) => {
                self.scroll_offset = self.scroll_offset.saturating_add(n);
            }
            TuiAction::InsertChar(ch) => {
                self.draft_input.push(ch);
            }
            TuiAction::Backspace => {
                let _ = self.draft_input.pop();
            }
            TuiAction::InsertNewline => {
                self.draft_input.push('\n');
            }
            TuiAction::SubmitDraft => {
                let trimmed = self.draft_input.trim().to_string();
                if !trimmed.is_empty() {
                    self.draft_input.clear();
                    self.submitted_prompts.push(trimmed.clone());
                    self.messages.push(TuiMessageItem {
                        role: "user".to_string(),
                        content: trimmed,
                    });
                }
            }
            TuiAction::AppendAssistantDelta(delta) => {
                if let Some(last) = self.messages.last_mut()
                    && last.role == "assistant"
                {
                    last.content.push_str(&delta);
                    return;
                }
                self.messages.push(TuiMessageItem {
                    role: "assistant".to_string(),
                    content: delta,
                });
            }
            TuiAction::PushMessage(msg) => {
                self.messages.push(msg);
            }
            TuiAction::SetTelemetry(t) => {
                self.telemetry = Some(t);
            }
            TuiAction::OpenPermission(perm) => {
                self.pending_permission = Some(perm);
            }
            TuiAction::ResolvePermission { decision } => {
                if let Some(perm) = self.pending_permission.take() {
                    self.last_permission_decision = Some((perm.perm_id, decision.clone()));
                    self.status_message = format!("Permission {decision}");
                }
            }
            TuiAction::OpenQuestion(q) => {
                self.pending_question = Some(q);
            }
            TuiAction::QuestionMove(delta) => {
                if let Some(q) = self.pending_question.as_mut()
                    && !q.options.is_empty()
                {
                    let len = q.options.len() as isize;
                    let next = (q.selected_idx as isize + delta).rem_euclid(len);
                    q.selected_idx = next as usize;
                }
            }
            TuiAction::ConfirmQuestion => {
                if let Some(q) = self.pending_question.take() {
                    let answer = q
                        .options
                        .get(q.selected_idx)
                        .cloned()
                        .unwrap_or_default();
                    self.last_question_answer = Some((q.question_id, answer.clone()));
                    self.status_message = format!("Answered: {answer}");
                }
            }
            TuiAction::Quit => {
                self.should_quit = true;
            }
        }
    }
}
