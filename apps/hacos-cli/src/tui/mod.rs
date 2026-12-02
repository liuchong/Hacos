//! Interactive Ratatui terminal interface for `hacos`.

pub mod app;
pub mod dialogs;
pub mod diff;
pub mod keybinds;
pub mod markdown;
pub mod state;

use std::io;
use std::time::Duration;

use anyhow::Result;
use crossterm::event::{self, Event};
use crossterm::execute;
use crossterm::terminal::{
    EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode,
};
use domain_proto::generated_api::{PermissionReply, QuestionReply, TurnRequest};
use ratatui::Terminal;
use ratatui::backend::CrosstermBackend;

use crate::client::HacosApiClient;
use state::{TuiAction, TuiMessageItem, TuiSessionItem, TuiState, TuiTelemetryBar};

pub fn load_initial_state(client_sessions: Vec<serde_json::Value>) -> TuiState {
    let mut state = TuiState::default();
    for v in client_sessions {
        let id = v["id"].as_str().unwrap_or("").to_string();
        if id.is_empty() {
            continue;
        }
        state.sessions.push(TuiSessionItem {
            id,
            title: v["title"].as_str().unwrap_or("Session").to_string(),
            role: v["role"].as_str().unwrap_or("builder").to_string(),
            mode: v["mode"].as_str().unwrap_or("build").to_string(),
            status: v["status"].as_str().unwrap_or("idle").to_string(),
        });
    }
    state
}

pub async fn run_interactive_tui(
    client: Option<HacosApiClient>,
    initial_session: Option<String>,
) -> Result<()> {
    let mut state = TuiState::default();
    if let Some(ref c) = client {
        if let Ok(sessions) = c.list_sessions().await {
            state = load_initial_state(sessions);
        }
        if let Some(target_sid) = initial_session.as_deref()
            && let Some(pos) = state.sessions.iter().position(|s| s.id == target_sid)
        {
            state.active_session_idx = pos;
        }
        if let Some(active) = state.active_session().map(|s| s.id.clone())
            && let Ok(detail) = c.get_session(&active).await
        {
            hydrate_detail(&mut state, &detail);
        }
    }

    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    let run_res = run_loop(&mut terminal, &mut state, client.as_ref()).await;

    let _ = disable_raw_mode();
    let _ = execute!(terminal.backend_mut(), LeaveAlternateScreen);
    let _ = terminal.show_cursor();
    run_res
}

fn hydrate_detail(state: &mut TuiState, detail: &serde_json::Value) {
    state.messages.clear();
    if let Some(arr) = detail.get("messages").and_then(|v| v.as_array()) {
        for m in arr {
            state.messages.push(TuiMessageItem {
                role: m["role"].as_str().unwrap_or("assistant").to_string(),
                content: m["content"].as_str().unwrap_or("").to_string(),
            });
        }
    }
    if let Some(telem) = detail.get("telemetry").filter(|v| !v.is_null()) {
        let total = telem["total_tokens"].as_u64().unwrap_or(0);
        let window = telem["window_tokens"].as_u64().unwrap_or(128_000);
        state.telemetry = Some(TuiTelemetryBar {
            total_tokens: total,
            window_tokens: window,
            tier_summary: format!("{} tiers", telem["tiers"].as_array().map(Vec::len).unwrap_or(0)),
        });
    }
}

async fn run_loop<B: ratatui::backend::Backend>(
    terminal: &mut Terminal<B>,
    state: &mut TuiState,
    client: Option<&HacosApiClient>,
) -> Result<()> {
    while !state.should_quit {
        terminal.draw(|f| app::render_app(f, state))?;
        if event::poll(Duration::from_millis(120))?
            && let Event::Key(key) = event::read()?
            && let Some(action) = keybinds::map_key_event(state, key)
        {
            let submitted = matches!(action, TuiAction::SubmitDraft);
            let perm_modal = state.pending_permission.clone();
            let q_modal = state.pending_question.clone();
            state.apply(action.clone());

            if submitted
                && let (Some(c), Some(prompt)) = (client, state.submitted_prompts.last().cloned())
            {
                let sid = if let Some(active) = state.active_session() {
                    active.id.clone()
                } else {
                    let created = c
                        .create_session(None, Some("TUI Session"), &state.role, &state.mode)
                        .await?;
                    let new_id = created["id"].as_str().unwrap_or("").to_string();
                    state.sessions.insert(
                        0,
                        TuiSessionItem {
                            id: new_id.clone(),
                            title: "TUI Session".to_string(),
                            role: state.role.clone(),
                            mode: state.mode.clone(),
                            status: "idle".to_string(),
                        },
                    );
                    state.active_session_idx = 0;
                    new_id
                };
                if let Ok(detail) = c
                    .prompt_session(&TurnRequest {
                        session_id: sid,
                        prompt,
                        model_id: Some(state.model.clone()),
                        provider_id: None,
                        mode: Some(state.mode.clone()),
                    })
                    .await
                {
                    hydrate_detail(state, &detail);
                }
            }

            if let (Some(c), Some(perm), Some((_id, dec))) =
                (client, perm_modal, state.last_permission_decision.take())
            {
                let _ = c
                    .reply_permission(
                        &perm.session_id,
                        &perm.perm_id,
                        &PermissionReply {
                            decision: dec,
                            remember_scope: None,
                            reason: None,
                        },
                    )
                    .await;
            }

            if let (Some(c), Some(q), Some((_qid, ans))) =
                (client, q_modal, state.last_question_answer.take())
            {
                let _ = c
                    .reply_question(
                        &q.session_id,
                        &q.question_id,
                        &QuestionReply { answers: vec![ans] },
                    )
                    .await;
            }
        }
    }
    Ok(())
}
