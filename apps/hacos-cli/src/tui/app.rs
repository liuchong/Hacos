//! Three-pane Ratatui workspace renderer + L0–L5 telemetry header + composer footer.

use ratatui::Frame;
use ratatui::layout::{Constraint, Direction, Layout};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, List, ListItem, Paragraph, Wrap};

use super::dialogs::{render_permission_modal, render_question_modal};
use super::diff::render_diff;
use super::markdown::render_markdown;
use super::state::{ActivePanel, TuiState};

pub fn render_app(frame: &mut Frame<'_>, state: &TuiState) {
    let outer = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),
            Constraint::Min(8),
            Constraint::Length(5),
        ])
        .split(frame.area());

    render_header(frame, outer[0], state);

    let body = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Length(28), Constraint::Min(30)])
        .split(outer[1]);

    render_sessions_sidebar(frame, body[0], state);
    render_main_pane(frame, body[1], state);
    render_composer_footer(frame, outer[2], state);

    if let Some(perm) = &state.pending_permission {
        render_permission_modal(frame, perm);
    } else if let Some(q) = &state.pending_question {
        render_question_modal(frame, q);
    }
}

fn render_header(frame: &mut Frame<'_>, area: ratatui::layout::Rect, state: &TuiState) {
    let active_title = state
        .active_session()
        .map(|s| s.title.as_str())
        .unwrap_or("No Active Session");
    let telem_str = state
        .telemetry
        .as_ref()
        .map(|t| {
            format!(
                "L0–L5: {}/{} tok ({})",
                t.total_tokens, t.window_tokens, t.tier_summary
            )
        })
        .unwrap_or_else(|| "L0–L5: idle".to_string());

    let line = Line::from(vec![
        Span::styled(
            " HACOS ",
            Style::default()
                .fg(Color::Black)
                .bg(Color::Cyan)
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw(format!("  {}  ", active_title)),
        Span::styled(
            format!("[role:{} | mode:{} | model:{}]  ", state.role, state.mode, state.model),
            Style::default().fg(Color::Yellow),
        ),
        Span::styled(telem_str, Style::default().fg(Color::Green)),
    ]);

    let block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(Color::DarkGray))
        .title(" Workspace Control ");
    frame.render_widget(Paragraph::new(line).block(block), area);
}

fn render_sessions_sidebar(frame: &mut Frame<'_>, area: ratatui::layout::Rect, state: &TuiState) {
    let focused = state.active_panel == ActivePanel::Sessions;
    let items: Vec<ListItem<'static>> = if state.sessions.is_empty() {
        vec![ListItem::new(Line::from(Span::styled(
            "(no sessions)",
            Style::default().fg(Color::DarkGray),
        )))]
    } else {
        state
            .sessions
            .iter()
            .enumerate()
            .map(|(i, s)| {
                let marker = if i == state.active_session_idx { "▶ " } else { "  " };
                let style = if i == state.active_session_idx {
                    Style::default()
                        .fg(Color::Cyan)
                        .add_modifier(Modifier::BOLD)
                } else {
                    Style::default().fg(Color::White)
                };
                ListItem::new(Line::from(Span::styled(
                    format!("{marker}{} [{}]", s.title, s.status),
                    style,
                )))
            })
            .collect()
    };

    let block = Block::default()
        .title(" Sessions ")
        .borders(Borders::ALL)
        .border_style(Style::default().fg(if focused {
            Color::Cyan
        } else {
            Color::DarkGray
        }));
    frame.render_widget(List::new(items).block(block), area);
}

fn render_main_pane(frame: &mut Frame<'_>, area: ratatui::layout::Rect, state: &TuiState) {
    match state.active_panel {
        ActivePanel::Diff => {
            let lines = render_diff(&state.diff_text);
            let block = Block::default()
                .title(" Workspace Diff (Ctrl+D back) ")
                .borders(Borders::ALL)
                .border_style(Style::default().fg(Color::Yellow));
            let para = Paragraph::new(lines)
                .block(block)
                .scroll((state.scroll_offset, 0))
                .wrap(Wrap { trim: false });
            frame.render_widget(para, area);
        }
        ActivePanel::Chat | ActivePanel::Sessions => {
            let mut all_lines = Vec::new();
            for msg in &state.messages {
                let (badge, color) = if msg.role == "user" {
                    ("YOU", Color::Blue)
                } else {
                    ("HACOS", Color::Green)
                };
                all_lines.push(Line::from(Span::styled(
                    format!("── {badge} ─────────────────────────────────"),
                    Style::default().fg(color).add_modifier(Modifier::BOLD),
                )));
                all_lines.extend(render_markdown(&msg.content));
                all_lines.push(Line::from(String::new()));
            }
            if all_lines.is_empty() {
                all_lines.push(Line::from(Span::styled(
                    "Type a prompt below and press Enter to begin.",
                    Style::default().fg(Color::DarkGray),
                )));
            }
            let focused = state.active_panel == ActivePanel::Chat;
            let block = Block::default()
                .title(" Timeline ")
                .borders(Borders::ALL)
                .border_style(Style::default().fg(if focused {
                    Color::Cyan
                } else {
                    Color::DarkGray
                }));
            let para = Paragraph::new(all_lines)
                .block(block)
                .scroll((state.scroll_offset, 0))
                .wrap(Wrap { trim: false });
            frame.render_widget(para, area);
        }
    }
}

fn render_composer_footer(frame: &mut Frame<'_>, area: ratatui::layout::Rect, state: &TuiState) {
    let lines = vec![
        Line::from(vec![
            Span::styled("> ", Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD)),
            Span::raw(state.draft_input.clone()),
            Span::styled("_", Style::default().fg(Color::DarkGray)),
        ]),
        Line::from(Span::styled(
            format!(
                "{}   |   [Enter] Send  [Ctrl+D] Diff  [Shift+Tab] Mode  [Tab] Focus  [Ctrl+Q] Quit",
                state.status_message
            ),
            Style::default().fg(Color::DarkGray),
        )),
    ];
    let block = Block::default()
        .title(" Prompt Composer ")
        .borders(Borders::ALL)
        .border_style(Style::default().fg(Color::DarkGray));
    frame.render_widget(Paragraph::new(lines).block(block), area);
}
