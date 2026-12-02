//! Modal approval & interactive question overlay renderers for Ratatui.

use ratatui::Frame;
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Clear, Paragraph, Wrap};

use super::state::{PendingPermissionModal, PendingQuestionModal};

pub fn centered_rect(percent_x: u16, percent_y: u16, area: Rect) -> Rect {
    let vert = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Percentage((100 - percent_y) / 2),
            Constraint::Percentage(percent_y),
            Constraint::Percentage((100 - percent_y) / 2),
        ])
        .split(area);
    Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Percentage((100 - percent_x) / 2),
            Constraint::Percentage(percent_x),
            Constraint::Percentage((100 - percent_x) / 2),
        ])
        .split(vert[1])[1]
}

pub fn render_permission_modal(frame: &mut Frame<'_>, perm: &PendingPermissionModal) {
    let area = centered_rect(64, 34, frame.area());
    frame.render_widget(Clear, area);
    let block = Block::default()
        .title(" Permission Required ")
        .borders(Borders::ALL)
        .border_style(Style::default().fg(Color::Yellow));
    let lines = vec![
        Line::from(vec![
            Span::styled("Tool: ", Style::default().add_modifier(Modifier::BOLD)),
            Span::raw(perm.tool_name.clone()),
        ]),
        Line::from(vec![
            Span::styled("Scope: ", Style::default().add_modifier(Modifier::BOLD)),
            Span::styled(perm.scope.clone(), Style::default().fg(Color::LightRed)),
        ]),
        Line::from(String::new()),
        Line::from(Span::styled(
            "[a] Allow once   [s] Allow session   [d] Deny",
            Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD),
        )),
    ];
    let para = Paragraph::new(lines).block(block).wrap(Wrap { trim: false });
    frame.render_widget(para, area);
}

pub fn render_question_modal(frame: &mut Frame<'_>, q: &PendingQuestionModal) {
    let area = centered_rect(64, 42, frame.area());
    frame.render_widget(Clear, area);
    let block = Block::default()
        .title(" Question ")
        .borders(Borders::ALL)
        .border_style(Style::default().fg(Color::Cyan));
    let mut lines = vec![
        Line::from(Span::styled(
            q.prompt.clone(),
            Style::default().add_modifier(Modifier::BOLD),
        )),
        Line::from(String::new()),
    ];
    for (idx, opt) in q.options.iter().enumerate() {
        let selected = idx == q.selected_idx;
        let prefix = if selected { "▶ " } else { "  " };
        let style = if selected {
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD)
        } else {
            Style::default().fg(Color::White)
        };
        lines.push(Line::from(Span::styled(format!("{prefix}{opt}"), style)));
    }
    lines.push(Line::from(String::new()));
    lines.push(Line::from(Span::styled(
        "[↑/↓] Move   [Enter] Confirm",
        Style::default().fg(Color::DarkGray),
    )));
    let para = Paragraph::new(lines).block(block).wrap(Wrap { trim: false });
    frame.render_widget(para, area);
}
