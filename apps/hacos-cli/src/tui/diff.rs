//! Unified diff viewer helper for Ratatui.

use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};

pub fn render_diff(diff: &str) -> Vec<Line<'static>> {
    if diff.trim().is_empty() {
        return vec![Line::from(Span::styled(
            "No diff changes recorded in current workspace.".to_string(),
            Style::default().fg(Color::DarkGray),
        ))];
    }
    diff.lines()
        .map(|line| {
            if line.starts_with("+++") || line.starts_with("---") || line.starts_with("diff ") {
                Line::from(Span::styled(
                    line.to_string(),
                    Style::default()
                        .fg(Color::White)
                        .add_modifier(Modifier::BOLD),
                ))
            } else if line.starts_with("@@") {
                Line::from(Span::styled(line.to_string(), Style::default().fg(Color::Cyan)))
            } else if line.starts_with('+') {
                Line::from(Span::styled(line.to_string(), Style::default().fg(Color::Green)))
            } else if line.starts_with('-') {
                Line::from(Span::styled(line.to_string(), Style::default().fg(Color::Red)))
            } else {
                Line::from(Span::raw(line.to_string()))
            }
        })
        .collect()
}
