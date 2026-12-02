//! Lightweight Markdown + fenced code block syntax highlighter for Ratatui.

use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};

pub fn render_markdown(source: &str) -> Vec<Line<'static>> {
    let mut lines = Vec::new();
    let mut in_fence = false;
    let mut fence_lang = String::new();

    for raw in source.lines() {
        let trimmed = raw.trim_start();
        if let Some(rest) = trimmed.strip_prefix("```") {
            if in_fence {
                in_fence = false;
                fence_lang.clear();
                lines.push(Line::from(Span::styled(
                    "└────────────────────────────────────────".to_string(),
                    Style::default().fg(Color::DarkGray),
                )));
            } else {
                in_fence = true;
                fence_lang = rest.trim().to_string();
                let header = if fence_lang.is_empty() {
                    "┌─ code ─────────────────────────────────".to_string()
                } else {
                    format!("┌─ {fence_lang} ─────────────────────────────────")
                };
                lines.push(Line::from(Span::styled(
                    header,
                    Style::default().fg(Color::DarkGray),
                )));
            }
            continue;
        }

        if in_fence {
            lines.push(highlight_code_line(raw, &fence_lang));
            continue;
        }

        if let Some(h) = trimmed.strip_prefix("# ") {
            lines.push(Line::from(Span::styled(
                h.to_string(),
                Style::default()
                    .fg(Color::Cyan)
                    .add_modifier(Modifier::BOLD | Modifier::UNDERLINED),
            )));
        } else if let Some(h) = trimmed.strip_prefix("## ") {
            lines.push(Line::from(Span::styled(
                h.to_string(),
                Style::default()
                    .fg(Color::LightBlue)
                    .add_modifier(Modifier::BOLD),
            )));
        } else if let Some(h) = trimmed.strip_prefix("### ") {
            lines.push(Line::from(Span::styled(
                h.to_string(),
                Style::default()
                    .fg(Color::Blue)
                    .add_modifier(Modifier::BOLD),
            )));
        } else if let Some(q) = trimmed.strip_prefix("> ") {
            lines.push(Line::from(vec![
                Span::styled("│ ".to_string(), Style::default().fg(Color::DarkGray)),
                Span::styled(q.to_string(), Style::default().fg(Color::Gray)),
            ]));
        } else if let Some(item) = trimmed.strip_prefix("- ").or_else(|| trimmed.strip_prefix("* ")) {
            let mut spans = vec![Span::styled(
                " • ".to_string(),
                Style::default().fg(Color::Yellow),
            )];
            spans.extend(render_inline_spans(item));
            lines.push(Line::from(spans));
        } else {
            lines.push(Line::from(render_inline_spans(raw)));
        }
    }

    lines
}

fn render_inline_spans(line: &str) -> Vec<Span<'static>> {
    let mut out = Vec::new();
    let mut rest = line;
    while let Some(start) = rest.find('`') {
        if start > 0 {
            out.push(Span::raw(rest[..start].to_string()));
        }
        let after = &rest[start + 1..];
        if let Some(end) = after.find('`') {
            out.push(Span::styled(
                after[..end].to_string(),
                Style::default()
                    .fg(Color::Yellow)
                    .add_modifier(Modifier::BOLD),
            ));
            rest = &after[end + 1..];
        } else {
            out.push(Span::raw(rest[start..].to_string()));
            rest = "";
            break;
        }
    }
    if !rest.is_empty() {
        out.push(Span::raw(rest.to_string()));
    }
    if out.is_empty() {
        out.push(Span::raw(String::new()));
    }
    out
}

fn highlight_code_line(line: &str, lang: &str) -> Line<'static> {
    let trimmed = line.trim_start();
    if trimmed.starts_with("//") || trimmed.starts_with(";;") || trimmed.starts_with('#') {
        return Line::from(vec![
            Span::styled("│ ".to_string(), Style::default().fg(Color::DarkGray)),
            Span::styled(line.to_string(), Style::default().fg(Color::DarkGray)),
        ]);
    }
    if matches!(lang, "diff" | "patch") {
        let color = if line.starts_with('+') {
            Color::Green
        } else if line.starts_with('-') {
            Color::Red
        } else {
            Color::White
        };
        return Line::from(vec![
            Span::styled("│ ".to_string(), Style::default().fg(Color::DarkGray)),
            Span::styled(line.to_string(), Style::default().fg(color)),
        ]);
    }
    let has_kw = ["fn ", "pub ", "let ", "struct ", "enum ", "(defun ", "(module ", "impl "]
        .iter()
        .any(|k| line.contains(k));
    let color = if has_kw { Color::LightCyan } else { Color::White };
    Line::from(vec![
        Span::styled("│ ".to_string(), Style::default().fg(Color::DarkGray)),
        Span::styled(line.to_string(), Style::default().fg(color)),
    ])
}
