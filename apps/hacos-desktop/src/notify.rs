//! Floating notification stack, Lark unread badge aggregation, and reduced-motion HTML card view.

use serde::{Deserialize, Serialize};

const DEFAULT_MAX_VISIBLE: usize = 4;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FloatingNotification {
    pub id: String,
    pub tag: Option<String>,
    pub source: String,
    pub title: String,
    pub body: String,
    pub route: Option<String>,
    pub unread_delta: u32,
}

#[derive(Debug, Clone)]
pub struct NotificationStack {
    max_visible: usize,
    items: Vec<FloatingNotification>,
    lark_unread_total: u32,
    prefers_reduced_motion: bool,
}

impl Default for NotificationStack {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_VISIBLE, false)
    }
}

impl NotificationStack {
    pub fn new(max_visible: usize, prefers_reduced_motion: bool) -> Self {
        Self {
            max_visible: max_visible.max(1),
            items: Vec::new(),
            lark_unread_total: 0,
            prefers_reduced_motion,
        }
    }

    pub fn push(&mut self, note: FloatingNotification) {
        if note.source == "lark" {
            self.lark_unread_total = self.lark_unread_total.saturating_add(note.unread_delta.max(1));
        }
        if let Some(tag) = note.tag.as_deref() {
            self.items.retain(|cur| cur.tag.as_deref() != Some(tag));
        }
        self.items.insert(0, note);
        if self.items.len() > self.max_visible {
            self.items.truncate(self.max_visible);
        }
    }

    pub fn click_notification(&mut self, id: &str) -> Option<String> {
        let pos = self.items.iter().position(|n| n.id == id)?;
        let item = self.items.remove(pos);
        if item.source == "lark" {
            self.lark_unread_total = self.lark_unread_total.saturating_sub(item.unread_delta.max(1));
        }
        item.route
    }

    pub fn dismiss(&mut self, id: &str) -> bool {
        let prev = self.items.len();
        self.items.retain(|n| n.id != id);
        self.items.len() != prev
    }

    pub fn visible(&self) -> &[FloatingNotification] {
        &self.items
    }

    pub fn unread_badge_count(&self) -> u32 {
        self.lark_unread_total
    }

    pub fn render_overlay_html(&self) -> String {
        let motion_css = if self.prefers_reduced_motion {
            "transition: none; animation: none;"
        } else {
            "transition: transform 180ms ease, opacity 180ms ease;"
        };
        let mut cards = String::new();
        for n in &self.items {
            let title = escape_html(&n.title);
            let body = escape_html(&n.body);
            let id = escape_html(&n.id);
            cards.push_str(&format!(
                "<div class=\"card\" data-id=\"{id}\" style=\"{motion_css}\"><div class=\"t\">{title}</div><div class=\"b\">{body}</div></div>"
            ));
        }
        format!(
            "<!doctype html><html><head><meta charset=\"utf-8\"><style>body{{margin:0;padding:8px;background:transparent;font-family:system-ui}}.card{{background:#161616;color:#fafafa;border-radius:10px;padding:10px 12px;margin-bottom:8px;border:1px solid #2e2e2e}}.t{{font-weight:600;font-size:13px}}.b{{font-size:12px;color:#aeaeae;margin-top:3px}}</style></head><body data-unread=\"{}\">{cards}</body></html>",
            self.lark_unread_total
        )
    }
}

fn escape_html(raw: &str) -> String {
    raw.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}
