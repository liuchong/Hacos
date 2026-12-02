use domain_proto::BRAND;
use crate::server::dispatch::MeshServerError;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::Mutex;
use url::Url;

const MAX_HISTORY_ENTRIES: usize = 500;
const MAX_RESTORE_TABS: usize = 12;

const HACOS_BROWSER_OPERATIONS: &[&str] = &[
    "list_tabs",
    "open_tab",
    "close_tab",
    "activate_tab",
    "navigate",
    "back",
    "forward",
    "reload",
    "stop",
    "get_page_content",
    "snapshot",
    "click",
    "fill",
    "type",
    "press",
    "select",
    "scroll",
    "wait_for",
    "evaluate",
    "screenshot",
    "console_logs",
    "network_requests",
    "bookmarks",
    "history",
    "open_file",
];

fn encode_uri_with_unreserved(input: &str, keep: impl Fn(u8) -> bool) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.as_bytes() {
        if keep(*byte) {
            out.push(*byte as char);
        } else {
            out.push('%');
            let hi = (byte >> 4) & 0x0f;
            let lo = byte & 0x0f;
            out.push(char::from_digit(u32::from(hi), 16).unwrap_or('0').to_ascii_uppercase());
            out.push(char::from_digit(u32::from(lo), 16).unwrap_or('0').to_ascii_uppercase());
        }
    }
    out
}

fn encode_uri_path(input: &str) -> String {
    encode_uri_with_unreserved(input, |b| {
        b.is_ascii_alphanumeric()
            || matches!(
                b,
                b';' | b','
                    | b'/'
                    | b'?'
                    | b':'
                    | b'@'
                    | b'&'
                    | b'='
                    | b'+'
                    | b'$'
                    | b'-'
                    | b'_'
                    | b'.'
                    | b'!'
                    | b'~'
                    | b'*'
                    | b'\''
                    | b'('
                    | b')'
                    | b'#'
            )
    })
}

fn encode_uri_component(input: &str) -> String {
    encode_uri_with_unreserved(input, |b| {
        b.is_ascii_alphanumeric()
            || matches!(b, b'-' | b'_' | b'.' | b'!' | b'~' | b'*' | b'\'' | b'(' | b')')
    })
}

fn is_valid_port(port: &str) -> bool {
    !port.is_empty() && port.len() <= 5 && port.bytes().all(|b| b.is_ascii_digit())
}

fn split_authority_head(s: &str) -> &str {
    s.split(['/', '?', '#']).next().unwrap_or(s)
}

fn is_local_host_like(s: &str) -> bool {
    let head = split_authority_head(s);
    if let Some(rest) = head.strip_prefix("[::1]") {
        return rest.is_empty() || rest.strip_prefix(':').is_some_and(is_valid_port);
    }
    let (host, port_ok) = match head.rsplit_once(':') {
        Some((h, p)) => (h, is_valid_port(p)),
        None => (head, true),
    };
    if !port_ok {
        return false;
    }
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    if let Some(rest) = host.strip_prefix("127.") {
        let octets: Vec<&str> = rest.split('.').collect();
        return octets.len() == 3
            && octets
                .iter()
                .all(|o| !o.is_empty() && o.len() <= 3 && o.bytes().all(|b| b.is_ascii_digit()));
    }
    false
}

fn is_domain_like(s: &str) -> bool {
    let head = split_authority_head(s);
    let (host, port_ok) = match head.rsplit_once(':') {
        Some((h, p)) => (h, is_valid_port(p)),
        None => (head, true),
    };
    if !port_ok {
        return false;
    }
    let labels: Vec<&str> = host.split('.').collect();
    if labels.len() < 2 {
        return false;
    }
    let Some(tld) = labels.last() else {
        return false;
    };
    if tld.len() < 2 || tld.len() > 63 || !tld.bytes().all(|b| b.is_ascii_alphabetic()) {
        return false;
    }
    labels[..labels.len() - 1].iter().all(|label| {
        if label.is_empty() || label.len() > 63 {
            return false;
        }
        let bytes = label.as_bytes();
        bytes[0].is_ascii_alphanumeric()
            && bytes[bytes.len() - 1].is_ascii_alphanumeric()
            && bytes.iter().all(|b| b.is_ascii_alphanumeric() || *b == b'-')
    })
}

pub fn normalize_browser_url_input(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed == "about:blank" {
        return "about:blank".to_string();
    }
    let lower = trimmed.to_ascii_lowercase();
    if lower.starts_with("http:") || lower.starts_with("https:") || lower.starts_with("file:") {
        return trimmed.to_string();
    }
    if trimmed.starts_with('/') && trimmed.len() > 1 {
        return format!("file://{}", encode_uri_path(trimmed));
    }
    if !trimmed.chars().any(char::is_whitespace) {
        if is_local_host_like(trimmed) {
            return format!("http://{trimmed}");
        }
        if is_domain_like(trimmed) {
            return format!("https://{trimmed}");
        }
    }
    format!("https://www.google.com/search?q={}", encode_uri_component(trimmed))
}

pub fn parse_browser_key_combo(raw_key: &str) -> Value {
    let parts: Vec<&str> = raw_key
        .split('+')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    let mut modifiers: u32 = 0;
    let main_key = parts.last().copied().unwrap_or_else(|| raw_key.trim());
    for part in &parts[..parts.len().saturating_sub(1)] {
        match part.to_ascii_lowercase().as_str() {
            "alt" | "option" => modifiers |= 1,
            "control" | "ctrl" => modifiers |= 2,
            "meta" | "cmd" | "command" => modifiers |= 4,
            "shift" => modifiers |= 8,
            _ => {}
        }
    }

    let named: Option<(&str, &str, u32, Option<&str>)> = match main_key.to_ascii_lowercase().as_str()
    {
        "enter" | "return" => Some(("Enter", "Enter", 13, Some("\r"))),
        "tab" => Some(("Tab", "Tab", 9, None)),
        "escape" | "esc" => Some(("Escape", "Escape", 27, None)),
        "backspace" => Some(("Backspace", "Backspace", 8, None)),
        "delete" => Some(("Delete", "Delete", 46, None)),
        "space" => Some((" ", "Space", 32, Some(" "))),
        "arrowup" => Some(("ArrowUp", "ArrowUp", 38, None)),
        "arrowdown" => Some(("ArrowDown", "ArrowDown", 40, None)),
        "arrowleft" => Some(("ArrowLeft", "ArrowLeft", 37, None)),
        "arrowright" => Some(("ArrowRight", "ArrowRight", 39, None)),
        "home" => Some(("Home", "Home", 36, None)),
        "end" => Some(("End", "End", 35, None)),
        "pageup" => Some(("PageUp", "PageUp", 33, None)),
        "pagedown" => Some(("PageDown", "PageDown", 34, None)),
        _ => None,
    };

    if let Some((key, code, key_code, text)) = named {
        let mut obj = json!({
            "modifiers": modifiers,
            "key": key,
            "code": code,
            "keyCode": key_code,
        });
        if let (Some(t), Some(map)) = (text, obj.as_object_mut()) {
            map.insert("text".to_string(), Value::String(t.to_string()));
        }
        return obj;
    }

    let mut chars = main_key.chars();
    let is_single = chars.next().is_some() && chars.next().is_none();
    let code = if is_single {
        format!("Key{}", main_key.to_ascii_uppercase())
    } else {
        main_key.to_string()
    };
    let key_code = if is_single {
        main_key
            .chars()
            .next()
            .map(|c| c.to_ascii_uppercase() as u32)
            .unwrap_or(0)
    } else {
        0
    };
    let mut obj = json!({
        "modifiers": modifiers,
        "key": main_key,
        "code": code,
        "keyCode": key_code,
    });
    if modifiers == 0
        && is_single
        && let Some(map) = obj.as_object_mut()
    {
        map.insert("text".to_string(), Value::String(main_key.to_string()));
    }
    obj
}

pub fn browser_agent_action_label(op: &str, req: &Value) -> Option<String> {
    let label = match op {
        "navigate" => format!("打开 {}", raw_non_empty_str(req, "url").unwrap_or("")),
        "back" => "后退".to_string(),
        "forward" => "前进".to_string(),
        "reload" => "刷新页面".to_string(),
        "click" => format!(
            "点击 {}",
            raw_non_empty_str(req, "ref")
                .or_else(|| raw_non_empty_str(req, "selector"))
                .unwrap_or("坐标")
        ),
        "fill" => format!(
            "填写 {}",
            raw_non_empty_str(req, "ref")
                .or_else(|| raw_non_empty_str(req, "selector"))
                .unwrap_or("输入框")
        ),
        "type" => "输入文本".to_string(),
        "press" => format!("按键 {}", raw_non_empty_str(req, "key").unwrap_or("")),
        "select" => "选择下拉项".to_string(),
        "scroll" => "滚动页面".to_string(),
        "evaluate" => "执行页面脚本".to_string(),
        _ => return None,
    };
    Some(label)
}

pub fn console_log_min_rank(level: Option<&str>) -> u8 {
    match level.map(str::trim) {
        Some("debug") => 0,
        Some("info") => 1,
        Some("warning") => 2,
        Some("error") => 3,
        _ => 0,
    }
}

pub fn normalize_ref_key(raw: Option<&str>) -> Option<String> {
    raw.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| {
            if s.starts_with('@') {
                s.to_string()
            } else {
                format!("@{s}")
            }
        })
}

fn json_opt_str(val: Option<&str>) -> String {
    serde_json::to_string(&val).unwrap_or_else(|_| "null".to_string())
}

fn json_str(val: &str) -> String {
    serde_json::to_string(val).unwrap_or_else(|_| "\"\"".to_string())
}

pub fn build_read_page_content_script(
    selector: Option<&str>,
    max_chars: u64,
    include_html: bool,
    include_links: bool,
) -> String {
    let clamped = max_chars.clamp(1_000, 120_000);
    let max_walk = clamped * 2;
    r##"(() => {
      const rootSelector = __SELECTOR__;
      const root = rootSelector ? document.querySelector(rootSelector) : (document.body || document.documentElement);
      if (!root) {
        return { error: rootSelector ? "Selector not found: " + rootSelector : "Document root is empty" };
      }
      const selection = String(window.getSelection ? (window.getSelection() || "") : "");
      const text = (root.innerText || root.textContent || "").replace(/\r\n/g, "\n");
      const lines = [];
      const seenBlocks = new Set();
      const walk = (node) => {
        if (!node || lines.join("\n").length > __MAX_WALK__) return;
        if (node.nodeType === 3) return;
        if (node.nodeType !== 1) return;
        const el = node;
        const tag = el.tagName.toLowerCase();
        if (tag === "script" || tag === "style" || tag === "noscript" || tag === "template") return;
        const style = window.getComputedStyle(el);
        if (style && (style.display === "none" || style.visibility === "hidden")) return;
        if (/^h[1-6]$/.test(tag)) {
          const level = Number(tag.slice(1));
          const t = (el.innerText || "").trim().replace(/\s+/g, " ");
          if (t) lines.push("#".repeat(level) + " " + t);
          return;
        }
        if (tag === "pre") {
          const code = (el.innerText || "").trimEnd();
          if (code) lines.push("```\n" + code + "\n```");
          return;
        }
        if (tag === "li") {
          const t = (el.innerText || "").trim().replace(/\s+/g, " ");
          if (t) lines.push("- " + t);
          return;
        }
        if (tag === "tr") {
          const cells = Array.from(el.children).map((c) => (c.innerText || "").trim().replace(/\s+/g, " "));
          if (cells.some(Boolean)) lines.push("| " + cells.join(" | ") + " |");
          return;
        }
        if (tag === "p" || tag === "blockquote" || tag === "figcaption") {
          const t = (el.innerText || "").trim().replace(/\s+/g, " ");
          if (t && !seenBlocks.has(t)) {
            seenBlocks.add(t);
            lines.push(tag === "blockquote" ? "> " + t : t);
          }
          return;
        }
        for (const child of el.children) walk(child);
      };
      walk(root);
      const markdownRaw = lines.join("\n\n").trim() || text.trim();
      const markdown = markdownRaw.slice(0, __MAX_CHARS__);
      const textTruncated = text.slice(0, __MAX_CHARS__);
      const links = __INCLUDE_LINKS__
        ? Array.from(root.querySelectorAll("a[href]"))
            .slice(0, 100)
            .map((a) => ({
              text: (a.innerText || a.getAttribute("aria-label") || "").trim().replace(/\s+/g, " ").slice(0, 140),
              href: a.href || a.getAttribute("href") || "",
            }))
            .filter((item) => item.href)
        : undefined;
      return {
        title: document.title || "",
        url: location.href,
        selection: selection.slice(0, 4000),
        text: textTruncated,
        markdown,
        truncated: markdownRaw.length > __MAX_CHARS__ || text.length > __MAX_CHARS__,
        ...(links ? { links } : {}),
        ...(__INCLUDE_HTML__ ? { html: (root.outerHTML || "").slice(0, __MAX_CHARS__) } : {}),
      };
    })()"##
        .replace("__SELECTOR__", &json_opt_str(selector))
        .replace("__MAX_WALK__", &max_walk.to_string())
        .replace("__MAX_CHARS__", &clamped.to_string())
        .replace("__INCLUDE_LINKS__", if include_links { "true" } else { "false" })
        .replace("__INCLUDE_HTML__", if include_html { "true" } else { "false" })
}

pub fn build_accessibility_snapshot_script(
    selector: Option<&str>,
    interactive_only: bool,
    max_elements: u64,
) -> String {
    let clamped = max_elements.clamp(10, 800);
    r##"(() => {
      const rootSelector = __SELECTOR__;
      const root = rootSelector ? document.querySelector(rootSelector) : document.body;
      if (!root) return { error: rootSelector ? "Selector not found: " + rootSelector : "Document body unavailable" };
      const refMap = {};
      window.__templateRefs = refMap;
      let counter = 0;

      const isVisible = (el) => {
        const rect = el.getBoundingClientRect();
        if (rect.width <= 0 || rect.height <= 0) return false;
        const style = window.getComputedStyle(el);
        return style.display !== "none" && style.visibility !== "hidden" && style.opacity !== "0";
      };

      const isInteractive = (el) => {
        const tag = el.tagName.toLowerCase();
        if (tag === "a" && el.hasAttribute("href")) return true;
        if (tag === "button" || tag === "input" || tag === "select" || tag === "textarea" || tag === "summary") return !el.disabled;
        const role = (el.getAttribute("role") || "").toLowerCase();
        if (["button", "link", "textbox", "searchbox", "combobox", "checkbox", "radio", "switch", "tab", "menuitem", "option"].includes(role)) return true;
        if (el.isContentEditable) return true;
        const tabIndex = el.getAttribute("tabindex");
        return tabIndex !== null && tabIndex !== "-1";
      };

      const isLandmarkOrHeading = (el) => {
        const tag = el.tagName.toLowerCase();
        if (/^h[1-6]$/.test(tag)) return true;
        const role = (el.getAttribute("role") || "").toLowerCase();
        return ["heading", "navigation", "main", "dialog", "alert", "status"].includes(role);
      };

      const items = [];
      const walker = document.createTreeWalker(root, NodeFilter.SHOW_ELEMENT);
      let node = walker.currentNode;
      while (node && items.length < __MAX_ELEMENTS__) {
        if (node instanceof Element && isVisible(node)) {
          const inter = isInteractive(node);
          const landmark = !__INTERACTIVE_ONLY__ && isLandmarkOrHeading(node);
          if (inter || landmark) {
            counter += 1;
            const ref = "@e" + counter;
            refMap[ref] = node;
            const tag = node.tagName.toLowerCase();
            const role = node.getAttribute("role") || tag;
            const aria = node.getAttribute("aria-label") || node.getAttribute("title") || "";
            const placeholder = node.getAttribute("placeholder") || "";
            const text = (node.innerText || node.textContent || "").trim().replace(/\s+/g, " ").slice(0, 120);
            const label = aria || text || placeholder || node.getAttribute("name") || "";
            const typeAttr = node instanceof HTMLInputElement ? node.type : "";
            const val = (node instanceof HTMLInputElement || node instanceof HTMLTextAreaElement || node instanceof HTMLSelectElement)
              ? (node.type === "password" ? "***" : String(node.value || "").slice(0, 80))
              : undefined;
            const href = node instanceof HTMLAnchorElement ? node.getAttribute("href") || "" : undefined;
            const checked = node instanceof HTMLInputElement && (node.type === "checkbox" || node.type === "radio") ? node.checked : undefined;
            items.push({
              ref,
              role: typeAttr ? role + ":" + typeAttr : role,
              label,
              ...(val !== undefined && val !== "" ? { value: val } : {}),
              ...(checked !== undefined ? { checked } : {}),
              ...(href ? { href: href.slice(0, 200) } : {}),
            });
          }
        }
        node = walker.nextNode();
      }

      const lines = items.map((item) => {
        const parts = [item.ref, "[" + item.role + "]"];
        if (item.label) parts.push(JSON.stringify(item.label));
        if (item.value !== undefined) parts.push("value=" + JSON.stringify(item.value));
        if (item.checked !== undefined) parts.push("checked=" + item.checked);
        if (item.href) parts.push("href=" + JSON.stringify(item.href));
        return parts.join(" ");
      });

      return {
        title: document.title || "",
        url: location.href,
        count: items.length,
        snapshot: lines.join("\n"),
        elements: items,
      };
    })()"##
        .replace("__SELECTOR__", &json_opt_str(selector))
        .replace("__MAX_ELEMENTS__", &clamped.to_string())
        .replace(
            "__INTERACTIVE_ONLY__",
            if interactive_only { "true" } else { "false" },
        )
}

pub fn build_locate_element_script(ref_key: Option<&str>, selector: Option<&str>) -> String {
    let norm_ref = normalize_ref_key(ref_key);
    r##"(() => {
      const refKey = __REF__;
      const selector = __SELECTOR__;
      let el = null;
      if (refKey && window.__templateRefs) {
        el = window.__templateRefs[refKey] || null;
      }
      if (!el && selector) {
        el = document.querySelector(selector);
      }
      if (!el || !el.isConnected) {
        return { error: "Target element not found or stale. Run snapshot again or pass a valid selector." };
      }
      el.scrollIntoView({ block: "center", inline: "center", behavior: "instant" });
      const rect = el.getBoundingClientRect();
      if (rect.width <= 0 || rect.height <= 0) {
        return { error: "Target element has zero visible bounding box." };
      }
      return {
        x: Math.round(rect.left + rect.width / 2),
        y: Math.round(rect.top + rect.height / 2),
      };
    })()"##
        .replace("__REF__", &json_opt_str(norm_ref.as_deref()))
        .replace("__SELECTOR__", &json_opt_str(selector))
}

pub fn build_fill_target_script(
    ref_key: Option<&str>,
    selector: Option<&str>,
    value: &str,
    clear_first: bool,
) -> String {
    let norm_ref = normalize_ref_key(ref_key);
    r##"(() => {
      const refKey = __REF__;
      const selector = __SELECTOR__;
      let el = null;
      if (refKey && window.__templateRefs) el = window.__templateRefs[refKey] || null;
      if (!el && selector) el = document.querySelector(selector);
      if (!el || !el.isConnected) return { error: "Target input not found or stale." };
      el.scrollIntoView({ block: "center", inline: "center", behavior: "instant" });
      el.focus();
      const text = __VALUE__;
      if (el instanceof HTMLInputElement || el instanceof HTMLTextAreaElement) {
        const proto = el instanceof HTMLInputElement ? HTMLInputElement.prototype : HTMLTextAreaElement.prototype;
        const descriptor = Object.getOwnPropertyDescriptor(proto, "value");
        const nextVal = __CLEAR__ ? text : (el.value + text);
        if (descriptor && descriptor.set) descriptor.set.call(el, nextVal);
        else el.value = nextVal;
        el.dispatchEvent(new Event("input", { bubbles: true }));
        el.dispatchEvent(new Event("change", { bubbles: true }));
        return { filled: true, length: nextVal.length };
      }
      if (el.isContentEditable) {
        if (__CLEAR__) el.textContent = text;
        else el.textContent = (el.textContent || "") + text;
        el.dispatchEvent(new InputEvent("input", { bubbles: true, inputType: "insertText", data: text }));
        return { filled: true, length: (el.textContent || "").length };
      }
      return { error: "Target element is not editable." };
    })()"##
        .replace("__REF__", &json_opt_str(norm_ref.as_deref()))
        .replace("__SELECTOR__", &json_opt_str(selector))
        .replace("__VALUE__", &json_str(value))
        .replace("__CLEAR__", if clear_first { "true" } else { "false" })
}

pub fn build_select_option_script(
    ref_key: Option<&str>,
    selector: Option<&str>,
    values: &[String],
) -> String {
    let norm_ref = normalize_ref_key(ref_key);
    let values_json = serde_json::to_string(values).unwrap_or_else(|_| "[]".to_string());
    r##"(() => {
      const refKey = __REF__;
      const selector = __SELECTOR__;
      let el = null;
      if (refKey && window.__templateRefs) el = window.__templateRefs[refKey] || null;
      if (!el && selector) el = document.querySelector(selector);
      if (!(el instanceof HTMLSelectElement)) return { error: "Target select element not found." };
      const wanted = new Set(__VALUES__);
      let matched = 0;
      for (const option of Array.from(el.options)) {
        const hit = wanted.has(option.value) || wanted.has((option.textContent || "").trim());
        option.selected = hit;
        if (hit) matched += 1;
      }
      if (matched === 0) return { error: "No matching option values found in select element." };
      el.dispatchEvent(new Event("input", { bubbles: true }));
      el.dispatchEvent(new Event("change", { bubbles: true }));
      return { selected: Array.from(el.selectedOptions).map((o) => o.value) };
    })()"##
        .replace("__REF__", &json_opt_str(norm_ref.as_deref()))
        .replace("__SELECTOR__", &json_opt_str(selector))
        .replace("__VALUES__", &values_json)
}

pub fn build_scroll_page_script(
    ref_key: Option<&str>,
    selector: Option<&str>,
    delta_x: Option<i64>,
    delta_y: Option<i64>,
) -> String {
    let norm_ref = normalize_ref_key(ref_key);
    let scroll_into_view = delta_x.is_none() && delta_y.is_none();
    let dx = delta_x.unwrap_or(0);
    let dy = delta_y.unwrap_or(600);
    r##"(() => {
      const refKey = __REF__;
      const selector = __SELECTOR__;
      let el = null;
      if (refKey && window.__templateRefs) el = window.__templateRefs[refKey] || null;
      if (!el && selector) el = document.querySelector(selector);
      if (el && el.isConnected) {
        if (__SCROLL_INTO_VIEW__) {
          el.scrollIntoView({ block: "center", inline: "center", behavior: "instant" });
        } else {
          el.scrollBy(__DX__, __DY__);
        }
        return { scrollX: window.scrollX, scrollY: window.scrollY };
      }
      window.scrollBy(__DX__, __DY__);
      return { scrollX: window.scrollX, scrollY: window.scrollY };
    })()"##
        .replace("__REF__", &json_opt_str(norm_ref.as_deref()))
        .replace("__SELECTOR__", &json_opt_str(selector))
        .replace(
            "__SCROLL_INTO_VIEW__",
            if scroll_into_view { "true" } else { "false" },
        )
        .replace("__DX__", &dx.to_string())
        .replace("__DY__", &dy.to_string())
}

pub fn build_wait_probe_script(selector: Option<&str>, text: Option<&str>) -> String {
    r##"(() => {
      const selector = __SELECTOR__;
      const text = __TEXT__;
      if (selector) {
        const el = document.querySelector(selector);
        if (!el) return false;
        const rect = el.getBoundingClientRect();
        if (rect.width <= 0 || rect.height <= 0) return false;
      }
      if (text) {
        const bodyText = document.body ? (document.body.innerText || document.body.textContent || "") : "";
        if (!bodyText.includes(text)) return false;
      }
      return true;
    })()"##
        .replace("__SELECTOR__", &json_opt_str(selector))
        .replace("__TEXT__", &json_opt_str(text))
}

pub fn build_evaluate_script(script: &str) -> String {
    r##"(async () => {
    const __raw = __SCRIPT__;
    const __trimmed = __raw.trim();
    const __fnBody = /\breturn\b/.test(__trimmed) || __trimmed.includes(";")
      ? __trimmed
      : "return (" + __trimmed + ")";
    const AsyncFunction = Object.getPrototypeOf(async function(){}).constructor;
    const fn = new AsyncFunction(__fnBody);
    const out = await fn();
    if (out === undefined) return null;
    try {
      return JSON.parse(JSON.stringify(out));
    } catch {
      return String(out);
    }
  })()"##
        .replace("__SCRIPT__", &json_str(script))
}

fn bridge_err(msg: impl Into<String>) -> Value {
    json!({
        "ok": false,
        "error": msg.into(),
    })
}

fn non_empty_str<'a>(val: &'a Value, key: &str) -> Option<&'a str> {
    val.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn raw_non_empty_str<'a>(val: &'a Value, key: &str) -> Option<&'a str> {
    val.get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
}

fn workspace_lock() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct BrowserBookmark {
    pub id: String,
    pub url: String,
    pub title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub favicon_url: Option<String>,
    #[serde(default)]
    pub created_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct BrowserHistoryEntry {
    pub url: String,
    pub title: String,
    pub visited_at: i64,
    pub visit_count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PersistedBrowserWorkspace {
    #[serde(default)]
    pub bookmarks: Vec<BrowserBookmark>,
    #[serde(default)]
    pub history: Vec<BrowserHistoryEntry>,
    #[serde(default)]
    pub saved_urls: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub active_url_index: Option<usize>,
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

fn default_storage_path() -> Result<PathBuf, MeshServerError> {
    if let Some(home) = std::env::var_os("HOME")
        && !home.is_empty()
    {
        return Ok(PathBuf::from(home)
            .join(BRAND.data_dir)
            .join("desktop")
            .join("browser-workspace.json"));
    }
    Err(MeshServerError::BadRequest(
        "storagePath is required when HOME is unset".to_string(),
    ))
}

fn resolve_storage_path(params: &Value) -> Result<PathBuf, MeshServerError> {
    if let Some(raw) = params.get("storagePath").and_then(Value::as_str) {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return Ok(PathBuf::from(trimmed));
        }
    }
    default_storage_path()
}

fn default_title_from_url(raw_url: &str) -> String {
    if raw_url.is_empty() || raw_url == "about:blank" {
        return "新标签页".to_string();
    }
    if let Ok(parsed) = Url::parse(raw_url) {
        if let Some(host) = parsed.host_str()
            && !host.is_empty()
        {
            return host.to_string();
        }
        let path = parsed.path();
        if !path.is_empty() {
            return path.to_string();
        }
    }
    raw_url.to_string()
}

fn is_http_url(url: &str) -> bool {
    let lower = url.to_ascii_lowercase();
    lower.starts_with("http://") || lower.starts_with("https://")
}

fn sanitize_saved_urls(urls: Vec<String>) -> Vec<String> {
    urls.into_iter()
        .filter(|u| is_http_url(u))
        .take(MAX_RESTORE_TABS)
        .collect()
}

fn load_workspace(path: &Path) -> PersistedBrowserWorkspace {
    let Ok(raw_bytes) = fs::read(path) else {
        return PersistedBrowserWorkspace::default();
    };
    let Ok(val) = serde_json::from_slice::<Value>(&raw_bytes) else {
        return PersistedBrowserWorkspace::default();
    };
    let Some(obj) = val.as_object() else {
        return PersistedBrowserWorkspace::default();
    };

    let bookmarks = obj
        .get("bookmarks")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| {
                    let rec = item.as_object()?;
                    let id = rec.get("id")?.as_str()?.to_string();
                    let url = rec.get("url")?.as_str()?.to_string();
                    let title = rec.get("title")?.as_str()?.to_string();
                    let favicon_url = rec
                        .get("faviconUrl")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string);
                    let created_at = rec.get("createdAt").and_then(Value::as_i64).unwrap_or(0);
                    Some(BrowserBookmark {
                        id,
                        url,
                        title,
                        favicon_url,
                        created_at,
                    })
                })
                .collect()
        })
        .unwrap_or_default();

    let history = obj
        .get("history")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| {
                    let rec = item.as_object()?;
                    let url = rec.get("url")?.as_str()?.to_string();
                    let title = rec.get("title")?.as_str()?.to_string();
                    let visited_at = rec.get("visitedAt")?.as_i64()?;
                    let visit_count = rec.get("visitCount").and_then(Value::as_u64).unwrap_or(1);
                    Some(BrowserHistoryEntry {
                        url,
                        title,
                        visited_at,
                        visit_count,
                    })
                })
                .take(MAX_HISTORY_ENTRIES)
                .collect()
        })
        .unwrap_or_default();

    let saved_urls = obj
        .get("savedUrls")
        .and_then(Value::as_array)
        .map(|items| {
            sanitize_saved_urls(
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect(),
            )
        })
        .unwrap_or_default();

    let active_url_index = obj
        .get("activeUrlIndex")
        .and_then(Value::as_u64)
        .and_then(|idx| usize::try_from(idx).ok())
        .filter(|&idx| idx < saved_urls.len());

    PersistedBrowserWorkspace {
        bookmarks,
        history,
        saved_urls,
        active_url_index,
    }
}

fn save_workspace(path: &Path, ws: &PersistedBrowserWorkspace) -> Result<(), MeshServerError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| {
            MeshServerError::Internal(format!("create browser workspace dir failed: {e}"))
        })?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(parent, fs::Permissions::from_mode(0o700));
        }
    }

    let serialized = serde_json::to_string_pretty(ws).map_err(|e| {
        MeshServerError::Internal(format!("serialize browser workspace failed: {e}"))
    })?;
    let tmp_name = format!(
        ".{}.{}.tmp",
        path.file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("browser-workspace.json"),
        uuid::Uuid::new_v4().simple()
    );
    let tmp_path = path.with_file_name(tmp_name);
    fs::write(&tmp_path, serialized).map_err(|e| {
        MeshServerError::Internal(format!("write browser workspace temp file failed: {e}"))
    })?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o600));
    }
    fs::rename(&tmp_path, path).map_err(|e| {
        let _ = fs::remove_file(&tmp_path);
        MeshServerError::Internal(format!("commit browser workspace failed: {e}"))
    })
}

fn apply_tab_snapshot(ws: &mut PersistedBrowserWorkspace, params: &Value) {
    if let Some(urls) = params.get("savedUrls").and_then(Value::as_array) {
        ws.saved_urls = sanitize_saved_urls(
            urls.iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect(),
        );
        ws.active_url_index = params
            .get("activeUrlIndex")
            .and_then(Value::as_u64)
            .and_then(|idx| usize::try_from(idx).ok())
            .filter(|&idx| idx < ws.saved_urls.len());
    } else if let Some(idx_val) = params.get("activeUrlIndex") {
        ws.active_url_index = idx_val
            .as_u64()
            .and_then(|idx| usize::try_from(idx).ok())
            .filter(|&idx| idx < ws.saved_urls.len());
    }
}

pub async fn handle_browser_request(params: Value) -> Result<Value, MeshServerError> {
    let action = params
        .get("action")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| MeshServerError::BadRequest("browser.request requires action".to_string()))?;

    let path = resolve_storage_path(&params)?;
    let _guard = workspace_lock().lock().await;

    match action {
        "workspace.load" => {
            let ws = load_workspace(&path);
            serde_json::to_value(ws).map_err(|e| MeshServerError::Internal(e.to_string()))
        }
        "workspace.save" => {
            let mut ws = load_workspace(&path);
            if let Some(raw_bookmarks) = params.get("bookmarks").and_then(Value::as_array) {
                ws.bookmarks = serde_json::from_value::<Vec<BrowserBookmark>>(Value::Array(
                    raw_bookmarks.clone(),
                ))
                .map_err(|e| MeshServerError::BadRequest(format!("invalid bookmarks: {e}")))?;
            }
            if let Some(raw_history) = params.get("history").and_then(Value::as_array) {
                let parsed = serde_json::from_value::<Vec<BrowserHistoryEntry>>(Value::Array(
                    raw_history.clone(),
                ))
                .map_err(|e| MeshServerError::BadRequest(format!("invalid history: {e}")))?;
                ws.history = parsed.into_iter().take(MAX_HISTORY_ENTRIES).collect();
            }
            apply_tab_snapshot(&mut ws, &params);
            save_workspace(&path, &ws)?;
            Ok(json!({ "ok": true }))
        }
        "history.record" => {
            let url = params
                .get("url")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let raw_title = params.get("title").and_then(Value::as_str).unwrap_or("");
            let mut ws = load_workspace(&path);
            if url.is_empty() || url == "about:blank" || url.starts_with("hacos://") {
                return Ok(json!({
                    "recorded": false,
                    "history": ws.history,
                }));
            }
            let now = now_ms();
            if let Some(pos) = ws.history.iter().position(|entry| entry.url == url) {
                let existing = ws.history.remove(pos);
                let title = if !raw_title.is_empty() {
                    raw_title.to_string()
                } else if !existing.title.is_empty() {
                    existing.title
                } else {
                    default_title_from_url(&url)
                };
                ws.history.insert(
                    0,
                    BrowserHistoryEntry {
                        url,
                        title,
                        visited_at: now,
                        visit_count: existing.visit_count + 1,
                    },
                );
            } else {
                let title = if !raw_title.is_empty() {
                    raw_title.to_string()
                } else {
                    default_title_from_url(&url)
                };
                ws.history.insert(
                    0,
                    BrowserHistoryEntry {
                        url,
                        title,
                        visited_at: now,
                        visit_count: 1,
                    },
                );
                if ws.history.len() > MAX_HISTORY_ENTRIES {
                    ws.history.truncate(MAX_HISTORY_ENTRIES);
                }
            }
            apply_tab_snapshot(&mut ws, &params);
            save_workspace(&path, &ws)?;
            Ok(json!({
                "recorded": true,
                "history": ws.history,
            }))
        }
        "history.search" => {
            let ws = load_workspace(&path);
            let query = params
                .get("query")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_lowercase();
            let limit = params
                .get("limit")
                .and_then(Value::as_u64)
                .and_then(|n| usize::try_from(n).ok())
                .unwrap_or(50)
                .clamp(1, 200);
            let items: Vec<BrowserHistoryEntry> = if query.is_empty() {
                ws.history.into_iter().take(limit).collect()
            } else {
                ws.history
                    .into_iter()
                    .filter(|h| {
                        h.url.to_lowercase().contains(&query)
                            || h.title.to_lowercase().contains(&query)
                    })
                    .take(limit)
                    .collect()
            };
            Ok(json!({ "history": items }))
        }
        "history.clear" => {
            let mut ws = load_workspace(&path);
            ws.history.clear();
            apply_tab_snapshot(&mut ws, &params);
            save_workspace(&path, &ws)?;
            Ok(json!({
                "cleared": true,
                "history": [],
            }))
        }
        "bookmarks.list" => {
            let ws = load_workspace(&path);
            Ok(json!({ "bookmarks": ws.bookmarks }))
        }
        "bookmarks.add" => {
            let url = params
                .get("url")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    MeshServerError::BadRequest("bookmarks.add requires url".to_string())
                })?
                .to_string();
            let mut ws = load_workspace(&path);
            if let Some(existing) = ws.bookmarks.iter().find(|b| b.url == url).cloned() {
                return Ok(json!({
                    "bookmark": existing,
                    "bookmarks": ws.bookmarks,
                    "added": false,
                }));
            }
            let title = params
                .get("title")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .unwrap_or_else(|| default_title_from_url(&url));
            let favicon_url = params
                .get("faviconUrl")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            let id = format!("bm_{}", &uuid::Uuid::new_v4().simple().to_string()[..8]);
            let bookmark = BrowserBookmark {
                id,
                url,
                title,
                favicon_url,
                created_at: now_ms(),
            };
            ws.bookmarks.insert(0, bookmark.clone());
            apply_tab_snapshot(&mut ws, &params);
            save_workspace(&path, &ws)?;
            Ok(json!({
                "bookmark": bookmark,
                "bookmarks": ws.bookmarks,
                "added": true,
            }))
        }
        "bookmarks.remove" => {
            let mut ws = load_workspace(&path);
            let id = params.get("id").and_then(Value::as_str).unwrap_or("");
            let url = params.get("url").and_then(Value::as_str).unwrap_or("");
            if !id.is_empty() {
                ws.bookmarks.retain(|b| b.id != id);
            } else if !url.is_empty() {
                ws.bookmarks.retain(|b| b.url != url);
            }
            apply_tab_snapshot(&mut ws, &params);
            save_workspace(&path, &ws)?;
            Ok(json!({ "bookmarks": ws.bookmarks }))
        }
        "bridge.prepareAction" => {
            let req = params.get("request").unwrap_or(&params);
            let op = req
                .get("operation")
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or("");
            if op.is_empty() || !HACOS_BROWSER_OPERATIONS.contains(&op) {
                return Ok(bridge_err(format!("Unsupported browser operation: {op}")));
            }

            match op {
                "close_tab" => {
                    if raw_non_empty_str(req, "tabId").is_none() {
                        return Ok(bridge_err("close_tab requires tabId."));
                    }
                }
                "activate_tab" => {
                    if raw_non_empty_str(req, "tabId").is_none() {
                        return Ok(bridge_err("activate_tab requires tabId."));
                    }
                }
                "navigate" => {
                    if raw_non_empty_str(req, "url").is_none() {
                        return Ok(bridge_err("navigate requires url."));
                    }
                }
                "press" => {
                    if raw_non_empty_str(req, "key").is_none() {
                        return Ok(bridge_err("press requires key."));
                    }
                }
                "select" => {
                    let valid_values = req
                        .get("values")
                        .and_then(Value::as_array)
                        .map(|arr| !arr.is_empty())
                        .unwrap_or(false);
                    if !valid_values {
                        return Ok(bridge_err("select requires non-empty values array."));
                    }
                }
                "evaluate" => {
                    if raw_non_empty_str(req, "script").is_none() {
                        return Ok(bridge_err("evaluate requires script."));
                    }
                }
                "open_file" => {
                    if raw_non_empty_str(req, "path")
                        .or_else(|| raw_non_empty_str(req, "url"))
                        .is_none()
                    {
                        return Ok(bridge_err("open_file requires path."));
                    }
                }
                "bookmarks" => {
                    let action_name = raw_non_empty_str(req, "action").unwrap_or("list");
                    if action_name == "add" {
                        let Some(url) = raw_non_empty_str(req, "url") else {
                            return Ok(bridge_err("bookmarks add requires url."));
                        };
                        let mut ws = load_workspace(&path);
                        let bookmark = if let Some(existing) =
                            ws.bookmarks.iter().find(|b| b.url == url).cloned()
                        {
                            existing
                        } else {
                            let title = raw_non_empty_str(req, "title")
                                .map(str::to_string)
                                .unwrap_or_else(|| default_title_from_url(url));
                            let bm = BrowserBookmark {
                                id: format!(
                                    "bm_{}",
                                    &uuid::Uuid::new_v4().simple().to_string()[..8]
                                ),
                                url: url.to_string(),
                                title,
                                favicon_url: None,
                                created_at: now_ms(),
                            };
                            ws.bookmarks.insert(0, bm.clone());
                            apply_tab_snapshot(&mut ws, &params);
                            save_workspace(&path, &ws)?;
                            bm
                        };
                        return Ok(json!({
                            "ok": true,
                            "handled": true,
                            "operation": op,
                            "bookmarks": ws.bookmarks,
                            "stateChanged": true,
                            "response": { "bookmark": bookmark },
                        }));
                    }
                    if action_name == "remove" {
                        let mut ws = load_workspace(&path);
                        if let Some(url) = raw_non_empty_str(req, "url") {
                            ws.bookmarks.retain(|b| b.url != url);
                        }
                        apply_tab_snapshot(&mut ws, &params);
                        save_workspace(&path, &ws)?;
                        return Ok(json!({
                            "ok": true,
                            "handled": true,
                            "operation": op,
                            "bookmarks": ws.bookmarks,
                            "stateChanged": true,
                            "response": { "bookmarks": ws.bookmarks },
                        }));
                    }
                    let ws = load_workspace(&path);
                    return Ok(json!({
                        "ok": true,
                        "handled": true,
                        "operation": op,
                        "bookmarks": ws.bookmarks,
                        "stateChanged": false,
                        "response": { "bookmarks": ws.bookmarks },
                    }));
                }
                "history" => {
                    let ws = load_workspace(&path);
                    let query = req
                        .get("query")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .trim()
                        .to_lowercase();
                    let limit = req
                        .get("limit")
                        .and_then(Value::as_u64)
                        .and_then(|n| usize::try_from(n).ok())
                        .unwrap_or(50)
                        .clamp(1, 200);
                    let items: Vec<BrowserHistoryEntry> = if query.is_empty() {
                        ws.history.into_iter().take(limit).collect()
                    } else {
                        ws.history
                            .into_iter()
                            .filter(|h| {
                                h.url.to_lowercase().contains(&query)
                                    || h.title.to_lowercase().contains(&query)
                            })
                            .take(limit)
                            .collect()
                    };
                    return Ok(json!({
                        "ok": true,
                        "handled": true,
                        "operation": op,
                        "response": { "history": items },
                    }));
                }
                _ => {}
            }

            let mut normalized = serde_json::Map::new();
            let focus = req.get("focus").and_then(Value::as_bool) != Some(false);
            let active = req.get("active").and_then(Value::as_bool) != Some(false);
            normalized.insert(
                "focus".to_string(),
                Value::Bool(if op == "open_tab" { focus && active } else { focus }),
            );
            if op == "open_tab"
                && let Some(raw_url) = raw_non_empty_str(req, "url")
            {
                normalized.insert(
                    "url".to_string(),
                    Value::String(normalize_browser_url_input(raw_url)),
                );
            }
            if op == "navigate"
                && let Some(raw_url) = req.get("url").and_then(Value::as_str)
            {
                normalized.insert(
                    "url".to_string(),
                    Value::String(normalize_browser_url_input(raw_url)),
                );
            }
            if op == "press"
                && let Some(raw_key) = req.get("key").and_then(Value::as_str)
            {
                normalized.insert("keyDispatch".to_string(), parse_browser_key_combo(raw_key));
            }
            let selected_values: Vec<String> = if op == "select" {
                req.get("values")
                    .and_then(Value::as_array)
                    .map(|vals| {
                        vals.iter()
                            .filter_map(Value::as_str)
                            .map(ToString::to_string)
                            .collect()
                    })
                    .unwrap_or_default()
            } else {
                Vec::new()
            };
            if op == "select" {
                let filtered: Vec<Value> = selected_values
                    .iter()
                    .map(|s| Value::String(s.clone()))
                    .collect();
                normalized.insert("values".to_string(), Value::Array(filtered));
            }
            let fill_or_type_text = if op == "fill" {
                Some(
                    req.get("value")
                        .or_else(|| req.get("text"))
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                )
            } else if op == "type" {
                Some(
                    req.get("text")
                        .or_else(|| req.get("value"))
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                )
            } else {
                None
            };
            if let Some(ref text_val) = fill_or_type_text {
                normalized.insert("text".to_string(), Value::String(text_val.clone()));
            }
            if op == "open_file"
                && let Some(target_path) =
                    non_empty_str(req, "path").or_else(|| non_empty_str(req, "url"))
            {
                normalized.insert(
                    "targetPath".to_string(),
                    Value::String(target_path.to_string()),
                );
            }
            let explicit_timeout = req.get("timeoutMs").and_then(Value::as_u64).map(|v| v.clamp(200, 30_000));
            if let Some(timeout) = explicit_timeout {
                normalized.insert("timeoutMs".to_string(), json!(timeout));
            }
            if matches!(op, "open_tab" | "reload") {
                normalized.insert("waitTimeoutMs".to_string(), json!(explicit_timeout.unwrap_or(8_000)));
            } else if matches!(op, "back" | "forward") {
                normalized.insert("waitTimeoutMs".to_string(), json!(explicit_timeout.unwrap_or(5_000)));
            }
            let max_chars_val = req
                .get("maxChars")
                .and_then(Value::as_u64)
                .map(|v| v.clamp(1_000, 120_000));
            if let Some(max_chars) = max_chars_val {
                normalized.insert("maxChars".to_string(), json!(max_chars));
            }
            let raw_limit = req.get("limit").and_then(Value::as_u64);
            if let Some(limit) = raw_limit {
                normalized.insert("limit".to_string(), json!(limit.clamp(1, 800)));
            }

            let req_ref = raw_non_empty_str(req, "ref");
            let req_selector = raw_non_empty_str(req, "selector");
            if let Some(label) = browser_agent_action_label(op, req) {
                normalized.insert("agentLabel".to_string(), Value::String(label));
            }
            match op {
                "get_page_content" => {
                    let include_html = req.get("includeHtml").and_then(Value::as_bool) == Some(true);
                    let include_links = req.get("includeLinks").and_then(Value::as_bool) != Some(false);
                    normalized.insert(
                        "jsScript".to_string(),
                        Value::String(build_read_page_content_script(
                            req_selector,
                            max_chars_val.unwrap_or(24_000),
                            include_html,
                            include_links,
                        )),
                    );
                }
                "snapshot" => {
                    let interactive_only =
                        req.get("interactiveOnly").and_then(Value::as_bool) == Some(true);
                    let max_elements = raw_limit.unwrap_or(250).clamp(10, 800);
                    normalized.insert(
                        "jsScript".to_string(),
                        Value::String(build_accessibility_snapshot_script(
                            req_selector,
                            interactive_only,
                            max_elements,
                        )),
                    );
                }
                "click" => {
                    let button = match req.get("button").and_then(Value::as_str) {
                        Some("right") => "right",
                        Some("middle") => "middle",
                        _ => "left",
                    };
                    normalized.insert("button".to_string(), Value::String(button.to_string()));
                    let click_count = if req.get("clickCount").and_then(Value::as_u64) == Some(2) {
                        2
                    } else {
                        1
                    };
                    normalized.insert("clickCount".to_string(), json!(click_count));

                    let x_val = req
                        .get("x")
                        .and_then(Value::as_f64)
                        .filter(|v| v.is_finite());
                    let y_val = req
                        .get("y")
                        .and_then(Value::as_f64)
                        .filter(|v| v.is_finite());
                    if let (Some(x), Some(y)) = (x_val, y_val) {
                        normalized.insert("x".to_string(), json!(x.round() as i64));
                        normalized.insert("y".to_string(), json!(y.round() as i64));
                    } else if req_ref.is_some() || req_selector.is_some() {
                        normalized.insert(
                            "jsScript".to_string(),
                            Value::String(build_locate_element_script(req_ref, req_selector)),
                        );
                    }
                }
                "type" => {
                    let submit = req.get("submit").and_then(Value::as_bool) == Some(true);
                    normalized.insert("submit".to_string(), Value::Bool(submit));
                    if submit {
                        normalized
                            .insert("submitKeyDispatch".to_string(), parse_browser_key_combo("Enter"));
                    }
                    if req_ref.is_some() || req_selector.is_some() {
                        normalized.insert(
                            "jsScript".to_string(),
                            Value::String(build_locate_element_script(req_ref, req_selector)),
                        );
                    }
                }
                "fill" => {
                    let clear_first = req.get("clear").and_then(Value::as_bool) != Some(false);
                    let submit = req.get("submit").and_then(Value::as_bool) == Some(true);
                    normalized.insert("submit".to_string(), Value::Bool(submit));
                    if submit {
                        normalized
                            .insert("submitKeyDispatch".to_string(), parse_browser_key_combo("Enter"));
                    }
                    let text_val = fill_or_type_text.as_deref().unwrap_or("");
                    normalized.insert(
                        "jsScript".to_string(),
                        Value::String(build_fill_target_script(
                            req_ref,
                            req_selector,
                            text_val,
                            clear_first,
                        )),
                    );
                }
                "select" => {
                    normalized.insert(
                        "jsScript".to_string(),
                        Value::String(build_select_option_script(
                            req_ref,
                            req_selector,
                            &selected_values,
                        )),
                    );
                }
                "scroll" => {
                    let delta_x = req.get("deltaX").and_then(Value::as_f64).map(|v| v.trunc() as i64);
                    let delta_y = req.get("deltaY").and_then(Value::as_f64).map(|v| v.trunc() as i64);
                    normalized.insert(
                        "jsScript".to_string(),
                        Value::String(build_scroll_page_script(
                            req_ref,
                            req_selector,
                            delta_x,
                            delta_y,
                        )),
                    );
                }
                "wait_for" => {
                    let req_text = raw_non_empty_str(req, "text");
                    let req_url = raw_non_empty_str(req, "url");
                    normalized.insert(
                        "timeoutMs".to_string(),
                        json!(explicit_timeout.unwrap_or(10_000)),
                    );
                    if let Some(delay) = req
                        .get("delayMs")
                        .and_then(Value::as_f64)
                        .filter(|v| v.is_finite() && *v > 0.0)
                    {
                        normalized.insert(
                            "delayMs".to_string(),
                            json!((delay.round() as u64).clamp(1, 30_000)),
                        );
                    }
                    if let Some(url) = req_url {
                        normalized.insert("url".to_string(), Value::String(url.to_string()));
                    } else if req_selector.is_some() || req_text.is_some() {
                        normalized.insert(
                            "jsScript".to_string(),
                            Value::String(build_wait_probe_script(req_selector, req_text)),
                        );
                    }
                }
                "evaluate" => {
                    if let Some(script) = raw_non_empty_str(req, "script") {
                        normalized.insert(
                            "jsScript".to_string(),
                            Value::String(build_evaluate_script(script)),
                        );
                    }
                }
                "console_logs" => {
                    let level = req.get("level").and_then(Value::as_str);
                    normalized.insert(
                        "logMinRank".to_string(),
                        json!(console_log_min_rank(level)),
                    );
                    normalized.insert(
                        "limit".to_string(),
                        json!(raw_limit.unwrap_or(100).clamp(1, 200)),
                    );
                }
                "network_requests" => {
                    if let Some(filter) = non_empty_str(req, "urlContains") {
                        normalized.insert("urlFilter".to_string(), Value::String(filter.to_string()));
                    }
                    normalized.insert(
                        "limit".to_string(),
                        json!(raw_limit.unwrap_or(100).clamp(1, 200)),
                    );
                }
                _ => {}
            }

            Ok(json!({
                "ok": true,
                "handled": false,
                "operation": op,
                "normalized": Value::Object(normalized),
            }))
        }
        other => Err(MeshServerError::BadRequest(format!(
            "unsupported browser.request action: {other}"
        ))),
    }
}
