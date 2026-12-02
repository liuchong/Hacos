#![allow(dead_code, clippy::all)]
//! MDP（Markdown Protocol/Payload）参考实现。
//!
//! - `parse`：MDP/1.1 解析（0001-specification.md）——标题两级分块 + 键值列表无限嵌套 + 表格容器挂载
//! - `encode`：JSON → MDP 规范序列化形式（SPEC §8 / 附录 B）
//! - `validate`：MDS/0.1 结构校验（SCHEMA.md）
//!
//! 一致性以仓库 `tests/` 用例集为门禁（见 `tests/conformance.rs`）。

use regex::Regex;
use serde::Serialize;
use serde_json::{Map, Number, Value};
use std::fmt;
use std::sync::OnceLock;

/// 本实现对应的协议版本
pub const MDP_VERSION: &str = "1.1";
/// 本实现对应的 Markdown Schema 版本
pub const MDS_VERSION: &str = "0.1";

/* ================================ 错误 ================================ */

/// 解析错误：SPEC §7 错误码 + 1 起始行号
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MdpError {
    pub code: &'static str,
    pub line: usize,
    pub message: String,
}

impl MdpError {
    fn new(code: &'static str, line: usize, detail: impl Into<String>) -> Self {
        let detail = detail.into();
        MdpError {
            code,
            line,
            message: format!("{code} (line {line}): {detail}"),
        }
    }
}

impl fmt::Display for MdpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.message)
    }
}
impl std::error::Error for MdpError {}

/* ================================ 词法辅助 ================================ */

fn leading_spaces(line: &str) -> usize {
    line.bytes().take_while(|&b| b == b' ').count()
}

/// 缩进层级 = 行首空格数 ÷ 2（§4.5）
fn indent_level(line: &str) -> usize {
    leading_spaces(line) / 2
}

/// 行首空白中是否含 tab（结构行含 tab → MDP-E009）
fn indent_has_tab(line: &str) -> bool {
    line.chars()
        .take_while(|c| *c == ' ' || *c == '\t')
        .any(|c| c == '\t')
}

/// ATX 标题：返回 (level, title)。识别 1–6 级、至多 3 空格缩进、闭合 # 序列剥除。
/// 调用方只将 1–2 级入结构，3+ 级为注释。
fn match_heading(line: &str) -> Option<(usize, String)> {
    let indent = leading_spaces(line);
    if indent > 3 {
        return None;
    }
    let s = &line[indent..];
    let level = s.bytes().take_while(|&b| b == b'#').count();
    if level == 0 || level > 6 {
        return None;
    }
    let rest = &s[level..];
    if !rest.is_empty() && !rest.starts_with([' ', '\t']) {
        return None; // "#5" 之类不是标题
    }
    let mut t = rest.trim_end_matches([' ', '\t']);
    if t.ends_with('#') {
        let run_len = t.chars().rev().take_while(|&c| c == '#').count();
        let run_start = t.len() - run_len; // '#' 单字节，安全
        if run_start == 0 || t[..run_start].ends_with([' ', '\t']) {
            t = t[..run_start].trim_end_matches([' ', '\t']);
        }
    }
    Some((level, t.trim().to_string()))
}

/// 键值列表项：返回 "- " 之后的内容（任意缩进层级）
fn match_kv_item(line: &str) -> Option<&str> {
    let indent = leading_spaces(line);
    line[indent..].strip_prefix("- ")
}

fn is_pipe_line(line: &str) -> bool {
    let indent = leading_spaces(line);
    let s = line[indent..].trim_end();
    s.len() >= 2 && s.starts_with('|') && s.ends_with('|')
}

/// 表格行切分（识别 \| 转义）。行首 | 与行尾 | 为边界，不计入单元格。
fn split_row(line: &str) -> Vec<String> {
    let indent = leading_spaces(line);
    let chars: Vec<char> = line[indent..].chars().collect();
    let mut cells = Vec::new();
    let mut cur = String::new();
    let mut i = 1; // 跳过行首 |
    while i < chars.len() {
        let c = chars[i];
        if c == '\\' && i + 1 < chars.len() && chars[i + 1] == '|' {
            cur.push('|');
            i += 2;
            continue;
        }
        if c == '|' {
            cells.push(std::mem::take(&mut cur));
        } else {
            cur.push(c);
        }
        i += 1;
    }
    cells.iter().map(|c| c.trim().to_string()).collect()
}

fn is_separator_cell(c: &str) -> bool {
    let c = c.strip_prefix(':').unwrap_or(c);
    let c = c.strip_suffix(':').unwrap_or(c);
    !c.is_empty() && c.bytes().all(|b| b == b'-')
}

fn is_separator_line(line: &str) -> bool {
    if !is_pipe_line(line) {
        return false;
    }
    let cells = split_row(line);
    !cells.is_empty() && cells.iter().all(|c| is_separator_cell(c))
}

fn fence_open(line: &str) -> Option<(char, usize)> {
    let indent = leading_spaces(line);
    if indent > 3 {
        return None;
    }
    let s = &line[indent..];
    let ch = s.chars().next()?;
    if ch != '`' && ch != '~' {
        return None;
    }
    let len = s.chars().take_while(|&c| c == ch).count();
    (len >= 3).then_some((ch, len))
}

fn fence_close(line: &str, ch: char, len: usize) -> bool {
    let indent = leading_spaces(line);
    if indent > 3 {
        return false;
    }
    let s = line[indent..].trim_end_matches([' ', '\t']);
    !s.is_empty() && s.chars().all(|c| c == ch) && s.chars().count() >= len
}

/* ================================ §5 类型系统 ================================ */

fn is_json_number(s: &str) -> bool {
    let b = s.as_bytes();
    let mut i = 0;
    if i < b.len() && b[i] == b'-' {
        i += 1;
    }
    if i >= b.len() {
        return false;
    }
    if b[i] == b'0' {
        i += 1;
    } else if b[i].is_ascii_digit() {
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
    } else {
        return false;
    }
    if i < b.len() && b[i] == b'.' {
        i += 1;
        if i >= b.len() || !b[i].is_ascii_digit() {
            return false;
        }
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
    }
    if i < b.len() && (b[i] == b'e' || b[i] == b'E') {
        i += 1;
        if i < b.len() && (b[i] == b'+' || b[i] == b'-') {
            i += 1;
        }
        if i >= b.len() || !b[i].is_ascii_digit() {
            return false;
        }
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
    }
    i == b.len()
}

fn to_number(s: &str) -> Value {
    if !s.contains(['.', 'e', 'E']) {
        if let Ok(v) = s.parse::<i64>() {
            return Value::Number(v.into());
        }
        if let Ok(v) = s.parse::<u64>() {
            return Value::Number(v.into());
        }
    }
    match s.parse::<f64>() {
        Ok(f) if f.is_finite() => Number::from_f64(f)
            .map(Value::Number)
            .unwrap_or(Value::Null),
        // 超出 f64 范围的数值字面量：回退为字符串，绝不静默产出 inf
        _ => Value::String(s.to_string()),
    }
}

fn unquote(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('"') => out.push('"'),
            Some('\\') => out.push('\\'),
            Some('n') => out.push('\n'),
            Some('t') => out.push('\t'),
            Some('r') => out.push('\r'),
            Some(other) => {
                out.push('\\');
                out.push(other);
            }
            None => out.push('\\'),
        }
    }
    out
}

/// §5.1 类型推导（raw 已完成首尾裁剪；空值 -> null）
fn type_value(raw: &str) -> Value {
    if raw.is_empty() {
        return Value::Null;
    }
    let b = raw.as_bytes();
    if raw.len() >= 2 && b[0] == b'"' && b[raw.len() - 1] == b'"' {
        return Value::String(unquote(&raw[1..raw.len() - 1]));
    }
    if is_json_number(raw) {
        return to_number(raw);
    }
    match raw {
        "true" => Value::Bool(true),
        "false" => Value::Bool(false),
        "null" => Value::Null,
        "{}" => Value::Object(Map::new()),
        "[]" => Value::Array(Vec::new()),
        _ => Value::String(raw.to_string()),
    }
}

/* ================================ 解析 ================================ */

enum Body {
    Fresh,
    Object(Map<String, Value>),
    List(Vec<Value>),
    Elements(Vec<Value>),
}

struct Section {
    body: Body,
    children: Vec<(String, Section)>,
}

impl Section {
    fn new() -> Self {
        Section {
            body: Body::Fresh,
            children: Vec::new(),
        }
    }
}

/// 嵌套栈帧：一帧 = 一层打开的对象/容器（item_level = 其直接子项的缩进层级）
struct Frame {
    item_level: usize,
    key: String,
    body: Body,
}

/// 当前标题上下文（标题固定两级）
enum Ctx {
    Root,
    H1(usize),
    H2(usize, usize),
}

fn section_mut<'a>(root: &'a mut Section, ctx: &Ctx) -> &'a mut Section {
    match ctx {
        Ctx::Root => root,
        Ctx::H1(a) => &mut root.children[*a].1,
        Ctx::H2(a, b) => &mut root.children[*a].1.children[*b].1,
    }
}

fn body_value(b: Body) -> Value {
    match b {
        Body::Object(m) => Value::Object(m),
        Body::List(rows) => Value::Array(rows),
        Body::Elements(items) => Value::Array(items),
        Body::Fresh => Value::Object(Map::new()),
    }
}

fn map_contains(body: &Body, key: &str) -> bool {
    matches!(body, Body::Object(m) if m.contains_key(key))
}

/// 向帧内插入键值（重复键 → E003；列表帧/元素帧 → E002）
fn insert_kv(frame: &mut Frame, key: String, v: Value, ln: usize) -> Result<(), MdpError> {
    match &mut frame.body {
        Body::List(_) | Body::Elements(_) => {
            Err(MdpError::new("MDP-E002", ln, "kv inside list body"))
        }
        Body::Fresh => {
            let mut m = Map::new();
            m.insert(key, v);
            frame.body = Body::Object(m);
            Ok(())
        }
        Body::Object(map) => {
            if map.contains_key(&key) {
                return Err(MdpError::new(
                    "MDP-E003",
                    ln,
                    format!("duplicate key: {key}"),
                ));
            }
            map.insert(key, v);
            Ok(())
        }
    }
}

/// 弹出一帧并折叠进父帧（空键帧 = 数组元素 → 压入父帧的元素序列）
fn fold_pop(stack: &mut Vec<Frame>, ln: usize) -> Result<(), MdpError> {
    let f = stack.pop().expect("fold_pop on non-empty stack");
    let parent = stack.last_mut().expect("base frame");
    if f.key.is_empty() {
        // 空键帧 = 数组元素；内容为空 → 元素为 null（§4.6）
        let v = if matches!(f.body, Body::Fresh) {
            Value::Null
        } else {
            body_value(f.body)
        };
        return match &mut parent.body {
            Body::Elements(items) => {
                items.push(v);
                Ok(())
            }
            Body::Fresh => {
                parent.body = Body::Elements(vec![v]);
                Ok(())
            }
            _ => Err(MdpError::new("MDP-E002", ln, "element mixed with kv/table")),
        };
    }
    insert_kv(parent, f.key, body_value(f.body), ln)
}

/// 未决容器（`- key:` 无值）落空 → 插入 null
fn resolve_pending_null(
    stack: &mut [Frame],
    pending: &mut Option<(usize, String)>,
    ln: usize,
) -> Result<(), MdpError> {
    if let Some((_, key)) = pending.take() {
        insert_kv(
            stack.last_mut().expect("pending frame"),
            key,
            Value::Null,
            ln,
        )?;
    }
    Ok(())
}

/// 段落切换：结算未决容器、折叠嵌套栈、把基帧内容写回段落
fn flush_context(
    root: &mut Section,
    ctx: &Ctx,
    stack: &mut Vec<Frame>,
    pending: &mut Option<(usize, String)>,
    ln: usize,
) -> Result<(), MdpError> {
    resolve_pending_null(stack, pending, ln)?;
    while stack.len() > 1 {
        fold_pop(stack, ln)?;
    }
    let base = stack.remove(0);
    section_mut(root, ctx).body = base.body;
    stack.push(Frame {
        item_level: 0,
        key: String::new(),
        body: Body::Fresh,
    });
    Ok(())
}

fn parse_kv_rest(rest: &str) -> Option<(String, Option<Value>)> {
    if let Some(idx) = rest.find(": ") {
        let key = rest[..idx].trim().to_string();
        let value = type_value(rest[idx + 2..].trim());
        Some((key, Some(value)))
    } else if rest.ends_with(':') {
        Some((rest[..rest.len() - 1].trim().to_string(), None))
    } else {
        None // 不匹配键值文法 -> 注释
    }
}

/// 消费一张表格（当前行为表头，lines[i+1] 为分隔行），推进 i 至最后一行
fn consume_table(lines: &[&str], i: &mut usize, ln: usize) -> Result<Vec<Value>, MdpError> {
    let header = split_row(lines[*i]);
    {
        let mut seen = std::collections::HashSet::new();
        for c in &header {
            if c.is_empty() || !seen.insert(c.clone()) {
                return Err(MdpError::new(
                    "MDP-E005",
                    ln,
                    "empty or duplicate header cell",
                ));
            }
        }
    }
    let mut rows = Vec::new();
    let scalar_col = header.len() == 1; // 单列表格 -> 标量数组（SPEC §4.3）
    *i += 2; // 跳过表头与分隔行
    while *i < lines.len() && is_pipe_line(lines[*i]) {
        let cells = split_row(lines[*i]);
        if cells.len() != header.len() {
            return Err(MdpError::new(
                "MDP-E004",
                *i + 1,
                format!("row has {} cells, header has {}", cells.len(), header.len()),
            ));
        }
        if scalar_col {
            rows.push(type_value(&cells[0]));
        } else {
            let mut obj = Map::new();
            for (k, c) in header.iter().zip(cells.iter()) {
                // 空单元格 = 键缺失（§4.3）；字面 `null` 须显式书写
                if c.is_empty() {
                    continue;
                }
                obj.insert(k.clone(), type_value(c));
            }
            rows.push(Value::Object(obj));
        }
        *i += 1;
    }
    *i -= 1; // 停在被消费的最后一行
    Ok(rows)
}

/// 解析 MDP 文档为 JSON 值（恒为对象）。失败返回 SPEC §7 错误码与行号。
pub fn parse(text: &str) -> Result<Value, MdpError> {
    let text = text.strip_prefix('\u{FEFF}').unwrap_or(text); // §10 BOM
    let norm = text.replace("\r\n", "\n").replace('\r', "\n"); // §10 CRLF
    let lines: Vec<&str> = norm.split('\n').collect();

    let mut root = Section::new();
    let mut ctx = Ctx::Root;
    let mut stack: Vec<Frame> = vec![Frame {
        item_level: 0,
        key: String::new(),
        body: Body::Fresh,
    }];
    let mut pending: Option<(usize, String)> = None;
    let mut fence: Option<(char, usize)> = None;

    let mut i = 0;
    while i < lines.len() {
        let line = lines[i];
        let ln = i + 1;

        // 1. 围栏代码块整体跳过（§6）
        if let Some((ch, len)) = fence {
            if fence_close(line, ch, len) {
                fence = None;
            }
            i += 1;
            continue;
        }
        if let Some(f) = fence_open(line) {
            fence = Some(f);
            i += 1;
            continue;
        }

        // 结构行缩进含 tab → MDP-E009（§4.5）
        if indent_has_tab(line) {
            let t = line.trim_start();
            if t.starts_with("- ") || t.starts_with('|') {
                return Err(MdpError::new("MDP-E009", ln, "tab in indentation"));
            }
            i += 1;
            continue;
        }

        // 2. ATX 标题（仅 # / ## 入结构）
        if let Some((level, title)) = match_heading(line) {
            if level > 2 {
                i += 1;
                continue; // ###+ 为注释，不打断结构
            }
            if title.is_empty() {
                return Err(MdpError::new("MDP-E007", ln, "empty heading title"));
            }
            flush_context(&mut root, &ctx, &mut stack, &mut pending, ln)?;
            if level == 1 {
                if map_contains(&root.body, &title)
                    || root.children.iter().any(|(n, _)| *n == title)
                {
                    return Err(MdpError::new(
                        "MDP-E003",
                        ln,
                        format!("duplicate key: {title}"),
                    ));
                }
                root.children.push((title, Section::new()));
                ctx = Ctx::H1(root.children.len() - 1);
            } else {
                let h1i = match ctx {
                    Ctx::H1(a) | Ctx::H2(a, _) => a,
                    Ctx::Root => {
                        return Err(MdpError::new("MDP-E001", ln, format!("orphan h2: {title}")));
                    }
                };
                let h1 = &mut root.children[h1i].1;
                if matches!(h1.body, Body::List(_) | Body::Elements(_)) {
                    return Err(MdpError::new("MDP-E002", ln, "h2 inside list section"));
                }
                if map_contains(&h1.body, &title) || h1.children.iter().any(|(n, _)| *n == title) {
                    return Err(MdpError::new(
                        "MDP-E003",
                        ln,
                        format!("duplicate key: {title}"),
                    ));
                }
                h1.children.push((title, Section::new()));
                ctx = Ctx::H2(h1i, h1.children.len() - 1);
            }
            i += 1;
            continue;
        }

        // 3. 键值字段、嵌套容器与元素标记（§4.2、§4.6）
        if let Some(rest) = match_kv_item(line) {
            if let Some((key, val_opt)) = parse_kv_rest(rest) {
                let l = indent_level(line);
                if key.is_empty() {
                    // 元素标记 `- :`（§4.6）
                    // 结算未决容器：`- key:` + 更深一级元素标记 → 该键的数组值
                    if let Some((pl, pkey)) = pending.take() {
                        if l == pl + 1 {
                            {
                                let top = stack.last().expect("mdp invariant");
                                if !matches!(top.body, Body::Fresh | Body::Object(_)) {
                                    return Err(MdpError::new(
                                        "MDP-E002",
                                        ln,
                                        "element marker inside list body",
                                    ));
                                }
                                if map_contains(&top.body, &pkey) {
                                    return Err(MdpError::new(
                                        "MDP-E003",
                                        ln,
                                        format!("duplicate key: {pkey}"),
                                    ));
                                }
                            }
                            stack.push(Frame {
                                item_level: l,
                                key: pkey,
                                body: Body::Elements(Vec::new()),
                            });
                        } else {
                            insert_kv(
                                stack.last_mut().expect("mdp invariant"),
                                pkey,
                                Value::Null,
                                ln,
                            )?;
                        }
                    }
                    // 弹栈到本层级（上一元素帧随之折叠入列）
                    while stack.last().expect("mdp invariant").item_level > l {
                        fold_pop(&mut stack, ln)?;
                    }
                    if stack.last().expect("mdp invariant").item_level < l {
                        return Err(MdpError::new(
                            "MDP-E009",
                            ln,
                            "indent jump without container",
                        ));
                    }
                    if stack.len() == 1 {
                        // 基帧：序言区（根级）→ E006；层级 ≥ 2 无容器承接 → E006
                        if matches!(ctx, Ctx::Root) {
                            return Err(MdpError::new(
                                "MDP-E006",
                                ln,
                                "element marker at root level",
                            ));
                        }
                        if l >= 2 {
                            return Err(MdpError::new(
                                "MDP-E006",
                                ln,
                                "element marker has no container at this level",
                            ));
                        }
                    }
                    // 附着到当前块：Fresh → Elements；Object/List → E002（在标记行报错）
                    {
                        let top = stack.last_mut().expect("mdp invariant");
                        match &mut top.body {
                            Body::Elements(_) => {}
                            Body::Fresh => top.body = Body::Elements(Vec::new()),
                            _ => {
                                return Err(MdpError::new(
                                    "MDP-E002",
                                    ln,
                                    "element marker mixed with kv/table",
                                ));
                            }
                        }
                    }
                    match val_opt {
                        // 内联标量元素：直接入列
                        Some(v) => {
                            let top = stack.last_mut().expect("mdp invariant");
                            match &mut top.body {
                                Body::Elements(items) => items.push(v),
                                _ => unreachable!("body converted to Elements above"),
                            }
                        }
                        // 对象元素：开一个匿名帧承接更深内容
                        None => stack.push(Frame {
                            item_level: l + 1,
                            key: String::new(),
                            body: Body::Fresh,
                        }),
                    }
                    i += 1;
                    continue;
                }
                // 结算未决容器
                if let Some((pl, pkey)) = pending.take() {
                    if l == pl + 1 {
                        stack.push(Frame {
                            item_level: l,
                            key: pkey,
                            body: Body::Object(Map::new()),
                        });
                    } else {
                        insert_kv(
                            stack.last_mut().expect("mdp invariant"),
                            pkey,
                            Value::Null,
                            ln,
                        )?;
                    }
                }
                // 弹栈到本层级
                while stack.last().expect("mdp invariant").item_level > l {
                    fold_pop(&mut stack, ln)?;
                }
                if stack.last().expect("mdp invariant").item_level < l {
                    return Err(MdpError::new(
                        "MDP-E009",
                        ln,
                        "indent jump without container",
                    ));
                }
                match val_opt {
                    Some(v) => insert_kv(stack.last_mut().expect("mdp invariant"), key, v, ln)?,
                    None => pending = Some((l, key)),
                }
            }
            i += 1;
            continue;
        }

        // 4. 表格（§4.3，需表头 + 分隔行；否则整行按注释处理）
        if is_pipe_line(line) && i + 1 < lines.len() && is_separator_line(lines[i + 1]) {
            let t = indent_level(line);
            let mut claimed = false;
            if let Some((pl, pkey)) = pending.take() {
                if t == pl + 1 {
                    claimed = true;
                    // 容器挂载：表格成为该键的数组值
                    {
                        let top = stack.last().expect("mdp invariant");
                        if matches!(top.body, Body::List(_)) {
                            return Err(MdpError::new("MDP-E002", ln, "table inside list body"));
                        }
                        if map_contains(&top.body, &pkey) {
                            return Err(MdpError::new(
                                "MDP-E003",
                                ln,
                                format!("duplicate key: {pkey}"),
                            ));
                        }
                    }
                    let rows = consume_table(&lines, &mut i, ln)?;
                    stack.push(Frame {
                        item_level: t,
                        key: pkey,
                        body: Body::List(rows),
                    });
                } else {
                    insert_kv(
                        stack.last_mut().expect("mdp invariant"),
                        pkey,
                        Value::Null,
                        ln,
                    )?;
                }
            }
            if !claimed && stack.len() > 1 && stack.last().expect("mdp invariant").item_level == t {
                // 元素 / 容器帧内的表格（如数组套数组：元素内容是一张表）
                let top = stack.last().expect("mdp invariant");
                if !matches!(top.body, Body::Fresh) {
                    return Err(MdpError::new(
                        "MDP-E002",
                        ln,
                        "table mixed with kv/elements",
                    ));
                }
                claimed = true;
                let rows = consume_table(&lines, &mut i, ln)?;
                stack.last_mut().expect("mdp invariant").body = Body::List(rows);
            }
            if !claimed {
                if matches!(ctx, Ctx::Root) {
                    return Err(MdpError::new("MDP-E006", ln, "table outside any section"));
                }
                if t >= 2 {
                    return Err(MdpError::new(
                        "MDP-E006",
                        ln,
                        "table has no container at this level",
                    ));
                }
                let rows = consume_table(&lines, &mut i, ln)?;
                while stack.len() > 1 {
                    fold_pop(&mut stack, ln)?;
                }
                let base = &mut stack[0];
                if !matches!(base.body, Body::Fresh) {
                    return Err(MdpError::new(
                        "MDP-E002",
                        ln,
                        "table mixed with kv/subsection/table",
                    ));
                }
                base.body = Body::List(rows);
            }
            i += 1;
            continue;
        }

        // 5. 其余一切 -> 注释
        i += 1;
    }

    // 文档结束：结算当前上下文
    flush_context(&mut root, &ctx, &mut stack, &mut pending, lines.len())?;
    Ok(finalize(&root))
}

fn finalize(sec: &Section) -> Value {
    match &sec.body {
        Body::List(rows) => return Value::Array(rows.clone()),
        Body::Elements(items) => return Value::Array(items.clone()),
        _ => {}
    }
    let mut map = match &sec.body {
        Body::Object(m) => m.clone(),
        _ => Map::new(),
    };
    for (name, child) in &sec.children {
        map.insert(name.clone(), finalize(child));
    }
    Value::Object(map)
}

/* ================================ MDS/0.1 校验 ================================ */

/// 单条违规
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Violation {
    pub path: String,
    pub rule: String,
    pub expected: String,
    pub actual: String,
}

/// 校验报告
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Report {
    pub ok: bool,
    pub errors: Vec<Violation>,
}

fn date_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^\d{4}-\d{2}-\d{2}$").expect("mdp invariant"))
}

fn datetime_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"^\d{4}-\d{2}-\d{2}[T ][0-2]\d:[0-5]\d(:[0-5]\d(\.\d+)?)?(Z|[+-][0-2]\d:?[0-5]\d)?$",
        )
        .expect("mdp invariant")
    })
}

fn valid_date(s: &str) -> bool {
    if !date_re().is_match(s) {
        return false;
    }
    let (y, m, d): (u32, u32, u32) = (
        s[0..4].parse().expect("mdp invariant"),
        s[5..7].parse().expect("mdp invariant"),
        s[8..10].parse().expect("mdp invariant"),
    );
    if !(1..=12).contains(&m) {
        return false;
    }
    let leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    let dim = match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        _ => {
            if leap {
                29
            } else {
                28
            }
        }
    };
    (1..=dim).contains(&d)
}

fn valid_datetime(s: &str) -> bool {
    datetime_re().is_match(s)
        && valid_date(&s[..10])
        && s[11..13].parse::<u32>().map_or(false, |h| h < 24)
}

fn is_int(v: &Value) -> bool {
    match v {
        Value::Number(n) => {
            n.is_i64()
                || n.is_u64()
                || n.as_f64()
                    .map_or(false, |f| f.is_finite() && f.fract() == 0.0)
        }
        _ => false,
    }
}

fn jtype(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => {
            if is_int(v) {
                "int"
            } else {
                "float"
            }
        }
        Value::String(_) => "string",
        Value::Array(_) => "list",
        Value::Object(_) => "object",
    }
}

fn type_ok(v: &Value, t: &str) -> bool {
    match t {
        "string" => v.is_string(),
        "int" => is_int(v),
        "float" | "number" => v.is_number(),
        "bool" => v.is_boolean(),
        "null" => v.is_null(),
        "date" => v.as_str().map_or(false, valid_date),
        "datetime" => v.as_str().map_or(false, valid_datetime),
        _ => true, // 未知类型：前向兼容，放行
    }
}

fn value_string(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

struct Decl<'a> {
    kind: &'a str,
    required: bool,
    additional: bool,
    min_rows: Option<i64>,
    max_rows: Option<i64>,
}

fn get_path<'a>(mut cur: &'a Value, path: &str) -> Option<&'a Value> {
    for part in path.split('.') {
        cur = cur.as_object()?.get(part)?;
    }
    Some(cur)
}

#[allow(clippy::too_many_arguments)]
fn check_fields(
    obj: &Map<String, Value>,
    rules: &[Value],
    path: &str,
    additional: bool,
    errors: &mut Vec<Violation>,
) {
    let mut declared = std::collections::HashSet::new();
    for r in rules {
        let Some(rule) = r.as_object() else { continue };
        let Some(name) = rule.get("name").and_then(Value::as_str) else {
            continue;
        };
        if name.is_empty() {
            continue;
        }
        declared.insert(name.to_string());
        let p = format!("{path}.{name}");
        let Some(v) = obj.get(name) else {
            if rule.get("required") == Some(&Value::Bool(true)) {
                errors.push(Violation {
                    path: p,
                    rule: "required".into(),
                    expected: "字段存在".into(),
                    actual: "缺失".into(),
                });
            }
            continue;
        };
        let t = rule.get("type").and_then(Value::as_str).unwrap_or("any");
        if t != "any" && !type_ok(v, t) {
            errors.push(Violation {
                path: p,
                rule: "type".into(),
                expected: t.into(),
                actual: jtype(v).into(),
            });
            continue; // 类型不符则跳过后续约束
        }
        if let Some(e) = rule
            .get("enum")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            let allowed: Vec<&str> = e.split(',').map(str::trim).collect();
            let actual = value_string(v);
            if !allowed.iter().any(|a| *a == actual) {
                errors.push(Violation {
                    path: p.clone(),
                    rule: "enum".into(),
                    expected: allowed.join(" | "),
                    actual,
                });
            }
        }
        if let Some(n) = v.as_f64() {
            if let Some(min) = rule.get("min").and_then(Value::as_f64) {
                if n < min {
                    errors.push(Violation {
                        path: p.clone(),
                        rule: "min".into(),
                        expected: format!(">= {min}"),
                        actual: value_string(v),
                    });
                }
            }
            if let Some(max) = rule.get("max").and_then(Value::as_f64) {
                if n > max {
                    errors.push(Violation {
                        path: p.clone(),
                        rule: "max".into(),
                        expected: format!("<= {max}"),
                        actual: value_string(v),
                    });
                }
            }
        }
        if let Some(s) = v.as_str() {
            let len = s.chars().count() as i64;
            if let Some(min_len) = rule.get("min_len").and_then(Value::as_i64) {
                if len < min_len {
                    errors.push(Violation {
                        path: p.clone(),
                        rule: "min_len".into(),
                        expected: format!(">= {min_len}"),
                        actual: len.to_string(),
                    });
                }
            }
            if let Some(max_len) = rule.get("max_len").and_then(Value::as_i64) {
                if len > max_len {
                    errors.push(Violation {
                        path: p.clone(),
                        rule: "max_len".into(),
                        expected: format!("<= {max_len}"),
                        actual: len.to_string(),
                    });
                }
            }
            if let Some(pat) = rule
                .get("pattern")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                match Regex::new(pat) {
                    Ok(re) if !re.is_match(s) => errors.push(Violation {
                        path: p.clone(),
                        rule: "pattern".into(),
                        expected: format!("/{pat}/"),
                        actual: s.to_string(),
                    }),
                    Err(_) => errors.push(Violation {
                        path: p.clone(),
                        rule: "pattern".into(),
                        expected: "合法正则".into(),
                        actual: pat.to_string(),
                    }),
                    _ => {}
                }
            }
        }
    }
    if !additional {
        for (k, v) in obj {
            if declared.contains(k) || v.is_object() || v.is_array() {
                continue; // 段落不受 additional 约束
            }
            errors.push(Violation {
                path: format!("{path}.{k}"),
                rule: "additional".into(),
                expected: "未声明字段禁止".into(),
                actual: "存在".into(),
            });
        }
    }
}

/// 以 MDS 模式文档（已解析）校验 MDP 数据文档（已解析）。
pub fn validate(data: &Value, schema: &Value) -> Report {
    let mut errors = Vec::new();
    let empty = Map::new();
    let schema = schema.as_object().unwrap_or(&empty);

    let preamble_rules = schema.get("Preamble").and_then(Value::as_array);
    let sections_rows = schema.get("Sections").and_then(Value::as_array);

    // 字段定义段：除保留名外的所有列表型顶层段落
    let mut field_defs: Vec<(&str, &[Value])> = Vec::new();
    for (k, v) in schema {
        if k != "Preamble" && k != "Sections" {
            if let Value::Array(rows) = v {
                field_defs.push((k, rows));
            }
        }
    }

    let mut decls: Map<String, Value> = Map::new();
    if let Some(rows) = sections_rows {
        for r in rows {
            if let Some(name) = r
                .get("name")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                decls.insert(name.to_string(), r.clone());
            }
        }
    }

    let decl_for = |path: &str, has_def: bool| -> Decl<'_> {
        let d = decls.get(path);
        Decl {
            kind: d
                .and_then(|x| x.get("kind"))
                .and_then(Value::as_str)
                .filter(|k| *k == "object" || *k == "list")
                .unwrap_or("any"),
            required: d
                .and_then(|x| x.get("required"))
                .and_then(Value::as_bool)
                .unwrap_or(false)
                || (sections_rows.is_none() && has_def), // §5 缺省行为
            additional: d
                .and_then(|x| x.get("additional"))
                .and_then(Value::as_bool)
                .unwrap_or(true),
            min_rows: d.and_then(|x| x.get("min_rows")).and_then(Value::as_i64),
            max_rows: d.and_then(|x| x.get("max_rows")).and_then(Value::as_i64),
        }
    };

    // §6 根级字段（未声明的根级标量始终放行）
    if let Some(rules) = preamble_rules {
        if let Value::Object(obj) = data {
            check_fields(obj, rules, "preamble", true, &mut errors);
        }
    }

    // §7 段落校验：字段定义段与声明段的并集（定义在前，声明在后，各自按文档顺序）
    let mut paths: Vec<&str> = field_defs.iter().map(|(p, _)| *p).collect();
    for name in decls.keys() {
        if !paths.iter().any(|p| p == name) {
            paths.push(name);
        }
    }

    for path in paths {
        let def = field_defs
            .iter()
            .find(|(p, _)| *p == path)
            .map(|(_, rows)| *rows);
        let decl = decl_for(path, def.is_some());
        let Some(seg) = get_path(data, path) else {
            if decl.required {
                errors.push(Violation {
                    path: path.to_string(),
                    rule: "required".into(),
                    expected: "段落存在".into(),
                    actual: "缺失".into(),
                });
            }
            continue;
        };
        match seg {
            Value::Array(rows) => {
                if decl.kind == "object" {
                    errors.push(Violation {
                        path: path.to_string(),
                        rule: "kind".into(),
                        expected: "object".into(),
                        actual: "list".into(),
                    });
                }
                if let Some(min) = decl.min_rows {
                    if (rows.len() as i64) < min {
                        errors.push(Violation {
                            path: path.to_string(),
                            rule: "min_rows".into(),
                            expected: format!(">= {min}"),
                            actual: rows.len().to_string(),
                        });
                    }
                }
                if let Some(max) = decl.max_rows {
                    if (rows.len() as i64) > max {
                        errors.push(Violation {
                            path: path.to_string(),
                            rule: "max_rows".into(),
                            expected: format!("<= {max}"),
                            actual: rows.len().to_string(),
                        });
                    }
                }
                if let Some(rules) = def {
                    for (i, row) in rows.iter().enumerate() {
                        if let Value::Object(obj) = row {
                            check_fields(
                                obj,
                                rules,
                                &format!("{path}[{i}]"),
                                decl.additional,
                                &mut errors,
                            );
                        }
                    }
                }
            }
            Value::Object(obj) => {
                if decl.kind == "list" {
                    errors.push(Violation {
                        path: path.to_string(),
                        rule: "kind".into(),
                        expected: "list".into(),
                        actual: "object".into(),
                    });
                }
                if let Some(rules) = def {
                    check_fields(obj, rules, path, decl.additional, &mut errors);
                }
            }
            _ => {} // 段落恒为对象或数组（MDP 数据模型保证）
        }
    }

    Report {
        ok: errors.is_empty(),
        errors,
    }
}

/* ================================ 编码（JSON -> MDP，SPEC §8） ================================ */

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EncodeError {
    /// 根值必须是对象（MDP 文档 = 根对象）
    RootNotObject,
    /// 数组元素同构性破坏（对象与标量混合）
    MixedArray(String),
    /// 表格行内出现嵌套值（单元格只能是标量）
    NestedInTable(String),
}

impl fmt::Display for EncodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            EncodeError::RootNotObject => write!(f, "root value must be an object"),
            EncodeError::MixedArray(p) => write!(f, "array mixes objects and scalars at: {p}"),
            EncodeError::NestedInTable(p) => write!(f, "nested value inside table row at: {p}"),
        }
    }
}
impl std::error::Error for EncodeError {}

fn is_scalar(v: &Value) -> bool {
    !v.is_object() && !v.is_array()
}

/// 字符串 -> 键值/单元格可用的字面量（必要时加引号并转义）
fn quote_string(s: &str) -> String {
    let needs_quote = s.is_empty()
        || is_json_number(s)
        || matches!(s, "true" | "false" | "null")
        || s != s.trim()
        || (s.len() >= 2 && s.starts_with('"') && s.ends_with('"'))
        || s.contains(['\n', '\r']);
    if !needs_quote {
        return s.to_string();
    }
    let mut out = String::from("\"");
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            '\r' => out.push_str("\\r"),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn scalar_text(v: &Value) -> String {
    match v {
        Value::Null => "null".to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => n.to_string(),
        Value::String(s) => quote_string(s),
        _ => unreachable!("scalar_text on non-scalar"),
    }
}

fn cell_text(v: &Value, path: &str) -> Result<String, EncodeError> {
    match v {
        Value::Null => Ok("null".to_string()), // 空单元格 = 键缺失；null 须显式书写（§4.3）
        other if is_scalar(other) => Ok(scalar_text(other).replace('|', "\\|")),
        _ => Err(EncodeError::NestedInTable(path.to_string())),
    }
}

fn push_block_sep(out: &mut String) {
    if !out.is_empty() {
        out.push('\n');
    }
}

/// 输出对象体（标量字段在前，嵌套子项在后，保持相对顺序）
fn encode_object_body(
    out: &mut String,
    obj: &Map<String, Value>,
    ilvl: usize,
    path: &str,
) -> Result<(), EncodeError> {
    let ind = "  ".repeat(ilvl);
    for (k, v) in obj {
        if is_scalar(v) {
            out.push_str(&format!("{ind}- {k}: {}\n", scalar_text(v)));
        }
    }
    for (k, v) in obj {
        if !is_scalar(v) {
            encode_nested(out, ilvl, k, v, &format!("{path}.{k}"))?;
        }
    }
    Ok(())
}

/// 输出一个数组：空数组→零行单列表格（段落级）；标量→单列表格；扁平对象→多列表格；
/// 其余（深层/异构/单元素对象数组）→ 元素标记序列（§4.6）。整体缩进 ilvl 层
fn encode_array(
    out: &mut String,
    rows: &[Value],
    ilvl: usize,
    path: &str,
) -> Result<(), EncodeError> {
    let ind = "  ".repeat(ilvl);
    if rows.is_empty() {
        // 零行表格 -> 解析为空数组，保真往返
        out.push_str(&format!("{ind}| value |\n{ind}| --- |\n"));
        return Ok(());
    }
    if rows.iter().all(is_scalar) {
        // 标量数组 -> 单列表格（SPEC §4.3；无损往返）
        out.push_str(&format!("{ind}| value |\n{ind}| --- |\n"));
        for v in rows {
            out.push_str(&format!("{ind}| {} |\n", cell_text(v, path)?));
        }
        return Ok(());
    }
    let all_flat_objects = rows
        .iter()
        .all(|r| r.as_object().is_some_and(|o| o.values().all(is_scalar)));
    // 列 = 各行键的并集，按首次出现顺序；缺失键 -> 空单元格（= 键缺失）。
    // 单键对象数组不能走表格（单列 = 标量数组语义），落入元素标记序列
    let mut cols: Vec<String> = Vec::new();
    if all_flat_objects {
        for row in rows {
            for k in row.as_object().expect("mdp invariant").keys() {
                if !cols.contains(k) {
                    cols.push(k.clone());
                }
            }
        }
    }
    if cols.len() > 1 {
        let header: Vec<String> = cols.iter().map(|c| c.replace('|', "\\|")).collect();
        out.push_str(&format!("{ind}| {} |\n", header.join(" | ")));
        out.push_str(&format!(
            "{ind}|{}|\n",
            cols.iter().map(|_| " --- ").collect::<Vec<_>>().join("|")
        ));
        for row in rows {
            let obj = row.as_object().expect("mdp invariant");
            let mut cells = Vec::new();
            for c in &cols {
                let cell = match obj.get(c) {
                    Some(v) => cell_text(v, &format!("{path}.{c}"))?,
                    None => String::new(), // 缺失键 -> 空单元格
                };
                cells.push(cell);
            }
            out.push_str(&format!("{ind}| {} |\n", cells.join(" | ")));
        }
        return Ok(());
    }
    // 元素标记序列：标量元素内联；对象元素缩进；数组元素递归
    for v in rows {
        match v {
            Value::Object(obj) if !obj.is_empty() => {
                out.push_str(&format!("{ind}- :\n"));
                encode_object_body(out, obj, ilvl + 1, path)?;
            }
            Value::Array(arr) if !arr.is_empty() => {
                out.push_str(&format!("{ind}- :\n"));
                encode_array(out, arr, ilvl + 1, path)?;
            }
            // 标量 / 空对象 / 空数组 -> 内联（`{}` / `[]` 字面量，§5.1）
            Value::Object(_) => out.push_str(&format!("{ind}- : {{}}\n")),
            Value::Array(_) => out.push_str(&format!("{ind}- : []\n")),
            _ => out.push_str(&format!("{ind}- : {}\n", scalar_text(v))),
        }
    }
    Ok(())
}

/// 嵌套容器：`- key:` + 更深一级内容（ilvl 从 1 起）
fn encode_nested(
    out: &mut String,
    ilvl: usize,
    key: &str,
    value: &Value,
    path: &str,
) -> Result<(), EncodeError> {
    let ind = "  ".repeat(ilvl);
    match value {
        Value::Object(obj) => {
            if obj.is_empty() {
                out.push_str(&format!("{ind}- {key}: {{}}\n")); // 空对象字面量（§5.1）
                return Ok(());
            }
            out.push_str(&format!("{ind}- {key}:\n"));
            encode_object_body(out, obj, ilvl + 1, path)
        }
        Value::Array(rows) => {
            if rows.is_empty() {
                out.push_str(&format!("{ind}- {key}: []\n")); // 空数组字面量（§5.1）
                return Ok(());
            }
            out.push_str(&format!("{ind}- {key}:\n"));
            encode_array(out, rows, ilvl + 1, path)
        }
        _ => unreachable!("encode_nested on scalar"),
    }
}

fn encode_section(
    out: &mut String,
    level: usize,
    name: &str,
    value: &Value,
    path: &str,
) -> Result<(), EncodeError> {
    push_block_sep(out);
    out.push_str(&format!("{} {}\n\n", "#".repeat(level), name));

    match value {
        Value::Object(obj) => {
            // 先标量字段（保持相对顺序），再子块（保持相对顺序）
            for (k, v) in obj {
                if is_scalar(v) {
                    out.push_str(&format!("- {k}: {}\n", scalar_text(v)));
                }
            }
            for (k, v) in obj {
                if is_scalar(v) {
                    continue;
                }
                if level < 2 {
                    // 段落内第一层嵌套 -> ## 子段落
                    encode_section(out, level + 1, k, v, &format!("{path}.{k}"))?;
                } else {
                    // 更深层 -> 嵌套容器（容器键与段落字段同级，从第 0 层起）
                    encode_nested(out, 0, k, v, &format!("{path}.{k}"))?;
                }
            }
            Ok(())
        }
        Value::Array(rows) => encode_array(out, rows, 0, path),
        _ => unreachable!("encode_section on scalar"),
    }
}

/// JSON 值 -> MDP 规范序列化形式（SPEC §8）。映射规则见 SPEC 附录 B。
pub fn encode(value: &Value) -> Result<String, EncodeError> {
    let obj = value.as_object().ok_or(EncodeError::RootNotObject)?;
    let mut out = String::new();

    // 序言区：根级标量字段
    for (k, v) in obj {
        if is_scalar(v) {
            out.push_str(&format!("- {k}: {}\n", scalar_text(v)));
        }
    }
    // 段落：根级对象与数组
    for (k, v) in obj {
        if is_scalar(v) {
            continue;
        }
        encode_section(&mut out, 1, k, v, k)?;
    }
    Ok(out)
}
