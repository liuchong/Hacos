//! Pure-Rust local file reader supporting 12 formats with strict canonical path containment.

pub mod detect;
pub mod office;
pub mod security;

use std::fs;
use std::path::Path;

use base64::Engine;
use domain_proto::generated_api::FilePreviewRequest;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

pub use detect::{DetectedFormat, ReaderKind, classify_path};
pub use security::{
    DEFAULT_MAX_FILE_BYTES, DEFAULT_TEXT_SLICE_LIMIT, ReaderError, WorkspacePathGuard,
    validate_external_url,
};

const MAX_INLINE_IMAGE_BYTES: usize = 2 * 1024 * 1024;
const MAX_HEX_DUMP_BYTES: usize = 2048;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalFilePreview {
    pub canonical_path: String,
    pub kind: ReaderKind,
    pub mime: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub language: Option<String>,
    pub size_bytes: u64,
    pub total_lines: usize,
    pub truncated: bool,
    pub text: String,
    pub structured: Value,
}

#[derive(Debug, Default)]
pub struct LocalReader;

impl LocalReader {
    pub fn read_preview(req: &FilePreviewRequest) -> Result<LocalFilePreview, ReaderError> {
        let guard = WorkspacePathGuard::new(&req.workspace_root)?;
        Self::read_with_guard(&guard, &req.target_path, req.offset, req.limit)
    }

    pub fn read_with_guard(
        guard: &WorkspacePathGuard,
        target: impl AsRef<Path>,
        offset: Option<i64>,
        limit: Option<i64>,
    ) -> Result<LocalFilePreview, ReaderError> {
        let resolved = guard.resolve_file(target)?;
        let bytes = fs::read(&resolved).map_err(|e| ReaderError::Io(e.to_string()))?;
        let size_bytes = bytes.len() as u64;
        let detected = classify_path(&resolved, &bytes);

        let line_offset = offset.unwrap_or(0).max(0) as usize;
        let line_limit = limit
            .map(|l| l.clamp(1, 5000) as usize)
            .unwrap_or(DEFAULT_TEXT_SLICE_LIMIT);

        match detected.kind {
            ReaderKind::Pdf => {
                let (text, structured) = office::extract_pdf(&resolved)?;
                let (sliced, total_lines, truncated) = slice_lines(&text, line_offset, line_limit);
                Ok(LocalFilePreview {
                    canonical_path: resolved.display().to_string(),
                    kind: detected.kind,
                    mime: detected.mime.to_string(),
                    language: detected.language.map(ToString::to_string),
                    size_bytes,
                    total_lines,
                    truncated,
                    text: sliced,
                    structured,
                })
            }
            ReaderKind::Docx => {
                let (text, structured) = office::extract_docx(&resolved)?;
                let (sliced, total_lines, truncated) = slice_lines(&text, line_offset, line_limit);
                Ok(LocalFilePreview {
                    canonical_path: resolved.display().to_string(),
                    kind: detected.kind,
                    mime: detected.mime.to_string(),
                    language: None,
                    size_bytes,
                    total_lines,
                    truncated,
                    text: sliced,
                    structured,
                })
            }
            ReaderKind::Xlsx => {
                let (text, structured) = office::extract_xlsx(&resolved)?;
                let (sliced, total_lines, truncated) = slice_lines(&text, line_offset, line_limit);
                Ok(LocalFilePreview {
                    canonical_path: resolved.display().to_string(),
                    kind: detected.kind,
                    mime: detected.mime.to_string(),
                    language: None,
                    size_bytes,
                    total_lines,
                    truncated,
                    text: sliced,
                    structured,
                })
            }
            ReaderKind::Pptx => {
                let (text, structured) = office::extract_pptx(&resolved)?;
                let (sliced, total_lines, truncated) = slice_lines(&text, line_offset, line_limit);
                Ok(LocalFilePreview {
                    canonical_path: resolved.display().to_string(),
                    kind: detected.kind,
                    mime: detected.mime.to_string(),
                    language: None,
                    size_bytes,
                    total_lines,
                    truncated,
                    text: sliced,
                    structured,
                })
            }
            ReaderKind::Image => {
                let data_b64 = if bytes.len() <= MAX_INLINE_IMAGE_BYTES {
                    Some(base64::engine::general_purpose::STANDARD.encode(&bytes))
                } else {
                    None
                };
                Ok(LocalFilePreview {
                    canonical_path: resolved.display().to_string(),
                    kind: detected.kind,
                    mime: detected.mime.to_string(),
                    language: detected.language.map(ToString::to_string),
                    size_bytes,
                    total_lines: 0,
                    truncated: data_b64.is_none(),
                    text: String::new(),
                    structured: json!({
                        "data_base64": data_b64,
                        "mime": detected.mime,
                        "bytes": size_bytes,
                    }),
                })
            }
            ReaderKind::AudioVideo => Ok(LocalFilePreview {
                canonical_path: resolved.display().to_string(),
                kind: detected.kind,
                mime: detected.mime.to_string(),
                language: None,
                size_bytes,
                total_lines: 0,
                truncated: false,
                text: String::new(),
                structured: json!({
                    "mime": detected.mime,
                    "bytes": size_bytes,
                    "streamable": true,
                }),
            }),
            ReaderKind::BinaryHex => {
                let slice_len = bytes.len().min(MAX_HEX_DUMP_BYTES);
                let dump = format_hex_dump(&bytes[..slice_len]);
                Ok(LocalFilePreview {
                    canonical_path: resolved.display().to_string(),
                    kind: detected.kind,
                    mime: detected.mime.to_string(),
                    language: None,
                    size_bytes,
                    total_lines: dump.lines().count(),
                    truncated: bytes.len() > MAX_HEX_DUMP_BYTES,
                    text: dump,
                    structured: json!({
                        "preview_bytes": slice_len,
                        "total_bytes": size_bytes,
                    }),
                })
            }
            ReaderKind::Code | ReaderKind::Markdown | ReaderKind::Diff | ReaderKind::Json | ReaderKind::Csv => {
                let raw_text = String::from_utf8_lossy(&bytes).into_owned();
                let structured = match detected.kind {
                    ReaderKind::Markdown => parse_markdown_meta(&raw_text),
                    ReaderKind::Diff => parse_diff_meta(&raw_text),
                    ReaderKind::Json => parse_json_meta(&raw_text),
                    ReaderKind::Csv => parse_csv_meta(&raw_text, detected.mime.contains("tab")),
                    _ => json!({ "language": detected.language }),
                };
                let (sliced, total_lines, truncated) = slice_lines(&raw_text, line_offset, line_limit);
                Ok(LocalFilePreview {
                    canonical_path: resolved.display().to_string(),
                    kind: detected.kind,
                    mime: detected.mime.to_string(),
                    language: detected.language.map(ToString::to_string),
                    size_bytes,
                    total_lines,
                    truncated,
                    text: sliced,
                    structured,
                })
            }
        }
    }
}

fn slice_lines(text: &str, offset: usize, limit: usize) -> (String, usize, bool) {
    let lines: Vec<&str> = text.lines().collect();
    let total = lines.len();
    if offset >= total {
        return (String::new(), total, false);
    }
    let end = (offset + limit).min(total);
    let truncated = offset > 0 || end < total;
    (lines[offset..end].join("\n"), total, truncated)
}

fn parse_markdown_meta(raw: &str) -> Value {
    let headings: Vec<Value> = raw
        .lines()
        .enumerate()
        .filter_map(|(idx, line)| {
            let trimmed = line.trim_start();
            let level = trimmed.chars().take_while(|&c| c == '#').count();
            if (1..=6).contains(&level) {
                let title = trimmed[level..].trim();
                Some(json!({ "line": idx + 1, "level": level, "title": title }))
            } else {
                None
            }
        })
        .collect();
    json!({ "headings": headings })
}

fn parse_diff_meta(raw: &str) -> Value {
    let mut added = 0usize;
    let mut removed = 0usize;
    let mut files = 0usize;
    for line in raw.lines() {
        if line.starts_with("+++ ") {
            files += 1;
        } else if line.starts_with('+') && !line.starts_with("+++") {
            added += 1;
        } else if line.starts_with('-') && !line.starts_with("---") {
            removed += 1;
        }
    }
    json!({ "files": files, "added": added, "removed": removed })
}

fn parse_json_meta(raw: &str) -> Value {
    match serde_json::from_str::<Value>(raw) {
        Ok(Value::Object(map)) => json!({ "valid": true, "type": "object", "key_count": map.len() }),
        Ok(Value::Array(arr)) => json!({ "valid": true, "type": "array", "length": arr.len() }),
        Ok(_) => json!({ "valid": true, "type": "primitive" }),
        Err(err) => json!({ "valid": false, "error": err.to_string() }),
    }
}

fn parse_csv_meta(raw: &str, is_tsv: bool) -> Value {
    let sep = if is_tsv { '\t' } else { ',' };
    let mut rows = Vec::new();
    for line in raw.lines().take(200) {
        if line.trim().is_empty() {
            continue;
        }
        rows.push(line.split(sep).map(|s| s.trim().to_string()).collect::<Vec<_>>());
    }
    json!({
        "row_count": rows.len(),
        "headers": rows.first().cloned().unwrap_or_default(),
        "rows": rows,
    })
}

fn format_hex_dump(bytes: &[u8]) -> String {
    let mut out = String::new();
    for (row_idx, chunk) in bytes.chunks(16).enumerate() {
        let mut hex = String::with_capacity(48);
        for b in chunk {
            hex.push_str(&format!("{b:02x} "));
        }
        let ascii: String = chunk
            .iter()
            .map(|&b| if (0x20..=0x7e).contains(&b) { b as char } else { '.' })
            .collect();
        out.push_str(&format!("{:04x}: {:<48} |{ascii}|\n", row_idx * 16, hex));
    }
    out
}
