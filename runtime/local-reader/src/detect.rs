//! File kind classification across the 12 supported Hacos local-reader formats.

use std::path::Path;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReaderKind {
    Code,
    Markdown,
    Diff,
    Json,
    Csv,
    Pdf,
    Docx,
    Xlsx,
    Pptx,
    Image,
    AudioVideo,
    BinaryHex,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DetectedFormat {
    pub kind: ReaderKind,
    pub mime: &'static str,
    pub language: Option<&'static str>,
}

pub fn classify_path(path: &Path, sample: &[u8]) -> DetectedFormat {
    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase())
        .unwrap_or_default();

    match ext.as_str() {
        "md" | "markdown" | "mdx" => DetectedFormat {
            kind: ReaderKind::Markdown,
            mime: "text/markdown",
            language: Some("markdown"),
        },
        "diff" | "patch" => DetectedFormat {
            kind: ReaderKind::Diff,
            mime: "text/x-diff",
            language: Some("diff"),
        },
        "json" | "jsonl" | "geojson" => DetectedFormat {
            kind: ReaderKind::Json,
            mime: "application/json",
            language: Some("json"),
        },
        "csv" | "tsv" => DetectedFormat {
            kind: ReaderKind::Csv,
            mime: if ext == "tsv" { "text/tab-separated-values" } else { "text/csv" },
            language: Some("csv"),
        },
        "pdf" => DetectedFormat {
            kind: ReaderKind::Pdf,
            mime: "application/pdf",
            language: None,
        },
        "docx" => DetectedFormat {
            kind: ReaderKind::Docx,
            mime: "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
            language: None,
        },
        "xlsx" | "xlsm" => DetectedFormat {
            kind: ReaderKind::Xlsx,
            mime: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            language: None,
        },
        "pptx" => DetectedFormat {
            kind: ReaderKind::Pptx,
            mime: "application/vnd.openxmlformats-officedocument.presentationml.presentation",
            language: None,
        },
        "png" => DetectedFormat {
            kind: ReaderKind::Image,
            mime: "image/png",
            language: None,
        },
        "jpg" | "jpeg" => DetectedFormat {
            kind: ReaderKind::Image,
            mime: "image/jpeg",
            language: None,
        },
        "webp" => DetectedFormat {
            kind: ReaderKind::Image,
            mime: "image/webp",
            language: None,
        },
        "gif" => DetectedFormat {
            kind: ReaderKind::Image,
            mime: "image/gif",
            language: None,
        },
        "svg" => DetectedFormat {
            kind: ReaderKind::Image,
            mime: "image/svg+xml",
            language: Some("xml"),
        },
        "mp3" | "wav" | "ogg" | "flac" | "m4a" => DetectedFormat {
            kind: ReaderKind::AudioVideo,
            mime: match ext.as_str() {
                "wav" => "audio/wav",
                "ogg" => "audio/ogg",
                "flac" => "audio/flac",
                _ => "audio/mpeg",
            },
            language: None,
        },
        "mp4" | "webm" | "mov" | "mkv" => DetectedFormat {
            kind: ReaderKind::AudioVideo,
            mime: match ext.as_str() {
                "webm" => "video/webm",
                "mov" => "video/quicktime",
                _ => "video/mp4",
            },
            language: None,
        },
        _ => {
            if let Some(lang) = code_language(&ext) {
                return DetectedFormat {
                    kind: ReaderKind::Code,
                    mime: "text/plain",
                    language: Some(lang),
                };
            }
            if is_probably_text(sample) {
                DetectedFormat {
                    kind: ReaderKind::Code,
                    mime: "text/plain",
                    language: Some("text"),
                }
            } else {
                DetectedFormat {
                    kind: ReaderKind::BinaryHex,
                    mime: "application/octet-stream",
                    language: None,
                }
            }
        }
    }
}

fn code_language(ext: &str) -> Option<&'static str> {
    match ext {
        "rs" => Some("rust"),
        "eli" | "elx" => Some("eliscript"),
        "toml" => Some("toml"),
        "yaml" | "yml" => Some("yaml"),
        "sh" | "zsh" | "bash" => Some("shell"),
        "py" => Some("python"),
        "js" | "mjs" | "cjs" => Some("javascript"),
        "ts" | "tsx" => Some("typescript"),
        "html" | "htm" => Some("html"),
        "css" | "scss" => Some("css"),
        "sql" => Some("sql"),
        "xml" => Some("xml"),
        "swift" => Some("swift"),
        "java" | "kt" => Some("java"),
        "go" => Some("go"),
        "c" | "h" | "cpp" | "hpp" => Some("c"),
        "txt" | "log" | "env" | "gitignore" => Some("text"),
        _ => None,
    }
}

fn is_probably_text(sample: &[u8]) -> bool {
    if sample.is_empty() {
        return true;
    }
    let check_len = sample.len().min(4096);
    if sample[..check_len].contains(&0) {
        return false;
    }
    std::str::from_utf8(&sample[..check_len]).is_ok()
}
