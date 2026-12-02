//! Canonical path containment, symlink escape prevention, and safe external link checks.

use std::fs;
use std::path::{Component, Path, PathBuf};
use thiserror::Error;

pub const DEFAULT_MAX_FILE_BYTES: u64 = 16 * 1024 * 1024;
pub const DEFAULT_TEXT_SLICE_LIMIT: usize = 400;

#[derive(Debug, Error)]
pub enum ReaderError {
    #[error("invalid workspace root: {0}")]
    InvalidRoot(String),
    #[error("path escapes workspace root: {0}")]
    OutsideRoot(String),
    #[error("symlink escapes workspace root: {0}")]
    SymlinkEscape(String),
    #[error("target file not found: {0}")]
    NotFound(String),
    #[error("target is a directory, expected a file: {0}")]
    IsDirectory(String),
    #[error("file exceeds size limit ({size} > {limit} bytes)")]
    TooLarge { size: u64, limit: u64 },
    #[error("blocked unsafe URL scheme: {0}")]
    BlockedUrl(String),
    #[error("failed reading or parsing file: {0}")]
    Io(String),
}

#[derive(Debug, Clone)]
pub struct WorkspacePathGuard {
    canonical_root: PathBuf,
    max_file_bytes: u64,
}

impl WorkspacePathGuard {
    pub fn new(root: impl AsRef<Path>) -> Result<Self, ReaderError> {
        let root_ref = root.as_ref();
        if !root_ref.is_dir() {
            return Err(ReaderError::InvalidRoot(root_ref.display().to_string()));
        }
        let canonical_root = fs::canonicalize(root_ref)
            .map_err(|e| ReaderError::InvalidRoot(format!("{}: {e}", root_ref.display())))?;
        Ok(Self {
            canonical_root,
            max_file_bytes: DEFAULT_MAX_FILE_BYTES,
        })
    }

    pub fn with_max_file_bytes(mut self, max_bytes: u64) -> Self {
        self.max_file_bytes = max_bytes.max(1024);
        self
    }

    pub fn canonical_root(&self) -> &Path {
        &self.canonical_root
    }

    pub fn max_file_bytes(&self) -> u64 {
        self.max_file_bytes
    }

    /// Resolves `target` strictly within `self.canonical_root`, rejecting `..` components,
    /// absolute paths outside root, and symlinks targeting outside root.
    pub fn resolve_file(&self, target: impl AsRef<Path>) -> Result<PathBuf, ReaderError> {
        let target_ref = target.as_ref();
        if target_ref
            .components()
            .any(|c| matches!(c, Component::ParentDir))
        {
            return Err(ReaderError::OutsideRoot(target_ref.display().to_string()));
        }

        let joined = if target_ref.is_absolute() {
            target_ref.to_path_buf()
        } else {
            self.canonical_root.join(target_ref)
        };

        // Walk ancestors so symlinks even in intermediate directories are inspected.
        if !joined.exists() {
            return Err(ReaderError::NotFound(target_ref.display().to_string()));
        }
        let meta = fs::symlink_metadata(&joined)
            .map_err(|e| ReaderError::Io(e.to_string()))?;
        let canonical_target = fs::canonicalize(&joined)
            .map_err(|e| ReaderError::Io(e.to_string()))?;

        if !canonical_target.starts_with(&self.canonical_root) {
            if meta.file_type().is_symlink() {
                return Err(ReaderError::SymlinkEscape(target_ref.display().to_string()));
            }
            return Err(ReaderError::OutsideRoot(target_ref.display().to_string()));
        }
        if !canonical_target.is_file() {
            return Err(ReaderError::IsDirectory(target_ref.display().to_string()));
        }
        let target_meta = fs::metadata(&canonical_target)
            .map_err(|e| ReaderError::Io(e.to_string()))?;
        if target_meta.len() > self.max_file_bytes {
            return Err(ReaderError::TooLarge {
                size: target_meta.len(),
                limit: self.max_file_bytes,
            });
        }
        Ok(canonical_target)
    }
}

/// Validates external URLs surfaced inside local previews (blocks `file://`, `javascript:`, `vbscript:`).
pub fn validate_external_url(raw: &str) -> Result<&str, ReaderError> {
    let trimmed = raw.trim();
    let lower = trimmed.to_ascii_lowercase();
    if lower.starts_with("http://") || lower.starts_with("https://") || lower.starts_with("mailto:") {
        Ok(trimmed)
    } else {
        Err(ReaderError::BlockedUrl(trimmed.to_string()))
    }
}
