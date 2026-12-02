//! Controlled subprocess wrappers for heavy local binaries (`ffmpeg`, `yt-dlp`, `soffice`).

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};

use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::{io::AsyncReadExt, process::Command, time::timeout};

const DEFAULT_OUTPUT_LIMIT: usize = 512 * 1024;

#[derive(Debug, Error, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum EdgeAdapterError {
    #[error("invalid adapter invocation: {reason}")]
    InvalidInput { reason: String },
    #[error("adapter binary not found: {binary}")]
    BinaryNotFound { binary: String },
    #[error("adapter timed out after {timeout_ms}ms")]
    TimedOut { timeout_ms: u64 },
    #[error("adapter exited with status {code:?}: {stderr}")]
    NonZeroExit { code: Option<i32>, stderr: String },
    #[error("adapter output exceeded {limit_bytes} bytes")]
    OutputLimit { limit_bytes: usize },
    #[error("adapter failed to start: {reason}")]
    SpawnFailed { reason: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum EdgeToolKind {
    Ffmpeg,
    YtDlp,
    Soffice,
}

impl EdgeToolKind {
    pub fn default_binary(self) -> &'static str {
        match self {
            Self::Ffmpeg => "ffmpeg",
            Self::YtDlp => "yt-dlp",
            Self::Soffice => "soffice",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdapterOutput {
    pub binary: String,
    pub exit_code: i32,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}

/// Runs approved non-Rust external CLI tools with hard timeout, output caps, and structured errors.
#[derive(Clone)]
pub struct EdgeAdapterRunner {
    overrides: BTreeMap<EdgeToolKind, PathBuf>,
    max_output_bytes: usize,
    default_timeout: Duration,
}

impl Default for EdgeAdapterRunner {
    fn default() -> Self {
        Self {
            overrides: BTreeMap::new(),
            max_output_bytes: DEFAULT_OUTPUT_LIMIT,
            default_timeout: Duration::from_secs(30),
        }
    }
}

impl EdgeAdapterRunner {
    pub fn with_override(mut self, kind: EdgeToolKind, path: impl Into<PathBuf>) -> Self {
        self.overrides.insert(kind, path.into());
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.default_timeout = timeout;
        self
    }

    pub fn with_max_output_bytes(mut self, max_output_bytes: usize) -> Self {
        self.max_output_bytes = max_output_bytes.max(1024);
        self
    }

    fn resolve_binary(&self, kind: EdgeToolKind) -> PathBuf {
        self.overrides
            .get(&kind)
            .cloned()
            .unwrap_or_else(|| PathBuf::from(kind.default_binary()))
    }

    pub async fn run(
        &self,
        kind: EdgeToolKind,
        workdir: &Path,
        args: &[String],
        override_timeout: Option<Duration>,
    ) -> Result<AdapterOutput, EdgeAdapterError> {
        if !workdir.is_dir() {
            return Err(EdgeAdapterError::InvalidInput {
                reason: "workdir does not exist".into(),
            });
        }
        if args.iter().any(|arg| arg.contains('\0')) {
            return Err(EdgeAdapterError::InvalidInput {
                reason: "NUL byte in arguments".into(),
            });
        }

        let program = self.resolve_binary(kind);
        let wait = override_timeout.unwrap_or(self.default_timeout);
        let mut cmd = Command::new(&program);
        cmd.args(args)
            .current_dir(workdir)
            .env_clear()
            .env(
                "PATH",
                std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".into()),
            )
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        let mut child = match cmd.spawn() {
            Ok(child) => child,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return Err(EdgeAdapterError::BinaryNotFound {
                    binary: program.display().to_string(),
                });
            }
            Err(err) => {
                return Err(EdgeAdapterError::SpawnFailed {
                    reason: err.to_string(),
                });
            }
        };

        let Some(mut stdout_pipe) = child.stdout.take() else {
            return Err(EdgeAdapterError::SpawnFailed {
                reason: "stdout pipe unavailable".into(),
            });
        };
        let Some(mut stderr_pipe) = child.stderr.take() else {
            return Err(EdgeAdapterError::SpawnFailed {
                reason: "stderr pipe unavailable".into(),
            });
        };

        let limit = self.max_output_bytes;
        let out_task = tokio::spawn(async move { read_capped(&mut stdout_pipe, limit).await });
        let err_task = tokio::spawn(async move { read_capped(&mut stderr_pipe, limit).await });

        let wait_result = timeout(wait, child.wait()).await;
        let status = match wait_result {
            Ok(Ok(status)) => status,
            Ok(Err(err)) => {
                return Err(EdgeAdapterError::SpawnFailed {
                    reason: err.to_string(),
                });
            }
            Err(_) => {
                let _ = child.kill().await;
                let _ = child.wait().await;
                return Err(EdgeAdapterError::TimedOut {
                    timeout_ms: wait.as_millis() as u64,
                });
            }
        };

        let stdout = out_task
            .await
            .map_err(|err| EdgeAdapterError::SpawnFailed {
                reason: err.to_string(),
            })?
            .map_err(|()| EdgeAdapterError::OutputLimit {
                limit_bytes: self.max_output_bytes,
            })?;
        let stderr = err_task
            .await
            .map_err(|err| EdgeAdapterError::SpawnFailed {
                reason: err.to_string(),
            })?
            .map_err(|()| EdgeAdapterError::OutputLimit {
                limit_bytes: self.max_output_bytes,
            })?;

        if !status.success() {
            return Err(EdgeAdapterError::NonZeroExit {
                code: status.code(),
                stderr: String::from_utf8_lossy(&stderr).into_owned(),
            });
        }

        Ok(AdapterOutput {
            binary: program.display().to_string(),
            exit_code: status.code().unwrap_or_default(),
            stdout,
            stderr,
        })
    }
}

async fn read_capped<R: AsyncReadExt + Unpin>(reader: &mut R, limit: usize) -> Result<Vec<u8>, ()> {
    let mut out = Vec::new();
    let mut chunk = [0u8; 8192];
    loop {
        let n = reader.read(&mut chunk).await.map_err(|_| ())?;
        if n == 0 {
            return Ok(out);
        }
        if out.len().saturating_add(n) > limit {
            return Err(());
        }
        out.extend_from_slice(&chunk[..n]);
    }
}
