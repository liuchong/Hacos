//! Pure-Rust PTY and pipe process manager built on `portable-pty` and Tokio.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{SystemTime, UNIX_EPOCH};

use portable_pty::{ChildKiller, CommandBuilder, MasterPty, PtySize, native_pty_system};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::io::AsyncReadExt;
use tokio::sync::{RwLock, broadcast};
use uuid::Uuid;

use crate::buffer::{DEFAULT_RING_CAPACITY, RingBuffer};

const MAX_WRITE_BYTES: usize = 1024 * 1024;
const BROADCAST_CAP: usize = 512;

#[derive(Debug, Error)]
pub enum PtyError {
    #[error("PTY session not found: {0}")]
    NotFound(String),
    #[error("invalid PTY request: {0}")]
    InvalidRequest(String),
    #[error("session already exited: {0}")]
    Exited(String),
    #[error("PTY spawn or I/O failed: {0}")]
    Io(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProcessMode {
    Pty,
    Pipe,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "status")]
pub enum ProcessLifecycle {
    Running,
    Exited {
        exit_code: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        signal: Option<String>,
    },
    Failed {
        message: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PtySpawnSpec {
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    pub cwd: PathBuf,
    #[serde(default)]
    pub env: HashMap<String, String>,
    #[serde(default = "default_cols")]
    pub cols: u16,
    #[serde(default = "default_rows")]
    pub rows: u16,
    #[serde(default = "default_title")]
    pub title: String,
    #[serde(default = "default_mode")]
    pub mode: ProcessMode,
}

fn default_cols() -> u16 {
    100
}
fn default_rows() -> u16 {
    30
}
fn default_title() -> String {
    "terminal".to_string()
}
fn default_mode() -> ProcessMode {
    ProcessMode::Pty
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PtySessionSummary {
    pub id: String,
    pub mode: ProcessMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    pub command: Vec<String>,
    pub cwd: PathBuf,
    pub title: String,
    pub cols: u16,
    pub rows: u16,
    pub lifecycle: ProcessLifecycle,
    pub running: bool,
    pub output_head: u64,
    pub output_tail: u64,
    pub started_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_at_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PtyOutputChunk {
    pub id: String,
    pub offset: u64,
    pub data_b64: String,
    pub text_lossy: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PtySnapshot {
    pub session: PtySessionSummary,
    pub data: String,
    pub head: u64,
    pub tail: u64,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

struct SessionEntry {
    id: String,
    mode: ProcessMode,
    pid: Option<u32>,
    command: Vec<String>,
    cwd: PathBuf,
    title: String,
    cols: u16,
    rows: u16,
    lifecycle: ProcessLifecycle,
    started_at_ms: u64,
    ended_at_ms: Option<u64>,
    buffer: Arc<StdMutex<RingBuffer>>,
    tx: broadcast::Sender<PtyOutputChunk>,
    writer: Option<Arc<StdMutex<Box<dyn Write + Send>>>>,
    master: Option<Arc<StdMutex<Box<dyn MasterPty + Send>>>>,
    killer: Option<Arc<StdMutex<Box<dyn ChildKiller + Send + Sync>>>>,
    tokio_kill_tx: Option<tokio::sync::watch::Sender<bool>>,
}

impl SessionEntry {
    fn summary(&self) -> PtySessionSummary {
        let (head, tail) = self
            .buffer
            .lock()
            .map(|b| (b.head(), b.tail()))
            .unwrap_or((0, 0));
        PtySessionSummary {
            id: self.id.clone(),
            mode: self.mode,
            pid: self.pid,
            command: self.command.clone(),
            cwd: self.cwd.clone(),
            title: self.title.clone(),
            cols: self.cols,
            rows: self.rows,
            lifecycle: self.lifecycle.clone(),
            running: matches!(self.lifecycle, ProcessLifecycle::Running),
            output_head: head,
            output_tail: tail,
            started_at_ms: self.started_at_ms,
            ended_at_ms: self.ended_at_ms,
        }
    }
}

#[derive(Clone, Default)]
pub struct PtyManager {
    inner: Arc<RwLock<HashMap<String, SessionEntry>>>,
}

impl PtyManager {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn spawn(&self, spec: PtySpawnSpec) -> Result<PtySessionSummary, PtyError> {
        if spec.command.trim().is_empty() {
            return Err(PtyError::InvalidRequest("command must not be empty".into()));
        }
        if !spec.cwd.is_absolute() {
            return Err(PtyError::InvalidRequest("cwd must be an absolute path".into()));
        }
        if !spec.cwd.exists() {
            return Err(PtyError::InvalidRequest(format!(
                "cwd does not exist: {}",
                spec.cwd.display()
            )));
        }

        match spec.mode {
            ProcessMode::Pty => self.spawn_pty(spec).await,
            ProcessMode::Pipe => self.spawn_pipe(spec).await,
        }
    }

    async fn spawn_pty(&self, spec: PtySpawnSpec) -> Result<PtySessionSummary, PtyError> {
        let id = format!("pty_{}", Uuid::new_v4().simple());
        let cols = spec.cols.max(20);
        let rows = spec.rows.max(5);
        let pty_system = native_pty_system();
        let pair = pty_system
            .openpty(PtySize {
                rows,
                cols,
                pixel_width: 0,
                pixel_height: 0,
            })
            .map_err(|e| PtyError::Io(e.to_string()))?;

        let mut cmd = CommandBuilder::new(&spec.command);
        for arg in &spec.args {
            cmd.arg(arg);
        }
        cmd.cwd(&spec.cwd);
        for (k, v) in &spec.env {
            cmd.env(k, v);
        }
        if !spec.env.contains_key("TERM") {
            cmd.env("TERM", "xterm-256color");
        }

        let mut child = pair
            .slave
            .spawn_command(cmd)
            .map_err(|e| PtyError::Io(e.to_string()))?;
        drop(pair.slave);

        let pid = child.process_id();
        let killer = child.clone_killer();
        let mut reader = pair
            .master
            .try_clone_reader()
            .map_err(|e| PtyError::Io(e.to_string()))?;
        let writer = pair
            .master
            .take_writer()
            .map_err(|e| PtyError::Io(e.to_string()))?;

        let (tx, _) = broadcast::channel(BROADCAST_CAP);
        let buffer = Arc::new(StdMutex::new(RingBuffer::new(DEFAULT_RING_CAPACITY)));
        let mut command_vec = Vec::with_capacity(1 + spec.args.len());
        command_vec.push(spec.command.clone());
        command_vec.extend(spec.args.clone());

        let entry = SessionEntry {
            id: id.clone(),
            mode: ProcessMode::Pty,
            pid,
            command: command_vec,
            cwd: spec.cwd,
            title: spec.title,
            cols,
            rows,
            lifecycle: ProcessLifecycle::Running,
            started_at_ms: now_ms(),
            ended_at_ms: None,
            buffer: Arc::clone(&buffer),
            tx: tx.clone(),
            writer: Some(Arc::new(StdMutex::new(writer))),
            master: Some(Arc::new(StdMutex::new(pair.master))),
            killer: Some(Arc::new(StdMutex::new(killer))),
            tokio_kill_tx: None,
        };
        let summary = entry.summary();
        self.inner.write().await.insert(id.clone(), entry);

        // Blocking reader thread pushes chunks to ring buffer + broadcast.
        let id_reader = id.clone();
        let buf_reader = Arc::clone(&buffer);
        let tx_reader = tx.clone();
        std::thread::Builder::new()
            .name(format!("pty-read-{id_reader}"))
            .spawn(move || {
                let mut tmp = [0u8; 8192];
                loop {
                    match reader.read(&mut tmp) {
                        Ok(0) => break,
                        Ok(n) => {
                            let slice = &tmp[..n];
                            let offset = if let Ok(mut b) = buf_reader.lock() {
                                b.push(slice);
                                b.tail()
                            } else {
                                0
                            };
                            use base64::Engine;
                            let chunk = PtyOutputChunk {
                                id: id_reader.clone(),
                                offset,
                                data_b64: base64::engine::general_purpose::STANDARD.encode(slice),
                                text_lossy: String::from_utf8_lossy(slice).into_owned(),
                            };
                            let _ = tx_reader.send(chunk);
                        }
                        Err(_) => break,
                    }
                }
            })
            .map_err(|e| PtyError::Io(e.to_string()))?;

        // Waiter task records exit status.
        let inner_wait = Arc::clone(&self.inner);
        let id_wait = id.clone();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        std::thread::Builder::new()
            .name(format!("pty-wait-{id_wait}"))
            .spawn(move || {
                let status = child.wait();
                let _ = done_tx.send(status);
            })
            .map_err(|e| PtyError::Io(e.to_string()))?;

        tokio::spawn(async move {
            let lifecycle = match done_rx.await {
                Ok(Ok(status)) => ProcessLifecycle::Exited {
                    exit_code: Some(status.exit_code()),
                    signal: status.signal().map(ToString::to_string),
                },
                Ok(Err(e)) => ProcessLifecycle::Failed {
                    message: e.to_string(),
                },
                Err(_) => ProcessLifecycle::Failed {
                    message: "PTY wait channel dropped".to_string(),
                },
            };
            if let Some(entry) = inner_wait.write().await.get_mut(&id_wait) {
                entry.lifecycle = lifecycle;
                entry.ended_at_ms = Some(now_ms());
                entry.writer = None;
                entry.killer = None;
            }
        });

        Ok(summary)
    }

    async fn spawn_pipe(&self, spec: PtySpawnSpec) -> Result<PtySessionSummary, PtyError> {
        let id = format!("pipe_{}", Uuid::new_v4().simple());
        let mut cmd = tokio::process::Command::new(&spec.command);
        cmd.args(&spec.args)
            .current_dir(&spec.cwd)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for (k, v) in &spec.env {
            cmd.env(k, v);
        }

        let mut child = cmd.spawn().map_err(|e| PtyError::Io(e.to_string()))?;
        let pid = child.id();
        let stdout = child.stdout.take();
        let stderr = child.stderr.take();
        let (tx, _) = broadcast::channel(BROADCAST_CAP);
        let buffer = Arc::new(StdMutex::new(RingBuffer::new(DEFAULT_RING_CAPACITY)));
        let (kill_tx, mut kill_rx) = tokio::sync::watch::channel(false);

        let mut command_vec = Vec::with_capacity(1 + spec.args.len());
        command_vec.push(spec.command.clone());
        command_vec.extend(spec.args.clone());

        let entry = SessionEntry {
            id: id.clone(),
            mode: ProcessMode::Pipe,
            pid,
            command: command_vec,
            cwd: spec.cwd,
            title: spec.title,
            cols: spec.cols,
            rows: spec.rows,
            lifecycle: ProcessLifecycle::Running,
            started_at_ms: now_ms(),
            ended_at_ms: None,
            buffer: Arc::clone(&buffer),
            tx: tx.clone(),
            writer: None,
            master: None,
            killer: None,
            tokio_kill_tx: Some(kill_tx),
        };
        let summary = entry.summary();
        self.inner.write().await.insert(id.clone(), entry);

        if let Some(mut out) = stdout {
            let b = Arc::clone(&buffer);
            let t = tx.clone();
            let sid = id.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                while let Ok(n) = out.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                    let slice = &buf[..n];
                    let offset = b.lock().map(|mut r| {
                        r.push(slice);
                        r.tail()
                    }).unwrap_or(0);
                    use base64::Engine;
                    let _ = t.send(PtyOutputChunk {
                        id: sid.clone(),
                        offset,
                        data_b64: base64::engine::general_purpose::STANDARD.encode(slice),
                        text_lossy: String::from_utf8_lossy(slice).into_owned(),
                    });
                }
            });
        }
        if let Some(mut err) = stderr {
            let b = Arc::clone(&buffer);
            let t = tx.clone();
            let sid = id.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                while let Ok(n) = err.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                    let slice = &buf[..n];
                    let offset = b.lock().map(|mut r| {
                        r.push(slice);
                        r.tail()
                    }).unwrap_or(0);
                    use base64::Engine;
                    let _ = t.send(PtyOutputChunk {
                        id: sid.clone(),
                        offset,
                        data_b64: base64::engine::general_purpose::STANDARD.encode(slice),
                        text_lossy: String::from_utf8_lossy(slice).into_owned(),
                    });
                }
            });
        }

        let inner_wait = Arc::clone(&self.inner);
        let id_wait = id.clone();
        tokio::spawn(async move {
            let lifecycle = tokio::select! {
                _ = kill_rx.changed() => {
                    let _ = child.kill().await;
                    let status = child.wait().await;
                    match status {
                        Ok(s) => ProcessLifecycle::Exited {
                            exit_code: s.code().map(|c| c as u32),
                            signal: Some("SIGKILL".to_string()),
                        },
                        Err(e) => ProcessLifecycle::Failed { message: e.to_string() },
                    }
                }
                status = child.wait() => {
                    match status {
                        Ok(s) => ProcessLifecycle::Exited {
                            exit_code: s.code().map(|c| c as u32),
                            signal: None,
                        },
                        Err(e) => ProcessLifecycle::Failed { message: e.to_string() },
                    }
                }
            };
            if let Some(entry) = inner_wait.write().await.get_mut(&id_wait) {
                entry.lifecycle = lifecycle;
                entry.ended_at_ms = Some(now_ms());
                entry.tokio_kill_tx = None;
            }
        });

        Ok(summary)
    }

    pub async fn list(&self) -> Vec<PtySessionSummary> {
        let guard = self.inner.read().await;
        let mut items: Vec<PtySessionSummary> = guard.values().map(SessionEntry::summary).collect();
        items.sort_by(|a, b| a.started_at_ms.cmp(&b.started_at_ms).then(a.id.cmp(&b.id)));
        items
    }

    pub async fn get(&self, id: &str) -> Result<PtySessionSummary, PtyError> {
        self.inner
            .read()
            .await
            .get(id)
            .map(SessionEntry::summary)
            .ok_or_else(|| PtyError::NotFound(id.to_string()))
    }

    pub async fn snapshot(&self, id: &str, since_offset: Option<u64>) -> Result<PtySnapshot, PtyError> {
        let guard = self.inner.read().await;
        let entry = guard
            .get(id)
            .ok_or_else(|| PtyError::NotFound(id.to_string()))?;
        let summary = entry.summary();
        let (data, head, tail) = entry
            .buffer
            .lock()
            .map(|b| b.snapshot_utf8(since_offset))
            .unwrap_or_default();
        Ok(PtySnapshot {
            session: summary,
            data,
            head,
            tail,
        })
    }

    pub async fn subscribe(&self, id: &str) -> Result<broadcast::Receiver<PtyOutputChunk>, PtyError> {
        self.inner
            .read()
            .await
            .get(id)
            .map(|e| e.tx.subscribe())
            .ok_or_else(|| PtyError::NotFound(id.to_string()))
    }

    pub async fn write(&self, id: &str, data: &[u8]) -> Result<(), PtyError> {
        if data.len() > MAX_WRITE_BYTES {
            return Err(PtyError::InvalidRequest("write exceeds 1 MiB limit".into()));
        }
        let writer = {
            let guard = self.inner.read().await;
            let entry = guard
                .get(id)
                .ok_or_else(|| PtyError::NotFound(id.to_string()))?;
            if !matches!(entry.lifecycle, ProcessLifecycle::Running) {
                return Err(PtyError::Exited(id.to_string()));
            }
            entry
                .writer
                .as_ref()
                .cloned()
                .ok_or_else(|| PtyError::InvalidRequest("pipe process has closed stdin".into()))?
        };
        let payload = data.to_vec();
        tokio::task::spawn_blocking(move || {
            let mut guard = writer
                .lock()
                .map_err(|_| PtyError::Io("PTY writer lock poisoned".into()))?;
            guard
                .write_all(&payload)
                .and_then(|()| guard.flush())
                .map_err(|e| PtyError::Io(e.to_string()))
        })
        .await
        .map_err(|e| PtyError::Io(e.to_string()))?
    }

    pub async fn resize(&self, id: &str, cols: u16, rows: u16) -> Result<PtySessionSummary, PtyError> {
        let cols = cols.max(20);
        let rows = rows.max(5);
        let mut guard = self.inner.write().await;
        let entry = guard
            .get_mut(id)
            .ok_or_else(|| PtyError::NotFound(id.to_string()))?;
        if let Some(master) = entry.master.as_ref() {
            let m = master
                .lock()
                .map_err(|_| PtyError::Io("PTY master lock poisoned".into()))?;
            m.resize(PtySize {
                rows,
                cols,
                pixel_width: 0,
                pixel_height: 0,
            })
            .map_err(|e| PtyError::Io(e.to_string()))?;
        }
        entry.cols = cols;
        entry.rows = rows;
        Ok(entry.summary())
    }

    pub async fn kill(&self, id: &str) -> Result<PtySessionSummary, PtyError> {
        let guard = self.inner.read().await;
        let entry = guard
            .get(id)
            .ok_or_else(|| PtyError::NotFound(id.to_string()))?;
        if let Some(killer) = entry.killer.as_ref()
            && let Ok(mut k) = killer.lock()
        {
            let _ = k.kill();
        }
        if let Some(kill_tx) = entry.tokio_kill_tx.as_ref() {
            let _ = kill_tx.send(true);
        }
        Ok(entry.summary())
    }
}
