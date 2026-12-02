//! Optional Unix-domain-socket JSON-line RPC endpoint for `pty-daemon`.

use std::io;
use std::path::Path;

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use crate::service::{PtyManager, PtySpawnSpec};

#[derive(Debug, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum PtyRpcRequest {
    Ping,
    List,
    Spawn { spec: PtySpawnSpec },
    Snapshot { id: String, since_offset: Option<u64> },
    Write { id: String, data: String },
    Resize { id: String, cols: u16, rows: u16 },
    Kill { id: String },
}

#[derive(Debug, Serialize)]
pub struct PtyRpcResponse {
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

pub struct PtyUdsHandle {
    shutdown_tx: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
}

impl PtyUdsHandle {
    pub async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

pub async fn serve_unix(socket_path: &Path, manager: PtyManager) -> io::Result<PtyUdsHandle> {
    if let Some(parent) = socket_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    if socket_path.exists() {
        std::fs::remove_file(socket_path)?;
    }
    let listener = UnixListener::bind(socket_path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(socket_path, std::fs::Permissions::from_mode(0o600))?;
    }
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();

    let task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut shutdown_rx => break,
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else {
                        break;
                    };
                    let mgr = manager.clone();
                    tokio::spawn(async move {
                        let (reader, mut writer) = stream.into_split();
                        let mut lines = BufReader::new(reader).lines();
                        while let Ok(Some(line)) = lines.next_line().await {
                            let resp = dispatch_line(&mgr, &line).await;
                            let Ok(mut json) = serde_json::to_string(&resp) else {
                                break;
                            };
                            json.push('\n');
                            if writer.write_all(json.as_bytes()).await.is_err() {
                                break;
                            }
                        }
                    });
                }
            }
        }
    });

    Ok(PtyUdsHandle {
        shutdown_tx: Some(shutdown_tx),
        task: Some(task),
    })
}

async fn dispatch_line(manager: &PtyManager, line: &str) -> PtyRpcResponse {
    let req: PtyRpcRequest = match serde_json::from_str(line) {
        Ok(r) => r,
        Err(e) => {
            return PtyRpcResponse {
                ok: false,
                data: None,
                error: Some(format!("invalid RPC JSON: {e}")),
            };
        }
    };
    let res: Result<serde_json::Value, String> = match req {
        PtyRpcRequest::Ping => Ok(serde_json::json!({ "service": "pty-daemon" })),
        PtyRpcRequest::List => Ok(serde_json::json!(manager.list().await)),
        PtyRpcRequest::Spawn { spec } => manager
            .spawn(spec)
            .await
            .and_then(|v| serde_json::to_value(v).map_err(|e| crate::PtyError::Io(e.to_string())))
            .map_err(|e| e.to_string()),
        PtyRpcRequest::Snapshot { id, since_offset } => manager
            .snapshot(&id, since_offset)
            .await
            .and_then(|v| serde_json::to_value(v).map_err(|e| crate::PtyError::Io(e.to_string())))
            .map_err(|e| e.to_string()),
        PtyRpcRequest::Write { id, data } => manager
            .write(&id, data.as_bytes())
            .await
            .map(|()| serde_json::json!({ "written": data.len() }))
            .map_err(|e| e.to_string()),
        PtyRpcRequest::Resize { id, cols, rows } => manager
            .resize(&id, cols, rows)
            .await
            .and_then(|v| serde_json::to_value(v).map_err(|e| crate::PtyError::Io(e.to_string())))
            .map_err(|e| e.to_string()),
        PtyRpcRequest::Kill { id } => manager
            .kill(&id)
            .await
            .and_then(|v| serde_json::to_value(v).map_err(|e| crate::PtyError::Io(e.to_string())))
            .map_err(|e| e.to_string()),
    };
    match res {
        Ok(data) => PtyRpcResponse {
            ok: true,
            data: Some(data),
            error: None,
        },
        Err(error) => PtyRpcResponse {
            ok: false,
            data: None,
            error: Some(error),
        },
    }
}
