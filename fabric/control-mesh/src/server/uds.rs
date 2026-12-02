use crate::server::dispatch::MeshServerState;
use axum::Router;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use std::io;
use std::path::Path;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tower::ServiceExt;

fn prepare_private_socket_path(socket_path: &Path) -> io::Result<()> {
    if let Some(parent) = socket_path.parent() {
        std::fs::create_dir_all(parent)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700))?;
        }
    }
    if socket_path.exists() {
        std::fs::remove_file(socket_path)?;
    }
    Ok(())
}

fn chmod_private_socket(socket_path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(socket_path, std::fs::Permissions::from_mode(0o600))?;
    }
    Ok(())
}

pub struct UdsServerHandle {
    shutdown_tx: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
}

impl UdsServerHandle {
    pub async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

pub async fn start_mesh_uds_server(
    socket_path: &Path,
    router: Router,
) -> io::Result<UdsServerHandle> {
    prepare_private_socket_path(socket_path)?;
    let listener = UnixListener::bind(socket_path)?;
    chmod_private_socket(socket_path)?;
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();

    let task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut shutdown_rx => break,
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else {
                        break;
                    };
                    let app = router.clone();
                    tokio::spawn(async move {
                        let io = TokioIo::new(stream);
                        let svc = service_fn(move |req: http::Request<Incoming>| {
                            let app = app.clone();
                            async move {
                                app.oneshot(req.map(axum::body::Body::new)).await
                            }
                        });
                        let _ = hyper::server::conn::http1::Builder::new()
                            .serve_connection(io, svc)
                            .await;
                    });
                }
            }
        }
    });

    Ok(UdsServerHandle {
        shutdown_tx: Some(shutdown_tx),
        task: Some(task),
    })
}

pub async fn start_im_uds_server(
    socket_path: &Path,
    state: Arc<MeshServerState>,
) -> io::Result<UdsServerHandle> {
    prepare_private_socket_path(socket_path)?;
    let listener = UnixListener::bind(socket_path)?;
    chmod_private_socket(socket_path)?;
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();

    let task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut shutdown_rx => break,
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else {
                        break;
                    };
                    let st = Arc::clone(&state);
                    tokio::spawn(async move {
                        let (reader, mut writer) = tokio::io::split(stream);
                        let mut lines = BufReader::new(reader).lines();
                        while let Ok(Some(line)) = lines.next_line().await {
                            if line.trim().is_empty() {
                                continue;
                            }
                            let reply = process_im_rpc_line(&st, &line).await;
                            if writer.write_all(reply.as_bytes()).await.is_err()
                                || writer.write_all(b"\n").await.is_err()
                            {
                                break;
                            }
                        }
                    });
                }
            }
        }
    });

    Ok(UdsServerHandle {
        shutdown_tx: Some(shutdown_tx),
        task: Some(task),
    })
}

async fn process_im_rpc_line(state: &MeshServerState, line: &str) -> String {
    let parsed: Value = match serde_json::from_str(line) {
        Ok(v) => v,
        Err(e) => return json!({ "ok": false, "error": e.to_string() }).to_string(),
    };
    let id = parsed.get("id").cloned().unwrap_or(Value::Null);
    let action = parsed.get("action").and_then(Value::as_str).unwrap_or("");
    let payload = parsed.get("payload").cloned().unwrap_or_else(|| json!({}));

    if let Some(handler) = &state.im_bridge {
        match handler.handle_im_rpc(action, payload).await {
            Ok(data) => json!({ "id": id, "ok": true, "data": data }).to_string(),
            Err(err) => json!({ "id": id, "ok": false, "error": err }).to_string(),
        }
    } else if action == "accounts.status" {
        let accounts = state.store.list_im_connections().unwrap_or_default();
        json!({ "id": id, "ok": true, "data": { "accounts": accounts } }).to_string()
    } else {
        json!({ "id": id, "ok": false, "error": format!("unsupported im.sock action: {action}") })
            .to_string()
    }
}
