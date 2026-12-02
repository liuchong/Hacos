use anyhow::{Context, Result, anyhow};
use bytes::Bytes;
use domain_proto::generated_api::{
    FilePreviewRequest, PermissionReply, QuestionReply, TurnRequest,
};
use http::{Method, Request};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use tokio::net::UnixStream;

#[derive(Debug, Clone)]
pub enum DaemonTarget {
    UnixSocket(PathBuf),
    HttpUrl(String),
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct DiscoveredDaemon {
    #[serde(default)]
    pub service: Option<String>,
    pub pid: u64,
    pub url: String,
    #[serde(default, rename = "meshSock")]
    pub mesh_sock: Option<PathBuf>,
    #[serde(default, rename = "controlSock")]
    pub control_sock: Option<PathBuf>,
    pub token: String,
}

pub fn discover_daemon_info(data_dir: &Path) -> Option<DiscoveredDaemon> {
    let info_path = data_dir.join("state").join("daemon.json");
    let raw = std::fs::read_to_string(info_path).ok()?;
    serde_json::from_str(&raw).ok()
}

pub async fn invoke_gepo_op(
    target: &DaemonTarget,
    token: Option<&str>,
    op: &str,
    payload: Value,
) -> Result<(u16, Value)> {
    let path = format!("/mesh/{op}");
    request_json(target, Method::POST, &path, token, Some(payload)).await
}

pub async fn get_gepo_endpoint(
    target: &DaemonTarget,
    token: Option<&str>,
    path: &str,
) -> Result<(u16, Value)> {
    request_json(target, Method::GET, path, token, None).await
}

pub async fn send_mcp_jsonrpc(
    target: &DaemonTarget,
    token: Option<&str>,
    rpc_req: Value,
) -> Result<(u16, Value)> {
    request_json(target, Method::POST, "/mcp", token, Some(rpc_req)).await
}

#[derive(Debug, Clone)]
pub struct HacosApiClient {
    pub target: DaemonTarget,
    pub token: Option<String>,
}

impl HacosApiClient {
    pub fn new(target: DaemonTarget, token: Option<String>) -> Self {
        Self { target, token }
    }

    pub fn from_data_dir(data_dir: &Path) -> Option<Self> {
        let info = discover_daemon_info(data_dir)?;
        let target = if let Some(ctrl) = info.control_sock.filter(|p| p.exists()) {
            DaemonTarget::UnixSocket(ctrl)
        } else {
            DaemonTarget::HttpUrl(info.url)
        };
        Some(Self::new(target, Some(info.token)))
    }

    async fn call(&self, method: Method, path: &str, body: Option<Value>) -> Result<Value> {
        let (status, val) =
            request_json(&self.target, method, path, self.token.as_deref(), body).await?;
        if status >= 400 {
            let msg = val
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("request failed");
            return Err(anyhow!("hacosd HTTP {status} on {path}: {msg}"));
        }
        Ok(val)
    }

    pub async fn health(&self) -> Result<Value> {
        self.call(Method::GET, "/health", None).await
    }

    pub async fn list_sessions(&self) -> Result<Vec<Value>> {
        let v = self.call(Method::GET, "/api/v1/sessions", None).await?;
        Ok(v.get("sessions")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default())
    }

    pub async fn create_session(
        &self,
        workspace_root: Option<&str>,
        title: Option<&str>,
        role: &str,
        mode: &str,
    ) -> Result<Value> {
        self.call(
            Method::POST,
            "/api/v1/sessions",
            Some(json!({
                "workspace_root": workspace_root,
                "title": title,
                "role": role,
                "mode": mode,
            })),
        )
        .await
    }

    pub async fn get_session(&self, id: &str) -> Result<Value> {
        self.call(Method::GET, &format!("/api/v1/sessions/{id}"), None)
            .await
    }

    pub async fn prompt_session(&self, req: &TurnRequest) -> Result<Value> {
        self.call(
            Method::POST,
            &format!("/api/v1/sessions/{}/prompt", req.session_id),
            Some(json!({
                "prompt": req.prompt,
                "model_id": req.model_id,
                "provider_id": req.provider_id,
                "mode": req.mode,
            })),
        )
        .await
    }

    pub async fn abort_session(&self, id: &str) -> Result<Value> {
        self.call(
            Method::POST,
            &format!("/api/v1/sessions/{id}/abort"),
            Some(json!({})),
        )
        .await
    }

    pub async fn reply_permission(
        &self,
        session_id: &str,
        perm_id: &str,
        reply: &PermissionReply,
    ) -> Result<Value> {
        self.call(
            Method::POST,
            &format!("/api/v1/sessions/{session_id}/permissions/{perm_id}/reply"),
            Some(serde_json::to_value(reply)?),
        )
        .await
    }

    pub async fn reply_question(
        &self,
        session_id: &str,
        qid: &str,
        reply: &QuestionReply,
    ) -> Result<Value> {
        self.call(
            Method::POST,
            &format!("/api/v1/sessions/{session_id}/questions/{qid}/reply"),
            Some(serde_json::to_value(reply)?),
        )
        .await
    }

    pub async fn list_workspaces(&self) -> Result<Vec<Value>> {
        let v = self.call(Method::GET, "/api/v1/workspaces", None).await?;
        Ok(v.get("workspaces")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default())
    }

    pub async fn read_preview(&self, req: &FilePreviewRequest) -> Result<Value> {
        self.call(
            Method::POST,
            "/api/v1/reader/preview",
            Some(serde_json::to_value(req)?),
        )
        .await
    }

    pub async fn uds_call(&self, channel: &str, method: &str, payload: Value) -> Result<Value> {
        self.call(
            Method::POST,
            &format!("/api/v1/uds/{channel}"),
            Some(json!({ "method": method, "payload": payload })),
        )
        .await
    }
}

pub async fn request_json(
    target: &DaemonTarget,
    method: Method,
    path: &str,
    token: Option<&str>,
    body: Option<Value>,
) -> Result<(u16, Value)> {
    match target {
        DaemonTarget::HttpUrl(base) => {
            let url = format!("{}{}", base.trim_end_matches('/'), path);
            let client = reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()?;
            let mut req = match method {
                Method::GET => client.get(&url),
                Method::DELETE => client.delete(&url),
                _ => client.post(&url),
            };
            if let Some(tok) = token {
                req = req.bearer_auth(tok);
            }
            if let Some(b) = body {
                req = req.json(&b);
            }
            let resp = req.send().await?;
            let status = resp.status().as_u16();
            let val: Value = resp.json().await.unwrap_or_else(|_| json!({}));
            Ok((status, val))
        }
        DaemonTarget::UnixSocket(sock_path) => {
            let stream = UnixStream::connect(sock_path)
                .await
                .with_context(|| format!("connect UDS {}", sock_path.display()))?;
            let io = TokioIo::new(stream);
            let (mut sender, conn) = hyper::client::conn::http1::handshake(io).await?;
            tokio::spawn(async move {
                let _ = conn.await;
            });

            let bytes = if let Some(v) = body {
                Bytes::from(serde_json::to_vec(&v)?)
            } else {
                Bytes::new()
            };
            let mut builder = Request::builder()
                .method(method)
                .uri(path)
                .header("host", "localhost")
                .header("content-type", "application/json");
            if let Some(tok) = token {
                builder = builder.header("authorization", format!("Bearer {tok}"));
            }
            let req = builder
                .body(Full::new(bytes))
                .map_err(|e| anyhow!("build http request: {e}"))?;
            let resp = sender.send_request(req).await?;
            let status = resp.status().as_u16();
            let collected = resp.into_body().collect().await?.to_bytes();
            let val: Value = serde_json::from_slice(&collected).unwrap_or_else(|_| json!({}));
            Ok((status, val))
        }
    }
}
