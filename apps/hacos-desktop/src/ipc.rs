//! Typed WebView -> `hacosd` 5-UDS bridge (`__HACOS_BRIDGE__`).

use std::path::PathBuf;

use anyhow::{Result, anyhow};
use hacos_cli::{DaemonTarget, HacosApiClient, request_json};
use http::Method;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

use crate::channels::parse_deep_link;
use crate::daemon::AttachedDaemon;

pub const BRIDGE_INIT_SCRIPT: &str = r#"
(() => {
  if (window.__HACOS_BRIDGE__) return;
  let seq = 0;
  const pending = new Map();
  window.__HACOS_BRIDGE_RESOLVE__ = (id, ok, payload) => {
    const entry = pending.get(id);
    if (!entry) return;
    pending.delete(id);
    if (ok) entry.resolve(payload);
    else entry.reject(Object.assign(new Error(payload && payload.message ? payload.message : 'Bridge error'), payload));
  };
  const sendRpc = (kind, args) => new Promise((resolve, reject) => {
    const id = ++seq;
    pending.set(id, { resolve, reject });
    window.ipc.postMessage(JSON.stringify({ id, kind, args }));
  });
  window.__HACOS_BRIDGE__ = {
    invoke: (spec) => sendRpc('http', spec || {}),
    udsCall: (channel, method, payload) => sendRpc('uds', { channel, method, payload: payload || {} }),
    openDeepLink: (uri) => sendRpc('deeplink', { uri }),
    openExternal: (url) => sendRpc('open_external', { url }),
    notify: (opts) => sendRpc('notify', opts || {}),
  };
})();
"#;

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct BridgeHttpRequest {
    pub method: String,
    pub path: String,
    #[serde(default)]
    pub body: Option<Value>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct BridgeUdsRequest {
    pub channel: String,
    pub method: String,
    #[serde(default)]
    pub payload: Value,
}

#[derive(Debug, Clone)]
pub struct DesktopBridgeRouter {
    pub control_sock: PathBuf,
    pub im_sock: PathBuf,
    pub browser_sock: PathBuf,
    pub room_sock: PathBuf,
    pub model_sock: PathBuf,
    pub mesh_sock: PathBuf,
    pub http_url: String,
    pub token: String,
}

impl DesktopBridgeRouter {
    pub fn from_attached(attached: &AttachedDaemon) -> Self {
        Self {
            control_sock: attached
                .control_sock
                .clone()
                .unwrap_or_else(|| attached.data_dir.join("desktop").join("control.sock")),
            im_sock: attached.im_sock.clone(),
            browser_sock: attached.browser_sock.clone(),
            room_sock: attached.room_sock.clone(),
            model_sock: attached.model_sock.clone(),
            mesh_sock: attached.mesh_sock.clone(),
            http_url: attached.url.clone(),
            token: attached.token.clone(),
        }
    }

    pub async fn invoke_http(&self, req: BridgeHttpRequest) -> Result<Value> {
        let method = match req.method.to_ascii_uppercase().as_str() {
            "GET" => Method::GET,
            "DELETE" => Method::DELETE,
            _ => Method::POST,
        };
        let target = if self.control_sock.exists() {
            DaemonTarget::UnixSocket(self.control_sock.clone())
        } else {
            DaemonTarget::HttpUrl(self.http_url.clone())
        };
        let (status, val) = request_json(&target, method, &req.path, Some(&self.token), req.body).await?;
        if status >= 400 {
            let msg = val
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("request rejected");
            return Err(anyhow!("bridge HTTP {status}: {msg}"));
        }
        Ok(val)
    }

    pub async fn invoke_uds(&self, req: BridgeUdsRequest) -> Result<Value> {
        match req.channel.as_str() {
            "im" if self.im_sock.exists() && req.method == "accounts.status" => {
                let mut stream = UnixStream::connect(&self.im_sock).await?;
                let line = serde_json::to_string(&json!({
                    "id": 1,
                    "action": req.method,
                    "payload": req.payload,
                }))?;
                stream.write_all(line.as_bytes()).await?;
                stream.write_all(b"\n").await?;
                let mut reader = BufReader::new(&mut stream);
                let mut resp = String::new();
                reader.read_line(&mut resp).await?;
                let parsed: Value = serde_json::from_str(&resp)?;
                if parsed["ok"].as_bool() == Some(true) {
                    Ok(parsed)
                } else {
                    Err(anyhow!("im.sock error: {}", parsed["error"]))
                }
            }
            "control" | "im" | "browser" | "room" | "model" => {
                let sock = match req.channel.as_str() {
                    "control" => &self.control_sock,
                    "im" => &self.control_sock,
                    "browser" => &self.browser_sock,
                    "room" => &self.room_sock,
                    "model" => &self.model_sock,
                    _ => unreachable!(),
                };
                let target = if sock.exists() {
                    DaemonTarget::UnixSocket(sock.clone())
                } else {
                    DaemonTarget::HttpUrl(self.http_url.clone())
                };
                let client = HacosApiClient::new(target, Some(self.token.clone()));
                client.uds_call(&req.channel, &req.method, req.payload).await
            }
            other => Err(anyhow!("unsupported UDS bridge channel: {other}")),
        }
    }

    pub async fn handle_ipc_message(&self, raw: &str) -> Value {
        let parsed: Value = match serde_json::from_str(raw) {
            Ok(v) => v,
            Err(e) => return json!({ "ok": false, "error": e.to_string() }),
        };
        let id = parsed["id"].as_u64().unwrap_or(0);
        let kind = parsed["kind"].as_str().unwrap_or("");
        let args = &parsed["args"];

        let result: Result<Value> = match kind {
            "http" => {
                let req: Result<BridgeHttpRequest, _> = serde_json::from_value(args.clone());
                match req {
                    Ok(r) => self.invoke_http(r).await,
                    Err(e) => Err(anyhow!("invalid http rpc: {e}")),
                }
            }
            "uds" => {
                let req: Result<BridgeUdsRequest, _> = serde_json::from_value(args.clone());
                match req {
                    Ok(r) => self.invoke_uds(r).await,
                    Err(e) => Err(anyhow!("invalid uds rpc: {e}")),
                }
            }
            "deeplink" => {
                let uri = args["uri"].as_str().unwrap_or("");
                match parse_deep_link(uri) {
                    Some(parsed_link) => serde_json::to_value(parsed_link).map_err(Into::into),
                    None => Err(anyhow!("unrecognized deep link: {uri}")),
                }
            }
            "open_external" => {
                let url = args["url"].as_str().unwrap_or("").trim();
                if !(url.starts_with("https://") || url.starts_with("http://")) {
                    Err(anyhow!("blocked external url scheme"))
                } else {
                    #[cfg(target_os = "macos")]
                    let cmd_res = std::process::Command::new("open").arg(url).spawn();
                    #[cfg(target_os = "linux")]
                    let cmd_res = std::process::Command::new("xdg-open").arg(url).spawn();
                    #[cfg(target_os = "windows")]
                    let cmd_res = std::process::Command::new("cmd")
                        .args(["/C", "start", "", url])
                        .spawn();
                    cmd_res
                        .map(|_| json!({ "opened": true }))
                        .map_err(|e| anyhow!("failed opening url: {e}"))
                }
            }
            other => Err(anyhow!("unknown IPC kind: {other}")),
        };

        match result {
            Ok(data) => json!({ "id": id, "ok": true, "data": data }),
            Err(err) => json!({ "id": id, "ok": false, "error": { "message": err.to_string() } }),
        }
    }
}
