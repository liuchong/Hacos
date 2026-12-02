use crate::service::default_collab_config_path;
use anyhow::{Context, Result, anyhow};
use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use bytes::Bytes;
use flate2::write::{GzDecoder, ZlibDecoder};
use futures_util::{SinkExt, StreamExt};
use std::io::Write as _;
use reqwest::Client;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, mpsc, watch};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use url::Url;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TunnelHubConfig {
    pub hub_url: String,
    pub token: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub route_id: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TunnelImDispatch {
    pub dispatch_id: String,
    pub channel: String,
    pub conversation_id: String,
    pub sender_id: String,
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TunnelImResult {
    pub dispatch_id: String,
    pub ok: bool,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum RelayWireFrame {
    Register {
        route_id: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        node_name: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        device_id: Option<String>,
        #[serde(default)]
        capabilities: Vec<String>,
    },
    Registered {
        route_id: String,
        #[serde(default)]
        public_url: String,
    },
    HttpReq {
        stream_id: String,
        method: String,
        path: String,
        #[serde(default)]
        headers: Option<Vec<(String, String)>>,
        #[serde(default)]
        body_b64: Option<String>,
    },
    HttpResHead {
        stream_id: String,
        status: u16,
        headers: Vec<(String, String)>,
    },
    HttpResChunk {
        stream_id: String,
        chunk_b64: String,
        done: bool,
    },
    WsOpen {
        stream_id: String,
        path: String,
        #[serde(default)]
        #[allow(dead_code)]
        headers: Option<Vec<(String, String)>>,
    },
    WsData {
        stream_id: String,
        is_binary: bool,
        payload_b64: String,
    },
    WsClose {
        stream_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<u16>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    ImDispatch {
        dispatch_id: String,
        channel: String,
        conversation_id: String,
        sender_id: String,
        text: String,
        #[serde(default)]
        session_id: Option<String>,
        #[serde(default)]
        action_kind: Option<String>,
        #[serde(default)]
        metadata: Option<Value>,
    },
    ImResult {
        dispatch_id: String,
        ok: bool,
        summary: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
    },
    Ping {
        ts: i64,
    },
    Pong {
        ts: i64,
    },
}

#[async_trait]
pub trait ImDispatchHandler: Send + Sync {
    async fn handle_dispatch(&self, dispatch: TunnelImDispatch) -> TunnelImResult;
}

pub type UrlChangeCallback = Arc<dyn Fn(Option<String>) + Send + Sync>;

pub struct TunnelConnectOptions {
    pub hub_url: String,
    pub token: String,
    pub route: String,
    pub target: String,
    pub node_name: Option<String>,
    pub device_id: Option<String>,
    pub capabilities: Vec<String>,
    pub on_url: Option<UrlChangeCallback>,
    pub im_handler: Option<Arc<dyn ImDispatchHandler>>,
}

pub fn load_tunnel_hub_config() -> Option<TunnelHubConfig> {
    let env_hub = env_non_empty("HACOS_TUNNEL_HUB_URL");
    let env_token = env_non_empty("HACOS_TUNNEL_TOKEN");
    if let (Some(hub_url), Some(token)) = (env_hub, env_token) {
        return Some(TunnelHubConfig {
            hub_url: hub_url.trim_end_matches('/').to_string(),
            token,
            route_id: env_non_empty("HACOS_TUNNEL_ROUTE_ID"),
        });
    }

    let path = default_collab_config_path();
    let raw = std::fs::read_to_string(path).ok()?;
    let val: Value = serde_json::from_str(&raw).ok()?;
    let hub_url = val
        .get("hubUrl")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())?
        .trim_end_matches('/')
        .to_string();
    let token = val
        .get("token")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())?
        .to_string();
    let route_id = val
        .get("routeId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    Some(TunnelHubConfig {
        hub_url,
        token,
        route_id,
    })
}

pub fn public_route_url(hub_url: &str, route: &str) -> String {
    format!("{}/t/{}", hub_url.trim_end_matches('/'), route)
}

pub async fn ensure_hub_health(cfg: &TunnelHubConfig) -> Result<String> {
    let client = Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .context("build reqwest client")?;
    let url = format!("{}/health/ping", cfg.hub_url.trim_end_matches('/'));
    let resp = client
        .post(&url)
        .body("{}")
        .send()
        .await
        .with_context(|| format!("Cannot reach cloud hub at {}", cfg.hub_url))?;
    if !resp.status().is_success() {
        return Err(anyhow!(
            "Cloud hub health check failed ({})",
            resp.status().as_u16()
        ));
    }
    let parsed = Url::parse(&cfg.hub_url).context("parse tunnel hubUrl")?;
    Ok(parsed
        .host_str()
        .ok_or_else(|| anyhow!("tunnel hubUrl has no host"))?
        .to_string())
}

/// Encodes an HTTP response chunk into compact binary frame format `0x01`:
/// `[0x01][stream_id_len: u16 BE][stream_id UTF-8][flags: u8 (0x01 = done)][raw bytes]`
pub fn encode_binary_http_chunk(stream_id: &str, chunk: &[u8], done: bool) -> Vec<u8> {
    let id_bytes = stream_id.as_bytes();
    let id_len = id_bytes.len().min(u16::MAX as usize);
    let mut out = Vec::with_capacity(4 + id_len + chunk.len());
    out.push(0x01);
    out.push(((id_len >> 8) & 0xff) as u8);
    out.push((id_len & 0xff) as u8);
    out.extend_from_slice(&id_bytes[..id_len]);
    out.push(if done { 0x01 } else { 0x00 });
    out.extend_from_slice(chunk);
    out
}

pub async fn connect_direct(
    options: TunnelConnectOptions,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    if *shutdown.borrow() {
        return Ok(());
    }
    let hub_base = options.hub_url.trim_end_matches('/').to_string();
    let ws_url = format!(
        "{}/tunnel/node/ws?token={}&route_id={}",
        to_ws_base(&hub_base),
        urlencoding::encode(&options.token),
        urlencoding::encode(&options.route)
    );
    let target_base = if options.target.starts_with("http://") || options.target.starts_with("https://") {
        options.target.trim_end_matches('/').to_string()
    } else {
        format!("http://{}", options.target.trim_end_matches('/'))
    };
    let target_ws_base = to_ws_base(&target_base);

    let (ws_stream, _) = tokio_tungstenite::connect_async(&ws_url)
        .await
        .with_context(|| format!("Tunnel connection error to {}", options.hub_url))?;
    let (mut write, mut read) = ws_stream.split();

    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<WsMessage>();
    let writer_task = tokio::spawn(async move {
        while let Some(msg) = out_rx.recv().await {
            if write.send(msg).await.is_err() {
                break;
            }
        }
        let _ = write.close().await;
    });

    let node_name = options
        .node_name
        .clone()
        .or_else(default_node_name);
    let caps = if options.capabilities.is_empty() {
        vec![
            "harness".to_string(),
            "push".to_string(),
            "im_bridge".to_string(),
        ]
    } else {
        options.capabilities.clone()
    };
    let _ = send_relay_frame(
        &out_tx,
        &RelayWireFrame::Register {
            route_id: options.route.clone(),
            node_name,
            device_id: options.device_id.clone(),
            capabilities: caps,
        },
    );

    let local_http = Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .context("build loopback http client")?;
    let local_sockets: Arc<Mutex<HashMap<String, mpsc::UnboundedSender<WsMessage>>>> =
        Arc::new(Mutex::new(HashMap::new()));

    let mut result = Ok(());
    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            maybe_msg = read.next() => {
                let Some(msg_res) = maybe_msg else {
                    break;
                };
                match msg_res {
                    Ok(WsMessage::Text(text)) => {
                        handle_relay_text(
                            text.as_str(),
                            &options,
                            &target_base,
                            &target_ws_base,
                            &local_http,
                            &out_tx,
                            &local_sockets,
                        ).await;
                    }
                    Ok(WsMessage::Binary(bytes)) => {
                        if let Ok(text) = std::str::from_utf8(&bytes) {
                            handle_relay_text(
                                text,
                                &options,
                                &target_base,
                                &target_ws_base,
                                &local_http,
                                &out_tx,
                                &local_sockets,
                            ).await;
                        }
                    }
                    Ok(WsMessage::Ping(payload)) => {
                        let _ = out_tx.send(WsMessage::Pong(payload));
                    }
                    Ok(WsMessage::Close(_)) => break,
                    Ok(_) => {}
                    Err(err) => {
                        result = Err(anyhow!("Tunnel connection error to {}: {err}", options.hub_url));
                        break;
                    }
                }
            }
        }
    }

    if let Some(cb) = &options.on_url {
        cb(None);
    }
    {
        let mut guard = local_sockets.lock().await;
        for (_, tx) in guard.drain() {
            let _ = tx.send(WsMessage::Close(None));
        }
    }
    drop(out_tx);
    let _ = writer_task.await;
    result
}

pub async fn run_tunnel_with_reconnect<F>(
    build_options: F,
    mut shutdown: watch::Receiver<bool>,
) where
    F: Fn() -> TunnelConnectOptions + Send + Sync,
{
    let mut backoff = Duration::from_secs(1);
    loop {
        if *shutdown.borrow() {
            break;
        }
        let opts = build_options();
        let on_url = opts.on_url.clone();
        let res = connect_direct(opts, shutdown.clone()).await;
        if let Some(cb) = &on_url {
            cb(None);
        }
        if *shutdown.borrow() {
            break;
        }
        if let Err(err) = res {
            tracing::warn!(error = %err, "Cloud hub tunnel disconnected; retrying");
        } else {
            tracing::warn!("Cloud hub tunnel socket closed; reconnecting");
        }
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
            _ = tokio::time::sleep(backoff) => {}
        }
        backoff = (backoff * 2).min(Duration::from_secs(30));
    }
}

async fn handle_relay_text(
    raw: &str,
    options: &TunnelConnectOptions,
    target_base: &str,
    target_ws_base: &str,
    local_http: &Client,
    out_tx: &mpsc::UnboundedSender<WsMessage>,
    local_sockets: &Arc<Mutex<HashMap<String, mpsc::UnboundedSender<WsMessage>>>>,
) {
    let Ok(frame) = serde_json::from_str::<RelayWireFrame>(raw) else {
        return;
    };

    match frame {
        RelayWireFrame::Registered {
            route_id: _,
            public_url,
        } => {
            if let Some(cb) = &options.on_url {
                let resolved = if public_url.is_empty() {
                    public_route_url(&options.hub_url, &options.route)
                } else {
                    public_url
                };
                cb(Some(resolved));
            }
        }
        RelayWireFrame::Ping { ts } => {
            let _ = send_relay_frame(out_tx, &RelayWireFrame::Pong { ts });
        }
        RelayWireFrame::HttpReq {
            stream_id,
            method,
            path,
            headers,
            body_b64,
        } => {
            let target = target_base.to_string();
            let client = local_http.clone();
            let tx = out_tx.clone();
            tokio::spawn(async move {
                forward_http_req(&target, &client, stream_id, method, path, headers, body_b64, &tx)
                    .await;
            });
        }
        RelayWireFrame::WsOpen {
            stream_id, path, ..
        } => {
            let clean_path = if path.starts_with('/') {
                path
            } else {
                format!("/{path}")
            };
            let local_ws_url = format!("{target_ws_base}{clean_path}");
            let tx_relay = out_tx.clone();
            let sockets_map = Arc::clone(local_sockets);
            let (local_tx, mut local_rx) = mpsc::unbounded_channel::<WsMessage>();
            sockets_map.lock().await.insert(stream_id.clone(), local_tx);

            tokio::spawn(async move {
                match tokio_tungstenite::connect_async(&local_ws_url).await {
                    Ok((ws_stream, _)) => {
                        let (mut lwrite, mut lread) = ws_stream.split();
                        let sid_read = stream_id.clone();
                        let tx_r = tx_relay.clone();
                        let writer = tokio::spawn(async move {
                            while let Some(msg) = local_rx.recv().await {
                                if lwrite.send(msg).await.is_err() {
                                    break;
                                }
                            }
                            let _ = lwrite.close().await;
                        });
                        while let Some(item) = lread.next().await {
                            match item {
                                Ok(WsMessage::Text(txt)) => {
                                    let _ = send_relay_frame(
                                        &tx_r,
                                        &RelayWireFrame::WsData {
                                            stream_id: sid_read.clone(),
                                            is_binary: false,
                                            payload_b64: BASE64_STANDARD.encode(txt.as_bytes()),
                                        },
                                    );
                                }
                                Ok(WsMessage::Binary(bin)) => {
                                    let _ = send_relay_frame(
                                        &tx_r,
                                        &RelayWireFrame::WsData {
                                            stream_id: sid_read.clone(),
                                            is_binary: true,
                                            payload_b64: BASE64_STANDARD.encode(&bin),
                                        },
                                    );
                                }
                                Ok(WsMessage::Close(frame)) => {
                                    let (code, reason) = frame
                                        .map(|f| (Some(f.code.into()), Some(f.reason.to_string())))
                                        .unwrap_or((Some(1000), None));
                                    let _ = send_relay_frame(
                                        &tx_r,
                                        &RelayWireFrame::WsClose {
                                            stream_id: sid_read.clone(),
                                            code,
                                            reason,
                                        },
                                    );
                                    break;
                                }
                                Ok(_) => {}
                                Err(_) => break,
                            }
                        }
                        writer.abort();
                        sockets_map.lock().await.remove(&stream_id);
                    }
                    Err(err) => {
                        sockets_map.lock().await.remove(&stream_id);
                        let _ = send_relay_frame(
                            &tx_relay,
                            &RelayWireFrame::WsClose {
                                stream_id,
                                code: Some(1011),
                                reason: Some(err.to_string()),
                            },
                        );
                    }
                }
            });
        }
        RelayWireFrame::WsData {
            stream_id,
            is_binary,
            payload_b64,
        } => {
            if let Some(tx) = local_sockets.lock().await.get(&stream_id).cloned()
                && let Ok(bytes) = BASE64_STANDARD.decode(payload_b64.as_bytes())
            {
                let msg = if is_binary {
                    WsMessage::Binary(Bytes::from(bytes))
                } else {
                    WsMessage::Text(String::from_utf8_lossy(&bytes).into_owned().into())
                };
                let _ = tx.send(msg);
            }
        }
        RelayWireFrame::WsClose { stream_id, .. } => {
            if let Some(tx) = local_sockets.lock().await.remove(&stream_id) {
                let _ = tx.send(WsMessage::Close(None));
            }
        }
        RelayWireFrame::ImDispatch {
            dispatch_id,
            channel,
            conversation_id,
            sender_id,
            text,
            session_id,
            action_kind,
            metadata,
        } => {
            let handler = options.im_handler.clone();
            let tx = out_tx.clone();
            tokio::spawn(async move {
                let result = if let Some(h) = handler {
                    h.handle_dispatch(TunnelImDispatch {
                        dispatch_id: dispatch_id.clone(),
                        channel,
                        conversation_id,
                        sender_id,
                        text,
                        session_id,
                        action_kind,
                        metadata,
                    })
                    .await
                } else {
                    TunnelImResult {
                        dispatch_id,
                        ok: false,
                        summary: "桌面端 IM 桥接处理器未配置。".to_string(),
                        detail: None,
                    }
                };
                let _ = send_relay_frame(
                    &tx,
                    &RelayWireFrame::ImResult {
                        dispatch_id: result.dispatch_id,
                        ok: result.ok,
                        summary: result.summary,
                        detail: result.detail,
                    },
                );
            });
        }
        RelayWireFrame::Register { .. }
        | RelayWireFrame::HttpResHead { .. }
        | RelayWireFrame::HttpResChunk { .. }
        | RelayWireFrame::ImResult { .. }
        | RelayWireFrame::Pong { .. } => {}
    }
}

#[allow(clippy::too_many_arguments)]
async fn forward_http_req(
    target_base: &str,
    client: &Client,
    stream_id: String,
    method: String,
    path: String,
    headers: Option<Vec<(String, String)>>,
    body_b64: Option<String>,
    out_tx: &mpsc::UnboundedSender<WsMessage>,
) {
    let outcome: Result<()> = async {
        let req_method = reqwest::Method::from_bytes(method.as_bytes())
            .with_context(|| format!("invalid HTTP method '{method}'"))?;
        let clean_path = if path.starts_with('/') {
            path
        } else {
            format!("/{path}")
        };
        let url = format!("{target_base}{clean_path}");

        let mut req_headers = HeaderMap::new();
        for (k, v) in headers.unwrap_or_default() {
            let lower = k.to_ascii_lowercase();
            if matches!(
                lower.as_str(),
                "host" | "connection" | "content-length" | "transfer-encoding" | "accept-encoding"
            ) {
                continue;
            }
            if let (Ok(name), Ok(val)) = (
                HeaderName::from_bytes(k.as_bytes()),
                HeaderValue::from_str(&v),
            ) {
                req_headers.append(name, val);
            }
        }
        req_headers.insert(
            HeaderName::from_static("accept-encoding"),
            HeaderValue::from_static("identity"),
        );

        let mut builder = client.request(req_method.clone(), &url).headers(req_headers);
        if req_method != reqwest::Method::GET
            && req_method != reqwest::Method::HEAD
            && let Some(b64) = body_b64.filter(|s| !s.is_empty())
        {
            let body_bytes = BASE64_STANDARD
                .decode(b64.as_bytes())
                .context("decode base64 request body")?;
            builder = builder.body(body_bytes);
        }

        let resp = builder.send().await?;
        let status = resp.status().as_u16();
        let content_encoding = resp
            .headers()
            .get("content-encoding")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.trim().to_ascii_lowercase());
        let decode_gzip = matches!(
            content_encoding.as_deref(),
            Some("gzip") | Some("x-gzip")
        );
        let decode_deflate = matches!(content_encoding.as_deref(), Some("deflate"));
        let decoded_locally = decode_gzip || decode_deflate;

        let mut res_headers = Vec::new();
        for (name, value) in resp.headers() {
            let lower = name.as_str().to_ascii_lowercase();
            if matches!(
                lower.as_str(),
                "content-length" | "transfer-encoding" | "connection" | "keep-alive"
            ) {
                continue;
            }
            if lower == "content-encoding" && (decoded_locally || content_encoding.as_deref() == Some("identity")) {
                continue;
            }
            if let Ok(val_str) = value.to_str() {
                res_headers.push((name.as_str().to_string(), val_str.to_string()));
            }
        }

        send_relay_frame(
            out_tx,
            &RelayWireFrame::HttpResHead {
                stream_id: stream_id.clone(),
                status,
                headers: res_headers,
            },
        )?;

        enum BodyDecoder {
            Plain,
            Gzip(GzDecoder<Vec<u8>>),
            Deflate(ZlibDecoder<Vec<u8>>),
        }
        let mut decoder = if decode_gzip {
            BodyDecoder::Gzip(GzDecoder::new(Vec::new()))
        } else if decode_deflate {
            BodyDecoder::Deflate(ZlibDecoder::new(Vec::new()))
        } else {
            BodyDecoder::Plain
        };

        let mut stream = resp.bytes_stream();
        while let Some(chunk_res) = stream.next().await {
            let chunk = chunk_res?;
            if chunk.is_empty() {
                continue;
            }
            let decoded = match &mut decoder {
                BodyDecoder::Plain => chunk.to_vec(),
                BodyDecoder::Gzip(gz) => {
                    gz.write_all(&chunk)?;
                    gz.flush()?;
                    std::mem::take(gz.get_mut())
                }
                BodyDecoder::Deflate(zl) => {
                    zl.write_all(&chunk)?;
                    zl.flush()?;
                    std::mem::take(zl.get_mut())
                }
            };
            if !decoded.is_empty() {
                let frame = encode_binary_http_chunk(&stream_id, &decoded, false);
                let _ = out_tx.send(WsMessage::Binary(Bytes::from(frame)));
            }
        }
        let tail = match decoder {
            BodyDecoder::Plain => Vec::new(),
            BodyDecoder::Gzip(gz) => gz.finish()?,
            BodyDecoder::Deflate(zl) => zl.finish()?,
        };
        let end_frame = encode_binary_http_chunk(&stream_id, &tail, true);
        let _ = out_tx.send(WsMessage::Binary(Bytes::from(end_frame)));
        Ok(())
    }
    .await;

    if let Err(err) = outcome {
        let _ = send_relay_frame(
            out_tx,
            &RelayWireFrame::HttpResHead {
                stream_id: stream_id.clone(),
                status: 502,
                headers: vec![("content-type".to_string(), "application/json".to_string())],
            },
        );
        let err_body = json!({ "ok": false, "error": err.to_string() }).to_string();
        let end_frame = encode_binary_http_chunk(&stream_id, err_body.as_bytes(), true);
        let _ = out_tx.send(WsMessage::Binary(Bytes::from(end_frame)));
    }
}

fn send_relay_frame(
    tx: &mpsc::UnboundedSender<WsMessage>,
    frame: &RelayWireFrame,
) -> Result<()> {
    let text = serde_json::to_string(frame)?;
    tx.send(WsMessage::Text(text.into()))
        .map_err(|_| anyhow!("tunnel websocket writer closed"))
}

fn to_ws_base(http_url: &str) -> String {
    let trimmed = http_url.trim_end_matches('/');
    if let Some(rest) = trimmed.strip_prefix("https://") {
        format!("wss://{rest}")
    } else if let Some(rest) = trimmed.strip_prefix("http://") {
        format!("ws://{rest}")
    } else {
        trimmed.to_string()
    }
}

fn env_non_empty(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn default_node_name() -> Option<String> {
    env_non_empty("HOSTNAME").or_else(|| {
        std::process::Command::new("hostname")
            .output()
            .ok()
            .filter(|o| o.status.success())
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
            .filter(|s| !s.is_empty())
    })
}

pub type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;
pub type ApprovePermissionFn =
    Box<dyn Fn(String, Option<String>, String) -> BoxFuture<(bool, String)> + Send + Sync>;
pub type ListStatusFn =
    Box<dyn Fn() -> BoxFuture<(String, Option<String>)> + Send + Sync>;
pub type StopSessionFn =
    Box<dyn Fn(Option<String>) -> BoxFuture<(bool, String)> + Send + Sync>;
pub type SendPromptFn =
    Box<dyn Fn(Option<String>, String) -> BoxFuture<(bool, String, Option<String>)> + Send + Sync>;

pub struct LocalImBridgeCallbacks {
    pub approve_permission: ApprovePermissionFn,
    pub list_status: ListStatusFn,
    pub stop_session: StopSessionFn,
    pub send_prompt: SendPromptFn,
}

/// Rust port of `ImTunnelBridge` with 512-entry `dispatch_id` deduplication cache.
pub struct LocalTargetImBridge {
    processed: Mutex<(VecDeque<String>, HashMap<String, TunnelImResult>)>,
    callbacks: Option<LocalImBridgeCallbacks>,
}

impl LocalTargetImBridge {
    pub fn with_http_target(target: &str, basic_auth_credentials: Option<&str>) -> Self {
        let base = if target.starts_with("http://") || target.starts_with("https://") {
            target.trim_end_matches('/').to_string()
        } else {
            format!("http://{}", target.trim_end_matches('/'))
        };
        let auth_header = basic_auth_credentials.map(|creds| {
            format!(
                "Basic {}",
                BASE64_STANDARD.encode(creds.as_bytes())
            )
        });
        let client = Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap_or_else(|_| Client::new());

        let base_approve = base.clone();
        let auth_approve = auth_header.clone();
        let client_approve = client.clone();

        let base_status = base.clone();
        let auth_status = auth_header.clone();
        let client_status = client.clone();

        let base_stop = base.clone();
        let auth_stop = auth_header.clone();
        let client_stop = client.clone();

        let base_prompt = base;
        let auth_prompt = auth_header;
        let client_prompt = client;

        Self {
            processed: Mutex::new((VecDeque::new(), HashMap::new())),
            callbacks: Some(LocalImBridgeCallbacks {
                approve_permission: Box::new(move |request_id, session_id, reply| {
                    let base = base_approve.clone();
                    let auth = auth_approve.clone();
                    let client = client_approve.clone();
                    Box::pin(async move {
                        let mut sid = session_id;
                        if sid.is_none()
                            && let Ok(resp) =
                                local_http_call(&client, &base, auth.as_deref(), reqwest::Method::GET, "/api/permission/request", None)
                                    .await
                            && resp.status().is_success()
                            && let Ok(payload) = resp.json::<Value>().await
                        {
                            sid = payload
                                .get("data")
                                .and_then(Value::as_array)
                                .and_then(|arr| {
                                    arr.iter().find_map(|item| {
                                        if item.get("id").and_then(Value::as_str)
                                            == Some(request_id.as_str())
                                        {
                                            item.get("sessionID")
                                                .and_then(Value::as_str)
                                                .map(ToString::to_string)
                                        } else {
                                            None
                                        }
                                    })
                                });
                        }
                        let Some(sid) = sid else {
                            return (
                                false,
                                format!("未找到权限请求 {request_id} 所属会话"),
                            );
                        };
                        let path = format!(
                            "/api/session/{}/permission/{}/reply",
                            urlencoding::encode(&sid),
                            urlencoding::encode(&request_id)
                        );
                        match local_http_call(
                            &client,
                            &base,
                            auth.as_deref(),
                            reqwest::Method::POST,
                            &path,
                            Some(json!({ "decision": reply })),
                        )
                        .await
                        {
                            Ok(res) if res.status().is_success() => (
                                true,
                                format!("已执行权限审批 {reply} ({request_id})"),
                            ),
                            Ok(res) => (false, format!("审批请求失败 ({})", res.status().as_u16())),
                            Err(err) => (false, format!("审批请求失败 ({err})")),
                        }
                    })
                }),
                list_status: Box::new(move || {
                    let base = base_status.clone();
                    let auth = auth_status.clone();
                    let client = client_status.clone();
                    Box::pin(async move {
                        let Ok(res) = local_http_call(
                            &client,
                            &base,
                            auth.as_deref(),
                            reqwest::Method::GET,
                            "/api/session?limit=5&order=desc&parentID=null",
                            None,
                        )
                        .await
                        else {
                            return ("状态查询失败".to_string(), None);
                        };
                        if !res.status().is_success() {
                            return (format!("状态查询失败 ({})", res.status().as_u16()), None);
                        }
                        let payload = res.json::<Value>().await.unwrap_or_else(|_| json!({}));
                        let items = payload
                            .get("data")
                            .and_then(Value::as_array)
                            .cloned()
                            .unwrap_or_default();
                        let summary = if items.is_empty() {
                            "当前无活跃会话".to_string()
                        } else {
                            format!("最近 {} 个会话在线", items.len())
                        };
                        let detail = items
                            .iter()
                            .filter_map(|s| {
                                let id = s.get("id").and_then(Value::as_str)?;
                                let title = s.get("title").and_then(Value::as_str).unwrap_or("未命名");
                                Some(format!("{id}: {title}"))
                            })
                            .collect::<Vec<_>>()
                            .join("\n");
                        (summary, if detail.is_empty() { None } else { Some(detail) })
                    })
                }),
                stop_session: Box::new(move |session_id| {
                    let base = base_stop.clone();
                    let auth = auth_stop.clone();
                    let client = client_stop.clone();
                    Box::pin(async move {
                        let Some(sid) = session_id else {
                            return (false, "缺少要中断的 session_id".to_string());
                        };
                        let path = format!("/api/session/{}/interrupt", urlencoding::encode(&sid));
                        match local_http_call(
                            &client,
                            &base,
                            auth.as_deref(),
                            reqwest::Method::POST,
                            &path,
                            None,
                        )
                        .await
                        {
                            Ok(res) if res.status().is_success() => {
                                (true, format!("已中断会话 {sid}"))
                            }
                            Ok(res) => (false, format!("中断失败 ({})", res.status().as_u16())),
                            Err(err) => (false, format!("中断失败 ({err})")),
                        }
                    })
                }),
                send_prompt: Box::new(move |session_id, text| {
                    let base = base_prompt.clone();
                    let auth = auth_prompt.clone();
                    let client = client_prompt.clone();
                    Box::pin(async move {
                        let mut sid = session_id;
                        if sid.is_none()
                            && let Ok(res) = local_http_call(
                                &client,
                                &base,
                                auth.as_deref(),
                                reqwest::Method::GET,
                                "/api/session?limit=1&order=desc&parentID=null",
                                None,
                            )
                            .await
                            && res.status().is_success()
                            && let Ok(payload) = res.json::<Value>().await
                        {
                            sid = payload
                                .get("data")
                                .and_then(Value::as_array)
                                .and_then(|arr| arr.first())
                                .and_then(|s| s.get("id"))
                                .and_then(Value::as_str)
                                .map(ToString::to_string);
                        }
                        let Some(sid) = sid else {
                            return (false, "暂无可用目标会话接收 IM 指令".to_string(), None);
                        };
                        let path = format!("/api/session/{}/prompt", urlencoding::encode(&sid));
                        match local_http_call(
                            &client,
                            &base,
                            auth.as_deref(),
                            reqwest::Method::POST,
                            &path,
                            Some(json!({ "text": text })),
                        )
                        .await
                        {
                            Ok(res) if res.status().is_success() => {
                                (true, format!("已将指令投递到会话 {sid}"), None)
                            }
                            Ok(res) => (
                                false,
                                format!("投递会话指令失败 ({})", res.status().as_u16()),
                                None,
                            ),
                            Err(err) => (false, format!("投递会话指令失败 ({err})"), None),
                        }
                    })
                }),
            }),
        }
    }

    pub async fn handle(&self, dispatch: TunnelImDispatch) -> TunnelImResult {
        {
            let guard = self.processed.lock().await;
            if let Some(cached) = guard.1.get(&dispatch.dispatch_id) {
                return cached.clone();
            }
        }
        let result = self.execute(&dispatch).await;
        let mut guard = self.processed.lock().await;
        if guard.1.len() >= 512
            && let Some(oldest) = guard.0.pop_front()
        {
            guard.1.remove(&oldest);
        }
        guard.0.push_back(dispatch.dispatch_id.clone());
        guard.1.insert(dispatch.dispatch_id.clone(), result.clone());
        result
    }

    async fn execute(&self, dispatch: &TunnelImDispatch) -> TunnelImResult {
        let trimmed = dispatch.text.trim();
        let parts: Vec<&str> = trimmed.split_whitespace().collect();
        let (parsed_action, parsed_target) = if parts.first() == Some(&"/im-action") {
            (parts.get(1).copied(), parts.get(2).copied())
        } else {
            (None, None)
        };
        let action_kind = dispatch
            .action_kind
            .as_deref()
            .filter(|s| !s.is_empty())
            .or(parsed_action)
            .unwrap_or("")
            .to_ascii_lowercase();

        if matches!(action_kind.as_str(), "approve" | "approve_always" | "deny") {
            let Some(action_target) = parsed_target.filter(|s| !s.is_empty()) else {
                return TunnelImResult {
                    dispatch_id: dispatch.dispatch_id.clone(),
                    ok: false,
                    summary: "缺少审批目标 ID，无法执行审批动作。".to_string(),
                    detail: None,
                };
            };
            let Some(ref cb) = self.callbacks else {
                return TunnelImResult {
                    dispatch_id: dispatch.dispatch_id.clone(),
                    ok: false,
                    summary: "桌面端未挂载审批回调。".to_string(),
                    detail: None,
                };
            };
            let reply = match action_kind.as_str() {
                "approve_always" => "always",
                "approve" => "once",
                _ => "reject",
            };
            let (ok, summary) = (cb.approve_permission)(
                action_target.to_string(),
                dispatch.session_id.clone(),
                reply.to_string(),
            )
            .await;
            return TunnelImResult {
                dispatch_id: dispatch.dispatch_id.clone(),
                ok,
                summary,
                detail: Some(format!("{reply}:{action_target}")),
            };
        }

        if let Some(verb) = parts.first().copied().filter(|s| *s == "/approve" || *s == "/deny")
            && let Some(ref cb) = self.callbacks
        {
            let target_id = parts.get(1).copied().unwrap_or("");
            if target_id.is_empty() {
                let short = verb.trim_start_matches('/');
                return TunnelImResult {
                    dispatch_id: dispatch.dispatch_id.clone(),
                    ok: false,
                    summary: format!("用法: /{short} <request_id>"),
                    detail: None,
                };
            }
            let reply = if verb == "/approve" { "once" } else { "reject" };
            let (ok, summary) = (cb.approve_permission)(
                target_id.to_string(),
                dispatch.session_id.clone(),
                reply.to_string(),
            )
            .await;
            return TunnelImResult {
                dispatch_id: dispatch.dispatch_id.clone(),
                ok,
                summary,
                detail: None,
            };
        }

        if trimmed == "/status"
            && let Some(ref cb) = self.callbacks
        {
            let (summary, detail) = (cb.list_status)().await;
            return TunnelImResult {
                dispatch_id: dispatch.dispatch_id.clone(),
                ok: true,
                summary,
                detail,
            };
        }

        if trimmed == "/stop"
            && let Some(ref cb) = self.callbacks
        {
            let (ok, summary) = (cb.stop_session)(dispatch.session_id.clone()).await;
            return TunnelImResult {
                dispatch_id: dispatch.dispatch_id.clone(),
                ok,
                summary,
                detail: None,
            };
        }

        if let Some(ref cb) = self.callbacks {
            let (ok, summary, detail) =
                (cb.send_prompt)(dispatch.session_id.clone(), trimmed.to_string()).await;
            return TunnelImResult {
                dispatch_id: dispatch.dispatch_id.clone(),
                ok,
                summary,
                detail,
            };
        }

        TunnelImResult {
            dispatch_id: dispatch.dispatch_id.clone(),
            ok: false,
            summary: "桌面端暂无可处理该 IM 指令的会话处理器。".to_string(),
            detail: None,
        }
    }
}

#[async_trait]
impl ImDispatchHandler for LocalTargetImBridge {
    async fn handle_dispatch(&self, dispatch: TunnelImDispatch) -> TunnelImResult {
        self.handle(dispatch).await
    }
}

async fn local_http_call(
    client: &Client,
    base: &str,
    auth: Option<&str>,
    method: reqwest::Method,
    path: &str,
    body: Option<Value>,
) -> Result<reqwest::Response, reqwest::Error> {
    let url = format!("{base}{path}");
    let mut req = client.request(method, &url);
    if let Some(a) = auth {
        req = req.header("authorization", a);
    }
    if let Some(b) = body {
        req = req.json(&b);
    }
    req.send().await
}
