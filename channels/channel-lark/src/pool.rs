use crate::client::{LarkApiClient, LarkError};
use crate::pbbp2::{
    ChunkAssembler, PBBP2_METHOD_CONTROL, PBBP2_METHOD_DATA, Pbbp2Frame, Pbbp2Header,
    decode_pbbp2_frame, encode_pbbp2_frame,
};
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{RwLock, oneshot};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;
use url::Url;
use domain_proto::im::{
    ImChannel, ImIdentityKind, ImMentionKind, ImMentionTarget, NormalizedEvent,
    detect_standalone_big_emojis,
};

#[async_trait]
pub trait LarkEchoRecorder: Send + Sync {
    async fn record_echo(&self, channel: ImChannel, connection_id: &str, message_id: &str);
}

#[async_trait]
pub trait LarkEventSink: Send + Sync {
    async fn on_event(&self, event: NormalizedEvent);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LarkConnectionStatus {
    Connected,
    Degraded,
    Offline,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LarkConnectionConfig {
    pub connection_id: String,
    pub principal_id: String,
    pub identity_kind: ImIdentityKind,
    pub app_id: String,
    pub app_secret: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub direct_ws_url: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LarkConnectionSnapshot {
    pub connection_id: String,
    pub principal_id: String,
    pub identity_kind: ImIdentityKind,
    pub status: LarkConnectionStatus,
    pub cursor: i64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct LarkWsHeader {
    pub event_id: Option<String>,
    pub event_type: Option<String>,
    pub create_time: Option<String>,
    pub app_id: Option<String>,
    pub tenant_key: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct LarkWsEventEnvelope {
    pub schema: Option<String>,
    pub header: Option<LarkWsHeader>,
    pub event: Option<Value>,
}

pub fn normalize_lark_ws_event(
    cfg: &LarkConnectionConfig,
    envelope: &LarkWsEventEnvelope,
) -> Option<NormalizedEvent> {
    let header = envelope.header.as_ref()?;
    let event = envelope.event.as_ref()?;
    let event_type = header.event_type.as_deref().unwrap_or("");
    let event_id = header.event_id.clone().unwrap_or_default();
    let msg = event.get("message").unwrap_or(event);
    let message_id = msg
        .get("message_id")
        .and_then(Value::as_str)
        .unwrap_or(&event_id)
        .to_string();
    let conversation_id = msg
        .get("chat_id")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let chat_type = msg
        .get("chat_type")
        .and_then(Value::as_str)
        .unwrap_or("group")
        .to_string();
    let sender_id = event
        .pointer("/sender/sender_id/open_id")
        .or_else(|| event.pointer("/sender/sender_id/user_id"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let sender_type = event
        .pointer("/sender/sender_type")
        .and_then(Value::as_str)
        .unwrap_or("user");
    let content_raw = msg
        .get("content")
        .and_then(Value::as_str)
        .unwrap_or("{}");
    let text = serde_json::from_str::<Value>(content_raw)
        .ok()
        .and_then(|v| v.get("text").and_then(Value::as_str).map(ToString::to_string))
        .unwrap_or_else(|| content_raw.to_string());

    let mut mentions = Vec::new();
    let mut direct_mention_self = false;
    let mut mention_all = false;
    if let Some(raw_mentions) = msg.get("mentions").and_then(Value::as_array) {
        for m in raw_mentions {
            let key = m.get("key").and_then(Value::as_str).unwrap_or_default();
            let uid = m
                .pointer("/id/open_id")
                .or_else(|| m.get("id"))
                .and_then(Value::as_str)
                .map(ToString::to_string);
            let name = m
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or(key)
                .to_string();
            let is_all = key == "@_all" || uid.as_deref() == Some("all");
            if is_all {
                mention_all = true;
            }
            if uid.as_deref() == Some(cfg.principal_id.as_str()) {
                direct_mention_self = true;
            }
            mentions.push(ImMentionTarget {
                kind: if is_all {
                    ImMentionKind::All
                } else {
                    ImMentionKind::User
                },
                user_id: uid,
                display_name: name,
            });
        }
    }
    if text.contains(&format!("user_id=\"{}\"", cfg.principal_id)) {
        direct_mention_self = true;
    }
    if text.contains("user_id=\"all\"") {
        mention_all = true;
    }

    let created_at_ms = msg
        .get("create_time")
        .and_then(Value::as_str)
        .or(header.create_time.as_deref())
        .and_then(|s| s.parse::<i64>().ok())
        .unwrap_or_else(now_ms);

    let event_kind = if event_type.contains("reaction") {
        "reaction"
    } else if event_type.contains("recalled") {
        "recall"
    } else {
        "message"
    }
    .to_string();

    let big_emoji = detect_standalone_big_emojis(&text);

    Some(NormalizedEvent {
        event_id,
        channel: ImChannel::Lark,
        connection_id: cfg.connection_id.clone(),
        principal_id: cfg.principal_id.clone(),
        conversation_id,
        chat_type,
        message_id,
        root_message_id: msg
            .get("root_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string),
        parent_message_id: msg
            .get("parent_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string),
        thread_id: msg
            .get("thread_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string),
        sender_id,
        sender_name: String::new(),
        event_kind,
        text,
        mentions,
        direct_mention_self,
        mention_all,
        replied_to_self: false,
        thread_root_by_self: false,
        thread_mentioned_self: false,
        thread_participated_by_self: false,
        trigger_kind: if sender_type == "app" || sender_type == "bot" {
            "bot".to_string()
        } else {
            "human".to_string()
        },
        created_at_ms,
        big_emoji,
        raw_json: json!({
            "schema": envelope.schema,
            "header": envelope.header,
            "event": envelope.event,
        }),
    })
}

struct ConnectionHandle {
    snapshot: LarkConnectionSnapshot,
    shutdown_tx: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
}

pub struct LarkConnectionPool {
    api: Arc<LarkApiClient>,
    sink: Arc<dyn LarkEventSink>,
    handles: Arc<RwLock<HashMap<String, ConnectionHandle>>>,
}

impl LarkConnectionPool {
    pub fn new(api: Arc<LarkApiClient>, sink: Arc<dyn LarkEventSink>) -> Self {
        Self {
            api,
            sink,
            handles: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub async fn start_connection(&self, cfg: LarkConnectionConfig) -> Result<(), LarkError> {
        self.stop_connection(&cfg.connection_id).await;
        let ws_info = if let Some(url) = &cfg.direct_ws_url {
            crate::client::WsEndpointInfo {
                url: url.clone(),
                ping_interval_secs: 30,
                reconnect_interval_secs: 3,
            }
        } else {
            self.api
                .fetch_ws_endpoint(&cfg.app_id, &cfg.app_secret)
                .await?
        };
        let service_id = Url::parse(&ws_info.url)
            .ok()
            .and_then(|u| {
                u.query_pairs()
                    .find(|(k, _)| k == "service_id")
                    .and_then(|(_, v)| v.parse::<i32>().ok())
            })
            .unwrap_or(0);

        let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
        let handles_ref = Arc::clone(&self.handles);
        let sink = Arc::clone(&self.sink);
        let conn_id = cfg.connection_id.clone();

        {
            let mut guard = self.handles.write().await;
            guard.insert(
                conn_id.clone(),
                ConnectionHandle {
                    snapshot: LarkConnectionSnapshot {
                        connection_id: cfg.connection_id.clone(),
                        principal_id: cfg.principal_id.clone(),
                        identity_kind: cfg.identity_kind,
                        status: LarkConnectionStatus::Degraded,
                        cursor: 0,
                    },
                    shutdown_tx: Some(shutdown_tx),
                    task: None,
                },
            );
        }

        let cfg_clone = cfg.clone();
        let ws_url = ws_info.url.clone();
        let ping_secs = ws_info.ping_interval_secs;
        let task = tokio::spawn(async move {
            let Ok((ws_stream, _)) = tokio_tungstenite::connect_async(&ws_url).await else {
                return;
            };
            {
                let mut guard = handles_ref.write().await;
                if let Some(h) = guard.get_mut(&cfg_clone.connection_id) {
                    h.snapshot.status = LarkConnectionStatus::Connected;
                }
            }
            let (mut write, mut read) = ws_stream.split();
            let mut assembler = ChunkAssembler::new(Duration::from_secs(15));
            let mut seq_counter = 1u64;
            let mut ping_interval = tokio::time::interval(Duration::from_secs(ping_secs));

            loop {
                tokio::select! {
                    _ = &mut shutdown_rx => {
                        let _ = write.close().await;
                        break;
                    }
                    _ = ping_interval.tick() => {
                        let ping = Pbbp2Frame {
                            seq_id: seq_counter,
                            log_id: 0,
                            service: service_id,
                            method: PBBP2_METHOD_CONTROL,
                            headers: vec![Pbbp2Header {
                                key: "type".to_string(),
                                value: "ping".to_string(),
                            }],
                            payload_encoding: None,
                            payload_type: None,
                            payload: None,
                            log_id_new: None,
                        };
                        seq_counter = seq_counter.wrapping_add(1);
                        let _ = write.send(Message::Binary(Bytes::from(encode_pbbp2_frame(&ping)))).await;
                    }
                    maybe_msg = read.next() => {
                        let Some(Ok(msg)) = maybe_msg else {
                            break;
                        };
                        let Message::Binary(data) = msg else {
                            continue;
                        };
                        let Ok(frame) = decode_pbbp2_frame(&data) else {
                            continue;
                        };
                        if frame.method != PBBP2_METHOD_DATA {
                            continue;
                        }
                        let msg_type = header_val(&frame.headers, "type").unwrap_or("");
                        if msg_type != "event" && msg_type != "card" {
                            send_ack(&mut write, &frame, 200).await;
                            continue;
                        }
                        let message_id = header_val(&frame.headers, "message_id").unwrap_or("");
                        let total = header_val(&frame.headers, "sum")
                            .and_then(|v| v.parse::<usize>().ok())
                            .unwrap_or(1);
                        let seq = header_val(&frame.headers, "seq")
                            .and_then(|v| v.parse::<usize>().ok())
                            .unwrap_or(0);
                        let raw_payload = frame.payload.clone().unwrap_or_default();
                        let Some(full_payload) = assembler.push(message_id, total, seq, raw_payload) else {
                            continue;
                        };
                        if let Ok(envelope) = serde_json::from_slice::<LarkWsEventEnvelope>(&full_payload)
                            && let Some(normalized) = normalize_lark_ws_event(&cfg_clone, &envelope) {
                                let event_ts = normalized.created_at_ms;
                                {
                                    let mut guard = handles_ref.write().await;
                                    if let Some(h) = guard.get_mut(&cfg_clone.connection_id) {
                                        if event_ts > h.snapshot.cursor {
                                            h.snapshot.cursor = event_ts;
                                        } else {
                                            h.snapshot.cursor += 1;
                                        }
                                    }
                                }
                                sink.on_event(normalized).await;
                            }
                        send_ack(&mut write, &frame, 200).await;
                    }
                }
            }
            let mut guard = handles_ref.write().await;
            if let Some(h) = guard.get_mut(&cfg_clone.connection_id) {
                h.snapshot.status = LarkConnectionStatus::Offline;
            }
        });

        let mut guard = self.handles.write().await;
        if let Some(h) = guard.get_mut(&cfg.connection_id) {
            h.task = Some(task);
        }
        Ok(())
    }

    pub async fn stop_connection(&self, connection_id: &str) {
        let removed = self.handles.write().await.remove(connection_id);
        if let Some(mut handle) = removed {
            if let Some(tx) = handle.shutdown_tx.take() {
                let _ = tx.send(());
            }
            if let Some(task) = handle.task.take() {
                let _ = task.await;
            }
        }
    }

    pub async fn snapshots(&self) -> Vec<LarkConnectionSnapshot> {
        self.handles
            .read()
            .await
            .values()
            .map(|h| h.snapshot.clone())
            .collect()
    }

    pub async fn snapshot(&self, connection_id: &str) -> Option<LarkConnectionSnapshot> {
        self.handles
            .read()
            .await
            .get(connection_id)
            .map(|h| h.snapshot.clone())
    }
}

fn header_val<'a>(headers: &'a [Pbbp2Header], key: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|h| h.key == key)
        .map(|h| h.value.as_str())
}

async fn send_ack<S>(write: &mut S, incoming: &Pbbp2Frame, status_code: i32)
where
    S: futures_util::Sink<Message> + Unpin,
{
    let mut headers: Vec<Pbbp2Header> = incoming
        .headers
        .iter()
        .filter(|h| h.key != "biz_rt")
        .cloned()
        .collect();
    headers.push(Pbbp2Header {
        key: "biz_rt".to_string(),
        value: "1".to_string(),
    });
    let payload = json!({ "code": status_code }).to_string().into_bytes();
    let ack = Pbbp2Frame {
        seq_id: incoming.seq_id,
        log_id: incoming.log_id,
        service: incoming.service,
        method: incoming.method,
        headers,
        payload_encoding: incoming.payload_encoding.clone(),
        payload_type: incoming.payload_type.clone(),
        payload: Some(payload),
        log_id_new: incoming.log_id_new.clone(),
    };
    let _ = write
        .send(Message::Binary(Bytes::from(encode_pbbp2_frame(&ack))))
        .await;
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}
