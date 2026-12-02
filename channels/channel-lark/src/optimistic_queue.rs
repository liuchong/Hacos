//! Local optimistic write queue and idempotent server echo reconciler for Lark IM (Q13).

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "state")]
pub enum OptimisticSendStatus {
    Pending,
    InFlight,
    Acked {
        server_msg_id: String,
        acked_at_ms: i64,
    },
    Failed {
        error: String,
        retryable: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OptimisticMessageEntry {
    pub client_msg_id: String,
    pub chat_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to_id: Option<String>,
    pub content: String,
    pub msg_type: String,
    pub attempts: u32,
    pub seq: u64,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub status: OptimisticSendStatus,
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[derive(Debug, Default)]
struct QueueInner {
    next_seq: u64,
    entries: HashMap<String, OptimisticMessageEntry>,
    chat_order: HashMap<String, VecDeque<String>>,
    server_to_client: HashMap<String, String>,
}

#[derive(Clone, Default)]
pub struct OptimisticMessageQueue {
    inner: Arc<Mutex<QueueInner>>,
}

impl OptimisticMessageQueue {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn enqueue(
        &self,
        chat_id: impl Into<String>,
        thread_id: Option<String>,
        reply_to_id: Option<String>,
        msg_type: impl Into<String>,
        content: impl Into<String>,
        client_msg_id: Option<String>,
    ) -> OptimisticMessageEntry {
        let chat_id = chat_id.into();
        let client_id = client_msg_id
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("cmsg_{}", Uuid::new_v4().simple()));
        let now = now_ms();

        let Ok(mut inner) = self.inner.lock() else {
            return OptimisticMessageEntry {
                client_msg_id: client_id,
                chat_id,
                thread_id,
                reply_to_id,
                content: content.into(),
                msg_type: msg_type.into(),
                attempts: 0,
                seq: 0,
                created_at_ms: now,
                updated_at_ms: now,
                status: OptimisticSendStatus::Failed {
                    error: "queue lock poisoned".to_string(),
                    retryable: true,
                },
            };
        };

        if let Some(existing) = inner.entries.get(&client_id) {
            return existing.clone();
        }

        inner.next_seq += 1;
        let seq = inner.next_seq;
        let entry = OptimisticMessageEntry {
            client_msg_id: client_id.clone(),
            chat_id: chat_id.clone(),
            thread_id,
            reply_to_id,
            content: content.into(),
            msg_type: msg_type.into(),
            attempts: 0,
            seq,
            created_at_ms: now,
            updated_at_ms: now,
            status: OptimisticSendStatus::Pending,
        };
        inner.entries.insert(client_id.clone(), entry.clone());
        inner
            .chat_order
            .entry(chat_id)
            .or_default()
            .push_back(client_id);
        entry
    }

    /// Returns the next `Pending` message for `chat_id` only if no earlier message is `InFlight`,
    /// guaranteeing strict per-chat serial send order.
    pub fn take_next_pending_for_chat(&self, chat_id: &str) -> Option<OptimisticMessageEntry> {
        let mut inner = self.inner.lock().ok()?;
        let ids = inner.chat_order.get(chat_id)?.clone();
        for id in &ids {
            if let Some(entry) = inner.entries.get(id)
                && matches!(entry.status, OptimisticSendStatus::InFlight)
            {
                return None;
            }
        }
        for id in ids {
            if let Some(entry) = inner.entries.get_mut(&id)
                && matches!(entry.status, OptimisticSendStatus::Pending)
            {
                entry.status = OptimisticSendStatus::InFlight;
                entry.attempts += 1;
                entry.updated_at_ms = now_ms();
                return Some(entry.clone());
            }
        }
        None
    }

    /// Reconciles a send via server-assigned `server_msg_id`. Idempotent across HTTP & WS arrival order.
    pub fn ack_from_server(
        &self,
        client_msg_id: &str,
        server_msg_id: impl Into<String>,
    ) -> Option<OptimisticMessageEntry> {
        let server_id = server_msg_id.into();
        let mut inner = self.inner.lock().ok()?;
        let entry = inner.entries.get_mut(client_msg_id)?;
        let now = now_ms();
        match &entry.status {
            OptimisticSendStatus::Acked {
                server_msg_id: existing,
                ..
            } if existing == &server_id => return Some(entry.clone()),
            _ => {
                entry.status = OptimisticSendStatus::Acked {
                    server_msg_id: server_id.clone(),
                    acked_at_ms: now,
                };
                entry.updated_at_ms = now;
            }
        }
        let cloned = entry.clone();
        inner
            .server_to_client
            .insert(server_id, client_msg_id.to_string());
        Some(cloned)
    }

    pub fn lookup_by_server_id(&self, server_msg_id: &str) -> Option<OptimisticMessageEntry> {
        let inner = self.inner.lock().ok()?;
        let cid = inner.server_to_client.get(server_msg_id)?;
        inner.entries.get(cid).cloned()
    }

    pub fn mark_failed(
        &self,
        client_msg_id: &str,
        error: impl Into<String>,
        retryable: bool,
    ) -> Option<OptimisticMessageEntry> {
        let mut inner = self.inner.lock().ok()?;
        let entry = inner.entries.get_mut(client_msg_id)?;
        if matches!(entry.status, OptimisticSendStatus::Acked { .. }) {
            return Some(entry.clone());
        }
        entry.status = OptimisticSendStatus::Failed {
            error: error.into(),
            retryable,
        };
        entry.updated_at_ms = now_ms();
        Some(entry.clone())
    }

    pub fn retry(&self, client_msg_id: &str) -> Option<OptimisticMessageEntry> {
        let mut inner = self.inner.lock().ok()?;
        let entry = inner.entries.get_mut(client_msg_id)?;
        if matches!(
            entry.status,
            OptimisticSendStatus::Failed {
                retryable: true,
                ..
            }
        ) {
            entry.status = OptimisticSendStatus::Pending;
            entry.updated_at_ms = now_ms();
            Some(entry.clone())
        } else {
            None
        }
    }

    pub fn get(&self, client_msg_id: &str) -> Option<OptimisticMessageEntry> {
        self.inner.lock().ok()?.entries.get(client_msg_id).cloned()
    }

    pub fn list_for_chat(&self, chat_id: &str) -> Vec<OptimisticMessageEntry> {
        let Ok(inner) = self.inner.lock() else {
            return Vec::new();
        };
        let Some(ids) = inner.chat_order.get(chat_id) else {
            return Vec::new();
        };
        ids.iter()
            .filter_map(|id| inner.entries.get(id).cloned())
            .collect()
    }
}
