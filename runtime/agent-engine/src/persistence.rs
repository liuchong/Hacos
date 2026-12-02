use std::{
    collections::{BTreeMap, HashSet},
    io,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

use agent_protocol::{
    ChatScope, ItemKind, SessionId, ToolResult, TurnEvent, TurnEventRecord, TurnId, WorkspacePolicy,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use uuid::Uuid;

use crate::EngineError;

const MAX_EVENT: usize = 8 * 1024 * 1024;
const MAX_ROLLOUT: u64 = 128 * 1024 * 1024;

pub struct RolloutStore(PathBuf);

pub struct CheckpointStore(PathBuf);

#[derive(Default, Serialize, Deserialize)]
pub(crate) struct SessionState {
    pub seq: u64,
    pub turns: Vec<TurnId>,
    pub history: Vec<ItemKind>,
    pub last_activity: u64,
    pub running: Option<TurnId>,
}

impl SessionState {
    pub fn record(&mut self, event: &TurnEventRecord) -> Result<(), EngineError> {
        if event.seq != self.seq + 1 {
            return Err(EngineError::DamagedRollout);
        }
        self.seq = event.seq;
        self.last_activity = event.at_unix_ms;
        match &event.event {
            TurnEvent::Started { .. } => {
                if self.running.is_some() || self.turns.contains(&event.turn_id) {
                    return Err(EngineError::DamagedRollout);
                }
                self.turns.push(event.turn_id);
                self.running = Some(event.turn_id);
            }
            TurnEvent::ItemAdded { item } => self.history.push(item.clone()),
            TurnEvent::ContextCompacted {
                removed_items,
                summary,
            } => {
                if *removed_items > self.history.len() {
                    return Err(EngineError::DamagedRollout);
                }
                self.history.drain(..*removed_items);
                self.history
                    .insert(0, ItemKind::ContextSummary(summary.clone()));
            }
            TurnEvent::Completed | TurnEvent::Cancelled { .. } | TurnEvent::Failed { .. }
                if self.running == Some(event.turn_id) =>
            {
                self.running = None;
            }
            TurnEvent::Completed | TurnEvent::Cancelled { .. } | TurnEvent::Failed { .. } => {
                return Err(EngineError::DamagedRollout);
            }
            _ => {}
        }
        Ok(())
    }
}

fn file_for(root: &Path, session: &SessionId, suffix: &str) -> PathBuf {
    root.join(format!(
        "{}.{suffix}",
        hex::encode(Sha256::digest(session.0.as_bytes()))
    ))
}

fn open_new() -> tokio::fs::OpenOptions {
    let mut options = tokio::fs::OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    options.mode(0o600);
    options
}

fn io_error(_: io::Error) -> EngineError {
    EngineError::Storage
}

pub(crate) fn now_ms() -> u64 {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
}

impl RolloutStore {
    pub fn new(root: PathBuf) -> Self {
        Self(root)
    }

    pub(crate) async fn bind(
        &self,
        session: &SessionId,
        profile: &str,
        workspace: &WorkspacePolicy,
        chat: &ChatScope,
    ) -> Result<(), EngineError> {
        tokio::fs::create_dir_all(&self.0).await.map_err(io_error)?;
        let path = file_for(&self.0, session, "binding");
        let expected = serde_json::to_vec(&(
            &workspace.root,
            workspace.sandbox,
            &workspace.network_hosts,
            profile,
            chat,
        ))
        .map_err(|_| EngineError::Storage)?;
        match open_new().open(&path).await {
            Ok(mut file) => {
                if let Err(error) = async {
                    file.write_all(&expected).await?;
                    file.sync_all().await
                }
                .await
                {
                    drop(file);
                    let _ = tokio::fs::remove_file(path).await;
                    return Err(io_error(error));
                }
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                if tokio::fs::read(path).await.map_err(io_error)? != expected {
                    return Err(EngineError::InvalidSession);
                }
            }
            Err(error) => return Err(io_error(error)),
        }
        Ok(())
    }

    pub async fn replay(
        &self,
        session: &SessionId,
        after: u64,
    ) -> Result<Vec<TurnEventRecord>, EngineError> {
        self.read(session, false).await.map(|events| {
            events
                .into_iter()
                .filter(|event| event.seq > after)
                .collect()
        })
    }

    pub(crate) async fn recover(
        &self,
        session: &SessionId,
    ) -> Result<Vec<TurnEventRecord>, EngineError> {
        self.read(session, true).await
    }

    async fn read(
        &self,
        session: &SessionId,
        repair_tail: bool,
    ) -> Result<Vec<TurnEventRecord>, EngineError> {
        let path = file_for(&self.0, session, "rollout");
        let file = match tokio::fs::OpenOptions::new()
            .read(true)
            .write(repair_tail)
            .open(path)
            .await
        {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(io_error(error)),
        };
        let mut file = file.take(MAX_ROLLOUT + 1);
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).await.map_err(io_error)?;
        if bytes.len() as u64 > MAX_ROLLOUT {
            return Err(EngineError::Storage);
        }
        let end = bytes
            .iter()
            .rposition(|byte| *byte == b'\n')
            .map_or(0, |i| i + 1);
        if repair_tail && end != bytes.len() {
            file.into_inner()
                .set_len(end as u64)
                .await
                .map_err(io_error)?;
        }
        let mut events = Vec::new();
        for line in bytes[..end].split_inclusive(|byte| *byte == b'\n') {
            if line.len() > MAX_EVENT {
                return Err(EngineError::DamagedRollout);
            }
            let event: TurnEventRecord =
                serde_json::from_slice(line).map_err(|_| EngineError::DamagedRollout)?;
            if event.session_id != *session || event.seq != events.len() as u64 + 1 {
                return Err(EngineError::DamagedRollout);
            }
            events.push(event);
        }
        Ok(events)
    }

    pub(crate) async fn append(&self, record: &TurnEventRecord) -> Result<(), EngineError> {
        let path = file_for(&self.0, &record.session_id, "rollout");
        let mut bytes = serde_json::to_vec(record).map_err(|_| EngineError::Storage)?;
        bytes.push(b'\n');
        if bytes.len() > MAX_EVENT {
            return Err(EngineError::Storage);
        }
        let mut options = tokio::fs::OpenOptions::new();
        options.create(true).append(true);
        #[cfg(unix)]
        options.mode(0o600);
        let mut file = options.open(path).await.map_err(io_error)?;
        let initial = file.metadata().await.map_err(io_error)?.len();
        if initial.saturating_add(bytes.len() as u64) > MAX_ROLLOUT {
            return Err(EngineError::Storage);
        }
        if let Err(error) = async {
            file.write_all(&bytes).await?;
            file.sync_data().await
        }
        .await
        {
            let _ = file.set_len(initial).await;
            return Err(io_error(error));
        }
        Ok(())
    }
}

impl CheckpointStore {
    pub fn new(root: PathBuf) -> Self {
        Self(root)
    }

    pub(crate) async fn load(&self, session: &SessionId) -> Option<SessionState> {
        let path = file_for(&self.0, session, "checkpoint");
        let file = tokio::fs::File::open(path).await.ok()?;
        let mut data = Vec::new();
        file.take(MAX_ROLLOUT).read_to_end(&mut data).await.ok()?;
        serde_json::from_slice(&data).ok()
    }

    pub(crate) async fn save(
        &self,
        session: &SessionId,
        state: &SessionState,
    ) -> Result<(), EngineError> {
        tokio::fs::create_dir_all(&self.0).await.map_err(io_error)?;
        let path = file_for(&self.0, session, "checkpoint");
        let staging = self.0.join(Uuid::new_v4().simple().to_string());
        let bytes = serde_json::to_vec(state).map_err(|_| EngineError::Storage)?;
        let mut file = open_new().open(&staging).await.map_err(io_error)?;
        let result = async {
            file.write_all(&bytes).await?;
            file.sync_all().await?;
            tokio::fs::rename(&staging, path).await
        }
        .await;
        if result.is_err() {
            let _ = tokio::fs::remove_file(staging).await;
        }
        result.map_err(io_error)
    }
}

pub struct SessionRepair;

impl SessionRepair {
    /// Closes durable requests interrupted before their tool result was recorded.
    pub fn missing_results(history: &[ItemKind]) -> Vec<ToolResult> {
        let mut seen = HashSet::new();
        let mut pending = BTreeMap::new();
        for (index, item) in history.iter().enumerate() {
            match item {
                ItemKind::ToolCall(call) if seen.insert(call.call_id.clone()) => {
                    pending.insert(&call.call_id, index);
                }
                ItemKind::ToolResult(result) => {
                    pending.remove(&result.call_id);
                }
                _ => {}
            }
        }
        let mut calls: Vec<_> = pending.into_iter().map(|(id, index)| (index, id)).collect();
        calls.sort_by_key(|(index, _)| *index);
        calls
            .into_iter()
            .map(|(_, id)| ToolResult {
                call_id: id.clone(),
                output: json!({"error": "execution interrupted before a result was recorded"}),
                failed: true,
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_protocol::ToolCall;

    #[test]
    fn repair_closes_only_the_unfinished_tool_call() {
        let call = |id: &str| {
            ItemKind::ToolCall(ToolCall {
                call_id: id.into(),
                name: "read".into(),
                arguments: json!({}),
            })
        };
        let history = [
            call("finished"),
            call("interrupted"),
            ItemKind::ToolResult(ToolResult {
                call_id: "finished".into(),
                output: json!({}),
                failed: false,
            }),
        ];
        let repair = SessionRepair::missing_results(&history);
        assert_eq!(repair.len(), 1);
        assert_eq!(repair[0].call_id, "interrupted");
        assert!(repair[0].failed);
    }
}
