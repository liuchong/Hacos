use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Map, Value, json};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

const INLINE_TASKS_SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS im_inline_tasks (
  overlay_id TEXT PRIMARY KEY,
  channel TEXT NOT NULL,
  conversation_id TEXT NOT NULL,
  anchor_message_id TEXT NOT NULL,
  session_id TEXT NOT NULL UNIQUE,
  project_directory TEXT NOT NULL,
  title TEXT NOT NULL,
  status TEXT NOT NULL,
  summary TEXT NOT NULL DEFAULT '',
  source_message_ids_json TEXT NOT NULL DEFAULT '[]',
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_inline_conv ON im_inline_tasks(channel, conversation_id, created_at);
CREATE INDEX IF NOT EXISTS idx_inline_session ON im_inline_tasks(session_id);
CREATE TABLE IF NOT EXISTS im_conversation_prefs (
  channel TEXT NOT NULL,
  conversation_id TEXT NOT NULL,
  muted INTEGER NOT NULL DEFAULT 0,
  synced_to_remote INTEGER NOT NULL DEFAULT 0,
  updated_at INTEGER NOT NULL,
  PRIMARY KEY (channel, conversation_id)
);
CREATE TABLE IF NOT EXISTS im_conversation_pin_prefs (
  channel TEXT NOT NULL,
  conversation_id TEXT NOT NULL,
  pinned INTEGER NOT NULL DEFAULT 0,
  synced_to_remote INTEGER NOT NULL DEFAULT 0,
  updated_at INTEGER NOT NULL,
  PRIMARY KEY (channel, conversation_id)
);
"#;

#[derive(Default)]
pub struct InlineTaskStoreService {
    conns: Mutex<HashMap<PathBuf, Arc<Mutex<Connection>>>>,
}

impl InlineTaskStoreService {
    pub fn new() -> Self {
        Self::default()
    }

    fn conn_for(&self, db_path: &str) -> Result<Arc<Mutex<Connection>>, String> {
        let key = PathBuf::from(db_path);
        let mut guard = self
            .conns
            .lock()
            .map_err(|_| "inline task store map mutex poisoned".to_string())?;
        if let Some(existing) = guard.get(&key) {
            return Ok(Arc::clone(existing));
        }

        if db_path != ":memory:"
            && let Some(parent) = key.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("failed to create inline db dir: {e}"))?;
        }

        let conn = if db_path == ":memory:" {
            Connection::open_in_memory()
        } else {
            Connection::open(&key)
        }
        .map_err(|e| format!("failed to open inline task sqlite: {e}"))?;

        conn.pragma_update(None, "journal_mode", "WAL")
            .map_err(|e| format!("failed to enable WAL: {e}"))?;
        conn.pragma_update(None, "busy_timeout", 5000)
            .map_err(|e| format!("failed to set busy_timeout: {e}"))?;
        conn.execute_batch(INLINE_TASKS_SCHEMA_SQL)
            .map_err(|e| format!("failed to init inline task schema: {e}"))?;

        let arc = Arc::new(Mutex::new(conn));
        guard.insert(key, Arc::clone(&arc));
        Ok(arc)
    }

    pub fn close_db(&self, db_path: &str) -> Result<(), String> {
        let key = PathBuf::from(db_path);
        let mut guard = self
            .conns
            .lock()
            .map_err(|_| "inline task store map mutex poisoned".to_string())?;
        guard.remove(&key);
        Ok(())
    }

    pub fn close_all(&self) {
        if let Ok(mut guard) = self.conns.lock() {
            guard.clear();
        }
    }

    pub fn handle_request(&self, payload: Value) -> Result<Value, String> {
        let action = payload
            .get("action")
            .and_then(Value::as_str)
            .ok_or_else(|| "missing inline task action".to_string())?;
        let db_path = payload
            .get("dbPath")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| "missing inline task dbPath".to_string())?;

        if action == "close" {
            self.close_db(db_path)?;
            return Ok(json!({ "closed": true }));
        }

        let conn_arc = self.conn_for(db_path)?;
        let conn = conn_arc
            .lock()
            .map_err(|_| "inline task sqlite mutex poisoned".to_string())?;

        match action {
            "create" => {
                let input = payload
                    .get("input")
                    .ok_or_else(|| "missing input for create".to_string())?;
                let overlay_id = req_str(input, "overlayId")?;
                let channel = req_str(input, "channel")?;
                let conversation_id = req_str(input, "conversationId")?;
                let anchor_message_id = req_str(input, "anchorMessageId")?;
                let session_id = req_str(input, "sessionId")?;
                let project_directory = req_str(input, "projectDirectory")?;
                let title = req_str(input, "title")?;
                let status = req_str(input, "status")?;
                let summary = input
                    .get("summary")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let source_ids: Vec<String> = input
                    .get("sourceMessageIds")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(Value::as_str)
                            .map(ToString::to_string)
                            .collect()
                    })
                    .unwrap_or_default();
                let created_at = input
                    .get("createdAt")
                    .and_then(Value::as_i64)
                    .unwrap_or_else(now_ms);
                let updated_at = input
                    .get("updatedAt")
                    .and_then(Value::as_i64)
                    .unwrap_or(created_at);
                let source_ids_json =
                    serde_json::to_string(&source_ids).map_err(|e| e.to_string())?;

                conn.execute(
                    "INSERT INTO im_inline_tasks(
                        overlay_id, channel, conversation_id, anchor_message_id, session_id,
                        project_directory, title, status, summary, source_message_ids_json,
                        created_at, updated_at
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
                    ON CONFLICT(overlay_id) DO UPDATE SET
                        status=excluded.status,
                        summary=excluded.summary,
                        title=excluded.title,
                        updated_at=excluded.updated_at",
                    params![
                        overlay_id,
                        channel,
                        conversation_id,
                        anchor_message_id,
                        session_id,
                        project_directory,
                        title,
                        status,
                        summary,
                        source_ids_json,
                        created_at,
                        updated_at,
                    ],
                )
                .map_err(|e| format!("failed to insert inline task: {e}"))?;

                Ok(build_overlay_json(
                    overlay_id,
                    channel,
                    conversation_id,
                    anchor_message_id,
                    session_id,
                    project_directory,
                    title,
                    status,
                    &summary,
                    &source_ids,
                    created_at,
                    updated_at,
                ))
            }
            "list" => {
                let channel = payload.get("channel").and_then(Value::as_str);
                let conversation_id = payload.get("conversationId").and_then(Value::as_str);
                let mut rows = Vec::new();
                match (channel, conversation_id) {
                    (Some(ch), Some(cid)) => {
                        let mut stmt = conn
                            .prepare(
                                "SELECT overlay_id, channel, conversation_id, anchor_message_id,
                                        session_id, project_directory, title, status, summary,
                                        source_message_ids_json, created_at, updated_at
                                 FROM im_inline_tasks
                                 WHERE channel = ?1 AND conversation_id = ?2
                                 ORDER BY created_at ASC",
                            )
                            .map_err(|e| e.to_string())?;
                        let mut q = stmt.query(params![ch, cid]).map_err(|e| e.to_string())?;
                        while let Some(row) = q.next().map_err(|e| e.to_string())? {
                            rows.push(row_to_overlay_json(row).map_err(|e| e.to_string())?);
                        }
                    }
                    (Some(ch), None) => {
                        let mut stmt = conn
                            .prepare(
                                "SELECT overlay_id, channel, conversation_id, anchor_message_id,
                                        session_id, project_directory, title, status, summary,
                                        source_message_ids_json, created_at, updated_at
                                 FROM im_inline_tasks
                                 WHERE channel = ?1
                                 ORDER BY created_at ASC",
                            )
                            .map_err(|e| e.to_string())?;
                        let mut q = stmt.query(params![ch]).map_err(|e| e.to_string())?;
                        while let Some(row) = q.next().map_err(|e| e.to_string())? {
                            rows.push(row_to_overlay_json(row).map_err(|e| e.to_string())?);
                        }
                    }
                    _ => {
                        let mut stmt = conn
                            .prepare(
                                "SELECT overlay_id, channel, conversation_id, anchor_message_id,
                                        session_id, project_directory, title, status, summary,
                                        source_message_ids_json, created_at, updated_at
                                 FROM im_inline_tasks
                                 ORDER BY created_at ASC",
                            )
                            .map_err(|e| e.to_string())?;
                        let mut q = stmt.query([]).map_err(|e| e.to_string())?;
                        while let Some(row) = q.next().map_err(|e| e.to_string())? {
                            rows.push(row_to_overlay_json(row).map_err(|e| e.to_string())?);
                        }
                    }
                }
                Ok(Value::Array(rows))
            }
            "get" => {
                let overlay_id = req_str(&payload, "overlayId")?;
                let res = conn
                    .query_row(
                        "SELECT overlay_id, channel, conversation_id, anchor_message_id,
                                session_id, project_directory, title, status, summary,
                                source_message_ids_json, created_at, updated_at
                         FROM im_inline_tasks WHERE overlay_id = ?1",
                        params![overlay_id],
                        row_to_overlay_json,
                    )
                    .optional()
                    .map_err(|e| e.to_string())?;
                Ok(res.unwrap_or(Value::Null))
            }
            "resolveBySessionId" => {
                let session_id = req_str(&payload, "sessionId")?;
                let res = conn
                    .query_row(
                        "SELECT overlay_id, channel, conversation_id, anchor_message_id,
                                session_id, project_directory, title, status, summary,
                                source_message_ids_json, created_at, updated_at
                         FROM im_inline_tasks WHERE session_id = ?1",
                        params![session_id],
                        row_to_overlay_json,
                    )
                    .optional()
                    .map_err(|e| e.to_string())?;
                Ok(res.unwrap_or(Value::Null))
            }
            "updateStatus" => {
                let overlay_id = req_str(&payload, "overlayId")?;
                let existing = conn
                    .query_row(
                        "SELECT overlay_id, channel, conversation_id, anchor_message_id,
                                session_id, project_directory, title, status, summary,
                                source_message_ids_json, created_at, updated_at
                         FROM im_inline_tasks WHERE overlay_id = ?1",
                        params![overlay_id],
                        row_to_raw_overlay,
                    )
                    .optional()
                    .map_err(|e| e.to_string())?;
                let Some(mut row) = existing else {
                    return Ok(Value::Null);
                };
                let patch = payload.get("patch").unwrap_or(&Value::Null);
                let next_status = req_str(patch, "status")?;
                let next_summary = patch
                    .get("summary")
                    .and_then(Value::as_str)
                    .unwrap_or(&row.summary)
                    .to_string();
                let next_title = patch
                    .get("title")
                    .and_then(Value::as_str)
                    .unwrap_or(&row.title)
                    .to_string();
                let next_updated_at = now_ms();
                conn.execute(
                    "UPDATE im_inline_tasks SET status = ?1, summary = ?2, title = ?3, updated_at = ?4 WHERE overlay_id = ?5",
                    params![next_status, next_summary, next_title, next_updated_at, overlay_id],
                )
                .map_err(|e| e.to_string())?;
                row.status = next_status.to_string();
                row.summary = next_summary;
                row.title = next_title;
                row.updated_at = next_updated_at;
                Ok(row.into_json())
            }
            "rebindSession" => {
                let overlay_id = req_str(&payload, "overlayId")?;
                let existing = conn
                    .query_row(
                        "SELECT overlay_id, channel, conversation_id, anchor_message_id,
                                session_id, project_directory, title, status, summary,
                                source_message_ids_json, created_at, updated_at
                         FROM im_inline_tasks WHERE overlay_id = ?1",
                        params![overlay_id],
                        row_to_raw_overlay,
                    )
                    .optional()
                    .map_err(|e| e.to_string())?;
                let Some(mut row) = existing else {
                    return Ok(Value::Null);
                };
                let next = payload.get("next").unwrap_or(&Value::Null);
                let next_session_id = req_str(next, "sessionId")?.to_string();
                let next_dir = req_str(next, "projectDirectory")?.to_string();
                let next_status = next
                    .get("status")
                    .and_then(Value::as_str)
                    .unwrap_or(&row.status)
                    .to_string();
                let next_summary = next
                    .get("summary")
                    .and_then(Value::as_str)
                    .unwrap_or(&row.summary)
                    .to_string();
                let next_updated_at = now_ms();
                conn.execute(
                    "UPDATE im_inline_tasks SET session_id = ?1, project_directory = ?2, status = ?3, summary = ?4, updated_at = ?5 WHERE overlay_id = ?6",
                    params![next_session_id, next_dir, next_status, next_summary, next_updated_at, overlay_id],
                )
                .map_err(|e| e.to_string())?;
                row.session_id = next_session_id;
                row.project_directory = next_dir;
                row.status = next_status;
                row.summary = next_summary;
                row.updated_at = next_updated_at;
                Ok(row.into_json())
            }
            "remove" => {
                let overlay_id = req_str(&payload, "overlayId")?;
                let existing = conn
                    .query_row(
                        "SELECT overlay_id, channel, conversation_id, anchor_message_id,
                                session_id, project_directory, title, status, summary,
                                source_message_ids_json, created_at, updated_at
                         FROM im_inline_tasks WHERE overlay_id = ?1",
                        params![overlay_id],
                        row_to_overlay_json,
                    )
                    .optional()
                    .map_err(|e| e.to_string())?;
                let Some(obj) = existing else {
                    return Ok(Value::Null);
                };
                conn.execute(
                    "DELETE FROM im_inline_tasks WHERE overlay_id = ?1",
                    params![overlay_id],
                )
                .map_err(|e| e.to_string())?;
                Ok(obj)
            }
            "listConversationMutePrefs" => {
                let mut stmt = conn
                    .prepare("SELECT channel, conversation_id, muted, synced_to_remote FROM im_conversation_prefs")
                    .map_err(|e| e.to_string())?;
                let mut q = stmt.query([]).map_err(|e| e.to_string())?;
                let mut map = Map::new();
                while let Some(row) = q.next().map_err(|e| e.to_string())? {
                    let ch: String = row.get(0).map_err(|e| e.to_string())?;
                    let cid: String = row.get(1).map_err(|e| e.to_string())?;
                    let muted: i64 = row.get(2).map_err(|e| e.to_string())?;
                    let synced: i64 = row.get(3).map_err(|e| e.to_string())?;
                    map.insert(
                        format!("{ch}:{cid}"),
                        json!({ "muted": muted == 1, "syncedToRemote": synced == 1 }),
                    );
                }
                Ok(Value::Object(map))
            }
            "setConversationMutedPref" => {
                let channel = req_str(&payload, "channel")?;
                let conversation_id = req_str(&payload, "conversationId")?;
                let muted = payload
                    .get("muted")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let synced = payload
                    .get("syncedToRemote")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                conn.execute(
                    "INSERT INTO im_conversation_prefs(channel, conversation_id, muted, synced_to_remote, updated_at)
                     VALUES (?1, ?2, ?3, ?4, ?5)
                     ON CONFLICT(channel, conversation_id) DO UPDATE SET
                        muted=excluded.muted,
                        synced_to_remote=excluded.synced_to_remote,
                        updated_at=excluded.updated_at",
                    params![
                        channel,
                        conversation_id,
                        i64::from(muted),
                        i64::from(synced),
                        now_ms()
                    ],
                )
                .map_err(|e| e.to_string())?;
                Ok(json!({ "ok": true }))
            }
            "listConversationPinPrefs" => {
                let mut stmt = conn
                    .prepare("SELECT channel, conversation_id, pinned, synced_to_remote FROM im_conversation_pin_prefs")
                    .map_err(|e| e.to_string())?;
                let mut q = stmt.query([]).map_err(|e| e.to_string())?;
                let mut map = Map::new();
                while let Some(row) = q.next().map_err(|e| e.to_string())? {
                    let ch: String = row.get(0).map_err(|e| e.to_string())?;
                    let cid: String = row.get(1).map_err(|e| e.to_string())?;
                    let pinned: i64 = row.get(2).map_err(|e| e.to_string())?;
                    let synced: i64 = row.get(3).map_err(|e| e.to_string())?;
                    map.insert(
                        format!("{ch}:{cid}"),
                        json!({ "pinned": pinned == 1, "syncedToRemote": synced == 1 }),
                    );
                }
                Ok(Value::Object(map))
            }
            "setConversationPinnedPref" => {
                let channel = req_str(&payload, "channel")?;
                let conversation_id = req_str(&payload, "conversationId")?;
                let pinned = payload
                    .get("pinned")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let synced = payload
                    .get("syncedToRemote")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                conn.execute(
                    "INSERT INTO im_conversation_pin_prefs(channel, conversation_id, pinned, synced_to_remote, updated_at)
                     VALUES (?1, ?2, ?3, ?4, ?5)
                     ON CONFLICT(channel, conversation_id) DO UPDATE SET
                        pinned=excluded.pinned,
                        synced_to_remote=excluded.synced_to_remote,
                        updated_at=excluded.updated_at",
                    params![
                        channel,
                        conversation_id,
                        i64::from(pinned),
                        i64::from(synced),
                        now_ms()
                    ],
                )
                .map_err(|e| e.to_string())?;
                Ok(json!({ "ok": true }))
            }
            other => Err(format!("unknown inline task action: {other}")),
        }
    }
}

struct RawOverlay {
    overlay_id: String,
    channel: String,
    conversation_id: String,
    anchor_message_id: String,
    session_id: String,
    project_directory: String,
    title: String,
    status: String,
    summary: String,
    source_ids: Vec<String>,
    created_at: i64,
    updated_at: i64,
}

impl RawOverlay {
    fn into_json(self) -> Value {
        build_overlay_json(
            &self.overlay_id,
            &self.channel,
            &self.conversation_id,
            &self.anchor_message_id,
            &self.session_id,
            &self.project_directory,
            &self.title,
            &self.status,
            &self.summary,
            &self.source_ids,
            self.created_at,
            self.updated_at,
        )
    }
}

fn row_to_raw_overlay(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawOverlay> {
    let raw_ids: String = row.get(9)?;
    let source_ids: Vec<String> = serde_json::from_str(&raw_ids).unwrap_or_default();
    Ok(RawOverlay {
        overlay_id: row.get(0)?,
        channel: row.get(1)?,
        conversation_id: row.get(2)?,
        anchor_message_id: row.get(3)?,
        session_id: row.get(4)?,
        project_directory: row.get(5)?,
        title: row.get(6)?,
        status: row.get(7)?,
        summary: row.get(8)?,
        source_ids,
        created_at: row.get(10)?,
        updated_at: row.get(11)?,
    })
}

fn row_to_overlay_json(row: &rusqlite::Row<'_>) -> rusqlite::Result<Value> {
    Ok(row_to_raw_overlay(row)?.into_json())
}

#[allow(clippy::too_many_arguments)]
fn build_overlay_json(
    overlay_id: &str,
    channel: &str,
    conversation_id: &str,
    anchor_message_id: &str,
    session_id: &str,
    project_directory: &str,
    title: &str,
    status: &str,
    summary: &str,
    source_ids: &[String],
    created_at: i64,
    updated_at: i64,
) -> Value {
    let mut obj = Map::new();
    obj.insert("overlayId".to_string(), json!(overlay_id));
    obj.insert("channel".to_string(), json!(channel));
    obj.insert("conversationId".to_string(), json!(conversation_id));
    obj.insert("anchorMessageId".to_string(), json!(anchor_message_id));
    obj.insert("sessionId".to_string(), json!(session_id));
    obj.insert("projectDirectory".to_string(), json!(project_directory));
    obj.insert("title".to_string(), json!(title));
    obj.insert("status".to_string(), json!(status));
    if !summary.is_empty() {
        obj.insert("summary".to_string(), json!(summary));
    }
    obj.insert("sourceMessageIds".to_string(), json!(source_ids));
    obj.insert("createdAt".to_string(), json!(created_at));
    obj.insert("updatedAt".to_string(), json!(updated_at));
    obj.insert("localOnly".to_string(), json!(true));
    Value::Object(obj)
}

fn req_str<'a>(obj: &'a Value, key: &str) -> Result<&'a str, String> {
    obj.get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| format!("missing required string '{key}'"))
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inline_task_store_crud_rebind_and_prefs_persist() {
        let dir = std::env::temp_dir().join(format!("iw_inline_unit_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db_path = dir.join("inline-tasks.sqlite");
        let db_str = db_path.to_string_lossy().to_string();

        let svc = InlineTaskStoreService::new();
        let created = svc
            .handle_request(json!({
                "action": "create",
                "dbPath": db_str,
                "input": {
                    "overlayId": "imt_1",
                    "channel": "lark",
                    "conversationId": "oc_1",
                    "anchorMessageId": "om_1",
                    "sessionId": "ses_1",
                    "projectDirectory": "/tmp/p1",
                    "title": "Fix bug",
                    "status": "completed",
                    "summary": "Done",
                    "sourceMessageIds": ["om_1"],
                    "createdAt": 1000,
                    "updatedAt": 1000,
                }
            }))
            .expect("create");
        assert_eq!(created["localOnly"], json!(true));

        let rebound = svc
            .handle_request(json!({
                "action": "rebindSession",
                "dbPath": db_str,
                "overlayId": "imt_1",
                "next": {
                    "sessionId": "ses_2",
                    "projectDirectory": "/tmp/p2",
                    "status": "running",
                    "summary": "Restarted"
                }
            }))
            .expect("rebind");
        assert_eq!(rebound["sessionId"], json!("ses_2"));
        assert_eq!(rebound["projectDirectory"], json!("/tmp/p2"));

        svc.handle_request(json!({
            "action": "setConversationMutedPref",
            "dbPath": db_str,
            "channel": "lark",
            "conversationId": "oc_1",
            "muted": true,
            "syncedToRemote": true
        }))
        .expect("mute");
        svc.handle_request(json!({
            "action": "setConversationPinnedPref",
            "dbPath": db_str,
            "channel": "lark",
            "conversationId": "oc_1",
            "pinned": true,
            "syncedToRemote": false
        }))
        .expect("pin");

        svc.handle_request(json!({ "action": "close", "dbPath": db_str }))
            .expect("close");

        let reopened = InlineTaskStoreService::new();
        let found = reopened
            .handle_request(json!({
                "action": "resolveBySessionId",
                "dbPath": db_str,
                "sessionId": "ses_2"
            }))
            .expect("resolve");
        assert_eq!(found["overlayId"], json!("imt_1"));
        let mutes = reopened
            .handle_request(json!({ "action": "listConversationMutePrefs", "dbPath": db_str }))
            .expect("mutes");
        assert_eq!(mutes["lark:oc_1"]["muted"], json!(true));
        let pins = reopened
            .handle_request(json!({ "action": "listConversationPinPrefs", "dbPath": db_str }))
            .expect("pins");
        assert_eq!(pins["lark:oc_1"]["pinned"], json!(true));
        assert_eq!(pins["lark:oc_1"]["syncedToRemote"], json!(false));

        reopened.close_all();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
