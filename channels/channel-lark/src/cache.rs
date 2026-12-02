use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

const LARK_CACHE_SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS im_conversations (
  conversation_id TEXT PRIMARY KEY,
  type TEXT NOT NULL,
  title TEXT NOT NULL,
  avatar_url TEXT NOT NULL DEFAULT '',
  sync_cursor INTEGER NOT NULL DEFAULT 0,
  bound_project_directory TEXT NOT NULL DEFAULT '',
  payload_json TEXT NOT NULL DEFAULT '{}',
  updated_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS im_messages (
  message_id TEXT PRIMARY KEY,
  conversation_id TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  seq INTEGER NOT NULL DEFAULT 0,
  payload_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_im_messages_conv_time ON im_messages(conversation_id, created_at);
CREATE TABLE IF NOT EXISTS im_meta (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS im_users (
  user_id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  avatar_url TEXT NOT NULL DEFAULT '',
  entity_kind TEXT NOT NULL DEFAULT '',
  open_bot_id TEXT NOT NULL DEFAULT '',
  updated_at INTEGER NOT NULL
);
"#;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[derive(Debug, Clone)]
pub(crate) struct CachedUserRow {
    pub user_id: String,
    pub name: String,
    pub avatar_url: String,
    pub entity_kind: String,
    pub open_bot_id: String,
}

#[derive(Debug, Clone)]
pub(crate) struct TopicCandidateBundle {
    pub topic_rows: Vec<(String, String)>,
    pub root_rows: Vec<(String, String)>,
    pub conversation_payloads: Vec<String>,
}

#[derive(Debug, Clone)]
pub(crate) struct CachedConversationRow {
    pub conversation_id: String,
    pub conv_type: String,
    pub title: String,
    pub avatar_url: String,
    pub sync_cursor: i64,
    pub bound_project_directory: String,
    pub payload_json: String,
    pub updated_at: i64,
}

#[derive(Debug, Clone)]
pub(crate) struct CachedConversationUpsert {
    pub conversation_id: String,
    pub conv_type: String,
    pub title: String,
    pub avatar_url: String,
    pub bound_project_directory: String,
    pub payload_json: String,
    pub updated_at: i64,
}

#[derive(Default)]
pub struct LarkCacheService {
    conns: Mutex<HashMap<PathBuf, Arc<Mutex<Connection>>>>,
}

impl LarkCacheService {
    pub fn new() -> Self {
        Self::default()
    }

    fn conn_for(&self, db_path: &str) -> Result<Arc<Mutex<Connection>>, String> {
        let key = PathBuf::from(db_path);
        let mut guard = self
            .conns
            .lock()
            .map_err(|_| "lark cache mutex poisoned".to_string())?;
        if let Some(existing) = guard.get(&key) {
            return Ok(Arc::clone(existing));
        }

        if db_path != ":memory:"
            && let Some(parent) = key.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("failed to create lark cache dir: {e}"))?;
        }

        let conn = if db_path == ":memory:" {
            Connection::open_in_memory()
        } else {
            Connection::open(&key)
        }
        .map_err(|e| format!("failed to open lark cache sqlite: {e}"))?;

        conn.pragma_update(None, "journal_mode", "WAL")
            .map_err(|e| format!("failed to set WAL mode: {e}"))?;
        conn.pragma_update(None, "busy_timeout", 5000)
            .map_err(|e| format!("failed to set busy_timeout: {e}"))?;
        conn.execute_batch(LARK_CACHE_SCHEMA_SQL)
            .map_err(|e| format!("failed to init lark cache schema: {e}"))?;

        let existing_cols: HashSet<String> = {
            let mut stmt = conn
                .prepare("PRAGMA table_info(im_users)")
                .map_err(|e| e.to_string())?;
            let iter = stmt
                .query_map([], |row| row.get::<_, String>(1))
                .map_err(|e| e.to_string())?;
            let mut set = HashSet::new();
            for col in iter {
                set.insert(col.map_err(|e| e.to_string())?);
            }
            set
        };
        if !existing_cols.contains("avatar_url") {
            conn.execute_batch("ALTER TABLE im_users ADD COLUMN avatar_url TEXT NOT NULL DEFAULT ''")
                .map_err(|e| e.to_string())?;
        }
        if !existing_cols.contains("entity_kind") {
            conn.execute_batch(
                "ALTER TABLE im_users ADD COLUMN entity_kind TEXT NOT NULL DEFAULT ''",
            )
            .map_err(|e| e.to_string())?;
        }
        if !existing_cols.contains("open_bot_id") {
            conn.execute_batch(
                "ALTER TABLE im_users ADD COLUMN open_bot_id TEXT NOT NULL DEFAULT ''",
            )
            .map_err(|e| e.to_string())?;
        }

        let arc = Arc::new(Mutex::new(conn));
        guard.insert(key, Arc::clone(&arc));
        Ok(arc)
    }

    pub(crate) fn get_meta_value(&self, db_path: &str, key: &str) -> Result<Option<String>, String> {
        let arc = self.conn_for(db_path)?;
        let conn = arc
            .lock()
            .map_err(|_| "lark cache conn mutex poisoned".to_string())?;
        conn.query_row("SELECT value FROM im_meta WHERE key = ?1", params![key], |r| {
            r.get(0)
        })
        .optional()
        .map_err(|e| e.to_string())
    }

    pub(crate) fn set_meta_value(&self, db_path: &str, key: &str, value: &str) -> Result<(), String> {
        let arc = self.conn_for(db_path)?;
        let conn = arc
            .lock()
            .map_err(|_| "lark cache conn mutex poisoned".to_string())?;
        conn.execute(
            "INSERT INTO im_meta(key, value) VALUES (?1, ?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            params![key, value],
        )
        .map_err(|e| e.to_string())?;
        Ok(())
    }

    pub(crate) fn load_all_users(&self, db_path: &str) -> Result<Vec<CachedUserRow>, String> {
        let arc = self.conn_for(db_path)?;
        let conn = arc
            .lock()
            .map_err(|_| "lark cache conn mutex poisoned".to_string())?;
        let mut stmt = conn
            .prepare(
                "SELECT user_id, name, avatar_url, entity_kind, open_bot_id FROM im_users",
            )
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map([], |row| {
                Ok(CachedUserRow {
                    user_id: row.get::<_, String>(0)?,
                    name: row.get::<_, String>(1)?,
                    avatar_url: row.get::<_, Option<String>>(2)?.unwrap_or_default(),
                    entity_kind: row.get::<_, Option<String>>(3)?.unwrap_or_default(),
                    open_bot_id: row.get::<_, Option<String>>(4)?.unwrap_or_default(),
                })
            })
            .map_err(|e| e.to_string())?;
        let mut users = Vec::new();
        for r in rows {
            users.push(r.map_err(|e| e.to_string())?);
        }
        Ok(users)
    }

    pub(crate) fn upsert_users_batch(
        &self,
        db_path: &str,
        updated_at: i64,
        rows: &[CachedUserRow],
    ) -> Result<(), String> {
        if rows.is_empty() {
            return Ok(());
        }
        let arc = self.conn_for(db_path)?;
        let mut conn = arc
            .lock()
            .map_err(|_| "lark cache conn mutex poisoned".to_string())?;
        let tx = conn.transaction().map_err(|e| e.to_string())?;
        {
            let mut stmt = tx
                .prepare(
                    "INSERT INTO im_users(user_id, name, avatar_url, entity_kind, open_bot_id, updated_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6) \
                     ON CONFLICT(user_id) DO UPDATE SET \
                     name=CASE WHEN excluded.name <> '' THEN excluded.name ELSE im_users.name END, \
                     avatar_url=CASE WHEN excluded.avatar_url <> '' THEN excluded.avatar_url ELSE im_users.avatar_url END, \
                     entity_kind=CASE WHEN excluded.entity_kind <> '' THEN excluded.entity_kind ELSE im_users.entity_kind END, \
                     open_bot_id=CASE WHEN excluded.open_bot_id <> '' THEN excluded.open_bot_id ELSE im_users.open_bot_id END, \
                     updated_at=excluded.updated_at",
                )
                .map_err(|e| e.to_string())?;
            for item in rows {
                if item.user_id.is_empty() {
                    continue;
                }
                stmt.execute(params![
                    item.user_id,
                    item.name,
                    item.avatar_url,
                    item.entity_kind,
                    item.open_bot_id,
                    updated_at
                ])
                .map_err(|e| e.to_string())?;
            }
        }
        tx.commit().map_err(|e| e.to_string())?;
        Ok(())
    }

    pub(crate) fn list_all_conversation_payloads(
        &self,
        db_path: &str,
    ) -> Result<Vec<(String, String)>, String> {
        let arc = self.conn_for(db_path)?;
        let conn = arc
            .lock()
            .map_err(|_| "lark cache conn mutex poisoned".to_string())?;
        let mut stmt = conn
            .prepare(
                "SELECT conversation_id, payload_json FROM im_conversations ORDER BY updated_at DESC",
            )
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
            .map_err(|e| e.to_string())?;
        let mut list = Vec::new();
        for r in rows {
            list.push(r.map_err(|e| e.to_string())?);
        }
        Ok(list)
    }

    pub(crate) fn get_conversation_payload(
        &self,
        db_path: &str,
        conversation_id: &str,
    ) -> Result<Option<String>, String> {
        let arc = self.conn_for(db_path)?;
        let conn = arc
            .lock()
            .map_err(|_| "lark cache conn mutex poisoned".to_string())?;
        conn.query_row(
            "SELECT payload_json FROM im_conversations WHERE conversation_id = ?1",
            params![conversation_id],
            |r| r.get::<_, String>(0),
        )
        .optional()
        .map_err(|e| e.to_string())
    }

    pub(crate) fn update_conversation_payloads(
        &self,
        db_path: &str,
        rows: &[(String, Option<String>, String, i64)],
    ) -> Result<(), String> {
        if rows.is_empty() {
            return Ok(());
        }
        let arc = self.conn_for(db_path)?;
        let mut conn = arc
            .lock()
            .map_err(|_| "lark cache conn mutex poisoned".to_string())?;
        let tx = conn.transaction().map_err(|e| e.to_string())?;
        {
            let mut stmt_with_avatar = tx
                .prepare(
                    "UPDATE im_conversations SET avatar_url = ?1, payload_json = ?2, updated_at = ?3 WHERE conversation_id = ?4",
                )
                .map_err(|e| e.to_string())?;
            let mut stmt_payload_only = tx
                .prepare(
                    "UPDATE im_conversations SET payload_json = ?1, updated_at = ?2 WHERE conversation_id = ?3",
                )
                .map_err(|e| e.to_string())?;
            for (cid, av_opt, payload_json, updated_at) in rows {
                if cid.is_empty() {
                    continue;
                }
                if let Some(av) = av_opt {
                    stmt_with_avatar
                        .execute(params![av, payload_json, updated_at, cid])
                        .map_err(|e| e.to_string())?;
                } else {
                    stmt_payload_only
                        .execute(params![payload_json, updated_at, cid])
                        .map_err(|e| e.to_string())?;
                }
            }
        }
        tx.commit().map_err(|e| e.to_string())?;
        Ok(())
    }

    pub(crate) fn list_all_conversation_rows(
        &self,
        db_path: &str,
    ) -> Result<Vec<CachedConversationRow>, String> {
        let arc = self.conn_for(db_path)?;
        let conn = arc
            .lock()
            .map_err(|_| "lark cache conn mutex poisoned".to_string())?;
        let mut stmt = conn
            .prepare(
                "SELECT conversation_id, type, title, avatar_url, sync_cursor, bound_project_directory, payload_json, updated_at \
                 FROM im_conversations ORDER BY updated_at DESC",
            )
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map([], |row| {
                Ok(CachedConversationRow {
                    conversation_id: row.get::<_, String>(0)?,
                    conv_type: row.get::<_, String>(1)?,
                    title: row.get::<_, String>(2)?,
                    avatar_url: row.get::<_, String>(3)?,
                    sync_cursor: row.get::<_, i64>(4)?,
                    bound_project_directory: row.get::<_, String>(5)?,
                    payload_json: row.get::<_, String>(6)?,
                    updated_at: row.get::<_, i64>(7)?,
                })
            })
            .map_err(|e| e.to_string())?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r.map_err(|e| e.to_string())?);
        }
        Ok(out)
    }

    pub(crate) fn upsert_conversations_batch(
        &self,
        db_path: &str,
        rows: &[CachedConversationUpsert],
    ) -> Result<(), String> {
        if rows.is_empty() {
            return Ok(());
        }
        let arc = self.conn_for(db_path)?;
        let mut conn = arc
            .lock()
            .map_err(|_| "lark cache conn mutex poisoned".to_string())?;
        let tx = conn.transaction().map_err(|e| e.to_string())?;
        {
            let mut stmt = tx
                .prepare(
                    "INSERT INTO im_conversations(conversation_id, type, title, avatar_url, bound_project_directory, payload_json, updated_at) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7) \
                     ON CONFLICT(conversation_id) DO UPDATE SET type=excluded.type, title=excluded.title, avatar_url=excluded.avatar_url, payload_json=excluded.payload_json, updated_at=excluded.updated_at",
                )
                .map_err(|e| e.to_string())?;
            for item in rows {
                if item.conversation_id.is_empty() {
                    continue;
                }
                stmt.execute(params![
                    item.conversation_id,
                    item.conv_type,
                    item.title,
                    item.avatar_url,
                    item.bound_project_directory,
                    item.payload_json,
                    item.updated_at
                ])
                .map_err(|e| e.to_string())?;
            }
        }
        tx.commit().map_err(|e| e.to_string())?;
        Ok(())
    }

    pub(crate) fn get_message_payload(
        &self,
        db_path: &str,
        message_id: &str,
    ) -> Result<Option<String>, String> {
        let arc = self.conn_for(db_path)?;
        let conn = arc
            .lock()
            .map_err(|_| "lark cache conn mutex poisoned".to_string())?;
        conn.query_row(
            "SELECT payload_json FROM im_messages WHERE message_id = ?1 LIMIT 1",
            params![message_id],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| e.to_string())
    }

    pub(crate) fn get_message_payload_in_conv(
        &self,
        db_path: &str,
        conversation_id: &str,
        message_id: &str,
    ) -> Result<Option<String>, String> {
        let arc = self.conn_for(db_path)?;
        let conn = arc
            .lock()
            .map_err(|_| "lark cache conn mutex poisoned".to_string())?;
        conn.query_row(
            "SELECT payload_json FROM im_messages WHERE conversation_id = ?1 AND message_id = ?2 LIMIT 1",
            params![conversation_id, message_id],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| e.to_string())
    }

    pub(crate) fn list_latest_message_previews(
        &self,
        db_path: &str,
        conversation_id: Option<&str>,
    ) -> Result<Vec<(String, String)>, String> {
        let arc = self.conn_for(db_path)?;
        let conn = arc
            .lock()
            .map_err(|_| "lark cache conn mutex poisoned".to_string())?;
        let mut out = Vec::new();
        if let Some(conv_id) = conversation_id.filter(|s| !s.is_empty()) {
            let mut stmt = conn
                .prepare(
                    "SELECT conversation_id, payload_json FROM im_messages WHERE conversation_id = ?1 \
                     ORDER BY created_at DESC, seq DESC, message_id DESC LIMIT 1",
                )
                .map_err(|e| e.to_string())?;
            let rows = stmt
                .query_map(params![conv_id], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                })
                .map_err(|e| e.to_string())?;
            for r in rows {
                out.push(r.map_err(|e| e.to_string())?);
            }
        } else {
            let mut stmt = conn
                .prepare(
                    "SELECT m.conversation_id, m.payload_json FROM im_messages m \
                     JOIN (SELECT conversation_id, MAX(created_at) AS max_created_at FROM im_messages GROUP BY conversation_id) latest \
                     ON m.conversation_id = latest.conversation_id AND m.created_at = latest.max_created_at",
                )
                .map_err(|e| e.to_string())?;
            let rows = stmt
                .query_map([], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                })
                .map_err(|e| e.to_string())?;
            for r in rows {
                out.push(r.map_err(|e| e.to_string())?);
            }
        }
        Ok(out)
    }

    pub(crate) fn list_messages_by_conv_desc(
        &self,
        db_path: &str,
        conversation_id: &str,
        limit: i64,
        before_ms: Option<i64>,
    ) -> Result<Vec<String>, String> {
        let arc = self.conn_for(db_path)?;
        let conn = arc
            .lock()
            .map_err(|_| "lark cache conn mutex poisoned".to_string())?;
        let limit = limit.clamp(1, 1000);
        let mut payloads = Vec::new();
        if let Some(before) = before_ms {
            let mut stmt = conn
                .prepare(
                    "SELECT payload_json FROM im_messages WHERE conversation_id = ?1 AND created_at < ?2 \
                     ORDER BY created_at DESC, seq DESC, message_id DESC LIMIT ?3",
                )
                .map_err(|e| e.to_string())?;
            let rows = stmt
                .query_map(params![conversation_id, before, limit], |r| r.get::<_, String>(0))
                .map_err(|e| e.to_string())?;
            for r in rows {
                payloads.push(r.map_err(|e| e.to_string())?);
            }
        } else {
            let mut stmt = conn
                .prepare(
                    "SELECT payload_json FROM im_messages WHERE conversation_id = ?1 \
                     ORDER BY created_at DESC, seq DESC, message_id DESC LIMIT ?2",
                )
                .map_err(|e| e.to_string())?;
            let rows = stmt
                .query_map(params![conversation_id, limit], |r| r.get::<_, String>(0))
                .map_err(|e| e.to_string())?;
            for r in rows {
                payloads.push(r.map_err(|e| e.to_string())?);
            }
        }
        Ok(payloads)
    }

    pub(crate) fn get_messages_by_ids(
        &self,
        db_path: &str,
        conversation_id: &str,
        message_ids: Option<&[String]>,
    ) -> Result<Vec<String>, String> {
        let filter_ids: Option<HashSet<&str>> = message_ids
            .filter(|ids| !ids.is_empty())
            .map(|ids| ids.iter().map(String::as_str).collect());
        let rows = self.list_all_messages_for_conv_asc(db_path, conversation_id)?;
        let mut payloads = Vec::new();
        for (mid, pjson) in rows {
            if let Some(ref set) = filter_ids
                && !set.contains(mid.as_str())
            {
                continue;
            }
            payloads.push(pjson);
        }
        Ok(payloads)
    }

    pub(crate) fn list_all_messages_for_conv_asc(
        &self,
        db_path: &str,
        conversation_id: &str,
    ) -> Result<Vec<(String, String)>, String> {
        let arc = self.conn_for(db_path)?;
        let conn = arc
            .lock()
            .map_err(|_| "lark cache conn mutex poisoned".to_string())?;
        let mut stmt = conn
            .prepare(
                "SELECT message_id, payload_json FROM im_messages WHERE conversation_id = ?1 ORDER BY created_at ASC",
            )
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map(params![conversation_id], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })
            .map_err(|e| e.to_string())?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r.map_err(|e| e.to_string())?);
        }
        Ok(out)
    }

    pub(crate) fn upsert_messages_batch(
        &self,
        db_path: &str,
        rows: &[(String, String, i64, i64, String)],
        insert_if_absent: bool,
    ) -> Result<(), String> {
        if rows.is_empty() {
            return Ok(());
        }
        let arc = self.conn_for(db_path)?;
        let mut conn = arc
            .lock()
            .map_err(|_| "lark cache conn mutex poisoned".to_string())?;
        let sql = if insert_if_absent {
            "INSERT OR IGNORE INTO im_messages(message_id, conversation_id, created_at, seq, payload_json) VALUES (?1, ?2, ?3, ?4, ?5)"
        } else {
            "INSERT INTO im_messages(message_id, conversation_id, created_at, seq, payload_json) VALUES (?1, ?2, ?3, ?4, ?5) \
             ON CONFLICT(message_id) DO UPDATE SET conversation_id=excluded.conversation_id, created_at=excluded.created_at, payload_json=excluded.payload_json"
        };
        let tx = conn.transaction().map_err(|e| e.to_string())?;
        {
            let mut stmt = tx.prepare(sql).map_err(|e| e.to_string())?;
            for (mid, cid, created_at, seq, payload_json) in rows {
                if mid.is_empty() || cid.is_empty() {
                    continue;
                }
                stmt.execute(params![mid, cid, created_at, seq, payload_json])
                    .map_err(|e| e.to_string())?;
            }
        }
        tx.commit().map_err(|e| e.to_string())?;
        Ok(())
    }

    pub(crate) fn list_topic_candidate_bundle(
        &self,
        db_path: &str,
        scan_limit: i64,
    ) -> Result<TopicCandidateBundle, String> {
        let arc = self.conn_for(db_path)?;
        let conn = arc
            .lock()
            .map_err(|_| "lark cache conn mutex poisoned".to_string())?;
        let scan_limit = scan_limit.clamp(1, 5000);
        let mut stmt = conn
            .prepare(
                "SELECT conversation_id, payload_json FROM im_messages \
                 WHERE payload_json LIKE '%\"threadId\"%' \
                 OR payload_json LIKE '%\"threadReplyCount\"%' \
                 OR payload_json LIKE '%\"threadLatestReply\"%' \
                 OR payload_json LIKE '%\"rootId\"%' \
                 ORDER BY created_at DESC LIMIT ?1",
            )
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map(params![scan_limit], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })
            .map_err(|e| e.to_string())?;

        let mut topic_rows = Vec::new();
        let mut by_conv_seen: HashMap<String, HashSet<String>> = HashMap::new();
        let mut candidate_roots: Vec<(String, String)> = Vec::new();

        for r in rows {
            let (conv_id, pjson) = r.map_err(|e| e.to_string())?;
            if let Ok(parsed) = serde_json::from_str::<Value>(&pjson)
                && let Some(mid) = parsed.get("messageId").and_then(Value::as_str)
            {
                by_conv_seen
                    .entry(conv_id.clone())
                    .or_default()
                    .insert(mid.to_string());
                if let Some(rid) = parsed.get("rootId").and_then(Value::as_str)
                    && !rid.is_empty()
                    && rid != mid
                {
                    candidate_roots.push((conv_id.clone(), rid.to_string()));
                }
            }
            topic_rows.push((conv_id, pjson));
        }

        let mut missing_roots = HashSet::new();
        for (cid, rid) in candidate_roots {
            let present = by_conv_seen
                .get(&cid)
                .is_some_and(|set| set.contains(&rid));
            if !present {
                missing_roots.insert(rid);
            }
        }

        let missing_ids: Vec<String> = missing_roots.into_iter().collect();
        let mut root_rows = Vec::new();
        for chunk in missing_ids.chunks(100) {
            let placeholders = std::iter::repeat_n("?", chunk.len())
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!(
                "SELECT conversation_id, payload_json FROM im_messages WHERE message_id IN ({placeholders})"
            );
            let mut rstmt = conn.prepare(&sql).map_err(|e| e.to_string())?;
            let riter = rstmt
                .query_map(rusqlite::params_from_iter(chunk.iter()), |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                })
                .map_err(|e| e.to_string())?;
            for rr in riter {
                root_rows.push(rr.map_err(|e| e.to_string())?);
            }
        }

        let mut conv_stmt = conn
            .prepare("SELECT payload_json FROM im_conversations ORDER BY updated_at DESC")
            .map_err(|e| e.to_string())?;
        let conv_iter = conv_stmt
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(|e| e.to_string())?;
        let mut conversation_payloads = Vec::new();
        for cr in conv_iter {
            conversation_payloads.push(cr.map_err(|e| e.to_string())?);
        }

        Ok(TopicCandidateBundle {
            topic_rows,
            root_rows,
            conversation_payloads,
        })
    }

    pub fn close_db(&self, db_path: &str) -> Result<(), String> {
        let key = PathBuf::from(db_path);
        let removed = {
            let mut guard = self
                .conns
                .lock()
                .map_err(|_| "lark cache mutex poisoned".to_string())?;
            guard.remove(&key)
        };
        if let Some(conn_arc) = removed
            && let Ok(conn) = conn_arc.lock()
        {
            let _ = conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
        }
        Ok(())
    }

    pub fn close_all(&self) {
        if let Ok(mut guard) = self.conns.lock() {
            guard.clear();
        }
    }

    pub fn handle_action(&self, action: &str, payload: &Value) -> Result<Value, String> {
        let db_path = req_str(payload, "dbPath")?;
        if action == "cache.close" {
            self.close_db(db_path)?;
            return Ok(json!({ "closed": true }));
        }

        let conn_arc = self.conn_for(db_path)?;
        let conn = conn_arc
            .lock()
            .map_err(|_| "lark cache connection mutex poisoned".to_string())?;

        match action {
            "cache.init" => {
                drop(conn);
                let users: Vec<Value> = self
                    .load_all_users(db_path)?
                    .into_iter()
                    .map(|u| {
                        json!({
                            "user_id": u.user_id,
                            "name": u.name,
                            "avatar_url": u.avatar_url,
                            "entity_kind": u.entity_kind,
                            "open_bot_id": u.open_bot_id,
                        })
                    })
                    .collect();
                Ok(json!({ "users": users }))
            }
            "cache.meta.get" => {
                drop(conn);
                let key = req_str(payload, "key")?;
                let val = self.get_meta_value(db_path, key)?;
                Ok(json!({ "value": val }))
            }
            "cache.meta.set" => {
                drop(conn);
                let key = req_str(payload, "key")?;
                let value = payload
                    .get("value")
                    .and_then(Value::as_str)
                    .ok_or_else(|| "missing string 'value'".to_string())?;
                self.set_meta_value(db_path, key, value)?;
                Ok(json!({ "ok": true }))
            }
            "cache.users.upsertBatch" => {
                drop(conn);
                let rows = payload
                    .get("rows")
                    .and_then(Value::as_array)
                    .ok_or_else(|| "missing 'rows' array".to_string())?;
                let ts = payload
                    .get("updatedAt")
                    .and_then(Value::as_i64)
                    .unwrap_or_else(now_ms);
                let parsed: Vec<CachedUserRow> = rows
                    .iter()
                    .map(|item| CachedUserRow {
                        user_id: item.get("userId").and_then(Value::as_str).unwrap_or("").to_string(),
                        name: item.get("name").and_then(Value::as_str).unwrap_or("").to_string(),
                        avatar_url: item.get("avatarUrl").and_then(Value::as_str).unwrap_or("").to_string(),
                        entity_kind: item.get("entityKind").and_then(Value::as_str).unwrap_or("").to_string(),
                        open_bot_id: item.get("openBotId").and_then(Value::as_str).unwrap_or("").to_string(),
                    })
                    .collect();
                let count = parsed.len();
                self.upsert_users_batch(db_path, ts, &parsed)?;
                Ok(json!({ "ok": true, "count": count }))
            }
            "cache.conversations.listAll" => {
                drop(conn);
                let list: Vec<Value> = self
                    .list_all_conversation_rows(db_path)?
                    .into_iter()
                    .map(|row| {
                        json!({
                            "conversation_id": row.conversation_id,
                            "type": row.conv_type,
                            "title": row.title,
                            "avatar_url": row.avatar_url,
                            "sync_cursor": row.sync_cursor,
                            "bound_project_directory": row.bound_project_directory,
                            "payload_json": row.payload_json,
                            "updated_at": row.updated_at,
                        })
                    })
                    .collect();
                Ok(json!({ "rows": list }))
            }
            "cache.conversations.getOne" => {
                let conv_id = req_str(payload, "conversationId")?;
                let row = conn
                    .query_row(
                        "SELECT conversation_id, type, title, avatar_url, sync_cursor, bound_project_directory, payload_json, updated_at \
                         FROM im_conversations WHERE conversation_id = ?1",
                        params![conv_id],
                        |r| {
                            Ok(json!({
                                "conversation_id": r.get::<_, String>(0)?,
                                "type": r.get::<_, String>(1)?,
                                "title": r.get::<_, String>(2)?,
                                "avatar_url": r.get::<_, String>(3)?,
                                "sync_cursor": r.get::<_, i64>(4)?,
                                "bound_project_directory": r.get::<_, String>(5)?,
                                "payload_json": r.get::<_, String>(6)?,
                                "updated_at": r.get::<_, i64>(7)?,
                            }))
                        },
                    )
                    .optional()
                    .map_err(|e| e.to_string())?;
                Ok(row.unwrap_or(Value::Null))
            }
            "cache.conversations.upsertBatch" => {
                drop(conn);
                let rows = payload
                    .get("rows")
                    .and_then(Value::as_array)
                    .ok_or_else(|| "missing 'rows' array".to_string())?;
                let default_ts = now_ms();
                let parsed: Vec<CachedConversationUpsert> = rows
                    .iter()
                    .map(|item| CachedConversationUpsert {
                        conversation_id: item
                            .get("conversationId")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string(),
                        conv_type: item
                            .get("type")
                            .and_then(Value::as_str)
                            .unwrap_or("group")
                            .to_string(),
                        title: item
                            .get("title")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string(),
                        avatar_url: item
                            .get("avatarUrl")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string(),
                        bound_project_directory: item
                            .get("boundProjectDirectory")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string(),
                        payload_json: item
                            .get("payloadJson")
                            .and_then(Value::as_str)
                            .unwrap_or("{}")
                            .to_string(),
                        updated_at: item
                            .get("updatedAt")
                            .and_then(Value::as_i64)
                            .unwrap_or(default_ts),
                    })
                    .collect();
                let count = parsed.len();
                self.upsert_conversations_batch(db_path, &parsed)?;
                Ok(json!({ "ok": true, "count": count }))
            }
            "cache.conversations.updatePayloads" => {
                drop(conn);
                let rows = payload
                    .get("rows")
                    .and_then(Value::as_array)
                    .ok_or_else(|| "missing 'rows' array".to_string())?;
                let default_ts = now_ms();
                let parsed: Vec<(String, Option<String>, String, i64)> = rows
                    .iter()
                    .map(|item| {
                        (
                            item.get("conversationId").and_then(Value::as_str).unwrap_or("").to_string(),
                            item.get("avatarUrl").and_then(Value::as_str).map(ToString::to_string),
                            item.get("payloadJson").and_then(Value::as_str).unwrap_or("{}").to_string(),
                            item.get("updatedAt").and_then(Value::as_i64).unwrap_or(default_ts),
                        )
                    })
                    .collect();
                let count = parsed.len();
                self.update_conversation_payloads(db_path, &parsed)?;
                Ok(json!({ "ok": true, "count": count }))
            }
            "cache.conversations.bindProject" => {
                let cid = req_str(payload, "conversationId")?;
                let project_dir = payload
                    .get("projectDirectory")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let updated_at = payload
                    .get("updatedAt")
                    .and_then(Value::as_i64)
                    .unwrap_or_else(now_ms);
                conn.execute(
                    "INSERT INTO im_conversations(conversation_id, type, title, bound_project_directory, updated_at) \
                     VALUES (?1, 'group', ?2, ?3, ?4) \
                     ON CONFLICT(conversation_id) DO UPDATE SET bound_project_directory=excluded.bound_project_directory, updated_at=excluded.updated_at",
                    params![cid, cid, project_dir, updated_at],
                )
                .map_err(|e| e.to_string())?;
                Ok(json!({ "ok": true }))
            }
            "cache.messages.upsertBatch" | "cache.messages.insertIfAbsent" => {
                drop(conn);
                let rows = payload
                    .get("rows")
                    .and_then(Value::as_array)
                    .ok_or_else(|| "missing 'rows' array".to_string())?;
                let parsed: Vec<(String, String, i64, i64, String)> = rows
                    .iter()
                    .map(|item| {
                        (
                            item.get("messageId").and_then(Value::as_str).unwrap_or("").to_string(),
                            item.get("conversationId").and_then(Value::as_str).unwrap_or("").to_string(),
                            item.get("createdAt").and_then(Value::as_i64).unwrap_or(0),
                            item.get("seq").and_then(Value::as_i64).unwrap_or(0),
                            item.get("payloadJson").and_then(Value::as_str).unwrap_or("{}").to_string(),
                        )
                    })
                    .collect();
                let count = parsed.len();
                self.upsert_messages_batch(
                    db_path,
                    &parsed,
                    action != "cache.messages.upsertBatch",
                )?;
                Ok(json!({ "ok": true, "count": count }))
            }
            "cache.messages.listByConv" => {
                drop(conn);
                let cid = req_str(payload, "conversationId")?;
                let limit = payload
                    .get("limit")
                    .and_then(Value::as_i64)
                    .unwrap_or(100);
                let before_ms = payload.get("beforeTimeMs").and_then(Value::as_i64);
                let payloads = self.list_messages_by_conv_desc(db_path, cid, limit, before_ms)?;
                Ok(json!({ "payloads": payloads }))
            }
            "cache.messages.getByIds" => {
                drop(conn);
                let cid = req_str(payload, "conversationId")?;
                let filter_ids: Option<HashSet<String>> = payload
                    .get("messageIds")
                    .and_then(Value::as_array)
                    .filter(|arr| !arr.is_empty())
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|v| v.as_str().map(ToString::to_string))
                            .collect()
                    });
                let rows = self.list_all_messages_for_conv_asc(db_path, cid)?;
                let mut payloads = Vec::new();
                for (mid, pjson) in rows {
                    if let Some(ref set) = filter_ids
                        && !set.contains(&mid)
                    {
                        continue;
                    }
                    payloads.push(pjson);
                }
                Ok(json!({ "payloads": payloads }))
            }
            "cache.messages.getOne" => {
                drop(conn);
                let mid = req_str(payload, "messageId")?;
                let pjson = self.get_message_payload(db_path, mid)?;
                Ok(json!({ "payloadJson": pjson }))
            }
            "cache.messages.getBatchByIds" => {
                let ids: Vec<String> = payload
                    .get("messageIds")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|v| v.as_str().map(ToString::to_string))
                            .collect()
                    })
                    .unwrap_or_default();
                if ids.is_empty() {
                    return Ok(json!({ "rows": [] }));
                }
                let placeholders = std::iter::repeat_n("?", ids.len()).collect::<Vec<_>>().join(", ");
                let sql = format!(
                    "SELECT conversation_id, payload_json FROM im_messages WHERE message_id IN ({placeholders})"
                );
                let mut stmt = conn.prepare(&sql).map_err(|e| e.to_string())?;
                let rows = stmt
                    .query_map(rusqlite::params_from_iter(ids.iter()), |r| {
                        Ok(json!({
                            "conversation_id": r.get::<_, String>(0)?,
                            "payload_json": r.get::<_, String>(1)?,
                        }))
                    })
                    .map_err(|e| e.to_string())?;
                let mut list = Vec::new();
                for r in rows {
                    list.push(r.map_err(|e| e.to_string())?);
                }
                Ok(json!({ "rows": list }))
            }
            "cache.messages.listTopics" => {
                let scan_limit = payload
                    .get("scanLimit")
                    .and_then(Value::as_i64)
                    .unwrap_or(1000)
                    .clamp(1, 5000);
                let mut stmt = conn
                    .prepare(
                        "SELECT conversation_id, payload_json FROM im_messages \
                         WHERE payload_json LIKE '%\"threadId\"%' \
                         OR payload_json LIKE '%\"threadReplyCount\"%' \
                         OR payload_json LIKE '%\"threadLatestReply\"%' \
                         OR payload_json LIKE '%\"rootId\"%' \
                         ORDER BY created_at DESC LIMIT ?1",
                    )
                    .map_err(|e| e.to_string())?;
                let rows = stmt
                    .query_map(params![scan_limit], |r| {
                        Ok(json!({
                            "conversation_id": r.get::<_, String>(0)?,
                            "payload_json": r.get::<_, String>(1)?,
                        }))
                    })
                    .map_err(|e| e.to_string())?;
                let mut list = Vec::new();
                for r in rows {
                    list.push(r.map_err(|e| e.to_string())?);
                }
                Ok(json!({ "rows": list }))
            }
            "cache.topics.list" => {
                drop(conn);
                let scan_limit = payload
                    .get("scanLimit")
                    .and_then(Value::as_i64)
                    .unwrap_or(1000);
                let bundle = self.list_topic_candidate_bundle(db_path, scan_limit)?;
                let topic_rows: Vec<Value> = bundle
                    .topic_rows
                    .into_iter()
                    .map(|(conversation_id, payload_json)| {
                        json!({
                            "conversation_id": conversation_id,
                            "payload_json": payload_json,
                        })
                    })
                    .collect();
                let root_rows: Vec<Value> = bundle
                    .root_rows
                    .into_iter()
                    .map(|(conversation_id, payload_json)| {
                        json!({
                            "conversation_id": conversation_id,
                            "payload_json": payload_json,
                        })
                    })
                    .collect();

                Ok(json!({
                    "rows": topic_rows,
                    "rootRows": root_rows,
                    "conversations": bundle.conversation_payloads,
                }))
            }
            "cache.messages.listLatestPreviews" => {
                drop(conn);
                let cid = payload.get("conversationId").and_then(Value::as_str);
                let list: Vec<Value> = self
                    .list_latest_message_previews(db_path, cid)?
                    .into_iter()
                    .map(|(conversation_id, payload_json)| {
                        json!({
                            "conversation_id": conversation_id,
                            "payload_json": payload_json,
                        })
                    })
                    .collect();
                Ok(json!({ "rows": list }))
            }
            other => Err(format!("unknown lark cache action: {other}")),
        }
    }
}

fn req_str<'a>(v: &'a Value, key: &str) -> Result<&'a str, String> {
    v.get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| format!("missing required string '{key}'"))
}
