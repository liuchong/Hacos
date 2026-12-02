//! Single-writer SQLite WAL persistence for sessions, messages, approvals, questions, and workspaces.

use std::path::Path;
use std::sync::Mutex as StdMutex;
use std::time::{SystemTime, UNIX_EPOCH};

use domain_proto::generated_api::{SessionInfo, WorkspaceInfo};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

use crate::telemetry::ContextTelemetrySnapshot;

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("SQLite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("serialization error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("store lock poisoned")]
    Lock,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionMessageRecord {
    pub id: String,
    pub session_id: String,
    pub role: String,
    pub content: String,
    pub meta: Value,
    pub created_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PermissionRecord {
    pub id: String,
    pub session_id: String,
    pub tool_name: String,
    pub scope: String,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub created_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_at: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuestionRecord {
    pub id: String,
    pub session_id: String,
    pub prompt: String,
    pub options: Vec<String>,
    pub answers: Vec<String>,
    pub status: String,
    pub created_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_at: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CronJobRecord {
    pub id: String,
    pub title: String,
    pub schedule: String,
    pub prompt: String,
    pub workspace_id: String,
    pub enabled: bool,
    pub last_run_at: i64,
}

pub fn now_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

pub struct WorkspaceStore {
    conn: StdMutex<Connection>,
}

impl WorkspaceStore {
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(path)?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        let store = Self {
            conn: StdMutex::new(conn),
        };
        store.init_schema()?;
        Ok(store)
    }

    pub fn open_in_memory() -> Result<Self, StoreError> {
        let conn = Connection::open_in_memory()?;
        let store = Self {
            conn: StdMutex::new(conn),
        };
        store.init_schema()?;
        Ok(store)
    }

    fn init_schema(&self) -> Result<(), StoreError> {
        let guard = self.conn.lock().map_err(|_| StoreError::Lock)?;
        guard.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS workspaces (
                id TEXT PRIMARY KEY,
                root_path TEXT NOT NULL UNIQUE,
                name TEXT NOT NULL,
                is_git INTEGER NOT NULL,
                branch TEXT,
                updated_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS sessions (
                id TEXT PRIMARY KEY,
                workspace_id TEXT NOT NULL,
                title TEXT,
                role TEXT NOT NULL,
                mode TEXT NOT NULL,
                status TEXT NOT NULL,
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS messages (
                id TEXT PRIMARY KEY,
                session_id TEXT NOT NULL,
                role TEXT NOT NULL,
                content TEXT NOT NULL,
                meta_json TEXT NOT NULL,
                created_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS permissions (
                id TEXT PRIMARY KEY,
                session_id TEXT NOT NULL,
                tool_name TEXT NOT NULL,
                scope TEXT NOT NULL,
                status TEXT NOT NULL,
                decision TEXT,
                reason TEXT,
                created_at INTEGER NOT NULL,
                resolved_at INTEGER
            );
            CREATE TABLE IF NOT EXISTS questions (
                id TEXT PRIMARY KEY,
                session_id TEXT NOT NULL,
                prompt TEXT NOT NULL,
                options_json TEXT NOT NULL,
                answers_json TEXT NOT NULL,
                status TEXT NOT NULL,
                created_at INTEGER NOT NULL,
                resolved_at INTEGER
            );
            CREATE TABLE IF NOT EXISTS context_telemetry (
                session_id TEXT PRIMARY KEY,
                snapshot_json TEXT NOT NULL,
                updated_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS cron_jobs (
                id TEXT PRIMARY KEY,
                title TEXT NOT NULL,
                schedule TEXT NOT NULL,
                prompt TEXT NOT NULL,
                workspace_id TEXT NOT NULL,
                enabled INTEGER NOT NULL,
                last_run_at INTEGER NOT NULL
            );
            ",
        )?;
        Ok(())
    }

    pub fn upsert_workspace(&self, ws: &WorkspaceInfo) -> Result<(), StoreError> {
        let guard = self.conn.lock().map_err(|_| StoreError::Lock)?;
        guard.execute(
            "INSERT INTO workspaces (id, root_path, name, is_git, branch, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(id) DO UPDATE SET
               root_path = excluded.root_path,
               name = excluded.name,
               is_git = excluded.is_git,
               branch = excluded.branch,
               updated_at = excluded.updated_at",
            params![
                ws.id,
                ws.root_path,
                ws.name,
                if ws.is_git { 1i64 } else { 0i64 },
                ws.branch,
                now_unix_ms()
            ],
        )?;
        Ok(())
    }

    pub fn list_workspaces(&self) -> Result<Vec<WorkspaceInfo>, StoreError> {
        let guard = self.conn.lock().map_err(|_| StoreError::Lock)?;
        let mut stmt = guard.prepare(
            "SELECT id, root_path, name, is_git, branch FROM workspaces ORDER BY updated_at DESC",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(WorkspaceInfo {
                id: row.get(0)?,
                root_path: row.get(1)?,
                name: row.get(2)?,
                is_git: row.get::<_, i64>(3)? != 0,
                branch: row.get(4)?,
            })
        })?;
        rows.collect::<Result<Vec<_>, _>>().map_err(StoreError::Sqlite)
    }

    pub fn insert_session(&self, s: &SessionInfo) -> Result<(), StoreError> {
        let guard = self.conn.lock().map_err(|_| StoreError::Lock)?;
        guard.execute(
            "INSERT INTO sessions (id, workspace_id, title, role, mode, status, created_at, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT(id) DO UPDATE SET
               workspace_id = excluded.workspace_id,
               title = excluded.title,
               role = excluded.role,
               mode = excluded.mode,
               status = excluded.status,
               updated_at = excluded.updated_at",
            params![s.id, s.workspace_id, s.title, s.role, s.mode, s.status, s.created_at, s.updated_at],
        )?;
        Ok(())
    }

    pub fn update_session_status(&self, id: &str, status: &str) -> Result<(), StoreError> {
        let guard = self.conn.lock().map_err(|_| StoreError::Lock)?;
        guard.execute(
            "UPDATE sessions SET status = ?2, updated_at = ?3 WHERE id = ?1",
            params![id, status, now_unix_ms()],
        )?;
        Ok(())
    }

    pub fn get_session(&self, id: &str) -> Result<Option<SessionInfo>, StoreError> {
        let guard = self.conn.lock().map_err(|_| StoreError::Lock)?;
        guard
            .query_row(
                "SELECT id, workspace_id, title, role, mode, status, created_at, updated_at
                 FROM sessions WHERE id = ?1",
                params![id],
                |row| {
                    Ok(SessionInfo {
                        id: row.get(0)?,
                        workspace_id: row.get(1)?,
                        title: row.get(2)?,
                        role: row.get(3)?,
                        mode: row.get(4)?,
                        status: row.get(5)?,
                        created_at: row.get(6)?,
                        updated_at: row.get(7)?,
                    })
                },
            )
            .optional()
            .map_err(StoreError::Sqlite)
    }

    pub fn list_sessions(&self) -> Result<Vec<SessionInfo>, StoreError> {
        let guard = self.conn.lock().map_err(|_| StoreError::Lock)?;
        let mut stmt = guard.prepare(
            "SELECT id, workspace_id, title, role, mode, status, created_at, updated_at
             FROM sessions ORDER BY updated_at DESC, created_at DESC",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(SessionInfo {
                id: row.get(0)?,
                workspace_id: row.get(1)?,
                title: row.get(2)?,
                role: row.get(3)?,
                mode: row.get(4)?,
                status: row.get(5)?,
                created_at: row.get(6)?,
                updated_at: row.get(7)?,
            })
        })?;
        rows.collect::<Result<Vec<_>, _>>().map_err(StoreError::Sqlite)
    }

    pub fn append_message(&self, msg: &SessionMessageRecord) -> Result<(), StoreError> {
        let guard = self.conn.lock().map_err(|_| StoreError::Lock)?;
        let meta_json = serde_json::to_string(&msg.meta)?;
        guard.execute(
            "INSERT INTO messages (id, session_id, role, content, meta_json, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![msg.id, msg.session_id, msg.role, msg.content, meta_json, msg.created_at],
        )?;
        Ok(())
    }

    pub fn list_messages(&self, session_id: &str) -> Result<Vec<SessionMessageRecord>, StoreError> {
        let guard = self.conn.lock().map_err(|_| StoreError::Lock)?;
        let mut stmt = guard.prepare(
            "SELECT id, session_id, role, content, meta_json, created_at
             FROM messages WHERE session_id = ?1 ORDER BY created_at ASC",
        )?;
        let rows = stmt.query_map(params![session_id], |row| {
            let meta_raw: String = row.get(4)?;
            let meta = serde_json::from_str(&meta_raw).unwrap_or(Value::Null);
            Ok(SessionMessageRecord {
                id: row.get(0)?,
                session_id: row.get(1)?,
                role: row.get(2)?,
                content: row.get(3)?,
                meta,
                created_at: row.get(5)?,
            })
        })?;
        rows.collect::<Result<Vec<_>, _>>().map_err(StoreError::Sqlite)
    }

    pub fn upsert_permission(&self, p: &PermissionRecord) -> Result<(), StoreError> {
        let guard = self.conn.lock().map_err(|_| StoreError::Lock)?;
        guard.execute(
            "INSERT INTO permissions (id, session_id, tool_name, scope, status, decision, reason, created_at, resolved_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(id) DO UPDATE SET
               status = excluded.status,
               decision = excluded.decision,
               reason = excluded.reason,
               resolved_at = excluded.resolved_at",
            params![
                p.id,
                p.session_id,
                p.tool_name,
                p.scope,
                p.status,
                p.decision,
                p.reason,
                p.created_at,
                p.resolved_at
            ],
        )?;
        Ok(())
    }

    pub fn list_permissions(&self, session_id: &str) -> Result<Vec<PermissionRecord>, StoreError> {
        let guard = self.conn.lock().map_err(|_| StoreError::Lock)?;
        let mut stmt = guard.prepare(
            "SELECT id, session_id, tool_name, scope, status, decision, reason, created_at, resolved_at
             FROM permissions WHERE session_id = ?1 ORDER BY created_at ASC",
        )?;
        let rows = stmt.query_map(params![session_id], |row| {
            Ok(PermissionRecord {
                id: row.get(0)?,
                session_id: row.get(1)?,
                tool_name: row.get(2)?,
                scope: row.get(3)?,
                status: row.get(4)?,
                decision: row.get(5)?,
                reason: row.get(6)?,
                created_at: row.get(7)?,
                resolved_at: row.get(8)?,
            })
        })?;
        rows.collect::<Result<Vec<_>, _>>().map_err(StoreError::Sqlite)
    }

    pub fn upsert_question(&self, q: &QuestionRecord) -> Result<(), StoreError> {
        let guard = self.conn.lock().map_err(|_| StoreError::Lock)?;
        let options_json = serde_json::to_string(&q.options)?;
        let answers_json = serde_json::to_string(&q.answers)?;
        guard.execute(
            "INSERT INTO questions (id, session_id, prompt, options_json, answers_json, status, created_at, resolved_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT(id) DO UPDATE SET
               answers_json = excluded.answers_json,
               status = excluded.status,
               resolved_at = excluded.resolved_at",
            params![
                q.id,
                q.session_id,
                q.prompt,
                options_json,
                answers_json,
                q.status,
                q.created_at,
                q.resolved_at
            ],
        )?;
        Ok(())
    }

    pub fn list_questions(&self, session_id: &str) -> Result<Vec<QuestionRecord>, StoreError> {
        let guard = self.conn.lock().map_err(|_| StoreError::Lock)?;
        let mut stmt = guard.prepare(
            "SELECT id, session_id, prompt, options_json, answers_json, status, created_at, resolved_at
             FROM questions WHERE session_id = ?1 ORDER BY created_at ASC",
        )?;
        let rows = stmt.query_map(params![session_id], |row| {
            let opt_raw: String = row.get(3)?;
            let ans_raw: String = row.get(4)?;
            Ok(QuestionRecord {
                id: row.get(0)?,
                session_id: row.get(1)?,
                prompt: row.get(2)?,
                options: serde_json::from_str(&opt_raw).unwrap_or_default(),
                answers: serde_json::from_str(&ans_raw).unwrap_or_default(),
                status: row.get(5)?,
                created_at: row.get(6)?,
                resolved_at: row.get(7)?,
            })
        })?;
        rows.collect::<Result<Vec<_>, _>>().map_err(StoreError::Sqlite)
    }

    pub fn save_telemetry(&self, snap: &ContextTelemetrySnapshot) -> Result<(), StoreError> {
        let guard = self.conn.lock().map_err(|_| StoreError::Lock)?;
        let json = serde_json::to_string(snap)?;
        guard.execute(
            "INSERT INTO context_telemetry (session_id, snapshot_json, updated_at)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(session_id) DO UPDATE SET
               snapshot_json = excluded.snapshot_json,
               updated_at = excluded.updated_at",
            params![snap.session_id, json, now_unix_ms()],
        )?;
        Ok(())
    }

    pub fn get_telemetry(&self, session_id: &str) -> Result<Option<ContextTelemetrySnapshot>, StoreError> {
        let guard = self.conn.lock().map_err(|_| StoreError::Lock)?;
        let raw: Option<String> = guard
            .query_row(
                "SELECT snapshot_json FROM context_telemetry WHERE session_id = ?1",
                params![session_id],
                |row| row.get(0),
            )
            .optional()?;
        raw.map(|s| serde_json::from_str(&s).map_err(StoreError::Json))
            .transpose()
    }

    pub fn upsert_cron_job(&self, job: &CronJobRecord) -> Result<(), StoreError> {
        let guard = self.conn.lock().map_err(|_| StoreError::Lock)?;
        guard.execute(
            "INSERT INTO cron_jobs (id, title, schedule, prompt, workspace_id, enabled, last_run_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(id) DO UPDATE SET
               title = excluded.title,
               schedule = excluded.schedule,
               prompt = excluded.prompt,
               workspace_id = excluded.workspace_id,
               enabled = excluded.enabled,
               last_run_at = excluded.last_run_at",
            params![
                job.id,
                job.title,
                job.schedule,
                job.prompt,
                job.workspace_id,
                if job.enabled { 1i64 } else { 0i64 },
                job.last_run_at
            ],
        )?;
        Ok(())
    }

    pub fn list_cron_jobs(&self) -> Result<Vec<CronJobRecord>, StoreError> {
        let guard = self.conn.lock().map_err(|_| StoreError::Lock)?;
        let mut stmt = guard.prepare(
            "SELECT id, title, schedule, prompt, workspace_id, enabled, last_run_at
             FROM cron_jobs ORDER BY id ASC",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(CronJobRecord {
                id: row.get(0)?,
                title: row.get(1)?,
                schedule: row.get(2)?,
                prompt: row.get(3)?,
                workspace_id: row.get(4)?,
                enabled: row.get::<_, i64>(5)? != 0,
                last_run_at: row.get(6)?,
            })
        })?;
        rows.collect::<Result<Vec<_>, _>>().map_err(StoreError::Sqlite)
    }
}
