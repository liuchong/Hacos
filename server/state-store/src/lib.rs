mod database;
pub use database::{DatabaseError, StateDatabase};

mod migrations;

use chrono::{DateTime, Duration, SecondsFormat, Utc};
use wire_protocol::redaction::{detect_high_risk_secret, redact_sensitive};
use wire_protocol::types::{
    AckDecision, AckRecord, ActorKind, ActorRecord, ActorState, ArtifactRecord, BroadcastRecord,
    BroadcastState, CollabEvent, HandoffRecord, HandoffState, ImBridgeBindingRecord, ProcessRecord,
    ProcessStepRecord, ProcessStepStatus, PushSubscriptionRecord, TeamRecord, TunnelPairingRecord,
    TunnelRouteRecord, Visibility,
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::path::Path;
use std::sync::{Arc, Mutex};
use thiserror::Error;
use uuid::Uuid;

pub const DEFAULT_TEAM_ID: &str = "team_default";
pub const DEFAULT_TEAM_SLUG: &str = "default";

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("database error: {0}")]
    Db(#[from] rusqlite::Error),
    #[error("serialization error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("unauthorized: {0}")]
    Unauthorized(String),
    #[error("forbidden: {0}")]
    Forbidden(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("conflict: {0}")]
    Conflict(String),
    #[error("invalid input: {0}")]
    InvalidInput(String),
}

pub type StoreResult<T> = Result<T, StoreError>;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AuthContext {
    pub token_id: String,
    pub user_id: String,
    pub team_id: String,
    pub is_admin: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TokenMetadata {
    pub token_id: String,
    pub user_id: String,
    pub team_id: String,
    pub label: String,
    pub is_admin: bool,
    pub created_at: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct IssueTokenInput {
    pub user_id: String,
    pub team_id: Option<String>,
    pub label: String,
    #[serde(default)]
    pub is_admin: bool,
}

#[derive(Clone, Debug, Deserialize)]
pub struct RegisterActorInput {
    pub actor_id: Option<String>,
    pub kind: ActorKind,
    pub display_name: String,
    pub provider: Option<String>,
    #[serde(default)]
    pub capabilities: Vec<String>,
    pub current_task: Option<String>,
    pub heartbeat_ttl_sec: Option<i64>,
    pub state: Option<ActorState>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct HeartbeatActorInput {
    pub actor_id: String,
    pub state: Option<ActorState>,
    pub current_task: Option<String>,
    pub heartbeat_ttl_sec: Option<i64>,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct DiscoverActorsFilter {
    pub team_id: Option<String>,
    pub kind: Option<ActorKind>,
    pub state: Option<ActorState>,
    pub capability: Option<String>,
    pub query: Option<String>,
    #[serde(default)]
    pub include_offline: bool,
}

#[derive(Clone, Debug, Deserialize)]
pub struct CreateBroadcastInput {
    pub from_actor: String,
    pub title: String,
    pub summary: String,
    #[serde(default)]
    pub required_capabilities: Vec<String>,
    pub lease_ttl_sec: Option<i64>,
    pub im_chat_id: Option<String>,
    pub im_message_id: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ClaimBroadcastInput {
    pub broadcast_id: String,
    pub actor_id: String,
    pub lease_ttl_sec: Option<i64>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct UpsertProcessInput {
    pub process_id: Option<String>,
    pub owner_actor: String,
    pub title: String,
    pub summary: String,
    pub visibility: Visibility,
    pub state: String,
    #[serde(default)]
    pub participant_actors: Vec<String>,
    pub step_title: Option<String>,
    pub step_detail: Option<String>,
    pub step_status: Option<ProcessStepStatus>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct AppendProcessStepInput {
    pub process_id: String,
    pub actor_id: String,
    pub title: String,
    pub detail: Option<String>,
    pub status: ProcessStepStatus,
    pub state: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct UploadArtifactInput {
    pub owner_actor: String,
    pub kind: String,
    pub title: String,
    pub content_type: Option<String>,
    pub visibility: Visibility,
    #[serde(default)]
    pub participant_actors: Vec<String>,
    pub body: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct CreateHandoffInput {
    pub from_actor: String,
    pub to_actor: Option<String>,
    pub title: String,
    pub summary: String,
    pub visibility: Visibility,
    #[serde(default)]
    pub participant_actors: Vec<String>,
    pub repo_hint: Option<String>,
    pub branch_hint: Option<String>,
    pub patch_artifact_id: Option<String>,
    pub process_id: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct AcceptHandoffInput {
    pub handoff_id: String,
    pub actor_id: String,
    pub note: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct CreateAckInput {
    pub target_kind: String,
    pub target_id: String,
    pub actor_id: String,
    pub decision: AckDecision,
    pub note: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct UpsertTunnelRouteInput {
    pub route_id: String,
    pub node_name: Option<String>,
    pub device_id: Option<String>,
    #[serde(default)]
    pub capabilities: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct CreateTunnelPairingInput {
    pub route_id: String,
    pub ttl_sec: Option<i64>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct RegisterPushSubscriptionInput {
    pub route_id: Option<String>,
    pub channel: String,
    pub endpoint: String,
    pub token_or_keys_json: String,
    pub device_label: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct UpsertImBridgeBindingInput {
    pub channel: String,
    pub conversation_id: String,
    pub route_id: String,
    pub enabled: Option<bool>,
}

#[derive(Clone)]
pub struct CollabStore {
    conn: Arc<Mutex<Connection>>,
}

impl CollabStore {
    pub fn open_in_memory() -> StoreResult<Self> {
        let conn = Connection::open_in_memory()?;
        migrations::apply_migrations(&conn)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    pub fn open_file(path: &Path) -> StoreResult<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|err| StoreError::InvalidInput(format!("create db dir: {err}")))?;
        }
        let conn = Connection::open(path)?;
        migrations::apply_migrations(&conn)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    fn lock(&self) -> StoreResult<std::sync::MutexGuard<'_, Connection>> {
        self.conn
            .lock()
            .map_err(|_| StoreError::InvalidInput("database mutex poisoned".to_owned()))
    }

    /// Seeds the default team and optional bootstrap admin token.
    pub fn seed_defaults(&self, bootstrap_token: Option<&str>) -> StoreResult<()> {
        let conn = self.lock()?;
        let now = now_iso();
        conn.execute(
            "INSERT OR IGNORE INTO teams (team_id, name, slug, created_by, created_at) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![DEFAULT_TEAM_ID, "Default Team", DEFAULT_TEAM_SLUG, "system", now],
        )?;
        conn.execute(
            "INSERT OR IGNORE INTO team_members (team_id, user_id, role, joined_at) VALUES (?1, ?2, ?3, ?4)",
            params![DEFAULT_TEAM_ID, "system-admin", "admin", now],
        )?;

        if let Some(raw) = bootstrap_token.map(str::trim).filter(|s| !s.is_empty()) {
            let hash = hash_token(raw);
            let exists: Option<String> = conn
                .query_row(
                    "SELECT token_id FROM tokens WHERE token_hash = ?1",
                    params![hash],
                    |row| row.get(0),
                )
                .optional()?;
            if exists.is_none() {
                conn.execute(
                    "INSERT INTO tokens (token_hash, token_id, user_id, team_id, label, is_admin, created_at) VALUES (?1, ?2, ?3, ?4, ?5, 1, ?6)",
                    params![
                        hash,
                        short_id("tok"),
                        "system-admin",
                        DEFAULT_TEAM_ID,
                        "bootstrap-admin",
                        now,
                    ],
                )?;
            }
        }
        Ok(())
    }

    pub fn verify_token(&self, raw_token: &str) -> StoreResult<AuthContext> {
        let trimmed = raw_token.trim();
        if trimmed.is_empty() {
            return Err(StoreError::Unauthorized("empty bearer token".to_owned()));
        }
        let hash = hash_token(trimmed);
        let conn = self.lock()?;
        let row = conn
            .query_row(
                "SELECT token_id, user_id, team_id, is_admin FROM tokens WHERE token_hash = ?1 AND revoked_at IS NULL",
                params![hash],
                |r| {
                    Ok(AuthContext {
                        token_id: r.get(0)?,
                        user_id: r.get(1)?,
                        team_id: r.get(2)?,
                        is_admin: r.get::<_, i64>(3)? != 0,
                    })
                },
            )
            .optional()?;
        row.ok_or_else(|| StoreError::Unauthorized("invalid or revoked token".to_owned()))
    }

    pub fn issue_token(
        &self,
        auth: &AuthContext,
        input: IssueTokenInput,
    ) -> StoreResult<(String, TokenMetadata)> {
        if !auth.is_admin {
            return Err(StoreError::Forbidden(
                "only admin tokens can issue new personal access tokens".to_owned(),
            ));
        }
        let team_id = input
            .team_id
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| auth.team_id.clone());
        let user_id = input.user_id.trim().to_owned();
        let label = input.label.trim().to_owned();
        if user_id.is_empty() || label.is_empty() {
            return Err(StoreError::InvalidInput(
                "user_id and label are required".to_owned(),
            ));
        }

        let conn = self.lock()?;
        let team_exists: Option<String> = conn
            .query_row(
                "SELECT team_id FROM teams WHERE team_id = ?1",
                params![team_id],
                |r| r.get(0),
            )
            .optional()?;
        if team_exists.is_none() {
            return Err(StoreError::NotFound(format!("unknown team: {team_id}")));
        }

        let raw_token = format!("iap_{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
        let token_hash = hash_token(&raw_token);
        let token_id = short_id("tok");
        let now = now_iso();

        conn.execute(
            "INSERT OR IGNORE INTO team_members (team_id, user_id, role, joined_at) VALUES (?1, ?2, ?3, ?4)",
            params![team_id, user_id, if input.is_admin { "admin" } else { "member" }, now],
        )?;
        conn.execute(
            "INSERT INTO tokens (token_hash, token_id, user_id, team_id, label, is_admin, created_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                token_hash,
                token_id,
                user_id,
                team_id,
                label,
                if input.is_admin { 1 } else { 0 },
                now,
            ],
        )?;

        Ok((
            raw_token,
            TokenMetadata {
                token_id,
                user_id,
                team_id,
                label,
                is_admin: input.is_admin,
                created_at: now,
            },
        ))
    }

    pub fn create_team(
        &self,
        auth: &AuthContext,
        name: &str,
        slug: &str,
    ) -> StoreResult<TeamRecord> {
        let name = name.trim();
        let slug = slug.trim();
        if name.is_empty() || slug.is_empty() {
            return Err(StoreError::InvalidInput(
                "team name and slug are required".to_owned(),
            ));
        }
        let conn = self.lock()?;
        let now = now_iso();
        let team_id = short_id("team");
        conn.execute(
            "INSERT INTO teams (team_id, name, slug, created_by, created_at) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![team_id, name, slug, auth.user_id, now],
        )
        .map_err(|err| match err {
            rusqlite::Error::SqliteFailure(_, _) => {
                StoreError::Conflict(format!("team slug already exists: {slug}"))
            }
            other => StoreError::Db(other),
        })?;
        conn.execute(
            "INSERT OR IGNORE INTO team_members (team_id, user_id, role, joined_at) VALUES (?1, ?2, 'admin', ?3)",
            params![team_id, auth.user_id, now],
        )?;
        Ok(TeamRecord {
            team_id,
            name: name.to_owned(),
            slug: slug.to_owned(),
            created_by: auth.user_id.clone(),
            created_at: now,
        })
    }

    pub fn list_teams(&self, auth: &AuthContext) -> StoreResult<Vec<TeamRecord>> {
        let conn = self.lock()?;
        let mut stmt = if auth.is_admin {
            conn.prepare(
                "SELECT team_id, name, slug, created_by, created_at FROM teams ORDER BY created_at ASC",
            )?
        } else {
            conn.prepare(
                "SELECT t.team_id, t.name, t.slug, t.created_by, t.created_at FROM teams t INNER JOIN team_members m ON t.team_id = m.team_id WHERE m.user_id = ?1 ORDER BY t.created_at ASC",
            )?
        };
        let rows = if auth.is_admin {
            stmt.query_map([], map_team_row)?
        } else {
            stmt.query_map(params![auth.user_id], map_team_row)?
        };
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    pub fn register_actor(
        &self,
        auth: &AuthContext,
        input: RegisterActorInput,
    ) -> StoreResult<(ActorRecord, CollabEvent)> {
        let display_name = sanitize_non_secret_text("display_name", &input.display_name)?;
        if display_name.is_empty() {
            return Err(StoreError::InvalidInput(
                "display_name cannot be empty".to_owned(),
            ));
        }
        let actor_id = input
            .actor_id
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| short_id("act"));
        let ttl = input.heartbeat_ttl_sec.unwrap_or(90).clamp(15, 3600);
        let now = Utc::now();
        let now_str = format_iso(now);
        let lease_expires_at = format_iso(now + Duration::seconds(ttl));
        let state = input.state.unwrap_or(ActorState::Idle);
        let current_task = match input.current_task {
            Some(t) => Some(sanitize_non_secret_text("current_task", &t)?),
            None => None,
        };
        let capabilities: Vec<String> = input
            .capabilities
            .into_iter()
            .map(|c| c.trim().to_owned())
            .filter(|c| !c.is_empty())
            .collect();
        let cap_json = serde_json::to_string(&capabilities)?;

        let conn = self.lock()?;
        if let Some(existing_team) = conn
            .query_row(
                "SELECT team_id FROM actors WHERE actor_id = ?1",
                params![actor_id],
                |r| r.get::<_, String>(0),
            )
            .optional()?
            && existing_team != auth.team_id
            && !auth.is_admin
        {
            return Err(StoreError::Forbidden(
                "cannot update actor in another team".to_owned(),
            ));
        }

        conn.execute(
            r#"
            INSERT INTO actors (
                actor_id, team_id, owner_user_id, kind, display_name, provider,
                state, capabilities_json, current_task, heartbeat_ttl_sec, lease_expires_at, updated_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
            ON CONFLICT(actor_id) DO UPDATE SET
                kind = excluded.kind,
                display_name = excluded.display_name,
                provider = excluded.provider,
                state = excluded.state,
                capabilities_json = excluded.capabilities_json,
                current_task = excluded.current_task,
                heartbeat_ttl_sec = excluded.heartbeat_ttl_sec,
                lease_expires_at = excluded.lease_expires_at,
                updated_at = excluded.updated_at
            "#,
            params![
                actor_id,
                auth.team_id,
                auth.user_id,
                input.kind.as_str(),
                display_name,
                input.provider,
                state.as_str(),
                cap_json,
                current_task,
                ttl,
                lease_expires_at,
                now_str,
            ],
        )?;

        let record = ActorRecord {
            actor_id: actor_id.clone(),
            team_id: auth.team_id.clone(),
            owner_user_id: auth.user_id.clone(),
            kind: input.kind,
            display_name,
            provider: input.provider,
            state,
            capabilities,
            current_task,
            heartbeat_ttl_sec: ttl,
            lease_expires_at,
            updated_at: now_str,
        };
        let ev = record_event(
            &conn,
            "actor.registered",
            &auth.team_id,
            Some(&actor_id),
            &actor_id,
            serde_json::to_value(&record)?,
        )?;
        Ok((record, ev))
    }

    pub fn heartbeat_actor(
        &self,
        auth: &AuthContext,
        input: HeartbeatActorInput,
    ) -> StoreResult<(ActorRecord, CollabEvent)> {
        let conn = self.lock()?;
        let mut actor = load_actor(&conn, &input.actor_id)?;
        if actor.team_id != auth.team_id && !auth.is_admin {
            return Err(StoreError::Forbidden(
                "cannot update actor outside your team".to_owned(),
            ));
        }

        let ttl = input
            .heartbeat_ttl_sec
            .unwrap_or(actor.heartbeat_ttl_sec)
            .clamp(15, 3600);
        let state = input.state.unwrap_or(actor.state);
        let current_task = match input.current_task {
            Some(task) => {
                let clean = sanitize_non_secret_text("current_task", &task)?;
                if clean.is_empty() { None } else { Some(clean) }
            }
            None => actor.current_task.clone(),
        };
        let now = Utc::now();
        let now_str = format_iso(now);
        let lease_expires_at = format_iso(now + Duration::seconds(ttl));

        conn.execute(
            "UPDATE actors SET state = ?1, current_task = ?2, heartbeat_ttl_sec = ?3, lease_expires_at = ?4, updated_at = ?5 WHERE actor_id = ?6",
            params![
                state.as_str(),
                current_task,
                ttl,
                lease_expires_at,
                now_str,
                actor.actor_id,
            ],
        )?;
        actor.state = state;
        actor.current_task = current_task;
        actor.heartbeat_ttl_sec = ttl;
        actor.lease_expires_at = lease_expires_at;
        actor.updated_at = now_str;

        let ev = record_event(
            &conn,
            "actor.presence",
            &actor.team_id,
            Some(&actor.actor_id),
            &actor.actor_id,
            serde_json::to_value(&actor)?,
        )?;
        Ok((actor, ev))
    }

    pub fn discover_actors(
        &self,
        auth: &AuthContext,
        filter: DiscoverActorsFilter,
    ) -> StoreResult<Vec<ActorRecord>> {
        let team_id = filter.team_id.unwrap_or_else(|| auth.team_id.clone());
        if team_id != auth.team_id && !auth.is_admin {
            return Err(StoreError::Forbidden(
                "cannot discover actors outside your team".to_owned(),
            ));
        }
        let conn = self.lock()?;
        let mut stmt = conn.prepare(
            "SELECT actor_id, team_id, owner_user_id, kind, display_name, provider, state, capabilities_json, current_task, heartbeat_ttl_sec, lease_expires_at, updated_at FROM actors WHERE team_id = ?1 ORDER BY updated_at DESC",
        )?;
        let rows = stmt.query_map(params![team_id], map_actor_row)?;
        let query_lower = filter.query.map(|q| q.trim().to_lowercase());
        let cap_lower = filter.capability.map(|c| c.trim().to_lowercase());

        let mut out = Vec::new();
        for item in rows {
            let actor = item?;
            if !filter.include_offline && actor.state == ActorState::Offline {
                continue;
            }
            if let Some(kind) = filter.kind
                && actor.kind != kind
            {
                continue;
            }
            if let Some(state) = filter.state
                && actor.state != state
            {
                continue;
            }
            if let Some(ref cap) = cap_lower
                && !actor
                    .capabilities
                    .iter()
                    .any(|c| c.to_lowercase().contains(cap))
            {
                continue;
            }
            if let Some(ref q) = query_lower
                && !q.is_empty()
            {
                let hay = format!(
                    "{} {} {} {}",
                    actor.actor_id,
                    actor.display_name,
                    actor.provider.as_deref().unwrap_or(""),
                    actor.current_task.as_deref().unwrap_or("")
                )
                .to_lowercase();
                if !hay.contains(q) {
                    continue;
                }
            }
            out.push(actor);
        }
        Ok(out)
    }

    pub fn create_broadcast(
        &self,
        auth: &AuthContext,
        input: CreateBroadcastInput,
    ) -> StoreResult<(BroadcastRecord, CollabEvent)> {
        let title = sanitize_non_secret_text("title", &input.title)?;
        let summary = sanitize_non_secret_text("summary", &input.summary)?;
        if title.is_empty() {
            return Err(StoreError::InvalidInput("title is required".to_owned()));
        }
        let conn = self.lock()?;
        ensure_actor_in_team(&conn, &input.from_actor, &auth.team_id)?;

        let broadcast_id = short_id("brd");
        let now = Utc::now();
        let now_str = format_iso(now);
        let lease_expires_at = input
            .lease_ttl_sec
            .map(|ttl| format_iso(now + Duration::seconds(ttl.clamp(30, 86_400))));
        let req_caps: Vec<String> = input
            .required_capabilities
            .into_iter()
            .map(|c| c.trim().to_owned())
            .filter(|c| !c.is_empty())
            .collect();
        let caps_json = serde_json::to_string(&req_caps)?;

        conn.execute(
            r#"
            INSERT INTO broadcasts (
                broadcast_id, team_id, from_actor, title, summary, required_capabilities_json,
                state, claimed_by, lease_expires_at, im_chat_id, im_message_id, created_at, updated_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'open', NULL, ?7, ?8, ?9, ?10, ?11)
            "#,
            params![
                broadcast_id,
                auth.team_id,
                input.from_actor,
                title,
                summary,
                caps_json,
                lease_expires_at,
                input.im_chat_id,
                input.im_message_id,
                now_str,
                now_str,
            ],
        )?;

        let record = BroadcastRecord {
            broadcast_id: broadcast_id.clone(),
            team_id: auth.team_id.clone(),
            from_actor: input.from_actor,
            title,
            summary,
            required_capabilities: req_caps,
            state: BroadcastState::Open,
            claimed_by: None,
            lease_expires_at,
            im_chat_id: input.im_chat_id,
            im_message_id: input.im_message_id,
            created_at: now_str.clone(),
            updated_at: now_str,
        };
        let ev = record_event(
            &conn,
            "broadcast.created",
            &auth.team_id,
            Some(&record.from_actor),
            &broadcast_id,
            serde_json::to_value(&record)?,
        )?;
        Ok((record, ev))
    }

    pub fn list_broadcasts(
        &self,
        auth: &AuthContext,
        state_filter: Option<BroadcastState>,
    ) -> StoreResult<Vec<BroadcastRecord>> {
        let conn = self.lock()?;
        let mut stmt = conn.prepare(
            "SELECT broadcast_id, team_id, from_actor, title, summary, required_capabilities_json, state, claimed_by, lease_expires_at, im_chat_id, im_message_id, created_at, updated_at FROM broadcasts WHERE team_id = ?1 ORDER BY updated_at DESC",
        )?;
        let rows = stmt.query_map(params![auth.team_id], map_broadcast_row)?;
        let mut out = Vec::new();
        for item in rows {
            let b = item?;
            if let Some(st) = state_filter
                && b.state != st
            {
                continue;
            }
            out.push(b);
        }
        Ok(out)
    }

    pub fn claim_broadcast(
        &self,
        auth: &AuthContext,
        input: ClaimBroadcastInput,
    ) -> StoreResult<(BroadcastRecord, CollabEvent)> {
        let conn = self.lock()?;
        ensure_actor_in_team(&conn, &input.actor_id, &auth.team_id)?;

        let ttl = input.lease_ttl_sec.unwrap_or(600).clamp(30, 86_400);
        let now = Utc::now();
        let now_str = format_iso(now);
        let lease_expires_at = format_iso(now + Duration::seconds(ttl));

        let updated = conn.execute(
            "UPDATE broadcasts SET state = 'claimed', claimed_by = ?1, lease_expires_at = ?2, updated_at = ?3 WHERE broadcast_id = ?4 AND team_id = ?5 AND state = 'open'",
            params![
                input.actor_id,
                lease_expires_at,
                now_str,
                input.broadcast_id,
                auth.team_id,
            ],
        )?;

        if updated == 0 {
            let current = load_broadcast(&conn, &input.broadcast_id)?;
            if current.team_id != auth.team_id && !auth.is_admin {
                return Err(StoreError::Forbidden(
                    "broadcast belongs to another team".to_owned(),
                ));
            }
            return Err(StoreError::Conflict(format!(
                "broadcast {} is already in state {:?}",
                current.broadcast_id, current.state
            )));
        }

        let record = load_broadcast(&conn, &input.broadcast_id)?;
        let ev = record_event(
            &conn,
            "broadcast.claimed",
            &record.team_id,
            Some(&input.actor_id),
            &record.broadcast_id,
            serde_json::to_value(&record)?,
        )?;
        Ok((record, ev))
    }

    pub fn upsert_process(
        &self,
        auth: &AuthContext,
        input: UpsertProcessInput,
    ) -> StoreResult<(ProcessRecord, CollabEvent)> {
        let title = sanitize_non_secret_text("title", &input.title)?;
        let summary = sanitize_non_secret_text("summary", &input.summary)?;
        let state = sanitize_non_secret_text("state", &input.state)?;
        let step_title = match input.step_title {
            Some(t) => Some(sanitize_non_secret_text("step_title", &t)?),
            None => None,
        };
        let step_detail = match input.step_detail {
            Some(d) => Some(sanitize_non_secret_text("step_detail", &d)?),
            None => None,
        };

        let conn = self.lock()?;
        ensure_actor_in_team(&conn, &input.owner_actor, &auth.team_id)?;

        let process_id = input
            .process_id
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| short_id("proc"));
        let now = now_iso();
        let mut participants = dedup_strings(input.participant_actors);
        if !participants.contains(&input.owner_actor) {
            participants.push(input.owner_actor.clone());
        }
        let participants_json = serde_json::to_string(&participants)?;

        let existing_owner: Option<String> = conn
            .query_row(
                "SELECT owner_actor FROM processes WHERE process_id = ?1",
                params![process_id],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(ref owner) = existing_owner
            && owner != &input.owner_actor
            && !auth.is_admin
        {
            return Err(StoreError::Forbidden(
                "only the process owner can update process metadata".to_owned(),
            ));
        }

        conn.execute(
            r#"
            INSERT INTO processes (
                process_id, team_id, owner_actor, title, summary, visibility, state, participant_actors_json, created_at, updated_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
            ON CONFLICT(process_id) DO UPDATE SET
                title = excluded.title,
                summary = excluded.summary,
                visibility = excluded.visibility,
                state = excluded.state,
                participant_actors_json = excluded.participant_actors_json,
                updated_at = excluded.updated_at
            "#,
            params![
                process_id,
                auth.team_id,
                input.owner_actor,
                title,
                summary,
                input.visibility.as_str(),
                state,
                participants_json,
                now,
                now,
            ],
        )?;

        if let Some(st_title) = step_title.filter(|s| !s.is_empty()) {
            let next_seq: i64 = conn.query_row(
                "SELECT COALESCE(MAX(seq), 0) + 1 FROM process_steps WHERE process_id = ?1",
                params![process_id],
                |r| r.get(0),
            )?;
            let step_id = short_id("step");
            let status = input.step_status.unwrap_or(ProcessStepStatus::InProgress);
            conn.execute(
                "INSERT INTO process_steps (step_id, process_id, seq, title, detail, status, created_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    step_id,
                    process_id,
                    next_seq,
                    st_title,
                    step_detail,
                    step_status_str(status),
                    now,
                ],
            )?;
        }

        let record = load_process(&conn, &process_id)?;
        let ev = record_event(
            &conn,
            "process.updated",
            &record.team_id,
            Some(&record.owner_actor),
            &record.process_id,
            serde_json::to_value(&record)?,
        )?;
        Ok((record, ev))
    }

    pub fn append_process_step(
        &self,
        auth: &AuthContext,
        input: AppendProcessStepInput,
    ) -> StoreResult<(ProcessRecord, CollabEvent)> {
        let title = sanitize_non_secret_text("title", &input.title)?;
        let detail = match input.detail {
            Some(d) => Some(sanitize_non_secret_text("detail", &d)?),
            None => None,
        };
        let conn = self.lock()?;
        ensure_actor_in_team(&conn, &input.actor_id, &auth.team_id)?;
        let proc_rec = load_process(&conn, &input.process_id)?;
        if proc_rec.owner_actor != input.actor_id
            && !proc_rec.participant_actors.contains(&input.actor_id)
            && !auth.is_admin
        {
            return Err(StoreError::Forbidden(
                "actor is not a participant of this process".to_owned(),
            ));
        }

        let next_seq: i64 = conn.query_row(
            "SELECT COALESCE(MAX(seq), 0) + 1 FROM process_steps WHERE process_id = ?1",
            params![input.process_id],
            |r| r.get(0),
        )?;
        let now = now_iso();
        conn.execute(
            "INSERT INTO process_steps (step_id, process_id, seq, title, detail, status, created_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                short_id("step"),
                input.process_id,
                next_seq,
                title,
                detail,
                step_status_str(input.status),
                now,
            ],
        )?;
        if let Some(new_state) = input.state {
            let clean_state = sanitize_non_secret_text("state", &new_state)?;
            conn.execute(
                "UPDATE processes SET state = ?1, updated_at = ?2 WHERE process_id = ?3",
                params![clean_state, now, input.process_id],
            )?;
        } else {
            conn.execute(
                "UPDATE processes SET updated_at = ?1 WHERE process_id = ?2",
                params![now, input.process_id],
            )?;
        }

        let updated = load_process(&conn, &input.process_id)?;
        let ev = record_event(
            &conn,
            "process.step",
            &updated.team_id,
            Some(&input.actor_id),
            &updated.process_id,
            serde_json::to_value(&updated)?,
        )?;
        Ok((updated, ev))
    }

    pub fn get_process(
        &self,
        auth: &AuthContext,
        process_id: &str,
        viewer_actor_id: Option<&str>,
    ) -> StoreResult<ProcessRecord> {
        let conn = self.lock()?;
        let proc_rec = load_process(&conn, process_id)?;
        check_visibility_acl(
            auth,
            &proc_rec.team_id,
            &proc_rec.owner_actor,
            proc_rec.visibility,
            &proc_rec.participant_actors,
            viewer_actor_id,
            &conn,
        )?;
        Ok(proc_rec)
    }

    pub fn list_processes(
        &self,
        auth: &AuthContext,
        viewer_actor_id: Option<&str>,
    ) -> StoreResult<Vec<ProcessRecord>> {
        let conn = self.lock()?;
        let mut stmt = conn.prepare(
            "SELECT process_id FROM processes WHERE team_id = ?1 ORDER BY updated_at DESC",
        )?;
        let ids: Vec<String> = stmt
            .query_map(params![auth.team_id], |r| r.get(0))?
            .collect::<Result<Vec<_>, _>>()?;
        let mut out = Vec::new();
        for id in ids {
            let rec = load_process(&conn, &id)?;
            if check_visibility_acl(
                auth,
                &rec.team_id,
                &rec.owner_actor,
                rec.visibility,
                &rec.participant_actors,
                viewer_actor_id,
                &conn,
            )
            .is_ok()
            {
                out.push(rec);
            }
        }
        Ok(out)
    }

    pub fn upload_artifact(
        &self,
        auth: &AuthContext,
        input: UploadArtifactInput,
    ) -> StoreResult<ArtifactRecord> {
        let title = sanitize_non_secret_text("title", &input.title)?;
        let body = sanitize_non_secret_text("body", &input.body)?;
        let kind = input.kind.trim().to_owned();
        if title.is_empty() || kind.is_empty() {
            return Err(StoreError::InvalidInput(
                "artifact kind and title are required".to_owned(),
            ));
        }
        let conn = self.lock()?;
        ensure_actor_in_team(&conn, &input.owner_actor, &auth.team_id)?;

        let artifact_id = short_id("art");
        let now = now_iso();
        let content_type = input
            .content_type
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "text/plain".to_owned());
        let mut participants = dedup_strings(input.participant_actors);
        if !participants.contains(&input.owner_actor) {
            participants.push(input.owner_actor.clone());
        }
        let part_json = serde_json::to_string(&participants)?;

        conn.execute(
            r#"
            INSERT INTO artifacts (
                artifact_id, team_id, owner_actor, kind, title, content_type, visibility, participant_actors_json, body, created_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
            "#,
            params![
                artifact_id,
                auth.team_id,
                input.owner_actor,
                kind,
                title,
                content_type,
                input.visibility.as_str(),
                part_json,
                body,
                now,
            ],
        )?;

        Ok(ArtifactRecord {
            artifact_id,
            team_id: auth.team_id.clone(),
            owner_actor: input.owner_actor,
            kind,
            title,
            content_type,
            visibility: input.visibility,
            participant_actors: participants,
            body,
            created_at: now,
        })
    }

    pub fn get_artifact(
        &self,
        auth: &AuthContext,
        artifact_id: &str,
        viewer_actor_id: Option<&str>,
    ) -> StoreResult<ArtifactRecord> {
        let conn = self.lock()?;
        let rec = load_artifact(&conn, artifact_id)?;
        check_visibility_acl(
            auth,
            &rec.team_id,
            &rec.owner_actor,
            rec.visibility,
            &rec.participant_actors,
            viewer_actor_id,
            &conn,
        )?;
        Ok(rec)
    }

    pub fn create_handoff(
        &self,
        auth: &AuthContext,
        input: CreateHandoffInput,
    ) -> StoreResult<(HandoffRecord, CollabEvent)> {
        let title = sanitize_non_secret_text("title", &input.title)?;
        let summary = sanitize_non_secret_text("summary", &input.summary)?;
        if title.is_empty() {
            return Err(StoreError::InvalidInput("title is required".to_owned()));
        }
        let conn = self.lock()?;
        ensure_actor_in_team(&conn, &input.from_actor, &auth.team_id)?;

        let handoff_id = short_id("hof");
        let now = now_iso();
        let mut participants = dedup_strings(input.participant_actors);
        if !participants.contains(&input.from_actor) {
            participants.push(input.from_actor.clone());
        }
        if let Some(ref target) = input.to_actor
            && !target.trim().is_empty()
            && !participants.contains(target)
        {
            participants.push(target.clone());
        }
        let part_json = serde_json::to_string(&participants)?;
        let repo_hint = input
            .repo_hint
            .map(|r| sanitize_non_secret_text("repo_hint", &r))
            .transpose()?;
        let branch_hint = input
            .branch_hint
            .map(|b| sanitize_non_secret_text("branch_hint", &b))
            .transpose()?;

        conn.execute(
            r#"
            INSERT INTO handoffs (
                handoff_id, team_id, from_actor, to_actor, accepted_by, title, summary,
                visibility, state, participant_actors_json, repo_hint, branch_hint,
                patch_artifact_id, process_id, created_at, updated_at
            ) VALUES (?1, ?2, ?3, ?4, NULL, ?5, ?6, ?7, 'open', ?8, ?9, ?10, ?11, ?12, ?13, ?14)
            "#,
            params![
                handoff_id,
                auth.team_id,
                input.from_actor,
                input.to_actor,
                title,
                summary,
                input.visibility.as_str(),
                part_json,
                repo_hint,
                branch_hint,
                input.patch_artifact_id,
                input.process_id,
                now,
                now,
            ],
        )?;

        let rec = load_handoff(&conn, &handoff_id)?;
        let ev = record_event(
            &conn,
            "handoff.created",
            &rec.team_id,
            Some(&rec.from_actor),
            &rec.handoff_id,
            serde_json::to_value(&rec)?,
        )?;
        Ok((rec, ev))
    }

    pub fn get_handoff(
        &self,
        auth: &AuthContext,
        handoff_id: &str,
        viewer_actor_id: Option<&str>,
    ) -> StoreResult<HandoffRecord> {
        let conn = self.lock()?;
        let rec = load_handoff(&conn, handoff_id)?;
        check_visibility_acl(
            auth,
            &rec.team_id,
            &rec.from_actor,
            rec.visibility,
            &rec.participant_actors,
            viewer_actor_id,
            &conn,
        )?;
        Ok(rec)
    }

    pub fn list_handoffs(
        &self,
        auth: &AuthContext,
        viewer_actor_id: Option<&str>,
    ) -> StoreResult<Vec<HandoffRecord>> {
        let conn = self.lock()?;
        let mut stmt = conn.prepare(
            "SELECT handoff_id FROM handoffs WHERE team_id = ?1 ORDER BY updated_at DESC",
        )?;
        let ids: Vec<String> = stmt
            .query_map(params![auth.team_id], |r| r.get(0))?
            .collect::<Result<Vec<_>, _>>()?;
        let mut out = Vec::new();
        for id in ids {
            let rec = load_handoff(&conn, &id)?;
            if check_visibility_acl(
                auth,
                &rec.team_id,
                &rec.from_actor,
                rec.visibility,
                &rec.participant_actors,
                viewer_actor_id,
                &conn,
            )
            .is_ok()
            {
                out.push(rec);
            }
        }
        Ok(out)
    }

    pub fn accept_handoff(
        &self,
        auth: &AuthContext,
        input: AcceptHandoffInput,
    ) -> StoreResult<(HandoffRecord, CollabEvent)> {
        let conn = self.lock()?;
        ensure_actor_in_team(&conn, &input.actor_id, &auth.team_id)?;
        let current = load_handoff(&conn, &input.handoff_id)?;
        check_visibility_acl(
            auth,
            &current.team_id,
            &current.from_actor,
            current.visibility,
            &current.participant_actors,
            Some(&input.actor_id),
            &conn,
        )?;
        if let Some(ref targeted) = current.to_actor
            && !targeted.is_empty()
            && targeted != &input.actor_id
            && !auth.is_admin
        {
            return Err(StoreError::Forbidden(format!(
                "handoff is targeted to {targeted}"
            )));
        }

        let now = now_iso();
        let updated = conn.execute(
            "UPDATE handoffs SET state = 'accepted', accepted_by = ?1, updated_at = ?2 WHERE handoff_id = ?3 AND team_id = ?4 AND state = 'open'",
            params![input.actor_id, now, input.handoff_id, auth.team_id],
        )?;
        if updated == 0 {
            return Err(StoreError::Conflict(format!(
                "handoff {} is already {:?}",
                current.handoff_id, current.state
            )));
        }

        if let Some(note) = input.note {
            let clean_note = sanitize_non_secret_text("note", &note)?;
            conn.execute(
                "INSERT INTO acks (ack_id, team_id, target_kind, target_id, actor_id, decision, note, created_at) VALUES (?1, ?2, 'handoff', ?3, ?4, 'accepted', ?5, ?6)",
                params![
                    short_id("ack"),
                    auth.team_id,
                    input.handoff_id,
                    input.actor_id,
                    clean_note,
                    now,
                ],
            )?;
        }

        let rec = load_handoff(&conn, &input.handoff_id)?;
        let ev = record_event(
            &conn,
            "handoff.accepted",
            &rec.team_id,
            Some(&input.actor_id),
            &rec.handoff_id,
            serde_json::to_value(&rec)?,
        )?;
        Ok((rec, ev))
    }

    pub fn create_ack(
        &self,
        auth: &AuthContext,
        input: CreateAckInput,
    ) -> StoreResult<(AckRecord, CollabEvent)> {
        let note = input
            .note
            .map(|n| sanitize_non_secret_text("note", &n))
            .transpose()?;
        let conn = self.lock()?;
        ensure_actor_in_team(&conn, &input.actor_id, &auth.team_id)?;

        let ack_id = short_id("ack");
        let now = now_iso();
        conn.execute(
            "INSERT INTO acks (ack_id, team_id, target_kind, target_id, actor_id, decision, note, created_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                ack_id,
                auth.team_id,
                input.target_kind,
                input.target_id,
                input.actor_id,
                ack_decision_str(input.decision),
                note,
                now,
            ],
        )?;

        if input.target_kind == "broadcast" && input.decision == AckDecision::Done {
            conn.execute(
                "UPDATE broadcasts SET state = 'done', updated_at = ?1 WHERE broadcast_id = ?2 AND team_id = ?3",
                params![now, input.target_id, auth.team_id],
            )?;
        }

        let record = AckRecord {
            ack_id,
            target_kind: input.target_kind,
            target_id: input.target_id,
            actor_id: input.actor_id,
            decision: input.decision,
            note,
            created_at: now,
        };
        let ev = record_event(
            &conn,
            "ack.recorded",
            &auth.team_id,
            Some(&record.actor_id),
            &record.target_id,
            serde_json::to_value(&record)?,
        )?;
        Ok((record, ev))
    }

    /// Expires stale actor leases to `offline` and reopens expired claimed broadcasts.
    pub fn expire_leases(&self) -> StoreResult<Vec<CollabEvent>> {
        let conn = self.lock()?;
        let now = now_iso();
        let mut events = Vec::new();

        let mut actor_stmt = conn.prepare(
            "SELECT actor_id, team_id FROM actors WHERE state != 'offline' AND lease_expires_at < ?1",
        )?;
        let stale_actors: Vec<(String, String)> = actor_stmt
            .query_map(params![now], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<Result<Vec<_>, _>>()?;
        for (actor_id, team_id) in stale_actors {
            conn.execute(
                "UPDATE actors SET state = 'offline', updated_at = ?1 WHERE actor_id = ?2",
                params![now, actor_id],
            )?;
            let ev = record_event(
                &conn,
                "actor.expired",
                &team_id,
                Some(&actor_id),
                &actor_id,
                serde_json::json!({ "actor_id": actor_id, "state": "offline" }),
            )?;
            events.push(ev);
        }

        let mut brd_stmt = conn.prepare(
            "SELECT broadcast_id, team_id FROM broadcasts WHERE state = 'claimed' AND lease_expires_at IS NOT NULL AND lease_expires_at < ?1",
        )?;
        let stale_brds: Vec<(String, String)> = brd_stmt
            .query_map(params![now], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<Result<Vec<_>, _>>()?;
        for (brd_id, team_id) in stale_brds {
            conn.execute(
                "UPDATE broadcasts SET state = 'open', claimed_by = NULL, lease_expires_at = NULL, updated_at = ?1 WHERE broadcast_id = ?2",
                params![now, brd_id],
            )?;
            let ev = record_event(
                &conn,
                "broadcast.lease_expired",
                &team_id,
                None,
                &brd_id,
                serde_json::json!({ "broadcast_id": brd_id, "state": "open" }),
            )?;
            events.push(ev);
        }

        Ok(events)
    }
}

fn sanitize_non_secret_text(field: &str, input: &str) -> StoreResult<String> {
    if let Some(reason) = detect_high_risk_secret(input) {
        return Err(StoreError::InvalidInput(format!(
            "{field} rejected: contains high-risk credential material ({reason})"
        )));
    }
    Ok(redact_sensitive(input.trim()))
}

fn check_visibility_acl(
    auth: &AuthContext,
    resource_team_id: &str,
    owner_actor: &str,
    visibility: Visibility,
    participants: &[String],
    viewer_actor_id: Option<&str>,
    conn: &Connection,
) -> StoreResult<()> {
    if auth.is_admin {
        return Ok(());
    }
    match visibility {
        Visibility::Public => Ok(()),
        Visibility::Team => {
            if auth.team_id == resource_team_id {
                Ok(())
            } else {
                Err(StoreError::Forbidden(
                    "resource requires team membership".to_owned(),
                ))
            }
        }
        Visibility::Participants => {
            if auth.team_id != resource_team_id {
                return Err(StoreError::Forbidden("team mismatch".to_owned()));
            }
            if user_owns_actor(conn, &auth.user_id, owner_actor)? {
                return Ok(());
            }
            if let Some(viewer) = viewer_actor_id
                && participants.iter().any(|p| p == viewer)
            {
                return Ok(());
            }
            for participant in participants {
                if user_owns_actor(conn, &auth.user_id, participant)? {
                    return Ok(());
                }
            }
            Err(StoreError::Forbidden(
                "resource restricted to participants".to_owned(),
            ))
        }
        Visibility::Private => {
            if auth.team_id != resource_team_id {
                return Err(StoreError::Forbidden("team mismatch".to_owned()));
            }
            if user_owns_actor(conn, &auth.user_id, owner_actor)? {
                return Ok(());
            }
            Err(StoreError::Forbidden(
                "resource is private to owner".to_owned(),
            ))
        }
    }
}

fn user_owns_actor(conn: &Connection, user_id: &str, actor_id: &str) -> StoreResult<bool> {
    let owner: Option<String> = conn
        .query_row(
            "SELECT owner_user_id FROM actors WHERE actor_id = ?1",
            params![actor_id],
            |r| r.get(0),
        )
        .optional()?;
    Ok(owner.as_deref() == Some(user_id))
}

fn ensure_actor_in_team(conn: &Connection, actor_id: &str, team_id: &str) -> StoreResult<()> {
    let actor_team: Option<String> = conn
        .query_row(
            "SELECT team_id FROM actors WHERE actor_id = ?1",
            params![actor_id],
            |r| r.get(0),
        )
        .optional()?;
    match actor_team {
        Some(t) if t == team_id => Ok(()),
        Some(_) => Err(StoreError::Forbidden(format!(
            "actor {actor_id} belongs to a different team"
        ))),
        None => Err(StoreError::NotFound(format!(
            "unknown actor {actor_id}; register first"
        ))),
    }
}

fn load_actor(conn: &Connection, actor_id: &str) -> StoreResult<ActorRecord> {
    conn.query_row(
        "SELECT actor_id, team_id, owner_user_id, kind, display_name, provider, state, capabilities_json, current_task, heartbeat_ttl_sec, lease_expires_at, updated_at FROM actors WHERE actor_id = ?1",
        params![actor_id],
        map_actor_row,
    )
    .optional()?
    .ok_or_else(|| StoreError::NotFound(format!("actor not found: {actor_id}")))
}

fn load_broadcast(conn: &Connection, broadcast_id: &str) -> StoreResult<BroadcastRecord> {
    conn.query_row(
        "SELECT broadcast_id, team_id, from_actor, title, summary, required_capabilities_json, state, claimed_by, lease_expires_at, im_chat_id, im_message_id, created_at, updated_at FROM broadcasts WHERE broadcast_id = ?1",
        params![broadcast_id],
        map_broadcast_row,
    )
    .optional()?
    .ok_or_else(|| StoreError::NotFound(format!("broadcast not found: {broadcast_id}")))
}

fn load_process(conn: &Connection, process_id: &str) -> StoreResult<ProcessRecord> {
    let mut proc_rec = conn
        .query_row(
            "SELECT process_id, team_id, owner_actor, title, summary, visibility, state, participant_actors_json, created_at, updated_at FROM processes WHERE process_id = ?1",
            params![process_id],
            |r| {
                let vis_str: String = r.get(5)?;
                let part_json: String = r.get(7)?;
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    vis_str,
                    r.get::<_, String>(6)?,
                    part_json,
                    r.get::<_, String>(8)?,
                    r.get::<_, String>(9)?,
                ))
            },
        )
        .optional()?
        .ok_or_else(|| StoreError::NotFound(format!("process not found: {process_id}")))?;

    let participant_actors: Vec<String> = serde_json::from_str(&proc_rec.7)?;
    let visibility = parse_visibility(&proc_rec.5)?;
    let mut step_stmt = conn.prepare(
        "SELECT step_id, seq, title, detail, status, created_at FROM process_steps WHERE process_id = ?1 ORDER BY seq ASC",
    )?;
    let steps = step_stmt
        .query_map(params![process_id], |r| {
            let status_s: String = r.get(4)?;
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, Option<String>>(3)?,
                status_s,
                r.get::<_, String>(5)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .map(|(step_id, seq, title, detail, status_s, created_at)| {
            Ok(ProcessStepRecord {
                step_id,
                seq,
                title,
                detail,
                status: parse_step_status(&status_s)?,
                created_at,
            })
        })
        .collect::<StoreResult<Vec<_>>>()?;

    Ok(ProcessRecord {
        process_id: std::mem::take(&mut proc_rec.0),
        team_id: std::mem::take(&mut proc_rec.1),
        owner_actor: std::mem::take(&mut proc_rec.2),
        title: std::mem::take(&mut proc_rec.3),
        summary: std::mem::take(&mut proc_rec.4),
        visibility,
        state: std::mem::take(&mut proc_rec.6),
        participant_actors,
        steps,
        created_at: proc_rec.8,
        updated_at: proc_rec.9,
    })
}

fn load_artifact(conn: &Connection, artifact_id: &str) -> StoreResult<ArtifactRecord> {
    let row = conn
        .query_row(
            "SELECT artifact_id, team_id, owner_actor, kind, title, content_type, visibility, participant_actors_json, body, created_at FROM artifacts WHERE artifact_id = ?1",
            params![artifact_id],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, String>(5)?,
                    r.get::<_, String>(6)?,
                    r.get::<_, String>(7)?,
                    r.get::<_, String>(8)?,
                    r.get::<_, String>(9)?,
                ))
            },
        )
        .optional()?
        .ok_or_else(|| StoreError::NotFound(format!("artifact not found: {artifact_id}")))?;
    Ok(ArtifactRecord {
        artifact_id: row.0,
        team_id: row.1,
        owner_actor: row.2,
        kind: row.3,
        title: row.4,
        content_type: row.5,
        visibility: parse_visibility(&row.6)?,
        participant_actors: serde_json::from_str(&row.7)?,
        body: row.8,
        created_at: row.9,
    })
}

fn load_handoff(conn: &Connection, handoff_id: &str) -> StoreResult<HandoffRecord> {
    let row = conn
        .query_row(
            "SELECT handoff_id, team_id, from_actor, to_actor, accepted_by, title, summary, visibility, state, participant_actors_json, repo_hint, branch_hint, patch_artifact_id, process_id, created_at, updated_at FROM handoffs WHERE handoff_id = ?1",
            params![handoff_id],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, Option<String>>(3)?,
                    r.get::<_, Option<String>>(4)?,
                    r.get::<_, String>(5)?,
                    r.get::<_, String>(6)?,
                    r.get::<_, String>(7)?,
                    r.get::<_, String>(8)?,
                    r.get::<_, String>(9)?,
                    r.get::<_, Option<String>>(10)?,
                    r.get::<_, Option<String>>(11)?,
                    r.get::<_, Option<String>>(12)?,
                    r.get::<_, Option<String>>(13)?,
                    r.get::<_, String>(14)?,
                    r.get::<_, String>(15)?,
                ))
            },
        )
        .optional()?
        .ok_or_else(|| StoreError::NotFound(format!("handoff not found: {handoff_id}")))?;

    Ok(HandoffRecord {
        handoff_id: row.0,
        team_id: row.1,
        from_actor: row.2,
        to_actor: row.3,
        accepted_by: row.4,
        title: row.5,
        summary: row.6,
        visibility: parse_visibility(&row.7)?,
        state: parse_handoff_state(&row.8)?,
        participant_actors: serde_json::from_str(&row.9)?,
        repo_hint: row.10,
        branch_hint: row.11,
        patch_artifact_id: row.12,
        process_id: row.13,
        created_at: row.14,
        updated_at: row.15,
    })
}

fn map_team_row(r: &rusqlite::Row<'_>) -> Result<TeamRecord, rusqlite::Error> {
    Ok(TeamRecord {
        team_id: r.get(0)?,
        name: r.get(1)?,
        slug: r.get(2)?,
        created_by: r.get(3)?,
        created_at: r.get(4)?,
    })
}

fn map_actor_row(r: &rusqlite::Row<'_>) -> Result<ActorRecord, rusqlite::Error> {
    let kind_s: String = r.get(3)?;
    let state_s: String = r.get(6)?;
    let caps_json: String = r.get(7)?;
    let capabilities: Vec<String> = serde_json::from_str(&caps_json).unwrap_or_default();
    let kind = match kind_s.as_str() {
        "human" => ActorKind::Human,
        "bot" => ActorKind::Bot,
        "agent" => ActorKind::Agent,
        "session" => ActorKind::Session,
        _ => ActorKind::Task,
    };
    let state = match state_s.as_str() {
        "idle" => ActorState::Idle,
        "working" => ActorState::Working,
        "waiting_input" => ActorState::WaitingInput,
        "waiting_task" => ActorState::WaitingTask,
        "handed_off" => ActorState::HandedOff,
        _ => ActorState::Offline,
    };
    Ok(ActorRecord {
        actor_id: r.get(0)?,
        team_id: r.get(1)?,
        owner_user_id: r.get(2)?,
        kind,
        display_name: r.get(4)?,
        provider: r.get(5)?,
        state,
        capabilities,
        current_task: r.get(8)?,
        heartbeat_ttl_sec: r.get(9)?,
        lease_expires_at: r.get(10)?,
        updated_at: r.get(11)?,
    })
}

fn map_broadcast_row(r: &rusqlite::Row<'_>) -> Result<BroadcastRecord, rusqlite::Error> {
    let caps_json: String = r.get(5)?;
    let state_s: String = r.get(6)?;
    let state = match state_s.as_str() {
        "open" => BroadcastState::Open,
        "claimed" => BroadcastState::Claimed,
        "done" => BroadcastState::Done,
        "cancelled" => BroadcastState::Cancelled,
        _ => BroadcastState::Expired,
    };
    Ok(BroadcastRecord {
        broadcast_id: r.get(0)?,
        team_id: r.get(1)?,
        from_actor: r.get(2)?,
        title: r.get(3)?,
        summary: r.get(4)?,
        required_capabilities: serde_json::from_str(&caps_json).unwrap_or_default(),
        state,
        claimed_by: r.get(7)?,
        lease_expires_at: r.get(8)?,
        im_chat_id: r.get(9)?,
        im_message_id: r.get(10)?,
        created_at: r.get(11)?,
        updated_at: r.get(12)?,
    })
}

fn record_event(
    conn: &Connection,
    event_type: &str,
    team_id: &str,
    actor_id: Option<&str>,
    target_id: &str,
    payload: Value,
) -> StoreResult<CollabEvent> {
    let event_id = short_id("evt");
    let created_at = now_iso();
    let payload_json = serde_json::to_string(&payload)?;
    conn.execute(
        "INSERT INTO events (event_id, event_type, team_id, actor_id, target_id, payload_json, created_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            event_id,
            event_type,
            team_id,
            actor_id,
            target_id,
            payload_json,
            created_at,
        ],
    )?;
    Ok(CollabEvent {
        event_id,
        event_type: event_type.to_owned(),
        team_id: team_id.to_owned(),
        actor_id: actor_id.map(str::to_owned),
        target_id: target_id.to_owned(),
        payload,
        created_at,
    })
}

fn parse_visibility(raw: &str) -> StoreResult<Visibility> {
    match raw {
        "private" => Ok(Visibility::Private),
        "participants" => Ok(Visibility::Participants),
        "team" => Ok(Visibility::Team),
        "public" => Ok(Visibility::Public),
        other => Err(StoreError::InvalidInput(format!(
            "invalid visibility: {other}"
        ))),
    }
}

fn parse_step_status(raw: &str) -> StoreResult<ProcessStepStatus> {
    match raw {
        "pending" => Ok(ProcessStepStatus::Pending),
        "in_progress" => Ok(ProcessStepStatus::InProgress),
        "done" => Ok(ProcessStepStatus::Done),
        "blocked" => Ok(ProcessStepStatus::Blocked),
        other => Err(StoreError::InvalidInput(format!(
            "invalid process step status: {other}"
        ))),
    }
}

fn step_status_str(status: ProcessStepStatus) -> &'static str {
    match status {
        ProcessStepStatus::Pending => "pending",
        ProcessStepStatus::InProgress => "in_progress",
        ProcessStepStatus::Done => "done",
        ProcessStepStatus::Blocked => "blocked",
    }
}

fn parse_handoff_state(raw: &str) -> StoreResult<HandoffState> {
    match raw {
        "open" => Ok(HandoffState::Open),
        "accepted" => Ok(HandoffState::Accepted),
        "cancelled" => Ok(HandoffState::Cancelled),
        other => Err(StoreError::InvalidInput(format!(
            "invalid handoff state: {other}"
        ))),
    }
}

fn ack_decision_str(d: AckDecision) -> &'static str {
    match d {
        AckDecision::Accepted => "accepted",
        AckDecision::Rejected => "rejected",
        AckDecision::Done => "done",
        AckDecision::Noted => "noted",
    }
}

fn dedup_strings(items: Vec<String>) -> Vec<String> {
    let mut out = Vec::new();
    for item in items {
        let trimmed = item.trim().to_owned();
        if !trimmed.is_empty() && !out.contains(&trimmed) {
            out.push(trimmed);
        }
    }
    out
}

pub fn hash_token(raw: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(raw.as_bytes());
    hex::encode(hasher.finalize())
}

fn short_id(prefix: &str) -> String {
    let raw = Uuid::new_v4().simple().to_string();
    format!("{prefix}_{}", &raw[..12])
}

fn now_iso() -> String {
    format_iso(Utc::now())
}

fn format_iso(dt: DateTime<Utc>) -> String {
    dt.to_rfc3339_opts(SecondsFormat::Millis, true)
}

impl CollabStore {
    pub fn upsert_tunnel_route(
        &self,
        auth: &AuthContext,
        input: UpsertTunnelRouteInput,
    ) -> StoreResult<TunnelRouteRecord> {
        let route_id = input.route_id.trim();
        if route_id.is_empty()
            || !route_id
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        {
            return Err(StoreError::InvalidInput("invalid route_id".to_owned()));
        }
        let conn = self
            .conn
            .lock()
            .map_err(|_| StoreError::InvalidInput("lock poisoned".to_owned()))?;
        if let Some((owner_user_id, revoked_at)) = conn
            .query_row(
                "SELECT user_id, revoked_at FROM tunnel_routes WHERE route_id = ?1",
                params![route_id],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?)),
            )
            .optional()?
        {
            if !auth.is_admin && owner_user_id != auth.user_id {
                return Err(StoreError::Forbidden(
                    "route belongs to another user".to_owned(),
                ));
            }
            if revoked_at.is_some() {
                return Err(StoreError::Forbidden("route has been revoked".to_owned()));
            }
        }
        let now = now_iso();
        let node_name = input
            .node_name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("desktop-node")
            .to_owned();
        let clean_name = redact_sensitive(&node_name);
        let caps_json = serde_json::to_string(&dedup_strings(input.capabilities))?;
        conn.execute(
            r#"
            INSERT INTO tunnel_routes (
                route_id, team_id, user_id, node_name, device_id, status,
                capabilities_json, last_seen_at, created_at, revoked_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, 'online', ?6, ?7, ?7, NULL)
            ON CONFLICT(route_id) DO UPDATE SET
                node_name = excluded.node_name,
                device_id = COALESCE(excluded.device_id, tunnel_routes.device_id),
                status = 'online',
                capabilities_json = excluded.capabilities_json,
                last_seen_at = excluded.last_seen_at
            "#,
            params![
                route_id,
                auth.team_id,
                auth.user_id,
                clean_name,
                input.device_id,
                caps_json,
                now
            ],
        )?;
        map_tunnel_route_by_id(&conn, route_id)?
            .ok_or_else(|| StoreError::NotFound("tunnel route not found after upsert".to_owned()))
    }

    pub fn mark_tunnel_route_offline(&self, route_id: &str) -> StoreResult<()> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| StoreError::InvalidInput("lock poisoned".to_owned()))?;
        let now = now_iso();
        conn.execute(
            "UPDATE tunnel_routes SET status = CASE WHEN revoked_at IS NULL THEN 'offline' ELSE 'revoked' END, last_seen_at = ?2 WHERE route_id = ?1",
            params![route_id, now],
        )?;
        Ok(())
    }

    pub fn get_tunnel_route(&self, route_id: &str) -> StoreResult<Option<TunnelRouteRecord>> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| StoreError::InvalidInput("lock poisoned".to_owned()))?;
        map_tunnel_route_by_id(&conn, route_id)
    }

    pub fn list_tunnel_routes(
        &self,
        auth: &AuthContext,
        same_user_only: bool,
    ) -> StoreResult<Vec<TunnelRouteRecord>> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| StoreError::InvalidInput("lock poisoned".to_owned()))?;
        let sql = if auth.is_admin && !same_user_only {
            "SELECT route_id, team_id, user_id, node_name, device_id, status, capabilities_json, last_seen_at, created_at, revoked_at FROM tunnel_routes ORDER BY last_seen_at DESC"
        } else if same_user_only {
            "SELECT route_id, team_id, user_id, node_name, device_id, status, capabilities_json, last_seen_at, created_at, revoked_at FROM tunnel_routes WHERE team_id = ?1 AND user_id = ?2 ORDER BY last_seen_at DESC"
        } else {
            "SELECT route_id, team_id, user_id, node_name, device_id, status, capabilities_json, last_seen_at, created_at, revoked_at FROM tunnel_routes WHERE team_id = ?1 ORDER BY last_seen_at DESC"
        };
        let mut stmt = conn.prepare(sql)?;
        let rows = if auth.is_admin && !same_user_only {
            stmt.query_map([], map_tunnel_route_row)?
        } else if same_user_only {
            stmt.query_map(params![auth.team_id, auth.user_id], map_tunnel_route_row)?
        } else {
            stmt.query_map(params![auth.team_id], map_tunnel_route_row)?
        };
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    pub fn revoke_tunnel_route(
        &self,
        auth: &AuthContext,
        route_id: &str,
    ) -> StoreResult<TunnelRouteRecord> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| StoreError::InvalidInput("lock poisoned".to_owned()))?;
        let existing = map_tunnel_route_by_id(&conn, route_id)?
            .ok_or_else(|| StoreError::NotFound(format!("unknown route: {route_id}")))?;
        if !auth.is_admin && existing.user_id != auth.user_id {
            return Err(StoreError::Forbidden(
                "cannot revoke another user's tunnel route".to_owned(),
            ));
        }
        let now = now_iso();
        conn.execute(
            "UPDATE tunnel_routes SET status = 'revoked', revoked_at = ?2, last_seen_at = ?2 WHERE route_id = ?1",
            params![route_id, now],
        )?;
        map_tunnel_route_by_id(&conn, route_id)?
            .ok_or_else(|| StoreError::NotFound(format!("unknown route: {route_id}")))
    }

    pub fn create_tunnel_pairing(
        &self,
        auth: &AuthContext,
        input: CreateTunnelPairingInput,
    ) -> StoreResult<(String, TunnelPairingRecord)> {
        let ttl = input.ttl_sec.unwrap_or(300).clamp(30, 3600);
        let code = format!("pair_{}", Uuid::new_v4().simple());
        let code_hash = hash_token(&code);
        let now_dt = Utc::now();
        let created_at = format_iso(now_dt);
        let expires_at = format_iso(now_dt + Duration::seconds(ttl));

        let conn = self
            .conn
            .lock()
            .map_err(|_| StoreError::InvalidInput("lock poisoned".to_owned()))?;
        if let Some(route) = map_tunnel_route_by_id(&conn, &input.route_id)? {
            if !auth.is_admin && route.user_id != auth.user_id {
                return Err(StoreError::Forbidden(
                    "cannot issue pairing for another user's route".to_owned(),
                ));
            }
            if route.revoked_at.is_some() {
                return Err(StoreError::Conflict("tunnel route is revoked".to_owned()));
            }
        }
        conn.execute(
            "INSERT INTO tunnel_pairings (code_hash, route_id, team_id, user_id, created_at, expires_at, redeemed_at, redeemed_by) VALUES (?1, ?2, ?3, ?4, ?5, ?6, NULL, NULL)",
            params![
                code_hash,
                input.route_id,
                auth.team_id,
                auth.user_id,
                created_at,
                expires_at
            ],
        )?;
        Ok((
            code,
            TunnelPairingRecord {
                route_id: input.route_id,
                team_id: auth.team_id.clone(),
                user_id: auth.user_id.clone(),
                created_at,
                expires_at,
                redeemed_at: None,
                redeemed_by: None,
            },
        ))
    }

    pub fn redeem_tunnel_pairing(
        &self,
        code: &str,
        redeemed_by: Option<&str>,
    ) -> StoreResult<TunnelPairingRecord> {
        let code_hash = hash_token(code.trim());
        let now = now_iso();
        let redeemer = redeemed_by.unwrap_or("mobile-client").to_owned();
        let conn = self
            .conn
            .lock()
            .map_err(|_| StoreError::InvalidInput("lock poisoned".to_owned()))?;
        let changed = conn.execute(
            "UPDATE tunnel_pairings SET redeemed_at = ?1, redeemed_by = ?2 WHERE code_hash = ?3 AND redeemed_at IS NULL AND expires_at > ?1",
            params![now, redeemer, code_hash],
        )?;
        if changed == 0 {
            let exists: Option<(Option<String>, String)> = conn
                .query_row(
                    "SELECT redeemed_at, expires_at FROM tunnel_pairings WHERE code_hash = ?1",
                    params![code_hash],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            return match exists {
                Some((Some(_), _)) => Err(StoreError::Conflict(
                    "pairing code already redeemed".to_owned(),
                )),
                Some((None, _)) => Err(StoreError::Unauthorized("pairing code expired".to_owned())),
                None => Err(StoreError::Unauthorized("invalid pairing code".to_owned())),
            };
        }
        conn.query_row(
            "SELECT route_id, team_id, user_id, created_at, expires_at, redeemed_at, redeemed_by FROM tunnel_pairings WHERE code_hash = ?1",
            params![code_hash],
            |r| {
                Ok(TunnelPairingRecord {
                    route_id: r.get(0)?,
                    team_id: r.get(1)?,
                    user_id: r.get(2)?,
                    created_at: r.get(3)?,
                    expires_at: r.get(4)?,
                    redeemed_at: r.get(5)?,
                    redeemed_by: r.get(6)?,
                })
            },
        )
        .map_err(StoreError::from)
    }

    pub fn register_push_subscription(
        &self,
        auth: &AuthContext,
        input: RegisterPushSubscriptionInput,
    ) -> StoreResult<PushSubscriptionRecord> {
        let endpoint = input.endpoint.trim();
        let channel = input.channel.trim();
        if endpoint.is_empty() || channel.is_empty() {
            return Err(StoreError::InvalidInput(
                "push channel and endpoint are required".to_owned(),
            ));
        }
        if detect_high_risk_secret(&input.token_or_keys_json).is_some() {
            return Err(StoreError::InvalidInput(
                "private credential detected in push subscription payload".to_owned(),
            ));
        }
        let now = now_iso();
        let conn = self
            .conn
            .lock()
            .map_err(|_| StoreError::InvalidInput("lock poisoned".to_owned()))?;
        let existing_id: Option<String> = conn
            .query_row(
                "SELECT id FROM push_subscriptions WHERE team_id = ?1 AND user_id = ?2 AND channel = ?3 AND endpoint = ?4",
                params![auth.team_id, auth.user_id, channel, endpoint],
                |r| r.get(0),
            )
            .optional()?;
        let id = if let Some(eid) = existing_id {
            conn.execute(
                "UPDATE push_subscriptions SET route_id = ?2, token_or_keys_json = ?3, device_label = ?4, updated_at = ?5 WHERE id = ?1",
                params![
                    eid,
                    input.route_id,
                    input.token_or_keys_json,
                    input.device_label,
                    now
                ],
            )?;
            eid
        } else {
            let new_id = short_id("push");
            conn.execute(
                "INSERT INTO push_subscriptions (id, team_id, user_id, route_id, channel, endpoint, token_or_keys_json, device_label, created_at, updated_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?9)",
                params![
                    new_id,
                    auth.team_id,
                    auth.user_id,
                    input.route_id,
                    channel,
                    endpoint,
                    input.token_or_keys_json,
                    input.device_label,
                    now
                ],
            )?;
            new_id
        };
        conn.query_row(
            "SELECT id, team_id, user_id, route_id, channel, endpoint, token_or_keys_json, device_label, created_at, updated_at FROM push_subscriptions WHERE id = ?1",
            params![id],
            map_push_sub_row,
        )
        .map_err(StoreError::from)
    }

    pub fn list_push_subscriptions(
        &self,
        auth: &AuthContext,
        route_id: Option<&str>,
    ) -> StoreResult<Vec<PushSubscriptionRecord>> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| StoreError::InvalidInput("lock poisoned".to_owned()))?;
        let mut stmt = conn.prepare(
            "SELECT id, team_id, user_id, route_id, channel, endpoint, token_or_keys_json, device_label, created_at, updated_at FROM push_subscriptions WHERE team_id = ?1 AND user_id = ?2 ORDER BY updated_at DESC",
        )?;
        let rows = stmt.query_map(params![auth.team_id, auth.user_id], map_push_sub_row)?;
        let mut out = Vec::new();
        for row in rows {
            let item = row?;
            if let Some(target_route) = route_id
                && item.route_id.as_deref() != Some(target_route)
            {
                continue;
            }
            out.push(item);
        }
        Ok(out)
    }

    pub fn delete_push_subscription(&self, auth: &AuthContext, id: &str) -> StoreResult<bool> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| StoreError::InvalidInput("lock poisoned".to_owned()))?;
        let changed = conn.execute(
            "DELETE FROM push_subscriptions WHERE id = ?1 AND team_id = ?2 AND (user_id = ?3 OR ?4 = 1)",
            params![id, auth.team_id, auth.user_id, if auth.is_admin { 1 } else { 0 }],
        )?;
        Ok(changed > 0)
    }

    pub fn upsert_im_bridge_binding(
        &self,
        auth: &AuthContext,
        input: UpsertImBridgeBindingInput,
    ) -> StoreResult<ImBridgeBindingRecord> {
        let channel = input.channel.trim();
        let conversation_id = input.conversation_id.trim();
        let route_id = input.route_id.trim();
        if channel.is_empty() || conversation_id.is_empty() || route_id.is_empty() {
            return Err(StoreError::InvalidInput(
                "channel, conversation_id, and route_id are required".to_owned(),
            ));
        }
        let enabled = input.enabled.unwrap_or(true);
        let now = now_iso();
        let binding_id = short_id("imb");
        let conn = self
            .conn
            .lock()
            .map_err(|_| StoreError::InvalidInput("lock poisoned".to_owned()))?;
        conn.execute(
            r#"
            INSERT INTO im_bridge_bindings (
                binding_id, team_id, user_id, channel, conversation_id, route_id, enabled, created_at, updated_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?8)
            ON CONFLICT(team_id, channel, conversation_id) DO UPDATE SET
                user_id = excluded.user_id,
                route_id = excluded.route_id,
                enabled = excluded.enabled,
                updated_at = excluded.updated_at
            "#,
            params![
                binding_id,
                auth.team_id,
                auth.user_id,
                channel,
                conversation_id,
                route_id,
                if enabled { 1 } else { 0 },
                now
            ],
        )?;
        conn.query_row(
            "SELECT binding_id, team_id, user_id, channel, conversation_id, route_id, enabled, created_at, updated_at FROM im_bridge_bindings WHERE team_id = ?1 AND channel = ?2 AND conversation_id = ?3",
            params![auth.team_id, channel, conversation_id],
            map_im_binding_row,
        )
        .map_err(StoreError::from)
    }

    pub fn resolve_im_bridge_binding(
        &self,
        team_id: &str,
        channel: &str,
        conversation_id: &str,
    ) -> StoreResult<Option<ImBridgeBindingRecord>> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| StoreError::InvalidInput("lock poisoned".to_owned()))?;
        conn.query_row(
            "SELECT binding_id, team_id, user_id, channel, conversation_id, route_id, enabled, created_at, updated_at FROM im_bridge_bindings WHERE team_id = ?1 AND channel = ?2 AND conversation_id = ?3 AND enabled = 1",
            params![team_id, channel, conversation_id],
            map_im_binding_row,
        )
        .optional()
        .map_err(StoreError::from)
    }

    pub fn list_im_bridge_bindings(
        &self,
        auth: &AuthContext,
    ) -> StoreResult<Vec<ImBridgeBindingRecord>> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| StoreError::InvalidInput("lock poisoned".to_owned()))?;
        let mut stmt = conn.prepare(
            "SELECT binding_id, team_id, user_id, channel, conversation_id, route_id, enabled, created_at, updated_at FROM im_bridge_bindings WHERE team_id = ?1 ORDER BY updated_at DESC",
        )?;
        let rows = stmt.query_map(params![auth.team_id], map_im_binding_row)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }
}

fn map_tunnel_route_by_id(
    conn: &Connection,
    route_id: &str,
) -> StoreResult<Option<TunnelRouteRecord>> {
    conn.query_row(
        "SELECT route_id, team_id, user_id, node_name, device_id, status, capabilities_json, last_seen_at, created_at, revoked_at FROM tunnel_routes WHERE route_id = ?1",
        params![route_id],
        map_tunnel_route_row,
    )
    .optional()
    .map_err(StoreError::from)
}

fn map_tunnel_route_row(r: &rusqlite::Row<'_>) -> Result<TunnelRouteRecord, rusqlite::Error> {
    let caps_json: String = r.get(6)?;
    Ok(TunnelRouteRecord {
        route_id: r.get(0)?,
        team_id: r.get(1)?,
        user_id: r.get(2)?,
        node_name: r.get(3)?,
        device_id: r.get(4)?,
        status: r.get(5)?,
        capabilities: serde_json::from_str(&caps_json).unwrap_or_default(),
        last_seen_at: r.get(7)?,
        created_at: r.get(8)?,
        revoked_at: r.get(9)?,
    })
}

fn map_push_sub_row(r: &rusqlite::Row<'_>) -> Result<PushSubscriptionRecord, rusqlite::Error> {
    Ok(PushSubscriptionRecord {
        id: r.get(0)?,
        team_id: r.get(1)?,
        user_id: r.get(2)?,
        route_id: r.get(3)?,
        channel: r.get(4)?,
        endpoint: r.get(5)?,
        token_or_keys_json: r.get(6)?,
        device_label: r.get(7)?,
        created_at: r.get(8)?,
        updated_at: r.get(9)?,
    })
}

fn map_im_binding_row(r: &rusqlite::Row<'_>) -> Result<ImBridgeBindingRecord, rusqlite::Error> {
    let enabled_int: i64 = r.get(6)?;
    Ok(ImBridgeBindingRecord {
        binding_id: r.get(0)?,
        team_id: r.get(1)?,
        user_id: r.get(2)?,
        channel: r.get(3)?,
        conversation_id: r.get(4)?,
        route_id: r.get(5)?,
        enabled: enabled_int != 0,
        created_at: r.get(7)?,
        updated_at: r.get(8)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn setup_store() -> (CollabStore, AuthContext, AuthContext) {
        let store = CollabStore::open_in_memory().expect("open memory store");
        store
            .seed_defaults(Some("bootstrap-secret"))
            .expect("seed defaults");
        let admin = store
            .verify_token("bootstrap-secret")
            .expect("verify admin");
        let (tok_a, _) = store
            .issue_token(
                &admin,
                IssueTokenInput {
                    user_id: "alice".to_owned(),
                    team_id: None,
                    label: "alice-dev".to_owned(),
                    is_admin: false,
                },
            )
            .expect("issue alice token");
        let (tok_b, _) = store
            .issue_token(
                &admin,
                IssueTokenInput {
                    user_id: "bob".to_owned(),
                    team_id: None,
                    label: "bob-dev".to_owned(),
                    is_admin: false,
                },
            )
            .expect("issue bob token");
        let auth_a = store.verify_token(&tok_a).expect("auth alice");
        let auth_b = store.verify_token(&tok_b).expect("auth bob");
        (store, auth_a, auth_b)
    }

    #[test]
    fn atomic_broadcast_claim_prevents_double_claim() {
        let (store, auth_a, auth_b) = setup_store();
        let (act_a, _) = store
            .register_actor(
                &auth_a,
                RegisterActorInput {
                    actor_id: Some("act_a".to_owned()),
                    kind: ActorKind::Agent,
                    display_name: "Alice Codex".to_owned(),
                    provider: Some("codex".to_owned()),
                    capabilities: vec!["rust".to_owned()],
                    current_task: None,
                    heartbeat_ttl_sec: None,
                    state: Some(ActorState::WaitingTask),
                },
            )
            .expect("register a");
        let (act_b, _) = store
            .register_actor(
                &auth_b,
                RegisterActorInput {
                    actor_id: Some("act_b".to_owned()),
                    kind: ActorKind::Agent,
                    display_name: "Bob Cursor".to_owned(),
                    provider: Some("cursor".to_owned()),
                    capabilities: vec!["rust".to_owned()],
                    current_task: None,
                    heartbeat_ttl_sec: None,
                    state: Some(ActorState::WaitingTask),
                },
            )
            .expect("register b");

        let (brd, _) = store
            .create_broadcast(
                &auth_a,
                CreateBroadcastInput {
                    from_actor: act_a.actor_id,
                    title: "Fix protocol sync".to_owned(),
                    summary: "Need Rust engineer".to_owned(),
                    required_capabilities: vec!["rust".to_owned()],
                    lease_ttl_sec: Some(300),
                    im_chat_id: None,
                    im_message_id: None,
                },
            )
            .expect("create broadcast");

        let (claimed, _) = store
            .claim_broadcast(
                &auth_b,
                ClaimBroadcastInput {
                    broadcast_id: brd.broadcast_id.clone(),
                    actor_id: act_b.actor_id.clone(),
                    lease_ttl_sec: Some(300),
                },
            )
            .expect("first claim wins");
        assert_eq!(claimed.state, BroadcastState::Claimed);
        assert_eq!(claimed.claimed_by.as_deref(), Some(act_b.actor_id.as_str()));

        let err = store
            .claim_broadcast(
                &auth_a,
                ClaimBroadcastInput {
                    broadcast_id: brd.broadcast_id,
                    actor_id: "act_a".to_owned(),
                    lease_ttl_sec: Some(300),
                },
            )
            .expect_err("second claim conflicts");
        assert!(matches!(err, StoreError::Conflict(_)));
    }

    #[test]
    fn enforces_process_visibility_and_blocks_high_risk_secrets() {
        let (store, auth_a, auth_b) = setup_store();
        store
            .register_actor(
                &auth_a,
                RegisterActorInput {
                    actor_id: Some("act_a".to_owned()),
                    kind: ActorKind::Human,
                    display_name: "Alice".to_owned(),
                    provider: None,
                    capabilities: vec![],
                    current_task: None,
                    heartbeat_ttl_sec: None,
                    state: None,
                },
            )
            .expect("reg a");
        store
            .register_actor(
                &auth_b,
                RegisterActorInput {
                    actor_id: Some("act_b".to_owned()),
                    kind: ActorKind::Human,
                    display_name: "Bob".to_owned(),
                    provider: None,
                    capabilities: vec![],
                    current_task: None,
                    heartbeat_ttl_sec: None,
                    state: None,
                },
            )
            .expect("reg b");

        let (priv_proc, _) = store
            .upsert_process(
                &auth_a,
                UpsertProcessInput {
                    process_id: None,
                    owner_actor: "act_a".to_owned(),
                    title: "Private Investigation".to_owned(),
                    summary: "Details at /Users/alice/secret-repo".to_owned(),
                    visibility: Visibility::Private,
                    state: "working".to_owned(),
                    participant_actors: vec![],
                    step_title: Some("Step 1".to_owned()),
                    step_detail: None,
                    step_status: Some(ProcessStepStatus::Done),
                },
            )
            .expect("create private process");
        assert!(!priv_proc.summary.contains("/Users/alice"));

        let err = store
            .get_process(&auth_b, &priv_proc.process_id, Some("act_b"))
            .expect_err("bob cannot read private process");
        assert!(matches!(err, StoreError::Forbidden(_)));

        let art_err = store
            .upload_artifact(
                &auth_a,
                UploadArtifactInput {
                    owner_actor: "act_a".to_owned(),
                    kind: "git_patch".to_owned(),
                    title: "leaked key".to_owned(),
                    content_type: None,
                    visibility: Visibility::Team,
                    participant_actors: vec![],
                    body: "-----BEGIN RSA PRIVATE KEY-----\nabc\n".to_owned(),
                },
            )
            .expect_err("pem rejected");
        assert!(matches!(art_err, StoreError::InvalidInput(_)));
    }

    #[test]
    fn atomic_tunnel_pairing_anti_replay_and_route_revocation() {
        let (store, auth_a, auth_b) = setup_store();
        let route = store
            .upsert_tunnel_route(
                &auth_a,
                UpsertTunnelRouteInput {
                    route_id: "rt_alice_mac".to_owned(),
                    node_name: Some("Workstation at /Users/alice/dev".to_owned()),
                    device_id: Some("dev_mac_1".to_owned()),
                    capabilities: vec!["harness".to_owned(), "push".to_owned()],
                },
            )
            .expect("upsert route");
        assert_eq!(route.status, "online");
        assert!(!route.node_name.contains("/Users/alice"));

        let (code, pairing) = store
            .create_tunnel_pairing(
                &auth_a,
                CreateTunnelPairingInput {
                    route_id: route.route_id.clone(),
                    ttl_sec: Some(120),
                },
            )
            .expect("create pairing");
        assert_eq!(pairing.route_id, "rt_alice_mac");

        let redeemed = store
            .redeem_tunnel_pairing(&code, Some("ios-device-1"))
            .expect("first redeem succeeds");
        assert!(redeemed.redeemed_at.is_some());

        let replay = store
            .redeem_tunnel_pairing(&code, Some("ios-device-2"))
            .expect_err("second redeem blocked");
        assert!(matches!(replay, StoreError::Conflict(_)));

        let err_forbid = store
            .revoke_tunnel_route(&auth_b, &route.route_id)
            .expect_err("other user cannot revoke route");
        assert!(matches!(err_forbid, StoreError::Forbidden(_)));

        let revoked = store
            .revoke_tunnel_route(&auth_a, &route.route_id)
            .expect("owner revokes route");
        assert!(revoked.revoked_at.is_some());
        assert_eq!(revoked.status, "revoked");
    }

    #[test]
    fn im_bridge_binding_and_push_subscription_roundtrip() {
        let (store, auth_a, _) = setup_store();
        let sub = store
            .register_push_subscription(
                &auth_a,
                RegisterPushSubscriptionInput {
                    route_id: Some("rt_alice_mac".to_owned()),
                    channel: "lark_im".to_owned(),
                    endpoint: "lark-im://conv/c1".to_owned(),
                    token_or_keys_json: "{\"p256dh\":\"pub\"}".to_owned(),
                    device_label: Some("iPhone".to_owned()),
                },
            )
            .expect("register push sub");
        assert_eq!(sub.channel, "lark_im");
        assert_eq!(
            store
                .list_push_subscriptions(&auth_a, Some("rt_alice_mac"))
                .expect("list subs")
                .len(),
            1
        );

        let binding = store
            .upsert_im_bridge_binding(
                &auth_a,
                UpsertImBridgeBindingInput {
                    channel: "lark_im".to_owned(),
                    conversation_id: "conv_123".to_owned(),
                    route_id: "rt_alice_mac".to_owned(),
                    enabled: Some(true),
                },
            )
            .expect("upsert im binding");
        assert!(binding.enabled);
        let resolved = store
            .resolve_im_bridge_binding(&auth_a.team_id, "lark_im", "conv_123")
            .expect("resolve")
            .expect("binding exists");
        assert_eq!(resolved.route_id, "rt_alice_mac");
    }
}
