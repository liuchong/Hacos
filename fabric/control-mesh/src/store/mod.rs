pub mod inline_tasks;
pub mod models;
pub mod schema;

pub use inline_tasks::InlineTaskStoreService;
pub use models::*;
use rusqlite::{Connection, OptionalExtension, params};
use schema::MESH_SCHEMA_SQL;
use serde_json::Value;
use std::path::Path;
use std::sync::{Arc, Mutex};
use thiserror::Error;
use domain_proto::im::{ImChannel, ImIdentityKind, NormalizedEvent};
use domain_proto::mesh::{
    BusyPolicy, ContextPolicy, DeliveryMode, DeliveryState, DispatchContext, EdgeKind,
    ReplyContext, SubscriptionState, SupervisionState, TargetKind, WorkMarkState,
};

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("json codec error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("revision conflict: expected {expected}, actual {actual}")]
    RevisionConflict { expected: i64, actual: i64 },
    #[error("record not found: {0}")]
    NotFound(String),
    #[error("store mutex poisoned")]
    Poisoned,
    #[error("io error: {0}")]
    Io(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InsertDeliveryOutcome {
    Created,
    Duplicate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkMarkReleaseOutcome {
    StillReferenced { remaining: usize },
    ReadyToRemove { emoji_type: &'static str },
    NotFound,
}

#[derive(Clone)]
pub struct MeshStore {
    conn: Arc<Mutex<Connection>>,
}

impl MeshStore {
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| StoreError::Io(e.to_string()))?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700));
            }
        }
        let conn = Connection::open(path)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
        }
        Self::init_conn(conn)
    }

    pub fn open_in_memory() -> Result<Self, StoreError> {
        let conn = Connection::open_in_memory()?;
        Self::init_conn(conn)
    }

    fn init_conn(conn: Connection) -> Result<Self, StoreError> {
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        conn.pragma_update(None, "busy_timeout", 5000)?;
        conn.execute_batch(MESH_SCHEMA_SQL)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    fn lock_conn(&self) -> Result<std::sync::MutexGuard<'_, Connection>, StoreError> {
        self.conn.lock().map_err(|_| StoreError::Poisoned)
    }

    pub fn upsert_im_connection(&self, rec: &ImConnectionRecord) -> Result<(), StoreError> {
        let conn = self.lock_conn()?;
        conn.execute(
            "INSERT INTO im_connections (
                connection_id, channel, identity_kind, display_name, account_ref, app_id, open_id,
                status, config_json, secret_ref, created_at, updated_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
             ON CONFLICT(connection_id) DO UPDATE SET
                channel=excluded.channel,
                identity_kind=excluded.identity_kind,
                display_name=excluded.display_name,
                account_ref=excluded.account_ref,
                app_id=excluded.app_id,
                open_id=excluded.open_id,
                status=excluded.status,
                config_json=excluded.config_json,
                secret_ref=excluded.secret_ref,
                updated_at=excluded.updated_at",
            params![
                rec.connection_id,
                rec.channel.as_str(),
                rec.identity_kind.as_str(),
                rec.display_name,
                rec.account_ref,
                rec.app_id,
                rec.open_id,
                rec.status,
                serde_json::to_string(&rec.config_json)?,
                rec.secret_ref,
                rec.created_at,
                rec.updated_at,
            ],
        )?;
        Ok(())
    }

    pub fn upsert_subscription(
        &self,
        mut rec: SubscriptionRecord,
        expected_revision: Option<i64>,
    ) -> Result<SubscriptionRecord, StoreError> {
        let conn = self.lock_conn()?;
        let existing_rev: Option<i64> = conn
            .query_row(
                "SELECT revision FROM subscriptions WHERE target_key = ?1",
                params![rec.target_key],
                |row| row.get(0),
            )
            .optional()?;
        match (existing_rev, expected_revision) {
            (Some(actual), Some(expected)) if actual != expected => {
                return Err(StoreError::RevisionConflict { expected, actual });
            }
            (Some(actual), _) => {
                rec.revision = actual + 1;
            }
            (None, Some(expected)) if expected != 0 => {
                return Err(StoreError::RevisionConflict {
                    expected,
                    actual: 0,
                });
            }
            (None, _) => {
                if rec.revision <= 0 {
                    rec.revision = 1;
                }
            }
        }
        conn.execute(
            "INSERT INTO subscriptions (
                target_key, target_kind, target_id, state, revision, delivery_mode, busy_policy,
                rules_json, default_instruction, default_context_policy_json, created_at, updated_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
             ON CONFLICT(target_key) DO UPDATE SET
                target_kind=excluded.target_kind,
                target_id=excluded.target_id,
                state=excluded.state,
                revision=excluded.revision,
                delivery_mode=excluded.delivery_mode,
                busy_policy=excluded.busy_policy,
                rules_json=excluded.rules_json,
                default_instruction=excluded.default_instruction,
                default_context_policy_json=excluded.default_context_policy_json,
                updated_at=excluded.updated_at",
            params![
                rec.target_key,
                rec.target_kind.as_str(),
                rec.target_id,
                rec.state.as_str(),
                rec.revision,
                rec.delivery_mode.as_str(),
                rec.busy_policy.as_str(),
                serde_json::to_string(&rec.rules_json)?,
                rec.default_instruction,
                serde_json::to_string(&rec.default_context_policy)?,
                rec.created_at,
                rec.updated_at,
            ],
        )?;
        Ok(rec)
    }

    pub fn list_active_subscriptions(&self) -> Result<Vec<SubscriptionRecord>, StoreError> {
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT target_key, target_kind, target_id, state, revision, delivery_mode, busy_policy,
                    rules_json, default_instruction, default_context_policy_json, created_at, updated_at
             FROM subscriptions WHERE state = 'active' ORDER BY created_at ASC",
        )?;
        let rows = stmt.query_map([], row_to_subscription)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row??);
        }
        Ok(out)
    }

    pub fn get_subscription(&self, target_key: &str) -> Result<Option<SubscriptionRecord>, StoreError> {
        let conn = self.lock_conn()?;
        let res = conn
            .query_row(
                "SELECT target_key, target_kind, target_id, state, revision, delivery_mode, busy_policy,
                        rules_json, default_instruction, default_context_policy_json, created_at, updated_at
                 FROM subscriptions WHERE target_key = ?1",
                params![target_key],
                row_to_subscription,
            )
            .optional()?;
        match res {
            Some(inner) => Ok(Some(inner?)),
            None => Ok(None),
        }
    }

    pub fn upsert_session_rules(
        &self,
        mut rec: SessionRuleRecord,
        expected_revision: Option<i64>,
    ) -> Result<SessionRuleRecord, StoreError> {
        let conn = self.lock_conn()?;
        let existing_rev: Option<i64> = conn
            .query_row(
                "SELECT revision FROM session_rules WHERE target_key = ?1",
                params![rec.target_key],
                |row| row.get(0),
            )
            .optional()?;
        match (existing_rev, expected_revision) {
            (Some(actual), Some(expected)) if actual != expected => {
                return Err(StoreError::RevisionConflict { expected, actual });
            }
            (Some(actual), _) => rec.revision = actual + 1,
            (None, Some(expected)) if expected != 0 => {
                return Err(StoreError::RevisionConflict {
                    expected,
                    actual: 0,
                });
            }
            (None, _) => {
                if rec.revision <= 0 {
                    rec.revision = 1;
                }
            }
        }
        conn.execute(
            "INSERT INTO session_rules (
                target_key, revision, markdown_text, reply_routes_json, opening_template_id, updated_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(target_key) DO UPDATE SET
                revision=excluded.revision,
                markdown_text=excluded.markdown_text,
                reply_routes_json=excluded.reply_routes_json,
                opening_template_id=excluded.opening_template_id,
                updated_at=excluded.updated_at",
            params![
                rec.target_key,
                rec.revision,
                rec.markdown_text,
                serde_json::to_string(&rec.reply_routes_json)?,
                rec.opening_template_id,
                rec.updated_at,
            ],
        )?;
        Ok(rec)
    }

    pub fn get_session_rules(&self, target_key: &str) -> Result<Option<SessionRuleRecord>, StoreError> {
        let conn = self.lock_conn()?;
        let res = conn
            .query_row(
                "SELECT target_key, revision, markdown_text, reply_routes_json, opening_template_id, updated_at
                 FROM session_rules WHERE target_key = ?1",
                params![target_key],
                |row| {
                    let routes_raw: String = row.get(3)?;
                    Ok(serde_json::from_str::<Value>(&routes_raw).map(|reply_routes_json| {
                        SessionRuleRecord {
                            target_key: row.get(0).unwrap_or_default(),
                            revision: row.get(1).unwrap_or(1),
                            markdown_text: row.get(2).unwrap_or_default(),
                            reply_routes_json,
                            opening_template_id: row.get(4).unwrap_or(None),
                            updated_at: row.get(5).unwrap_or(0),
                        }
                    }))
                },
            )
            .optional()?;
        match res {
            Some(inner) => Ok(Some(inner?)),
            None => Ok(None),
        }
    }

    pub fn upsert_opening_template(&self, rec: &OpeningTemplateRecord) -> Result<(), StoreError> {
        let conn = self.lock_conn()?;
        conn.execute(
            "INSERT INTO opening_templates (
                template_id, name, category, description, instruction_markdown, default_rules_json, updated_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(template_id) DO UPDATE SET
                name=excluded.name,
                category=excluded.category,
                description=excluded.description,
                instruction_markdown=excluded.instruction_markdown,
                default_rules_json=excluded.default_rules_json,
                updated_at=excluded.updated_at",
            params![
                rec.template_id,
                rec.name,
                rec.category,
                rec.description,
                rec.instruction_markdown,
                serde_json::to_string(&rec.default_rules_json)?,
                rec.updated_at,
            ],
        )?;
        Ok(())
    }

    pub fn get_opening_template(
        &self,
        template_id: &str,
    ) -> Result<Option<OpeningTemplateRecord>, StoreError> {
        let conn = self.lock_conn()?;
        let res = conn
            .query_row(
                "SELECT template_id, name, category, description, instruction_markdown, default_rules_json, updated_at
                 FROM opening_templates WHERE template_id = ?1",
                params![template_id],
                |row| {
                    let raw: String = row.get(5)?;
                    Ok(serde_json::from_str::<Value>(&raw).map(|default_rules_json| {
                        OpeningTemplateRecord {
                            template_id: row.get(0).unwrap_or_default(),
                            name: row.get(1).unwrap_or_default(),
                            category: row.get(2).unwrap_or_default(),
                            description: row.get(3).unwrap_or_default(),
                            instruction_markdown: row.get(4).unwrap_or_default(),
                            default_rules_json,
                            updated_at: row.get(6).unwrap_or(0),
                        }
                    }))
                },
            )
            .optional()?;
        match res {
            Some(inner) => Ok(Some(inner?)),
            None => Ok(None),
        }
    }

    pub fn upsert_subscription_group(&self, rec: &SubscriptionGroupRecord) -> Result<(), StoreError> {
        let conn = self.lock_conn()?;
        conn.execute(
            "INSERT INTO subscription_groups (
                group_id, name, strategy, member_agent_ids_json, cursor_index, enabled, created_at, updated_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT(group_id) DO UPDATE SET
                name=excluded.name,
                strategy=excluded.strategy,
                member_agent_ids_json=excluded.member_agent_ids_json,
                cursor_index=excluded.cursor_index,
                enabled=excluded.enabled,
                updated_at=excluded.updated_at",
            params![
                rec.group_id,
                rec.name,
                rec.strategy.as_str(),
                serde_json::to_string(&rec.member_agent_ids)?,
                rec.cursor_index,
                i32::from(rec.enabled),
                rec.created_at,
                rec.updated_at,
            ],
        )?;
        Ok(())
    }

    pub fn select_group_member(&self, group_id: &str) -> Result<Option<String>, StoreError> {
        let mut conn = self.lock_conn()?;
        let tx = conn.transaction()?;
        let row: Option<(String, String, i64, i32)> = tx
            .query_row(
                "SELECT strategy, member_agent_ids_json, cursor_index, enabled
                 FROM subscription_groups WHERE group_id = ?1",
                params![group_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?;
        let Some((strategy, members_raw, cursor_index, enabled)) = row else {
            return Ok(None);
        };
        if enabled == 0 {
            return Ok(None);
        }
        let members: Vec<String> = serde_json::from_str(&members_raw)?;
        if members.is_empty() {
            return Ok(None);
        }
        let len = members.len() as i64;
        let idx = match strategy.as_str() {
            "round_robin" => ((cursor_index.rem_euclid(len)) as usize, cursor_index + 1),
            "random" => {
                let hash_idx = (uuid::Uuid::new_v4().as_u128() % (members.len() as u128)) as usize;
                (hash_idx, cursor_index + 1)
            }
            "priority" => (0usize, cursor_index),
            "least_busy" => {
                let mut best_idx = 0usize;
                let mut best_count = i64::MAX;
                for (i, agent_id) in members.iter().enumerate() {
                    let active: i64 = tx.query_row(
                        "SELECT COUNT(*) FROM deliveries
                         WHERE target_agent_id = ?1 AND state IN ('ready', 'submitting')",
                        params![agent_id],
                        |r| r.get(0),
                    )?;
                    if active < best_count {
                        best_count = active;
                        best_idx = i;
                    }
                }
                (best_idx, cursor_index)
            }
            _ => (0usize, cursor_index),
        };
        let next_cursor = idx.1;
        tx.execute(
            "UPDATE subscription_groups SET cursor_index = ?2 WHERE group_id = ?1",
            params![group_id, next_cursor],
        )?;
        tx.commit()?;
        Ok(members.get(idx.0).cloned())
    }

    pub fn insert_reply_context(&self, ctx: &ReplyContext) -> Result<(), StoreError> {
        let conn = self.lock_conn()?;
        conn.execute(
            "INSERT OR IGNORE INTO reply_contexts (
                reply_context_id, channel, connection_id, conversation_id, message_id,
                thread_id, root_message_id, fixed_identity_kind, expires_at, created_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            params![
                ctx.reply_context_id,
                ctx.channel.as_str(),
                ctx.connection_id,
                ctx.conversation_id,
                ctx.message_id,
                ctx.thread_id,
                ctx.root_message_id,
                ctx.fixed_identity_kind.as_str(),
                ctx.expires_at,
                ctx.created_at,
            ],
        )?;
        Ok(())
    }

    pub fn get_reply_context(
        &self,
        reply_context_id: &str,
    ) -> Result<Option<ReplyContext>, StoreError> {
        let conn = self.lock_conn()?;
        conn.query_row(
            "SELECT reply_context_id, channel, connection_id, conversation_id, message_id,
                    thread_id, root_message_id, fixed_identity_kind, expires_at, created_at
             FROM reply_contexts WHERE reply_context_id = ?1",
            params![reply_context_id],
            |row| {
                let ch: String = row.get(1)?;
                let kind: String = row.get(7)?;
                Ok(ReplyContext {
                    reply_context_id: row.get(0)?,
                    channel: parse_channel(&ch),
                    connection_id: row.get(2)?,
                    conversation_id: row.get(3)?,
                    message_id: row.get(4)?,
                    thread_id: row.get(5)?,
                    root_message_id: row.get(6)?,
                    fixed_identity_kind: parse_identity_kind(&kind),
                    expires_at: row.get(8)?,
                    created_at: row.get(9)?,
                })
            },
        )
        .optional()
        .map_err(StoreError::from)
    }

    pub fn insert_delivery_idempotent(
        &self,
        rec: &DeliveryRecord,
    ) -> Result<InsertDeliveryOutcome, StoreError> {
        let conn = self.lock_conn()?;
        let affected = conn.execute(
            "INSERT OR IGNORE INTO deliveries (
                delivery_id, origin, target_key, target_agent_id, source_event_id, idempotency_key,
                delivery_seq, state, reply_context_id, dispatch_context_id, payload_json, error_code,
                created_at, updated_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
            params![
                rec.delivery_id,
                rec.origin,
                rec.target_key,
                rec.target_agent_id,
                rec.source_event_id,
                rec.idempotency_key,
                rec.delivery_seq,
                rec.state.as_str(),
                rec.reply_context_id,
                rec.dispatch_context_id,
                serde_json::to_string(&rec.payload_json)?,
                rec.error_code,
                rec.created_at,
                rec.updated_at,
            ],
        )?;
        Ok(if affected == 0 {
            InsertDeliveryOutcome::Duplicate
        } else {
            InsertDeliveryOutcome::Created
        })
    }

    pub fn update_delivery_state(
        &self,
        delivery_id: &str,
        state: DeliveryState,
        error_code: Option<&str>,
        updated_at: i64,
    ) -> Result<(), StoreError> {
        let conn = self.lock_conn()?;
        conn.execute(
            "UPDATE deliveries SET state = ?2, error_code = ?3, updated_at = ?4 WHERE delivery_id = ?1",
            params![delivery_id, state.as_str(), error_code, updated_at],
        )?;
        Ok(())
    }

    pub fn update_delivery_result(
        &self,
        delivery_id: &str,
        state: DeliveryState,
        payload_json: &Value,
        error_code: Option<&str>,
        updated_at: i64,
    ) -> Result<(), StoreError> {
        let conn = self.lock_conn()?;
        conn.execute(
            "UPDATE deliveries SET state = ?2, payload_json = ?3, error_code = ?4, updated_at = ?5 WHERE delivery_id = ?1",
            params![
                delivery_id,
                state.as_str(),
                serde_json::to_string(payload_json)?,
                error_code,
                updated_at
            ],
        )?;
        Ok(())
    }

    pub fn get_delivery(&self, delivery_id: &str) -> Result<Option<DeliveryRecord>, StoreError> {
        let conn = self.lock_conn()?;
        let res = conn
            .query_row(
                "SELECT delivery_id, origin, target_key, target_agent_id, source_event_id, idempotency_key,
                        delivery_seq, state, reply_context_id, dispatch_context_id, payload_json, error_code,
                        created_at, updated_at
                 FROM deliveries WHERE delivery_id = ?1",
                params![delivery_id],
                row_to_delivery,
            )
            .optional()?;
        match res {
            Some(inner) => Ok(Some(inner?)),
            None => Ok(None),
        }
    }

    pub fn get_delivery_by_idempotency_key(
        &self,
        idempotency_key: &str,
    ) -> Result<Option<DeliveryRecord>, StoreError> {
        let conn = self.lock_conn()?;
        let res = conn
            .query_row(
                "SELECT delivery_id, origin, target_key, target_agent_id, source_event_id, idempotency_key,
                        delivery_seq, state, reply_context_id, dispatch_context_id, payload_json, error_code,
                        created_at, updated_at
                 FROM deliveries WHERE idempotency_key = ?1",
                params![idempotency_key],
                row_to_delivery,
            )
            .optional()?;
        match res {
            Some(inner) => Ok(Some(inner?)),
            None => Ok(None),
        }
    }

    /// Ensures a single shared `work_marks` record exists per `(channel, connection_id, conversation_id, message_id, emoji_type)`,
    /// appending `delivery_id` to `ref_delivery_ids`. Returns `(record, needs_remote_add)`.
    #[allow(clippy::too_many_arguments)]
    pub fn acquire_work_mark_ref(
        &self,
        channel: ImChannel,
        connection_id: &str,
        conversation_id: &str,
        message_id: &str,
        emoji_type: &str,
        delivery_id: &str,
        now_ms: i64,
        lease_ms: i64,
    ) -> Result<(WorkMarkRecord, bool), StoreError> {
        let mut conn = self.lock_conn()?;
        let tx = conn.transaction()?;
        let existing: Option<(String, String, String, String, i64, i64)> = tx
            .query_row(
                "SELECT mark_id, reaction_id, ref_delivery_ids_json, state, lease_expires_at, updated_at
                 FROM work_marks
                 WHERE channel = ?1 AND connection_id = ?2 AND conversation_id = ?3
                   AND message_id = ?4 AND emoji_type = ?5",
                params![
                    channel.as_str(),
                    connection_id,
                    conversation_id,
                    message_id,
                    emoji_type
                ],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)),
            )
            .optional()?;
        if let Some((mark_id, reaction_id, refs_raw, state_str, _, _)) = existing {
            let mut refs: Vec<String> = serde_json::from_str(&refs_raw)?;
            if state_str == "done" {
                refs.clear();
            }
            if !refs.iter().any(|id| id == delivery_id) {
                refs.push(delivery_id.to_string());
            }
            let new_state = if reaction_id.is_empty() {
                WorkMarkState::Pending
            } else {
                WorkMarkState::Active
            };
            let lease_expires_at = now_ms + lease_ms;
            tx.execute(
                "UPDATE work_marks SET ref_delivery_ids_json = ?2, state = ?3, lease_expires_at = ?4, updated_at = ?5
                 WHERE mark_id = ?1",
                params![
                    mark_id,
                    serde_json::to_string(&refs)?,
                    new_state.as_str(),
                    lease_expires_at,
                    now_ms
                ],
            )?;
            tx.commit()?;
            let needs_add = reaction_id.is_empty();
            return Ok((
                WorkMarkRecord {
                    mark_id,
                    channel,
                    connection_id: connection_id.to_string(),
                    conversation_id: conversation_id.to_string(),
                    message_id: message_id.to_string(),
                    emoji_type: emoji_type.to_string(),
                    reaction_id,
                    ref_delivery_ids: refs,
                    state: new_state,
                    lease_expires_at,
                    updated_at: now_ms,
                },
                needs_add,
            ));
        }

        let mark_id = format!("mk_{}", uuid::Uuid::new_v4().simple());
        let refs = vec![delivery_id.to_string()];
        let lease_expires_at = now_ms + lease_ms;
        tx.execute(
            "INSERT INTO work_marks (
                mark_id, channel, connection_id, conversation_id, message_id, emoji_type,
                reaction_id, ref_delivery_ids_json, state, lease_expires_at, updated_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, '', ?7, 'pending', ?8, ?9)",
            params![
                mark_id,
                channel.as_str(),
                connection_id,
                conversation_id,
                message_id,
                emoji_type,
                serde_json::to_string(&refs)?,
                lease_expires_at,
                now_ms
            ],
        )?;
        tx.commit()?;
        Ok((
            WorkMarkRecord {
                mark_id,
                channel,
                connection_id: connection_id.to_string(),
                conversation_id: conversation_id.to_string(),
                message_id: message_id.to_string(),
                emoji_type: emoji_type.to_string(),
                reaction_id: String::new(),
                ref_delivery_ids: refs,
                state: WorkMarkState::Pending,
                lease_expires_at,
                updated_at: now_ms,
            },
            true,
        ))
    }

    pub fn set_work_mark_reaction(
        &self,
        mark_id: &str,
        reaction_id: &str,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let conn = self.lock_conn()?;
        conn.execute(
            "UPDATE work_marks SET reaction_id = ?2, state = 'active', updated_at = ?3 WHERE mark_id = ?1",
            params![mark_id, reaction_id, now_ms],
        )?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn release_work_mark_ref(
        &self,
        channel: ImChannel,
        connection_id: &str,
        conversation_id: &str,
        message_id: &str,
        emoji_type: &str,
        delivery_id: &str,
        now_ms: i64,
    ) -> Result<Option<WorkMarkRecord>, StoreError> {
        let mut conn = self.lock_conn()?;
        let tx = conn.transaction()?;
        let existing: Option<(String, String, String, i64)> = tx
            .query_row(
                "SELECT mark_id, reaction_id, ref_delivery_ids_json, lease_expires_at
                 FROM work_marks
                 WHERE channel = ?1 AND connection_id = ?2 AND conversation_id = ?3
                   AND message_id = ?4 AND emoji_type = ?5 AND state != 'done'",
                params![
                    channel.as_str(),
                    connection_id,
                    conversation_id,
                    message_id,
                    emoji_type
                ],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?;
        let Some((mark_id, reaction_id, refs_raw, lease_expires_at)) = existing else {
            return Ok(None);
        };
        let mut refs: Vec<String> = serde_json::from_str(&refs_raw)?;
        refs.retain(|id| id != delivery_id);
        let state = if refs.is_empty() {
            WorkMarkState::Cleaning
        } else {
            WorkMarkState::Active
        };
        tx.execute(
            "UPDATE work_marks SET ref_delivery_ids_json = ?2, state = ?3, updated_at = ?4 WHERE mark_id = ?1",
            params![mark_id, serde_json::to_string(&refs)?, state.as_str(), now_ms],
        )?;
        tx.commit()?;
        Ok(Some(WorkMarkRecord {
            mark_id,
            channel,
            connection_id: connection_id.to_string(),
            conversation_id: conversation_id.to_string(),
            message_id: message_id.to_string(),
            emoji_type: emoji_type.to_string(),
            reaction_id,
            ref_delivery_ids: refs,
            state,
            lease_expires_at,
            updated_at: now_ms,
        }))
    }

    pub fn mark_work_mark_done(&self, mark_id: &str, now_ms: i64) -> Result<(), StoreError> {
        let conn = self.lock_conn()?;
        conn.execute(
            "UPDATE work_marks SET state = 'done', ref_delivery_ids_json = '[]', updated_at = ?2 WHERE mark_id = ?1",
            params![mark_id, now_ms],
        )?;
        Ok(())
    }

    pub fn list_expired_work_marks(&self, now_ms: i64) -> Result<Vec<WorkMarkRecord>, StoreError> {
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT mark_id, channel, connection_id, conversation_id, message_id, emoji_type,
                    reaction_id, ref_delivery_ids_json, state, lease_expires_at, updated_at
             FROM work_marks
             WHERE state IN ('pending', 'active') AND lease_expires_at <= ?1",
        )?;
        let rows = stmt.query_map(params![now_ms], |row| {
            let ch: String = row.get(1)?;
            let refs_raw: String = row.get(7)?;
            let state_raw: String = row.get(8)?;
            Ok(serde_json::from_str::<Vec<String>>(&refs_raw).map(|ref_delivery_ids| {
                WorkMarkRecord {
                    mark_id: row.get(0).unwrap_or_default(),
                    channel: parse_channel(&ch),
                    connection_id: row.get(2).unwrap_or_default(),
                    conversation_id: row.get(3).unwrap_or_default(),
                    message_id: row.get(4).unwrap_or_default(),
                    emoji_type: row.get(5).unwrap_or_default(),
                    reaction_id: row.get(6).unwrap_or_default(),
                    ref_delivery_ids,
                    state: parse_work_mark_state(&state_raw),
                    lease_expires_at: row.get(9).unwrap_or(0),
                    updated_at: row.get(10).unwrap_or(0),
                }
            }))
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row??);
        }
        Ok(out)
    }

    pub fn record_echo(
        &self,
        channel: ImChannel,
        connection_id: &str,
        message_id: &str,
        expires_at: i64,
    ) -> Result<(), StoreError> {
        let echo_key = format!("{}:{}:{}", channel.as_str(), connection_id, message_id);
        let conn = self.lock_conn()?;
        conn.execute(
            "INSERT INTO echo_index (echo_key, channel, connection_id, message_id, expires_at)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(echo_key) DO UPDATE SET expires_at = excluded.expires_at",
            params![echo_key, channel.as_str(), connection_id, message_id, expires_at],
        )?;
        Ok(())
    }

    pub fn is_echo(
        &self,
        channel: ImChannel,
        connection_id: &str,
        message_id: &str,
        now_ms: i64,
    ) -> Result<bool, StoreError> {
        let echo_key = format!("{}:{}:{}", channel.as_str(), connection_id, message_id);
        let conn = self.lock_conn()?;
        let found: Option<i64> = conn
            .query_row(
                "SELECT expires_at FROM echo_index WHERE echo_key = ?1 AND expires_at > ?2",
                params![echo_key, now_ms],
                |r| r.get(0),
            )
            .optional()?;
        Ok(found.is_some())
    }

    pub fn upsert_trigger_filter(&self, rec: &TriggerFilterRecord) -> Result<(), StoreError> {
        let conn = self.lock_conn()?;
        conn.execute(
            "INSERT INTO trigger_filters (
                filter_id, scope, sender_pattern, keyword_pattern, channel_filter, enabled, updated_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(filter_id) DO UPDATE SET
                scope=excluded.scope,
                sender_pattern=excluded.sender_pattern,
                keyword_pattern=excluded.keyword_pattern,
                channel_filter=excluded.channel_filter,
                enabled=excluded.enabled,
                updated_at=excluded.updated_at",
            params![
                rec.filter_id,
                rec.scope,
                rec.sender_pattern,
                rec.keyword_pattern,
                rec.channel_filter,
                i32::from(rec.enabled),
                rec.updated_at,
            ],
        )?;
        Ok(())
    }

    pub fn list_enabled_trigger_filters(&self) -> Result<Vec<TriggerFilterRecord>, StoreError> {
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT filter_id, scope, sender_pattern, keyword_pattern, channel_filter, enabled, updated_at
             FROM trigger_filters WHERE enabled = 1",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(TriggerFilterRecord {
                filter_id: row.get(0)?,
                scope: row.get(1)?,
                sender_pattern: row.get(2)?,
                keyword_pattern: row.get(3)?,
                channel_filter: row.get(4)?,
                enabled: row.get::<_, i32>(5)? != 0,
                updated_at: row.get(6)?,
            })
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn upsert_recipient_optout(&self, rec: &RecipientOptoutRecord) -> Result<(), StoreError> {
        let conn = self.lock_conn()?;
        conn.execute(
            "INSERT INTO recipient_optouts (target_type, principal_id, channel, reason, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(target_type, principal_id, channel) DO UPDATE SET
                reason=excluded.reason, created_at=excluded.created_at",
            params![
                rec.target_type,
                rec.principal_id,
                rec.channel.as_str(),
                rec.reason,
                rec.created_at,
            ],
        )?;
        Ok(())
    }

    pub fn is_recipient_opted_out(
        &self,
        target_type: &str,
        principal_id: &str,
        channel: ImChannel,
    ) -> Result<bool, StoreError> {
        let conn = self.lock_conn()?;
        let found: Option<String> = conn
            .query_row(
                "SELECT reason FROM recipient_optouts
                 WHERE target_type = ?1 AND principal_id = ?2 AND channel = ?3",
                params![target_type, principal_id, channel.as_str()],
                |r| r.get(0),
            )
            .optional()?;
        if found.is_some() {
            return Ok(true);
        }
        let policy_allowed: Option<i32> = conn
            .query_row(
                "SELECT allowed FROM recipient_policies
                 WHERE target_type = ?1 AND principal_id = ?2 AND channel = ?3",
                params![target_type, principal_id, channel.as_str()],
                |r| r.get(0),
            )
            .optional()?;
        Ok(policy_allowed == Some(0))
    }

    pub fn record_im_event(&self, event: &NormalizedEvent) -> Result<(), StoreError> {
        let conn = self.lock_conn()?;
        conn.execute(
            "INSERT OR REPLACE INTO im_events (
                event_id, channel, connection_id, conversation_id, created_at_ms, payload_json
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                event.event_id,
                event.channel.as_str(),
                event.connection_id,
                event.conversation_id,
                event.created_at_ms,
                serde_json::to_string(event)?,
            ],
        )?;
        Ok(())
    }

    pub fn list_recent_im_events(
        &self,
        conversation_id: &str,
        limit: usize,
    ) -> Result<Vec<NormalizedEvent>, StoreError> {
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT payload_json FROM im_events
             WHERE conversation_id = ?1
             ORDER BY created_at_ms DESC LIMIT ?2",
        )?;
        let rows = stmt.query_map(params![conversation_id, limit as i64], |r| {
            let raw: String = r.get(0)?;
            Ok(raw)
        })?;
        let mut out = Vec::new();
        for raw in rows {
            out.push(serde_json::from_str::<NormalizedEvent>(&raw?)?);
        }
        out.reverse();
        Ok(out)
    }

    pub fn get_im_events_by_ids(
        &self,
        event_ids: &[String],
    ) -> Result<Vec<NormalizedEvent>, StoreError> {
        let conn = self.lock_conn()?;
        let mut out = Vec::new();
        for id in event_ids {
            if let Some(raw) = conn
                .query_row(
                    "SELECT payload_json FROM im_events WHERE event_id = ?1",
                    params![id],
                    |r| r.get::<_, String>(0),
                )
                .optional()?
            {
                out.push(serde_json::from_str::<NormalizedEvent>(&raw)?);
            }
        }
        Ok(out)
    }

    pub fn count_table_rows(&self, table: &str) -> Result<i64, StoreError> {
        let allowed = matches!(
            table,
            "deliveries" | "work_marks" | "im_events" | "subscriptions" | "dispatch_contexts"
        );
        if !allowed {
            return Err(StoreError::NotFound(format!("disallowed table {table}")));
        }
        let conn = self.lock_conn()?;
        let sql = format!("SELECT COUNT(*) FROM {table}");
        let count: i64 = conn.query_row(&sql, [], |r| r.get(0))?;
        Ok(count)
    }

    pub fn upsert_edge(&self, edge: &MeshEdgeRecord) -> Result<(), StoreError> {
        let conn = self.lock_conn()?;
        conn.execute(
            "INSERT INTO mesh_edges (
                edge_id, kind, source_node_id, target_node_id, ref_id, enabled, metadata_json, updated_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT(edge_id) DO UPDATE SET
                kind=excluded.kind,
                source_node_id=excluded.source_node_id,
                target_node_id=excluded.target_node_id,
                ref_id=excluded.ref_id,
                enabled=excluded.enabled,
                metadata_json=excluded.metadata_json,
                updated_at=excluded.updated_at",
            params![
                edge.edge_id,
                edge.kind.as_str(),
                edge.source_node_id,
                edge.target_node_id,
                edge.ref_id,
                i32::from(edge.enabled),
                serde_json::to_string(&edge.metadata_json)?,
                edge.updated_at,
            ],
        )?;
        Ok(())
    }

    pub fn rewire_edge(
        &self,
        edge_id: &str,
        new_target_node_id: &str,
        migrate_context: Option<&DispatchContext>,
        now_ms: i64,
    ) -> Result<MeshEdgeRecord, StoreError> {
        let mut conn = self.lock_conn()?;
        let tx = conn.transaction()?;
        let existing: Option<(String, String, String, i32, String)> = tx
            .query_row(
                "SELECT kind, source_node_id, ref_id, enabled, metadata_json
                 FROM mesh_edges WHERE edge_id = ?1",
                params![edge_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .optional()?;
        let Some((kind_str, source_node_id, ref_id, enabled_int, metadata_raw)) = existing else {
            return Err(StoreError::NotFound(format!("edge {edge_id}")));
        };
        tx.execute(
            "UPDATE mesh_edges SET target_node_id = ?2, updated_at = ?3 WHERE edge_id = ?1",
            params![edge_id, new_target_node_id, now_ms],
        )?;
        if let Some(ctx) = migrate_context {
            tx.execute(
                "INSERT INTO dispatch_contexts (
                    context_id, from_agent_id, to_agent_id, root_delivery_id, reply_context_id,
                    summary, payload_json, created_at
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![
                    ctx.context_id,
                    ctx.from_agent_id,
                    ctx.to_agent_id,
                    ctx.root_delivery_id,
                    ctx.reply_context_id,
                    ctx.summary,
                    serde_json::to_string(&ctx.payload_json)?,
                    ctx.created_at,
                ],
            )?;
        }
        tx.commit()?;
        Ok(MeshEdgeRecord {
            edge_id: edge_id.to_string(),
            kind: parse_edge_kind(&kind_str),
            source_node_id,
            target_node_id: new_target_node_id.to_string(),
            ref_id,
            enabled: enabled_int != 0,
            metadata_json: serde_json::from_str(&metadata_raw)?,
            updated_at: now_ms,
        })
    }

    pub fn upsert_supervision(&self, rec: &SessionSupervisionRecord) -> Result<(), StoreError> {
        let conn = self.lock_conn()?;
        conn.execute(
            "INSERT INTO session_supervisions (
                target_key, state, idle_threshold_sec, resume_prompt, max_retries,
                retry_count, next_check_at, last_resumed_at, updated_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(target_key) DO UPDATE SET
                state=excluded.state,
                idle_threshold_sec=excluded.idle_threshold_sec,
                resume_prompt=excluded.resume_prompt,
                max_retries=excluded.max_retries,
                retry_count=excluded.retry_count,
                next_check_at=excluded.next_check_at,
                last_resumed_at=excluded.last_resumed_at,
                updated_at=excluded.updated_at",
            params![
                rec.target_key,
                rec.state.as_str(),
                rec.idle_threshold_sec,
                rec.resume_prompt,
                rec.max_retries,
                rec.retry_count,
                rec.next_check_at,
                rec.last_resumed_at,
                rec.updated_at,
            ],
        )?;
        Ok(())
    }

    pub fn get_supervision(
        &self,
        target_key: &str,
    ) -> Result<Option<SessionSupervisionRecord>, StoreError> {
        let conn = self.lock_conn()?;
        conn.query_row(
            "SELECT target_key, state, idle_threshold_sec, resume_prompt, max_retries,
                    retry_count, next_check_at, last_resumed_at, updated_at
             FROM session_supervisions WHERE target_key = ?1",
            params![target_key],
            row_to_supervision,
        )
        .optional()
        .map_err(StoreError::from)
    }

    pub fn list_active_supervisions(&self) -> Result<Vec<SessionSupervisionRecord>, StoreError> {
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT target_key, state, idle_threshold_sec, resume_prompt, max_retries,
                    retry_count, next_check_at, last_resumed_at, updated_at
             FROM session_supervisions WHERE state = 'active'",
        )?;
        let rows = stmt.query_map([], row_to_supervision)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    pub fn list_im_connections(&self) -> Result<Vec<ImConnectionRecord>, StoreError> {
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT connection_id, channel, identity_kind, display_name, account_ref, app_id,
                    open_id, status, config_json, secret_ref, created_at, updated_at
             FROM im_connections ORDER BY created_at ASC",
        )?;
        let rows = stmt.query_map([], |row| {
            let ch: String = row.get(1)?;
            let kind: String = row.get(2)?;
            let cfg_raw: String = row.get(8)?;
            Ok(serde_json::from_str::<Value>(&cfg_raw).map(|config_json| ImConnectionRecord {
                connection_id: row.get(0).unwrap_or_default(),
                channel: parse_channel(&ch),
                identity_kind: parse_identity_kind(&kind),
                display_name: row.get(3).unwrap_or_default(),
                account_ref: row.get(4).unwrap_or_default(),
                app_id: row.get(5).unwrap_or_default(),
                open_id: row.get(6).unwrap_or_default(),
                status: row.get(7).unwrap_or_default(),
                config_json,
                secret_ref: row.get(9).unwrap_or_default(),
                created_at: row.get(10).unwrap_or(0),
                updated_at: row.get(11).unwrap_or(0),
            }))
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r??);
        }
        Ok(out)
    }

    pub fn upsert_mesh_agent(&self, rec: &MeshAgentRecord) -> Result<(), StoreError> {
        let conn = self.lock_conn()?;
        conn.execute(
            "INSERT INTO mesh_agents (
                agent_id, scope, provider, instance_id, instance_epoch, native_session_id,
                node_route_id, directory, title, capabilities_json, state, last_seen_at, metadata_json
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
             ON CONFLICT(agent_id) DO UPDATE SET
                scope=excluded.scope,
                provider=excluded.provider,
                instance_id=excluded.instance_id,
                instance_epoch=excluded.instance_epoch,
                native_session_id=excluded.native_session_id,
                node_route_id=excluded.node_route_id,
                directory=excluded.directory,
                title=excluded.title,
                capabilities_json=excluded.capabilities_json,
                state=excluded.state,
                last_seen_at=excluded.last_seen_at,
                metadata_json=excluded.metadata_json",
            params![
                rec.agent_id,
                rec.scope,
                rec.provider,
                rec.instance_id,
                rec.instance_epoch,
                rec.native_session_id,
                rec.node_route_id,
                rec.directory,
                rec.title,
                serde_json::to_string(&rec.capabilities_json)?,
                rec.state,
                rec.last_seen_at,
                serde_json::to_string(&rec.metadata_json)?,
            ],
        )?;
        Ok(())
    }

    pub fn get_mesh_agent(&self, agent_id: &str) -> Result<Option<MeshAgentRecord>, StoreError> {
        let conn = self.lock_conn()?;
        let res = conn
            .query_row(
                "SELECT agent_id, scope, provider, instance_id, instance_epoch, native_session_id,
                        node_route_id, directory, title, capabilities_json, state, last_seen_at, metadata_json
                 FROM mesh_agents WHERE agent_id = ?1",
                params![agent_id],
                row_to_mesh_agent,
            )
            .optional()?;
        match res {
            Some(inner) => Ok(Some(inner?)),
            None => Ok(None),
        }
    }

    pub fn list_mesh_agents(&self) -> Result<Vec<MeshAgentRecord>, StoreError> {
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT agent_id, scope, provider, instance_id, instance_epoch, native_session_id,
                    node_route_id, directory, title, capabilities_json, state, last_seen_at, metadata_json
             FROM mesh_agents ORDER BY last_seen_at DESC",
        )?;
        let rows = stmt.query_map([], row_to_mesh_agent)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row??);
        }
        Ok(out)
    }

    pub fn update_agent_epoch_and_metadata(
        &self,
        agent_id: &str,
        instance_epoch: i64,
        metadata_json: &Value,
        last_seen_at: i64,
    ) -> Result<(), StoreError> {
        let conn = self.lock_conn()?;
        conn.execute(
            "UPDATE mesh_agents SET instance_epoch = ?2, metadata_json = ?3, last_seen_at = ?4, state = 'online'
             WHERE agent_id = ?1",
            params![agent_id, instance_epoch, serde_json::to_string(metadata_json)?, last_seen_at],
        )?;
        Ok(())
    }

    pub fn insert_dispatch_context(&self, ctx: &DispatchContext) -> Result<(), StoreError> {
        let conn = self.lock_conn()?;
        conn.execute(
            "INSERT INTO dispatch_contexts (
                context_id, from_agent_id, to_agent_id, root_delivery_id, reply_context_id,
                summary, payload_json, created_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                ctx.context_id,
                ctx.from_agent_id,
                ctx.to_agent_id,
                ctx.root_delivery_id,
                ctx.reply_context_id,
                ctx.summary,
                serde_json::to_string(&ctx.payload_json)?,
                ctx.created_at,
            ],
        )?;
        Ok(())
    }

    pub fn get_dispatch_context(
        &self,
        context_id: &str,
    ) -> Result<Option<DispatchContext>, StoreError> {
        let conn = self.lock_conn()?;
        let res = conn
            .query_row(
                "SELECT context_id, from_agent_id, to_agent_id, root_delivery_id, reply_context_id,
                        summary, payload_json, created_at
                 FROM dispatch_contexts WHERE context_id = ?1",
                params![context_id],
                |row| {
                    let payload_raw: String = row.get(6)?;
                    Ok(serde_json::from_str::<Value>(&payload_raw).map(|payload_json| {
                        DispatchContext {
                            context_id: row.get(0).unwrap_or_default(),
                            from_agent_id: row.get(1).unwrap_or_default(),
                            to_agent_id: row.get(2).unwrap_or_default(),
                            root_delivery_id: row.get(3).unwrap_or_default(),
                            reply_context_id: row.get(4).unwrap_or(None),
                            summary: row.get(5).unwrap_or_default(),
                            payload_json,
                            created_at: row.get(7).unwrap_or(0),
                        }
                    }))
                },
            )
            .optional()?;
        match res {
            Some(inner) => Ok(Some(inner?)),
            None => Ok(None),
        }
    }

    pub fn list_subscriptions(&self) -> Result<Vec<SubscriptionRecord>, StoreError> {
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT target_key, target_kind, target_id, state, revision, delivery_mode, busy_policy,
                    rules_json, default_instruction, default_context_policy_json, created_at, updated_at
             FROM subscriptions ORDER BY created_at ASC",
        )?;
        let rows = stmt.query_map([], row_to_subscription)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row??);
        }
        Ok(out)
    }

    pub fn list_subscription_groups(&self) -> Result<Vec<SubscriptionGroupRecord>, StoreError> {
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT group_id, name, strategy, member_agent_ids_json, cursor_index, enabled, created_at, updated_at
             FROM subscription_groups ORDER BY created_at ASC",
        )?;
        let rows = stmt.query_map([], |row| {
            let strat_raw: String = row.get(2)?;
            let members_raw: String = row.get(3)?;
            Ok(serde_json::from_str::<Vec<String>>(&members_raw).map(|member_agent_ids| {
                SubscriptionGroupRecord {
                    group_id: row.get(0).unwrap_or_default(),
                    name: row.get(1).unwrap_or_default(),
                    strategy: parse_group_strategy(&strat_raw),
                    member_agent_ids,
                    cursor_index: row.get(4).unwrap_or(0),
                    enabled: row.get::<_, i32>(5).unwrap_or(1) != 0,
                    created_at: row.get(6).unwrap_or(0),
                    updated_at: row.get(7).unwrap_or(0),
                }
            }))
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row??);
        }
        Ok(out)
    }

    pub fn list_edges(&self) -> Result<Vec<MeshEdgeRecord>, StoreError> {
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT edge_id, kind, source_node_id, target_node_id, ref_id, enabled, metadata_json, updated_at
             FROM mesh_edges ORDER BY updated_at DESC",
        )?;
        let rows = stmt.query_map([], row_to_edge)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row??);
        }
        Ok(out)
    }

    pub fn toggle_edge(
        &self,
        edge_id: &str,
        enabled: bool,
        now_ms: i64,
    ) -> Result<MeshEdgeRecord, StoreError> {
        let mut conn = self.lock_conn()?;
        let tx = conn.transaction()?;
        let existing: Option<MeshEdgeRecord> = tx
            .query_row(
                "SELECT edge_id, kind, source_node_id, target_node_id, ref_id, enabled, metadata_json, updated_at
                 FROM mesh_edges WHERE edge_id = ?1",
                params![edge_id],
                row_to_edge,
            )
            .optional()?
            .transpose()?;
        let Some(mut edge) = existing else {
            return Err(StoreError::NotFound(format!("edge {edge_id}")));
        };
        edge.enabled = enabled;
        edge.updated_at = now_ms;
        tx.execute(
            "UPDATE mesh_edges SET enabled = ?2, updated_at = ?3 WHERE edge_id = ?1",
            params![edge_id, i32::from(enabled), now_ms],
        )?;
        if edge.kind == EdgeKind::Subscription {
            let sub_state = if enabled { "active" } else { "paused" };
            tx.execute(
                "UPDATE subscriptions SET state = ?2, updated_at = ?3 WHERE target_key = ?1",
                params![edge.ref_id, sub_state, now_ms],
            )?;
        }
        tx.commit()?;
        Ok(edge)
    }

    pub fn list_deliveries_by_state(
        &self,
        state: DeliveryState,
        target_agent_id: Option<&str>,
    ) -> Result<Vec<DeliveryRecord>, StoreError> {
        let conn = self.lock_conn()?;
        let mut out = Vec::new();
        if let Some(agent_id) = target_agent_id {
            let mut stmt = conn.prepare(
                "SELECT delivery_id, origin, target_key, target_agent_id, source_event_id, idempotency_key,
                        delivery_seq, state, reply_context_id, dispatch_context_id, payload_json, error_code,
                        created_at, updated_at
                 FROM deliveries WHERE state = ?1 AND target_agent_id = ?2 ORDER BY delivery_seq ASC",
            )?;
            let rows = stmt.query_map(params![state.as_str(), agent_id], row_to_delivery)?;
            for row in rows {
                out.push(row??);
            }
        } else {
            let mut stmt = conn.prepare(
                "SELECT delivery_id, origin, target_key, target_agent_id, source_event_id, idempotency_key,
                        delivery_seq, state, reply_context_id, dispatch_context_id, payload_json, error_code,
                        created_at, updated_at
                 FROM deliveries WHERE state = ?1 ORDER BY delivery_seq ASC",
            )?;
            let rows = stmt.query_map(params![state.as_str()], row_to_delivery)?;
            for row in rows {
                out.push(row??);
            }
        }
        Ok(out)
    }
}

fn row_to_mesh_agent(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<Result<MeshAgentRecord, serde_json::Error>> {
    let cap_raw: String = row.get(9)?;
    let meta_raw: String = row.get(12)?;
    Ok((|| {
        let capabilities_json: Value = serde_json::from_str(&cap_raw)?;
        let metadata_json: Value = serde_json::from_str(&meta_raw)?;
        Ok(MeshAgentRecord {
            agent_id: row.get(0).unwrap_or_default(),
            scope: row.get(1).unwrap_or_default(),
            provider: row.get(2).unwrap_or_default(),
            instance_id: row.get(3).unwrap_or_default(),
            instance_epoch: row.get(4).unwrap_or(0),
            native_session_id: row.get(5).unwrap_or_default(),
            node_route_id: row.get(6).unwrap_or(None),
            directory: row.get(7).unwrap_or(None),
            title: row.get(8).unwrap_or_default(),
            capabilities_json,
            state: row.get(10).unwrap_or_default(),
            last_seen_at: row.get(11).unwrap_or(0),
            metadata_json,
        })
    })())
}

fn row_to_edge(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<Result<MeshEdgeRecord, serde_json::Error>> {
    let kind_str: String = row.get(1)?;
    let meta_raw: String = row.get(6)?;
    Ok(serde_json::from_str::<Value>(&meta_raw).map(|metadata_json| MeshEdgeRecord {
        edge_id: row.get(0).unwrap_or_default(),
        kind: parse_edge_kind(&kind_str),
        source_node_id: row.get(2).unwrap_or_default(),
        target_node_id: row.get(3).unwrap_or_default(),
        ref_id: row.get(4).unwrap_or_default(),
        enabled: row.get::<_, i32>(5).unwrap_or(1) != 0,
        metadata_json,
        updated_at: row.get(7).unwrap_or(0),
    }))
}

fn parse_group_strategy(s: &str) -> domain_proto::mesh::GroupRoutingStrategy {
    match s {
        "random" => domain_proto::mesh::GroupRoutingStrategy::Random,
        "priority" => domain_proto::mesh::GroupRoutingStrategy::Priority,
        "least_busy" => domain_proto::mesh::GroupRoutingStrategy::LeastBusy,
        _ => domain_proto::mesh::GroupRoutingStrategy::RoundRobin,
    }
}

fn row_to_supervision(row: &rusqlite::Row<'_>) -> rusqlite::Result<SessionSupervisionRecord> {
    let state_raw: String = row.get(1)?;
    Ok(SessionSupervisionRecord {
        target_key: row.get(0)?,
        state: match state_raw.as_str() {
            "paused" => SupervisionState::Paused,
            "cancelled" => SupervisionState::Cancelled,
            _ => SupervisionState::Active,
        },
        idle_threshold_sec: row.get(2)?,
        resume_prompt: row.get(3)?,
        max_retries: row.get(4)?,
        retry_count: row.get(5)?,
        next_check_at: row.get(6)?,
        last_resumed_at: row.get(7)?,
        updated_at: row.get(8)?,
    })
}

fn row_to_subscription(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<Result<SubscriptionRecord, serde_json::Error>> {
    let target_key: String = row.get(0)?;
    let target_kind_str: String = row.get(1)?;
    let target_id: String = row.get(2)?;
    let state_str: String = row.get(3)?;
    let revision: i64 = row.get(4)?;
    let mode_str: String = row.get(5)?;
    let busy_str: String = row.get(6)?;
    let rules_raw: String = row.get(7)?;
    let default_instruction: String = row.get(8)?;
    let policy_raw: String = row.get(9)?;
    let created_at: i64 = row.get(10)?;
    let updated_at: i64 = row.get(11)?;
    Ok((|| {
        let rules_json: Value = serde_json::from_str(&rules_raw)?;
        let default_context_policy: ContextPolicy = serde_json::from_str(&policy_raw)?;
        Ok(SubscriptionRecord {
            target_key,
            target_kind: parse_target_kind(&target_kind_str),
            target_id,
            state: if state_str == "paused" {
                SubscriptionState::Paused
            } else {
                SubscriptionState::Active
            },
            revision,
            delivery_mode: if mode_str == "pull" {
                DeliveryMode::Pull
            } else {
                DeliveryMode::Push
            },
            busy_policy: match busy_str.as_str() {
                "steer" => BusyPolicy::Steer,
                "reject" => BusyPolicy::Reject,
                _ => BusyPolicy::Queue,
            },
            rules_json,
            default_instruction,
            default_context_policy,
            created_at,
            updated_at,
        })
    })())
}

fn row_to_delivery(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<Result<DeliveryRecord, serde_json::Error>> {
    let delivery_id: String = row.get(0)?;
    let origin: String = row.get(1)?;
    let target_key: String = row.get(2)?;
    let target_agent_id: String = row.get(3)?;
    let source_event_id: String = row.get(4)?;
    let idempotency_key: String = row.get(5)?;
    let delivery_seq: i64 = row.get(6)?;
    let state_raw: String = row.get(7)?;
    let reply_context_id: String = row.get(8)?;
    let dispatch_context_id: Option<String> = row.get(9)?;
    let payload_raw: String = row.get(10)?;
    let error_code: Option<String> = row.get(11)?;
    let created_at: i64 = row.get(12)?;
    let updated_at: i64 = row.get(13)?;
    Ok(serde_json::from_str::<Value>(&payload_raw).map(|payload_json| DeliveryRecord {
        delivery_id,
        origin,
        target_key,
        target_agent_id,
        source_event_id,
        idempotency_key,
        delivery_seq,
        state: parse_delivery_state(&state_raw),
        reply_context_id,
        dispatch_context_id,
        payload_json,
        error_code,
        created_at,
        updated_at,
    }))
}

fn parse_channel(_s: &str) -> ImChannel {
    ImChannel::Lark
}

fn parse_identity_kind(s: &str) -> ImIdentityKind {
    match s {
        "bot" => ImIdentityKind::Bot,
        _ => ImIdentityKind::User,
    }
}

fn parse_target_kind(s: &str) -> TargetKind {
    match s {
        "external_agent" => TargetKind::ExternalAgent,
        "remote_node" => TargetKind::RemoteNode,
        "group" => TargetKind::Group,
        _ => TargetKind::InternalSession,
    }
}

fn parse_delivery_state(s: &str) -> DeliveryState {
    match s {
        "ready" => DeliveryState::Ready,
        "submitting" => DeliveryState::Submitting,
        "accepted" => DeliveryState::Accepted,
        "unknown" => DeliveryState::Unknown,
        "deferred" => DeliveryState::Deferred,
        "cancelled" => DeliveryState::Cancelled,
        _ => DeliveryState::Failed,
    }
}

fn parse_work_mark_state(s: &str) -> WorkMarkState {
    match s {
        "pending" => WorkMarkState::Pending,
        "cleaning" => WorkMarkState::Cleaning,
        "done" => WorkMarkState::Done,
        _ => WorkMarkState::Active,
    }
}

fn parse_edge_kind(s: &str) -> EdgeKind {
    match s {
        "reply_route" => EdgeKind::ReplyRoute,
        "agent_link" => EdgeKind::AgentLink,
        "remote_mesh" => EdgeKind::RemoteMesh,
        _ => EdgeKind::Subscription,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use domain_proto::mesh::GroupRoutingStrategy;

    #[test]
    fn atomic_rewire_edge_updates_target_and_records_dispatch_context() {
        let store = MeshStore::open_in_memory().expect("store");
        store
            .upsert_edge(&MeshEdgeRecord {
                edge_id: "edge_1".to_string(),
                kind: EdgeKind::Subscription,
                source_node_id: "im:oc_1".to_string(),
                target_node_id: "agent_a".to_string(),
                ref_id: "sub_1".to_string(),
                enabled: true,
                metadata_json: json!({}),
                updated_at: 10,
            })
            .expect("upsert edge");

        let ctx = DispatchContext {
            context_id: "dctx_1".to_string(),
            from_agent_id: "agent_a".to_string(),
            to_agent_id: "agent_b".to_string(),
            root_delivery_id: "del_root".to_string(),
            reply_context_id: Some("rc_1".to_string()),
            summary: "handover summary".to_string(),
            payload_json: json!({ "handoff": true }),
            created_at: 20,
        };
        let rewired = store
            .rewire_edge("edge_1", "agent_b", Some(&ctx), 25)
            .expect("rewire");
        assert_eq!(rewired.target_node_id, "agent_b");
        assert_eq!(rewired.updated_at, 25);
        assert_eq!(store.count_table_rows("dispatch_contexts").expect("cnt"), 1);
    }

    #[test]
    fn select_group_member_supports_round_robin_priority_and_least_busy() {
        let store = MeshStore::open_in_memory().expect("store");
        store
            .upsert_subscription_group(&SubscriptionGroupRecord {
                group_id: "grp_rr".to_string(),
                name: "RR".to_string(),
                strategy: GroupRoutingStrategy::RoundRobin,
                member_agent_ids: vec!["a1".to_string(), "a2".to_string(), "a3".to_string()],
                cursor_index: 0,
                enabled: true,
                created_at: 1,
                updated_at: 1,
            })
            .expect("grp_rr");
        assert_eq!(store.select_group_member("grp_rr").expect("1").as_deref(), Some("a1"));
        assert_eq!(store.select_group_member("grp_rr").expect("2").as_deref(), Some("a2"));
        assert_eq!(store.select_group_member("grp_rr").expect("3").as_deref(), Some("a3"));
        assert_eq!(store.select_group_member("grp_rr").expect("4").as_deref(), Some("a1"));

        store
            .upsert_subscription_group(&SubscriptionGroupRecord {
                group_id: "grp_prio".to_string(),
                name: "Prio".to_string(),
                strategy: GroupRoutingStrategy::Priority,
                member_agent_ids: vec!["p_first".to_string(), "p_second".to_string()],
                cursor_index: 0,
                enabled: true,
                created_at: 1,
                updated_at: 1,
            })
            .expect("grp_prio");
        assert_eq!(
            store.select_group_member("grp_prio").expect("p").as_deref(),
            Some("p_first")
        );

        store
            .upsert_subscription_group(&SubscriptionGroupRecord {
                group_id: "grp_lb".to_string(),
                name: "LB".to_string(),
                strategy: GroupRoutingStrategy::LeastBusy,
                member_agent_ids: vec!["busy_agent".to_string(), "idle_agent".to_string()],
                cursor_index: 0,
                enabled: true,
                created_at: 1,
                updated_at: 1,
            })
            .expect("grp_lb");
        store
            .insert_delivery_idempotent(&DeliveryRecord {
                delivery_id: "del_busy".to_string(),
                origin: "im".to_string(),
                target_key: "sub".to_string(),
                target_agent_id: "busy_agent".to_string(),
                source_event_id: "ev".to_string(),
                idempotency_key: "idk_busy".to_string(),
                delivery_seq: 1,
                state: DeliveryState::Submitting,
                reply_context_id: "rc".to_string(),
                dispatch_context_id: None,
                payload_json: json!({}),
                error_code: None,
                created_at: 1,
                updated_at: 1,
            })
            .expect("del busy");
        assert_eq!(
            store.select_group_member("grp_lb").expect("lb").as_deref(),
            Some("idle_agent")
        );
    }
}
