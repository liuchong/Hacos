use std::path::Path;

use agent_protocol::{ChatScope, SessionId, TurnEventRecord};
use memory_store::{MemoryStore, scope_storage_key};
use sqlx::{AnyPool, Row};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum DatabaseError {
    #[error("invalid persisted record")]
    Invalid,
    #[error("record is not visible in this scope")]
    Denied,
    #[error("record update conflicts with existing state")]
    Conflict,
    #[error("persistent state operation failed")]
    Sql(#[from] sqlx::Error),
    #[error("could not open the shared memory store")]
    Memory(#[from] memory_store::MemoryError),
    #[error("could not encode or decode a state record")]
    Encode(#[from] serde_json::Error),
}

#[derive(Clone)]
pub struct StateDatabase {
    memory: MemoryStore,
}

impl StateDatabase {
    pub async fn sqlite(
        path: &Path,
        vector_extension: Option<&Path>,
    ) -> Result<Self, DatabaseError> {
        Self::new(MemoryStore::sqlite(path, vector_extension).await?).await
    }

    pub async fn postgres(endpoint: &str) -> Result<Self, DatabaseError> {
        Self::new(MemoryStore::postgres(endpoint).await?).await
    }

    async fn new(memory: MemoryStore) -> Result<Self, DatabaseError> {
        let state = Self { memory };
        state.migrate().await?;
        Ok(state)
    }

    pub async fn migrate(&self) -> Result<(), DatabaseError> {
        let mut transaction = self.pool().begin().await?;
        sqlx::raw_sql(include_str!("../migrations/runtime.sql"))
            .execute(&mut *transaction)
            .await?;
        transaction.commit().await?;
        Ok(())
    }

    pub fn pool(&self) -> &AnyPool {
        self.memory.pool()
    }

    pub fn memory(&self) -> &MemoryStore {
        &self.memory
    }

    pub async fn bind_session(
        &self,
        id: &SessionId,
        scope: &ChatScope,
        profile: &str,
        now: i64,
    ) -> Result<(), DatabaseError> {
        if !valid_key(&id.0) || !valid_key(profile) {
            return Err(DatabaseError::Invalid);
        }
        let scope = scope_storage_key(scope)?;
        let mut tx = self.pool().begin().await?;
        sqlx::query(
            "INSERT INTO runtime_session(id, scope_key, profile, created_at, updated_at)
             VALUES($1,$2,$3,$4,$5) ON CONFLICT(id) DO NOTHING",
        )
        .bind(&id.0)
        .bind(&scope)
        .bind(profile)
        .bind(now)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        let existing: (String, String) =
            sqlx::query_as("SELECT scope_key, profile FROM runtime_session WHERE id=$1")
                .bind(&id.0)
                .fetch_one(&mut *tx)
                .await?;
        if existing.0 != scope || existing.1 != profile {
            return Err(DatabaseError::Denied);
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn record_event(
        &self,
        scope: &ChatScope,
        event: &TurnEventRecord,
    ) -> Result<(), DatabaseError> {
        let scope = scope_storage_key(scope)?;
        let sequence = i64::try_from(event.seq).map_err(|_| DatabaseError::Invalid)?;
        let recorded = i64::try_from(event.at_unix_ms).map_err(|_| DatabaseError::Invalid)?;
        if sequence < 1 {
            return Err(DatabaseError::Invalid);
        }
        let body = serde_json::to_string(event)?;
        if body.len() > 8 * 1024 * 1024 {
            return Err(DatabaseError::Invalid);
        }
        let mut tx = self.pool().begin().await?;
        let updated = sqlx::query(
            "UPDATE runtime_session SET last_seq=$1, updated_at=$2
             WHERE id=$3 AND scope_key=$4 AND last_seq=$5",
        )
        .bind(sequence)
        .bind(recorded)
        .bind(&event.session_id.0)
        .bind(&scope)
        .bind(sequence - 1)
        .execute(&mut *tx)
        .await?;
        if updated.rows_affected() == 0 {
            let existing: Option<String> = sqlx::query_scalar(
                "SELECT e.body FROM runtime_session s
                JOIN runtime_event e ON e.session_id=s.id
                WHERE s.id=$1 AND s.scope_key=$2 AND e.sequence=$3",
            )
            .bind(&event.session_id.0)
            .bind(scope)
            .bind(sequence)
            .fetch_optional(&mut *tx)
            .await?;
            return if existing.as_deref() == Some(&body) {
                Ok(())
            } else {
                Err(DatabaseError::Conflict)
            };
        }
        sqlx::query(
            "INSERT INTO runtime_event(session_id, sequence, turn_id, body, recorded_at)
            VALUES($1,$2,$3,$4,$5)",
        )
        .bind(&event.session_id.0)
        .bind(sequence)
        .bind(event.turn_id.0.to_string())
        .bind(body)
        .bind(recorded)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn events(
        &self,
        id: &SessionId,
        scope: &ChatScope,
        after: u64,
        limit: usize,
    ) -> Result<Vec<TurnEventRecord>, DatabaseError> {
        if !valid_key(&id.0) || !(1..=128).contains(&limit) {
            return Err(DatabaseError::Invalid);
        }
        let after = i64::try_from(after).map_err(|_| DatabaseError::Invalid)?;
        let scope = scope_storage_key(scope)?;
        let rows = sqlx::query("SELECT e.body FROM runtime_event e JOIN runtime_session s ON e.session_id=s.id
             WHERE e.session_id=$1 AND s.scope_key=$2 AND e.sequence>$3 ORDER BY e.sequence LIMIT $4")
            .bind(&id.0).bind(scope).bind(after).bind(limit as i64).fetch_all(self.pool()).await?;
        rows.into_iter()
            .map(|row| {
                let body: &str = row.try_get("body")?;
                Ok(serde_json::from_str(body)?)
            })
            .collect()
    }
}

fn valid_key(value: &str) -> bool {
    !value.trim().is_empty() && value.len() <= 256 && !value.contains('\0')
}
