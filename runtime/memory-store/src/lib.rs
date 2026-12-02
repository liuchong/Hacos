//! Scope-bound observation storage, hybrid retrieval, and durable knowledge curation.

mod retrieval;

use std::{path::Path, time::Duration};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{
    AnyConnection, AnyPool, Row, SqlitePool,
    any::AnyPoolOptions,
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions},
};
use thiserror::Error;
use url::Url;
use uuid::Uuid;

pub use retrieval::{Hit, HybridSearch};

const MAX_BODY: usize = 16 * 1024;
const DREAM_COOLDOWN: i64 = 12 * 60 * 60;

#[derive(Debug, Error)]
pub enum MemoryError {
    #[error("memory is outside the authenticated chat scope")]
    Denied,
    #[error("invalid memory input")]
    Invalid,
    #[error("memory storage failed")]
    Storage(#[from] sqlx::Error),
    #[error("failed to encode a memory record")]
    Encoding(#[from] serde_json::Error),
}

pub use agent_protocol::ChatScope;

pub fn scope_storage_key(scope: &ChatScope) -> Result<String, MemoryError> {
    fn valid(name: &str) -> bool {
        !name.trim().is_empty() && name.len() <= 256 && !name.contains('\0')
    }
    let key = match scope {
        ChatScope::P2P { owner, chat_id } if valid(owner) && valid(chat_id) => {
            serde_json::to_vec(&("p2p", owner, chat_id))?
        }
        ChatScope::PrivacyGroup { chat_id } if valid(chat_id) => {
            serde_json::to_vec(&("privacy", chat_id))?
        }
        ChatScope::PublicGroup { chat_id } | ChatScope::FederatedPublic { chat_id }
            if valid(chat_id) =>
        {
            serde_json::to_vec(&("public", chat_id))?
        }
        _ => return Err(MemoryError::Invalid),
    };
    Ok(hex::encode(Sha256::digest(key)))
}

fn write_key(scope: &ChatScope) -> Result<String, MemoryError> {
    if matches!(scope, ChatScope::FederatedPublic { .. }) {
        return Err(MemoryError::Denied);
    }
    scope_storage_key(scope)
}

#[derive(Clone)]
pub struct MemoryStore {
    pool: AnyPool,
    dialect: Dialect,
    vector_sqlite: Option<SqlitePool>,
}

#[derive(Clone, Copy)]
enum Dialect {
    Sqlite,
    Postgres,
}

impl MemoryStore {
    pub async fn sqlite(path: &Path, vector_extension: Option<&Path>) -> Result<Self, MemoryError> {
        let url = Url::from_file_path(path).map_err(|_| MemoryError::Invalid)?;
        let sqlite_url = format!("sqlite://{}?mode=rwc", url.path());
        let pool = connect(&sqlite_url, Dialect::Sqlite).await?;
        let vector_sqlite = if let Some(extension) = vector_extension {
            if !extension.is_absolute() {
                return Err(MemoryError::Invalid);
            }
            let extension = extension.to_str().ok_or(MemoryError::Invalid)?.to_owned();
            let options = SqliteConnectOptions::new()
                .filename(path)
                .journal_mode(SqliteJournalMode::Wal)
                .busy_timeout(Duration::from_secs(5))
                .extension_with_entrypoint(extension, "sqlite3_vec_init");
            Some(
                SqlitePoolOptions::new()
                    .max_connections(2)
                    .connect_with(options)
                    .await?,
            )
        } else {
            None
        };
        let store = Self {
            pool,
            dialect: Dialect::Sqlite,
            vector_sqlite,
        };
        store.migrate().await?;
        Ok(store)
    }

    pub async fn postgres(database: &str) -> Result<Self, MemoryError> {
        let pool = connect(database, Dialect::Postgres).await?;
        let store = Self {
            pool,
            dialect: Dialect::Postgres,
            vector_sqlite: None,
        };
        store.migrate().await?;
        Ok(store)
    }

    pub fn pool(&self) -> &AnyPool {
        &self.pool
    }

    /// Every statement is idempotent so a startup interrupted during initialization can retry.
    pub async fn migrate(&self) -> Result<(), MemoryError> {
        let mut tx = self.pool.begin().await?;
        if matches!(self.dialect, Dialect::Postgres) {
            sqlx::query("CREATE EXTENSION IF NOT EXISTS vector")
                .execute(&mut *tx)
                .await?;
        }
        let embedding = match self.dialect {
            Dialect::Sqlite => "TEXT",
            Dialect::Postgres => "vector",
        };
        let table = format!(
            "CREATE TABLE IF NOT EXISTS memory_observation (
            id TEXT PRIMARY KEY, scope TEXT NOT NULL, obs_key TEXT NOT NULL, body TEXT NOT NULL,
            embedding {embedding} NOT NULL, observed_at BIGINT NOT NULL
        )"
        );
        sqlx::query(&table).execute(&mut *tx).await?;
        for statement in [
            "CREATE INDEX IF NOT EXISTS memory_observation_scope ON memory_observation(scope, obs_key, observed_at)",
            "CREATE TABLE IF NOT EXISTS memory_semantic (
                scope TEXT NOT NULL, obs_key TEXT NOT NULL, body TEXT NOT NULL,
                observation_count BIGINT NOT NULL, updated_at BIGINT NOT NULL, PRIMARY KEY (scope, obs_key)
            )",
            "CREATE TABLE IF NOT EXISTS memory_dream_lease (scope TEXT PRIMARY KEY, due_at BIGINT NOT NULL)",
            "CREATE TABLE IF NOT EXISTS memory_insight (
                scope TEXT NOT NULL, id TEXT NOT NULL, topic TEXT NOT NULL, body TEXT NOT NULL,
                generated_at BIGINT NOT NULL, PRIMARY KEY (scope, id)
            )",
        ] {
            sqlx::query(statement).execute(&mut *tx).await?;
        }
        if matches!(self.dialect, Dialect::Postgres) {
            sqlx::query("CREATE INDEX IF NOT EXISTS memory_fulltext ON memory_observation USING GIN(to_tsvector('simple', body))")
                .execute(&mut *tx).await?;
        }
        tx.commit().await?;
        Ok(())
    }
}

async fn connect(url: &str, dialect: Dialect) -> Result<AnyPool, sqlx::Error> {
    sqlx::any::install_default_drivers();
    AnyPoolOptions::new()
        .max_connections(4)
        .acquire_timeout(Duration::from_secs(10))
        .after_connect(move |connection: &mut AnyConnection, _| {
            Box::pin(async move {
                if matches!(dialect, Dialect::Sqlite) {
                    sqlx::query("PRAGMA busy_timeout = 5000")
                        .execute(&mut *connection)
                        .await?;
                    sqlx::query("PRAGMA journal_mode = WAL")
                        .execute(&mut *connection)
                        .await?;
                    sqlx::query("PRAGMA foreign_keys = ON")
                        .execute(&mut *connection)
                        .await?;
                }
                Ok(())
            })
        })
        .connect(url)
        .await
}

#[derive(Debug, Clone)]
pub struct Observation {
    pub key: String,
    pub body: String,
    pub embedding: Vec<f32>,
    pub observed_at: i64,
}

pub struct ObservationIngest<'a>(pub &'a MemoryStore);

impl ObservationIngest<'_> {
    pub async fn record(
        &self,
        scope: &ChatScope,
        observation: Observation,
    ) -> Result<String, MemoryError> {
        let scope = write_key(scope)?;
        if observation.key.trim().is_empty()
            || observation.key.len() > 256
            || observation.body.trim().is_empty()
            || observation.body.len() > MAX_BODY
            || !retrieval::valid_vector(&observation.embedding)
        {
            return Err(MemoryError::Invalid);
        }
        let id = Uuid::new_v4().simple().to_string();
        let embedding = serde_json::to_string(&observation.embedding)?;
        let query = match self.0.dialect {
            Dialect::Sqlite => {
                "INSERT INTO memory_observation(id, scope, obs_key, body, embedding, observed_at) VALUES($1,$2,$3,$4,$5,$6)"
            }
            Dialect::Postgres => {
                "INSERT INTO memory_observation(id, scope, obs_key, body, embedding, observed_at) VALUES($1,$2,$3,$4,CAST($5 AS vector),$6)"
            }
        };
        let mut tx = self.0.pool.begin().await?;
        sqlx::query(query)
            .bind(&id)
            .bind(&scope)
            .bind(observation.key)
            .bind(&observation.body)
            .bind(embedding)
            .bind(observation.observed_at)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(id)
    }
}

pub struct SemanticConsolidator<'a>(pub &'a MemoryStore);

impl SemanticConsolidator<'_> {
    pub async fn consolidate(&self, scope: &ChatScope) -> Result<u64, MemoryError> {
        let scope = write_key(scope)?;
        let result = sqlx::query(
            "INSERT INTO memory_semantic(scope, obs_key, body, observation_count, updated_at)
             SELECT scope, obs_key, body, observation_count, observed_at FROM (
                SELECT scope, obs_key, body, observed_at,
                    COUNT(*) OVER (PARTITION BY obs_key) AS observation_count,
                    ROW_NUMBER() OVER (PARTITION BY obs_key ORDER BY observed_at DESC,id DESC) AS chosen
                FROM memory_observation WHERE scope = $1
             ) ranked WHERE chosen = 1
             ON CONFLICT(scope,obs_key) DO UPDATE SET body=excluded.body,
                observation_count=excluded.observation_count, updated_at=excluded.updated_at"
        ).bind(scope).execute(&self.0.pool).await?;
        Ok(result.rows_affected())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Insight {
    pub id: String,
    pub topic: String,
    pub body: String,
    pub generated_at: i64,
}

pub struct DreamCurator<'a>(pub &'a MemoryStore);

impl DreamCurator<'_> {
    pub async fn curate(&self, scope: &ChatScope, now: i64) -> Result<Vec<Insight>, MemoryError> {
        let scope = write_key(scope)?;
        let mut tx = self.0.pool.begin().await?;
        let lease = sqlx::query(
            "INSERT INTO memory_dream_lease(scope,due_at) VALUES($1,$2)
             ON CONFLICT(scope) DO UPDATE SET due_at=excluded.due_at WHERE memory_dream_lease.due_at <= $3"
        ).bind(&scope).bind(now.saturating_add(DREAM_COOLDOWN)).bind(now).execute(&mut *tx).await?;
        if lease.rows_affected() == 0 {
            return Ok(Vec::new());
        }
        let rows = sqlx::query(
            "SELECT obs_key, body, observation_count FROM memory_semantic WHERE scope=$1
             ORDER BY observation_count DESC, updated_at DESC, obs_key LIMIT 20",
        )
        .bind(&scope)
        .fetch_all(&mut *tx)
        .await?;
        let mut insights = Vec::new();
        for row in rows {
            let topic: String = row.try_get("obs_key")?;
            let latest: String = row.try_get("body")?;
            let count: i64 = row.try_get("observation_count")?;
            let id = hex::encode(Sha256::digest(topic.as_bytes()));
            let body = format!("{count} observations. Latest: {latest}");
            sqlx::query(
                "INSERT INTO memory_insight(scope,id,topic,body,generated_at) VALUES($1,$2,$3,$4,$5)
                 ON CONFLICT(scope,id) DO UPDATE SET body=excluded.body, generated_at=excluded.generated_at"
            ).bind(&scope).bind(&id).bind(&topic).bind(&body).bind(now).execute(&mut *tx).await?;
            insights.push(Insight {
                id,
                topic,
                body,
                generated_at: now,
            });
        }
        if insights.is_empty() {
            tx.rollback().await?;
        } else {
            tx.commit().await?;
        }
        Ok(insights)
    }

    pub async fn render_manifest(&self, scope: &ChatScope) -> Result<String, MemoryError> {
        let scope = scope_storage_key(scope)?;
        let rows = sqlx::query(
            "SELECT id,topic FROM memory_insight WHERE scope=$1 ORDER BY generated_at DESC, id LIMIT 20"
        ).bind(scope).fetch_all(&self.0.pool).await?;
        let mut manifest = String::from("<knowledge_manifest>\n");
        for row in rows {
            let id: String = row.try_get("id")?;
            let topic: String = row.try_get("topic")?;
            manifest.push_str(&format!(
                "<insight id=\"{id}\">{}</insight>\n",
                escape(&topic)
            ));
        }
        manifest.push_str("</knowledge_manifest>");
        Ok(manifest)
    }

    pub async fn get_insight(
        &self,
        scope: &ChatScope,
        id: &str,
    ) -> Result<Option<Insight>, MemoryError> {
        let scope = scope_storage_key(scope)?;
        let row = sqlx::query(
            "SELECT topic,body,generated_at FROM memory_insight WHERE scope=$1 AND id=$2",
        )
        .bind(scope)
        .bind(id)
        .fetch_optional(&self.0.pool)
        .await?;
        row.map(|row| {
            Ok(Insight {
                id: id.to_owned(),
                topic: row.try_get("topic")?,
                body: row.try_get("body")?,
                generated_at: row.try_get("generated_at")?,
            })
        })
        .transpose()
    }
}

fn escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}
