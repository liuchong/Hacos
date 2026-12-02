//! Persistent tasks, leases, schedules and incident aggregation.

mod schedules;
mod transport;

use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use domain_proto::Redactor;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{Any, AnyPool, Row, Transaction};
use thiserror::Error;
use uuid::Uuid;

pub use schedules::{
    AutoTriage, DynamicScheduleRegistry, HeartbeatTriggerEngine, Incident, ScheduleRecord,
    ScheduleRequest,
};
pub use transport::ApalisTransport;

const MAX_PAYLOAD: usize = 128 * 1024;

#[derive(Debug, Error)]
pub enum QueueError {
    #[error("invalid job or schedule")]
    Invalid,
    #[error("job request conflicts with the existing idempotency key")]
    Conflict,
    #[error("job lease was superseded")]
    StaleLease,
    #[error("task scheduling is outside the authenticated scope")]
    Denied,
    #[error("queue transport failed")]
    Transport,
    #[error("persistent queue operation failed")]
    Sql(#[from] sqlx::Error),
    #[error("queue data could not be decoded")]
    Encoding(#[from] serde_json::Error),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NewJob {
    pub idempotency_key: String,
    pub kind: String,
    pub payload: Value,
    pub available_at: i64,
    pub max_attempts: u8,
}

#[derive(Debug, Clone, Serialize)]
pub struct Job {
    pub id: String,
    pub kind: String,
    pub payload: Value,
    pub attempt: i64,
    pub max_attempts: i64,
    lease: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct JobStatus {
    pub id: String,
    pub state: String,
    pub attempt: i64,
}

#[derive(Clone)]
pub struct JobQueue {
    pool: AnyPool,
    transport: Option<ApalisTransport>,
    lease: Duration,
}

impl JobQueue {
    pub fn new(pool: AnyPool, lease: Duration) -> Result<Self, QueueError> {
        if !(Duration::from_secs(1)..=Duration::from_secs(3600)).contains(&lease) {
            return Err(QueueError::Invalid);
        }
        Ok(Self {
            pool,
            transport: None,
            lease,
        })
    }

    pub fn with_transport(mut self, transport: ApalisTransport) -> Self {
        self.transport = Some(transport);
        self
    }

    pub fn pool(&self) -> &AnyPool {
        &self.pool
    }

    pub async fn enqueue(&self, job: NewJob, now: i64) -> Result<JobStatus, QueueError> {
        let mut tx = self.pool.begin().await?;
        let status = enqueue_transaction(&mut tx, &job, now).await?;
        tx.commit().await?;
        self.wake(&status.id).await;
        Ok(status)
    }

    pub(crate) async fn wake(&self, id: &str) {
        if let Some(transport) = &self.transport
            && transport.wake(id).await.is_err()
        {
            tracing::warn!(
                job = id,
                "queue wake signal failed; durable polling will retry"
            );
        }
    }

    pub async fn status(&self, id: &str) -> Result<Option<JobStatus>, QueueError> {
        let row = sqlx::query("SELECT id, state, attempt FROM task WHERE id=$1")
            .bind(id)
            .fetch_optional(&self.pool)
            .await?;
        row.map(|row| {
            Ok(JobStatus {
                id: row.try_get("id")?,
                state: row.try_get("state")?,
                attempt: row.try_get("attempt")?,
            })
        })
        .transpose()
    }

    pub async fn claim(&self, now: i64) -> Result<Option<Job>, QueueError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "UPDATE task SET state='failed', outcome='lease expired after final attempt',
            lease_until=NULL, lease_id=NULL, updated_at=$1
            WHERE state='running' AND lease_until<=$1 AND attempt>=max_attempts",
        )
        .bind(now)
        .execute(&mut *tx)
        .await?;
        let lease = Uuid::new_v4().simple().to_string();
        let end = now.saturating_add(self.lease.as_secs() as i64);
        let next = sqlx::query(
            "UPDATE task SET state='running',attempt=attempt+1,lease_id=$1,lease_until=$2,updated_at=$3
             WHERE id = (
                 SELECT id FROM task WHERE available_at<=$3 AND attempt<max_attempts AND
                 (state='scheduled' OR (state='running' AND lease_until<=$3))
                 ORDER BY available_at,created_at,id LIMIT 1
             ) AND available_at<=$3 AND attempt<max_attempts AND
               (state='scheduled' OR (state='running' AND lease_until<=$3))
             RETURNING id,kind,payload,attempt,max_attempts"
        ).bind(&lease).bind(end).bind(now).fetch_optional(&mut *tx).await?;
        tx.commit().await?;
        next.map(|row| {
            Ok(Job {
                id: row.try_get("id")?,
                kind: row.try_get("kind")?,
                payload: serde_json::from_str(row.try_get::<&str, _>("payload")?)?,
                attempt: row.try_get("attempt")?,
                max_attempts: row.try_get("max_attempts")?,
                lease,
            })
        })
        .transpose()
    }

    pub async fn finish(
        &self,
        job: &Job,
        outcome: &Result<Value, String>,
        now: i64,
    ) -> Result<(), QueueError> {
        let (state, available_at, result) = match outcome {
            Ok(value) => ("succeeded", now, checked_value(value)?),
            Err(error) if job.attempt >= job.max_attempts => ("failed", now, error_outcome(error)),
            Err(error) => {
                let wait = 2i64.pow(job.attempt.clamp(0, 8) as u32);
                ("scheduled", now.saturating_add(wait), error_outcome(error))
            }
        };
        let updated = sqlx::query(
            "UPDATE task SET state=$1, available_at=$2, outcome=$3, updated_at=$4, lease_until=NULL,lease_id=NULL
             WHERE id=$5 AND lease_id=$6 AND state='running' AND lease_until>$4"
        ).bind(state).bind(available_at).bind(result).bind(now).bind(&job.id).bind(&job.lease)
            .execute(&self.pool).await?;
        if updated.rows_affected() != 1 {
            return Err(QueueError::StaleLease);
        }
        Ok(())
    }

    pub async fn run_one(&self, handler: &dyn JobHandler) -> Result<bool, QueueError> {
        let Some(job) = self.claim(epoch_now()).await? else {
            return Ok(false);
        };
        let outcome = tokio::time::timeout(self.lease / 2, handler.run(&job))
            .await
            .unwrap_or_else(|_| Err("task exceeded its deadline".into()));
        let outcome = match outcome {
            Ok(value) if checked_value(&value).is_err() => {
                Err("task result exceeded its size limit".into())
            }
            result => result,
        };
        self.finish(&job, &outcome, epoch_now()).await?;
        Ok(true)
    }
}

#[async_trait]
pub trait JobHandler: Send + Sync + 'static {
    async fn run(&self, job: &Job) -> Result<Value, String>;
}

#[async_trait]
pub trait ProactiveDeliverySink: Send + Sync {
    async fn deliver(
        &self,
        channel: &str,
        recipient: &str,
        body: Value,
        idempotency_key: &str,
    ) -> Result<Value, String>;
}

pub struct DeliveryHandler(pub Arc<dyn ProactiveDeliverySink>);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Delivery {
    channel: String,
    recipient: String,
    body: Value,
}

#[async_trait]
impl JobHandler for DeliveryHandler {
    async fn run(&self, job: &Job) -> Result<Value, String> {
        let delivery: Delivery =
            serde_json::from_value(job.payload.clone()).map_err(|_| "invalid delivery")?;
        if !valid(&delivery.channel, 64) || !valid(&delivery.recipient, 256) {
            return Err("invalid delivery".into());
        }
        self.0
            .deliver(
                &delivery.channel,
                &delivery.recipient,
                delivery.body,
                &job.id,
            )
            .await
    }
}

pub(crate) async fn enqueue_transaction(
    tx: &mut Transaction<'_, Any>,
    job: &NewJob,
    now: i64,
) -> Result<JobStatus, QueueError> {
    if !valid(&job.idempotency_key, 256)
        || !valid(&job.kind, 64)
        || !(1..=8).contains(&job.max_attempts)
    {
        return Err(QueueError::Invalid);
    }
    let payload = checked_value(&job.payload)?;
    let id = Uuid::new_v4().simple().to_string();
    sqlx::query(
        "INSERT INTO task(id,idempotency_key,kind,payload,state,max_attempts,available_at,created_at,updated_at)
          VALUES($1,$2,$3,$4,'scheduled',$5,$6,$7,$7) ON CONFLICT(idempotency_key) DO NOTHING"
    ).bind(id).bind(&job.idempotency_key).bind(&job.kind).bind(&payload).bind(i64::from(job.max_attempts))
        .bind(job.available_at).bind(now).execute(&mut **tx).await?;
    let row = sqlx::query(
        "SELECT id,kind,payload,state,attempt,max_attempts FROM task WHERE idempotency_key=$1",
    )
    .bind(&job.idempotency_key)
    .fetch_one(&mut **tx)
    .await?;
    if row.try_get::<&str, _>("kind")? != job.kind
        || row.try_get::<&str, _>("payload")? != payload
        || row.try_get::<i64, _>("max_attempts")? != i64::from(job.max_attempts)
    {
        return Err(QueueError::Conflict);
    }
    Ok(JobStatus {
        id: row.try_get("id")?,
        state: row.try_get("state")?,
        attempt: row.try_get("attempt")?,
    })
}

fn error_outcome(error: &str) -> String {
    let end = error.floor_char_boundary(error.len().min(2048));
    Redactor::redact_sensitive(&error[..end])
}

pub(crate) fn checked_value(value: &Value) -> Result<String, QueueError> {
    let value = serde_json::to_string(value)?;
    if value.len() > MAX_PAYLOAD {
        return Err(QueueError::Invalid);
    }
    Ok(value)
}

pub(crate) fn valid(text: &str, limit: usize) -> bool {
    !text.trim().is_empty() && text.len() <= limit && !text.contains('\0')
}

pub fn epoch_now() -> i64 {
    let seconds = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    i64::try_from(seconds).unwrap_or(i64::MAX)
}
