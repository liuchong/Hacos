use std::{str::FromStr, time::Duration};

use agent_protocol::ChatScope;
use apalis_cron::Schedule;
use chrono::DateTime;
use chrono_tz::Tz;
use memory_store::scope_storage_key;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::Row;
use uuid::Uuid;

use crate::{
    JobQueue, JobStatus, NewJob, QueueError, checked_value, enqueue_transaction, epoch_now, valid,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduleRequest {
    pub name: String,
    pub expression: String,
    pub timezone: String,
    pub kind: String,
    pub payload: Value,
    pub max_attempts: u8,
}

#[derive(Debug, Clone, Serialize)]
pub struct ScheduleRecord {
    pub id: String,
    pub name: String,
    pub expression: String,
    pub timezone: String,
    pub next_at: i64,
    pub enabled: bool,
}

#[derive(Clone)]
pub struct DynamicScheduleRegistry {
    queue: JobQueue,
}

#[derive(Deserialize, Serialize)]
struct SchedulePayload {
    kind: String,
    payload: Value,
    max_attempts: u8,
}

impl DynamicScheduleRegistry {
    pub fn new(queue: JobQueue) -> Self {
        Self { queue }
    }

    pub async fn save(
        &self,
        scope: &ChatScope,
        input: ScheduleRequest,
        now: i64,
    ) -> Result<ScheduleRecord, QueueError> {
        let scope = write_scope(scope)?;
        if !valid(&input.name, 128)
            || !valid(&input.expression, 128)
            || !valid(&input.kind, 64)
            || !(1..=8).contains(&input.max_attempts)
        {
            return Err(QueueError::Invalid);
        }
        let expression = cron_expression(&input.expression)?;
        let next_at = next_at(&expression, &input.timezone, now)?;
        let data = checked_value(&serde_json::to_value(SchedulePayload {
            kind: input.kind,
            payload: input.payload,
            max_attempts: input.max_attempts,
        })?)?;
        let id = Uuid::new_v4().simple().to_string();
        let id: String = sqlx::query_scalar(
            "INSERT INTO schedule(id,scope_key,name,expression,timezone,payload,next_at,enabled,updated_at)
              VALUES($1,$2,$3,$4,$5,$6,$7,1,$8)
              ON CONFLICT(scope_key,name) DO UPDATE SET expression=excluded.expression,
              timezone=excluded.timezone,payload=excluded.payload,next_at=excluded.next_at,enabled=1,updated_at=excluded.updated_at
              RETURNING id"
        ).bind(id).bind(scope).bind(&input.name).bind(&expression).bind(&input.timezone).bind(data)
            .bind(next_at).bind(now).fetch_one(self.queue.pool()).await?;
        Ok(ScheduleRecord {
            id,
            name: input.name,
            expression,
            timezone: input.timezone,
            next_at,
            enabled: true,
        })
    }

    pub async fn list(&self, scope: &ChatScope) -> Result<Vec<ScheduleRecord>, QueueError> {
        let scope = write_scope(scope)?;
        let rows = sqlx::query(
            "SELECT id,name,expression,timezone,next_at,enabled FROM schedule
            WHERE scope_key=$1 ORDER BY name LIMIT 128",
        )
        .bind(scope)
        .fetch_all(self.queue.pool())
        .await?;
        rows.into_iter()
            .map(|row| {
                Ok(ScheduleRecord {
                    id: row.try_get("id")?,
                    name: row.try_get("name")?,
                    expression: row.try_get("expression")?,
                    timezone: row.try_get("timezone")?,
                    next_at: row.try_get("next_at")?,
                    enabled: row.try_get::<i64, _>("enabled")? != 0,
                })
            })
            .collect()
    }

    pub async fn disable(&self, scope: &ChatScope, id: &str, now: i64) -> Result<bool, QueueError> {
        let scope = write_scope(scope)?;
        let result = sqlx::query("UPDATE schedule SET enabled=0,updated_at=$1 WHERE id=$2 AND scope_key=$3 AND enabled=1")
            .bind(now).bind(id).bind(scope).execute(self.queue.pool()).await?;
        Ok(result.rows_affected() == 1)
    }

    pub async fn enqueue_due(&self, now: i64) -> Result<Vec<JobStatus>, QueueError> {
        let rows = sqlx::query("SELECT id,expression,timezone,payload,next_at FROM schedule WHERE enabled=1 AND next_at<=$1
            ORDER BY next_at,id LIMIT 32").bind(now).fetch_all(self.queue.pool()).await?;
        let mut due = Vec::new();
        for row in rows {
            let id: String = row.try_get("id")?;
            let at: i64 = row.try_get("next_at")?;
            let following = next_at(row.try_get("expression")?, row.try_get("timezone")?, now)?;
            let payload: SchedulePayload = serde_json::from_str(row.try_get("payload")?)?;
            let mut tx = self.queue.pool().begin().await?;
            let updated = sqlx::query("UPDATE schedule SET next_at=$1, updated_at=$2 WHERE id=$3 AND next_at=$4 AND enabled=1")
                .bind(following).bind(now).bind(&id).bind(at).execute(&mut *tx).await?;
            if updated.rows_affected() == 0 {
                continue;
            }
            let job = NewJob {
                idempotency_key: format!("schedule:{id}:{at}"),
                kind: payload.kind,
                payload: payload.payload,
                available_at: now,
                max_attempts: payload.max_attempts,
            };
            let status = enqueue_transaction(&mut tx, &job, now).await?;
            tx.commit().await?;
            self.queue.wake(&status.id).await;
            due.push(status);
        }
        Ok(due)
    }
}

fn write_scope(scope: &ChatScope) -> Result<String, QueueError> {
    if matches!(scope, ChatScope::FederatedPublic { .. }) {
        return Err(QueueError::Denied);
    }
    scope_storage_key(scope).map_err(|_| QueueError::Invalid)
}

fn cron_expression(input: &str) -> Result<String, QueueError> {
    let lowered = input.to_ascii_lowercase();
    let parts: Vec<_> = lowered.split_ascii_whitespace().collect();
    let expression = match parts.as_slice() {
        ["every", amount, "minute" | "minutes"] => {
            let number = amount
                .parse::<u8>()
                .ok()
                .filter(|value| (1..=59).contains(value))
                .ok_or(QueueError::Invalid)?;
            format!("0 */{number} * * * *")
        }
        ["every", amount, "hour" | "hours"] => {
            let number = amount
                .parse::<u8>()
                .ok()
                .filter(|value| (1..=23).contains(value))
                .ok_or(QueueError::Invalid)?;
            format!("0 0 */{number} * * *")
        }
        [cadence @ ("daily" | "weekdays"), "at", time] => {
            let (hour, minute) = time.split_once(':').ok_or(QueueError::Invalid)?;
            let hour: u8 = hour.parse().map_err(|_| QueueError::Invalid)?;
            let minute: u8 = minute.parse().map_err(|_| QueueError::Invalid)?;
            if hour > 23 || minute > 59 {
                return Err(QueueError::Invalid);
            }
            let days = if *cadence == "weekdays" {
                "MON-FRI"
            } else {
                "*"
            };
            format!("0 {minute} {hour} * * {days}")
        }
        _ if parts.len() == 5 => format!("0 {}", input.trim()),
        _ if (6..=7).contains(&parts.len()) => input.trim().to_owned(),
        _ => return Err(QueueError::Invalid),
    };
    Schedule::from_str(&expression).map_err(|_| QueueError::Invalid)?;
    Ok(expression)
}

fn next_at(expression: &str, timezone: &str, now: i64) -> Result<i64, QueueError> {
    let timezone: Tz = timezone.parse().map_err(|_| QueueError::Invalid)?;
    let local = DateTime::from_timestamp(now, 0)
        .ok_or(QueueError::Invalid)?
        .with_timezone(&timezone);
    let schedule = Schedule::from_str(expression).map_err(|_| QueueError::Invalid)?;
    schedule
        .after(&local)
        .next()
        .map(|next| next.timestamp())
        .ok_or(QueueError::Invalid)
}

pub struct HeartbeatTriggerEngine {
    schedules: DynamicScheduleRegistry,
    interval: Duration,
}

impl HeartbeatTriggerEngine {
    pub fn new(schedules: DynamicScheduleRegistry, interval: Duration) -> Result<Self, QueueError> {
        if interval.is_zero() {
            return Err(QueueError::Invalid);
        }
        Ok(Self {
            schedules,
            interval,
        })
    }

    pub async fn run(&self, mut stop: tokio::sync::watch::Receiver<bool>) {
        let mut ticker = tokio::time::interval(self.interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        while !*stop.borrow() {
            tokio::select! {
                _ = ticker.tick() => {
                    if self.schedules.enqueue_due(epoch_now()).await.is_err() {
                        tracing::warn!("schedule sweep did not complete");
                    }
                }
                result = stop.changed() => if result.is_err() { break; },
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct Incident {
    pub component: String,
    pub event: String,
    pub error_class: String,
    pub location: String,
}

pub struct AutoTriage(pub JobQueue);

impl AutoTriage {
    pub async fn record(&self, incident: &Incident, now: i64) -> Result<(String, i64), QueueError> {
        let fields = [
            &incident.component,
            &incident.event,
            &incident.error_class,
            &incident.location,
        ];
        if fields.into_iter().any(|field| !valid(field, 256)) {
            return Err(QueueError::Invalid);
        }
        let fingerprint = hex::encode(Sha256::digest(serde_json::to_vec(&fields)?));
        let fingerprint = fingerprint[..16].to_owned();
        let mut tx = self.0.pool().begin().await?;
        let count: i64 = sqlx::query_scalar("INSERT INTO triage_incident(
            fingerprint,component,event,error_class,location,event_count,first_at,last_at)
            VALUES($1,$2,$3,$4,$5,1,$6,$6)
            ON CONFLICT(fingerprint) DO UPDATE SET event_count=triage_incident.event_count+1,last_at=excluded.last_at
            RETURNING event_count").bind(&fingerprint).bind(&incident.component).bind(&incident.event)
            .bind(&incident.error_class).bind(&incident.location).bind(now).fetch_one(&mut *tx).await?;
        let job = if count == 1 {
            Some(enqueue_transaction(&mut tx, &NewJob {
                idempotency_key: format!("triage:{fingerprint}"), kind: "investigate_incident".into(),
                payload: json!({"fingerprint":fingerprint,"component":incident.component,"event":incident.event}),
                available_at: now, max_attempts: 3,
            }, now).await?)
        } else {
            None
        };
        tx.commit().await?;
        if let Some(job) = job {
            self.0.wake(&job.id).await;
        }
        Ok((fingerprint, count))
    }
}
