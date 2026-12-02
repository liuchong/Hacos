use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;
use crate::store::{MeshStore, SessionSupervisionRecord, StoreError};
use domain_proto::mesh::SupervisionState;

#[derive(Debug, Error)]
pub enum SuperviseError {
    #[error("store error: {0}")]
    Store(#[from] StoreError),
    #[error("supervision dispatch error: {0}")]
    Dispatch(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionSignal {
    UnexpectedIdle,
    ManualPause,
    Completed,
    BudgetExhausted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SuperviseAction {
    Resumed,
    Cancelled,
    Ignored,
}

#[async_trait]
pub trait SupervisionDispatchPort: Send + Sync {
    async fn send_resume(&self, target_key: &str, prompt: &str) -> Result<(), SuperviseError>;
}

pub struct SupervisorEngine<P: SupervisionDispatchPort + ?Sized> {
    store: MeshStore,
    port: Arc<P>,
}

impl<P: SupervisionDispatchPort + ?Sized> SupervisorEngine<P> {
    pub fn new(store: MeshStore, port: Arc<P>) -> Self {
        Self { store, port }
    }

    pub fn start_supervision(
        &self,
        target_key: &str,
        idle_threshold_sec: i64,
        resume_prompt: &str,
        max_retries: i64,
    ) -> Result<SessionSupervisionRecord, SuperviseError> {
        let now = now_ms();
        let rec = SessionSupervisionRecord {
            target_key: target_key.to_string(),
            state: SupervisionState::Active,
            idle_threshold_sec,
            resume_prompt: resume_prompt.to_string(),
            max_retries,
            retry_count: 0,
            next_check_at: now + idle_threshold_sec * 1000,
            last_resumed_at: None,
            updated_at: now,
        };
        self.store.upsert_supervision(&rec)?;
        Ok(rec)
    }

    pub fn pause_supervision(&self, target_key: &str) -> Result<(), SuperviseError> {
        if let Some(mut rec) = self.store.get_supervision(target_key)? {
            rec.state = SupervisionState::Paused;
            rec.updated_at = now_ms();
            self.store.upsert_supervision(&rec)?;
        }
        Ok(())
    }

    pub fn cancel_supervision(&self, target_key: &str) -> Result<(), SuperviseError> {
        if let Some(mut rec) = self.store.get_supervision(target_key)? {
            rec.state = SupervisionState::Cancelled;
            rec.updated_at = now_ms();
            self.store.upsert_supervision(&rec)?;
        }
        Ok(())
    }

    pub async fn on_session_signal(
        &self,
        target_key: &str,
        signal: SessionSignal,
        now_ms: i64,
    ) -> Result<SuperviseAction, SuperviseError> {
        let Some(mut rec) = self.store.get_supervision(target_key)? else {
            return Ok(SuperviseAction::Ignored);
        };
        match signal {
            SessionSignal::ManualPause | SessionSignal::Completed | SessionSignal::BudgetExhausted => {
                rec.state = SupervisionState::Cancelled;
                rec.updated_at = now_ms;
                self.store.upsert_supervision(&rec)?;
                Ok(SuperviseAction::Cancelled)
            }
            SessionSignal::UnexpectedIdle => {
                if rec.state != SupervisionState::Active {
                    return Ok(SuperviseAction::Ignored);
                }
                if rec.retry_count >= rec.max_retries {
                    rec.state = SupervisionState::Cancelled;
                    rec.updated_at = now_ms;
                    self.store.upsert_supervision(&rec)?;
                    return Ok(SuperviseAction::Cancelled);
                }
                if now_ms < rec.next_check_at {
                    return Ok(SuperviseAction::Ignored);
                }
                self.port.send_resume(target_key, &rec.resume_prompt).await?;
                rec.retry_count += 1;
                rec.last_resumed_at = Some(now_ms);
                let backoff_mult = 1i64 << (rec.retry_count.min(4) as u32);
                rec.next_check_at = now_ms + rec.idle_threshold_sec * 1000 * backoff_mult;
                rec.updated_at = now_ms;
                self.store.upsert_supervision(&rec)?;
                Ok(SuperviseAction::Resumed)
            }
        }
    }

    pub async fn tick(&self, now_ms: i64) -> Result<usize, SuperviseError> {
        let active = self.store.list_active_supervisions()?;
        let mut resumed = 0usize;
        for rec in active {
            if now_ms >= rec.next_check_at
                && self
                    .on_session_signal(&rec.target_key, SessionSignal::UnexpectedIdle, now_ms)
                    .await?
                    == SuperviseAction::Resumed
                {
                    resumed += 1;
                }
        }
        Ok(resumed)
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}
