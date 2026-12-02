use std::{path::Path, sync::Arc, time::Duration};

use apalis::prelude::*;
use apalis_sql::{postgres::PostgresStorage, sqlite::SqliteStorage};
use serde::{Deserialize, Serialize};
use sqlx::{
    postgres::PgPoolOptions,
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions},
};
use tokio::sync::{Semaphore, watch};

use crate::{JobHandler, JobQueue, QueueError, epoch_now};

#[derive(Clone, Serialize, Deserialize)]
struct WakeJob {
    id: String,
}

#[derive(Clone)]
enum BackendStorage {
    Sqlite(SqliteStorage<WakeJob>),
    Postgres(PostgresStorage<WakeJob>),
}

#[derive(Clone)]
pub struct ApalisTransport {
    backend: BackendStorage,
}

struct Pump {
    queue: JobQueue,
    handler: Arc<dyn JobHandler>,
    permits: Semaphore,
}

impl Pump {
    async fn run_one(&self) -> Result<(), QueueError> {
        let Ok(_permit) = self.permits.try_acquire() else {
            return Ok(());
        };
        self.queue.run_one(self.handler.as_ref()).await?;
        Ok(())
    }
}

impl ApalisTransport {
    pub async fn sqlite(path: &Path) -> Result<Self, QueueError> {
        let options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .busy_timeout(Duration::from_secs(5));
        let pool = SqlitePoolOptions::new()
            .max_connections(2)
            .connect_with(options)
            .await?;
        SqliteStorage::<()>::setup(&pool).await?;
        Ok(Self {
            backend: BackendStorage::Sqlite(SqliteStorage::new(pool)),
        })
    }

    pub async fn postgres(url: &str) -> Result<Self, QueueError> {
        let pool = PgPoolOptions::new().max_connections(3).connect(url).await?;
        PostgresStorage::<()>::setup(&pool).await?;
        Ok(Self {
            backend: BackendStorage::Postgres(PostgresStorage::new(pool)),
        })
    }

    pub(crate) async fn wake(&self, id: &str) -> Result<(), QueueError> {
        let request = WakeJob { id: id.to_owned() };
        match &self.backend {
            BackendStorage::Sqlite(storage) => {
                storage
                    .clone()
                    .push(request)
                    .await
                    .map_err(|_| QueueError::Transport)?;
            }
            BackendStorage::Postgres(storage) => {
                storage
                    .clone()
                    .push(request)
                    .await
                    .map_err(|_| QueueError::Transport)?;
            }
        }
        Ok(())
    }

    pub async fn serve(
        &self,
        queue: JobQueue,
        handler: Arc<dyn JobHandler>,
        concurrency: usize,
        stop: watch::Receiver<bool>,
    ) -> Result<(), QueueError> {
        if !(1..=64).contains(&concurrency) {
            return Err(QueueError::Invalid);
        }
        let pump = Arc::new(Pump {
            queue,
            handler,
            permits: Semaphore::new(concurrency),
        });
        let monitor = self.monitor(Arc::clone(&pump), concurrency, stop.clone());
        let poll = async {
            let mut stop = stop;
            let mut jobs = tokio::time::interval(Duration::from_secs(1));
            let mut maintenance = tokio::time::interval(Duration::from_secs(3600));
            jobs.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            while !*stop.borrow() {
                tokio::select! {
                    _ = jobs.tick() => if pump.run_one().await.is_err() {
                        tracing::warn!("durable queue poll failed");
                    },
                    _ = maintenance.tick() => {
                        let cutoff = epoch_now().saturating_sub(30 * 24 * 3600);
                        if sqlx::query("UPDATE task SET outcome=NULL WHERE state IN ('succeeded','failed')
                            AND updated_at<$1 AND outcome IS NOT NULL").bind(cutoff)
                            .execute(pump.queue.pool()).await.is_err()
                        {
                            tracing::warn!("queue retention sweep failed");
                        }
                    },
                    result = stop.changed() => if result.is_err() { break; },
                }
            }
            Result::<_, QueueError>::Ok(())
        };
        tokio::try_join!(monitor, poll)?;
        Ok(())
    }

    async fn monitor(
        &self,
        pump: Arc<Pump>,
        concurrency: usize,
        mut stop: watch::Receiver<bool>,
    ) -> Result<(), QueueError> {
        let signal = async move {
            while !*stop.borrow() {
                if stop.changed().await.is_err() {
                    break;
                }
            }
            Ok(())
        };
        let monitor = Monitor::new().shutdown_timeout(Duration::from_secs(10));
        let monitor = match &self.backend {
            BackendStorage::Sqlite(storage) => monitor.register(
                WorkerBuilder::new("workspace-job-sqlite")
                    .concurrency(concurrency)
                    .data(pump)
                    .backend(storage.clone())
                    .build_fn(handle_wake),
            ),
            BackendStorage::Postgres(storage) => monitor.register(
                WorkerBuilder::new("workspace-job-postgres")
                    .concurrency(concurrency)
                    .data(pump)
                    .backend(storage.clone())
                    .build_fn(handle_wake),
            ),
        };
        monitor
            .run_with_signal(signal)
            .await
            .map_err(|_| QueueError::Transport)
    }
}

async fn handle_wake(wake: WakeJob, state: Data<Arc<Pump>>) -> Result<(), QueueError> {
    tracing::debug!(job = wake.id, "queue wake signal received");
    state.run_one().await
}
