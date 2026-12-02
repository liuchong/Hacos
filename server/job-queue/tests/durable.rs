use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use agent_protocol::ChatScope;
use async_trait::async_trait;
use job_queue::{
    ApalisTransport, AutoTriage, DynamicScheduleRegistry, Incident, Job, JobHandler, JobQueue,
    NewJob, ScheduleRequest, epoch_now,
};
use serde_json::{Value, json};
use state_store::StateDatabase;
use tokio::sync::watch;

#[derive(Default)]
struct FixtureHandler(Mutex<BTreeMap<String, usize>>);

#[async_trait]
impl JobHandler for FixtureHandler {
    async fn run(&self, job: &Job) -> Result<Value, String> {
        let mut counts = self.0.lock().map_err(|_| "fixture lock")?;
        let attempts = counts.entry(job.kind.clone()).or_default();
        *attempts += 1;
        if job.kind == "retry" && *attempts == 1 {
            Err("transient fixture error".into())
        } else {
            Ok(json!({"complete":true}))
        }
    }
}

async fn wait_for(
    queue: &JobQueue,
    id: &str,
    state: &str,
    attempt: i64,
) -> Result<(), Box<dyn std::error::Error>> {
    tokio::time::timeout(Duration::from_secs(9), async {
        loop {
            if queue
                .status(id)
                .await?
                .is_some_and(|status| status.state == state && status.attempt == attempt)
            {
                return Ok::<_, job_queue::QueueError>(());
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    })
    .await??;
    Ok(())
}

#[tokio::test]
async fn actual_sqlite_worker_recovers_retry_and_deduplicates()
-> Result<(), Box<dyn std::error::Error>> {
    let temp = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR"))?;
    let path = temp.path().join("jobs.sqlite");
    let db = StateDatabase::sqlite(&path, None).await?;
    db.migrate().await?;
    let transport = ApalisTransport::sqlite(&path).await?;
    let queue = JobQueue::new(db.pool().clone(), Duration::from_secs(10))?
        .with_transport(transport.clone());
    let now = epoch_now();
    let job = |key: &str, kind: &str| NewJob {
        idempotency_key: key.into(),
        kind: kind.into(),
        payload: json!({"value":1}),
        available_at: now,
        max_attempts: 3,
    };
    let success = queue.enqueue(job("same", "success"), now).await?;
    let duplicate = queue.enqueue(job("same", "success"), now).await?;
    let retry = queue.enqueue(job("retry", "retry"), now).await?;
    assert_eq!(success.id, duplicate.id);

    let handler = Arc::new(FixtureHandler::default());
    let (stop, receiver) = watch::channel(false);
    let first = {
        let queue = queue.clone();
        let worker_handler = Arc::clone(&handler);
        tokio::spawn(async move { transport.serve(queue, worker_handler, 1, receiver).await })
    };
    wait_for(&queue, &retry.id, "scheduled", 1).await?;
    stop.send(true)?;
    tokio::time::timeout(Duration::from_secs(15), first).await???;

    let reopened = StateDatabase::sqlite(&path, None).await?;
    let transport = ApalisTransport::sqlite(&path).await?;
    let queue = JobQueue::new(reopened.pool().clone(), Duration::from_secs(10))?
        .with_transport(transport.clone());
    let (stop, receiver) = watch::channel(false);
    let second = {
        let queue = queue.clone();
        let worker_handler = Arc::clone(&handler);
        tokio::spawn(async move { transport.serve(queue, worker_handler, 1, receiver).await })
    };
    wait_for(&queue, &success.id, "succeeded", 1).await?;
    wait_for(&queue, &retry.id, "succeeded", 2).await?;
    stop.send(true)?;
    tokio::time::timeout(Duration::from_secs(15), second).await???;
    let counts = handler.0.lock().map_err(|_| "fixture lock")?;
    assert_eq!(counts.get("success"), Some(&1));
    assert_eq!(counts.get("retry"), Some(&2));
    Ok(())
}

#[tokio::test]
async fn dynamic_schedule_and_incident_are_atomic_and_scoped()
-> Result<(), Box<dyn std::error::Error>> {
    let temp = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR"))?;
    let db = StateDatabase::sqlite(&temp.path().join("schedule.sqlite"), None).await?;
    let queue = JobQueue::new(db.pool().clone(), Duration::from_secs(10))?;
    let registry = DynamicScheduleRegistry::new(queue.clone());
    let scope = ChatScope::PrivacyGroup {
        chat_id: "room".into(),
    };
    let public = ChatScope::PublicGroup {
        chat_id: "room".into(),
    };
    let now = 1_795_000_000;
    let schedule = registry
        .save(
            &scope,
            ScheduleRequest {
                name: "digest".into(),
                expression: "every 2 minutes".into(),
                timezone: "Asia/Shanghai".into(),
                kind: "delivery".into(),
                payload: json!({"text":"fixture"}),
                max_attempts: 2,
            },
            now,
        )
        .await?;
    assert!(registry.list(&public).await?.is_empty());
    assert!(registry.enqueue_due(schedule.next_at - 1).await?.is_empty());
    let (one, two) = tokio::try_join!(
        registry.enqueue_due(schedule.next_at),
        registry.enqueue_due(schedule.next_at)
    )?;
    assert_eq!(one.len() + two.len(), 1);
    let incident = Incident {
        component: "fixture".into(),
        event: "timeout".into(),
        error_class: "deadline".into(),
        location: "adapter:4".into(),
    };
    let triage = AutoTriage(queue.clone());
    let (first, first_count) = triage.record(&incident, now).await?;
    let (second, second_count) = triage.record(&incident, now + 1).await?;
    assert_eq!(first, second);
    assert_eq!((first_count, second_count), (1, 2));
    let count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM task WHERE kind='investigate_incident'")
            .fetch_one(queue.pool())
            .await?;
    assert_eq!(count, 1);
    Ok(())
}
