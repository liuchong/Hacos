use agent_protocol::{ChatScope, ItemKind, SessionId, TurnEvent, TurnEventRecord, TurnId};
use state_store::{DatabaseError, StateDatabase};
use uuid::Uuid;

#[tokio::test]
async fn sqlite_wal_migrations_are_idempotent_and_enforce_scope_and_sequence()
-> Result<(), Box<dyn std::error::Error>> {
    let temp = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR"))?;
    let path = temp.path().join("state.sqlite");

    let db = StateDatabase::sqlite(&path, None).await?;
    // Repeated migration is idempotent.
    db.migrate().await?;

    let p2p = ChatScope::P2P {
        owner: "alice".into(),
        chat_id: "dm-1".into(),
    };
    let other_group = ChatScope::PublicGroup {
        chat_id: "pub-1".into(),
    };
    let sid = SessionId("sess-wal-1".into());
    db.bind_session(&sid, &p2p, "default", 1000).await?;
    // Re-binding same scope+profile is idempotent.
    db.bind_session(&sid, &p2p, "default", 1001).await?;
    // Re-binding mismatched scope or profile is denied.
    assert!(matches!(
        db.bind_session(&sid, &other_group, "default", 1002).await,
        Err(DatabaseError::Denied)
    ));
    assert!(matches!(
        db.bind_session(&sid, &p2p, "review-isolated", 1003).await,
        Err(DatabaseError::Denied)
    ));

    let tid = TurnId(Uuid::new_v4());
    let ev1 = TurnEventRecord {
        session_id: sid.clone(),
        turn_id: tid,
        seq: 1,
        at_unix_ms: 1010,
        event: TurnEvent::Started {
            profile: "default".into(),
        },
    };
    let ev2 = TurnEventRecord {
        session_id: sid.clone(),
        turn_id: tid,
        seq: 2,
        at_unix_ms: 1020,
        event: TurnEvent::ItemAdded {
            item: ItemKind::AssistantMessage("persisted".into()),
        },
    };

    db.record_event(&p2p, &ev1).await?;
    // Idempotent replay of identical seq succeeds.
    db.record_event(&p2p, &ev1).await?;
    // Conflicting payload at same seq returns Conflict.
    let mut conflicting = ev1.clone();
    conflicting.event = TurnEvent::Completed;
    assert!(matches!(
        db.record_event(&p2p, &conflicting).await,
        Err(DatabaseError::Conflict)
    ));
    db.record_event(&p2p, &ev2).await?;

    db.pool().close().await;
    drop(db);

    // Reopen from disk and confirm persistence + scope isolation.
    let reopened = StateDatabase::sqlite(&path, None).await?;
    let journal: String = sqlx::query_scalar("PRAGMA journal_mode")
        .fetch_one(reopened.pool())
        .await?;
    assert_eq!(journal, "wal");

    let events = reopened.events(&sid, &p2p, 0, 10).await?;
    assert_eq!(events.len(), 2);
    assert!(reopened.events(&sid, &other_group, 0, 10).await?.is_empty());

    Ok(())
}
