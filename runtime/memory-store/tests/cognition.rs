use memory_store::{
    ChatScope, DreamCurator, HybridSearch, MemoryStore, Observation, ObservationIngest,
    SemanticConsolidator,
};

#[tokio::test]
async fn hybrid_retrieval_and_dreams_are_durable_and_scoped()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR"))?;
    let database = fixture.path().join("memory.sqlite");
    let extension = std::env::var_os("TEST_SQLITE_VECTOR_EXTENSION").map(std::path::PathBuf::from);
    let personal = ChatScope::P2P {
        owner: "owner".into(),
        chat_id: "room".into(),
    };
    let group = ChatScope::PublicGroup {
        chat_id: "room".into(),
    };
    let federation = ChatScope::FederatedPublic {
        chat_id: "room".into(),
    };
    let store = MemoryStore::sqlite(&database, extension.as_deref()).await?;
    store.migrate().await?;
    let ingest = ObservationIngest(&store);
    for (scope, key, body, embedding, time) in [
        (
            &personal,
            "secret",
            "honeydew private detail",
            vec![1.0, 0.0],
            4,
        ),
        (
            &group,
            "unrelated",
            "honeydew mentioned in a greeting",
            vec![0.1, 1.0],
            1,
        ),
        (
            &group,
            "recipe",
            "try the honeydew recipe on Friday",
            vec![1.0, 0.0],
            3,
        ),
        (&group, "similar", "melon", vec![0.9, 0.1], 2),
        (
            &group,
            "recipe",
            "fruit recipe follow-up",
            vec![0.4, 0.6],
            1,
        ),
    ] {
        ingest
            .record(
                scope,
                Observation {
                    key: key.into(),
                    body: body.into(),
                    embedding,
                    observed_at: time,
                },
            )
            .await?;
    }
    assert!(
        ingest
            .record(
                &federation,
                Observation {
                    key: "invalid".into(),
                    body: "read-only".into(),
                    embedding: vec![1.0],
                    observed_at: 4,
                }
            )
            .await
            .is_err()
    );
    let results = HybridSearch(&store)
        .search(&group, "honeydew", &[1.0, 0.0], 2)
        .await?;
    assert_eq!(results.first().map(|hit| hit.key.as_str()), Some("recipe"));
    assert!(results.iter().all(|hit| !hit.body.contains("private")));

    let consolidation = SemanticConsolidator(&store);
    assert_eq!(consolidation.consolidate(&group).await?, 3);
    assert_eq!(consolidation.consolidate(&personal).await?, 1);
    let dream = DreamCurator(&store);
    let private = dream.curate(&personal, 100).await?;
    let public = dream.curate(&group, 100).await?;
    assert_eq!(private.len(), 1);
    assert_eq!(public.len(), 3);
    assert!(
        public
            .iter()
            .any(|insight| insight.topic == "recipe" && insight.body.contains("2 observations"))
    );
    assert!(dream.curate(&group, 101).await?.is_empty());
    let manifest = dream.render_manifest(&federation).await?;
    assert!(
        manifest.contains("<knowledge_manifest>")
            && manifest.contains("recipe")
            && !manifest.contains("secret")
    );
    assert!(
        dream
            .get_insight(&federation, &private[0].id)
            .await?
            .is_none()
    );
    let journal: String = sqlx::query_scalar("PRAGMA journal_mode")
        .fetch_one(store.pool())
        .await?;
    assert_eq!(journal, "wal");
    store.pool().close().await;
    drop(store);
    let reopened = MemoryStore::sqlite(&database, extension.as_deref()).await?;
    let saved = DreamCurator(&reopened)
        .get_insight(&personal, &private[0].id)
        .await?;
    assert_eq!(saved, private.first().cloned());
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL instance with the vector extension"]
async fn postgres_fulltext_and_vector_rank_the_same_scope() -> Result<(), Box<dyn std::error::Error>>
{
    let url = std::env::var("TEST_MEMORY_POSTGRES")?;
    let store = MemoryStore::postgres(&url).await?;
    store.migrate().await?;
    let group = ChatScope::PublicGroup {
        chat_id: "vector-fixture".into(),
    };
    let personal = ChatScope::P2P {
        owner: "fixture".into(),
        chat_id: "vector-fixture".into(),
    };
    let ingest = ObservationIngest(&store);
    for (scope, key, body, embedding) in [
        (
            &group,
            "scope-result",
            "lighthouse in the harbor",
            vec![1.0, 0.0],
        ),
        (
            &group,
            "other-result",
            "lighthouse at the mountain",
            vec![0.0, 1.0],
        ),
        (
            &personal,
            "private-result",
            "private lighthouse",
            vec![1.0, 0.0],
        ),
    ] {
        ingest
            .record(
                scope,
                Observation {
                    key: key.into(),
                    body: body.into(),
                    embedding,
                    observed_at: 1,
                },
            )
            .await?;
    }
    let result = HybridSearch(&store)
        .search(&group, "harbor", &[1.0, 0.0], 2)
        .await?;
    assert_eq!(
        result.first().map(|hit| hit.key.as_str()),
        Some("scope-result")
    );
    assert!(result.iter().all(|hit| !hit.body.contains("private")));
    assert_eq!(SemanticConsolidator(&store).consolidate(&group).await?, 2);
    assert_eq!(DreamCurator(&store).curate(&group, 10).await?.len(), 2);
    Ok(())
}
