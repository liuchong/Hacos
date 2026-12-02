use memory_store::{ChatScope, MemoryStore};
use skill_engine::{Skill, SkillEngine, SkillError};

#[tokio::test]
async fn static_mentions_and_learned_skill_isolation() -> Result<(), Box<dyn std::error::Error>> {
    let fixture = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR"))?;
    let root = fixture.path().join("skills");
    std::fs::create_dir_all(root.join("format-notes"))?;
    std::fs::write(
        root.join("format-notes").join("SKILL.md"),
        "---\nname: format-notes\ndescription: Format notes\n---\nUse short sections.\n",
    )?;
    let store = MemoryStore::sqlite(&fixture.path().join("skills.sqlite"), None).await?;
    let skills = SkillEngine::new(store.pool().clone(), &root).await?;
    let private = ChatScope::P2P {
        owner: "person".into(),
        chat_id: "chat".into(),
    };
    let other = ChatScope::P2P {
        owner: "other-person".into(),
        chat_id: "chat".into(),
    };
    let public = ChatScope::PublicGroup {
        chat_id: "chat".into(),
    };
    let document = |name: &str, body: &str| Skill {
        name: name.into(),
        description: "A learned skill".into(),
        body: body.into(),
    };
    skills
        .save_skill(&private, document("my-workflow", "Use a dry run first."), 1)
        .await?;
    assert!(matches!(
        skills
            .save_skill(&private, document("too-large", &"x".repeat(8193)), 2)
            .await,
        Err(SkillError::TooLarge)
    ));
    let matches = skills
        .select_mentions(&private, "Use $format-notes and $my-workflow")
        .await?;
    assert_eq!(
        matches
            .iter()
            .map(|skill| skill.name.as_str())
            .collect::<Vec<_>>(),
        ["format-notes", "my-workflow"]
    );
    assert_eq!(matches[1].body, "Use a dry run first.");
    for scope in [&other, &public] {
        assert!(
            skills
                .select_mentions(scope, "Use $my-workflow")
                .await?
                .is_empty()
        );
        assert!(!skills.delete_skill(scope, "my-workflow").await?);
    }
    skills
        .supersede(
            &private,
            "my-workflow",
            document("new-workflow", "Run the new procedure."),
            3,
        )
        .await?;
    assert!(
        skills
            .select_mentions(&private, "Use $my-workflow")
            .await?
            .is_empty()
    );
    assert!(skills.delete_skill(&private, "new-workflow").await?);
    Ok(())
}
