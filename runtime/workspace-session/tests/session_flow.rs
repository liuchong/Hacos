use std::sync::Arc;
use std::time::Duration;

use domain_proto::generated_api::{PermissionReply, QuestionReply, TurnRequest};
use tempfile::TempDir;
use workspace_session::{CreateSessionInput, WorkspaceSessionManager, WorkspaceStore};

#[tokio::test]
async fn persists_sessions_emits_l0_l5_telemetry_and_resolves_gates() -> anyhow::Result<()> {
    let dir = TempDir::new()?;
    let folder_ws = dir.path().join("plain-notes-folder");
    std::fs::create_dir_all(&folder_ws)?;
    let db_path = dir.path().join("workspace.sqlite");

    let store = Arc::new(WorkspaceStore::open(&db_path)?);
    let mgr = Arc::new(WorkspaceSessionManager::new(Arc::clone(&store)));

    let session = mgr.create_session(CreateSessionInput {
        workspace_id: None,
        workspace_root: Some(folder_ws.display().to_string()),
        title: Some("Office Summary".to_string()),
        role: "analyst".to_string(),
        mode: "plan".to_string(),
    })?;

    let detail = mgr
        .prompt_session(TurnRequest {
            session_id: session.id.clone(),
            prompt: "Summarize project status".to_string(),
            model_id: Some("mock-model".to_string()),
            provider_id: Some("local".to_string()),
            mode: Some("plan".to_string()),
        })
        .await?;
    assert_eq!(detail.messages.len(), 2);
    let telem = detail.telemetry.expect("telemetry stored");
    assert_eq!(telem.tiers.len(), 6);
    assert!(telem.total_tokens > 0);

    // Event replay check from seq=1
    let (replay, _rx) = mgr.subscribe_events(Some(1));
    assert!(replay.iter().any(|e| e.kind == "context.telemetry"));
    assert!(replay.windows(2).all(|w| w[0].seq < w[1].seq));

    // Permission request + async reply unblocks
    let (perm, perm_rx) = mgr
        .request_permission(&session.id, "patch_apply", "R3")
        .await?;
    let mgr_clone = Arc::clone(&mgr);
    let sid = session.id.clone();
    let pid = perm.id.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        let _ = mgr_clone
            .reply_permission(
                &sid,
                &pid,
                PermissionReply {
                    decision: "allow".to_string(),
                    remember_scope: Some("session".to_string()),
                    reason: None,
                },
            )
            .await;
    });
    let decided = tokio::time::timeout(Duration::from_secs(2), perm_rx).await??;
    assert_eq!(decided.decision, "allow");

    // Question request + reply unblocks
    let (q, q_rx) = mgr
        .request_question(
            &session.id,
            "Choose output format",
            vec!["Markdown".into(), "PDF".into()],
        )
        .await?;
    mgr.reply_question(
        &session.id,
        &q.id,
        QuestionReply {
            answers: vec!["Markdown".into()],
        },
    )
    .await?;
    let ans = tokio::time::timeout(Duration::from_secs(2), q_rx).await??;
    assert_eq!(ans.answers, vec!["Markdown"]);

    // Verify cold reopen from SQLite file retains workspace, session, messages, telemetry
    let reopened = WorkspaceSessionManager::new(Arc::new(WorkspaceStore::open(&db_path)?));
    let wss = reopened.list_workspaces()?;
    assert_eq!(wss.len(), 1);
    assert!(!wss[0].is_git);
    let reloaded = reopened.get_session_detail(&session.id)?;
    assert_eq!(reloaded.messages.len(), 2);
    assert!(reloaded.telemetry.is_some());
    Ok(())
}
