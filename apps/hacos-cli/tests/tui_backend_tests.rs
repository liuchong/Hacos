use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use hacos_cli::tui::app::render_app;
use hacos_cli::tui::keybinds::map_key_event;
use hacos_cli::tui::state::{
    ActivePanel, PendingPermissionModal, PendingQuestionModal, TuiAction, TuiMessageItem,
    TuiSessionItem, TuiState, TuiTelemetryBar,
};
use ratatui::Terminal;
use ratatui::backend::TestBackend;

fn buffer_text(terminal: &Terminal<TestBackend>) -> String {
    let buf = terminal.backend().buffer();
    let mut out = String::new();
    for y in 0..buf.area.height {
        for x in 0..buf.area.width {
            out.push_str(buf[(x, y)].symbol());
        }
        out.push('\n');
    }
    out
}

#[test]
fn tui_renders_three_panes_markdown_diff_l0_l5_and_modals_via_test_backend() -> anyhow::Result<()> {
    let mut state = TuiState {
        sessions: vec![
            TuiSessionItem {
                id: "ses_1".into(),
                title: "Build Parser".into(),
                role: "builder".into(),
                mode: "build".into(),
                status: "idle".into(),
            },
            TuiSessionItem {
                id: "ses_2".into(),
                title: "Audit Reader".into(),
                role: "reviewer".into(),
                mode: "review".into(),
                status: "idle".into(),
            },
        ],
        messages: vec![TuiMessageItem {
            role: "assistant".into(),
            content: "# Status\nAll clear.\n```rust\npub fn ok() -> bool { true }\n```".into(),
        }],
        diff_text: "--- a/src/lib.rs\n+++ b/src/lib.rs\n@@ -1 +1 @@\n-old\n+new\n".into(),
        telemetry: Some(TuiTelemetryBar {
            total_tokens: 4200,
            window_tokens: 128000,
            tier_summary: "6 tiers".into(),
        }),
        ..Default::default()
    };

    let backend = TestBackend::new(120, 36);
    let mut terminal = Terminal::new(backend)?;

    // 1. Main 3-pane render with L0–L5 bar + Markdown code fence
    terminal.draw(|f| render_app(f, &state))?;
    let screen1 = buffer_text(&terminal);
    assert!(screen1.contains("HACOS"));
    assert!(screen1.contains("Build Parser"));
    assert!(screen1.contains("L0–L5: 4200/128000 tok"));
    assert!(screen1.contains("pub fn ok()"));

    // 2. Toggle Diff view with Ctrl+D
    let ctrl_d = map_key_event(&state, KeyEvent::new(KeyCode::Char('d'), KeyModifiers::CONTROL))
        .expect("Ctrl+D mapped");
    assert_eq!(ctrl_d, TuiAction::ToggleDiff);
    state.apply(ctrl_d);
    assert_eq!(state.active_panel, ActivePanel::Diff);
    terminal.draw(|f| render_app(f, &state))?;
    let screen2 = buffer_text(&terminal);
    assert!(screen2.contains("Workspace Diff"));
    assert!(screen2.contains("+new"));
    state.apply(TuiAction::ToggleDiff);

    // 3. Permission modal open + 'a' Allow dispatch
    state.apply(TuiAction::OpenPermission(PendingPermissionModal {
        perm_id: "perm_1".into(),
        session_id: "ses_1".into(),
        tool_name: "patch_apply".into(),
        scope: "R3".into(),
    }));
    terminal.draw(|f| render_app(f, &state))?;
    let screen3 = buffer_text(&terminal);
    assert!(screen3.contains("Permission Required"));
    assert!(screen3.contains("patch_apply"));
    let allow = map_key_event(&state, KeyEvent::new(KeyCode::Char('a'), KeyModifiers::NONE))
        .expect("a maps to ResolvePermission");
    state.apply(allow);
    assert!(state.pending_permission.is_none());
    assert_eq!(
        state.last_permission_decision,
        Some(("perm_1".into(), "allow".into()))
    );

    // 4. Question modal + ArrowDown + Enter
    state.apply(TuiAction::OpenQuestion(PendingQuestionModal {
        question_id: "q_1".into(),
        session_id: "ses_1".into(),
        prompt: "Pick format".into(),
        options: vec!["Markdown".into(), "JSON".into()],
        selected_idx: 0,
    }));
    terminal.draw(|f| render_app(f, &state))?;
    let screen4 = buffer_text(&terminal);
    assert!(screen4.contains("Pick format"));
    let down = map_key_event(&state, KeyEvent::new(KeyCode::Down, KeyModifiers::NONE))
        .expect("Down mapped");
    state.apply(down);
    let enter = map_key_event(&state, KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE))
        .expect("Enter mapped");
    state.apply(enter);
    assert_eq!(
        state.last_question_answer,
        Some(("q_1".into(), "JSON".into()))
    );

    // 5. Composer typing & submit
    for ch in "hello".chars() {
        let act = map_key_event(&state, KeyEvent::new(KeyCode::Char(ch), KeyModifiers::NONE))
            .expect("char mapped");
        state.apply(act);
    }
    let submit = map_key_event(&state, KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE))
        .expect("Enter mapped");
    state.apply(submit);
    assert_eq!(state.submitted_prompts, vec!["hello"]);
    assert!(state.draft_input.is_empty());
    Ok(())
}
