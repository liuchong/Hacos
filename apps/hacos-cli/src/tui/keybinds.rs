//! Deterministic Crossterm KeyEvent -> TuiAction mapping.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

use super::state::{TuiAction, TuiState};

pub fn map_key_event(state: &TuiState, key: KeyEvent) -> Option<TuiAction> {
    if key.modifiers.contains(KeyModifiers::CONTROL) && matches!(key.code, KeyCode::Char('c' | 'q')) {
        return Some(TuiAction::Quit);
    }

    if state.pending_permission.is_some() {
        return match key.code {
            KeyCode::Char('a') => Some(TuiAction::ResolvePermission {
                decision: "allow".to_string(),
            }),
            KeyCode::Char('s') => Some(TuiAction::ResolvePermission {
                decision: "allow_session".to_string(),
            }),
            KeyCode::Char('d') | KeyCode::Esc => Some(TuiAction::ResolvePermission {
                decision: "deny".to_string(),
            }),
            _ => None,
        };
    }

    if state.pending_question.is_some() {
        return match key.code {
            KeyCode::Up | KeyCode::Char('k') => Some(TuiAction::QuestionMove(-1)),
            KeyCode::Down | KeyCode::Char('j') => Some(TuiAction::QuestionMove(1)),
            KeyCode::Enter => Some(TuiAction::ConfirmQuestion),
            _ => None,
        };
    }

    if key.modifiers.contains(KeyModifiers::CONTROL) && key.code == KeyCode::Char('d') {
        return Some(TuiAction::ToggleDiff);
    }

    match key.code {
        KeyCode::Tab => Some(TuiAction::CycleFocus),
        KeyCode::BackTab => Some(TuiAction::CycleMode),
        KeyCode::PageUp => Some(TuiAction::ScrollUp(5)),
        KeyCode::PageDown => Some(TuiAction::ScrollDown(5)),
        KeyCode::Up if key.modifiers.contains(KeyModifiers::ALT) => Some(TuiAction::PrevSession),
        KeyCode::Down if key.modifiers.contains(KeyModifiers::ALT) => Some(TuiAction::NextSession),
        KeyCode::Enter if key.modifiers.contains(KeyModifiers::SHIFT) => {
            Some(TuiAction::InsertNewline)
        }
        KeyCode::Enter => Some(TuiAction::SubmitDraft),
        KeyCode::Backspace => Some(TuiAction::Backspace),
        KeyCode::Char(c) => Some(TuiAction::InsertChar(c)),
        _ => None,
    }
}
