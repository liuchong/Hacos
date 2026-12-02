//! Pure-Rust workspace session orchestration, persistence, L0–L5 telemetry, and event replay.

pub mod manager;
pub mod store;
pub mod telemetry;
pub mod worktree;

pub use manager::{CreateSessionInput, SessionDetail, SessionError, WorkspaceSessionManager};
pub use store::{
    CronJobRecord, PermissionRecord, QuestionRecord, SessionMessageRecord, StoreError,
    WorkspaceStore, now_unix_ms,
};
pub use telemetry::{
    ContextTelemetrySnapshot, ContextTier, ContextTierUsage, TelemetryInputs,
    build_context_telemetry, estimate_tokens,
};
pub use worktree::{WorktreeEntry, inspect_workspace, list_git_worktrees, workspace_id_for_path};
