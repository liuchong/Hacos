pub mod adapter;
pub mod manager;
pub mod process;
pub mod types;

pub use adapter::{
    AntigravityAdapter, ClaudeLocalAdapter, CodexAdapter, CursorAdapter, ExternalAgentAdapter,
    KimiDshPiAcpAdapter, LocalRpcExternalClient, OpenCodeAdapter, RegisteredEndpoint,
    validate_local_endpoint_url,
};
pub use manager::{AdapterManager, InstanceEpochRefresher};
pub use process::{ProcessProbeInfo, verify_same_uid_process};
pub use types::{
    AdapterError, ExternalInstanceInfo, ExternalMessage, ExternalProvider, ExternalSendOutcome,
    ExternalSendReport, ExternalSendRequest, ExternalSessionInfo, ExternalSessionProbe,
    ExternalTurnStatus,
};
