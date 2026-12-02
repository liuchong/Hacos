pub mod auth;
pub mod client;
pub mod daemon_svc;
pub mod pair;
pub mod skill;
pub mod tui;

pub use auth::{AuthProfile, auth_store_path, list_profiles, login_profile, logout_profile};
pub use client::{
    DaemonTarget, DiscoveredDaemon, HacosApiClient, discover_daemon_info, get_gepo_endpoint,
    invoke_gepo_op, request_json, send_mcp_jsonrpc,
};
pub use daemon_svc::{DaemonInstallResult, install_daemon, status_daemon, uninstall_daemon};
pub use pair::{build_pairing_uri, render_qr_ascii};
pub use skill::{
    SkillInstallSummary, install_default_skill, install_skill, resolve_default_skill_source,
    status_skill, uninstall_skill,
};
