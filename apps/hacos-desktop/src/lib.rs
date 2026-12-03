//! Pure-Rust native desktop host for Hacos (`tao` + `wry` + `muda` + `tray-icon` + CDP + Swift CU).

pub mod cdp_browser;
pub mod channels;
pub mod computer_use;
pub mod daemon;
pub mod ipc;
pub mod menu;
pub mod notify;
pub mod tray;
pub mod ui_server;
pub mod window;

pub use cdp_browser::{
    AutomationMode, CdpBrowserClient, CdpPageSession, CdpTabInfo, ManagedBrowserProcess,
    discover_chromium_binary, persist_browser_profile_dir,
};
pub use channels::{DesktopChannel, ParsedDeepLink, parse_deep_link};
pub use computer_use::{ComputerUseClient, TrustStatus, compile_swift_helper};
pub use daemon::{AttachedDaemon, DaemonSupervisor};
pub use ipc::{BRIDGE_INIT_SCRIPT, BridgeHttpRequest, BridgeUdsRequest, DesktopBridgeRouter};
pub use notify::{FloatingNotification, NotificationStack};
pub use ui_server::{EmbeddedUiServer, find_bundled_ui_dir};
