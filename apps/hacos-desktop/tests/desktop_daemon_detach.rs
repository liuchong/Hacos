use std::path::PathBuf;

use hacos_desktop::{
    BridgeHttpRequest, BridgeUdsRequest, DaemonSupervisor, DesktopBridgeRouter,
};
use serde_json::json;
use tempfile::TempDir;

fn resolve_test_hacosd_bin() -> PathBuf {
    if let Some(p) = std::env::var_os("HACOSD_BIN") {
        return PathBuf::from(p);
    }
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target/debug/hacosd")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn desktop_spawns_detaches_reattaches_and_bridges_all_5_uds() -> anyhow::Result<()> {
    let hacosd_bin = resolve_test_hacosd_bin();
    assert!(
        hacosd_bin.exists(),
        "expected built hacosd binary at {}; run `cargo build -p hacosd` first",
        hacosd_bin.display()
    );

    let dir = TempDir::new()?;
    let data_dir = dir.path().join("desktop-profile");

    let first = DaemonSupervisor::ensure_running(&data_dir, &hacosd_bin).await?;
    assert!(first.spawned_here);
    let pid = first.pid;

    let router = DesktopBridgeRouter::from_attached(&first);
    let health = router
        .invoke_http(BridgeHttpRequest {
            method: "GET".to_string(),
            path: "/health".to_string(),
            body: None,
        })
        .await?;
    assert_eq!(health["status"], "ok");

    // Verify IPC routing across all 5 UDS sockets + deep-link parsing
    for (ch, method) in [
        ("control", "status"),
        ("im", "accounts.status"),
        ("browser", "tabs.list"),
        ("room", "list"),
        ("model", "list"),
    ] {
        let resp = router
            .invoke_uds(BridgeUdsRequest {
                channel: ch.to_string(),
                method: method.to_string(),
                payload: json!({}),
            })
            .await?;
        assert_eq!(resp["ok"], true, "channel {ch} failed: {resp}");
    }

    let dl = router
        .handle_ipc_message("{\"id\":42,\"kind\":\"deeplink\",\"args\":{\"uri\":\"hacos://session/ses_77?tab=diff\"}}")
        .await;
    assert_eq!(dl["ok"], true);
    assert_eq!(dl["data"]["route"], "/sessions/ses_77?tab=diff");

    // Simulate desktop shell close -> detach daemon (keeps running!)
    let daemon_json = first.detach();
    assert!(daemon_json.exists());

    let reattached = DaemonSupervisor::attach_if_alive(&data_dir)
        .await
        .expect("detached hacosd must remain reachable for instant re-attach");
    assert!(!reattached.spawned_here);
    assert_eq!(reattached.pid, pid);

    DaemonSupervisor::stop_detached_pid(pid)?;
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    assert!(DaemonSupervisor::attach_if_alive(&data_dir).await.is_none());
    Ok(())
}
