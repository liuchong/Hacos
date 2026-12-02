use std::path::PathBuf;

use axum::extract::ws::{Message as WsMessage, WebSocket, WebSocketUpgrade};
use axum::routing::{get, put};
use axum::{Json, Router};
use hacos_desktop::{
    AutomationMode, CdpBrowserClient, CdpPageSession, ComputerUseClient, DesktopChannel,
    FloatingNotification, NotificationStack, compile_swift_helper, parse_deep_link,
    persist_browser_profile_dir,
};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::TcpListener;

#[test]
fn channel_profiles_deep_links_and_notifications_work() {
    let home = TempDir::new().expect("tempdir");
    assert_eq!(DesktopChannel::Stable.accent_hex(), "#0234C0");
    assert_eq!(DesktopChannel::Nightly.accent_hex(), "#DF7134");
    assert!(
        DesktopChannel::Beta
            .profile_data_dir(home.path())
            .ends_with(".hacos-beta")
    );
    assert!(
        persist_browser_profile_dir(home.path())
            .ends_with("browser/persist-hacos-browser")
    );

    let dl = parse_deep_link("hacos://im/lark/oc_123?msg=m1").expect("deep link");
    assert_eq!(dl.kind, "im");
    assert_eq!(dl.route, "/im/lark/oc_123?msg=m1");

    let mut stack = NotificationStack::new(4, true);
    stack.push(FloatingNotification {
        id: "n1".into(),
        tag: Some("chat_1".into()),
        source: "lark".into(),
        title: "Chat 1".into(),
        body: "First".into(),
        route: Some("/im/lark/chat_1".into()),
        unread_delta: 2,
    });
    // Replace same tag, accumulate unread badge
    stack.push(FloatingNotification {
        id: "n2".into(),
        tag: Some("chat_1".into()),
        source: "lark".into(),
        title: "Chat 1".into(),
        body: "Second".into(),
        route: Some("/im/lark/chat_1".into()),
        unread_delta: 1,
    });
    assert_eq!(stack.visible().len(), 1);
    assert_eq!(stack.unread_badge_count(), 3);
    let html = stack.render_overlay_html();
    assert!(html.contains("transition: none"));
    assert!(html.contains("data-unread=\"3\""));
    assert_eq!(
        stack.click_notification("n2").as_deref(),
        Some("/im/lark/chat_1")
    );
    assert_eq!(stack.unread_badge_count(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdp_client_handles_tabs_commands_and_human_takeover() -> anyhow::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let ws_url = format!("ws://{addr}/devtools/page/tab_1");
    let ws_url_list = ws_url.clone();
    let ws_url_new = ws_url.clone();

    let app = Router::new()
        .route(
            "/json/list",
            get(move || {
                let u = ws_url_list.clone();
                async move {
                    Json(json!([{
                        "id": "tab_1",
                        "title": "Hacos",
                        "url": "https://example.org",
                        "type": "page",
                        "webSocketDebuggerUrl": u,
                    }]))
                }
            }),
        )
        .route(
            "/json/new",
            put(move || {
                let u = ws_url_new.clone();
                async move {
                    Json(json!({
                        "id": "tab_2",
                        "title": "New Tab",
                        "url": "about:blank",
                        "type": "page",
                        "webSocketDebuggerUrl": u,
                    }))
                }
            }),
        )
        .route(
            "/devtools/page/tab_1",
            get(|ws: WebSocketUpgrade| async move { ws.on_upgrade(handle_mock_cdp_ws) }),
        );

    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let mut cdp = CdpBrowserClient::new(format!("http://{addr}"));
    let tabs = cdp.list_tabs().await?;
    assert_eq!(tabs.len(), 1);
    let created = cdp.new_tab("https://hacos.dev").await?;
    assert_eq!(created.id, "tab_2");

    cdp.set_mode(AutomationMode::HumanTakeover);
    assert!(cdp.new_tab("https://blocked.test").await.is_err());

    let mut page = CdpPageSession::connect(&ws_url, AutomationMode::AgentDriven).await?;
    let nav = page.navigate("https://example.org").await?;
    assert_eq!(nav["frameId"], "frame_1");
    let eval = page.evaluate("document.title").await?;
    assert_eq!(eval["result"]["value"], "Mock Page");
    let shot = page.capture_screenshot().await?;
    assert_eq!(shot, "iVBORw0KGgo=");

    page.set_mode(AutomationMode::HumanTakeover);
    assert!(page.click_xy(10.0, 20.0).await.is_err());
    assert!(page.capture_screenshot().await.is_ok());

    server.abort();
    Ok(())
}

async fn handle_mock_cdp_ws(mut socket: WebSocket) {
    while let Some(Ok(msg)) = socket.recv().await {
        let WsMessage::Text(txt) = msg else {
            continue;
        };
        let Ok(req) = serde_json::from_str::<Value>(&txt) else {
            break;
        };
        let id = req["id"].as_u64().unwrap_or(0);
        let method = req["method"].as_str().unwrap_or("");
        let result = match method {
            "Page.navigate" => json!({ "frameId": "frame_1" }),
            "Runtime.evaluate" => json!({ "result": { "type": "string", "value": "Mock Page" } }),
            "Page.captureScreenshot" => json!({ "data": "iVBORw0KGgo=" }),
            _ => json!({}),
        };
        let reply = json!({ "id": id, "result": result });
        if socket.send(WsMessage::Text(reply.to_string().into())).await.is_err() {
            break;
        }
    }
}

#[cfg(target_os = "macos")]
#[test]
fn swift_computer_use_helper_compiles_and_probes_trust() -> anyhow::Result<()> {
    let swift_src = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../native/macos/HacosComputerUse.swift");
    let dir = TempDir::new()?;
    let bin = dir.path().join("hacos-computer-use");
    compile_swift_helper(&swift_src, &bin)?;
    assert!(bin.exists());

    let client = ComputerUseClient::new(&bin);
    let trust = client.probe_trust()?;
    let _ = trust.accessibility;
    Ok(())
}
