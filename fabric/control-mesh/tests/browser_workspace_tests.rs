use serde_json::json;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use control_mesh::adapters::AdapterManager;
use control_mesh::server::browser_workspace::handle_browser_request;
use control_mesh::server::{ClientPrincipal, ClientRole, MeshAuthPolicy, MeshServerState};
use control_mesh::store::MeshStore;

fn temp_test_dir(prefix: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("{prefix}_{}", uuid::Uuid::new_v4().simple()));
    fs::create_dir_all(&dir).expect("create temp test dir");
    dir
}

#[tokio::test]
async fn browser_workspace_roundtrip_bookmarks_and_history() {
    let dir = temp_test_dir("browser_ws_unit");
    let storage_path = dir.join("desktop").join("browser-workspace.json");
    let sp = storage_path.to_string_lossy().to_string();

    // Missing file loads empty defaults cleanly.
    let initial = handle_browser_request(json!({
        "action": "workspace.load",
        "storagePath": sp,
    }))
    .await
    .expect("load missing");
    assert_eq!(initial["bookmarks"], json!([]));
    assert_eq!(initial["history"], json!([]));
    assert_eq!(initial["savedUrls"], json!([]));
    assert!(initial.get("activeUrlIndex").is_none());

    // Corrupt file tolerates invalid JSON cleanly.
    fs::create_dir_all(storage_path.parent().expect("parent dir")).expect("create parent");
    fs::write(&storage_path, "{corrupt json").expect("write corrupt");
    let corrupt = handle_browser_request(json!({
        "action": "workspace.load",
        "storagePath": sp,
    }))
    .await
    .expect("load corrupt");
    assert_eq!(corrupt["bookmarks"], json!([]));

    // Save filters non-http URLs and clamps active index.
    handle_browser_request(json!({
        "action": "workspace.save",
        "storagePath": sp,
        "savedUrls": ["https://example.com", "about:blank", "http://localhost:3000", "hacos://internal"],
        "activeUrlIndex": 1,
    }))
    .await
    .expect("save workspace");
    let loaded = handle_browser_request(json!({
        "action": "workspace.load",
        "storagePath": sp,
    }))
    .await
    .expect("load saved");
    assert_eq!(
        loaded["savedUrls"],
        json!(["https://example.com", "http://localhost:3000"])
    );
    assert_eq!(loaded["activeUrlIndex"], json!(1));

    // Skip blank and internal history records.
    let skipped = handle_browser_request(json!({
        "action": "history.record",
        "storagePath": sp,
        "url": "about:blank",
        "title": "Blank",
    }))
    .await
    .expect("skip blank");
    assert_eq!(skipped["recorded"], json!(false));

    // Record history, deduplicate, and increment visitCount.
    let first = handle_browser_request(json!({
        "action": "history.record",
        "storagePath": sp,
        "url": "https://example.com/docs",
        "title": "Docs",
    }))
    .await
    .expect("record first");
    assert_eq!(first["recorded"], json!(true));
    assert_eq!(first["history"][0]["visitCount"], json!(1));

    handle_browser_request(json!({
        "action": "history.record",
        "storagePath": sp,
        "url": "https://rust-lang.org",
        "title": "Rust",
    }))
    .await
    .expect("record second");

    let revisit = handle_browser_request(json!({
        "action": "history.record",
        "storagePath": sp,
        "url": "https://example.com/docs",
        "title": "Docs Updated",
    }))
    .await
    .expect("record revisit");
    assert_eq!(revisit["history"].as_array().expect("history array").len(), 2);
    assert_eq!(
        revisit["history"][0]["url"],
        json!("https://example.com/docs")
    );
    assert_eq!(revisit["history"][0]["title"], json!("Docs Updated"));
    assert_eq!(revisit["history"][0]["visitCount"], json!(2));

    let searched = handle_browser_request(json!({
        "action": "history.search",
        "storagePath": sp,
        "query": "rust",
        "limit": 10,
    }))
    .await
    .expect("search history");
    assert_eq!(searched["history"].as_array().expect("search array").len(), 1);
    assert_eq!(searched["history"][0]["url"], json!("https://rust-lang.org"));

    let cleared = handle_browser_request(json!({
        "action": "history.clear",
        "storagePath": sp,
    }))
    .await
    .expect("clear history");
    assert_eq!(cleared["cleared"], json!(true));
    assert_eq!(cleared["history"], json!([]));

    // Bookmarks add, dedupe by URL, and remove by id / url.
    let bm1 = handle_browser_request(json!({
        "action": "bookmarks.add",
        "storagePath": sp,
        "url": "https://example.com/1",
        "title": "One",
    }))
    .await
    .expect("add bm1");
    assert_eq!(bm1["added"], json!(true));
    let bm1_id = bm1["bookmark"]["id"].as_str().expect("bm1 id").to_string();
    assert!(bm1_id.starts_with("bm_"));

    let dup = handle_browser_request(json!({
        "action": "bookmarks.add",
        "storagePath": sp,
        "url": "https://example.com/1",
        "title": "One Again",
    }))
    .await
    .expect("dedupe bm1");
    assert_eq!(dup["added"], json!(false));
    assert_eq!(dup["bookmark"]["id"], json!(bm1_id));

    handle_browser_request(json!({
        "action": "bookmarks.add",
        "storagePath": sp,
        "url": "https://example.com/2",
        "title": "",
    }))
    .await
    .expect("add bm2");

    let after_rm_id = handle_browser_request(json!({
        "action": "bookmarks.remove",
        "storagePath": sp,
        "id": bm1_id,
    }))
    .await
    .expect("remove by id");
    assert_eq!(after_rm_id["bookmarks"].as_array().expect("bookmarks array").len(), 1);
    assert_eq!(after_rm_id["bookmarks"][0]["title"], json!("example.com"));

    let after_rm_url = handle_browser_request(json!({
        "action": "bookmarks.remove",
        "storagePath": sp,
        "url": "https://example.com/2",
    }))
    .await
    .expect("remove by url");
    assert_eq!(after_rm_url["bookmarks"], json!([]));

    let _ = fs::remove_dir_all(dir);
}

#[tokio::test]
async fn mesh_server_dispatches_browser_request() {
    let dir = temp_test_dir("browser_ws_dispatch");
    let store = MeshStore::open(&dir.join("mesh.sqlite")).expect("open store");
    let state = MeshServerState::new(
        store.clone(),
        Arc::new(AdapterManager::new(store)),
        Arc::new(MeshAuthPolicy::with_admin_token("test-token")),
    );
    let storage_path = dir.join("browser-workspace.json");
    let principal = ClientPrincipal {
        principal_id: "test".to_string(),
        role: ClientRole::Admin,
    };

    let added = state
        .dispatch_operation(
            &principal,
            "browser.request",
            json!({
                "action": "bookmarks.add",
                "storagePath": storage_path.to_string_lossy().to_string(),
                "url": "https://hacos.dev",
                "title": "Hacos",
            }),
        )
        .await
        .expect("execute browser.request add");
    assert_eq!(added["added"], json!(true));

    let listed = state
        .dispatch_operation(
            &principal,
            "browser.request",
            json!({
                "action": "bookmarks.list",
                "storagePath": storage_path.to_string_lossy().to_string(),
            }),
        )
        .await
        .expect("execute browser.request list");
    assert_eq!(listed["bookmarks"].as_array().expect("listed array").len(), 1);

    let _ = fs::remove_dir_all(dir);
}

#[tokio::test]
async fn bridge_prepare_action_validates_normalizes_and_handles_store_ops() {
    let dir = temp_test_dir("browser_bridge_prep");
    let storage_path = dir.join("desktop").join("browser-workspace.json");
    let sp = storage_path.to_string_lossy().to_string();

    let unsupported = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": { "operation": "unknown_op" },
    }))
    .await
    .expect("unsupported op");
    assert_eq!(unsupported["ok"], json!(false));
    assert_eq!(unsupported["error"], json!("Unsupported browser operation: unknown_op"));

    let missing_tab = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": { "operation": "close_tab" },
    }))
    .await
    .expect("missing tabId");
    assert_eq!(missing_tab["ok"], json!(false));
    assert_eq!(missing_tab["error"], json!("close_tab requires tabId."));

    let nav_local = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": { "operation": "navigate", "url": "localhost:3000/chat" },
    }))
    .await
    .expect("nav local");
    assert_eq!(nav_local["ok"], json!(true));
    assert_eq!(nav_local["handled"], json!(false));
    assert_eq!(nav_local["normalized"]["url"], json!("http://localhost:3000/chat"));
    assert_eq!(nav_local["normalized"]["agentLabel"], json!("打开 localhost:3000/chat"));

    let nav_domain = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": { "operation": "navigate", "url": "example.com/a" },
    }))
    .await
    .expect("nav domain");
    assert_eq!(nav_domain["normalized"]["url"], json!("https://example.com/a"));

    let nav_file = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": { "operation": "navigate", "url": "/tmp/a b.txt" },
    }))
    .await
    .expect("nav file");
    assert_eq!(nav_file["normalized"]["url"], json!("file:///tmp/a%20b.txt"));

    let nav_query = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": { "operation": "navigate", "url": "rust tokio async" },
    }))
    .await
    .expect("nav query");
    assert_eq!(
        nav_query["normalized"]["url"],
        json!("https://www.google.com/search?q=rust%20tokio%20async")
    );

    let key_cmd_shift = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": { "operation": "press", "key": "Cmd+Shift+Enter" },
    }))
    .await
    .expect("key combo cmd shift");
    assert_eq!(
        key_cmd_shift["normalized"]["keyDispatch"],
        json!({ "modifiers": 12, "key": "Enter", "code": "Enter", "keyCode": 13, "text": "\r" })
    );

    let key_ctrl_a = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": { "operation": "press", "key": "Ctrl+a" },
    }))
    .await
    .expect("key combo ctrl a");
    assert_eq!(
        key_ctrl_a["normalized"]["keyDispatch"],
        json!({ "modifiers": 2, "key": "a", "code": "KeyA", "keyCode": 65 })
    );

    let key_esc = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": { "operation": "press", "key": "Escape" },
    }))
    .await
    .expect("key esc");
    assert_eq!(
        key_esc["normalized"]["keyDispatch"],
        json!({ "modifiers": 0, "key": "Escape", "code": "Escape", "keyCode": 27 })
    );

    let key_alt_down = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": { "operation": "press", "key": "Alt+ArrowDown" },
    }))
    .await
    .expect("key alt down");
    assert_eq!(
        key_alt_down["normalized"]["keyDispatch"],
        json!({ "modifiers": 1, "key": "ArrowDown", "code": "ArrowDown", "keyCode": 40 })
    );

    let bm_add = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": { "operation": "bookmarks", "action": "add", "url": "https://hacos.dev", "title": "Hacos" },
    }))
    .await
    .expect("bridge bookmarks add");
    assert_eq!(bm_add["ok"], json!(true));
    assert_eq!(bm_add["handled"], json!(true));
    assert_eq!(bm_add["stateChanged"], json!(true));
    assert_eq!(bm_add["response"]["bookmark"]["url"], json!("https://hacos.dev"));

    let bm_list = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": { "operation": "bookmarks", "action": "list" },
    }))
    .await
    .expect("bridge bookmarks list");
    assert_eq!(bm_list["handled"], json!(true));
    assert_eq!(bm_list["response"]["bookmarks"].as_array().map(Vec::len), Some(1));

    let bm_remove = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": { "operation": "bookmarks", "action": "remove", "url": "https://hacos.dev" },
    }))
    .await
    .expect("bridge bookmarks remove");
    assert_eq!(bm_remove["handled"], json!(true));
    assert_eq!(bm_remove["stateChanged"], json!(true));
    assert_eq!(bm_remove["response"]["bookmarks"], json!([]));

    handle_browser_request(json!({
        "action": "history.record",
        "storagePath": sp,
        "url": "https://hacos.dev/docs",
        "title": "Hacos Docs",
    }))
    .await
    .expect("record history");

    let hist = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": { "operation": "history", "query": "docs", "limit": 5 },
    }))
    .await
    .expect("bridge history");
    assert_eq!(hist["handled"], json!(true));
    assert_eq!(hist["response"]["history"].as_array().map(Vec::len), Some(1));

    let _ = fs::remove_dir_all(dir);
}

#[tokio::test]
async fn bridge_prepare_action_generates_dom_scripts_and_telemetry_params() {
    let dir = temp_test_dir("browser_bridge_scripts");
    let storage_path = dir.join("desktop").join("browser-workspace.json");
    let sp = storage_path.to_string_lossy().to_string();

    let open_tab = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": { "operation": "open_tab", "url": "hacos.dev/docs" },
    }))
    .await
    .expect("open_tab prep");
    assert_eq!(open_tab["normalized"]["url"], json!("https://hacos.dev/docs"));

    let content = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": {
            "operation": "get_page_content",
            "selector": "#main",
            "maxChars": 50,
            "includeHtml": true,
            "includeLinks": false,
        },
    }))
    .await
    .expect("get_page_content prep");
    let content_js = content["normalized"]["jsScript"].as_str().expect("content jsScript");
    assert!(content_js.contains("\"#main\""));
    assert!(content_js.contains(".slice(0, 1000)"));
    assert!(content_js.contains("false\n        ? Array.from"));
    assert!(content_js.contains("(true ? { html:"));

    let snap = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": {
            "operation": "snapshot",
            "selector": "article",
            "interactiveOnly": true,
            "maxElements": 5,
            "limit": 2,
        },
    }))
    .await
    .expect("snapshot prep");
    let snap_js = snap["normalized"]["jsScript"].as_str().expect("snapshot jsScript");
    assert!(snap_js.contains("\"article\""));
    assert!(snap_js.contains("items.length < 10"));
    assert!(snap_js.contains("!true && isLandmarkOrHeading"));

    let click_ref = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": { "operation": "click", "ref": "e3" },
    }))
    .await
    .expect("click ref prep");
    let click_js = click_ref["normalized"]["jsScript"].as_str().expect("click jsScript");
    assert!(click_js.contains("\"@e3\""));
    assert_eq!(click_ref["normalized"]["agentLabel"], json!("点击 e3"));
    assert_eq!(click_ref["normalized"]["button"], json!("left"));
    assert_eq!(click_ref["normalized"]["clickCount"], json!(1));

    let click_xy = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": { "operation": "click", "ref": "e3", "x": 120, "y": 240 },
    }))
    .await
    .expect("click xy prep");
    assert!(click_xy["normalized"].get("jsScript").is_none());
    assert_eq!(click_xy["normalized"]["x"], json!(120));
    assert_eq!(click_xy["normalized"]["y"], json!(240));

    let click_coord_only = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": { "operation": "click", "x": 10.6, "y": 20.4, "button": "right", "clickCount": 2 },
    }))
    .await
    .expect("click coord only");
    assert_eq!(click_coord_only["normalized"]["agentLabel"], json!("点击 坐标"));
    assert_eq!(click_coord_only["normalized"]["x"], json!(11));
    assert_eq!(click_coord_only["normalized"]["y"], json!(20));
    assert_eq!(click_coord_only["normalized"]["button"], json!("right"));
    assert_eq!(click_coord_only["normalized"]["clickCount"], json!(2));

    let fill = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": {
            "operation": "fill",
            "ref": "@e7",
            "value": "line \"quoted\"\nnext",
            "clear": false,
        },
    }))
    .await
    .expect("fill prep");
    let fill_js = fill["normalized"]["jsScript"].as_str().expect("fill jsScript");
    assert!(fill_js.contains("\"@e7\""));
    assert!(fill_js.contains("\"line \\\"quoted\\\"\\nnext\""));
    assert!(fill_js.contains("false ? text : (el.value + text)"));
    assert_eq!(fill["normalized"]["agentLabel"], json!("填写 @e7"));
    assert_eq!(fill["normalized"]["submit"], json!(false));
    assert!(fill["normalized"].get("submitKeyDispatch").is_none());

    let fill_submit = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": { "operation": "fill", "selector": "#q", "value": "rust", "submit": true },
    }))
    .await
    .expect("fill submit prep");
    assert_eq!(fill_submit["normalized"]["submit"], json!(true));
    assert_eq!(
        fill_submit["normalized"]["submitKeyDispatch"],
        json!({ "modifiers": 0, "key": "Enter", "code": "Enter", "keyCode": 13, "text": "\r" })
    );

    let type_submit = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": { "operation": "type", "text": "hello", "submit": true },
    }))
    .await
    .expect("type submit prep");
    assert_eq!(type_submit["normalized"]["submit"], json!(true));
    assert_eq!(
        type_submit["normalized"]["submitKeyDispatch"],
        json!({ "modifiers": 0, "key": "Enter", "code": "Enter", "keyCode": 13, "text": "\r" })
    );

    let press_ret = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": { "operation": "press", "key": "Enter" },
    }))
    .await
    .expect("press label");
    assert_eq!(press_ret["normalized"]["agentLabel"], json!("按键 Enter"));

    let select = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": { "operation": "select", "selector": "select#mode", "values": ["fast", "deep"] },
    }))
    .await
    .expect("select prep");
    let select_js = select["normalized"]["jsScript"].as_str().expect("select jsScript");
    assert!(select_js.contains("\"select#mode\""));
    assert!(select_js.contains("[\"fast\",\"deep\"]"));

    let scroll_default = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": { "operation": "scroll", "ref": "e9" },
    }))
    .await
    .expect("scroll default prep");
    let scroll_js = scroll_default["normalized"]["jsScript"].as_str().expect("scroll jsScript");
    assert!(scroll_js.contains("\"@e9\""));
    assert!(scroll_js.contains("if (true)"));
    assert!(scroll_js.contains("scrollBy(0, 600)"));

    let wait_probe = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": { "operation": "wait_for", "text": "Ready" },
    }))
    .await
    .expect("wait_for prep");
    let wait_js = wait_probe["normalized"]["jsScript"].as_str().expect("wait jsScript");
    assert!(wait_js.contains("\"Ready\""));
    assert_eq!(wait_probe["normalized"]["timeoutMs"], json!(10000));

    let wait_delay = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": { "operation": "wait_for", "delayMs": 99999 },
    }))
    .await
    .expect("wait_for delayMs");
    assert_eq!(wait_delay["normalized"]["delayMs"], json!(30000));
    assert_eq!(wait_delay["normalized"]["timeoutMs"], json!(10000));

    let wait_url = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": { "operation": "wait_for", "url": "/done", "timeoutMs": 50 },
    }))
    .await
    .expect("wait_for url");
    assert_eq!(wait_url["normalized"]["url"], json!("/done"));
    assert_eq!(wait_url["normalized"]["timeoutMs"], json!(200));

    let eval_req = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": { "operation": "evaluate", "script": "document.title" },
    }))
    .await
    .expect("evaluate prep");
    let eval_js = eval_req["normalized"]["jsScript"].as_str().expect("eval jsScript");
    assert!(eval_js.contains("\"document.title\""));
    assert_eq!(eval_req["normalized"]["agentLabel"], json!("执行页面脚本"));

    let open_nav = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": { "operation": "open_tab", "url": "https://example.com" },
    }))
    .await
    .expect("open_tab waitTimeoutMs");
    assert_eq!(open_nav["normalized"]["waitTimeoutMs"], json!(8000));

    let back_nav = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": { "operation": "back" },
    }))
    .await
    .expect("back waitTimeoutMs");
    assert_eq!(back_nav["normalized"]["waitTimeoutMs"], json!(5000));

    let reload_nav = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": { "operation": "reload", "timeoutMs": 3200 },
    }))
    .await
    .expect("reload waitTimeoutMs");
    assert_eq!(reload_nav["normalized"]["waitTimeoutMs"], json!(3200));

    let logs = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": { "operation": "console_logs", "level": "warning", "limit": 999 },
    }))
    .await
    .expect("console_logs prep");
    assert_eq!(logs["normalized"]["logMinRank"], json!(2));
    assert_eq!(logs["normalized"]["limit"], json!(200));

    let net = handle_browser_request(json!({
        "action": "bridge.prepareAction",
        "storagePath": sp,
        "request": { "operation": "network_requests", "urlContains": " /api/v1 ", "limit": 500 },
    }))
    .await
    .expect("network_requests prep");
    assert_eq!(net["normalized"]["urlFilter"], json!("/api/v1"));
    assert_eq!(net["normalized"]["limit"], json!(200));

    let _ = fs::remove_dir_all(dir);
}
