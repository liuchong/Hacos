use serde_json::{Value, json};
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use collab_client::{CollabService, CollabServiceOptions};
use control_mesh::adapters::AdapterManager;
use control_mesh::server::im_bridge::handle_im_bridge_request;
use control_mesh::server::{ClientPrincipal, ClientRole, MeshAuthPolicy, MeshServerState};
use control_mesh::store::MeshStore;

fn temp_test_dir(prefix: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("{prefix}_{}", uuid::Uuid::new_v4().simple()));
    fs::create_dir_all(&dir).expect("create temp test dir");
    dir
}

fn test_lark() -> Arc<channel_lark::LarkWsBridgeService> {
    Arc::new(channel_lark::LarkWsBridgeService::new())
}

fn test_inline_tasks() -> Arc<control_mesh::store::InlineTaskStoreService> {
    Arc::new(control_mesh::store::InlineTaskStoreService::new())
}

#[tokio::test]
async fn stickers_crud_and_limits_work() {
    let dir = temp_test_dir("im_bridge_stickers");
    let collab = CollabService::new(CollabServiceOptions::default());
    let lark = test_lark();
    let inline_tasks = test_inline_tasks();
    let data_dir = dir.to_string_lossy().to_string();
    let png_1x1 =
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=";

    let empty_err = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "stickers.add",
            "dataDir": data_dir,
            "base64": "data:image/png;base64,   ",
        }),
    )
    .await
    .expect_err("empty sticker must fail");
    assert!(empty_err.to_string().contains("表情图片内容为空"));

    let added = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "stickers.add",
            "dataDir": data_dir,
            "base64": format!("data:image/png;base64,{png_1x1}"),
            "name": "测试表情",
            "mimeType": "image/png",
            "larkFileKey": "file_v2_abc",
        }),
    )
    .await
    .expect("add sticker");
    let id = added["id"].as_str().expect("sticker id").to_string();
    assert_eq!(added["name"], "测试表情");
    assert_eq!(added["larkFileKey"], "file_v2_abc");
    assert!(
        added["dataUrl"]
            .as_str()
            .expect("dataUrl")
            .starts_with("data:image/png;base64,")
    );
    let local_path = PathBuf::from(added["localPath"].as_str().expect("localPath"));
    assert!(local_path.is_file());

    let listed = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({ "action": "stickers.list", "dataDir": data_dir }),
    )
    .await
    .expect("list stickers");
    assert_eq!(listed.as_array().expect("array").len(), 1);

    handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({ "action": "stickers.remove", "dataDir": data_dir, "id": id }),
    )
    .await
    .expect("remove sticker");
    assert!(!local_path.exists());

    let listed_after = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({ "action": "stickers.list", "dataDir": data_dir }),
    )
    .await
    .expect("list after remove");
    assert_eq!(listed_after.as_array().expect("array").len(), 0);

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn media_staging_download_prep_and_url_formatting_work() {
    let dir = temp_test_dir("im_bridge_media");
    let collab = CollabService::new(CollabServiceOptions::default());
    let lark = test_lark();
    let inline_tasks = test_inline_tasks();
    let data_dir = dir.to_string_lossy().to_string();
    let png_1x1 =
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=";

    let staged = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "media.stageClipboard",
            "dataDir": data_dir,
            "base64": format!("data:image/png;base64,{png_1x1}"),
            "fileName": "../../../crates/dir/my clip?.png",
            "mimeType": "image/png",
        }),
    )
    .await
    .expect("stage clipboard");
    assert_eq!(staged["name"], "my_clip_.png");
    assert_eq!(staged["mimeType"], "image/png");
    assert!(staged["size"].as_u64().expect("size") > 0);
    assert!(PathBuf::from(staged["localPath"].as_str().expect("localPath")).is_file());

    let dl_root = dir.join("downloads");
    let prep = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "media.prepareDownload",
            "downloadsRoot": dl_root.to_string_lossy(),
            "channel": "lark",
            "conversationId": "oc:123",
            "messageId": "om/456",
            "fileKey": "file_v2_0123456789abcdef0123456789abcdef_tail",
            "fileName": "report 1.pdf",
        }),
    )
    .await
    .expect("prepare download");
    let target_path = prep["targetPath"].as_str().expect("targetPath");
    assert!(target_path.contains("oc_123/om_456_"));
    assert!(target_path.ends_with("_report_1.pdf"));

    let url_ok = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "media.formatUrl",
            "downloadsRoot": dl_root.to_string_lossy(),
            "localPath": dl_root.join("lark").join("oc 1").join("a#b.png").to_string_lossy(),
        }),
    )
    .await
    .expect("format url");
    assert_eq!(url_ok["mediaUrl"], "hacos://im-media/lark/oc%201/a%23b.png");

    let url_escape = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "media.formatUrl",
            "downloadsRoot": dl_root.to_string_lossy(),
            "localPath": dir.join("outside.png").to_string_lossy(),
        }),
    )
    .await
    .expect("format url escape");
    assert!(url_escape["mediaUrl"].is_null());

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn context_envelope_and_collab_mdp_encoding_work() {
    let dir = temp_test_dir("im_bridge_mdp");
    let collab = CollabService::new(CollabServiceOptions::default());
    let lark = test_lark();
    let inline_tasks = test_inline_tasks();

    let env = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "task.formatContextEnvelope",
            "channel": "lark",
            "conversationTitle": "发布群",
            "conversationId": "oc_1",
            "instruction": "  总结变更  ",
            "messages": [
                { "createdAt": 2000, "senderName": "我", "mine": true, "text": "收到" },
                { "createdAt": 1000, "senderName": "User A", "mine": false, "text": "看这个", "attachments": [{ "name": "log.txt" }] }
            ],
            "stagedFiles": [
                { "kind": "file", "name": "log.txt", "path": "/tmp/log.txt" }
            ]
        }),
    )
    .await
    .expect("format context envelope");
    let text = env["text"].as_str().expect("text");
    assert!(text.starts_with("总结变更\n\n[IM 聊天背景"));
    assert!(text.contains("渠道: 飞书 Lark | 会话: 发布群 (oc_1)"));
    assert!(text.contains("- [1970-01-01T00:00:01.000Z] User A (对方): 看这个 (附件: log.txt)"));
    assert!(text.contains("已下载到本地隔离工作区的文件:\n- [file] log.txt: /tmp/log.txt"));

    let mdp = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.encodeCollabIm",
            "headline": concat!("来自 /Us", "ers/tester/work 的交接"),
            "summary": "请继续检查",
            "envelope": {
                "mdp": "1.1",
                "kind": "handoff",
                "ref": "hoff_123",
                "actor": "act_codex",
                "state": "open",
                "title": "交接卡片"
            }
        }),
    )
    .await
    .expect("encode collab im");
    let mdp_text = mdp["text"].as_str().expect("mdp text");
    assert!(mdp_text.contains("<local-home>"));
    assert!(mdp_text.contains("# Collab\n\n- mdp: \"1.1\"\n- kind: handoff\n- ref: hoff_123"));

    let secret_err = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.encodeCollabIm",
            "headline": "token ghp_1234567890abcdefghijklmn",
            "envelope": {
                "mdp": "1.1",
                "kind": "broadcast",
                "ref": "bc_1",
                "actor": "act_1",
                "state": "open"
            }
        }),
    )
    .await
    .expect_err("secret must be rejected");
    assert!(secret_err.to_string().contains("Refusing to encode message containing"));
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn format_messages_filters_and_validate_action_work() {
    let dir = temp_test_dir("im_bridge_fmt");
    let collab = CollabService::new(CollabServiceOptions::default());
    let lark = test_lark();
    let inline_tasks = test_inline_tasks();

    let too_deep = json!({
        "messageId": "m1_1_1_1",
        "senderId": "u4",
        "senderName": "Dave",
        "createdAt": 103,
        "kind": "text",
        "text": "too deep",
        "mine": false
    });
    let grandchild = json!({
        "messageId": "m1_1_1",
        "senderId": "u3",
        "senderName": "Carol",
        "createdAt": 102,
        "kind": "text",
        "text": "grandchild",
        "mine": false,
        "mergeForwardChildren": [too_deep]
    });
    let child = json!({
        "messageId": "m1_1",
        "senderId": "u2",
        "senderName": "Bob",
        "createdAt": 101,
        "kind": "text",
        "text": "child",
        "mine": true,
        "mergeForwardChildren": [grandchild]
    });

    let formatted = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.formatMessages",
            "messages": [
                {
                    "messageId": "m1",
                    "senderId": "u1",
                    "senderName": "Alice",
                    "createdAt": 100,
                    "kind": "text",
                    "text": "hello",
                    "mine": false,
                    "parentId": "m0",
                    "attachments": [{ "kind": "file", "name": "a.txt", "fileKey": "fk_1", "extra": 99 }],
                    "mergeForwardChildren": [child]
                }
            ]
        }),
    )
    .await
    .expect("format messages");
    let m0 = &formatted["messages"][0];
    assert_eq!(m0["replyToMessageId"], "m0");
    assert!(m0["attachments"][0].get("extra").is_none());
    let gc = &m0["mergeForwardChildren"][0]["mergeForwardChildren"][0];
    assert_eq!(gc["messageId"], "m1_1_1");
    assert!(gc.get("mergeForwardChildren").is_none());

    let secret_block = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.validateAction",
            "request": {
                "operation": "send_reply",
                "channel": "lark",
                "conversationId": "oc_1",
                "text": "Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9"
            }
        }),
    )
    .await
    .expect("validate secret");
    assert_eq!(
        secret_block["error"],
        "Refusing to send a reply containing secret-like credentials."
    );

    let react_ok = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.validateAction",
            "request": {
                "operation": "react",
                "channel": "lark",
                "conversationId": "oc_1",
                "emoji": "thumbsup"
            },
            "binding": {
                "channel": "lark",
                "conversationId": "oc_1",
                "anchorMessageId": "om_anchor_1"
            }
        }),
    )
    .await
    .expect("validate react");
    assert_eq!(react_ok["ok"], true);
    assert_eq!(react_ok["parsed"]["messageId"], "om_anchor_1");
    assert_eq!(react_ok["parsed"]["emoji"], "THUMBSUP");

    let filtered = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.filterSearchMessages",
            "query": "ops",
            "limit": "1",
            "buckets": [
                {
                    "conversationTitle": "群A",
                    "messages": [
                        { "channel": "lark", "conversationId": "oc_1", "messageId": "1", "senderName": "A", "createdAt": 100, "text": "ops old", "mine": false },
                        { "channel": "lark", "conversationId": "oc_1", "messageId": "2", "senderName": "Ops Bot", "createdAt": 200, "text": "hi", "mine": true }
                    ]
                }
            ]
        }),
    )
    .await
    .expect("filter search");
    assert_eq!(filtered["count"], 1);
    assert_eq!(filtered["results"][0]["messageId"], "2");
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn dispatch_operation_routes_im_bridge_request() {
    let store = MeshStore::open_in_memory().expect("store");
    let adapters = Arc::new(AdapterManager::new(store.clone()));
    let state = MeshServerState::new(
        store,
        adapters,
        Arc::new(MeshAuthPolicy::with_admin_token("test-token")),
    );
    let principal = ClientPrincipal {
        principal_id: "test".to_string(),
        role: ClientRole::Admin,
    };

    let res: Value = state
        .dispatch_operation(
            &principal,
            "im_bridge.request",
            json!({
                "action": "bridge.collab",
                "operation": "collab_status",
                "request": {},
            }),
        )
        .await
        .expect("dispatch im_bridge.request");
    assert!(res.get("configured").and_then(Value::as_bool).is_some());
}

#[tokio::test]
async fn task_inline_helpers_resolve_dirs_and_stage_files() {
    let dir = temp_test_dir("im_bridge_tasks");
    let collab = CollabService::new(CollabServiceOptions::default());
    let lark = test_lark();
    let inline_tasks = test_inline_tasks();
    let data_dir = dir.to_string_lossy().to_string();

    let resolved_missing = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "task.resolveProjectDir",
            "dataDir": data_dir,
            "candidates": ["/nonexistent/path/xyz"],
        }),
    )
    .await
    .expect("resolve fallback dir");
    assert_eq!(resolved_missing["firstValid"], false);
    assert!(resolved_missing["nextSessionId"].as_str().expect("sid").starts_with("ses_im"));
    let ws_dir = PathBuf::from(resolved_missing["directory"].as_str().expect("dir"));
    assert!(ws_dir.is_dir());

    let src_file = dir.join("note 1.txt");
    fs::write(&src_file, "hello").expect("write src file");
    let staged = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "task.stageLocalFiles",
            "dataDir": data_dir,
            "overlayId": "imt_test_1",
            "attachmentPaths": [src_file.to_string_lossy(), "/nonexistent/missing.bin"],
        }),
    )
    .await
    .expect("stage local files");
    let files = staged["files"].as_array().expect("files array");
    assert_eq!(files.len(), 1);
    assert_eq!(files[0]["name"], "note_1.txt");
    assert!(PathBuf::from(files[0]["path"].as_str().expect("path")).is_file());

    let prep_launch = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "task.prepareLaunch",
            "dataDir": data_dir,
            "instruction": "第一行标题\n第二行明细",
            "projectDirectory": dir.to_string_lossy(),
        }),
    )
    .await
    .expect("prepare launch");
    assert!(prep_launch["overlayId"].as_str().expect("oid").starts_with("imt_"));
    assert!(prep_launch["sessionId"].as_str().expect("sid").starts_with("ses_im"));
    assert!(prep_launch["messageId"].as_str().expect("mid").starts_with("msg_"));
    assert_eq!(prep_launch["title"], "第一行标题");

    let prep_cont = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "task.prepareContinue",
            "dataDir": data_dir,
            "existingProjectDirectory": "/missing/old",
            "prompt": "继续查一下",
        }),
    )
    .await
    .expect("prepare continue");
    assert_eq!(prep_cont["needsRebind"], true);
    assert_eq!(prep_cont["summaryText"], "继续追问: 继续查一下");

    let filtered_msgs = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.filterAndFormatMessages",
            "query": "Alert",
            "limit": 1,
            "messages": [
                { "messageId": "m1", "senderId": "u1", "senderName": "Alice", "createdAt": 100, "kind": "text", "text": "alert one", "mine": false },
                { "messageId": "m2", "senderId": "u2", "senderName": "Bob", "createdAt": 200, "kind": "text", "text": "noise", "mine": false },
                { "messageId": "m3", "senderId": "u3", "senderName": "Alert Bot", "createdAt": 300, "kind": "text", "text": "hi", "mine": false }
            ]
        }),
    )
    .await
    .expect("filter and format messages");
    assert_eq!(filtered_msgs["count"], 1);
    assert_eq!(filtered_msgs["messages"][0]["messageId"], "m3");

    let prep_draft = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.prepareReply",
            "channel": "lark",
            "conversationId": "oc_1",
            "isDraft": true,
            "sessionId": "ses_1",
            "parsed": { "text": "建议回复", "replyToMessageId": "om_1" }
        }),
    )
    .await
    .expect("prepare draft");
    assert_eq!(prep_draft["draftEvent"]["type"], "draft.suggested");
    assert_eq!(prep_draft["draftEvent"]["sessionId"], "ses_1");
    assert_eq!(prep_draft["response"]["drafted"], true);

    let prep_send = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.prepareReply",
            "channel": "lark",
            "conversationId": "oc_1",
            "isDraft": false,
            "parsed": {
                "kind": "markdown",
                "text": "hello",
                "threadId": "om_root",
                "alsoSendToChat": true
            }
        }),
    )
    .await
    .expect("prepare send");
    assert_eq!(prep_send["sendInput"]["replyInThread"], true);
    assert_eq!(prep_send["sendInput"]["alsoSendToChat"], true);
    assert_eq!(prep_send["sendInput"]["kind"], "markdown");

    let synced_prefs = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "conversations.syncAndApplyPrefs",
            "cacheOnly": false,
            "conversations": [
                { "channel": "lark", "conversationId": "oc_1", "muted": true },
                { "channel": "lark", "conversationId": "oc_2" }
            ],
            "mutePrefs": {
                "lark:oc_1": { "muted": false, "syncedToRemote": true },
                "lark:oc_2": { "muted": true, "syncedToRemote": false }
            },
            "pinPrefs": {
                "lark:oc_2": { "pinned": true, "syncedToRemote": true }
            }
        }),
    )
    .await
    .expect("sync and apply prefs");
    assert_eq!(synced_prefs["muteUpdates"].as_array().map(Vec::len), Some(1));
    assert_eq!(synced_prefs["muteUpdates"][0]["muted"], true);
    assert_eq!(synced_prefs["conversations"][0]["muted"], true);
    assert_eq!(synced_prefs["conversations"][1]["muted"], true);
    assert_eq!(synced_prefs["conversations"][1]["pinned"], true);

    let inspected = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "task.inspectOverlays",
            "dataDir": dir.to_string_lossy(),
            "items": [
                { "overlayId": "ov_ok", "projectDirectory": dir.to_string_lossy() },
                { "overlayId": "ov_bad", "projectDirectory": dir.join("missing-subdir").to_string_lossy() }
            ]
        }),
    )
    .await
    .expect("inspect overlays");
    assert_eq!(inspected["entries"][0]["overlayId"], "ov_ok");
    assert_eq!(inspected["entries"][0]["valid"], true);
    assert_eq!(inspected["entries"][1]["overlayId"], "ov_bad");
    assert_eq!(inspected["entries"][1]["valid"], false);
    assert!(
        inspected["entries"][1]["nextSessionId"]
            .as_str()
            .is_some_and(|s| s.starts_with("ses_im"))
    );

    let merged = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.mergeSearchConversations",
            "maxCount": 2,
            "primary": [
                { "channel": "lark", "conversationId": "oc_1" },
                { "channel": "lark", "conversationId": "oc_2" },
                { "channel": "lark", "conversationId": "oc_3" }
            ]
        }),
    )
    .await
    .expect("merge search conversations");
    assert_eq!(merged["conversations"].as_array().map(Vec::len), Some(2));

    let planned = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "task.planAttachmentDownloads",
            "dataDir": data_dir,
            "overlayId": "imt_test_1",
            "sourceMessages": [
                {
                    "messageId": "om_1",
                    "attachments": [
                        { "name": "../dir/shot?.png", "kind": "image", "fileKey": "img_1" },
                        { "name": "", "kind": "audio", "url": "https://example.com/a.mp3" },
                        { "name": "empty.txt", "kind": "file" }
                    ]
                }
            ]
        }),
    )
    .await
    .expect("plan attachment downloads");
    assert!(planned["downloads"].as_array().is_some());
    let dls = planned["downloads"].as_array().expect("downloads");
    assert_eq!(dls.len(), 2);
    assert_eq!(dls[0]["kind"], "image");
    assert_eq!(dls[0]["rawKind"], "image");
    assert!(dls[0]["dest"].as_str().expect("dest").ends_with("om_1_shot_.png"));
    assert_eq!(dls[1]["kind"], "file");
    assert_eq!(dls[1]["rawKind"], "audio");
    assert!(dls[1]["dest"].as_str().expect("dest").ends_with("om_1_attachment.bin"));

    let _ = fs::remove_dir_all(&dir);
}
#[tokio::test]
async fn lark_channel_op_routes_cache_bind_read_and_mark_read() {
    let dir = temp_test_dir("im_bridge_lark_op");
    let collab = CollabService::new(CollabServiceOptions::default());
    let lark = test_lark();
    let inline_tasks = test_inline_tasks();
    let db_path = dir.join("lark-cache.sqlite").to_string_lossy().to_string();
    let file_path = dir.join("lark-creds.json").to_string_lossy().to_string();

    lark.handle_request(json!({
        "action": "cache.init",
        "dbPath": db_path,
    }))
    .await
    .expect("cache init");

    let bound = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.larkChannelOp",
            "operation": "bind_project",
            "conversationId": "oc_chat_1",
            "dbPath": db_path,
            "parsed": { "projectDirectory": dir.to_string_lossy() }
        }),
    )
    .await
    .expect("larkChannelOp bind_project");
    assert_eq!(bound["response"]["bound"], true);
    assert_eq!(bound["response"]["channel"], "lark");
    assert_eq!(bound["response"]["conversationId"], "oc_chat_1");

    let read_res = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.larkChannelOp",
            "operation": "read_context",
            "conversationId": "oc_chat_1",
            "dbPath": db_path,
            "selfOpenId": "ou_self",
            "selfAvatarUrl": "",
            "parsed": { "cacheOnly": true, "limit": 10 }
        }),
    )
    .await
    .expect("larkChannelOp read_context");
    assert_eq!(read_res["response"]["channel"], "lark");
    assert_eq!(read_res["response"]["count"], 0);
    assert_eq!(read_res["response"]["messages"], json!([]));

    let mark_res = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.larkChannelOp",
            "operation": "mark_read",
            "conversationId": "oc_chat_1",
            "dbPath": db_path,
            "filePath": file_path,
            "parsed": {}
        }),
    )
    .await
    .expect("larkChannelOp mark_read");
    assert_eq!(mark_res["response"]["markedRead"], true);
    assert_eq!(mark_res["response"]["syncedToRemote"], false);

    let unknown_err = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.larkChannelOp",
            "operation": "unsupported_op",
            "conversationId": "oc_chat_1",
            "parsed": {}
        }),
    )
    .await
    .expect_err("unknown larkChannelOp must error");
    assert!(unknown_err.to_string().contains("unsupported bridge lark channel operation"));

    let _ = fs::remove_dir_all(&dir);
}
#[tokio::test]
async fn inline_prefs_sync_set_preference_list_inline_tasks_and_lark_work_request() {
    let dir = temp_test_dir("im_bridge_inline_prefs");
    let collab = CollabService::new(CollabServiceOptions::default());
    let lark = test_lark();
    let inline_tasks = test_inline_tasks();
    let db_path = dir.join("lark-cache.sqlite").to_string_lossy().to_string();
    let inline_db_path = dir.join("inline-tasks.sqlite").to_string_lossy().to_string();

    lark.handle_request(json!({ "action": "cache.init", "dbPath": db_path }))
        .await
        .expect("cache init");

    let pref_res = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.setPreference",
            "kind": "muted",
            "channel": "lark",
            "conversationId": "oc_pref_1",
            "value": true,
            "dbPath": db_path,
            "inlineTasksDbPath": inline_db_path,
        }),
    )
    .await
    .expect("bridge.setPreference lark muted");
    assert_eq!(pref_res["result"]["muted"], true);

    let synced = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "conversations.syncAndApplyPrefs",
            "inlineTasksDbPath": inline_db_path,
            "cacheOnly": false,
            "conversations": [{ "channel": "lark", "conversationId": "oc_pref_1" }],
        }),
    )
    .await
    .expect("syncAndApplyPrefs with inlineTasksDbPath");
    assert_eq!(synced["conversations"][0]["muted"], true);

    let tasks_res = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.listInlineTasks",
            "inlineTasksDbPath": inline_db_path,
            "channel": "lark",
            "conversationId": "oc_pref_1",
        }),
    )
    .await
    .expect("bridge.listInlineTasks");
    assert_eq!(tasks_res["count"], 0);
    assert_eq!(tasks_res["tasks"], json!([]));

    let bind_wr = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.larkRequest",
            "dbPath": db_path,
            "request": {
                "action": "conversation.bindProject",
                "channel": "lark",
                "conversationId": "oc_wr_1",
                "projectDirectory": dir.to_string_lossy(),
            }
        }),
    )
    .await
    .expect("larkRequest bindProject");
    assert_eq!(bind_wr["result"]["ok"], true);

    let members_empty = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.larkRequest",
            "request": {
                "action": "conversation.members",
                "channel": "lark",
                "conversationId": "",
            }
        }),
    )
    .await
    .expect("larkRequest empty members");
    assert_eq!(members_empty["result"], json!([]));

    inline_tasks
        .handle_request(json!({
            "action": "create",
            "dbPath": inline_db_path,
            "input": {
                "overlayId": "imt_bridge_inspect",
                "channel": "lark",
                "conversationId": "oc_inspect",
                "anchorMessageId": "om_inspect",
                "sessionId": "ses_inspect",
                "projectDirectory": "/tmp/missing-inspect-dir",
                "title": "Inspect Task",
                "status": "running",
                "sourceMessageIds": ["om_inspect"],
                "createdAt": 1000,
                "updatedAt": 1000,
            }
        }))
        .expect("create inline task");

    let listed_op = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.inlineTaskOp",
            "op": "listAndInspect",
            "inlineTasksDbPath": inline_db_path,
            "dataDir": dir.to_string_lossy(),
            "channel": "lark",
            "conversationId": "oc_inspect",
        }),
    )
    .await
    .expect("inlineTaskOp listAndInspect");
    assert_eq!(listed_op["items"].as_array().expect("items").len(), 1);
    assert_eq!(listed_op["entries"][0]["overlayId"], "imt_bridge_inspect");

    let resolved_op = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.inlineTaskOp",
            "op": "resolveBySession",
            "inlineTasksDbPath": inline_db_path,
            "sessionId": "ses_inspect",
        }),
    )
    .await
    .expect("inlineTaskOp resolveBySession");
    assert_eq!(resolved_op["overlay"]["overlayId"], "imt_bridge_inspect");

    let updated_op = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.inlineTaskOp",
            "op": "updateStatus",
            "inlineTasksDbPath": inline_db_path,
            "overlayId": "imt_bridge_inspect",
            "patch": { "status": "completed", "summary": "done" },
        }),
    )
    .await
    .expect("inlineTaskOp updateStatus");
    assert_eq!(updated_op["overlay"]["status"], "completed");
    assert_eq!(updated_op["event"]["type"], "inline_task.updated");

    let removed_op = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.inlineTaskOp",
            "op": "remove",
            "inlineTasksDbPath": inline_db_path,
            "overlayId": "imt_bridge_inspect",
        }),
    )
    .await
    .expect("inlineTaskOp remove");
    assert_eq!(removed_op["ok"], true);
    assert_eq!(removed_op["event"]["type"], "inline_task.removed");

    let topics_res = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.listTopics",
            "requestedChannel": "lark",
            "dbPath": db_path,
            "query": "",
            "limit": 10,
        }),
    )
    .await
    .expect("bridge.listTopics");
    assert_eq!(topics_res["count"], 0);
    assert_eq!(topics_res["topics"], json!([]));

    let search_res = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.searchMessages",
            "query": "hello",
            "limit": 10,
            "cacheOnly": true,
            "requestedChannel": "lark",
            "dbPath": db_path,
            "inlineTasksDbPath": inline_db_path,
        }),
    )
    .await
    .expect("bridge.searchMessages");
    assert_eq!(search_res["count"], 0);
    assert_eq!(search_res["results"], json!([]));

    let convs_res = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.listConversations",
            "channel": "lark",
            "cacheOnly": true,
            "dbPath": db_path,
            "inlineTasksDbPath": inline_db_path,
            "filter": true,
            "query": "",
            "limit": 20,
        }),
    )
    .await
    .expect("bridge.listConversations");
    assert!(convs_res["conversations"].is_array());
    assert_eq!(convs_res["filtered"]["count"], 0);

    let local_note = dir.join("note.txt");
    fs::write(&local_note, "sample attachment").expect("write note.txt");
    let prep_prompt = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.prepareInlineTaskPrompt",
            "channel": "lark",
            "conversationId": "oc_prompt",
            "dbPath": db_path,
            "dataDir": dir.to_string_lossy(),
            "overlayId": "imt_prompt_prep",
            "sourceMessageIds": [],
            "attachmentPaths": [local_note.to_string_lossy()],
            "instruction": "inspect note",
            "promptImmediately": true,
        }),
    )
    .await
    .expect("bridge.prepareInlineTaskPrompt");
    assert_eq!(prep_prompt["shouldPrompt"], true);
    assert!(
        prep_prompt["text"]
            .as_str()
            .expect("text")
            .contains("inspect note")
    );
    assert_eq!(prep_prompt["stagedFiles"].as_array().expect("staged").len(), 1);

    let skip_prompt = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.prepareInlineTaskPrompt",
            "channel": "lark",
            "conversationId": "oc_prompt",
            "dbPath": db_path,
            "dataDir": dir.to_string_lossy(),
            "overlayId": "imt_prompt_skip",
            "sourceMessageIds": [],
            "instruction": "ignored",
            "promptImmediately": false,
        }),
    )
    .await
    .expect("bridge.prepareInlineTaskPrompt skip");
    assert_eq!(skip_prompt["shouldPrompt"], false);

    let dl_err = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.downloadAndStageMedia",
            "downloadsRoot": dir.join("downloads").to_string_lossy(),
            "channel": "lark",
            "conversationId": "oc_prompt",
            "messageId": "om_prompt",
            "fileKey": "file_v2_missing",
            "kind": "file",
        }),
    )
    .await
    .expect_err("download without creds errors");
    assert!(!dl_err.to_string().is_empty());

    let creds_path = dir.join("lark-credentials.json");
    let accts = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.accountsStatus",
            "filePath": creds_path.to_string_lossy(),
        }),
    )
    .await
    .expect("bridge.accountsStatus");
    assert_eq!(accts["lark"]["connected"], false);
    assert!(accts["larkAuthStatus"]["status"].is_object());

    let exec_invalid = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.executeAction",
            "request": { "operation": "unknown_op" },
        }),
    )
    .await
    .expect("executeAction invalid op");
    assert!(
        exec_invalid["response"]["error"]
            .as_str()
            .expect("error")
            .contains("Unsupported hacos_im operation")
    );

    let exec_missing_conv = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.executeAction",
            "inlineTasksDbPath": inline_db_path,
            "request": { "operation": "list_inline_tasks" },
        }),
    )
    .await
    .expect("executeAction validation error");
    assert!(
        exec_missing_conv["response"]["error"]
            .as_str()
            .expect("error")
            .contains("No IM conversation is bound")
    );

    inline_tasks
        .handle_request(json!({
            "action": "create",
            "dbPath": inline_db_path,
            "input": {
                "overlayId": "imt_exec_action",
                "channel": "lark",
                "conversationId": "oc_exec_action",
                "anchorMessageId": "om_exec_action",
                "sessionId": "ses_exec_action",
                "projectDirectory": dir.to_string_lossy(),
                "title": "Exec Action Task",
                "status": "running",
                "sourceMessageIds": ["om_exec_action"],
                "createdAt": 2000,
                "updatedAt": 2000,
            }
        }))
        .expect("create exec inline task");

    let exec_tasks = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.executeAction",
            "inlineTasksDbPath": inline_db_path,
            "request": { "operation": "list_inline_tasks", "sessionId": "ses_exec_action" },
        }),
    )
    .await
    .expect("executeAction list_inline_tasks via session binding");
    assert_eq!(exec_tasks["response"]["conversationId"], "oc_exec_action");
    assert_eq!(exec_tasks["response"]["count"], 1);

    let exec_draft = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.executeAction",
            "inlineTasksDbPath": inline_db_path,
            "request": { "operation": "draft_reply", "sessionId": "ses_exec_action", "text": "草稿已备" },
        }),
    )
    .await
    .expect("executeAction draft_reply via session binding");
    assert_eq!(exec_draft["response"]["drafted"], true);
    assert_eq!(exec_draft["draftEvent"]["type"], "draft.suggested");
    assert_eq!(exec_draft["draftEvent"]["replyToMessageId"], "om_exec_action");

    let exec_muted = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.executeAction",
            "inlineTasksDbPath": inline_db_path,
            "dbPath": db_path,
            "filePath": creds_path.to_string_lossy(),
            "request": {
                "operation": "set_muted",
                "channel": "lark",
                "conversationId": "oc_exec_action",
                "muted": true,
            },
        }),
    )
    .await
    .expect("executeAction set_muted");
    assert_eq!(exec_muted["response"]["muted"], true);
    assert_eq!(exec_muted["prefCacheUpdate"]["kind"], "muted");
    assert_eq!(exec_muted["prefCacheUpdate"]["key"], "lark:oc_exec_action");

    let exec_convs = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.executeAction",
            "inlineTasksDbPath": inline_db_path,
            "dbPath": db_path,
            "request": {
                "operation": "list_conversations",
                "channel": "lark",
                "cacheOnly": true,
            },
        }),
    )
    .await
    .expect("executeAction list_conversations");
    assert_eq!(exec_convs["response"]["count"], 0);

    let exec_collab = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.executeAction",
            "request": { "operation": "collab_status" },
        }),
    )
    .await
    .expect("executeAction collab_status");
    assert!(
        exec_collab["response"]
            .get("configured")
            .and_then(Value::as_bool)
            .is_some()
    );

    let wr_status = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.executeRequest",
            "filePath": creds_path.to_string_lossy(),
            "request": { "action": "status" },
        }),
    )
    .await
    .expect("executeRequest status");
    assert_eq!(wr_status["result"]["lark"]["connected"], false);

    let wr_mark_lark = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.executeRequest",
            "request": { "action": "conversation.markRead", "channel": "lark", "conversationId": "oc_mark_read" },
        }),
    )
    .await
    .expect("executeRequest markRead lark");
    assert_eq!(wr_mark_lark["result"]["ok"], true);

    let wr_stickers = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.executeRequest",
            "dataDir": dir.to_string_lossy(),
            "request": { "action": "stickers.list" },
        }),
    )
    .await
    .expect("executeRequest stickers.list");
    assert_eq!(wr_stickers["result"], json!([]));

    let wr_resolve_missing = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.executeRequest",
            "inlineTasksDbPath": inline_db_path,
            "request": { "action": "inlineTask.resolveBySession", "sessionId": "ses_missing_lookup" },
        }),
    )
    .await
    .expect("executeRequest resolveBySession missing");
    assert!(wr_resolve_missing["result"].is_null());
    assert_eq!(wr_resolve_missing["nullAsUndefined"], true);

    let wr_update_task = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.executeRequest",
            "inlineTasksDbPath": inline_db_path,
            "request": {
                "action": "inlineTask.updateStatus",
                "overlayId": "imt_exec_action",
                "status": "completed",
                "summary": "task done",
            },
        }),
    )
    .await
    .expect("executeRequest inlineTask.updateStatus");
    assert_eq!(wr_update_task["result"]["status"], "completed");
    assert_eq!(wr_update_task["emitEvent"]["type"], "inline_task.updated");

    let wr_remove_task = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.executeRequest",
            "inlineTasksDbPath": inline_db_path,
            "request": { "action": "inlineTask.remove", "overlayId": "imt_exec_action" },
        }),
    )
    .await
    .expect("executeRequest inlineTask.remove");
    assert_eq!(wr_remove_task["result"]["ok"], true);
    assert_eq!(wr_remove_task["emitEvent"]["type"], "inline_task.removed");

    let wr_muted = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.executeRequest",
            "dbPath": db_path,
            "inlineTasksDbPath": inline_db_path,
            "request": {
                "action": "conversation.setMuted",
                "channel": "lark",
                "conversationId": "oc_mark_read",
                "muted": true,
            },
        }),
    )
    .await
    .expect("executeRequest conversation.setMuted");
    assert_eq!(wr_muted["result"]["muted"], true);
    assert_eq!(wr_muted["prefCacheUpdate"]["key"], "lark:oc_mark_read");

    let wr_convs = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.executeRequest",
            "dbPath": db_path,
            "inlineTasksDbPath": inline_db_path,
            "request": { "action": "conversations.list", "channel": "lark", "cacheOnly": true },
        }),
    )
    .await
    .expect("executeRequest conversations.list");
    assert!(wr_convs["result"].is_array());

    let cli_cfg_path = dir.join("lark-cli-config.json");
    fs::write(
        &cli_cfg_path,
        r#"{"apps":[{"appId":"cli_app_cfg_demo","appSecret":"cli_sec_cfg_demo","brand":"feishu"}]}"#,
    )
    .expect("write lark-cli config");

    let wr_lark_cfg = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.executeRequest",
            "filePath": creds_path.to_string_lossy(),
            "cliConfigPath": cli_cfg_path.to_string_lossy(),
            "request": { "action": "lark.config.get" },
        }),
    )
    .await
    .expect("executeRequest lark.config.get");
    assert_eq!(wr_lark_cfg["result"]["configured"], false);
    assert_eq!(wr_lark_cfg["result"]["cliAvailable"], true);
    assert_eq!(wr_lark_cfg["result"]["cliAppId"], "cli_app_cfg_demo");
    assert!(wr_lark_cfg["syncResult"]["creds"].is_object());

    let wr_lark_import = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.executeRequest",
            "filePath": creds_path.to_string_lossy(),
            "cliConfigPath": cli_cfg_path.to_string_lossy(),
            "request": { "action": "lark.config.importCli" },
        }),
    )
    .await
    .expect("executeRequest lark.config.importCli");
    assert_eq!(wr_lark_import["result"]["configured"], true);
    assert_eq!(wr_lark_import["result"]["appId"], "cli_app_cfg_demo");
    assert_eq!(wr_lark_import["result"]["region"], "feishu");

    let wr_lark_signout = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.executeRequest",
            "filePath": creds_path.to_string_lossy(),
            "dbPath": db_path,
            "request": { "action": "lark.auth.signOut" },
        }),
    )
    .await
    .expect("executeRequest lark.auth.signOut");
    assert_eq!(wr_lark_signout["result"]["lark"]["connected"], false);
    assert_eq!(wr_lark_signout["stopRealtimeSync"], true);
    assert_eq!(wr_lark_signout["resetSelfRefreshFlag"], true);
    assert_eq!(wr_lark_signout["emitEvents"].as_array().map(Vec::len), Some(2));

    let wr_lark_cached_msgs = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.executeRequest",
            "dbPath": db_path,
            "filePath": creds_path.to_string_lossy(),
            "selfOpenId": "ou_self_demo",
            "selfAvatarUrl": "",
            "request": {
                "action": "messages.list",
                "channel": "lark",
                "conversationId": "oc_cached_empty",
                "cacheOnly": true,
                "limit": 20,
            },
        }),
    )
    .await
    .expect("executeRequest messages.list lark cacheOnly");
    assert_eq!(wr_lark_cached_msgs["result"], json!([]));

    let op_create = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.inlineTaskOp",
            "op": "create",
            "inlineTasksDbPath": inline_db_path,
            "input": {
                "overlayId": "imt_lifecycle_demo",
                "channel": "lark",
                "conversationId": "oc_lifecycle_demo",
                "anchorMessageId": "om_lifecycle_1",
                "sessionId": "ses_lifecycle_1",
                "projectDirectory": dir.to_string_lossy(),
                "title": "Lifecycle test",
                "status": "running",
                "summary": "running",
                "sourceMessageIds": ["om_lifecycle_1"],
                "createdAt": 1_760_000_100_000i64,
                "updatedAt": 1_760_000_100_000i64,
            },
        }),
    )
    .await
    .expect("inlineTaskOp create");
    assert_eq!(op_create["overlay"]["overlayId"], "imt_lifecycle_demo");
    assert_eq!(op_create["emitEvent"]["type"], "inline_task.updated");

    let op_get = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.inlineTaskOp",
            "op": "get",
            "inlineTasksDbPath": inline_db_path,
            "overlayId": "imt_lifecycle_demo",
        }),
    )
    .await
    .expect("inlineTaskOp get");
    assert_eq!(op_get["overlay"]["sessionId"], "ses_lifecycle_1");

    let op_rebind = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.inlineTaskOp",
            "op": "rebindSession",
            "inlineTasksDbPath": inline_db_path,
            "overlayId": "imt_lifecycle_demo",
            "emit": true,
            "next": {
                "sessionId": "ses_lifecycle_2",
                "projectDirectory": dir.to_string_lossy(),
                "status": "running",
                "summary": "rebound",
            },
        }),
    )
    .await
    .expect("inlineTaskOp rebindSession");
    assert_eq!(op_rebind["overlay"]["sessionId"], "ses_lifecycle_2");
    assert_eq!(op_rebind["emitEvent"]["overlay"]["sessionId"], "ses_lifecycle_2");

    let op_close = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.inlineTaskOp",
            "op": "close",
            "inlineTasksDbPath": inline_db_path,
        }),
    )
    .await
    .expect("inlineTaskOp close");
    assert_eq!(op_close["ok"], true);

    // bridge.executeAction sanitizes malformed field types and preserves codeLanguage / pinned
    let sanitized_err = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.executeAction",
            "request": {
                "operation": "react",
                "channel": 123,
                "messageIds": ["m1", 42, "   ", "m2"],
                "codeLanguage": "rust",
                "pinned": true,
            },
        }),
    )
    .await
    .expect("bridge.executeAction sanitized");
    assert!(sanitized_err["response"]["error"].is_string());

    // Combined bridge.prepareInlineTaskLaunch & bridge.prepareInlineTaskContinue
    let prep_idle = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.prepareInlineTaskLaunch",
            "channel": "lark",
            "conversationId": "oc_launch_idle",
            "anchorMessageId": "m_launch_anchor",
            "dataDir": dir.to_string_lossy(),
            "existingSessionId": "ses_existing_idle",
            "projectDirectory": dir.to_string_lossy(),
            "instruction": "Idle association only",
            "promptImmediately": false,
            "sourceMessageIds": ["m_launch_1"],
        }),
    )
    .await
    .expect("prepareInlineTaskLaunch idle");
    assert_eq!(prep_idle["shouldPrompt"], false);
    assert_eq!(prep_idle["sessionId"], "ses_existing_idle");
    assert_eq!(prep_idle["createInput"]["status"], "idle");
    assert_eq!(prep_idle["createInput"]["summary"], "已关联会话");

    let prep_run = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.prepareInlineTaskLaunch",
            "channel": "lark",
            "conversationId": "oc_launch_run",
            "anchorMessageId": "m_launch_prompt_anchor",
            "dbPath": db_path,
            "dataDir": dir.to_string_lossy(),
            "projectDirectory": dir.to_string_lossy(),
            "instruction": "Inspect failure",
            "promptImmediately": true,
            "sourceMessageIds": [],
        }),
    )
    .await
    .expect("prepareInlineTaskLaunch prompt");
    assert_eq!(prep_run["shouldPrompt"], true);
    assert!(prep_run["promptText"].as_str().expect("promptText").contains("Inspect failure"));
    assert_eq!(prep_run["createInput"]["status"], "running");

    let missing_cont = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.prepareInlineTaskContinue",
            "inlineTasksDbPath": inline_db_path,
            "overlayId": "imt_missing_demo",
            "dataDir": dir.to_string_lossy(),
            "prompt": "follow up",
        }),
    )
    .await
    .expect("prepareInlineTaskContinue missing");
    assert_eq!(missing_cont["found"], false);

    handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.inlineTaskOp",
            "op": "create",
            "inlineTasksDbPath": inline_db_path,
            "input": prep_run["createInput"],
        }),
    )
    .await
    .expect("persist prep_run");

    let found_cont = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.prepareInlineTaskContinue",
            "inlineTasksDbPath": inline_db_path,
            "overlayId": prep_run["overlayId"],
            "dataDir": dir.to_string_lossy(),
            "prompt": "follow up question",
        }),
    )
    .await
    .expect("prepareInlineTaskContinue found");
    assert_eq!(found_cont["found"], true);
    assert_eq!(found_cont["needsRebind"], false);
    assert!(found_cont["summaryText"].as_str().expect("summary").contains("继续追问: follow up question"));
    assert_eq!(found_cont["rebindInput"]["next"]["status"], "running");
    assert_eq!(found_cont["updateInput"]["patch"]["status"], "running");

    let run_overlay_id = prep_run["overlayId"].as_str().expect("run overlayId").to_string();
    let batch_rebind = handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.inlineTaskOp",
            "op": "rebindBatch",
            "inlineTasksDbPath": inline_db_path,
            "items": [{
                "overlayId": run_overlay_id,
                "next": {
                    "sessionId": "ses_rebound_batch_demo",
                    "projectDirectory": dir.to_string_lossy(),
                },
            }],
        }),
    )
    .await
    .expect("rebindBatch inline task");
    assert_eq!(
        batch_rebind["overlays"][run_overlay_id]["sessionId"],
        "ses_rebound_batch_demo"
    );

    handle_im_bridge_request(
        &collab,
        &lark,
        &inline_tasks,
        json!({
            "action": "bridge.inlineTaskOp",
            "op": "close",
            "inlineTasksDbPath": inline_db_path,
        }),
    )
    .await
    .expect("close inline db");

    let _ = fs::remove_dir_all(&dir);
}
