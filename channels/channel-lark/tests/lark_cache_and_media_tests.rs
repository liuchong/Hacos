use axum::body::Bytes;
use axum::extract::Query;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::json;
use std::sync::Arc;
use tokio::net::TcpListener;
use channel_lark::LarkWsBridgeService;

#[derive(Deserialize)]
struct MediaQuery {
    #[serde(rename = "type")]
    media_type: String,
}

#[tokio::test]
async fn lark_cache_credentials_and_media_download_work_end_to_end() {
    let svc = Arc::new(LarkWsBridgeService::new());
    let temp = std::env::temp_dir().join(format!("iw_lark_cache_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&temp);
    std::fs::create_dir_all(&temp).expect("mkdir temp");
    let db_path = temp.join("lark-cache.sqlite");
    let db_str = db_path.to_string_lossy().to_string();

    // 1. Initialize SQLite cache + meta + users + conversations + messages + topics
    let init_res = svc
        .handle_request(json!({ "action": "cache.init", "dbPath": db_str }))
        .await
        .expect("cache.init");
    assert_eq!(init_res["users"].as_array().map(|a| a.len()), Some(0));

    svc.handle_request(json!({
        "action": "cache.meta.set",
        "dbPath": db_str,
        "key": "last_global_sync_ms",
        "value": "1700000000000",
    }))
    .await
    .expect("meta.set");
    let meta = svc
        .handle_request(json!({
            "action": "cache.meta.get",
            "dbPath": db_str,
            "key": "last_global_sync_ms",
        }))
        .await
        .expect("meta.get");
    assert_eq!(meta["value"].as_str(), Some("1700000000000"));

    svc.handle_request(json!({
        "action": "cache.users.upsertBatch",
        "dbPath": db_str,
        "rows": [{
            "userId": "ou_alice",
            "name": "Alice",
            "avatarUrl": "https://cdn.invalid/alice.png",
            "entityKind": "human",
            "openBotId": "",
        }],
    }))
    .await
    .expect("users.upsertBatch");
    svc.handle_request(json!({
        "action": "cache.users.upsertBatch",
        "dbPath": db_str,
        "rows": [{
            "userId": "ou_alice",
            "name": "",
            "avatarUrl": "",
            "entityKind": "",
            "openBotId": "",
        }],
    }))
    .await
    .expect("users.upsertBatch empty preserve");

    let reinit = svc
        .handle_request(json!({ "action": "cache.init", "dbPath": db_str }))
        .await
        .expect("reinit");
    assert_eq!(reinit["users"][0]["name"].as_str(), Some("Alice"));
    assert_eq!(
        reinit["users"][0]["avatar_url"].as_str(),
        Some("https://cdn.invalid/alice.png")
    );

    svc.handle_request(json!({
        "action": "cache.conversations.upsertBatch",
        "dbPath": db_str,
        "rows": [{
            "conversationId": "oc_chat_1",
            "type": "group",
            "title": "Dev Group",
            "avatarUrl": "",
            "boundProjectDirectory": "/repo/app",
            "payloadJson": json!({ "conversationId": "oc_chat_1", "title": "Dev Group" }).to_string(),
            "updatedAt": 1000,
        }],
    }))
    .await
    .expect("conversations.upsertBatch");

    svc.handle_request(json!({
        "action": "cache.messages.upsertBatch",
        "dbPath": db_str,
        "rows": [
            {
                "messageId": "om_1",
                "conversationId": "oc_chat_1",
                "createdAt": 1000,
                "seq": 1,
                "payloadJson": json!({ "messageId": "om_1", "conversationId": "oc_chat_1", "threadId": "omt_1" }).to_string(),
            },
            {
                "messageId": "om_2",
                "conversationId": "oc_chat_1",
                "createdAt": 2000,
                "seq": 2,
                "payloadJson": json!({ "messageId": "om_2", "conversationId": "oc_chat_1", "text": "latest" }).to_string(),
            },
        ],
    }))
    .await
    .expect("messages.upsertBatch");

    let by_conv = svc
        .handle_request(json!({
            "action": "cache.messages.listByConv",
            "dbPath": db_str,
            "conversationId": "oc_chat_1",
            "beforeTimeMs": 2000,
            "limit": 10,
        }))
        .await
        .expect("listByConv");
    assert_eq!(by_conv["payloads"].as_array().map(|a| a.len()), Some(1));

    let previews = svc
        .handle_request(json!({
            "action": "cache.messages.listLatestPreviews",
            "dbPath": db_str,
        }))
        .await
        .expect("listLatestPreviews");
    assert_eq!(previews["rows"].as_array().map(|a| a.len()), Some(1));
    assert!(
        previews["rows"][0]["payload_json"]
            .as_str()
            .unwrap_or("")
            .contains("om_2")
    );

    let topics = svc
        .handle_request(json!({
            "action": "cache.messages.listTopics",
            "dbPath": db_str,
        }))
        .await
        .expect("listTopics");
    assert_eq!(topics["rows"].as_array().map(|a| a.len()), Some(1));

    // 2. Credentials save/load & CLI config import
    let creds_file = temp.join("creds.json");
    let cli_file = temp.join("cli.json");
    std::fs::write(
        &cli_file,
        json!({ "apps": [{ "appId": "cli_rust_1", "appSecret": "sec_rust_1", "brand": "feishu" }] })
            .to_string(),
    )
    .expect("write cli config");

    let imported = svc
        .handle_request(json!({
            "action": "creds.importFromCli",
            "filePath": creds_file.to_string_lossy(),
            "cliConfigPath": cli_file.to_string_lossy(),
        }))
        .await
        .expect("creds.importFromCli");
    assert_eq!(imported["summary"]["appId"].as_str(), Some("cli_rust_1"));
    assert_eq!(imported["summary"]["region"].as_str(), Some("feishu"));
    assert_eq!(imported["summary"]["configured"].as_bool(), Some(true));

    // 3. Media download with sticker fallback (404 -> type=image) & cached reuse
    let app = Router::new().route(
        "/open-apis/im/v1/messages/om_m1/resources/fk_s1",
        get(|Query(q): Query<MediaQuery>| async move {
            if q.media_type == "file" {
                return (StatusCode::NOT_FOUND, HeaderMap::new(), Bytes::new()).into_response();
            }
            let mut headers = HeaderMap::new();
            headers.insert("content-type", HeaderValue::from_static("image/png"));
            (StatusCode::OK, headers, Bytes::from_static(b"\x89PNG\r\n\x1a\nOK")).into_response()
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind media mock");
    let port = listener.local_addr().expect("addr").port();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let target = temp.join("downloads").join("sticker_one.bin");
    let dl = svc
        .handle_request(json!({
            "action": "media.download",
            "apiOrigin": format!("http://127.0.0.1:{port}"),
            "accessToken": "tok_media",
            "messageId": "om_m1",
            "fileKey": "fk_s1",
            "kind": "sticker",
            "targetPath": target.to_string_lossy(),
        }))
        .await
        .expect("media.download");
    let saved_path = dl["localPath"].as_str().expect("localPath");
    assert!(saved_path.ends_with(".png"));
    assert_eq!(dl["mimeType"].as_str(), Some("image/png"));
    assert_eq!(dl["size"].as_u64(), Some(10));

    // Calling again hits resolve_cached_media_file directly even with unreachable origin
    let cached = svc
        .handle_request(json!({
            "action": "media.download",
            "apiOrigin": "http://127.0.0.1:9",
            "accessToken": "tok_media",
            "messageId": "om_m1",
            "fileKey": "fk_s1",
            "kind": "sticker",
            "targetPath": target.to_string_lossy(),
        }))
        .await
        .expect("media.download cache hit");
    assert_eq!(cached["localPath"].as_str(), Some(saved_path));

    srv.abort();

    // 4. media.prepareAttachments: multi-image post, video cover fallback/custom, opus audio, pdf file, and zero-HTTP sticker
    let sticker_only = svc
        .handle_request(json!({
            "action": "media.prepareAttachments",
            "text": "",
            "attachments": [{
                "path": "/nonexistent/sticker.webp",
                "kind": "sticker",
                "larkFileKey": "fk_sticker_cached"
            }]
        }))
        .await
        .expect("sticker passthrough needs zero disk/http");
    assert_eq!(sticker_only["mode"].as_str(), Some("direct"));
    assert_eq!(sticker_only["msgType"].as_str(), Some("sticker"));
    assert_eq!(
        sticker_only["content"]["file_key"].as_str(),
        Some("fk_sticker_cached")
    );

    let upload_seq = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seq_img = Arc::clone(&upload_seq);
    let seq_file = Arc::clone(&upload_seq);
    let up_app = Router::new()
        .route(
            "/open-apis/im/v1/images",
            post(move || {
                let s = Arc::clone(&seq_img);
                async move {
                    let n = s.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
                    Json(json!({ "code": 0, "data": { "image_key": format!("img_k_{n}") } }))
                }
            }),
        )
        .route(
            "/open-apis/im/v1/files",
            post(move || {
                let s = Arc::clone(&seq_file);
                async move {
                    let n = s.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
                    Json(json!({ "code": 0, "data": { "file_key": format!("file_k_{n}") } }))
                }
            }),
        );
    let up_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind upload mock");
    let up_port = up_listener.local_addr().expect("up addr").port();
    let up_srv = tokio::spawn(async move {
        let _ = axum::serve(up_listener, up_app).await;
    });
    let up_origin = format!("http://127.0.0.1:{up_port}");

    let img_a = temp.join("a.png");
    let img_b = temp.join("b.jpg");
    let clip_mp4 = temp.join("clip.mp4");
    let voice_opus = temp.join("voice.opus");
    let doc_pdf = temp.join("spec.pdf");
    std::fs::write(&img_a, b"PNG_A").expect("write a");
    std::fs::write(&img_b, b"JPG_B").expect("write b");
    std::fs::write(&clip_mp4, b"MP4_DATA").expect("write mp4");
    std::fs::write(&voice_opus, b"OPUS_DATA").expect("write opus");
    std::fs::write(&doc_pdf, b"PDF_DATA").expect("write pdf");

    let multi_post = svc
        .handle_request(json!({
            "action": "media.prepareAttachments",
            "apiOrigin": up_origin,
            "accessToken": "tok_up",
            "text": "hello",
            "attachments": [
                { "path": img_a.to_string_lossy() },
                { "path": img_b.to_string_lossy() }
            ]
        }))
        .await
        .expect("multi image post");
    assert_eq!(multi_post["mode"].as_str(), Some("post"));
    assert_eq!(multi_post["imageKeys"], json!(["img_k_1", "img_k_2"]));

    let single_img = svc
        .handle_request(json!({
            "action": "media.prepareAttachments",
            "apiOrigin": up_origin,
            "accessToken": "tok_up",
            "text": "",
            "attachments": [{ "path": img_a.to_string_lossy() }]
        }))
        .await
        .expect("single image");
    assert_eq!(single_img["mode"].as_str(), Some("direct"));
    assert_eq!(single_img["msgType"].as_str(), Some("image"));
    assert_eq!(single_img["content"]["image_key"].as_str(), Some("img_k_3"));

    let video_res = svc
        .handle_request(json!({
            "action": "media.prepareAttachments",
            "apiOrigin": up_origin,
            "accessToken": "tok_up",
            "text": "",
            "attachments": [{ "path": clip_mp4.to_string_lossy(), "durationMs": 3250.4 }]
        }))
        .await
        .expect("video upload");
    assert_eq!(video_res["msgType"].as_str(), Some("media"));
    assert_eq!(video_res["content"]["file_key"].as_str(), Some("file_k_4"));
    assert_eq!(video_res["content"]["image_key"].as_str(), Some("img_k_5"));
    assert_eq!(video_res["content"]["duration"].as_i64(), Some(3250));

    let audio_res = svc
        .handle_request(json!({
            "action": "media.prepareAttachments",
            "apiOrigin": up_origin,
            "accessToken": "tok_up",
            "text": "",
            "attachments": [{ "path": voice_opus.to_string_lossy(), "durationMs": 980.0 }]
        }))
        .await
        .expect("audio upload");
    assert_eq!(audio_res["msgType"].as_str(), Some("audio"));
    assert_eq!(audio_res["content"]["duration"].as_i64(), Some(980));

    let pdf_res = svc
        .handle_request(json!({
            "action": "media.prepareAttachments",
            "apiOrigin": up_origin,
            "accessToken": "tok_up",
            "text": "",
            "attachments": [{ "path": doc_pdf.to_string_lossy() }]
        }))
        .await
        .expect("pdf upload");
    assert_eq!(pdf_res["msgType"].as_str(), Some("file"));
    assert_eq!(pdf_res["content"]["file_name"].as_str(), Some("spec.pdf"));

    // messages.prepareSend: text mentions + protection + pruning, code, markdown table vs post, multi-image post, sticker
    let prep_text = svc
        .handle_request(json!({
            "action": "messages.prepareSend",
            "text": "ping @Alice @所有人 existing <at user_id=\"all\">所有人</at>",
            "mentions": [
                { "kind": "user", "userId": "ou_alice", "displayName": "Alice" },
                { "kind": "user", "userId": "ou_bob", "displayName": "Bob" },
                { "kind": "all", "userId": "all", "displayName": "所有人" }
            ]
        }))
        .await
        .expect("prepareSend text");
    assert_eq!(prep_text["msgType"].as_str(), Some("text"));
    assert_eq!(prep_text["activeMentions"].as_array().map(|a| a.len()), Some(2));
    assert_eq!(
        prep_text["content"]["text"].as_str(),
        Some("ping <at user_id=\"ou_alice\">Alice</at> <at user_id=\"all\">所有人</at> existing <at user_id=\"all\">所有人</at>")
    );

    let prep_code = svc
        .handle_request(json!({
            "action": "messages.prepareSend",
            "kind": "code",
            "codeLanguage": "rust",
            "title": "Snippet",
            "text": "fn main() {}"
        }))
        .await
        .expect("prepareSend code");
    assert_eq!(prep_code["msgType"].as_str(), Some("post"));
    assert_eq!(
        prep_code["content"]["zh_cn"]["content"][0][0]["tag"].as_str(),
        Some("code_block")
    );
    assert_eq!(
        prep_code["content"]["zh_cn"]["content"][0][0]["language"].as_str(),
        Some("RUST")
    );

    let prep_md_bot = svc
        .handle_request(json!({
            "action": "messages.prepareSend",
            "kind": "markdown",
            "authMode": "bot",
            "title": "Table",
            "text": "| A | B |\n|---|---|\n| 1 | @Alice |",
            "mentions": [{ "kind": "user", "userId": "ou_alice", "displayName": "Alice" }]
        }))
        .await
        .expect("prepareSend md card");
    assert_eq!(prep_md_bot["msgType"].as_str(), Some("interactive"));
    assert_eq!(prep_md_bot["content"]["schema"].as_str(), Some("2.0"));
    assert_eq!(
        prep_md_bot["content"]["config"]["width_mode"].as_str(),
        Some("fill")
    );

    let prep_md_user = svc
        .handle_request(json!({
            "action": "messages.prepareSend",
            "kind": "markdown",
            "authMode": "user",
            "text": "| A | B |\n|---|---|\n| 1 | 2 |"
        }))
        .await
        .expect("prepareSend md post");
    assert_eq!(prep_md_user["msgType"].as_str(), Some("post"));
    assert_eq!(
        prep_md_user["content"]["zh_cn"]["content"][0][0]["tag"].as_str(),
        Some("md")
    );

    let prep_imgs = svc
        .handle_request(json!({
            "action": "messages.prepareSend",
            "apiOrigin": up_origin,
            "accessToken": "tok_up",
            "text": "look @Alice",
            "title": "Gallery",
            "mentions": [{ "kind": "user", "userId": "ou_alice", "displayName": "Alice" }],
            "attachments": [
                { "path": img_a.to_string_lossy() },
                { "path": img_b.to_string_lossy() }
            ]
        }))
        .await
        .expect("prepareSend multi image post");
    assert_eq!(prep_imgs["msgType"].as_str(), Some("post"));
    let img_rows = prep_imgs["content"]["zh_cn"]["content"]
        .as_array()
        .expect("post content rows");
    assert_eq!(img_rows.len(), 3);
    assert_eq!(img_rows[0][1]["tag"].as_str(), Some("at"));
    assert_eq!(img_rows[1][0]["tag"].as_str(), Some("img"));
    assert_eq!(img_rows[2][0]["tag"].as_str(), Some("img"));

    let prep_sticker = svc
        .handle_request(json!({
            "action": "messages.prepareSend",
            "kind": "sticker",
            "text": "",
            "attachments": [{ "kind": "sticker", "larkFileKey": "stk_cached_1" }]
        }))
        .await
        .expect("prepareSend sticker");
    assert_eq!(prep_sticker["msgType"].as_str(), Some("sticker"));
    assert_eq!(
        prep_sticker["content"]["file_key"].as_str(),
        Some("stk_cached_1")
    );

    // doc.getMetaCached & doc.readCached: miss -> sqlite persist -> hit without auth, sheet fallback
    let doc_router = Router::new()
        .route(
            "/open-apis/docx/v1/documents/doccnSampleDoc",
            get(|| async {
                Json(json!({
                    "code": 0,
                    "data": { "document": { "document_id": "doccnSampleDoc", "title": "Sample Design Doc" } }
                }))
            }),
        )
        .route(
            "/open-apis/drive/v1/metas/batch_query",
            post(|| async {
                Json(json!({
                    "code": 0,
                    "data": {
                        "metas": [{
                            "doc_token": "doccnSampleDoc",
                            "doc_type": "docx",
                            "title": "Sample Design Doc",
                            "latest_modify_time": "1700000100"
                        }]
                    }
                }))
            }),
        )
        .route(
            "/open-apis/docx/v1/documents/doccnSampleDoc/blocks",
            get(|| async {
                Json(json!({
                    "code": 0,
                    "data": {
                        "items": [{
                            "block_id": "blk1",
                            "block_type": 2,
                            "text": { "elements": [{ "text_run": { "content": "Hello cached doc" } }] }
                        }],
                        "has_more": false
                    }
                }))
            }),
        )
        .route(
            "/open-apis/docx/v1/documents/doccnSampleDoc/raw_content",
            get(|| async { Json(json!({ "code": 0, "data": { "content": "Hello cached doc" } })) }),
        )
        .route(
            "/open-apis/docx/v1/documents/doccnDenied",
            get(|| async {
                Json(json!({ "code": 99991672, "msg": "Access denied (99991672): docx:document:readonly" }))
            }),
        );
    let doc_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind doc mock");
    let doc_port = doc_listener.local_addr().expect("doc addr").port();
    let doc_origin = format!("http://127.0.0.1:{doc_port}");
    let doc_srv = tokio::spawn(async move {
        let _ = axum::serve(doc_listener, doc_router).await;
    });
    let doc_db = temp.join("doc-cache.sqlite");
    let doc_db_str = doc_db.to_string_lossy().to_string();
    svc.handle_request(json!({ "action": "cache.init", "dbPath": doc_db_str }))
        .await
        .expect("doc cache init");

    let doc_meta_1 = svc
        .handle_request(json!({
            "action": "doc.getMetaCached",
            "dbPath": doc_db_str,
            "apiOrigin": doc_origin,
            "accessToken": "tok_doc",
            "url": "https://example.feishu.cn/docx/doccnSampleDoc"
        }))
        .await
        .expect("doc meta miss");
    assert_eq!(doc_meta_1["title"].as_str(), Some("Sample Design Doc"));

    let doc_meta_hit = svc
        .handle_request(json!({
            "action": "doc.getMetaCached",
            "dbPath": doc_db_str,
            "url": "https://example.feishu.cn/docx/doccnSampleDoc"
        }))
        .await
        .expect("doc meta cached hit");
    assert_eq!(doc_meta_hit["title"].as_str(), Some("Sample Design Doc"));

    let doc_read = svc
        .handle_request(json!({
            "action": "doc.readCached",
            "dbPath": doc_db_str,
            "apiOrigin": doc_origin,
            "accessToken": "tok_doc",
            "url": "https://example.feishu.cn/docx/doccnSampleDoc"
        }))
        .await
        .expect("doc read cached");
    assert_eq!(doc_read["title"].as_str(), Some("Sample Design Doc"));
    assert!(
        doc_read["markdown"]
            .as_str()
            .expect("doc markdown string")
            .contains("Hello cached doc")
    );

    let sheet_read = svc
        .handle_request(json!({
            "action": "doc.readCached",
            "dbPath": doc_db_str,
            "url": "https://example.feishu.cn/sheets/shtcnSheet1",
            "docType": "sheet",
            "token": "shtcnSheet1"
        }))
        .await
        .expect("sheet read fallback");
    assert!(
        sheet_read["markdown"]
            .as_str()
            .expect("sheet markdown string")
            .contains("电子表格")
    );

    let denied_read = svc
        .handle_request(json!({
            "action": "doc.readCached",
            "dbPath": doc_db_str,
            "apiOrigin": doc_origin,
            "accessToken": "tok_doc",
            "url": "https://example.feishu.cn/docx/doccnDenied"
        }))
        .await
        .expect("denied doc read");
    assert_eq!(denied_read["missingScope"].as_bool(), Some(true));

    doc_srv.abort();
    up_srv.abort();
    svc.shutdown().await;
    let _ = std::fs::remove_dir_all(&temp);
}
