use axum::extract::{Path, Query};
use axum::http::HeaderMap;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::net::TcpListener;
use channel_lark::LarkWsBridgeService;

#[derive(Deserialize)]
struct UserQuery {
    query: Option<String>,
}

#[derive(Clone, Default)]
struct MockCounters {
    chats_members: Arc<AtomicUsize>,
    user_lookup: Arc<AtomicUsize>,
    apps_catalog: Arc<AtomicUsize>,
    apps_get_batch: Arc<AtomicUsize>,
    bots_search: Arc<AtomicUsize>,
    mget: Arc<AtomicUsize>,
    bot_info: Arc<AtomicUsize>,
    user_info: Arc<AtomicUsize>,
}

async fn spawn_mock_lark_profiles_server(
    counters: MockCounters,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock lark server");
    let addr = listener.local_addr().expect("mock addr");

    let c1 = counters.clone();
    let c2 = counters.clone();
    let c3 = counters.clone();
    let c4 = counters.clone();
    let c5 = counters.clone();
    let c6 = counters.clone();
    let c7 = counters.clone();
    let c8 = counters;

    let app = Router::new()
        .route(
            "/open-apis/auth/v3/tenant_access_token/internal",
            post(|| async {
                Json(json!({
                    "code": 0,
                    "tenant_access_token": "t-mock-tenant",
                    "expire": 7200
                }))
            }),
        )
        .route(
            "/open-apis/im/v1/chats/{chat_id}/members",
            get(move |Path(_cid): Path<String>| {
                let c = c1.clone();
                async move {
                    c.chats_members.fetch_add(1, Ordering::SeqCst);
                    Json(json!({
                        "code": 0,
                        "data": {
                            "items": [
                                { "member_id": "ou_alice", "name": "Alice" },
                                { "member_id": "ou_agent_1", "name": "AgentOne", "is_agent": true }
                            ],
                            "has_more": false
                        }
                    }))
                }
            }),
        )
        .route(
            "/open-apis/im/v1/chats/{chat_id}/members/bots",
            get(|| async {
                Json(json!({
                    "code": 0,
                    "data": {
                        "items": [
                            { "bot_id": "cli_bot_1", "bot_name": "BuildBot", "is_agent": false }
                        ]
                    }
                }))
            }),
        )
        .route(
            "/open-apis/contact/v3/users/{user_id}",
            get(move |Path(uid): Path<String>| {
                let c = c2.clone();
                async move {
                    c.user_lookup.fetch_add(1, Ordering::SeqCst);
                    Json(json!({
                        "code": 0,
                        "data": {
                            "user": {
                                "name": format!("User {uid}"),
                                "avatar": { "avatar_240": format!("https://cdn.invalid/{uid}.png") }
                            }
                        }
                    }))
                }
            }),
        )
        .route(
            "/open-apis/application/v6/applications",
            get(move || {
                let c = c3.clone();
                async move {
                    c.apps_catalog.fetch_add(1, Ordering::SeqCst);
                    Json(json!({
                        "code": 0,
                        "data": {
                            "app_list": [
                                {
                                    "app_id": "cli_cat_bot",
                                    "app_name": "CatalogBot",
                                    "avatar_url": "https://cdn.invalid/cat_bot.png",
                                    "i18n": [{ "i18n_key": "zh_cn", "name": "目录机器人" }]
                                }
                            ],
                            "has_more": false
                        }
                    }))
                }
            }),
        )
        .route(
            "/open-apis/application/v6/applications/{app_id}",
            get(move |Path(aid): Path<String>| {
                let c = c4.clone();
                async move {
                    c.apps_get_batch.fetch_add(1, Ordering::SeqCst);
                    Json(json!({
                        "code": 0,
                        "data": {
                            "app": {
                                "app_name": format!("App {aid}"),
                                "avatar_url": format!("https://cdn.invalid/{aid}.png")
                            }
                        }
                    }))
                }
            }),
        )
        .route(
            "/open-apis/bot/v4/bot/search",
            post(move |Json(body): Json<Value>| {
                let c = c5.clone();
                async move {
                    c.bots_search.fetch_add(1, Ordering::SeqCst);
                    let items = if body.get("query").and_then(Value::as_str) == Some("SearchBot") {
                        json!([
                            {
                                "open_id": "ou_search_bot",
                                "app_id": "cli_search_bot",
                                "name": "SearchBot",
                                "is_agent": true,
                                "avatar_url": "https://cdn.invalid/search_bot.png"
                            }
                        ])
                    } else {
                        json!([])
                    };
                    Json(json!({
                        "code": 0,
                        "data": { "items": items }
                    }))
                }
            }),
        )
        .route(
            "/open-apis/search/v1/user",
            get(|Query(q): Query<UserQuery>| async move {
                let query = q.query.unwrap_or_default();
                Json(json!({
                    "code": 0,
                    "data": {
                        "users": [
                            {
                                "open_id": "ou_alice",
                                "name": query,
                                "avatar": { "avatar_72": "https://cdn.invalid/alice_search.png" }
                            }
                        ]
                    }
                }))
            }),
        )
        .route(
            "/open-apis/im/v1/messages/mget",
            get(move || {
                let c = c6.clone();
                async move {
                    c.mget.fetch_add(1, Ordering::SeqCst);
                    Json(json!({
                        "code": 0,
                        "data": {
                            "items": [
                                {
                                    "message_id": "om_bot_msg",
                                    "sender": {
                                        "id": "cli_bot_extra",
                                        "sender_type": "app",
                                        "open_bot_id": "ou_bot_extra",
                                        "name": "ExtraBot"
                                    }
                                }
                            ]
                        }
                    }))
                }
            }),
        )
        .route(
            "/open-apis/bot/v3/info",
            get(move |headers: HeaderMap| {
                let c = c7.clone();
                let _auth = headers.get("authorization").cloned();
                async move {
                    c.bot_info.fetch_add(1, Ordering::SeqCst);
                    Json(json!({
                        "code": 0,
                        "bot": {
                            "open_id": "ou_self_bot",
                            "app_name": "SelfBot",
                            "avatar_url": "https://cdn.invalid/self_bot.png"
                        }
                    }))
                }
            }),
        )
        .route(
            "/open-apis/authen/v1/user_info",
            get(move || {
                let c = c8.clone();
                async move {
                    c.user_info.fetch_add(1, Ordering::SeqCst);
                    Json(json!({
                        "code": 0,
                        "data": {
                            "open_id": "ou_self_user",
                            "name": "SelfUser",
                            "avatar_big": "https://cdn.invalid/self_user.png"
                        }
                    }))
                }
            }),
        );

    let handle = tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("mock profile server serve");
    });
    (format!("http://{addr}"), handle)
}

#[tokio::test]
async fn lark_profiles_catalog_and_self_refresh_work_end_to_end() {
    let counters = MockCounters::default();
    let (origin, server) = spawn_mock_lark_profiles_server(counters.clone()).await;
    let svc = Arc::new(LarkWsBridgeService::new());

    let temp =
        std::env::temp_dir().join(format!("iw_lark_profiles_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&temp);
    std::fs::create_dir_all(&temp).expect("mkdir temp");
    let db_path = temp.join("lark-cache.sqlite").to_string_lossy().to_string();
    let creds_path = temp.join("lark-creds.json").to_string_lossy().to_string();

    let now_future = 9_999_999_999_999_i64;
    svc.handle_request(json!({
        "action": "creds.save",
        "filePath": creds_path,
        "creds": {
            "connected": true,
            "appId": "cli_self_app",
            "appSecret": "sec_self_app",
            "region": "lark",
            "authMode": "user",
            "userScope": "search:bot im:message",
            "userAccessToken": "u-tok-1",
            "userTokenExpiresAt": now_future,
            "userOpenId": "ou_self_user",
            "tenantAccessToken": "t-tok-1",
            "tenantTokenExpiresAt": now_future,
        }
    }))
    .await
    .expect("creds.save");

    svc.handle_request(json!({
        "action": "cache.conversations.upsertBatch",
        "dbPath": db_path,
        "rows": [
            {
                "conversationId": "oc_group_1",
                "type": "group",
                "title": "Team Group",
                "payloadJson": json!({ "conversationId": "oc_group_1", "type": "group", "title": "Team Group" }).to_string(),
                "updatedAt": 1000
            },
            {
                "conversationId": "oc_p2p_bot",
                "type": "p2p",
                "title": "CatalogBot",
                "payloadJson": json!({ "conversationId": "oc_p2p_bot", "type": "p2p", "title": "CatalogBot" }).to_string(),
                "updatedAt": 900
            }
        ]
    }))
    .await
    .expect("conversations.upsertBatch");

    svc.handle_request(json!({
        "action": "cache.messages.upsertBatch",
        "dbPath": db_path,
        "rows": [
            {
                "messageId": "om_p2p_1",
                "conversationId": "oc_p2p_bot",
                "createdAt": 1500,
                "seq": 1,
                "payloadJson": json!({
                    "messageId": "om_p2p_1",
                    "conversationId": "oc_p2p_bot",
                    "senderId": "cli_cat_bot",
                    "senderKind": "bot",
                    "openBotId": "ou_cat_bot",
                    "mine": false,
                    "createdAt": 1500
                }).to_string()
            }
        ]
    }))
    .await
    .expect("messages.upsertBatch");

    // 1. profiles.remember: propagates cli_ -> openBotId and stores webhook kind cleanly
    let rem = svc
        .handle_request(json!({
            "action": "profiles.remember",
            "dbPath": db_path,
            "entries": [
                { "userId": "cli_webhook_demo", "name": "WebhookBot", "kind": "webhook" },
                { "userId": "cli_bot_2", "name": "BotTwo", "avatarUrl": "https://cdn.invalid/b2.png", "kind": "bot", "openBotId": "ou_bot_2" },
            ]
        }))
        .await
        .expect("profiles.remember");
    let rem_profiles = rem["profiles"].as_array().expect("profiles arr");
    assert!(rem_profiles.iter().any(|p| p["userId"] == "ou_bot_2" && p["avatarUrl"] == "https://cdn.invalid/b2.png"));
    assert!(rem_profiles.iter().any(|p| p["userId"] == "cli_webhook_demo" && p["entityKind"] == "webhook"));

    // 2. profiles.ensureTenantAppCatalog: loads catalog & backfills P2P bot conversation + profile
    let cat = svc
        .handle_request(json!({
            "action": "profiles.ensureTenantAppCatalog",
            "dbPath": db_path,
            "filePath": creds_path,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "selfOpenId": "ou_self_user"
        }))
        .await
        .expect("ensureTenantAppCatalog");
    let changed_convs = cat["changedConversations"].as_array().expect("changedConversations");
    assert_eq!(changed_convs.len(), 1);
    assert_eq!(changed_convs[0]["conversationId"], "oc_p2p_bot");
    assert_eq!(changed_convs[0]["p2pTargetId"], "ou_cat_bot");
    assert_eq!(changed_convs[0]["avatarUrl"], "https://cdn.invalid/cat_bot.png");

    // Second catalog call hits TTL without extra HTTP
    svc.handle_request(json!({
        "action": "profiles.ensureTenantAppCatalog",
        "dbPath": db_path,
        "filePath": creds_path,
        "apiOrigin": origin,
        "accountsOrigin": origin
    }))
    .await
    .expect("ensureTenantAppCatalog cached");
    assert_eq!(counters.apps_catalog.load(Ordering::SeqCst), 1);

    // 3. profiles.resolveForRawMessages: harvests mentions, resolves members, runs mget & returns senderPatches
    let raw_res = svc
        .handle_request(json!({
            "action": "profiles.resolveForRawMessages",
            "dbPath": db_path,
            "filePath": creds_path,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "conversationId": "oc_group_1",
            "selfOpenId": "ou_self_user",
            "rawItems": [
                {
                    "message_id": "om_bot_msg",
                    "sender": { "id": "cli_bot_extra", "sender_type": "app" },
                    "mentions": [{ "id": { "open_id": "ou_mentioned" }, "name": "MentionedUser" }]
                },
                {
                    "message_id": "om_unknown_human",
                    "sender": { "id": "ou_bob" }
                }
            ]
        }))
        .await
        .expect("resolveForRawMessages");
    assert_eq!(raw_res["senderPatches"]["om_bot_msg"]["open_bot_id"], "ou_bot_extra");
    assert_eq!(counters.chats_members.load(Ordering::SeqCst), 1);
    assert!(counters.user_lookup.load(Ordering::SeqCst) >= 1);

    // 4. profiles.listConversationMembers: pins @all + lists members & supports query filter
    let members_all = svc
        .handle_request(json!({
            "action": "profiles.listConversationMembers",
            "dbPath": db_path,
            "filePath": creds_path,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "conversationId": "oc_group_1"
        }))
        .await
        .expect("listConversationMembers all");
    let list = members_all["members"].as_array().expect("members arr");
    assert_eq!(list[0]["kind"], "all");
    assert!(list.iter().any(|m| m["userId"] == "ou_alice" && m["kind"] == "user"));
    assert!(list.iter().any(|m| m["userId"] == "ou_agent_1" && m["kind"] == "agent"));
    assert!(list.iter().any(|m| m["userId"] == "cli_bot_1" && m["kind"] == "bot"));
    assert_eq!(counters.chats_members.load(Ordering::SeqCst), 1);

    let filtered = svc
        .handle_request(json!({
            "action": "profiles.listConversationMembers",
            "dbPath": db_path,
            "filePath": creds_path,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "conversationId": "oc_group_1",
            "query": "全体"
        }))
        .await
        .expect("listConversationMembers filter");
    assert_eq!(filtered["members"].as_array().map(|a| a.len()), Some(1));
    assert_eq!(filtered["members"][0]["userId"], "all");

    // 5. profiles.resolveBotProfiles: SearchBot via bot/v4/bot/search & apps.getBatch
    let bot_res = svc
        .handle_request(json!({
            "action": "profiles.resolveBotProfiles",
            "dbPath": db_path,
            "filePath": creds_path,
            "apiOrigin": origin,
            "accountsOrigin": origin,
            "appIds": ["cli_bot_extra"],
            "botNames": ["SearchBot"]
        }))
        .await
        .expect("resolveBotProfiles");
    let bot_profiles = bot_res["profiles"].as_array().expect("bot profiles");
    assert!(bot_profiles.iter().any(|p| p["userId"] == "ou_search_bot" && p["entityKind"] == "agent"));
    assert!(counters.bots_search.load(Ordering::SeqCst) >= 1);

    // 6. profiles.refreshSelfProfile & profiles.resetSelfRefresh
    let self_res = svc
        .handle_request(json!({
            "action": "profiles.refreshSelfProfile",
            "dbPath": db_path,
            "filePath": creds_path,
            "apiOrigin": origin,
            "accountsOrigin": origin
        }))
        .await
        .expect("refreshSelfProfile");
    assert_eq!(self_res["accountUpdated"], true);
    assert_eq!(self_res["avatarUrl"], "https://cdn.invalid/self_user.png");
    assert_eq!(self_res["creds"]["botOpenId"], "ou_self_bot");

    // Attempt flag blocks second call until reset
    let second_self = svc
        .handle_request(json!({
            "action": "profiles.refreshSelfProfile",
            "dbPath": db_path,
            "filePath": creds_path,
            "apiOrigin": origin,
            "accountsOrigin": origin
        }))
        .await
        .expect("refreshSelfProfile second");
    assert_eq!(second_self["accountUpdated"], false);

    svc.handle_request(json!({
        "action": "profiles.resetSelfRefresh",
        "dbPath": db_path
    }))
    .await
    .expect("resetSelfRefresh");

    svc.shutdown().await;
    server.abort();
    let _ = std::fs::remove_dir_all(&temp);
}

#[tokio::test]
async fn lark_cache_thread_roots_rollup_and_topics_summarize_match_ts_contract() {
    let svc = Arc::new(LarkWsBridgeService::new());
    let temp =
        std::env::temp_dir().join(format!("iw_lark_topics_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&temp);
    std::fs::create_dir_all(&temp).expect("mkdir temp");
    let db_path = temp.join("lark-cache.sqlite").to_string_lossy().to_string();

    svc.handle_request(json!({ "action": "cache.init", "dbPath": db_path }))
        .await
        .expect("cache.init");

    svc.handle_request(json!({
        "action": "cache.users.upsertBatch",
        "dbPath": db_path,
        "rows": [{
            "userId": "ou_sender_1",
            "name": "User A",
            "avatarUrl": "",
            "entityKind": "user",
            "openBotId": ""
        }]
    }))
    .await
    .expect("users.upsertBatch");

    svc.handle_request(json!({
        "action": "cache.conversations.upsertBatch",
        "dbPath": db_path,
        "rows": [{
            "conversationId": "oc_topic_chat",
            "type": "group",
            "chatMode": "topic",
            "title": "ou_sender_1",
            "avatarUrl": "",
            "boundProjectDirectory": "",
            "payloadJson": json!({
                "conversationId": "oc_topic_chat",
                "type": "group",
                "chatMode": "topic",
                "title": "Topic Room"
            }).to_string(),
            "updatedAt": 2000
        }]
    }))
    .await
    .expect("conversations.upsertBatch");

    let root_msg = json!({
        "channel": "lark",
        "conversationId": "oc_topic_chat",
        "messageId": "om_root_1",
        "senderId": "ou_sender_1",
        "senderName": "User A",
        "mine": false,
        "kind": "text",
        "text": "主贴讨论",
        "createdAt": 1000,
        "status": "sent"
    });
    let reply_1 = json!({
        "channel": "lark",
        "conversationId": "oc_topic_chat",
        "messageId": "om_rep_1",
        "rootId": "om_root_1",
        "threadId": "omt_thread_1",
        "senderId": "ou_sender_1",
        "senderName": "ou_sender_1",
        "mine": false,
        "kind": "text",
        "text": "<p>第一条<at user_id=\"ou_sender_1\">User A</at>回复</p>",
        "createdAt": 2000,
        "status": "sent"
    });
    let reply_2 = json!({
        "channel": "lark",
        "conversationId": "oc_topic_chat",
        "messageId": "om_rep_2",
        "rootId": "om_root_1",
        "threadId": "omt_thread_1",
        "senderId": "ou_sender_1",
        "senderName": "User A",
        "mine": true,
        "kind": "text",
        "text": "<p>第二条<br/>最新回复</p>",
        "createdAt": 3000,
        "status": "sent"
    });

    svc.handle_request(json!({
        "action": "cache.messages.upsertBatch",
        "dbPath": db_path,
        "rows": [
            {
                "messageId": "om_root_1",
                "conversationId": "oc_topic_chat",
                "createdAt": 1000,
                "seq": 1,
                "payloadJson": root_msg.to_string()
            },
            {
                "messageId": "om_rep_1",
                "conversationId": "oc_topic_chat",
                "createdAt": 2000,
                "seq": 2,
                "payloadJson": reply_1.to_string()
            },
            {
                "messageId": "om_rep_2",
                "conversationId": "oc_topic_chat",
                "createdAt": 3000,
                "seq": 3,
                "payloadJson": reply_2.to_string()
            }
        ]
    }))
    .await
    .expect("messages.upsertBatch");

    let rollup = svc
        .handle_request(json!({
            "action": "cache.threadRoots.rollup",
            "dbPath": db_path,
            "conversationId": "oc_topic_chat",
            "replies": [reply_1, reply_2]
        }))
        .await
        .expect("threadRoots.rollup");
    let updated_roots = rollup["updatedRoots"].as_array().expect("updatedRoots");
    assert_eq!(updated_roots.len(), 1);
    assert_eq!(updated_roots[0]["threadId"], "omt_thread_1");
    assert_eq!(updated_roots[0]["threadReplyCount"], 2);
    assert_eq!(updated_roots[0]["threadLatestReply"]["createdAt"], 3000);

    // Calling again with same state produces 0 updates; skipping via alreadyUpdatedIds also 0
    let rollup_noop = svc
        .handle_request(json!({
            "action": "cache.threadRoots.rollup",
            "dbPath": db_path,
            "conversationId": "oc_topic_chat",
            "replies": [reply_2]
        }))
        .await
        .expect("threadRoots.rollup noop");
    assert_eq!(rollup_noop["updatedRoots"].as_array().map(|a| a.len()), Some(0));

    let topics_res = svc
        .handle_request(json!({
            "action": "cache.topics.summarize",
            "dbPath": db_path,
            "limit": 10
        }))
        .await
        .expect("topics.summarize");
    let topics = topics_res["topics"].as_array().expect("topics arr");
    assert_eq!(topics.len(), 1);
    assert_eq!(topics[0]["threadId"], "omt_thread_1");
    assert_eq!(topics[0]["conversationTitle"], "Topic Room");
    assert_eq!(topics[0]["chatMode"], "topic");
    assert_eq!(topics[0]["replyCount"], 2);
    assert_eq!(topics[0]["lastActivityAt"], 3000);
    assert_eq!(topics[0]["latestReply"]["text"], "第二条\n最新回复");
    let _: HashMap<String, Value> = serde_json::from_value(topics[0].clone()).expect("topic json");

    svc.shutdown().await;
    let _ = std::fs::remove_dir_all(&temp);
}
