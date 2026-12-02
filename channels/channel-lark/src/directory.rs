use crate::auth_bridge::send_lark_json;
use reqwest::Client;
use serde_json::{Value, json};
use std::collections::HashSet;
use std::sync::Arc;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

pub async fn handle_directory_action(
    http: &Client,
    action: &str,
    payload: &Value,
) -> Result<Value, String> {
    let api_origin = req_str(payload, "apiOrigin")?.trim_end_matches('/');
    let access_token = req_str(payload, "accessToken")?;

    match action {
        "chats.list" => {
            let mut seen = HashSet::new();
            let mut items: Vec<Value> = Vec::new();
            let mut page_token: Option<String> = None;
            for _page in 0..3 {
                let mut url = format!(
                    "{api_origin}/open-apis/im/v1/chats?user_id_type=open_id&sort_type=ByActiveTimeDesc&page_size=100"
                );
                if let Some(ref pt) = page_token {
                    url.push_str("&page_token=");
                    url.push_str(&urlencoding::encode(pt));
                }
                let res = send_lark_json(
                    http.get(url)
                        .header("authorization", format!("Bearer {access_token}"))
                        .header("accept", "application/json"),
                    false,
                )
                .await?;
                let data = res.get("data");
                if let Some(arr) = data.and_then(|d| d.get("items")).and_then(Value::as_array) {
                    for item in arr {
                        let Some(cid) = item
                            .get("chat_id")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                        else {
                            continue;
                        };
                        if seen.insert(cid.to_string()) {
                            items.push(item.clone());
                        }
                    }
                }
                let has_more = data
                    .and_then(|d| d.get("has_more"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let next_token = data
                    .and_then(|d| d.get("page_token"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToString::to_string);
                if !has_more || next_token.is_none() {
                    break;
                }
                page_token = next_token;
            }
            Ok(json!({ "items": items }))
        }
        "chats.batchQuery" => {
            let chat_ids = collect_unique_strings(payload.get("chatIds"));
            let mut items: Vec<Value> = Vec::new();
            for chunk in chat_ids.chunks(50) {
                let url = format!("{api_origin}/open-apis/im/v1/chats/batch_query?user_id_type=open_id");
                if let Ok(res) = send_lark_json(
                    http.post(url)
                        .header("authorization", format!("Bearer {access_token}"))
                        .header("accept", "application/json")
                        .json(&json!({ "chat_ids": chunk })),
                    false,
                )
                .await
                    && let Some(arr) = res
                        .get("data")
                        .and_then(|d| d.get("items"))
                        .and_then(Value::as_array)
                {
                    items.extend(arr.iter().cloned());
                }
            }
            Ok(json!({ "items": items }))
        }
        "chats.getDetail" => {
            let conversation_id = req_str(payload, "conversationId")?;
            let include_pins = payload
                .get("includePins")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let pins_page_size = payload
                .get("pinsPageSize")
                .and_then(Value::as_u64)
                .unwrap_or(20)
                .clamp(1, 50);

            let chat_url = format!(
                "{api_origin}/open-apis/im/v1/chats/{}?user_id_type=open_id",
                urlencoding::encode(conversation_id)
            );
            let chat_fut = send_lark_json(
                http.get(chat_url)
                    .header("authorization", format!("Bearer {access_token}"))
                    .header("accept", "application/json"),
                false,
            );
            let pins_fut = async {
                if !include_pins {
                    return None;
                }
                let pins_url = format!(
                    "{api_origin}/open-apis/im/v1/pins?chat_id={}&page_size={pins_page_size}",
                    urlencoding::encode(conversation_id)
                );
                send_lark_json(
                    http.get(pins_url)
                        .header("authorization", format!("Bearer {access_token}"))
                        .header("accept", "application/json"),
                    false,
                )
                .await
                .ok()
            };
            let (chat_res, pins_res) = tokio::join!(chat_fut, pins_fut);
            let chat = chat_res
                .ok()
                .and_then(|v| v.get("data").cloned())
                .unwrap_or(Value::Null);
            let pins = pins_res
                .and_then(|v| v.get("data").and_then(|d| d.get("items")).cloned())
                .unwrap_or(Value::Null);
            Ok(json!({ "chat": chat, "pins": pins }))
        }
        "chats.members" => {
            let conversation_id = req_str(payload, "conversationId")?;
            let mut members: Vec<Value> = Vec::new();
            let mut page_token: Option<String> = None;
            for _page in 0..3 {
                let mut url = format!(
                    "{api_origin}/open-apis/im/v1/chats/{}/members?member_id_type=open_id&page_size=100",
                    urlencoding::encode(conversation_id)
                );
                if let Some(ref pt) = page_token {
                    url.push_str("&page_token=");
                    url.push_str(&urlencoding::encode(pt));
                }
                let Ok(res) = send_lark_json(
                    http.get(url)
                        .header("authorization", format!("Bearer {access_token}"))
                        .header("accept", "application/json"),
                    false,
                )
                .await
                else {
                    break;
                };
                let data = res.get("data");
                if let Some(arr) = data.and_then(|d| d.get("items")).and_then(Value::as_array) {
                    members.extend(arr.iter().cloned());
                }
                let has_more = data
                    .and_then(|d| d.get("has_more"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let next_token = data
                    .and_then(|d| d.get("page_token"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToString::to_string);
                if !has_more || next_token.is_none() {
                    break;
                }
                page_token = next_token;
            }

            let bots_url = format!(
                "{api_origin}/open-apis/im/v1/chats/{}/members/bots",
                urlencoding::encode(conversation_id)
            );
            let bots = send_lark_json(
                http.get(bots_url)
                    .header("authorization", format!("Bearer {access_token}"))
                    .header("accept", "application/json"),
                false,
            )
            .await
            .ok()
            .and_then(|v| v.get("data").and_then(|d| d.get("items")).cloned())
            .unwrap_or_else(|| json!([]));

            Ok(json!({ "members": members, "bots": bots }))
        }
        "users.resolveBatch" => {
            let missing_profile_ids = collect_unique_strings(payload.get("missingProfileIds"));
            let human_missing_name_ids = collect_unique_strings(payload.get("humanMissingNameIds"));
            let mut contact_denied = payload
                .get("contactUserApiDenied")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let max_lookups = payload
                .get("maxLookups")
                .and_then(Value::as_u64)
                .unwrap_or(20)
                .clamp(1, 50) as usize;

            let mut resolved: Vec<Value> = Vec::new();
            let mut resolved_ids: HashSet<String> = HashSet::new();

            if !contact_denied {
                for user_id in missing_profile_ids.into_iter().take(max_lookups) {
                    let url = format!(
                        "{api_origin}/open-apis/contact/v3/users/{}?user_id_type=open_id",
                        urlencoding::encode(&user_id)
                    );
                    match send_lark_json(
                        http.get(url)
                            .header("authorization", format!("Bearer {access_token}"))
                            .header("accept", "application/json"),
                        false,
                    )
                    .await
                    {
                        Ok(res) => {
                            let user = res.get("data").and_then(|d| d.get("user"));
                            let name = user
                                .and_then(|u| u.get("name"))
                                .and_then(Value::as_str)
                                .map(str::trim)
                                .filter(|s| !s.is_empty());
                            let avatar = pick_avatar_url(user.and_then(|u| u.get("avatar")));
                            if name.is_some() || avatar.is_some() {
                                let mut obj = serde_json::Map::new();
                                obj.insert("userId".to_string(), Value::String(user_id.clone()));
                                if let Some(n) = name {
                                    obj.insert("name".to_string(), Value::String(n.to_string()));
                                }
                                if let Some(av) = avatar {
                                    obj.insert("avatarUrl".to_string(), Value::String(av));
                                }
                                obj.insert("kind".to_string(), Value::String("user".to_string()));
                                resolved_ids.insert(user_id);
                                resolved.push(Value::Object(obj));
                            }
                        }
                        Err(msg) => {
                            if msg.contains("99991679")
                                || msg.contains("Unauthorized")
                                || msg.contains("403")
                                || msg.contains("41050")
                            {
                                contact_denied = true;
                                break;
                            }
                        }
                    }
                }
            }

            if contact_denied {
                let remaining: Vec<String> = human_missing_name_ids
                    .into_iter()
                    .filter(|id| !resolved_ids.contains(id))
                    .collect();
                for chunk in remaining.chunks(20) {
                    let url = format!("{api_origin}/open-apis/contact/v3/users/basic_batch?user_id_type=open_id");
                    if let Ok(res) = send_lark_json(
                        http.post(url)
                            .header("authorization", format!("Bearer {access_token}"))
                            .header("accept", "application/json")
                            .json(&json!({ "user_ids": chunk })),
                        false,
                    )
                    .await
                        && let Some(users) = res
                            .get("data")
                            .and_then(|d| d.get("users"))
                            .and_then(Value::as_array)
                    {
                        for u in users {
                            let uid = u
                                .get("user_id")
                                .and_then(Value::as_str)
                                .map(str::trim)
                                .filter(|s| !s.is_empty());
                            let nm = u
                                .get("name")
                                .and_then(Value::as_str)
                                .map(str::trim)
                                .filter(|s| !s.is_empty());
                            if let (Some(id), Some(name)) = (uid, nm) {
                                resolved.push(json!({
                                    "userId": id,
                                    "name": name,
                                    "kind": "user",
                                }));
                            }
                        }
                    }
                }
            }

            Ok(json!({
                "resolved": resolved,
                "contactUserApiDenied": contact_denied,
            }))
        }
        "users.searchAvatars" => {
            let query_names = collect_unique_strings(payload.get("queryNames"));
            let mut resolved: Vec<Value> = Vec::new();
            for q in query_names {
                let url = format!(
                    "{api_origin}/open-apis/search/v1/user?query={}&page_size=20",
                    urlencoding::encode(&q)
                );
                if let Ok(res) = send_lark_json(
                    http.get(url)
                        .header("authorization", format!("Bearer {access_token}"))
                        .header("accept", "application/json"),
                    false,
                )
                .await
                    && let Some(users) = res
                        .get("data")
                        .and_then(|d| d.get("users"))
                        .and_then(Value::as_array)
                {
                    for u in users {
                        let uid = u
                            .get("open_id")
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty());
                        let av = pick_avatar_url(u.get("avatar"));
                        if let (Some(id), Some(avatar_url)) = (uid, av) {
                            let mut obj = serde_json::Map::new();
                            obj.insert("userId".to_string(), Value::String(id.to_string()));
                            if let Some(nm) = u
                                .get("name")
                                .and_then(Value::as_str)
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                            {
                                obj.insert("name".to_string(), Value::String(nm.to_string()));
                            }
                            obj.insert("avatarUrl".to_string(), Value::String(avatar_url));
                            obj.insert("kind".to_string(), Value::String("user".to_string()));
                            resolved.push(Value::Object(obj));
                        }
                    }
                }
            }
            Ok(json!({ "resolved": resolved }))
        }
        "apps.listCatalog" => {
            let mut apps: Vec<Value> = Vec::new();
            let mut page_token: Option<String> = None;
            for _page in 0..20 {
                let mut url = format!("{api_origin}/open-apis/application/v6/applications?page_size=50&lang=zh_cn");
                if let Some(ref pt) = page_token {
                    url.push_str("&page_token=");
                    url.push_str(&urlencoding::encode(pt));
                }
                match send_lark_json(
                    http.get(url)
                        .header("authorization", format!("Bearer {access_token}"))
                        .header("accept", "application/json"),
                    false,
                )
                .await
                {
                    Ok(res) => {
                        let data = res.get("data");
                        if let Some(arr) = data.and_then(|d| d.get("app_list")).and_then(Value::as_array) {
                            apps.extend(arr.iter().cloned());
                        }
                        let has_more = data
                            .and_then(|d| d.get("has_more"))
                            .and_then(Value::as_bool)
                            .unwrap_or(false);
                        let next_token = data
                            .and_then(|d| d.get("page_token"))
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(ToString::to_string);
                        if !has_more || next_token.is_none() {
                            break;
                        }
                        page_token = next_token;
                    }
                    Err(msg) => {
                        let disabled = msg.contains("99991672") || msg.contains("99991679");
                        return Ok(json!({
                            "apps": [],
                            "disabled": disabled,
                            "failed": true,
                        }));
                    }
                }
            }
            Ok(json!({
                "apps": apps,
                "disabled": false,
                "failed": false,
            }))
        }
        "messages.searchRecent" => {
            let p2p_url = format!("{api_origin}/open-apis/im/v1/messages/search?page_size=50");
            let all_url = format!("{api_origin}/open-apis/im/v1/messages/search?page_size=50");
            let p2p_fut = send_lark_json(
                http.post(p2p_url)
                    .header("authorization", format!("Bearer {access_token}"))
                    .header("accept", "application/json")
                    .json(&json!({ "filter": { "chat_type": "p2p" }, "query": "" })),
                false,
            );
            let all_fut = send_lark_json(
                http.post(all_url)
                    .header("authorization", format!("Bearer {access_token}"))
                    .header("accept", "application/json")
                    .json(&json!({ "query": "" })),
                false,
            );
            let (p2p_res, all_res) = tokio::join!(p2p_fut, all_fut);
            let p2p_items = p2p_res
                .ok()
                .and_then(|v| v.get("data").and_then(|d| d.get("items")).cloned())
                .unwrap_or_else(|| json!([]));
            let all_items = all_res
                .ok()
                .and_then(|v| v.get("data").and_then(|d| d.get("items")).cloned())
                .unwrap_or_else(|| json!([]));
            Ok(json!({
                "p2pItems": p2p_items,
                "allItems": all_items,
            }))
        }
        "messages.getDetail" => {
            let message_id = req_str(payload, "messageId")?;
            let url = format!(
                "{api_origin}/open-apis/im/v1/messages/{}?user_id_type=open_id&card_msg_content_type=raw_card_content",
                urlencoding::encode(message_id)
            );
            let res = send_lark_json(
                http.get(url)
                    .header("authorization", format!("Bearer {access_token}"))
                    .header("accept", "application/json"),
                false,
            )
            .await?;
            let items = res
                .get("data")
                .and_then(|d| d.get("items"))
                .cloned()
                .unwrap_or_else(|| json!([]));
            Ok(json!({ "items": items }))
        }
        "bots.getInfo" => {
            let url = format!("{api_origin}/open-apis/bot/v3/info");
            let res = send_lark_json(
                http.get(url)
                    .header("authorization", format!("Bearer {access_token}"))
                    .header("accept", "application/json"),
                false,
            )
            .await?;
            let bot = res.get("bot");
            let open_id = trim_non_empty(bot.and_then(|b| b.get("open_id")));
            let app_name = trim_non_empty(bot.and_then(|b| b.get("app_name")));
            let avatar_url = trim_non_empty(bot.and_then(|b| b.get("avatar_url")));
            Ok(json!({
                "openId": open_id,
                "appName": app_name,
                "avatarUrl": avatar_url,
            }))
        }
        "users.getSelfInfo" => {
            let url = format!("{api_origin}/open-apis/authen/v1/user_info");
            let res = send_lark_json(
                http.get(url)
                    .header("authorization", format!("Bearer {access_token}"))
                    .header("accept", "application/json"),
                false,
            )
            .await?;
            let data = res.get("data");
            let open_id = trim_non_empty(data.and_then(|d| d.get("open_id")));
            let name = trim_non_empty(data.and_then(|d| d.get("name")));
            let avatar_url = pick_avatar_url(data)
                .or_else(|| pick_avatar_url(data.and_then(|d| d.get("avatar"))));
            Ok(json!({
                "openId": open_id,
                "name": name,
                "avatarUrl": avatar_url,
            }))
        }
        "apps.getBatch" => {
            let app_ids = collect_unique_strings(payload.get("appIds"));
            let mut apps: Vec<Value> = Vec::new();
            let mut denied = false;
            for app_id in app_ids.into_iter().take(10) {
                let url = format!(
                    "{api_origin}/open-apis/application/v6/applications/{}?lang=zh_cn",
                    urlencoding::encode(&app_id)
                );
                match send_lark_json(
                    http.get(url)
                        .header("authorization", format!("Bearer {access_token}"))
                        .header("accept", "application/json"),
                    false,
                )
                .await
                {
                    Ok(res) => {
                        let app = res.get("data").and_then(|d| d.get("app"));
                        let app_name = trim_non_empty(app.and_then(|a| a.get("app_name")));
                        let avatar_url = trim_non_empty(app.and_then(|a| a.get("avatar_url")));
                        if app_name.is_some() || avatar_url.is_some() {
                            apps.push(json!({
                                "appId": app_id,
                                "appName": app_name,
                                "avatarUrl": avatar_url,
                            }));
                        }
                    }
                    Err(msg) => {
                        if msg.contains("99991672") || msg.contains("99991679") {
                            denied = true;
                            break;
                        }
                    }
                }
            }
            Ok(json!({
                "apps": apps,
                "denied": denied,
            }))
        }
        "bots.searchBatch" => {
            let queries = collect_unique_strings(payload.get("queries"));
            let mut bots: Vec<Value> = Vec::new();
            let mut disabled = false;
            for query in queries.into_iter().take(5) {
                let url = format!("{api_origin}/open-apis/bot/v4/bot/search?page_size=20");
                match send_lark_json(
                    http.post(url)
                        .header("authorization", format!("Bearer {access_token}"))
                        .header("accept", "application/json")
                        .json(&json!({ "query": query })),
                    false,
                )
                .await
                {
                    Ok(res) => {
                        let raw_items = res
                            .pointer("/data/items")
                            .and_then(Value::as_array)
                            .or_else(|| res.pointer("/data/bots").and_then(Value::as_array));
                        if let Some(items) = raw_items {
                            for item in items {
                                let parsed_display = match item.get("display_info") {
                                    Some(Value::String(raw)) if !raw.trim().is_empty() => {
                                        serde_json::from_str::<Value>(raw).ok()
                                    }
                                    Some(Value::Object(_)) => item.get("display_info").cloned(),
                                    _ => None,
                                };
                                let open_id = trim_non_empty(item.get("open_id"))
                                    .or_else(|| trim_non_empty(item.get("bot_id")))
                                    .or_else(|| trim_non_empty(item.get("id")));
                                let app_id = trim_non_empty(item.get("app_id"))
                                    .or_else(|| trim_non_empty(item.pointer("/meta_data/app_id")));
                                let name = trim_non_empty(item.get("name"))
                                    .or_else(|| {
                                        trim_non_empty(parsed_display.as_ref().and_then(|d| d.get("name")))
                                    })
                                    .or_else(|| {
                                        trim_non_empty(parsed_display.as_ref().and_then(|d| d.get("title")))
                                    });
                                let is_agent = item
                                    .get("is_agent")
                                    .and_then(Value::as_bool)
                                    .unwrap_or(false)
                                    || item
                                        .pointer("/meta_data/is_agent")
                                        .and_then(Value::as_bool)
                                        .unwrap_or(false);
                                let avatar_url = pick_avatar_url(item.get("avatar"))
                                    .or_else(|| trim_non_empty(item.get("avatar_url")))
                                    .or_else(|| {
                                        pick_avatar_url(parsed_display.as_ref().and_then(|d| d.get("avatar")))
                                    })
                                    .or_else(|| {
                                        trim_non_empty(
                                            parsed_display.as_ref().and_then(|d| d.get("avatar_url")),
                                        )
                                    });
                                bots.push(json!({
                                    "openId": open_id,
                                    "appId": app_id,
                                    "name": name,
                                    "isAgent": is_agent,
                                    "avatarUrl": avatar_url,
                                }));
                            }
                        }
                    }
                    Err(msg) => {
                        if msg.contains("99991679")
                            || msg.contains("99991672")
                            || msg.contains("403")
                            || msg.contains("404")
                        {
                            disabled = true;
                            break;
                        }
                    }
                }
            }
            Ok(json!({
                "bots": bots,
                "disabled": disabled,
            }))
        }
        "messages.latestBatch" => {
            let chat_ids = collect_unique_strings(payload.get("chatIds"));
            let concurrency = payload
                .get("concurrency")
                .and_then(Value::as_u64)
                .unwrap_or(4)
                .clamp(1, 8) as usize;
            let total = chat_ids.len();
            let sem = Arc::new(Semaphore::new(concurrency));
            let mut set = JoinSet::new();
            for (idx, chat_id) in chat_ids.into_iter().enumerate() {
                let http = http.clone();
                let api_origin = api_origin.to_string();
                let access_token = access_token.to_string();
                let sem = Arc::clone(&sem);
                set.spawn(async move {
                    let _permit = sem.acquire_owned().await;
                    let url = format!(
                        "{api_origin}/open-apis/im/v1/messages?container_id_type=chat&container_id={}&sort_type=ByCreateTimeDesc&page_size=1",
                        urlencoding::encode(&chat_id)
                    );
                    let message = send_lark_json(
                        http.get(url)
                            .header("authorization", format!("Bearer {access_token}"))
                            .header("accept", "application/json"),
                        false,
                    )
                    .await
                    .ok()
                    .and_then(|res| {
                        res.pointer("/data/items/0")
                            .filter(|msg| {
                                msg.get("message_id")
                                    .and_then(Value::as_str)
                                    .map(|s| !s.trim().is_empty())
                                    .unwrap_or(false)
                            })
                            .cloned()
                    })
                    .unwrap_or(Value::Null);
                    (idx, chat_id, message)
                });
            }
            let mut ordered: Vec<Option<Value>> = vec![None; total];
            while let Some(joined) = set.join_next().await {
                if let Ok((idx, chat_id, message)) = joined
                    && idx < ordered.len()
                {
                    ordered[idx] = Some(json!({
                        "chatId": chat_id,
                        "message": message,
                    }));
                }
            }
            let items: Vec<Value> = ordered.into_iter().flatten().collect();
            Ok(json!({ "items": items }))
        }
        "messages.pollRecent" => {
            let start_iso = req_str(payload, "startIso")?;
            let end_iso = req_str(payload, "endIso")?;
            let primary_url = format!("{api_origin}/open-apis/im/v1/messages/search?page_size=50");
            let primary = send_lark_json(
                http.post(primary_url)
                    .header("authorization", format!("Bearer {access_token}"))
                    .header("accept", "application/json")
                    .json(&json!({
                        "query": "",
                        "filter": {
                            "time_range": {
                                "start": start_iso,
                                "end": end_iso,
                            }
                        }
                    })),
                false,
            )
            .await;
            let res = match primary {
                Ok(v) => v,
                Err(_) => {
                    let fallback_url =
                        format!("{api_origin}/open-apis/im/v1/messages/search?page_size=30");
                    send_lark_json(
                        http.post(fallback_url)
                            .header("authorization", format!("Bearer {access_token}"))
                            .header("accept", "application/json")
                            .json(&json!({ "query": "" })),
                        false,
                    )
                    .await?
                }
            };
            let items = res
                .pointer("/data/items")
                .cloned()
                .unwrap_or_else(|| json!([]));
            Ok(json!({ "items": items }))
        }
        other => Err(format!("unknown lark directory action: {other}")),
    }
}

fn trim_non_empty(v: Option<&Value>) -> Option<String> {
    v.and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
}

fn pick_avatar_url(av: Option<&Value>) -> Option<String> {
    let av = av?;
    for key in [
        "avatar_url",
        "avatar_240",
        "avatar_72",
        "avatar_middle",
        "avatar_thumb",
        "avatar_640",
        "avatar_big",
        "avatar_origin",
    ] {
        if let Some(s) = av
            .get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(s.to_string());
        }
    }
    None
}

fn collect_unique_strings(v: Option<&Value>) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    if let Some(arr) = v.and_then(Value::as_array) {
        for item in arr {
            if let Some(s) = item.as_str().map(str::trim).filter(|s| !s.is_empty())
                && seen.insert(s.to_string())
            {
                out.push(s.to_string());
            }
        }
    }
    out
}

fn req_str<'a>(v: &'a Value, key: &str) -> Result<&'a str, String> {
    v.get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| format!("missing required string '{key}'"))
}
