use crate::oauth::OAuthTokenStore;
use crate::pool::LarkEchoRecorder;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;
use domain_proto::im::{
    FencedCodeSegment, ImChannel, ImConversationMember, ImIdentityKind, ImMentionKind,
    ImMentionTarget, ImSendMessageInput, normalize_lark_code_language, normalize_lark_post_markdown,
    split_fenced_code_segments,
};
use domain_proto::Redactor;

#[derive(Debug, Error)]
pub enum LarkError {
    #[error("blocked outbound secret material: {0}")]
    BlockedSecret(&'static str),
    #[error("lark api error (code={code}): {msg}")]
    Api { code: i64, msg: String },
    #[error("lark http transport error: {0}")]
    Http(String),
    #[error("lark serialization error: {0}")]
    Codec(String),
    #[error("lark io error: {0}")]
    Io(String),
    #[error("lark websocket error: {0}")]
    Ws(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LarkRegionOrigins {
    pub api_origin: String,
    pub accounts_origin: String,
}

impl LarkRegionOrigins {
    pub fn lark() -> Self {
        Self {
            api_origin: "https://open.larksuite.com".to_string(),
            accounts_origin: "https://accounts.larksuite.com".to_string(),
        }
    }

    pub fn feishu() -> Self {
        Self {
            api_origin: "https://open.feishu.cn".to_string(),
            accounts_origin: "https://accounts.feishu.cn".to_string(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LarkSendResult {
    pub message_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WsEndpointInfo {
    pub url: String,
    pub ping_interval_secs: u64,
    pub reconnect_interval_secs: u64,
}

pub struct LarkApiClient {
    http: reqwest::Client,
    origins: LarkRegionOrigins,
    oauth_store: Arc<OAuthTokenStore>,
    echo_recorder: Option<Arc<dyn LarkEchoRecorder>>,
}

impl LarkApiClient {
    pub fn new(
        origins: LarkRegionOrigins,
        oauth_store: Arc<OAuthTokenStore>,
        echo_recorder: Option<Arc<dyn LarkEchoRecorder>>,
    ) -> Result<Self, LarkError> {
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| LarkError::Http(e.to_string()))?;
        Ok(Self {
            http,
            origins,
            oauth_store,
            echo_recorder,
        })
    }

    pub fn format_text_with_mentions(text: &str, mentions: &[ImMentionTarget]) -> String {
        let mut out = text.to_string();
        for m in mentions {
            let tag = match m.kind {
                ImMentionKind::All => "<at user_id=\"all\">所有人</at>".to_string(),
                _ => {
                    let uid = m.user_id.as_deref().unwrap_or("");
                    format!("<at user_id=\"{uid}\">{}</at>", m.display_name)
                }
            };
            let plain_marker = format!("@{}", m.display_name);
            if m.kind == ImMentionKind::All {
                if out.contains("@所有人") {
                    out = out.replace("@所有人", &tag);
                    continue;
                }
                if out.contains("@all") {
                    out = out.replace("@all", &tag);
                    continue;
                }
                if out.contains("@All") {
                    out = out.replace("@All", &tag);
                    continue;
                }
            } else if out.contains(&plain_marker) {
                out = out.replace(&plain_marker, &tag);
                continue;
            }
            if !out.contains(&tag) {
                if out.is_empty() {
                    out = tag;
                } else {
                    out = format!("{tag} {out}");
                }
            }
        }
        out
    }

    pub async fn resolve_bearer_token(
        &self,
        connection_id: &str,
        identity_kind: ImIdentityKind,
    ) -> Result<String, LarkError> {
        match identity_kind {
            ImIdentityKind::User => {
                let api = self.origins.api_origin.clone();
                let http = self.http.clone();
                self.oauth_store
                    .ensure_fresh_user_token(connection_id, move |creds| async move {
                        let refresh_token = creds
                            .user_refresh_token
                            .clone()
                            .filter(|s| !s.is_empty())
                            .ok_or_else(|| LarkError::Api {
                                code: -1,
                                msg: "missing user_refresh_token".to_string(),
                            })?;
                        let url = format!(
                            "{}/open-apis/authen/v2/oauth/token",
                            api.trim_end_matches('/')
                        );
                        let resp = http
                            .post(&url)
                            .json(&json!({
                                "grant_type": "refresh_token",
                                "client_id": creds.app_id,
                                "client_secret": creds.app_secret,
                                "refresh_token": refresh_token,
                            }))
                            .send()
                            .await
                            .map_err(|e| LarkError::Http(e.to_string()))?;
                        let body: Value = resp
                            .json()
                            .await
                            .map_err(|e| LarkError::Codec(e.to_string()))?;
                        let code = body.get("code").and_then(Value::as_i64).unwrap_or(0);
                        if code != 0 {
                            let msg = body
                                .get("error_description")
                                .or_else(|| body.get("msg"))
                                .and_then(Value::as_str)
                                .unwrap_or("oauth refresh failed")
                                .to_string();
                            return Err(LarkError::Api { code, msg });
                        }
                        let data = body.get("data").unwrap_or(&body);
                        let access = data
                            .get("access_token")
                            .and_then(Value::as_str)
                            .ok_or_else(|| {
                                LarkError::Codec("missing access_token in refresh response".to_string())
                            })?
                            .to_string();
                        let next_refresh = data
                            .get("refresh_token")
                            .and_then(Value::as_str)
                            .unwrap_or(&refresh_token)
                            .to_string();
                        let expires_in = data
                            .get("expires_in")
                            .and_then(Value::as_i64)
                            .unwrap_or(7200);
                        Ok((access, next_refresh, now_ms() + expires_in * 1000))
                    })
                    .await
            }
            ImIdentityKind::Bot => {
                let api = self.origins.api_origin.clone();
                let http = self.http.clone();
                self.oauth_store
                    .ensure_fresh_tenant_token(connection_id, move |creds| async move {
                        let url = format!(
                            "{}/open-apis/auth/v3/tenant_access_token/internal",
                            api.trim_end_matches('/')
                        );
                        let resp = http
                            .post(&url)
                            .json(&json!({
                                "app_id": creds.app_id,
                                "app_secret": creds.app_secret,
                            }))
                            .send()
                            .await
                            .map_err(|e| LarkError::Http(e.to_string()))?;
                        let body: Value = resp
                            .json()
                            .await
                            .map_err(|e| LarkError::Codec(e.to_string()))?;
                        let code = body.get("code").and_then(Value::as_i64).unwrap_or(-1);
                        if code != 0 {
                            let msg = body
                                .get("msg")
                                .and_then(Value::as_str)
                                .unwrap_or("tenant_access_token failed")
                                .to_string();
                            return Err(LarkError::Api { code, msg });
                        }
                        let tok = body
                            .get("tenant_access_token")
                            .and_then(Value::as_str)
                            .ok_or_else(|| {
                                LarkError::Codec("missing tenant_access_token".to_string())
                            })?
                            .to_string();
                        let expire = body.get("expire").and_then(Value::as_i64).unwrap_or(7200);
                        Ok((tok, now_ms() + expire * 1000))
                    })
                    .await
            }
        }
    }

    pub async fn fetch_ws_endpoint(
        &self,
        app_id: &str,
        app_secret: &str,
    ) -> Result<WsEndpointInfo, LarkError> {
        let url = format!(
            "{}/callback/ws/endpoint",
            self.origins.api_origin.trim_end_matches('/')
        );
        let resp = self
            .http
            .post(&url)
            .header("locale", "zh")
            .json(&json!({
                "AppID": app_id,
                "AppSecret": app_secret,
            }))
            .send()
            .await
            .map_err(|e| LarkError::Http(e.to_string()))?;
        let body: Value = resp
            .json()
            .await
            .map_err(|e| LarkError::Codec(e.to_string()))?;
        let code = body.get("code").and_then(Value::as_i64).unwrap_or(-1);
        if code != 0 {
            let msg = body
                .get("msg")
                .and_then(Value::as_str)
                .unwrap_or("ws endpoint error")
                .to_string();
            return Err(LarkError::Api { code, msg });
        }
        let data = body
            .get("data")
            .ok_or_else(|| LarkError::Codec("missing ws endpoint data".to_string()))?;
        let ws_url = data
            .get("URL")
            .and_then(Value::as_str)
            .ok_or_else(|| LarkError::Codec("missing ws endpoint URL".to_string()))?
            .to_string();
        let ping_interval = data
            .pointer("/ClientConfig/PingInterval")
            .and_then(Value::as_u64)
            .unwrap_or(120)
            .max(15);
        let reconnect_interval = data
            .pointer("/ClientConfig/ReconnectInterval")
            .and_then(Value::as_u64)
            .unwrap_or(5)
            .clamp(3, 30);
        Ok(WsEndpointInfo {
            url: ws_url,
            ping_interval_secs: ping_interval,
            reconnect_interval_secs: reconnect_interval,
        })
    }

    pub fn format_markdown_with_mentions(text: &str, mentions: &[ImMentionTarget]) -> String {
        if mentions.is_empty() {
            return text.to_string();
        }
        let mut formatted = text.to_string();
        for mention in mentions {
            let needle = format!("@{}", mention.display_name);
            let replacement = match mention.kind {
                ImMentionKind::All => r#"<at id="all"></at>"#.to_string(),
                _ => {
                    if let Some(uid) = mention.user_id.as_deref().filter(|s| !s.is_empty()) {
                        format!(r#"<at id="{uid}"></at>"#)
                    } else {
                        needle.clone()
                    }
                }
            };
            if needle != replacement {
                formatted = formatted.replace(&needle, &replacement);
            }
        }
        formatted
    }

    pub fn build_lark_send_payload(input: &ImSendMessageInput) -> (&'static str, Value) {
        let kind = input.kind.as_deref().unwrap_or("text");
        let title = input
            .title
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());

        if kind == "code" {
            let mut zh_cn = serde_json::Map::new();
            if let Some(t) = title {
                zh_cn.insert("title".to_string(), json!(t));
            }
            zh_cn.insert(
                "content".to_string(),
                json!([[{
                    "tag": "code_block",
                    "language": normalize_lark_code_language(input.code_language.as_deref()),
                    "text": input.text,
                }]]),
            );
            return ("post", json!({ "zh_cn": Value::Object(zh_cn) }));
        }

        if kind == "markdown" {
            let mut rows: Vec<Value> = Vec::new();
            for seg in split_fenced_code_segments(&input.text) {
                match seg {
                    FencedCodeSegment::Code { language, text } => {
                        rows.push(json!([{
                            "tag": "code_block",
                            "language": normalize_lark_code_language(language.as_deref()),
                            "text": text,
                        }]));
                    }
                    FencedCodeSegment::Text(prose) => {
                        let normalized = normalize_lark_post_markdown(&prose);
                        if !normalized.is_empty() {
                            let md_text =
                                Self::format_markdown_with_mentions(&normalized, &input.mentions);
                            rows.push(json!([{ "tag": "md", "text": md_text }]));
                        }
                    }
                }
            }
            if rows.is_empty() {
                rows.push(json!([{ "tag": "text", "text": "" }]));
            }
            let mut zh_cn = serde_json::Map::new();
            if let Some(t) = title {
                zh_cn.insert("title".to_string(), json!(t));
            }
            zh_cn.insert("content".to_string(), Value::Array(rows));
            return ("post", json!({ "zh_cn": Value::Object(zh_cn) }));
        }

        let segments = split_fenced_code_segments(&input.text);
        let has_code = segments
            .iter()
            .any(|seg| matches!(seg, FencedCodeSegment::Code { .. }));
        if kind == "post" || has_code {
            let mut rows: Vec<Value> = Vec::new();
            for seg in segments {
                match seg {
                    FencedCodeSegment::Code { language, text } => {
                        rows.push(json!([{
                            "tag": "code_block",
                            "language": normalize_lark_code_language(language.as_deref()),
                            "text": text,
                        }]));
                    }
                    FencedCodeSegment::Text(prose) => {
                        for line in prose.split('\n') {
                            if line.is_empty() {
                                continue;
                            }
                            let formatted = Self::format_text_with_mentions(line, &input.mentions);
                            rows.push(json!([{ "tag": "text", "text": formatted }]));
                        }
                    }
                }
            }
            if rows.is_empty() {
                rows.push(json!([{ "tag": "text", "text": "" }]));
            }
            let mut zh_cn = serde_json::Map::new();
            if let Some(t) = title {
                zh_cn.insert("title".to_string(), json!(t));
            }
            zh_cn.insert("content".to_string(), Value::Array(rows));
            return ("post", json!({ "zh_cn": Value::Object(zh_cn) }));
        }

        let formatted_text = Self::format_text_with_mentions(&input.text, &input.mentions);
        ("text", json!({ "text": formatted_text }))
    }

    pub async fn send_message(
        &self,
        connection_id: &str,
        identity_kind: ImIdentityKind,
        input: &ImSendMessageInput,
    ) -> Result<LarkSendResult, LarkError> {
        if let Some(secret_kind) = Redactor::detect_high_risk_secret(&input.text) {
            return Err(LarkError::BlockedSecret(secret_kind));
        }
        let token = self
            .resolve_bearer_token(connection_id, identity_kind)
            .await?;
        let (msg_type, content_val) = Self::build_lark_send_payload(input);
        let content_json = serde_json::to_string(&content_val)
            .map_err(|e| LarkError::Codec(e.to_string()))?;
        let (url, payload) = if let Some(reply_id) = &input.reply_to_message_id {
            (
                format!(
                    "{}/open-apis/im/v1/messages/{reply_id}/reply",
                    self.origins.api_origin.trim_end_matches('/')
                ),
                json!({
                    "msg_type": msg_type,
                    "content": content_json,
                    "reply_in_thread": input.thread_id.is_some(),
                }),
            )
        } else {
            (
                format!(
                    "{}/open-apis/im/v1/messages?receive_id_type=chat_id",
                    self.origins.api_origin.trim_end_matches('/')
                ),
                json!({
                    "receive_id": input.conversation_id,
                    "msg_type": msg_type,
                    "content": content_json,
                }),
            )
        };
        let resp = self
            .http
            .post(&url)
            .bearer_auth(&token)
            .json(&payload)
            .send()
            .await
            .map_err(|e| LarkError::Http(e.to_string()))?;
        let body: Value = resp
            .json()
            .await
            .map_err(|e| LarkError::Codec(e.to_string()))?;
        let code = body.get("code").and_then(Value::as_i64).unwrap_or(-1);
        if code != 0 {
            let msg = body
                .get("msg")
                .and_then(Value::as_str)
                .unwrap_or("send_message failed")
                .to_string();
            return Err(LarkError::Api { code, msg });
        }
        let message_id = body
            .pointer("/data/message_id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        if let Some(recorder) = &self.echo_recorder
            && !message_id.is_empty() {
                recorder
                    .record_echo(ImChannel::Lark, connection_id, &message_id)
                    .await;
            }
        Ok(LarkSendResult { message_id })
    }

    pub async fn add_reaction(
        &self,
        connection_id: &str,
        identity_kind: ImIdentityKind,
        message_id: &str,
        emoji_type: &str,
    ) -> Result<String, LarkError> {
        let token = self
            .resolve_bearer_token(connection_id, identity_kind)
            .await?;
        let url = format!(
            "{}/open-apis/im/v1/messages/{message_id}/reactions",
            self.origins.api_origin.trim_end_matches('/')
        );
        let resp = self
            .http
            .post(&url)
            .bearer_auth(&token)
            .json(&json!({ "reaction_type": { "emoji_type": emoji_type } }))
            .send()
            .await
            .map_err(|e| LarkError::Http(e.to_string()))?;
        let body: Value = resp
            .json()
            .await
            .map_err(|e| LarkError::Codec(e.to_string()))?;
        let code = body.get("code").and_then(Value::as_i64).unwrap_or(-1);
        if code != 0 {
            let msg = body
                .get("msg")
                .and_then(Value::as_str)
                .unwrap_or("add_reaction failed")
                .to_string();
            return Err(LarkError::Api { code, msg });
        }
        Ok(body
            .pointer("/data/reaction_id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string())
    }

    pub async fn remove_reaction(
        &self,
        connection_id: &str,
        identity_kind: ImIdentityKind,
        message_id: &str,
        reaction_id: &str,
    ) -> Result<(), LarkError> {
        let token = self
            .resolve_bearer_token(connection_id, identity_kind)
            .await?;
        let url = format!(
            "{}/open-apis/im/v1/messages/{message_id}/reactions/{reaction_id}",
            self.origins.api_origin.trim_end_matches('/')
        );
        let resp = self
            .http
            .delete(&url)
            .bearer_auth(&token)
            .send()
            .await
            .map_err(|e| LarkError::Http(e.to_string()))?;
        let body: Value = resp
            .json()
            .await
            .map_err(|e| LarkError::Codec(e.to_string()))?;
        let code = body.get("code").and_then(Value::as_i64).unwrap_or(-1);
        if code != 0 {
            let msg = body
                .get("msg")
                .and_then(Value::as_str)
                .unwrap_or("remove_reaction failed")
                .to_string();
            return Err(LarkError::Api { code, msg });
        }
        Ok(())
    }

    pub async fn list_conversation_members(
        &self,
        connection_id: &str,
        identity_kind: ImIdentityKind,
        conversation_id: &str,
        is_p2p: bool,
        query: Option<&str>,
    ) -> Result<Vec<ImConversationMember>, LarkError> {
        let token = self
            .resolve_bearer_token(connection_id, identity_kind)
            .await?;
        let url = format!(
            "{}/open-apis/im/v1/chats/{conversation_id}/members?member_id_type=open_id&page_size=100",
            self.origins.api_origin.trim_end_matches('/')
        );
        let resp = self
            .http
            .get(&url)
            .bearer_auth(&token)
            .send()
            .await
            .map_err(|e| LarkError::Http(e.to_string()))?;
        let body: Value = resp
            .json()
            .await
            .map_err(|e| LarkError::Codec(e.to_string()))?;
        let code = body.get("code").and_then(Value::as_i64).unwrap_or(-1);
        if code != 0 {
            let msg = body
                .get("msg")
                .and_then(Value::as_str)
                .unwrap_or("list_members failed")
                .to_string();
            return Err(LarkError::Api { code, msg });
        }
        let mut out = Vec::new();
        if !is_p2p {
            out.push(ImConversationMember {
                id: "all".to_string(),
                display_name: "所有人".to_string(),
                kind: ImMentionKind::All,
                avatar_url: None,
            });
        }
        if let Some(items) = body.pointer("/data/items").and_then(Value::as_array) {
            for item in items {
                let id = item
                    .get("member_id")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let name = item
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or(&id)
                    .to_string();
                let member_type = item.get("member_type").and_then(Value::as_str).unwrap_or("user");
                let kind = if member_type == "app" || member_type == "bot" {
                    ImMentionKind::Bot
                } else {
                    ImMentionKind::User
                };
                out.push(ImConversationMember {
                    id,
                    display_name: name,
                    kind,
                    avatar_url: None,
                });
            }
        }
        if let Some(q) = query.map(|s| s.to_lowercase())
            && !q.is_empty() {
                out.retain(|m| {
                    m.kind == ImMentionKind::All
                        || m.display_name.to_lowercase().contains(&q)
                        || m.id.to_lowercase().contains(&q)
                });
            }
        Ok(out)
    }

    pub async fn recall_message(
        &self,
        connection_id: &str,
        identity_kind: ImIdentityKind,
        message_id: &str,
    ) -> Result<(), LarkError> {
        let token = self
            .resolve_bearer_token(connection_id, identity_kind)
            .await?;
        let url = format!(
            "{}/open-apis/im/v1/messages/{message_id}",
            self.origins.api_origin.trim_end_matches('/')
        );
        let resp = self
            .http
            .delete(&url)
            .bearer_auth(&token)
            .send()
            .await
            .map_err(|e| LarkError::Http(e.to_string()))?;
        let body: Value = resp
            .json()
            .await
            .map_err(|e| LarkError::Codec(e.to_string()))?;
        let code = body.get("code").and_then(Value::as_i64).unwrap_or(-1);
        if code != 0 {
            let msg = body
                .get("msg")
                .and_then(Value::as_str)
                .unwrap_or("recall_message failed")
                .to_string();
            return Err(LarkError::Api { code, msg });
        }
        Ok(())
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_code_block_markdown_and_fenced_post_payloads() {
        let code_input = ImSendMessageInput {
            channel: ImChannel::Lark,
            conversation_id: "oc_1".to_string(),
            text: "fn main() {}".to_string(),
            kind: Some("code".to_string()),
            title: Some("Rust Code".to_string()),
            code_language: Some("rs".to_string()),
            mentions: vec![],
            reply_to_message_id: None,
            thread_id: None,
        };
        let (msg_type, body) = LarkApiClient::build_lark_send_payload(&code_input);
        assert_eq!(msg_type, "post");
        assert_eq!(body.pointer("/zh_cn/title"), Some(&json!("Rust Code")));
        assert_eq!(
            body.pointer("/zh_cn/content/0/0/tag"),
            Some(&json!("code_block"))
        );
        assert_eq!(
            body.pointer("/zh_cn/content/0/0/language"),
            Some(&json!("RUST"))
        );

        let md_input = ImSendMessageInput {
            channel: ImChannel::Lark,
            conversation_id: "oc_1".to_string(),
            text: "# 标题\n正文 @Alice\n```ts\nconst x = 1\n```".to_string(),
            kind: Some("markdown".to_string()),
            title: None,
            code_language: None,
            mentions: vec![ImMentionTarget {
                kind: ImMentionKind::User,
                user_id: Some("ou_alice".to_string()),
                display_name: "Alice".to_string(),
            }],
            reply_to_message_id: None,
            thread_id: None,
        };
        let (md_type, md_body) = LarkApiClient::build_lark_send_payload(&md_input);
        assert_eq!(md_type, "post");
        assert_eq!(md_body.pointer("/zh_cn/content/0/0/tag"), Some(&json!("md")));
        assert!(
            md_body
                .pointer("/zh_cn/content/0/0/text")
                .and_then(Value::as_str)
                .expect("md text")
                .contains("<at id=\"ou_alice\"></at>")
        );
        assert_eq!(
            md_body.pointer("/zh_cn/content/1/0/tag"),
            Some(&json!("code_block"))
        );
        assert_eq!(
            md_body.pointer("/zh_cn/content/1/0/language"),
            Some(&json!("TYPESCRIPT"))
        );
    }
}
