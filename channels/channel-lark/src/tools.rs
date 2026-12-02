use std::sync::Arc;

use async_trait::async_trait;
use domain_proto::im::ImIdentityKind;
use llm_gateway::ToolDefinition;
use reqwest::Client;
use serde::Deserialize;
use serde_json::{Value, json};
use tool_runtime::{RuntimeTool, ToolAccess, ToolContext, ToolError, ToolOutcome};

use crate::{
    LarkApiClient,
    cards::{CardTarget, LarkCardClient, build_markdown_card, build_status_card},
    docx::fetch_feishu_doc_content,
    openapi::handle_openapi_action,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadDocxInput {
    doc_type: String,
    token: String,
    url: Option<String>,
}

/// Read-only RuntimeTool that fetches a Lark/Feishu Docx or Wiki node into normalized Markdown.
pub struct LarkReadDocxTool {
    client: Arc<LarkApiClient>,
    api_origin: String,
    connection_id: String,
    identity: ImIdentityKind,
}

impl LarkReadDocxTool {
    pub fn new(
        client: Arc<LarkApiClient>,
        api_origin: impl Into<String>,
        connection_id: impl Into<String>,
        identity: ImIdentityKind,
    ) -> Result<Self, crate::LarkError> {
        Ok(Self {
            client,
            api_origin: api_origin.into().trim_end_matches('/').to_string(),
            connection_id: connection_id.into(),
            identity,
        })
    }
}

#[async_trait]
impl RuntimeTool for LarkReadDocxTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "lark_read_docx".into(),
            description: "Read a Feishu/Lark Docx or Wiki document as structured Markdown.".into(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "doc_type": { "type": "string" },
                    "token": { "type": "string" },
                    "url": { "type": "string" }
                },
                "required": ["doc_type", "token"],
                "additionalProperties": false
            }),
        }
    }

    fn access(&self) -> ToolAccess {
        ToolAccess::ReadOnly
    }

    async fn invoke(&self, _context: &ToolContext, args: Value) -> Result<ToolOutcome, ToolError> {
        let input: ReadDocxInput = serde_json::from_value(args).map_err(|_| ToolError::Invalid)?;
        let token = self
            .client
            .resolve_bearer_token(&self.connection_id, self.identity)
            .await
            .map_err(|err| ToolError::Execution(err.to_string()))?;
        let url = input
            .url
            .unwrap_or_else(|| format!("{}/{}/{}", self.api_origin, input.doc_type, input.token));
        let content = fetch_feishu_doc_content(
            &self.api_origin,
            &token,
            &url,
            Some(&input.doc_type),
            Some(&input.token),
        )
        .await
        .map_err(ToolError::Execution)?;
        serde_json::to_value(content)
            .map(ToolOutcome::value)
            .map_err(|err| ToolError::Execution(err.to_string()))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SendCardInput {
    chat_id: String,
    title: String,
    markdown: String,
    status_badge: Option<String>,
}

/// Mutating RuntimeTool that builds and delivers a CardKit 2.0 interactive card to a Lark chat.
pub struct LarkSendCardTool {
    cards: LarkCardClient,
}

impl LarkSendCardTool {
    pub fn new(cards: LarkCardClient) -> Self {
        Self { cards }
    }
}

#[async_trait]
impl RuntimeTool for LarkSendCardTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "lark_send_card".into(),
            description: "Send an interactive Markdown or status card to a Lark chat.".into(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "chat_id": { "type": "string" },
                    "title": { "type": "string" },
                    "markdown": { "type": "string" },
                    "status_badge": { "type": "string" }
                },
                "required": ["chat_id", "title", "markdown"],
                "additionalProperties": false
            }),
        }
    }

    fn access(&self) -> ToolAccess {
        ToolAccess::Mutating
    }

    async fn invoke(&self, _context: &ToolContext, args: Value) -> Result<ToolOutcome, ToolError> {
        let input: SendCardInput = serde_json::from_value(args).map_err(|_| ToolError::Invalid)?;
        let card_json = match input.status_badge.as_deref() {
            Some(badge) if !badge.trim().is_empty() => {
                build_status_card(&input.title, badge, &input.markdown)
            }
            _ => build_markdown_card(&input.title, &input.markdown, false),
        };
        let card_id = self
            .cards
            .create_card(&card_json)
            .await
            .map_err(|err| ToolError::Execution(err.to_string()))?;
        let message_id = self
            .cards
            .send_card_message(&CardTarget::Chat { chat_id: input.chat_id }, &card_id, None)
            .await
            .map_err(|err| ToolError::Execution(err.to_string()))?;
        Ok(ToolOutcome::value(json!({
            "card_id": card_id,
            "message_id": message_id,
        })))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OpenApiInput {
    action: String,
    payload: Value,
}

/// Mutating RuntimeTool exposing curated Lark/Feishu OpenAPI actions (tasks, base, wiki, approvals).
pub struct LarkOpenApiTool {
    client: Arc<LarkApiClient>,
    http: Client,
    api_origin: String,
    connection_id: String,
    identity: ImIdentityKind,
}

impl LarkOpenApiTool {
    pub fn new(
        client: Arc<LarkApiClient>,
        api_origin: impl Into<String>,
        connection_id: impl Into<String>,
        identity: ImIdentityKind,
    ) -> Result<Self, crate::LarkError> {
        let http = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|err| crate::LarkError::Http(err.to_string()))?;
        Ok(Self {
            client,
            http,
            api_origin: api_origin.into().trim_end_matches('/').to_string(),
            connection_id: connection_id.into(),
            identity,
        })
    }
}

#[async_trait]
impl RuntimeTool for LarkOpenApiTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "lark_openapi_query".into(),
            description: "Execute an approved Feishu/Lark OpenAPI action with structured arguments."
                .into(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "action": { "type": "string" },
                    "payload": { "type": "object" }
                },
                "required": ["action", "payload"],
                "additionalProperties": false
            }),
        }
    }

    fn access(&self) -> ToolAccess {
        ToolAccess::Mutating
    }

    async fn invoke(&self, _context: &ToolContext, args: Value) -> Result<ToolOutcome, ToolError> {
        let mut input: OpenApiInput = serde_json::from_value(args).map_err(|_| ToolError::Invalid)?;
        let token = self
            .client
            .resolve_bearer_token(&self.connection_id, self.identity)
            .await
            .map_err(|err| ToolError::Execution(err.to_string()))?;
        if let Some(map) = input.payload.as_object_mut() {
            map.insert("apiOrigin".into(), json!(self.api_origin));
            map.insert("accessToken".into(), json!(token));
        }
        let data = handle_openapi_action(&self.http, &input.action, &input.payload)
            .await
            .map_err(ToolError::Execution)?;
        Ok(ToolOutcome::value(data))
    }
}
