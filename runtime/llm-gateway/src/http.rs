use agent_protocol::ItemKind;
use async_trait::async_trait;
use futures_util::StreamExt;
use reqwest::{
    Client, Response,
    header::{ACCEPT, AUTHORIZATION, HeaderValue, RETRY_AFTER},
};
use serde_json::{Value, json};
use url::{Host, Url};

use crate::{
    CompletionRequest, CompletionStream, EmbeddingProvider, ProviderAdapter, ProviderError,
    ProviderEvent, ToolDefinition,
    decode::{Decoder, Framer},
};

const MAX_SINGLE_RESPONSE: usize = 2 * 1024 * 1024;

#[derive(Debug, Clone, Copy, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WireFormat {
    Responses,
    MessageBlocks,
    GenerateContent,
    ChatCompletions,
    JsonLines,
}

pub struct Endpoint {
    pub model: String,
    pub completion_url: Url,
    pub catalog_url: Option<Url>,
    pub embedding_url: Option<Url>,
    pub format: WireFormat,
}

pub struct HttpProvider {
    endpoint: Endpoint,
    client: Client,
    credential: Option<HeaderValue>,
}

impl HttpProvider {
    pub fn new(endpoint: Endpoint, credential: Option<HeaderValue>) -> Result<Self, ProviderError> {
        let urls = std::iter::once(&endpoint.completion_url)
            .chain(endpoint.catalog_url.iter())
            .chain(endpoint.embedding_url.iter());
        for url in urls {
            let local = match url.host() {
                Some(Host::Ipv4(ip)) => ip.is_loopback(),
                Some(Host::Ipv6(ip)) => ip.is_loopback(),
                _ => false,
            };
            if !(url.scheme() == "https" || (local && url.scheme() == "http"))
                || url.host().is_none()
                || !url.username().is_empty()
                || url.password().is_some()
                || url.fragment().is_some()
                || url.origin() != endpoint.completion_url.origin()
            {
                return Err(ProviderError::Configuration);
            }
        }
        if endpoint.model.trim().is_empty() {
            return Err(ProviderError::Configuration);
        }
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| ProviderError::Configuration)?;
        let mut provider = Self {
            endpoint,
            client,
            credential,
        };
        if let Some(value) = &mut provider.credential {
            value.set_sensitive(true);
        }
        Ok(provider)
    }

    fn authorized(&self, mut request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        if matches!(self.endpoint.format, WireFormat::MessageBlocks) {
            request = request.header("anthropic-version", "2023-06-01");
        }
        if let Some(value) = &self.credential {
            request = match self.endpoint.format {
                WireFormat::MessageBlocks => request.header("x-api-key", value.clone()),
                WireFormat::GenerateContent => request.header("x-goog-api-key", value.clone()),
                _ => request.header(AUTHORIZATION, value.clone()),
            };
        }
        request
    }
}

fn checked(response: Response) -> Result<Response, ProviderError> {
    if response.status().is_success() {
        return Ok(response);
    }
    let retry_after = response
        .headers()
        .get(RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse().ok())
        .map(std::time::Duration::from_secs);
    Err(ProviderError::Http {
        status: response.status().as_u16(),
        retry_after,
    })
}

async fn bounded_json(response: Response) -> Result<Value, ProviderError> {
    let mut bytes = Vec::new();
    let mut source = checked(response)?.bytes_stream();
    while let Some(chunk) = source.next().await {
        let chunk = chunk.map_err(|_| ProviderError::Transport)?;
        if bytes.len().saturating_add(chunk.len()) > MAX_SINGLE_RESPONSE {
            return Err(ProviderError::Limit);
        }
        bytes.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&bytes).map_err(|_| ProviderError::Protocol)
}

#[async_trait]
impl ProviderAdapter for HttpProvider {
    async fn stream_completion(
        &self,
        request: &CompletionRequest,
    ) -> Result<CompletionStream, ProviderError> {
        let format = self.endpoint.format;
        let body = create_body(format, &self.endpoint.model, request);
        let accept = if matches!(format, WireFormat::JsonLines) {
            "application/x-ndjson"
        } else {
            "text/event-stream"
        };
        let response = self
            .authorized(self.client.post(self.endpoint.completion_url.clone()))
            .header(ACCEPT, accept)
            .json(&body)
            .send()
            .await
            .map_err(|_| ProviderError::Transport)?;
        let mut chunks = checked(response)?.bytes_stream();
        Ok(Box::pin(async_stream::try_stream! {
            let mut framer = Framer::new(matches!(format, WireFormat::JsonLines));
            let mut decoder = Decoder::new(format);
            while let Some(chunk) = chunks.next().await {
                let chunk = chunk.map_err(|_| ProviderError::Transport)?;
                for frame in framer.push(&chunk)? {
                    for event in decoder.push(&frame)? {
                        let end = event == ProviderEvent::End;
                        yield event;
                        if end { return; }
                    }
                }
            }
            if let Some(frame) = framer.finish()? {
                for event in decoder.push(&frame)? {
                    let end = event == ProviderEvent::End;
                    yield event;
                    if end { return; }
                }
            }
            for event in decoder.finish()? {
                yield event;
            }
        }))
    }

    async fn models_catalog(&self) -> Result<Vec<String>, ProviderError> {
        let Some(url) = self.endpoint.catalog_url.clone() else {
            return Ok(vec![self.endpoint.model.clone()]);
        };
        let response = self
            .authorized(self.client.get(url))
            .timeout(std::time::Duration::from_secs(15))
            .send()
            .await
            .map_err(|_| ProviderError::Transport)?;
        let json = bounded_json(response).await?;
        let models = json
            .get("data")
            .or_else(|| json.get("models"))
            .and_then(Value::as_array)
            .ok_or(ProviderError::Protocol)?;
        models
            .iter()
            .map(|item| {
                item.get("id")
                    .or_else(|| item.get("name"))
                    .or_else(|| item.get("model"))
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .ok_or(ProviderError::Protocol)
            })
            .collect()
    }
}

#[async_trait]
impl EmbeddingProvider for HttpProvider {
    async fn embed(&self, input: &[String]) -> Result<Vec<Vec<f32>>, ProviderError> {
        if input.is_empty() {
            return Ok(Vec::new());
        }
        let url = self
            .endpoint
            .embedding_url
            .clone()
            .ok_or(ProviderError::Configuration)?;
        let response = self
            .authorized(self.client.post(url))
            .timeout(std::time::Duration::from_secs(30))
            .json(&json!({"model": self.endpoint.model, "input": input}))
            .send()
            .await
            .map_err(|_| ProviderError::Transport)?;
        let body = bounded_json(response).await?;
        let items = body
            .get("data")
            .and_then(Value::as_array)
            .ok_or(ProviderError::Protocol)?;
        let mut result = vec![None; input.len()];
        for item in items {
            let index = item
                .get("index")
                .and_then(Value::as_u64)
                .and_then(|n| usize::try_from(n).ok())
                .and_then(|i| result.get_mut(i))
                .ok_or(ProviderError::Protocol)?;
            if index.is_some() {
                return Err(ProviderError::Protocol);
            }
            let vector = item
                .get("embedding")
                .and_then(Value::as_array)
                .ok_or(ProviderError::Protocol)?;
            if vector.is_empty() {
                return Err(ProviderError::Protocol);
            }
            *index = Some(
                vector
                    .iter()
                    .map(|value| {
                        value
                            .as_f64()
                            .map(|num| num as f32)
                            .filter(|num| num.is_finite())
                            .ok_or(ProviderError::Protocol)
                    })
                    .collect::<Result<_, _>>()?,
            );
        }
        result
            .into_iter()
            .map(|vector| vector.ok_or(ProviderError::Protocol))
            .collect()
    }
}

fn with_name(tool: &ToolDefinition, key: &str) -> Value {
    json!({"name": tool.name, "description": tool.description, (key): tool.input_schema})
}

fn text_role(item: &ItemKind) -> Option<(&str, &str)> {
    match item {
        ItemKind::UserMessage(text) => Some(("user", text)),
        ItemKind::AssistantMessage(text) => Some(("assistant", text)),
        ItemKind::ContextSummary(text) => Some(("user", text)),
        _ => None,
    }
}

fn create_body(format: WireFormat, model: &str, request: &CompletionRequest) -> Value {
    let history = request.history.iter();
    let tools = request.tools.iter();
    let limit = request.max_output_tokens;
    match format {
        WireFormat::Responses => {
            let mut input = vec![json!({"role": "developer", "content": request.context})];
            input.extend(history.map(|item| match item {
                ItemKind::ToolCall(call) => json!({"type": "function_call", "call_id": call.call_id, "name": call.name, "arguments": call.arguments.to_string()}),
                ItemKind::ToolResult(result) => json!({"type": "function_call_output", "call_id": result.call_id, "output": result.output.to_string()}),
                item => {
                    let (role, text) = text_role(item).unwrap_or_default();
                    json!({"role": role, "content": text})
                }
            }));
            let tools: Vec<_> = tools.map(|tool| json!({"type": "function", "name": tool.name, "description": tool.description, "parameters": tool.input_schema})).collect();
            json!({"model": model, "stream": true, "store": false, "instructions": request.system, "input": input, "tools": tools, "max_output_tokens": limit})
        }
        WireFormat::MessageBlocks => {
            let mut messages = Vec::new();
            for item in history {
                let (role, block) = match item {
                    ItemKind::ToolCall(call) => (
                        "assistant",
                        json!({"type": "tool_use", "id": call.call_id, "name": call.name, "input": call.arguments}),
                    ),
                    ItemKind::ToolResult(result) => (
                        "user",
                        json!({"type": "tool_result", "tool_use_id": result.call_id, "is_error": result.failed, "content": result.output.to_string()}),
                    ),
                    item => {
                        let (role, text) = text_role(item).unwrap_or_default();
                        (role, json!({"type": "text", "text": text}))
                    }
                };
                append_message(&mut messages, role, "content", block);
            }
            let tools: Vec<_> = tools.map(|tool| with_name(tool, "input_schema")).collect();
            json!({"model": model, "stream": true, "max_tokens": limit,
                "system": [{"type": "text", "text": request.system, "cache_control": {"type": "ephemeral"}}, {"type": "text", "text": request.context}],
                "messages": messages, "tools": tools})
        }
        WireFormat::GenerateContent => {
            let mut messages = Vec::new();
            let mut names = std::collections::HashMap::new();
            for item in history {
                let (role, part) = match item {
                    ItemKind::ToolCall(call) => {
                        names.insert(&call.call_id, &call.name);
                        (
                            "model",
                            json!({"functionCall": {"id": call.call_id, "name": call.name, "args": call.arguments}}),
                        )
                    }
                    ItemKind::ToolResult(result) => {
                        let name = names.get(&result.call_id).map_or("", |name| name.as_str());
                        (
                            "user",
                            json!({"functionResponse": {"id": result.call_id, "name": name, "response": {"outcome": result.output, "failed": result.failed}}}),
                        )
                    }
                    item => {
                        let (role, text) = text_role(item).unwrap_or_default();
                        let role = if role == "assistant" { "model" } else { role };
                        (role, json!({"text": text}))
                    }
                };
                append_message(&mut messages, role, "parts", part);
            }
            let declarations: Vec<_> = tools
                .map(|tool| with_name(tool, "parametersJsonSchema"))
                .collect();
            let tools = if declarations.is_empty() {
                Vec::new()
            } else {
                vec![json!({"functionDeclarations": declarations})]
            };
            json!({"systemInstruction": {"parts": [{"text": request.system}, {"text": request.context}]},
              "contents": messages, "tools": tools, "generationConfig": {"maxOutputTokens": limit}})
        }
        WireFormat::ChatCompletions | WireFormat::JsonLines => {
            let native = matches!(format, WireFormat::JsonLines);
            let mut messages = vec![
                json!({"role": "system", "content": request.system}),
                json!({"role": "system", "content": request.context}),
            ];
            let mut names = std::collections::HashMap::new();
            for item in history {
                match item {
                    ItemKind::ToolCall(call) => {
                        names.insert(&call.call_id, &call.name);
                        let arguments = if native {
                            call.arguments.clone()
                        } else {
                            json!(call.arguments.to_string())
                        };
                        let call = json!({"id": call.call_id, "type": "function", "function": {"name": call.name, "arguments": arguments}});
                        append_message(&mut messages, "assistant", "tool_calls", call);
                    }
                    ItemKind::ToolResult(result) => {
                        let message = if native {
                            json!({"role": "tool", "tool_name": names.get(&result.call_id), "content": result.output.to_string()})
                        } else {
                            json!({"role": "tool", "tool_call_id": result.call_id, "content": result.output.to_string()})
                        };
                        messages.push(message);
                    }
                    item => {
                        let (role, text) = text_role(item).unwrap_or_default();
                        messages.push(json!({"role": role, "content": text}));
                    }
                }
            }
            let tools: Vec<_> = tools
                .map(|tool| json!({"type": "function", "function": with_name(tool, "parameters")}))
                .collect();
            let mut result =
                json!({"model": model, "stream": true, "messages": messages, "tools": tools});
            if native {
                result["options"] = json!({"num_predict": limit});
            } else {
                result["max_tokens"] = json!(limit);
                result["stream_options"] = json!({"include_usage": true});
            }
            result
        }
    }
}

fn append_message(messages: &mut Vec<Value>, role: &str, key: &str, part: Value) {
    if let Some(last) = messages.last_mut().filter(|last| last["role"] == role)
        && let Some(parts) = last.get_mut(key).and_then(Value::as_array_mut)
    {
        parts.push(part);
    } else {
        messages.push(json!({"role": role, (key): [part]}));
    }
}
