use std::collections::BTreeMap;

use agent_protocol::{TokenUsage, ToolCall};
use serde_json::Value;
use uuid::Uuid;

use crate::{ProviderError, ProviderEvent, WireFormat};

const MAX_FRAME: usize = 512 * 1024;
const MAX_TOOL_ARGS: usize = 128 * 1024;

pub struct Framer {
    json_lines: bool,
    line: Vec<u8>,
    event: Vec<u8>,
}

impl Framer {
    pub fn new(json_lines: bool) -> Self {
        Self {
            json_lines,
            line: Vec::new(),
            event: Vec::new(),
        }
    }

    pub fn push(&mut self, bytes: &[u8]) -> Result<Vec<Vec<u8>>, ProviderError> {
        let mut frames = Vec::new();
        for chunk in bytes.split_inclusive(|byte| *byte == b'\n') {
            if self.line.len().saturating_add(chunk.len()) > MAX_FRAME {
                return Err(ProviderError::Limit);
            }
            self.line.extend_from_slice(chunk);
            if self.line.last() == Some(&b'\n') {
                self.line.pop();
                if let Some(frame) = self.flush_line()? {
                    frames.push(frame);
                }
            }
        }
        Ok(frames)
    }

    fn flush_line(&mut self) -> Result<Option<Vec<u8>>, ProviderError> {
        if self.line.last() == Some(&b'\r') {
            self.line.pop();
        }
        let mut line = std::mem::take(&mut self.line);
        if self.json_lines {
            return Ok((!line.is_empty()).then_some(line));
        }
        if line.is_empty() {
            if self.event.is_empty() {
                return Ok(None);
            }
            self.event.pop();
            return Ok(Some(std::mem::take(&mut self.event)));
        }
        if let Some(payload) = line.strip_prefix(b"data:") {
            let payload = payload.strip_prefix(b" ").unwrap_or(payload);
            if self
                .event
                .len()
                .saturating_add(payload.len())
                .saturating_add(1)
                > MAX_FRAME
            {
                return Err(ProviderError::Limit);
            }
            self.event.extend_from_slice(payload);
            self.event.push(b'\n');
        }
        line.clear();
        self.line = line;
        Ok(None)
    }

    pub fn finish(&mut self) -> Result<Option<Vec<u8>>, ProviderError> {
        if let Some(frame) = self.flush_line()? {
            return Ok(Some(frame));
        }
        if self.event.is_empty() {
            return Ok(None);
        }
        self.event.pop();
        Ok(Some(std::mem::take(&mut self.event)))
    }
}

#[derive(Default)]
struct PendingTool {
    id: String,
    name: String,
    arguments: String,
    initial: Option<Value>,
}

impl PendingTool {
    fn append(&mut self, value: &str) -> Result<(), ProviderError> {
        if self.arguments.len().saturating_add(value.len()) > MAX_TOOL_ARGS {
            return Err(ProviderError::Limit);
        }
        self.arguments.push_str(value);
        Ok(())
    }

    fn finish(self, output: &mut Vec<ProviderEvent>) -> Result<(), ProviderError> {
        if self.name.is_empty() {
            return Err(ProviderError::Protocol);
        }
        let arguments = if self.arguments.trim().is_empty() {
            self.initial.unwrap_or_else(|| serde_json::json!({}))
        } else {
            parse_arguments(&self.arguments)?
        };
        if !arguments.is_object() {
            return Err(ProviderError::Protocol);
        }
        let call_id = if self.id.is_empty() {
            format!("call_{}", Uuid::new_v4().simple())
        } else {
            self.id
        };
        output.push(ProviderEvent::Tool(ToolCall {
            call_id,
            name: self.name,
            arguments,
        }));
        Ok(())
    }
}

fn parse_arguments(text: &str) -> Result<Value, ProviderError> {
    let text = text.trim();
    let text = text
        .strip_prefix("```json")
        .or_else(|| text.strip_prefix("```"))
        .and_then(|inner| inner.strip_suffix("```"))
        .unwrap_or(text)
        .trim();
    serde_json::from_str(text).map_err(|_| ProviderError::Protocol)
}

fn string<'a>(value: &'a Value, key: &str) -> &'a str {
    value[key].as_str().unwrap_or_default()
}

fn num(value: &Value, key: &str) -> u64 {
    value[key].as_u64().unwrap_or_default()
}

fn text(output: &mut Vec<ProviderEvent>, fragment: &str) {
    if !fragment.is_empty() {
        output.push(ProviderEvent::Text(fragment.to_owned()));
    }
}

fn usage(output: &mut Vec<ProviderEvent>, input: u64, cached_input: u64, completion: u64) {
    output.push(ProviderEvent::Usage(TokenUsage {
        input,
        cached_input,
        output: completion,
    }));
}

pub struct Decoder {
    format: WireFormat,
    named: BTreeMap<String, PendingTool>,
    indexed: BTreeMap<u64, PendingTool>,
    finish_hint: bool,
}

impl Decoder {
    pub fn new(format: WireFormat) -> Self {
        Self {
            format,
            named: BTreeMap::new(),
            indexed: BTreeMap::new(),
            finish_hint: false,
        }
    }

    pub fn push(&mut self, frame: &[u8]) -> Result<Vec<ProviderEvent>, ProviderError> {
        let mut output = Vec::new();
        if frame == b"[DONE]" {
            if !matches!(self.format, WireFormat::ChatCompletions) {
                return Err(ProviderError::Protocol);
            }
            self.end(&mut output)?;
            return Ok(output);
        }
        let frame: Value = serde_json::from_slice(frame).map_err(|_| ProviderError::Protocol)?;
        if !frame.is_object() || frame.get("error").is_some() {
            return Err(ProviderError::Protocol);
        }
        match self.format {
            WireFormat::Responses => self.responses(&frame, &mut output)?,
            WireFormat::MessageBlocks => self.blocks(&frame, &mut output)?,
            WireFormat::GenerateContent => self.generate(&frame, &mut output)?,
            WireFormat::ChatCompletions => self.chat(&frame, &mut output)?,
            WireFormat::JsonLines => self.lines(&frame, &mut output)?,
        }
        if self.named.len().saturating_add(self.indexed.len()) > 128 {
            return Err(ProviderError::Limit);
        }
        Ok(output)
    }

    pub fn finish(mut self) -> Result<Vec<ProviderEvent>, ProviderError> {
        if !self.finish_hint {
            return Err(ProviderError::Protocol);
        }
        let mut output = Vec::new();
        self.end(&mut output)?;
        Ok(output)
    }

    fn end(&mut self, output: &mut Vec<ProviderEvent>) -> Result<(), ProviderError> {
        if !self.named.is_empty() {
            return Err(ProviderError::Protocol);
        }
        for (_, tool) in std::mem::take(&mut self.indexed) {
            tool.finish(output)?;
        }
        output.push(ProviderEvent::End);
        Ok(())
    }

    fn responses(
        &mut self,
        frame: &Value,
        output: &mut Vec<ProviderEvent>,
    ) -> Result<(), ProviderError> {
        let item = &frame["item"];
        match string(frame, "type") {
            "response.output_text.delta" => text(output, string(frame, "delta")),
            "response.output_item.added" if item["type"] == "function_call" => {
                self.named.insert(
                    string(item, "id").to_owned(),
                    PendingTool {
                        id: string(item, "call_id").to_owned(),
                        name: string(item, "name").to_owned(),
                        ..Default::default()
                    },
                );
            }
            "response.function_call_arguments.delta" => {
                self.named
                    .get_mut(string(frame, "item_id"))
                    .ok_or(ProviderError::Protocol)?
                    .append(string(frame, "delta"))?;
            }
            "response.output_item.done" if item["type"] == "function_call" => {
                let mut tool =
                    self.named
                        .remove(string(item, "id"))
                        .unwrap_or_else(|| PendingTool {
                            id: string(item, "call_id").to_owned(),
                            name: string(item, "name").to_owned(),
                            ..Default::default()
                        });
                if let Some(arguments) = item["arguments"].as_str().filter(|s| !s.is_empty()) {
                    tool.arguments.clear();
                    tool.append(arguments)?;
                }
                tool.finish(output)?;
            }
            "response.completed" => {
                let data = &frame["response"]["usage"];
                if data.is_object() {
                    usage(
                        output,
                        num(data, "input_tokens"),
                        num(&data["input_tokens_details"], "cached_tokens"),
                        num(data, "output_tokens"),
                    );
                }
                self.end(output)?;
            }
            "response.failed" | "response.incomplete" | "error" => {
                return Err(ProviderError::Protocol);
            }
            _ => {}
        }
        Ok(())
    }

    fn blocks(
        &mut self,
        frame: &Value,
        output: &mut Vec<ProviderEvent>,
    ) -> Result<(), ProviderError> {
        let index = frame["index"].as_u64();
        let block = &frame["content_block"];
        let delta = &frame["delta"];
        match string(frame, "type") {
            "message_start" => {
                let data = &frame["message"]["usage"];
                let cached = num(data, "cache_read_input_tokens");
                let input = num(data, "input_tokens")
                    .saturating_add(cached)
                    .saturating_add(num(data, "cache_creation_input_tokens"));
                usage(output, input, cached, num(data, "output_tokens"));
            }
            "content_block_start" if block["type"] == "tool_use" => {
                self.indexed.insert(
                    index.ok_or(ProviderError::Protocol)?,
                    PendingTool {
                        id: string(block, "id").to_owned(),
                        name: string(block, "name").to_owned(),
                        initial: block.get("input").cloned(),
                        ..Default::default()
                    },
                );
            }
            "content_block_start" if block["type"] == "text" => text(output, string(block, "text")),
            "content_block_delta" if delta["type"] == "text_delta" => {
                text(output, string(delta, "text"))
            }
            "content_block_delta" if delta["type"] == "input_json_delta" => {
                self.indexed
                    .get_mut(&index.ok_or(ProviderError::Protocol)?)
                    .ok_or(ProviderError::Protocol)?
                    .append(string(delta, "partial_json"))?;
            }
            "content_block_stop" => {
                if let Some(tool) = self.indexed.remove(&index.ok_or(ProviderError::Protocol)?) {
                    tool.finish(output)?;
                }
            }
            "message_delta" => {
                if delta["stop_reason"] == "max_tokens" {
                    return Err(ProviderError::Limit);
                }
                let data = &frame["usage"];
                usage(
                    output,
                    num(data, "input_tokens"),
                    num(data, "cache_read_input_tokens"),
                    num(data, "output_tokens"),
                );
            }
            "message_stop" => self.end(output)?,
            "error" => return Err(ProviderError::Protocol),
            _ => {}
        }
        Ok(())
    }

    fn generate(
        &mut self,
        frame: &Value,
        output: &mut Vec<ProviderEvent>,
    ) -> Result<(), ProviderError> {
        let data = &frame["usageMetadata"];
        if data.is_object() {
            usage(
                output,
                num(data, "promptTokenCount"),
                num(data, "cachedContentTokenCount"),
                num(data, "candidatesTokenCount").saturating_add(num(data, "thoughtsTokenCount")),
            );
        }
        let candidate = &frame["candidates"][0];
        if let Some(parts) = candidate["content"]["parts"].as_array() {
            for part in parts {
                if part["thought"] != true {
                    text(output, string(part, "text"));
                }
                if let Some(call) = part.get("functionCall") {
                    PendingTool {
                        id: string(call, "id").to_owned(),
                        name: string(call, "name").to_owned(),
                        initial: call.get("args").cloned(),
                        ..Default::default()
                    }
                    .finish(output)?;
                }
            }
        }
        match candidate["finishReason"].as_str() {
            Some("STOP") => self.finish_hint = true,
            Some("MAX_TOKENS") => return Err(ProviderError::Limit),
            Some(_) => return Err(ProviderError::Protocol),
            None => {}
        }
        if frame["promptFeedback"].get("blockReason").is_some() {
            return Err(ProviderError::Protocol);
        }
        Ok(())
    }

    fn chat(
        &mut self,
        frame: &Value,
        output: &mut Vec<ProviderEvent>,
    ) -> Result<(), ProviderError> {
        let data = &frame["usage"];
        if data.is_object() {
            usage(
                output,
                num(data, "prompt_tokens"),
                num(&data["prompt_tokens_details"], "cached_tokens"),
                num(data, "completion_tokens"),
            );
        }
        let choice = &frame["choices"][0];
        let delta = &choice["delta"];
        text(output, string(delta, "content"));
        if let Some(calls) = delta["tool_calls"].as_array() {
            for call in calls {
                let index = call["index"].as_u64().ok_or(ProviderError::Protocol)?;
                let tool = self.indexed.entry(index).or_default();
                let id = string(call, "id");
                if !id.is_empty() {
                    tool.id = id.to_owned();
                }
                let name = string(&call["function"], "name");
                if !name.is_empty() {
                    tool.name.push_str(name);
                }
                tool.append(string(&call["function"], "arguments"))?;
            }
        }
        match choice["finish_reason"].as_str() {
            Some("stop" | "tool_calls") => self.finish_hint = true,
            Some("length") => return Err(ProviderError::Limit),
            Some(_) => return Err(ProviderError::Protocol),
            None => {}
        }
        Ok(())
    }

    fn lines(
        &mut self,
        frame: &Value,
        output: &mut Vec<ProviderEvent>,
    ) -> Result<(), ProviderError> {
        let message = &frame["message"];
        text(output, string(message, "content"));
        if let Some(calls) = message["tool_calls"].as_array() {
            for call in calls {
                let function = &call["function"];
                PendingTool {
                    id: string(call, "id").to_owned(),
                    name: string(function, "name").to_owned(),
                    initial: function.get("arguments").cloned(),
                    ..Default::default()
                }
                .finish(output)?;
            }
        }
        if frame["done"] == true {
            if frame["done_reason"] == "length" {
                return Err(ProviderError::Limit);
            }
            usage(
                output,
                num(frame, "prompt_eval_count"),
                0,
                num(frame, "eval_count"),
            );
            self.end(output)?;
        }
        Ok(())
    }
}
