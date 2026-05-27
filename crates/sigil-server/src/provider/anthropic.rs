use crate::agent::{Message, Provider, ProviderCall, Role, ToolRequest, ToolSpec};
use crate::provider::openai_format::ProviderFailureKind;
use crate::provider::{ProviderChunk, ProviderFailureError, ToolCallDelta, Usage};
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use futures_util::StreamExt;
use futures_util::stream::BoxStream;
use reqwest::Client;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::time::Duration;

pub const DEFAULT_BASE_URL: &str = "https://api.anthropic.com/v1";
const ANTHROPIC_VERSION: &str = "2023-06-01";
const DEFAULT_MAX_TOKENS: u32 = 1024;

pub struct AnthropicProvider {
    base_url: String,
    api_key: Option<String>,
    client: Client,
    provider_id: String,
}

impl AnthropicProvider {
    pub fn new(base_url: &str, api_key: Option<String>) -> Self {
        Self {
            base_url: base_url.trim_end_matches('/').to_string(),
            api_key,
            client: Client::builder()
                .timeout(Duration::from_secs(180))
                .build()
                .expect("failed to build reqwest client"),
            provider_id: "anthropic".to_string(),
        }
    }

    pub fn with_provider_id(mut self, id: impl Into<String>) -> Self {
        self.provider_id = id.into();
        self
    }

    fn api_key(&self) -> Result<&str> {
        self.api_key
            .as_deref()
            .filter(|value| !value.is_empty())
            .ok_or_else(|| anyhow!("missing API key for provider {}", self.provider_id))
    }

    fn messages_url(&self) -> String {
        format!("{}/messages", self.base_url)
    }

    fn classify_response_error(
        &self,
        status: reqwest::StatusCode,
        body: &str,
        retry_after: Option<&str>,
        model: &str,
    ) -> anyhow::Error {
        let message = anthropic_error_message(body).unwrap_or_else(|| body.to_string());
        let body_val: Value = serde_json::from_str(body).unwrap_or(Value::Null);
        let error_type = body_val["error"]["type"].as_str().unwrap_or("");

        let status_u16 = status.as_u16();

        match status_u16 {
            401 | 403 => {
                return anyhow::Error::new(ProviderFailureError {
                    provider_id: self.provider_id.clone(),
                    model: model.to_string(),
                    kind: ProviderFailureKind::AuthFailed(status_u16),
                    message,
                });
            }
            402 => {
                return anyhow::Error::new(ProviderFailureError {
                    provider_id: self.provider_id.clone(),
                    model: model.to_string(),
                    kind: ProviderFailureKind::BillingError,
                    message,
                });
            }
            429 => {
                let retry_after_secs = retry_after.and_then(|s| s.parse::<u64>().ok());
                return anyhow::Error::new(ProviderFailureError {
                    provider_id: self.provider_id.clone(),
                    model: model.to_string(),
                    kind: ProviderFailureKind::RateLimited { retry_after_secs },
                    message,
                });
            }
            404 => {
                let msg_lower = message.to_lowercase();
                if msg_lower.contains("model") || msg_lower.contains("not found") {
                    return anyhow::Error::new(ProviderFailureError {
                        provider_id: self.provider_id.clone(),
                        model: model.to_string(),
                        kind: ProviderFailureKind::ModelNotFound,
                        message,
                    });
                }
            }
            500 | 502 | 503 => {
                return anyhow::Error::new(ProviderFailureError {
                    provider_id: self.provider_id.clone(),
                    model: model.to_string(),
                    kind: ProviderFailureKind::Unavailable,
                    message,
                });
            }
            _ => {}
        }

        if status == reqwest::StatusCode::BAD_REQUEST
            && (error_type == "invalid_request_error" || error_type == "validation_error")
            && (message.to_lowercase().contains("prompt is too long")
                || message.to_lowercase().contains("context"))
        {
            return anyhow::Error::new(ProviderFailureError {
                provider_id: self.provider_id.clone(),
                model: model.to_string(),
                kind: ProviderFailureKind::ContextOverflow {
                    requested_tokens: None,
                    limit_tokens: None,
                },
                message,
            });
        }

        anyhow!("provider error {}: {}", status_u16, message)
    }
}

#[async_trait]
impl Provider for AnthropicProvider {
    async fn complete(&self, call: ProviderCall) -> Result<Message> {
        let api_key = self.api_key()?;
        let body = build_messages_request(&call, false);
        let response = self
            .client
            .post(self.messages_url())
            .header("x-api-key", api_key)
            .header("anthropic-version", ANTHROPIC_VERSION)
            .header("content-type", "application/json")
            .json(&body)
            .send()
            .await?;

        if !response.status().is_success() {
            let status = response.status();
            let retry_after = response
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok())
                .map(String::from);
            let body = response.text().await.unwrap_or_default();
            return Err(self.classify_response_error(
                status,
                &body,
                retry_after.as_deref(),
                &call.model,
            ));
        }

        let value: Value = response.json().await?;
        parse_messages_response(&value)
    }

    async fn stream(
        &self,
        call: ProviderCall,
    ) -> Result<BoxStream<'static, Result<ProviderChunk>>> {
        let api_key = self.api_key()?;
        let body = build_messages_request(&call, true);
        let response = self
            .client
            .post(self.messages_url())
            .header("x-api-key", api_key)
            .header("anthropic-version", ANTHROPIC_VERSION)
            .header("content-type", "application/json")
            .json(&body)
            .send()
            .await?;

        if !response.status().is_success() {
            let status = response.status();
            let retry_after = response
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok())
                .map(String::from);
            let body = response.text().await.unwrap_or_default();
            return Err(self.classify_response_error(
                status,
                &body,
                retry_after.as_deref(),
                &call.model,
            ));
        }

        let bytes_stream = response.bytes_stream();
        let line_stream = bytes_stream_to_lines(bytes_stream);
        let chunk_stream = line_stream
            .scan(ToolIndexRemapper::default(), |remapper, line_result| {
                let next = match line_result {
                    Ok(line) => match parse_sse_chunk(&line) {
                        Ok(Some(chunk)) => {
                            Some(Ok::<ProviderChunk, anyhow::Error>(remapper.remap(chunk)))
                        }
                        Ok(None) => None,
                        Err(error) => Some(Err::<ProviderChunk, anyhow::Error>(error)),
                    },
                    Err(error) => Some(Err::<ProviderChunk, anyhow::Error>(error)),
                };
                futures_util::future::ready(Some(next))
            })
            .filter_map(futures_util::future::ready);

        Ok(chunk_stream.boxed())
    }
}

pub fn build_messages_request(call: &ProviderCall, stream: bool) -> Value {
    let mut system_parts = Vec::new();
    let mut messages = Vec::new();

    for message in &call.messages {
        match message.role {
            Role::System => {
                if !message.content.is_empty() {
                    system_parts.push(message.content.clone());
                }
            }
            Role::User => messages.push(anthropic_text_message("user", &message.content)),
            Role::Assistant => messages.push(anthropic_assistant_message(
                &message.content,
                &message.tool_calls,
            )),
            Role::Tool => messages.push(anthropic_tool_result_message(message)),
        }
    }

    let mut body = json!({
        "model": call.model,
        "max_tokens": DEFAULT_MAX_TOKENS,
        "messages": messages,
    });

    if !system_parts.is_empty() {
        body["system"] = Value::String(system_parts.join("\n\n"));
    }
    if stream {
        body["stream"] = Value::Bool(true);
    }
    if !call.tools.is_empty() {
        body["tools"] = Value::Array(call.tools.iter().map(anthropic_tool_spec).collect());
    }
    body
}

pub fn parse_messages_response(value: &Value) -> Result<Message> {
    let mut content = String::new();
    let mut tool_calls = Vec::new();

    for block in value["content"].as_array().into_iter().flatten() {
        match block["type"].as_str() {
            Some("text") => {
                if let Some(text) = block["text"].as_str() {
                    content.push_str(text);
                }
            }
            Some("tool_use") => {
                let name = block["name"]
                    .as_str()
                    .ok_or_else(|| anyhow!("anthropic tool_use block missing name"))?;
                let call_id = block["id"].as_str().unwrap_or("").to_string();
                let args = block.get("input").cloned().unwrap_or(Value::Null);
                tool_calls.push(ToolRequest {
                    call_id,
                    name: name.to_string(),
                    args,
                });
            }
            _ => {}
        }
    }

    Ok(Message::assistant(content, tool_calls))
}

pub fn parse_sse_chunk(line: &str) -> Result<Option<ProviderChunk>> {
    let trimmed = line.trim();
    if trimmed.is_empty() || trimmed.starts_with("event:") || trimmed.starts_with(":") {
        return Ok(None);
    }
    let Some(data_str) = trimmed.strip_prefix("data:") else {
        return Ok(None);
    };
    let data_str = data_str.trim();
    if data_str.is_empty() {
        return Ok(None);
    }

    let value: Value = serde_json::from_str(data_str)?;
    let event_type = value["type"].as_str().unwrap_or("");

    match event_type {
        "content_block_start" => {
            let block = &value["content_block"];
            if block["type"].as_str() == Some("tool_use") {
                return Ok(Some(ProviderChunk {
                    delta: None,
                    tool_call_delta: Some(ToolCallDelta {
                        index: value["index"].as_u64().unwrap_or(0) as u32,
                        id: block["id"].as_str().map(String::from),
                        name: block["name"].as_str().map(String::from),
                        arguments: block.get("input").and_then(non_empty_tool_input_json),
                    }),
                    finish_reason: None,
                    usage: None,
                }));
            }
            Ok(None)
        }
        "content_block_delta" => match value["delta"]["type"].as_str() {
            Some("text_delta") => Ok(Some(ProviderChunk {
                delta: value["delta"]["text"].as_str().map(String::from),
                tool_call_delta: None,
                finish_reason: None,
                usage: None,
            })),
            Some("input_json_delta") => Ok(Some(ProviderChunk {
                delta: None,
                tool_call_delta: Some(ToolCallDelta {
                    index: value["index"].as_u64().unwrap_or(0) as u32,
                    id: None,
                    name: None,
                    arguments: value["delta"]["partial_json"].as_str().map(String::from),
                }),
                finish_reason: None,
                usage: None,
            })),
            _ => Ok(None),
        },
        "message_delta" => Ok(Some(ProviderChunk {
            delta: None,
            tool_call_delta: None,
            finish_reason: value["delta"]["stop_reason"].as_str().map(String::from),
            usage: parse_usage(&value),
        })),
        "message_stop" => Ok(Some(ProviderChunk {
            delta: None,
            tool_call_delta: None,
            finish_reason: Some("stop".to_string()),
            usage: parse_usage(&value),
        })),
        _ => Ok(None),
    }
}

fn parse_usage(value: &Value) -> Option<Usage> {
    let usage = value.get("usage")?;
    let prompt_tokens = usage.get("input_tokens")?.as_u64()? as u32;
    let completion_tokens = usage.get("output_tokens")?.as_u64()? as u32;
    Some(Usage {
        prompt_tokens,
        completion_tokens,
    })
}

fn non_empty_tool_input_json(value: &Value) -> Option<String> {
    match value {
        Value::Null => None,
        Value::Object(map) if map.is_empty() => None,
        Value::Array(items) if items.is_empty() => None,
        Value::String(text) if text.is_empty() => None,
        other => Some(other.to_string()),
    }
}

fn anthropic_text_message(role: &str, content: &str) -> Value {
    json!({
        "role": role,
        "content": [{
            "type": "text",
            "text": content,
        }],
    })
}

fn anthropic_assistant_message(content: &str, tool_calls: &[ToolRequest]) -> Value {
    let mut blocks = Vec::new();
    if !content.is_empty() {
        blocks.push(json!({
            "type": "text",
            "text": content,
        }));
    }
    for tool_call in tool_calls {
        blocks.push(json!({
            "type": "tool_use",
            "id": tool_call.call_id,
            "name": tool_call.name,
            "input": tool_call.args,
        }));
    }
    json!({
        "role": "assistant",
        "content": blocks,
    })
}

fn anthropic_tool_result_message(message: &Message) -> Value {
    json!({
        "role": "user",
        "content": [{
            "type": "tool_result",
            "tool_use_id": message.tool_call_id.clone().unwrap_or_default(),
            "content": [{
                "type": "text",
                "text": message.content,
            }],
        }],
    })
}

fn anthropic_tool_spec(tool: &ToolSpec) -> Value {
    json!({
        "name": tool.name,
        "description": tool.description,
        "input_schema": tool.parameters,
    })
}

fn anthropic_error_message(body: &str) -> Option<String> {
    let value: Value = serde_json::from_str(body).ok()?;
    value["error"]["message"]
        .as_str()
        .map(ToString::to_string)
        .or_else(|| value["message"].as_str().map(ToString::to_string))
}

#[derive(Default)]
struct ToolIndexRemapper {
    raw_to_dense: HashMap<u32, u32>,
    next_dense: u32,
}

impl ToolIndexRemapper {
    fn remap(&mut self, mut chunk: ProviderChunk) -> ProviderChunk {
        let Some(tool_delta) = chunk.tool_call_delta.as_mut() else {
            return chunk;
        };
        let raw_index = tool_delta.index;
        let dense_index = if let Some(existing) = self.raw_to_dense.get(&raw_index).copied() {
            existing
        } else if tool_delta.id.is_some() || tool_delta.name.is_some() {
            let dense = self.next_dense;
            self.next_dense += 1;
            self.raw_to_dense.insert(raw_index, dense);
            dense
        } else {
            chunk.tool_call_delta = None;
            return chunk;
        };
        tool_delta.index = dense_index;
        chunk
    }
}

fn bytes_stream_to_lines<S, E>(
    stream: S,
) -> impl futures_util::Stream<Item = std::result::Result<String, anyhow::Error>>
where
    S: futures_util::Stream<Item = std::result::Result<axum::body::Bytes, E>> + Unpin,
    E: std::fmt::Display,
{
    futures_util::stream::unfold(
        (stream, Vec::<u8>::new()),
        |(mut stream, mut buffer)| async move {
            loop {
                if let Some(pos) = buffer.iter().position(|&b| b == b'\n') {
                    let mut line_bytes = buffer.split_off(pos + 1);
                    std::mem::swap(&mut buffer, &mut line_bytes);
                    let mut line = String::from_utf8_lossy(&line_bytes).into_owned();
                    if line.ends_with('\n') {
                        line.pop();
                    }
                    if line.ends_with('\r') {
                        line.pop();
                    }
                    return Some((Ok(line), (stream, buffer)));
                }
                match stream.next().await {
                    Some(Ok(bytes)) => buffer.extend_from_slice(&bytes),
                    Some(Err(error)) => {
                        return Some((Err(anyhow!("stream error: {error}")), (stream, buffer)));
                    }
                    None => {
                        if !buffer.is_empty() {
                            let line_bytes = std::mem::take(&mut buffer);
                            let mut line = String::from_utf8_lossy(&line_bytes).into_owned();
                            if line.ends_with('\n') {
                                line.pop();
                            }
                            if line.ends_with('\r') {
                                line.pop();
                            }
                            return Some((Ok(line), (stream, buffer)));
                        }
                        return None;
                    }
                }
            }
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::{Message, ProviderCall, ToolSpec};
    use crate::provider::{ProviderRecord, ProviderRegistry};

    #[test]
    fn request_maps_system_user_tool_results_and_tools() {
        let call = ProviderCall {
            model: "claude-3-5-sonnet-latest".to_string(),
            messages: vec![
                Message::system("Be concise"),
                Message::user("Hello"),
                Message::assistant(
                    "Working",
                    vec![ToolRequest {
                        call_id: "tool-1".to_string(),
                        name: "list_files".to_string(),
                        args: json!({ "path": "/tmp" }),
                    }],
                ),
                Message::tool_result("tool-1", "done"),
            ],
            tools: vec![ToolSpec {
                name: "list_files".to_string(),
                description: "List files in a directory".to_string(),
                parameters: json!({
                    "type": "object",
                    "properties": {
                        "path": { "type": "string" }
                    },
                    "required": ["path"]
                }),
            }],
        };

        let body = build_messages_request(&call, false);
        assert_eq!(body["model"], "claude-3-5-sonnet-latest");
        assert_eq!(body["system"], "Be concise");
        assert_eq!(body["max_tokens"], DEFAULT_MAX_TOKENS);
        assert_eq!(body["tools"][0]["name"], "list_files");
        assert_eq!(body["tools"][0]["description"], "List files in a directory");
        assert_eq!(body["tools"][0]["input_schema"]["required"][0], "path");
        let messages = body["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 3);
        assert_eq!(messages[0]["role"], "user");
        assert_eq!(messages[0]["content"][0]["text"], "Hello");
        assert_eq!(messages[1]["role"], "assistant");
        assert_eq!(messages[1]["content"][0]["text"], "Working");
        assert_eq!(messages[1]["content"][1]["type"], "tool_use");
        assert_eq!(messages[1]["content"][1]["id"], "tool-1");
        assert_eq!(messages[1]["content"][1]["name"], "list_files");
        assert_eq!(messages[1]["content"][1]["input"]["path"], "/tmp");
        assert_eq!(messages[2]["role"], "user");
        assert_eq!(messages[2]["content"][0]["type"], "tool_result");
        assert_eq!(messages[2]["content"][0]["tool_use_id"], "tool-1");
        assert_eq!(messages[2]["content"][0]["content"][0]["text"], "done");
    }

    #[test]
    fn non_streaming_response_parses_text_and_tool_use() -> Result<()> {
        let value = json!({
            "content": [
                {"type": "text", "text": "Hello"},
                {
                    "type": "tool_use",
                    "id": "toolu_123",
                    "name": "read_file",
                    "input": { "path": "/tmp/demo.txt" }
                },
                {"type": "text", "text": " world"}
            ]
        });
        let message = parse_messages_response(&value)?;
        assert_eq!(message.role, Role::Assistant);
        assert_eq!(message.content, "Hello world");
        assert_eq!(message.tool_calls.len(), 1);
        assert_eq!(message.tool_calls[0].call_id, "toolu_123");
        assert_eq!(message.tool_calls[0].name, "read_file");
        assert_eq!(message.tool_calls[0].args["path"], "/tmp/demo.txt");
        Ok(())
    }

    #[test]
    fn sse_text_delta_parses() -> Result<()> {
        let chunk = parse_sse_chunk(
            "data: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"Hello\"}}",
        )?
        .expect("expected chunk");
        assert_eq!(chunk.delta, Some("Hello".to_string()));
        assert_eq!(chunk.finish_reason, None);
        Ok(())
    }

    #[test]
    fn sse_tool_use_events_produce_tool_call_deltas() -> Result<()> {
        let start = parse_sse_chunk(
            "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_123\",\"name\":\"read_file\",\"input\":{}}}",
        )?
        .expect("expected start chunk");
        let start_delta = start.tool_call_delta.expect("expected tool delta");
        assert_eq!(start_delta.index, 0);
        assert_eq!(start_delta.id.as_deref(), Some("toolu_123"));
        assert_eq!(start_delta.name.as_deref(), Some("read_file"));
        assert_eq!(start_delta.arguments, None);

        let delta = parse_sse_chunk(
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"path\\\":\\\"/tmp/demo.txt\\\"}\"}}",
        )?
        .expect("expected delta chunk");
        let tool_delta = delta.tool_call_delta.expect("expected tool delta");
        assert_eq!(tool_delta.index, 0);
        assert_eq!(
            tool_delta.arguments.as_deref(),
            Some("{\"path\":\"/tmp/demo.txt\"}")
        );
        Ok(())
    }

    #[test]
    fn stream_remaps_raw_text_then_tool_index_to_dense_tool_slot() -> Result<()> {
        let mut remapper = ToolIndexRemapper::default();

        let text = remapper.remap(
            parse_sse_chunk(
                "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"Thinking...\"}}",
            )?
            .expect("expected text chunk"),
        );
        assert_eq!(text.delta.as_deref(), Some("Thinking..."));
        assert!(text.tool_call_delta.is_none());

        let start = remapper.remap(
            parse_sse_chunk(
                "data: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_123\",\"name\":\"read_file\",\"input\":{}}}",
            )?
            .expect("expected tool start chunk"),
        );
        let start_delta = start.tool_call_delta.expect("expected tool delta");
        assert_eq!(start_delta.index, 0);
        assert_eq!(start_delta.id.as_deref(), Some("toolu_123"));
        assert_eq!(start_delta.name.as_deref(), Some("read_file"));

        let delta = remapper.remap(
            parse_sse_chunk(
                "data: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"path\\\":\\\"/tmp/demo.txt\\\"}\"}}",
            )?
            .expect("expected tool delta chunk"),
        );
        let tool_delta = delta.tool_call_delta.expect("expected tool delta");
        assert_eq!(tool_delta.index, 0);
        assert_eq!(
            tool_delta.arguments.as_deref(),
            Some("{\"path\":\"/tmp/demo.txt\"}")
        );
        Ok(())
    }

    #[test]
    fn stream_remaps_multiple_offset_tool_blocks_to_dense_indexes() -> Result<()> {
        let mut remapper = ToolIndexRemapper::default();

        let first = remapper.remap(
            parse_sse_chunk(
                "data: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_1\",\"name\":\"read_file\",\"input\":{}}}",
            )?
            .expect("expected first tool start"),
        );
        assert_eq!(first.tool_call_delta.expect("expected tool delta").index, 0);

        let second = remapper.remap(
            parse_sse_chunk(
                "data: {\"type\":\"content_block_start\",\"index\":2,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_2\",\"name\":\"list_files\",\"input\":{}}}",
            )?
            .expect("expected second tool start"),
        );
        assert_eq!(
            second.tool_call_delta.expect("expected tool delta").index,
            1
        );

        let second_delta = remapper.remap(
            parse_sse_chunk(
                "data: {\"type\":\"content_block_delta\",\"index\":2,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"path\\\":\\\"/tmp\\\"}\"}}",
            )?
            .expect("expected second tool delta"),
        );
        assert_eq!(
            second_delta
                .tool_call_delta
                .expect("expected tool delta")
                .index,
            1
        );
        Ok(())
    }

    #[test]
    fn non_2xx_error_does_not_include_api_key() {
        let provider = AnthropicProvider::new(DEFAULT_BASE_URL, Some("sk-secret-key".to_string()));
        let error = provider.classify_response_error(
            reqwest::StatusCode::BAD_REQUEST,
            r#"{"error":{"message":"bad request"}}"#,
            None,
            "claude-3-5-sonnet",
        );
        let message = error.to_string();
        assert!(message.contains("provider error 400: bad request"));
        assert!(!message.contains("sk-secret-key"));
    }

    #[tokio::test]
    async fn registry_builds_anthropic_kind() -> Result<()> {
        let registry = ProviderRegistry::new();
        let record = ProviderRecord {
            id: "my-anthropic".to_string(),
            kind: "anthropic".to_string(),
            base_url: None,
            model: Some("claude-3-5-haiku-latest".to_string()),
            secret_ref: None,
            api_key: None,
        };
        let provider = registry.build_from_record(&record)?;
        let error = provider
            .complete(ProviderCall {
                model: "claude-3-5-haiku-latest".to_string(),
                messages: vec![Message::user("hello")],
                tools: vec![],
            })
            .await
            .expect_err("expected missing API key error before network call");
        assert!(error.to_string().contains("missing API key"));
        Ok(())
    }
}
