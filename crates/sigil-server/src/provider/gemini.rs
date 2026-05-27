use crate::agent::{Message, Provider, ProviderCall, Role, ToolRequest, ToolSpec};
use crate::provider::openai_format::ProviderFailureKind;
use crate::provider::{ProviderChunk, ProviderFailureError, ToolCallDelta, Usage};
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use futures_util::StreamExt;
use futures_util::stream::BoxStream;
use reqwest::Client;
use serde_json::{Value, json};
use std::time::Duration;

pub(crate) const DEFAULT_BASE_URL: &str = "https://generativelanguage.googleapis.com/v1beta";

pub struct GeminiProvider {
    base_url: String,
    api_key: Option<String>,
    client: Client,
    provider_id: String,
}

impl GeminiProvider {
    pub fn new(base_url: &str, api_key: Option<String>) -> Self {
        Self {
            base_url: base_url.trim_end_matches('/').to_string(),
            api_key,
            client: Client::builder()
                .timeout(Duration::from_secs(180))
                .build()
                .expect("failed to build reqwest client"),
            provider_id: "gemini".to_string(),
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

    fn complete_url(&self, model: &str) -> String {
        format!("{}/models/{}:generateContent", self.base_url, model)
    }

    fn stream_url(&self, model: &str) -> String {
        format!(
            "{}/models/{}:streamGenerateContent?alt=sse",
            self.base_url, model
        )
    }

    fn classify_response_error(
        &self,
        status: reqwest::StatusCode,
        body: &str,
        retry_after: Option<&str>,
        model: &str,
    ) -> anyhow::Error {
        let message = gemini_error_message(body).unwrap_or_else(|| body.to_string());
        let body_val: Value = serde_json::from_str(body).unwrap_or(Value::Null);
        let error_status = body_val["error"]["status"].as_str().unwrap_or("");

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
            && error_status == "INVALID_ARGUMENT"
            && (message.to_lowercase().contains("context")
                || message.to_lowercase().contains("token")
                || message.to_lowercase().contains("too long")
                || message.to_lowercase().contains("maximum input"))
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
impl Provider for GeminiProvider {
    async fn complete(&self, call: ProviderCall) -> Result<Message> {
        let api_key = self.api_key()?;
        let response = self
            .client
            .post(self.complete_url(&call.model))
            .header("x-goog-api-key", api_key)
            .header("content-type", "application/json")
            .json(&build_generate_content_request(&call))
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
        parse_generate_content_response(&value)
    }

    async fn stream(
        &self,
        call: ProviderCall,
    ) -> Result<BoxStream<'static, Result<ProviderChunk>>> {
        let api_key = self.api_key()?;
        let response = self
            .client
            .post(self.stream_url(&call.model))
            .header("x-goog-api-key", api_key)
            .header("content-type", "application/json")
            .json(&build_generate_content_request(&call))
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
        let chunk_stream = line_stream.filter_map(|line_result| async move {
            match line_result {
                Ok(line) => match parse_stream_chunk(&line) {
                    Ok(Some(chunk)) => Some(Ok::<ProviderChunk, anyhow::Error>(chunk)),
                    Ok(None) => None,
                    Err(error) => Some(Err::<ProviderChunk, anyhow::Error>(error)),
                },
                Err(error) => Some(Err::<ProviderChunk, anyhow::Error>(error)),
            }
        });

        Ok(chunk_stream.boxed())
    }
}

pub fn build_generate_content_request(call: &ProviderCall) -> Value {
    let mut system_parts = Vec::new();
    let mut contents = Vec::new();
    let mut known_tool_names = std::collections::HashMap::<String, String>::new();

    for message in &call.messages {
        match message.role {
            Role::System => {
                if !message.content.is_empty() {
                    system_parts.push(message.content.clone());
                }
            }
            Role::User => contents.push(gemini_text_content("user", &message.content)),
            Role::Assistant => {
                contents.push(gemini_assistant_content(message));
                for tool_call in &message.tool_calls {
                    if !tool_call.call_id.is_empty() && !tool_call.name.is_empty() {
                        known_tool_names.insert(tool_call.call_id.clone(), tool_call.name.clone());
                    }
                }
            }
            Role::Tool => contents.push(gemini_tool_result_content(message, &known_tool_names)),
        }
    }

    let mut body = json!({
        "contents": contents,
    });

    if !system_parts.is_empty() {
        body["systemInstruction"] = json!({
            "parts": [{ "text": system_parts.join("\n\n") }]
        });
    }

    if !call.tools.is_empty() {
        body["tools"] = json!([
            {
                "functionDeclarations": call
                    .tools
                    .iter()
                    .map(gemini_function_declaration)
                    .collect::<Vec<_>>()
            }
        ]);
    }

    body
}

pub fn parse_generate_content_response(value: &Value) -> Result<Message> {
    let mut content = String::new();
    let mut tool_calls = Vec::new();

    for (index, part) in candidate_parts(value).into_iter().enumerate() {
        if let Some(text) = part.get("text").and_then(Value::as_str) {
            content.push_str(text);
        }
        if let Some(function_call) = part.get("functionCall") {
            let Some(name) = function_call.get("name").and_then(Value::as_str) else {
                continue;
            };
            let args = function_call
                .get("args")
                .cloned()
                .unwrap_or(Value::Object(Default::default()));
            tool_calls.push(ToolRequest {
                call_id: gemini_tool_call_id(index, name),
                name: name.to_string(),
                args,
            });
        }
    }

    Ok(Message::assistant(content, tool_calls))
}

pub fn parse_stream_chunk(line: &str) -> Result<Option<ProviderChunk>> {
    let trimmed = line.trim();
    if trimmed.is_empty() || trimmed.starts_with(':') || trimmed.starts_with("event:") {
        return Ok(None);
    }
    let Some(data_str) = trimmed.strip_prefix("data:") else {
        return Ok(None);
    };
    let data_str = data_str.trim();
    if data_str.is_empty() || data_str == "[DONE]" {
        return Ok(None);
    }

    let value: Value = serde_json::from_str(data_str)?;
    let delta = candidate_text(&value);
    let tool_call_delta = candidate_tool_call_delta(&value);
    let finish_reason = value["candidates"]
        .as_array()
        .and_then(|candidates| candidates.first())
        .and_then(|candidate| candidate["finishReason"].as_str())
        .map(|reason| reason.to_ascii_lowercase());
    let usage = parse_usage(&value);

    if delta.is_empty() && tool_call_delta.is_none() && finish_reason.is_none() && usage.is_none() {
        return Ok(None);
    }

    Ok(Some(ProviderChunk {
        delta: (!delta.is_empty()).then_some(delta),
        tool_call_delta,
        finish_reason,
        usage,
    }))
}

fn candidate_parts(value: &Value) -> Vec<Value> {
    value["candidates"]
        .as_array()
        .and_then(|candidates| candidates.first())
        .and_then(|candidate| candidate["content"]["parts"].as_array())
        .cloned()
        .unwrap_or_default()
}

fn candidate_text(value: &Value) -> String {
    candidate_parts(value)
        .into_iter()
        .filter_map(|part| {
            part.get("text")
                .and_then(Value::as_str)
                .map(ToString::to_string)
        })
        .collect::<String>()
}

fn candidate_tool_call_delta(value: &Value) -> Option<ToolCallDelta> {
    let function_call_index = 0usize;
    for part in candidate_parts(value) {
        let Some(function_call) = part.get("functionCall") else {
            continue;
        };
        let name = function_call.get("name")?.as_str()?.to_string();
        let arguments = function_call
            .get("args")
            .map(serde_json::to_string)
            .transpose()
            .ok()
            .flatten();
        return Some(ToolCallDelta {
            index: function_call_index as u32,
            id: Some(gemini_tool_call_id(function_call_index, &name)),
            name: Some(name),
            arguments,
        });
    }
    None
}

fn parse_usage(value: &Value) -> Option<Usage> {
    let usage = value.get("usageMetadata")?;
    let prompt_tokens = usage.get("promptTokenCount")?.as_u64()? as u32;
    let completion_tokens = usage.get("candidatesTokenCount")?.as_u64()? as u32;
    Some(Usage {
        prompt_tokens,
        completion_tokens,
    })
}

fn gemini_text_content(role: &str, content: &str) -> Value {
    json!({
        "role": role,
        "parts": [{ "text": content }],
    })
}

fn gemini_assistant_content(message: &Message) -> Value {
    let mut parts = Vec::new();
    if !message.content.is_empty() {
        parts.push(json!({ "text": message.content }));
    }
    for tool_call in &message.tool_calls {
        let args = if tool_call.args.is_null() {
            Value::Object(Default::default())
        } else {
            tool_call.args.clone()
        };
        parts.push(json!({
            "functionCall": {
                "name": tool_call.name,
                "args": args,
            }
        }));
    }
    json!({
        "role": "model",
        "parts": parts,
    })
}

fn gemini_tool_result_content(
    message: &Message,
    known_tool_names: &std::collections::HashMap<String, String>,
) -> Value {
    if let Some(call_id) = &message.tool_call_id
        && let Some(name) = known_tool_names.get(call_id)
    {
        return json!({
            "role": "user",
            "parts": [{
                "functionResponse": {
                    "name": name,
                    "response": {
                        "name": name,
                        "content": message.content,
                    }
                }
            }],
        });
    }

    json!({
        "role": "user",
        "parts": [{ "text": format!("[tool result{}]\n{}",
            message.tool_call_id.as_deref().map(|id| format!(" id={id}")).unwrap_or_default(),
            message.content,
        ) }],
    })
}

fn gemini_function_declaration(tool: &ToolSpec) -> Value {
    json!({
        "name": tool.name,
        "description": tool.description,
        "parameters": tool.parameters,
    })
}

fn gemini_tool_call_id(index: usize, name: &str) -> String {
    format!("call_{}_{}", index, name)
}

fn gemini_error_message(body: &str) -> Option<String> {
    let value: Value = serde_json::from_str(body).ok()?;
    value["error"]["message"]
        .as_str()
        .map(ToString::to_string)
        .or_else(|| value["message"].as_str().map(ToString::to_string))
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
    fn request_maps_system_user_tools_and_function_declarations() {
        let call = ProviderCall {
            model: "gemini-2.0-flash".to_string(),
            messages: vec![
                Message::system("Be concise"),
                Message::user("Hello"),
                Message::assistant(
                    "Hi there",
                    vec![ToolRequest {
                        call_id: "tool-1".to_string(),
                        name: "lookup_weather".to_string(),
                        args: json!({"city": "Paris"}),
                    }],
                ),
                Message::tool_result("tool-1", "sunny"),
            ],
            tools: vec![ToolSpec {
                name: "lookup_weather".to_string(),
                description: "Fetch weather".to_string(),
                parameters: json!({
                    "type": "object",
                    "properties": {
                        "city": { "type": "string" }
                    },
                    "required": ["city"]
                }),
            }],
        };

        let body = build_generate_content_request(&call);
        assert_eq!(body["systemInstruction"]["parts"][0]["text"], "Be concise");
        assert_eq!(
            body["tools"][0]["functionDeclarations"][0]["name"],
            "lookup_weather"
        );
        assert_eq!(
            body["tools"][0]["functionDeclarations"][0]["parameters"]["properties"]["city"]["type"],
            "string"
        );
        let contents = body["contents"].as_array().unwrap();
        assert_eq!(contents.len(), 3);
        assert_eq!(contents[0]["role"], "user");
        assert_eq!(contents[0]["parts"][0]["text"], "Hello");
        assert_eq!(contents[1]["role"], "model");
        assert_eq!(contents[1]["parts"][0]["text"], "Hi there");
        assert_eq!(
            contents[1]["parts"][1]["functionCall"]["name"],
            "lookup_weather"
        );
        assert_eq!(
            contents[1]["parts"][1]["functionCall"]["args"]["city"],
            "Paris"
        );
        assert_eq!(contents[2]["role"], "user");
        assert_eq!(
            contents[2]["parts"][0]["functionResponse"]["name"],
            "lookup_weather"
        );
        assert_eq!(
            contents[2]["parts"][0]["functionResponse"]["response"]["content"],
            "sunny"
        );
    }

    #[test]
    fn tool_result_without_known_name_falls_back_to_text() {
        let call = ProviderCall {
            model: "gemini-2.0-flash".to_string(),
            messages: vec![Message::tool_result("tool-1", "done")],
            tools: vec![],
        };

        let body = build_generate_content_request(&call);
        assert_eq!(body["contents"][0]["role"], "user");
        assert_eq!(
            body["contents"][0]["parts"][0]["text"],
            "[tool result id=tool-1]\ndone"
        );
    }

    #[test]
    fn non_streaming_response_parses_text_and_function_calls() -> Result<()> {
        let value = json!({
            "candidates": [{
                "content": {
                    "parts": [
                        {"text": "Hello"},
                        {"functionCall": {"name": "lookup_weather", "args": {"city": "Paris"}}},
                        {"text": " world"}
                    ]
                }
            }]
        });
        let message = parse_generate_content_response(&value)?;
        assert_eq!(message.role, Role::Assistant);
        assert_eq!(message.content, "Hello world");
        assert_eq!(message.tool_calls.len(), 1);
        assert_eq!(message.tool_calls[0].call_id, "call_1_lookup_weather");
        assert_eq!(message.tool_calls[0].name, "lookup_weather");
        assert_eq!(message.tool_calls[0].args["city"], "Paris");
        Ok(())
    }

    #[test]
    fn stream_delta_parses() -> Result<()> {
        let chunk = parse_stream_chunk(
            "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"Hello\"}]}}],\"usageMetadata\":{\"promptTokenCount\":3,\"candidatesTokenCount\":1}}",
        )?
        .expect("expected chunk");
        assert_eq!(chunk.delta, Some("Hello".to_string()));
        assert_eq!(chunk.finish_reason, None);
        let usage = chunk.usage.expect("expected usage");
        assert_eq!(usage.prompt_tokens, 3);
        assert_eq!(usage.completion_tokens, 1);
        Ok(())
    }

    #[test]
    fn stream_function_call_parses_to_tool_call_delta() -> Result<()> {
        let chunk = parse_stream_chunk(
            "data: {\"candidates\":[{\"content\":{\"parts\":[{\"functionCall\":{\"name\":\"lookup_weather\",\"args\":{\"city\":\"Paris\"}}}]}}]}",
        )?
        .expect("expected chunk");
        let tool_delta = chunk.tool_call_delta.expect("expected tool call delta");
        assert_eq!(tool_delta.index, 0);
        assert_eq!(tool_delta.id.as_deref(), Some("call_0_lookup_weather"));
        assert_eq!(tool_delta.name.as_deref(), Some("lookup_weather"));
        assert_eq!(
            tool_delta.arguments.as_deref(),
            Some("{\"city\":\"Paris\"}")
        );
        Ok(())
    }

    #[test]
    fn stream_text_before_function_call_uses_dense_tool_index() -> Result<()> {
        let chunk = parse_stream_chunk(
            "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"Checking\"},{\"functionCall\":{\"name\":\"lookup_weather\",\"args\":{\"city\":\"Paris\"}}}]}}]}",
        )?
        .expect("expected chunk");
        assert_eq!(chunk.delta, Some("Checking".to_string()));
        let tool_delta = chunk.tool_call_delta.expect("expected tool call delta");
        assert_eq!(tool_delta.index, 0);
        assert_eq!(tool_delta.id.as_deref(), Some("call_0_lookup_weather"));
        assert_eq!(tool_delta.name.as_deref(), Some("lookup_weather"));
        assert_eq!(
            tool_delta.arguments.as_deref(),
            Some("{\"city\":\"Paris\"}")
        );
        Ok(())
    }

    #[test]
    fn stream_finish_reason_parses() -> Result<()> {
        let chunk = parse_stream_chunk(
            "data: {\"candidates\":[{\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":3,\"candidatesTokenCount\":5}}",
        )?
        .expect("expected chunk");
        assert_eq!(chunk.delta, None);
        assert_eq!(chunk.finish_reason, Some("stop".to_string()));
        let usage = chunk.usage.expect("expected usage");
        assert_eq!(usage.prompt_tokens, 3);
        assert_eq!(usage.completion_tokens, 5);
        Ok(())
    }

    #[test]
    fn non_2xx_error_does_not_include_api_key() {
        let provider = GeminiProvider::new(DEFAULT_BASE_URL, Some("secret-api-key".to_string()));
        let error = provider.classify_response_error(
            reqwest::StatusCode::BAD_REQUEST,
            r#"{"error":{"message":"bad request"}}"#,
            None,
            "gemini-2.0-flash",
        );
        let message = error.to_string();
        assert!(message.contains("provider error 400: bad request"));
        assert!(!message.contains("secret-api-key"));
    }

    #[tokio::test]
    async fn registry_builds_gemini_kind() -> Result<()> {
        let registry = ProviderRegistry::new();
        for kind in ["gemini", "google_gemini"] {
            let record = ProviderRecord {
                id: format!("my-{kind}"),
                kind: kind.to_string(),
                base_url: None,
                model: Some("gemini-2.0-flash".to_string()),
                secret_ref: None,
                api_key: None,
            };
            let provider = registry.build_from_record(&record)?;
            let error = provider
                .complete(ProviderCall {
                    model: "gemini-2.0-flash".to_string(),
                    messages: vec![Message::user("hello")],
                    tools: vec![],
                })
                .await
                .expect_err("expected missing API key error before network call");
            assert!(error.to_string().contains("missing API key"));
        }
        Ok(())
    }
}
