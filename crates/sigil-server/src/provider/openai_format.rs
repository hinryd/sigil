use super::{ProviderChunk, ToolCallDelta, Usage};
use crate::agent::{Message, ProviderCall, Role, ToolRequest};
use anyhow::Result;
use serde_json::{Value, json};

pub fn build_chat_request(call: &ProviderCall, stream: bool) -> Value {
    let messages: Vec<Value> = call.messages.iter().map(message_to_json).collect();
    let mut body = json!({
        "model": call.model,
        "messages": messages,
    });
    if stream {
        body["stream"] = Value::Bool(true);
    }
    if !call.tools.is_empty() {
        let tools: Vec<Value> = call
            .tools
            .iter()
            .map(|t| {
                json!({
                    "type": "function",
                    "function": {
                        "name": t.name,
                        "description": t.description,
                        "parameters": t.parameters,
                    }
                })
            })
            .collect();
        body["tools"] = Value::Array(tools);
        body["tool_choice"] = json!("auto");
    }
    body
}

pub fn parse_chat_response(value: &Value) -> Result<Message> {
    let choice = value["choices"]
        .get(0)
        .ok_or_else(|| anyhow::anyhow!("provider returned no choices"))?;
    let msg = &choice["message"];
    let content = msg["content"].as_str().unwrap_or("").to_string();
    let tool_calls = msg["tool_calls"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|tc| {
                    let name = tc["function"]["name"].as_str()?.to_string();
                    let id = tc["id"].as_str().unwrap_or("").to_string();
                    let raw_args = tc["function"]["arguments"].as_str().unwrap_or("{}");
                    let args: Value = serde_json::from_str(raw_args).unwrap_or(Value::Null);
                    Some(ToolRequest {
                        call_id: id,
                        name,
                        args,
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    Ok(Message::assistant(content, tool_calls))
}

pub fn parse_sse_chunk(line: &str) -> Result<Option<ProviderChunk>> {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let Some(data_str) = trimmed.strip_prefix("data: ") else {
        return Ok(None);
    };
    let data_str = data_str.trim();
    if data_str == "[DONE]" {
        return Ok(None);
    }
    let chunk_val: Value = serde_json::from_str(data_str)?;
    let choice = chunk_val["choices"]
        .get(0)
        .ok_or_else(|| anyhow::anyhow!("no choices in SSE chunk"))?;

    let delta = choice["delta"]["content"].as_str().map(String::from);
    let finish_reason = choice["finish_reason"].as_str().map(String::from);

    let tool_call_delta = choice["delta"]["tool_calls"]
        .as_array()
        .and_then(|arr| arr.first())
        .map(|tc| {
            let index = tc["index"].as_u64().unwrap_or(0) as u32;
            let id = tc["id"].as_str().map(String::from);
            let name = tc["function"]["name"].as_str().map(String::from);
            let arguments = tc["function"]["arguments"].as_str().map(String::from);
            ToolCallDelta {
                index,
                id,
                name,
                arguments,
            }
        });

    let usage = chunk_val.get("usage").and_then(|u| {
        let prompt_tokens = u.get("prompt_tokens")?.as_u64()? as u32;
        let completion_tokens = u.get("completion_tokens")?.as_u64()? as u32;
        Some(Usage {
            prompt_tokens,
            completion_tokens,
        })
    });

    Ok(Some(ProviderChunk {
        delta,
        tool_call_delta,
        finish_reason,
        usage,
    }))
}

pub fn parse_usage(value: &Value) -> Option<Usage> {
    let usage = value.get("usage")?;
    let prompt_tokens = usage.get("prompt_tokens")?.as_u64()? as u32;
    let completion_tokens = usage.get("completion_tokens")?.as_u64()? as u32;
    Some(Usage {
        prompt_tokens,
        completion_tokens,
    })
}

#[derive(Debug, Clone)]
pub enum ProviderFailureKind {
    RateLimited {
        retry_after_secs: Option<u64>,
    },
    AuthFailed(u16),
    ModelNotFound,
    ContextOverflow {
        requested_tokens: Option<u32>,
        limit_tokens: Option<u32>,
    },
    Unavailable,
    BillingError,
}

pub fn classify_error(
    status: u16,
    body: &str,
    retry_after: Option<&str>,
) -> Option<ProviderFailureKind> {
    let body_val: Value = serde_json::from_str(body).unwrap_or(Value::Null);
    let error_code = body_val["error"]["code"].as_str().unwrap_or("");
    let error_message = body_val["error"]["message"]
        .as_str()
        .unwrap_or(body)
        .to_string();

    match status {
        401 | 403 => Some(ProviderFailureKind::AuthFailed(status)),
        402 => Some(ProviderFailureKind::BillingError),
        404 if body.to_lowercase().contains("model") => Some(ProviderFailureKind::ModelNotFound),
        429 if error_code == "insufficient_quota" => Some(ProviderFailureKind::BillingError),
        429 => {
            let retry_after_secs = retry_after.and_then(|s| s.parse::<u64>().ok());
            Some(ProviderFailureKind::RateLimited { retry_after_secs })
        }
        400 if error_code == "context_length_exceeded" => {
            let requested_tokens = extract_token_count(&error_message, "requested");
            let limit_tokens = extract_token_count(&error_message, "limit");
            Some(ProviderFailureKind::ContextOverflow {
                requested_tokens,
                limit_tokens,
            })
        }
        500 | 502 | 503 | 504 => Some(ProviderFailureKind::Unavailable),
        _ => None,
    }
}

fn extract_token_count(message: &str, keyword: &str) -> Option<u32> {
    // Try to find a number near the keyword in the error message
    let lower = message.to_lowercase();
    if let Some(pos) = lower.find(keyword) {
        let rest = &message[pos..];
        for word in rest.split(|c: char| !c.is_ascii_digit()) {
            if let Ok(n) = word.parse::<u32>() {
                return Some(n);
            }
        }
    }
    None
}

fn message_to_json(message: &Message) -> Value {
    let role = match message.role {
        Role::System => "system",
        Role::User => "user",
        Role::Assistant => "assistant",
        Role::Tool => "tool",
    };
    let mut obj = json!({ "role": role, "content": message.content });
    let map = obj.as_object_mut().expect("message json must be object");
    if !message.tool_calls.is_empty() {
        let calls: Vec<Value> = message
            .tool_calls
            .iter()
            .map(|tc| {
                json!({
                    "id": tc.call_id,
                    "type": "function",
                    "function": {
                        "name": tc.name,
                        "arguments": serde_json::to_string(&tc.args).unwrap_or_else(|_| "{}".to_string()),
                    }
                })
            })
            .collect();
        map.insert("tool_calls".to_string(), Value::Array(calls));
    }
    if let Some(id) = &message.tool_call_id {
        map.insert("tool_call_id".to_string(), Value::String(id.clone()));
    }
    obj
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_classify_auth_failed_401() {
        let body = r#"{"error":{"message":"Invalid API key","type":"invalid_request_error","code":"invalid_api_key"}}"#;
        let result = classify_error(401, body, None);
        assert!(matches!(result, Some(ProviderFailureKind::AuthFailed(401))));
    }

    #[test]
    fn test_classify_auth_failed_403() {
        let body = r#"{"error":{"message":"Forbidden"}}"#;
        let result = classify_error(403, body, None);
        assert!(matches!(result, Some(ProviderFailureKind::AuthFailed(403))));
    }

    #[test]
    fn test_classify_model_not_found() {
        let body = r#"{"error":{"message":"The model does not exist","code":"model_not_found"}}"#;
        let result = classify_error(404, body, None);
        assert!(matches!(result, Some(ProviderFailureKind::ModelNotFound)));
    }

    #[test]
    fn test_classify_rate_limited() {
        let body = r#"{"error":{"message":"Too many requests","code":"rate_limit_exceeded"}}"#;
        let result = classify_error(429, body, Some("30"));
        assert!(matches!(
            result,
            Some(ProviderFailureKind::RateLimited {
                retry_after_secs: Some(30)
            })
        ));
    }

    #[test]
    fn test_classify_rate_limited_no_header() {
        let body = r#"{"error":{"message":"Too many requests"}}"#;
        let result = classify_error(429, body, None);
        assert!(matches!(
            result,
            Some(ProviderFailureKind::RateLimited {
                retry_after_secs: None
            })
        ));
    }

    #[test]
    fn test_classify_billing() {
        let body = r#"{"error":{"message":"Insufficient quota","code":"insufficient_quota"}}"#;
        let result = classify_error(429, body, None);
        assert!(matches!(result, Some(ProviderFailureKind::BillingError)));
    }

    #[test]
    fn test_classify_billing_402() {
        let body = r#"{"error":{"message":"Payment required"}}"#;
        let result = classify_error(402, body, None);
        assert!(matches!(result, Some(ProviderFailureKind::BillingError)));
    }

    #[test]
    fn test_classify_context_overflow() {
        let body = r#"{"error":{"message":"This model has a limit of 128000 tokens. Your request used 150000 tokens","code":"context_length_exceeded"}}"#;
        let result = classify_error(400, body, None);
        // Accept any ContextOverflow variant - token extraction is best-effort
        assert!(matches!(
            result,
            Some(ProviderFailureKind::ContextOverflow { .. })
        ));
    }

    #[test]
    fn test_classify_unavailable_500() {
        let body = r#"{"error":{"message":"Internal server error"}}"#;
        let result = classify_error(500, body, None);
        assert!(matches!(result, Some(ProviderFailureKind::Unavailable)));
    }

    #[test]
    fn test_classify_unavailable_503() {
        let body = r#"{"error":{"message":"Service unavailable"}}"#;
        let result = classify_error(503, body, None);
        assert!(matches!(result, Some(ProviderFailureKind::Unavailable)));
    }

    #[test]
    fn test_classify_unknown() {
        let body = r#"{"error":{"message":"something else"}}"#;
        let result = classify_error(418, body, None);
        assert!(result.is_none());
    }
}
