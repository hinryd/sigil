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
