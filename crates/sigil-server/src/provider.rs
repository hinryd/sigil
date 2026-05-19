use crate::agent::{Message, Provider, ProviderCall, Role, ToolRequest};
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ProviderRecord {
    pub id: String,
    pub kind: String,
    pub base_url: Option<String>,
    pub model: Option<String>,
    pub secret_ref: Option<String>,
    pub api_key: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProviderView {
    pub id: String,
    pub kind: String,
    pub base_url: Option<String>,
    pub model: Option<String>,
    pub secret_ref: Option<String>,
    pub has_api_key: bool,
    pub api_key_preview: Option<String>,
}

impl From<&ProviderRecord> for ProviderView {
    fn from(record: &ProviderRecord) -> Self {
        let has_api_key = record.api_key.as_ref().map(|k| !k.is_empty()).unwrap_or(false);
        let api_key_preview = record
            .api_key
            .as_ref()
            .filter(|k| !k.is_empty())
            .map(|k| mask(k));
        Self {
            id: record.id.clone(),
            kind: record.kind.clone(),
            base_url: record.base_url.clone(),
            model: record.model.clone(),
            secret_ref: record.secret_ref.clone(),
            has_api_key,
            api_key_preview,
        }
    }
}

pub struct ProviderRegistry {
    providers: RwLock<HashMap<String, Arc<dyn Provider>>>,
}

impl ProviderRegistry {
    pub fn new() -> Self {
        Self {
            providers: RwLock::new(HashMap::new()),
        }
    }

    pub fn insert(&self, id: impl Into<String>, provider: Arc<dyn Provider>) {
        self.providers
            .write()
            .expect("provider registry lock poisoned")
            .insert(id.into(), provider);
    }

    pub fn get(&self, id: &str) -> Option<Arc<dyn Provider>> {
        self.providers
            .read()
            .expect("provider registry lock poisoned")
            .get(id)
            .cloned()
    }

    pub fn invalidate(&self, id: &str) {
        self.providers
            .write()
            .expect("provider registry lock poisoned")
            .remove(id);
    }

    pub fn build_from_record(&self, record: &ProviderRecord) -> Result<Arc<dyn Provider>> {
        let api_key = record
            .api_key
            .clone()
            .filter(|s| !s.is_empty())
            .or_else(|| {
                record
                    .secret_ref
                    .as_ref()
                    .and_then(|name| std::env::var(name).ok())
                    .filter(|s| !s.is_empty())
            });
        match record.kind.as_str() {
            "openai" | "openai_compat" | "openai-compat" => {
                let base_url = record
                    .base_url
                    .clone()
                    .unwrap_or_else(|| "https://api.openai.com/v1".to_string());
                Ok(Arc::new(OpenAiProvider::new(&base_url, api_key)))
            }
            "echo" => Ok(Arc::new(EchoProvider)),
            other => Err(anyhow!("unknown provider kind: {other}")),
        }
    }
}

impl Default for ProviderRegistry {
    fn default() -> Self {
        Self::new()
    }
}

pub struct EchoProvider;

#[async_trait]
impl Provider for EchoProvider {
    async fn complete(&self, call: ProviderCall) -> Result<Message> {
        let last_user = call
            .messages
            .iter()
            .rev()
            .find(|m| m.role == Role::User)
            .map(|m| m.content.clone())
            .unwrap_or_default();
        Ok(Message::assistant(format!("echo: {last_user}"), Vec::new()))
    }
}

pub struct OpenAiProvider {
    base_url: String,
    api_key: Option<String>,
    client: Client,
}

impl OpenAiProvider {
    pub fn new(base_url: &str, api_key: Option<String>) -> Self {
        Self {
            base_url: base_url.trim_end_matches('/').to_string(),
            api_key,
            client: Client::builder()
                .timeout(Duration::from_secs(180))
                .build()
                .expect("failed to build reqwest client"),
        }
    }
}

#[async_trait]
impl Provider for OpenAiProvider {
    async fn complete(&self, call: ProviderCall) -> Result<Message> {
        let messages: Vec<Value> = call.messages.iter().map(message_to_json).collect();
        let mut body = json!({
            "model": call.model,
            "messages": messages,
        });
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

        let url = format!("{}/chat/completions", self.base_url);
        let mut req = self.client.post(&url).json(&body);
        if let Some(key) = &self.api_key {
            req = req.header("Authorization", format!("Bearer {key}"));
        }
        let response = req.send().await?;
        if !response.status().is_success() {
            let status = response.status();
            let text = response.text().await.unwrap_or_default();
            return Err(anyhow!("provider error {status}: {text}"));
        }
        let data: Value = response.json().await?;
        let choice = data["choices"]
            .get(0)
            .ok_or_else(|| anyhow!("provider returned no choices"))?;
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

pub fn mask(key: &str) -> String {
    if key.len() <= 8 {
        return "***".to_string();
    }
    let prefix: String = key.chars().take(4).collect();
    let suffix: String = key.chars().rev().take(4).collect::<Vec<_>>().into_iter().rev().collect();
    format!("{prefix}...{suffix}")
}
