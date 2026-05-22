pub mod anthropic;
pub mod gemini;
pub mod openai;
pub mod openai_format;

use crate::agent::{Message, Provider, ProviderCall, Role};
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use futures_util::StreamExt;
use futures_util::stream::BoxStream;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

pub use anthropic::AnthropicProvider;
pub use gemini::GeminiProvider;
pub use openai::OpenAiProvider;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Usage {
    pub prompt_tokens: u32,
    pub completion_tokens: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProviderChunk {
    pub delta: Option<String>,
    pub tool_call_delta: Option<ToolCallDelta>,
    pub finish_reason: Option<String>,
    pub usage: Option<Usage>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolCallDelta {
    pub index: u32,
    pub id: Option<String>,
    pub name: Option<String>,
    pub arguments: Option<String>,
}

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
        let has_api_key = record
            .api_key
            .as_ref()
            .map(|k| !k.is_empty())
            .unwrap_or(false);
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
                Ok(Arc::new(openai::OpenAiProvider::new(&base_url, api_key)))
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

    async fn stream(
        &self,
        call: ProviderCall,
    ) -> Result<BoxStream<'static, Result<ProviderChunk>>> {
        let last_user = call
            .messages
            .iter()
            .rev()
            .find(|m| m.role == Role::User)
            .map(|m| m.content.clone())
            .unwrap_or_default();
        let text = format!("echo: {last_user}");

        #[allow(clippy::manual_div_ceil)]
        let chunk_size = (text.len() + 2) / 3;
        let mut chunks = Vec::new();
        let chars: Vec<char> = text.chars().collect();
        for i in 0..3 {
            let start = i * chunk_size;
            if start >= chars.len() {
                break;
            }
            let end = std::cmp::min((i + 1) * chunk_size, chars.len());
            let s: String = chars[start..end].iter().collect();
            chunks.push(Ok(ProviderChunk {
                delta: Some(s),
                tool_call_delta: None,
                finish_reason: if i == 2 {
                    Some("stop".to_string())
                } else {
                    None
                },
                usage: if i == 2 {
                    Some(Usage {
                        prompt_tokens: 10,
                        completion_tokens: text.len() as u32,
                    })
                } else {
                    None
                },
            }));
        }
        Ok(futures_util::stream::iter(chunks).boxed())
    }
}

pub fn mask(key: &str) -> String {
    if key.len() <= 8 {
        return "***".to_string();
    }
    let prefix: String = key.chars().take(4).collect();
    let suffix: String = key
        .chars()
        .rev()
        .take(4)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    format!("{prefix}...{suffix}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_mask() {
        assert_eq!(mask("short"), "***");
        assert_eq!(mask("12345678"), "***");
        assert_eq!(mask("123456789"), "1234...6789");
        assert_eq!(mask("openai_secret_key_extremely_long"), "open...long");
    }

    #[tokio::test]
    async fn test_provider_registry_build() -> Result<()> {
        let registry = ProviderRegistry::new();

        let echo_record = ProviderRecord {
            id: "my-echo".to_string(),
            kind: "echo".to_string(),
            base_url: None,
            model: None,
            secret_ref: None,
            api_key: None,
        };
        let echo_prov = registry.build_from_record(&echo_record)?;
        assert_eq!(
            echo_prov
                .complete(ProviderCall {
                    model: "echo".to_string(),
                    messages: vec![Message::user("hello")],
                    tools: vec![],
                })
                .await?
                .content,
            "echo: hello"
        );

        let openai_record = ProviderRecord {
            id: "my-openai".to_string(),
            kind: "openai".to_string(),
            base_url: Some("https://api.example.com/v1".to_string()),
            model: Some("gpt-4o-mini".to_string()),
            secret_ref: None,
            api_key: Some("sk-some-api-key".to_string()),
        };
        let openai_prov = registry.build_from_record(&openai_record);
        assert!(openai_prov.is_ok());

        Ok(())
    }
}
