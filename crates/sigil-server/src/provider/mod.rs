pub mod anthropic;
pub mod gemini;
pub mod openai;
pub mod openai_format;

use crate::agent::{Message, Provider, ProviderCall, Role};
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use futures_util::StreamExt;
use futures_util::stream::BoxStream;
pub use sigil_core::{ProviderChunk, ProviderRecord, ProviderView, ToolCallDelta, Usage};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

pub use anthropic::AnthropicProvider;
pub use gemini::GeminiProvider;
pub use openai::OpenAiProvider;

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
            "anthropic" | "claude" => {
                let base_url = record
                    .base_url
                    .clone()
                    .unwrap_or_else(|| anthropic::DEFAULT_BASE_URL.to_string());
                Ok(Arc::new(
                    anthropic::AnthropicProvider::new(&base_url, api_key)
                        .with_provider_id(record.id.clone()),
                ))
            }
            "gemini" | "google_gemini" => {
                let base_url = record
                    .base_url
                    .clone()
                    .unwrap_or_else(|| gemini::DEFAULT_BASE_URL.to_string());
                Ok(Arc::new(
                    gemini::GeminiProvider::new(&base_url, api_key)
                        .with_provider_id(record.id.clone()),
                ))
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

/// Error type that carries provider failure classification info.
/// Used by the agent run loop to emit typed provider failure events.
#[derive(Debug, Clone)]
pub struct ProviderFailureError {
    pub provider_id: String,
    pub model: String,
    pub kind: openai_format::ProviderFailureKind,
    pub message: String,
}

impl std::fmt::Display for ProviderFailureError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "provider error: {}", self.message)
    }
}

impl std::error::Error for ProviderFailureError {}

impl ProviderFailureError {
    pub fn to_event(&self) -> crate::events::Event {
        use openai_format::ProviderFailureKind;
        match &self.kind {
            ProviderFailureKind::RateLimited { retry_after_secs } => {
                crate::events::Event::ProviderRateLimited {
                    provider_id: self.provider_id.clone(),
                    model: self.model.clone(),
                    retry_after_secs: *retry_after_secs,
                    message: self.message.clone(),
                }
            }
            ProviderFailureKind::AuthFailed(status) => crate::events::Event::ProviderAuthFailed {
                provider_id: self.provider_id.clone(),
                model: self.model.clone(),
                status: *status,
            },
            ProviderFailureKind::ModelNotFound => crate::events::Event::ProviderModelNotFound {
                provider_id: self.provider_id.clone(),
                model: self.model.clone(),
            },
            ProviderFailureKind::ContextOverflow {
                requested_tokens,
                limit_tokens,
            } => crate::events::Event::ProviderContextOverflow {
                provider_id: self.provider_id.clone(),
                model: self.model.clone(),
                requested_tokens: *requested_tokens,
                limit_tokens: *limit_tokens,
                message: self.message.clone(),
            },
            ProviderFailureKind::Unavailable => crate::events::Event::ProviderUnavailable {
                provider_id: self.provider_id.clone(),
                model: self.model.clone(),
                message: self.message.clone(),
            },
            ProviderFailureKind::BillingError => crate::events::Event::ProviderBillingError {
                provider_id: self.provider_id.clone(),
                model: self.model.clone(),
            },
        }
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

        let anthropic_record = ProviderRecord {
            id: "my-anthropic".to_string(),
            kind: "anthropic".to_string(),
            base_url: None,
            model: Some("claude-3-5-haiku-latest".to_string()),
            secret_ref: None,
            api_key: None,
        };
        let anthropic_prov = registry.build_from_record(&anthropic_record);
        assert!(anthropic_prov.is_ok());

        Ok(())
    }
}
