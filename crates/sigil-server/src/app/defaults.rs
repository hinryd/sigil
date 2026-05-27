use crate::agent::AgentRecord;
use crate::provider::ProviderRecord;
use crate::runtime::Runtime;
use anyhow::Result;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DefaultBootstrap {
    pub provider_id: String,
    pub provider_kind: String,
    pub base_url: Option<String>,
    pub secret_ref: Option<String>,
    pub agent_id: String,
    pub agent_name: String,
    pub model: String,
    pub system_prompt: String,
    pub tools: Vec<String>,
}

impl Default for DefaultBootstrap {
    fn default() -> Self {
        Self {
            provider_id: "openai".to_string(),
            provider_kind: "openai".to_string(),
            base_url: Some("https://api.openai.com/v1".to_string()),
            secret_ref: Some("OPENAI_API_KEY".to_string()),
            agent_id: "default".to_string(),
            agent_name: "Sigil".to_string(),
            model: "gpt-4o-mini".to_string(),
            system_prompt: "You are Sigil, a helpful local-first assistant.".to_string(),
            tools: Vec::new(),
        }
    }
}

pub fn bootstrap_defaults(runtime: &Runtime, defaults: &DefaultBootstrap) -> Result<()> {
    if runtime.store().list_providers()?.is_empty() {
        runtime.store().upsert_provider(&ProviderRecord {
            id: defaults.provider_id.clone(),
            kind: defaults.provider_kind.clone(),
            base_url: defaults.base_url.clone(),
            model: Some(defaults.model.clone()),
            secret_ref: defaults.secret_ref.clone(),
            api_key: None,
        })?;
    }

    if runtime.store().list_agents()?.is_empty() {
        runtime.store().upsert_agent(&AgentRecord {
            id: defaults.agent_id.clone(),
            name: defaults.agent_name.clone(),
            system_prompt: defaults.system_prompt.clone(),
            provider_id: defaults.provider_id.clone(),
            model: defaults.model.clone(),
            tool_allowlist: defaults.tools.clone(),
            policy: serde_json::json!({}),
            default_skills: Vec::new(),
        })?;
    }

    Ok(())
}
