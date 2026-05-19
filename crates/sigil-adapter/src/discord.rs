use anyhow::Result;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sigil_client::Client;
use std::sync::Arc;

use crate::Adapter;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscordConfig {
    pub bot_token: String,
    #[serde(default = "default_agent")]
    pub agent: String,
}

fn default_agent() -> String {
    "default".to_string()
}

pub struct DiscordAdapter {
    id: String,
    config: DiscordConfig,
}

impl DiscordAdapter {
    pub fn from_config(id: String, config: Value) -> Result<Self> {
        let config: DiscordConfig = serde_json::from_value(config)?;
        Ok(Self { id, config })
    }
}

#[async_trait]
impl Adapter for DiscordAdapter {
    fn id(&self) -> &str {
        &self.id
    }

    fn kind(&self) -> &str {
        "discord"
    }

    async fn run(self: Arc<Self>, _client: Client) -> Result<()> {
        tracing::warn!(
            id = %self.id,
            agent = %self.config.agent,
            "discord adapter is a stub; not implemented"
        );
        Ok(())
    }
}
