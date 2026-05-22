#![allow(clippy::collapsible_if, clippy::type_complexity)]

pub mod discord;
pub mod telegram;

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use serde_json::Value;
use sigil_client::Client;
use std::sync::Arc;
use tokio::task::JoinHandle;

#[async_trait]
pub trait Adapter: Send + Sync {
    fn id(&self) -> &str;
    fn kind(&self) -> &str;
    async fn run(self: Arc<Self>, client: Client) -> Result<()>;
}

pub fn build(id: String, kind: &str, config: Value) -> Result<Arc<dyn Adapter>> {
    match kind {
        "telegram" => Ok(Arc::new(telegram::TelegramAdapter::from_config(
            id, config,
        )?)),
        "discord" => Ok(Arc::new(discord::DiscordAdapter::from_config(id, config)?)),
        other => Err(anyhow!("unknown adapter kind: {other}")),
    }
}

pub struct RunningAdapter {
    pub id: String,
    pub kind: String,
    pub handle: JoinHandle<Result<()>>,
}

pub async fn spawn_enabled(client: &Client) -> Result<Vec<RunningAdapter>> {
    let mut running = Vec::new();
    for view in client.list_adapters().await? {
        if !view.enabled {
            continue;
        }
        let config = client.adapter_config(&view.id, true).await?;
        let adapter = match build(view.id.clone(), &view.kind, config) {
            Ok(adapter) => adapter,
            Err(error) => {
                tracing::warn!(id = %view.id, kind = %view.kind, ?error, "adapter build failed");
                continue;
            }
        };
        let id = adapter.id().to_string();
        let kind = adapter.kind().to_string();
        let client_clone = client.clone();
        let adapter_clone = adapter.clone();
        let handle = tokio::spawn(async move { adapter_clone.run(client_clone).await });
        running.push(RunningAdapter { id, kind, handle });
    }
    Ok(running)
}

pub async fn start_adapter(client: &Client, id: &str, kind: &str) -> Result<RunningAdapter> {
    let config = client.adapter_config(id, true).await?;
    let adapter = build(id.to_string(), kind, config)?;
    let client_clone = client.clone();
    let adapter_clone = adapter.clone();
    let handle = tokio::spawn(async move { adapter_clone.run(client_clone).await });
    Ok(RunningAdapter {
        id: adapter.id().to_string(),
        kind: adapter.kind().to_string(),
        handle,
    })
}
