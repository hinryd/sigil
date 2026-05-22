use super::ProviderChunk;
use crate::agent::{Message, Provider, ProviderCall};
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use futures_util::stream::BoxStream;

pub struct AnthropicProvider;

#[async_trait]
impl Provider for AnthropicProvider {
    async fn complete(&self, _call: ProviderCall) -> Result<Message> {
        Err(anyhow!("provider not implemented"))
    }

    async fn stream(
        &self,
        _call: ProviderCall,
    ) -> Result<BoxStream<'static, Result<ProviderChunk>>> {
        Err(anyhow!("provider not implemented"))
    }
}
