use crate::{Client, CreateProvider, ProviderView, UpdateProvider, with_id};
use anyhow::Result;
use serde_json::json;

impl Client {
    pub async fn list_providers(&self) -> Result<Vec<ProviderView>> {
        self.rpc("provider.list", json!({})).await
    }

    pub async fn get_provider(&self, id: &str) -> Result<ProviderView> {
        self.rpc("provider.get", json!({ "id": id })).await
    }

    pub async fn create_provider(&self, body: &CreateProvider) -> Result<ProviderView> {
        self.rpc("provider.create", body).await
    }

    pub async fn update_provider(&self, id: &str, body: &UpdateProvider) -> Result<ProviderView> {
        self.rpc("provider.update", with_id(id, body)?).await
    }

    pub async fn delete_provider(&self, id: &str) -> Result<()> {
        let _: serde_json::Value = self.rpc("provider.delete", json!({ "id": id })).await?;
        Ok(())
    }
}
