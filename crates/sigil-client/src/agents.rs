use crate::{AgentRecord, Client, CreateAgent, Policy, UpdateAgent, with_id};
use anyhow::Result;
use serde_json::json;

impl Client {
    pub async fn list_agents(&self) -> Result<Vec<AgentRecord>> {
        self.rpc("agent.list", json!({})).await
    }

    pub async fn get_agent(&self, id: &str) -> Result<AgentRecord> {
        self.rpc("agent.get", json!({ "id": id })).await
    }

    pub async fn get_agent_effective_policy(&self, id: &str) -> Result<Policy> {
        self.rpc("agent.effective_policy", json!({ "id": id }))
            .await
    }

    pub async fn create_agent(&self, body: &CreateAgent) -> Result<AgentRecord> {
        self.rpc("agent.create", body).await
    }

    pub async fn update_agent(&self, id: &str, body: &UpdateAgent) -> Result<AgentRecord> {
        self.rpc("agent.update", with_id(id, body)?).await
    }

    pub async fn delete_agent(&self, id: &str) -> Result<()> {
        let _: serde_json::Value = self.rpc("agent.delete", json!({ "id": id })).await?;
        Ok(())
    }
}
