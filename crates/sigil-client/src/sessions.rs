use crate::{ChatTurn, Client, CreateSession, EventReplayParams, SessionRecord, StoredEvent};
use anyhow::Result;
use serde_json::json;

impl Client {
    pub async fn list_sessions(&self) -> Result<Vec<SessionRecord>> {
        self.rpc("session.list", json!({})).await
    }

    pub async fn create_session(&self, body: &CreateSession) -> Result<SessionRecord> {
        self.rpc("session.create", body).await
    }

    pub async fn get_session(&self, id: &str) -> Result<SessionRecord> {
        self.rpc("session.get", json!({ "id": id })).await
    }

    pub async fn session_turns(&self, id: &str) -> Result<Vec<ChatTurn>> {
        self.rpc("session.turns", json!({ "id": id })).await
    }

    pub async fn session_events(&self, id: &str) -> Result<Vec<StoredEvent>> {
        self.rpc("session.events", json!({ "id": id })).await
    }

    pub async fn delete_session(&self, id: &str) -> Result<()> {
        let _: serde_json::Value = self.rpc("session.delete", json!({ "id": id })).await?;
        Ok(())
    }

    pub async fn events(&self, after: i64, limit: usize) -> Result<Vec<StoredEvent>> {
        self.rpc(
            "event.replay",
            EventReplayParams {
                after: Some(after),
                limit: Some(limit),
            },
        )
        .await
    }
}
