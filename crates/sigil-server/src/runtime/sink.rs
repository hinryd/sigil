use crate::events::{AgentEvent, EventSink};
use crate::store::{Store, StoredEvent};
use anyhow::Result;
use async_trait::async_trait;
use serde_json::Value;
use std::sync::Arc;
use tokio::sync::broadcast;

pub struct RuntimeSink {
    pub(super) store: Arc<Store>,
    pub(super) bus: broadcast::Sender<StoredEvent>,
}

#[async_trait]
impl EventSink for RuntimeSink {
    async fn emit(&self, event: AgentEvent) -> Result<i64> {
        let stored = self.store.append_event(event)?;
        let id = stored.id;
        let _ = self.bus.send(stored);
        Ok(id)
    }

    async fn update_payload(&self, event_id: i64, payload: Value) -> Result<()> {
        self.store.update_event_payload(event_id, &payload)
    }
}
