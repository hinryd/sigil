use crate::events::{AgentEvent, Event, EventSink};
use anyhow::Result;
use serde_json::Value;
use std::sync::Arc;

#[derive(Clone)]
pub struct RunEvents {
    run_id: String,
    session_id: String,
    agent_id: String,
    parent_run_id: Option<String>,
    sink: Arc<dyn EventSink>,
}

impl RunEvents {
    pub fn new(
        run_id: String,
        session_id: String,
        agent_id: String,
        parent_run_id: Option<String>,
        sink: Arc<dyn EventSink>,
    ) -> Self {
        Self {
            run_id,
            session_id,
            agent_id,
            parent_run_id,
            sink,
        }
    }

    pub fn run_id(&self) -> &str {
        &self.run_id
    }

    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    pub fn event(&self, event: Event) -> AgentEvent {
        let mut agent_event =
            AgentEvent::new(&self.run_id, &self.session_id, &self.agent_id, event);
        agent_event.parent_run_id = self.parent_run_id.clone();
        agent_event
    }

    pub async fn emit(&self, event: Event) -> Result<i64> {
        self.sink.emit(self.event(event)).await
    }

    pub async fn update_payload(&self, event_id: i64, payload: Value) -> Result<()> {
        self.sink.update_payload(event_id, payload).await
    }
}
