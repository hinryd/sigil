use crate::store::StoredEvent;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Topic(pub String);

impl Topic {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn is_logs(&self) -> bool {
        self.0 == "logs"
    }
}

pub fn topics_for_event(event: &StoredEvent) -> Vec<Topic> {
    vec![
        Topic("events".to_string()),
        Topic(format!("events.session.{}", event.session_id)),
        Topic(format!("events.agent.{}", event.agent_id)),
        Topic(format!("events.kind.{}", event.kind)),
    ]
}
