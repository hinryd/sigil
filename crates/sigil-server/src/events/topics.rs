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
        Topic(format!("events.run.{}", event.run_id)),
    ]
}

pub fn is_valid_event_topic(topic: &str) -> bool {
    if topic == "events" {
        return true;
    }
    topic.starts_with("events.session.")
        || topic.starts_with("events.agent.")
        || topic.starts_with("events.kind.")
        || topic.starts_with("events.run.")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_topics_for_event() {
        let event = StoredEvent {
            id: 42,
            run_id: "run-1".to_string(),
            session_id: "session-2".to_string(),
            agent_id: "agent-3".to_string(),
            parent_run_id: None,
            kind: "run_started".to_string(),
            payload: json!({}),
            created_at: "now".to_string(),
        };
        let topics = topics_for_event(&event);
        assert_eq!(topics.len(), 5);
        assert_eq!(topics[0].as_str(), "events");
        assert_eq!(topics[1].as_str(), "events.session.session-2");
        assert_eq!(topics[2].as_str(), "events.agent.agent-3");
        assert_eq!(topics[3].as_str(), "events.kind.run_started");
        assert_eq!(topics[4].as_str(), "events.run.run-1");
    }

    #[test]
    fn test_is_valid_event_topic() {
        assert!(is_valid_event_topic("events"));
        assert!(is_valid_event_topic("events.session.123"));
        assert!(is_valid_event_topic("events.agent.456"));
        assert!(is_valid_event_topic("events.kind.some_kind"));
        assert!(is_valid_event_topic("events.run.run-1"));
        assert!(!is_valid_event_topic("invalid"));
        assert!(!is_valid_event_topic("events.other"));
    }
}
