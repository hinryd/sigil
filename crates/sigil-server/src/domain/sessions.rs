use crate::agent::Message;
use crate::store::{Store, StoredEvent};
use anyhow::Result;
use serde_json::Value;
pub use sigil_core::{ChatTurn, Role, SessionRecord};

pub fn history_for(store: &Store, session_id: &str, limit: usize) -> Result<Vec<Message>> {
    let mut messages: Vec<Message> = store
        .events_for_session(session_id)?
        .into_iter()
        .filter_map(message_from_event)
        .collect();

    if messages.len() > limit {
        let start = messages.len() - limit;
        messages = messages.split_off(start);
    }

    Ok(messages)
}

pub fn turns_for(store: &Store, session_id: &str) -> Result<Vec<ChatTurn>> {
    let events = store.events_for_session(session_id)?;
    let mut turns = Vec::new();
    for event in events {
        let turn = match event.kind.as_str() {
            "user_message" => string_field(&event.payload, "content").map(|content| ChatTurn {
                role: Role::User,
                content,
                agent_id: event.agent_id.clone(),
                created_at: event.created_at.clone(),
            }),
            "assistant_message" => {
                string_field(&event.payload, "content").map(|content| ChatTurn {
                    role: Role::Assistant,
                    content,
                    agent_id: event.agent_id.clone(),
                    created_at: event.created_at.clone(),
                })
            }
            _ => None,
        };
        if let Some(turn) = turn {
            turns.push(turn);
        }
    }
    Ok(turns)
}

pub fn session_events(store: &Store, session_id: &str) -> Result<Vec<StoredEvent>> {
    store.events_for_session(session_id)
}

fn message_from_event(event: StoredEvent) -> Option<Message> {
    match event.kind.as_str() {
        "user_message" => string_field(&event.payload, "content").map(Message::user),
        "assistant_message" => string_field(&event.payload, "content")
            .map(|content| Message::assistant(content, Vec::new())),
        "tool_call_finished" => {
            let call_id = string_field(&event.payload, "call_id").unwrap_or_default();
            let model_output = string_field(&event.payload, "model_output")
                .or_else(|| string_field(&event.payload, "output"))
                .unwrap_or_default();
            if call_id.is_empty() {
                None
            } else {
                Some(Message::tool_result(call_id, model_output))
            }
        }
        _ => None,
    }
}

fn string_field(payload: &Value, key: &str) -> Option<String> {
    payload
        .get(key)
        .and_then(Value::as_str)
        .map(|value| value.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::AgentRecord;
    use crate::events::{AgentEvent, Event};
    use crate::harness::context::{ToolOutputPolicy, shape_tool_output};
    use crate::provider::ProviderRecord;
    use crate::store::Store;
    use serde_json::json;

    fn store_with_session() -> Store {
        let store = Store::open_in_memory().unwrap();
        store
            .upsert_provider(&ProviderRecord {
                id: "echo".to_string(),
                kind: "echo".to_string(),
                base_url: None,
                model: None,
                secret_ref: None,
                api_key: None,
            })
            .unwrap();
        store
            .upsert_agent(&AgentRecord {
                id: "agent".to_string(),
                name: "Agent".to_string(),
                system_prompt: "test".to_string(),
                provider_id: "echo".to_string(),
                model: "echo".to_string(),
                tool_allowlist: vec![],
                policy: json!({}),
            })
            .unwrap();
        store
            .upsert_session(&SessionRecord {
                id: "sess".to_string(),
                agent_id: "agent".to_string(),
                title: None,
                metadata: json!({}),
                created_at: "now".to_string(),
                updated_at: "now".to_string(),
            })
            .unwrap();
        store
    }

    #[test]
    fn history_without_snapshot_keeps_existing_behavior() {
        let store = store_with_session();
        store
            .append_event(AgentEvent::new(
                "run_1",
                "sess",
                "agent",
                Event::UserMessage {
                    content: "hello".to_string(),
                },
            ))
            .unwrap();
        store
            .append_event(AgentEvent::new(
                "run_1",
                "sess",
                "agent",
                Event::AssistantMessage {
                    content: "hi".to_string(),
                },
            ))
            .unwrap();

        let history = history_for(&store, "sess", 20).unwrap();
        assert_eq!(history.len(), 2);
        assert_eq!(history[0].role, Role::User);
        assert_eq!(history[0].content, "hello");
        assert_eq!(history[1].role, Role::Assistant);
        assert_eq!(history[1].content, "hi");
    }

    #[test]
    fn history_prefers_model_output_and_falls_back_to_raw_output() {
        let store = store_with_session();
        store
            .append_event(AgentEvent::new(
                "run_1",
                "sess",
                "agent",
                Event::ToolCallFinished {
                    call_id: "call_1".to_string(),
                    name: "read_file".to_string(),
                    output: "raw output".to_string(),
                    model_output: "model output".to_string(),
                    output_pruned: false,
                    original_chars: 10,
                    included_chars: 10,
                    output_strategy: "none".to_string(),
                    omitted_ranges: vec![],
                },
            ))
            .unwrap();
        let legacy_event = store
            .append_event(AgentEvent::new(
                "run_2",
                "sess",
                "agent",
                Event::ToolCallFinished {
                    call_id: "call_2".to_string(),
                    name: "read_file".to_string(),
                    output: "legacy raw output".to_string(),
                    model_output: "legacy raw output".to_string(),
                    output_pruned: false,
                    original_chars: "legacy raw output".chars().count(),
                    included_chars: "legacy raw output".chars().count(),
                    output_strategy: "none".to_string(),
                    omitted_ranges: vec![],
                },
            ))
            .unwrap();
        store
            .update_event_payload(
                legacy_event.id,
                &json!({
                    "call_id": "call_2",
                    "name": "read_file",
                    "output": "legacy raw output",
                }),
            )
            .unwrap();

        let history = history_for(&store, "sess", 20).unwrap();
        assert_eq!(history[0].content, "model output");
        assert_eq!(history[1].content, "legacy raw output");
    }

    #[test]
    fn shaped_tool_output_limit_still_works_for_history_payloads() {
        let shaped = shape_tool_output(
            "read_file",
            "abcdefghijklmnopqrstuvwxyz",
            &ToolOutputPolicy::default(),
        )
        .unwrap();
        assert!(!shaped.model_output.is_empty());
    }
}
