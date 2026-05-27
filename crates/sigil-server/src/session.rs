use crate::agent::Message;
use crate::context_snapshot::{ContextSnapshotRecord, ContextSnapshotScope};
use crate::store::{Store, StoredEvent};
use anyhow::Result;
use serde_json::Value;
pub use sigil_core::{ChatTurn, Role, SessionRecord};

pub fn history_for(store: &Store, session_id: &str, limit: usize) -> Result<Vec<Message>> {
    let snapshot =
        store.latest_context_snapshot(ContextSnapshotScope::Session, session_id, None)?;
    let replay_after = snapshot.as_ref().map(|snapshot| snapshot.through_event_id);
    let events = store.events_for_session(session_id)?;
    let mut messages: Vec<Message> = events
        .into_iter()
        .filter(|event| replay_after.is_none_or(|after| event.id > after))
        .filter_map(message_from_event)
        .collect();

    if messages.len() > limit {
        let start = messages.len() - limit;
        messages = messages.split_off(start);
    }

    if let Some(snapshot_message) = snapshot.and_then(snapshot_message) {
        messages.insert(0, snapshot_message);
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

fn snapshot_message(snapshot: ContextSnapshotRecord) -> Option<Message> {
    let mut sections = vec![format!(
        "Compacted session context through event {}:",
        snapshot.through_event_id
    )];

    let summary = snapshot.summary.trim();
    if !summary.is_empty() {
        sections.push(summary.to_string());
    }
    push_snapshot_section(&mut sections, "Pinned facts", &snapshot.pinned_facts);
    push_snapshot_section(&mut sections, "Decisions", &snapshot.decisions);
    push_snapshot_section(&mut sections, "Open tasks", &snapshot.open_tasks);
    push_snapshot_section(&mut sections, "Artifact refs", &snapshot.artifact_refs);

    if sections.len() == 1 {
        None
    } else {
        Some(Message::system(sections.join("\n\n")))
    }
}

fn push_snapshot_section(sections: &mut Vec<String>, label: &str, items: &[String]) {
    let items = items
        .iter()
        .map(|item| item.trim())
        .filter(|item| !item.is_empty())
        .map(|item| format!("- {item}"))
        .collect::<Vec<_>>();
    if items.is_empty() {
        return;
    }
    sections.push(format!("{label}:\n{}", items.join("\n")));
}

fn string_field(payload: &Value, key: &str) -> Option<String> {
    payload
        .get(key)
        .and_then(Value::as_str)
        .map(|s| s.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::AgentRecord;
    use crate::context::{ToolOutputPolicy, shape_tool_output};
    use crate::context_snapshot::{ContextSnapshotScope, CreateContextSnapshot};
    use crate::event::{AgentEvent, Event};
    use crate::provider::ProviderRecord;
    use crate::store::Store;
    use serde_json::json;

    #[test]
    fn history_prefers_model_output_and_falls_back_to_raw_output() {
        let store = Store::open_in_memory().unwrap();
        let session_id = "sess_test";
        let agent_id = "agent_test";
        let run_id = "run_test";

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
                id: agent_id.to_string(),
                name: "Agent".to_string(),
                system_prompt: "system".to_string(),
                provider_id: "echo".to_string(),
                model: "echo".to_string(),
                tool_allowlist: vec![],
                policy: json!({}),
                default_skills: vec![],
            })
            .unwrap();

        let raw_output = format!("{}{}", "HEAD", "x".repeat(13_000));
        let shaped = shape_tool_output("shell", &raw_output, &ToolOutputPolicy::default());
        assert!(shaped.pruned);

        let shaped_event = store
            .append_event(AgentEvent::new(
                run_id,
                session_id,
                agent_id,
                Event::ToolCallFinished {
                    call_id: "call_new".to_string(),
                    name: "shell".to_string(),
                    output: raw_output.clone(),
                    model_output: shaped.model_output.clone(),
                    output_pruned: true,
                    original_chars: shaped.original_chars,
                    included_chars: shaped.included_chars,
                    output_strategy: shaped.strategy.as_str().to_string(),
                    artifact_id: None,
                    omitted_ranges: shaped.omitted_ranges.clone(),
                },
            ))
            .unwrap();

        let legacy_event = store
            .append_event(AgentEvent::new(
                run_id,
                session_id,
                agent_id,
                Event::ToolCallFinished {
                    call_id: "call_old".to_string(),
                    name: "shell".to_string(),
                    output: "legacy raw output".to_string(),
                    model_output: "legacy raw output".to_string(),
                    output_pruned: false,
                    original_chars: "legacy raw output".chars().count(),
                    included_chars: "legacy raw output".chars().count(),
                    output_strategy: "unchanged".to_string(),
                    artifact_id: None,
                    omitted_ranges: Vec::new(),
                },
            ))
            .unwrap();

        store
            .update_event_payload(
                legacy_event.id,
                &json!({
                    "call_id": "call_old",
                    "name": "shell",
                    "output": "legacy raw output",
                }),
            )
            .unwrap();

        assert_eq!(
            shaped_event.payload.get("output").and_then(Value::as_str),
            Some(raw_output.as_str())
        );
        assert_eq!(
            shaped_event
                .payload
                .get("model_output")
                .and_then(Value::as_str),
            Some(shaped.model_output.as_str())
        );
        assert_eq!(
            shaped_event
                .payload
                .get("output_pruned")
                .and_then(Value::as_bool),
            Some(true)
        );

        let history = history_for(&store, session_id, 10).unwrap();

        assert_eq!(history.len(), 2);
        assert_eq!(history[0].tool_call_id.as_deref(), Some("call_new"));
        assert_eq!(history[0].content, shaped.model_output);
        assert_ne!(history[0].content, raw_output);
        assert_eq!(history[1].tool_call_id.as_deref(), Some("call_old"));
        assert_eq!(history[1].content, "legacy raw output");
    }

    #[test]
    fn history_without_snapshot_keeps_existing_behavior() {
        let store = Store::open_in_memory().unwrap();
        store
            .append_event(AgentEvent::new(
                "run_test",
                "sess_test",
                "agent_test",
                Event::UserMessage {
                    content: "first".to_string(),
                },
            ))
            .unwrap();
        store
            .append_event(AgentEvent::new(
                "run_test",
                "sess_test",
                "agent_test",
                Event::AssistantMessage {
                    content: "second".to_string(),
                },
            ))
            .unwrap();
        store
            .append_event(AgentEvent::new(
                "run_test",
                "sess_test",
                "agent_test",
                Event::UserMessage {
                    content: "third".to_string(),
                },
            ))
            .unwrap();

        let history = history_for(&store, "sess_test", 2).unwrap();
        assert_eq!(history.len(), 2);
        assert_eq!(history[0].role, Role::Assistant);
        assert_eq!(history[0].content, "second");
        assert_eq!(history[1].role, Role::User);
        assert_eq!(history[1].content, "third");
    }

    #[test]
    fn history_uses_latest_session_snapshot_and_replays_only_later_events() {
        let store = Store::open_in_memory().unwrap();
        let session_id = "sess_snapshot";
        let agent_id = "agent_snapshot";
        let run_id = "run_snapshot";

        let first_user = store
            .append_event(AgentEvent::new(
                run_id,
                session_id,
                agent_id,
                Event::UserMessage {
                    content: "before snapshot user".to_string(),
                },
            ))
            .unwrap();
        let second_assistant = store
            .append_event(AgentEvent::new(
                run_id,
                session_id,
                agent_id,
                Event::AssistantMessage {
                    content: "before snapshot assistant".to_string(),
                },
            ))
            .unwrap();
        let third_tool = store
            .append_event(AgentEvent::new(
                run_id,
                session_id,
                agent_id,
                Event::ToolCallFinished {
                    call_id: "call_before".to_string(),
                    name: "shell".to_string(),
                    output: "before output".to_string(),
                    model_output: "before output".to_string(),
                    output_pruned: false,
                    original_chars: 13,
                    included_chars: 13,
                    output_strategy: "unchanged".to_string(),
                    artifact_id: None,
                    omitted_ranges: Vec::new(),
                },
            ))
            .unwrap();
        let after_user = store
            .append_event(AgentEvent::new(
                run_id,
                session_id,
                agent_id,
                Event::UserMessage {
                    content: "after snapshot user".to_string(),
                },
            ))
            .unwrap();
        let after_assistant = store
            .append_event(AgentEvent::new(
                run_id,
                session_id,
                agent_id,
                Event::AssistantMessage {
                    content: "after snapshot assistant".to_string(),
                },
            ))
            .unwrap();

        store
            .create_context_snapshot(&CreateContextSnapshot {
                scope_type: ContextSnapshotScope::Session,
                scope_id: session_id.to_string(),
                through_event_id: third_tool.id,
                summary: "Conversation compacted".to_string(),
                pinned_facts: vec!["User prefers concise answers".to_string()],
                open_tasks: vec!["Finish the current fix".to_string()],
                decisions: vec!["Use the echo provider in tests".to_string()],
                artifact_refs: vec!["artifact_123".to_string()],
                token_estimate: 256,
                created_by: "test".to_string(),
            })
            .unwrap();

        let history = history_for(&store, session_id, 10).unwrap();
        assert_eq!(history.len(), 3);
        assert_eq!(history[0].role, Role::System);
        assert!(history[0].content.starts_with(&format!(
            "Compacted session context through event {}:",
            third_tool.id
        )));
        assert!(history[0].content.contains("Conversation compacted"));
        assert!(
            history[0]
                .content
                .contains("Pinned facts:\n- User prefers concise answers")
        );
        assert!(
            history[0]
                .content
                .contains("Decisions:\n- Use the echo provider in tests")
        );
        assert!(
            history[0]
                .content
                .contains("Open tasks:\n- Finish the current fix")
        );
        assert!(
            history[0]
                .content
                .contains("Artifact refs:\n- artifact_123")
        );
        assert_eq!(history[1].role, Role::User);
        assert_eq!(history[1].content, "after snapshot user");
        assert_eq!(history[2].role, Role::Assistant);
        assert_eq!(history[2].content, "after snapshot assistant");
        assert!(
            history
                .iter()
                .all(|message| message.content != "before snapshot user")
        );
        assert!(
            history
                .iter()
                .all(|message| message.content != "before snapshot assistant")
        );
        assert!(
            history
                .iter()
                .all(|message| message.content != "before output")
        );

        let stored_events = session_events(&store, session_id).unwrap();
        assert_eq!(stored_events.len(), 5);
        assert_eq!(stored_events[0].id, first_user.id);
        assert_eq!(stored_events[1].id, second_assistant.id);
        assert_eq!(stored_events[2].id, third_tool.id);
        assert_eq!(stored_events[3].id, after_user.id);
        assert_eq!(stored_events[4].id, after_assistant.id);
    }
}
