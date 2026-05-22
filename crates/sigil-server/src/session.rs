use crate::agent::{Message, Role};
use crate::store::{Store, StoredEvent};
use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionRecord {
    pub id: String,
    pub agent_id: String,
    pub title: Option<String>,
    #[serde(default)]
    pub metadata: Value,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatTurn {
    pub role: Role,
    pub content: String,
    pub agent_id: String,
    pub created_at: String,
}

pub fn history_for(store: &Store, session_id: &str, limit: usize) -> Result<Vec<Message>> {
    let events = store.events_for_session(session_id)?;
    let mut messages: Vec<Message> = Vec::new();
    for event in events {
        match event.kind.as_str() {
            "user_message" => {
                if let Some(content) = string_field(&event.payload, "content") {
                    messages.push(Message::user(content));
                }
            }
            "assistant_message" => {
                if let Some(content) = string_field(&event.payload, "content") {
                    messages.push(Message::assistant(content, Vec::new()));
                }
            }
            "tool_call_finished" => {
                let call_id = string_field(&event.payload, "call_id").unwrap_or_default();
                let output = string_field(&event.payload, "output").unwrap_or_default();
                if !call_id.is_empty() {
                    messages.push(Message::tool_result(call_id, output));
                }
            }
            _ => {}
        }
    }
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

fn string_field(payload: &Value, key: &str) -> Option<String> {
    payload
        .get(key)
        .and_then(Value::as_str)
        .map(|s| s.to_string())
}
