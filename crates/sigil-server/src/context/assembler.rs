use crate::agent::Message;
use crate::context_snapshot::{ContextSnapshotRecord, ContextSnapshotScope};
use crate::memory::{MemoryQuery, MemoryRecord, MemoryScope};
use crate::session::{SessionRecord, history_for};
use crate::store::Store;
use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;

const MAX_MEMORY_CONTEXT_MEMORIES: usize = 12;
const MAX_MEMORY_CONTEXT_CHARS: usize = 8_000;
const HISTORY_LIMIT: usize = 200;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContextBundle {
    pub context_messages: Vec<Message>,
    pub history: Vec<Message>,
}

pub struct ContextAssembler {
    store: Arc<Store>,
}

impl ContextAssembler {
    pub fn new(store: Arc<Store>) -> Self {
        Self { store }
    }

    pub fn assemble(&self, agent_id: &str, session: &SessionRecord) -> Result<ContextBundle> {
        let history = history_for(&self.store, &session.id, HISTORY_LIMIT)?;

        let mut context_messages = Vec::new();

        // Project snapshot is broader context than session, so it comes first
        if let Some(project_msg) = self.load_project_snapshot(session)? {
            context_messages.push(project_msg);
        }

        // Agent-level skills provide structured instructions
        for skill_msg in self.load_skills(agent_id)? {
            context_messages.push(skill_msg);
        }

        if let Some(memory_msg) = self.load_memory_context(agent_id, session)? {
            context_messages.push(memory_msg);
        }

        Ok(ContextBundle {
            context_messages,
            history,
        })
    }

    fn load_skills(&self, agent_id: &str) -> Result<Vec<Message>> {
        let agent = match self.store.get_agent(agent_id)? {
            Some(agent) => agent,
            None => return Ok(Vec::new()),
        };

        if agent.default_skills.is_empty() {
            return Ok(Vec::new());
        }

        let mut skill_messages = Vec::new();
        for skill_id in &agent.default_skills {
            let Some(skill) = self.store.get_skill(skill_id)? else {
                continue;
            };
            if !skill.enabled {
                continue;
            }

            let mut content = format!(
                "## Skill: {}\n\n{}\n\nInstructions:\n{}",
                skill.name, skill.description, skill.instructions
            );

            if !skill.examples.is_empty() {
                content.push_str("\n\nExamples:\n");
                content.push_str(&skill.examples.join("\n---\n"));
            }

            skill_messages.push(Message::system(content));
        }

        Ok(skill_messages)
    }

    fn load_project_snapshot(&self, session: &SessionRecord) -> Result<Option<Message>> {
        let project_id = session
            .metadata
            .get("project_id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty());

        let Some(project_id) = project_id else {
            return Ok(None);
        };

        let snapshot =
            self.store
                .latest_context_snapshot(ContextSnapshotScope::Project, project_id, None)?;

        Ok(snapshot.and_then(project_snapshot_message))
    }

    fn load_memory_context(
        &self,
        agent_id: &str,
        session: &SessionRecord,
    ) -> Result<Option<Message>> {
        let mut memories = Vec::new();
        memories.extend(self.store.list_memories(&MemoryQuery {
            scope: Some(MemoryScope::Global),
            scope_id: None,
            kind: None,
            q: None,
            limit: Some(MAX_MEMORY_CONTEXT_MEMORIES),
        })?);
        if let Some(project_id) = session
            .metadata
            .get("project_id")
            .and_then(Value::as_str)
            .filter(|project_id| !project_id.is_empty())
        {
            memories.extend(self.store.list_memories(&MemoryQuery {
                scope: Some(MemoryScope::Project),
                scope_id: Some(project_id.to_string()),
                kind: None,
                q: None,
                limit: Some(MAX_MEMORY_CONTEXT_MEMORIES),
            })?);
        }
        memories.extend(self.store.list_memories(&MemoryQuery {
            scope: Some(MemoryScope::Agent),
            scope_id: Some(agent_id.to_string()),
            kind: None,
            q: None,
            limit: Some(MAX_MEMORY_CONTEXT_MEMORIES),
        })?);
        memories.extend(self.store.list_memories(&MemoryQuery {
            scope: Some(MemoryScope::Session),
            scope_id: Some(session.id.clone()),
            kind: None,
            q: None,
            limit: Some(MAX_MEMORY_CONTEXT_MEMORIES),
        })?);
        memories.truncate(MAX_MEMORY_CONTEXT_MEMORIES);
        Ok(format_memory_context_message(
            &memories,
            MAX_MEMORY_CONTEXT_CHARS,
        ))
    }
}

fn project_snapshot_message(snapshot: ContextSnapshotRecord) -> Option<Message> {
    let mut sections = vec![format!(
        "Compacted project context through event {}:",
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

fn format_memory_context_message(memories: &[MemoryRecord], max_chars: usize) -> Option<Message> {
    if memories.is_empty() || max_chars == 0 {
        return None;
    }

    let mut content = String::from("Relevant durable memories:");
    let mut content_chars = content.chars().count();
    for memory in memories {
        let line_prefix = format!(
            "\n- [{}/{} importance={}] ",
            memory.scope.as_str(),
            memory.kind,
            memory.importance
        );
        let line_prefix_chars = line_prefix.chars().count();
        if content_chars + line_prefix_chars >= max_chars {
            break;
        }
        content.push_str(&line_prefix);
        content_chars += line_prefix_chars;

        let remaining = max_chars.saturating_sub(content_chars);
        if remaining == 0 {
            break;
        }

        let memory_content = truncate_chars(&memory.content, remaining);
        content_chars += memory_content.chars().count();
        content.push_str(&memory_content);
        if content_chars >= max_chars {
            break;
        }
    }

    if content == "Relevant durable memories:" {
        return None;
    }

    Some(Message::system(content))
}

fn truncate_chars(text: &str, max_chars: usize) -> String {
    let char_count = text.chars().count();
    if char_count <= max_chars {
        return text.to_string();
    }
    if max_chars == 0 {
        return String::new();
    }
    if max_chars == 1 {
        return "…".to_string();
    }

    let mut truncated = text.chars().take(max_chars - 1).collect::<String>();
    truncated.push('…');
    truncated
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::AgentRecord;
    use crate::context_snapshot::{ContextSnapshotScope, CreateContextSnapshot};
    use crate::event::{AgentEvent, Event};
    use crate::memory::CreateMemory;
    use crate::provider::ProviderRecord;
    use crate::store::Store;
    use serde_json::json;

    fn store_with_agent_and_session(metadata: Value) -> (Arc<Store>, SessionRecord) {
        let store = Arc::new(Store::open_in_memory().unwrap());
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
                id: "agent_test".to_string(),
                name: "Agent".to_string(),
                system_prompt: "system".to_string(),
                provider_id: "echo".to_string(),
                model: "echo".to_string(),
                tool_allowlist: vec![],
                policy: json!({}),
                default_skills: vec![],
            })
            .unwrap();
        let session = SessionRecord {
            id: "sess_test".to_string(),
            agent_id: "agent_test".to_string(),
            title: None,
            metadata,
            created_at: String::new(),
            updated_at: String::new(),
        };
        store.upsert_session(&session).unwrap();
        (store, session)
    }

    #[test]
    fn assemble_returns_no_memory_message_when_no_matching_memories_exist() {
        let (store, session) = store_with_agent_and_session(json!({ "project_id": "proj-1" }));
        store
            .create_memory(&CreateMemory {
                scope: MemoryScope::Project,
                scope_id: Some("other-project".to_string()),
                kind: "fact".to_string(),
                content: "other memory".to_string(),
                metadata: json!({}),
                importance: 1,
            })
            .unwrap();
        store
            .append_event(AgentEvent::new(
                "run_history",
                &session.id,
                &session.agent_id,
                Event::UserMessage {
                    content: "earlier user".to_string(),
                },
            ))
            .unwrap();

        let bundle = ContextAssembler::new(store)
            .assemble("agent_test", &session)
            .unwrap();
        assert!(bundle.context_messages.is_empty());
        assert_eq!(bundle.history.len(), 1);
        assert_eq!(bundle.history[0].role, crate::agent::Role::User);
        assert_eq!(bundle.history[0].content, "earlier user");
    }

    #[test]
    fn assemble_formats_matching_scoped_memories_as_single_system_message() {
        let (store, session) = store_with_agent_and_session(json!({ "project_id": "proj-1" }));
        for memory in [
            CreateMemory {
                scope: MemoryScope::Global,
                scope_id: None,
                kind: "fact".to_string(),
                content: "global memory".to_string(),
                metadata: json!({}),
                importance: 7,
            },
            CreateMemory {
                scope: MemoryScope::Project,
                scope_id: Some("proj-1".to_string()),
                kind: "decision".to_string(),
                content: "project memory".to_string(),
                metadata: json!({}),
                importance: 5,
            },
            CreateMemory {
                scope: MemoryScope::Agent,
                scope_id: Some("agent_test".to_string()),
                kind: "preference".to_string(),
                content: "agent memory".to_string(),
                metadata: json!({}),
                importance: 3,
            },
            CreateMemory {
                scope: MemoryScope::Session,
                scope_id: Some(session.id.clone()),
                kind: "summary".to_string(),
                content: "session memory".to_string(),
                metadata: json!({}),
                importance: 2,
            },
        ] {
            store.create_memory(&memory).unwrap();
        }

        let bundle = ContextAssembler::new(store)
            .assemble("agent_test", &session)
            .unwrap();
        assert_eq!(bundle.history.len(), 0);
        assert_eq!(bundle.context_messages.len(), 1);
        let memory_message = &bundle.context_messages[0];
        assert_eq!(memory_message.role, crate::agent::Role::System);
        assert_eq!(
            memory_message.content,
            "Relevant durable memories:\n- [global/fact importance=7] global memory\n- [project/decision importance=5] project memory\n- [agent/preference importance=3] agent memory\n- [session/summary importance=2] session memory"
        );
    }

    #[test]
    fn assemble_preserves_snapshot_backed_history_behavior() {
        let (store, session) = store_with_agent_and_session(json!({}));
        store
            .append_event(AgentEvent::new(
                "run_before",
                &session.id,
                &session.agent_id,
                Event::UserMessage {
                    content: "before snapshot".to_string(),
                },
            ))
            .unwrap();
        let through_event_id = store
            .append_event(AgentEvent::new(
                "run_before",
                &session.id,
                &session.agent_id,
                Event::AssistantMessage {
                    content: "before assistant".to_string(),
                },
            ))
            .unwrap()
            .id;
        store
            .create_context_snapshot(&CreateContextSnapshot {
                scope_type: ContextSnapshotScope::Session,
                scope_id: session.id.clone(),
                through_event_id,
                summary: "snapshot summary".to_string(),
                pinned_facts: vec!["fact".to_string()],
                decisions: vec![],
                open_tasks: vec![],
                artifact_refs: vec![],
                token_estimate: 0,
                created_by: "test".to_string(),
            })
            .unwrap();
        store
            .append_event(AgentEvent::new(
                "run_after",
                &session.id,
                &session.agent_id,
                Event::UserMessage {
                    content: "after snapshot".to_string(),
                },
            ))
            .unwrap();

        let bundle = ContextAssembler::new(store)
            .assemble("agent_test", &session)
            .unwrap();
        assert!(bundle.context_messages.is_empty());
        assert_eq!(bundle.history.len(), 2);
        assert_eq!(bundle.history[0].role, crate::agent::Role::System);
        assert_eq!(
            bundle.history[0].content,
            "Compacted session context through event 2:\n\nsnapshot summary\n\nPinned facts:\n- fact"
        );
        assert_eq!(bundle.history[1].role, crate::agent::Role::User);
        assert_eq!(bundle.history[1].content, "after snapshot");
    }
}
