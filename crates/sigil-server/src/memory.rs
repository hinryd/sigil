use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum MemoryScope {
    Global,
    User,
    Project,
    Agent,
    Session,
    Task,
    Skill,
    Workspace,
}

impl MemoryScope {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Global => "global",
            Self::User => "user",
            Self::Project => "project",
            Self::Agent => "agent",
            Self::Session => "session",
            Self::Task => "task",
            Self::Skill => "skill",
            Self::Workspace => "workspace",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "global" => Some(Self::Global),
            "user" => Some(Self::User),
            "project" => Some(Self::Project),
            "agent" => Some(Self::Agent),
            "session" => Some(Self::Session),
            "task" => Some(Self::Task),
            "skill" => Some(Self::Skill),
            "workspace" => Some(Self::Workspace),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemoryRecord {
    pub id: String,
    pub scope: MemoryScope,
    pub scope_id: Option<String>,
    pub kind: String,
    pub content: String,
    pub metadata: Value,
    pub importance: i64,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateMemory {
    pub scope: MemoryScope,
    pub scope_id: Option<String>,
    pub kind: String,
    pub content: String,
    pub metadata: Value,
    pub importance: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct UpdateMemory {
    pub kind: Option<String>,
    pub content: Option<String>,
    pub metadata: Option<Value>,
    pub importance: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct MemoryQuery {
    pub scope: Option<MemoryScope>,
    pub scope_id: Option<String>,
    pub kind: Option<String>,
    pub q: Option<String>,
    pub limit: Option<usize>,
}

#[cfg(test)]
mod tests {
    use super::MemoryScope;

    #[test]
    fn memory_scope_round_trips_known_values() {
        let cases = [
            (MemoryScope::Global, "global"),
            (MemoryScope::User, "user"),
            (MemoryScope::Project, "project"),
            (MemoryScope::Agent, "agent"),
            (MemoryScope::Session, "session"),
            (MemoryScope::Task, "task"),
            (MemoryScope::Skill, "skill"),
            (MemoryScope::Workspace, "workspace"),
        ];

        for (scope, text) in cases {
            assert_eq!(scope.as_str(), text);
            assert_eq!(MemoryScope::parse(text), Some(scope));
        }
    }
}
