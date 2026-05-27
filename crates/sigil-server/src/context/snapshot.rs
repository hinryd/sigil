use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ContextSnapshotScope {
    Session,
    Task,
    Project,
}

impl ContextSnapshotScope {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Session => "session",
            Self::Task => "task",
            Self::Project => "project",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "session" => Some(Self::Session),
            "task" => Some(Self::Task),
            "project" => Some(Self::Project),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContextSnapshotRecord {
    pub id: String,
    pub scope_type: ContextSnapshotScope,
    pub scope_id: String,
    pub through_event_id: i64,
    pub summary: String,
    pub pinned_facts: Vec<String>,
    pub open_tasks: Vec<String>,
    pub decisions: Vec<String>,
    pub artifact_refs: Vec<String>,
    pub token_estimate: i64,
    pub created_by: String,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateContextSnapshot {
    pub scope_type: ContextSnapshotScope,
    pub scope_id: String,
    pub through_event_id: i64,
    pub summary: String,
    pub pinned_facts: Vec<String>,
    pub open_tasks: Vec<String>,
    pub decisions: Vec<String>,
    pub artifact_refs: Vec<String>,
    pub token_estimate: i64,
    pub created_by: String,
}

#[cfg(test)]
mod tests {
    use super::ContextSnapshotScope;

    #[test]
    fn context_snapshot_scope_round_trips_known_values() {
        let cases = [
            (ContextSnapshotScope::Session, "session"),
            (ContextSnapshotScope::Task, "task"),
            (ContextSnapshotScope::Project, "project"),
        ];

        for (scope, text) in cases {
            assert_eq!(scope.as_str(), text);
            assert_eq!(ContextSnapshotScope::parse(text), Some(scope));
        }
    }

    #[test]
    fn context_snapshot_scope_rejects_unknown_values() {
        assert_eq!(ContextSnapshotScope::parse("workspace"), None);
    }
}
