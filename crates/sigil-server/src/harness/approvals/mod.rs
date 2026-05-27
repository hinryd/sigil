use chrono::Utc;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Mutex;

pub struct ApprovalRecord {
    pub tx: tokio::sync::oneshot::Sender<bool>,
    pub session_id: String,
    pub tool: String,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ApprovalRecordSummary {
    pub approval_id: String,
    pub tool: String,
    pub session_id: String,
    pub created_at: String,
}

pub struct ApprovalRegistry {
    pub pending: Mutex<HashMap<String, ApprovalRecord>>,
}

impl Default for ApprovalRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl ApprovalRegistry {
    pub fn new() -> Self {
        Self {
            pending: Mutex::new(HashMap::new()),
        }
    }

    pub fn register(
        &self,
        approval_id: String,
        session_id: String,
        tool: String,
    ) -> tokio::sync::oneshot::Receiver<bool> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.pending.lock().unwrap().insert(
            approval_id,
            ApprovalRecord {
                tx,
                session_id,
                tool,
                created_at: Utc::now().to_rfc3339(),
            },
        );
        rx
    }

    pub fn resolve(&self, approval_id: &str) -> Option<ApprovalRecord> {
        self.pending.lock().unwrap().remove(approval_id)
    }

    pub fn list_pending(&self) -> Vec<ApprovalRecordSummary> {
        let mut approvals: Vec<_> = self
            .pending
            .lock()
            .unwrap()
            .iter()
            .map(|(approval_id, record)| ApprovalRecordSummary {
                approval_id: approval_id.clone(),
                tool: record.tool.clone(),
                session_id: record.session_id.clone(),
                created_at: record.created_at.clone(),
            })
            .collect();
        approvals.sort_by(|left, right| {
            left.created_at
                .cmp(&right.created_at)
                .then_with(|| left.approval_id.cmp(&right.approval_id))
        });
        approvals
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn register_then_list_pending_includes_summary() {
        let registry = ApprovalRegistry::new();
        let _rx = registry.register("approval-1".into(), "session-1".into(), "shell".into());
        assert!(registry.pending.lock().unwrap().contains_key("approval-1"));

        let pending = registry.list_pending();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].approval_id, "approval-1");
        assert_eq!(pending[0].session_id, "session-1");
        assert_eq!(pending[0].tool, "shell");
        assert!(pending[0].created_at.starts_with("2"));
    }

    #[test]
    fn resolve_removes_approval_and_omits_from_list() {
        let registry = ApprovalRegistry::new();
        let _rx = registry.register("approval-2".into(), "session-2".into(), "edit_file".into());
        assert_eq!(registry.list_pending().len(), 1);

        let resolved = registry.resolve("approval-2");
        assert!(resolved.is_some());
        assert_eq!(resolved.unwrap().tool, "edit_file");
        assert!(registry.list_pending().is_empty());
    }

    #[test]
    fn list_pending_is_sorted_by_created_at_then_approval_id() {
        // Manually insert records with known timestamps to test sort stability.
        let registry = ApprovalRegistry::new();
        {
            let mut pending = registry.pending.lock().unwrap();
            let (tx1, _) = tokio::sync::oneshot::channel();
            let (tx2, _) = tokio::sync::oneshot::channel();
            let (tx3, _) = tokio::sync::oneshot::channel();
            pending.insert(
                "b-id".to_string(),
                ApprovalRecord {
                    tx: tx1,
                    session_id: "sess".to_string(),
                    tool: "tool1".to_string(),
                    created_at: "2025-01-01T00:00:00Z".to_string(),
                },
            );
            pending.insert(
                "a-id".to_string(),
                ApprovalRecord {
                    tx: tx2,
                    session_id: "sess".to_string(),
                    tool: "tool2".to_string(),
                    created_at: "2025-01-01T00:00:00Z".to_string(),
                },
            );
            pending.insert(
                "c-id".to_string(),
                ApprovalRecord {
                    tx: tx3,
                    session_id: "sess".to_string(),
                    tool: "tool3".to_string(),
                    created_at: "2024-01-01T00:00:00Z".to_string(),
                },
            );
        }

        let pending = registry.list_pending();
        // Sorted by created_at asc, then approval_id asc.
        assert_eq!(pending[0].approval_id, "c-id");
        assert_eq!(pending[1].approval_id, "a-id");
        assert_eq!(pending[2].approval_id, "b-id");
    }

    #[test]
    fn default_constructor_matches_new() {
        let a = ApprovalRegistry::new();
        let b: ApprovalRegistry = Default::default();
        assert_eq!(a.list_pending().len(), b.list_pending().len());
    }

    #[test]
    fn resolve_missing_returns_none() {
        let registry = ApprovalRegistry::new();
        assert!(registry.resolve("nonexistent").is_none());
    }

    #[test]
    fn multiple_registrations_all_present_in_list() {
        let registry = ApprovalRegistry::new();
        let _rx1 = registry.register("a1".into(), "s1".into(), "t1".into());
        let _rx2 = registry.register("a2".into(), "s2".into(), "t2".into());
        let _rx3 = registry.register("a3".into(), "s3".into(), "t3".into());
        assert_eq!(registry.list_pending().len(), 3);
    }
}
