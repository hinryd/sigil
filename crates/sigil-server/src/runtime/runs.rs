use anyhow::Result;

use super::Runtime;

impl Runtime {
    pub fn get_run_registry(&self) -> &std::sync::Arc<crate::runtime::registry::RunRegistry> {
        &self.run_registry
    }

    pub fn get_run_state(&self, run_id: &str) -> Option<crate::runtime::registry::ActiveRunState> {
        self.run_registry.get(run_id)
    }

    pub fn send_run_message(
        &self,
        run_id: &str,
        kind: crate::runtime::RunInboxMessageKind,
        content: String,
        _meta: serde_json::Value,
    ) -> Result<()> {
        let msg = crate::runtime::registry::RunInboxMessage {
            id: crate::agent::new_id("msg"),
            run_id: run_id.to_string(),
            kind: format!("{:?}", kind),
            content,
            created_at: chrono::Utc::now().to_rfc3339(),
        };
        self.run_registry
            .send_message(msg)
            .map_err(|error| anyhow::anyhow!("{}", error))?;
        Ok(())
    }

    pub fn drain_run_inbox(
        &self,
        run_id: &str,
    ) -> Result<Vec<crate::runtime::registry::RunInboxMessage>> {
        Ok(self.run_registry.drain_inbox(run_id))
    }

    pub fn list_active_runs(&self) -> Vec<crate::runtime::registry::ActiveRunState> {
        self.run_registry.list_active()
    }

    pub fn list_pending_approvals(&self) -> Vec<serde_json::Value> {
        self.approvals
            .list_pending()
            .into_iter()
            .map(|approval| {
                serde_json::json!({
                    "approval_id": approval.approval_id,
                    "session_id": approval.session_id,
                    "tool": approval.tool,
                    "created_at": approval.created_at,
                })
            })
            .collect()
    }

    pub fn active_run_count(&self) -> usize {
        self.run_registry.count()
    }

    pub fn uptime_secs(&self) -> u64 {
        self.started_at.elapsed().as_secs()
    }
}
