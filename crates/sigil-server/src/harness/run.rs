use crate::agent::new_id;
use crate::domain::sessions::{SessionRecord, history_for};
use crate::events::EventSink;
use crate::harness::approvals::ApprovalRegistry;
use crate::harness::environment::RunEnvironment;
use crate::harness::policy::Policy;
use crate::harness::tools::RunContext;
use crate::runtime::InvokeRequest;
use crate::store::Store;
use anyhow::Result;
use chrono::Utc;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

pub struct RunHarness {
    store: Arc<Store>,
    approvals: Arc<ApprovalRegistry>,
}

impl RunHarness {
    pub fn new(store: Arc<Store>, approvals: Arc<ApprovalRegistry>) -> Self {
        Self { store, approvals }
    }

    pub fn prepare(
        &self,
        request: &InvokeRequest,
        policy: Arc<Policy>,
        sink: Arc<dyn EventSink>,
    ) -> Result<RunEnvironment> {
        let session = self.ensure_session(
            request.session_id.clone(),
            &request.agent_id,
            request.metadata.clone(),
        )?;
        let history = history_for(&self.store, &session.id, 200)?;
        let run_id = new_id("run");
        let cancellation = CancellationToken::new();
        let context = RunContext {
            policy,
            cancellation: cancellation.clone(),
            approvals: self.approvals.clone(),
            store: self.store.clone(),
            session_id: session.id.clone(),
        };

        Ok(RunEnvironment {
            run_id,
            session,
            history,
            sink,
            context,
            cancellation,
        })
    }

    fn ensure_session(
        &self,
        session_id: Option<String>,
        agent_id: &str,
        metadata: serde_json::Value,
    ) -> Result<SessionRecord> {
        if let Some(id) = session_id {
            if let Some(existing) = self.store.get_session(&id)? {
                self.store.touch_session(&id)?;
                return Ok(existing);
            }
            let now = Utc::now().to_rfc3339();
            let record = SessionRecord {
                id,
                agent_id: agent_id.to_string(),
                title: None,
                metadata,
                created_at: now.clone(),
                updated_at: now,
            };
            self.store.upsert_session(&record)?;
            return Ok(record);
        }

        let id = new_id("sess");
        let now = Utc::now().to_rfc3339();
        let record = SessionRecord {
            id,
            agent_id: agent_id.to_string(),
            title: None,
            metadata,
            created_at: now.clone(),
            updated_at: now,
        };
        self.store.upsert_session(&record)?;
        Ok(record)
    }
}
