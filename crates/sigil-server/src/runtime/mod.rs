mod invoke;
mod maintenance;
mod recovery;
pub mod registry;
mod runs;
mod sink;

pub use sink::RuntimeSink;

use crate::events::{AgentEvent, EventSink};
use crate::harness::approvals::ApprovalRegistry;
use crate::harness::policy::Policy;
use crate::harness::tools::ToolRegistry;
use crate::logs::LogBus;
use crate::provider::ProviderRegistry;
use crate::runtime::registry::RunRegistry;
use crate::store::{Store, StoredEvent};
use anyhow::{Result, anyhow};
use serde::{Deserialize, Serialize};
use serde_json::Value;
pub use sigil_core::InvokeStarted;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, Default)]
pub struct InvokeRequest {
    pub agent_id: String,
    pub session_id: Option<String>,
    pub message: String,
    pub metadata: Value,
    pub parent_run_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RunInboxMessageKind {
    Message,
    Interrupt,
    Steering,
    UserMessage,
}

pub struct Runtime {
    pub(super) store: Arc<Store>,
    pub(super) providers: Arc<ProviderRegistry>,
    pub(super) tools: Arc<ToolRegistry>,
    pub(super) bus: broadcast::Sender<StoredEvent>,
    logs: Arc<LogBus>,
    pub(super) run_registry: Arc<RunRegistry>,
    cancellations: Mutex<HashMap<String, CancellationToken>>,
    policies: Mutex<HashMap<String, Arc<Policy>>>,
    pub(super) approvals: Arc<ApprovalRegistry>,
    pub(super) started_at: Instant,
}

impl Runtime {
    pub fn new(
        store: Arc<Store>,
        providers: Arc<ProviderRegistry>,
        tools: Arc<ToolRegistry>,
        bus: broadcast::Sender<StoredEvent>,
        logs: Arc<LogBus>,
    ) -> Self {
        Self {
            store,
            providers,
            tools,
            bus,
            logs,
            run_registry: Arc::new(RunRegistry::new()),
            cancellations: Mutex::new(HashMap::new()),
            policies: Mutex::new(HashMap::new()),
            approvals: Arc::new(ApprovalRegistry::new()),
            started_at: Instant::now(),
        }
    }

    pub fn approvals(&self) -> &Arc<ApprovalRegistry> {
        &self.approvals
    }

    pub fn get_policy(&self, agent_id: &str) -> Result<Arc<Policy>> {
        let mut cache = self.policies.lock().unwrap();
        if let Some(policy) = cache.get(agent_id) {
            return Ok(policy.clone());
        }
        let record = self
            .store
            .get_agent(agent_id)?
            .ok_or_else(|| anyhow!("unknown agent for policy: {agent_id}"))?;
        let policy = Arc::new(Policy::from_agent(&record));
        cache.insert(agent_id.to_string(), policy.clone());
        Ok(policy)
    }

    pub fn invalidate_policy(&self, agent_id: &str) {
        self.policies.lock().unwrap().remove(agent_id);
    }

    pub fn register_cancellation(&self, run_id: String, token: CancellationToken) {
        self.cancellations.lock().unwrap().insert(run_id, token);
    }

    pub fn remove_cancellation(&self, run_id: &str) {
        self.cancellations.lock().unwrap().remove(run_id);
    }

    pub fn cancel_run(&self, run_id: &str) -> bool {
        if let Some(token) = self.cancellations.lock().unwrap().remove(run_id) {
            token.cancel();
            true
        } else {
            false
        }
    }

    pub fn store(&self) -> &Arc<Store> {
        &self.store
    }

    pub fn providers(&self) -> &Arc<ProviderRegistry> {
        &self.providers
    }

    pub fn tools(&self) -> &Arc<ToolRegistry> {
        &self.tools
    }

    pub fn emit_event(&self, event: AgentEvent) -> Result<StoredEvent> {
        let stored = self.store.append_event(event)?;
        let _ = self.bus.send(stored.clone());
        Ok(stored)
    }

    pub fn subscribe(&self) -> broadcast::Receiver<StoredEvent> {
        self.bus.subscribe()
    }

    pub fn logs(&self) -> &Arc<LogBus> {
        &self.logs
    }

    pub fn sink(&self) -> Arc<dyn EventSink> {
        Arc::new(RuntimeSink {
            store: self.store.clone(),
            bus: self.bus.clone(),
        })
    }
}
