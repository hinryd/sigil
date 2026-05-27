use crate::harness::tools::ToolRegistry;
use sigil_core::AgentRecord;
use std::sync::Arc;
use uuid::Uuid;

use super::provider::Provider;

pub struct Agent {
    pub(super) record: AgentRecord,
    pub(super) provider: Arc<dyn Provider>,
    pub(super) tools: Arc<ToolRegistry>,
    pub(super) max_steps: usize,
}

impl Agent {
    pub fn new(record: AgentRecord, provider: Arc<dyn Provider>, tools: Arc<ToolRegistry>) -> Self {
        Self {
            record,
            provider,
            tools,
            max_steps: 12,
        }
    }

    pub fn with_max_steps(mut self, max_steps: usize) -> Self {
        self.max_steps = max_steps;
        self
    }

    pub fn record(&self) -> &AgentRecord {
        &self.record
    }
}

pub fn new_id(prefix: &str) -> String {
    format!("{}_{}", prefix, Uuid::new_v4().simple())
}
