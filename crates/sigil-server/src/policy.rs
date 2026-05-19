use crate::agent::AgentRecord;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Policy {
    #[serde(default)]
    pub allowed_tools: Vec<String>,
    #[serde(default)]
    pub allowed_paths: Vec<String>,
    #[serde(default)]
    pub shell_allowed: bool,
    #[serde(default)]
    pub approval_required: bool,
}

impl Policy {
    pub fn from_agent(record: &AgentRecord) -> Self {
        let mut policy: Self = serde_json::from_value(record.policy.clone()).unwrap_or_default();
        if policy.allowed_tools.is_empty() {
            policy.allowed_tools = record.tool_allowlist.clone();
        }
        policy
    }

    pub fn allows_tool(&self, name: &str) -> bool {
        self.allowed_tools.iter().any(|t| t == name)
    }
}

pub fn merge_policy(record: &AgentRecord) -> Value {
    serde_json::to_value(Policy::from_agent(record)).unwrap_or(Value::Null)
}
