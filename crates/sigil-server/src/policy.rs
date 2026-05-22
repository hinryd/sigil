use crate::agent::AgentRecord;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::path::PathBuf;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum Risk {
    None,
    Low,
    High,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Policy {
    #[serde(default)]
    pub allowed_tools: Vec<String>,
    #[serde(default)]
    pub allowed_paths: Vec<PathBuf>,
    #[serde(default = "default_shell_allowed")]
    pub shell_allowed: bool,
    #[serde(default = "default_approval_timeout")]
    pub approval_timeout_secs: u64,
    #[serde(default)]
    pub risk_overrides: HashMap<String, Risk>,
}

fn default_shell_allowed() -> bool {
    true
}

fn default_approval_timeout() -> u64 {
    300
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            allowed_tools: Vec::new(),
            allowed_paths: vec![get_home_dir()],
            shell_allowed: true,
            approval_timeout_secs: 300,
            risk_overrides: HashMap::new(),
        }
    }
}

impl Policy {
    pub fn from_agent(record: &AgentRecord) -> Self {
        let mut policy: Self = serde_json::from_value(record.policy.clone()).unwrap_or_default();
        if policy.allowed_tools.is_empty() {
            policy.allowed_tools = record.tool_allowlist.clone();
        }
        if policy.allowed_paths.is_empty() {
            policy.allowed_paths = vec![get_home_dir()];
        }
        policy
    }

    pub fn allows_tool(&self, name: &str) -> bool {
        self.allowed_tools.iter().any(|t| t == name)
    }
}

pub fn get_home_dir() -> PathBuf {
    std::env::var("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|_| ".".into())
}

pub fn merge_policy(record: &AgentRecord) -> Value {
    serde_json::to_value(Policy::from_agent(record)).unwrap_or(Value::Null)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_policy_from_agent() {
        // Test defaulting
        let record = AgentRecord {
            id: "agent-1".to_string(),
            name: "test".to_string(),
            system_prompt: "".to_string(),
            provider_id: "".to_string(),
            model: "".to_string(),
            tool_allowlist: vec!["tool_a".to_string(), "tool_b".to_string()],
            policy: json!({}),
        };
        let policy = Policy::from_agent(&record);
        assert_eq!(policy.allowed_tools, vec!["tool_a", "tool_b"]);
        assert_eq!(policy.allowed_paths, vec![get_home_dir()]);
        assert!(policy.shell_allowed);
        assert_eq!(policy.approval_timeout_secs, 300);

        // Test override behavior
        let record_with_override = AgentRecord {
            id: "agent-1".to_string(),
            name: "test".to_string(),
            system_prompt: "".to_string(),
            provider_id: "".to_string(),
            model: "".to_string(),
            tool_allowlist: vec!["tool_a".to_string()],
            policy: json!({
                "allowed_tools": ["tool_c"],
                "allowed_paths": ["/tmp/xyz"],
                "shell_allowed": false,
                "approval_timeout_secs": 120,
                "risk_overrides": { "write_file": "high" }
            }),
        };
        let policy2 = Policy::from_agent(&record_with_override);
        assert_eq!(policy2.allowed_tools, vec!["tool_c"]);
        assert_eq!(policy2.allowed_paths, vec![PathBuf::from("/tmp/xyz")]);
        assert!(!policy2.shell_allowed);
        assert_eq!(policy2.approval_timeout_secs, 120);
        assert_eq!(policy2.risk_overrides.get("write_file"), Some(&Risk::High));
    }
}
