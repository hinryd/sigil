use crate::agent::ToolSpec;
use crate::harness::approvals::ApprovalRegistry;
use crate::harness::policy::{Policy, Risk};
use crate::store::Store;
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

use super::{EditFileTool, ReadFileTool, ShellTool, WriteFileTool};

pub struct RunContext {
    pub policy: Arc<Policy>,
    pub cancellation: CancellationToken,
    pub approvals: Arc<ApprovalRegistry>,
    pub store: Arc<Store>,
    pub session_id: String,
}

#[async_trait]
pub trait Tool: Send + Sync {
    fn spec(&self) -> ToolSpec;
    async fn call(&self, args: Value, ctx: &RunContext) -> Result<String>;
    fn risk(&self, _args: &Value) -> Risk {
        Risk::None
    }
}

pub struct ToolRegistry {
    tools: BTreeMap<String, Arc<dyn Tool>>,
}

impl ToolRegistry {
    pub fn new() -> Self {
        Self {
            tools: BTreeMap::new(),
        }
    }

    pub fn with_defaults() -> Self {
        let mut registry = Self::new();
        registry.insert(Arc::new(ReadFileTool));
        registry.insert(Arc::new(WriteFileTool));
        registry.insert(Arc::new(EditFileTool));
        registry.insert(Arc::new(ShellTool));
        registry
    }

    pub fn insert(&mut self, tool: Arc<dyn Tool>) {
        self.tools.insert(tool.spec().name, tool);
    }

    pub fn names(&self) -> Vec<String> {
        self.tools.keys().cloned().collect()
    }

    pub fn is_allowed(&self, allowlist: &[String], name: &str) -> bool {
        if !self.tools.contains_key(name) {
            return false;
        }
        if allowlist.is_empty() {
            return false;
        }
        allowlist.iter().any(|n| n == name)
    }

    pub fn specs(&self, allowlist: &[String]) -> Vec<ToolSpec> {
        self.tools
            .values()
            .filter(|t| {
                let name = t.spec().name;
                allowlist.iter().any(|n| n == &name)
            })
            .map(|t| t.spec())
            .collect()
    }

    pub async fn call(&self, name: &str, args: Value, ctx: &RunContext) -> Result<String> {
        let tool = self
            .tools
            .get(name)
            .ok_or_else(|| anyhow!("unknown tool: {name}"))?;
        tool.call(args, ctx).await
    }

    pub fn get(&self, name: &str) -> Option<Arc<dyn Tool>> {
        self.tools.get(name).cloned()
    }
}

impl Default for ToolRegistry {
    fn default() -> Self {
        Self::new()
    }
}
