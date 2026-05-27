use crate::provider::ProviderChunk;
use anyhow::Result;
use async_trait::async_trait;
use futures_util::stream::{BoxStream, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sigil_core::{Message, ToolRequest};

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct RunBudget {
    pub max_steps: usize,
    pub max_wall_time_secs: u64,
    pub max_tool_calls: usize,
    pub max_prompt_tokens: usize,
    pub max_completion_tokens: usize,
    #[serde(default)]
    pub used: RunBudgetUsage,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct RunBudgetUsage {
    pub steps: usize,
    pub tool_calls: usize,
    pub prompt_tokens: usize,
    pub completion_tokens: usize,
}

impl Default for RunBudget {
    fn default() -> Self {
        Self {
            max_steps: 12,
            max_wall_time_secs: 300,
            max_tool_calls: 24,
            max_prompt_tokens: 8000,
            max_completion_tokens: 4000,
            used: RunBudgetUsage::default(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProviderCall {
    pub model: String,
    pub messages: Vec<Message>,
    pub tools: Vec<ToolSpec>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolSpec {
    pub name: String,
    pub description: String,
    pub parameters: Value,
}

#[async_trait]
pub trait Provider: Send + Sync {
    async fn stream(&self, call: ProviderCall)
    -> Result<BoxStream<'static, Result<ProviderChunk>>>;

    async fn complete(&self, call: ProviderCall) -> Result<Message> {
        let mut stream = self.stream(call).await?;
        let mut content = String::new();
        let mut tool_calls = Vec::new();
        let mut raw_args = Vec::new();

        while let Some(chunk_res) = stream.next().await {
            let chunk = chunk_res?;
            if let Some(delta) = chunk.delta {
                content.push_str(&delta);
            }
            if let Some(tool_delta) = chunk.tool_call_delta {
                let idx = tool_delta.index as usize;
                while tool_calls.len() <= idx {
                    tool_calls.push(ToolRequest {
                        call_id: String::new(),
                        name: String::new(),
                        args: Value::Null,
                    });
                    raw_args.push(String::new());
                }
                let tc = &mut tool_calls[idx];
                if let Some(id) = tool_delta.id {
                    tc.call_id.push_str(&id);
                }
                if let Some(name) = tool_delta.name {
                    tc.name.push_str(&name);
                }
                if let Some(args) = tool_delta.arguments {
                    raw_args[idx].push_str(&args);
                }
            }
        }

        for (i, tc) in tool_calls.iter_mut().enumerate() {
            if !raw_args[i].is_empty() {
                tc.args = serde_json::from_str(&raw_args[i]).unwrap_or(Value::Null);
            }
        }

        Ok(Message::assistant(content, tool_calls))
    }
}
