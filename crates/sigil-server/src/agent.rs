use crate::event::{AgentEvent, Event, EventSink};
use crate::tool::ToolRegistry;
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    System,
    User,
    Assistant,
    Tool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolRequest {
    pub call_id: String,
    pub name: String,
    #[serde(default)]
    pub args: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Message {
    pub role: Role,
    pub content: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tool_calls: Vec<ToolRequest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
}

impl Message {
    pub fn system(content: impl Into<String>) -> Self {
        Self {
            role: Role::System,
            content: content.into(),
            tool_calls: Vec::new(),
            tool_call_id: None,
        }
    }

    pub fn user(content: impl Into<String>) -> Self {
        Self {
            role: Role::User,
            content: content.into(),
            tool_calls: Vec::new(),
            tool_call_id: None,
        }
    }

    pub fn assistant(content: impl Into<String>, tool_calls: Vec<ToolRequest>) -> Self {
        Self {
            role: Role::Assistant,
            content: content.into(),
            tool_calls,
            tool_call_id: None,
        }
    }

    pub fn tool_result(call_id: impl Into<String>, content: impl Into<String>) -> Self {
        Self {
            role: Role::Tool,
            content: content.into(),
            tool_calls: Vec::new(),
            tool_call_id: Some(call_id.into()),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct AgentRecord {
    pub id: String,
    pub name: String,
    pub system_prompt: String,
    pub provider_id: String,
    pub model: String,
    #[serde(default)]
    pub tool_allowlist: Vec<String>,
    #[serde(default)]
    pub policy: Value,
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
    async fn complete(&self, call: ProviderCall) -> Result<Message>;
}

pub struct Agent {
    record: AgentRecord,
    provider: Arc<dyn Provider>,
    tools: Arc<ToolRegistry>,
    max_steps: usize,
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

    pub async fn run(
        &self,
        run_id: String,
        session_id: String,
        parent_run_id: Option<String>,
        input: String,
        history: Vec<Message>,
        sink: Arc<dyn EventSink>,
    ) -> Result<String> {
        let agent_id = self.record.id.clone();
        let emit = |event: Event| {
            let mut e = AgentEvent::new(&run_id, &session_id, &agent_id, event);
            e.parent_run_id = parent_run_id.clone();
            e
        };

        sink.emit(emit(Event::RunStarted)).await?;
        sink.emit(emit(Event::UserMessage {
            content: input.clone(),
        }))
        .await?;

        tracing::debug!(
            agent_id = %self.record.id,
            run_id = %run_id,
            tools = self.record.tool_allowlist.len(),
            "agent run started"
        );

        let mut messages = vec![Message::system(self.record.system_prompt.clone())];
        messages.extend(history);
        messages.push(Message::user(input));

        let specs = self.tools.specs(&self.record.tool_allowlist);

        for _ in 0..self.max_steps {
            let reply = self
                .provider
                .complete(ProviderCall {
                    model: self.record.model.clone(),
                    messages: messages.clone(),
                    tools: specs.clone(),
                })
                .await?;

            if !reply.content.is_empty() {
                sink.emit(emit(Event::AssistantMessage {
                    content: reply.content.clone(),
                }))
                .await?;
            }
            messages.push(reply.clone());

            if reply.tool_calls.is_empty() {
                sink.emit(emit(Event::RunFinished {
                    content: reply.content.clone(),
                }))
                .await?;
                return Ok(reply.content);
            }

            for request in reply.tool_calls {
                tracing::debug!(
                    agent_id = %self.record.id,
                    run_id = %run_id,
                    tool = %request.name,
                    call_id = %request.call_id,
                    "tool call dispatched"
                );
                if !self.tools.is_allowed(&self.record.tool_allowlist, &request.name) {
                    let error = format!("tool not allowed: {}", request.name);
                    sink.emit(emit(Event::ToolCallFailed {
                        call_id: request.call_id.clone(),
                        name: request.name.clone(),
                        error: error.clone(),
                    }))
                    .await?;
                    messages.push(Message::tool_result(request.call_id, error));
                    continue;
                }
                sink.emit(emit(Event::ToolCallStarted {
                    call_id: request.call_id.clone(),
                    name: request.name.clone(),
                    args: request.args.clone(),
                }))
                .await?;
                match self.tools.call(&request.name, request.args).await {
                    Ok(output) => {
                        sink.emit(emit(Event::ToolCallFinished {
                            call_id: request.call_id.clone(),
                            name: request.name.clone(),
                            output: output.clone(),
                        }))
                        .await?;
                        messages.push(Message::tool_result(request.call_id, output));
                    }
                    Err(error) => {
                        let text = error.to_string();
                        sink.emit(emit(Event::ToolCallFailed {
                            call_id: request.call_id.clone(),
                            name: request.name.clone(),
                            error: text.clone(),
                        }))
                        .await?;
                        messages.push(Message::tool_result(request.call_id, text));
                    }
                }
            }
        }

        let error = "max steps exceeded".to_string();
        sink.emit(emit(Event::RunFailed {
            error: error.clone(),
        }))
        .await?;
        Err(anyhow!(error))
    }
}

pub fn new_id(prefix: &str) -> String {
    format!("{}_{}", prefix, Uuid::new_v4().simple())
}
