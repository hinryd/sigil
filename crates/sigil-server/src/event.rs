use anyhow::Result;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentEvent {
    pub run_id: String,
    pub session_id: String,
    pub agent_id: String,
    pub parent_run_id: Option<String>,
    pub event: Event,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Event {
    RunStarted,
    RunFinished {
        content: String,
    },
    RunFailed {
        error: String,
    },
    UserMessage {
        content: String,
    },
    AssistantMessage {
        content: String,
    },
    AssistantDelta {
        content: String,
    },
    ToolCallStarted {
        call_id: String,
        name: String,
        args: Value,
    },
    ToolCallFinished {
        call_id: String,
        name: String,
        output: String,
    },
    ToolCallFailed {
        call_id: String,
        name: String,
        error: String,
    },
    ApprovalRequested {
        approval_id: String,
        tool: String,
        args: Value,
        risk: String,
    },
    ApprovalResolved {
        approval_id: String,
        approved: bool,
    },
    AgentInvoked {
        agent_id: String,
    },
    AgentDelegated {
        from_agent: String,
        to_agent: String,
        message: String,
    },
    ServerError {
        error: String,
    },
    ProviderUsage {
        prompt_tokens: u32,
        completion_tokens: u32,
        model: String,
        run_id: String,
    },
    AdapterEnabled {
        id: String,
        kind: String,
    },
    AdapterDisabled {
        id: String,
    },
    AdapterUpdated {
        id: String,
    },
}

impl AgentEvent {
    pub fn new(run_id: &str, session_id: &str, agent_id: &str, event: Event) -> Self {
        Self {
            run_id: run_id.to_string(),
            session_id: session_id.to_string(),
            agent_id: agent_id.to_string(),
            parent_run_id: None,
            event,
        }
    }

    pub fn with_parent(mut self, parent_run_id: impl Into<String>) -> Self {
        self.parent_run_id = Some(parent_run_id.into());
        self
    }

    pub fn kind(&self) -> &'static str {
        self.event.kind()
    }

    pub fn payload(&self) -> Value {
        self.event.payload()
    }
}

impl Event {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::RunStarted => "run_started",
            Self::RunFinished { .. } => "run_finished",
            Self::RunFailed { .. } => "run_failed",
            Self::UserMessage { .. } => "user_message",
            Self::AssistantMessage { .. } => "assistant_message",
            Self::AssistantDelta { .. } => "assistant_delta",
            Self::ToolCallStarted { .. } => "tool_call_started",
            Self::ToolCallFinished { .. } => "tool_call_finished",
            Self::ToolCallFailed { .. } => "tool_call_failed",
            Self::ApprovalRequested { .. } => "approval_requested",
            Self::ApprovalResolved { .. } => "approval_resolved",
            Self::AgentInvoked { .. } => "agent_invoked",
            Self::AgentDelegated { .. } => "agent_delegated",
            Self::ProviderUsage { .. } => "provider_usage",
            Self::AdapterEnabled { .. } => "adapter_enabled",
            Self::AdapterDisabled { .. } => "adapter_disabled",
            Self::AdapterUpdated { .. } => "adapter_updated",
            Self::ServerError { .. } => "server_error",
        }
    }

    pub fn payload(&self) -> Value {
        match self {
            Self::RunStarted => json!({}),
            Self::RunFinished { content } => json!({ "content": content }),
            Self::RunFailed { error } => json!({ "error": error }),
            Self::UserMessage { content } => json!({ "content": content }),
            Self::AssistantMessage { content } => json!({ "content": content }),
            Self::AssistantDelta { content } => json!({ "content": content }),
            Self::ToolCallStarted {
                call_id,
                name,
                args,
            } => {
                json!({ "call_id": call_id, "name": name, "args": args })
            }
            Self::ToolCallFinished {
                call_id,
                name,
                output,
            } => {
                json!({ "call_id": call_id, "name": name, "output": output })
            }
            Self::ToolCallFailed {
                call_id,
                name,
                error,
            } => {
                json!({ "call_id": call_id, "name": name, "error": error })
            }
            Self::ApprovalRequested {
                approval_id,
                tool,
                args,
                risk,
            } => {
                json!({ "approval_id": approval_id, "tool": tool, "args": args, "risk": risk })
            }
            Self::ApprovalResolved {
                approval_id,
                approved,
            } => {
                json!({ "approval_id": approval_id, "approved": approved })
            }
            Self::AgentInvoked { agent_id } => json!({ "agent_id": agent_id }),
            Self::AgentDelegated {
                from_agent,
                to_agent,
                message,
            } => {
                json!({ "from_agent": from_agent, "to_agent": to_agent, "message": message })
            }
            Self::ProviderUsage {
                prompt_tokens,
                completion_tokens,
                model,
                run_id,
            } => json!({
                "prompt_tokens": prompt_tokens,
                "completion_tokens": completion_tokens,
                "model": model,
                "run_id": run_id,
            }),
            Self::AdapterEnabled { id, kind } => json!({
                "id": id,
                "kind": kind,
            }),
            Self::AdapterDisabled { id } => json!({
                "id": id,
            }),
            Self::AdapterUpdated { id } => json!({
                "id": id,
            }),
            Self::ServerError { error } => json!({ "error": error }),
        }
    }
}

#[async_trait]
pub trait EventSink: Send + Sync {
    async fn emit(&self, event: AgentEvent) -> Result<i64>;
    async fn update_payload(&self, event_id: i64, payload: Value) -> Result<()>;
}
