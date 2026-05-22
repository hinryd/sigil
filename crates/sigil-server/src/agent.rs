use crate::event::{AgentEvent, Event, EventSink};
use crate::policy::Risk;
use crate::provider::ProviderChunk;
use crate::tool::{RunContext, ToolRegistry};
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use futures_util::stream::{BoxStream, StreamExt};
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

    #[allow(clippy::too_many_arguments, clippy::collapsible_if)]
    pub async fn run(
        &self,
        run_id: String,
        session_id: String,
        parent_run_id: Option<String>,
        input: String,
        history: Vec<Message>,
        sink: Arc<dyn EventSink>,
        ctx: RunContext,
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
            if ctx.cancellation.is_cancelled() {
                sink.emit(emit(Event::RunFailed {
                    error: "cancelled".to_string(),
                }))
                .await?;
                return Err(anyhow!("cancelled"));
            }

            let mut stream = self
                .provider
                .stream(ProviderCall {
                    model: self.record.model.clone(),
                    messages: messages.clone(),
                    tools: specs.clone(),
                })
                .await?;

            let mut content = String::new();
            let mut tool_calls = Vec::new();
            let mut raw_args = Vec::new();
            let mut assistant_event_id: Option<i64> = None;

            while let Some(chunk_res) = stream.next().await {
                if ctx.cancellation.is_cancelled() {
                    sink.emit(emit(Event::RunFailed {
                        error: "cancelled".to_string(),
                    }))
                    .await?;
                    return Err(anyhow!("cancelled"));
                }
                let chunk = chunk_res?;
                if let Some(delta) = chunk.delta {
                    if !delta.is_empty() {
                        content.push_str(&delta);
                        if assistant_event_id.is_none() {
                            let ev_id = sink
                                .emit(emit(Event::AssistantMessage {
                                    content: String::new(),
                                }))
                                .await?;
                            assistant_event_id = Some(ev_id);
                        }
                        sink.emit(emit(Event::AssistantDelta {
                            content: delta.clone(),
                        }))
                        .await?;
                        if let Some(ev_id) = assistant_event_id {
                            sink.update_payload(
                                ev_id,
                                serde_json::json!({
                                    "content": content,
                                }),
                            )
                            .await?;
                        }
                    }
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

            let reply = Message::assistant(content, tool_calls);
            messages.push(reply.clone());

            if reply.tool_calls.is_empty() {
                sink.emit(emit(Event::RunFinished {
                    content: reply.content.clone(),
                }))
                .await?;
                return Ok(reply.content);
            }

            for request in reply.tool_calls {
                if ctx.cancellation.is_cancelled() {
                    sink.emit(emit(Event::RunFailed {
                        error: "cancelled".to_string(),
                    }))
                    .await?;
                    return Err(anyhow!("cancelled"));
                }
                tracing::debug!(
                    agent_id = %self.record.id,
                    run_id = %run_id,
                    tool = %request.name,
                    call_id = %request.call_id,
                    "tool call dispatched"
                );
                if !self
                    .tools
                    .is_allowed(&self.record.tool_allowlist, &request.name)
                {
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

                let mut risk = Risk::None;
                if let Some(tool) = self.tools.get(&request.name) {
                    risk = tool.risk(&request.args);
                }
                if let Some(&override_risk) = ctx.policy.risk_overrides.get(&request.name) {
                    risk = override_risk;
                }

                let session_policy = ctx.store.get_session_policy(&ctx.session_id).ok().flatten();
                if let Some(sp) = &session_policy {
                    if sp.mode == "manual_per_call" {
                        if risk == Risk::None || risk == Risk::Low {
                            risk = Risk::High;
                        }
                    }
                }

                let mut approved = true;
                if risk == Risk::High {
                    approved = false;
                    if let Some(sp) = &session_policy {
                        if sp.mode == "session_approved" {
                            if let Some(tools) = sp.payload.get("tools").and_then(Value::as_array) {
                                if tools.iter().any(|t| t.as_str() == Some(&request.name)) {
                                    approved = true;
                                }
                            }
                        } else if sp.mode == "whitelist_bash" && request.name == "shell" {
                            if let Some(commands) =
                                sp.payload.get("commands").and_then(Value::as_array)
                            {
                                let cmd_str = request
                                    .args
                                    .get("cmd")
                                    .and_then(Value::as_str)
                                    .unwrap_or("");
                                if commands.iter().any(|c| {
                                    if let Some(w) = c.as_str() {
                                        cmd_str.trim().starts_with(w.trim())
                                    } else {
                                        false
                                    }
                                }) {
                                    approved = true;
                                }
                            }
                        }
                    }

                    if !approved {
                        let approval_id = uuid::Uuid::new_v4().to_string();
                        let rx = ctx.approvals.register(
                            approval_id.clone(),
                            session_id.clone(),
                            request.name.clone(),
                        );
                        sink.emit(emit(Event::ApprovalRequested {
                            approval_id: approval_id.clone(),
                            tool: request.name.clone(),
                            args: request.args.clone(),
                            risk: format!("{:?}", risk).to_lowercase(),
                        }))
                        .await?;

                        let timeout =
                            std::time::Duration::from_secs(ctx.policy.approval_timeout_secs);
                        let approved_res = tokio::select! {
                            res = rx => res.unwrap_or(false),
                            _ = tokio::time::sleep(timeout) => false,
                        };

                        sink.emit(emit(Event::ApprovalResolved {
                            approval_id,
                            approved: approved_res,
                        }))
                        .await?;

                        if approved_res {
                            approved = true;
                        } else {
                            let error = "approval rejected".to_string();
                            sink.emit(emit(Event::RunFailed {
                                error: error.clone(),
                            }))
                            .await?;
                            return Err(anyhow!(error));
                        }
                    }
                }

                if !approved {
                    continue;
                }

                sink.emit(emit(Event::ToolCallStarted {
                    call_id: request.call_id.clone(),
                    name: request.name.clone(),
                    args: request.args.clone(),
                }))
                .await?;
                match self.tools.call(&request.name, request.args, &ctx).await {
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
