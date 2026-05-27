use crate::events::Event;
use crate::harness::policy::Risk;
use crate::harness::tools::RunContext;
use anyhow::{Result, anyhow};
use serde_json::Value;
use sigil_core::{Message, ToolRequest};

use super::run_events::RunEvents;
use super::runner::Agent;

impl Agent {
    pub(super) async fn execute_tool_call(
        &self,
        request: ToolRequest,
        events: &RunEvents,
        ctx: &RunContext,
        messages: &mut Vec<Message>,
    ) -> Result<()> {
        if ctx.cancellation.is_cancelled() {
            events
                .emit(Event::RunFailed {
                    error: "cancelled".to_string(),
                })
                .await?;
            return Err(anyhow!("cancelled"));
        }

        tracing::debug!(
            agent_id = %self.record.id,
            run_id = %events.run_id(),
            tool = %request.name,
            call_id = %request.call_id,
            "tool call dispatched"
        );

        if !self
            .tools
            .is_allowed(&self.record.tool_allowlist, &request.name)
        {
            let error = format!("tool not allowed: {}", request.name);
            events
                .emit(Event::ToolCallFailed {
                    call_id: request.call_id.clone(),
                    name: request.name.clone(),
                    error: error.clone(),
                })
                .await?;
            messages.push(Message::tool_result(request.call_id, error));
            return Ok(());
        }

        self.require_approval_if_needed(&request, events, ctx)
            .await?;

        events
            .emit(Event::ToolCallStarted {
                call_id: request.call_id.clone(),
                name: request.name.clone(),
                args: request.args.clone(),
            })
            .await?;

        match self.tools.call(&request.name, request.args, ctx).await {
            Ok(output) => {
                events
                    .emit(Event::ToolCallFinished {
                        call_id: request.call_id.clone(),
                        name: request.name.clone(),
                        output: output.clone(),
                        model_output: output.clone(),
                        output_pruned: false,
                        original_chars: output.len(),
                        included_chars: output.len(),
                        output_strategy: "none".to_string(),
                        omitted_ranges: vec![],
                    })
                    .await?;
                messages.push(Message::tool_result(request.call_id, output));
            }
            Err(error) => {
                let text = error.to_string();
                events
                    .emit(Event::ToolCallFailed {
                        call_id: request.call_id.clone(),
                        name: request.name.clone(),
                        error: text.clone(),
                    })
                    .await?;
                messages.push(Message::tool_result(request.call_id, text));
            }
        }

        Ok(())
    }

    async fn require_approval_if_needed(
        &self,
        request: &ToolRequest,
        events: &RunEvents,
        ctx: &RunContext,
    ) -> Result<()> {
        let mut risk = Risk::None;
        if let Some(tool) = self.tools.get(&request.name) {
            risk = tool.risk(&request.args);
        }
        if let Some(&override_risk) = ctx.policy.risk_overrides.get(&request.name) {
            risk = override_risk;
        }

        let session_policy = ctx.store.get_session_policy(&ctx.session_id).ok().flatten();
        if let Some(policy) = &session_policy {
            if policy.mode == "manual_per_call" && (risk == Risk::None || risk == Risk::Low) {
                risk = Risk::High;
            }
        }

        if risk != Risk::High {
            return Ok(());
        }

        if let Some(policy) = &session_policy {
            if policy.mode == "session_approved" {
                if let Some(tools) = policy.payload.get("tools").and_then(Value::as_array) {
                    if tools
                        .iter()
                        .any(|tool| tool.as_str() == Some(&request.name))
                    {
                        return Ok(());
                    }
                }
            } else if policy.mode == "whitelist_bash" && request.name == "shell" {
                if let Some(commands) = policy.payload.get("commands").and_then(Value::as_array) {
                    let command = request
                        .args
                        .get("cmd")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    if commands.iter().any(|candidate| {
                        candidate
                            .as_str()
                            .is_some_and(|allowed| command.trim().starts_with(allowed.trim()))
                    }) {
                        return Ok(());
                    }
                }
            }
        }

        let approval_id = uuid::Uuid::new_v4().to_string();
        let receiver = ctx.approvals.register(
            approval_id.clone(),
            events.session_id().to_string(),
            request.name.clone(),
        );
        events
            .emit(Event::ApprovalRequested {
                approval_id: approval_id.clone(),
                tool: request.name.clone(),
                args: request.args.clone(),
                risk: format!("{:?}", risk).to_lowercase(),
            })
            .await?;

        let timeout = std::time::Duration::from_secs(ctx.policy.approval_timeout_secs);
        let approved = tokio::select! {
            result = receiver => result.unwrap_or(false),
            _ = tokio::time::sleep(timeout) => false,
        };

        events
            .emit(Event::ApprovalResolved {
                approval_id,
                approved,
            })
            .await?;

        if approved {
            Ok(())
        } else {
            let error = "approval rejected".to_string();
            events
                .emit(Event::RunFailed {
                    error: error.clone(),
                })
                .await?;
            Err(anyhow!(error))
        }
    }
}
