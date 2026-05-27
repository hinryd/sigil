use anyhow::{Result, anyhow};
use futures_util::StreamExt;
use serde_json::Value;
use sigil_core::{Message, ToolRequest};

use super::provider::ProviderCall;
use super::run_events::RunEvents;
use super::runner::Agent;
use crate::events::Event;
use crate::harness::tools::RunContext;

impl Agent {
    pub(super) async fn collect_provider_turn(
        &self,
        messages: &[Message],
        specs: &[super::provider::ToolSpec],
        events: &RunEvents,
        ctx: &RunContext,
    ) -> Result<Message> {
        let mut stream = self
            .provider
            .stream(ProviderCall {
                model: self.record.model.clone(),
                messages: messages.to_vec(),
                tools: specs.to_vec(),
            })
            .await?;

        let mut content = String::new();
        let mut tool_calls = Vec::new();
        let mut raw_args = Vec::new();
        let mut assistant_event_id: Option<i64> = None;

        while let Some(chunk_res) = stream.next().await {
            if ctx.cancellation.is_cancelled() {
                events
                    .emit(Event::RunFailed {
                        error: "cancelled".to_string(),
                    })
                    .await?;
                return Err(anyhow!("cancelled"));
            }

            let chunk = chunk_res?;
            if let Some(delta) = chunk.delta {
                if !delta.is_empty() {
                    content.push_str(&delta);
                    if assistant_event_id.is_none() {
                        let event_id = events
                            .emit(Event::AssistantMessage {
                                content: String::new(),
                            })
                            .await?;
                        assistant_event_id = Some(event_id);
                    }
                    events
                        .emit(Event::AssistantDelta {
                            content: delta.clone(),
                        })
                        .await?;
                    if let Some(event_id) = assistant_event_id {
                        events
                            .update_payload(
                                event_id,
                                serde_json::json!({
                                    "content": content,
                                }),
                            )
                            .await?;
                    }
                }
            }

            if let Some(tool_delta) = chunk.tool_call_delta {
                let index = tool_delta.index as usize;
                while tool_calls.len() <= index {
                    tool_calls.push(ToolRequest {
                        call_id: String::new(),
                        name: String::new(),
                        args: Value::Null,
                    });
                    raw_args.push(String::new());
                }
                let tool_call = &mut tool_calls[index];
                if let Some(id) = tool_delta.id {
                    tool_call.call_id.push_str(&id);
                }
                if let Some(name) = tool_delta.name {
                    tool_call.name.push_str(&name);
                }
                if let Some(args) = tool_delta.arguments {
                    raw_args[index].push_str(&args);
                }
            }
        }

        for (index, tool_call) in tool_calls.iter_mut().enumerate() {
            if !raw_args[index].is_empty() {
                tool_call.args = serde_json::from_str(&raw_args[index]).unwrap_or(Value::Null);
            }
        }

        Ok(Message::assistant(content, tool_calls))
    }
}
