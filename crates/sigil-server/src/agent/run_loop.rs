use crate::events::{Event, EventSink};
use crate::harness::tools::RunContext;
use anyhow::{Result, anyhow};
use sigil_core::Message;
use std::sync::Arc;

use super::run_events::RunEvents;
use super::runner::Agent;

impl Agent {
    #[allow(clippy::too_many_arguments)]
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
        let events = RunEvents::new(
            run_id.clone(),
            session_id,
            self.record.id.clone(),
            parent_run_id,
            sink,
        );

        events.emit(Event::RunStarted).await?;
        events
            .emit(Event::UserMessage {
                content: input.clone(),
            })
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
                events
                    .emit(Event::RunFailed {
                        error: "cancelled".to_string(),
                    })
                    .await?;
                return Err(anyhow!("cancelled"));
            }

            let reply = self
                .collect_provider_turn(&messages, &specs, &events, &ctx)
                .await?;
            messages.push(reply.clone());

            if reply.tool_calls.is_empty() {
                events
                    .emit(Event::RunFinished {
                        content: reply.content.clone(),
                    })
                    .await?;
                return Ok(reply.content);
            }

            for tool_call in reply.tool_calls {
                self.execute_tool_call(tool_call, &events, &ctx, &mut messages)
                    .await?;
            }
        }

        let error = "max steps exceeded".to_string();
        events
            .emit(Event::RunFailed {
                error: error.clone(),
            })
            .await?;
        Err(anyhow!(error))
    }
}
