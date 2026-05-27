use crate::agent::{Agent, AgentRecord, Provider};
use crate::events::{AgentEvent, Event};
use crate::harness::run::RunHarness;
use anyhow::{Result, anyhow};
use sigil_core::InvokeStarted;
use std::sync::Arc;

use super::{InvokeRequest, Runtime};

impl Runtime {
    pub fn load_agent(&self, agent_id: &str) -> Result<Agent> {
        let record = self
            .store
            .get_agent(agent_id)?
            .ok_or_else(|| anyhow!("unknown agent: {agent_id}"))?;
        self.build_agent(record)
    }

    pub fn build_agent(&self, record: AgentRecord) -> Result<Agent> {
        let provider = self.resolve_provider(&record.provider_id)?;
        Ok(Agent::new(record, provider, self.tools.clone()))
    }

    fn resolve_provider(&self, provider_id: &str) -> Result<Arc<dyn Provider>> {
        if let Some(provider) = self.providers.get(provider_id) {
            return Ok(provider);
        }
        let record = self
            .store
            .get_provider(provider_id)?
            .ok_or_else(|| anyhow!("unknown provider: {provider_id}"))?;
        let provider = self.providers.build_from_record(&record)?;
        self.providers.insert(provider_id, provider.clone());
        Ok(provider)
    }

    pub async fn invoke(self: Arc<Self>, request: InvokeRequest) -> Result<InvokeStarted> {
        let agent = self.load_agent(&request.agent_id)?;
        let policy = self.get_policy(&request.agent_id)?;
        let harness = RunHarness::new(self.store.clone(), self.approvals.clone());
        let environment = harness.prepare(&request, policy, self.sink())?;

        tracing::info!(
            agent_id = %request.agent_id,
            session_id = %environment.session.id,
            run_id = %environment.run_id,
            history = environment.history.len(),
            "runtime invoke"
        );

        let started = InvokeStarted {
            run_id: environment.run_id.clone(),
            session_id: environment.session.id.clone(),
            agent_id: request.agent_id.clone(),
            queued: false,
        };
        let session_id = environment.session.id.clone();
        let agent_id = request.agent_id.clone();
        let parent = request.parent_run_id.clone();
        environment
            .sink
            .emit(AgentEvent::new(
                &environment.run_id,
                &session_id,
                &agent_id,
                Event::AgentInvoked {
                    agent_id: agent_id.clone(),
                },
            ))
            .await?;
        let message = request.message;
        let run_id_async = environment.run_id.clone();
        self.register_cancellation(run_id_async.clone(), environment.cancellation.clone());

        let self_clone = self.clone();
        tokio::spawn(async move {
            let res = agent
                .run(
                    run_id_async.clone(),
                    session_id.clone(),
                    parent.clone(),
                    message,
                    environment.history,
                    environment.sink.clone(),
                    environment.context,
                )
                .await;
            self_clone.remove_cancellation(&run_id_async);
            if let Err(error) = res {
                let mut event = AgentEvent::new(
                    &run_id_async,
                    &session_id,
                    &agent_id,
                    Event::RunFailed {
                        error: error.to_string(),
                    },
                );
                event.parent_run_id = parent;
                let _ = environment.sink.emit(event).await;
            }
        });
        Ok(started)
    }
}
