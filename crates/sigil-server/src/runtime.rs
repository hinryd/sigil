use crate::agent::{Agent, AgentRecord, Provider, new_id};
use crate::event::{AgentEvent, Event, EventSink};
use crate::log::LogBus;
use crate::provider::ProviderRegistry;
use crate::session::{SessionRecord, history_for};
use crate::store::{Store, StoredEvent};
use crate::tool::ToolRegistry;
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use chrono::Utc;
use serde_json::Value;
use std::sync::Arc;
use tokio::sync::broadcast;

#[derive(Debug, Clone, Default)]
pub struct InvokeRequest {
    pub agent_id: String,
    pub session_id: Option<String>,
    pub message: String,
    pub metadata: Value,
    pub parent_run_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct InvokeStarted {
    pub run_id: String,
    pub session_id: String,
    pub agent_id: String,
}

pub struct Runtime {
    store: Arc<Store>,
    providers: Arc<ProviderRegistry>,
    tools: Arc<ToolRegistry>,
    bus: broadcast::Sender<StoredEvent>,
    logs: Arc<LogBus>,
}

impl Runtime {
    pub fn new(
        store: Arc<Store>,
        providers: Arc<ProviderRegistry>,
        tools: Arc<ToolRegistry>,
        bus: broadcast::Sender<StoredEvent>,
        logs: Arc<LogBus>,
    ) -> Self {
        Self {
            store,
            providers,
            tools,
            bus,
            logs,
        }
    }

    pub fn store(&self) -> &Arc<Store> {
        &self.store
    }

    pub fn providers(&self) -> &Arc<ProviderRegistry> {
        &self.providers
    }

    pub fn tools(&self) -> &Arc<ToolRegistry> {
        &self.tools
    }

    pub fn subscribe(&self) -> broadcast::Receiver<StoredEvent> {
        self.bus.subscribe()
    }

    pub fn logs(&self) -> &Arc<LogBus> {
        &self.logs
    }

    pub fn sink(&self) -> Arc<dyn EventSink> {
        Arc::new(RuntimeSink {
            store: self.store.clone(),
            bus: self.bus.clone(),
        })
    }

    pub fn ensure_session(
        &self,
        session_id: Option<String>,
        agent_id: &str,
        metadata: Value,
    ) -> Result<SessionRecord> {
        if let Some(id) = session_id {
            if let Some(existing) = self.store.get_session(&id)? {
                self.store.touch_session(&id)?;
                return Ok(existing);
            }
            let now = Utc::now().to_rfc3339();
            let record = SessionRecord {
                id,
                agent_id: agent_id.to_string(),
                title: None,
                metadata,
                created_at: now.clone(),
                updated_at: now,
            };
            self.store.upsert_session(&record)?;
            return Ok(record);
        }
        let id = new_id("sess");
        let now = Utc::now().to_rfc3339();
        let record = SessionRecord {
            id,
            agent_id: agent_id.to_string(),
            title: None,
            metadata,
            created_at: now.clone(),
            updated_at: now,
        };
        self.store.upsert_session(&record)?;
        Ok(record)
    }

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
        let session = self.ensure_session(
            request.session_id,
            &request.agent_id,
            request.metadata,
        )?;
        let history = history_for(&self.store, &session.id, 200)?;
        let run_id = new_id("run");
        tracing::info!(
            agent_id = %request.agent_id,
            session_id = %session.id,
            run_id = %run_id,
            history = history.len(),
            "runtime invoke"
        );
        let started = InvokeStarted {
            run_id: run_id.clone(),
            session_id: session.id.clone(),
            agent_id: request.agent_id.clone(),
        };
        let sink = self.sink();
        let session_id = session.id.clone();
        let agent_id = request.agent_id.clone();
        let parent = request.parent_run_id.clone();
        sink.emit(AgentEvent::new(
            &run_id,
            &session_id,
            &agent_id,
            Event::AgentInvoked {
                agent_id: agent_id.clone(),
            },
        ))
        .await?;
        let message = request.message;
        let run_id_async = run_id.clone();
        tokio::spawn(async move {
            if let Err(error) = agent
                .run(
                    run_id_async.clone(),
                    session_id.clone(),
                    parent.clone(),
                    message,
                    history,
                    sink.clone(),
                )
                .await
            {
                let mut event = AgentEvent::new(
                    &run_id_async,
                    &session_id,
                    &agent_id,
                    Event::RunFailed {
                        error: error.to_string(),
                    },
                );
                event.parent_run_id = parent;
                let _ = sink.emit(event).await;
            }
        });
        Ok(started)
    }
}

pub struct RuntimeSink {
    store: Arc<Store>,
    bus: broadcast::Sender<StoredEvent>,
}

#[async_trait]
impl EventSink for RuntimeSink {
    async fn emit(&self, event: AgentEvent) -> Result<()> {
        let stored = self.store.append_event(event)?;
        let _ = self.bus.send(stored);
        Ok(())
    }
}
