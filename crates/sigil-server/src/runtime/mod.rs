pub mod registry;

use crate::agent::{Agent, AgentRecord, Provider, new_id};
use crate::event::{AgentEvent, Event, EventSink};
use crate::log::LogBus;
use crate::policy::Policy;
use crate::provider::ProviderRegistry;
use crate::run_registry::RunRegistry;
use crate::session::{SessionRecord, history_for};
use crate::store::{Store, StoredEvent};
use crate::tool::{RunContext, ToolRegistry};
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::Value;
pub use sigil_core::InvokeStarted;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, Default)]
pub struct InvokeRequest {
    pub agent_id: String,
    pub session_id: Option<String>,
    pub message: String,
    pub metadata: Value,
    pub parent_run_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RunInboxMessageKind {
    Message,
    Interrupt,
    Steering,
    UserMessage,
}

pub struct ApprovalRecord {
    pub tx: tokio::sync::oneshot::Sender<bool>,
    pub session_id: String,
    pub tool: String,
}

pub struct ApprovalRegistry {
    pub pending: Mutex<HashMap<String, ApprovalRecord>>,
}

impl Default for ApprovalRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl ApprovalRegistry {
    pub fn new() -> Self {
        Self {
            pending: Mutex::new(HashMap::new()),
        }
    }

    pub fn register(
        &self,
        approval_id: String,
        session_id: String,
        tool: String,
    ) -> tokio::sync::oneshot::Receiver<bool> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.pending.lock().unwrap().insert(
            approval_id,
            ApprovalRecord {
                tx,
                session_id,
                tool,
            },
        );
        rx
    }

    pub fn resolve(&self, approval_id: &str) -> Option<ApprovalRecord> {
        self.pending.lock().unwrap().remove(approval_id)
    }
}

pub struct Runtime {
    store: Arc<Store>,
    providers: Arc<ProviderRegistry>,
    tools: Arc<ToolRegistry>,
    bus: broadcast::Sender<StoredEvent>,
    logs: Arc<LogBus>,
    run_registry: Arc<RunRegistry>,
    cancellations: Mutex<HashMap<String, CancellationToken>>,
    policies: Mutex<HashMap<String, Arc<Policy>>>,
    approvals: Arc<ApprovalRegistry>,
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
            run_registry: Arc::new(RunRegistry::new()),
            cancellations: Mutex::new(HashMap::new()),
            policies: Mutex::new(HashMap::new()),
            approvals: Arc::new(ApprovalRegistry::new()),
        }
    }

    pub fn approvals(&self) -> &Arc<ApprovalRegistry> {
        &self.approvals
    }

    pub fn get_policy(&self, agent_id: &str) -> Result<Arc<Policy>> {
        let mut cache = self.policies.lock().unwrap();
        if let Some(policy) = cache.get(agent_id) {
            return Ok(policy.clone());
        }
        let record = self
            .store
            .get_agent(agent_id)?
            .ok_or_else(|| anyhow!("unknown agent for policy: {agent_id}"))?;
        let policy = Arc::new(Policy::from_agent(&record));
        cache.insert(agent_id.to_string(), policy.clone());
        Ok(policy)
    }

    pub fn invalidate_policy(&self, agent_id: &str) {
        self.policies.lock().unwrap().remove(agent_id);
    }

    pub fn register_cancellation(&self, run_id: String, token: CancellationToken) {
        self.cancellations.lock().unwrap().insert(run_id, token);
    }

    pub fn remove_cancellation(&self, run_id: &str) {
        self.cancellations.lock().unwrap().remove(run_id);
    }

    pub fn cancel_run(&self, run_id: &str) -> bool {
        if let Some(token) = self.cancellations.lock().unwrap().remove(run_id) {
            token.cancel();
            true
        } else {
            false
        }
    }

    pub fn recover_interrupted(&self) -> Result<()> {
        let events = self.store.events_after(0, 100_000)?;
        let mut runs = HashMap::<String, Vec<StoredEvent>>::new();
        for event in events {
            runs.entry(event.run_id.clone()).or_default().push(event);
        }

        for (run_id, run_events) in runs {
            let has_started = run_events.iter().any(|e| e.kind == "run_started");
            let has_finished = run_events
                .iter()
                .any(|e| e.kind == "run_finished" || e.kind == "run_failed");

            if has_started && !has_finished {
                let first_ev = &run_events[0];
                let agent_id = first_ev.agent_id.clone();
                let session_id = first_ev.session_id.clone();
                let parent_run_id = first_ev.parent_run_id.clone();

                let interrupted_event = AgentEvent {
                    run_id: run_id.clone(),
                    session_id: session_id.clone(),
                    agent_id: agent_id.clone(),
                    parent_run_id,
                    event: Event::RunFailed {
                        error: "interrupted by restart".to_string(),
                    },
                };
                self.store.append_event(interrupted_event)?;

                for ev in &run_events {
                    if ev.kind == "assistant_message" {
                        let mut payload = ev.payload.clone();
                        if let Some(obj) = payload.as_object_mut() {
                            obj.insert("interrupted".to_string(), Value::Bool(true));
                            self.store.update_event_payload(ev.id, &payload)?;
                        }
                    }
                }
            }
        }
        Ok(())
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

    pub fn emit_event(&self, event: AgentEvent) -> Result<StoredEvent> {
        let stored = self.store.append_event(event)?;
        let _ = self.bus.send(stored.clone());
        Ok(stored)
    }

    pub fn subscribe(&self) -> broadcast::Receiver<StoredEvent> {
        self.bus.subscribe()
    }

    pub fn logs(&self) -> &Arc<LogBus> {
        &self.logs
    }

    #[allow(clippy::collapsible_if)]
    pub fn start_retention_cleanup(self: &Arc<Self>) {
        let this = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
                if let Ok(Some(hours_str)) = this.store.get_setting("delta_retention_hours") {
                    if let Ok(hours) = hours_str.parse::<i64>()
                        && hours > 0
                    {
                        match this.store.cleanup_deltas(hours) {
                            Ok(count) => {
                                if count > 0 {
                                    tracing::info!(
                                        count,
                                        "cleaned up delta events older than {hours}h"
                                    );
                                }
                            }
                            Err(e) => tracing::warn!(?e, "delta retention cleanup failed"),
                        }
                    }
                }
            }
        });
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
        let session =
            self.ensure_session(request.session_id, &request.agent_id, request.metadata)?;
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
            queued: false,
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
        let policy = self.get_policy(&request.agent_id)?;
        let token = CancellationToken::new();
        self.register_cancellation(run_id.clone(), token.clone());

        let ctx = RunContext {
            policy,
            cancellation: token.clone(),
            approvals: self.approvals.clone(),
            store: self.store.clone(),
            session_id: session_id.clone(),
        };

        let self_clone = self.clone();
        tokio::spawn(async move {
            let res = agent
                .run(
                    run_id_async.clone(),
                    session_id.clone(),
                    parent.clone(),
                    message,
                    history,
                    sink.clone(),
                    ctx,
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
                let _ = sink.emit(event).await;
            }
        });
        Ok(started)
    }

    pub fn get_run_registry(&self) -> &Arc<RunRegistry> {
        &self.run_registry
    }
    pub fn get_run_state(&self, run_id: &str) -> Option<crate::run_registry::ActiveRunState> {
        self.run_registry.get(run_id)
    }
    pub fn send_run_message(
        &self,
        run_id: &str,
        kind: crate::runtime::RunInboxMessageKind,
        content: String,
        _meta: serde_json::Value,
    ) -> Result<()> {
        let msg = crate::run_registry::RunInboxMessage {
            id: crate::agent::new_id("msg"),
            run_id: run_id.to_string(),
            kind: format!("{:?}", kind),
            content,
            created_at: chrono::Utc::now().to_rfc3339(),
        };
        self.run_registry
            .send_message(msg)
            .map_err(|e| anyhow::anyhow!("{}", e))?;
        Ok(())
    }
    pub fn drain_run_inbox(
        &self,
        run_id: &str,
    ) -> Result<Vec<crate::run_registry::RunInboxMessage>> {
        Ok(self.run_registry.drain_inbox(run_id))
    }
    pub fn list_active_runs(&self) -> Vec<crate::run_registry::ActiveRunState> {
        self.run_registry.list_active()
    }
    pub fn list_pending_approvals(&self) -> Vec<serde_json::Value> {
        vec![]
    }
    pub fn active_run_count(&self) -> usize {
        self.run_registry.count()
    }
    pub fn start_dequeue_task(self: &Arc<Self>) {}
    pub fn uptime_secs(&self) -> u64 {
        0
    }
}

pub struct RuntimeSink {
    store: Arc<Store>,
    bus: broadcast::Sender<StoredEvent>,
}

#[async_trait]
impl EventSink for RuntimeSink {
    async fn emit(&self, event: AgentEvent) -> Result<i64> {
        let stored = self.store.append_event(event)?;
        let id = stored.id;
        let _ = self.bus.send(stored);
        Ok(id)
    }

    async fn update_payload(&self, event_id: i64, payload: Value) -> Result<()> {
        self.store.update_event_payload(event_id, &payload)
    }
}
