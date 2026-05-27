use crate::agent::{AgentRecord, new_id};
use crate::domain::sessions::{ChatTurn, SessionRecord, session_events, turns_for};
use crate::provider::{ProviderRecord, ProviderView};
use crate::runtime::Runtime;
use crate::store::StoredEvent;
use anyhow::{Result, anyhow};
use serde_json::{Value, json};
use sigil_protocol::{
    CreateAgent, CreateProvider, CreateSession, EventReplayParams, IdParams, JsonRpcIncoming,
    UpdateAgentParams, UpdateProviderParams,
};
use std::sync::Arc;

use super::params::{parse_params, parse_params_or_default};

pub async fn handle_request(runtime: Arc<Runtime>, request: JsonRpcIncoming) -> Result<Value> {
    match request.method.as_str() {
        "runtime.health" => Ok(json!("ok")),
        "agent.list" => Ok(json!(runtime.store().list_agents()?)),
        "agent.get" => {
            let params: IdParams = parse_params(request.params)?;
            let record = runtime
                .store()
                .get_agent(&params.id)?
                .ok_or_else(|| anyhow!("agent not found: {}", params.id))?;
            Ok(json!(record))
        }
        "agent.create" => {
            let params: CreateAgent = parse_params(request.params)?;
            let record = AgentRecord {
                id: params.id.unwrap_or_else(|| new_id("agent")),
                name: params.name,
                system_prompt: params.system_prompt,
                provider_id: params.provider_id,
                model: params.model,
                tool_allowlist: params.tool_allowlist,
                policy: params.policy,
            };
            runtime.store().upsert_agent(&record)?;
            runtime.invalidate_policy(&record.id);
            Ok(json!(record))
        }
        "agent.update" => {
            let UpdateAgentParams { id, update } = parse_params(request.params)?;
            let mut record = runtime
                .store()
                .get_agent(&id)?
                .ok_or_else(|| anyhow!("agent not found: {}", id))?;
            if let Some(value) = update.name {
                record.name = value;
            }
            if let Some(value) = update.system_prompt {
                record.system_prompt = value;
            }
            if let Some(value) = update.provider_id {
                record.provider_id = value;
            }
            if let Some(value) = update.model {
                record.model = value;
            }
            if let Some(value) = update.tool_allowlist {
                record.tool_allowlist = value;
            }
            if let Some(value) = update.policy {
                record.policy = value;
            }
            runtime.store().upsert_agent(&record)?;
            runtime.invalidate_policy(&record.id);
            Ok(json!(record))
        }
        "agent.delete" => {
            let params: IdParams = parse_params(request.params)?;
            runtime.store().delete_agent(&params.id)?;
            runtime.invalidate_policy(&params.id);
            Ok(json!(true))
        }
        "agent.effective_policy" => {
            let params: IdParams = parse_params(request.params)?;
            Ok(json!(runtime.get_policy(&params.id)?.as_ref()))
        }
        "provider.list" => {
            let providers = runtime.store().list_providers()?;
            let views: Vec<ProviderView> = providers.iter().map(ProviderView::from).collect();
            Ok(json!(views))
        }
        "provider.get" => {
            let params: IdParams = parse_params(request.params)?;
            let record = runtime
                .store()
                .get_provider(&params.id)?
                .ok_or_else(|| anyhow!("provider not found: {}", params.id))?;
            Ok(json!(ProviderView::from(&record)))
        }
        "provider.create" => {
            let params: CreateProvider = parse_params(request.params)?;
            let record = ProviderRecord {
                id: params.id.unwrap_or_else(|| new_id("provider")),
                kind: params.kind,
                base_url: params.base_url,
                model: params.model,
                secret_ref: params.secret_ref,
                api_key: params.api_key,
            };
            runtime.store().upsert_provider(&record)?;
            runtime.providers().invalidate(&record.id);
            Ok(json!(ProviderView::from(&record)))
        }
        "provider.update" => {
            let UpdateProviderParams { id, update } = parse_params(request.params)?;
            let mut record = runtime
                .store()
                .get_provider(&id)?
                .ok_or_else(|| anyhow!("provider not found: {}", id))?;
            if let Some(value) = update.kind {
                record.kind = value;
            }
            if let Some(value) = update.base_url {
                record.base_url = Some(value);
            }
            if let Some(value) = update.model {
                record.model = Some(value);
            }
            if let Some(value) = update.secret_ref {
                record.secret_ref = Some(value);
            }
            if update.clear_api_key {
                record.api_key = None;
                runtime.store().clear_provider_api_key(&id)?;
            } else if let Some(value) = update.api_key {
                record.api_key = Some(value);
            }
            runtime.store().upsert_provider(&record)?;
            runtime.providers().invalidate(&id);
            Ok(json!(ProviderView::from(&record)))
        }
        "provider.delete" => {
            let params: IdParams = parse_params(request.params)?;
            runtime.providers().invalidate(&params.id);
            runtime.store().delete_provider(&params.id)?;
            Ok(json!(true))
        }
        "session.list" => Ok(json!(runtime.store().list_sessions()?)),
        "session.get" => {
            let params: IdParams = parse_params(request.params)?;
            let record = runtime
                .store()
                .get_session(&params.id)?
                .ok_or_else(|| anyhow!("session not found: {}", params.id))?;
            Ok(json!(record))
        }
        "session.create" => {
            let params: CreateSession = parse_params(request.params)?;
            let now = chrono::Utc::now().to_rfc3339();
            let record = SessionRecord {
                id: new_id("sess"),
                agent_id: params.agent_id,
                title: params.title,
                metadata: params.metadata,
                created_at: now.clone(),
                updated_at: now,
            };
            runtime.store().upsert_session(&record)?;
            Ok(json!(record))
        }
        "session.turns" => {
            let params: IdParams = parse_params(request.params)?;
            let turns: Vec<ChatTurn> = turns_for(runtime.store(), &params.id)?;
            Ok(json!(turns))
        }
        "session.events" => {
            let params: IdParams = parse_params(request.params)?;
            let events: Vec<StoredEvent> = session_events(runtime.store(), &params.id)?;
            Ok(json!(events))
        }
        "session.delete" => {
            let params: IdParams = parse_params(request.params)?;
            runtime.store().delete_session(&params.id)?;
            Ok(json!(true))
        }
        "event.replay" => {
            let params: EventReplayParams = parse_params_or_default(request.params)?;
            Ok(json!(runtime.store().events_after(
                params.after.unwrap_or(0),
                params.limit.unwrap_or(200)
            )?))
        }
        _ => Err(anyhow!("unknown JSON-RPC method: {}", request.method)),
    }
}
