use crate::agent::{AgentRecord, new_id};
use crate::provider::{ProviderRecord, ProviderView};
use crate::runtime::{InvokeRequest, Runtime};
use crate::session::{ChatTurn, SessionRecord, session_events, turns_for};
use crate::store::StoredEvent;
use anyhow::{Result, anyhow};
use axum::Router;
use axum::extract::State;
use axum::extract::ws::{Message as WsMessage, WebSocket, WebSocketUpgrade};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use futures_util::{SinkExt, StreamExt};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use sigil_protocol::{
    ChatStreamParams, CreateAgent, CreateProvider, CreateSession, EventReplayParams, IdParams,
    JsonRpcIncoming, JsonRpcNotification, JsonRpcResponse, UpdateAgentParams, UpdateProviderParams,
};
use std::net::SocketAddr;
use std::sync::Arc;

pub fn router(runtime: Arc<Runtime>) -> Router {
    Router::new()
        .route("/rpc", get(json_rpc_socket))
        .with_state(runtime)
}

pub async fn serve(runtime: Arc<Runtime>, addr: SocketAddr) -> Result<()> {
    runtime.recover_interrupted()?;
    runtime.start_retention_cleanup();
    runtime.start_dequeue_task();
    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, router(runtime)).await?;
    Ok(())
}

async fn json_rpc_socket(State(runtime): State<Arc<Runtime>>, ws: WebSocketUpgrade) -> Response {
    ws.on_upgrade(move |socket| handle_socket(runtime, socket))
        .into_response()
}

async fn handle_socket(runtime: Arc<Runtime>, socket: WebSocket) {
    let (mut sender, mut receiver) = socket.split();
    while let Some(incoming) = receiver.next().await {
        let Ok(WsMessage::Text(text)) = incoming else {
            continue;
        };
        let request = serde_json::from_str::<JsonRpcIncoming>(&text);
        match request {
            Ok(request) if request.method == "chat.stream" => {
                if handle_chat_stream(runtime.clone(), &mut sender, request)
                    .await
                    .is_err()
                {
                    break;
                }
            }
            Ok(request) => {
                let id = request.id.clone();
                let response = match handle_request(runtime.clone(), request).await {
                    Ok(result) => JsonRpcResponse::result(id, result),
                    Err(error) => JsonRpcResponse::error(id, -32000, error.to_string()),
                };
                if send_json(&mut sender, &response).await.is_err() {
                    break;
                }
            }
            Err(error) => {
                let response = JsonRpcResponse::error(None, -32700, error.to_string());
                if send_json(&mut sender, &response).await.is_err() {
                    break;
                }
            }
        }
    }
}

async fn handle_chat_stream(
    runtime: Arc<Runtime>,
    sender: &mut futures_util::stream::SplitSink<WebSocket, WsMessage>,
    request: JsonRpcIncoming,
) -> Result<()> {
    let id = request.id.clone();
    let params: ChatStreamParams = parse_params(request.params)?;
    let mut events = runtime.subscribe();
    let started = runtime
        .clone()
        .invoke(InvokeRequest {
            agent_id: params.agent_id,
            session_id: params.session_id,
            message: params.message,
            metadata: params.metadata,
            parent_run_id: None,
        })
        .await?;

    send_json(sender, &JsonRpcResponse::result(id, json!(started))).await?;

    loop {
        let event = events.recv().await?;
        if event.run_id != started.run_id {
            continue;
        }
        send_json(
            sender,
            &JsonRpcNotification {
                jsonrpc: "2.0",
                method: "chat.event",
                params: json!(event),
            },
        )
        .await?;
        if event.kind == "run_finished" || event.kind == "run_failed" {
            return Ok(());
        }
    }
}

async fn handle_request(runtime: Arc<Runtime>, request: JsonRpcIncoming) -> Result<Value> {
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
                default_skills: Vec::new(),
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

fn parse_params<T: DeserializeOwned>(params: Option<Value>) -> Result<T> {
    serde_json::from_value(params.unwrap_or_else(|| json!({}))).map_err(Into::into)
}

fn parse_params_or_default<T>(params: Option<Value>) -> Result<T>
where
    T: DeserializeOwned + Default,
{
    match params {
        Some(value) => serde_json::from_value(value).map_err(Into::into),
        None => Ok(T::default()),
    }
}

async fn send_json<T: Serialize>(
    sender: &mut futures_util::stream::SplitSink<WebSocket, WsMessage>,
    value: &T,
) -> Result<()> {
    sender
        .send(WsMessage::Text(serde_json::to_string(value)?.into()))
        .await?;
    Ok(())
}
