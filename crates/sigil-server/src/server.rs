use crate::adapter::{AdapterRecord, AdapterView, redact_config};
use crate::agent::AgentRecord;
use crate::log::level_at_least;
use crate::provider::{ProviderRecord, ProviderView};
use crate::runtime::{InvokeRequest, Runtime};
use crate::session::{ChatTurn, SessionRecord, session_events, turns_for};
use crate::store::{AuthTokenSummary, StoredEvent};
use crate::topic::{Topic, is_valid_event_topic, topics_for_event};
use anyhow::Result;
use axum::extract::Request;
use axum::extract::ws::{Message as WsMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::sync::broadcast;

pub fn router(runtime: Arc<Runtime>) -> Router {
    let public = Router::new()
        .route("/health", get(health))
        .with_state(runtime.clone());

    let protected = Router::new()
        .route("/ws", get(websocket))
        .route("/events", get(list_events))
        .route("/sessions", get(list_sessions).post(create_session))
        .route("/sessions/{id}", get(get_session).delete(delete_session))
        .route("/sessions/{id}/events", get(session_events_route))
        .route("/sessions/{id}/turns", get(session_turns_route))
        .route("/agents", get(list_agents).post(create_agent))
        .route(
            "/agents/{id}",
            get(get_agent)
                .patch(update_agent)
                .delete(delete_agent_route),
        )
        .route("/providers", get(list_providers).post(create_provider))
        .route(
            "/providers/{id}",
            get(get_provider)
                .patch(update_provider)
                .delete(delete_provider_route),
        )
        .route("/adapters", get(list_adapters).post(create_adapter))
        .route(
            "/adapters/{id}",
            get(get_adapter)
                .patch(update_adapter)
                .delete(delete_adapter_route),
        )
        .route("/adapters/{id}/config", get(get_adapter_config))
        .route("/adapters/{id}/enable", post(enable_adapter))
        .route("/adapters/{id}/disable", post(disable_adapter))
        .route("/tokens", get(list_tokens).post(mint_token))
        .route("/tokens/{preview}", axum::routing::delete(revoke_token))
        .route("/store/vacuum", post(store_vacuum))
        .route("/store/backup", post(store_backup))
        .route("/store/settings/{key}", get(get_setting).put(put_setting))
        .layer(middleware::from_fn_with_state(runtime.clone(), auth_layer))
        .with_state(runtime);

    public.merge(protected)
}

pub async fn serve(runtime: Arc<Runtime>, addr: SocketAddr) -> Result<()> {
    runtime.recover_interrupted()?;
    runtime.start_retention_cleanup();
    let app = router(runtime);
    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;
    Ok(())
}

async fn health() -> &'static str {
    "ok"
}

async fn auth_layer(
    State(runtime): State<Arc<Runtime>>,
    headers: HeaderMap,
    Query(query): Query<TokenQuery>,
    request: Request,
    next: Next,
) -> Response {
    if !auth_required(&runtime) {
        return next.run(request).await;
    }
    let token = bearer_token(&headers).or(query.token);
    let Some(token) = token else {
        return unauthorized("missing bearer token");
    };
    match runtime.store().token_exists(&token) {
        Ok(true) => next.run(request).await,
        Ok(false) => unauthorized("invalid token"),
        Err(error) => server_error(error),
    }
}

fn auth_required(runtime: &Runtime) -> bool {
    runtime.store().count_auth_tokens().unwrap_or(0) > 0
}

fn bearer_token(headers: &HeaderMap) -> Option<String> {
    headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(|s| s.to_string())
}

fn unauthorized(message: &str) -> Response {
    let payload = serde_json::json!({ "error": message });
    (StatusCode::UNAUTHORIZED, Json(payload)).into_response()
}

#[derive(Deserialize, Default)]
struct TokenQuery {
    token: Option<String>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[allow(dead_code)]
enum ClientCommand {
    Subscribe {
        #[serde(default)]
        id: Option<String>,
        topic: String,
        #[serde(default)]
        after: Option<i64>,
        #[serde(default)]
        level: Option<String>,
    },
    Unsubscribe {
        #[serde(default)]
        id: Option<String>,
        topic: String,
    },
    Invoke {
        agent_id: String,
        #[serde(default)]
        session_id: Option<String>,
        message: String,
        #[serde(default)]
        metadata: Value,
    },
    Cancel {
        run_id: String,
    },
    Approve {
        approval_id: String,
        #[serde(default)]
        scope: Option<String>,
        #[serde(default)]
        entry: Option<String>,
    },
    Reject {
        approval_id: String,
    },
}

struct ConnState {
    event_subs: HashMap<Topic, EventSub>,
    log_sub: Option<LogSub>,
    last_seen_event_id: i64,
}

struct EventSub {
    /// Skip broadcast events with id <= this (set after SQLite replay drain).
    min_emit_id: i64,
}

struct LogSub {
    level: String,
}

impl ConnState {
    fn new() -> Self {
        Self {
            event_subs: HashMap::new(),
            log_sub: None,
            last_seen_event_id: 0,
        }
    }

    fn matching_subs(&self, event: &StoredEvent) -> bool {
        for topic in topics_for_event(event) {
            if let Some(sub) = self.event_subs.get(&topic)
                && event.id > sub.min_emit_id
            {
                return true;
            }
        }
        false
    }
}

async fn websocket(State(runtime): State<Arc<Runtime>>, ws: WebSocketUpgrade) -> Response {
    ws.on_upgrade(move |socket| handle_socket(runtime, socket))
        .into_response()
}

async fn handle_socket(runtime: Arc<Runtime>, socket: WebSocket) {
    let (mut sender, mut receiver) = socket.split();
    let mut events = runtime.subscribe();
    let mut logs = runtime.logs().subscribe();
    let mut state = ConnState::new();
    tracing::debug!("ws connection opened");

    loop {
        tokio::select! {
            biased;
            incoming = receiver.next() => {
                let Some(Ok(message)) = incoming else { break };
                let WsMessage::Text(text) = message else { continue };
                let result = process_command(&runtime, &mut state, &mut sender, text.to_string()).await;
                if let Err(error) = result {
                    let payload = serde_json::json!({ "type": "error", "error": error.to_string() });
                    if send_text(&mut sender, &payload).await.is_err() {
                        break;
                    }
                }
            }
            event = events.recv() => {
                match event {
                    Ok(event) => {
                        state.last_seen_event_id = event.id;
                        if !state.matching_subs(&event) {
                            continue;
                        }
                        let topic = pick_topic_label(&event, &state);
                        let payload = serde_json::json!({
                            "type": "event",
                            "topic": topic,
                            "data": ws_event(&event),
                        });
                        if send_text(&mut sender, &payload).await.is_err() { break; }
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        let last_id = state.last_seen_event_id;
                        let payload = serde_json::json!({
                            "type": "lagged",
                            "topic": "events",
                            "missed": n,
                            "last_known_id": last_id,
                        });
                        if send_text(&mut sender, &payload).await.is_err() { break; }
                        tracing::warn!(missed = n, last_known_id = last_id, "ws subscriber lagged");
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
            log = logs.recv() => {
                match log {
                    Ok(log) => {
                        let Some(sub) = state.log_sub.as_ref() else { continue };
                        if !level_at_least(&log.level, &sub.level) { continue; }
                        let payload = serde_json::json!({
                            "type": "log",
                            "topic": "logs",
                            "data": log,
                        });
                        if send_text(&mut sender, &payload).await.is_err() { break; }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    }
}

async fn send_text<S>(sender: &mut S, value: &Value) -> std::result::Result<(), ()>
where
    S: futures_util::Sink<WsMessage, Error = axum::Error> + Unpin,
{
    let text = serde_json::to_string(value).map_err(|_| ())?;
    sender
        .send(WsMessage::Text(text.into()))
        .await
        .map_err(|_| ())
}

fn pick_topic_label(event: &StoredEvent, state: &ConnState) -> String {
    for topic in topics_for_event(event) {
        if state.event_subs.contains_key(&topic) {
            return topic.0;
        }
    }
    "events".to_string()
}

#[allow(clippy::collapsible_if)]
async fn process_command<S>(
    runtime: &Arc<Runtime>,
    state: &mut ConnState,
    sender: &mut S,
    text: String,
) -> Result<()>
where
    S: futures_util::Sink<WsMessage, Error = axum::Error> + Unpin,
{
    let command: ClientCommand = serde_json::from_str(&text)?;
    match command {
        ClientCommand::Subscribe {
            id,
            topic,
            after,
            level,
        } => {
            tracing::debug!(%topic, ?after, ?level, "ws subscribe");
            if topic == "logs" {
                state.log_sub = Some(LogSub {
                    level: level.unwrap_or_else(|| "INFO".to_string()),
                });
                ack(sender, "subscribed", id, &topic, None).await?;
                return Ok(());
            }
            if !is_valid_event_topic(&topic) {
                return Err(anyhow::anyhow!("unknown topic: {topic}"));
            }
            let after = after.unwrap_or(0);
            let mut max_drained = after;
            if after >= 0 {
                let replay = runtime.store().events_after(after, 10_000)?;
                for event in replay {
                    if !topics_for_event(&event).iter().any(|t| t.as_str() == topic) {
                        continue;
                    }
                    if event.id > max_drained {
                        max_drained = event.id;
                    }
                    let payload = serde_json::json!({
                        "type": "event",
                        "topic": topic,
                        "data": ws_event(&event),
                    });
                    if send_text(sender, &payload).await.is_err() {
                        return Ok(());
                    }
                }
            }
            state.event_subs.insert(
                Topic(topic.clone()),
                EventSub {
                    min_emit_id: max_drained,
                },
            );
            ack(sender, "subscribed", id, &topic, Some(max_drained)).await?;
        }
        ClientCommand::Unsubscribe { id, topic } => {
            if topic == "logs" {
                state.log_sub = None;
            } else {
                state.event_subs.remove(&Topic(topic.clone()));
            }
            ack(sender, "unsubscribed", id, &topic, None).await?;
        }
        ClientCommand::Invoke {
            agent_id,
            session_id,
            message,
            metadata,
        } => {
            tracing::info!(%agent_id, ?session_id, "ws invoke received");
            runtime
                .clone()
                .invoke(InvokeRequest {
                    agent_id,
                    session_id,
                    message,
                    metadata,
                    parent_run_id: None,
                })
                .await?;
        }
        ClientCommand::Cancel { run_id } => {
            if !runtime.cancel_run(&run_id) {
                let payload = serde_json::json!({
                    "type": "error",
                    "error": "unknown run_id",
                });
                let _ = send_text(sender, &payload).await;
            }
        }
        ClientCommand::Approve {
            approval_id,
            scope,
            entry,
        } => {
            if let Some(record) = runtime.approvals().resolve(&approval_id) {
                let session_id = record.session_id;
                let tool_name = record.tool;
                let _ = record.tx.send(true);

                if let Some(sc) = scope {
                    if sc == "session" {
                        let mut policy_payload =
                            serde_json::json!({ "tools": [tool_name.clone()] });
                        if let Ok(Some(existing_sp)) =
                            runtime.store().get_session_policy(&session_id)
                        {
                            if existing_sp.mode == "session_approved" {
                                let mut tools = existing_sp
                                    .payload
                                    .get("tools")
                                    .and_then(Value::as_array)
                                    .cloned()
                                    .unwrap_or_default();
                                if !tools.iter().any(|t| t.as_str() == Some(&tool_name)) {
                                    tools.push(serde_json::Value::String(tool_name));
                                }
                                policy_payload = serde_json::json!({ "tools": tools });
                            }
                        }

                        let _ =
                            runtime
                                .store()
                                .upsert_session_policy(&crate::store::SessionPolicy {
                                    session_id,
                                    mode: "session_approved".to_string(),
                                    payload: policy_payload,
                                    updated_at: "".to_string(),
                                });
                    } else if sc == "whitelist" {
                        if let Some(ent) = entry {
                            let mut commands_payload =
                                serde_json::json!({ "commands": [ent.clone()] });
                            if let Ok(Some(existing_sp)) =
                                runtime.store().get_session_policy(&session_id)
                            {
                                if existing_sp.mode == "whitelist_bash" {
                                    let mut commands = existing_sp
                                        .payload
                                        .get("commands")
                                        .and_then(Value::as_array)
                                        .cloned()
                                        .unwrap_or_default();
                                    if !commands.iter().any(|c| c.as_str() == Some(&ent)) {
                                        commands.push(serde_json::Value::String(ent));
                                    }
                                    commands_payload = serde_json::json!({ "commands": commands });
                                }
                            }

                            let _ = runtime.store().upsert_session_policy(
                                &crate::store::SessionPolicy {
                                    session_id,
                                    mode: "whitelist_bash".to_string(),
                                    payload: commands_payload,
                                    updated_at: "".to_string(),
                                },
                            );
                        }
                    }
                }
            } else {
                let payload = serde_json::json!({
                    "type": "error",
                    "error": "unknown approval_id",
                });
                let _ = send_text(sender, &payload).await;
            }
        }
        ClientCommand::Reject { approval_id } => {
            if let Some(record) = runtime.approvals().resolve(&approval_id) {
                let _ = record.tx.send(false);
            } else {
                let payload = serde_json::json!({
                    "type": "error",
                    "error": "unknown approval_id",
                });
                let _ = send_text(sender, &payload).await;
            }
        }
    }
    Ok(())
}

async fn ack<S>(
    sender: &mut S,
    kind: &str,
    id: Option<String>,
    topic: &str,
    delivered_after: Option<i64>,
) -> Result<()>
where
    S: futures_util::Sink<WsMessage, Error = axum::Error> + Unpin,
{
    let mut payload = serde_json::json!({
        "type": kind,
        "topic": topic,
    });
    if let Some(id) = id {
        payload["id"] = Value::String(id);
    }
    if let Some(after) = delivered_after {
        payload["delivered_after"] = Value::from(after);
    }
    let _ = send_text(sender, &payload).await;
    Ok(())
}

fn ws_event(event: &StoredEvent) -> Value {
    serde_json::json!({
        "id": event.id,
        "type": event.kind,
        "run_id": event.run_id,
        "session_id": event.session_id,
        "agent_id": event.agent_id,
        "parent_run_id": event.parent_run_id,
        "payload": event.payload,
        "created_at": event.created_at,
    })
}

#[derive(Deserialize)]
struct EventsQuery {
    after: Option<i64>,
    limit: Option<usize>,
}

async fn list_events(
    State(runtime): State<Arc<Runtime>>,
    Query(query): Query<EventsQuery>,
) -> Response {
    match runtime
        .store()
        .events_after(query.after.unwrap_or(0), query.limit.unwrap_or(200))
    {
        Ok(events) => Json(events).into_response(),
        Err(error) => server_error(error),
    }
}

#[derive(Deserialize)]
struct CreateSession {
    agent_id: String,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    metadata: Value,
}

async fn list_sessions(State(runtime): State<Arc<Runtime>>) -> Response {
    match runtime.store().list_sessions() {
        Ok(sessions) => Json(sessions).into_response(),
        Err(error) => server_error(error),
    }
}

async fn create_session(
    State(runtime): State<Arc<Runtime>>,
    Json(body): Json<CreateSession>,
) -> Response {
    let now = chrono::Utc::now().to_rfc3339();
    let record = SessionRecord {
        id: crate::agent::new_id("sess"),
        agent_id: body.agent_id,
        title: body.title,
        metadata: body.metadata,
        created_at: now.clone(),
        updated_at: now,
    };
    if let Err(error) = runtime.store().upsert_session(&record) {
        return server_error(error);
    }
    Json(record).into_response()
}

async fn get_session(State(runtime): State<Arc<Runtime>>, Path(id): Path<String>) -> Response {
    match runtime.store().get_session(&id) {
        Ok(Some(record)) => Json(record).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(error) => server_error(error),
    }
}

async fn delete_session(State(runtime): State<Arc<Runtime>>, Path(id): Path<String>) -> Response {
    match runtime.store().delete_session(&id) {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => StatusCode::NOT_FOUND.into_response(),
        Err(error) => server_error(error),
    }
}

async fn session_events_route(
    State(runtime): State<Arc<Runtime>>,
    Path(id): Path<String>,
) -> Response {
    match session_events(runtime.store(), &id) {
        Ok(events) => Json(events).into_response(),
        Err(error) => server_error(error),
    }
}

async fn session_turns_route(
    State(runtime): State<Arc<Runtime>>,
    Path(id): Path<String>,
) -> Response {
    match turns_for(runtime.store(), &id) {
        Ok(turns) => Json::<Vec<ChatTurn>>(turns).into_response(),
        Err(error) => server_error(error),
    }
}

#[derive(Deserialize)]
struct CreateAgent {
    #[serde(default)]
    id: Option<String>,
    name: String,
    system_prompt: String,
    provider_id: String,
    model: String,
    #[serde(default)]
    tool_allowlist: Vec<String>,
    #[serde(default)]
    policy: Value,
}

#[derive(Deserialize)]
struct UpdateAgent {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    system_prompt: Option<String>,
    #[serde(default)]
    provider_id: Option<String>,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    tool_allowlist: Option<Vec<String>>,
    #[serde(default)]
    policy: Option<Value>,
}

async fn list_agents(State(runtime): State<Arc<Runtime>>) -> Response {
    match runtime.store().list_agents() {
        Ok(agents) => Json(agents).into_response(),
        Err(error) => server_error(error),
    }
}

async fn create_agent(
    State(runtime): State<Arc<Runtime>>,
    Json(body): Json<CreateAgent>,
) -> Response {
    let record = AgentRecord {
        id: body.id.unwrap_or_else(|| crate::agent::new_id("agent")),
        name: body.name,
        system_prompt: body.system_prompt,
        provider_id: body.provider_id,
        model: body.model,
        tool_allowlist: body.tool_allowlist,
        policy: body.policy,
    };
    if let Err(error) = runtime.store().upsert_agent(&record) {
        return server_error(error);
    }
    runtime.invalidate_policy(&record.id);
    Json(record).into_response()
}

async fn get_agent(State(runtime): State<Arc<Runtime>>, Path(id): Path<String>) -> Response {
    match runtime.store().get_agent(&id) {
        Ok(Some(record)) => Json(record).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(error) => server_error(error),
    }
}

async fn update_agent(
    State(runtime): State<Arc<Runtime>>,
    Path(id): Path<String>,
    Json(body): Json<UpdateAgent>,
) -> Response {
    let mut record = match runtime.store().get_agent(&id) {
        Ok(Some(r)) => r,
        Ok(None) => return StatusCode::NOT_FOUND.into_response(),
        Err(error) => return server_error(error),
    };
    if let Some(value) = body.name {
        record.name = value;
    }
    if let Some(value) = body.system_prompt {
        record.system_prompt = value;
    }
    if let Some(value) = body.provider_id {
        record.provider_id = value;
    }
    if let Some(value) = body.model {
        record.model = value;
    }
    if let Some(value) = body.tool_allowlist {
        record.tool_allowlist = value;
    }
    if let Some(value) = body.policy {
        record.policy = value;
    }
    if let Err(error) = runtime.store().upsert_agent(&record) {
        return server_error(error);
    }
    runtime.invalidate_policy(&id);
    Json(record).into_response()
}

async fn delete_agent_route(
    State(runtime): State<Arc<Runtime>>,
    Path(id): Path<String>,
) -> Response {
    match runtime.store().delete_agent(&id) {
        Ok(true) => {
            runtime.invalidate_policy(&id);
            StatusCode::NO_CONTENT.into_response()
        }
        Ok(false) => StatusCode::NOT_FOUND.into_response(),
        Err(error) => server_error(error),
    }
}

#[derive(Deserialize)]
struct CreateProvider {
    #[serde(default)]
    id: Option<String>,
    kind: String,
    #[serde(default)]
    base_url: Option<String>,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    secret_ref: Option<String>,
    #[serde(default)]
    api_key: Option<String>,
}

#[derive(Deserialize)]
struct UpdateProvider {
    #[serde(default)]
    kind: Option<String>,
    #[serde(default)]
    base_url: Option<String>,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    secret_ref: Option<String>,
    #[serde(default)]
    api_key: Option<String>,
    #[serde(default)]
    clear_api_key: bool,
}

async fn list_providers(State(runtime): State<Arc<Runtime>>) -> Response {
    match runtime.store().list_providers() {
        Ok(providers) => {
            let views: Vec<ProviderView> = providers.iter().map(ProviderView::from).collect();
            Json(views).into_response()
        }
        Err(error) => server_error(error),
    }
}

async fn create_provider(
    State(runtime): State<Arc<Runtime>>,
    Json(body): Json<CreateProvider>,
) -> Response {
    let record = ProviderRecord {
        id: body.id.unwrap_or_else(|| crate::agent::new_id("provider")),
        kind: body.kind,
        base_url: body.base_url,
        model: body.model,
        secret_ref: body.secret_ref,
        api_key: body.api_key,
    };
    if let Err(error) = runtime.store().upsert_provider(&record) {
        return server_error(error);
    }
    runtime.providers().invalidate(&record.id);
    Json(ProviderView::from(&record)).into_response()
}

async fn get_provider(State(runtime): State<Arc<Runtime>>, Path(id): Path<String>) -> Response {
    match runtime.store().get_provider(&id) {
        Ok(Some(record)) => Json(ProviderView::from(&record)).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(error) => server_error(error),
    }
}

async fn update_provider(
    State(runtime): State<Arc<Runtime>>,
    Path(id): Path<String>,
    Json(body): Json<UpdateProvider>,
) -> Response {
    let mut record = match runtime.store().get_provider(&id) {
        Ok(Some(r)) => r,
        Ok(None) => return StatusCode::NOT_FOUND.into_response(),
        Err(error) => return server_error(error),
    };
    if let Some(value) = body.kind {
        record.kind = value;
    }
    if let Some(value) = body.base_url {
        record.base_url = Some(value);
    }
    if let Some(value) = body.model {
        record.model = Some(value);
    }
    if let Some(value) = body.secret_ref {
        record.secret_ref = Some(value);
    }
    if body.clear_api_key {
        record.api_key = None;
        if let Err(error) = runtime.store().clear_provider_api_key(&id) {
            return server_error(error);
        }
    } else if let Some(value) = body.api_key {
        record.api_key = Some(value);
    }
    if let Err(error) = runtime.store().upsert_provider(&record) {
        return server_error(error);
    }
    runtime.providers().invalidate(&id);
    Json(ProviderView::from(&record)).into_response()
}

async fn delete_provider_route(
    State(runtime): State<Arc<Runtime>>,
    Path(id): Path<String>,
) -> Response {
    runtime.providers().invalidate(&id);
    match runtime.store().delete_provider(&id) {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => StatusCode::NOT_FOUND.into_response(),
        Err(error) => server_error(error),
    }
}

#[derive(Deserialize)]
struct MintTokenBody {
    #[serde(default)]
    label: Option<String>,
}

async fn list_tokens(State(runtime): State<Arc<Runtime>>) -> Response {
    match runtime.store().list_auth_tokens() {
        Ok(tokens) => Json::<Vec<AuthTokenSummary>>(tokens).into_response(),
        Err(error) => server_error(error),
    }
}

async fn mint_token(
    State(runtime): State<Arc<Runtime>>,
    Json(body): Json<MintTokenBody>,
) -> Response {
    match runtime.store().mint_auth_token(body.label) {
        Ok(token) => Json(token).into_response(),
        Err(error) => server_error(error),
    }
}

async fn revoke_token(
    State(runtime): State<Arc<Runtime>>,
    Path(preview): Path<String>,
) -> Response {
    match runtime.store().revoke_auth_token_by_preview(&preview) {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => StatusCode::NOT_FOUND.into_response(),
        Err(error) => server_error(error),
    }
}

async fn store_vacuum(State(runtime): State<Arc<Runtime>>) -> Response {
    match runtime.store().vacuum() {
        Ok(()) => Json(json!({ "ok": true })).into_response(),
        Err(error) => server_error(error),
    }
}

#[derive(Deserialize)]
struct BackupBody {
    path: String,
}

async fn store_backup(
    State(runtime): State<Arc<Runtime>>,
    Json(body): Json<BackupBody>,
) -> Response {
    match runtime.store().backup(&body.path) {
        Ok(()) => Json(json!({ "ok": true })).into_response(),
        Err(error) => server_error(error),
    }
}

#[derive(Serialize)]
struct SettingResponse {
    key: String,
    value: Option<String>,
}

async fn get_setting(State(runtime): State<Arc<Runtime>>, Path(key): Path<String>) -> Response {
    match runtime.store().get_setting(&key) {
        Ok(value) => Json(SettingResponse { key, value }).into_response(),
        Err(error) => server_error(error),
    }
}

#[derive(Deserialize)]
struct PutSettingBody {
    value: String,
}

async fn put_setting(
    State(runtime): State<Arc<Runtime>>,
    Path(key): Path<String>,
    Json(body): Json<PutSettingBody>,
) -> Response {
    match runtime.store().set_setting(&key, &body.value) {
        Ok(()) => Json(json!({ "ok": true })).into_response(),
        Err(error) => server_error(error),
    }
}

fn server_error<E: std::fmt::Display>(error: E) -> Response {
    let payload = serde_json::json!({ "error": error.to_string() });
    (StatusCode::INTERNAL_SERVER_ERROR, Json(payload)).into_response()
}

#[derive(Deserialize)]
struct CreateAdapter {
    #[serde(default)]
    id: Option<String>,
    kind: String,
    #[serde(default)]
    enabled: bool,
    #[serde(default)]
    config: Value,
}

#[derive(Deserialize)]
struct UpdateAdapter {
    #[serde(default)]
    kind: Option<String>,
    #[serde(default)]
    enabled: Option<bool>,
    #[serde(default)]
    config: Option<Value>,
}

async fn list_adapters(State(runtime): State<Arc<Runtime>>) -> Response {
    match runtime.store().list_adapters() {
        Ok(records) => {
            let views: Vec<AdapterView> = records.iter().map(AdapterView::from).collect();
            Json(views).into_response()
        }
        Err(error) => server_error(error),
    }
}

async fn create_adapter(
    State(runtime): State<Arc<Runtime>>,
    Json(body): Json<CreateAdapter>,
) -> Response {
    let now = chrono::Utc::now().to_rfc3339();
    let record = AdapterRecord {
        id: body.id.unwrap_or_else(|| crate::agent::new_id("adapter")),
        kind: body.kind,
        enabled: body.enabled,
        config: body.config,
        created_at: now.clone(),
        updated_at: now,
    };
    if let Err(error) = runtime.store().upsert_adapter(&record) {
        return server_error(error);
    }
    if record.enabled {
        let _ = runtime.emit_event(crate::event::AgentEvent::new(
            "",
            "",
            &record.id,
            crate::event::Event::AdapterEnabled {
                id: record.id.clone(),
                kind: record.kind.clone(),
            },
        ));
    }
    Json(AdapterView::from(&record)).into_response()
}

async fn get_adapter(State(runtime): State<Arc<Runtime>>, Path(id): Path<String>) -> Response {
    match runtime.store().get_adapter(&id) {
        Ok(Some(record)) => Json(AdapterView::from(&record)).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(error) => server_error(error),
    }
}

async fn get_adapter_config(
    State(runtime): State<Arc<Runtime>>,
    Path(id): Path<String>,
    Query(query): Query<RevealQuery>,
) -> Response {
    match runtime.store().get_adapter(&id) {
        Ok(Some(record)) => {
            let config = if query.reveal {
                record.config
            } else {
                redact_config(&record.config)
            };
            Json(config).into_response()
        }
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(error) => server_error(error),
    }
}

#[derive(Deserialize, Default)]
struct RevealQuery {
    #[serde(default)]
    reveal: bool,
}

async fn update_adapter(
    State(runtime): State<Arc<Runtime>>,
    Path(id): Path<String>,
    Json(body): Json<UpdateAdapter>,
) -> Response {
    let mut record = match runtime.store().get_adapter(&id) {
        Ok(Some(r)) => r,
        Ok(None) => return StatusCode::NOT_FOUND.into_response(),
        Err(error) => return server_error(error),
    };
    if let Some(value) = body.kind {
        record.kind = value;
    }
    if let Some(value) = body.enabled {
        record.enabled = value;
    }
    if let Some(value) = body.config {
        record.config = value;
    }
    if let Err(error) = runtime.store().upsert_adapter(&record) {
        return server_error(error);
    }
    let _ = runtime.emit_event(crate::event::AgentEvent::new(
        "",
        "",
        &record.id,
        crate::event::Event::AdapterUpdated {
            id: record.id.clone(),
        },
    ));
    Json(AdapterView::from(&record)).into_response()
}

async fn delete_adapter_route(
    State(runtime): State<Arc<Runtime>>,
    Path(id): Path<String>,
) -> Response {
    match runtime.store().delete_adapter(&id) {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => StatusCode::NOT_FOUND.into_response(),
        Err(error) => server_error(error),
    }
}

async fn enable_adapter(State(runtime): State<Arc<Runtime>>, Path(id): Path<String>) -> Response {
    set_adapter_enabled(&runtime, &id, true).await
}

async fn disable_adapter(State(runtime): State<Arc<Runtime>>, Path(id): Path<String>) -> Response {
    set_adapter_enabled(&runtime, &id, false).await
}

async fn set_adapter_enabled(runtime: &Runtime, id: &str, enabled: bool) -> Response {
    match runtime.store().set_adapter_enabled(id, enabled) {
        Ok(true) => {
            let kind = match runtime.store().get_adapter(id) {
                Ok(Some(a)) => a.kind.clone(),
                _ => "unknown".to_string(),
            };
            let event = if enabled {
                crate::event::Event::AdapterEnabled {
                    id: id.to_string(),
                    kind,
                }
            } else {
                crate::event::Event::AdapterDisabled { id: id.to_string() }
            };
            let _ = runtime.emit_event(crate::event::AgentEvent::new("", "", id, event));
            match runtime.store().get_adapter(id) {
                Ok(Some(record)) => Json(AdapterView::from(&record)).into_response(),
                Ok(None) => StatusCode::NOT_FOUND.into_response(),
                Err(error) => server_error(error),
            }
        }
        Ok(false) => StatusCode::NOT_FOUND.into_response(),
        Err(error) => server_error(error),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DefaultBootstrap {
    pub provider_id: String,
    pub provider_kind: String,
    pub base_url: Option<String>,
    pub secret_ref: Option<String>,
    pub agent_id: String,
    pub agent_name: String,
    pub model: String,
    pub system_prompt: String,
    pub tools: Vec<String>,
}

impl Default for DefaultBootstrap {
    fn default() -> Self {
        Self {
            provider_id: "openai".to_string(),
            provider_kind: "openai".to_string(),
            base_url: Some("https://api.openai.com/v1".to_string()),
            secret_ref: Some("OPENAI_API_KEY".to_string()),
            agent_id: "default".to_string(),
            agent_name: "Sigil".to_string(),
            model: "gpt-4o-mini".to_string(),
            system_prompt: "You are Sigil, a helpful local-first assistant.".to_string(),
            tools: vec![
                "read_file".to_string(),
                "write_file".to_string(),
                "edit_file".to_string(),
                "shell".to_string(),
            ],
        }
    }
}

pub fn bootstrap_defaults(runtime: &Runtime, defaults: &DefaultBootstrap) -> Result<()> {
    if runtime.store().list_providers()?.is_empty() {
        runtime.store().upsert_provider(&ProviderRecord {
            id: defaults.provider_id.clone(),
            kind: defaults.provider_kind.clone(),
            base_url: defaults.base_url.clone(),
            model: Some(defaults.model.clone()),
            secret_ref: defaults.secret_ref.clone(),
            api_key: None,
        })?;
    }
    if runtime.store().list_agents()?.is_empty() {
        runtime.store().upsert_agent(&AgentRecord {
            id: defaults.agent_id.clone(),
            name: defaults.agent_name.clone(),
            system_prompt: defaults.system_prompt.clone(),
            provider_id: defaults.provider_id.clone(),
            model: defaults.model.clone(),
            tool_allowlist: defaults.tools.clone(),
            policy: serde_json::json!({}),
        })?;
    }
    Ok(())
}
