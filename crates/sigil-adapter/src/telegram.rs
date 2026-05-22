use anyhow::{Result, anyhow};
use async_trait::async_trait;
use axum::{Json, Router, extract::State, http::StatusCode, response::IntoResponse, routing::post};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sigil_client::{Client, CreateSession};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;
use tokio::sync::Mutex;

use crate::Adapter;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TelegramConfig {
    pub bot_token: String,
    pub public_url: String,
    #[serde(default = "default_path")]
    pub path: String,
    #[serde(default = "default_bind")]
    pub bind: String,
    #[serde(default)]
    pub webhook_secret: Option<String>,
    #[serde(default = "default_agent")]
    pub agent: String,
    #[serde(default)]
    pub user_id: Option<i64>,
    #[serde(default)]
    pub db_path: Option<PathBuf>,
}

fn default_path() -> String {
    "/telegram/webhook".to_string()
}

fn default_bind() -> String {
    "0.0.0.0:8081".to_string()
}

fn default_agent() -> String {
    "default".to_string()
}

pub struct TelegramAdapter {
    id: String,
    config: TelegramConfig,
}

impl TelegramAdapter {
    pub fn from_config(id: String, config: Value) -> Result<Self> {
        let config: TelegramConfig = serde_json::from_value(config)?;
        Ok(Self { id, config })
    }

    fn db_path(&self) -> PathBuf {
        self.config.db_path.clone().unwrap_or_else(|| {
            std::env::var_os("HOME")
                .map(PathBuf::from)
                .map(|h| h.join(".sigil").join(format!("adapter-{}.db", self.id)))
                .unwrap_or_else(|| PathBuf::from(format!(".sigil/adapter-{}.db", self.id)))
        })
    }
}

#[async_trait]
impl Adapter for TelegramAdapter {
    fn id(&self) -> &str {
        &self.id
    }

    fn kind(&self) -> &str {
        "telegram"
    }

    async fn run(self: Arc<Self>, client: Client) -> Result<()> {
        let bindings = Arc::new(Bindings::open(&self.db_path())?);
        let bot = TelegramBot::new(self.config.bot_token.clone());
        let webhook_url = format!(
            "{}{}",
            self.config.public_url.trim_end_matches('/'),
            self.config.path
        );
        bot.set_webhook(&webhook_url, self.config.webhook_secret.as_deref())
            .await?;
        tracing::info!(id = %self.id, %webhook_url, "telegram webhook registered");

        let mut event_stream = client.open_stream().await?;
        event_stream.subscribe("events", None).await?;
        let pending: Arc<StdMutex<HashMap<String, i64>>> = Arc::new(StdMutex::new(HashMap::new()));

        let pending_reader = pending.clone();
        let bot_reader = bot.clone();
        let id_reader = self.id.clone();
        let reader = tokio::spawn(async move {
            use sigil_client::StreamMessage;
            while let Some(message) = event_stream.next().await {
                let message = match message {
                    Ok(message) => message,
                    Err(error) => {
                        tracing::warn!(adapter = %id_reader, ?error, "telegram ws error");
                        break;
                    }
                };
                let event = match message {
                    StreamMessage::Event { data, .. } => data,
                    StreamMessage::Error { error } => {
                        tracing::warn!(adapter = %id_reader, %error, "server error");
                        continue;
                    }
                    _ => continue,
                };
                let chat_id = match pending_reader
                    .lock()
                    .expect("pending lock poisoned")
                    .get(&event.session_id)
                    .copied()
                {
                    Some(chat_id) => chat_id,
                    None => continue,
                };
                match event.kind.as_str() {
                    "run_finished" => {
                        let content = event.payload["content"].as_str().unwrap_or("");
                        if !content.is_empty() {
                            if let Err(error) = bot_reader.send_message(chat_id, content).await {
                                tracing::warn!(?error, chat_id, "send_message failed");
                            }
                        }
                        pending_reader
                            .lock()
                            .expect("pending lock poisoned")
                            .remove(&event.session_id);
                    }
                    "run_failed" => {
                        let err = event.payload["error"].as_str().unwrap_or("run failed");
                        let _ = bot_reader
                            .send_message(chat_id, &format!("error: {err}"))
                            .await;
                        pending_reader
                            .lock()
                            .expect("pending lock poisoned")
                            .remove(&event.session_id);
                    }
                    _ => {}
                }
            }
        });

        let invoke_stream = client.open_stream().await?;
        let state = Arc::new(WebhookState {
            client: client.clone(),
            agent: self.config.agent.clone(),
            secret: self.config.webhook_secret.clone(),
            user_id: self.config.user_id,
            bot: bot.clone(),
            bindings,
            pending,
            invoke: Arc::new(Mutex::new(invoke_stream)),
        });

        let app = Router::new()
            .route(&self.config.path, post(webhook))
            .with_state(state);
        let addr: std::net::SocketAddr = self.config.bind.parse()?;
        tracing::info!(adapter = %self.id, %addr, "telegram listening");
        let listener = tokio::net::TcpListener::bind(addr).await?;
        let result = axum::serve(listener, app).await.map_err(Into::into);
        reader.abort();
        let _ = bot.delete_webhook().await;
        result
    }
}

struct WebhookState {
    client: Client,
    agent: String,
    secret: Option<String>,
    user_id: Option<i64>,
    bot: TelegramBot,
    bindings: Arc<Bindings>,
    pending: Arc<StdMutex<HashMap<String, i64>>>,
    invoke: Arc<Mutex<sigil_client::EventStream>>,
}

struct Bindings {
    db: StdMutex<Connection>,
}

impl Bindings {
    fn open(path: &std::path::Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let db = Connection::open(path)?;
        db.execute_batch(
            "create table if not exists bindings (
                chat_id integer primary key,
                session_id text not null,
                created_at text not null
            )",
        )?;
        Ok(Self {
            db: StdMutex::new(db),
        })
    }

    fn get(&self, chat_id: i64) -> Result<Option<String>> {
        let db = self.db.lock().expect("bindings lock poisoned");
        Ok(db
            .query_row(
                "select session_id from bindings where chat_id = ?1",
                params![chat_id],
                |row| row.get::<_, String>(0),
            )
            .optional()?)
    }

    fn set(&self, chat_id: i64, session_id: &str) -> Result<()> {
        let db = self.db.lock().expect("bindings lock poisoned");
        let now = chrono::Utc::now().to_rfc3339();
        db.execute(
            "insert into bindings (chat_id, session_id, created_at) values (?1, ?2, ?3) on conflict(chat_id) do update set session_id = excluded.session_id",
            params![chat_id, session_id, now],
        )?;
        Ok(())
    }

    fn clear(&self, chat_id: i64) -> Result<()> {
        let db = self.db.lock().expect("bindings lock poisoned");
        db.execute("delete from bindings where chat_id = ?1", params![chat_id])?;
        Ok(())
    }
}

#[derive(Clone)]
struct TelegramBot {
    token: String,
    http: reqwest::Client,
    base_url: String,
}

impl TelegramBot {
    fn new(token: String) -> Self {
        let base_url = std::env::var("TELEGRAM_API_URL")
            .unwrap_or_else(|_| "https://api.telegram.org".to_string())
            .trim_end_matches('/')
            .to_string();
        Self {
            token,
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(20))
                .build()
                .expect("reqwest client"),
            base_url,
        }
    }

    async fn set_webhook(&self, url: &str, secret: Option<&str>) -> Result<()> {
        let mut body = json!({ "url": url });
        if let Some(secret) = secret {
            body["secret_token"] = json!(secret);
        }
        let resp = self
            .http
            .post(format!("{}/bot{}/setWebhook", self.base_url, self.token))
            .json(&body)
            .send()
            .await?
            .error_for_status()?;
        let value: Value = resp.json().await?;
        if value["ok"].as_bool() != Some(true) {
            return Err(anyhow!("setWebhook failed: {value}"));
        }
        Ok(())
    }

    async fn delete_webhook(&self) -> Result<()> {
        let _ = self
            .http
            .post(format!("{}/bot{}/deleteWebhook", self.base_url, self.token))
            .send()
            .await;
        Ok(())
    }

    async fn send_message(&self, chat_id: i64, text: &str) -> Result<()> {
        let body = json!({ "chat_id": chat_id, "text": text });
        self.http
            .post(format!("{}/bot{}/sendMessage", self.base_url, self.token))
            .json(&body)
            .send()
            .await?
            .error_for_status()?;
        Ok(())
    }
}

#[derive(Deserialize)]
struct Update {
    #[serde(default)]
    message: Option<UpdateMessage>,
    #[serde(default)]
    edited_message: Option<UpdateMessage>,
}

#[derive(Deserialize)]
struct UpdateMessage {
    chat: Chat,
    from: Option<User>,
    #[serde(default)]
    text: Option<String>,
}

#[derive(Deserialize)]
struct Chat {
    id: i64,
}

#[derive(Deserialize)]
struct User {
    id: i64,
}

async fn webhook(
    State(state): State<Arc<WebhookState>>,
    headers: axum::http::HeaderMap,
    Json(update): Json<Update>,
) -> impl IntoResponse {
    if let Some(expected) = &state.secret {
        let received = headers
            .get("X-Telegram-Bot-Api-Secret-Token")
            .and_then(|v| v.to_str().ok());
        if received != Some(expected.as_str()) {
            return StatusCode::UNAUTHORIZED;
        }
    }

    let message = match update.message.or(update.edited_message) {
        Some(m) => m,
        None => return StatusCode::OK,
    };
    let chat_id = message.chat.id;
    let text = match message.text {
        Some(t) if !t.is_empty() => t,
        _ => return StatusCode::OK,
    };

    if let Some(allowed) = state.user_id {
        if message.from.as_ref().map(|u| u.id) != Some(allowed) {
            return StatusCode::OK;
        }
    }

    if let Err(error) = handle_message(&state, chat_id, &text).await {
        tracing::warn!(?error, chat_id, "telegram handler error");
        let _ = state
            .bot
            .send_message(chat_id, &format!("error: {error}"))
            .await;
    }
    StatusCode::OK
}

async fn handle_message(state: &WebhookState, chat_id: i64, text: &str) -> Result<()> {
    if text.trim() == "/new" {
        state.bindings.clear(chat_id)?;
        state.bot.send_message(chat_id, "session reset").await?;
        return Ok(());
    }

    let session_id = match state.bindings.get(chat_id)? {
        Some(id) => id,
        None => {
            let session = state
                .client
                .create_session(&CreateSession {
                    agent_id: state.agent.clone(),
                    title: Some(format!("telegram:{chat_id}")),
                    metadata: json!({ "platform": "telegram", "chat_id": chat_id }),
                })
                .await?;
            state.bindings.set(chat_id, &session.id)?;
            session.id
        }
    };

    state
        .pending
        .lock()
        .expect("pending lock poisoned")
        .insert(session_id.clone(), chat_id);

    let mut stream = state.invoke.lock().await;
    stream
        .invoke(
            state.agent.clone(),
            Some(session_id),
            text,
            json!({ "platform": "telegram", "chat_id": chat_id }),
        )
        .await?;
    Ok(())
}
