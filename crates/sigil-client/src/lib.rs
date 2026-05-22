use anyhow::{Result, anyhow};
use futures_util::{SinkExt, StreamExt, stream::SplitSink, stream::SplitStream};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sigil_server::{
    AdapterView, AgentRecord, AuthToken, AuthTokenSummary, ChatTurn, ProviderView, SessionRecord,
    StoredEvent,
};
use tokio::net::TcpStream;
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message as WsMessage,
};

#[derive(Clone)]
pub struct Client {
    base_url: String,
    token: Option<String>,
    http: reqwest::Client,
}

impl Client {
    pub fn new(base_url: impl Into<String>, token: Option<String>) -> Self {
        let base = base_url.into().trim_end_matches('/').to_string();
        Self {
            base_url: base,
            token,
            http: reqwest::Client::new(),
        }
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    pub fn token(&self) -> Option<&str> {
        self.token.as_deref()
    }

    pub async fn health(&self) -> Result<String> {
        Ok(self
            .http
            .get(format!("{}/health", self.base_url))
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?)
    }

    pub async fn list_agents(&self) -> Result<Vec<AgentRecord>> {
        self.get_json("/agents").await
    }

    pub async fn create_agent(&self, body: &CreateAgent) -> Result<AgentRecord> {
        self.post_json("/agents", body).await
    }

    pub async fn update_agent(&self, id: &str, body: &UpdateAgent) -> Result<AgentRecord> {
        self.patch_json(&format!("/agents/{id}"), body).await
    }

    pub async fn delete_agent(&self, id: &str) -> Result<()> {
        self.delete(&format!("/agents/{id}")).await
    }

    pub async fn list_providers(&self) -> Result<Vec<ProviderView>> {
        self.get_json("/providers").await
    }

    pub async fn create_provider(&self, body: &CreateProvider) -> Result<ProviderView> {
        self.post_json("/providers", body).await
    }

    pub async fn update_provider(&self, id: &str, body: &UpdateProvider) -> Result<ProviderView> {
        self.patch_json(&format!("/providers/{id}"), body).await
    }

    pub async fn delete_provider(&self, id: &str) -> Result<()> {
        self.delete(&format!("/providers/{id}")).await
    }

    pub async fn list_sessions(&self) -> Result<Vec<SessionRecord>> {
        self.get_json("/sessions").await
    }

    pub async fn create_session(&self, body: &CreateSession) -> Result<SessionRecord> {
        self.post_json("/sessions", body).await
    }

    pub async fn session_turns(&self, id: &str) -> Result<Vec<ChatTurn>> {
        self.get_json(&format!("/sessions/{id}/turns")).await
    }

    pub async fn session_events(&self, id: &str) -> Result<Vec<StoredEvent>> {
        self.get_json(&format!("/sessions/{id}/events")).await
    }

    pub async fn delete_session(&self, id: &str) -> Result<()> {
        self.delete(&format!("/sessions/{id}")).await
    }

    pub async fn events(&self, after: i64, limit: usize) -> Result<Vec<StoredEvent>> {
        self.get_json(&format!("/events?after={after}&limit={limit}"))
            .await
    }

    pub async fn list_adapters(&self) -> Result<Vec<AdapterView>> {
        self.get_json("/adapters").await
    }

    pub async fn get_adapter(&self, id: &str) -> Result<AdapterView> {
        self.get_json(&format!("/adapters/{id}")).await
    }

    pub async fn adapter_config(&self, id: &str, reveal: bool) -> Result<Value> {
        let suffix = if reveal { "?reveal=true" } else { "" };
        self.get_json(&format!("/adapters/{id}/config{suffix}"))
            .await
    }

    pub async fn create_adapter(&self, body: &CreateAdapter) -> Result<AdapterView> {
        self.post_json("/adapters", body).await
    }

    pub async fn update_adapter(&self, id: &str, body: &UpdateAdapter) -> Result<AdapterView> {
        self.patch_json(&format!("/adapters/{id}"), body).await
    }

    pub async fn delete_adapter(&self, id: &str) -> Result<()> {
        self.delete(&format!("/adapters/{id}")).await
    }

    pub async fn enable_adapter(&self, id: &str) -> Result<AdapterView> {
        self.post_json(&format!("/adapters/{id}/enable"), &json!({}))
            .await
    }

    pub async fn disable_adapter(&self, id: &str) -> Result<AdapterView> {
        self.post_json(&format!("/adapters/{id}/disable"), &json!({}))
            .await
    }

    pub async fn list_tokens(&self) -> Result<Vec<AuthTokenSummary>> {
        self.get_json("/tokens").await
    }

    pub async fn mint_token(&self, label: Option<String>) -> Result<AuthToken> {
        self.post_json("/tokens", &json!({ "label": label })).await
    }

    pub async fn revoke_token(&self, preview: &str) -> Result<()> {
        self.delete(&format!("/tokens/{preview}")).await
    }

    pub async fn store_backup(&self, path: &str) -> Result<()> {
        self.post_json("/store/backup", &json!({ "path": path }))
            .await
    }

    pub async fn store_vacuum(&self) -> Result<()> {
        self.post_json::<_, Value>("/store/vacuum", &json!({}))
            .await?;
        Ok(())
    }

    pub async fn get_setting(&self, key: &str) -> Result<Option<String>> {
        #[derive(Deserialize)]
        struct R {
            value: Option<String>,
        }
        let r: R = self.get_json(&format!("/store/settings/{key}")).await?;
        Ok(r.value)
    }

    pub async fn set_setting(&self, key: &str, value: &str) -> Result<()> {
        self.put_json(
            &format!("/store/settings/{key}"),
            &json!({ "value": value }),
        )
        .await
    }

    pub async fn open_stream(&self) -> Result<EventStream> {
        let mut url = http_to_ws(&self.base_url)? + "/ws";
        if let Some(token) = &self.token {
            url.push_str(&format!("?token={token}"));
        }
        let (stream, _) = connect_async(&url)
            .await
            .map_err(|e| anyhow!("ws connect {url}: {e}"))?;
        let (sink, source) = stream.split();
        Ok(EventStream { sink, source })
    }

    async fn get_json<T: for<'de> Deserialize<'de>>(&self, path: &str) -> Result<T> {
        let mut req = self.http.get(format!("{}{}", self.base_url, path));
        if let Some(token) = &self.token {
            req = req.bearer_auth(token);
        }
        let resp = check_status(req.send().await?).await?;
        Ok(resp.json::<T>().await?)
    }

    async fn post_json<B: Serialize, T: for<'de> Deserialize<'de>>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<T> {
        let mut req = self
            .http
            .post(format!("{}{}", self.base_url, path))
            .json(body);
        if let Some(token) = &self.token {
            req = req.bearer_auth(token);
        }
        let resp = check_status(req.send().await?).await?;
        Ok(resp.json::<T>().await?)
    }

    async fn patch_json<B: Serialize, T: for<'de> Deserialize<'de>>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<T> {
        let mut req = self
            .http
            .patch(format!("{}{}", self.base_url, path))
            .json(body);
        if let Some(token) = &self.token {
            req = req.bearer_auth(token);
        }
        let resp = check_status(req.send().await?).await?;
        Ok(resp.json::<T>().await?)
    }

    async fn put_json<B: Serialize, T: for<'de> Deserialize<'de>>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<T> {
        let mut req = self
            .http
            .put(format!("{}{}", self.base_url, path))
            .json(body);
        if let Some(token) = &self.token {
            req = req.bearer_auth(token);
        }
        let resp = check_status(req.send().await?).await?;
        Ok(resp.json::<T>().await?)
    }

    async fn delete(&self, path: &str) -> Result<()> {
        let mut req = self.http.delete(format!("{}{}", self.base_url, path));
        if let Some(token) = &self.token {
            req = req.bearer_auth(token);
        }
        check_status(req.send().await?).await?;
        Ok(())
    }
}

async fn check_status(resp: reqwest::Response) -> Result<reqwest::Response> {
    let status = resp.status();
    if status.is_success() {
        return Ok(resp);
    }
    let body = resp.text().await.unwrap_or_default();
    Err(anyhow!("http {status}: {body}"))
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct CreateAgent {
    pub id: Option<String>,
    pub name: String,
    pub system_prompt: String,
    pub provider_id: String,
    pub model: String,
    #[serde(default)]
    pub tool_allowlist: Vec<String>,
    #[serde(default)]
    pub policy: Value,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct UpdateAgent {
    pub name: Option<String>,
    pub system_prompt: Option<String>,
    pub provider_id: Option<String>,
    pub model: Option<String>,
    pub tool_allowlist: Option<Vec<String>>,
    pub policy: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct CreateProvider {
    pub id: Option<String>,
    pub kind: String,
    pub base_url: Option<String>,
    pub model: Option<String>,
    pub secret_ref: Option<String>,
    pub api_key: Option<String>,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct UpdateProvider {
    pub kind: Option<String>,
    pub base_url: Option<String>,
    pub model: Option<String>,
    pub secret_ref: Option<String>,
    pub api_key: Option<String>,
    #[serde(default)]
    pub clear_api_key: bool,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct CreateSession {
    pub agent_id: String,
    pub title: Option<String>,
    #[serde(default)]
    pub metadata: Value,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct CreateAdapter {
    pub id: Option<String>,
    pub kind: String,
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub config: Value,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct UpdateAdapter {
    pub kind: Option<String>,
    pub enabled: Option<bool>,
    pub config: Option<Value>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Command {
    Subscribe {
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<String>,
        topic: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        after: Option<i64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        level: Option<String>,
    },
    Unsubscribe {
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<String>,
        topic: String,
    },
    Invoke {
        agent_id: String,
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
        #[serde(skip_serializing_if = "Option::is_none")]
        scope: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        entry: Option<String>,
    },
    Reject {
        approval_id: String,
    },
}

pub struct EventStream {
    sink: SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, WsMessage>,
    source: SplitStream<WebSocketStream<MaybeTlsStream<TcpStream>>>,
}

impl EventStream {
    pub async fn send(&mut self, command: &Command) -> Result<()> {
        let payload = serde_json::to_string(command)?;
        self.sink.send(WsMessage::Text(payload)).await?;
        Ok(())
    }

    pub async fn subscribe(&mut self, topic: impl Into<String>, after: Option<i64>) -> Result<()> {
        self.send(&Command::Subscribe {
            id: None,
            topic: topic.into(),
            after,
            level: None,
        })
        .await
    }

    pub async fn subscribe_logs(&mut self, level: impl Into<String>) -> Result<()> {
        self.send(&Command::Subscribe {
            id: None,
            topic: "logs".to_string(),
            after: None,
            level: Some(level.into()),
        })
        .await
    }

    pub async fn unsubscribe(&mut self, topic: impl Into<String>) -> Result<()> {
        self.send(&Command::Unsubscribe {
            id: None,
            topic: topic.into(),
        })
        .await
    }

    pub async fn invoke(
        &mut self,
        agent_id: impl Into<String>,
        session_id: Option<String>,
        message: impl Into<String>,
        metadata: Value,
    ) -> Result<()> {
        self.send(&Command::Invoke {
            agent_id: agent_id.into(),
            session_id,
            message: message.into(),
            metadata,
        })
        .await
    }

    pub async fn next(&mut self) -> Option<Result<StreamMessage>> {
        loop {
            let message = self.source.next().await?;
            match message {
                Ok(WsMessage::Text(text)) => {
                    return Some(serde_json::from_str::<StreamMessage>(&text).map_err(Into::into));
                }
                Ok(WsMessage::Close(_)) => return None,
                Ok(_) => continue,
                Err(error) => return Some(Err(anyhow!(error))),
            }
        }
    }

    /// Subscribe to a topic, then loop forever re-subscribing on lag.
    /// Returns an async iterator (`ResilientStream`) that yields `StreamMessage` values,
    /// automatically re-subscribing from the last known event id when the server reports lag.
    pub async fn into_resilient(
        mut self,
        topic: impl Into<String>,
        after: impl Into<Option<i64>>,
    ) -> ResilientStream {
        let topic = topic.into();
        let after = after.into();
        let _ = self.subscribe(&topic, after).await;
        ResilientStream {
            stream: self,
            topic,
            last_known_id: after.unwrap_or(0),
        }
    }
}

pub struct ResilientStream {
    stream: EventStream,
    topic: String,
    last_known_id: i64,
}

impl ResilientStream {
    pub async fn next(&mut self) -> Option<Result<StreamMessage>> {
        loop {
            let message = self.stream.next().await?;
            match message {
                Ok(StreamMessage::Lagged { last_known_id, .. }) => {
                    self.last_known_id = last_known_id;
                    let _ = self
                        .stream
                        .subscribe(&self.topic, Some(last_known_id))
                        .await;
                }
                other => return Some(other),
            }
        }
    }

    pub async fn send(&mut self, command: &Command) -> Result<()> {
        self.stream.send(command).await
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StreamMessage {
    Subscribed {
        topic: String,
        #[serde(default)]
        id: Option<String>,
        #[serde(default)]
        delivered_after: Option<i64>,
    },
    Unsubscribed {
        topic: String,
        #[serde(default)]
        id: Option<String>,
    },
    Event {
        topic: String,
        data: StreamEvent,
    },
    Log {
        topic: String,
        data: LogMessage,
    },
    Lagged {
        topic: String,
        missed: u64,
        last_known_id: i64,
    },
    Error {
        error: String,
    },
}

#[derive(Debug, Clone, Deserialize)]
pub struct StreamEvent {
    pub id: i64,
    #[serde(rename = "type")]
    pub kind: String,
    pub run_id: String,
    pub session_id: String,
    pub agent_id: String,
    pub parent_run_id: Option<String>,
    pub payload: Value,
    pub created_at: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct LogMessage {
    pub level: String,
    pub target: String,
    pub message: String,
    pub fields: serde_json::Map<String, Value>,
    pub created_at: String,
}

pub fn http_to_ws(url: &str) -> Result<String> {
    if let Some(rest) = url.strip_prefix("http://") {
        return Ok(format!("ws://{rest}"));
    }
    if let Some(rest) = url.strip_prefix("https://") {
        return Ok(format!("wss://{rest}"));
    }
    Err(anyhow!("expected http(s) url, got {url}"))
}
