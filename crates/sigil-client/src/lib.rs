use anyhow::{Result, anyhow};
use futures_util::{SinkExt, StreamExt, stream::SplitSink, stream::SplitStream};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use tokio::net::TcpStream;
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message as WsMessage,
};

mod agents;
mod chat;
mod providers;
mod rpc;
mod sessions;

pub use chat::ChatStream;
pub use sigil_core::{
    AdapterView, AgentRecord, AuthToken, AuthTokenSummary, ChatTurn, Policy, ProviderView,
    SessionRecord, StoredEvent,
};
pub use sigil_protocol::{
    ChatStreamParams, CreateAdapter, CreateAgent, CreateProvider, CreateSession, EventReplayParams,
    UpdateAdapter, UpdateAgent, UpdateProvider,
};

pub(crate) type WsSink = SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, WsMessage>;
pub(crate) type WsSource = SplitStream<WebSocketStream<MaybeTlsStream<TcpStream>>>;

#[derive(Clone)]
pub struct Client {
    base_url: String,
    token: Option<String>,
    next_id: Arc<AtomicU64>,
}

impl Client {
    pub fn new(base_url: impl Into<String>, token: Option<String>) -> Self {
        Self {
            base_url: base_url.into().trim_end_matches('/').to_string(),
            token,
            next_id: Arc::new(AtomicU64::new(1)),
        }
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    pub fn token(&self) -> Option<&str> {
        self.token.as_deref()
    }

    pub async fn health(&self) -> Result<String> {
        self.rpc("runtime.health", json!({})).await
    }

    pub async fn list_adapters(&self) -> Result<Vec<AdapterView>> {
        Err(anyhow!(
            "adapter RPC is not part of the CLI/REPL JSON-RPC MVP"
        ))
    }

    pub async fn get_adapter(&self, _id: &str) -> Result<AdapterView> {
        Err(anyhow!(
            "adapter RPC is not part of the CLI/REPL JSON-RPC MVP"
        ))
    }

    pub async fn adapter_config(&self, _id: &str, _reveal: bool) -> Result<Value> {
        Err(anyhow!(
            "adapter RPC is not part of the CLI/REPL JSON-RPC MVP"
        ))
    }

    pub async fn create_adapter(&self, _body: &CreateAdapter) -> Result<AdapterView> {
        Err(anyhow!(
            "adapter RPC is not part of the CLI/REPL JSON-RPC MVP"
        ))
    }

    pub async fn update_adapter(&self, _id: &str, _body: &UpdateAdapter) -> Result<AdapterView> {
        Err(anyhow!(
            "adapter RPC is not part of the CLI/REPL JSON-RPC MVP"
        ))
    }

    pub async fn delete_adapter(&self, _id: &str) -> Result<()> {
        Err(anyhow!(
            "adapter RPC is not part of the CLI/REPL JSON-RPC MVP"
        ))
    }

    pub async fn enable_adapter(&self, _id: &str) -> Result<AdapterView> {
        Err(anyhow!(
            "adapter RPC is not part of the CLI/REPL JSON-RPC MVP"
        ))
    }

    pub async fn disable_adapter(&self, _id: &str) -> Result<AdapterView> {
        Err(anyhow!(
            "adapter RPC is not part of the CLI/REPL JSON-RPC MVP"
        ))
    }

    pub async fn list_tokens(&self) -> Result<Vec<AuthTokenSummary>> {
        Err(anyhow!(
            "token RPC is not part of the CLI/REPL JSON-RPC MVP"
        ))
    }

    pub async fn mint_token(&self, _label: Option<String>) -> Result<AuthToken> {
        Err(anyhow!(
            "token RPC is not part of the CLI/REPL JSON-RPC MVP"
        ))
    }

    pub async fn revoke_token(&self, _preview: &str) -> Result<()> {
        Err(anyhow!(
            "token RPC is not part of the CLI/REPL JSON-RPC MVP"
        ))
    }

    pub async fn store_backup(&self, _path: &str) -> Result<()> {
        Err(anyhow!(
            "store RPC is not part of the CLI/REPL JSON-RPC MVP"
        ))
    }

    pub async fn store_vacuum(&self) -> Result<()> {
        Err(anyhow!(
            "store RPC is not part of the CLI/REPL JSON-RPC MVP"
        ))
    }

    pub async fn get_setting(&self, _key: &str) -> Result<Option<String>> {
        Err(anyhow!(
            "store RPC is not part of the CLI/REPL JSON-RPC MVP"
        ))
    }

    pub async fn set_setting(&self, _key: &str, _value: &str) -> Result<()> {
        Err(anyhow!(
            "store RPC is not part of the CLI/REPL JSON-RPC MVP"
        ))
    }

    pub(crate) async fn rpc<P, R>(&self, method: &'static str, params: P) -> Result<R>
    where
        P: Serialize,
        R: DeserializeOwned,
    {
        let id = self.next_rpc_id();
        let (mut sink, mut source) = self.open_socket().await?;
        sink.send(WsMessage::Text(
            serde_json::to_string(&sigil_protocol::JsonRpcRequest {
                jsonrpc: "2.0",
                id,
                method,
                params,
            })?
            .into(),
        ))
        .await?;

        while let Some(next) = source.next().await {
            let incoming: sigil_protocol::JsonRpcClientIncoming = parse_ws_message(next?)?;
            if incoming.id != Some(id) {
                continue;
            }
            if let Some(error) = incoming.error {
                return Err(anyhow!(error.message));
            }
            let result = incoming
                .result
                .ok_or_else(|| anyhow!("JSON-RPC response missing result"))?;
            return Ok(serde_json::from_value(result)?);
        }

        Err(anyhow!("connection closed before JSON-RPC response"))
    }

    pub(crate) async fn open_socket(&self) -> Result<(WsSink, WsSource)> {
        let url = self.rpc_url()?;
        let (stream, _) = connect_async(&url)
            .await
            .map_err(|error| anyhow!("JSON-RPC connect {url}: {error}"))?;
        Ok(stream.split())
    }

    fn rpc_url(&self) -> Result<String> {
        let mut url = http_to_ws(&self.base_url)?;
        url.push_str("/rpc");
        if let Some(token) = &self.token {
            url.push_str("?token=");
            url.push_str(token);
        }
        Ok(url)
    }

    pub(crate) fn next_rpc_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }
}

pub(crate) fn with_id<T: Serialize>(id: &str, body: &T) -> Result<Value> {
    let mut value = serde_json::to_value(body)?;
    let Some(object) = value.as_object_mut() else {
        return Err(anyhow!("request body must serialize to an object"));
    };
    object.insert("id".to_string(), json!(id));
    Ok(value)
}

pub(crate) fn parse_ws_message<T: DeserializeOwned>(message: WsMessage) -> Result<T> {
    match message {
        WsMessage::Text(text) => Ok(serde_json::from_str(&text)?),
        WsMessage::Binary(bytes) => Ok(serde_json::from_slice(&bytes)?),
        _ => Err(anyhow!("unexpected websocket message")),
    }
}

fn http_to_ws(base: &str) -> Result<String> {
    if let Some(rest) = base.strip_prefix("http://") {
        Ok(format!("ws://{rest}"))
    } else if let Some(rest) = base.strip_prefix("https://") {
        Ok(format!("wss://{rest}"))
    } else if base.starts_with("ws://") || base.starts_with("wss://") {
        Ok(base.to_string())
    } else {
        Err(anyhow!("unsupported URL scheme: {base}"))
    }
}
