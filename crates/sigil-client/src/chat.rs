use crate::{ChatStreamParams, Client, StoredEvent, WsSink, WsSource, parse_ws_message};
use anyhow::{Result, anyhow};
use futures_util::{SinkExt, StreamExt};
use sigil_core::InvokeStarted;
use tokio_tungstenite::tungstenite::Message as WsMessage;

impl Client {
    pub async fn stream_chat(&self, params: ChatStreamParams) -> Result<ChatStream> {
        let id = self.next_rpc_id();
        let (mut sink, mut source) = self.open_socket().await?;
        sink.send(WsMessage::Text(
            serde_json::to_string(&sigil_protocol::JsonRpcRequest {
                jsonrpc: "2.0",
                id,
                method: "chat.stream",
                params,
            })?
            .into(),
        ))
        .await?;

        while let Some(next) = source.next().await {
            let incoming: sigil_protocol::JsonRpcClientIncoming = parse_ws_message(next?)?;
            if incoming.id == Some(id) {
                if let Some(error) = incoming.error {
                    return Err(anyhow!(error.message));
                }
                let result = incoming
                    .result
                    .ok_or_else(|| anyhow!("JSON-RPC response missing result"))?;
                let started = serde_json::from_value::<InvokeStarted>(result)?;
                return Ok(ChatStream {
                    _sink: sink,
                    source,
                    started,
                });
            }
        }

        Err(anyhow!("stream ended before chat.stream response"))
    }
}

pub struct ChatStream {
    _sink: WsSink,
    source: WsSource,
    started: InvokeStarted,
}

impl ChatStream {
    pub fn started(&self) -> &InvokeStarted {
        &self.started
    }

    pub async fn next_event(&mut self) -> Option<Result<StoredEvent>> {
        while let Some(next) = self.source.next().await {
            let incoming = match next {
                Ok(message) => {
                    match parse_ws_message::<sigil_protocol::JsonRpcClientIncoming>(message) {
                        Ok(value) => value,
                        Err(error) => return Some(Err(error)),
                    }
                }
                Err(error) => return Some(Err(error.into())),
            };

            if let Some(error) = incoming.error {
                return Some(Err(anyhow!(error.message)));
            }

            if incoming.method.as_deref() != Some("chat.event") {
                continue;
            }

            let Some(params) = incoming.params else {
                return Some(Err(anyhow!("chat.event missing params")));
            };
            return Some(serde_json::from_value(params).map_err(Into::into));
        }
        None
    }
}
