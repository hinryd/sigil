use crate::runtime::{InvokeRequest, Runtime};
use anyhow::Result;
use axum::extract::State;
use axum::extract::ws::{Message as WsMessage, WebSocket, WebSocketUpgrade};
use axum::response::{IntoResponse, Response};
use futures_util::{StreamExt, stream::SplitSink};
use serde_json::json;
use sigil_protocol::{ChatStreamParams, JsonRpcIncoming, JsonRpcNotification, JsonRpcResponse};
use std::sync::Arc;

use super::methods::handle_request;
use super::params::{parse_params, send_json};

pub async fn json_rpc_socket(
    State(runtime): State<Arc<Runtime>>,
    ws: WebSocketUpgrade,
) -> Response {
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
    sender: &mut SplitSink<WebSocket, WsMessage>,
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
