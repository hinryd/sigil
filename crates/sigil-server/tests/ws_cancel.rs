#![allow(clippy::collapsible_if)]

use async_trait::async_trait;
use futures_util::stream::{BoxStream, StreamExt};
use serde_json::json;
use sigil_client::{Client, CreateAgent, StreamMessage};
use sigil_server::{
    LogBus, Message, Provider, ProviderCall, ProviderChunk, ProviderRegistry, Runtime, Store,
    ToolRegistry,
};
use std::sync::Arc;
use tokio::sync::broadcast;

struct CancelProvider;

#[async_trait]
impl Provider for CancelProvider {
    async fn complete(&self, _call: ProviderCall) -> anyhow::Result<Message> {
        Ok(Message::assistant("done", vec![]))
    }

    async fn stream(
        &self,
        _call: ProviderCall,
    ) -> anyhow::Result<BoxStream<'static, anyhow::Result<ProviderChunk>>> {
        // Sleep a bit and return a chunk, then sleep more to allow cancellation to hit us
        let s = futures_util::stream::unfold(0, |step| async move {
            if step == 0 {
                tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
                Some((
                    Ok(ProviderChunk {
                        delta: Some("hello".to_string()),
                        tool_call_delta: None,
                        finish_reason: None,
                        usage: None,
                    }),
                    1,
                ))
            } else if step == 1 {
                tokio::time::sleep(tokio::time::Duration::from_millis(1500)).await;
                Some((
                    Ok(ProviderChunk {
                        delta: Some(" world".to_string()),
                        tool_call_delta: None,
                        finish_reason: Some("stop".to_string()),
                        usage: None,
                    }),
                    2,
                ))
            } else {
                None
            }
        });
        Ok(s.boxed())
    }
}

async fn start_test_server() -> (String, Arc<Runtime>, String) {
    let store = Arc::new(Store::open_in_memory().unwrap());
    let token = store
        .mint_auth_token(Some("test-token".to_string()))
        .unwrap();
    let providers = Arc::new(ProviderRegistry::new());

    // Insert CancelProvider into registry
    providers.insert("cancel-prov", Arc::new(CancelProvider));

    let tools = Arc::new(ToolRegistry::with_defaults());
    let (bus, _) = broadcast::channel(1024);
    let log_bus = Arc::new(LogBus::new(1024));
    let runtime = Arc::new(Runtime::new(store, providers, tools, bus, log_bus));

    let app = sigil_server::router(runtime.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    (format!("http://{addr}"), runtime, token.token)
}

#[tokio::test]
async fn test_ws_cancel() {
    let (url, _runtime, token) = start_test_server().await;
    let client = Client::new(url, Some(token));

    client
        .create_agent(&CreateAgent {
            id: Some("cancel-agent".to_string()),
            name: "Cancel Agent".to_string(),
            system_prompt: "cancel me".to_string(),
            provider_id: "cancel-prov".to_string(),
            model: "cancel".to_string(),
            tool_allowlist: vec![],
            policy: json!({}),
        })
        .await
        .unwrap();

    let mut stream = client.open_stream().await.unwrap();
    stream.subscribe("events", Some(0)).await.unwrap();

    // Read subscribed ack
    let _sub = stream.next().await.unwrap().unwrap();

    // Invoke
    stream
        .invoke("cancel-agent", None, "start", json!({}))
        .await
        .unwrap();

    // Read agent_invoked to get run_id
    let mut run_id = String::new();
    while let Some(Ok(StreamMessage::Event { data, .. })) = stream.next().await {
        if data.kind == "agent_invoked" {
            run_id = data.run_id;
            break;
        }
    }

    assert!(!run_id.is_empty());

    // Wait a tiny bit and send Cancel command
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    // We send raw cancel command via stream
    stream
        .send(&sigil_client::Command::Cancel {
            run_id: run_id.clone(),
        })
        .await
        .unwrap();

    // Read events and assert we receive "run_failed" with "cancelled" error
    let mut cancelled = false;
    let start_time = std::time::Instant::now();
    while start_time.elapsed() < std::time::Duration::from_secs(3) {
        if let Some(Ok(StreamMessage::Event { data, .. })) = stream.next().await {
            if data.kind == "run_failed" {
                let err = data.payload["error"].as_str().unwrap_or("");
                if err.contains("cancelled") {
                    cancelled = true;
                    break;
                }
            }
        }
    }

    assert!(
        cancelled,
        "expected run to be cancelled and emit run_failed with cancelled error"
    );
}
