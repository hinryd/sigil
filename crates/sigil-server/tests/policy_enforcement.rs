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

struct PathCheckProvider;

#[async_trait]
impl Provider for PathCheckProvider {
    async fn complete(&self, _call: ProviderCall) -> anyhow::Result<Message> {
        // Trigger a tool call to read_file with path outside allowed paths
        Ok(Message::assistant(
            "reading file",
            vec![sigil_server::agent::ToolRequest {
                call_id: "call-1".to_string(),
                name: "read_file".to_string(),
                args: json!({ "path": "/etc/passwd" }),
            }],
        ))
    }

    async fn stream(
        &self,
        _call: ProviderCall,
    ) -> anyhow::Result<BoxStream<'static, anyhow::Result<ProviderChunk>>> {
        let chunk = ProviderChunk {
            delta: None,
            tool_call_delta: Some(sigil_server::ToolCallDelta {
                index: 0,
                id: Some("call-1".to_string()),
                name: Some("read_file".to_string()),
                arguments: Some(json!({ "path": "/etc/passwd" }).to_string()),
            }),
            finish_reason: Some("tool_calls".to_string()),
            usage: None,
        };
        Ok(futures_util::stream::once(async move { Ok(chunk) }).boxed())
    }
}

async fn start_test_server() -> (String, Arc<Runtime>, String) {
    let store = Arc::new(Store::open_in_memory().unwrap());
    let token = store
        .mint_auth_token(Some("test-token".to_string()))
        .unwrap();
    let providers = Arc::new(ProviderRegistry::new());

    providers.insert("path-prov", Arc::new(PathCheckProvider));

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
async fn test_policy_allowed_paths() {
    let (url, _runtime, token) = start_test_server().await;
    let client = Client::new(url, Some(token));

    // Create an agent with allowed_paths restricted to /tmp/x
    client
        .create_agent(&CreateAgent {
            id: Some("restricted-agent".to_string()),
            name: "Restricted Agent".to_string(),
            system_prompt: "strict".to_string(),
            provider_id: "path-prov".to_string(),
            model: "strict".to_string(),
            tool_allowlist: vec!["read_file".to_string()],
            policy: json!({
                "allowed_paths": ["/tmp/x"]
            }),
        })
        .await
        .unwrap();

    let mut stream = client.open_stream().await.unwrap();
    stream.subscribe("events", Some(0)).await.unwrap();

    // Read subscribed ack
    let _sub = stream.next().await.unwrap().unwrap();

    // Invoke
    stream
        .invoke("restricted-agent", None, "read-passwd", json!({}))
        .await
        .unwrap();

    // Read events, expect tool_call_failed with "path outside allowed paths"
    let mut path_rejected = false;
    let start_time = std::time::Instant::now();
    while start_time.elapsed() < std::time::Duration::from_secs(3) {
        if let Some(Ok(StreamMessage::Event { data, .. })) = stream.next().await {
            if data.kind == "tool_call_failed" {
                let err = data.payload["error"].as_str().unwrap_or("");
                if err.contains("path outside allowed paths") {
                    path_rejected = true;
                    break;
                }
            }
        }
    }

    assert!(
        path_rejected,
        "expected tool call to be rejected with path outside allowed paths"
    );
}
