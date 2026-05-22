use serde_json::json;
use sigil_client::{Client, CreateAgent, CreateProvider, StreamMessage};
use sigil_server::{LogBus, ProviderRegistry, Runtime, Store, ToolRegistry};
use std::sync::Arc;
use tokio::sync::broadcast;

async fn start_test_server() -> (String, Arc<Runtime>, String) {
    let store = Arc::new(Store::open_in_memory().unwrap());
    let token = store
        .mint_auth_token(Some("test-token".to_string()))
        .unwrap();
    let providers = Arc::new(ProviderRegistry::new());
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
async fn test_ws_pubsub() {
    let (url, _runtime, token) = start_test_server().await;
    let client = Client::new(url, Some(token));

    // Register Echo Provider and default Agent
    client
        .create_provider(&CreateProvider {
            id: Some("echo".to_string()),
            kind: "echo".to_string(),
            base_url: None,
            model: None,
            secret_ref: None,
            api_key: None,
        })
        .await
        .unwrap();

    client
        .create_agent(&CreateAgent {
            id: Some("default".to_string()),
            name: "Echo Agent".to_string(),
            system_prompt: "You are echo".to_string(),
            provider_id: "echo".to_string(),
            model: "echo".to_string(),
            tool_allowlist: vec![],
            policy: json!({}),
        })
        .await
        .unwrap();

    // Connect WebSocket
    let mut stream = client.open_stream().await.unwrap();

    // Subscribe to events
    stream.subscribe("events", Some(0)).await.unwrap();

    // Read subscribed acknowledgment
    let msg1 = stream.next().await.unwrap().unwrap();
    match msg1 {
        StreamMessage::Subscribed {
            topic,
            delivered_after,
            ..
        } => {
            assert_eq!(topic, "events");
            assert_eq!(delivered_after, Some(0));
        }
        other => panic!("expected subscribed, got {:?}", other),
    }

    // Invoke agent via WS command
    stream
        .invoke("default", None, "hello world", json!({}))
        .await
        .unwrap();

    // Collect and assert ordered events:
    let mut event_types = Vec::new();
    let mut session_id = String::new();
    while event_types.len() < 9 {
        if let Some(Ok(StreamMessage::Event { data, .. })) = stream.next().await {
            session_id = data.session_id.clone();
            event_types.push(data.kind);
        }
    }

    assert_eq!(
        event_types,
        vec![
            "agent_invoked",
            "run_started",
            "user_message",
            "assistant_message",
            "assistant_delta",
            "assistant_delta",
            "assistant_delta",
            "provider_usage",
            "run_finished"
        ]
    );

    // Verify GET /sessions/:id/turns returns the correct sync text
    let turns = client.session_turns(&session_id).await.unwrap();
    assert_eq!(turns.len(), 2);
    assert_eq!(turns[0].content, "hello world");
    assert_eq!(turns[1].content, "echo: hello world");
}
