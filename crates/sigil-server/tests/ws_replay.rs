use sigil_client::{ChatStreamParams, Client};
use sigil_server::{
    AgentRecord, LogBus, ProviderRecord, ProviderRegistry, Runtime, Store, ToolRegistry,
};
use std::sync::Arc;
use tokio::sync::broadcast;

async fn start_echo_server() -> String {
    let store = Arc::new(Store::open_in_memory().unwrap());
    store
        .upsert_provider(&ProviderRecord {
            id: "echo".to_string(),
            kind: "echo".to_string(),
            base_url: None,
            model: Some("echo".to_string()),
            secret_ref: None,
            api_key: None,
        })
        .unwrap();
    store
        .upsert_agent(&AgentRecord {
            id: "echo".to_string(),
            name: "Echo".to_string(),
            system_prompt: "Echo back.".to_string(),
            provider_id: "echo".to_string(),
            model: "echo".to_string(),
            tool_allowlist: Vec::new(),
            policy: serde_json::json!({}),
            default_skills: Vec::new(),
        })
        .unwrap();

    let providers = Arc::new(ProviderRegistry::new());
    let tools = Arc::new(ToolRegistry::with_defaults());
    let (bus, _) = broadcast::channel(1024);
    let log_bus = Arc::new(LogBus::new(1024));
    let runtime = Arc::new(Runtime::new(store, providers, tools, bus, log_bus));
    let app = sigil_server::router(runtime);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    format!("http://{addr}")
}

#[tokio::test]
async fn json_rpc_event_replay_returns_persisted_events() {
    let client = Client::new(start_echo_server().await, None);
    let mut stream = client
        .stream_chat(ChatStreamParams {
            agent_id: "echo".to_string(),
            session_id: None,
            message: "hello".to_string(),
            metadata: serde_json::json!({}),
        })
        .await
        .unwrap();

    while let Some(next) = stream.next_event().await {
        if next.unwrap().kind == "run_finished" {
            break;
        }
    }

    let events = client.events(0, 100).await.unwrap();
    assert!(events.iter().any(|event| event.kind == "agent_invoked"));
    assert!(events.iter().any(|event| event.kind == "assistant_message"));
    assert!(events.iter().any(|event| event.kind == "run_finished"));
}
