use sigil_client::{Client, CreateAgent, CreateProvider, UpdateAgent, UpdateProvider};
use sigil_server::{LogBus, ProviderRegistry, Runtime, Store, ToolRegistry};
use std::sync::Arc;
use tokio::sync::broadcast;

async fn start_test_server() -> String {
    let store = Arc::new(Store::open_in_memory().unwrap());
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
async fn json_rpc_agent_provider_crud() {
    let client = Client::new(start_test_server().await, None);
    assert_eq!(client.health().await.unwrap(), "ok");

    let provider = client
        .create_provider(&CreateProvider {
            id: Some("echo".to_string()),
            kind: "echo".to_string(),
            base_url: None,
            model: Some("echo".to_string()),
            secret_ref: None,
            api_key: None,
        })
        .await
        .unwrap();
    assert_eq!(provider.id, "echo");

    let provider = client
        .update_provider(
            "echo",
            &UpdateProvider {
                kind: None,
                base_url: None,
                model: Some("echo-2".to_string()),
                secret_ref: None,
                api_key: None,
                clear_api_key: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(provider.model.as_deref(), Some("echo-2"));

    let agent = client
        .create_agent(&CreateAgent {
            id: Some("agent".to_string()),
            name: "Agent".to_string(),
            system_prompt: "Helpful".to_string(),
            provider_id: "echo".to_string(),
            model: "echo".to_string(),
            tool_allowlist: Vec::new(),
            policy: serde_json::json!({}),
        })
        .await
        .unwrap();
    assert_eq!(agent.id, "agent");

    let agent = client
        .update_agent(
            "agent",
            &UpdateAgent {
                name: Some("Updated".to_string()),
                system_prompt: None,
                provider_id: None,
                model: None,
                tool_allowlist: Some(Vec::new()),
                policy: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(agent.name, "Updated");

    assert_eq!(client.list_agents().await.unwrap().len(), 1);
    assert_eq!(client.list_providers().await.unwrap().len(), 1);

    client.delete_agent("agent").await.unwrap();
    client.delete_provider("echo").await.unwrap();
    assert!(client.list_agents().await.unwrap().is_empty());
    assert!(client.list_providers().await.unwrap().is_empty());
}
