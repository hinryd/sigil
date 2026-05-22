#![allow(unused_imports)]

use serde_json::json;
use sigil_client::{
    Client, CreateAdapter, CreateAgent, CreateProvider, CreateSession, UpdateAdapter, UpdateAgent,
    UpdateProvider,
};
use sigil_server::{LogBus, ProviderRegistry, Runtime, Store, ToolRegistry};
use std::net::SocketAddr;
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
async fn test_http_crud() {
    let (url, _runtime, token) = start_test_server().await;
    let client = Client::new(url, Some(token));

    // 1. Providers CRUD
    let provider = client
        .create_provider(&CreateProvider {
            id: Some("openai".to_string()),
            kind: "openai".to_string(),
            base_url: Some("https://api.openai.com/v1".to_string()),
            model: Some("gpt-4o-mini".to_string()),
            secret_ref: Some("OPENAI_API_KEY".to_string()),
            api_key: Some("sk-secret-key-123456789".to_string()),
        })
        .await
        .unwrap();

    assert_eq!(provider.id, "openai");
    assert!(provider.has_api_key);
    assert_ne!(
        provider.api_key_preview,
        Some("sk-secret-key-123456789".to_string())
    ); // Never expose raw API key

    let providers = client.list_providers().await.unwrap();
    assert_eq!(providers.len(), 1);
    assert_eq!(providers[0].id, "openai");

    let updated_prov = client
        .update_provider(
            "openai",
            &UpdateProvider {
                kind: None,
                base_url: None,
                model: None,
                secret_ref: None,
                api_key: None,
                clear_api_key: true,
            },
        )
        .await
        .unwrap();
    assert!(!updated_prov.has_api_key);

    // 2. Agents CRUD
    let agent = client
        .create_agent(&CreateAgent {
            id: Some("agent-1".to_string()),
            name: "My Agent".to_string(),
            system_prompt: "You are helpful".to_string(),
            provider_id: "openai".to_string(),
            model: "gpt-4o-mini".to_string(),
            tool_allowlist: vec!["read_file".to_string()],
            policy: json!({}),
        })
        .await
        .unwrap();

    assert_eq!(agent.id, "agent-1");
    assert_eq!(agent.name, "My Agent");

    let agents = client.list_agents().await.unwrap();
    assert_eq!(agents.len(), 1);

    let updated_agent = client
        .update_agent(
            "agent-1",
            &UpdateAgent {
                name: Some("New Name".to_string()),
                system_prompt: None,
                provider_id: None,
                model: None,
                tool_allowlist: None,
                policy: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(updated_agent.name, "New Name");

    // 3. Sessions CRUD
    let session = client
        .create_session(&CreateSession {
            agent_id: "agent-1".to_string(),
            title: Some("My Session".to_string()),
            metadata: json!({}),
        })
        .await
        .unwrap();

    assert_eq!(session.title, Some("My Session".to_string()));

    let sessions = client.list_sessions().await.unwrap();
    assert_eq!(sessions.len(), 1);

    // 4. Adapters CRUD
    let adapter = client
        .create_adapter(&CreateAdapter {
            id: Some("telegram".to_string()),
            kind: "telegram".to_string(),
            enabled: false,
            config: json!({"bot_token": "secret"}),
        })
        .await
        .unwrap();

    assert_eq!(adapter.id, "telegram");
    assert!(!adapter.enabled);

    let enabled_adapter = client.enable_adapter("telegram").await.unwrap();
    assert!(enabled_adapter.enabled);

    let disabled_adapter = client.disable_adapter("telegram").await.unwrap();
    assert!(!disabled_adapter.enabled);

    // 5. Tokens CRUD
    let new_token = client.mint_token(Some("label".to_string())).await.unwrap();
    assert_eq!(new_token.label, Some("label".to_string()));

    let tokens = client.list_tokens().await.unwrap();
    assert_eq!(tokens.len(), 2); // test-token + minted label token

    client.revoke_token(&tokens[1].preview).await.unwrap();
    let tokens_after = client.list_tokens().await.unwrap();
    assert_eq!(tokens_after.len(), 1);

    // Clean up deletions
    client.delete_agent("agent-1").await.unwrap();
    client.delete_session(&session.id).await.unwrap();
    client.delete_provider("openai").await.unwrap();
    client.delete_adapter("telegram").await.unwrap();
}
