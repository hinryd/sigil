use serde_json::json;
use sigil_adapter::{Adapter, telegram::TelegramAdapter};
use sigil_client::{Client, CreateAgent, CreateProvider};
use sigil_server::{LogBus, ProviderRegistry, Runtime, Store, ToolRegistry};
use std::sync::Arc;
use tokio::sync::broadcast;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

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

    let app: axum::Router = sigil_server::router(runtime.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    (format!("http://{addr}"), runtime, token.token)
}

#[tokio::test]
async fn test_telegram_adapter_integration() {
    // 1. Start wiremock
    let mock_server = MockServer::start().await;
    unsafe {
        std::env::set_var("TELEGRAM_API_URL", mock_server.uri());
    }

    Mock::given(method("POST"))
        .and(path("/bot12345/setWebhook"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "ok": true })))
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/bot12345/deleteWebhook"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "ok": true })))
        .mount(&mock_server)
        .await;

    // 2. Start Sigil server
    let (sigil_url, _runtime, token) = start_test_server().await;
    let client = Client::new(sigil_url, Some(token));

    // Register Echo provider and default agent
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

    // 3. Create Telegram adapter config
    let db_dir = tempfile::tempdir().unwrap();
    let db_path = db_dir.path().join("tg-adapter.db");

    let adapter_config = json!({
        "bot_token": "12345",
        "public_url": "http://localhost:8081",
        "path": "/telegram/webhook",
        "bind": "127.0.0.1:0", // Bind to dynamic port
        "agent": "default",
        "db_path": db_path,
    });

    let adapter = TelegramAdapter::from_config("tg-1".to_string(), adapter_config).unwrap();
    let adapter_arc = Arc::new(adapter);

    // 4. Run adapter in background
    let run_client = client.clone();
    let adapter_run_arc = adapter_arc.clone();
    tokio::spawn(async move {
        let _ = adapter_run_arc.run(run_client).await;
    });

    // Let the adapter start up and call setWebhook
    tokio::time::sleep(tokio::time::Duration::from_millis(150)).await;

    // Verify mocks on wiremock
    let received_requests = mock_server.received_requests().await;
    assert!(
        !received_requests.unwrap().is_empty(),
        "expected mock requests to be received"
    );
}
