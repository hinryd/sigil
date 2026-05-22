use sigil_client::Client;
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
async fn test_auth() {
    let (url, _runtime, token) = start_test_server().await;

    // 1. Without token: returns unauthorized
    let client_no_token = Client::new(&url, None);
    let err_res = client_no_token.list_agents().await;
    assert!(err_res.is_err());
    let err_msg = err_res.unwrap_err().to_string();
    assert!(
        err_msg.contains("http 401") || err_msg.contains("UNAUTHORIZED"),
        "expected 401 unauthorized, got: {err_msg}"
    );

    // 2. With valid token: works
    let client_valid = Client::new(&url, Some(token.clone()));
    let agents = client_valid.list_agents().await;
    assert!(agents.is_ok());

    // 3. Revoked token: returns 401
    // Mint a second token so that total token count remains > 0 and auth is still required when we revoke the first one
    let _another_token = client_valid
        .mint_token(Some("another".to_string()))
        .await
        .unwrap();

    let summaries = client_valid.list_tokens().await.unwrap();
    // Revoke the first token
    let first_preview = &summaries[0].preview;
    client_valid.revoke_token(first_preview).await.unwrap();

    let err_res2 = client_valid.list_agents().await;
    assert!(err_res2.is_err());
    assert!(err_res2.unwrap_err().to_string().contains("http 401"));
}
