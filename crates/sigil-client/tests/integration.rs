use sigil_client::{Client, CreateAgent, CreateProvider, CreateSession};

#[test]
fn sdk_exports_shared_protocol_types_without_server_dependency() {
    let client = Client::new("http://127.0.0.1:7878", Some("token".to_string()));
    assert_eq!(client.base_url(), "http://127.0.0.1:7878");
    assert_eq!(client.token(), Some("token"));

    let _agent = CreateAgent {
        id: Some("agent".to_string()),
        name: "Agent".to_string(),
        system_prompt: "Helpful".to_string(),
        provider_id: "provider".to_string(),
        model: "model".to_string(),
        tool_allowlist: Vec::new(),
        policy: serde_json::json!({}),
    };

    let _provider = CreateProvider {
        id: Some("provider".to_string()),
        kind: "echo".to_string(),
        base_url: None,
        model: Some("echo".to_string()),
        secret_ref: None,
        api_key: None,
    };

    let _session = CreateSession {
        agent_id: "agent".to_string(),
        title: Some("Session".to_string()),
        metadata: serde_json::json!({}),
    };
}
