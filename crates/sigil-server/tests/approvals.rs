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

struct EditTriggerProvider {
    file_path: String,
}

#[async_trait]
impl Provider for EditTriggerProvider {
    async fn complete(&self, call: ProviderCall) -> anyhow::Result<Message> {
        if call
            .messages
            .iter()
            .last()
            .map(|m| m.role == sigil_server::agent::Role::Tool)
            .unwrap_or(false)
        {
            return Ok(Message::assistant("done", Vec::new()));
        }
        Ok(Message::assistant(
            "editing file",
            vec![sigil_server::agent::ToolRequest {
                call_id: "call-edit-1".to_string(),
                name: "edit_file".to_string(),
                args: json!({
                    "path": self.file_path,
                    "old_text": "original text",
                    "new_text": "modified text"
                }),
            }],
        ))
    }

    async fn stream(
        &self,
        call: ProviderCall,
    ) -> anyhow::Result<BoxStream<'static, anyhow::Result<ProviderChunk>>> {
        if call
            .messages
            .iter()
            .last()
            .map(|m| m.role == sigil_server::agent::Role::Tool)
            .unwrap_or(false)
        {
            let chunk = ProviderChunk {
                delta: Some("done".to_string()),
                tool_call_delta: None,
                finish_reason: Some("stop".to_string()),
                usage: None,
            };
            return Ok(futures_util::stream::once(async move { Ok(chunk) }).boxed());
        }
        let chunk = ProviderChunk {
            delta: None,
            tool_call_delta: Some(sigil_server::ToolCallDelta {
                index: 0,
                id: Some("call-edit-1".to_string()),
                name: Some("edit_file".to_string()),
                arguments: Some(
                    json!({
                        "path": self.file_path,
                        "old_text": "original text",
                        "new_text": "modified text"
                    })
                    .to_string(),
                ),
            }),
            finish_reason: Some("tool_calls".to_string()),
            usage: None,
        };
        Ok(futures_util::stream::once(async move { Ok(chunk) }).boxed())
    }
}

struct ShellTriggerProvider {
    cmd: String,
}

#[async_trait]
impl Provider for ShellTriggerProvider {
    async fn complete(&self, call: ProviderCall) -> anyhow::Result<Message> {
        if call
            .messages
            .iter()
            .last()
            .map(|m| m.role == sigil_server::agent::Role::Tool)
            .unwrap_or(false)
        {
            return Ok(Message::assistant("done", Vec::new()));
        }
        Ok(Message::assistant(
            "running shell",
            vec![sigil_server::agent::ToolRequest {
                call_id: "call-shell-1".to_string(),
                name: "shell".to_string(),
                args: json!({
                    "cmd": self.cmd,
                }),
            }],
        ))
    }

    async fn stream(
        &self,
        call: ProviderCall,
    ) -> anyhow::Result<BoxStream<'static, anyhow::Result<ProviderChunk>>> {
        if call
            .messages
            .iter()
            .last()
            .map(|m| m.role == sigil_server::agent::Role::Tool)
            .unwrap_or(false)
        {
            let chunk = ProviderChunk {
                delta: Some("done".to_string()),
                tool_call_delta: None,
                finish_reason: Some("stop".to_string()),
                usage: None,
            };
            return Ok(futures_util::stream::once(async move { Ok(chunk) }).boxed());
        }
        let chunk = ProviderChunk {
            delta: None,
            tool_call_delta: Some(sigil_server::ToolCallDelta {
                index: 0,
                id: Some("call-shell-1".to_string()),
                name: Some("shell".to_string()),
                arguments: Some(
                    json!({
                        "cmd": self.cmd,
                    })
                    .to_string(),
                ),
            }),
            finish_reason: Some("tool_calls".to_string()),
            usage: None,
        };
        Ok(futures_util::stream::once(async move { Ok(chunk) }).boxed())
    }
}

struct ReadFileTriggerProvider {
    path: String,
}

#[async_trait]
impl Provider for ReadFileTriggerProvider {
    async fn complete(&self, call: ProviderCall) -> anyhow::Result<Message> {
        if call
            .messages
            .iter()
            .last()
            .map(|m| m.role == sigil_server::agent::Role::Tool)
            .unwrap_or(false)
        {
            return Ok(Message::assistant("done", Vec::new()));
        }
        Ok(Message::assistant(
            "reading file",
            vec![sigil_server::agent::ToolRequest {
                call_id: "call-read-1".to_string(),
                name: "read_file".to_string(),
                args: json!({
                    "path": self.path,
                }),
            }],
        ))
    }

    async fn stream(
        &self,
        call: ProviderCall,
    ) -> anyhow::Result<BoxStream<'static, anyhow::Result<ProviderChunk>>> {
        if call
            .messages
            .iter()
            .last()
            .map(|m| m.role == sigil_server::agent::Role::Tool)
            .unwrap_or(false)
        {
            let chunk = ProviderChunk {
                delta: Some("done".to_string()),
                tool_call_delta: None,
                finish_reason: Some("stop".to_string()),
                usage: None,
            };
            return Ok(futures_util::stream::once(async move { Ok(chunk) }).boxed());
        }
        let chunk = ProviderChunk {
            delta: None,
            tool_call_delta: Some(sigil_server::ToolCallDelta {
                index: 0,
                id: Some("call-read-1".to_string()),
                name: Some("read_file".to_string()),
                arguments: Some(
                    json!({
                        "path": self.path,
                    })
                    .to_string(),
                ),
            }),
            finish_reason: Some("tool_calls".to_string()),
            usage: None,
        };
        Ok(futures_util::stream::once(async move { Ok(chunk) }).boxed())
    }
}

struct DelayedStreamProvider;

#[async_trait]
impl Provider for DelayedStreamProvider {
    async fn complete(&self, _call: ProviderCall) -> anyhow::Result<Message> {
        Ok(Message::assistant("chunk 1chunk 2chunk 3", Vec::new()))
    }

    async fn stream(
        &self,
        _call: ProviderCall,
    ) -> anyhow::Result<BoxStream<'static, anyhow::Result<ProviderChunk>>> {
        let state = 0;
        let s = futures_util::stream::unfold(state, |state| async move {
            if state >= 3 {
                return None;
            }
            if state > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(150)).await;
            }
            let chunk = ProviderChunk {
                delta: Some(format!("chunk {}", state + 1)),
                tool_call_delta: None,
                finish_reason: if state == 2 {
                    Some("stop".to_string())
                } else {
                    None
                },
                usage: None,
            };
            Some((Ok(chunk), state + 1))
        });
        Ok(s.boxed())
    }
}

async fn start_test_server(
    file_path: &str,
    _approval_timeout_secs: u64,
) -> (String, Arc<Runtime>, String) {
    let store = Arc::new(Store::open_in_memory().unwrap());
    let token = store
        .mint_auth_token(Some("test-token".to_string()))
        .unwrap();
    let providers = Arc::new(ProviderRegistry::new());

    providers.insert(
        "edit-prov",
        Arc::new(EditTriggerProvider {
            file_path: file_path.to_string(),
        }),
    );
    providers.insert(
        "shell-prov-ls",
        Arc::new(ShellTriggerProvider {
            cmd: "ls -la".to_string(),
        }),
    );
    providers.insert(
        "shell-prov-other",
        Arc::new(ShellTriggerProvider {
            cmd: "whoami".to_string(),
        }),
    );
    providers.insert(
        "read-prov",
        Arc::new(ReadFileTriggerProvider {
            path: file_path.to_string(),
        }),
    );
    providers.insert("delayed-prov", Arc::new(DelayedStreamProvider));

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
async fn test_approvals_path_approved() {
    let temp_dir = tempfile::tempdir().unwrap();
    let test_file = temp_dir.path().join("file.txt");
    std::fs::write(&test_file, "original text").unwrap();
    let test_file_str = test_file.to_string_lossy().to_string();

    let (url, _runtime, token) = start_test_server(&test_file_str, 300).await;
    let client = Client::new(url, Some(token));

    client
        .create_agent(&CreateAgent {
            id: Some("edit-agent".to_string()),
            name: "Edit Agent".to_string(),
            system_prompt: "edit".to_string(),
            provider_id: "edit-prov".to_string(),
            model: "edit".to_string(),
            tool_allowlist: vec!["edit_file".to_string()],
            policy: json!({
                "allowed_paths": [temp_dir.path().to_path_buf()]
            }),
        })
        .await
        .unwrap();

    let mut stream = client.open_stream().await.unwrap();
    stream.subscribe("events", Some(0)).await.unwrap();
    let _sub = stream.next().await.unwrap().unwrap();

    // 1. Invoke agent
    stream
        .invoke(
            "edit-agent",
            Some("session-1".to_string()),
            "run",
            json!({}),
        )
        .await
        .unwrap();

    // Read events, expect ApprovalRequested
    let mut approval_id = String::new();
    while let Some(Ok(StreamMessage::Event { data, .. })) = stream.next().await {
        if data.kind == "approval_requested" {
            approval_id = data.payload["approval_id"].as_str().unwrap().to_string();
            break;
        }
    }

    assert!(!approval_id.is_empty());

    // Send Approve with session scope whitelisting
    stream
        .send(&sigil_client::Command::Approve {
            approval_id,
            scope: Some("session".to_string()),
            entry: None,
        })
        .await
        .unwrap();

    // Read events, expect ApprovalResolved (true) and tool_call_finished
    let mut approved = false;
    let mut tool_finished = false;
    let start_time = std::time::Instant::now();
    while start_time.elapsed() < std::time::Duration::from_secs(3) {
        if let Some(Ok(StreamMessage::Event { data, .. })) = stream.next().await {
            if data.kind == "approval_resolved" {
                approved = data.payload["approved"].as_bool() == Some(true);
            }
            if data.kind == "tool_call_finished" {
                tool_finished = true;
                break;
            }
        }
    }

    assert!(approved);
    assert!(tool_finished);

    // Verify file was actually edited
    let text = std::fs::read_to_string(&test_file).unwrap();
    assert_eq!(text, "modified text");

    // Reset file content for next invoke
    std::fs::write(&test_file, "original text").unwrap();

    // 2. Subsequent invoke in same session should execute without prompting (auto-approved)
    stream
        .invoke(
            "edit-agent",
            Some("session-1".to_string()),
            "run-2",
            json!({}),
        )
        .await
        .unwrap();

    let mut prompted = false;
    let mut second_tool_finished = false;
    let start_time = std::time::Instant::now();
    while start_time.elapsed() < std::time::Duration::from_secs(3) {
        if let Some(Ok(StreamMessage::Event { data, .. })) = stream.next().await {
            if data.kind == "approval_requested" {
                prompted = true;
            }
            if data.kind == "tool_call_finished" {
                second_tool_finished = true;
                break;
            }
        }
    }

    assert!(
        !prompted,
        "should not have prompted again in the same session!"
    );
    assert!(second_tool_finished);

    // Verify edited again
    let text2 = std::fs::read_to_string(&test_file).unwrap();
    assert_eq!(text2, "modified text");
}

#[tokio::test]
async fn test_approvals_path_rejected() {
    let temp_dir = tempfile::tempdir().unwrap();
    let test_file = temp_dir.path().join("file.txt");
    std::fs::write(&test_file, "original text").unwrap();
    let test_file_str = test_file.to_string_lossy().to_string();

    let (url, _runtime, token) = start_test_server(&test_file_str, 300).await;
    let client = Client::new(url, Some(token));

    client
        .create_agent(&CreateAgent {
            id: Some("edit-agent".to_string()),
            name: "Edit Agent".to_string(),
            system_prompt: "edit".to_string(),
            provider_id: "edit-prov".to_string(),
            model: "edit".to_string(),
            tool_allowlist: vec!["edit_file".to_string()],
            policy: json!({
                "allowed_paths": [temp_dir.path().to_path_buf()]
            }),
        })
        .await
        .unwrap();

    let mut stream = client.open_stream().await.unwrap();
    stream.subscribe("events", Some(0)).await.unwrap();
    let _sub = stream.next().await.unwrap().unwrap();

    stream
        .invoke(
            "edit-agent",
            Some("session-2".to_string()),
            "run",
            json!({}),
        )
        .await
        .unwrap();

    // Read events, expect ApprovalRequested
    let mut approval_id = String::new();
    while let Some(Ok(StreamMessage::Event { data, .. })) = stream.next().await {
        if data.kind == "approval_requested" {
            approval_id = data.payload["approval_id"].as_str().unwrap().to_string();
            break;
        }
    }

    // Send Reject
    stream
        .send(&sigil_client::Command::Reject { approval_id })
        .await
        .unwrap();

    // Read events, expect run_failed with "approval rejected"
    let mut run_failed = false;
    let start_time = std::time::Instant::now();
    while start_time.elapsed() < std::time::Duration::from_secs(3) {
        if let Some(Ok(StreamMessage::Event { data, .. })) = stream.next().await {
            if data.kind == "run_failed" {
                let err = data.payload["error"].as_str().unwrap_or("");
                if err.contains("approval rejected") {
                    run_failed = true;
                    break;
                }
            }
        }
    }

    assert!(run_failed);
}

#[tokio::test]
async fn test_approvals_path_timeout() {
    let temp_dir = tempfile::tempdir().unwrap();
    let test_file = temp_dir.path().join("file.txt");
    std::fs::write(&test_file, "original text").unwrap();
    let test_file_str = test_file.to_string_lossy().to_string();

    // Start with 1 second approval timeout
    let (url, _runtime, token) = start_test_server(&test_file_str, 1).await;
    let client = Client::new(url, Some(token));

    client
        .create_agent(&CreateAgent {
            id: Some("edit-agent".to_string()),
            name: "Edit Agent".to_string(),
            system_prompt: "edit".to_string(),
            provider_id: "edit-prov".to_string(),
            model: "edit".to_string(),
            tool_allowlist: vec!["edit_file".to_string()],
            policy: json!({
                "allowed_paths": [temp_dir.path().to_path_buf()],
                "approval_timeout_secs": 1
            }),
        })
        .await
        .unwrap();

    let mut stream = client.open_stream().await.unwrap();
    stream.subscribe("events", Some(0)).await.unwrap();
    let _sub = stream.next().await.unwrap().unwrap();

    stream
        .invoke(
            "edit-agent",
            Some("session-3".to_string()),
            "run",
            json!({}),
        )
        .await
        .unwrap();

    // Read events, expect run_failed with "approval rejected" (due to timeout) without sending any approve/reject commands
    let mut run_failed = false;
    let start_time = std::time::Instant::now();
    while start_time.elapsed() < std::time::Duration::from_secs(5) {
        if let Some(Ok(StreamMessage::Event { data, .. })) = stream.next().await {
            if data.kind == "run_failed" {
                let err = data.payload["error"].as_str().unwrap_or("");
                if err.contains("approval rejected") {
                    run_failed = true;
                    break;
                }
            }
        }
    }

    assert!(
        run_failed,
        "expected run to fail with approval rejected due to timeout!"
    );
}

#[tokio::test]
async fn test_whitelist_bash_approval() {
    let temp_dir = tempfile::tempdir().unwrap();
    let test_file = temp_dir.path().join("file.txt");
    std::fs::write(&test_file, "original text").unwrap();
    let test_file_str = test_file.to_string_lossy().to_string();

    let (url, runtime, token) = start_test_server(&test_file_str, 300).await;
    let client = Client::new(url, Some(token));

    // Create session record first to satisfy FOREIGN KEY constraint
    runtime
        .store()
        .upsert_session(&sigil_server::SessionRecord {
            id: "session-whitelist".to_string(),
            agent_id: "shell-agent-whitelist".to_string(),
            title: None,
            metadata: json!({}),
            created_at: "".to_string(),
            updated_at: "".to_string(),
        })
        .unwrap();

    // Whitelist "ls" for session-whitelist
    runtime
        .store()
        .upsert_session_policy(&sigil_server::store::SessionPolicy {
            session_id: "session-whitelist".to_string(),
            mode: "whitelist_bash".to_string(),
            payload: json!({ "commands": ["ls"] }),
            updated_at: "".to_string(),
        })
        .unwrap();

    client
        .create_agent(&CreateAgent {
            id: Some("shell-agent-whitelist".to_string()),
            name: "Shell Agent".to_string(),
            system_prompt: "run shell".to_string(),
            provider_id: "shell-prov-ls".to_string(),
            model: "shell".to_string(),
            tool_allowlist: vec!["shell".to_string()],
            policy: json!({
                "allowed_paths": [temp_dir.path().to_path_buf()],
                "shell_allowed": true
            }),
        })
        .await
        .unwrap();

    let mut stream = client.open_stream().await.unwrap();
    stream.subscribe("events", Some(0)).await.unwrap();
    let _sub = stream.next().await.unwrap().unwrap();

    // This command starts with "ls", so it is auto-approved by whitelist!
    stream
        .invoke(
            "shell-agent-whitelist",
            Some("session-whitelist".to_string()),
            "run",
            json!({}),
        )
        .await
        .unwrap();

    // Collect events and assert it finishes successfully without prompting for approval
    let mut prompted = false;
    let mut finished = false;
    let start_time = std::time::Instant::now();
    while start_time.elapsed() < std::time::Duration::from_secs(4) {
        if let Ok(Some(Ok(StreamMessage::Event { data, .. }))) =
            tokio::time::timeout(std::time::Duration::from_millis(500), stream.next()).await
        {
            println!(
                "test_whitelist_bash_approval EVENT: {} {:?}",
                data.kind, data.payload
            );
            if data.kind == "approval_requested" {
                prompted = true;
            }
            if data.kind == "run_finished" {
                finished = true;
                break;
            }
        }
    }

    assert!(
        !prompted,
        "should not have prompted since command was whitelisted!"
    );
    assert!(finished);

    // Now call a command NOT whitelisted: "whoami"
    client
        .create_agent(&CreateAgent {
            id: Some("shell-agent-other".to_string()),
            name: "Shell Agent Other".to_string(),
            system_prompt: "run shell other".to_string(),
            provider_id: "shell-prov-other".to_string(),
            model: "shell".to_string(),
            tool_allowlist: vec!["shell".to_string()],
            policy: json!({
                "allowed_paths": [temp_dir.path().to_path_buf()],
                "shell_allowed": true
            }),
        })
        .await
        .unwrap();

    // Create session record for session-other to satisfy FOREIGN KEY constraint
    runtime
        .store()
        .upsert_session(&sigil_server::SessionRecord {
            id: "session-other".to_string(),
            agent_id: "shell-agent-other".to_string(),
            title: None,
            metadata: json!({}),
            created_at: "".to_string(),
            updated_at: "".to_string(),
        })
        .unwrap();

    // Whitelist "ls" for session-other as well
    runtime
        .store()
        .upsert_session_policy(&sigil_server::store::SessionPolicy {
            session_id: "session-other".to_string(),
            mode: "whitelist_bash".to_string(),
            payload: json!({ "commands": ["ls"] }),
            updated_at: "".to_string(),
        })
        .unwrap();

    stream
        .invoke(
            "shell-agent-other",
            Some("session-other".to_string()),
            "run-other",
            json!({}),
        )
        .await
        .unwrap();

    let mut prompted_other = false;
    let start_time = std::time::Instant::now();
    while start_time.elapsed() < std::time::Duration::from_secs(3) {
        if let Ok(Some(Ok(StreamMessage::Event { data, .. }))) =
            tokio::time::timeout(std::time::Duration::from_millis(500), stream.next()).await
        {
            println!(
                "test_whitelist_bash_approval LOOP 2 EVENT: {} {:?}",
                data.kind, data.payload
            );
            if data.kind == "approval_requested" {
                prompted_other = true;
                break;
            }
        }
    }

    assert!(
        prompted_other,
        "should have prompted for non-whitelisted bash command!"
    );
}

#[tokio::test]
async fn test_manual_per_call_mode_escalation() {
    let temp_dir = tempfile::tempdir().unwrap();
    let test_file = temp_dir.path().join("file.txt");
    std::fs::write(&test_file, "original text").unwrap();
    let test_file_str = test_file.to_string_lossy().to_string();

    let (url, runtime, token) = start_test_server(&test_file_str, 300).await;
    let client = Client::new(url, Some(token));

    // Create session record first to satisfy FOREIGN KEY constraint
    runtime
        .store()
        .upsert_session(&sigil_server::SessionRecord {
            id: "session-manual".to_string(),
            agent_id: "read-agent".to_string(),
            title: None,
            metadata: json!({}),
            created_at: "".to_string(),
            updated_at: "".to_string(),
        })
        .unwrap();

    // Force manual_per_call mode for session-manual
    runtime
        .store()
        .upsert_session_policy(&sigil_server::store::SessionPolicy {
            session_id: "session-manual".to_string(),
            mode: "manual_per_call".to_string(),
            payload: json!({}),
            updated_at: "".to_string(),
        })
        .unwrap();

    // read_file is normally Low/None risk, but manual_per_call escalates it to High
    client
        .create_agent(&CreateAgent {
            id: Some("read-agent".to_string()),
            name: "Read Agent".to_string(),
            system_prompt: "read".to_string(),
            provider_id: "read-prov".to_string(),
            model: "read".to_string(),
            tool_allowlist: vec!["read_file".to_string()],
            policy: json!({
                "allowed_paths": [temp_dir.path().to_path_buf()]
            }),
        })
        .await
        .unwrap();

    let mut stream = client.open_stream().await.unwrap();
    stream.subscribe("events", Some(0)).await.unwrap();
    let _sub = stream.next().await.unwrap().unwrap();

    stream
        .invoke(
            "read-agent",
            Some("session-manual".to_string()),
            "run",
            json!({}),
        )
        .await
        .unwrap();

    // Read events, expect ApprovalRequested (escalated!)
    let mut approval_id = String::new();
    let mut risk_level = String::new();
    let start_time = std::time::Instant::now();
    while start_time.elapsed() < std::time::Duration::from_secs(3) {
        if let Some(Ok(StreamMessage::Event { data, .. })) = stream.next().await {
            if data.kind == "approval_requested" {
                approval_id = data.payload["approval_id"].as_str().unwrap().to_string();
                risk_level = data.payload["risk"].as_str().unwrap_or("").to_string();
                break;
            }
        }
    }

    assert!(
        !approval_id.is_empty(),
        "expected to prompt for approval due to escalation!"
    );
    assert_eq!(risk_level, "high");
}

#[tokio::test]
async fn test_risk_overrides_lifting() {
    let temp_dir = tempfile::tempdir().unwrap();
    let test_file = temp_dir.path().join("file.txt");
    std::fs::write(&test_file, "original text").unwrap();
    let test_file_str = test_file.to_string_lossy().to_string();

    let (url, _runtime, token) = start_test_server(&test_file_str, 300).await;
    let client = Client::new(url, Some(token));

    // Create agent with risk_overrides setting read_file to high!
    client
        .create_agent(&CreateAgent {
            id: Some("read-override-agent".to_string()),
            name: "Read Override Agent".to_string(),
            system_prompt: "read".to_string(),
            provider_id: "read-prov".to_string(),
            model: "read".to_string(),
            tool_allowlist: vec!["read_file".to_string()],
            policy: json!({
                "allowed_paths": [temp_dir.path().to_path_buf()],
                "risk_overrides": {
                    "read_file": "high"
                }
            }),
        })
        .await
        .unwrap();

    let mut stream = client.open_stream().await.unwrap();
    stream.subscribe("events", Some(0)).await.unwrap();
    let _sub = stream.next().await.unwrap().unwrap();

    stream
        .invoke(
            "read-override-agent",
            Some("session-override".to_string()),
            "run",
            json!({}),
        )
        .await
        .unwrap();

    // Expect ApprovalRequested because read_file was lifted to high risk!
    let mut approval_id = String::new();
    let mut risk_level = String::new();
    let start_time = std::time::Instant::now();
    while start_time.elapsed() < std::time::Duration::from_secs(3) {
        if let Some(Ok(StreamMessage::Event { data, .. })) = stream.next().await {
            if data.kind == "approval_requested" {
                approval_id = data.payload["approval_id"].as_str().unwrap().to_string();
                risk_level = data.payload["risk"].as_str().unwrap_or("").to_string();
                break;
            }
        }
    }

    assert!(
        !approval_id.is_empty(),
        "expected to prompt for approval due to risk override lifting!"
    );
    assert_eq!(risk_level, "high");
}

#[tokio::test]
async fn test_streaming_deltas_incremental_updates() {
    let temp_dir = tempfile::tempdir().unwrap();
    let test_file = temp_dir.path().join("file.txt");
    std::fs::write(&test_file, "original text").unwrap();
    let test_file_str = test_file.to_string_lossy().to_string();

    let (url, _runtime, token) = start_test_server(&test_file_str, 300).await;
    let client = Client::new(url, Some(token));

    client
        .create_agent(&CreateAgent {
            id: Some("delayed-agent".to_string()),
            name: "Delayed Agent".to_string(),
            system_prompt: "stream delayed".to_string(),
            provider_id: "delayed-prov".to_string(),
            model: "delayed".to_string(),
            tool_allowlist: vec![],
            policy: json!({}),
        })
        .await
        .unwrap();

    let mut stream = client.open_stream().await.unwrap();
    stream.subscribe("events", Some(0)).await.unwrap();
    let _sub = stream.next().await.unwrap().unwrap();

    let session_id = "session-stream-test".to_string();
    stream
        .invoke("delayed-agent", Some(session_id.clone()), "run", json!({}))
        .await
        .unwrap();

    // Track received deltas and check incremental db row content using the session turns endpoint
    let mut received_deltas = Vec::new();
    while let Some(Ok(StreamMessage::Event { data, .. })) = stream.next().await {
        if data.kind == "assistant_delta" {
            let chunk = data.payload["content"].as_str().unwrap().to_string();
            received_deltas.push(chunk);

            // Fetch current session turns and check incremental row content
            let turns = client.session_turns(&session_id).await.unwrap();
            assert_eq!(turns.len(), 2); // user turn + assistant turn
            let assistant_text = &turns[1].content;
            let expected_concatenated: String = received_deltas.concat();
            assert_eq!(
                assistant_text, &expected_concatenated,
                "DB turn content did not match incremental delta stream content!"
            );
        }
        if data.kind == "run_finished" {
            break;
        }
    }

    assert_eq!(received_deltas, vec!["chunk 1", "chunk 2", "chunk 3"]);
}
