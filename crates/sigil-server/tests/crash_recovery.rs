#![allow(unused_imports)]

use serde_json::json;
use sigil_server::{AgentEvent, Event, LogBus, ProviderRegistry, Runtime, Store, ToolRegistry};
use std::sync::Arc;
use tokio::sync::broadcast;

#[tokio::test]
async fn test_crash_recovery() {
    let store = Arc::new(Store::open_in_memory().unwrap());
    let providers = Arc::new(ProviderRegistry::new());
    let tools = Arc::new(ToolRegistry::with_defaults());
    let (bus, _) = broadcast::channel(1024);
    let log_bus = Arc::new(LogBus::new(1024));
    let runtime = Runtime::new(store.clone(), providers, tools, bus, log_bus);

    // 1. Manually insert run_started and assistant_message
    store
        .append_event(AgentEvent {
            run_id: "stale-run-1".to_string(),
            session_id: "sess-1".to_string(),
            agent_id: "agent-1".to_string(),
            parent_run_id: None,
            event: Event::RunStarted,
        })
        .unwrap();

    let assistant_ev = store
        .append_event(AgentEvent {
            run_id: "stale-run-1".to_string(),
            session_id: "sess-1".to_string(),
            agent_id: "agent-1".to_string(),
            parent_run_id: None,
            event: Event::AssistantMessage {
                content: "partially written text".to_string(),
            },
        })
        .unwrap();

    // 2. Call recover_interrupted
    runtime.recover_interrupted().unwrap();

    // 3. Verify that a run_failed event was appended
    let events = store.events_for_session("sess-1").unwrap();
    assert_eq!(events.len(), 3); // run_started, assistant_message, run_failed

    assert_eq!(events[2].kind, "run_failed");
    let error_text = events[2].payload["error"].as_str().unwrap_or("");
    assert_eq!(error_text, "interrupted by restart");

    // 4. Verify that the assistant_message payload has "interrupted": true merged
    let updated_assistant = &events[1];
    assert_eq!(updated_assistant.id, assistant_ev.id);
    assert_eq!(
        updated_assistant.payload["content"].as_str().unwrap(),
        "partially written text"
    );
    assert_eq!(
        updated_assistant.payload["interrupted"].as_bool(),
        Some(true)
    );
}
