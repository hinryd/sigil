#![allow(unused_imports)]

use serde_json::json;
use sigil_client::{Client, CreateAgent, CreateProvider, StreamMessage};
use sigil_server::{AgentEvent, Event, LogBus, ProviderRegistry, Runtime, Store, ToolRegistry};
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
async fn test_ws_replay() {
    let (url, runtime, token) = start_test_server().await;
    let client = Client::new(url, Some(token));

    // Append 3 events first directly to the store
    let store = runtime.store();
    for i in 1..=3 {
        store
            .append_event(AgentEvent {
                run_id: format!("run-{i}"),
                session_id: "sess-1".to_string(),
                agent_id: "agent-1".to_string(),
                parent_run_id: None,
                event: Event::UserMessage {
                    content: format!("msg {i}"),
                },
            })
            .unwrap();
    }

    // Connect WebSocket and subscribe with after: 0
    let mut stream = client.open_stream().await.unwrap();
    stream.subscribe("events", Some(0)).await.unwrap();

    // 1. We should receive the 3 replayed events in order (id: 1, 2, 3)
    for i in 1..=3 {
        let ev = stream.next().await.unwrap().unwrap();
        match ev {
            StreamMessage::Event { data, .. } => {
                assert_eq!(data.id, i as i64);
                assert_eq!(data.run_id, format!("run-{i}"));
            }
            other => panic!("expected event, got {:?}", other),
        }
    }

    // 2. Subscribed message
    let sub_msg = stream.next().await.unwrap().unwrap();
    match sub_msg {
        StreamMessage::Subscribed {
            topic,
            delivered_after,
            ..
        } => {
            assert_eq!(topic, "events");
            assert_eq!(delivered_after, Some(3));
        }
        other => panic!("expected subscribed, got {:?}", other),
    }

    // 3. Append a new event (live event), assert we receive it (id: 4) without duplicates
    runtime
        .sink()
        .emit(AgentEvent {
            run_id: "run-live".to_string(),
            session_id: "sess-1".to_string(),
            agent_id: "agent-1".to_string(),
            parent_run_id: None,
            event: Event::UserMessage {
                content: "live msg".to_string(),
            },
        })
        .await
        .unwrap();

    let live_ev = stream.next().await.unwrap().unwrap();
    match live_ev {
        StreamMessage::Event { data, .. } => {
            assert_eq!(data.id, 4);
            assert_eq!(data.run_id, "run-live");
        }
        other => panic!("expected live event, got {:?}", other),
    }
}
