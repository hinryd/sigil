use anyhow::Result;
use clap::Parser;
use sigil_adapter::{RunningAdapter, spawn_enabled, start_adapter};
use sigil_client::{Client, StreamMessage};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::sleep;

#[derive(Parser, Debug)]
#[command(name = "sigil-adapters", about = "Run all enabled sigil adapters")]
struct Args {
    #[arg(long, default_value = "http://127.0.0.1:7878", env = "SIGIL_URL")]
    url: String,
    #[arg(long, env = "SIGIL_TOKEN")]
    token: Option<String>,
    #[arg(long, env = "SIGIL_TOKEN_FILE")]
    token_file: Option<PathBuf>,
}

type RunningMap = Arc<Mutex<HashMap<String, RunningAdapter>>>;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();
    let token = args
        .token
        .or_else(|| read_token_file(args.token_file.as_deref()));
    let client = Client::new(args.url, token);

    let running: RunningMap = Arc::new(Mutex::new(HashMap::new()));
    let initial_adapters = spawn_enabled(&client).await?;
    {
        let mut map = running.lock().unwrap();
        for adapter in initial_adapters {
            tracing::info!(id = %adapter.id, kind = %adapter.kind, "adapter started");
            map.insert(adapter.id.clone(), adapter);
        }
    }

    if running.lock().unwrap().is_empty() {
        println!("no enabled adapters (will watch for adapter events)");
    }

    // Subscribe to adapter lifecycle events with resilient stream
    let mut stream = match client.open_stream().await {
        Ok(s) => s.into_resilient("events", 0).await,
        Err(e) => {
            tracing::warn!(?e, "ws connect failed, falling back to polling only");
            let running_clone = running.clone();
            let client_clone = client.clone();
            let poll_handle = tokio::spawn(async move {
                poll_loop(client_clone, running_clone).await;
            });
            tokio::signal::ctrl_c().await?;
            poll_handle.abort();
            return shutdown(running).await;
        }
    };

    // Subscribe to specific adapter event topics
    let _ = stream
        .send(&sigil_client::Command::Subscribe {
            id: None,
            topic: "events.kind.adapter_enabled".to_string(),
            after: None,
            level: None,
        })
        .await;

    let _ = stream
        .send(&sigil_client::Command::Subscribe {
            id: None,
            topic: "events.kind.adapter_disabled".to_string(),
            after: None,
            level: None,
        })
        .await;

    let running_poll = running.clone();
    let client_poll = client.clone();
    let poll_handle = tokio::spawn(async move {
        poll_loop(client_poll, running_poll).await;
    });

    loop {
        tokio::select! {
            message = stream.next() => {
                match message {
                    Some(Ok(StreamMessage::Event { data: event, .. })) => {
                        match event.kind.as_str() {
                            "adapter_enabled" => {
                                let id = event.payload["id"].as_str().unwrap_or("").to_string();
                                let kind = event.payload["kind"].as_str().unwrap_or("").to_string();
                                if !id.is_empty() {
                                    let already_running = {
                                        let map = running.lock().unwrap();
                                        map.contains_key(&id)
                                    };
                                    if !already_running {
                                        match start_adapter(&client, &id, &kind).await {
                                            Ok(adapter) => {
                                                tracing::info!(%id, %kind, "adapter started via event");
                                                let mut map = running.lock().unwrap();
                                                map.insert(id, adapter);
                                            }
                                            Err(e) => {
                                                tracing::warn!(%id, %kind, ?e, "failed to start adapter");
                                            }
                                        }
                                    }
                                }
                            }
                            "adapter_disabled" => {
                                let id = event.payload["id"].as_str().unwrap_or("").to_string();
                                let mut map = running.lock().unwrap();
                                if let Some(adapter) = map.remove(&id) {
                                    tracing::info!(%id, "adapter stopped via event");
                                    adapter.handle.abort();
                                }
                            }
                            _ => {}
                        }
                    }
                    Some(Ok(StreamMessage::Error { error })) => {
                        tracing::warn!(%error, "server error in adapter event stream");
                    }
                    Some(Ok(_)) => {}
                    Some(Err(e)) => {
                        tracing::warn!(?e, "event stream error");
                    }
                    None => break,
                }
            }
            _ = tokio::signal::ctrl_c() => {
                break;
            }
        }
    }

    poll_handle.abort();
    shutdown(running).await
}

async fn shutdown(running: RunningMap) -> Result<()> {
    let map = running.lock().unwrap();
    for (id, adapter) in map.iter() {
        tracing::info!(%id, "shutting down adapter");
        adapter.handle.abort();
    }
    Ok(())
}

async fn poll_loop(client: Client, running: RunningMap) {
    loop {
        sleep(Duration::from_secs(60)).await;
        let enabled_list: Vec<(String, String)> = match client.list_adapters().await {
            Ok(adapters) => adapters
                .into_iter()
                .filter(|a| a.enabled)
                .map(|a| (a.id.clone(), a.kind.clone()))
                .collect(),
            Err(e) => {
                tracing::warn!(?e, "poll: failed to list adapters");
                continue;
            }
        };

        // Determine which adapters to start and stop (under lock, do not await)
        let to_start: Vec<(String, String)> = {
            let map = running.lock().unwrap();
            enabled_list
                .iter()
                .filter(|(id, _)| !map.contains_key(id))
                .cloned()
                .collect()
        };
        let to_stop: Vec<String> = {
            let map = running.lock().unwrap();
            let enabled_ids: Vec<String> = enabled_list.iter().map(|(id, _)| id.clone()).collect();
            map.keys()
                .filter(|id| !enabled_ids.contains(id))
                .cloned()
                .collect()
        };

        // Stop adapters (no await needed for abort)
        for id in &to_stop {
            let mut map = running.lock().unwrap();
            if let Some(adapter) = map.remove(id) {
                tracing::info!(%id, "adapter stopped via poll");
                adapter.handle.abort();
            }
        }

        // Start adapters (async work outside lock)
        for (id, kind) in &to_start {
            match start_adapter(&client, id, kind).await {
                Ok(adapter) => {
                    tracing::info!(%id, %kind, "adapter started via poll");
                    let mut map = running.lock().unwrap();
                    map.insert(id.clone(), adapter);
                }
                Err(e) => {
                    tracing::warn!(%id, ?e, "poll: failed to start adapter");
                }
            }
        }
    }
}

fn default_token_path() -> PathBuf {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .map(|h| h.join(".sigil").join("token"))
        .unwrap_or_else(|| PathBuf::from(".sigil/token"))
}

fn read_token_file(explicit: Option<&std::path::Path>) -> Option<String> {
    let path = explicit
        .map(PathBuf::from)
        .unwrap_or_else(default_token_path);
    let value = std::fs::read_to_string(&path).ok()?;
    let trimmed = value.trim().to_string();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed)
    }
}
