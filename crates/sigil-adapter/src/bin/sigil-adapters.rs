use anyhow::Result;
use clap::Parser;
use sigil_adapter::spawn_enabled;
use sigil_client::Client;
use std::path::PathBuf;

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

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();
    let token = args.token.or_else(|| read_token_file(args.token_file.as_deref()));
    let client = Client::new(args.url, token);

    let running = spawn_enabled(&client).await?;
    if running.is_empty() {
        println!("no enabled adapters");
        return Ok(());
    }
    for adapter in &running {
        println!("running adapter id={} kind={}", adapter.id, adapter.kind);
    }

    tokio::signal::ctrl_c().await?;
    for adapter in running {
        adapter.handle.abort();
    }
    Ok(())
}

fn default_token_path() -> PathBuf {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .map(|h| h.join(".sigil").join("token"))
        .unwrap_or_else(|| PathBuf::from(".sigil/token"))
}

fn read_token_file(explicit: Option<&std::path::Path>) -> Option<String> {
    let path = explicit.map(PathBuf::from).unwrap_or_else(default_token_path);
    let value = std::fs::read_to_string(&path).ok()?;
    let trimmed = value.trim().to_string();
    if trimmed.is_empty() { None } else { Some(trimmed) }
}
