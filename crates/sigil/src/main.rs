use anyhow::{Result, anyhow};
use clap::{Parser, Subcommand};
use serde_json::json;
use sigil_client::{
    Client, CreateAdapter, CreateAgent, CreateProvider, CreateSession, UpdateAgent, UpdateProvider,
};
use std::path::PathBuf;

#[derive(Parser, Debug)]
#[command(name = "sigil", version, about = "Sigil agent runtime + thin client")]
struct Cli {
    /// Server URL (used by all non-serve commands).
    #[arg(
        long,
        default_value = "http://127.0.0.1:7878",
        env = "SIGIL_URL",
        global = true
    )]
    url: String,

    /// Bearer token for the server.
    #[arg(long, env = "SIGIL_TOKEN", global = true)]
    token: Option<String>,

    /// Path to the local token file (used as fallback if --token is not set).
    #[arg(long, env = "SIGIL_TOKEN_FILE", global = true)]
    token_file: Option<PathBuf>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Run sigil-server in-process.
    Serve(ServeArgs),
    /// Send a message to an agent and stream events until the run finishes.
    Invoke {
        #[arg(long, default_value = "default")]
        agent: String,
        #[arg(long)]
        session: Option<String>,
        message: String,
    },
    /// Health check.
    Health,
    /// Auth token management.
    Token {
        #[command(subcommand)]
        action: TokenAction,
    },
    /// Agent management.
    Agent {
        #[command(subcommand)]
        action: AgentAction,
    },
    /// Provider management.
    Provider {
        #[command(subcommand)]
        action: ProviderAction,
    },
    /// Adapter management.
    Adapter {
        #[command(subcommand)]
        action: AdapterAction,
    },
    /// Session management.
    Session {
        #[command(subcommand)]
        action: SessionAction,
    },
    /// Tail server tracing logs.
    Logs {
        #[arg(long, default_value = "INFO")]
        level: String,
    },
    /// Replay raw events.
    Events {
        #[arg(long, default_value_t = 0)]
        after: i64,
        #[arg(long, default_value_t = 100)]
        limit: usize,
    },
    /// Approve a pending tool call request.
    Approve {
        approval_id: String,
        #[arg(long)]
        scope: Option<String>,
        #[arg(long)]
        entry: Option<String>,
    },
    /// Reject a pending tool call request.
    Reject { approval_id: String },
    /// Database store operations.
    Store {
        #[command(subcommand)]
        action: StoreAction,
    },
}

#[derive(Subcommand, Debug)]
enum StoreAction {
    /// Backup the database to a file.
    Backup { path: PathBuf },
    /// Vacuum (compact) the database.
    Vacuum,
    /// Set a configuration setting.
    Set { key: String, value: String },
    /// Get a configuration setting.
    Get { key: String },
}

#[derive(Parser, Debug)]
struct ServeArgs {
    #[arg(long, default_value = "127.0.0.1:7878")]
    bind: String,
    #[arg(long, default_value_os_t = default_db_path())]
    db: PathBuf,
    /// Skip auto-mint of the first token on a fresh database.
    #[arg(long)]
    no_bootstrap_token: bool,
    /// Where to write the bootstrap token. Defaults to ~/.sigil/token.
    #[arg(long, default_value_os_t = default_token_path())]
    token_file: PathBuf,
}

#[derive(Subcommand, Debug)]
enum TokenAction {
    /// Mint a new bearer token.
    Mint {
        #[arg(long)]
        label: Option<String>,
    },
    /// List existing tokens (preview only).
    List,
    /// Revoke a token by its preview (e.g. sk_abc...wxyz) or full value.
    Revoke { preview: String },
}

#[derive(Subcommand, Debug)]
enum AgentAction {
    List,
    Get {
        id: String,
    },
    Create {
        #[arg(long)]
        id: Option<String>,
        #[arg(long)]
        name: String,
        #[arg(long)]
        provider: String,
        #[arg(long)]
        model: String,
        #[arg(long, default_value = "You are a helpful assistant.")]
        system: String,
        #[arg(long, value_delimiter = ',')]
        tools: Vec<String>,
    },
    Update {
        id: String,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        provider: Option<String>,
        #[arg(long)]
        model: Option<String>,
        #[arg(long)]
        system: Option<String>,
        #[arg(long, value_delimiter = ',')]
        tools: Option<Vec<String>>,
    },
    Delete {
        id: String,
    },
}

#[derive(Subcommand, Debug)]
enum ProviderAction {
    List,
    Get {
        id: String,
    },
    Create {
        #[arg(long)]
        id: Option<String>,
        #[arg(long)]
        kind: String,
        #[arg(long)]
        base_url: Option<String>,
        #[arg(long)]
        model: Option<String>,
        #[arg(long)]
        secret_ref: Option<String>,
        #[arg(long)]
        api_key: Option<String>,
    },
    Update {
        id: String,
        #[arg(long)]
        kind: Option<String>,
        #[arg(long)]
        base_url: Option<String>,
        #[arg(long)]
        model: Option<String>,
        #[arg(long)]
        secret_ref: Option<String>,
        #[arg(long)]
        api_key: Option<String>,
        #[arg(long)]
        clear_api_key: bool,
    },
    Delete {
        id: String,
    },
}

#[derive(Subcommand, Debug)]
enum AdapterAction {
    List,
    /// Show adapter config (secrets masked unless --reveal is set).
    Config {
        id: String,
        #[arg(long)]
        reveal: bool,
    },
    /// Configure and register an adapter.
    Setup {
        #[command(subcommand)]
        kind: AdapterKind,
    },
    Enable {
        id: String,
    },
    Disable {
        id: String,
    },
    Delete {
        id: String,
    },
}

#[derive(Subcommand, Debug)]
enum AdapterKind {
    Telegram {
        #[arg(long, default_value = "telegram")]
        id: String,
        #[arg(long)]
        bot_token: String,
        #[arg(long)]
        public_url: String,
        #[arg(long, default_value = "/telegram/webhook")]
        path: String,
        #[arg(long, default_value = "0.0.0.0:8081")]
        bind: String,
        #[arg(long)]
        webhook_secret: Option<String>,
        #[arg(long)]
        user_id: Option<i64>,
        #[arg(long, default_value = "default")]
        agent: String,
        #[arg(long, action = clap::ArgAction::Set, default_value_t = true)]
        enabled: bool,
    },
    Discord {
        #[arg(long, default_value = "discord")]
        id: String,
        #[arg(long)]
        bot_token: String,
        #[arg(long, default_value = "default")]
        agent: String,
        #[arg(long, action = clap::ArgAction::Set, default_value_t = false)]
        enabled: bool,
    },
}

#[derive(Subcommand, Debug)]
enum SessionAction {
    List,
    Create {
        #[arg(long)]
        agent: String,
        #[arg(long)]
        title: Option<String>,
    },
    Turns {
        id: String,
    },
    Events {
        id: String,
    },
    Delete {
        id: String,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    if let Command::Serve(args) = &cli.command {
        return serve(args).await;
    }

    init_tracing();
    let token = cli
        .token
        .clone()
        .or_else(|| read_token_file(cli.token_file.as_deref()));
    let client = Client::new(cli.url.clone(), token);

    match cli.command {
        Command::Serve(_) => unreachable!(),
        Command::Invoke {
            agent,
            session,
            message,
        } => invoke(&client, &agent, session.as_deref(), &message).await,
        Command::Health => {
            println!("{}", client.health().await?);
            Ok(())
        }
        Command::Token { action } => token_cmd(&client, action).await,
        Command::Agent { action } => agent_cmd(&client, action).await,
        Command::Provider { action } => provider_cmd(&client, action).await,
        Command::Adapter { action } => adapter_cmd(&client, action).await,
        Command::Logs { level } => logs_cmd(&client, &level).await,
        Command::Session { action } => session_cmd(&client, action).await,
        Command::Events { after, limit } => print_json(&client.events(after, limit).await?),
        Command::Store { action } => store_cmd(&client, action).await,
        Command::Approve {
            approval_id,
            scope,
            entry,
        } => approve_cmd(&client, approval_id, scope, entry).await,
        Command::Reject { approval_id } => reject_cmd(&client, approval_id).await,
    }
}

async fn serve(args: &ServeArgs) -> Result<()> {
    use sigil_server::{
        DefaultBootstrap, LogBus, LogLayer, ProviderRegistry, Runtime, Store, ToolRegistry,
        bootstrap_defaults,
    };
    use std::sync::Arc;
    use tokio::sync::broadcast;
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;

    let log_bus = Arc::new(LogBus::new(2048));
    let _ = tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info,sigil_server=debug")),
        )
        .with(tracing_subscriber::fmt::layer())
        .with(LogLayer::new(log_bus.clone()))
        .try_init();

    let store = Arc::new(Store::open(&args.db)?);
    let providers = Arc::new(ProviderRegistry::new());
    let tools = Arc::new(ToolRegistry::with_defaults());
    let (bus, _) = broadcast::channel(1024);
    let runtime = Arc::new(Runtime::new(store.clone(), providers, tools, bus, log_bus));

    bootstrap_defaults(&runtime, &DefaultBootstrap::default())?;

    if !args.no_bootstrap_token && store.count_auth_tokens()? == 0 {
        let token = store.mint_auth_token(Some("bootstrap".to_string()))?;
        write_token_file(&args.token_file, &token.token)?;
        println!("==============================================");
        println!(
            "first-run token (also written to {}):",
            args.token_file.display()
        );
        println!("  {}", token.token);
        println!("==============================================");
    }

    let addr: std::net::SocketAddr = args.bind.parse()?;
    println!("sigil listening on http://{addr}  db={}", args.db.display());

    let serve_fut = sigil_server::serve(runtime, addr);
    tokio::select! {
        result = serve_fut => result,
        _ = tokio::signal::ctrl_c() => {
            println!("\nshutting down");
            Ok(())
        }
    }
}

async fn invoke(client: &Client, agent: &str, session: Option<&str>, message: &str) -> Result<()> {
    use sigil_client::StreamMessage;

    let mut stream = client.open_stream().await?;
    let topic = match session {
        Some(id) => format!("events.session.{id}"),
        None => "events".to_string(),
    };
    stream.subscribe(topic, None).await?;
    stream
        .invoke(agent, session.map(|s| s.to_string()), message, json!({}))
        .await?;

    let mut our_run_id: Option<String> = None;
    let mut in_delta = false;
    while let Some(message) = stream.next().await {
        let message = message?;
        match message {
            StreamMessage::Subscribed { .. }
            | StreamMessage::Unsubscribed { .. }
            | StreamMessage::Lagged { .. } => {}
            StreamMessage::Error { error } => return Err(anyhow!("server error: {error}")),
            StreamMessage::Log { .. } => {}
            StreamMessage::Event { data: event, .. } => {
                if our_run_id.is_none() && event.kind == "agent_invoked" {
                    our_run_id = Some(event.run_id.clone());
                }
                if let Some(rid) = our_run_id.as_deref()
                    && event.run_id != rid
                {
                    continue;
                }

                if in_delta && event.kind != "assistant_delta" {
                    println!();
                    in_delta = false;
                }

                match event.kind.as_str() {
                    "user_message" => {
                        let content = event.payload["content"].as_str().unwrap_or("");
                        println!("[user_message] {}", content);
                    }
                    "assistant_delta" => {
                        let content = event.payload["content"].as_str().unwrap_or("");
                        print!("{}", content);
                        use std::io::Write;
                        let _ = std::io::stdout().flush();
                        in_delta = true;
                    }
                    "assistant_message" => {
                        // Skip printing as it is handled by assistant_delta
                    }
                    "tool_call_started" => {
                        let name = event.payload["name"].as_str().unwrap_or("");
                        println!("[tool:{name}] {}", event.payload["args"]);
                    }
                    "tool_call_finished" => {
                        let name = event.payload["name"].as_str().unwrap_or("");
                        let output = event.payload["output"].as_str().unwrap_or("");
                        println!("[tool:{name} done] {output}");
                    }
                    "tool_call_failed" => {
                        let name = event.payload["name"].as_str().unwrap_or("");
                        let err = event.payload["error"].as_str().unwrap_or("");
                        println!("[tool:{name} failed] {err}");
                    }
                    "run_finished" => return Ok(()),
                    "run_failed" => {
                        let err = event.payload["error"].as_str().unwrap_or("");
                        return Err(anyhow!("run failed: {err}"));
                    }
                    _ => {}
                }
            }
        }
    }
    Ok(())
}

async fn logs_cmd(client: &Client, level: &str) -> Result<()> {
    use sigil_client::StreamMessage;
    let mut stream = client.open_stream().await?;
    stream.subscribe_logs(level).await?;
    while let Some(message) = stream.next().await {
        match message? {
            StreamMessage::Log { data, .. } => {
                let fields = if data.fields.is_empty() {
                    String::new()
                } else {
                    format!(
                        " {}",
                        serde_json::to_string(&data.fields).unwrap_or_default()
                    )
                };
                println!(
                    "{} {} {} {}{}",
                    data.created_at, data.level, data.target, data.message, fields
                );
            }
            StreamMessage::Error { error } => return Err(anyhow!("server error: {error}")),
            _ => {}
        }
    }
    Ok(())
}

async fn token_cmd(client: &Client, action: TokenAction) -> Result<()> {
    match action {
        TokenAction::Mint { label } => {
            let token = client.mint_token(label).await?;
            print_json(&token)
        }
        TokenAction::List => print_json(&client.list_tokens().await?),
        TokenAction::Revoke { preview } => {
            client.revoke_token(&preview).await?;
            println!("revoked");
            Ok(())
        }
    }
}

async fn agent_cmd(client: &Client, action: AgentAction) -> Result<()> {
    match action {
        AgentAction::List => print_json(&client.list_agents().await?),
        AgentAction::Get { id } => {
            let agents = client.list_agents().await?;
            match agents.into_iter().find(|a| a.id == id) {
                Some(a) => print_json(&a),
                None => Err(anyhow!("agent not found: {id}")),
            }
        }
        AgentAction::Create {
            id,
            name,
            provider,
            model,
            system,
            tools,
        } => {
            let agent = client
                .create_agent(&CreateAgent {
                    id,
                    name,
                    system_prompt: system,
                    provider_id: provider,
                    model,
                    tool_allowlist: tools,
                    policy: json!({}),
                })
                .await?;
            print_json(&agent)
        }
        AgentAction::Update {
            id,
            name,
            provider,
            model,
            system,
            tools,
        } => {
            let agent = client
                .update_agent(
                    &id,
                    &UpdateAgent {
                        name,
                        system_prompt: system,
                        provider_id: provider,
                        model,
                        tool_allowlist: tools,
                        policy: None,
                    },
                )
                .await?;
            print_json(&agent)
        }
        AgentAction::Delete { id } => {
            client.delete_agent(&id).await?;
            println!("deleted");
            Ok(())
        }
    }
}

async fn provider_cmd(client: &Client, action: ProviderAction) -> Result<()> {
    match action {
        ProviderAction::List => print_json(&client.list_providers().await?),
        ProviderAction::Get { id } => {
            let providers = client.list_providers().await?;
            match providers.into_iter().find(|p| p.id == id) {
                Some(p) => print_json(&p),
                None => Err(anyhow!("provider not found: {id}")),
            }
        }
        ProviderAction::Create {
            id,
            kind,
            base_url,
            model,
            secret_ref,
            api_key,
        } => {
            let provider = client
                .create_provider(&CreateProvider {
                    id,
                    kind,
                    base_url,
                    model,
                    secret_ref,
                    api_key,
                })
                .await?;
            print_json(&provider)
        }
        ProviderAction::Update {
            id,
            kind,
            base_url,
            model,
            secret_ref,
            api_key,
            clear_api_key,
        } => {
            let provider = client
                .update_provider(
                    &id,
                    &UpdateProvider {
                        kind,
                        base_url,
                        model,
                        secret_ref,
                        api_key,
                        clear_api_key,
                    },
                )
                .await?;
            print_json(&provider)
        }
        ProviderAction::Delete { id } => {
            client.delete_provider(&id).await?;
            println!("deleted");
            Ok(())
        }
    }
}

async fn adapter_cmd(client: &Client, action: AdapterAction) -> Result<()> {
    match action {
        AdapterAction::List => print_json(&client.list_adapters().await?),
        AdapterAction::Config { id, reveal } => {
            print_json(&client.adapter_config(&id, reveal).await?)
        }
        AdapterAction::Setup { kind } => {
            let (id, adapter_kind, enabled, config) = match kind {
                AdapterKind::Telegram {
                    id,
                    bot_token,
                    public_url,
                    path,
                    bind,
                    webhook_secret,
                    user_id,
                    agent,
                    enabled,
                } => (
                    id,
                    "telegram".to_string(),
                    enabled,
                    json!({
                        "bot_token": bot_token,
                        "public_url": public_url,
                        "path": path,
                        "bind": bind,
                        "webhook_secret": webhook_secret,
                        "user_id": user_id,
                        "agent": agent,
                    }),
                ),
                AdapterKind::Discord {
                    id,
                    bot_token,
                    agent,
                    enabled,
                } => (
                    id,
                    "discord".to_string(),
                    enabled,
                    json!({ "bot_token": bot_token, "agent": agent }),
                ),
            };
            let view = client
                .create_adapter(&CreateAdapter {
                    id: Some(id),
                    kind: adapter_kind,
                    enabled,
                    config,
                })
                .await?;
            print_json(&view)
        }
        AdapterAction::Enable { id } => print_json(&client.enable_adapter(&id).await?),
        AdapterAction::Disable { id } => print_json(&client.disable_adapter(&id).await?),
        AdapterAction::Delete { id } => {
            client.delete_adapter(&id).await?;
            println!("deleted");
            Ok(())
        }
    }
}

async fn session_cmd(client: &Client, action: SessionAction) -> Result<()> {
    match action {
        SessionAction::List => print_json(&client.list_sessions().await?),
        SessionAction::Create { agent, title } => {
            let session = client
                .create_session(&CreateSession {
                    agent_id: agent,
                    title,
                    metadata: json!({}),
                })
                .await?;
            print_json(&session)
        }
        SessionAction::Turns { id } => print_json(&client.session_turns(&id).await?),
        SessionAction::Events { id } => print_json(&client.session_events(&id).await?),
        SessionAction::Delete { id } => {
            client.delete_session(&id).await?;
            println!("deleted");
            Ok(())
        }
    }
}

fn print_json<T: serde::Serialize>(value: &T) -> Result<()> {
    println!("{}", serde_json::to_string_pretty(value)?);
    Ok(())
}

fn init_tracing() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .try_init();
}

fn home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME").map(PathBuf::from)
}

fn default_db_path() -> PathBuf {
    home_dir()
        .map(|h| h.join(".sigil").join("sigil.db"))
        .unwrap_or_else(|| PathBuf::from(".sigil/sigil.db"))
}

fn default_token_path() -> PathBuf {
    home_dir()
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

fn write_token_file(path: &std::path::Path, token: &str) -> Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(path, token)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut perms = std::fs::metadata(path)?.permissions();
        perms.set_mode(0o600);
        std::fs::set_permissions(path, perms)?;
    }
    Ok(())
}

async fn store_cmd(client: &Client, action: StoreAction) -> Result<()> {
    match action {
        StoreAction::Backup { path } => {
            client.store_backup(&path.display().to_string()).await?;
            println!("database backed up to {}", path.display());
            Ok(())
        }
        StoreAction::Vacuum => {
            client.store_vacuum().await?;
            println!("database vacuumed");
            Ok(())
        }
        StoreAction::Set { key, value } => {
            client.set_setting(&key, &value).await?;
            println!("setting {key} = {value}");
            Ok(())
        }
        StoreAction::Get { key } => {
            match client.get_setting(&key).await? {
                Some(value) => println!("{value}"),
                None => println!("(not set)"),
            }
            Ok(())
        }
    }
}

async fn approve_cmd(
    client: &Client,
    approval_id: String,
    scope: Option<String>,
    entry: Option<String>,
) -> Result<()> {
    let mut stream = client.open_stream().await?;
    stream
        .send(&sigil_client::Command::Approve {
            approval_id,
            scope,
            entry,
        })
        .await?;
    println!("sent approval");
    Ok(())
}

async fn reject_cmd(client: &Client, approval_id: String) -> Result<()> {
    let mut stream = client.open_stream().await?;
    stream
        .send(&sigil_client::Command::Reject { approval_id })
        .await?;
    println!("sent rejection");
    Ok(())
}
