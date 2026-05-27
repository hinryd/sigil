use anyhow::{Result, anyhow};
use clap::{Parser, Subcommand};
use serde_json::json;
use sigil_client::{
    Client, CreateAdapter, CreateAgent, CreateProvider, CreateSession, UpdateAgent, UpdateProvider,
};
use std::io::{self, Write};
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
    /// Interactive local model REPL using an OpenRouter-compatible provider.
    Repl(ReplArgs),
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

#[derive(Parser, Debug)]
struct ReplArgs {
    #[arg(long, default_value = "openrouter")]
    provider_id: String,
    #[arg(long, default_value = "openrouter-free")]
    agent_id: String,
    #[arg(long, default_value = "OpenRouter Free")]
    name: String,
    #[arg(long, default_value = "openrouter/free")]
    model: String,
    #[arg(long, default_value = "https://openrouter.ai/api/v1")]
    base_url: String,
    #[arg(long, env = "OPENROUTER_API_KEY")]
    api_key: Option<String>,
    #[arg(long, default_value = "You are a concise, helpful assistant.")]
    system: String,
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
    #[arg(long, default_value_os_t = sigil_server::default_db_path())]
    db: PathBuf,
    /// Mint a bootstrap token on a fresh database. Off by default for the local MVP.
    #[arg(long)]
    bootstrap_token: bool,
    /// Legacy no-op compatibility flag; local MVP defaults to no bootstrap token.
    #[arg(long, hide = true)]
    no_bootstrap_token: bool,
    /// Where to write the bootstrap token. Defaults to ~/.sigil/token.
    #[arg(long, default_value_os_t = sigil_server::default_token_path())]
    token_file: PathBuf,
}

#[derive(Subcommand, Debug)]
enum TokenAction {
    /// Mint a new bearer token.
    Mint {
        #[arg(long)]
        label: Option<String>,
        #[arg(long, value_delimiter = ',')]
        scopes: Vec<String>,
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
        Command::Repl(args) => repl(&client, args).await,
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
    let addr: std::net::SocketAddr = args.bind.parse()?;
    sigil_server::run_server(sigil_server::ServerConfig {
        host: addr.ip(),
        port: addr.port(),
        db_path: args.db.clone(),
        token_file: args.token_file.clone(),
        bootstrap_token: args.bootstrap_token && !args.no_bootstrap_token,
    })
    .await
}

async fn invoke(client: &Client, agent: &str, session: Option<&str>, message: &str) -> Result<()> {
    let mut stream = client
        .stream_chat(sigil_client::ChatStreamParams {
            agent_id: agent.to_string(),
            session_id: session.map(str::to_string),
            message: message.to_string(),
            metadata: json!({}),
        })
        .await?;

    let mut printed = false;
    while let Some(next) = stream.next_event().await {
        let event = next?;
        match event.kind.as_str() {
            "assistant_delta" => {
                let content = event.payload["content"].as_str().unwrap_or("");
                print!("{content}");
                io::stdout().flush()?;
                printed = true;
            }
            "assistant_message" if !printed => {
                let content = event.payload["content"].as_str().unwrap_or("");
                if !content.is_empty() {
                    print!("{content}");
                    io::stdout().flush()?;
                    printed = true;
                }
            }
            "run_finished" => {
                if printed {
                    println!();
                }
                return Ok(());
            }
            "run_failed" => {
                let err = event.payload["error"].as_str().unwrap_or("run failed");
                return Err(anyhow!("run failed: {err}"));
            }
            _ => {}
        }
    }

    Err(anyhow!("stream ended before run finished"))
}

async fn repl(client: &Client, args: ReplArgs) -> Result<()> {
    client.health().await?;
    ensure_repl_provider(client, &args).await?;
    ensure_repl_agent(client, &args).await?;

    println!("Sigil REPL");
    println!(
        "agent: {}  provider: {}  model: {}",
        args.agent_id, args.provider_id, args.model
    );
    println!("commands: /exit, /quit, /session, /clear, /help");

    let mut session_id: Option<String> = None;
    loop {
        let input = prompt_line("sigil> ")?;
        let message = input.trim();
        if message.is_empty() {
            continue;
        }
        match message {
            "/exit" | "/quit" => break,
            "/help" => {
                println!("/exit or /quit  leave the REPL");
                println!("/session        print the current session id");
                println!("/clear          start a new session");
                println!("anything else   send a message to the model");
                continue;
            }
            "/session" => {
                println!("session: {}", session_id.as_deref().unwrap_or("<new>"));
                continue;
            }
            "/clear" => {
                session_id = None;
                println!("started a new session");
                continue;
            }
            _ => {}
        }

        match repl_turn(client, &args.agent_id, session_id.as_deref(), message).await {
            Ok(next_session_id) => session_id = Some(next_session_id),
            Err(error) => eprintln!("error: {error:#}"),
        }
    }

    Ok(())
}

async fn ensure_repl_provider(client: &Client, args: &ReplArgs) -> Result<()> {
    let existing = client.get_provider(&args.provider_id).await.ok();
    let needs_key = existing
        .as_ref()
        .map(|provider| !provider.has_api_key)
        .unwrap_or(true);
    let api_key = match &args.api_key {
        Some(key) if !key.trim().is_empty() => Some(key.trim().to_string()),
        _ if needs_key => {
            let entered = prompt_line("OpenRouter API key: ")?;
            let key = entered.trim().to_string();
            if key.is_empty() {
                return Err(anyhow!("OpenRouter API key is required for this provider"));
            }
            Some(key)
        }
        _ => None,
    };

    if existing.is_some() {
        client
            .update_provider(
                &args.provider_id,
                &UpdateProvider {
                    kind: Some("openai".to_string()),
                    base_url: Some(args.base_url.clone()),
                    model: Some(args.model.clone()),
                    secret_ref: None,
                    api_key,
                    clear_api_key: false,
                },
            )
            .await?;
    } else {
        client
            .create_provider(&CreateProvider {
                id: Some(args.provider_id.clone()),
                kind: "openai".to_string(),
                base_url: Some(args.base_url.clone()),
                model: Some(args.model.clone()),
                secret_ref: None,
                api_key,
            })
            .await?;
    }

    Ok(())
}

async fn ensure_repl_agent(client: &Client, args: &ReplArgs) -> Result<()> {
    let existing = client.get_agent(&args.agent_id).await.ok();
    if existing.is_some() {
        client
            .update_agent(
                &args.agent_id,
                &UpdateAgent {
                    name: Some(args.name.clone()),
                    system_prompt: Some(args.system.clone()),
                    provider_id: Some(args.provider_id.clone()),
                    model: Some(args.model.clone()),
                    tool_allowlist: Some(Vec::new()),
                    policy: Some(json!({})),
                },
            )
            .await?;
    } else {
        client
            .create_agent(&CreateAgent {
                id: Some(args.agent_id.clone()),
                name: args.name.clone(),
                system_prompt: args.system.clone(),
                provider_id: args.provider_id.clone(),
                model: args.model.clone(),
                tool_allowlist: Vec::new(),
                policy: json!({}),
            })
            .await?;
    }
    Ok(())
}

async fn repl_turn(
    client: &Client,
    agent_id: &str,
    session_id: Option<&str>,
    message: &str,
) -> Result<String> {
    let mut stream = client
        .stream_chat(sigil_client::ChatStreamParams {
            agent_id: agent_id.to_string(),
            session_id: session_id.map(str::to_string),
            message: message.to_string(),
            metadata: json!({}),
        })
        .await?;

    let next_session_id = stream.started().session_id.clone();
    let mut printed = false;

    while let Some(next) = stream.next_event().await {
        let event = next?;
        match event.kind.as_str() {
            "assistant_delta" => {
                let content = event.payload["content"].as_str().unwrap_or("");
                print!("{content}");
                io::stdout().flush()?;
                printed = true;
            }
            "assistant_message" if !printed => {
                let content = event.payload["content"].as_str().unwrap_or("");
                if !content.is_empty() {
                    print!("{content}");
                    io::stdout().flush()?;
                    printed = true;
                }
            }
            "run_finished" => {
                if printed {
                    println!();
                }
                return Ok(next_session_id);
            }
            "run_failed" => {
                let error = event.payload["error"].as_str().unwrap_or("run failed");
                return Err(anyhow!(error.to_string()));
            }
            _ => {}
        }
    }

    Err(anyhow!("stream ended before run finished"))
}

fn prompt_line(prompt: &str) -> Result<String> {
    print!("{prompt}");
    io::stdout().flush()?;
    let mut input = String::new();
    io::stdin().read_line(&mut input)?;
    Ok(input.trim_end_matches(['\r', '\n']).to_string())
}

async fn logs_cmd(_client: &Client, _level: &str) -> Result<()> {
    Err(anyhow!("logs RPC is not part of the CLI/REPL JSON-RPC MVP"))
}

async fn token_cmd(client: &Client, action: TokenAction) -> Result<()> {
    match action {
        TokenAction::Mint { label, scopes } => {
            if !scopes.is_empty() {
                return Err(anyhow!(
                    "token scopes are parked during the local MVP stabilization"
                ));
            }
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

fn read_token_file(explicit: Option<&std::path::Path>) -> Option<String> {
    let path = explicit
        .map(PathBuf::from)
        .unwrap_or_else(sigil_server::default_token_path);
    let value = std::fs::read_to_string(&path).ok()?;
    let trimmed = value.trim().to_string();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed)
    }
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
    _client: &Client,
    _approval_id: String,
    _scope: Option<String>,
    _entry: Option<String>,
) -> Result<()> {
    Err(anyhow!(
        "approval RPC is not part of the CLI/REPL JSON-RPC MVP"
    ))
}

async fn reject_cmd(_client: &Client, _approval_id: String) -> Result<()> {
    Err(anyhow!(
        "approval RPC is not part of the CLI/REPL JSON-RPC MVP"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[test]
    fn sigil_serve_keeps_legacy_flag_compatibility() {
        let cli = Cli::parse_from([
            "sigil",
            "serve",
            "--bind",
            "127.0.0.1:9000",
            "--db",
            "./tmp.db",
            "--token-file",
            "./tmp.token",
            "--no-bootstrap-token",
        ]);

        let Command::Serve(args) = cli.command else {
            panic!("expected serve command");
        };
        assert_eq!(args.bind, "127.0.0.1:9000");
        assert_eq!(args.db, PathBuf::from("./tmp.db"));
        assert_eq!(args.token_file, PathBuf::from("./tmp.token"));
        assert!(args.no_bootstrap_token);
    }

    #[test]
    fn repl_defaults_to_openrouter_free() {
        let cli = Cli::parse_from(["sigil", "repl"]);

        let Command::Repl(args) = cli.command else {
            panic!("expected repl command");
        };

        assert_eq!(args.provider_id, "openrouter");
        assert_eq!(args.agent_id, "openrouter-free");
        assert_eq!(args.model, "openrouter/free");
        assert_eq!(args.base_url, "https://openrouter.ai/api/v1");
        assert!(args.api_key.is_none());
    }

    #[test]
    fn token_mint_parses_scopes_from_csv_and_repeated_flags() {
        let cli = Cli::parse_from([
            "sigil",
            "token",
            "mint",
            "--label",
            "bot",
            "--scopes",
            "read,invoke",
            "--scopes",
            "manage_tokens",
        ]);

        let Command::Token {
            action: TokenAction::Mint { label, scopes },
        } = cli.command
        else {
            panic!("expected token mint command");
        };

        assert_eq!(label.as_deref(), Some("bot"));
        assert_eq!(
            scopes,
            vec![
                "read".to_string(),
                "invoke".to_string(),
                "manage_tokens".to_string()
            ]
        );
    }
}
