use crate::log::{LogBus, LogLayer};
use crate::provider::ProviderRegistry;
use crate::runtime::Runtime;
use crate::server::{DefaultBootstrap, bootstrap_defaults};
use crate::skill::SkillRecord;
use crate::store::Store;
use crate::tool::ToolRegistry;
use anyhow::Result;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::broadcast;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

pub fn default_db_path() -> PathBuf {
    match std::env::var_os("HOME") {
        Some(home) => PathBuf::from(home).join(".sigil").join("sigil.db"),
        None => PathBuf::from(".sigil/sigil.db"),
    }
}

pub fn default_token_path() -> PathBuf {
    match std::env::var_os("HOME") {
        Some(home) => PathBuf::from(home).join(".sigil").join("token"),
        None => PathBuf::from(".sigil/token"),
    }
}

pub fn write_token_file(path: &Path, token: &str) -> Result<()> {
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

pub fn seed_builtin_skills(store: &Store) -> Result<()> {
    if !store.list_all_skills()?.is_empty() {
        return Ok(());
    }

    let now = chrono::Utc::now().to_rfc3339();

    let skills = vec![
        SkillRecord {
            id: crate::agent::new_id("sk"),
            name: "tdd".to_string(),
            description: "Test-driven development workflow".to_string(),
            kind: "builtin".to_string(),
            instructions:
                "Write failing test first, then minimal code to pass, then refactor while green"
                    .to_string(),
            required_tools: vec![
                "read_file".to_string(),
                "write_file".to_string(),
                "shell".to_string(),
            ],
            examples: vec![],
            scope: "global".to_string(),
            scope_id: None,
            enabled: true,
            version: 1,
            created_at: now.clone(),
            updated_at: now.clone(),
        },
        SkillRecord {
            id: crate::agent::new_id("sk"),
            name: "diagnose".to_string(),
            description: "Diagnose bugs and performance regressions".to_string(),
            kind: "builtin".to_string(),
            instructions: "Reproduce the bug, isolate root cause, propose fix, verify fix works"
                .to_string(),
            required_tools: vec![
                "read_file".to_string(),
                "write_file".to_string(),
                "edit_file".to_string(),
                "shell".to_string(),
            ],
            examples: vec![],
            scope: "global".to_string(),
            scope_id: None,
            enabled: true,
            version: 1,
            created_at: now.clone(),
            updated_at: now.clone(),
        },
        SkillRecord {
            id: crate::agent::new_id("sk"),
            name: "tool-output-review".to_string(),
            description: "Review and summarize large tool outputs".to_string(),
            kind: "builtin".to_string(),
            instructions:
                "Inspect large tool outputs, extract important facts, write to durable memory"
                    .to_string(),
            required_tools: vec!["read_file".to_string(), "memory_write".to_string()],
            examples: vec![],
            scope: "global".to_string(),
            scope_id: None,
            enabled: true,
            version: 1,
            created_at: now.clone(),
            updated_at: now,
        },
    ];

    for skill in skills {
        store.upsert_skill(&skill)?;
    }

    Ok(())
}

pub fn init_server_tracing(log_bus: Arc<LogBus>) {
    let _ = tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info,sigil_server=debug")),
        )
        .with(tracing_subscriber::fmt::layer())
        .with(LogLayer::new(log_bus))
        .try_init();
}

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub host: IpAddr,
    pub port: u16,
    pub db_path: PathBuf,
    pub token_file: PathBuf,
    pub bootstrap_token: bool,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            host: IpAddr::from([127, 0, 0, 1]),
            port: 7878,
            db_path: default_db_path(),
            token_file: default_token_path(),
            bootstrap_token: false,
        }
    }
}

pub struct StartedServer {
    pub runtime: Arc<Runtime>,
    pub addr: SocketAddr,
}

pub fn build_runtime(config: &ServerConfig) -> Result<StartedServer> {
    build_runtime_with_log_bus(config, Arc::new(LogBus::new(2048)))
}

pub fn build_runtime_with_log_bus(
    config: &ServerConfig,
    log_bus: Arc<LogBus>,
) -> Result<StartedServer> {
    let store = Arc::new(Store::open(&config.db_path)?);
    let providers = Arc::new(ProviderRegistry::new());
    let tools = Arc::new(ToolRegistry::with_defaults());
    let (bus, _) = broadcast::channel(1024);
    let runtime = Arc::new(Runtime::new(store.clone(), providers, tools, bus, log_bus));

    bootstrap_defaults(&runtime, &DefaultBootstrap::default())?;

    if config.bootstrap_token && store.count_auth_tokens()? == 0 {
        let token = store.mint_auth_token_with_scopes(
            Some("bootstrap".to_string()),
            vec!["admin".to_string()],
        )?;
        write_token_file(&config.token_file, &token.token)?;
        println!("==============================================");
        println!(
            "first-run token (also written to {}):",
            config.token_file.display()
        );
        println!("  {}", token.token);
        println!("==============================================");
    }

    let addr = SocketAddr::new(config.host, config.port);
    Ok(StartedServer { runtime, addr })
}

pub async fn run_server(config: ServerConfig) -> Result<()> {
    let log_bus = Arc::new(LogBus::new(2048));
    init_server_tracing(log_bus.clone());

    let started = build_runtime_with_log_bus(&config, log_bus)?;
    println!(
        "sigil listening on http://{}  db={}",
        started.addr,
        config.db_path.display()
    );

    let serve_fut = crate::server::serve(started.runtime, started.addr);
    tokio::select! {
        result = serve_fut => result,
        _ = tokio::signal::ctrl_c() => {
            println!("\nshutting down");
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn server_config_default_matches_milestone_defaults() {
        let config = ServerConfig::default();
        assert_eq!(config.host, IpAddr::from([127, 0, 0, 1]));
        assert_eq!(config.port, 7878);
        assert_eq!(config.db_path, default_db_path());
        assert_eq!(config.token_file, default_token_path());
        assert!(!config.bootstrap_token);
    }

    #[test]
    fn write_token_file_creates_parent_dirs() -> Result<()> {
        let dir = tempdir()?;
        let path = dir.path().join("nested/tokens/bootstrap.token");
        write_token_file(&path, "sk_testtoken")?;
        assert_eq!(std::fs::read_to_string(&path)?, "sk_testtoken");
        assert!(path.parent().unwrap().exists());
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn write_token_file_uses_private_unix_permissions() -> Result<()> {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempdir()?;
        let path = dir.path().join("token");
        write_token_file(&path, "sk_testtoken")?;
        let mode = std::fs::metadata(&path)?.permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        Ok(())
    }

    #[test]
    fn build_runtime_bootstraps_defaults_and_first_token() -> Result<()> {
        let dir = tempdir()?;
        let db_path = dir.path().join("sigil.db");
        let token_file = dir.path().join("tokens/bootstrap.token");
        let started = build_runtime(&ServerConfig {
            db_path: db_path.clone(),
            token_file: token_file.clone(),
            bootstrap_token: true,
            ..ServerConfig::default()
        })?;

        assert_eq!(
            started.addr,
            SocketAddr::new(IpAddr::from([127, 0, 0, 1]), 7878)
        );
        assert!(started.runtime.store().get_provider("openai")?.is_some());
        assert!(started.runtime.store().get_agent("default")?.is_some());
        assert_eq!(started.runtime.store().count_auth_tokens()?, 1);

        let written = std::fs::read_to_string(&token_file)?;
        let written = written.trim();
        assert!(written.starts_with("sk_"));
        let authenticated = started
            .runtime
            .store()
            .authenticate_token(written)?
            .expect("expected bootstrap token to authenticate");
        assert_eq!(authenticated.scopes, vec!["admin".to_string()]);
        Ok(())
    }

    #[test]
    fn build_runtime_without_bootstrap_token_keeps_defaults_and_skips_auth() -> Result<()> {
        let dir = tempdir()?;
        let db_path = dir.path().join("sigil.db");
        let token_file = dir.path().join("tokens/bootstrap.token");
        let started = build_runtime(&ServerConfig {
            db_path,
            token_file: token_file.clone(),
            bootstrap_token: false,
            ..ServerConfig::default()
        })?;

        assert!(started.runtime.store().get_provider("openai")?.is_some());
        assert!(started.runtime.store().get_agent("default")?.is_some());
        assert_eq!(started.runtime.store().count_auth_tokens()?, 0);
        assert!(!token_file.exists());
        Ok(())
    }

    #[test]
    fn reopening_existing_db_does_not_mint_second_bootstrap_token() -> Result<()> {
        let dir = tempdir()?;
        let db_path = dir.path().join("sigil.db");
        let token_file = dir.path().join("tokens/bootstrap.token");

        let first = build_runtime(&ServerConfig {
            db_path: db_path.clone(),
            token_file: token_file.clone(),
            bootstrap_token: true,
            ..ServerConfig::default()
        })?;
        let first_token = std::fs::read_to_string(&token_file)?;
        let first_token = first_token.trim().to_string();
        assert!(first.runtime.store().token_exists(&first_token)?);
        assert_eq!(first.runtime.store().count_auth_tokens()?, 1);
        drop(first);

        let second = build_runtime(&ServerConfig {
            db_path,
            token_file: token_file.clone(),
            bootstrap_token: true,
            ..ServerConfig::default()
        })?;
        assert_eq!(second.runtime.store().count_auth_tokens()?, 1);
        assert!(second.runtime.store().token_exists(&first_token)?);
        assert_eq!(std::fs::read_to_string(&token_file)?.trim(), first_token);
        Ok(())
    }
}
