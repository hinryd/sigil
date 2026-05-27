use anyhow::Result;
use clap::Parser;
use sigil_server::{ServerConfig, default_db_path, default_token_path};
use std::net::IpAddr;
use std::path::PathBuf;

#[derive(Parser, Debug)]
#[command(name = "sigil-server", version, about = "Sigil agent runtime server")]
struct Args {
    #[arg(long, default_value = "127.0.0.1")]
    host: IpAddr,
    #[arg(long, default_value_t = 7878)]
    port: u16,
    #[arg(long, default_value_os_t = default_db_path())]
    db_path: PathBuf,
    #[arg(long, default_value_os_t = default_token_path())]
    token_file: PathBuf,
    #[arg(long)]
    bootstrap_token: bool,
    #[arg(long, hide = true)]
    no_bootstrap_token: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    sigil_server::boot::run_server(ServerConfig {
        host: args.host,
        port: args.port,
        db_path: args.db_path,
        token_file: args.token_file,
        bootstrap_token: args.bootstrap_token && !args.no_bootstrap_token,
    })
    .await
}
