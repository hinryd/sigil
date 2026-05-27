use crate::runtime::Runtime;
use anyhow::Result;
use axum::Router;
use axum::routing::get;
use std::net::SocketAddr;
use std::sync::Arc;

pub fn router(runtime: Arc<Runtime>) -> Router {
    Router::new()
        .route("/rpc", get(super::socket::json_rpc_socket))
        .with_state(runtime)
}

pub async fn serve(runtime: Arc<Runtime>, addr: SocketAddr) -> Result<()> {
    runtime.recover_interrupted()?;
    runtime.start_retention_cleanup();
    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, router(runtime)).await?;
    Ok(())
}
