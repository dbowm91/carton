use std::net::SocketAddr;

use carton_core::{AppError, AppResult};
use tokio::net::TcpListener;

pub async fn serve(app: axum::Router, listen: &str) -> AppResult<()> {
    let addr: SocketAddr = listen
        .parse()
        .map_err(|e| AppError::Config(format!("invalid listen: {e}")))?;
    let listener = TcpListener::bind(addr)
        .await
        .map_err(|e| AppError::Internal(e.to_string()))?;
    tracing::info!(%addr, "controller listening");
    axum::serve(listener, app)
        .await
        .map_err(|e| AppError::Internal(e.to_string()))
}
