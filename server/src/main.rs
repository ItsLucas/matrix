use axum::{Router, routing::get};
use tokio::fs;
use tracing::info;
use tracing_subscriber::EnvFilter;

use matrix_common::config::ServerConfig;
use matrix_common::error::MatrixError;

mod api;
mod storage;
mod ui;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env().add_directive("matrix_server=info".parse()?))
        .json()
        .init();

    let config_path =
        std::env::var("MATRIX_SERVER_CONFIG").unwrap_or_else(|_| "server.toml".to_string());
    let config = load_server_config(&config_path).await?;
    let listen_addr = config.listen_addr.clone();
    let state = api::AppState::new(config).await?;

    let app = Router::new()
        .route("/", get(ui::index))
        .route("/ui", get(ui::index))
        .route("/api/health", get(health))
        .merge(api::router(state));

    info!(%listen_addr, "matrix server starting");

    let listener = tokio::net::TcpListener::bind(&listen_addr).await?;
    axum::serve(listener, app).await?;

    Ok(())
}

/// Health check endpoint.
async fn health() -> &'static str {
    "ok"
}

async fn load_server_config(path: &str) -> Result<ServerConfig, MatrixError> {
    let content = fs::read_to_string(path).await?;
    toml::from_str::<ServerConfig>(&content)
        .map_err(|error| MatrixError::Config(format!("failed to parse config {path}: {error}")))
}
