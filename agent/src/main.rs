use std::sync::Arc;
use std::time::Duration;

use tokio::fs;
use tokio::time::MissedTickBehavior;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use matrix_common::config::AgentConfig;
use matrix_common::error::MatrixError;

mod api;
mod config_puller;
mod engine;
mod metrics;
mod updater;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env().add_directive("matrix_agent=info".parse()?))
        .json()
        .init();

    let config_path =
        std::env::var("MATRIX_AGENT_CONFIG").unwrap_or_else(|_| "agent.toml".to_string());
    let config = load_agent_config(&config_path).await?;
    let listen_addr = config.agent.listen_addr.clone();
    let version = env!("CARGO_PKG_VERSION").to_string();

    let store = Arc::new(config_puller::S3ObjectStore::new(&config.config_store).await?);
    let puller = Arc::new(config_puller::ConfigPuller::new(
        config.agent.id.clone(),
        listen_addr.clone(),
        version.clone(),
        store,
    ));
    if let Err(error) = puller.report_ready().await {
        warn!(%error, "ready report failed");
    }

    let log_manager = Arc::new(engine::LogManager::new("logs").await?);
    let runtime_control =
        engine::RuntimeControl::new(config.config_store.poll_interval.unwrap_or(300));
    let workflow_engine = Arc::new(engine::WorkflowEngine::new(
        config.agent.id.clone(),
        version.clone(),
        puller,
        log_manager,
        runtime_control.clone(),
        None,
    ));

    let engine = workflow_engine.clone();
    let control_for_poll = runtime_control.clone();
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(1));
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut next_tick_deadline = std::time::Instant::now();

        loop {
            ticker.tick().await;
            let poll_interval = control_for_poll.poll_interval();
            if poll_interval == 0 {
                continue;
            }
            if std::time::Instant::now() < next_tick_deadline {
                continue;
            }
            next_tick_deadline = std::time::Instant::now() + Duration::from_secs(poll_interval);
            match engine.enqueue_pull_config() {
                Ok(()) => {}
                Err(engine::QueueError::Full) => {
                    warn!("periodic pull skipped because queue is full");
                }
                Err(engine::QueueError::Closed) => {
                    warn!("periodic pull stopped because queue is closed");
                    break;
                }
            }
        }
    });
    info!(
        poll_interval = runtime_control.poll_interval(),
        "periodic config pull watcher enabled"
    );

    let control_for_restart = runtime_control.clone();
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(1));
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            ticker.tick().await;
            if control_for_restart.restart_requested() {
                warn!("restart requested by pulled config, exiting process");
                std::process::exit(0);
            }
        }
    });

    if let Some(metrics_config) = config.metrics.as_ref() {
        metrics::start_metrics(
            metrics_config,
            config.agent.id.clone(),
            version.clone(),
            workflow_engine.clone(),
        )
        .await?;
    }

    let state = api::AppState::new(config.agent.hmac_secret, workflow_engine);
    let app = api::router(state);

    info!(%listen_addr, version = %version, "agent http server starting");
    let listener = tokio::net::TcpListener::bind(&listen_addr).await?;
    axum::serve(listener, app).await?;
    Ok(())
}

async fn load_agent_config(path: &str) -> Result<AgentConfig, MatrixError> {
    let content = fs::read_to_string(path).await?;
    toml::from_str::<AgentConfig>(&content)
        .map_err(|error| MatrixError::Config(format!("failed to parse config {path}: {error}")))
}
