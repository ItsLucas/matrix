use std::sync::Arc;

use sha2::Digest;
use tokio::sync::{RwLock, mpsc};
use tracing::warn;

use matrix_common::auth::unix_timestamp_now;
use matrix_common::error::MatrixError;

use super::executor::execute_workflow;
use super::logging::{LogEvent, LogManager};
use super::uses::UsesHandlerRegistry;
use super::{AgentRuntimeState, RunSummary, RuntimeControl};
use crate::config_puller::ConfigPuller;

pub(super) const DEFAULT_QUEUE_CAPACITY: usize = 16;

pub(super) enum EngineCommand {
    PullConfig,
}

/// Queue submit failures.
#[derive(Debug)]
pub enum QueueError {
    /// Queue is full.
    Full,
    /// Queue worker is shut down.
    Closed,
}

pub(super) async fn engine_worker(
    mut receiver: mpsc::Receiver<EngineCommand>,
    state: Arc<RwLock<AgentRuntimeState>>,
    puller: Arc<ConfigPuller>,
    logs: Arc<LogManager>,
    uses_handlers: Arc<UsesHandlerRegistry>,
    runtime_control: RuntimeControl,
) {
    while let Some(command) = receiver.recv().await {
        match command {
            EngineCommand::PullConfig => {
                if let Err(error) = run_pull_cycle(
                    state.clone(),
                    puller.clone(),
                    logs.clone(),
                    uses_handlers.clone(),
                    runtime_control.clone(),
                )
                .await
                {
                    warn!(%error, "pull cycle failed");
                }
            }
        }
    }
}

async fn run_pull_cycle(
    state: Arc<RwLock<AgentRuntimeState>>,
    puller: Arc<ConfigPuller>,
    logs: Arc<LogManager>,
    uses_handlers: Arc<UsesHandlerRegistry>,
    runtime_control: RuntimeControl,
) -> Result<(), MatrixError> {
    {
        let mut runtime_state = state.write().await;
        runtime_state.current_workflow = None;
        runtime_state.last_config_pull = Some(unix_timestamp_now()?);
    }
    logs.emit(LogEvent {
        ts: unix_timestamp_now()?,
        level: "info".to_string(),
        workflow: None,
        step: None,
        msg: "pulling pending workflow from object storage".to_string(),
        event: None,
        success: None,
        duration_ms: None,
        run_id: None,
        seq: 0,
    })
    .await;

    let cycle_result: Result<(), MatrixError> = async {
        let pulled = puller.pull().await?;
        let config_etag =
            compute_config_etag(pulled.global_config.as_deref(), pulled.agent_config.as_deref());
        {
            let mut runtime_state = state.write().await;
            runtime_state.config_etag = config_etag;
        }

        if let Some(raw_global_config) = pulled.global_config {
            logs.emit(LogEvent {
                ts: unix_timestamp_now()?,
                level: "info".to_string(),
                workflow: None,
                step: None,
                msg: format!("pulled global.toml ({} bytes)", raw_global_config.len()),
                event: None,
                success: None,
                duration_ms: None,
                run_id: None,
                seq: 0,
            })
            .await;
            apply_pulled_runtime_config(
                &raw_global_config,
                "global.toml",
                &runtime_control,
                logs.clone(),
            )
            .await?;
        }

        if let Some(raw_config) = pulled.agent_config {
            logs.emit(LogEvent {
                ts: unix_timestamp_now()?,
                level: "info".to_string(),
                workflow: None,
                step: None,
                msg: format!("pulled config.toml ({} bytes)", raw_config.len()),
                event: None,
                success: None,
                duration_ms: None,
                run_id: None,
                seq: 0,
            })
            .await;
            apply_pulled_runtime_config(&raw_config, "config.toml", &runtime_control, logs.clone())
                .await?;
        }

        if let Some(pending_workflow) = pulled.pending_workflow {
            {
                let mut runtime_state = state.write().await;
                runtime_state.current_workflow = Some(pending_workflow.workflow.name.clone());
            }

            let executed_run =
                execute_workflow(pending_workflow.workflow, logs.clone(), uses_handlers).await;
            let result = executed_run.result;
            let run_summary = RunSummary {
                run_id: executed_run.run_id,
                workflow: result.name.clone(),
                success: result.success,
                started_at: result.started_at.clone(),
                finished_at: result.finished_at.clone(),
                duration_ms: result.duration_ms,
                steps: result.steps.clone(),
            };

            {
                let mut runtime_state = state.write().await;
                runtime_state.workflows_executed = runtime_state.workflows_executed.saturating_add(1);
                if !result.success {
                    runtime_state.workflows_failed = runtime_state.workflows_failed.saturating_add(1);
                }
                runtime_state.recent_runs.push_back(run_summary);
                while runtime_state.recent_runs.len() > super::MAX_RECENT_RUNS {
                    runtime_state.recent_runs.pop_front();
                }
                runtime_state.last_workflow = Some(result);
                runtime_state.current_workflow = None;
            }

            puller.ack_pending_workflow(&pending_workflow.key).await?;
        } else {
            logs.emit(LogEvent {
                ts: unix_timestamp_now()?,
                level: "warn".to_string(),
                workflow: None,
                step: None,
                msg: "no pending workflow found".to_string(),
                event: None,
                success: None,
                duration_ms: None,
                run_id: None,
                seq: 0,
            })
            .await;
        }

        Ok(())
    }
    .await;

    let mut runtime_state = state.write().await;
    runtime_state.current_workflow = None;

    cycle_result
}

pub(super) async fn apply_pulled_runtime_config(
    raw_config: &str,
    source: &str,
    runtime_control: &RuntimeControl,
    logs: Arc<LogManager>,
) -> Result<(), MatrixError> {
    let parsed = toml::from_str::<toml::Table>(raw_config)
        .map_err(|error| MatrixError::Config(format!("pulled {source} is invalid and ignored: {error}")))?;

    if let Some(poll_interval) = parse_poll_interval(&parsed, source)? {
        let previous = runtime_control.poll_interval();
        if previous != poll_interval {
            runtime_control.set_poll_interval(poll_interval);
            logs.emit(LogEvent {
                ts: unix_timestamp_now()?,
                level: "info".to_string(),
                workflow: None,
                step: None,
                msg: format!(
                    "applied {source} hot update: poll_interval {} -> {}",
                    previous, poll_interval,
                ),
                event: Some("config_hot_updated".to_string()),
                success: Some(true),
                duration_ms: None,
                run_id: None,
                seq: 0,
            })
            .await;
        }
    }

    match parse_restart_policy(&parsed, source)? {
        Some("restart") => {
            runtime_control.request_restart();
            logs.emit(LogEvent {
                ts: unix_timestamp_now()?,
                level: "warn".to_string(),
                workflow: None,
                step: None,
                msg: format!("pulled {source} requests process restart"),
                event: Some("config_restart_requested".to_string()),
                success: Some(true),
                duration_ms: None,
                run_id: None,
                seq: 0,
            })
            .await;
        }
        Some("hot") | None => {}
        Some(other) => {
            return Err(MatrixError::Config(format!(
                "unsupported agent.restart_policy value: {other}"
            )));
        }
    }

    Ok(())
}

fn parse_poll_interval(config: &toml::Table, source: &str) -> Result<Option<u64>, MatrixError> {
    let Some(value) = config.get("config_store") else {
        return Ok(None);
    };
    let table = value
        .as_table()
        .ok_or_else(|| MatrixError::Config(format!("pulled {source} has non-table [config_store]")))?;
    let Some(poll_value) = table.get("poll_interval") else {
        return Ok(None);
    };

    if let Some(value) = poll_value.as_integer() {
        if value < 0 {
            return Err(MatrixError::Config(format!(
                "pulled {source} has negative config_store.poll_interval"
            )));
        }
        return Ok(Some(value as u64));
    }

    Err(MatrixError::Config(format!(
        "pulled {source} has non-integer config_store.poll_interval"
    )))
}

fn parse_restart_policy<'a>(
    config: &'a toml::Table,
    source: &str,
) -> Result<Option<&'a str>, MatrixError> {
    let Some(value) = config.get("agent") else {
        return Ok(None);
    };
    let table = value
        .as_table()
        .ok_or_else(|| MatrixError::Config(format!("pulled {source} has non-table [agent]")))?;
    let Some(policy_value) = table.get("restart_policy") else {
        return Ok(None);
    };
    let policy = policy_value
        .as_str()
        .ok_or_else(|| MatrixError::Config(format!("pulled {source} has non-string agent.restart_policy")))?;
    Ok(Some(policy))
}

pub(super) fn compute_config_etag(
    global_config: Option<&str>,
    agent_config: Option<&str>,
) -> Option<String> {
    if global_config.is_none() && agent_config.is_none() {
        return None;
    }

    let mut hasher = sha2::Sha256::new();
    hasher.update(b"global\n");
    if let Some(value) = global_config {
        hasher.update(value.as_bytes());
    }
    hasher.update(b"\nagent\n");
    if let Some(value) = agent_config {
        hasher.update(value.as_bytes());
    }
    let digest = hasher.finalize();
    Some(
        digest
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>(),
    )
}
