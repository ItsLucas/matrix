use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;

use serde::Serialize;
use tokio::sync::{RwLock, mpsc};

use crate::config_puller::ConfigPuller;
use crate::updater::AgentUpdater;
use matrix_common::workflow::StepResult;

mod conditions;
mod executor;
mod logging;
mod queue;
mod uses;

pub use logging::LogManager;
pub use queue::QueueError;
use queue::EngineCommand;

const MAX_RECENT_RUNS: usize = 100;

/// Workflow run summary for `/runs` APIs.
#[derive(Debug, Clone, Serialize)]
pub struct RunSummary {
    /// Workflow run identifier.
    pub run_id: String,
    /// Workflow name.
    pub workflow: String,
    /// Whether run completed successfully.
    pub success: bool,
    /// Run started timestamp.
    pub started_at: String,
    /// Run finished timestamp.
    pub finished_at: String,
    /// Total run duration in milliseconds.
    pub duration_ms: u64,
    /// Step-level summary.
    pub steps: Vec<StepResult>,
}

/// Public status snapshot for `/status`.
#[derive(Debug, Clone, Serialize)]
pub struct AgentStatus {
    /// Agent unique id.
    pub agent_id: String,
    /// Agent version.
    pub version: String,
    /// Uptime in seconds.
    pub uptime_seconds: u64,
    /// Current workflow name if running.
    pub current_workflow: Option<String>,
    /// Last workflow execution result.
    pub last_workflow: Option<matrix_common::workflow::WorkflowResult>,
    /// Last config pull timestamp.
    pub last_config_pull: Option<i64>,
    /// Number of workflows executed since process start.
    pub workflows_executed: u64,
    /// Number of failed workflows since process start.
    pub workflows_failed: u64,
    /// Current periodic pull interval in seconds.
    pub poll_interval: u64,
    /// Whether pulled config requested process restart.
    pub restart_requested: bool,
    /// Deterministic marker for currently applied config payloads.
    pub config_etag: Option<String>,
}

#[derive(Debug)]
pub(crate) struct AgentRuntimeState {
    pub(crate) current_workflow: Option<String>,
    pub(crate) last_workflow: Option<matrix_common::workflow::WorkflowResult>,
    pub(crate) last_config_pull: Option<i64>,
    pub(crate) workflows_executed: u64,
    pub(crate) workflows_failed: u64,
    pub(crate) config_etag: Option<String>,
    pub(crate) recent_runs: VecDeque<RunSummary>,
}

/// Runtime controls that can be updated by pulled config.
#[derive(Clone)]
pub struct RuntimeControl {
    poll_interval: Arc<AtomicU64>,
    restart_requested: Arc<AtomicBool>,
}

impl RuntimeControl {
    /// Create runtime control state with initial poll interval.
    pub fn new(initial_poll_interval: u64) -> Self {
        Self {
            poll_interval: Arc::new(AtomicU64::new(initial_poll_interval)),
            restart_requested: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Get current poll interval in seconds.
    pub fn poll_interval(&self) -> u64 {
        self.poll_interval.load(Ordering::Relaxed)
    }

    /// Update poll interval in seconds.
    pub fn set_poll_interval(&self, value: u64) {
        self.poll_interval.store(value, Ordering::Relaxed);
    }

    /// Mark restart as requested.
    pub fn request_restart(&self) {
        self.restart_requested.store(true, Ordering::Relaxed);
    }

    /// Check whether restart has been requested.
    pub fn restart_requested(&self) -> bool {
        self.restart_requested.load(Ordering::Relaxed)
    }
}

/// Single-worker workflow execution engine with bounded queue.
pub struct WorkflowEngine {
    sender: mpsc::Sender<EngineCommand>,
    state: Arc<RwLock<AgentRuntimeState>>,
    started_at: Instant,
    agent_id: String,
    version: String,
    logs: Arc<LogManager>,
    runtime_control: RuntimeControl,
}

impl WorkflowEngine {
    /// Create and start workflow engine worker.
    pub fn new(
        agent_id: String,
        version: String,
        puller: Arc<ConfigPuller>,
        logs: Arc<LogManager>,
        runtime_control: RuntimeControl,
        queue_capacity: Option<usize>,
    ) -> Self {
        let (sender, receiver) =
            mpsc::channel(queue_capacity.unwrap_or(queue::DEFAULT_QUEUE_CAPACITY));
        let state = Arc::new(RwLock::new(AgentRuntimeState {
            current_workflow: None,
            last_workflow: None,
            last_config_pull: None,
            workflows_executed: 0,
            workflows_failed: 0,
            config_etag: None,
            recent_runs: VecDeque::with_capacity(MAX_RECENT_RUNS),
        }));

        let updater = Arc::new(AgentUpdater::new(version.clone()));
        let uses_handlers = Arc::new(uses::default_uses_handler_registry(updater));

        let engine = Self {
            sender,
            state: state.clone(),
            started_at: Instant::now(),
            agent_id,
            version,
            logs: logs.clone(),
            runtime_control: runtime_control.clone(),
        };

        tokio::spawn(queue::engine_worker(
            receiver,
            state,
            puller,
            logs,
            uses_handlers,
            runtime_control,
        ));

        engine
    }

    /// Enqueue a pull-config execution request.
    pub fn enqueue_pull_config(&self) -> Result<(), QueueError> {
        self.sender
            .try_send(EngineCommand::PullConfig)
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => QueueError::Full,
                mpsc::error::TrySendError::Closed(_) => QueueError::Closed,
            })
    }

    /// Snapshot current runtime status.
    pub async fn status(&self) -> AgentStatus {
        let state = self.state.read().await;
        AgentStatus {
            agent_id: self.agent_id.clone(),
            version: self.version.clone(),
            uptime_seconds: self.started_at.elapsed().as_secs(),
            current_workflow: state.current_workflow.clone(),
            last_workflow: state.last_workflow.clone(),
            last_config_pull: state.last_config_pull,
            workflows_executed: state.workflows_executed,
            workflows_failed: state.workflows_failed,
            poll_interval: self.runtime_control.poll_interval(),
            restart_requested: self.runtime_control.restart_requested(),
            config_etag: state.config_etag.clone(),
        }
    }

    /// Log manager handle.
    pub fn logs(&self) -> Arc<LogManager> {
        self.logs.clone()
    }

    /// List recent run summaries from oldest to newest.
    pub async fn recent_runs(&self) -> Vec<RunSummary> {
        let state = self.state.read().await;
        state.recent_runs.iter().cloned().collect()
    }

    /// Find a run summary by run id.
    pub async fn run_summary(&self, run_id: &str) -> Option<RunSummary> {
        let state = self.state.read().await;
        state
            .recent_runs
            .iter()
            .find(|item| item.run_id == run_id)
            .cloned()
    }
}

#[cfg(test)]
mod tests;
