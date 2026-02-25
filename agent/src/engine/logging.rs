use std::collections::VecDeque;
use std::convert::Infallible;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use axum::body::Bytes;
use futures_util::stream;
use futures_util::{Stream, StreamExt};
use serde::Serialize;
use tokio::fs;
use tokio::io::AsyncWriteExt;
use tokio::sync::{Mutex, broadcast};
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::wrappers::errors::BroadcastStreamRecvError;
use tracing::warn;

use matrix_common::auth::unix_timestamp_now;
use matrix_common::error::MatrixError;

const MAX_RECENT_LOGS: usize = 2000;

#[derive(Debug, Clone, Default)]
struct ActionsRenderState {
    open_groups: Vec<String>,
}

/// Single log event in NDJSON format.
#[derive(Debug, Clone, Serialize)]
pub struct LogEvent {
    /// Unix timestamp in seconds.
    pub ts: i64,
    /// Event level.
    pub level: String,
    /// Workflow name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workflow: Option<String>,
    /// Step name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub step: Option<String>,
    /// Message body.
    pub msg: String,
    /// Optional status event name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event: Option<String>,
    /// Optional success field for summary events.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub success: Option<bool>,
    /// Optional duration in ms for summary events.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    /// Optional workflow run identifier.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    /// Monotonic sequence assigned by log manager.
    pub seq: u64,
}

struct FileLogState {
    path: PathBuf,
    max_bytes: u64,
    max_files: usize,
}

/// Workflow log manager with memory buffer and local rolling files.
pub struct LogManager {
    recent: Mutex<VecDeque<LogEvent>>,
    sender: broadcast::Sender<LogEvent>,
    file_state: Mutex<FileLogState>,
    next_seq: AtomicU64,
}

impl LogManager {
    /// Create a new log manager.
    pub async fn new(log_dir: impl Into<PathBuf>) -> Result<Self, MatrixError> {
        let log_dir = log_dir.into();
        fs::create_dir_all(&log_dir).await?;
        let path = log_dir.join("agent.log.ndjson");
        if !fs::try_exists(&path).await? {
            fs::write(&path, "").await?;
        }

        let (sender, _) = broadcast::channel(1024);
        Ok(Self {
            recent: Mutex::new(VecDeque::with_capacity(MAX_RECENT_LOGS)),
            sender,
            file_state: Mutex::new(FileLogState {
                path,
                max_bytes: 1_048_576,
                max_files: 5,
            }),
            next_seq: AtomicU64::new(1),
        })
    }

    /// Append event to memory, stream, and local file.
    pub async fn emit(&self, mut event: LogEvent) {
        if event.seq == 0 {
            event.seq = self.next_seq.fetch_add(1, Ordering::Relaxed);
        }
        {
            let mut recent = self.recent.lock().await;
            if recent.len() >= MAX_RECENT_LOGS {
                recent.pop_front();
            }
            recent.push_back(event.clone());
        }

        let _ = self.sender.send(event.clone());
        if let Err(error) = self.write_event(&event).await {
            warn!(%error, "failed to write log event to file");
        }
    }

    /// Snapshot latest logs from memory.
    pub async fn recent_events(&self) -> Vec<LogEvent> {
        let recent = self.recent.lock().await;
        recent.iter().cloned().collect()
    }

    /// Subscribe to live log stream.
    pub fn subscribe(&self) -> broadcast::Receiver<LogEvent> {
        self.sender.subscribe()
    }

    fn event_matches(event: &LogEvent, run_id: Option<&str>, since_seq: Option<u64>) -> bool {
        let run_ok = run_id.is_none_or(|value| event.run_id.as_deref() == Some(value));
        let seq_ok = since_seq.is_none_or(|value| event.seq > value);
        run_ok && seq_ok
    }

    fn live_stream(
        &self,
        run_id: Option<String>,
        since_seq: Option<u64>,
    ) -> impl Stream<Item = Result<Bytes, Infallible>> + Send + 'static {
        BroadcastStream::new(self.subscribe()).filter_map(move |result| {
            let run_id = run_id.clone();
            async move {
            match result {
                Ok(event) => {
                    if !Self::event_matches(&event, run_id.as_deref(), since_seq) {
                        return None;
                    }
                    let line = match serde_json::to_string(&event) {
                        Ok(value) => value,
                        Err(_) => return None,
                    };
                    Some(Ok(Bytes::from(format!("{line}\n"))))
                }
                Err(BroadcastStreamRecvError::Lagged(_)) => None,
            }
            }
        })
    }

    fn snapshot_stream(
        events: Vec<LogEvent>,
        run_id: Option<String>,
        since_seq: Option<u64>,
    ) -> impl Stream<Item = Result<Bytes, Infallible>> + Send + 'static {
        stream::iter(events.into_iter().filter_map(move |event| {
            if !Self::event_matches(&event, run_id.as_deref(), since_seq) {
                return None;
            }
            let line = serde_json::to_string(&event).ok()?;
            Some(Ok(Bytes::from(format!("{line}\n"))))
        }))
    }

    /// Build an NDJSON stream that starts with snapshot and continues live.
    #[allow(dead_code)]
    pub async fn ndjson_stream(
        &self,
    ) -> impl Stream<Item = Result<Bytes, Infallible>> + Send + 'static {
        self.ndjson_stream_filtered(None, None).await
    }

    /// Build an NDJSON stream filtered by run_id and seq.
    pub async fn ndjson_stream_filtered(
        &self,
        run_id: Option<String>,
        since_seq: Option<u64>,
    ) -> impl Stream<Item = Result<Bytes, Infallible>> + Send + 'static {
        let snapshot = Self::snapshot_stream(self.recent_events().await, run_id.clone(), since_seq);
        snapshot.chain(self.live_stream(run_id, since_seq))
    }

    /// Build a finite NDJSON snapshot stream.
    #[allow(dead_code)]
    pub async fn ndjson_snapshot_stream(
        &self,
    ) -> impl Stream<Item = Result<Bytes, Infallible>> + Send + 'static {
        self.ndjson_snapshot_stream_filtered(None, None).await
    }

    /// Build a finite NDJSON snapshot stream filtered by run_id and seq.
    pub async fn ndjson_snapshot_stream_filtered(
        &self,
        run_id: Option<String>,
        since_seq: Option<u64>,
    ) -> impl Stream<Item = Result<Bytes, Infallible>> + Send + 'static {
        Self::snapshot_stream(self.recent_events().await, run_id, since_seq)
    }

    /// Build an Actions-style plain text stream that starts with snapshot and continues live.
    #[allow(dead_code)]
    pub async fn actions_stream(
        &self,
    ) -> impl Stream<Item = Result<Bytes, Infallible>> + Send + 'static {
        self.actions_stream_filtered(None, None).await
    }

    /// Build an Actions-style plain text stream filtered by run_id and seq.
    pub async fn actions_stream_filtered(
        &self,
        run_id: Option<String>,
        since_seq: Option<u64>,
    ) -> impl Stream<Item = Result<Bytes, Infallible>> + Send + 'static {
        let events = self
            .recent_events()
            .await
            .into_iter()
            .filter(|event| Self::event_matches(event, run_id.as_deref(), since_seq))
            .collect::<Vec<_>>();
        let (snapshot_bytes, state) = Self::render_actions_snapshot(events);
        let snapshot = stream::iter(snapshot_bytes.into_iter().map(Ok));
        snapshot.chain(self.actions_live_stream(state, run_id, since_seq))
    }

    /// Build a finite Actions-style plain text snapshot stream.
    #[allow(dead_code)]
    pub async fn actions_snapshot_stream(
        &self,
    ) -> impl Stream<Item = Result<Bytes, Infallible>> + Send + 'static {
        self.actions_snapshot_stream_filtered(None, None).await
    }

    /// Build a finite Actions-style snapshot stream filtered by run_id and seq.
    pub async fn actions_snapshot_stream_filtered(
        &self,
        run_id: Option<String>,
        since_seq: Option<u64>,
    ) -> impl Stream<Item = Result<Bytes, Infallible>> + Send + 'static {
        let events = self
            .recent_events()
            .await
            .into_iter()
            .filter(|event| Self::event_matches(event, run_id.as_deref(), since_seq))
            .collect::<Vec<_>>();
        let (snapshot_bytes, mut state) = Self::render_actions_snapshot(events);
        let mut finalized = snapshot_bytes;
        while state.open_groups.pop().is_some() {
            finalized.push(Bytes::from("::endgroup::\n"));
        }
        stream::iter(finalized.into_iter().map(Ok))
    }

    fn actions_live_stream(
        &self,
        mut state: ActionsRenderState,
        run_id: Option<String>,
        since_seq: Option<u64>,
    ) -> impl Stream<Item = Result<Bytes, Infallible>> + Send + 'static {
        BroadcastStream::new(self.subscribe()).filter_map(move |result| {
            let run_id = run_id.clone();
            let rendered = match result {
                Ok(event) => {
                    if !Self::event_matches(&event, run_id.as_deref(), since_seq) {
                        None
                    } else {
                        Some(Ok(Bytes::from(Self::render_actions_event(&event, &mut state))))
                    }
                }
                Err(BroadcastStreamRecvError::Lagged(_)) => None,
            };
            async move { rendered }
        })
    }

    fn render_actions_snapshot(events: Vec<LogEvent>) -> (Vec<Bytes>, ActionsRenderState) {
        let mut state = ActionsRenderState::default();
        let mut lines = Vec::with_capacity(events.len());
        for event in events {
            lines.push(Bytes::from(Self::render_actions_event(&event, &mut state)));
        }
        (lines, state)
    }

    fn render_actions_event(event: &LogEvent, state: &mut ActionsRenderState) -> String {
        let workflow = event.workflow.as_deref().unwrap_or("workflow");
        let step = event.step.as_deref().unwrap_or("step");

        if matches!(
            event.event.as_deref(),
            Some("annotation_error" | "annotation_warning" | "annotation_notice" | "annotation_debug")
        ) && event.msg.starts_with("::")
        {
            return format!("{}\n", event.msg);
        }

        if matches!(event.event.as_deref(), Some("group_start")) {
            let title = if event.msg.trim().is_empty() {
                format!("[{workflow}] {step}")
            } else {
                event.msg.clone()
            };
            state.open_groups.push(title.clone());
            return format!("::group::{title}\n");
        }

        if matches!(event.event.as_deref(), Some("group_end")) {
            if state.open_groups.pop().is_some() {
                return "::endgroup::\n".to_string();
            }
            return String::new();
        }

        if matches!(event.event.as_deref(), Some("command")) {
            return format!("{}\n", event.msg);
        }

        if event.msg == "executing step" {
            let mut output = String::new();
            while state.open_groups.pop().is_some() {
                output.push_str("::endgroup::\n");
            }
            let title = format!("[{workflow}] {step}");
            output.push_str(&format!("::group::{title}\n"));
            state.open_groups.push(title);
            return output;
        }

        if event.msg == "workflow completed" {
            let mut output = String::new();
            while state.open_groups.pop().is_some() {
                output.push_str("::endgroup::\n");
            }
            let status = if event.success == Some(true) {
                "success"
            } else {
                "failure"
            };
            output.push_str(&format!(
                "::notice title=workflow {status}::[{workflow}] duration={}ms\n",
                event.duration_ms.unwrap_or(0),
            ));
            return output;
        }

        if matches!(event.event.as_deref(), Some("skipped")) {
            return format!("::notice title=step skipped::[{workflow}/{step}] {}\n", event.msg);
        }

        let scoped_message = if event.workflow.is_some() && event.step.is_some() {
            format!("[{workflow}/{step}] {}", event.msg)
        } else if event.workflow.is_some() {
            format!("[{workflow}] {}", event.msg)
        } else {
            event.msg.clone()
        };

        match event.level.as_str() {
            "error" => format!("::error::{scoped_message}\n"),
            "warn" => format!("::warning::{scoped_message}\n"),
            "debug" => format!("::debug::{scoped_message}\n"),
            _ => format!("{scoped_message}\n"),
        }
    }

    async fn write_event(&self, event: &LogEvent) -> Result<(), MatrixError> {
        let mut file_state = self.file_state.lock().await;
        let line = serde_json::to_string(event).map_err(|error| {
            MatrixError::Serialization(format!("log serialization failed: {error}"))
        })?;
        let line = format!("{line}\n");

        let metadata = fs::metadata(&file_state.path).await?;
        if metadata.len() + line.len() as u64 > file_state.max_bytes {
            self.rotate_logs(&mut file_state).await?;
        }

        let mut file = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&file_state.path)
            .await?;
        file.write_all(line.as_bytes()).await?;
        file.flush().await?;
        Ok(())
    }

    async fn rotate_logs(&self, file_state: &mut FileLogState) -> Result<(), MatrixError> {
        let timestamp = unix_timestamp_now()?;
        let rotated_name = format!("agent-{timestamp}.ndjson");
        let rotated_path = file_state
            .path
            .parent()
            .unwrap_or_else(|| std::path::Path::new("."))
            .join(rotated_name);
        fs::rename(&file_state.path, rotated_path).await?;
        fs::write(&file_state.path, "").await?;

        let directory = file_state
            .path
            .parent()
            .unwrap_or_else(|| std::path::Path::new("."));
        let mut entries = fs::read_dir(directory).await?;
        let mut files = Vec::new();
        while let Some(entry) = entries.next_entry().await? {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name.starts_with("agent-") && name.ends_with(".ndjson") {
                files.push(entry.path());
            }
        }
        files.sort();
        if files.len() > file_state.max_files {
            for path in &files[..files.len() - file_state.max_files] {
                let _ = fs::remove_file(path).await;
            }
        }
        Ok(())
    }
}
