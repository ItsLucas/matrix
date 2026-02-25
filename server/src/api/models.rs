use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Serialize)]
pub(super) struct AgentInfo {
    pub(super) id: String,
    pub(super) addr: String,
    pub(super) source: String,
    pub(super) version: Option<String>,
    pub(super) ready_timestamp: Option<i64>,
}

#[derive(Debug, Serialize)]
pub(super) struct NotifyResponse {
    pub(super) status: String,
    pub(super) agent_id: String,
    pub(super) code: u16,
    pub(super) body: Option<Value>,
}

#[derive(Debug, Serialize)]
pub(super) struct BatchNotifyResponse {
    pub(super) status: String,
    pub(super) notified: usize,
    pub(super) failed: usize,
    pub(super) results: Vec<NotifyResponse>,
}

#[derive(Debug, Deserialize)]
pub(super) struct BatchNotifyRequest {
    #[serde(default)]
    pub(super) agent_ids: Vec<String>,
}

#[derive(Debug, Deserialize)]
pub(super) struct AssignWorkflowRequest {
    pub(super) workflow_toml: Option<String>,
    pub(super) workflow_name: Option<String>,
    #[serde(default)]
    pub(super) notify: bool,
}

#[derive(Debug, Deserialize)]
pub(super) struct UploadWorkflowRequest {
    pub(super) name: String,
    pub(super) workflow_toml: String,
    #[serde(default)]
    pub(super) overwrite: bool,
}

#[derive(Debug, Serialize)]
pub(super) struct WorkflowTemplateInfo {
    pub(super) name: String,
    pub(super) key: String,
}

#[derive(Debug, Serialize)]
pub(super) struct UploadWorkflowResponse {
    pub(super) status: String,
    pub(super) name: String,
    pub(super) key: String,
    pub(super) overwritten: bool,
}

#[derive(Debug, Deserialize)]
pub(super) struct AssignSelfUpdateRequest {
    pub(super) manifest_url: String,
    pub(super) signing_secret: String,
    pub(super) install_dir: Option<String>,
    #[serde(default)]
    pub(super) notify: bool,
}

#[derive(Debug, Serialize)]
pub(super) struct AssignResponse {
    pub(super) status: String,
    pub(super) agent_id: String,
    pub(super) key: String,
    pub(super) notify_status: Option<u16>,
}

#[derive(Debug, Deserialize)]
pub(super) struct StorageInitRequest {
    #[serde(default = "default_true")]
    pub(super) create_placeholders: bool,
    #[serde(default = "default_true")]
    pub(super) write_bootstrap_marker: bool,
}

#[derive(Debug, Serialize)]
pub(super) struct StorageInitResponse {
    pub(super) status: String,
    pub(super) bucket: String,
    pub(super) created: bool,
    pub(super) placeholders_written: usize,
    pub(super) bootstrap_marker_written: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Serialize)]
pub(super) struct ErrorResponse {
    pub(super) error: String,
}
