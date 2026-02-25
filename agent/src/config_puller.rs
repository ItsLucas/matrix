use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use aws_config::BehaviorVersion;
use aws_config::Region;
use aws_sdk_s3::Client;
use aws_sdk_s3::config::Credentials;
use aws_sdk_s3::config::SharedCredentialsProvider;
use serde::Serialize;
use tracing::info;

use matrix_common::auth::unix_timestamp_now;
use matrix_common::config::ConfigStoreConfig;
use matrix_common::error::MatrixError;
use matrix_common::object_store::{s3_get_text, s3_put_text};
use matrix_common::workflow::{
    PendingWorkflowQueue, Workflow, parse_pending_queue_toml, parse_workflow_toml,
    serialize_pending_queue_toml,
};

/// Object storage operations used by the agent.
#[async_trait]
pub trait ObjectStore: Send + Sync {
    /// Get object content as UTF-8 text.
    async fn get_text(&self, key: &str) -> Result<Option<String>, MatrixError>;

    /// Put object content as UTF-8 text.
    async fn put_text(&self, key: &str, value: &str) -> Result<(), MatrixError>;
}

/// S3-compatible object store implementation for AWS S3 and Cloudflare R2.
pub struct S3ObjectStore {
    client: Client,
    bucket: String,
}

impl S3ObjectStore {
    /// Build an S3-compatible object store from config.
    pub async fn new(config: &ConfigStoreConfig) -> Result<Self, MatrixError> {
        let region = config.region.clone().unwrap_or_else(|| "auto".to_string());
        let credentials = Credentials::new(
            config.access_key.clone(),
            config.secret_key.clone(),
            None,
            None,
            "matrix-agent",
        );

        let shared_config = aws_config::defaults(BehaviorVersion::latest())
            .credentials_provider(SharedCredentialsProvider::new(credentials))
            .region(Region::new(region))
            .endpoint_url(config.endpoint.clone())
            .load()
            .await;

        let client_config = aws_sdk_s3::config::Builder::from(&shared_config)
            .force_path_style(true)
            .build();
        let client = Client::from_conf(client_config);
        Ok(Self {
            client,
            bucket: config.bucket.clone(),
        })
    }
}

#[async_trait]
impl ObjectStore for S3ObjectStore {
    async fn get_text(&self, key: &str) -> Result<Option<String>, MatrixError> {
        s3_get_text(&self.client, &self.bucket, key).await
    }

    async fn put_text(&self, key: &str, value: &str) -> Result<(), MatrixError> {
        s3_put_text(&self.client, &self.bucket, key, value).await
    }
}

/// Pulled config payload from object store.
#[derive(Debug, Clone)]
pub struct PulledConfig {
    /// Optional pending workflow for execution.
    pub pending_workflow: Option<PendingWorkflow>,
    /// Optional raw agent config TOML.
    pub agent_config: Option<String>,
    /// Optional raw global config TOML.
    pub global_config: Option<String>,
}

/// Pending workflow item fetched from queue head.
#[derive(Debug, Clone)]
pub struct PendingWorkflow {
    /// Object storage key for workflow payload.
    pub key: String,
    /// Parsed workflow payload.
    pub workflow: Workflow,
}

/// Pulls agent workflow/config from object storage.
pub struct ConfigPuller {
    agent_id: String,
    agent_addr: String,
    version: String,
    store: Arc<dyn ObjectStore>,
    completed_counter: AtomicU64,
}

impl ConfigPuller {
    /// Create a new config puller.
    pub fn new(
        agent_id: String,
        agent_addr: String,
        version: String,
        store: Arc<dyn ObjectStore>,
    ) -> Self {
        Self {
            agent_id,
            agent_addr,
            version,
            store,
            completed_counter: AtomicU64::new(1),
        }
    }

    /// Pull pending workflow and latest agent config.
    pub async fn pull(&self) -> Result<PulledConfig, MatrixError> {
        let pending_key = format!("agents/{}/pending.toml", self.agent_id);
        let config_key = format!("agents/{}/config.toml", self.agent_id);
        let global_key = "global.toml";

        let pending_text = self.store.get_text(&pending_key).await?;
        let pending_workflow = match pending_text {
            Some(value) => {
                let queue = parse_pending_queue_toml(&value)?;
                if queue.workflows.is_empty() {
                    None
                } else {
                    let workflow_key = queue.workflows[0].clone();
                    let workflow_text =
                        self.store.get_text(&workflow_key).await?.ok_or_else(|| {
                            MatrixError::Storage(format!(
                                "pending workflow {workflow_key} not found"
                            ))
                        })?;
                    let workflow = parse_workflow_toml(&workflow_text)?;

                    Some(PendingWorkflow {
                        key: workflow_key,
                        workflow,
                    })
                }
            }
            None => None,
        };
        let agent_config = self.store.get_text(&config_key).await?;
        let global_config = self.store.get_text(global_key).await?;
        Ok(PulledConfig {
            pending_workflow,
            agent_config,
            global_config,
        })
    }

    /// Acknowledge and remove a pending workflow key from queue.
    pub async fn ack_pending_workflow(&self, workflow_key: &str) -> Result<(), MatrixError> {
        let pending_key = format!("agents/{}/pending.toml", self.agent_id);
        let Some(pending_text) = self.store.get_text(&pending_key).await? else {
            return Ok(());
        };

        let mut queue = parse_pending_queue_toml(&pending_text)?;
        if let Some(position) = queue.workflows.iter().position(|key| key == workflow_key) {
            self.archive_completed_workflow(workflow_key).await?;
            queue.workflows.remove(position);
            let updated_queue = serialize_pending_queue_toml(&PendingWorkflowQueue {
                workflows: queue.workflows,
            })?;
            self.store.put_text(&pending_key, &updated_queue).await?;
        }

        Ok(())
    }

    async fn archive_completed_workflow(&self, workflow_key: &str) -> Result<(), MatrixError> {
        let Some(workflow_text) = self.store.get_text(workflow_key).await? else {
            return Ok(());
        };

        let timestamp = unix_timestamp_now()?;
        let sequence = self.completed_counter.fetch_add(1, Ordering::Relaxed);
        let archive_key =
            format!("agents/{}/completed/{timestamp}-{sequence}.toml", self.agent_id);
        self.store.put_text(&archive_key, &workflow_text).await
    }

    /// Write bootstrap ready report to object storage.
    pub async fn report_ready(&self) -> Result<(), MatrixError> {
        #[derive(Debug, Serialize)]
        struct ReadyReport<'a> {
            agent_id: &'a str,
            version: &'a str,
            addr: &'a str,
            timestamp: i64,
        }

        let timestamp = unix_timestamp_now()?;
        let payload = ReadyReport {
            agent_id: &self.agent_id,
            version: &self.version,
            addr: &self.agent_addr,
            timestamp,
        };
        let content = serde_json::to_string(&payload).map_err(|error| {
            MatrixError::Serialization(format!("ready report serialization failed: {error}"))
        })?;
        let key = format!("agents/{}/ready.json", self.agent_id);
        self.store.put_text(&key, &content).await?;
        info!(agent_id = %self.agent_id, "reported ready state");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use tokio::sync::Mutex;

    use super::*;

    struct MockStore {
        values: Mutex<HashMap<String, String>>,
    }

    impl MockStore {
        fn new(values: HashMap<String, String>) -> Self {
            Self {
                values: Mutex::new(values),
            }
        }

        async fn get(&self, key: &str) -> Option<String> {
            self.values.lock().await.get(key).cloned()
        }
    }

    #[async_trait]
    impl ObjectStore for MockStore {
        async fn get_text(&self, key: &str) -> Result<Option<String>, MatrixError> {
            Ok(self.values.lock().await.get(key).cloned())
        }

        async fn put_text(&self, key: &str, value: &str) -> Result<(), MatrixError> {
            self.values
                .lock()
                .await
                .insert(key.to_string(), value.to_string());
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_pull_returns_workflow_and_config_when_present() {
        let mut values = HashMap::new();
        values.insert(
            "agents/agent-1/pending.toml".to_string(),
            "workflows = [\"workflows/agent-1/wf-1.toml\"]\n".to_string(),
        );
        values.insert(
            "workflows/agent-1/wf-1.toml".to_string(),
            r#"
name = "deploy"

[[steps]]
name = "run"
run = "echo hi"
"#
            .to_string(),
        );
        values.insert(
            "agents/agent-1/config.toml".to_string(),
            "[agent]\nid = \"agent-1\"".to_string(),
        );
        values.insert(
            "global.toml".to_string(),
            "[config_store]\npoll_interval = 42".to_string(),
        );

        let store = Arc::new(MockStore::new(values));
        let puller = ConfigPuller::new(
            "agent-1".to_string(),
            "127.0.0.1:8080".to_string(),
            "0.1.0".to_string(),
            store.clone(),
        );

        let pulled = puller.pull().await.expect("pull should succeed");
        assert_eq!(
            pulled
                .pending_workflow
                .as_ref()
                .map(|item| item.workflow.name.as_str()),
            Some("deploy")
        );
        assert_eq!(
            pulled.agent_config.as_deref(),
            Some("[agent]\nid = \"agent-1\"")
        );
        assert_eq!(
            pulled.global_config.as_deref(),
            Some("[config_store]\npoll_interval = 42")
        );
        let pending_after = store
            .get("agents/agent-1/pending.toml")
            .await
            .expect("pending should exist");
        let queue = parse_pending_queue_toml(&pending_after).expect("queue should parse");
        assert_eq!(queue.workflows, vec!["workflows/agent-1/wf-1.toml"]);

        puller
            .ack_pending_workflow("workflows/agent-1/wf-1.toml")
            .await
            .expect("ack should succeed");
        let pending_after_ack = store
            .get("agents/agent-1/pending.toml")
            .await
            .expect("pending should exist");
        let queue_after_ack =
            parse_pending_queue_toml(&pending_after_ack).expect("queue should parse");
        assert!(queue_after_ack.workflows.is_empty());
    }

    #[tokio::test]
    async fn test_pull_returns_none_when_objects_missing() {
        let store = Arc::new(MockStore::new(HashMap::new()));
        let puller = ConfigPuller::new(
            "agent-2".to_string(),
            "127.0.0.1:8081".to_string(),
            "0.1.0".to_string(),
            store,
        );

        let pulled = puller.pull().await.expect("pull should succeed");
        assert!(pulled.pending_workflow.is_none());
        assert!(pulled.agent_config.is_none());
        assert!(pulled.global_config.is_none());
    }

    #[tokio::test]
    async fn test_ack_pending_workflow_archives_completed_workflow() {
        let workflow_key = "workflows/agent-6/wf-1.toml";
        let workflow_text = "name = \"deploy\"\n\n[[steps]]\nname = \"run\"\nrun = \"echo hi\"\n";
        let mut values = HashMap::new();
        values.insert(
            "agents/agent-6/pending.toml".to_string(),
            format!("workflows = [\"{workflow_key}\"]\n"),
        );
        values.insert(workflow_key.to_string(), workflow_text.to_string());

        let store = Arc::new(MockStore::new(values));
        let puller = ConfigPuller::new(
            "agent-6".to_string(),
            "127.0.0.1:8086".to_string(),
            "0.1.0".to_string(),
            store.clone(),
        );

        puller
            .ack_pending_workflow(workflow_key)
            .await
            .expect("ack should succeed");

        let pending = store
            .get("agents/agent-6/pending.toml")
            .await
            .expect("pending should exist");
        let queue = parse_pending_queue_toml(&pending).expect("queue should parse");
        assert!(queue.workflows.is_empty());

        let keys = store.values.lock().await.keys().cloned().collect::<Vec<_>>();
        let archived_key = keys
            .iter()
            .find(|key| key.starts_with("agents/agent-6/completed/") && key.ends_with(".toml"))
            .expect("archive key should exist");
        let archived = store
            .get(archived_key)
            .await
            .expect("archived workflow should be stored");
        assert_eq!(archived, workflow_text);
    }

    #[tokio::test]
    async fn test_pull_rejects_invalid_workflow_payload() {
        let mut values = HashMap::new();
        values.insert(
            "agents/agent-3/pending.toml".to_string(),
            "workflows = [\"workflows/agent-3/wf-bad.toml\"]\n".to_string(),
        );
        values.insert(
            "workflows/agent-3/wf-bad.toml".to_string(),
            "name = \"broken\"\n[[steps]]\nname = \"oops\"\n".to_string(),
        );

        let store = Arc::new(MockStore::new(values));
        let puller = ConfigPuller::new(
            "agent-3".to_string(),
            "127.0.0.1:8082".to_string(),
            "0.1.0".to_string(),
            store,
        );

        let error = puller
            .pull()
            .await
            .expect_err("invalid workflow should fail");
        assert!(matches!(error, MatrixError::Workflow(_)));
    }

    #[tokio::test]
    async fn test_pull_fails_when_pending_workflow_object_missing() {
        let mut values = HashMap::new();
        values.insert(
            "agents/agent-5/pending.toml".to_string(),
            "workflows = [\"workflows/agent-5/missing.toml\"]\n".to_string(),
        );

        let store = Arc::new(MockStore::new(values));
        let puller = ConfigPuller::new(
            "agent-5".to_string(),
            "127.0.0.1:8085".to_string(),
            "0.1.0".to_string(),
            store,
        );

        let error = puller
            .pull()
            .await
            .expect_err("missing workflow object should fail");
        assert!(matches!(error, MatrixError::Storage(_)));
    }

    #[tokio::test]
    async fn test_report_ready_writes_json_payload() {
        let store = Arc::new(MockStore::new(HashMap::new()));
        let puller = ConfigPuller::new(
            "agent-4".to_string(),
            "10.0.0.10:8080".to_string(),
            "0.2.0".to_string(),
            store.clone(),
        );

        puller
            .report_ready()
            .await
            .expect("ready report should be written");

        let content = store
            .get("agents/agent-4/ready.json")
            .await
            .expect("ready report should exist");
        let value: serde_json::Value = serde_json::from_str(&content).expect("valid json");
        assert_eq!(
            value.get("agent_id").and_then(serde_json::Value::as_str),
            Some("agent-4")
        );
        assert_eq!(
            value.get("version").and_then(serde_json::Value::as_str),
            Some("0.2.0")
        );
        assert_eq!(
            value.get("addr").and_then(serde_json::Value::as_str),
            Some("10.0.0.10:8080")
        );
        assert!(
            value
                .get("timestamp")
                .and_then(serde_json::Value::as_i64)
                .is_some()
        );
    }
}
