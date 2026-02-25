use aws_config::BehaviorVersion;
use aws_config::Region;
use aws_sdk_s3::Client;
use aws_sdk_s3::config::Credentials;
use aws_sdk_s3::config::SharedCredentialsProvider;
use serde::Deserialize;

use matrix_common::auth::unix_timestamp_now;
use matrix_common::config::ConfigStoreConfig;
use matrix_common::error::MatrixError;
use matrix_common::object_store::{s3_get_text, s3_put_text};

#[derive(Debug, Deserialize, Clone)]
pub(crate) struct ReadyReport {
    pub(crate) agent_id: String,
    pub(crate) version: String,
    pub(crate) addr: String,
    pub(crate) timestamp: i64,
}

pub(crate) struct S3ObjectStore {
    client: Client,
    pub(crate) bucket: String,
}

pub(crate) struct StorageInitOutcome {
    pub(crate) created: bool,
    pub(crate) placeholders_written: usize,
    pub(crate) bootstrap_marker_written: bool,
}

impl S3ObjectStore {
    pub(crate) async fn new(config: &ConfigStoreConfig) -> Result<Self, MatrixError> {
        let region = config.region.clone().unwrap_or_else(|| "auto".to_string());
        let credentials = Credentials::new(
            config.access_key.clone(),
            config.secret_key.clone(),
            None,
            None,
            "matrix-server",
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

    pub(crate) async fn list_ready_reports(&self) -> Result<Vec<ReadyReport>, MatrixError> {
        let mut token: Option<String> = None;
        let mut reports = Vec::new();

        loop {
            let mut request = self
                .client
                .list_objects_v2()
                .bucket(&self.bucket)
                .prefix("agents/");

            if let Some(ref continuation_token) = token {
                request = request.continuation_token(continuation_token);
            }

            let response = request.send().await.map_err(|error| {
                MatrixError::Storage(format!("list ready reports failed: {error}"))
            })?;

            for object in response.contents() {
                let Some(key) = object.key() else {
                    continue;
                };
                if !key.ends_with("/ready.json") {
                    continue;
                }

                let report = self.get_ready_report(key).await?;
                reports.push(report);
            }

            token = response.next_continuation_token().map(str::to_string);
            if token.is_none() {
                break;
            }
        }

        Ok(reports)
    }

    pub(crate) async fn list_keys(&self, prefix: &str) -> Result<Vec<String>, MatrixError> {
        let mut token: Option<String> = None;
        let mut keys = Vec::new();

        loop {
            let mut request = self
                .client
                .list_objects_v2()
                .bucket(&self.bucket)
                .prefix(prefix);

            if let Some(ref continuation_token) = token {
                request = request.continuation_token(continuation_token);
            }

            let response = request
                .send()
                .await
                .map_err(|error| MatrixError::Storage(format!("list keys failed: {error}")))?;

            for object in response.contents() {
                let Some(key) = object.key() else {
                    continue;
                };
                keys.push(key.to_string());
            }

            token = response.next_continuation_token().map(str::to_string);
            if token.is_none() {
                break;
            }
        }

        Ok(keys)
    }

    pub(crate) async fn ensure_bucket_initialized(
        &self,
        create_placeholders: bool,
        write_bootstrap_marker: bool,
    ) -> Result<StorageInitOutcome, MatrixError> {
        let created = match self
            .client
            .create_bucket()
            .bucket(&self.bucket)
            .send()
            .await
        {
            Ok(_) => true,
            Err(error) => {
                let message = error.to_string();
                if is_bucket_already_exists_error(&message) {
                    false
                } else {
                    let head_result = self.client.head_bucket().bucket(&self.bucket).send().await;
                    if let Err(head_error) = head_result {
                        return Err(MatrixError::Storage(format!(
                            "create bucket {} failed: {message}; head bucket failed: {}",
                            self.bucket, head_error
                        )));
                    }
                    false
                }
            }
        };

        let mut placeholders_written = 0usize;
        if create_placeholders {
            for key in ["agents/.keep", "workflows/.keep", "completed/.keep"] {
                self.put_text(key, "").await?;
                placeholders_written = placeholders_written.saturating_add(1);
            }
        }

        let bootstrap_marker_written = if write_bootstrap_marker {
            let timestamp = unix_timestamp_now()?;
            let payload = serde_json::json!({
                "initialized_at": timestamp,
                "bucket": self.bucket,
            });
            self.put_text("bootstrap/initialized.json", &payload.to_string())
                .await?;
            true
        } else {
            false
        };

        Ok(StorageInitOutcome {
            created,
            placeholders_written,
            bootstrap_marker_written,
        })
    }

    async fn get_ready_report(&self, key: &str) -> Result<ReadyReport, MatrixError> {
        let output = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await
            .map_err(|error| {
                MatrixError::Storage(format!("read ready report {key} failed: {error}"))
            })?;

        let bytes = output
            .body
            .collect()
            .await
            .map_err(|error| {
                MatrixError::Storage(format!("read ready report body {key} failed: {error}"))
            })?
            .into_bytes();

        serde_json::from_slice::<ReadyReport>(&bytes).map_err(|error| {
            MatrixError::Serialization(format!("invalid ready report {key}: {error}"))
        })
    }

    pub(crate) async fn put_text(&self, key: &str, value: &str) -> Result<(), MatrixError> {
        s3_put_text(&self.client, &self.bucket, key, value).await
    }

    pub(crate) async fn get_text(&self, key: &str) -> Result<Option<String>, MatrixError> {
        s3_get_text(&self.client, &self.bucket, key).await
    }
}

pub(crate) fn is_bucket_already_exists_error(message: &str) -> bool {
    message.contains("BucketAlreadyOwnedByYou")
        || message.contains("BucketAlreadyExists")
        || message.contains("bucket already exists")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_is_bucket_already_exists_error_matches_known_messages() {
        assert!(is_bucket_already_exists_error("BucketAlreadyOwnedByYou"));
        assert!(is_bucket_already_exists_error("BucketAlreadyExists"));
        assert!(is_bucket_already_exists_error("bucket already exists"));
        assert!(!is_bucket_already_exists_error("AccessDenied"));
    }
}
