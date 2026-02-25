use std::cmp::Ordering;
use std::path::Path;

use serde::Serialize;
use tokio::fs;
use tokio::io::AsyncWriteExt;

use matrix_common::error::MatrixError;
use matrix_common::release::{
    parse_release_manifest_json, verify_artifact_sha256, verify_release_manifest,
};

/// Result of a single update attempt.
#[derive(Debug, Clone)]
pub struct UpdateOutcome {
    /// Status event name for workflow logs.
    pub status_event: &'static str,
    /// Human-readable result message.
    pub message: String,
}

/// Updater runtime used by the `agent/update` step.
pub struct AgentUpdater {
    current_version: String,
    current_arch: String,
}

impl AgentUpdater {
    /// Create a new updater bound to current process version and architecture.
    pub fn new(current_version: String) -> Self {
        Self {
            current_version,
            current_arch: std::env::consts::ARCH.to_string(),
        }
    }

    /// Apply an update from manifest URL/path with checksum and signature verification.
    pub async fn update(
        &self,
        manifest_source: &str,
        signing_secret: &str,
        install_dir: &Path,
    ) -> Result<UpdateOutcome, MatrixError> {
        let manifest_text = read_text_source(manifest_source).await?;
        let manifest = parse_release_manifest_json(&manifest_text)?;
        verify_release_manifest(&manifest, signing_secret)?;

        if manifest.arch != self.current_arch {
            return Err(MatrixError::StepExecution(format!(
                "release arch mismatch: expected {}, got {}",
                self.current_arch, manifest.arch
            )));
        }

        if let Some(minimum) = manifest.min_agent_version.as_deref()
            && compare_versions(&self.current_version, minimum) == Ordering::Less
        {
            return Err(MatrixError::StepExecution(format!(
                "agent version {} does not satisfy min_agent_version {}",
                self.current_version, minimum
            )));
        }

        fs::create_dir_all(install_dir).await?;
        let state_path = install_dir.join("update-state.json");
        write_state(
            &state_path,
            &UpdateState {
                current: self.current_version.clone(),
                previous: self.current_version.clone(),
                target: manifest.version.clone(),
                status: "verifying".to_string(),
            },
        )
        .await?;

        let artifact = match read_bytes_source(&manifest.url).await {
            Ok(value) => value,
            Err(error) => {
                write_state(
                    &state_path,
                    &UpdateState {
                        current: self.current_version.clone(),
                        previous: self.current_version.clone(),
                        target: manifest.version.clone(),
                        status: "rolled_back".to_string(),
                    },
                )
                .await?;
                return Err(MatrixError::StepExecution(format!(
                    "update artifact download failed and rolled back: {error}"
                )));
            }
        };

        if let Err(error) = verify_artifact_sha256(&artifact, &manifest.sha256) {
            write_state(
                &state_path,
                &UpdateState {
                    current: self.current_version.clone(),
                    previous: self.current_version.clone(),
                    target: manifest.version.clone(),
                    status: "rolled_back".to_string(),
                },
            )
            .await?;
            return Err(MatrixError::StepExecution(format!(
                "artifact verification failed and rolled back: {error}"
            )));
        }

        let version_dir = install_dir.join("versions").join(&manifest.version);
        fs::create_dir_all(&version_dir).await?;
        let staged_path = version_dir.join("matrix-agent.new");
        let final_path = version_dir.join("matrix-agent");

        let mut file = fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&staged_path)
            .await?;
        file.write_all(&artifact).await?;
        file.flush().await?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            let mut permissions = file.metadata().await?.permissions();
            permissions.set_mode(0o755);
            fs::set_permissions(&staged_path, permissions).await?;
        }
        drop(file);
        fs::rename(&staged_path, &final_path).await?;

        let current_link = install_dir.join("current");
        let previous_target = read_symlink_target(&current_link).await?;
        replace_symlink_atomic(&final_path, &current_link).await?;

        if let Err(error) = verify_switched_binary_health(&final_path).await {
            rollback_symlink(&current_link, previous_target.as_deref()).await?;
            write_state(
                &state_path,
                &UpdateState {
                    current: self.current_version.clone(),
                    previous: self.current_version.clone(),
                    target: manifest.version.clone(),
                    status: "rolled_back".to_string(),
                },
            )
            .await?;
            return Err(MatrixError::StepExecution(format!(
                "post-switch health check failed and rolled back: {error}"
            )));
        }

        write_state(
            &state_path,
            &UpdateState {
                current: manifest.version.clone(),
                previous: self.current_version.clone(),
                target: manifest.version.clone(),
                status: "updated".to_string(),
            },
        )
        .await?;

        Ok(UpdateOutcome {
            status_event: "updated",
            message: format!(
                "update applied to version {} for arch {}",
                manifest.version, manifest.arch
            ),
        })
    }
}

#[derive(Debug, Serialize)]
struct UpdateState {
    current: String,
    previous: String,
    target: String,
    status: String,
}

async fn write_state(path: &Path, state: &UpdateState) -> Result<(), MatrixError> {
    let content = serde_json::to_string(state).map_err(|error| {
        MatrixError::Serialization(format!("failed to serialize update state: {error}"))
    })?;
    fs::write(path, content).await?;
    Ok(())
}

async fn replace_symlink_atomic(target: &Path, link: &Path) -> Result<(), MatrixError> {
    let temp_link = link.with_extension("next");
    if fs::try_exists(&temp_link).await? {
        fs::remove_file(&temp_link).await?;
    }
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(target, &temp_link).map_err(|error| {
            MatrixError::StepExecution(format!("symlink switch failed: {error}"))
        })?;
        fs::rename(&temp_link, link).await.map_err(|error| {
            MatrixError::StepExecution(format!("atomic symlink swap failed: {error}"))
        })?;
    }
    #[cfg(not(unix))]
    {
        let _ = target;
        return Err(MatrixError::StepExecution(
            "atomic symlink switch is only supported on unix targets".to_string(),
        ));
    }
    Ok(())
}

async fn read_symlink_target(link: &Path) -> Result<Option<std::path::PathBuf>, MatrixError> {
    if !fs::try_exists(link).await? {
        return Ok(None);
    }
    match fs::read_link(link).await {
        Ok(path) => Ok(Some(path)),
        Err(error) => Err(MatrixError::StepExecution(format!(
            "read current symlink failed: {error}"
        ))),
    }
}

async fn rollback_symlink(link: &Path, previous_target: Option<&Path>) -> Result<(), MatrixError> {
    if let Some(target) = previous_target {
        replace_symlink_atomic(target, link).await?;
        return Ok(());
    }
    if fs::try_exists(link).await? {
        fs::remove_file(link).await?;
    }
    Ok(())
}

async fn verify_switched_binary_health(path: &Path) -> Result<(), MatrixError> {
    let output = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        tokio::process::Command::new(path).arg("--version").output(),
    )
    .await
    .map_err(|_| MatrixError::StepExecution("health check timed out".to_string()))?
    .map_err(|error| MatrixError::StepExecution(format!("health check launch failed: {error}")))?;

    if !output.status.success() {
        return Err(MatrixError::StepExecution(format!(
            "health check failed with status {}",
            output.status
        )));
    }
    Ok(())
}

async fn read_text_source(source: &str) -> Result<String, MatrixError> {
    if source.starts_with("http://") || source.starts_with("https://") {
        let response = reqwest::get(source)
            .await
            .map_err(|error| MatrixError::Http(format!("failed to fetch {source}: {error}")))?;
        if !response.status().is_success() {
            return Err(MatrixError::Http(format!(
                "failed to fetch {source}: status {}",
                response.status()
            )));
        }
        return response.text().await.map_err(|error| {
            MatrixError::Http(format!("failed to decode response body: {error}"))
        });
    }

    let local_path = source.strip_prefix("file://").unwrap_or(source);
    fs::read_to_string(local_path)
        .await
        .map_err(MatrixError::from)
}

async fn read_bytes_source(source: &str) -> Result<Vec<u8>, MatrixError> {
    if source.starts_with("http://") || source.starts_with("https://") {
        let response = reqwest::get(source)
            .await
            .map_err(|error| MatrixError::Http(format!("failed to fetch {source}: {error}")))?;
        if !response.status().is_success() {
            return Err(MatrixError::Http(format!(
                "failed to fetch {source}: status {}",
                response.status()
            )));
        }
        return response
            .bytes()
            .await
            .map(|value| value.to_vec())
            .map_err(|error| {
                MatrixError::Http(format!("failed to decode response body: {error}"))
            });
    }

    let local_path = source.strip_prefix("file://").unwrap_or(source);
    fs::read(local_path).await.map_err(MatrixError::from)
}

fn compare_versions(left: &str, right: &str) -> Ordering {
    let left_parts = parse_version_parts(left);
    let right_parts = parse_version_parts(right);

    for index in 0..3 {
        let left_value = *left_parts.get(index).unwrap_or(&0);
        let right_value = *right_parts.get(index).unwrap_or(&0);
        match left_value.cmp(&right_value) {
            Ordering::Equal => continue,
            ordering => return ordering,
        }
    }

    Ordering::Equal
}

fn parse_version_parts(version: &str) -> Vec<u64> {
    version
        .trim_start_matches('v')
        .split('.')
        .take(3)
        .map(|part| part.parse::<u64>().unwrap_or(0))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_compare_versions() {
        assert_eq!(compare_versions("0.2.0", "0.1.9"), Ordering::Greater);
        assert_eq!(compare_versions("1.0.0", "1.0.0"), Ordering::Equal);
        assert_eq!(compare_versions("v0.1.0", "0.2.0"), Ordering::Less);
    }

    #[tokio::test]
    async fn test_read_text_source_from_file() {
        let path = std::env::temp_dir().join("matrix-manifest-test.json");
        fs::write(&path, "ok").await.expect("write file");
        let value = read_text_source(path.to_str().expect("utf8 path"))
            .await
            .expect("read file");
        assert_eq!(value, "ok");
        let _ = fs::remove_file(path).await;
    }

    #[tokio::test]
    async fn test_update_writes_staged_binary_and_state() {
        let base = std::env::temp_dir().join(format!(
            "matrix-updater-test-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|value| value.as_nanos())
                .unwrap_or_default()
        ));
        fs::create_dir_all(&base).await.expect("mkdir");
        let artifact_path = base.join("artifact.bin");
        let artifact_bytes = b"#!/bin/sh\necho matrix-agent test\n";
        fs::write(&artifact_path, artifact_bytes)
            .await
            .expect("write artifact");

        let digest = {
            use sha2::Digest;

            let mut hasher = sha2::Sha256::new();
            hasher.update(artifact_bytes);
            let bytes = hasher.finalize();
            bytes
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        };

        let mut manifest = matrix_common::release::ReleaseManifest {
            version: "0.2.0".to_string(),
            arch: std::env::consts::ARCH.to_string(),
            url: format!("file://{}", artifact_path.display()),
            sha256: digest,
            signature: String::new(),
            min_agent_version: Some("0.1.0".to_string()),
        };
        manifest.signature =
            matrix_common::release::sign_release_manifest(&manifest, "secret").expect("sign");
        let manifest_path = base.join("manifest.json");
        fs::write(
            &manifest_path,
            serde_json::to_string(&manifest).expect("serialize manifest"),
        )
        .await
        .expect("write manifest");

        let updater = AgentUpdater::new("0.1.0".to_string());
        let outcome = updater
            .update(
                &format!("file://{}", manifest_path.display()),
                "secret",
                &base.join("install"),
            )
            .await
            .expect("update should succeed");

        assert_eq!(outcome.status_event, "updated");
        let installed = base.join("install/versions/0.2.0/matrix-agent");
        assert!(fs::try_exists(installed).await.expect("exists check"));
        let _ = fs::remove_dir_all(base).await;
    }
}
