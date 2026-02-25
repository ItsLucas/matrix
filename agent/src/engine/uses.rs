use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use tokio::process::Command;

use matrix_common::error::MatrixError;
use matrix_common::workflow::{Step, Workflow};

use super::conditions::{merged_env, substitute_env};
use crate::updater::{AgentUpdater, UpdateOutcome};

#[async_trait]
pub(super) trait UsesStepHandler: Send + Sync {
    async fn execute(
        &self,
        workflow: &Workflow,
        step: &Step,
    ) -> Result<UsesStepOutput, MatrixError>;
}

#[derive(Debug)]
pub(super) struct UsesStepOutput {
    pub(super) message: String,
    pub(super) status_event: Option<String>,
}

struct MockUsesHandler;

#[async_trait]
impl UsesStepHandler for MockUsesHandler {
    async fn execute(
        &self,
        workflow: &Workflow,
        step: &Step,
    ) -> Result<UsesStepOutput, MatrixError> {
        let env_map = merged_env(workflow, step);
        let message = step
            .with
            .get("message")
            .map(|value| {
                value.as_str().ok_or_else(|| {
                    MatrixError::StepExecution("mock/echo with.message must be string".to_string())
                })
            })
            .transpose()?
            .unwrap_or("mock uses step executed");
        Ok(UsesStepOutput {
            message: substitute_env(message, &env_map),
            status_event: None,
        })
    }
}

struct AgentUpdateUsesHandler {
    updater: Arc<AgentUpdater>,
}

#[async_trait]
impl UsesStepHandler for AgentUpdateUsesHandler {
    async fn execute(
        &self,
        workflow: &Workflow,
        step: &Step,
    ) -> Result<UsesStepOutput, MatrixError> {
        let env_map = merged_env(workflow, step);
        let manifest_source = required_with_string(step, "manifest_url", &env_map)?;
        let signing_secret = required_with_string(step, "signing_secret", &env_map)?;
        let install_dir = optional_with_string(step, "install_dir", &env_map)
            .unwrap_or_else(|| "/tmp/matrix-agent-updates".to_string());

        let outcome = self
            .updater
            .update(
                &manifest_source,
                &signing_secret,
                std::path::Path::new(&install_dir),
            )
            .await?;

        Ok(uses_output_from_update(outcome))
    }
}

enum DockerAction {
    Pull,
    Run,
    Stop,
    Remove,
    Restart,
    Exec,
}

struct DockerUsesHandler {
    action: DockerAction,
}

#[async_trait]
impl UsesStepHandler for DockerUsesHandler {
    async fn execute(
        &self,
        workflow: &Workflow,
        step: &Step,
    ) -> Result<UsesStepOutput, MatrixError> {
        let env_map = merged_env(workflow, step);
        let mut args = vec![];
        match self.action {
            DockerAction::Pull => {
                args.push("pull".to_string());
                args.push(required_with_string(step, "image", &env_map)?);
            }
            DockerAction::Run => {
                args.extend(build_docker_run_args(step, &env_map)?);
            }
            DockerAction::Stop => {
                args.push("stop".to_string());
                if let Some(timeout) = optional_with_u64(step, "timeout")? {
                    args.push("--time".to_string());
                    args.push(timeout.to_string());
                }
                args.push(required_with_string(step, "name", &env_map)?);
            }
            DockerAction::Remove => {
                args.push("rm".to_string());
                if optional_with_bool(step, "force")?.unwrap_or(false) {
                    args.push("--force".to_string());
                }
                args.push(required_with_string(step, "name", &env_map)?);
            }
            DockerAction::Restart => {
                args.push("restart".to_string());
                args.push(required_with_string(step, "name", &env_map)?);
            }
            DockerAction::Exec => {
                args.push("exec".to_string());
                args.push(required_with_string(step, "name", &env_map)?);
                let shell = optional_with_string(step, "shell", &env_map)
                    .unwrap_or_else(|| "/bin/sh".to_string());
                let command = required_with_string(step, "command", &env_map)?;
                args.push(shell);
                args.push("-c".to_string());
                args.push(command);
            }
        }

        let output = run_process_step("docker", &args).await?;
        Ok(UsesStepOutput {
            message: output,
            status_event: None,
        })
    }
}

pub(super) type UsesHandlerRegistry = HashMap<String, Arc<dyn UsesStepHandler>>;

pub(super) fn default_uses_handler_registry(updater: Arc<AgentUpdater>) -> UsesHandlerRegistry {
    let mut handlers: UsesHandlerRegistry = HashMap::new();
    handlers.insert("mock/echo".to_string(), Arc::new(MockUsesHandler));
    handlers.insert(
        "docker/pull".to_string(),
        Arc::new(DockerUsesHandler {
            action: DockerAction::Pull,
        }),
    );
    handlers.insert(
        "docker/run".to_string(),
        Arc::new(DockerUsesHandler {
            action: DockerAction::Run,
        }),
    );
    handlers.insert(
        "docker/stop".to_string(),
        Arc::new(DockerUsesHandler {
            action: DockerAction::Stop,
        }),
    );
    handlers.insert(
        "docker/remove".to_string(),
        Arc::new(DockerUsesHandler {
            action: DockerAction::Remove,
        }),
    );
    handlers.insert(
        "docker/restart".to_string(),
        Arc::new(DockerUsesHandler {
            action: DockerAction::Restart,
        }),
    );
    handlers.insert(
        "docker/exec".to_string(),
        Arc::new(DockerUsesHandler {
            action: DockerAction::Exec,
        }),
    );
    handlers.insert(
        "agent/update".to_string(),
        Arc::new(AgentUpdateUsesHandler { updater }),
    );
    handlers
}

fn uses_output_from_update(outcome: UpdateOutcome) -> UsesStepOutput {
    UsesStepOutput {
        message: outcome.message,
        status_event: Some(outcome.status_event.to_string()),
    }
}

async fn run_process_step(program: &str, args: &[String]) -> Result<String, MatrixError> {
    let mut command = Command::new(program);
    command.args(args);
    let output = command
        .output()
        .await
        .map_err(|error| MatrixError::StepExecution(format!("{program} launch failed: {error}")))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(MatrixError::StepExecution(format!(
            "{program} failed with status {}: {}",
            output.status,
            stderr.trim()
        )));
    }

    Ok(String::from_utf8_lossy(&output.stdout).to_string())
}

pub(super) fn build_docker_run_args(
    step: &Step,
    env: &HashMap<String, String>,
) -> Result<Vec<String>, MatrixError> {
    let mut args = vec!["run".to_string()];
    if optional_with_bool(step, "detach")?.unwrap_or(true) {
        args.push("-d".to_string());
    }

    let name = required_with_string(step, "name", env)?;
    let image = required_with_string(step, "image", env)?;

    args.push("--name".to_string());
    args.push(name);

    if let Some(ports) = optional_with_string_list(step, "ports", env)? {
        for port in ports {
            args.push("-p".to_string());
            args.push(port);
        }
    }

    if let Some(volumes) = optional_with_string_list(step, "volumes", env)? {
        for volume in volumes {
            args.push("-v".to_string());
            args.push(volume);
        }
    }

    if let Some(env_table) = optional_with_string_map(step, "env", env)? {
        for (key, value) in env_table {
            args.push("-e".to_string());
            args.push(format!("{key}={value}"));
        }
    }

    if let Some(labels) = optional_with_string_map(step, "labels", env)? {
        for (key, value) in labels {
            args.push("--label".to_string());
            args.push(format!("{key}={value}"));
        }
    }

    if let Some(restart) = optional_with_string(step, "restart", env) {
        args.push("--restart".to_string());
        args.push(restart);
    }

    if let Some(network) = optional_with_string(step, "network", env) {
        args.push("--network".to_string());
        args.push(network);
    }

    args.push(image);

    if let Some(command) = optional_with_string(step, "command", env) {
        args.push("/bin/sh".to_string());
        args.push("-c".to_string());
        args.push(command);
    }

    Ok(args)
}

fn required_with_string(
    step: &Step,
    key: &str,
    env: &HashMap<String, String>,
) -> Result<String, MatrixError> {
    let value = step
        .with
        .get(key)
        .ok_or_else(|| MatrixError::StepExecution(format!("{} requires with.{key}", step.name)))?;
    let value = value
        .as_str()
        .ok_or_else(|| MatrixError::StepExecution(format!("{} with.{key} must be string", step.name)))?;
    Ok(substitute_env(value, env))
}

fn optional_with_string(step: &Step, key: &str, env: &HashMap<String, String>) -> Option<String> {
    step.with
        .get(key)
        .and_then(toml::Value::as_str)
        .map(|value| substitute_env(value, env))
}

fn optional_with_u64(step: &Step, key: &str) -> Result<Option<u64>, MatrixError> {
    let Some(value) = step.with.get(key) else {
        return Ok(None);
    };
    let value = value
        .as_integer()
        .ok_or_else(|| MatrixError::StepExecution(format!("{} with.{key} must be integer", step.name)))?;
    if value < 0 {
        return Err(MatrixError::StepExecution(format!(
            "{} with.{key} must be non-negative",
            step.name
        )));
    }
    Ok(Some(value as u64))
}

fn optional_with_bool(step: &Step, key: &str) -> Result<Option<bool>, MatrixError> {
    let Some(value) = step.with.get(key) else {
        return Ok(None);
    };
    let value = value
        .as_bool()
        .ok_or_else(|| MatrixError::StepExecution(format!("{} with.{key} must be boolean", step.name)))?;
    Ok(Some(value))
}

fn optional_with_string_list(
    step: &Step,
    key: &str,
    env: &HashMap<String, String>,
) -> Result<Option<Vec<String>>, MatrixError> {
    let Some(value) = step.with.get(key) else {
        return Ok(None);
    };
    let array = value
        .as_array()
        .ok_or_else(|| MatrixError::StepExecution(format!("{} with.{key} must be array", step.name)))?;
    let mut values = Vec::with_capacity(array.len());
    for item in array {
        let raw = item.as_str().ok_or_else(|| {
            MatrixError::StepExecution(format!("{} with.{key} entries must be string", step.name))
        })?;
        values.push(substitute_env(raw, env));
    }
    Ok(Some(values))
}

fn optional_with_string_map(
    step: &Step,
    key: &str,
    env: &HashMap<String, String>,
) -> Result<Option<Vec<(String, String)>>, MatrixError> {
    let Some(value) = step.with.get(key) else {
        return Ok(None);
    };
    let table = value
        .as_table()
        .ok_or_else(|| MatrixError::StepExecution(format!("{} with.{key} must be table", step.name)))?;
    let mut values = table
        .iter()
        .map(|(k, v)| {
            let value = v.as_str().ok_or_else(|| {
                MatrixError::StepExecution(format!("{} with.{key}.{k} must be string", step.name))
            })?;
            Ok((k.clone(), substitute_env(value, env)))
        })
        .collect::<Result<Vec<_>, MatrixError>>()?;
    values.sort_by(|left, right| left.0.cmp(&right.0));
    Ok(Some(values))
}
