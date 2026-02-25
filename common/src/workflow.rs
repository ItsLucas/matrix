use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};

use crate::error::MatrixError;

const MAX_WORKFLOW_TIMEOUT_SECS: u64 = 86_400;
const MAX_STEP_TIMEOUT_SECS: u64 = 21_600;

/// A workflow definition, similar to a GitHub Actions workflow.
/// Parsed from TOML files stored in S3/R2.
#[derive(Debug, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct Workflow {
    /// Human-readable name of this workflow.
    pub name: String,

    /// Version of the workflow definition.
    pub version: Option<u32>,

    /// Overall timeout for the entire workflow in seconds. Defaults to 600.
    pub timeout: Option<u64>,

    /// Workflow-level environment variables available to all steps.
    #[serde(default)]
    pub env: HashMap<String, String>,

    /// Ordered list of steps to execute.
    pub steps: Vec<Step>,
}

/// A single step within a workflow.
#[derive(Debug, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct Step {
    /// Human-readable name of this step.
    pub name: String,

    /// Built-in step type (e.g. "docker/pull", "docker/run").
    /// Mutually exclusive with `run`.
    pub uses: Option<String>,

    /// Shell command to execute.
    /// Mutually exclusive with `uses`.
    pub run: Option<String>,

    /// Parameters for `uses` step types.
    #[serde(default)]
    pub with: HashMap<String, toml::Value>,

    /// Step-level environment variables.
    #[serde(default)]
    pub env: HashMap<String, String>,

    /// Step timeout in seconds. Defaults to workflow-level timeout.
    pub timeout: Option<u64>,

    /// If true, subsequent steps continue even if this step fails.
    #[serde(default)]
    pub continue_on_error: bool,

    /// Condition expression. Step is skipped if this evaluates to false.
    #[serde(rename = "if")]
    pub condition: Option<String>,

    /// Parallel execution group identifier.
    /// Consecutive steps sharing the same group run concurrently.
    pub parallel_group: Option<String>,

    /// Shell to use for `run` steps. Defaults to "/bin/sh".
    pub shell: Option<String>,
}

/// Result of a completed workflow execution.
#[derive(Debug, Serialize, Clone)]
pub struct WorkflowResult {
    /// Name of the workflow that was executed.
    pub name: String,

    /// Whether the workflow completed successfully.
    pub success: bool,

    /// When the workflow started.
    pub started_at: String,

    /// When the workflow finished.
    pub finished_at: String,

    /// Total duration in milliseconds.
    pub duration_ms: u64,

    /// Results for each step.
    pub steps: Vec<StepResult>,
}

/// Result of a single step execution.
#[derive(Debug, Serialize, Clone)]
pub struct StepResult {
    /// Step name.
    pub name: String,

    /// Whether the step succeeded.
    pub success: bool,

    /// Duration in milliseconds.
    pub duration_ms: u64,

    /// Error message if the step failed.
    pub error: Option<String>,
}

/// Pending workflow queue persisted in `agents/<agent_id>/pending.toml`.
#[derive(Debug, Deserialize, Serialize, Clone, Default)]
#[serde(deny_unknown_fields)]
pub struct PendingWorkflowQueue {
    /// Ordered workflow object keys under `workflows/`.
    #[serde(default)]
    pub workflows: Vec<String>,
}

/// Parse and validate a workflow definition from TOML text.
pub fn parse_workflow_toml(input: &str) -> Result<Workflow, MatrixError> {
    let document = parse_workflow_syntax(input)?;
    let workflow = deserialize_workflow(document)?;
    validate_workflow(&workflow)?;
    Ok(workflow)
}

/// Parse pending workflow queue from TOML text.
pub fn parse_pending_queue_toml(input: &str) -> Result<PendingWorkflowQueue, MatrixError> {
    toml::from_str::<PendingWorkflowQueue>(input)
        .map_err(|error| MatrixError::Workflow(format!("pending queue parse failed: {error}")))
}

/// Serialize pending workflow queue as TOML text.
pub fn serialize_pending_queue_toml(queue: &PendingWorkflowQueue) -> Result<String, MatrixError> {
    toml::to_string(queue).map_err(|error| {
        MatrixError::Serialization(format!("pending queue serialize failed: {error}"))
    })
}

/// Parse TOML syntax into a generic document structure.
pub fn parse_workflow_syntax(input: &str) -> Result<toml::Table, MatrixError> {
    toml::from_str::<toml::Table>(input).map_err(|error| {
        MatrixError::Workflow(format!("workflow syntax validation failed: {error}"))
    })
}

/// Deserialize a TOML document into typed workflow structures.
pub fn deserialize_workflow(document: toml::Table) -> Result<Workflow, MatrixError> {
    toml::Value::Table(document).try_into().map_err(|error| {
        MatrixError::Workflow(format!("workflow structure validation failed: {error}"))
    })
}

/// Validate workflow semantics using fail-fast checks.
pub fn validate_workflow(workflow: &Workflow) -> Result<(), MatrixError> {
    if workflow.steps.is_empty() {
        return Err(MatrixError::Workflow(
            "workflow must contain at least one step".to_string(),
        ));
    }

    if matches!(workflow.timeout, Some(0)) {
        return Err(MatrixError::Workflow(
            "workflow timeout must be greater than zero".to_string(),
        ));
    }

    if let Some(timeout) = workflow.timeout
        && timeout > MAX_WORKFLOW_TIMEOUT_SECS
    {
        return Err(MatrixError::Workflow(format!(
            "workflow timeout must not exceed {MAX_WORKFLOW_TIMEOUT_SECS} seconds"
        )));
    }

    let mut step_names = HashSet::new();
    let mut update_step_count = 0usize;

    for (index, step) in workflow.steps.iter().enumerate() {
        if !step_names.insert(step.name.clone()) {
            return Err(MatrixError::Workflow(format!(
                "duplicate step name: {}",
                step.name
            )));
        }

        if step.uses.is_some() == step.run.is_some() {
            return Err(MatrixError::Workflow(format!(
                "step {} must set exactly one of uses or run",
                step.name
            )));
        }

        if let Some(condition) = step.condition.as_deref() {
            validate_condition_expression_syntax(step, condition)?;
        }

        if matches!(step.parallel_group.as_deref(), Some("")) {
            return Err(MatrixError::Workflow(format!(
                "step {} parallel_group must not be empty",
                step.name
            )));
        }

        if matches!(step.timeout, Some(0)) {
            return Err(MatrixError::Workflow(format!(
                "step {} timeout must be greater than zero",
                step.name
            )));
        }

        if let Some(timeout) = step.timeout {
            if timeout > MAX_STEP_TIMEOUT_SECS {
                return Err(MatrixError::Workflow(format!(
                    "step {} timeout must not exceed {MAX_STEP_TIMEOUT_SECS} seconds",
                    step.name
                )));
            }
            if let Some(workflow_timeout) = workflow.timeout
                && timeout > workflow_timeout
            {
                return Err(MatrixError::Workflow(format!(
                    "step {} timeout must not exceed workflow timeout",
                    step.name
                )));
            }
        }

        if step.uses.as_deref() == Some("agent/update") {
            update_step_count += 1;
            if update_step_count > 1 {
                return Err(MatrixError::Workflow(
                    "workflow must not contain more than one agent/update step".to_string(),
                ));
            }
            if index != workflow.steps.len() - 1 {
                return Err(MatrixError::Workflow(
                    "agent/update step must be the final step to avoid update loops".to_string(),
                ));
            }
            if step.continue_on_error {
                return Err(MatrixError::Workflow(
                    "agent/update step must not set continue_on_error=true".to_string(),
                ));
            }
            validate_required_with_string(step, "manifest_url")?;
            validate_required_with_string(step, "signing_secret")?;
        }
    }

    Ok(())
}

fn validate_required_with_string(step: &Step, key: &str) -> Result<(), MatrixError> {
    let value = step
        .with
        .get(key)
        .ok_or_else(|| MatrixError::Workflow(format!("step {} requires with.{key}", step.name)))?;
    if !value.is_str() {
        return Err(MatrixError::Workflow(format!(
            "step {} with.{key} must be string",
            step.name
        )));
    }
    Ok(())
}

fn validate_condition_expression_syntax(step: &Step, expression: &str) -> Result<(), MatrixError> {
    let expression = expression.trim();
    if expression.is_empty() {
        return Err(MatrixError::Workflow(format!(
            "step {} if condition must not be empty",
            step.name
        )));
    }

    if matches!(
        expression,
        "true" | "false" | "always()" | "success()" | "failure()"
    ) {
        return Ok(());
    }

    if parse_env_condition(expression).is_some() {
        return Ok(());
    }

    Err(MatrixError::Workflow(format!(
        "step {} has unsupported if expression: {}",
        step.name, expression
    )))
}

fn parse_env_condition(expression: &str) -> Option<(&str, &str, &str)> {
    let (left, operator, right) = if let Some((left, right)) = expression.split_once("==") {
        (left.trim(), "==", right.trim())
    } else if let Some((left, right)) = expression.split_once("!=") {
        (left.trim(), "!=", right.trim())
    } else {
        return None;
    };

    let key = left.strip_prefix("env.")?;
    if key.is_empty() {
        return None;
    }
    let value = right
        .strip_prefix('"')
        .and_then(|value| value.strip_suffix('"'))?;
    Some((key, operator, value))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_workflow_toml() {
        let input = r#"
name = "deploy-test"
version = 1
timeout = 300

[env]
IMAGE = "nginx:latest"
CONTAINER_NAME = "test-nginx"

[[steps]]
name = "Pull image"
uses = "docker/pull"
[steps.with]
image = "${IMAGE}"

[[steps]]
name = "Stop old container"
uses = "docker/stop"
continue_on_error = true
[steps.with]
name = "${CONTAINER_NAME}"

[[steps]]
name = "Run setup script"
run = """
echo "Setting up..."
mkdir -p /tmp/test
"""
timeout = 30
shell = "/bin/bash"

[[steps]]
name = "Start new container"
uses = "docker/run"
[steps.with]
name = "${CONTAINER_NAME}"
image = "${IMAGE}"
ports = ["8080:80"]
"#;

        let workflow = parse_workflow_toml(input).expect("failed to parse workflow");
        assert_eq!(workflow.name, "deploy-test");
        assert_eq!(workflow.version, Some(1));
        assert_eq!(workflow.timeout, Some(300));
        assert_eq!(
            workflow.env.get("IMAGE").map(String::as_str),
            Some("nginx:latest")
        );
        assert_eq!(workflow.steps.len(), 4);
        assert_eq!(workflow.steps[0].uses.as_deref(), Some("docker/pull"));
        assert!(workflow.steps[1].continue_on_error);
        assert_eq!(workflow.steps[2].shell.as_deref(), Some("/bin/bash"));
        assert!(workflow.steps[3].with.contains_key("ports"));
    }

    #[test]
    fn test_validate_workflow_rejects_invalid_step_shape() {
        let input = r#"
name = "invalid"

[[steps]]
name = "broken"
uses = "docker/pull"
run = "echo broken"
"#;

        let error = parse_workflow_toml(input).expect_err("should reject invalid workflow");
        match error {
            MatrixError::Workflow(message) => {
                assert!(message.contains("exactly one of uses or run"))
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn test_parse_pending_queue_toml() {
        let queue = parse_pending_queue_toml(
            "workflows = [\"workflows/agent-1/a.toml\", \"workflows/agent-1/b.toml\"]\n",
        )
        .expect("queue should parse");
        assert_eq!(queue.workflows.len(), 2);
        assert_eq!(queue.workflows[0], "workflows/agent-1/a.toml");
    }

    #[test]
    fn test_validate_workflow_accepts_supported_if_expressions() {
        let input = r#"
name = "conditional"

[[steps]]
name = "always"
run = "echo always"
if = "always()"

[[steps]]
name = "env-check"
run = "echo env"
if = "env.TARGET == \"prod\""
"#;

        let workflow = parse_workflow_toml(input).expect("workflow should parse");
        assert_eq!(workflow.steps.len(), 2);
    }

    #[test]
    fn test_validate_workflow_rejects_unsupported_if_expression() {
        let input = r#"
name = "conditional"

[[steps]]
name = "broken"
run = "echo hi"
if = "env.TARGET =~ \"prod\""
"#;

        let error = parse_workflow_toml(input).expect_err("workflow should fail");
        assert!(matches!(error, MatrixError::Workflow(_)));
    }

    #[test]
    fn test_serialize_pending_queue_toml() {
        let queue = PendingWorkflowQueue {
            workflows: vec!["workflows/agent-1/a.toml".to_string()],
        };
        let rendered = serialize_pending_queue_toml(&queue).expect("queue should render");
        assert!(rendered.contains("workflows = [\"workflows/agent-1/a.toml\"]"));
    }

    #[test]
    fn test_parse_workflow_rejects_syntax_error() {
        let input = r#"
name = "broken"
[[steps]
name = "invalid"
run = "echo hi"
"#;

        let error = parse_workflow_toml(input).expect_err("should reject syntax errors");
        match error {
            MatrixError::Workflow(message) => {
                assert!(message.contains("syntax validation failed"));
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn test_parse_workflow_rejects_unknown_fields() {
        let input = r#"
name = "broken"
unknown = "value"

[[steps]]
name = "valid"
run = "echo hi"
"#;

        let error = parse_workflow_toml(input).expect_err("should reject unknown fields");
        match error {
            MatrixError::Workflow(message) => {
                assert!(message.contains("structure validation failed"));
                assert!(message.contains("unknown field"));
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn test_parse_workflow_rejects_duplicate_step_names() {
        let input = r#"
name = "duplicate-steps"

[[steps]]
name = "same"
run = "echo one"

[[steps]]
name = "same"
run = "echo two"
"#;

        let error = parse_workflow_toml(input).expect_err("should reject duplicate names");
        match error {
            MatrixError::Workflow(message) => assert!(message.contains("duplicate step name")),
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn test_validate_workflow_rejects_empty_steps() {
        let input = r#"
name = "no-steps"
steps = []
"#;

        let error = parse_workflow_toml(input).expect_err("workflow must have steps");
        match error {
            MatrixError::Workflow(message) => {
                assert!(message.contains("at least one step"));
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn test_validate_workflow_rejects_zero_workflow_timeout() {
        let input = r#"
name = "zero-timeout"
timeout = 0

[[steps]]
name = "ok"
run = "echo hi"
"#;

        let error = parse_workflow_toml(input).expect_err("workflow timeout should be invalid");
        match error {
            MatrixError::Workflow(message) => {
                assert!(message.contains("workflow timeout must be greater than zero"));
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn test_validate_workflow_rejects_zero_step_timeout() {
        let input = r#"
name = "zero-step-timeout"

[[steps]]
name = "bad-step"
run = "echo hi"
timeout = 0
"#;

        let error = parse_workflow_toml(input).expect_err("step timeout should be invalid");
        match error {
            MatrixError::Workflow(message) => {
                assert!(message.contains("timeout must be greater than zero"));
                assert!(message.contains("bad-step"));
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn test_validate_workflow_rejects_excessive_workflow_timeout() {
        let input = r#"
name = "too-long"
timeout = 86401

[[steps]]
name = "ok"
run = "echo hi"
"#;

        let error = parse_workflow_toml(input).expect_err("workflow timeout should be capped");
        match error {
            MatrixError::Workflow(message) => {
                assert!(message.contains("must not exceed"));
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn test_validate_workflow_rejects_agent_update_not_last() {
        let input = r#"
name = "bad-order"

[[steps]]
name = "update"
uses = "agent/update"
[steps.with]
manifest_url = "file:///tmp/manifest.json"
signing_secret = "secret"

[[steps]]
name = "after"
run = "echo should-not-run"
"#;

        let error = parse_workflow_toml(input).expect_err("agent/update must be final");
        match error {
            MatrixError::Workflow(message) => assert!(message.contains("final step")),
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn test_validate_workflow_rejects_agent_update_missing_required_fields() {
        let input = r#"
name = "missing-update-fields"

[[steps]]
name = "update"
uses = "agent/update"
[steps.with]
manifest_url = "file:///tmp/manifest.json"
"#;

        let error = parse_workflow_toml(input).expect_err("missing signing secret should fail");
        match error {
            MatrixError::Workflow(message) => {
                assert!(message.contains("requires with.signing_secret"));
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }
}
