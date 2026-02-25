use std::collections::HashMap;

use matrix_common::error::MatrixError;
use matrix_common::workflow::{Step, Workflow};

pub(super) fn evaluate_step_condition(
    workflow: &Workflow,
    step: &Step,
    all_previous_success: bool,
    any_previous_failed: bool,
) -> Result<bool, MatrixError> {
    let Some(expression) = step.condition.as_deref() else {
        return Ok(true);
    };

    let expression = expression.trim();
    match expression {
        "true" | "always()" => Ok(true),
        "false" => Ok(false),
        "success()" => Ok(all_previous_success),
        "failure()" => Ok(any_previous_failed),
        _ => {
            if let Some((key, operator, expected)) = parse_env_condition(expression) {
                let env = merged_env(workflow, step);
                let actual = env.get(key).map(String::as_str).unwrap_or_default();
                return match operator {
                    "==" => Ok(actual == expected),
                    "!=" => Ok(actual != expected),
                    _ => Err(MatrixError::StepExecution(format!(
                        "unsupported condition operator in step {}: {}",
                        step.name, operator
                    ))),
                };
            }
            Err(MatrixError::StepExecution(format!(
                "unsupported if expression in step {}: {}",
                step.name, expression
            )))
        }
    }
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

pub(super) fn merged_env(workflow: &Workflow, step: &Step) -> HashMap<String, String> {
    let mut values = workflow.env.clone();
    for (key, value) in &step.env {
        values.insert(key.clone(), value.clone());
    }
    values
}

pub(super) fn substitute_env(input: &str, env: &HashMap<String, String>) -> String {
    let mut output = input.to_string();
    for (key, value) in env {
        output = output.replace(&format!("${{{key}}}"), value);
    }
    output
}
