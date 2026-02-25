use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio::sync::mpsc;
use tracing::info;

use matrix_common::auth::unix_timestamp_now;
use matrix_common::error::MatrixError;
use matrix_common::workflow::{Step, StepResult, Workflow, WorkflowResult};

use super::conditions::{evaluate_step_condition, merged_env, substitute_env};
use super::logging::{LogEvent, LogManager};
use super::uses::UsesHandlerRegistry;

const DEFAULT_WORKFLOW_TIMEOUT_SECS: u64 = 600;

const MAX_STDERR_TAIL_LINES: usize = 20;

#[derive(Debug, Clone)]
struct ShellLine {
    is_stderr: bool,
    line: String,
}

#[derive(Debug, Default)]
struct WorkflowCommandState {
    stop_commands_token: Option<String>,
    masks: Vec<String>,
}

#[derive(Debug, Clone)]
pub(super) struct ExecutedRun {
    pub(super) run_id: String,
    pub(super) result: WorkflowResult,
}

pub(super) async fn execute_workflow(
    workflow: Workflow,
    logs: Arc<LogManager>,
    uses_handlers: Arc<UsesHandlerRegistry>,
) -> ExecutedRun {
    let started = Instant::now();
    let started_at = unix_timestamp_now().unwrap_or_default().to_string();
    let run_id = format!(
        "{}-{}",
        workflow.name.replace(' ', "-"),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
    );
    info!(workflow = %workflow.name, "executing workflow");

    let mut success = true;
    let mut step_results: Vec<StepResult> = Vec::with_capacity(workflow.steps.len());
    let workflow_timeout_secs = workflow.timeout.unwrap_or(DEFAULT_WORKFLOW_TIMEOUT_SECS);

    let mut index = 0usize;
    while index < workflow.steps.len() {
        let all_previous_success = step_results.iter().all(|item| item.success);
        let any_previous_failed = step_results.iter().any(|item| !item.success);
        let step = &workflow.steps[index];

        if let Some(group) = step.parallel_group.as_deref() {
            let mut end = index;
            while end < workflow.steps.len()
                && workflow.steps[end].parallel_group.as_deref() == Some(group)
            {
                end += 1;
            }

            let mut indexed_results: Vec<Option<StepResult>> = vec![None; end - index];
            let mut tasks = Vec::new();
            let mut hard_failure = false;
            for (offset, grouped_step) in workflow.steps[index..end].iter().enumerate() {
                let should_run = match evaluate_step_condition(
                    &workflow,
                    grouped_step,
                    all_previous_success,
                    any_previous_failed,
                ) {
                    Ok(value) => value,
                    Err(error) => {
                        indexed_results[offset] = Some(StepResult {
                            name: grouped_step.name.clone(),
                            success: false,
                            duration_ms: 0,
                            error: Some(error.to_string()),
                        });
                        success = false;
                        if !grouped_step.continue_on_error {
                            hard_failure = true;
                        }
                        continue;
                    }
                };
                if !should_run {
                    logs.emit(LogEvent {
                        ts: unix_timestamp_now().unwrap_or_default(),
                        level: "info".to_string(),
                        workflow: Some(workflow.name.clone()),
                        step: Some(grouped_step.name.clone()),
                        msg: format!(
                            "skipping step due to condition: {}",
                            grouped_step.condition.clone().unwrap_or_default()
                        ),
                        event: Some("skipped".to_string()),
                        success: Some(true),
                        duration_ms: Some(0),
                        run_id: Some(run_id.clone()),
                        seq: 0,
                    })
                    .await;
                    indexed_results[offset] = Some(StepResult {
                        name: grouped_step.name.clone(),
                        success: true,
                        duration_ms: 0,
                        error: None,
                    });
                    continue;
                }

                let Some(remaining_budget_secs) =
                    remaining_workflow_budget_secs(started, workflow_timeout_secs)
                else {
                    success = false;
                    indexed_results[offset] = Some(StepResult {
                        name: grouped_step.name.clone(),
                        success: false,
                        duration_ms: 0,
                        error: Some(format!("workflow timed out after {workflow_timeout_secs}s")),
                    });
                    hard_failure = true;
                    continue;
                };
                let step_timeout = grouped_step
                    .timeout
                    .unwrap_or(workflow_timeout_secs)
                    .min(remaining_budget_secs);
                let step_ref = grouped_step;
                let logs_for_step = logs.clone();
                let handlers_for_step = uses_handlers.clone();
                let workflow_ref = &workflow;
                let run_id_for_step = run_id.clone();
                tasks.push(async move {
                    (
                        offset,
                        execute_step(
                            workflow_ref,
                            &run_id_for_step,
                            step_ref,
                            logs_for_step,
                            handlers_for_step,
                            step_timeout,
                        )
                        .await,
                        step_ref.continue_on_error,
                    )
                });
            }

            for (offset, result, continue_on_error) in futures_util::future::join_all(tasks).await {
                if !result.success {
                    success = false;
                    if !continue_on_error {
                        hard_failure = true;
                    }
                }
                indexed_results[offset] = Some(result);
            }

            for result in indexed_results.into_iter().flatten() {
                step_results.push(result);
            }

            index = end;
            if hard_failure {
                break;
            }
            continue;
        }

        let should_run =
            match evaluate_step_condition(&workflow, step, all_previous_success, any_previous_failed)
            {
                Ok(value) => value,
                Err(error) => {
                    success = false;
                    step_results.push(StepResult {
                        name: step.name.clone(),
                        success: false,
                        duration_ms: 0,
                        error: Some(error.to_string()),
                    });
                    break;
                }
            };
        if !should_run {
            logs.emit(LogEvent {
                ts: unix_timestamp_now().unwrap_or_default(),
                level: "info".to_string(),
                workflow: Some(workflow.name.clone()),
                step: Some(step.name.clone()),
                msg: format!(
                    "skipping step due to condition: {}",
                    step.condition.clone().unwrap_or_default()
                ),
                event: Some("skipped".to_string()),
                success: Some(true),
                duration_ms: Some(0),
                run_id: Some(run_id.clone()),
                seq: 0,
            })
            .await;
            step_results.push(StepResult {
                name: step.name.clone(),
                success: true,
                duration_ms: 0,
                error: None,
            });
            index += 1;
            continue;
        }

        let Some(remaining_budget_secs) = remaining_workflow_budget_secs(started, workflow_timeout_secs)
        else {
            success = false;
            step_results.push(StepResult {
                name: step.name.clone(),
                success: false,
                duration_ms: 0,
                error: Some(format!("workflow timed out after {workflow_timeout_secs}s")),
            });
            break;
        };
        let step_timeout = step
            .timeout
            .unwrap_or(workflow_timeout_secs)
            .min(remaining_budget_secs);
        let step_result = execute_step(
            &workflow,
            &run_id,
            step,
            logs.clone(),
            uses_handlers.clone(),
            step_timeout,
        )
        .await;
        if !step_result.success {
            success = false;
        }
        let should_break = !step_result.success && !step.continue_on_error;
        step_results.push(step_result);
        index += 1;
        if should_break {
            break;
        }
    }

    let result = WorkflowResult {
        name: workflow.name.clone(),
        success,
        started_at,
        finished_at: unix_timestamp_now().unwrap_or_default().to_string(),
        duration_ms: started.elapsed().as_millis() as u64,
        steps: step_results,
    };
    logs.emit(LogEvent {
        ts: unix_timestamp_now().unwrap_or_default(),
        level: "info".to_string(),
        workflow: Some(result.name.clone()),
        step: None,
        msg: "workflow completed".to_string(),
        event: None,
        success: Some(result.success),
        duration_ms: Some(result.duration_ms),
        run_id: Some(run_id.clone()),
        seq: 0,
    })
    .await;
    ExecutedRun { run_id, result }
}

async fn execute_step(
    workflow: &Workflow,
    run_id: &str,
    step: &Step,
    logs: Arc<LogManager>,
    uses_handlers: Arc<UsesHandlerRegistry>,
    step_timeout: u64,
) -> StepResult {
    logs.emit(LogEvent {
        ts: unix_timestamp_now().unwrap_or_default(),
        level: "info".to_string(),
        workflow: Some(workflow.name.clone()),
        step: Some(step.name.clone()),
        msg: "executing step".to_string(),
        event: None,
        success: None,
        duration_ms: None,
        run_id: Some(run_id.to_string()),
        seq: 0,
    })
    .await;

    let step_started = Instant::now();
    let mut step_success = true;
    let mut step_error = None;

    if let Some(command) = step.run.as_deref() {
        let env_map = merged_env(workflow, step);
        let command = substitute_env(command, &env_map);
        let command_preview = redact_command_for_log(&command);
        logs.emit(LogEvent {
            ts: unix_timestamp_now().unwrap_or_default(),
            level: "info".to_string(),
            workflow: Some(workflow.name.clone()),
            step: Some(step.name.clone()),
            msg: format!("$ {command_preview}"),
            event: Some("command".to_string()),
            success: None,
            duration_ms: None,
            run_id: Some(run_id.to_string()),
            seq: 0,
        })
        .await;
        match run_shell_step_with_logs(
            workflow,
            run_id,
            step,
            logs.clone(),
            &command,
            step.shell.as_deref(),
            step_timeout,
        )
        .await
        {
            Ok(()) => {}
            Err(error) => {
                step_success = false;
                step_error = Some(error.to_string());
                logs.emit(LogEvent {
                    ts: unix_timestamp_now().unwrap_or_default(),
                    level: "error".to_string(),
                    workflow: Some(workflow.name.clone()),
                    step: Some(step.name.clone()),
                    msg: error.to_string(),
                    event: None,
                    success: Some(false),
                    duration_ms: None,
                    run_id: Some(run_id.to_string()),
                    seq: 0,
                })
                .await;
            }
        }
    } else if let Some(uses) = step.uses.as_deref() {
        match uses_handlers.get(uses) {
            Some(handler) => {
                match tokio::time::timeout(Duration::from_secs(step_timeout), handler.execute(workflow, step)).await {
                    Err(_) => {
                        step_success = false;
                        let message = format!("uses step timed out after {step_timeout}s");
                        step_error = Some(message.clone());
                        logs.emit(LogEvent {
                            ts: unix_timestamp_now().unwrap_or_default(),
                            level: "error".to_string(),
                            workflow: Some(workflow.name.clone()),
                            step: Some(step.name.clone()),
                            msg: message,
                            event: None,
                            success: Some(false),
                            duration_ms: None,
                            run_id: Some(run_id.to_string()),
                            seq: 0,
                        })
                        .await;
                    }
                    Ok(Ok(output)) => {
                        if !output.message.trim().is_empty() {
                            logs.emit(LogEvent {
                                ts: unix_timestamp_now().unwrap_or_default(),
                                level: "info".to_string(),
                                workflow: Some(workflow.name.clone()),
                                step: Some(step.name.clone()),
                                msg: output.message,
                                event: output.status_event,
                                success: None,
                                duration_ms: None,
                                run_id: Some(run_id.to_string()),
                                seq: 0,
                            })
                            .await;
                        }
                    }
                    Ok(Err(error)) => {
                        step_success = false;
                        step_error = Some(error.to_string());
                        let status_event = if uses == "agent/update" {
                            Some("rolled_back".to_string())
                        } else {
                            None
                        };
                        logs.emit(LogEvent {
                            ts: unix_timestamp_now().unwrap_or_default(),
                            level: "error".to_string(),
                            workflow: Some(workflow.name.clone()),
                            step: Some(step.name.clone()),
                            msg: error.to_string(),
                            event: status_event,
                            success: Some(false),
                            duration_ms: None,
                            run_id: Some(run_id.to_string()),
                            seq: 0,
                        })
                        .await;
                    }
                }
            }
            None => {
                step_success = false;
                let message = format!("no uses handler registered for {uses}");
                step_error = Some(message.clone());
                logs.emit(LogEvent {
                    ts: unix_timestamp_now().unwrap_or_default(),
                    level: "error".to_string(),
                    workflow: Some(workflow.name.clone()),
                    step: Some(step.name.clone()),
                    msg: message,
                    event: None,
                    success: Some(false),
                    duration_ms: None,
                    run_id: Some(run_id.to_string()),
                    seq: 0,
                })
                .await;
            }
        }
    }

    StepResult {
        name: step.name.clone(),
        success: step_success,
        duration_ms: step_started.elapsed().as_millis() as u64,
        error: step_error,
    }
}

fn remaining_workflow_budget_secs(started: Instant, timeout_secs: u64) -> Option<u64> {
    let timeout = Duration::from_secs(timeout_secs);
    let elapsed = started.elapsed();
    if elapsed >= timeout {
        return None;
    }

    let remaining = timeout - elapsed;
    Some(remaining.as_secs().max(1))
}

fn redact_command_for_log(command: &str) -> String {
    let marker = "::add-mask::";
    let mut known_masks = Vec::new();
    let mut scan = command;
    while let Some(index) = scan.find(marker) {
        let payload = &scan[index + marker.len()..];
        let end = payload
            .find(|character: char| {
                character.is_whitespace()
                    || matches!(character, '\'' | '"' | ';' | '&' | '|')
            })
            .unwrap_or(payload.len());
        if end > 0 {
            known_masks.push(payload[..end].to_string());
        }
        scan = &payload[end..];
    }

    let mut input = command;
    let mut output = String::with_capacity(command.len());

    while let Some(index) = input.find(marker) {
        let (prefix, rest) = input.split_at(index);
        output.push_str(prefix);
        output.push_str("::add-mask::***");

        let payload = &rest[marker.len()..];
        let end = payload
            .find(|character: char| {
                character.is_whitespace()
                    || matches!(character, '\'' | '"' | ';' | '&' | '|')
            })
            .unwrap_or(payload.len());
        input = &payload[end..];
    }

    output.push_str(input);
    for mask in known_masks {
        if !mask.is_empty() {
            output = output.replace(&mask, "***");
        }
    }
    output
}

async fn run_shell_step_with_logs(
    workflow: &Workflow,
    run_id: &str,
    step: &Step,
    logs: Arc<LogManager>,
    command: &str,
    shell: Option<&str>,
    timeout_secs: u64,
) -> Result<(), MatrixError> {
    let shell = shell.unwrap_or("/bin/sh");
    let mut cmd = Command::new(shell);
    cmd.arg("-c")
        .arg(command)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);

    let mut child = cmd
        .spawn()
        .map_err(|error| MatrixError::StepExecution(format!("command launch failed: {error}")))?;

    let stdout = child.stdout.take().ok_or_else(|| {
        MatrixError::StepExecution("command launch failed: stdout pipe unavailable".to_string())
    })?;
    let stderr = child.stderr.take().ok_or_else(|| {
        MatrixError::StepExecution("command launch failed: stderr pipe unavailable".to_string())
    })?;

    let (tx, mut rx) = mpsc::channel::<ShellLine>(128);
    let stdout_task = tokio::spawn(read_stream_lines(stdout, false, tx.clone()));
    let stderr_task = tokio::spawn(read_stream_lines(stderr, true, tx.clone()));
    drop(tx);

    let run = async {
        let mut parser_state = WorkflowCommandState::default();
        let mut stderr_tail = VecDeque::with_capacity(MAX_STDERR_TAIL_LINES);

        while let Some(output) = rx.recv().await {
            let processed = parser_state.apply_masks(output.line.trim_end_matches('\r'));
            if processed.is_empty() {
                continue;
            }

            if output.is_stderr {
                if stderr_tail.len() >= MAX_STDERR_TAIL_LINES {
                    stderr_tail.pop_front();
                }
                stderr_tail.push_back(processed.clone());
            }

            if parser_state
                .try_process_workflow_command(workflow, run_id, step, logs.clone(), &processed)
                .await?
            {
                continue;
            }

            logs.emit(LogEvent {
                ts: unix_timestamp_now().unwrap_or_default(),
                level: if output.is_stderr {
                    "warn".to_string()
                } else {
                    "info".to_string()
                },
                workflow: Some(workflow.name.clone()),
                step: Some(step.name.clone()),
                msg: processed,
                event: if output.is_stderr {
                    Some("stderr".to_string())
                } else {
                    Some("stdout".to_string())
                },
                success: None,
                duration_ms: None,
                run_id: Some(run_id.to_string()),
                seq: 0,
            })
            .await;
        }

        let status = child
            .wait()
            .await
            .map_err(|error| MatrixError::StepExecution(format!("command wait failed: {error}")))?;

        stdout_task.await.map_err(|error| {
            MatrixError::StepExecution(format!("stdout reader join failed: {error}"))
        })??;
        stderr_task.await.map_err(|error| {
            MatrixError::StepExecution(format!("stderr reader join failed: {error}"))
        })??;

        if !status.success() {
            let stderr_summary = stderr_tail.into_iter().collect::<Vec<_>>().join(" | ");
            if stderr_summary.is_empty() {
                return Err(MatrixError::StepExecution(format!(
                    "command failed with status {status}"
                )));
            }
            return Err(MatrixError::StepExecution(format!(
                "command failed with status {status}: {stderr_summary}"
            )));
        }

        Ok(())
    };

    tokio::time::timeout(Duration::from_secs(timeout_secs), run)
        .await
        .map_err(|_| MatrixError::StepExecution(format!("command timed out after {timeout_secs}s")))??;

    Ok(())
}

async fn read_stream_lines<R>(
    stream: R,
    is_stderr: bool,
    sender: mpsc::Sender<ShellLine>,
) -> Result<(), MatrixError>
where
    R: tokio::io::AsyncRead + Unpin,
{
    let mut lines = BufReader::new(stream).lines();
    while let Some(line) = lines
        .next_line()
        .await
        .map_err(|error| MatrixError::StepExecution(format!("failed to read process output: {error}")))?
    {
        if sender.send(ShellLine { is_stderr, line }).await.is_err() {
            break;
        }
    }
    Ok(())
}

impl WorkflowCommandState {
    fn apply_masks(&self, input: &str) -> String {
        let mut value = input.to_string();
        for mask in &self.masks {
            if mask.is_empty() {
                continue;
            }
            value = value.replace(mask, "***");
        }
        value
    }

    async fn try_process_workflow_command(
        &mut self,
        workflow: &Workflow,
        run_id: &str,
        step: &Step,
        logs: Arc<LogManager>,
        line: &str,
    ) -> Result<bool, MatrixError> {
        if let Some(token) = self.stop_commands_token.as_deref() {
            if line == format!("::{token}::") {
                self.stop_commands_token = None;
                logs.emit(LogEvent {
                    ts: unix_timestamp_now().unwrap_or_default(),
                    level: "debug".to_string(),
                    workflow: Some(workflow.name.clone()),
                    step: Some(step.name.clone()),
                    msg: "workflow command processing resumed".to_string(),
                    event: Some("commands_resumed".to_string()),
                    success: Some(true),
                    duration_ms: None,
                    run_id: Some(run_id.to_string()),
                    seq: 0,
                })
                .await;
                return Ok(true);
            }
            return Ok(false);
        }

        let Some(payload) = line.strip_prefix("::") else {
            return Ok(false);
        };
        let Some((command_head, value)) = payload.split_once("::") else {
            return Ok(false);
        };

        let command = command_head
            .split([' ', ','])
            .next()
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase();
        if command.is_empty() {
            return Ok(false);
        }

        let command_value = self.apply_masks(value.trim());

        match command.as_str() {
            "add-mask" => {
                let raw_mask = value.trim();
                if !raw_mask.is_empty() && !self.masks.iter().any(|item| item == raw_mask) {
                    self.masks.push(raw_mask.to_string());
                }
                logs.emit(LogEvent {
                    ts: unix_timestamp_now().unwrap_or_default(),
                    level: "debug".to_string(),
                    workflow: Some(workflow.name.clone()),
                    step: Some(step.name.clone()),
                    msg: "registered log mask".to_string(),
                    event: Some("mask_added".to_string()),
                    success: Some(true),
                    duration_ms: None,
                    run_id: Some(run_id.to_string()),
                    seq: 0,
                })
                .await;
                Ok(true)
            }
            "stop-commands" => {
                let token = value.trim();
                if token.is_empty() {
                    return Ok(true);
                }
                self.stop_commands_token = Some(token.to_string());
                logs.emit(LogEvent {
                    ts: unix_timestamp_now().unwrap_or_default(),
                    level: "debug".to_string(),
                    workflow: Some(workflow.name.clone()),
                    step: Some(step.name.clone()),
                    msg: "workflow command processing paused".to_string(),
                    event: Some("commands_paused".to_string()),
                    success: Some(true),
                    duration_ms: None,
                    run_id: Some(run_id.to_string()),
                    seq: 0,
                })
                .await;
                Ok(true)
            }
            "group" => {
                logs.emit(LogEvent {
                    ts: unix_timestamp_now().unwrap_or_default(),
                    level: "info".to_string(),
                    workflow: Some(workflow.name.clone()),
                    step: Some(step.name.clone()),
                    msg: command_value,
                    event: Some("group_start".to_string()),
                    success: Some(true),
                    duration_ms: None,
                    run_id: Some(run_id.to_string()),
                    seq: 0,
                })
                .await;
                Ok(true)
            }
            "endgroup" => {
                logs.emit(LogEvent {
                    ts: unix_timestamp_now().unwrap_or_default(),
                    level: "info".to_string(),
                    workflow: Some(workflow.name.clone()),
                    step: Some(step.name.clone()),
                    msg: "end group".to_string(),
                    event: Some("group_end".to_string()),
                    success: Some(true),
                    duration_ms: None,
                    run_id: Some(run_id.to_string()),
                    seq: 0,
                })
                .await;
                Ok(true)
            }
            "error" => {
                logs.emit(LogEvent {
                    ts: unix_timestamp_now().unwrap_or_default(),
                    level: "error".to_string(),
                    workflow: Some(workflow.name.clone()),
                    step: Some(step.name.clone()),
                    msg: line.to_string(),
                    event: Some("annotation_error".to_string()),
                    success: Some(false),
                    duration_ms: None,
                    run_id: Some(run_id.to_string()),
                    seq: 0,
                })
                .await;
                Ok(true)
            }
            "warning" => {
                logs.emit(LogEvent {
                    ts: unix_timestamp_now().unwrap_or_default(),
                    level: "warn".to_string(),
                    workflow: Some(workflow.name.clone()),
                    step: Some(step.name.clone()),
                    msg: line.to_string(),
                    event: Some("annotation_warning".to_string()),
                    success: Some(true),
                    duration_ms: None,
                    run_id: Some(run_id.to_string()),
                    seq: 0,
                })
                .await;
                Ok(true)
            }
            "notice" => {
                logs.emit(LogEvent {
                    ts: unix_timestamp_now().unwrap_or_default(),
                    level: "info".to_string(),
                    workflow: Some(workflow.name.clone()),
                    step: Some(step.name.clone()),
                    msg: line.to_string(),
                    event: Some("annotation_notice".to_string()),
                    success: Some(true),
                    duration_ms: None,
                    run_id: Some(run_id.to_string()),
                    seq: 0,
                })
                .await;
                Ok(true)
            }
            "debug" => {
                logs.emit(LogEvent {
                    ts: unix_timestamp_now().unwrap_or_default(),
                    level: "debug".to_string(),
                    workflow: Some(workflow.name.clone()),
                    step: Some(step.name.clone()),
                    msg: line.to_string(),
                    event: Some("annotation_debug".to_string()),
                    success: Some(true),
                    duration_ms: None,
                    run_id: Some(run_id.to_string()),
                    seq: 0,
                })
                .await;
                Ok(true)
            }
            _ => Ok(false),
        }
    }
}

#[cfg(test)]
pub(super) async fn run_shell_step(
    command: &str,
    shell: Option<&str>,
    timeout_secs: u64,
) -> Result<String, MatrixError> {
    let shell = shell.unwrap_or("/bin/sh");
    let mut cmd = Command::new(shell);
    cmd.arg("-c").arg(command);
    let output = tokio::time::timeout(Duration::from_secs(timeout_secs), cmd.output())
        .await
        .map_err(|_| {
            MatrixError::StepExecution(format!("command timed out after {timeout_secs}s"))
        })?
        .map_err(|error| MatrixError::StepExecution(format!("command launch failed: {error}")))?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(MatrixError::StepExecution(format!(
            "command failed with status {}: {}",
            output.status,
            stderr.trim()
        )));
    }

    Ok(String::from_utf8_lossy(&output.stdout).to_string())
}
