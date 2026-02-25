use std::collections::HashMap;
use std::sync::Arc;

use tokio::fs;

use matrix_common::error::MatrixError;
use matrix_common::workflow::{Step, Workflow};

use super::conditions::{merged_env, substitute_env};
use super::executor::{execute_workflow, run_shell_step};
use super::logging::LogManager;
use super::queue::{apply_pulled_runtime_config, compute_config_etag};
use super::uses::{build_docker_run_args, default_uses_handler_registry};
use super::RuntimeControl;
use crate::updater::AgentUpdater;

fn step_run(name: &str, command: &str, continue_on_error: bool) -> Step {
    Step {
        name: name.to_string(),
        uses: None,
        run: Some(command.to_string()),
        with: HashMap::new(),
        env: HashMap::new(),
        timeout: None,
        continue_on_error,
        condition: None,
        parallel_group: None,
        shell: None,
    }
}

fn unique_suffix() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or_default();
    format!("{}-{nanos}", std::process::id())
}

#[tokio::test]
async fn test_execute_workflow_supports_run_and_mock_uses() {
    let workflow = Workflow {
        name: "p1-minimal".to_string(),
        version: Some(1),
        timeout: Some(30),
        env: HashMap::from([(String::from("TARGET"), String::from("world"))]),
        steps: vec![
            step_run("run-1", "echo ready", false),
            Step {
                name: "uses-mock".to_string(),
                uses: Some("mock/echo".to_string()),
                run: None,
                with: HashMap::from([(
                    String::from("message"),
                    toml::Value::String("hello ${TARGET}".to_string()),
                )]),
                env: HashMap::new(),
                timeout: None,
                continue_on_error: false,
                condition: None,
                parallel_group: None,
                shell: None,
            },
            step_run("run-2", "echo done", false),
        ],
    };

    let log_dir = std::env::temp_dir().join(format!("matrix-agent-test-{}", unique_suffix()));
    let logs = Arc::new(LogManager::new(log_dir).await.expect("create logs"));
    let updater = Arc::new(AgentUpdater::new("0.1.0".to_string()));
    let handlers = Arc::new(default_uses_handler_registry(updater));
    let result = execute_workflow(workflow, logs.clone(), handlers).await;

    assert!(result.result.success);
    assert_eq!(result.result.steps.len(), 3);
    assert!(result.result.steps.iter().all(|step| step.success));
    let events = logs.recent_events().await;
    assert!(events
        .iter()
        .any(|event| event.msg.contains("$ echo ready")));
    assert!(events.iter().any(|event| event.msg.contains("hello world")));
}

#[tokio::test]
async fn test_execute_workflow_parses_actions_commands_and_masks_output() {
    let workflow = Workflow {
        name: "actions-commands".to_string(),
        version: Some(1),
        timeout: Some(30),
        env: HashMap::new(),
        steps: vec![step_run(
            "commands",
            "echo '::add-mask::secret-token' && echo 'value secret-token' && echo '::warning::warn text' && echo '::group::inner' && echo 'inside group' && echo '::endgroup::'",
            false,
        )],
    };

    let log_dir = std::env::temp_dir().join(format!("matrix-agent-test-{}", unique_suffix()));
    let logs = Arc::new(LogManager::new(log_dir).await.expect("create logs"));
    let updater = Arc::new(AgentUpdater::new("0.1.0".to_string()));
    let handlers = Arc::new(default_uses_handler_registry(updater));

    let result = execute_workflow(workflow, logs.clone(), handlers).await;

    assert!(result.result.success);
    let events = logs.recent_events().await;
    assert!(events.iter().any(|event| {
        event.step.as_deref() == Some("commands") && event.msg.contains("value ***")
    }));
    assert!(!events
        .iter()
        .any(|event| event.msg.contains("secret-token")));
    assert!(events
        .iter()
        .any(|event| event.event.as_deref() == Some("annotation_warning")));
    assert!(events
        .iter()
        .any(|event| event.event.as_deref() == Some("group_start")));
    assert!(events
        .iter()
        .any(|event| event.event.as_deref() == Some("group_end")));
}

#[tokio::test]
async fn test_execute_workflow_preserves_annotation_parameters_in_actions_stream() {
    let workflow = Workflow {
        name: "actions-annotation-params".to_string(),
        version: Some(1),
        timeout: Some(30),
        env: HashMap::new(),
        steps: vec![step_run(
            "annotate",
            "echo '::error file=app/main.rs,line=12,col=2,title=Build::missing semicolon'",
            false,
        )],
    };

    let log_dir = std::env::temp_dir().join(format!("matrix-agent-test-{}", unique_suffix()));
    let logs = Arc::new(LogManager::new(log_dir).await.expect("create logs"));
    let updater = Arc::new(AgentUpdater::new("0.1.0".to_string()));
    let handlers = Arc::new(default_uses_handler_registry(updater));

    let result = execute_workflow(workflow, logs.clone(), handlers).await;
    assert!(result.result.success);

    let events = logs.recent_events().await;
    assert!(events.iter().any(|event| {
        event.event.as_deref() == Some("annotation_error")
            && event
                .msg
                .contains("::error file=app/main.rs,line=12,col=2,title=Build::missing semicolon")
    }));

    let mut stream = logs.actions_snapshot_stream().await;
    let mut output = String::new();
    while let Some(item) = futures_util::StreamExt::next(&mut stream).await {
        let bytes = item.expect("stream item");
        output.push_str(&String::from_utf8_lossy(&bytes));
    }

    assert!(output.contains("::error file=app/main.rs,line=12,col=2,title=Build::missing semicolon"));
}

#[tokio::test]
async fn test_execute_workflow_fails_on_unknown_uses_handler() {
    let workflow = Workflow {
        name: "p1-missing-handler".to_string(),
        version: Some(1),
        timeout: Some(30),
        env: HashMap::new(),
        steps: vec![Step {
            name: "unknown-uses".to_string(),
            uses: Some("custom/missing".to_string()),
            run: None,
            with: HashMap::new(),
            env: HashMap::new(),
            timeout: None,
            continue_on_error: false,
            condition: None,
            parallel_group: None,
            shell: None,
        }],
    };

    let log_dir = std::env::temp_dir().join(format!("matrix-agent-test-{}", unique_suffix()));
    let logs = Arc::new(LogManager::new(log_dir).await.expect("create logs"));
    let updater = Arc::new(AgentUpdater::new("0.1.0".to_string()));
    let handlers = Arc::new(default_uses_handler_registry(updater));
    let result = execute_workflow(workflow, logs, handlers).await;

    assert!(!result.result.success);
    assert_eq!(result.result.steps.len(), 1);
    assert!(!result.result.steps[0].success);
}

#[tokio::test]
async fn test_apply_pulled_runtime_config_updates_runtime_control() {
    let control = RuntimeControl::new(300);
    let log_dir = std::env::temp_dir().join(format!("matrix-agent-test-{}", unique_suffix()));
    let logs = Arc::new(LogManager::new(log_dir).await.expect("create logs"));

    apply_pulled_runtime_config(
        "[agent]\nrestart_policy=\"restart\"\n\n[config_store]\npoll_interval=10\n",
        "config.toml",
        &control,
        logs,
    )
    .await
    .expect("config apply should succeed");

    assert_eq!(control.poll_interval(), 10);
    assert!(control.restart_requested());
}

#[test]
fn test_compute_config_etag_changes_with_content() {
    let first =
        compute_config_etag(Some("[config_store]\npoll_interval=1\n"), None).expect("etag");
    let second =
        compute_config_etag(Some("[config_store]\npoll_interval=2\n"), None).expect("etag");
    assert_ne!(first, second);
}

#[tokio::test]
async fn test_run_shell_step_returns_error_for_non_zero_exit() {
    let error = run_shell_step("exit 7", None, 5)
        .await
        .expect_err("command should fail");
    match error {
        MatrixError::StepExecution(message) => {
            assert!(message.contains("command failed with status"));
        }
        other => panic!("unexpected error: {other:?}"),
    }
}

#[test]
fn test_substitute_env_replaces_known_placeholders_only() {
    let env = HashMap::from([
        ("NAME".to_string(), "matrix".to_string()),
        ("ENV".to_string(), "dev".to_string()),
    ]);
    let output = substitute_env("hello ${NAME} in ${ENV} and ${MISSING}", &env);
    assert!(output.contains("hello matrix in dev"));
    assert!(output.contains("${MISSING}"));
}

#[test]
fn test_merged_env_prefers_step_values_over_workflow_values() {
    let workflow = Workflow {
        name: "env-merge".to_string(),
        version: Some(1),
        timeout: Some(10),
        env: HashMap::from([
            ("SHARED".to_string(), "workflow".to_string()),
            ("WORKFLOW_ONLY".to_string(), "yes".to_string()),
        ]),
        steps: vec![],
    };
    let step = Step {
        name: "step".to_string(),
        uses: None,
        run: Some("echo hi".to_string()),
        with: HashMap::new(),
        env: HashMap::from([
            ("SHARED".to_string(), "step".to_string()),
            ("STEP_ONLY".to_string(), "yes".to_string()),
        ]),
        timeout: None,
        continue_on_error: false,
        condition: None,
        parallel_group: None,
        shell: None,
    };

    let merged = merged_env(&workflow, &step);
    assert_eq!(merged.get("SHARED").map(String::as_str), Some("step"));
    assert_eq!(merged.get("WORKFLOW_ONLY").map(String::as_str), Some("yes"));
    assert_eq!(merged.get("STEP_ONLY").map(String::as_str), Some("yes"));
}

#[test]
fn test_build_docker_run_args_supports_ports_env_and_labels() {
    let step = Step {
        name: "docker-run".to_string(),
        uses: Some("docker/run".to_string()),
        run: None,
        with: HashMap::from([
            ("name".to_string(), toml::Value::String("svc".to_string())),
            (
                "image".to_string(),
                toml::Value::String("nginx:latest".to_string()),
            ),
            (
                "ports".to_string(),
                toml::Value::Array(vec![toml::Value::String("8080:80".to_string())]),
            ),
            (
                "env".to_string(),
                toml::Value::Table(toml::Table::from_iter([(
                    "MODE".to_string(),
                    toml::Value::String("prod".to_string()),
                )])),
            ),
            (
                "labels".to_string(),
                toml::Value::Table(toml::Table::from_iter([(
                    "app".to_string(),
                    toml::Value::String("matrix".to_string()),
                )])),
            ),
        ]),
        env: HashMap::new(),
        timeout: None,
        continue_on_error: false,
        condition: None,
        parallel_group: None,
        shell: None,
    };

    let args = build_docker_run_args(&step, &HashMap::new()).expect("args should build");
    assert!(args.iter().any(|value| value == "run"));
    assert!(args.iter().any(|value| value == "-d"));
    assert!(args.iter().any(|value| value == "--name"));
    assert!(args.iter().any(|value| value == "svc"));
}

#[tokio::test]
async fn test_execute_workflow_agent_update_emits_updated_event() {
    let base = std::env::temp_dir().join(format!("matrix-agent-update-{}", unique_suffix()));
    fs::create_dir_all(&base).await.expect("mkdir");

    let artifact_path = base.join("artifact.bin");
    let artifact = b"#!/bin/sh\necho matrix-agent test\n";
    fs::write(&artifact_path, artifact)
        .await
        .expect("write artifact");

    let digest = {
        use sha2::Digest;

        let mut hasher = sha2::Sha256::new();
        hasher.update(artifact);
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
        serde_json::to_string(&manifest).expect("serialize"),
    )
    .await
    .expect("write manifest");

    let workflow = Workflow {
        name: "agent-update".to_string(),
        version: Some(1),
        timeout: Some(30),
        env: HashMap::new(),
        steps: vec![Step {
            name: "update-step".to_string(),
            uses: Some("agent/update".to_string()),
            run: None,
            with: HashMap::from([
                (
                    "manifest_url".to_string(),
                    toml::Value::String(format!("file://{}", manifest_path.display())),
                ),
                (
                    "signing_secret".to_string(),
                    toml::Value::String("secret".to_string()),
                ),
                (
                    "install_dir".to_string(),
                    toml::Value::String(base.join("install").display().to_string()),
                ),
            ]),
            env: HashMap::new(),
            timeout: None,
            continue_on_error: false,
            condition: None,
            parallel_group: None,
            shell: None,
        }],
    };

    let log_dir = std::env::temp_dir().join(format!("matrix-agent-test-{}", unique_suffix()));
    let logs = Arc::new(LogManager::new(log_dir).await.expect("create logs"));
    let updater = Arc::new(AgentUpdater::new("0.1.0".to_string()));
    let handlers = Arc::new(default_uses_handler_registry(updater));
    let result = execute_workflow(workflow, logs.clone(), handlers).await;

    assert!(result.result.success);
    let events = logs.recent_events().await;
    assert!(
        events
            .iter()
            .any(|event| event.event.as_deref() == Some("updated"))
    );
    let _ = fs::remove_dir_all(base).await;
}
