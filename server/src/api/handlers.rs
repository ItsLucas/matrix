use std::convert::Infallible;
use std::sync::atomic::Ordering;

use axum::body::{Body, Bytes};
use axum::extract::{Path, State};
use axum::http::Uri;
use axum::http::StatusCode;
use axum::response::Response;
use axum::Json;
use serde_json::Value;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tracing::info;

use matrix_common::error::MatrixError;
use matrix_common::workflow::{
    PendingWorkflowQueue, parse_pending_queue_toml, parse_workflow_toml,
    serialize_pending_queue_toml,
};

use super::client::{
    collect_known_agent_ids, notify_single_agent, resolve_agent_address, send_signed_request,
};
use super::map_error;
use super::models::*;
use super::AppState;

const WORKFLOW_TEMPLATE_PREFIX: &str = "workflows/templates/";

pub(super) async fn list_agents(
    State(state): State<AppState>,
) -> Result<Json<Vec<AgentInfo>>, StatusCode> {
    let reports = state
        .store
        .list_ready_reports()
        .await
        .map_err(|_| StatusCode::BAD_GATEWAY)?;

    let mut result: Vec<AgentInfo> = reports
        .into_iter()
        .map(|report| AgentInfo {
            id: report.agent_id,
            addr: report.addr,
            source: "dynamic_ready_report".to_string(),
            version: Some(report.version),
            ready_timestamp: Some(report.timestamp),
        })
        .collect();

    for configured in &state.config.agents {
        if !result.iter().any(|item| item.id == configured.id) {
            result.push(AgentInfo {
                id: configured.id.clone(),
                addr: configured.addr.clone(),
                source: "static_config_fallback".to_string(),
                version: None,
                ready_timestamp: None,
            });
        }
    }

    result.sort_by(|left, right| left.id.cmp(&right.id));
    Ok(Json(result))
}

pub(super) async fn init_storage(
    State(state): State<AppState>,
    Json(payload): Json<StorageInitRequest>,
) -> Result<(StatusCode, Json<StorageInitResponse>), (StatusCode, Json<ErrorResponse>)> {
    let outcome = state
        .store
        .ensure_bucket_initialized(payload.create_placeholders, payload.write_bootstrap_marker)
        .await
        .map_err(map_error)?;

    Ok((
        StatusCode::OK,
        Json(StorageInitResponse {
            status: "ok".to_string(),
            bucket: state.store.bucket.clone(),
            created: outcome.created,
            placeholders_written: outcome.placeholders_written,
            bootstrap_marker_written: outcome.bootstrap_marker_written,
        }),
    ))
}

pub(super) async fn notify_agent(
    Path(agent_id): Path<String>,
    State(state): State<AppState>,
) -> Result<(StatusCode, Json<NotifyResponse>), (StatusCode, Json<ErrorResponse>)> {
    let (status_code, json) = notify_single_agent(&state, &agent_id)
        .await
        .map_err(map_error)?;

    Ok((
        status_code,
        Json(NotifyResponse {
            status: if status_code.is_success() {
                "ok".to_string()
            } else {
                "error".to_string()
            },
            agent_id,
            code: status_code.as_u16(),
            body: json,
        }),
    ))
}

pub(super) async fn notify_agents_batch(
    State(state): State<AppState>,
    Json(payload): Json<BatchNotifyRequest>,
) -> Result<(StatusCode, Json<BatchNotifyResponse>), (StatusCode, Json<ErrorResponse>)> {
    let agent_ids = if payload.agent_ids.is_empty() {
        collect_known_agent_ids(&state).await.map_err(map_error)?
    } else {
        payload.agent_ids
    };

    let mut results = Vec::with_capacity(agent_ids.len());
    for agent_id in agent_ids {
        let notify_result = notify_single_agent(&state, &agent_id).await;
        match notify_result {
            Ok((status_code, body)) => results.push(NotifyResponse {
                status: if status_code.is_success() {
                    "ok".to_string()
                } else {
                    "error".to_string()
                },
                agent_id,
                code: status_code.as_u16(),
                body,
            }),
            Err(error) => {
                let (status_code, payload) = map_error(error);
                results.push(NotifyResponse {
                    status: "error".to_string(),
                    agent_id,
                    code: status_code.as_u16(),
                    body: Some(serde_json::json!({"error": payload.error})),
                });
            }
        }
    }

    let failed = results
        .iter()
        .filter(|result| result.status != "ok")
        .count();
    let status = if failed == 0 { "ok" } else { "partial" };
    Ok((
        StatusCode::OK,
        Json(BatchNotifyResponse {
            status: status.to_string(),
            notified: results.len().saturating_sub(failed),
            failed,
            results,
        }),
    ))
}

pub(super) async fn get_agent_status(
    Path(agent_id): Path<String>,
    State(state): State<AppState>,
) -> Result<(StatusCode, Json<Value>), (StatusCode, Json<ErrorResponse>)> {
    let addr = resolve_agent_address(&state, &agent_id)
        .await
        .map_err(map_error)?;
    let response = send_signed_request(&state, "GET", &addr, "/status", &[])
        .await
        .map_err(map_error)?;
    let status_code = response.status();
    let payload = response.json::<Value>().await.map_err(|error| {
        (
            StatusCode::BAD_GATEWAY,
            Json(ErrorResponse {
                error: format!("failed to decode agent response: {error}"),
            }),
        )
    })?;
    Ok((status_code, Json(payload)))
}

pub(super) async fn get_agent_runs(
    Path(agent_id): Path<String>,
    State(state): State<AppState>,
) -> Result<(StatusCode, Json<Value>), (StatusCode, Json<ErrorResponse>)> {
    let addr = resolve_agent_address(&state, &agent_id)
        .await
        .map_err(map_error)?;
    let response = send_signed_request(&state, "GET", &addr, "/runs", &[])
        .await
        .map_err(map_error)?;
    let status_code = response.status();
    let payload = response.json::<Value>().await.map_err(|error| {
        (
            StatusCode::BAD_GATEWAY,
            Json(ErrorResponse {
                error: format!("failed to decode agent response: {error}"),
            }),
        )
    })?;
    Ok((status_code, Json(payload)))
}

pub(super) async fn get_agent_run(
    Path((agent_id, run_id)): Path<(String, String)>,
    State(state): State<AppState>,
) -> Result<(StatusCode, Json<Value>), (StatusCode, Json<ErrorResponse>)> {
    let addr = resolve_agent_address(&state, &agent_id)
        .await
        .map_err(map_error)?;
    let response = send_signed_request(&state, "GET", &addr, &format!("/runs/{run_id}"), &[])
        .await
        .map_err(map_error)?;
    let status_code = response.status();
    let payload = response.json::<Value>().await.map_err(|error| {
        (
            StatusCode::BAD_GATEWAY,
            Json(ErrorResponse {
                error: format!("failed to decode agent response: {error}"),
            }),
        )
    })?;
    Ok((status_code, Json(payload)))
}

pub(super) async fn get_agent_logs(
    Path(agent_id): Path<String>,
    State(state): State<AppState>,
    uri: Uri,
) -> Result<Response, (StatusCode, Json<ErrorResponse>)> {
    let addr = resolve_agent_address(&state, &agent_id)
        .await
        .map_err(map_error)?;
    let path = if let Some(query) = uri.query() {
        format!("/logs?{query}")
    } else {
        "/logs".to_string()
    };
    let response = send_signed_request(&state, "GET", &addr, &path, &[])
        .await
        .map_err(map_error)?;

    let status = response.status();
    let content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string)
        .unwrap_or_else(|| "application/x-ndjson".to_string());
    let mut upstream = response;
    let (tx, rx) = mpsc::channel::<Result<Bytes, Infallible>>(16);
    let is_ndjson = content_type.contains("ndjson");
    tokio::spawn(async move {
        loop {
            match upstream.chunk().await {
                Ok(Some(chunk)) => {
                    if tx.send(Ok(chunk)).await.is_err() {
                        break;
                    }
                }
                Ok(None) => break,
                Err(error) => {
                    let error_chunk = if is_ndjson {
                        let payload = serde_json::json!({
                            "level": "error",
                            "msg": format!("upstream logs stream failed: {error}"),
                            "event": "proxy_stream_error"
                        });
                        format!("{payload}\n")
                    } else {
                        format!("::error::upstream logs stream failed: {error}\n")
                    };
                    let _ = tx.send(Ok(Bytes::from(error_chunk))).await;
                    break;
                }
            }
        }
    });

    let mut proxy_response = Response::new(Body::from_stream(ReceiverStream::new(rx)));
    *proxy_response.status_mut() = status;
    let content_type_value = axum::http::HeaderValue::from_str(&content_type).map_err(|error| {
        (
            StatusCode::BAD_GATEWAY,
            Json(ErrorResponse {
                error: format!("invalid agent content-type: {error}"),
            }),
        )
    })?;
    proxy_response
        .headers_mut()
        .insert(axum::http::header::CONTENT_TYPE, content_type_value);
    Ok(proxy_response)
}

pub(super) async fn upload_workflow_template(
    State(state): State<AppState>,
    Json(payload): Json<UploadWorkflowRequest>,
) -> Result<(StatusCode, Json<UploadWorkflowResponse>), (StatusCode, Json<ErrorResponse>)> {
    validate_template_name(&payload.name).map_err(map_error)?;
    validate_workflow_payload(&payload.workflow_toml).map_err(map_error)?;

    let key = workflow_template_key(&payload.name);
    let existing = state.store.get_text(&key).await.map_err(map_error)?;
    if existing.is_some() && !payload.overwrite {
        return Err((
            StatusCode::CONFLICT,
            Json(ErrorResponse {
                error: format!("workflow template {} already exists", payload.name),
            }),
        ));
    }

    state
        .store
        .put_text(&key, &payload.workflow_toml)
        .await
        .map_err(map_error)?;

    Ok((
        if existing.is_some() {
            StatusCode::OK
        } else {
            StatusCode::CREATED
        },
        Json(UploadWorkflowResponse {
            status: "stored".to_string(),
            name: payload.name,
            key,
            overwritten: existing.is_some(),
        }),
    ))
}

pub(super) async fn list_workflow_templates(
    State(state): State<AppState>,
) -> Result<Json<Vec<WorkflowTemplateInfo>>, (StatusCode, Json<ErrorResponse>)> {
    let keys = state
        .store
        .list_keys(WORKFLOW_TEMPLATE_PREFIX)
        .await
        .map_err(map_error)?;

    let mut templates = keys
        .into_iter()
        .filter_map(|key| {
            let template_key = key.clone();
            key.strip_prefix(WORKFLOW_TEMPLATE_PREFIX)
                .and_then(|name| name.strip_suffix(".toml"))
                .map(|name| WorkflowTemplateInfo {
                    name: name.to_string(),
                    key: template_key,
                })
        })
        .collect::<Vec<_>>();
    templates.sort_by(|left, right| left.name.cmp(&right.name));
    Ok(Json(templates))
}

pub(super) async fn assign_workflow(
    Path(agent_id): Path<String>,
    State(state): State<AppState>,
    Json(payload): Json<AssignWorkflowRequest>,
) -> Result<(StatusCode, Json<AssignResponse>), (StatusCode, Json<ErrorResponse>)> {
    let notify = payload.notify;
    let workflow_toml = resolve_assign_workflow_toml(&state, payload)
        .await
        .map_err(map_error)?;
    assign_workflow_to_agent(&state, agent_id, workflow_toml, notify).await
}

async fn resolve_assign_workflow_toml(
    state: &AppState,
    payload: AssignWorkflowRequest,
) -> Result<String, MatrixError> {
    match (payload.workflow_toml, payload.workflow_name) {
        (Some(workflow_toml), None) => {
            validate_workflow_payload(&workflow_toml)?;
            Ok(workflow_toml)
        }
        (None, Some(workflow_name)) => {
            validate_template_name(&workflow_name)?;
            let key = workflow_template_key(&workflow_name);
            let workflow_toml = state.store.get_text(&key).await?.ok_or_else(|| {
                MatrixError::Config(format!("workflow template {workflow_name} not found"))
            })?;
            validate_workflow_payload(&workflow_toml)?;
            Ok(workflow_toml)
        }
        (Some(_), Some(_)) => Err(MatrixError::Config(
            "specify only one of workflow_toml or workflow_name".to_string(),
        )),
        (None, None) => Err(MatrixError::Config(
            "workflow_toml or workflow_name is required".to_string(),
        )),
    }
}

async fn assign_workflow_to_agent(
    state: &AppState,
    agent_id: String,
    workflow_toml: String,
    notify: bool,
) -> Result<(StatusCode, Json<AssignResponse>), (StatusCode, Json<ErrorResponse>)> {
    let _ = resolve_agent_address(state, &agent_id)
        .await
        .map_err(map_error)?;

    validate_workflow_payload(&workflow_toml).map_err(map_error)?;

    let timestamp = matrix_common::auth::unix_timestamp_now().map_err(map_error)?;
    let sequence = state.nonce_counter.fetch_add(1, Ordering::Relaxed);
    let workflow_key = format!("workflows/{agent_id}/{timestamp}-{sequence}.toml");
    state
        .store
        .put_text(&workflow_key, &workflow_toml)
        .await
        .map_err(map_error)?;

    let pending_key = format!("agents/{agent_id}/pending.toml");
    let pending_text = state
        .store
        .get_text(&pending_key)
        .await
        .map_err(map_error)?;
    let mut queue = match pending_text {
        Some(value) => parse_pending_queue_toml(&value).map_err(map_error)?,
        None => PendingWorkflowQueue::default(),
    };
    queue.workflows.push(workflow_key.clone());
    let queue_text = serialize_pending_queue_toml(&queue).map_err(map_error)?;
    state
        .store
        .put_text(&pending_key, &queue_text)
        .await
        .map_err(map_error)?;

    info!(agent_id = %agent_id, workflow_key = %workflow_key, pending_key = %pending_key, "assigned pending workflow");

    let notify_status = if notify {
        let addr = resolve_agent_address(state, &agent_id)
            .await
            .map_err(map_error)?;
        let response = send_signed_request(state, "POST", &addr, "/notify/pull-config", &[])
            .await
            .map_err(map_error)?;
        Some(response.status().as_u16())
    } else {
        None
    };

    Ok((
        StatusCode::ACCEPTED,
        Json(AssignResponse {
            status: "assigned".to_string(),
            agent_id,
            key: workflow_key,
            notify_status,
        }),
    ))
}

pub(super) async fn assign_self_update(
    Path(agent_id): Path<String>,
    State(state): State<AppState>,
    Json(payload): Json<AssignSelfUpdateRequest>,
) -> Result<(StatusCode, Json<AssignResponse>), (StatusCode, Json<ErrorResponse>)> {
    let workflow = render_agent_update_workflow(
        &payload.manifest_url,
        &payload.signing_secret,
        payload.install_dir.as_deref(),
    );
    assign_workflow_to_agent(&state, agent_id, workflow, payload.notify).await
}

pub(super) fn render_agent_update_workflow(
    manifest_url: &str,
    signing_secret: &str,
    install_dir: Option<&str>,
) -> String {
    let quoted_manifest = toml::Value::String(manifest_url.to_string()).to_string();
    let quoted_secret = toml::Value::String(signing_secret.to_string()).to_string();
    let mut workflow = format!(
        "name = \"agent-self-update\"\nversion = 1\ntimeout = 600\n\n[[steps]]\nname = \"self-update\"\nuses = \"agent/update\"\n\n[steps.with]\nmanifest_url = {quoted_manifest}\nsigning_secret = {quoted_secret}\n"
    );
    if let Some(path) = install_dir {
        let quoted_path = toml::Value::String(path.to_string()).to_string();
        workflow.push_str(&format!("install_dir = {quoted_path}\n"));
    }
    workflow
}

pub(super) fn validate_workflow_payload(payload: &str) -> Result<(), MatrixError> {
    parse_workflow_toml(payload)?;
    Ok(())
}

pub(super) fn validate_template_name(name: &str) -> Result<(), MatrixError> {
    if name.is_empty() {
        return Err(MatrixError::Config(
            "workflow template name is empty".to_string(),
        ));
    }
    if name.len() > 128 {
        return Err(MatrixError::Config(
            "workflow template name is too long".to_string(),
        ));
    }
    if name.starts_with('/') || name.contains("..") {
        return Err(MatrixError::Config(
            "workflow template name contains invalid path segments".to_string(),
        ));
    }
    if !name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    {
        return Err(MatrixError::Config(
            "workflow template name contains unsupported characters".to_string(),
        ));
    }
    Ok(())
}

pub(super) fn workflow_template_key(name: &str) -> String {
    format!("{WORKFLOW_TEMPLATE_PREFIX}{name}.toml")
}
