use std::sync::Arc;

use axum::Json;
use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::header::CONTENT_TYPE;
use axum::http::{HeaderMap, Request, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Router, body};
use serde::{Deserialize, Serialize};

use matrix_common::auth::{
    AUTHORIZATION_HEADER, AUTHORIZATION_PREFIX, NONCE_HEADER, NonceCache, TIMESTAMP_HEADER,
    VerifyRequestInput, unix_timestamp_now, verify_request,
};
use matrix_common::error::MatrixError;

use crate::engine::{AgentStatus, QueueError, RunSummary, WorkflowEngine};

/// Shared application state.
#[derive(Clone)]
pub struct AppState {
    hmac_secret: String,
    nonce_cache: Arc<NonceCache>,
    engine: Arc<WorkflowEngine>,
}

impl AppState {
    /// Create app state.
    pub fn new(hmac_secret: String, engine: Arc<WorkflowEngine>) -> Self {
        Self {
            hmac_secret,
            nonce_cache: Arc::new(NonceCache::new()),
            engine,
        }
    }
}

/// Build agent API router.
pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/notify/pull-config", post(notify_pull_config))
        .route("/logs", get(get_logs))
        .route("/runs", get(get_runs))
        .route("/runs/{run_id}", get(get_run))
        .route("/status", get(get_status))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            auth_middleware,
        ))
        .with_state(state)
}

#[derive(Debug, Serialize)]
struct NotifyResponse {
    status: String,
    message: String,
}

#[derive(Debug, Serialize)]
struct StatusResponse {
    agent_id: String,
    version: String,
    uptime_seconds: u64,
    current_workflow: Option<String>,
    last_workflow: Option<matrix_common::workflow::WorkflowResult>,
    last_config_pull: Option<i64>,
    workflows_executed: u64,
    workflows_failed: u64,
    poll_interval: u64,
    restart_requested: bool,
    config_etag: Option<String>,
}

#[derive(Debug, Deserialize, Default)]
struct LogsQuery {
    format: Option<String>,
    follow: Option<bool>,
    run_id: Option<String>,
    since_seq: Option<u64>,
}

/// Trigger a pull-config cycle.
async fn notify_pull_config(State(state): State<AppState>) -> Response {
    match state.engine.enqueue_pull_config() {
        Ok(()) => (
            StatusCode::ACCEPTED,
            Json(NotifyResponse {
                status: "accepted".to_string(),
                message: "pull-config queued".to_string(),
            }),
        )
            .into_response(),
        Err(QueueError::Full) => (
            StatusCode::TOO_MANY_REQUESTS,
            Json(NotifyResponse {
                status: "rejected".to_string(),
                message: "execution queue is full".to_string(),
            }),
        )
            .into_response(),
        Err(QueueError::Closed) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(NotifyResponse {
                status: "unavailable".to_string(),
                message: "execution worker is unavailable".to_string(),
            }),
        )
            .into_response(),
    }
}

/// Stream execution logs in NDJSON.
async fn get_logs(State(state): State<AppState>, Query(query): Query<LogsQuery>) -> Response {
    let format = query.format.as_deref().unwrap_or("ndjson");
    let follow = query.follow.unwrap_or(true);
    let run_id = query.run_id;
    let since_seq = query.since_seq;

    match format {
        "ndjson" => {
            let logs = state.engine.logs();
            let body = if follow {
                Body::from_stream(logs.ndjson_stream_filtered(run_id.clone(), since_seq).await)
            } else {
                Body::from_stream(
                    logs.ndjson_snapshot_stream_filtered(run_id.clone(), since_seq)
                        .await,
                )
            };
            ([(CONTENT_TYPE, "application/x-ndjson")], body).into_response()
        }
        "actions" => {
            let logs = state.engine.logs();
            let body = if follow {
                Body::from_stream(logs.actions_stream_filtered(run_id, since_seq).await)
            } else {
                Body::from_stream(logs.actions_snapshot_stream_filtered(run_id, since_seq).await)
            };
            ([(CONTENT_TYPE, "text/plain; charset=utf-8")], body).into_response()
        }
        _ => (
            StatusCode::BAD_REQUEST,
            Json(NotifyResponse {
                status: "invalid_request".to_string(),
                message: "unsupported logs format, expected ndjson or actions".to_string(),
            }),
        )
            .into_response(),
    }
}

/// Return recent workflow run summaries.
async fn get_runs(State(state): State<AppState>) -> Json<Vec<RunSummary>> {
    Json(state.engine.recent_runs().await)
}

/// Return one workflow run summary.
async fn get_run(Path(run_id): Path<String>, State(state): State<AppState>) -> Response {
    match state.engine.run_summary(&run_id).await {
        Some(summary) => Json(summary).into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(NotifyResponse {
                status: "not_found".to_string(),
                message: format!("run {run_id} not found"),
            }),
        )
            .into_response(),
    }
}

/// Return current agent status.
async fn get_status(State(state): State<AppState>) -> Json<StatusResponse> {
    let AgentStatus {
        agent_id,
        version,
        uptime_seconds,
        current_workflow,
        last_workflow,
        last_config_pull,
        workflows_executed,
        workflows_failed,
        poll_interval,
        restart_requested,
        config_etag,
    } = state.engine.status().await;

    Json(StatusResponse {
        agent_id,
        version,
        uptime_seconds,
        current_workflow,
        last_workflow,
        last_config_pull,
        workflows_executed,
        workflows_failed,
        poll_interval,
        restart_requested,
        config_etag,
    })
}

async fn auth_middleware(
    State(state): State<AppState>,
    request: Request<Body>,
    next: Next,
) -> Result<Response, StatusCode> {
    let (parts, body) = request.into_parts();
    let signature = extract_signature(&parts.headers)?;
    let timestamp = extract_timestamp(&parts.headers)?;
    let nonce = extract_nonce(&parts.headers)?;
    let method = parts.method.as_str().to_string();
    let path = parts
        .uri
        .path_and_query()
        .map(|value| value.as_str().to_string())
        .unwrap_or_else(|| parts.uri.path().to_string());

    let body_bytes = body::to_bytes(body, usize::MAX)
        .await
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    let now = unix_timestamp_now().map_err(|_| StatusCode::UNAUTHORIZED)?;
    verify_request(
        &state.hmac_secret,
        &VerifyRequestInput {
            method: &method,
            path: &path,
            timestamp,
            nonce: &nonce,
            body: &body_bytes,
            signature: &signature,
            window_secs: 300,
            now,
        },
        &state.nonce_cache,
    )
    .map_err(map_auth_error)?;

    let request = Request::from_parts(parts, Body::from(body_bytes));
    Ok(next.run(request).await)
}

fn extract_signature(headers: &HeaderMap) -> Result<String, StatusCode> {
    let value = headers
        .get(AUTHORIZATION_HEADER)
        .and_then(|value| value.to_str().ok())
        .ok_or(StatusCode::UNAUTHORIZED)?;
    if !value.starts_with(AUTHORIZATION_PREFIX) {
        return Err(StatusCode::UNAUTHORIZED);
    }
    let signature = value.trim_start_matches(AUTHORIZATION_PREFIX).trim();
    if signature.is_empty() {
        return Err(StatusCode::UNAUTHORIZED);
    }
    Ok(signature.to_string())
}

fn extract_timestamp(headers: &HeaderMap) -> Result<i64, StatusCode> {
    headers
        .get(TIMESTAMP_HEADER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<i64>().ok())
        .ok_or(StatusCode::UNAUTHORIZED)
}

fn extract_nonce(headers: &HeaderMap) -> Result<String, StatusCode> {
    let nonce = headers
        .get(NONCE_HEADER)
        .and_then(|value| value.to_str().ok())
        .ok_or(StatusCode::UNAUTHORIZED)?;
    if nonce.is_empty() {
        return Err(StatusCode::UNAUTHORIZED);
    }
    Ok(nonce.to_string())
}

fn map_auth_error(error: MatrixError) -> StatusCode {
    match error {
        MatrixError::Auth(_) => StatusCode::UNAUTHORIZED,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

#[cfg(test)]
mod tests {
    use axum::http::HeaderValue;

    use super::*;

    #[test]
    fn test_extract_signature_accepts_prefixed_header() {
        let mut headers = HeaderMap::new();
        headers.insert(
            AUTHORIZATION_HEADER,
            HeaderValue::from_static("HMAC-SHA256 deadbeef"),
        );

        let signature = extract_signature(&headers).expect("signature should be parsed");
        assert_eq!(signature, "deadbeef");
    }

    #[test]
    fn test_extract_signature_rejects_missing_or_invalid_header() {
        let missing = HeaderMap::new();
        assert_eq!(extract_signature(&missing), Err(StatusCode::UNAUTHORIZED));

        let mut bad_prefix = HeaderMap::new();
        bad_prefix.insert(
            AUTHORIZATION_HEADER,
            HeaderValue::from_static("Bearer deadbeef"),
        );
        assert_eq!(
            extract_signature(&bad_prefix),
            Err(StatusCode::UNAUTHORIZED)
        );

        let mut empty_sig = HeaderMap::new();
        empty_sig.insert(
            AUTHORIZATION_HEADER,
            HeaderValue::from_static("HMAC-SHA256   "),
        );
        assert_eq!(extract_signature(&empty_sig), Err(StatusCode::UNAUTHORIZED));
    }

    #[test]
    fn test_extract_timestamp_accepts_valid_integer() {
        let mut headers = HeaderMap::new();
        headers.insert(TIMESTAMP_HEADER, HeaderValue::from_static("1700000000"));

        let timestamp = extract_timestamp(&headers).expect("timestamp should parse");
        assert_eq!(timestamp, 1_700_000_000);
    }

    #[test]
    fn test_extract_timestamp_rejects_invalid_values() {
        let mut headers = HeaderMap::new();
        headers.insert(TIMESTAMP_HEADER, HeaderValue::from_static("not-a-number"));
        assert_eq!(extract_timestamp(&headers), Err(StatusCode::UNAUTHORIZED));

        let missing = HeaderMap::new();
        assert_eq!(extract_timestamp(&missing), Err(StatusCode::UNAUTHORIZED));
    }

    #[test]
    fn test_extract_nonce_rejects_empty_value() {
        let mut headers = HeaderMap::new();
        headers.insert(NONCE_HEADER, HeaderValue::from_static(""));
        assert_eq!(extract_nonce(&headers), Err(StatusCode::UNAUTHORIZED));
    }

    #[test]
    fn test_map_auth_error_maps_expected_status_codes() {
        assert_eq!(
            map_auth_error(MatrixError::Auth("bad".to_string())),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            map_auth_error(MatrixError::Http("oops".to_string())),
            StatusCode::INTERNAL_SERVER_ERROR
        );
    }
}
