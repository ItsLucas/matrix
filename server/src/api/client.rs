use axum::http::StatusCode;
use serde_json::Value;

use matrix_common::auth::{
    AUTHORIZATION_PREFIX, NONCE_HEADER, TIMESTAMP_HEADER, sign_request, unix_timestamp_now,
};
use matrix_common::error::MatrixError;

use super::AppState;

pub(super) async fn notify_single_agent(
    state: &AppState,
    agent_id: &str,
) -> Result<(StatusCode, Option<Value>), MatrixError> {
    let addr = resolve_agent_address(state, agent_id).await?;
    let path = "/notify/pull-config";
    let response = send_signed_request(state, "POST", &addr, path, &[]).await?;
    let status_code = response.status();
    let body = response.json::<Value>().await.ok();
    Ok((status_code, body))
}

pub(super) async fn collect_known_agent_ids(state: &AppState) -> Result<Vec<String>, MatrixError> {
    let mut ids = state
        .store
        .list_ready_reports()
        .await?
        .into_iter()
        .map(|report| report.agent_id)
        .collect::<Vec<_>>();

    for configured in &state.config.agents {
        if !ids.iter().any(|id| id == &configured.id) {
            ids.push(configured.id.clone());
        }
    }

    ids.sort();
    Ok(ids)
}

pub(super) async fn resolve_agent_address(
    state: &AppState,
    agent_id: &str,
) -> Result<String, MatrixError> {
    let reports = state.store.list_ready_reports().await?;
    if let Some(report) = reports.into_iter().find(|item| item.agent_id == agent_id) {
        return Ok(normalize_agent_address(&report.addr));
    }

    state
        .config
        .agents
        .iter()
        .find(|item| item.id == agent_id)
        .map(|item| normalize_agent_address(&item.addr))
        .ok_or_else(|| MatrixError::Config(format!("agent {agent_id} not found")))
}

pub(super) fn normalize_agent_address(addr: &str) -> String {
    if addr.starts_with("http://") || addr.starts_with("https://") {
        addr.to_string()
    } else {
        format!("http://{addr}")
    }
}

pub(super) async fn send_signed_request(
    state: &AppState,
    method: &str,
    agent_addr: &str,
    path: &str,
    body: &[u8],
) -> Result<reqwest::Response, MatrixError> {
    let timestamp = unix_timestamp_now()?;
    let nonce = format!(
        "{}-{}",
        timestamp,
        state
            .nonce_counter
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    );
    let signature = sign_request(
        &state.config.hmac_secret,
        method,
        path,
        timestamp,
        &nonce,
        body,
    )?;

    let method = reqwest::Method::from_bytes(method.as_bytes())
        .map_err(|error| MatrixError::Http(format!("invalid method: {error}")))?;
    let url = format!("{}{}", agent_addr.trim_end_matches('/'), path);

    state
        .client
        .request(method, url)
        .header(TIMESTAMP_HEADER, timestamp.to_string())
        .header(NONCE_HEADER, nonce)
        .header(
            reqwest::header::AUTHORIZATION,
            format!("{AUTHORIZATION_PREFIX}{signature}"),
        )
        .body(body.to_vec())
        .send()
        .await
        .map_err(|error| MatrixError::Http(format!("failed to call agent: {error}")))
}
