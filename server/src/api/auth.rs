use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, Request, StatusCode};
use axum::middleware::Next;
use axum::response::Response;

use matrix_common::config::ServerConfig;

use super::AppState;

pub(super) async fn authorize_control_plane(
    State(state): State<AppState>,
    request: Request<Body>,
    next: Next,
) -> Response {
    if is_control_plane_request_authorized(state.config.as_ref(), request.headers()) {
        return next.run(request).await;
    }

    let mut response = Response::new(Body::from(
        serde_json::json!({ "error": "invalid control-plane api key" }).to_string(),
    ));
    *response.status_mut() = StatusCode::UNAUTHORIZED;
    response.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        axum::http::HeaderValue::from_static("application/json"),
    );
    response
}

pub(super) fn is_control_plane_request_authorized(
    config: &ServerConfig,
    headers: &HeaderMap,
) -> bool {
    let Some(auth) = config.control_plane_auth.as_ref() else {
        return true;
    };

    if let Some(value) = headers
        .get("x-api-key")
        .and_then(|header| header.to_str().ok())
        && value == auth.api_key
    {
        return true;
    }

    if let Some(value) = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|header| header.to_str().ok())
        && let Some(token) = value.strip_prefix("Bearer ")
    {
        return token == auth.api_key;
    }

    false
}
