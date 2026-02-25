use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use axum::http::StatusCode;
use axum::middleware;
use axum::routing::{get, post};
use axum::{Json, Router};

use matrix_common::config::ServerConfig;
use matrix_common::error::MatrixError;

use crate::storage::S3ObjectStore;

mod auth;
mod client;
mod handlers;
mod models;

use auth::authorize_control_plane;
use handlers::*;
use models::ErrorResponse;

#[derive(Clone)]
/// Shared server API state.
pub struct AppState {
    config: Arc<ServerConfig>,
    store: Arc<S3ObjectStore>,
    client: reqwest::Client,
    nonce_counter: Arc<AtomicU64>,
}

impl AppState {
    /// Build API state from server configuration.
    pub async fn new(config: ServerConfig) -> Result<Self, MatrixError> {
        let store = Arc::new(S3ObjectStore::new(&config.config_store).await?);
        Ok(Self {
            config: Arc::new(config),
            store,
            client: reqwest::Client::new(),
            nonce_counter: Arc::new(AtomicU64::new(1)),
        })
    }
}

/// Build REST routes for the minimal control plane.
pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/api/storage/init", post(init_storage))
        .route("/api/agents", get(list_agents))
        .route("/api/agents/notify", post(notify_agents_batch))
        .route("/api/agents/{id}/notify", post(notify_agent))
        .route("/api/agents/{id}/status", get(get_agent_status))
        .route("/api/agents/{id}/logs", get(get_agent_logs))
        .route("/api/agents/{id}/runs", get(get_agent_runs))
        .route("/api/agents/{id}/runs/{run_id}", get(get_agent_run))
        .route("/api/agents/{id}/assign", post(assign_workflow))
        .route("/api/agents/{id}/self-update", post(assign_self_update))
        .route("/api/workflows", post(upload_workflow_template))
        .route("/api/workflows", get(list_workflow_templates))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            authorize_control_plane,
        ))
        .with_state(state)
}

fn map_error(error: MatrixError) -> (StatusCode, Json<ErrorResponse>) {
    let status = match &error {
        MatrixError::Workflow(_) => StatusCode::BAD_REQUEST,
        MatrixError::Config(message) => {
            if message.contains("not found") {
                StatusCode::NOT_FOUND
            } else {
                StatusCode::BAD_REQUEST
            }
        }
        MatrixError::Auth(_) => StatusCode::UNAUTHORIZED,
        MatrixError::Serialization(_) => StatusCode::BAD_REQUEST,
        MatrixError::Storage(_) | MatrixError::Http(_) => StatusCode::BAD_GATEWAY,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };

    (
        status,
        Json(ErrorResponse {
            error: error.to_string(),
        }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderMap;

    use super::auth::is_control_plane_request_authorized;
    use matrix_common::config::{AgentEntry, ConfigStoreConfig, ControlPlaneAuthConfig};

    fn test_server_config(control_plane_api_key: Option<&str>) -> ServerConfig {
        ServerConfig {
            listen_addr: "127.0.0.1:0".to_string(),
            config_store: ConfigStoreConfig {
                endpoint: "http://localhost:9000".to_string(),
                bucket: "matrix".to_string(),
                access_key: "access".to_string(),
                secret_key: "secret".to_string(),
                region: Some("us-east-1".to_string()),
                poll_interval: Some(0),
            },
            hmac_secret: "hmac-secret".to_string(),
            agents: vec![AgentEntry {
                id: "agent-1".to_string(),
                addr: "127.0.0.1:8080".to_string(),
            }],
            control_plane_auth: control_plane_api_key.map(|api_key| ControlPlaneAuthConfig {
                api_key: api_key.to_string(),
            }),
        }
    }

    #[test]
    fn test_map_error_uses_expected_status_codes() {
        let (status, _) = map_error(MatrixError::Config("agent not found".to_string()));
        assert_eq!(status, StatusCode::NOT_FOUND);

        let (status, _) = map_error(MatrixError::Config("invalid request".to_string()));
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let (status, _) = map_error(MatrixError::Workflow("bad workflow".to_string()));
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let (status, _) = map_error(MatrixError::Auth("bad".to_string()));
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        let (status, _) = map_error(MatrixError::Storage("down".to_string()));
        assert_eq!(status, StatusCode::BAD_GATEWAY);

        let (status, _) = map_error(MatrixError::Serialization("oops".to_string()));
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    #[test]
    fn test_normalize_agent_address_accepts_host_port_and_full_url() {
        assert_eq!(
            client::normalize_agent_address("127.0.0.1:8080"),
            "http://127.0.0.1:8080"
        );
        assert_eq!(
            client::normalize_agent_address("http://10.0.0.5:9090"),
            "http://10.0.0.5:9090"
        );
        assert_eq!(
            client::normalize_agent_address("https://agent.example.com"),
            "https://agent.example.com"
        );
    }

    #[test]
    fn test_render_agent_update_workflow_contains_required_fields() {
        let workflow = handlers::render_agent_update_workflow(
            "https://example.invalid/manifest.json",
            "secret-value",
            Some("/opt/matrix/agent"),
        );
        assert!(workflow.contains("uses = \"agent/update\""));
        assert!(workflow.contains("manifest_url = \"https://example.invalid/manifest.json\""));
        assert!(workflow.contains("signing_secret = \"secret-value\""));
        assert!(workflow.contains("install_dir = \"/opt/matrix/agent\""));
    }

    #[test]
    fn test_validate_workflow_payload_rejects_invalid_workflow() {
        let error = handlers::validate_workflow_payload("name = \"broken\"\n[[steps]]\nname = \"missing\"\n")
            .expect_err("must reject invalid workflow");
        assert!(matches!(error, MatrixError::Workflow(_)));
    }

    #[test]
    fn test_is_control_plane_request_authorized_when_disabled() {
        let headers = HeaderMap::new();
        let config = test_server_config(None);
        assert!(is_control_plane_request_authorized(&config, &headers));
    }

    #[test]
    fn test_is_control_plane_request_authorized_accepts_header_or_bearer() {
        let config = test_server_config(Some("phase5-key"));

        let mut api_key_headers = HeaderMap::new();
        api_key_headers.insert("x-api-key", "phase5-key".parse().expect("valid header"));
        assert!(is_control_plane_request_authorized(&config, &api_key_headers));

        let mut bearer_headers = HeaderMap::new();
        bearer_headers.insert(
            axum::http::header::AUTHORIZATION,
            "Bearer phase5-key".parse().expect("valid header"),
        );
        assert!(is_control_plane_request_authorized(&config, &bearer_headers));

        let mut bad_headers = HeaderMap::new();
        bad_headers.insert("x-api-key", "wrong".parse().expect("valid header"));
        assert!(!is_control_plane_request_authorized(&config, &bad_headers));
    }

    #[test]
    fn test_validate_template_name_accepts_safe_name() {
        handlers::validate_template_name("release-update_v1.2").expect("safe name should pass");
    }

    #[test]
    fn test_validate_template_name_rejects_unsafe_name() {
        let invalid = ["", "../escape", "/root", "contains space", "name/segment"];
        for name in invalid {
            let error = handlers::validate_template_name(name).expect_err("name should be rejected");
            assert!(matches!(error, MatrixError::Config(_)));
        }
    }

    #[test]
    fn test_workflow_template_key_uses_template_prefix() {
        assert_eq!(
            handlers::workflow_template_key("deploy-shadowsocks"),
            "workflows/templates/deploy-shadowsocks.toml"
        );
    }
}
