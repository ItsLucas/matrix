use serde::Deserialize;

/// Top-level agent configuration, loaded from a TOML file.
#[derive(Debug, Deserialize, Clone)]
pub struct AgentConfig {
    /// Agent-specific settings.
    pub agent: AgentSection,

    /// S3/R2 configuration for config and workflow pulling.
    pub config_store: ConfigStoreConfig,

    /// Optional metrics configuration.
    pub metrics: Option<MetricsConfig>,
}

/// Core agent identity and HTTP API settings.
#[derive(Debug, Deserialize, Clone)]
pub struct AgentSection {
    /// Unique identifier for this agent.
    pub id: String,

    /// HTTP API listen address, e.g. "0.0.0.0:8080".
    pub listen_addr: String,

    /// HMAC shared secret for request signature verification.
    pub hmac_secret: String,

    /// Policy for pulled `config.toml` changes: `hot` or `restart`.
    pub restart_policy: Option<String>,
}

/// S3/R2-compatible object storage for configuration and workflow files.
#[derive(Debug, Deserialize, Clone)]
pub struct ConfigStoreConfig {
    /// S3-compatible endpoint URL.
    pub endpoint: String,

    /// Bucket name.
    pub bucket: String,

    /// Access key ID.
    pub access_key: String,

    /// Secret access key.
    pub secret_key: String,

    /// Region (defaults to "auto" for R2).
    pub region: Option<String>,

    /// Poll interval in seconds. Defaults to 300 when omitted. 0 disables polling.
    pub poll_interval: Option<u64>,
}

/// Metrics collection and export configuration.
#[derive(Debug, Deserialize, Clone)]
pub struct MetricsConfig {
    /// Collection interval in seconds.
    pub collect_interval: u64,

    /// List of configured exporters.
    pub exporters: Vec<ExporterConfig>,
}

/// Configuration for a single metrics exporter.
#[derive(Debug, Deserialize, Clone)]
#[serde(tag = "type")]
pub enum ExporterConfig {
    /// InfluxDB v2 line protocol exporter.
    #[serde(rename = "influxdb")]
    InfluxDb {
        url: String,
        bucket: String,
        token: String,
        org: String,
    },

    /// Log-based exporter (outputs metrics via tracing, for debugging).
    #[serde(rename = "log")]
    Log,
}

/// Top-level server configuration, loaded from a TOML file.
#[derive(Debug, Deserialize, Clone)]
pub struct ServerConfig {
    /// HTTP listen address, e.g. "0.0.0.0:8080".
    pub listen_addr: String,

    /// S3/R2 configuration for workflow management.
    pub config_store: ConfigStoreConfig,

    /// HMAC secret used to sign requests to Agent APIs.
    pub hmac_secret: String,

    /// Optional static agents and addresses as fallback.
    #[serde(default)]
    pub agents: Vec<AgentEntry>,

    /// Optional control-plane authentication settings.
    pub control_plane_auth: Option<ControlPlaneAuthConfig>,
}

/// Control-plane authentication settings.
#[derive(Debug, Deserialize, Clone)]
pub struct ControlPlaneAuthConfig {
    /// Shared API key required for server REST API calls.
    pub api_key: String,
}

/// A static fallback agent entry in the server's configuration.
#[derive(Debug, Deserialize, Clone)]
pub struct AgentEntry {
    /// Agent unique identifier.
    pub id: String,

    /// Agent HTTP API base URL, e.g. "http://10.0.0.1:8080".
    pub addr: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_deserialize_agent_config_with_supported_exporters() {
        let input = r#"
[agent]
id = "agent-a"
listen_addr = "0.0.0.0:8081"
hmac_secret = "secret"

[config_store]
endpoint = "https://r2.example.com"
bucket = "matrix"
access_key = "access"
secret_key = "secret"
region = "auto"
poll_interval = 10

[metrics]
collect_interval = 5

[[metrics.exporters]]
type = "influxdb"
url = "http://localhost:8086"
bucket = "metrics"
token = "token"
org = "matrix"

[[metrics.exporters]]
type = "log"
"#;

        let config = toml::from_str::<AgentConfig>(input).expect("agent config should parse");

        assert_eq!(config.agent.id, "agent-a");
        assert_eq!(config.config_store.region.as_deref(), Some("auto"));
        assert_eq!(config.config_store.poll_interval, Some(10));

        let metrics = config.metrics.expect("metrics should be present");
        assert_eq!(metrics.collect_interval, 5);
        assert_eq!(metrics.exporters.len(), 2);

        match &metrics.exporters[0] {
            ExporterConfig::InfluxDb {
                url,
                bucket,
                token,
                org,
            } => {
                assert_eq!(url, "http://localhost:8086");
                assert_eq!(bucket, "metrics");
                assert_eq!(token, "token");
                assert_eq!(org, "matrix");
            }
            other => panic!("unexpected exporter: {other:?}"),
        }
        assert!(matches!(metrics.exporters[1], ExporterConfig::Log));
    }

    #[test]
    fn test_deserialize_agent_config_without_metrics() {
        let input = r#"
[agent]
id = "agent-b"
listen_addr = "127.0.0.1:8080"
hmac_secret = "secret"

[config_store]
endpoint = "https://s3.example.com"
bucket = "matrix"
access_key = "access"
secret_key = "secret"
"#;

        let config = toml::from_str::<AgentConfig>(input).expect("agent config should parse");
        assert!(config.metrics.is_none());
        assert!(config.config_store.region.is_none());
        assert!(config.config_store.poll_interval.is_none());
    }

    #[test]
    fn test_deserialize_server_config_defaults_agents_to_empty() {
        let input = r#"
listen_addr = "0.0.0.0:9000"
hmac_secret = "server-secret"

[config_store]
endpoint = "https://s3.example.com"
bucket = "matrix"
access_key = "access"
secret_key = "secret"
"#;

        let config = toml::from_str::<ServerConfig>(input).expect("server config should parse");
        assert_eq!(config.listen_addr, "0.0.0.0:9000");
        assert!(config.agents.is_empty());
        assert!(config.control_plane_auth.is_none());
    }

    #[test]
    fn test_deserialize_server_config_with_control_plane_auth() {
        let input = r#"
listen_addr = "0.0.0.0:9000"
hmac_secret = "server-secret"

[config_store]
endpoint = "https://s3.example.com"
bucket = "matrix"
access_key = "access"
secret_key = "secret"

[control_plane_auth]
api_key = "control-plane-secret"
"#;

        let config = toml::from_str::<ServerConfig>(input).expect("server config should parse");
        let auth = config
            .control_plane_auth
            .expect("control plane auth should be present");
        assert_eq!(auth.api_key, "control-plane-secret");
    }

    #[test]
    fn test_deserialize_exporter_rejects_unknown_type() {
        let input = r#"
[agent]
id = "agent-c"
listen_addr = "0.0.0.0:8080"
hmac_secret = "secret"

[config_store]
endpoint = "https://s3.example.com"
bucket = "matrix"
access_key = "access"
secret_key = "secret"

[metrics]
collect_interval = 1

[[metrics.exporters]]
type = "unknown"
"#;

        let error = toml::from_str::<AgentConfig>(input).expect_err("config should be invalid");
        assert!(error.to_string().contains("unknown variant"));
    }
}
