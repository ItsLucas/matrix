use std::collections::HashMap;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::error::MatrixError;

/// Value type for a metric field.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum MetricValue {
    /// Signed integer field value.
    Integer(i64),
    /// Floating point field value.
    Float(f64),
    /// Boolean field value.
    Boolean(bool),
    /// String field value.
    Text(String),
}

/// A single metric point with tags and fields.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetricPoint {
    /// Metric measurement name.
    pub measurement: String,
    /// Unix timestamp in seconds.
    pub timestamp: i64,
    /// Indexed tag dimensions.
    pub tags: HashMap<String, String>,
    /// Field values for this data point.
    pub fields: HashMap<String, MetricValue>,
}

/// Metrics exporter trait.
#[async_trait]
pub trait MetricsExporter: Send + Sync {
    /// Export a batch of metric points.
    async fn export(&self, points: &[MetricPoint]) -> Result<(), MatrixError>;

    /// Return exporter name for diagnostics.
    fn name(&self) -> &'static str;
}
