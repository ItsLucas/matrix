use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use sysinfo::{Disks, Networks, System};
use tokio::time;
use tracing::{info, warn};

use matrix_common::auth::unix_timestamp_now;
use matrix_common::config::{ExporterConfig, MetricsConfig};
use matrix_common::error::MatrixError;
use matrix_common::metrics::{MetricPoint, MetricValue, MetricsExporter};

use crate::engine::WorkflowEngine;

mod influxdb;

const MAX_BUFFERED_POINTS: usize = 2000;

struct ExporterState {
    exporter: Arc<dyn MetricsExporter>,
    buffer: VecDeque<MetricPoint>,
}

impl ExporterState {
    fn new(exporter: Arc<dyn MetricsExporter>) -> Self {
        Self {
            exporter,
            buffer: VecDeque::new(),
        }
    }

    fn merged_points(&self, fresh: &[MetricPoint]) -> Vec<MetricPoint> {
        let mut merged = Vec::with_capacity(self.buffer.len() + fresh.len());
        merged.extend(self.buffer.iter().cloned());
        merged.extend(fresh.iter().cloned());
        merged
    }

    fn push_failed_batch(&mut self, fresh: &[MetricPoint]) {
        for point in fresh {
            if self.buffer.len() >= MAX_BUFFERED_POINTS {
                self.buffer.pop_front();
            }
            self.buffer.push_back(point.clone());
        }
    }

    fn push_merged_failed_batch(&mut self, merged: &[MetricPoint]) {
        self.buffer.clear();
        for point in merged {
            if self.buffer.len() >= MAX_BUFFERED_POINTS {
                self.buffer.pop_front();
            }
            self.buffer.push_back(point.clone());
        }
    }
}

struct MetricsService {
    agent_id: String,
    hostname: String,
    version: String,
    engine: Arc<WorkflowEngine>,
    collect_interval: Duration,
    system: System,
    exporters: Vec<ExporterState>,
}

impl MetricsService {
    fn new(
        agent_id: String,
        version: String,
        engine: Arc<WorkflowEngine>,
        collect_interval: Duration,
        exporters: Vec<ExporterState>,
    ) -> Self {
        let hostname = System::host_name().unwrap_or_else(|| "unknown".to_string());
        Self {
            agent_id,
            hostname,
            version,
            engine,
            collect_interval,
            system: System::new_all(),
            exporters,
        }
    }

    async fn run(mut self) {
        let mut ticker = time::interval(self.collect_interval);
        loop {
            ticker.tick().await;
            let points = self.collect_points().await;
            if points.is_empty() {
                continue;
            }

            for state in &mut self.exporters {
                let merged = state.merged_points(&points);
                match state.exporter.export(&merged).await {
                    Ok(()) => {
                        if !state.buffer.is_empty() {
                            info!(
                                exporter = state.exporter.name(),
                                flushed = state.buffer.len(),
                                "flushed buffered metrics"
                            );
                        }
                        state.buffer.clear();
                    }
                    Err(error) => {
                        warn!(
                            exporter = state.exporter.name(),
                            buffered = state.buffer.len(),
                            %error,
                            "metrics export failed"
                        );
                        if state.buffer.is_empty() {
                            state.push_failed_batch(&points);
                        } else {
                            state.push_merged_failed_batch(&merged);
                        }
                    }
                }
            }
        }
    }

    async fn collect_points(&mut self) -> Vec<MetricPoint> {
        let timestamp = match unix_timestamp_now() {
            Ok(value) => value,
            Err(error) => {
                warn!(%error, "failed to get current timestamp for metrics");
                return Vec::new();
            }
        };

        let status = self.engine.status().await;

        self.system.refresh_cpu_usage();
        self.system.refresh_memory();

        let mut points = Vec::new();

        let mut system_fields = HashMap::new();
        system_fields.insert(
            "cpu_usage".to_string(),
            MetricValue::Float(self.system.global_cpu_usage() as f64),
        );
        system_fields.insert(
            "mem_used".to_string(),
            MetricValue::Integer(self.system.used_memory() as i64),
        );
        system_fields.insert(
            "mem_total".to_string(),
            MetricValue::Integer(self.system.total_memory() as i64),
        );

        let mut tags = HashMap::new();
        tags.insert("agent_id".to_string(), self.agent_id.clone());
        tags.insert("hostname".to_string(), self.hostname.clone());

        points.push(MetricPoint {
            measurement: "system_metrics".to_string(),
            timestamp,
            tags,
            fields: system_fields,
        });

        let mut disks = Disks::new_with_refreshed_list();
        disks.refresh(true);
        for disk in disks.list() {
            let mut fields = HashMap::new();
            let total = disk.total_space() as i64;
            let available = disk.available_space() as i64;
            fields.insert("disk_total".to_string(), MetricValue::Integer(total));
            fields.insert(
                "disk_used".to_string(),
                MetricValue::Integer(total.saturating_sub(available)),
            );

            let mut disk_tags = HashMap::new();
            disk_tags.insert("agent_id".to_string(), self.agent_id.clone());
            disk_tags.insert("hostname".to_string(), self.hostname.clone());
            disk_tags.insert(
                "mount".to_string(),
                disk.mount_point().to_string_lossy().to_string(),
            );

            points.push(MetricPoint {
                measurement: "disk_metrics".to_string(),
                timestamp,
                tags: disk_tags,
                fields,
            });
        }

        let mut networks = Networks::new_with_refreshed_list();
        networks.refresh(true);
        for (interface, data) in &networks {
            let mut fields = HashMap::new();
            fields.insert(
                "rx_bytes".to_string(),
                MetricValue::Integer(data.total_received() as i64),
            );
            fields.insert(
                "tx_bytes".to_string(),
                MetricValue::Integer(data.total_transmitted() as i64),
            );

            let mut network_tags = HashMap::new();
            network_tags.insert("agent_id".to_string(), self.agent_id.clone());
            network_tags.insert("hostname".to_string(), self.hostname.clone());
            network_tags.insert("interface".to_string(), interface.to_string());

            points.push(MetricPoint {
                measurement: "network_traffic".to_string(),
                timestamp,
                tags: network_tags,
                fields,
            });
        }

        let mut health_fields = HashMap::new();
        health_fields.insert(
            "uptime_s".to_string(),
            MetricValue::Integer(status.uptime_seconds as i64),
        );
        health_fields.insert(
            "workflows_executed".to_string(),
            MetricValue::Integer(status.workflows_executed as i64),
        );
        health_fields.insert(
            "workflows_failed".to_string(),
            MetricValue::Integer(status.workflows_failed as i64),
        );

        let mut health_tags = HashMap::new();
        health_tags.insert("agent_id".to_string(), self.agent_id.clone());
        health_tags.insert("version".to_string(), self.version.clone());

        points.push(MetricPoint {
            measurement: "agent_health".to_string(),
            timestamp,
            tags: health_tags,
            fields: health_fields,
        });

        points
    }
}

/// Start metrics collection and exporter dispatch.
pub async fn start_metrics(
    config: &MetricsConfig,
    agent_id: String,
    version: String,
    engine: Arc<WorkflowEngine>,
) -> Result<(), MatrixError> {
    let mut exporters = Vec::new();
    for exporter in &config.exporters {
        match exporter {
            ExporterConfig::InfluxDb {
                url,
                bucket,
                token,
                org,
            } => exporters.push(ExporterState::new(Arc::new(
                influxdb::InfluxDbExporter::new(
                    url.clone(),
                    bucket.clone(),
                    token.clone(),
                    org.clone(),
                ),
            ))),
            ExporterConfig::Log => exporters.push(ExporterState::new(Arc::new(LogExporter))),
        }
    }

    if exporters.is_empty() {
        info!("metrics enabled without exporters, skipping metrics task");
        return Ok(());
    }

    let interval = Duration::from_secs(config.collect_interval.max(1));
    let service = MetricsService::new(agent_id, version, engine, interval, exporters);
    tokio::spawn(service.run());
    info!(
        collect_interval_s = interval.as_secs(),
        "metrics service started"
    );
    Ok(())
}

struct LogExporter;

#[async_trait::async_trait]
impl MetricsExporter for LogExporter {
    async fn export(&self, points: &[MetricPoint]) -> Result<(), MatrixError> {
        for point in points {
            info!(measurement = %point.measurement, tags = ?point.tags, fields = ?point.fields, "exporting metrics point to log");
        }
        Ok(())
    }

    fn name(&self) -> &'static str {
        "log"
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    fn point(name: &str, timestamp: i64) -> MetricPoint {
        MetricPoint {
            measurement: name.to_string(),
            timestamp,
            tags: HashMap::new(),
            fields: HashMap::from([("value".to_string(), MetricValue::Integer(timestamp))]),
        }
    }

    #[test]
    fn test_exporter_state_merges_buffer_and_fresh_points() {
        let exporter = Arc::new(LogExporter);
        let mut state = ExporterState::new(exporter);
        state.buffer.push_back(point("old", 1));

        let fresh = vec![point("new", 2)];
        let merged = state.merged_points(&fresh);

        assert_eq!(merged.len(), 2);
        assert_eq!(merged[0].measurement, "old");
        assert_eq!(merged[1].measurement, "new");
    }

    #[test]
    fn test_exporter_state_push_failed_batch_caps_buffer_size() {
        let exporter = Arc::new(LogExporter);
        let mut state = ExporterState::new(exporter);

        let batch: Vec<MetricPoint> = (0..(MAX_BUFFERED_POINTS as i64 + 20))
            .map(|value| point("p", value))
            .collect();
        state.push_failed_batch(&batch);

        assert_eq!(state.buffer.len(), MAX_BUFFERED_POINTS);
        assert_eq!(state.buffer.front().map(|item| item.timestamp), Some(20));
        assert_eq!(
            state.buffer.back().map(|item| item.timestamp),
            Some(MAX_BUFFERED_POINTS as i64 + 19)
        );
    }

    #[test]
    fn test_exporter_state_push_merged_failed_batch_replaces_buffer() {
        let exporter = Arc::new(LogExporter);
        let mut state = ExporterState::new(exporter);
        state.buffer.push_back(point("old", 1));

        let merged = vec![point("merged", 2), point("merged", 3)];
        state.push_merged_failed_batch(&merged);

        assert_eq!(state.buffer.len(), 2);
        assert_eq!(state.buffer.front().map(|item| item.timestamp), Some(2));
        assert_eq!(state.buffer.back().map(|item| item.timestamp), Some(3));
    }
}
