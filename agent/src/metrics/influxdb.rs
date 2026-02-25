use std::fmt::Write;

use async_trait::async_trait;

use matrix_common::error::MatrixError;
use matrix_common::metrics::{MetricPoint, MetricValue, MetricsExporter};

/// InfluxDB v2 line protocol exporter.
pub struct InfluxDbExporter {
    client: reqwest::Client,
    base_url: String,
    bucket: String,
    token: String,
    org: String,
}

impl InfluxDbExporter {
    /// Create a new InfluxDB exporter.
    pub fn new(url: String, bucket: String, token: String, org: String) -> Self {
        Self {
            client: reqwest::Client::new(),
            base_url: url,
            bucket,
            token,
            org,
        }
    }

    fn write_url(&self) -> String {
        format!(
            "{}/api/v2/write?org={}&bucket={}&precision=s",
            self.base_url.trim_end_matches('/'),
            self.org,
            self.bucket
        )
    }

    fn to_line_protocol(points: &[MetricPoint]) -> String {
        let mut output = String::new();
        for point in points {
            if point.fields.is_empty() {
                continue;
            }

            let _ = write!(output, "{}", escape_measurement(&point.measurement));

            let mut tags: Vec<(&String, &String)> = point.tags.iter().collect();
            tags.sort_by(|left, right| left.0.cmp(right.0));
            for (key, value) in tags {
                let _ = write!(output, ",{}={}", escape_tag(key), escape_tag(value));
            }

            output.push(' ');
            let mut fields: Vec<(&String, &MetricValue)> = point.fields.iter().collect();
            fields.sort_by(|left, right| left.0.cmp(right.0));
            for (index, (key, value)) in fields.into_iter().enumerate() {
                if index > 0 {
                    output.push(',');
                }
                let _ = write!(output, "{}={}", escape_field_key(key), format_field(value));
            }

            let _ = writeln!(output, " {}", point.timestamp);
        }
        output
    }
}

#[async_trait]
impl MetricsExporter for InfluxDbExporter {
    async fn export(&self, points: &[MetricPoint]) -> Result<(), MatrixError> {
        if points.is_empty() {
            return Ok(());
        }

        let payload = Self::to_line_protocol(points);
        if payload.is_empty() {
            return Ok(());
        }

        let response = self
            .client
            .post(self.write_url())
            .header(
                reqwest::header::AUTHORIZATION,
                format!("Token {}", self.token),
            )
            .header(reqwest::header::CONTENT_TYPE, "text/plain")
            .body(payload)
            .send()
            .await
            .map_err(|error| {
                MatrixError::Http(format!("influxdb export request failed: {error}"))
            })?;

        if response.status().is_success() {
            return Ok(());
        }

        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        Err(MatrixError::Http(format!(
            "influxdb export failed with status {status}: {body}"
        )))
    }

    fn name(&self) -> &'static str {
        "influxdb"
    }
}

fn escape_measurement(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace(',', "\\,")
        .replace(' ', "\\ ")
}

fn escape_tag(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace(',', "\\,")
        .replace('=', "\\=")
        .replace(' ', "\\ ")
}

fn escape_field_key(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace(',', "\\,")
        .replace('=', "\\=")
        .replace(' ', "\\ ")
}

fn format_field(value: &MetricValue) -> String {
    match value {
        MetricValue::Integer(number) => format!("{number}i"),
        MetricValue::Float(number) => format!("{number}"),
        MetricValue::Boolean(flag) => flag.to_string(),
        MetricValue::Text(text) => {
            let escaped = text.replace('\\', "\\\\").replace('"', "\\\"");
            format!("\"{escaped}\"")
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    #[test]
    fn test_write_url_trims_trailing_slash() {
        let exporter = InfluxDbExporter::new(
            "http://localhost:8086/".to_string(),
            "bucket-a".to_string(),
            "token".to_string(),
            "org-a".to_string(),
        );

        assert_eq!(
            exporter.write_url(),
            "http://localhost:8086/api/v2/write?org=org-a&bucket=bucket-a&precision=s"
        );
    }

    #[test]
    fn test_to_line_protocol_renders_sorted_tags_and_fields() {
        let mut tags = HashMap::new();
        tags.insert("z_tag".to_string(), "last".to_string());
        tags.insert("a tag".to_string(), "first=value".to_string());

        let mut fields = HashMap::new();
        fields.insert("count".to_string(), MetricValue::Integer(7));
        fields.insert(
            "message".to_string(),
            MetricValue::Text("hello\"world".to_string()),
        );
        fields.insert("ok".to_string(), MetricValue::Boolean(true));

        let points = vec![MetricPoint {
            measurement: "service metrics".to_string(),
            timestamp: 1_700_000_000,
            tags,
            fields,
        }];

        let output = InfluxDbExporter::to_line_protocol(&points);
        assert_eq!(
            output,
            "service\\ metrics,a\\ tag=first\\=value,z_tag=last count=7i,message=\"hello\\\"world\",ok=true 1700000000\n"
        );
    }

    #[test]
    fn test_to_line_protocol_skips_points_with_no_fields() {
        let points = vec![MetricPoint {
            measurement: "ignored".to_string(),
            timestamp: 1,
            tags: HashMap::new(),
            fields: HashMap::new(),
        }];

        let output = InfluxDbExporter::to_line_protocol(&points);
        assert!(output.is_empty());
    }

    #[test]
    fn test_format_field_handles_each_value_type() {
        assert_eq!(format_field(&MetricValue::Integer(10)), "10i");
        assert_eq!(format_field(&MetricValue::Float(1.5)), "1.5");
        assert_eq!(format_field(&MetricValue::Boolean(false)), "false");
        assert_eq!(
            format_field(&MetricValue::Text("a\\b\"c".to_string())),
            "\"a\\\\b\\\"c\""
        );
    }
}
