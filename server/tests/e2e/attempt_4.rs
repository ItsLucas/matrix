use serde_json::Value;

use super::helpers::*;

#[tokio::test]
#[ignore = "requires docker + local process spawn"]
async fn attempt_4_phase5_control_plane_features() -> TestResult<()> {
    let _guard = e2e_lock().lock().await;
    with_harness_config(Some("phase5-api-key"), |harness| {
        Box::pin(async move {
            let agent_id = harness.agent_id.clone();
            let client = reqwest::Client::new();

            let unauthorized = client
                .get(format!("{}/api/agents", harness.server_base))
                .send()
                .await?;
            assert_eq!(unauthorized.status(), reqwest::StatusCode::UNAUTHORIZED);

            let auth_header = harness
                .server_api_key
                .as_ref()
                .expect("api key must be configured for this test")
                .clone();

            let upload = client
                .post(format!("{}/api/workflows", harness.server_base))
                .header("x-api-key", &auth_header)
                .json(&serde_json::json!({
                    "name": "phase5-template",
                    "workflow_toml": "name = \"phase5-template\"\nversion = 1\ntimeout = 60\n\n[[steps]]\nname = \"run-check\"\nrun = \"echo phase5 ok\"\n",
                }))
                .send()
                .await?;
            assert_eq!(upload.status(), reqwest::StatusCode::CREATED);

            let list = client
                .get(format!("{}/api/workflows", harness.server_base))
                .header("x-api-key", &auth_header)
                .send()
                .await?;
            assert_eq!(list.status(), reqwest::StatusCode::OK);
            let templates = list.json::<Vec<Value>>().await?;
            assert!(templates
                .iter()
                .any(|item| item.get("name").and_then(Value::as_str) == Some("phase5-template")));

            let assign = client
                .post(format!(
                    "{}/api/agents/{}/assign",
                    harness.server_base, agent_id
                ))
                .header("x-api-key", &auth_header)
                .json(&serde_json::json!({
                    "workflow_name": "phase5-template",
                    "notify": false,
                }))
                .send()
                .await?;
            assert_eq!(assign.status(), reqwest::StatusCode::ACCEPTED);

            let batch_notify = client
                .post(format!("{}/api/agents/notify", harness.server_base))
                .header("x-api-key", &auth_header)
                .json(&serde_json::json!({ "agent_ids": [agent_id] }))
                .send()
                .await?;
            assert_eq!(batch_notify.status(), reqwest::StatusCode::OK);
            let batch_payload = batch_notify.json::<Value>().await?;
            assert_eq!(
                batch_payload.get("failed").and_then(Value::as_u64),
                Some(0)
            );

            wait_until(
                "attempt_4_status_success",
                std::time::Duration::from_secs(30),
                std::time::Duration::from_millis(500),
                || {
                    let client = reqwest::Client::new();
                    let url = format!(
                        "{}/api/agents/{}/status",
                        harness.server_base, harness.agent_id
                    );
                    let auth_header = auth_header.clone();
                    async move {
                        let response = client
                            .get(url)
                            .header("x-api-key", &auth_header)
                            .send()
                            .await
                            .ok()?;
                        if !response.status().is_success() {
                            return None;
                        }
                        let value = response.json::<Value>().await.ok()?;
                        let last = value.get("last_workflow")?;
                        (last.get("name")?.as_str()? == "phase5-template"
                            && last.get("success")?.as_bool() == Some(true))
                        .then_some(())
                    }
                },
            )
            .await?;

            let logs = client
                .get(format!(
                    "{}/api/agents/{}/logs",
                    harness.server_base, harness.agent_id
                ))
                .header("x-api-key", &auth_header)
                .send()
                .await?;
            assert_eq!(logs.status(), reqwest::StatusCode::OK);
            let logs_text =
                read_logs_until(logs, &["phase5 ok"], std::time::Duration::from_secs(10)).await?;
            assert!(logs_text.contains("phase5 ok"));

            Ok(())
        })
    })
    .await
}
