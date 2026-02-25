use serde_json::Value;

use super::helpers::*;

#[tokio::test]
#[ignore = "requires docker + local process spawn"]
async fn attempt_5_run_summary_and_log_filters() -> TestResult<()> {
    let _guard = e2e_lock().lock().await;
    with_harness_config(Some("phase5-api-key"), |harness| {
        Box::pin(async move {
            let client = reqwest::Client::new();
            let agent_id = harness.agent_id.clone();
            let auth_header = harness
                .server_api_key
                .as_ref()
                .expect("api key must be configured for this test")
                .clone();

            let assign = client
                .post(format!(
                    "{}/api/agents/{}/assign",
                    harness.server_base, agent_id
                ))
                .header("x-api-key", &auth_header)
                .json(&serde_json::json!({
                    "workflow_toml": "name = \"attempt-5-run\"\nversion = 1\ntimeout = 60\n\n[[steps]]\nname = \"echo-1\"\nrun = \"echo attempt5-alpha\"\n\n[[steps]]\nname = \"echo-2\"\nrun = \"echo attempt5-beta\"\n",
                    "notify": true,
                }))
                .send()
                .await?;
            assert_eq!(assign.status(), reqwest::StatusCode::ACCEPTED);

            wait_until(
                "attempt_5_runs_ready",
                std::time::Duration::from_secs(30),
                std::time::Duration::from_millis(500),
                || {
                    let client = reqwest::Client::new();
                    let auth_header = auth_header.clone();
                    let url = format!(
                        "{}/api/agents/{}/runs",
                        harness.server_base, harness.agent_id
                    );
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
                        let runs = value.as_array()?;
                        runs.iter()
                            .find(|item| {
                                item.get("workflow").and_then(Value::as_str)
                                    == Some("attempt-5-run")
                                    && item.get("success").and_then(Value::as_bool) == Some(true)
                            })
                            .map(|_| ())
                    }
                },
            )
            .await?;

            let runs_response = client
                .get(format!(
                    "{}/api/agents/{}/runs",
                    harness.server_base, harness.agent_id
                ))
                .header("x-api-key", &auth_header)
                .send()
                .await?;
            assert_eq!(runs_response.status(), reqwest::StatusCode::OK);
            let runs_payload = runs_response.json::<Value>().await?;
            let run_item = runs_payload
                .as_array()
                .and_then(|items| {
                    items.iter().find(|item| {
                        item.get("workflow").and_then(Value::as_str) == Some("attempt-5-run")
                            && item.get("success").and_then(Value::as_bool) == Some(true)
                    })
                })
                .cloned()
                .expect("attempt-5 run should be listed");

            let run_id = run_item
                .get("run_id")
                .and_then(Value::as_str)
                .expect("run_id should be present")
                .to_string();

            let run_detail = client
                .get(format!(
                    "{}/api/agents/{}/runs/{}",
                    harness.server_base, harness.agent_id, run_id
                ))
                .header("x-api-key", &auth_header)
                .send()
                .await?;
            assert_eq!(run_detail.status(), reqwest::StatusCode::OK);
            let run_detail_payload = run_detail.json::<Value>().await?;
            assert_eq!(
                run_detail_payload.get("workflow").and_then(Value::as_str),
                Some("attempt-5-run")
            );
            assert_eq!(
                run_detail_payload.get("success").and_then(Value::as_bool),
                Some(true)
            );
            assert_eq!(
                run_detail_payload
                    .get("steps")
                    .and_then(Value::as_array)
                    .map(|steps| steps.len()),
                Some(2)
            );

            let logs_response = client
                .get(format!(
                    "{}/api/agents/{}/logs?format=ndjson&follow=false&run_id={}",
                    harness.server_base, harness.agent_id, run_id
                ))
                .header("x-api-key", &auth_header)
                .send()
                .await?;
            assert_eq!(logs_response.status(), reqwest::StatusCode::OK);
            let logs_text = logs_response.text().await?;
            assert!(logs_text.contains("attempt5-alpha"));
            assert!(logs_text.contains("attempt5-beta"));

            let mut max_seq = 0u64;
            for line in logs_text.lines().filter(|line| !line.trim().is_empty()) {
                let event: Value = serde_json::from_str(line)?;
                assert_eq!(
                    event.get("run_id").and_then(Value::as_str),
                    Some(run_id.as_str())
                );
                let seq = event
                    .get("seq")
                    .and_then(Value::as_u64)
                    .expect("seq should exist");
                if seq > max_seq {
                    max_seq = seq;
                }
            }
            assert!(max_seq > 0);

            let empty_since_response = client
                .get(format!(
                    "{}/api/agents/{}/logs?format=ndjson&follow=false&run_id={}&since_seq={}",
                    harness.server_base, harness.agent_id, run_id, max_seq
                ))
                .header("x-api-key", &auth_header)
                .send()
                .await?;
            assert_eq!(empty_since_response.status(), reqwest::StatusCode::OK);
            let empty_since_text = empty_since_response.text().await?;
            assert!(empty_since_text.trim().is_empty());

            Ok(())
        })
    })
    .await
}
