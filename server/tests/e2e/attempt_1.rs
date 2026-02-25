use serde_json::Value;

use super::helpers::*;

#[tokio::test]
#[ignore = "requires docker + local process spawn"]
async fn attempt_1_smoke_deploy_flow() -> TestResult<()> {
    let _guard = e2e_lock().lock().await;
    with_harness(|harness| {
        Box::pin(async move {
            let agent_id = "agent-e2e-1";

            harness
                .put_pending(
                    agent_id,
                    r#"
name = "smoke-run"
timeout = 30

[env]
TARGET = "matrix"

[[steps]]
name = "run-shell"
run = "echo hello ${TARGET}"

[[steps]]
name = "mock-uses"
uses = "mock/echo"

[steps.with]
message = "mock says hi to ${TARGET}"
"#,
                )
                .await?;

            harness
                .put_agent_config(
                    agent_id,
                    "[agent]\nid = \"agent-e2e-1\"\nlisten_addr = \"127.0.0.1:0\"\nhmac_secret = \"unused\"\n\n[config_store]\nendpoint = \"http://localhost\"\nbucket = \"unused\"\naccess_key = \"unused\"\nsecret_key = \"unused\"\n",
                )
                .await?;

            let client = reqwest::Client::new();
            let notify_response = client
                .post(format!("{}/api/agents/{agent_id}/notify", harness.server_base))
                .send()
                .await?;
            let notify_status = notify_response.status();
            let notify_body = notify_response.text().await.unwrap_or_default();
            eprintln!(
                "[e2e-debug] notify response status={} body={}",
                notify_status, notify_body
            );
            assert!(notify_status.is_success(), "notify failed with {notify_status}");

            wait_until(
                "attempt_1_status_success",
                std::time::Duration::from_secs(30),
                std::time::Duration::from_millis(500),
                || {
                    let client = reqwest::Client::new();
                    let url = format!("{}/api/agents/{agent_id}/status", harness.server_base);
                    async move {
                        let response = client.get(url).send().await.ok()?;
                        if !response.status().is_success() {
                            eprintln!("[e2e-debug] status poll non-success={}", response.status());
                            return None;
                        }
                        let value = response.json::<Value>().await.ok()?;
                        eprintln!("[e2e-debug] status poll payload={value}");
                        value
                            .get("last_workflow")?
                            .get("success")?
                            .as_bool()
                            .filter(|success| *success)
                            .map(|_| ())
                    }
                },
            )
            .await?;

            let logs_response = signed_request(&harness.hmac_secret, "GET", "/logs", &[], None)
                .send(
                    reqwest::Client::new(),
                    &format!("{}/logs", harness.agent_base),
                )
                .await?;
            assert_eq!(logs_response.status(), reqwest::StatusCode::OK);
            let logs_body = read_logs_until(
                logs_response,
                &["hello matrix", "mock says hi to matrix"],
                std::time::Duration::from_secs(10),
            )
            .await?;
            assert!(logs_body.contains("hello matrix"));
            assert!(logs_body.contains("mock says hi to matrix"));

            Ok(())
        })
    })
    .await
}
