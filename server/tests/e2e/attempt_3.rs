use serde_json::Value;

use super::helpers::*;

#[tokio::test]
#[ignore = "requires docker + local process spawn"]
async fn attempt_3_self_update_assignment_flow() -> TestResult<()> {
    let _guard = e2e_lock().lock().await;
    with_harness(|harness| {
        Box::pin(async move {
            harness
                .put_agent_config(
                    &harness.agent_id,
                    "[agent]\nid = \"agent-e2e-1\"\nlisten_addr = \"127.0.0.1:0\"\nhmac_secret = \"unused\"\n\n[config_store]\nendpoint = \"http://localhost\"\nbucket = \"unused\"\naccess_key = \"unused\"\nsecret_key = \"unused\"\n",
                )
                .await?;

            let artifact_path = harness.temp_dir.path().join("agent-update.bin");
            std::fs::write(&artifact_path, b"#!/bin/sh\necho matrix-agent e2e\n")?;

            let digest = {
                use sha2::Digest;

                let mut hasher = sha2::Sha256::new();
                hasher.update(std::fs::read(&artifact_path)?);
                let bytes = hasher.finalize();
                bytes
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<String>()
            };

            let mut manifest = matrix_common::release::ReleaseManifest {
                version: "0.2.0".to_string(),
                arch: std::env::consts::ARCH.to_string(),
                url: format!("file://{}", artifact_path.display()),
                sha256: digest,
                signature: String::new(),
                min_agent_version: Some("0.1.0".to_string()),
            };
            manifest.signature = sign_manifest(&manifest, "update-secret")?;

            let manifest_path = harness.temp_dir.path().join("release-manifest.json");
            std::fs::write(&manifest_path, serde_json::to_string(&manifest)?)?;

            let assign_response = reqwest::Client::new()
                .post(format!(
                    "{}/api/agents/{}/self-update",
                    harness.server_base, harness.agent_id
                ))
                .json(&serde_json::json!({
                    "manifest_url": format!("file://{}", manifest_path.display()),
                    "signing_secret": "update-secret",
                    "install_dir": format!("{}/install", harness.temp_dir.path().display()),
                    "notify": true
                }))
                .send()
                .await?;
            assert!(assign_response.status().is_success());

            let pending_key = format!("agents/{}/pending.toml", harness.agent_id);
            let pending = harness
                .s3
                .get_object()
                .bucket(&harness.bucket)
                .key(&pending_key)
                .send()
                .await?;
            let pending_bytes = pending.body.collect().await?.into_bytes();
            let pending_text = String::from_utf8(pending_bytes.to_vec())?;
            let pending_queue = parse_pending_queue(&pending_text)?;
            assert_eq!(pending_queue.workflows.len(), 1);

            let workflow_key = pending_queue
                .workflows
                .first()
                .expect("pending queue should contain workflow key");
            let workflow_object = harness
                .s3
                .get_object()
                .bucket(&harness.bucket)
                .key(workflow_key)
                .send()
                .await?;
            let workflow_bytes = workflow_object.body.collect().await?.into_bytes();
            let workflow_text = String::from_utf8(workflow_bytes.to_vec())?;
            assert!(workflow_text.contains("uses = \"agent/update\""));

            wait_until(
                "attempt_3_update_success",
                std::time::Duration::from_secs(30),
                std::time::Duration::from_millis(500),
                || {
                    let client = reqwest::Client::new();
                    let url = format!(
                        "{}/api/agents/{}/status",
                        harness.server_base, harness.agent_id
                    );
                    async move {
                        let response = client.get(url).send().await.ok()?;
                        if !response.status().is_success() {
                            return None;
                        }
                        let value = response.json::<Value>().await.ok()?;
                        let last_workflow = value.get("last_workflow")?;
                        (last_workflow.get("name")?.as_str()? == "agent-self-update"
                            && last_workflow.get("success")?.as_bool() == Some(true))
                        .then_some(())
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
            let logs_body = read_logs_until(
                logs_response,
                &["\"event\":\"updated\""],
                std::time::Duration::from_secs(10),
            )
            .await?;
            assert!(logs_body.contains("\"event\":\"updated\""));

            Ok(())
        })
    })
    .await
}
