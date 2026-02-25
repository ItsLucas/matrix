use super::helpers::*;

#[tokio::test]
#[ignore = "requires docker + local process spawn"]
async fn attempt_2_negative_auth_paths() -> TestResult<()> {
    let _guard = e2e_lock().lock().await;
    with_harness(|harness| {
        Box::pin(async move {
            let client = reqwest::Client::new();

            let replay_request = signed_request(
                &harness.hmac_secret,
                "POST",
                "/notify/pull-config",
                &[],
                Some((chrono_like_now(), "fixed-nonce-1".to_string())),
            );

            let first = replay_request
                .clone()
                .send(
                    client.clone(),
                    &format!("{}/notify/pull-config", harness.agent_base),
                )
                .await?;
            assert_eq!(first.status(), reqwest::StatusCode::ACCEPTED);

            let second = replay_request
                .send(
                    client.clone(),
                    &format!("{}/notify/pull-config", harness.agent_base),
                )
                .await?;
            assert_eq!(second.status(), reqwest::StatusCode::UNAUTHORIZED);

            let expired = signed_request(
                &harness.hmac_secret,
                "GET",
                "/status",
                &[],
                Some((1_700_000_000 - 10_000, "old-nonce".to_string())),
            )
            .send(client, &format!("{}/status", harness.agent_base))
            .await?;
            assert_eq!(expired.status(), reqwest::StatusCode::UNAUTHORIZED);

            Ok(())
        })
    })
    .await
}
