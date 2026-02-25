use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::{Child, Command, Stdio};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use aws_config::BehaviorVersion;
use aws_config::Region;
use aws_sdk_s3::Client;
use aws_sdk_s3::config::Credentials;
use aws_sdk_s3::config::SharedCredentialsProvider;
use matrix_common::auth::{AUTHORIZATION_PREFIX, NONCE_HEADER, TIMESTAMP_HEADER, sign_request};
use matrix_common::release::ReleaseManifest;
use matrix_common::workflow::parse_pending_queue_toml;
use reqwest::StatusCode;
use tempfile::TempDir;

pub(super) type TestResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

const MINIO_USER: &str = "minioadmin";
const MINIO_PASSWORD: &str = "minioadmin";

pub(super) struct ChildGuard {
    child: Option<Child>,
}

impl ChildGuard {
    fn spawn(mut command: Command) -> TestResult<Self> {
        let child = command
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?;
        Ok(Self { child: Some(child) })
    }

    fn terminate(&mut self) {
        let Some(child) = self.child.as_mut() else {
            return;
        };

        let _ = child.kill();
        let _ = child.wait();
        self.child = None;
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        self.terminate();
    }
}

pub(super) struct DockerContainerGuard {
    name: Option<String>,
}

impl DockerContainerGuard {
    fn new(name: String) -> Self {
        Self { name: Some(name) }
    }

    fn remove(&mut self) {
        let Some(name) = self.name.take() else {
            return;
        };

        let _ = Command::new("docker")
            .arg("rm")
            .arg("-f")
            .arg(&name)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

impl Drop for DockerContainerGuard {
    fn drop(&mut self) {
        self.remove();
    }
}

pub(super) struct Harness {
    pub(super) temp_dir: TempDir,
    minio: DockerContainerGuard,
    agent: ChildGuard,
    server: ChildGuard,
    pub(super) s3: Client,
    pub(super) bucket: String,
    pub(super) agent_id: String,
    pub(super) server_base: String,
    pub(super) agent_base: String,
    pub(super) hmac_secret: String,
    pub(super) server_api_key: Option<String>,
}

impl Harness {
    async fn new_with_server_api_key(server_api_key: Option<&str>) -> TestResult<Self> {
        ensure_e2e_env()?;
        ensure_docker_available()?;
        ensure_test_binaries_built()?;

        let temp_dir = tempfile::tempdir()?;
        let bucket = "matrix-e2e".to_string();
        let agent_id = "agent-e2e-1".to_string();
        let hmac_secret = "matrix-e2e-secret".to_string();

        let minio_api_port = free_local_port()?;
        let minio_console_port = free_local_port()?;
        let agent_port = free_local_port()?;
        let server_port = free_local_port()?;

        let minio_name = format!("matrix-minio-e2e-{}", unique_suffix());
        let minio = start_minio(&minio_name, minio_api_port, minio_console_port)?;
        let endpoint = format!("http://127.0.0.1:{minio_api_port}");
        eprintln!(
            "[e2e-debug] started minio container={} endpoint={}",
            minio_name, endpoint
        );

        let s3 = build_s3_client(&endpoint).await;
        ensure_bucket_exists(&s3, &bucket).await?;

        let agent_addr = format!("127.0.0.1:{agent_port}");
        let server_addr = format!("127.0.0.1:{server_port}");

        let agent_config = temp_dir.path().join("agent.toml");
        let server_config = temp_dir.path().join("server.toml");
        std::fs::write(
            &agent_config,
            format!(
                "[agent]\nid = \"{agent_id}\"\nlisten_addr = \"{agent_addr}\"\nhmac_secret = \"{hmac_secret}\"\n\n[config_store]\nendpoint = \"{endpoint}\"\nbucket = \"{bucket}\"\naccess_key = \"{MINIO_USER}\"\nsecret_key = \"{MINIO_PASSWORD}\"\nregion = \"us-east-1\"\npoll_interval = 0\n"
            ),
        )?;

        let mut server_config_text = format!(
            "listen_addr = \"{server_addr}\"\nhmac_secret = \"{hmac_secret}\"\n\n[config_store]\nendpoint = \"{endpoint}\"\nbucket = \"{bucket}\"\naccess_key = \"{MINIO_USER}\"\nsecret_key = \"{MINIO_PASSWORD}\"\nregion = \"us-east-1\"\n\n[[agents]]\nid = \"{agent_id}\"\naddr = \"http://127.0.0.1:{agent_port}\"\n"
        );
        if let Some(api_key) = server_api_key {
            server_config_text.push_str(&format!(
                "\n[control_plane_auth]\napi_key = \"{api_key}\"\n"
            ));
        }
        std::fs::write(&server_config, server_config_text)?;

        let agent = start_binary(
            "matrix-agent",
            &[("MATRIX_AGENT_CONFIG", path_to_str(&agent_config)?)],
        )?;
        let server = start_binary(
            "matrix-server",
            &[("MATRIX_SERVER_CONFIG", path_to_str(&server_config)?)],
        )?;
        eprintln!(
            "[e2e-debug] started processes agent_addr={} server_addr={}",
            agent_addr, server_addr
        );

        wait_http_ok(
            &format!("http://127.0.0.1:{server_port}/api/health"),
            Duration::from_secs(30),
        )
        .await?;

        wait_for_ready_report(&s3, &bucket, &agent_id, Duration::from_secs(30)).await?;
        eprintln!("[e2e-debug] ready report found agent_id={}", agent_id);

        Ok(Self {
            temp_dir,
            minio,
            agent,
            server,
            s3,
            bucket,
            agent_id,
            server_base: format!("http://127.0.0.1:{server_port}"),
            agent_base: format!("http://127.0.0.1:{agent_port}"),
            hmac_secret,
            server_api_key: server_api_key.map(str::to_string),
        })
    }

    pub(super) async fn put_pending(&self, agent_id: &str, workflow: &str) -> TestResult<()> {
        let workflow_key = format!("workflows/{agent_id}/manual-e2e.toml");
        put_text(&self.s3, &self.bucket, &workflow_key, workflow).await?;
        put_text(
            &self.s3,
            &self.bucket,
            &format!("agents/{agent_id}/pending.toml"),
            &format!("workflows = [\"{workflow_key}\"]\n"),
        )
        .await
    }

    pub(super) async fn put_agent_config(&self, agent_id: &str, config: &str) -> TestResult<()> {
        put_text(
            &self.s3,
            &self.bucket,
            &format!("agents/{agent_id}/config.toml"),
            config,
        )
        .await
    }

    async fn cleanup(&mut self) {
        let agent_prefix = format!("agents/{}/", self.agent_id);
        let workflow_prefix = format!("workflows/{}/", self.agent_id);
        let deleted_agent_objects = match delete_prefix(&self.s3, &self.bucket, &agent_prefix).await
        {
            Ok(count) => count,
            Err(error) => {
                eprintln!("[e2e-cleanup] failed to delete prefix {agent_prefix}: {error}");
                0
            }
        };
        let deleted_workflow_objects =
            match delete_prefix(&self.s3, &self.bucket, &workflow_prefix).await {
                Ok(count) => count,
                Err(error) => {
                    eprintln!("[e2e-cleanup] failed to delete prefix {workflow_prefix}: {error}");
                    0
                }
            };
        self.server.terminate();
        self.agent.terminate();
        self.minio.remove();
        eprintln!(
            "[e2e-cleanup] bucket={} agent_prefix={} workflow_prefix={} deleted_agent_objects={} deleted_workflow_objects={} server_stopped=true agent_stopped=true minio_removed=true",
            self.bucket,
            agent_prefix,
            workflow_prefix,
            deleted_agent_objects,
            deleted_workflow_objects
        );
    }
}

pub(super) async fn with_harness<F>(test: F) -> TestResult<()>
where
    F: for<'a> FnOnce(
        &'a Harness,
    ) -> Pin<Box<dyn std::future::Future<Output = TestResult<()>> + 'a>>,
{
    with_harness_config(None, test).await
}

pub(super) async fn with_harness_config<F>(
    server_api_key: Option<&str>,
    test: F,
) -> TestResult<()>
where
    F: for<'a> FnOnce(
        &'a Harness,
    ) -> Pin<Box<dyn std::future::Future<Output = TestResult<()>> + 'a>>,
{
    let mut harness = Harness::new_with_server_api_key(server_api_key).await?;
    let result = test(&harness).await;
    harness.cleanup().await;
    result
}

fn ensure_e2e_env() -> TestResult<()> {
    if std::env::var("MATRIX_E2E").ok().as_deref() == Some("1") {
        return Ok(());
    }
    Err("set MATRIX_E2E=1 to run ignored E2E smoke tests".into())
}

fn ensure_docker_available() -> TestResult<()> {
    let status = Command::new("docker")
        .arg("version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()?;
    if status.success() {
        Ok(())
    } else {
        Err("docker is required for E2E smoke tests".into())
    }
}

fn free_local_port() -> TestResult<u16> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let port = listener.local_addr()?.port();
    drop(listener);
    Ok(port)
}

fn start_minio(name: &str, api_port: u16, console_port: u16) -> TestResult<DockerContainerGuard> {
    let status = Command::new("docker")
        .arg("run")
        .arg("-d")
        .arg("--rm")
        .arg("--name")
        .arg(name)
        .arg("-p")
        .arg(format!("{api_port}:9000"))
        .arg("-p")
        .arg(format!("{console_port}:9001"))
        .arg("-e")
        .arg(format!("MINIO_ROOT_USER={MINIO_USER}"))
        .arg("-e")
        .arg(format!("MINIO_ROOT_PASSWORD={MINIO_PASSWORD}"))
        .arg("minio/minio")
        .arg("server")
        .arg("/data")
        .arg("--console-address")
        .arg(":9001")
        .status()?;

    if !status.success() {
        return Err("failed to start minio container".into());
    }

    Ok(DockerContainerGuard::new(name.to_string()))
}

fn start_binary(binary: &str, envs: &[(&str, &str)]) -> TestResult<ChildGuard> {
    let workspace = workspace_root()?;
    let candidate = workspace.join("target").join("debug").join(binary);

    if candidate.exists() {
        eprintln!(
            "[e2e-debug] starting binary={} via executable path={}",
            binary,
            candidate.display()
        );
        let mut command = Command::new(candidate);
        command
            .current_dir(workspace)
            .envs(envs.iter().copied())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        return ChildGuard::spawn(command);
    }

    eprintln!("[e2e-debug] starting binary={} via cargo run", binary);
    let mut command = Command::new("cargo");
    command
        .arg("run")
        .arg("-p")
        .arg(binary)
        .current_dir(workspace)
        .envs(envs.iter().copied())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    ChildGuard::spawn(command)
}

fn workspace_root() -> TestResult<PathBuf> {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    manifest_dir
        .parent()
        .map(Path::to_path_buf)
        .ok_or_else(|| "failed to locate workspace root".into())
}

fn path_to_str(path: &Path) -> TestResult<&str> {
    path.to_str()
        .ok_or_else(|| "path contains invalid utf-8".into())
}

async fn build_s3_client(endpoint: &str) -> Client {
    let credentials = Credentials::new(MINIO_USER, MINIO_PASSWORD, None, None, "matrix-e2e-test");
    let shared_config = aws_config::defaults(BehaviorVersion::latest())
        .credentials_provider(SharedCredentialsProvider::new(credentials))
        .region(Region::new("us-east-1"))
        .endpoint_url(endpoint)
        .load()
        .await;
    let client_config = aws_sdk_s3::config::Builder::from(&shared_config)
        .force_path_style(true)
        .build();
    Client::from_conf(client_config)
}

async fn ensure_bucket_exists(s3: &Client, bucket: &str) -> TestResult<()> {
    wait_until(
        "ensure_bucket_exists",
        Duration::from_secs(30),
        Duration::from_millis(500),
        || async {
            let result = s3.create_bucket().bucket(bucket).send().await;
            match result {
                Ok(_) => Some(()),
                Err(error) => {
                    let message = error.to_string();
                    if message.contains("BucketAlreadyOwnedByYou")
                        || message.contains("BucketAlreadyExists")
                    {
                        Some(())
                    } else {
                        None
                    }
                }
            }
        },
    )
    .await
}

async fn put_text(s3: &Client, bucket: &str, key: &str, value: &str) -> TestResult<()> {
    s3.put_object()
        .bucket(bucket)
        .key(key)
        .body(aws_sdk_s3::primitives::ByteStream::from(
            value.as_bytes().to_vec(),
        ))
        .send()
        .await?;
    Ok(())
}

async fn delete_prefix(s3: &Client, bucket: &str, prefix: &str) -> TestResult<usize> {
    let mut continuation_token: Option<String> = None;
    let mut deleted_count = 0usize;

    loop {
        let mut request = s3.list_objects_v2().bucket(bucket).prefix(prefix);
        if let Some(token) = continuation_token.as_ref() {
            request = request.continuation_token(token);
        }

        let response = request.send().await?;
        for object in response.contents() {
            let Some(key) = object.key() else {
                continue;
            };

            if s3
                .delete_object()
                .bucket(bucket)
                .key(key)
                .send()
                .await
                .is_ok()
            {
                deleted_count = deleted_count.saturating_add(1);
            }
        }

        continuation_token = response
            .next_continuation_token()
            .map(|token| token.to_string());
        if continuation_token.is_none() {
            break;
        }
    }

    Ok(deleted_count)
}

async fn wait_for_ready_report(
    s3: &Client,
    bucket: &str,
    agent_id: &str,
    timeout: Duration,
) -> TestResult<()> {
    let key = format!("agents/{agent_id}/ready.json");
    wait_until(
        "wait_for_ready_report",
        timeout,
        Duration::from_millis(500),
        || async {
            let result = s3.get_object().bucket(bucket).key(&key).send().await;
            result.ok().map(|_| ())
        },
    )
    .await
}

async fn wait_http_ok(url: &str, timeout: Duration) -> TestResult<()> {
    wait_until("wait_http_ok", timeout, Duration::from_millis(300), || {
        let client = reqwest::Client::new();
        let url = url.to_string();
        async move {
            let result = client.get(&url).send().await.ok()?;
            (result.status() == StatusCode::OK).then_some(())
        }
    })
    .await
}

pub(super) async fn wait_until<F, Fut>(
    label: &str,
    timeout: Duration,
    interval: Duration,
    mut check: F,
) -> TestResult<()>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Option<()>>,
{
    let deadline = Instant::now() + timeout;
    let mut attempts = 0u64;
    loop {
        attempts = attempts.saturating_add(1);
        if attempts.is_multiple_of(10) {
            eprintln!(
                "[e2e-debug] wait_until pending label={} attempts={}",
                label, attempts
            );
        }
        if check().await.is_some() {
            eprintln!("[e2e-debug] wait_until label={} attempts={}", label, attempts);
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(
                format!("timed out waiting for condition label={} attempts={}", label, attempts)
                    .into(),
            );
        }
        tokio::time::sleep(interval).await;
    }
}

pub(super) async fn read_logs_until(
    mut response: reqwest::Response,
    required_substrings: &[&str],
    timeout: Duration,
) -> TestResult<String> {
    let deadline = Instant::now() + timeout;
    let mut combined = String::new();

    loop {
        if required_substrings
            .iter()
            .all(|snippet| combined.contains(snippet))
        {
            eprintln!(
                "[e2e-debug] log check satisfied required={:?}",
                required_substrings
            );
            return Ok(combined);
        }

        if Instant::now() >= deadline {
            return Err(format!(
                "timed out reading logs before seeing required substrings {:?}",
                required_substrings
            )
            .into());
        }

        let remaining = deadline.saturating_duration_since(Instant::now());
        let chunk = tokio::time::timeout(remaining, response.chunk()).await;
        match chunk {
            Ok(Ok(Some(bytes))) => {
                combined.push_str(&String::from_utf8_lossy(&bytes));
            }
            Ok(Ok(None)) => {
                return Err("logs stream ended before required substrings appeared".into());
            }
            Ok(Err(error)) => {
                return Err(format!("failed to read logs chunk: {error}").into());
            }
            Err(_) => {
                return Err("timed out waiting for logs chunk".into());
            }
        }
    }
}

#[derive(Clone)]
pub(super) struct SignedRequest {
    method: String,
    body: Vec<u8>,
    timestamp: i64,
    nonce: String,
    signature: String,
}

impl SignedRequest {
    pub(super) async fn send(self, client: reqwest::Client, url: &str) -> TestResult<reqwest::Response> {
        let method = reqwest::Method::from_bytes(self.method.as_bytes())?;
        let response = client
            .request(method, url)
            .header(TIMESTAMP_HEADER, self.timestamp.to_string())
            .header(NONCE_HEADER, self.nonce)
            .header(
                reqwest::header::AUTHORIZATION,
                format!("{AUTHORIZATION_PREFIX}{}", self.signature),
            )
            .body(self.body)
            .send()
            .await?;
        Ok(response)
    }
}

pub(super) fn signed_request(
    secret: &str,
    method: &str,
    path: &str,
    body: &[u8],
    fixed: Option<(i64, String)>,
) -> SignedRequest {
    let (timestamp, nonce) = fixed.unwrap_or_else(|| {
        let timestamp = chrono_like_now();
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let nonce = format!("{timestamp}-{nanos}");
        (timestamp, nonce)
    });
    let signature =
        sign_request(secret, method, path, timestamp, &nonce, body).expect("sign request");
    SignedRequest {
        method: method.to_string(),
        body: body.to_vec(),
        timestamp,
        nonce,
        signature,
    }
}

pub(super) fn chrono_like_now() -> i64 {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    now.as_secs() as i64
}

fn unique_suffix() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("{}-{nanos}", std::process::id())
}

pub(super) fn e2e_lock() -> &'static tokio::sync::Mutex<()> {
    static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}

fn ensure_test_binaries_built() -> TestResult<()> {
    static BUILT: OnceLock<()> = OnceLock::new();
    if BUILT.get().is_some() {
        return Ok(());
    }

    let workspace = workspace_root()?;
    let status = Command::new("cargo")
        .arg("build")
        .arg("-p")
        .arg("matrix-agent")
        .arg("-p")
        .arg("matrix-server")
        .current_dir(workspace)
        .status()?;
    if !status.success() {
        return Err("failed to build test binaries".into());
    }

    let _ = BUILT.set(());
    Ok(())
}

pub(super) fn sign_manifest(manifest: &ReleaseManifest, secret: &str) -> TestResult<String> {
    Ok(matrix_common::release::sign_release_manifest(manifest, secret)?)
}

pub(super) fn parse_pending_queue(input: &str) -> TestResult<matrix_common::workflow::PendingWorkflowQueue> {
    Ok(parse_pending_queue_toml(input)?)
}
