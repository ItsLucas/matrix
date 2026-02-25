# Matrix Deployment Guide (Minimal Agent + Server)

This guide documents the minimal production path that is deployable today:

- native binaries (`matrix-agent`, `matrix-server`)
- object storage as the control plane (S3/R2)
- signed self-update via `agent/update` step
- no Docker dependency on the deployment-critical path

Control-plane policy in this guide: Server owns object-storage mutations for workflow dispatch. Operators should use Server APIs instead of manually editing `pending.toml` in S3/R2.

For provider-specific setup (AWS S3 / Cloudflare R2 / MinIO), see `STORAGE_SETUP.md`.

## 1) Prerequisites

- Linux host(s), systemd recommended
- Object storage bucket (AWS S3 or Cloudflare R2)
- Shared HMAC secret for Server -> Agent API auth
- Rust build toolchain for compiling binaries (or prebuilt binaries)

## 2) Build Binaries

```bash
cargo build -p matrix-agent
cargo build -p matrix-server
```

Artifacts:

- `target/debug/matrix-agent`
- `target/debug/matrix-server`

For release builds, replace with `cargo build --release -p ...`.

## 3) Setup Object Storage (Serverless Control Plane)

Create a bucket, then use this key layout:

```text
agents/<agent_id>/ready.json
agents/<agent_id>/config.toml
agents/<agent_id>/pending.toml
workflows/<agent_id>/<timestamp>-<seq>.toml
```

`ready.json` is written by agent bootstrap; `pending.toml` is written by Server assignment APIs as a queue index.

`pending.toml` format:

```toml
workflows = [
  "workflows/agent-001/1771461784-1.toml",
  "workflows/agent-001/1771461786-2.toml"
]
```

Recommended access split:

- Agent: read `agents/<id>/pending.toml` + write `agents/<id>/ready.json`
- Server: read/write `agents/*/pending.toml` and related control-plane keys
- Human operators: avoid direct object writes during normal operations

## 4) Bootstrap an Agent

Create `agent.toml`:

```toml
[agent]
id = "agent-001"
listen_addr = "0.0.0.0:8080"
hmac_secret = "replace-with-strong-secret"

[config_store]
endpoint = "https://<s3-or-r2-endpoint>"
bucket = "matrix-config"
access_key = "<access-key>"
secret_key = "<secret-key>"
region = "us-east-1"
poll_interval = 300
```

Run:

```bash
MATRIX_AGENT_CONFIG=/path/to/agent.toml ./target/debug/matrix-agent
```

Expected result:

- agent HTTP comes up on `listen_addr`
- `agents/agent-001/ready.json` appears in object storage

`poll_interval` behavior:

- omitted => defaults to `300` seconds
- `0` => disable periodic pull (notify-only)

Optional restart strategy in pulled config:

```toml
[agent]
restart_policy = "hot"     # default behavior
# restart_policy = "restart" # request process restart after applying config
```

## 5) Setup a Minimal Server

Create `server.toml`:

```toml
listen_addr = "0.0.0.0:9000"
hmac_secret = "replace-with-strong-secret"

[config_store]
endpoint = "https://<s3-or-r2-endpoint>"
bucket = "matrix-config"
access_key = "<access-key>"
secret_key = "<secret-key>"
region = "us-east-1"
```

`[[agents]]` is optional. In dynamic mode, Server discovers agents from `agents/<id>/ready.json` in storage.

Optional static fallback example:

```toml
[[agents]]
id = "agent-001"
addr = "http://127.0.0.1:8080"
```

Run:

```bash
MATRIX_SERVER_CONFIG=/path/to/server.toml ./target/debug/matrix-server
```

Health check:

```bash
curl -fsS http://127.0.0.1:9000/api/health
```

Initialize storage through server (recommended before first dispatch):

```bash
curl -fsS -X POST "http://127.0.0.1:9000/api/storage/init" \
  -H 'content-type: application/json' \
  -d '{"create_placeholders":true,"write_bootstrap_marker":true}'
```

This API creates the bucket if needed, writes placeholder keys, and writes `bootstrap/initialized.json`.

## 6) Minimal Smoke Flow (Assign + Notify)

Assign workflow to an agent and notify immediately:

```bash
curl -fsS -X POST "http://127.0.0.1:9000/api/agents/agent-001/assign" \
  -H 'content-type: application/json' \
  -d @- <<'JSON'
{
  "notify": true,
  "workflow_toml": "name = \"smoke\"\nversion = 1\ntimeout = 30\n\n[[steps]]\nname = \"run\"\nrun = \"echo hello matrix\"\n"
}
JSON
```

Then inspect status:

```bash
curl -fsS http://127.0.0.1:9000/api/agents/agent-001/status
```

Optional: verify assignment object written by server:

```text
agents/agent-001/pending.toml
```

## 7) Make Agent Self-Updateable

### 7.1 Create signed release manifest

Use helper script:

```bash
python create_release_manifest.py \
  --version 0.2.0 \
  --arch x86_64 \
  --url https://github.com/<org>/<repo>/releases/download/v0.2.0/matrix-agent-linux-x86_64 \
  --artifact /path/to/matrix-agent-linux-x86_64 \
  --secret "update-signing-secret" \
  --output release-manifest.json
```

Upload `release-manifest.json` to a reachable URL (S3 object URL, GitHub release asset, or HTTPS static host).

### 7.2 Assign self-update workflow through server

```bash
curl -fsS -X POST "http://127.0.0.1:9000/api/agents/agent-001/self-update" \
  -H 'content-type: application/json' \
  -d @- <<'JSON'
{
  "manifest_url": "https://example.com/release-manifest.json",
  "signing_secret": "update-signing-secret",
  "install_dir": "/opt/matrix-agent",
  "notify": true
}
JSON
```

The server writes `agents/agent-001/pending.toml` with an `agent/update` step and optionally notifies agent immediately.

Update behavior notes:

- updater writes staged binary to `versions/<target>/matrix-agent.new`, verifies checksum/signature, then renames to `matrix-agent`
- current version switch uses atomic symlink swap (`current`)
- post-switch health check runs `<new-binary> --version`
- failed health check auto-rolls back `current` to previous target and records `rolled_back`

### 7.3 Verify update result

Check status endpoint via server:

```bash
curl -fsS http://127.0.0.1:9000/api/agents/agent-001/status
```

Success criteria:

- `last_workflow.name == "agent-self-update"`
- `last_workflow.success == true`
- agent logs contain event `"updated"`

On failure paths (download/checksum/signature), update step emits failure and rollback event `"rolled_back"`.

## 8) New Minimal Control Plane Endpoints

- `POST /api/storage/init`
  - body: `{ "create_placeholders": true|false, "write_bootstrap_marker": true|false }`
  - creates bucket if missing and initializes control-plane keys
- `POST /api/agents/{id}/assign`
  - body: `{ "workflow_toml": "...", "notify": true|false }`
  - validates workflow TOML, writes workflow object under `workflows/<id>/...`, appends key into `agents/<id>/pending.toml`
- `POST /api/agents/{id}/self-update`
  - body: `{ "manifest_url", "signing_secret", "install_dir"?, "notify" }`
  - renders and assigns a safe `agent/update` workflow
- `GET /api/agents`
  - each agent now includes `source`:
    - `dynamic_ready_report`
    - `static_config_fallback`

## 9) Notes

- Current update step supports `file://` and `http(s)://` artifact/manifest sources.
- Keep update signing secret independent from API HMAC secret in production.
- Docker `docker/*` steps are intentionally fail-fast unsupported in this deployment lane.

### Workflow condition and parallel syntax

Supported step conditions (`if`):

- `true`, `false`, `always()`, `success()`, `failure()`
- `env.KEY == "value"`
- `env.KEY != "value"`

Parallel step groups use `parallel_group`. Consecutive steps sharing the same group run concurrently.

Example:

```toml
name = "deploy"
timeout = 120

[env]
TARGET = "prod"

[[steps]]
name = "lint"
run = "./scripts/lint.sh"
parallel_group = "precheck"

[[steps]]
name = "unit-test"
run = "./scripts/test.sh"
parallel_group = "precheck"

[[steps]]
name = "deploy-prod"
if = "env.TARGET == \"prod\""
run = "./scripts/deploy.sh"
```

## 10) Operator Runbook (Server-Driven)

1. Initialize bucket and control-plane keys:

```bash
curl -fsS -X POST "http://127.0.0.1:9000/api/storage/init" \
  -H 'content-type: application/json' \
  -d '{"create_placeholders":true,"write_bootstrap_marker":true}'
```

2. Assign and run a normal deploy workflow:

```bash
curl -fsS -X POST "http://127.0.0.1:9000/api/agents/agent-001/assign" \
  -H 'content-type: application/json' \
  -d @- <<'JSON'
{
  "notify": true,
  "workflow_toml": "name = \"deploy\"\nversion = 1\ntimeout = 120\n\n[[steps]]\nname = \"deploy-step\"\nrun = \"echo deploy\"\n"
}
JSON
```

3. Assign and run self-update:

```bash
curl -fsS -X POST "http://127.0.0.1:9000/api/agents/agent-001/self-update" \
  -H 'content-type: application/json' \
  -d @- <<'JSON'
{
  "manifest_url": "https://example.com/release-manifest.json",
  "signing_secret": "update-signing-secret",
  "install_dir": "/opt/matrix-agent",
  "notify": true
}
JSON
```

4. Assign a rollback workflow (switch back to previous version path):

```bash
curl -fsS -X POST "http://127.0.0.1:9000/api/agents/agent-001/assign" \
  -H 'content-type: application/json' \
  -d @- <<'JSON'
{
  "notify": true,
  "workflow_toml": "name = \"rollback\"\nversion = 1\ntimeout = 120\n\n[[steps]]\nname = \"rollback-step\"\nrun = \"ln -sfn /opt/matrix-agent/versions/<old-version>/matrix-agent /opt/matrix-agent/current\"\n"
}
JSON
```

5. Verify execution state:

```bash
curl -fsS http://127.0.0.1:9000/api/agents/agent-001/status
```
