# Deploy and E2E Attempt Guide (Current State)

This document lists **what is realistically testable now**, how to run those attempts, and what still blocks a true production-style E2E.

## What You Can Deploy/Test Today

- Agent runtime starts, authenticates requests with HMAC, pulls `pending.toml` + `config.toml` from S3-compatible storage, and executes workflows.
- Workflow engine supports:
  - `run` shell steps
  - `uses = "mock/echo"` (test handler)
  - step timeout, env substitution, `continue_on_error`
- Agent APIs are available and auth-protected:
  - `POST /notify/pull-config`
  - `GET /logs` (NDJSON stream)
  - `GET /status`
- Server control-plane minimum loop works:
  - `GET /api/agents` (reads `ready.json` from object storage; includes discovery `source`)
  - `POST /api/agents/{id}/notify` (signed forward to agent)
  - `GET /api/agents/{id}/status` (signed forward to agent)
  - `POST /api/agents/{id}/assign` (validate + write `pending.toml`, optional notify)
  - `POST /api/agents/{id}/self-update` (render `agent/update` workflow, optional notify)
- Metrics service can run with `log` and `influxdb` exporters.

## Suggested Attempt 1: Local Smoke Deploy (Fast)

Goal: prove one agent can execute a simple workflow from object storage after notify.

### Prerequisites

- Local S3-compatible service (MinIO recommended).
- One bucket created (example: `matrix-config`).
- `agent.toml` configured to point to the bucket.
- `server.toml` configured with same object store and matching `hmac_secret`.
- Static `[[agents]]` entries are optional; server can discover agents from `ready.json`.

### Steps

1. Start object storage (MinIO) and create bucket.
2. Start agent:
   - `cargo run -p matrix-agent`
3. Confirm agent wrote `agents/{agent_id}/ready.json` in bucket.
4. Start server:
   - `cargo run -p matrix-server`
5. Initialize storage through server:
   - `POST /api/storage/init`
6. Assign workflow through server (server writes `pending.toml`):
   - `POST /api/agents/{id}/assign` with `workflow_toml` and `notify=true`
7. Verify status through server:
   - `GET /api/agents/{id}/status`
8. Verify logs by calling agent directly (`GET /logs`) with valid HMAC headers.

### Recommended Minimal `pending.toml`

```toml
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
```

Expected result:

- `status.last_workflow.success == true`
- `/logs` contains messages from both steps and workflow completion event.

## Suggested Attempt 2: Negative-Path E2E (Validation/Security)

Goal: verify rejection behavior and operational safety.

- Invalid workflow syntax in `pending.toml`:
  - Expected: pull cycle fails; no successful workflow result.
- Duplicate step names or invalid `uses/run` combination:
  - Expected: semantic validation error before execution.
- Replay request to agent with same nonce:
  - Expected: HTTP 401 from agent.
- Expired timestamp in signed request:
  - Expected: HTTP 401 from agent.
- Queue overflow (`POST /notify/pull-config` bursts):
  - Expected: HTTP 429 when queue is full.

## Suggested Attempt 3: Self-Update E2E (No Docker)

Goal: verify update workflow path via server assignment API.

1. Build a test artifact binary file.
2. Generate signed `release-manifest.json`.
3. Call `POST /api/agents/{id}/self-update` with:
   - `manifest_url`
   - `signing_secret`
   - `install_dir`
   - `notify = true`
4. Poll `GET /api/agents/{id}/status` until:
   - `last_workflow.name == "agent-self-update"`
   - `last_workflow.success == true`
5. Check agent logs contain update event:
   - `"event":"updated"`

Expected result:

- workflow succeeds end-to-end without Docker support.
- staged binary exists under install directory version path.

## Suggested Attempt 4: Metrics E2E (Optional)

Goal: verify metrics exporter lifecycle without affecting workflow execution.

- Configure `metrics` with `type = "log"` first.
- Confirm metrics logs appear periodically.
- Point `influxdb` exporter to test endpoint and verify writes.

## What Is Still Missing for "Full" E2E

These are the current gaps between implemented behavior and the plan-level production flow.

### 1) No real Docker `uses` handlers yet

- Planned `docker/pull`, `docker/run`, `docker/stop`, etc. are not implemented.
- Current deployment lane supports `mock/echo` and `agent/update`.
- `docker/*` steps are intentionally fail-fast unsupported.
- Impact: real container deployment E2E is not possible yet.

### 2) Pending workflow lifecycle is incomplete

- After execution, `pending.toml` is not renamed/archived/deleted.
- Impact: repeated notify can re-run same workflow unless external process updates object.

### 3) Control plane is still minimal

- Missing APIs for workflow template library and batch notify.
- Missing server-side log proxy endpoint.
- Impact: some advanced E2E paths still need scripts, but normal workflow dispatch should go through server APIs (not manual object writes).

### 4) Workflow conditional execution (`if`) is defined but not enforced

- `Step.condition` exists in schema but is not evaluated in engine.
- Impact: condition-based workflows cannot be validated end-to-end.

### 5) Pulled `config.toml` is not applied at runtime

- Agent currently logs that config is pulled but does not hot-apply changes.
- Impact: config distribution path is only partially implemented.

## Minimum Work Needed Before "Production-Meaningful" E2E

1. Implement at least `docker/pull` + `docker/run` + `docker/stop` handlers.
2. Add post-execution pending file state transition (archive or delete).
3. Add server endpoints for workflow assign + batch notify.
4. Implement `if` condition evaluation in workflow engine.
5. Define and implement config reload semantics for pulled `config.toml`.

## Practical Recommendation

- Run Attempt 1 + Attempt 2 now as release-gating smoke tests.
- Treat Attempt 3 as observability validation.
- Defer "real deploy" E2E (container lifecycle) until Docker handlers and pending lifecycle are in place.
