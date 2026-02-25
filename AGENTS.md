# AGENTS.md

Instructions for AI coding agents operating in this repository.

## Build Commands

```bash
cargo build                          # Build entire workspace
cargo build -p matrix-common         # Build single crate
cargo build -p matrix-server         # Build server only
cargo build -p matrix-agent          # Build agent only
cargo check --workspace              # Type-check all crates (fast)
cargo clippy --workspace             # Lint all crates
cargo test --workspace               # Run all tests
cargo test -p matrix-common          # Tests in one crate
cargo test -p matrix-common -- test_name  # Run single test by name
cargo run -p matrix-server           # Run the server
cargo run -p matrix-agent            # Run the agent
```

No CI/CD, Makefile, or test harness exists yet. No formatting/lint config files -- use default `rustfmt` and `clippy`.

## Project Structure

Cargo workspace with 3 members. All dependencies centralized in root `[workspace.dependencies]`.

| Crate | Type | Package Name | Purpose |
|-------|------|-------------|---------|
| `common/` | lib | `matrix-common` | Shared types: workflow definitions, config structs, error types, auth helpers, metrics trait |
| `server/` | bin | `matrix-server` | Lightweight HTTP management panel (Axum) -- batch notify, workflow management, status aggregation |
| `agent/` | bin | `matrix-agent` | Node-side agent: HTTP API, workflow engine, S3/R2 config puller, optional metrics |

No protobuf. No gRPC. All communication is plain HTTP + JSON. Workflow definitions are YAML files stored in S3/R2.

## Code Style

### Imports

Order: third-party, blank line, workspace crates, blank line, local `mod` declarations.

```rust
use axum::{Router, routing::post};
use tokio::sync::mpsc;
use tracing::info;

use matrix_common::config::AgentConfig;

mod api;
mod engine;
```

### Error Handling

Two-tier strategy:
- **Library crate (`common`)**: `thiserror` enum (`MatrixError`) with `#[from]` conversions. No `anyhow`.
- **Binary crates (`server`, `agent`)**: `anyhow::Result<()>` from `main()`, propagate with `?`.

```rust
// In common/src/error.rs -- typed errors
#[derive(Debug, Error)]
pub enum MatrixError {
    #[error("config error: {0}")]
    Config(String),
}

// In binary main.rs -- anyhow
#[tokio::main]
async fn main() -> anyhow::Result<()> { ... }
```

### Naming

- Crate names: `matrix-` prefix, kebab-case (`matrix-common`)
- Structs/Enums: `PascalCase` (`WorkflowEngine`, `MatrixError`)
- Functions/variables: `snake_case` (`execute_step`, `agent_id`)
- Constants: `SCREAMING_SNAKE_CASE`
- Modules: `snake_case`, use `filename.rs` style (not `mod.rs`), except `mod.rs` for directories with submodules (e.g. `metrics/mod.rs`)

### Derives

- Config structs: `#[derive(Debug, Deserialize, Clone)]`
- API response structs: `#[derive(Debug, Serialize)]`
- Workflow types: `#[derive(Debug, Deserialize, Clone)]` (YAML input)
- Error enums: `#[derive(Debug, Error)]`
- Always include `Debug`.

### Logging

Use `tracing` with structured fields and `%` display formatting. Messages are lowercase present tense.

```rust
info!(%addr, "agent http server starting");
info!(workflow = %name, step = %step.name, "executing step");
warn!("received notify but no pending workflow found");
```

Both binaries initialize with JSON output and env filter:
```rust
tracing_subscriber::fmt()
    .with_env_filter(EnvFilter::from_default_env().add_directive("matrix_agent=info".parse()?))
    .json()
    .init();
```

### Async Patterns

- Runtime: `#[tokio::main]` with `tokio = { features = ["full"] }`
- Background work: `tokio::spawn(async move { ... })`
- Channels: `tokio::sync::mpsc` for inter-task communication
- Shared state: `Arc<RwLock<T>>` or `Arc<Mutex<T>>` for agent state

### Comments

- `///` doc comments on all public items. Full sentences, capitalized, with period.
- `//` inline comments for implementation context and TODOs.
- TODO format: `// TODO (Phase N): description`
- No block comments (`/* */`).

### Types

- Struct fields use owned `String`, not `&str`.
- Optional config sections: `Option<T>`.
- Std lib types used fully qualified or imported inside function body when used once.

## Architecture (Stateless + Agent-Autonomous)

No long-lived connections. Agents are fully self-sufficient. All command dispatch happens via HTTP notify -> S3/R2 pull -> workflow execution.

- **Instruction flow**: External caller -> `POST /notify/pull-config` on Agent -> Agent pulls workflow YAML from S3/R2 -> Agent executes steps.
- **Workflow format**: YAML, similar to GitHub Actions. Step-based, extensible via step types (`run`, `docker/*`, `download`, etc.).
- **Agent HTTP API**: `POST /notify/pull-config` (trigger), `GET /logs` (stream task logs), `GET /status` (agent state). All endpoints use HMAC-SHA256 auth.
- **Metrics**: Pluggable exporter system. Agent can run with zero, one, or multiple exporters (InfluxDB, log).
- **Server**: Lightweight HTTP panel. Proxies calls to Agent APIs, manages workflows in S3/R2. Stateless.
- **Security**: HMAC-SHA256 for Agent API auth. AWS SigV4 for S3/R2 access.

## Development Roadmap

### Phase 1: Workspace + Shared Types -- DONE
Workspace structure, shared types (config, error), skeleton crates. `cargo build` passes.

### Phase 2: Workflow Engine + Agent HTTP API
- `common/workflow.rs`: Workflow/Step types, YAML deserialization
- `common/auth.rs`: HMAC-SHA256 signing/verification
- `agent/api.rs`: HTTP endpoints (`/notify/pull-config`, `/logs`, `/status`)
- `agent/engine.rs`: Workflow execution engine (shell steps, env substitution, timeout, continue_on_error, log capture)
- `agent/config_puller.rs`: S3/R2 client for pulling workflows and config

### Phase 3: Docker Step Support
Docker step handlers via `bollard`: `docker/pull`, `docker/run`, `docker/stop`, `docker/remove`, `docker/restart`, `docker/exec`.

### Phase 4: Metrics Framework
Pluggable metrics: `MetricsExporter` trait, system metrics collection (sysinfo), InfluxDB and log exporters.

### Phase 5: Server Management Panel
REST API (Axum): batch notify, workflow upload to S3/R2, proxy agent status/logs, API auth.

### Phase 6: Advanced Features
Agent self-update, conditional steps (`if`), parallel steps, config hot-reload, WebUI.

See `plan.md` for full roadmap details, workflow format spec, and API definitions.

## Key Dependencies

| Purpose | Crate |
|---------|-------|
| Async runtime | tokio 1 (full) |
| HTTP server/client | axum, reqwest |
| Object storage | aws-sdk-s3 |
| Workflow parsing | serde_yaml |
| System info | sysinfo |
| Docker | bollard |
| Logging | tracing + tracing-subscriber (json, env-filter) |
| Serialization | serde, serde_json, toml |
| Auth | hmac, sha2 |
| Errors (lib) | thiserror 2 |
| Errors (bin) | anyhow 1 |
