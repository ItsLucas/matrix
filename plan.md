# Matrix - 分布式节点管理系统开发计划

## 架构概览

**核心理念：Agent 自治 + 无状态指令 + 通用 Workflow**

Agent 是系统的唯一运行时核心。无长连接，无状态依赖。指令通过 HTTP 通知触发 Agent 从 S3/R2 拉取 workflow 定义并执行。Agent 暴露轻量 HTTP API 用于接收通知和查询日志。

```text
                  +-----------------+
                  |   S3/R2 配置    |  <-- 存放 workflow 定义 + 全局配置
                  |  /workflows/    |
                  |  /agents/       |
                  |  /global.toml   |
                  +-----------------+
                         |
    +--------------------+--------------------+
    |                    |                    |
+--------+          +--------+          +--------+
| Agent1 |          | Agent2 |          | Agent3 |
|--------|          |--------|          |--------|
| HTTP:  |          | HTTP:  |          | HTTP:  |
|  POST  |          |  POST  |          |  POST  |
| /notify|          | /notify|          | /notify|
| /pull- |          | /pull- |          | /pull- |
| config |          | config |          | config |
|  GET   |          |  GET   |          |  GET   |
| /logs  |          | /logs  |          | /logs  |
| /status|          | /status|          | /status|
+--------+          +--------+          +--------+
    ^                    ^                    ^
    |                    |                    |
    +-------- Server / Serverless 触发 -------+
              POST /notify/pull-config
```

---

## 核心概念

### 1. 无状态指令下发

- **没有长连接**。Agent 不主动连接任何 Server。
- 所有指令的触发方式统一为：外部调用 Agent 的 `POST /notify/pull-config`。
- Agent 收到通知后，从 S3/R2 拉取属于自己的 workflow 文件并执行。
- 触发方可以是：Server 管理面板、Serverless Function、CI/CD pipeline、手动 curl、任意 HTTP 客户端。

### 1.1 Agent 发现与就绪上报（已决策）

- 当前不依赖常驻 Server。
- Agent 在 bootstrap 完成后，主动向对象存储写入 `agents/{agent_id}/ready.json`（或 heartbeat 文件）汇报就绪状态。
- 控制端通过读取对象存储发现在线 Agent，再执行 workflow 分配与 `POST /notify/pull-config` 触发。

### 2. 通用 Workflow 引擎（类 GitHub Actions）

Agent 拉取到的不是硬编码的"部署容器"指令，而是通用的 **workflow 定义**。Workflow 由一系列 step 组成，每个 step 定义一个原子操作。

这样做的好处：
- 后期想用 Docker、Podman、systemd、原生二进制都可以通过不同的 step 类型适配。
- Workflow 定义本身就是声明式的，可以版本控制、审计、回滚。
- Agent 核心只需要实现一个 step 执行器，新能力通过新增 step 类型扩展。

### 3. 可插拔 Metrics

Metrics 采集和导出独立封装，不耦合核心逻辑。支持可插拔的 exporter：

Agent 可以零 exporter 启动，metrics 功能完全可选。

---

## Workflow 格式

已定案：**TOML**。

### 存储位置

```text
s3://matrix-config/
├── agents/
│   ├── agent-001/
│   │   ├── config.toml        # Agent 专属配置
│   │   └── pending.toml       # 待执行的 workflow（执行后重命名/删除）
│   └── agent-002/
│       ├── config.toml
│       └── pending.toml
├── workflows/                  # 可复用的 workflow 模板库
│   ├── deploy-shadowsocks.toml
│   ├── update-agent.toml
│   └── system-maintenance.toml
└── global.toml                 # 全局配置（所有 Agent 共享）
```

### Workflow 定义格式

```toml
name = "deploy-shadowsocks"
version = 1
timeout = 300 # 整个 workflow 超时时间（秒），默认 600

[env]
IMAGE = "ghcr.io/shadowsocks/ss-rust:latest"
CONTAINER_NAME = "ss-rust"

[[steps]]
name = "Pull image"
uses = "docker/pull"

[steps.with]
image = "${IMAGE}"

[[steps]]
name = "Stop old container"
uses = "docker/stop"
continue_on_error = true

[steps.with]
name = "${CONTAINER_NAME}"

[[steps]]
name = "Remove old container"
uses = "docker/remove"
continue_on_error = true

[steps.with]
name = "${CONTAINER_NAME}"

[[steps]]
name = "Start new container"
uses = "docker/run"

[steps.with]
name = "${CONTAINER_NAME}"
image = "${IMAGE}"
ports = ["8388:8388", "8388:8388/udp"]
volumes = ["/etc/ss:/etc/ss:ro"]
restart = "unless-stopped"

[steps.with.env]
SS_CONFIG = "/etc/ss/config.json"

[[steps]]
name = "Verify running"
timeout = 10
run = "sleep 2 && docker ps --format '{{.Names}}' | grep -q ${CONTAINER_NAME}"

[[steps]]
name = "Report success"
run = "echo 'Deployment of ${CONTAINER_NAME} completed successfully'"
```

### Step 类型

#### 内置 step 类型（`uses` 字段）

| 类型 | 说明 | 参数 |
|------|------|------|
| `docker/pull` | 拉取镜像 | `image` |
| `docker/run` | 启动容器 | `name`, `image`, `ports`, `volumes`, `env`, `restart`, `network`, `labels` |
| `docker/stop` | 停止容器 | `name`, `timeout` |
| `docker/remove` | 删除容器 | `name`, `force` |
| `docker/restart` | 重启容器 | `name` |
| `docker/exec` | 在容器内执行命令 | `name`, `command` |
| `download` | 下载文件 | `url`, `dest`, `checksum`, `mode` |
| `upload` | 上传文件到 S3/R2 | `src`, `dest` |
| `system/reboot` | 重启系统 | `delay` |
| `agent/update` | Agent 自更新 | `url`, `checksum` |

#### Shell step（`run` 字段）

直接执行 shell 命令。支持多行脚本：

```toml
[[steps]]
name = "Complex setup"
timeout = 120
shell = "/bin/bash" # 默认 /bin/sh
run = """
apt-get update
apt-get install -y curl
curl -fsSL https://example.com/setup.sh | bash
"""
```

#### Step 通用字段

| 字段 | 类型 | 说明 |
|------|------|------|
| `name` | string | 步骤名称（必填） |
| `uses` | string | 内置 step 类型（与 `run` 二选一） |
| `run` | string | Shell 命令（与 `uses` 二选一） |
| `with` | map | `uses` 类型的参数 |
| `timeout` | int | 步骤超时（秒），默认继承 workflow 级别 |
| `continue_on_error` | bool | 失败时是否继续执行后续步骤，默认 false |
| `if` | string | 条件表达式，决定是否执行此步骤 |
| `env` | map | 步骤级环境变量 |

### TOML 校验策略（已决策）

采用严格三层校验并 fail-fast：

1. 语法校验：TOML 是否可解析。
2. 结构校验：是否可反序列化到 `Workflow` / `Step` 类型。
3. 语义校验：例如 `uses`/`run` 二选一、`timeout > 0`、step 名唯一。

校验失败时 workflow 不执行，错误写入日志和状态。

---

## Agent HTTP API

Agent 暴露以下 HTTP 端点，使用 HMAC-SHA256 签名认证：

### `POST /notify/pull-config`

触发 Agent 从 S3/R2 拉取最新配置和 pending workflow。

- **认证**：`Authorization: HMAC-SHA256 <signature>`
- **请求体**：无（仅触发信号）
- **响应**：`202 Accepted`
- **行为**：
  1. 从 S3/R2 拉取 `agents/{agent_id}/pending.toml`
  2. 如果存在，开始执行 workflow
  3. 执行完成后，将 `pending.toml` 重命名为 `completed/{timestamp}.toml`（或删除）
  4. 同时拉取并应用 `config.toml` 和 `global.toml` 的变更

### `GET /logs`

获取当前或最近一次任务的执行日志。

- **认证**：`Authorization: HMAC-SHA256 <signature>`
- **行为**：
  - 如果有正在执行的 workflow：流式传输实时日志（`Transfer-Encoding: chunked`，`Content-Type: application/x-ndjson`）
  - 如果没有正在执行的 workflow：返回上一次 workflow 的完整日志
  - 如果从未执行过 workflow：返回空
  - 日志默认内存保留最近一次，同时写入本地滚动文件（用于重启后查询）
- **响应格式**（每行一个 JSON 事件）：

```jsonl
{"ts":"2026-01-15T10:30:00Z","step":"Pull image","level":"info","msg":"Pulling ghcr.io/shadowsocks/ss-rust:latest..."}
{"ts":"2026-01-15T10:30:05Z","step":"Pull image","level":"info","msg":"Pull complete"}
{"ts":"2026-01-15T10:30:05Z","step":"Stop old container","level":"warn","msg":"Container not found, skipping"}
{"ts":"2026-01-15T10:30:06Z","step":"Start new container","level":"info","msg":"Container ss-rust started"}
{"ts":"2026-01-15T10:30:08Z","step":"Verify running","level":"info","msg":"Verification passed"}
{"ts":"2026-01-15T10:30:08Z","workflow":"deploy-shadowsocks","level":"info","msg":"Workflow completed","success":true,"duration_ms":8000}
```

### `GET /status`

返回 Agent 当前状态。

- **认证**：`Authorization: HMAC-SHA256 <signature>`
- **响应**：

```json
{
  "agent_id": "agent-001",
  "version": "0.1.0",
  "uptime_seconds": 86400,
  "current_workflow": null,
  "last_workflow": {
    "name": "deploy-shadowsocks",
    "status": "completed",
    "started_at": "2026-01-15T10:30:00Z",
    "finished_at": "2026-01-15T10:30:08Z",
    "success": true
  },
  "config_etag": "abc123",
  "last_config_pull": "2026-01-15T10:00:00Z"
}
```

---

## 安全模型

### HMAC-SHA256 认证

Agent HTTP API 的所有端点都使用 HMAC-SHA256 签名认证：

1. Agent 配置中有一个 `hmac_secret`。
2. 调用方使用相同的 secret 对请求签名。
3. 签名内容：`method + path + timestamp + nonce + body_sha256`。
4. Agent 验证签名、时间戳（5 分钟窗口）和 nonce（短期去重缓存），防止窗口内重放。

### S3/R2 访问

Agent 使用 AWS SigV4 签名访问 S3/R2，凭证配置在本地 config 中。

### 最小权限

- Agent HTTP API **只接受通知和查询**，不接受任何注入式指令。
- 实际执行的 workflow 来自 S3/R2，不来自 HTTP 请求体。
- 攻击者即使能调用 `/notify/pull-config`，也只能触发 Agent 拉取 S3/R2 上已有的内容。

---

## Metrics 架构

Metrics 采集和导出完全解耦于核心逻辑，采用 trait 抽象：

```rust
/// Metrics 导出器 trait。
pub trait MetricsExporter: Send + Sync {
    /// 写入一批 metrics 数据点。
    fn export(&self, points: &[MetricPoint]) -> Result<()>;
}
```

### 内置 Exporter

| Exporter | 说明 | 配置 |
|----------|------|------|
| `influxdb` | InfluxDB v2 line protocol 直写 | `url`, `bucket`, `token`, `org` |
| `log` | 输出到 tracing 日志（调试用） | 无 |

### 采集内容

| Metric | Tags | Fields |
|--------|------|--------|
| `system_metrics` | `agent_id`, `hostname` | `cpu_usage`, `mem_used`, `mem_total`, `disk_used`, `disk_total` |
| `network_traffic` | `agent_id`, `hostname`, `interface` | `rx_bytes`, `tx_bytes` |
| `agent_health` | `agent_id`, `version` | `uptime_s`, `workflows_executed`, `workflows_failed` |

### 容错

- Exporter 不可用时，在内存中缓存最近 N 条数据点（环形缓冲），恢复后批量写入。
- Exporter 失败不影响 Agent 核心功能。
- 可配置为零 exporter（完全禁用 metrics）。

---

## Server（管理面板）

说明：Server 是**可选控制面**，不是 Agent 运行依赖。当前阶段可用脚本/Serverless 直接操作对象存储并触发 Agent。

Server 作为轻量 HTTP 管理面板，职责：

1. **批量触发 notify**：向多个 Agent 发送 `POST /notify/pull-config`。
2. **Workflow 管理**：上传 workflow 到 S3/R2，分配给指定 Agent。
3. **状态查看**：调用各 Agent 的 `GET /status` 汇总展示。
4. **日志查看**：代理调用 Agent 的 `GET /logs` 接口。

Server 本身无状态，不存储 Agent 连接。Agent 地址列表可配置或从 S3/R2 读取。
在无常驻 Server 模式下，`GET /api/agents` 的能力可由读取 `agents/*/ready.json` 的轻量脚本替代。

### Server REST API

| 端点 | 说明 |
|------|------|
| `GET /api/agents` | 列出所有已知 Agent（从配置/S3 读取） |
| `GET /api/agents/{id}/status` | 代理调用 Agent 的 `/status` |
| `GET /api/agents/{id}/logs` | 代理调用 Agent 的 `/logs` |
| `POST /api/agents/{id}/notify` | 触发单个 Agent 拉取配置 |
| `POST /api/agents/notify` | 批量触发所有 Agent |
| `POST /api/workflows` | 上传 workflow 到 S3/R2 |
| `GET /api/workflows` | 列出可用 workflow 模板 |
| `POST /api/agents/{id}/assign` | 将 workflow 分配给 Agent（写入 S3/R2 的 pending.toml） |

---

## Agent 配置

```toml
[agent]
id = "agent-001"
listen_addr = "0.0.0.0:8080"
hmac_secret = "shared-secret-xxx"

[config_store]
endpoint = "https://xxx.r2.cloudflarestorage.com"
bucket = "matrix-config"
access_key = "xxx"
secret_key = "xxx"
region = "auto"                  # R2 用 "auto"
poll_interval = 300              # 轮询间隔（秒），0 = 仅通知触发

# Metrics 配置（可选，不配置则禁用）
[metrics]
collect_interval = 30            # 采集间隔（秒）

# 可选：配置一个或多个 exporter
[[metrics.exporters]]
type = "influxdb"
url = "https://influxdb.example.com"
bucket = "matrix-metrics"
token = "agent-write-token-xxx"
org = "myorg"

```

---

## 项目结构

以下为目标结构（非当前仓库现状快照）。

```text
matrix/
├── Cargo.toml                  # Workspace 根配置
├── common/                     # matrix-common 库 crate
│   ├── Cargo.toml
│   └── src/
│       ├── lib.rs              # 模块 re-export
│       ├── config.rs           # AgentConfig, ServerConfig 等配置结构体
│       ├── error.rs            # MatrixError 统一错误类型
│       ├── workflow.rs         # Workflow, Step 等类型定义 + TOML 解析
│       ├── auth.rs             # HMAC-SHA256 签名/验签
│       └── metrics.rs          # MetricPoint, MetricsExporter trait
├── server/                     # matrix-server 二进制 crate（管理面板）
│   ├── Cargo.toml
│   └── src/
│       ├── main.rs             # tokio + tracing 初始化, HTTP server 启动
│       └── api.rs              # REST API 路由和 handler
└── agent/                      # matrix-agent 二进制 crate
    ├── Cargo.toml
    └── src/
        ├── main.rs             # tokio + tracing 初始化, Agent 启动
        ├── api.rs              # HTTP API 路由 (/notify, /logs, /status)
        ├── engine.rs           # Workflow 执行引擎
        ├── config_puller.rs    # S3/R2 配置拉取
        └── metrics/
            ├── mod.rs          # Metrics 采集 + exporter 调度
          └── influxdb.rs     # InfluxDB exporter
```

---

## 开发路线图

当前仓库状态（2026-02）是：**Phase 1/2/4/5/6 已完成，Phase 3 已具备 Docker step 能力（基于 Docker CLI）**。

### Phase 1：协议 + Workspace 搭建 -- DONE

- [x] Cargo workspace 结构（`common/`, `server/`, `agent/`）
- [x] 共享配置与错误类型（`common/src/config.rs`, `common/src/error.rs`）
- [x] Server/Agent 可启动骨架（`server/src/main.rs`, `agent/src/main.rs`）
- [x] `common/src/workflow.rs` 已存在（已迁移为 TOML 解析实现）
- [x] `cargo check/test/clippy` 基线可通过

### Phase 2：Workflow 引擎 + Agent HTTP API -- DONE（语义对齐持续改进）

**目标：** Agent 核心能力闭环：接收通知 -> 拉取配置 -> 执行 workflow -> 查询日志/状态。

已完成：
- [x] workflow 基础类型定义（`Workflow` / `Step` / `WorkflowResult`）

已完成：
- [x] workflow 解析从 YAML 迁移到 TOML（含测试与注释修正）
- [x] 移除 `serde_yaml` 依赖与遗留字段类型（改为 `toml::Value`）
- [x] `common/auth.rs`：HMAC-SHA256（timestamp + nonce + body_sha256）
- [x] `agent/api.rs`：`/notify/pull-config`、`/logs`、`/status`
- [x] `agent/engine.rs`：step 执行、超时、continue_on_error、环境变量替换
- [x] workflow 三层校验（语法/结构/语义）
- [x] 日志系统：内存最近一次 + 本地滚动落盘 + NDJSON 流式输出
- [x] 执行队列：单 Agent 串行 + 有界队列 + 队列满拒绝（429）
- [x] `agent/config_puller.rs`：拉取 `pending.toml` / `config.toml`
- [x] 对象存储抽象层：S3-compatible（R2/S3 可切换）
- [x] bootstrap ready 上报：写入 `agents/{agent_id}/ready.json`

**验收标准：** 上传 `pending.toml` 到对象存储，调用 `/notify/pull-config` 后可完成执行；`/logs` 可实时流式查看，`/status` 返回最近执行结果。

### Phase 3：Docker Step 支持 -- DONE（Docker CLI 实现）

- [x] `docker/pull` handler（当前通过 Docker CLI 调用）
- [x] `docker/run` handler
- [x] `docker/stop` / `docker/remove` / `docker/restart` handler
- [x] `docker/exec` handler
- [x] 参数校验与错误透传（launch 失败 / exit 非零 / stderr）

**验收标准：** 通过 workflow 完成容器完整生命周期管理。

### Phase 4：Metrics 框架 -- DONE

- [x] `common/metrics.rs`：`MetricPoint` + `MetricsExporter`
- [x] `agent/metrics/mod.rs`：系统指标采集（sysinfo）
- [x] `agent/metrics/influxdb.rs`
- [x] exporter 失败缓冲与恢复补写

### Phase 5：控制面（可选）-- DONE

- [x] Server REST API（Axum，含健康检查、Agent 列表、notify/status/logs、assign/self-update、workflow 模板上传/列表）
- [x] 批量 notify Agent
- [x] workflow 上传和分配（对象存储）
- [x] 代理查询 Agent 状态/日志
- [x] 控制面 API 认证（API Key）
- [x] workflow 提交前 checker（TOML 语法/结构/语义）
- [x] 读取 `agents/*/ready.json` 展示在线 Agent

### Phase 6：高级能力 -- DONE

- [x] Agent 自更新（`agent/update` step）
  - [x] 双文件切换（下载到新文件并校验）
  - [x] 原子替换与健康检查
  - [x] 失败自动回滚旧版本
- [x] Workflow 条件执行增强（`if` 表达式）
- [x] Workflow 并行 step
- [x] 配置热更新与重启策略
- [x] WebUI（Server 内置管理页面，路由 `/` 与 `/ui`）

## 关键技术栈

| 组件 | 技术 |
|------|------|
| 语言 | Rust (edition 2024) |
| 异步运行时 | Tokio |
| HTTP Server | Axum |
| 系统信息 | sysinfo |
| Docker 管理 | Docker CLI（后续可按需切换 bollard） |
| 对象存储 | aws-sdk-s3 (兼容 S3/R2) |
| Workflow 格式 | TOML (toml) |
| 日志 | tracing + tracing-subscriber |
| 序列化 | serde + toml (配置 + workflow) / serde_json (API) |
| 认证 | HMAC-SHA256 (hmac + sha2 crate) |
| Metrics (可选) | InfluxDB v2 line protocol |

---
