# Actions 日志传输契约（Agent / Server）

## 目标

- Agent 对外提供与 GitHub Actions workflow commands 对齐的日志体验。
- Server 仅依赖结构化执行摘要（步骤与完成态），不解析完整日志语义。
- `/logs` 同时支持机器消费与人类消费，避免耦合 UI 与执行引擎内部实现。

## 兼容范围说明

GitHub 未公开 runner 内部私有传输协议；本项目以公开可对齐规范为准：

- workflow command 语法：`::error::`、`::warning::`、`::notice::`、`::group::`、`::endgroup::`、`::debug::`、`::add-mask::`、`::stop-commands::`。
- 文本日志行为：分组、注解、级别消息、敏感信息掩码。

## Agent API 契约

### `GET /logs`

认证保持不变（HMAC）。新增查询参数：

- `format`: `ndjson` | `actions`，默认 `ndjson`。
- `follow`: `true` | `false`，默认 `true`。
  - `true`：先返回快照，再持续流式输出。
  - `false`：仅返回有限快照并结束连接。
- `run_id`（预留）：按单次执行过滤日志。

响应：

- `format=ndjson` -> `Content-Type: application/x-ndjson`
- `format=actions` -> `Content-Type: text/plain; charset=utf-8`

错误：

- 非法 `format` 返回 `400`。

## 日志数据模型（重构目标）

内部事件模型建议（不直接暴露给 UI）：

- 运行维度：`run_id`、`workflow`、`attempt`、`started_at`、`finished_at`。
- 步骤维度：`step_id`、`step_name`、`status`、`duration_ms`。
- 流维度：`stdout`、`stderr`、`annotation`、`group`、`summary`、`debug`。
- 序列维度：`seq`（单 run 单调递增），用于断点续传与去重。

## Actions 渲染规则（当前落地 + 后续增强）

当前落地：

- 步骤开始 -> `::group::[workflow] step`
- workflow 结束 -> `::endgroup::` + `::notice title=workflow success|failure::...`
- `error` 级别 -> `::error::...`
- `warn` 级别 -> `::warning::...`
- 跳过事件 -> `::notice title=step skipped::...`

后续增强：

- 解析 step 输出中的 workflow commands（含 `add-mask`、`stop-commands`）。
- 输出 `file/line/col/title` 注解参数。
- 支持 step summary 语义与导出。

## Server 职责边界

- 代理层：透传 `/logs` 查询参数与 content-type。
- 管理层：通过状态/摘要接口获取步骤状态，不从日志反推业务状态。
- UI 层：默认读取 `format=actions&follow=false`；Live 视图可选 `follow=true`。

## 迁移计划

1. 双格式并存：保留 `ndjson`，新增 `actions`。
2. UI 切换：管理面板默认使用 `actions`。
3. 引擎增强：补齐 command parser 与 mask/redaction。
4. 收敛契约：Server 改为消费执行摘要接口（`/runs/*`，后续新增）。
5. 版本淘汰：评估后再决定是否下线旧 NDJSON 字段。

## 当前实现状态（2026-02-24）

已实现：

- Agent `/logs` 支持 `format=ndjson|actions` 与 `follow=true|false`。
- `run` 步骤日志改为 stdout/stderr 流式采集。
- 已支持并解析常用 workflow commands：
  - `::group::` / `::endgroup::`
  - `::warning::` / `::error::` / `::notice::` / `::debug::`
  - `::add-mask::`
  - `::stop-commands::{token}` 与 `::{token}::` 恢复。
- Server UI 已支持：
  - Snapshot 加载（`follow=false`）
  - Live 日志流（`follow=true`）
  - group 折叠显示
  - warning/error/notice/debug 高亮

待实现（下一阶段）：

- `run_id` 过滤与续传语义。
- 注解参数（file/line/col/title）结构化承载与渲染。
- 独立运行摘要接口（供 server 状态消费，减少日志耦合）。
