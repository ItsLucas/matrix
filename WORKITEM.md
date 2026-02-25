 WI-001 | DONE | P0 | Server log proxy streaming
  Scope: GET /api/agents/{id}/logs should not buffer indefinitely and should support live NDJSON proxying safely.
  Acceptance: endpoint returns promptly, supports bounded backpressure/streaming, no unbounded memory growth.
  Files: server/src/api.rs:384

  WI-002 | DONE | P1 | Implement global.toml pull/apply
  Scope: agent pull cycle should also read/apply global config as described in plan.
  Acceptance: global.toml is fetched, merged/applied with clear precedence and tests.
  Files: agent/src/config_puller.rs, agent/src/engine.rs

  WI-003 | DONE | P1 | Pending completion archive semantics
  Scope: align with plan behavior for completed workflow archival (completed/{timestamp}.toml) or explicitly update
  plan/design.
  Acceptance: either archive implemented with tests, or plan/API docs updated consistently.
  Files: agent/src/config_puller.rs, plan.md

  WI-004 | DONE | P1 | Add config_etag / config version status signal
  Scope: /status currently lacks plan-mentioned config identity field.
  Acceptance: status includes deterministic config version marker with tests.
  Files: agent/src/api.rs, agent/src/engine.rs, plan.md

  WI-005 | DONE | P1 | Docker step handlers: docker/pull
  Scope: implement real handler (currently unsupported).
  Acceptance: workflow step executes via Docker integration with tests.
  Files: agent/src/engine.rs (or new module)

  WI-006 | DONE | P1 | Docker step handlers: docker/run
  Scope: implement real handler (currently unsupported).
  Acceptance: container run workflow passes integration tests.
  Files: agent/src/engine.rs (or new module)

  WI-007 | DONE | P1 | Docker step handlers: docker/stop / docker/remove / docker/restart
  Scope: implement lifecycle handlers.
  Acceptance: lifecycle workflows pass integration tests.
  Files: agent/src/engine.rs (or new module)

  WI-008 | DONE | P1 | Docker step handler: docker/exec
  Scope: implement exec-in-container handler.
  Acceptance: exec workflow step works with timeout/error handling tests.
  Files: agent/src/engine.rs (or new module)

  WI-009 | DONE | P2 | Module split: agent engine
  Scope: split large engine into focused modules (queue/executor/logging/uses/conditions).
  Acceptance: agent/src/engine.rs size substantially reduced and behavior unchanged.
  Files: agent/src/engine.rs

  WI-010 | DONE | P2 | Module split: server API
  Scope: split handlers/auth/client/routing models from monolithic API file.
  Acceptance: server/src/api.rs reduced; tests still pass.
  Files: server/src/api.rs

  WI-011 | DONE | P2 | Module split: E2E suite
  Scope: split long smoke test file by scenario/helpers.
  Acceptance: test readability improved; all ignored E2E targets still runnable.
  Files: server/tests/e2e_smoke.rs

  WI-012 | DONE | P3 | Plan/doc cleanup
  Scope: remove stale YAML note and keep roadmap text aligned with actual code status.
  Acceptance: no contradictory phase statements remain in plan.md.
  Files: plan.md:445

  WI-013 | DONE | P2 | WebUI delivery (Phase 6 remaining TODO)
  Scope: implement management WebUI as defined in roadmap.
  Acceptance: usable UI for agents/workflows/status/logs with auth integration.
  Files: (new frontend module + server integration)

  WI-014 | PENDING | P0 | Fix DoS vulnerability in agent API body extraction
  Scope: Replace unbounded `usize::MAX` body size limit with a sensible maximum (e.g., 2MB) in HMAC auth middleware.
  Acceptance: Agent successfully rejects excessively large payloads without OOM crashes.
  Files: agent/src/api.rs

  WI-015 | PENDING | P0 | Optimize HMAC auth global lock contention
  Scope: Refactor `NonceCache::check_and_store` to avoid locking and iterating over all cached nonces on every request. Consider probabilistic pruning or a background cleaner task.
  Acceptance: The cache correctly rejects replays without O(N) iteration inside the synchronous request path.
  Files: common/src/auth.rs

  WI-016 | PENDING | P1 | Secure constant-time string comparison
  Scope: Replace the manual ASCII bitwise comparison loop in `constant_time_eq` with a secure implementation (e.g., `hmac::Mac::verify_slice()` or a dedicated crate) to prevent timing side channels.
  Acceptance: HMAC signature verification is robust against timing attacks without relying on compiler-specific optimizations of loop structures.
  Files: common/src/auth.rs

  WI-017 | PENDING | P1 | Concurrent batch notifications and S3 resolution
  Scope: Refactor `notify_agents_batch` to execute `notify_single_agent` concurrently (e.g., using `tokio::spawn` or `join_all`). Optimize `resolve_agent_address` to fetch specific agent records directly instead of listing all agents.
  Acceptance: Batch notifications complete in parallel rather than sequentially, and individual agent notifications no longer incur an O(N) S3 listing penalty.
  Files: server/src/api/handlers.rs

  WI-018 | PENDING | P2 | Propagate stream proxy errors to clients
  Scope: Update `get_agent_logs` to properly handle and propagate upstream `reqwest` streaming errors instead of silently closing the channel.
  Acceptance: Clients receive a clear indication of a broken stream (e.g., an error trailer or immediate drop) rather than assuming a successful, truncated log completion.
  Files: server/src/api/handlers.rs

  WI-019 | PENDING | P2 | Prevent workflow assignment race conditions
  Scope: Introduce optimistic locking (e.g., S3 ETag/If-Match) or a similar mechanism in `assign_workflow_to_agent` to prevent concurrent assignments from silently overwriting each other.
  Acceptance: Concurrent workflow assignments are correctly serialized or fail safely with a conflict error.
  Files: server/src/api/handlers.rs

  WI-020 | PENDING | P3 | Reconcile Docker documentation
  Scope: Update `AGENTS.md` to reflect that Docker commands are currently handled by the CLI, acknowledging the divergence from the initially planned `bollard` crate dependency.
  Acceptance: `AGENTS.md` accurately describes the current Docker integration strategy, resolving the contradiction with `plan.md`.
  Files: AGENTS.md
