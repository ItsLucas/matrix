# Action Items and Next Steps

Based on the independent code review, several critical optimizations and security improvements need to be implemented. These tasks have been appended to `WORKITEM.md` and are documented here for tracking.

## High Priority (Security & Stability)

1. **Fix Memory Exhaustion (DoS) Vulnerability in Agent API (WI-014)**
   * **Issue:** The agent's HMAC auth middleware reads the request payload into memory with an unbounded limit (`usize::MAX`), leaving the application vulnerable to DoS attacks via excessively large payloads.
   * **Action:** Implement a strict upper bound (e.g., 2MB) for payload extraction in `agent/src/api.rs`.

2. **Optimize HMAC Auth Global Lock Contention (WI-015)**
   * **Issue:** `NonceCache::check_and_store` forces a global lock and an $O(N)$ scan (`.retain()`) of all cached nonces on every single request. This will bottleneck high-throughput instances.
   * **Action:** Switch to a probabilistic pruning strategy, time-bucketed segments, or a background cleanup task in `common/src/auth.rs`.

## Medium Priority (Performance & Correctness)

3. **Secure Constant-Time String Comparison (WI-016)**
   * **Issue:** The manual bitwise loop used to compare HMAC signatures (`constant_time_eq`) is vulnerable to compiler optimizations (like LLVM auto-vectorization) that can re-introduce timing side channels.
   * **Action:** Refactor the verification process to leverage `hmac::Mac::verify_slice()` or a similar hardened cryptographic implementation in `common/src/auth.rs`.

4. **Concurrent Batch Notifications and O(1) S3 Resolution (WI-017)**
   * **Issue:** The server processes batch notifications (`notify_agents_batch`) sequentially, and S3 resolution (`resolve_agent_address`) forces an unnecessary $O(N)$ scan of all objects.
   * **Action:** Refactor to execute notifications concurrently (using `tokio::spawn` or `join_all`) and update `resolve_agent_address` to fetch individual `ready.json` records by their exact key in `server/src/api/handlers.rs`.

5. **Proper Error Propagation in Log Streaming (WI-018)**
   * **Issue:** Network interruptions during log proxying (`get_agent_logs`) are swallowed silently, leading clients to believe the log stream completed successfully rather than failing.
   * **Action:** Update the error handling in the proxy loop to propagate upstream `reqwest` errors to the client channel in `server/src/api/handlers.rs`.

6. **Prevent Workflow Assignment Race Conditions (WI-019)**
   * **Issue:** Assigning a workflow via `assign_workflow_to_agent` blindly overwrites the `pending.toml` file in S3, posing a risk of lost updates under concurrent load.
   * **Action:** Implement optimistic concurrency control (e.g., using S3 ETags and `If-Match`) for workflow assignments in `server/src/api/handlers.rs`.

## Low Priority (Documentation Alignment)

7. **Reconcile Docker Documentation (WI-020)**
   * **Issue:** `AGENTS.md` explicitly demands the `bollard` crate for Docker functionality, while the implementation utilizes standard CLI commands (`tokio::process::Command`), causing an inconsistency.
   * **Action:** Update `AGENTS.md` to reflect the current CLI-based Docker integration strategy, bringing it in line with `plan.md`.
