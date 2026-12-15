# Mantis Rust SDK

This crate provides typed access to the Mantis Hub for native Rust clients. It supports isolated client credentials, projects, task details, leases, snapshots, handoff, review, plans, events and memory. Remote endpoints use HTTPS. Local development accepts HTTP on loopback. Supply the credential from the caller's environment or credential store.

For independent credential issuance, keep one request ID per intended token. Reuse it with the original inputs via `issue_agent_credential_with_request_id` or `issue_agent_resource_credential_with_request_id` after an interrupted response. Hub returns the original token while it remains active and the original Owner can authenticate.

`create_project` and `create_enrollment` accept an optional request ID. Reuse the ID and original parameters after a lost response. Enrollment replay requires the original Owner credential and an unused, unexpired code.

`revoke_agent` accepts an optional request ID. Reuse the original ID and Agent to recover the acknowledgment after a lost response. The replay preserves credentials issued after the original deactivation.

Use `bind_rule_set`, `unbind_rule_set` and `set_project_rule_variables` for Owner edits to project rule settings. Reuse the request ID and original input after a lost response to recover the original result while preserving later edits.

Use `put_rule_grant` for Owner grant updates and `put_project_rule_override` for Owner or delegated edits. A delegated retry requires the original credential and an active grant on the current channel.

`create_rule_set` and `put_rule_file` accept a rule-set-scoped request ID. Reuse the original draft version and input to recover an interrupted write.

`publish_legacy_rule` and `bind_legacy_rule` also accept a request ID. Replaying an old pin or publication preserves the current rule selection.

```toml
[dependencies]
mantis-sdk = { path = "path/to/LoopForge/sdk/rust" }
```

```rust
let hub = mantis_sdk::HubClient::new("http://127.0.0.1:7420", token)?;
let identity = hub.whoami().await?;
let task = hub.next_task("demo", None).await?;
```

Use `claim_task_with_request_id(project, task_id, request_id)` when an exact claim may need to be recovered after a lost response. Save the original project, task and request ID and retry with the same Agent credential.

Use the lease returned by `claim.lease()` for heartbeat, snapshot and handoff. Set a stable `request_id` when submitting a handoff that may be retried. If the Hub returns `LEASE_LOST`, stop writing with that lease.

Use `prepare_task_resume_with_request_id` to recover an interrupted ticket issuance. Reuse the same request ID, task, lease generation and Agent credential. Hub returns the original ticket and expiry while the ticket remains current and unused.

The `memory` module provides typed coordinates for a project, task, or Agent memory. Pass a `MemoryRef` with `version: Some(n)` when a token grants only revision `n`. Use `save_memory` to append a revision. For `delete_memory`, persist the request ID and the expected version, then replay the same request if the receipt is lost. Include the active lease fields for task-scoped deletion when the Agent performs it.

For workspace files, compute `upload.receipt_query()?` from the original `MemoryFileSync` before calling `hub.sync_memory_file(&upload)`. Persist the returned query coordinates. If the reply is lost, use `hub.memory_file_sync_receipt(&saved_query)` with the current project Owner credential. The lookup can return the first committed result after the file changes and sends only the project, request ID, and input digest. Keep the upload pending when `result` is `None`.

For a conflict decision, persist `decision.receipt_query()?` before `hub.resolve_memory_file_conflict(&decision)`. Recover the first decision with `hub.memory_file_resolution_receipt(&saved_query)`. The lookup sends receipt coordinates only. Use the resolution lookup for a decision and the sync lookup for an upload.

`PlatformClient` uses separate execution credentials and a configured project. Use `dispatch` with a persisted key and frozen inputs. If the reply is lost, `lookup_dispatch` reconciles the same key in that project. `seal_dispatch` closes a key against delayed creation and returns any run already linked to it. `get_run` checks the run's project, and `artifact` opens a download only for an artifact listed on that checked run. The host service owns local project authorization, operation persistence and the formal test verdict.

The `execution::WorkbenchCall` operations compile requests from the current Go OpenAPI routes. Local Tauri and browser WASM use them for execution identity, project reads and settings, run discovery and creation, node decisions, and workspace restore status. The browser owns its same-origin session. Tauri establishes the local account session in the desktop process. A project settings edit leaves `members` absent. A roster update carries the complete roster and the `membersVersion` from its last read. Follow the workbench build instructions to regenerate routes and build the browser binding. [Workbench build instructions](../../docs/mantis/development.md#执行平台入口发布和回退)

The `hub_workbench` module prepares Hub dispatch, reconciliation, receipt and review requests for Tauri and browser WASM. The selected transport supplies the project-scoped dispatch credential or the current owner or reviewer session. When a response is lost, retry with the original request ID and input.

For OpenSpec writeback, call `pending_checklist_writeback` to read the approved entries and their source coordinates. After checking and updating the local file, call `report_checklist_writeback` with the original entries, file digest and stable confirmation ID. Use the same values on retry. The SDK checks that the Hub acknowledges those coordinates.

The `hub_probe` example reads `MANTIS_URL`, `MANTIS_TOKEN` and `MANTIS_PROJECT` from the environment and verifies identity, tasks, plan and event access against a running Hub.

```sh
cargo run --manifest-path sdk/rust/Cargo.toml --example hub_probe
```
