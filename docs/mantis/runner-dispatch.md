# Mantis Hub to Mantis Runner

Mantis Hub can dispatch one eligible task to the Mantis execution platform. The Hub tracks task and review state. The execution platform uses the Mantis execution API and Runner and owns detailed run logs. The CLI flags and environment names retain their original spelling for compatibility.

## Run one task

Set up a Mantis execution project and workflow, then share an online Runner with that project. Set `MANTIS_LOOPFORGE_URL` and `MANTIS_LOOPFORGE_TOKEN` in the **Hub server** environment before starting `mantis-hub serve`. The dispatch client uses only a project-scoped Hub Agent token.

The Hub audits and migrates its database before listening. To upgrade separately, run `make mantis-db-upgrade MANTIS_DB=/path/to/mantis.db`. Previous run associations are preserved. Existing databases require an explicit binding before their first newly dispatched task.

Use an Owner credential to authorize a project, workflow and exact Runner:

```sh
mantis-hub dispatch-bind \
  -url http://127.0.0.1:7420 -project demo \
  -loopforge-url https://loopforge.example \
  -loopforge-project platform-demo -workflow build-and-test \
  -runner runner-id
```

Use the same target flags with `-disable` to block new reservations. Existing requests retain their original binding version and can continue reconciliation.

PostgreSQL, MongoDB, and ScyllaDB also check the binding version before creating a platform run. Disabling or editing the binding blocks creation under the old version. The Hub can still look up and reconcile an existing run by its dispatch key.

Use `MANTIS_TOKEN` for the Hub Agent credential, then dispatch:

```sh
mantis-hub dispatch \
  -url http://127.0.0.1:7420 \
  -project demo -change add-search \
  -loopforge-url https://loopforge.example \
  -loopforge-project platform-demo -workflow build-and-test \
  -request-id demo-search-1
```

The Hub matches the execution instance to its configured credential and resolves the enabled binding. It commits the task lease, dispatch key, input digest, binding snapshot and outbox entry together. The Hub sends the bound Runner ID to the platform. An invalid, unauthorized or offline Runner is rejected before a platform run is created. On success, the Hub attaches the result to the original task and sends it to human review.

Retry with the same request and target values while the original lease is valid. The Hub looks up the original run by key, submits through the keyed endpoint only when the platform confirms that no association exists, and resumes polling linked runs. A completed request returns its recorded result. Any Hub instance using the same SQLite file and configured execution endpoint can recover pending work after a restart. The foreground request and background worker share a short per-dispatch lease. A receipt with `reconciling: true` means another worker is processing that dispatch and the CLI continues polling. Pending keyed dispatches keep the task occupied if the Agent lease expires. An unresolved record created before the keyed endpoint requires inspection in the execution platform.

The Hub records an empty manual selection under its request ID. Repeating that request returns the same result even after more tasks become eligible. Use a new request ID to select from the current queue. The managed endpoint continues to report an empty selection as `409 CONFLICT` with the message `No eligible Hub task in the selected project or change.`

In the task details, a write Agent can select a workflow and Runner and dispatch that task. After an interrupted response, reopen the task in the same browser tab as the original Agent and choose **重试原派发**. The Hub reconciles the original request and binding version. The response can reflect the original run's later status. [Browser acceptance](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#手动派发刷新后的原运行复验)

SQLite and PostgreSQL read committed manual reservations and empty results before acquiring the project writer. Active authorization is checked during recovery. A new reservation takes the writer lock and checks the request again before claiming a task. [Write-lock acceptance](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#手动派发在写锁期间的回执复验)

Apply execution migration `050_mantis_run_dispatch_keys.sql` and deploy the keyed platform API before upgrading the Hub. The platform commits the association and run together. The Hub uses `POST /api/runs/dispatch` for keyed creation and `GET /api/runs/by-dispatch-key/{key}?projectId=...` for lookup. Run lookup requires project read access. A key stays reserved if its run is deleted.

Use the Owner credential to cancel or reconcile an existing request.

```sh
mantis-hub dispatch-reconcile -project demo -request-id demo-search-1 -action cancel -control-request-id stop-demo-search-1
mantis-hub dispatch-reconcile -project demo -request-id demo-search-1 -action inspect
```

With a control request ID, the first cancellation response records acceptance and the saved dispatch state. Send the original ID and parameters after an interrupted response to recover that acceptance. The Hub resumes the committed cancellation using its existing outbox after a restart. Use `inspect` to read the latest verified outcome. If cancellation happened before creation, the platform seals the key to prevent later creation. After a stale attempt reaches a confirmed terminal state, `release` moves the task to blocked. For a failed or cancelled dispatch, `retry` rechecks the platform evidence and restores the task's eligibility. A fresh dispatch request gets a new key and task attempt. A stale request cannot change a later attempt.

## PostgreSQL team Hub

Use `serve -driver postgres` with the same execution platform variables. Hub instances sharing a tenant and database can recover pending dispatches and cancellation requests by the original key. PostgreSQL verifies the terminal platform state before an Owner releases or retries an attempt. Read the associated run and review evidence at `/api/hub/v1/projects/{project}/tasks/{task}/dispatch`.

Run `MANTIS_VERIFY_REAL_RUNNER=1 bash e2e/mantis/postgres-schema.sh` to exercise the real terminal Runner with PostgreSQL and TLS. The fixture covers lost responses, approval and checklist writeback, failure, cancellation recovery, release and retry. [Acceptance record](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-013-runner-取消释放与重派)

## Hub endpoints

| Endpoint | Authorization and behavior |
| --- | --- |
| `POST /api/hub/v1/dispatches/bindings` | Owner only. Writes `project`, `base_url`, `platform_project`, `workflow_id`, `runner_id` and `enabled`. Returns the binding ID and version. Accepts a stable `request_id`. |
| `POST /api/hub/v1/dispatches/submit` | Project Agent credential with write access. Sends `project`, `request_id`, `base_url`, `platform_project` and `workflow_id`. Accepts an optional `change`, `task_id`, and the paired `binding_id` and `binding_version`. Advances the dispatch using server-held credentials and returns the current receipt. |
| `POST /api/hub/v1/dispatches/reconcile` | Owner only. Sends `project`, `request_id` and `action` (`inspect`, `cancel`, `release`, `retry`). An optional `control_request_id` names a cancellation, settled release or retry. Reusing it for another action or dispatch in the project returns `409 CONFLICT`. |
| `POST /api/hub/v1/dispatches/auto-policy` | Owner only. Enables or disables the project policy. Enabling requires `project`, `binding_id`, `agent_id` and `enabled: true`. Accepts a stable `request_id`. |
| `GET /api/hub/v1/projects/{project}/dispatch-auto` | Owner only. Reads the configured policy. The default is disabled. |

On an interrupted binding or policy write, send the original parameters and `request_id` again. A successful replay returns the original settings and leaves subsequent changes in effect. Reusing the same request ID for different parameters returns `409 CONFLICT`. The `dispatch-bind` and `dispatch-auto` CLI commands accept `-request-id`.

Update the CLI alongside the Hub for dispatch. The regular `serve` process uses the managed endpoint. It does not expose the former reserve and update endpoints that accepted execution status from the client.

## Enable automatic dispatch for a project

SQLite and PostgreSQL support automatic task selection.

Use the binding ID returned by `dispatch-bind` and the ID of an active write Agent in that Hub project. The server acts under that Agent's project identity and uses the stored binding version.

```sh
mantis-hub dispatch-auto -project demo -action enable -binding BINDING_ID -agent AGENT_ID
mantis-hub dispatch-auto -project demo -action status
mantis-hub dispatch-auto -project demo -action disable
```

The server checks the bound Runner before claiming a task. One automatic attempt may be in flight per project. Disabling prevents new claims and new upstream creation for unresolved attempts. Previously committed runs can still be reconciled. A result observed after its task lease expires is recorded as late evidence, with occupancy held for Owner release. Reauthorize a binding after its version changes. A failed or cancelled execution requires the Owner retry action before the task is eligible again.

PostgreSQL stores the authorization version with each automatic attempt. Re-enabling a policy authorizes new selections. An earlier reserved attempt without a platform run can be inspected and cancelled by the Owner. [PostgreSQL automatic dispatch acceptance](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-014-runner-自动选单)

## Repeat the integration acceptance

Build the upstream web assets when developing from a fresh checkout. The Go control-plane handler embeds those assets at compile time.

```sh
npm --prefix chatbot ci --include=dev --no-audit --no-fund
npm --prefix chatbot run build
bin_dir="$(mktemp -d)"
(cd mantis && go build -o "$bin_dir/mantis-hub" ./cmd/mantis-hub)
MANTIS_HUB_BIN="$bin_dir/mantis-hub" go test ./internal/runner \
  -run '^TestMantisHub(AutomaticDispatchRecoversAfterRestart|Dispatch(ThroughRunner|RecoversRunnerAfterLostReceipt|BlocksAfterRunner(Failure|ConfirmsCancellation)|RecordsLateRunnerResultAfterLeaseExpiry))$' -count=1 -v
```

The acceptance uses a temporary execution-platform control-plane store, the real Runner daemon with a native terminal workflow, and a separate Mantis Hub process. It verifies one upstream execution, a repeatable dispatch receipt, execution evidence on the original Hub task, and the transition to review. The fault-injection case discards a committed platform response and restarts the Hub before retrying the same request.

[Go architecture](architecture.md) · [Go development guide](development.md)

## Dispatch and approve from the execution workbench

Configure the platform's `MANTIS_HUB_WEB_URL` to point to the Hub web build. Under **Runs → Dispatch Hub task**, connect a project writer and dispatch the selected task using its workflow and Runner binding. Open the linked run to approve its human gate. When the run succeeds the original Hub task enters review. An authorized Hub reviewer can then approve it in the task board.

For the SQLite browser acceptance, build both web bundles and the Hub binary, supply an authenticated local Codex Runner and Chrome, then run the following from the repository root. The fixture creates temporary projects, bindings and accounts.

```sh
MANTIS_LIVE_CODEX=1 MANTIS_HUB_BIN=/absolute/path/to/mantis-hub \
MANTIS_EXECUTION_PLAYWRIGHT="$PWD/e2e/node_modules/playwright/index.mjs" \
go test -count=1 -timeout 5m -run '^TestPlatformWebReviewWithCodex$' -v ./internal/runner
```

[Browser acceptance and retained instance](session-instances/platform-web-review.html)
