# Mantis Hub → LoopForge Runner

Mantis can dispatch one eligible Hub task to an existing LoopForge workflow. The Hub tracks the task and review state. LoopForge schedules the workflow on its configured Runner and remains the source for detailed run logs.

## Run one task

Set up a LoopForge project and workflow for the personal access token used below. Share the Runner with the LoopForge project and select it in that project’s execution settings. The Hub dispatcher uses an Agent token with write access to the Hub project.

For a Hub database from Phase 1, stop the Hub and run `mantis-hub init -db /path/to/mantis.db` before restarting it. The explicit migration adds the dispatch records and preserves existing tasks.

Set `MANTIS_TOKEN` to the Hub Agent token and `MANTIS_LOOPFORGE_TOKEN` to the LoopForge personal access token in the CLI environment.

```sh
mantis-hub dispatch \
  -url http://127.0.0.1:7420 \
  -project demo -change add-search \
  -loopforge-url https://loopforge.example \
  -loopforge-project platform-demo -workflow build-and-test \
  -request-id demo-search-1
```

The command reserves the next eligible task in the selected project and optional change. It submits the title, task ID, attempt and request ID as workflow input. When the assigned Runner succeeds, the Hub adds a note with the run ID, Runner ID and bounded node output to the original task. The existing review flow handles the human verdict and any OpenSpec writeback.

Use the same request ID and target values to resume polling if you close the command or its timeout elapses. The command can poll the existing run while the original Hub lease is still valid. Each successful round of polling renews that lease. A completed request returns its recorded receipt. Failed or cancelled runs attach their outcome and move the task to blocked. If submission has no recorded run ID, inspect the LoopForge runs using the request ID in the run input before taking further action. The CLI does not repeat the upstream start request.

## Hub endpoints

Both endpoints require the original Agent identity and a project-scoped write token.

| Endpoint | JSON input | Effect |
| --- | --- | --- |
| `POST /api/hub/v1/dispatches/reserve` | `project`, optional `change`, `request_id`, `base_url`, `platform_project`, `workflow_id` | Claims one eligible task and records the dispatch. Returns `task_id`, `attempt`, `title`, `status`, optional `run_id` and `start`. Only the initial reservation returns `start: true`. Returns `null` when no task is available. |
| `POST /api/hub/v1/dispatches/update` | `project`, `request_id`, `status`, `run_id` except on `unresolved`, optional `result` | Links or renews a `running` run, or records `succeeded`, `failed`, `cancelled` or `unresolved`. Returns `LEASE_LOST` when a live update refers to an expired or superseded attempt. |

## Repeat the integration acceptance

Build the upstream web assets when developing from a fresh checkout. The Go control-plane handler embeds those assets at compile time.

```sh
npm --prefix chatbot ci --include=dev --no-audit --no-fund
npm --prefix chatbot run build
bin_dir="$(mktemp -d)"
(cd mantis && go build -o "$bin_dir/mantis-hub" ./cmd/mantis-hub)
MANTIS_HUB_BIN="$bin_dir/mantis-hub" go test ./internal/runner \
  -run '^TestMantisHubDispatchThroughRunner$' -count=1 -v
```

The acceptance uses a temporary LoopForge control-plane store, the real Runner daemon with a native terminal workflow, and a separate Mantis Hub process. It verifies one upstream execution, a repeatable dispatch receipt, execution evidence on the original Hub task, and the transition to review.
