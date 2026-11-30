## Context

LoopForge starts and reads runs via `POST /api/runs` and `GET /api/runs/{id}`. The run's authenticated actor and workflow settings determine the execution target. Run creation provides no idempotency contract to the caller.

## Decisions

- The CLI dispatches the next eligible task for one Hub project and an optional change filter. The Hub reserves its existing task lease and creates a dispatch record in the same transaction.
- The caller supplies a stable request ID and the target LoopForge instance, project and workflow. Only the initial reservation grants permission to submit the run. Repeating that request can resume status polling after a run ID has been linked. An unresolved submission requires operator investigation before retrying the work.
- SQLite records the LoopForge run ID against the Hub task ID, Agent and attempt. Polling renews the same lease. A mismatched run ID or stale lease cannot modify the current task attempt.
- A successful terminal run with an assigned Runner adds a bounded execution summary, records the run ID and moves the task to review atomically. A failed or cancelled run moves the task to blocked with evidence. Repeated terminal synchronization leaves task state intact.
- Run the acceptance through the real LoopForge API, workflow engine and Runner daemon. Use a native terminal script with deterministic output as the execution fixture.

## Scope

This slice uses operator-triggered dispatch. Automatic queue consumption, provider-model integration, cancellation propagation, and management UI changes follow separately.
