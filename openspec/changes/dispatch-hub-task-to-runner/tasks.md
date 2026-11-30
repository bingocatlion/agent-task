## 1. Contract

- [x] 1.1 Define the one-task Runner dispatch and review-handoff requirements.

## 2. Implementation

- [x] 2.1 Reserve the Hub task and persist the run association across retries and restarts.
- [x] 2.2 Start the configured LoopForge workflow and reconcile the result from the CLI.
- [x] 2.3 Apply successful execution evidence to the original task and fence stale or failed runs.

## 3. Acceptance

- [x] 3.1 Execute a native script through the real LoopForge Runner and check the original Hub task reaches review.
- [x] 3.2 Verify dispatch replay, stale lease fencing and schema upgrade behavior.
- [x] 3.3 Record the acceptance and validate the OpenSpec change.
