## Why

Mantis already manages task assignment and human review. The next slice connects one eligible Hub task to an existing LoopForge workflow that runs on a Runner and brings execution evidence back to the Hub.

## What Changes

- Add a one-task CLI dispatch through the existing LoopForge run API.
- Persist the correlation between the Hub task attempt and the LoopForge run.
- Attach the run result to the original Hub task and transition successful execution to review.

## Capabilities

### New Capabilities

- `hub-runner-dispatch`: One-task Runner execution, safe polling resumption, and review handoff.

### Modified Capabilities

None.

## Impact

The standalone Mantis Hub needs an explicit schema upgrade through `mantis-hub init`. LoopForge continues to select the Runner from its existing execution configuration. The CLI uses a scoped Hub Agent token and a separate LoopForge personal access token.
