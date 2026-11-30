## ADDED Requirements

### Requirement: One-task LoopForge dispatch

A project-scoped Hub dispatcher SHALL reserve one eligible task using the Hub's normal lease policy and SHALL identify the target LoopForge project and workflow.

#### Scenario: Start an eligible Hub task

- **WHEN** an authorized dispatcher starts work with a new request ID
- **THEN** the Hub SHALL bind the request to one task and one lease attempt
- **AND** the dispatcher SHALL start a workflow using the original Hub task details

#### Scenario: Retry a dispatch request

- **WHEN** the dispatcher repeats a request ID with the same target
- **THEN** the Hub SHALL return the existing dispatch without authorizing a second upstream submission

### Requirement: Reconcile execution with the Hub

The Hub SHALL correlate each dispatch with its LoopForge run and retain a bounded summary of the terminal result.

#### Scenario: The Runner succeeds

- **WHEN** the linked run succeeds and the original Hub lease remains valid
- **THEN** the Hub SHALL record the run ID and result on the original task
- **AND** the task SHALL enter review pending a human verdict

#### Scenario: The run fails or is cancelled

- **WHEN** the linked run fails or is cancelled with a valid Hub lease
- **THEN** the Hub SHALL record the outcome and move the task to blocked

#### Scenario: The Hub lease is lost

- **WHEN** a result arrives after the original Hub lease expires or another attempt takes over
- **THEN** the Hub SHALL preserve the current task and reject the stale result
