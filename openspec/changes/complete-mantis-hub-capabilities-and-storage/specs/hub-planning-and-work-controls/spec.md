## ADDED Requirements

### Requirement: OpenSpec plan reconciliation

Hub SHALL preview and apply a versioned OpenSpec import with stable task keys and an atomic publication boundary. Workspaces SHALL confirm authorized checklist writeback with matching source and review versions.

#### Scenario: Repeat a reviewed change import

- **WHEN** an authorized planner applies the same validated import twice
- **THEN** Hub returns the original result and preserves task identifiers, notes and reviews

#### Scenario: Resume a segmented OpenSpec import

- **WHEN** an authorized planner resumes an interrupted upload using the same scoped file manifest, declares each file's digest and size, and previews after all files are present
- **THEN** Hub keeps staged files private, rejects mismatches, and publishes the complete import only after a matching preview ID, digest and explicitly supplied plan version are applied

#### Scenario: Review an import version conflict

- **WHEN** an Owner attempts to apply a stale or mismatched OpenSpec preview
- **THEN** Hub preserves the current plan and lets the Owner review the conflict record

#### Scenario: Detect local divergence before writeback

- **WHEN** the target checklist changes after an approved writeback is issued
- **THEN** the workspace records a conflict and Hub retains a pending item that includes a reviewable diff

#### Scenario: Review a checklist preview before applying it

- **WHEN** an Owner previews a matching checklist with approved pending tasks
- **THEN** the workspace returns line edits and before and after file digests without mutating the checklist or accepting any acknowledgement

#### Scenario: Reconcile a lost checklist confirmation

- **WHEN** an authorized workspace verifies the edited file and the confirmation response disconnects
- **THEN** its retry uses the same report key, file digest and inspected approval coordinates and Hub returns the original result

### Requirement: Revisioned task editing and dependencies

Hub SHALL allow authorized single task and atomic batch creation with stable request identifiers. Hub SHALL reject stale metadata edits, enforce project-local acyclic dependencies, and restrict manual status changes to authorized todo and blocked transitions.

#### Scenario: Batch references form a cycle

- **WHEN** a worker submits a batch whose new tasks depend on each other cyclically
- **THEN** Hub rejects the command and publishes no task, dependency, event or success receipt from that batch

#### Scenario: Replay a committed creation after losing its response

- **WHEN** a client resends the same creation request ID and input after losing the first response
- **THEN** Hub returns the original task identifiers without emitting duplicate creation events

#### Scenario: Reimport an overridden source dependency

- **WHEN** an approved writer removes an imported dependency from the effective graph and the original checklist is reimported
- **THEN** Hub preserves both the source dependency record and its manual override

#### Scenario: Approve a task with no checklist source

- **WHEN** an authorized reviewer approves a manually created task attached to an existing plan
- **THEN** the task becomes done and no checklist writeback is enqueued

### Requirement: Lease recovery and atomic handoff

Hub SHALL give an eligible task to at most one active lease holder and require the active lease generation for renewal and handoff. Hub SHALL store status, proof and handoff note in one command result.

#### Scenario: Transfer an expired task to a second machine

- **WHEN** a first Agent stops renewing and a second authorized Agent claims after expiry
- **THEN** the second Agent receives the latest authorized snapshot and handoff context, and the first generation can no longer commit

#### Scenario: Recover a live lease in the same Agent session family

- **WHEN** the holder presents an authorized recovery credential to resume its task
- **THEN** Hub replaces the lease generation and preserves the task attempt and linked Runner run

#### Scenario: Filter a conditional queue request

- **WHEN** an Agent requests work for a project with multiple required labels
- **THEN** Hub matches every label and checks routing, prerequisites and active execution before applying candidate priority

#### Scenario: Renew while committing progress

- **WHEN** a holder appends a progress note or submits a heartbeat with progress under the current lease
- **THEN** the note or throttled progress result and renewal commit under one lease check, and an expired or superseded lease cannot publish progress

#### Scenario: Inspect and recover an owned task in a new session

- **WHEN** an Agent reads its identity and requests recovery for its current lease generation
- **THEN** Hub reports its task and rule references without returning the current claim credential, and only a short-lived ticket can rotate the lease

#### Scenario: Retry a release after another worker claims the task

- **WHEN** an authorized release is replayed with the same request after the task has a successor
- **THEN** Hub returns the recorded release result and leaves the successor's lease intact

#### Scenario: Reject a manual transition during a Runner execution

- **WHEN** an Owner or recovered Agent tries to release or hand off an attempt that still has unresolved external work
- **THEN** Hub retains the running attempt and requires reconciliation of the existing dispatch

### Requirement: Independent review and Runner correlation

Hub SHALL permit authorized human review of the current submission revision. Hub SHALL correlate dispatch and completion using the original task and a stable dispatch key.

#### Scenario: Continue after submission and apply rework priority

- **WHEN** a worker hands off to review and requests more work, then an authorized human requests changes
- **THEN** the worker can continue independently of review, the original task has its explicit return window and feedback, and affected downstream holders receive a notice

#### Scenario: Review multiple submissions with project-scoped credentials

- **WHEN** a separately authorized human Reviewer submits one current and one stale decision in the same project
- **THEN** Hub commits the current item independently, reports the stale item as a conflict, and keeps the original acknowledgement available for a retry

#### Scenario: Reconcile a late Runner completion

- **WHEN** a dispatch response times out and the original Runner reports a result using the same dispatch key
- **THEN** Hub records the evidence once against the original task and applies its review policy
