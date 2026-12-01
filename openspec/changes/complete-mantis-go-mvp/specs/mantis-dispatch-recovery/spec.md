## ADDED Requirements

### Requirement: Authorized execution bindings

The Hub SHALL require an enabled binding between the Hub project, execution instance, authorized project, workflow and target before sending a dispatch. Credentials SHALL be resolved on the server.

#### Scenario: Unauthorized workflow or execution target is submitted

- **WHEN** the requested workflow or target is outside the enabled project binding
- **THEN** Hub SHALL refuse to create a platform run
- **AND** the denied action SHALL be auditable

### Requirement: Durable idempotent creation and reconciliation

Mantis SHALL bind each logical dispatch to a durable key, immutable input digest, task attempt and a queryable run association. A repeated key with changed input SHALL fail.

#### Scenario: Platform accepted the run but acknowledgement was lost

- **WHEN** the platform commits a run and the dispatcher crashes before the Hub links it
- **THEN** reconciliation after restart SHALL find and link the original run
- **AND** retrying the same request SHALL not start a second run

#### Scenario: Dispatch state cannot be confirmed

- **WHEN** the dispatcher cannot establish whether the old run was created or terminated
- **THEN** the dispatch SHALL stay unresolved with a visible reconciliation action
- **AND** task reassignment SHALL not create an overlapping run

### Requirement: Cancellation and terminal fencing

Mantis SHALL separate a cancellation request from a confirmed terminal cancellation and SHALL only apply terminal updates to the task under the original valid execution authority.

#### Scenario: Old result arrives after authority is lost

- **WHEN** a prior attempt returns a terminal result after the lease or applicable authorization is lost
- **THEN** Mantis SHALL preserve reconciliation evidence
- **AND** the result SHALL not change the current task or approval

#### Scenario: Operator enables automatic dispatch

- **WHEN** an authorized operator enables automatic dispatch for a bound project after its recovery controls are verified
- **THEN** the dispatcher SHALL use the same authorization, uniqueness and reconciliation rules as manual dispatch
- **AND** disabled projects SHALL remain manual
