## ADDED Requirements

### Requirement: Direct console registration
The standalone Hub SHALL register a project-scoped execution identity for a console holding a valid account credential without an execution-platform role.

#### Scenario: Independent registration and retry
- **WHEN** two stdio clients register using one account credential and different random nonces
- **THEN** each receives a distinct session identity in the configured project, and replay of the same nonce returns the original active issuance

### Requirement: Delegated parallel execution
The Hub SHALL permit one console session to create and claim two independent work items and preserve their individual results.

#### Scenario: One task completes while another is interrupted
- **WHEN** the session submits one item to review and saves a checkpoint for the second before its heartbeats stop
- **THEN** only the outstanding lease becomes eligible for recovery

### Requirement: Cross-host recovery
The Hub SHALL fence mutations from superseded leases and preserve the latest successful result.

#### Scenario: A second console continues on a different host
- **WHEN** the second session claims the expired task and restores the saved revision
- **THEN** its handoff is recorded on the original task, and late snapshot and handoff commands using the old lease are rejected
