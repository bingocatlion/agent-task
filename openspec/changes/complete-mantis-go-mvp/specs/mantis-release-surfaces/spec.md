## ADDED Requirements

### Requirement: Mantis product identity and local installation

Mantis SHALL expose the Hub and execution platform under the Mantis product identity and SHALL keep installed callers compatible with existing CLI and API entry points. The desktop installation SHALL start the local Hub on demand and preserve its data directory on restart.

#### Scenario: First install and restart

- **WHEN** a user starts a newly installed macOS desktop package on a supported host
- **THEN** the Hub SHALL start, create or migrate SQLite, and open the management console
- **AND** projects and credentials SHALL remain available after a normal restart

#### Scenario: Upstream and compatibility identity

- **WHEN** contributors or users inspect a published package and its documentation
- **THEN** the product SHALL identify itself as Mantis
- **AND** the release SHALL preserve upstream attribution and the existing callable interface names

### Requirement: Project operations and execution visibility

The Mantis workbench SHALL show project task state, review state, sync state, associated execution and permitted actions without granting access beyond the current project authorization.

#### Scenario: Inspect a dispatched task

- **WHEN** an authorized operator opens an existing task with an associated run
- **THEN** the workbench SHALL show the run reference, status, result and applicable next action
- **AND** an unresolved submission SHALL display a reconciliation state rather than success

#### Scenario: Actor loses project access

- **WHEN** an actor loses project access
- **THEN** subsequent queries and actions for that project SHALL be denied
- **AND** the interface SHALL stop serving the restricted task evidence
