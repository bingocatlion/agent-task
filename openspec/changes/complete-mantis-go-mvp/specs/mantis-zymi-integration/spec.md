## ADDED Requirements

### Requirement: Project-scoped external HTTP adapter

ZYMI SHALL enforce current local project permissions on every external operation. The server SHALL resolve addresses and credential references from an enabled organization and project mapping to the configured Mantis execution instance, project, workflow and Runner. If Hub collaboration is enabled, the mapping SHALL include the Hub instance and project.

#### Scenario: Authorized test project initiates a workflow

- **WHEN** an authorized ZYMI user requests an enabled workflow for a fixed candidate revision
- **THEN** ZYMI SHALL associate the Mantis run with its existing project task
- **AND** a repeated request SHALL reuse the associated operation or report that reconciliation is pending

#### Scenario: Timeout while starting an approved Web candidate

- **GIVEN** the server has persisted the approved repository, commit SHA, artifact SHA-256, mapping version and dispatch key against the local task
- **WHEN** the platform response is lost after a dispatch request
- **THEN** ZYMI SHALL reconcile the persisted key within the mapped execution project and associate the exact returned run
- **AND** retrying the same operation SHALL reuse the frozen inputs and dispatch key
- **AND** a replay with different candidate inputs SHALL be rejected as a conflict

#### Scenario: Cross-project artifact request

- **WHEN** a caller requests another project's run or artifact through the adapter
- **THEN** the adapter SHALL deny access without exposing the restricted evidence

#### Scenario: Access to a previously associated artifact is revoked

- **WHEN** an authenticated caller loses local project read access after a run has been associated
- **THEN** ZYMI SHALL deny subsequent run and artifact reads through the integration
- **AND** the integration SHALL only resolve artifacts that belong to the authorized run and local project

### Requirement: Independent test and workflow outcomes

ZYMI SHALL preserve separate workflow status, executed test verdict and formal acceptance. The reference to evidence SHALL identify the run and candidate revision.

#### Scenario: Workflow succeeds and formal test fails

- **WHEN** the Mantis run succeeds but a ZYMI Runner test fails for the associated candidate
- **THEN** the project SHALL show the successful workflow and failed test independently
- **AND** it SHALL preserve the failed test evidence without automatically signing off the candidate
