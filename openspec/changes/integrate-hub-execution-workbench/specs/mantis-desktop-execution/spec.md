## ADDED Requirements

### Requirement: Project scoped execution navigation

The desktop SHALL render Hub and execution in the main WebView. It SHALL derive execution project scope from Hub dispatch bindings and require the execution session to access that project.

#### Scenario: Switch active projects

- **WHEN** a user switches to a different Hub project
- **THEN** the workbench discards previous project state and loads only a matching execution project
- **AND** a project with no matching binding shows a configuration state

#### Scenario: Open a recorded run

- **WHEN** a user opens a run from a Hub dispatch receipt
- **THEN** the desktop checks the receipt's execution address, project and run ID
- **AND** the run links back to the original Hub task

### Requirement: Independent dispatch and approval identities

The desktop SHALL use the current project's write-capable Agent credential for Hub dispatch. It SHALL use the execution account credential for platform APIs and node approvals.

#### Scenario: Recover an interrupted dispatch

- **WHEN** the response to task dispatch is lost and the user reopens the desktop
- **THEN** the desktop reuses the original request ID, binding and Agent identity to recover the same run

#### Scenario: Review across services

- **WHEN** a Runner completes a Hub task and an authorized execution user approves its node
- **THEN** Hub reconciles the original task and its runtime evidence
- **AND** the Hub reviewer can approve the task and sync its tasks.md source
