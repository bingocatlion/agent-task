## ADDED Requirements

### Requirement: Workbench dispatch and human approval
The workbench SHALL allow an authorized Hub user to dispatch a selected Hub task to a bound Runner and trace the resulting run, instance and original task through review.

#### Scenario: Real Codex and two human decisions
- **WHEN** a user dispatches from the workbench and approves the workflow gate in the browser
- **THEN** the linked run succeeds, the original task enters review and the platform instance remains identifiable after exit
- **AND** a Hub reviewer can approve the original task in the browser and confirm its completed state
