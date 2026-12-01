## ADDED Requirements

### Requirement: Route-by-route release with rollback

Each supported user-facing route SHALL have a migration record with role, actions, deep links, compatibility and acceptance evidence. A batch SHALL switch defaults only after its evidence is recorded.

#### Scenario: A user opens an existing bookmark after cutover

- **WHEN** an existing bookmark is opened after the default route changes
- **THEN** Mantis SHALL retain the referenced project and object
- **AND** the user SHALL receive the allowed MUI view or documented compatibility route

#### Scenario: A new route is rolled back during a run

- **WHEN** operations restore the prior UI build for an affected batch
- **THEN** the previous route SHALL read the same persisted tasks, runs, sessions and approvals
- **AND** no run SHALL be started again by the rollback

### Requirement: Retire old surfaces after verification

Mantis SHALL remove obsolete user-facing UI assets only after completing route coverage and compatibility review.

#### Scenario: Final migration switches the product entry

- **WHEN** the final migration batch becomes the default
- **THEN** each supported execution-page route SHALL reach the MUI implementation or its recorded compatibility redirect
- **AND** rollout SHALL retain required protocol callbacks and confirmed rollback artifacts
