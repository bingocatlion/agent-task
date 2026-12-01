## ADDED Requirements

### Requirement: Shared MUI shell and authentication semantics

The Mantis execution platform SHALL use the shared React and Material UI shell for supported migrated routes. Sessions, project authorization and external callbacks SHALL retain the existing server enforcement.

#### Scenario: Navigate from Hub to an authorized execution

- **WHEN** a signed-in user opens an authorized execution from a Hub task
- **THEN** Mantis SHALL retain the intended project and run and display the MUI execution page
- **AND** the page SHALL use authorized service responses for permitted actions

#### Scenario: Access is absent or revoked

- **WHEN** the current session is absent or project access is revoked
- **THEN** requests SHALL follow the existing login or denial behavior
- **AND** the page SHALL cease displaying data tied to the revoked project

### Requirement: Consistent interaction and accessibility

The Mantis execution surfaces SHALL use shared MUI controls, theme, feedback and accessible interaction patterns.

#### Scenario: Switch theme and navigate a confirmation using the keyboard

- **WHEN** a user changes theme or uses a keyboard to reach a write action
- **THEN** theme, focus order and accessible labels SHALL remain consistent
- **AND** existing confirmation rules SHALL apply.
