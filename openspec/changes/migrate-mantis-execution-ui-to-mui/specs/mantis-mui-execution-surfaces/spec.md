## ADDED Requirements

### Requirement: Execution and approval parity

The migrated MUI execution surfaces SHALL preserve supported run controls, node approvals, logs, artifacts and project settings.

#### Scenario: Resume a disconnected run view

- **WHEN** a user reloads or reconnects to an in-progress run
- **THEN** the view SHALL recover current state and authorized logs
- **AND** reconnecting SHALL not duplicate a write or execution

#### Scenario: Review execution and Hub actions

- **WHEN** the user views Hub review alongside an execution human gate
- **THEN** each action SHALL display its own status and applicable authority
- **AND** an action at one layer SHALL not silently approve the other

### Requirement: LOOP and chat workbench parity

MUI pages SHALL provide the existing supported workflow editing and conversation operations using the same persisted run and session objects.

#### Scenario: Edit and publish an existing LOOP

- **WHEN** an authorized editor saves, validates and publishes an existing workflow
- **THEN** node settings and dependencies SHALL preserve their meaning
- **AND** the published revision SHALL be available for a real execution

#### Scenario: Continue a live conversation

- **WHEN** a conversation receives streamed messages, tool updates or an artifact across navigation or reconnect
- **THEN** the MUI page SHALL recover the session and accessible artifacts
- **AND** actor identity, model selection and approval state SHALL remain consistent

### Requirement: Project and platform operations parity

Supported settings and management actions SHALL be available on migrated MUI routes and SHALL retain their existing role and feature checks.

#### Scenario: A project member and administrator open management

- **WHEN** actors with different roles open the migrated settings pages
- **THEN** each actor SHALL see and perform only permitted project or platform actions
- **AND** protected credentials SHALL not be exposed by form, log or route behavior
