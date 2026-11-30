## ADDED Requirements

### Requirement: OpenSpec project planning
The Hub SHALL import an OpenSpec change as a project plan with its goal and checklist. Imports SHALL preserve existing task state and reject divergent identities or dependencies.

#### Scenario: Import a change twice (US-01)
- **WHEN** the Owner imports the same valid checklist twice
- **THEN** the Hub exposes one plan and one task per checklist entry without replacing live leases or finished tasks

### Requirement: Atomic eligible task claims
The Hub SHALL allocate a lease atomically to the highest-ranked eligible task in the selected project. A task becomes eligible after its dependencies reach the project's configured threshold.

#### Scenario: Claim from separate agents (US-02)
- **WHEN** two authorized Agents request the next task at the same time
- **THEN** each successful request owns a distinct task, and a blocked prerequisite never yields a claim

### Requirement: Resumable leases
The Hub SHALL extend a valid lease on heartbeat or snapshot, recover expired work, and include persisted snapshots, notes and related documents on subsequent claims. The default lease SHALL be 30 minutes, with periodic recovery at no more than 60 seconds. An active stdio session SHALL renew leases on behalf of a connected client.

#### Scenario: Continue active work (US-03)
- **WHEN** a current claimant sends a heartbeat or saves a resumable snapshot
- **THEN** the lease is extended and a saved snapshot includes the next step

#### Scenario: Reclaim work after loss of connectivity (US-04, US-05)
- **WHEN** Agent A stops renewing and Agent B claims its expired task
- **THEN** the recovered task records a system note and B receives A's latest next step, notes and document metadata
- **AND** A's old lease fails with `LEASE_LOST`

### Requirement: Atomic handoff and asynchronous review
The Hub SHALL persist the handoff note and task transition atomically. An authorized reviewer SHALL approve or reject. An optional follow-on claim SHALL be safe to replay with the same request identifier.

#### Scenario: Submit a handoff (US-06)
- **WHEN** the claimant sends a note and submits a task for review
- **THEN** a task read returns the note and review state together

#### Scenario: Continue while review is pending (US-15)
- **WHEN** review unlocks dependencies and the Agent requests a follow-on claim
- **THEN** the Hub can return the downstream task immediately
- **AND** rejection returns the original task to todo with feedback and reserves it for the prior submitter for 60 minutes by default

### Requirement: Versioned shared documents
The Hub SHALL make project, change and task documents available to authorized readers and associate their metadata with relevant resume context.

#### Scenario: Recover a document on another machine (US-07)
- **WHEN** an authorized Agent uploads a file and a second Agent reads its version
- **THEN** the Hub returns the bytes and version independently of the upload machine's file paths

### Requirement: Web and desktop task supervision
The administration interface SHALL display project task status, activity history and Agent presence. It SHALL expose the current assignment, machine, model, last heartbeat and last access when known. Tauri SHALL package and start the local Hub with SQLite without an external service dependency.

#### Scenario: Observe task activity (US-08)
- **WHEN** a remotely connected Agent starts a task and saves a snapshot
- **THEN** the task board, Agent assignment and selected task timeline update from shared Hub state

### Requirement: Checklist writeback
The local OpenSpec client SHALL write pending approved task markers, preserve unrelated bytes, and acknowledge only after the source change succeeds.

#### Scenario: Synchronize an approved entry (US-09)
- **WHEN** a review approves an imported task and the local synchronization client processes it
- **THEN** the corresponding checkbox is checked without changing other lines
- **AND** a divergent source fingerprint leaves the file intact and the work pending

### Requirement: Shared rule distribution
Owners SHALL publish and bind versioned rules across projects. Agents SHALL retrieve the effective ordered rule set through MCP in their target format.

#### Scenario: Share and resolve pinned rules (US-10, US-11)
- **WHEN** two projects bind the same rule and one pins an older revision
- **THEN** Agents receive their project's resolved versions in AGENTS.md, CLAUDE.md or Cursor rule format

### Requirement: Scoped credentials and enrollment
The Hub SHALL issue project-scoped Agent tokens with read, write or admin access, usage visibility, expiration, rotation and revocation. Enrollment SHALL consume a one-time code and issue a unique identity and 30-day credential by default.

#### Scenario: Restrict and revoke a credential (US-12)
- **WHEN** a project A token calls a project B tool, or a read-only credential requests a mutation
- **THEN** it receives `FORBIDDEN`
- **AND** the next request after revocation is rejected with HTTP 401

#### Scenario: Enroll a new Agent (US-16)
- **WHEN** an Agent redeems a valid code
- **THEN** `whoami` returns the newly issued Agent identity and a second redemption is rejected
- **AND** its snapshots, notes and memories record that identity

### Requirement: Searchable memory and workspace backups
The Hub SHALL store accessible versioned memories and provide authorized search. The local client SHALL back up and restore supported Agent rule and auto-memory files, including from a different workspace using the original machine's backup identifier.

#### Scenario: Retrieve useful prior context (US-13)
- **WHEN** a second authorized Agent searches terms from a project memory
- **THEN** it receives the matching text and can't access the author's private Agent memory

#### Scenario: Restore a workspace file (US-14)
- **WHEN** an Owner restores a backup whose path already contains different contents
- **THEN** the original path stays intact and the restored content is placed in a conflict location
