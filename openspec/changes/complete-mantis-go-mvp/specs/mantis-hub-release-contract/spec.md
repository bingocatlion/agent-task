## ADDED Requirements

### Requirement: Release evidence for the task lifecycle

The MVP SHALL retain the 16 task collaboration scenarios in the product plan and SHALL distinguish production clock simulation from short real-process acceptance.

#### Scenario: Two agents race for the last eligible task

- **WHEN** two separately authenticated agents simultaneously request the only eligible task
- **THEN** only one agent SHALL receive an effective lease
- **AND** after expiration the successor SHALL receive the last snapshot and the previous holder SHALL be fenced

#### Scenario: A claimant hands work back

- **WHEN** a claimant submits a valid handoff with a repeated request ID
- **THEN** Hub SHALL preserve a single committed handoff and its notes
- **AND** retry SHALL return a stable receipt without acquiring additional work

#### Scenario: Identity and knowledge remain scoped

- **WHEN** a project agent accesses rules, documents, memory, backups or events
- **THEN** Hub SHALL apply its current project and resource authorization
- **AND** a revoked token or already-used enrollment code SHALL be rejected

### Requirement: Review version and working-copy writeback

Hub SHALL bind approval to the current submission revision and actor permissions. A workspace client SHALL acknowledge a writeback only after verifying and updating the intended source entry.

#### Scenario: A stale review or self-review is attempted

- **WHEN** a stale submission revision or an execution principal is sent for review
- **THEN** Hub SHALL reject the review and preserve the current review round

#### Scenario: Current review is approved and synchronization is retried

- **WHEN** an independent reviewer approves and a workspace client repeats synchronization after a lost acknowledgement
- **THEN** the approved checkbox SHALL be changed once and the retry SHALL confirm the same change

#### Scenario: The source file is in conflict

- **WHEN** the source task cannot be matched uniquely or the text fingerprint no longer matches
- **THEN** synchronization SHALL keep the source file intact
- **AND** the task SHALL show its review result and a distinct synchronization conflict
