## ADDED Requirements

### Requirement: Engine-specific implementations with equal semantics

Hub SHALL support SQLite, PostgreSQL, MongoDB and ScyllaDB through one authority selected per instance and a shared contract. Each claimed production topology MUST satisfy applicable fault and compatibility checks.

#### Scenario: Launch a supported team topology

- **WHEN** a team enables the verified PostgreSQL or MongoDB adapter with a supported topology
- **THEN** migration status is checked and multiple Hub processes satisfy the same command and access invariants

#### Scenario: Interrupt a Scylla staging operation

- **WHEN** Scylla staged objects are written but the authoritative LWT head does not advance
- **THEN** task status, events and receipts stay at the published revision and staged objects are eligible for safe later cleanup

### Requirement: Audited migration and managed startup

Each engine SHALL use ordered versions and checksums for schema migrations, and record lock ownership, attempt status and completion. Hub SHALL become ready only after all required schema and topology checks pass.

#### Scenario: Detect changed migration history at startup

- **WHEN** Hub finds an applied migration with a different checksum or unsupported future version
- **THEN** startup provides a diagnostic and execution remains unready

#### Scenario: Resume an interrupted migration phase

- **WHEN** an earlier process applied a database operation without finishing the ledger state
- **THEN** the next authorized migrator verifies the actual structure and resumes or halts with a recoverable error as appropriate

### Requirement: Controlled migration and restoration

Hub SHALL preserve domain identifiers, versions, authorization, idempotency, external links and event positions when exporting and activating a verified target. An activation SHALL fence writes to the frozen source.

#### Scenario: Freeze a drained SQLite source before preparing the target

- **WHEN** the operator freezes a source with a drained lease and dispatch queue and the expected epoch
- **THEN** the write fence and source epoch commit together, existing processes cannot mutate protected rows, and a verified backup carries that same frozen epoch

#### Scenario: Stage a PostgreSQL target from a verified SQLite image

- **WHEN** an operator stages a verified frozen source in an initialized PostgreSQL database with no tenant data
- **THEN** the import and its write fence commit together, retries use the same source coordinates, and incomplete mappings remain visible without activating the staged application

#### Scenario: Switch from SQLite to another verified engine

- **WHEN** the operator freezes the source, verifies the target manifest and activates the target epoch
- **THEN** the target becomes the only writer and old instances cannot renew, dispatch or mutate the source

#### Scenario: Stage a PostgreSQL target from a verified ScyllaDB archive

- **WHEN** the operator stages an authenticated ScyllaDB archive into an initialized PostgreSQL database with no tenant data
- **THEN** business rows, the source-specific receipt and database write fences commit together
- **AND** retries return the same receipt and unfinished record conversions remain visible for activation

#### Scenario: Verify a PostgreSQL destination before sealing a MongoDB source

- **WHEN** the original Owner checks a staged PostgreSQL destination against its authenticated, frozen MongoDB backup
- **THEN** the check binds the original source collection, epoch, manifest and destination ID and compares the authenticated projection to the staged rows and report
- **AND** incomplete mappings, copied-data drift or a changed source cause rejection while both write fences remain in effect

#### Scenario: Seal a MongoDB source for one verified PostgreSQL target

- **WHEN** the original Owner requests sealing for a verified complete destination and its authenticated frozen backup
- **THEN** the source revalidates the backup in the transaction that advances the write admission epoch and records the destination ID and manifest
- **AND** exact replay returns the persisted seal, and a competing target or subsequent thaw is rejected
- **AND** restored copies retain the sealed write admission state and cannot provide a seal as the original source

#### Scenario: Activate only the PostgreSQL destination bound by the MongoDB seal

- **WHEN** the original Owner requests activation for the frozen backup and the PostgreSQL target bound by the live MongoDB source seal
- **THEN** the target verifies its original database identity, seal and mapped rows and atomically records the activation and removes its write fences
- **AND** an exact retry returns the original activation while mismatches or a failed commit preserve the existing authority
- **AND** an isolated native restore preserves the receipt, obtains a new database identity and stays fenced

#### Scenario: Preserve the last MongoDB lease observation when moving a project

- **WHEN** a frozen MongoDB project has a recorded lease clock observation
- **THEN** PostgreSQL preserves the exact timestamp under the original tenant and project
- **AND** a target database clock earlier than any imported observation prevents both source sealing and target activation
- **AND** successful activation uses the existing PostgreSQL lease contract with the original Agent authority

#### Scenario: Preserve revoked and reissued MongoDB project credentials across activation

- **WHEN** a frozen MongoDB tenant has a project grant that was revoked and restored and credentials issued before and after that change
- **THEN** PostgreSQL stores the source grant epoch and the epoch at issuance for each affected credential under the original tenant and identity
- **AND** readiness and activation reject source epoch drift even when the staged row count is unchanged
- **AND** after activation a revoked credential remains invalid and an active credential retains its original project scope
- **AND** augmenting an older stage with the same authenticated backup records both sets of epochs and updates the staging receipt atomically

#### Scenario: Transfer protected MongoDB document history with original write receipts

- **WHEN** a frozen MongoDB backup contains protected project, change or task document revisions
- **THEN** PostgreSQL authenticates the source content keys and preserves version, scope, author, time, media type and body using destination encryption
- **AND** staging or augmenting copies document history, destination key registrations and original write receipts atomically
- **AND** readiness and activation reject drift in document metadata or content even when the number of revisions is unchanged
- **AND** original authorized callers can read historical versions and replay matching write receipts without creating revisions or events

#### Scenario: Transfer MongoDB memory revisions and deletion boundaries

- **WHEN** a frozen MongoDB backup includes project, task, Agent or retained file memory revisions
- **THEN** the projection verifies the authoritative heads, revision histories and deletion boundaries and encrypts the retained data with the PostgreSQL content key
- **AND** staging copies ordinary memory write and delete receipts and rebuilds only current visible shared search entries
- **AND** readiness and activation reject mismatched content, deletion boundaries or derived search entries
- **AND** authorized callers retain their original scope and replay behavior, and retired revisions remain hidden

#### Scenario: Transfer MongoDB workspace file sync history

- **WHEN** a frozen MongoDB tenant has workspace file sync receipts, protected conflict candidates or file revision pins
- **THEN** PostgreSQL preserves the original request fingerprints, conflict states, revision links, pin coordinates and pin provenance
- **AND** the target keeps a pruned base version number without creating a missing revision
- **AND** readiness and activation compare the encrypted candidates and pin records against the authenticated source
- **AND** the original Owner can replay a matching request, resolve a pending conflict and keep pinned file revisions out of retention until the pin is removed

#### Scenario: Replay a completed MongoDB knowledge retention request after cutover

- **WHEN** a frozen MongoDB backup contains completed project knowledge retention receipts
- **THEN** PostgreSQL verifies the project and preserves the original request fingerprint and deletion counts during staging
- **AND** augmenting an older stage with protected content authenticates the source content keys, then writes the receipts and updates the stage report atomically
- **AND** readiness and activation reject altered receipt contents even when the row count is unchanged
- **AND** the authorized Owner replays the original result without deleting newly eligible data or creating another event
- **AND** an unfinished source retention batch blocks freezing and backup until it completes

#### Scenario: Transfer MongoDB legacy rule history and project bindings

- **WHEN** a frozen MongoDB backup contains legacy rule versions and project bindings
- **THEN** the projection verifies contiguous versions, publication heads and binding references
- **AND** PostgreSQL stages the original rule bytes, revision provenance and project priorities, preserving pinned versions and following bindings
- **AND** augmenting an older stage writes history, bindings and the stage report atomically from the same authenticated backup
- **AND** readiness and activation reject modified rule bodies or bindings even when row counts are unchanged
- **AND** original authorized callers can resolve their rules and a new revision affects only following bindings

#### Scenario: Transfer MongoDB versioned rule sets and workspace confirmations

- **WHEN** a frozen MongoDB tenant has modern rule sets or rule workspace state
- **THEN** the projection verifies draft history, publication receipts, frozen file references, scoped policies and credential delegation
- **AND** PostgreSQL preserves unpublished drafts, published defaults, pinned or following bindings and overrides
- **AND** workspace state, confirmation history and project events agree, and a matching retry replays the original confirmation without emitting another event
- **AND** staging is atomic and readiness and activation reject changes to the projected rows
- **AND** new publications and delegated edits continue under the carried scope and authorization

#### Scenario: Transfer MongoDB repository observations and branch access

- **WHEN** a frozen MongoDB backup contains branch inventories, repository access policies or their command receipts
- **THEN** PostgreSQL stages the current branch heads, default branch, observation time and project-scoped branch grants
- **AND** staging preserves completed request receipts atomically with the repository rows and verifies the carried data before sealing and activation
- **AND** the Owner can replay superseded observations and policies without changing active grants, observing another version or emitting an event
- **AND** restricted agents continue to see only their permitted branches and cannot update the policy

#### Scenario: Preserve MongoDB Agent identity and heartbeat metadata

- **WHEN** a frozen MongoDB backup has Agent presence metadata
- **THEN** PostgreSQL preserves machine and model labels and any observed heartbeat timestamp
- **AND** identity metadata without a previous heartbeat leaves the Agent offline and exposes no synthetic heartbeat
- **AND** augmenting a stage uses the same authenticated backup and retains the staged write fences

#### Scenario: Transfer MongoDB OpenSpec drafts and earlier publications

- **WHEN** the authenticated MongoDB backup contains staged files, previews or publication results
- **THEN** PostgreSQL preserves the original project and change, stage and preview IDs, expected plan version, manifest fingerprint, and publication result
- **AND** the stage imports authenticated documents and uploaded file parts under the destination content key and retains any completed stage reference
- **AND** augmenting an older stage is atomic, and readiness and activation reject metadata or decrypted content drift
- **AND** after activation the Owner can continue a partial upload or replay a published preview without duplicating tasks, documents or events

#### Scenario: Preserve MongoDB repository graphs, branch pointers and publication receipts

- **WHEN** the authenticated frozen MongoDB backup contains repository graph objects, builds, branch pointers or publication receipts
- **THEN** the projection verifies the original repository, commit, profile, build, branch and source key relationships
- **AND** PostgreSQL stages encrypted destination objects with the original snapshot IDs, current pointers and request receipts, and removes newly staged objects after a known rollback
- **AND** readiness and activation verify the target references, decrypted content and counts against the authenticated source
- **AND** authorized callers retain their default, branch and commit query scope, and publication replay preserves the original result and project cursor

#### Scenario: Transfer OpenSpec import conflict diagnostics and review provenance

- **WHEN** an authenticated source contains pending or reviewed OpenSpec import conflicts
- **THEN** the destination preserves the original IDs, project, change, diagnostic and review provenance and seals the body under its own content key
- **AND** augmentation is atomic and readiness and activation reject changed ciphertext or review metadata
- **AND** the original Owner can list pending conflicts and a new observation of a reviewed conflict reopens its original record
- **AND** PostgreSQL and SQLite can read their older diagnostic rows and preserve protection when moving records between those engines

#### Scenario: Seal a ScyllaDB source for a single staged destination

- **WHEN** an operator supplies the active freeze and a verified staged target for the current ScyllaDB archive
- **THEN** the source atomically replaces the thawable freeze with an exclusive target binding and rejects old thaw tokens
- **AND** an exact retry returns the same seal while a competing target is rejected
- **AND** the staged destination requires that seal before accepting writes

#### Scenario: Activate a PostgreSQL target with the live ScyllaDB seal

- **WHEN** the original Owner requests activation with the exact tenant, freeze operation, original generation and target ID
- **THEN** the operator command reads the seal from the configured live source and the target matches the staged archive, source root and target identity
- **AND** the target records the seal and releases its write fences in one transaction while the source stays sealed
- **AND** a mismatch preserves target fences, and a retry of a recorded activation returns its original receipt

#### Scenario: Preserve submission credential provenance and rework eligibility

- **WHEN** the ScyllaDB archive carries provenance for a task submission or rework preference
- **THEN** the target retains the tenant-scoped token identity, original submission revision and any preference deadline
- **AND** rework priority is enforced only while the original Agent holds a currently eligible credential for that task
- **AND** public receipts omit credential values and digests

#### Scenario: Carry a ScyllaDB recovery ticket across cutover

- **WHEN** the target receives a verified source recovery ticket
- **THEN** the ticket remains bound to its original Agent, task, grant epoch, expiry and lease generation
- **AND** a consumed ticket replays its original result while the recovered lease remains current
- **AND** revoking the grant or disabling the Agent permanently invalidates the imported ticket

#### Scenario: Recover after the target accepts writes

- **WHEN** an operator elects to return to the original engine after target writes
- **THEN** the recovery uses verified reverse transfer and preservation of target effects before reactivating the source
