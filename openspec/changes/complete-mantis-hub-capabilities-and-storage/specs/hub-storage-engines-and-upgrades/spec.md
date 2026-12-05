## ADDED Requirements

### Requirement: Engine-specific implementations with equal semantics

Hub SHALL support SQLite, PostgreSQL, MongoDB and ScyllaDB through one authority selected per instance and a shared contract. Each claimed production topology MUST satisfy applicable fault and compatibility checks.

#### Scenario: Launch a supported team topology

- **WHEN** a team enables the verified PostgreSQL or MongoDB adapter with a supported topology
- **THEN** migration status is checked and multiple Hub processes satisfy the same command and access invariants

#### Scenario: Report MongoDB unavailability and reconcile an interrupted write

- **WHEN** the MongoDB primary cannot be reached within the configured server selection budget before starting a mutation
- **THEN** Hub returns HTTP 503 with `STORAGE_UNAVAILABLE` and conveys no successful result
- **AND** a write retried after quorum returns with the original request ID can commit once and replay across Hub instances
- **AND** when the backend has attempted a keyed commit whose result is unknown, Hub returns `COMMIT_UNKNOWN` for reconciliation with the original ID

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

#### Scenario: Freeze the original PostgreSQL writer for a MongoDB return

- **WHEN** the PostgreSQL tenant Owner requests a MongoDB return freeze with the original activated target ID, operation ID and current authority epoch
- **THEN** PostgreSQL verifies the direction and original MongoDB seal, checks that leases, Runner work and pending retention are drained, and records the next epoch with the business write fences
- **AND** an exact retry returns the same receipt, and stale epochs, wrong directions and isolated copies cannot change the original write authority
- **AND** native backup and restore preserve the frozen receipt and the copy stays fenced under a new target ID
- **AND** an authorized abort before return sealing restores writes only on the original PostgreSQL database and advances its epoch again

#### Scenario: Verify the frozen PostgreSQL source for a MongoDB return

- **WHEN** the original PostgreSQL Owner inspects the return source with the expected tenant, original target, operation and frozen epoch
- **THEN** the source audits its SQL schema and fences and computes a versioned digest of the forward seal, frozen receipt and business rows from one consistent read snapshot
- **AND** it verifies referenced graph objects and their registered keys, and reports relation counts and the digest without returning business records or credentials
- **AND** the same source state yields the same digest regardless of session output settings, while a mismatched expected digest, restored copy, canceled operation or wrong epoch is rejected

#### Scenario: Reserve an empty MongoDB destination for the frozen PostgreSQL source

- **WHEN** the original PostgreSQL Owner supplies its frozen epoch and verified digest and selects an empty, audited MongoDB database for the return
- **THEN** the destination stores the source coordinates and its own collection identity, with write admission fenced in the same transaction while PostgreSQL remains frozen
- **AND** exact replay returns the reservation, while a different source, a populated database, the original sealed MongoDB database or a restored target copy cannot claim it
- **AND** the destination blocks normal tenant bootstrap while reserved, including after native restore or source abort

#### Scenario: Stage core project and task data in the reserved MongoDB destination

- **WHEN** the original PostgreSQL Owner supplies the verified frozen source digest and the original reserved MongoDB target ID
- **THEN** both databases retain their write fences while the target stages projects, repository bindings, plans, tasks, dependencies and events in one transaction with its receipt
- **AND** the projection preserves public IDs, checklist fingerprints, task state and version, effective queue order, dependency provenance, exact plan update timestamps and project event cursors
- **AND** exact replay compares the stored content to the same source projection, and target drift, a failed insert or a restored target copy cannot publish a successful receipt
- **AND** the receipt lists remaining relations and fields awaiting mapping before this destination can acquire write authority

#### Scenario: Stage PostgreSQL return identity and credential authority

- **WHEN** the Owner stages authority into the original frozen MongoDB target after staging its projects, with the same verified PostgreSQL source and epoch
- **THEN** the original Owner, Agent identities, grants and credentials are imported in one transaction with their states, scopes, channels and resource permissions
- **AND** existing MongoDB credential and grant epochs are preserved and credentials issued on PostgreSQL bind to the corresponding current grant
- **AND** credential expiration, revocation, use and heartbeat timestamps retain their source precision, and MongoDB clock comparisons preserve their boundaries at millisecond ticks
- **AND** revoked credentials remain rejected, target drift prevents exact replay, and the target and any restored copy remain fenced

#### Scenario: Stage current PostgreSQL review provenance and pending checklist writes

- **WHEN** the original Owner stages reviews after authority into the original reserved destination with the same frozen source digest and epoch
- **THEN** the destination stages each proven current submission and rework preference using the original credential and revision, and records pending writebacks with the original task, checklist key, fingerprint and approved revision
- **AND** the PostgreSQL writer records the original credential in the same transaction as a successful Runner submission
- **AND** older Runner submissions require a complete claim and submission sequence, the original success event and the matching settled dispatch credential
- **AND** a failed Runner attempt without a review submission retains its failure state and creates no review provenance
- **AND** the task updates, pending writeback intents and stage receipt commit atomically while both databases remain frozen
- **AND** an exact replay verifies persisted records, and prior core staging can still verify its own projection
- **AND** the rework deadline retains its original timestamp and millisecond-clock boundary, and unverifiable or historical provenance remains explicitly deferred

#### Scenario: Stage PostgreSQL task timeline and checkpoint history

- **WHEN** the original Owner stages task history after reviews from the same frozen PostgreSQL snapshot into the original reserved MongoDB destination
- **THEN** it preserves chronological notes, the latest checkpoint and the contiguous checkpoint revisions with their original authors and payloads
- **AND** project events, task notes and both the current and immutable checkpoint timestamps retain their source precision while their BSON dates remain queryable
- **AND** the task rows, immutable checkpoint rows and stage receipt commit atomically
- **AND** exact replay verifies payloads and timestamp precision, prior stage receipts remain replayable, and the target and restored copies remain fenced

#### Scenario: Stage protected PostgreSQL document revisions and original write receipts

- **WHEN** the original Owner stages documents after task history with the verified PostgreSQL source and the reserved MongoDB target's content keyring
- **THEN** the destination preserves project, change and task scope, consecutive revisions, authors and content, and it seals the revisions with its own key
- **AND** the document rows, target key tags and original receipt bytes commit atomically, including the full receipt timestamp used for replay
- **AND** an exact replay compares decrypted content and persisted receipt bytes; a mismatched key, changed content or restored target identity cannot publish a successful receipt
- **AND** the destination retains the exact revision timestamps while it remains fenced

#### Scenario: Stage protected PostgreSQL memory with retirement boundaries

- **WHEN** the original Owner stages memory after documents using the same verified frozen source and the reserved MongoDB target content keyring
- **THEN** the destination reseals each revision with its own key and preserves the original scope, author, latest version and inclusive retirement boundary
- **AND** revision and retirement timestamps retain their source precision while catalog cursors keep the shared millisecond ordering
- **AND** target search projections include only current visible project and task memory and use the target key
- **AND** revisions, retirement boundaries, derived projections and original ordinary write and retirement receipts commit with the stage receipt in one transaction
- **AND** exact replay verifies bodies, visible heads, projections and receipt bytes while the target and any restored copy remain fenced

#### Scenario: Stage PostgreSQL file conflicts, pins and completed retention receipts

- **WHEN** the original Owner stages file metadata after protected memory with the same verified source and reserved MongoDB target
- **THEN** the target reseals conflict candidates with the target key while preserving observations, retained comparisons, decisions, and the revisions protected by pins
- **AND** conflict creation, resolution and pin timestamps retain their source precision
- **AND** legacy pins retain their protection and represent absent provenance without assigning an actor or time
- **AND** portable file sync, decision and completed retention receipts preserve their original bytes
- **AND** exact replay checks persisted candidate content, revisions, pins and receipts while the original target and restored copies remain fenced

#### Scenario: Stage PostgreSQL repository observations and branch authority

- **WHEN** the original Owner stages repository observations and branch authority from the same frozen source into the original reserved target
- **THEN** the destination preserves current observations and policies, including an empty observation, exact observation time, the default branch, full commit IDs and effective project grants
- **AND** previously issued observation and policy receipts preserve their original bytes and agree with the current version or a valid historical predecessor
- **AND** prior receipts never restore revoked branches or supersede current policy, even when an Agent obtains a new project credential
- **AND** exact replay detects target policy drift and the reserved target and restored copies remain fenced

#### Scenario: Stage PostgreSQL graph snapshots, branch pointers and publication receipts

- **WHEN** the original Owner stages repository graphs from the verified PostgreSQL snapshot after repository refs are staged
- **THEN** the destination authenticates and reseals each original graph artifact and retains its repository, commit, profile, snapshot ID, build and authorized branch pointers
- **AND** an unfinished build remains available under its original build ID and a historical commit stays queryable under its authorized scope
- **AND** build and snapshot creation timestamps retain their source precision
- **AND** the destination commits graph metadata, destination key tags and original publication receipts together after encrypted objects are durable
- **AND** exact replay detects ciphertext and metadata drift, and a native restored copy can read the graph while it remains fenced from taking write authority

#### Scenario: Stage PostgreSQL OpenSpec drafts, publications and reviewed conflicts

- **WHEN** the original Owner stages OpenSpec history into the original reserved MongoDB target from the verified PostgreSQL snapshot
- **THEN** the destination retains original preview and stage IDs, manifest and source commit, inspected versions, completed preview references and published results
- **AND** a partial upload preserves its uploaded file contents and full proof manifest, with absent files still absent
- **AND** pending and reviewed conflicts preserve their protected diagnostic, review state, reviewer and exact observation and review timestamps, and previews retain their exact creation timestamps
- **AND** the destination authenticates and reseals protected data, commits all plan metadata, parts and the staging receipt atomically, and rejects content or metadata drift on exact replay
- **AND** a native restore preserves these records and Owner access boundaries while it remains fenced from taking write authority

#### Scenario: Stage PostgreSQL legacy rule revisions and project bindings

- **WHEN** the original Owner stages legacy rules from the frozen PostgreSQL source after OpenSpec history
- **THEN** the destination retains the byte-exact rule text and continuous revision history, including original creation timestamps, and reconstructs each current rule head
- **AND** project bindings preserve their priority and pinned or following selection and still require the corresponding project access
- **AND** rule rows, heads, bindings and their receipt stage atomically while the target remains fenced
- **AND** same-count rule or head drift rejects replay and a native restore preserves the effective selection without acquiring write authority

#### Scenario: Stage PostgreSQL rule sets, project policies and workspace confirmations

- **WHEN** the original Owner stages modern rules from the verified frozen PostgreSQL writer after legacy rules
- **THEN** the destination preserves draft revisions and digest, release requests and immutable file selections, repository bindings, overrides and original credential delegation
- **AND** it retains workspace events and current state with a continuous original receipt history, including source timestamp precision used by public responses and draft fingerprints
- **AND** the staged catalog, policies, workspace state and receipts commit atomically and exact replay rejects target drift
- **AND** a native restore preserves the original selection and credential scope under the target write fence

#### Scenario: Stage PostgreSQL Agent invitations and registration history

- **WHEN** the original Owner stages Agent registrations after modern rules from the verified frozen PostgreSQL source
- **THEN** the reserved MongoDB destination preserves invitation mode, scope, consumption, registration state and exact public timestamps
- **AND** it stages original submission, decision and sealed claim receipts with their proof and credential bindings in the same transaction as the registration data
- **AND** registration reads preserve Owner scope, and a superseded credential remains rejected even when its original sealed receipt is present
- **AND** precise replay checks the stored rows and original receipts, and a native restore preserves them under the target write fence

#### Scenario: Stage settled PostgreSQL Runner executions and auto dispatch policy

- **WHEN** the original Owner stages Runner data after Agent registrations from the verified frozen PostgreSQL source
- **THEN** the reserved destination preserves versioned bindings, policy generations, original credentials, immutable dispatch inputs, run IDs and corresponding task evidence
- **AND** a failed current attempt retains its verified retry requirement unless an Owner retry follows the latest claim
- **AND** those rows, retry flags and the stage receipt commit atomically with no new Runner work
- **AND** exact replay validates stored rows and does not break replay of the earlier core, review and history stages
- **AND** a native restore preserves the original executions and remains fenced

#### Scenario: Stage PostgreSQL credential and checklist writeback receipts

- **WHEN** the original Owner stages credential and checklist receipts after Runner history from the verified frozen PostgreSQL source
- **THEN** the destination preserves original issuance and rotation ciphertext, renewal metadata, and historical writeback confirmations and conflicts
- **AND** it verifies original receipt coordinates and the referenced Agent or checklist revision before saving the batch with its staging report
- **AND** reading a credential receipt still requires the original Owner key and preserves the existing authorization and revocation rules
- **AND** replay checks exact bytes and rejects same-count drift while the destination and its restored copies remain fenced

#### Scenario: Stage PostgreSQL task responses and sealed claim receipts

- **WHEN** the original Owner stages task receipts after credential and writeback receipts from the same verified frozen source
- **THEN** the MongoDB target preserves original task responses, creation batch order and sealed claim results under their original request and principal
- **AND** each checkpoint receipt uses its source fingerprint format when the original request is replayed and when it is exported again
- **AND** an empty claim stays empty on replay, and a previously issued lease stays subject to current lease authority
- **AND** receipt rows, creation items and the staging report commit atomically and exact replay rejects target drift while the destination remains fenced

#### Scenario: Reconcile the PostgreSQL tenant catalog and shared memory search

- **WHEN** the original Owner reconciles the catalog after staging task receipts from the same verified frozen PostgreSQL source
- **THEN** MongoDB retains the original tenant authorization version in the staging receipt and verifies destination-scoped plan and graph key registrations
- **AND** every current visible shared memory revision has an exact search projection derived from its original content using the target key, including source revisions still queued for indexing
- **AND** any new key registrations and the receipt commit in one transaction while the destination remains fenced
- **AND** exact replay rejects drift in the destination key registry or search projection, and a restored copy preserves the reconciled result under its write fence

#### Scenario: Verify the original MongoDB return destination before sealing PostgreSQL

- **WHEN** the original PostgreSQL Owner verifies a reserved MongoDB destination against the same authenticated frozen source and return epoch
- **THEN** every staged projection is compared with one PostgreSQL snapshot and one MongoDB majority snapshot, including protected content, graph objects, command receipts, search and key registrations
- **AND** the verification rejects missing stages, deferred data, mismatched physical target identity, unauthorized actors, extra managed records and same-count projection drift
- **AND** the report returns the original reservation, catalog version, managed row totals and a reproducible target digest
- **AND** both databases retain their write fences after verification, and a native restore cannot use the original destination identity

#### Scenario: Seal the original PostgreSQL writer for exactly one MongoDB return destination

- **WHEN** the original Owner submits the frozen epoch, source digest, reserved MongoDB UUID and approved target digest
- **THEN** PostgreSQL serializes the transfer against abort and competing seals, rechecks the frozen source and the original MongoDB destination, and records one irreversible seal
- **AND** the seal binds both database identities, the return operation and epoch, and both verified digests
- **AND** an exact replay returns the committed receipt, a competing destination or abort is rejected, and a failed target check or PostgreSQL commit leaves the source frozen without a seal
- **AND** a native PostgreSQL restore preserves the receipt and write fences but has a different physical authority identity
- **AND** MongoDB remains fenced until activation verifies the live PostgreSQL seal

#### Scenario: Activate only the original MongoDB destination after PostgreSQL return sealing

- **WHEN** the original Owner requests activation for a destination bound by the live, original PostgreSQL return seal
- **THEN** Hub revalidates the protected content and staging projection, rechecks the exact destination digest in a majority transaction, and requires the database clock to reach all imported lease observations
- **AND** that transaction opens all nine write lanes at the next epoch and records a durable activation receipt
- **AND** a failed receipt write rolls back the lane changes, and an exact retry after successful activation returns the original receipt even after business writes
- **AND** old command receipts retain their original request semantics and the original PostgreSQL writer remains sealed
- **AND** a restored MongoDB backup preserves the receipt and closes imported writable lanes before publishing its catalog
- **AND** a later authorized freeze of the activated original can be verified and exported using its new MongoDB authority epoch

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

#### Scenario: Transfer MongoDB Agent invitations and registrations

- **WHEN** an authenticated frozen MongoDB backup contains invitations, registration applications or their request receipts
- **THEN** PostgreSQL preserves the original project scope, invitation mode and consumption state, proof digests, status, timestamps, and submission, decision and sealed claim receipts
- **AND** the preflight verifies invitation and proof bindings and the ownership of referenced credentials, and the report exposes counts only
- **AND** augmenting the same stage commits all registration relations and the staging report together, and readiness and activation reject row drift
- **AND** valid unused invitations and pending applications continue under their original scope, and replay preserves the original response subject to current proof, expiry and credential authority

#### Scenario: Transfer settled MongoDB Runner history

- **WHEN** the authenticated frozen MongoDB backup contains Runner bindings, scheduling policies or settled dispatches
- **THEN** PostgreSQL preserves the original project, binding generation, request, immutable dispatch key and input, execution status, lease generation, credential scope and result timeline
- **AND** augmentation commits Runner rows and the stage report together, and readiness and activation detect row drift
- **AND** an exact retry by the original authorized credential returns the saved result, and a failed task requiring verified retry must pass that control before requeueing
- **AND** a later manual block remains editable if an Owner verified the retry after the latest claim, while a new claim invalidates the earlier attempt's retry evidence
- **AND** unsettled executions and retry states requiring different target behavior remain explicit blockers to cutover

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
