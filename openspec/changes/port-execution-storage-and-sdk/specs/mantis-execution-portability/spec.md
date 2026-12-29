## ADDED Requirements

### Requirement: Independent execution storage selection

Execution SHALL preserve MySQL and support SQLite, PostgreSQL, MongoDB and ScyllaDB. Execution and Hub SHALL select and migrate their storage independently.

#### Scenario: Open the same collaboration room through either relational route

- **WHEN** a client uses the rooms or spaces API with an explicitly selected relational execution database
- **THEN** project permissions, room metadata, linked issues, timeline, artifacts and execution projections use that database
- **AND** matching identifiers in the primary database cannot supply data or grant access to the room
- **AND** when the selected accounts, API tokens, project catalog and run lifecycle do not have a common authority, the API returns 503 before reaching a room handler

#### Scenario: Create a requirement from a collaboration space

- **WHEN** a project writer creates a requirement from a collaboration space with no current issue
- **THEN** the selected relational adapter rechecks current project write access and the room's expected link before assigning an issue number
- **AND** the issue, room link and timeline milestone commit together
- **AND** a competing creation that loses the link check returns a conflict without leaving an issue or a milestone
- **AND** a failure inserting the milestone rolls back the issue and room changes so a retry can create the requirement

#### Scenario: Link an assistant conversation delivery through the selected store

- **WHEN** a project chat turn identifies a pull or merge request for an authorized issue
- **THEN** the selected delivery store claims the request and updates the issue together while keeping the original registrant and any existing legitimate link
- **AND** a competing claim cannot redirect an already linked request, and a failed issue write rolls back the delivery registration
- **AND** synchronous shared generation preserves the authorized current issue binding, and the repository rejects a concurrently changed binding

#### Scenario: Update Git repositories and their defaults through the selected SQL store

- **WHEN** a project owner or platform administrator creates, edits, moves, or deletes a Git repository
- **THEN** the selected catalog rechecks current project ownership and archive state and compares the repository revision before writing
- **AND** a move or deletion clears the corresponding project default in the same transaction
- **AND** saving project settings rechecks under the same lock that the selected default still belongs to the project
- **AND** a selected read-only catalog rejects mutations and the primary catalog remains intact

#### Scenario: Aggregate workflow metrics within the selected project scope

- **WHEN** a reader opens metrics for a shared workflow with runs in multiple projects
- **THEN** the selected run store applies the authorized project scope before calculating totals, timing, token usage, and recent runs
- **AND** a reader without project access sees no run samples, and a workflow removed from the catalog contributes only its authorized historical runs

#### Scenario: Save the optimization model with selected execution account authority

- **WHEN** a project writer selects an explicit model for a LOOP optimization policy
- **THEN** the policy uses the current execution account and validates the model using the corresponding provider credentials and provider-specific model rules
- **AND** a provider credential from the primary database cannot substitute for a missing credential in the selected execution account
- **AND** when the configured execution account cannot be read, the requested change is rejected and the previous policy remains intact

#### Scenario: Generate LOOP acceptance assertions from the selected execution data

- **WHEN** a project writer requests a new acceptance assertion for an available LOOP
- **THEN** model compilation uses the requesting account from the selected execution account store and checks that its identity matches the authenticated account
- **AND** without an explicit LOOP policy model, the selected project default and visible role provide the model preference
- **AND** the candidate assertions are backtested only against historical runs in the authorized project and LOOP from the selected execution store
- **AND** when selected account credentials cannot be read, deterministic rules remain available without forwarding primary-database credentials to a model

#### Scenario: Generate a run notification report with the selected execution account

- **WHEN** a run requests a generated delivery report for its responsible user
- **THEN** report generation loads that user's model credentials from the selected execution account store
- **AND** a missing selected account leaves the request in the existing credentials error path without calling a model
- **AND** only a report committed through the report tool is accepted, and the returned report redacts the model credentials used for the request

#### Scenario: Open a run browser and development preview from the selected execution backend

- **WHEN** the execution workbench opens a run browser or a development preview
- **THEN** browser operations and WebSocket state refresh read the Run from the selected execution store
- **AND** workspace control and development preview use that Run's project membership in the selected execution store
- **AND** a Run present only in another store is unavailable, and use of the preview updates the selected workspace's activity time

#### Scenario: Build requirement clarification tools from the selected execution catalogs

- **WHEN** a user requests clarification for an issue in the execution workbench
- **THEN** the prompt and tool session use eligible HTTP MCP entries from the selected execution catalog
- **AND** TAPD workspace and Gongfeng repository hints use the selected project and repository records when the issue has no explicit external location
- **AND** the existing read-only tool restrictions still apply to the clarification session


#### Scenario: Save a Runner runtime preference in the selected backend

- **WHEN** the current owner enables or disables a reported CLI, sets its authentication mode, or changes both settings together
- **THEN** the selected Runner registry checks ownership against the current registration and commits every requested setting together
- **AND** a denied or invalid update leaves the registered inventory and both settings intact
- **AND** a simultaneous daemon heartbeat preserves the settings while updating the reported inventory

#### Scenario: Manage the account model catalog on the selected Runner

- **WHEN** the current owner saves, clears, or probes the models of a Runner CLI using account login
- **THEN** the selected registry stores the provider-specific catalog under the current owner and checks the CLI's authentication mode during the write
- **AND** shared users cannot read or change the private catalog, and updating one provider preserves the other providers and personal API key model lists
- **AND** the fixed execution API binds live discovery to the current authenticated control connection and rejects a response after rotation or a change in login mode

#### Scenario: Maintain a connected Runner through fixed execution

- **WHEN** an authenticated user reads maintenance status or requests a supported update for their Runner
- **THEN** the fixed execution API resolves the Runner in the selected registry and confirms the current owner and control session before sending the request
- **AND** stale control sockets, foreign owners, and unsupported update methods cannot begin maintenance
- **AND** status reads preserve the daemon result and maintenance requests are accepted only when the daemon accepts the request

#### Scenario: Choose a default Runner in fixed execution

- **WHEN** a user opens Runner administration or starts a run in an authorized project on a backend with Runner preferences
- **THEN** personal and project selections resolve from the selected registry and require current project membership and Runner eligibility
- **AND** the start dialog prefills only an eligible current project default and preserves an explicit selection
- **AND** a read-only member cannot change the preference, and removing Runner sharing removes it from the effective project default
- **AND** the machines list remains usable when the deployment does not provide preferences

#### Scenario: Serialize project archival and new work on one SQL store

- **WHEN** two execution APIs concurrently archive a project and reserve an issue dispatch, start a run or enable a schedule
- **THEN** the first committed operation excludes the incompatible operation on the same project
- **AND** rejected dispatches consume neither the dispatch key nor the first issue run, and existing runs may settle

#### Scenario: Repair a committed issue run after a dispatch interruption

- **WHEN** a project owner or platform administrator requests recovery of a queued issue task with no linked run
- **THEN** the selected SQL store verifies authority under the project lock and links only the uniquely matching committed run for the same project, issue, task and workflow
- **AND** a retry preserves both identities and a late dispatch completion cannot overwrite the recovered outcome
- **AND** missing or ambiguous evidence leaves the reservation in place without creating a run or freeing the first dispatch
- **AND** independently selected stores cannot be combined to perform this command

#### Scenario: Abandon an interrupted issue dispatch and reclaim its task

- **WHEN** an authenticated project owner or platform administrator releases a queued issue reservation without a committed Run
- **THEN** the selected SQL store verifies the expected reservation generation, confirms that no original Run was committed, and records the actor, reason, project, task and generation
- **AND** a generation zero release requires the operator to confirm that earlier writers have been drained
- **AND** a replay returns the original audit receipt without releasing any later generation
- **AND** the abandoned reservation does not block project archival and the next authorized dispatch of the same issue and workflow reuses the original Task ID and creation time
- **AND** Run creation and Task binding validate the current generation and commit together, rejecting any delayed writer from an abandoned attempt
- **AND** if Run creation commits first, abandonment fails and the original Run remains available for reconciliation

#### Scenario: Carry a settled Issue dispatch ledger through a MySQL to PostgreSQL transfer

- **WHEN** an operator plans and stages a frozen MySQL project with an Issue dispatch reservation ledger
- **THEN** the plan binds every retained attempt and its current Task to the project digest, including immutable abandonment receipts, the original task identity and attempt sequence
- **AND** the PostgreSQL stage validates the Issue and audit actor anchors, inserts the original Task and attempts with the Run history, and reads back the ledger before committing the batch receipt
- **AND** repeat staging and independent verification detect changes to the copied Task, attempt or Issue anchor
- **AND** active or inconsistent reservations and migration routes without a compatible ledger format are rejected before changing the target

#### Scenario: Run with a supported backend

- **WHEN** an operator selects a supported engine and starts execution
- **THEN** the service audits its schema before becoming ready
- **AND** it preserves the same dispatch idempotency, authorization, lease fencing and node decisions

#### Scenario: Measure capacity at the execution API

- **WHEN** a controlled load creates runs, replays dispatch keys, and reads the corresponding run and dispatch receipt
- **THEN** the execution API reports server handling time, including authentication, database and business processing, through the initial response encoding
- **AND** request body read time and observed client round-trip time are measured separately from server handling time
- **AND** the load verifies that each replay returns the original run and records service-time percentiles separately for creation and replay against the configured topology
- **AND** absent service timing, insufficient samples or business errors leave the capacity gate without a passing result

#### Scenario: Reject execution dispatch when the ScyllaDB quorum is unavailable

- **WHEN** a protected execution request reaches an API whose ScyllaDB store cannot verify the presented credential because it has lost its local quorum
- **THEN** the API refuses the request with a structured service-unavailable response and leaves dispatch unacknowledged
- **AND** an unknown or revoked credential still receives the usual authentication challenge when the credential store can verify it
- **WHEN** a local quorum returns
- **THEN** original dispatch keys still resolve to their original runs, and a previously refused unused key can create exactly one run and replay its receipt

#### Scenario: Migrate an existing MySQL deployment

- **WHEN** an operator freezes writes and imports execution data to a different engine
- **THEN** verification confirms stable IDs, project grants, run states, approval records and referenced artifacts before the target accepts writes

#### Scenario: Stage one settled MySQL project into an offline MongoDB candidate

- **WHEN** a stage request binds the frozen source identity and approved project digest to a dedicated MongoDB candidate and batch
- **THEN** the candidate verifies the account inventory, absence of live execution instances, and existing project, account, issue and workflow anchors
- **AND** the supported original execution data, typed source proof and immutable receipt commit in one journaled majority transaction
- **AND** an extra login, changed evidence, a competing batch or a late write failure cannot authorize or partially stage the project
- **AND** exact retries recover the original receipt without a source connection, and independent read-only verification rejects changes to stored evidence or native data
- **AND** runtime write authorization requires a separate verified handoff

#### Scenario: Preserve a settled Issue dispatch ledger in a MongoDB candidate

- **WHEN** the scoped MySQL project holds settled Issue dispatch attempts and current Tasks
- **THEN** the v2 source proof and MongoDB v22 native records retain their exact project, Issue, workflow, original Task and Run identities, generations, timestamps, and outcomes
- **AND** MongoDB stages the attempts, Tasks, keyed or ordinary root Runs, and their proof in the same transaction as the candidate receipt
- **AND** independent verification and handoff reject modified history, and a runtime identity cannot amend the imported attempts
- **WHEN** the transactional MongoDB dispatch path publishes a new primary for an eligible abandoned or released Task
- **THEN** it reuses the Task ID at the next generation, preserves the old attempt, and replays the same Run and Task for an exact request retry
- **AND** completed or failed history still occupies its primary workflow lane

#### Scenario: Operate offline MongoDB staging from the execution CLI

- **WHEN** an operator asks the execution CLI for the scoped MySQL export plan or the MongoDB candidate identity
- **THEN** each action uses only the account configured for that action and reports the exact identity or source proof
- **WHEN** the operator stages or verifies the batch with matching project, account and database identities
- **THEN** the CLI emits a machine-readable receipt only after the requested check commits or verifies successfully
- **AND** a committed exact stage retry can succeed without connecting to the source, while verification uses the independent MongoDB account
- **AND** Make preserves the same scope, receipt content and error behavior without including build output in the JSON stream

#### Scenario: Authorize or abort a bounded MongoDB candidate before runtime writes

- **WHEN** the operator requests a handoff against the exact offline stage and original source binding
- **THEN** the candidate verifies the startup fence, operation accounts and original MySQL write fence before recording one immutable authorization or abort
- **AND** authorization rechecks the in-scope native history and independently verified digest in the candidate transaction while the source remains locked
- **AND** only the exact authorized Worker identity can start after authorization with the original writer still fenced
- **AND** independently verifying a preauthorization abort keeps the candidate blocked and permits the original writer to be restored
- **AND** competing decisions are mutually exclusive, exact terminal retries need no source connection, and reversal after authorized writes requires a new reconciled handoff

#### Scenario: Seal the MongoDB source for reversal after authorized writes

- **WHEN** the operator drains the authorized candidate and requests a reverse source fence bound to the original MySQL source and MongoDB authorization receipt
- **THEN** the operator command verifies the exact replica set, login scope, and absence of live execution and write activity, and records a majority-committed digest of the scoped native state
- **AND** the still-frozen original MySQL source is checked and an independent reader can verify the identical fence after the fence stager is removed
- **AND** any native drift or attempt to restart the authorized Worker against the fenced candidate is rejected

#### Scenario: Export sealed MongoDB execution rows for a MySQL reverse import

- **WHEN** an operator supplies the exact sealed MongoDB reverse source and original frozen MySQL identity
- **THEN** the reverse plan reports a digest of the typed rows, preserving original Run IDs, sparse event ordering, SQL null and JSON null, and supported post-handoff history
- **AND** an approved typed read uses the same source digest, and an exact CLI replay returns the original plan bytes
- **AND** unknown records, dangling dispatches and unsupported MySQL precision prevent the export

#### Scenario: Stage a sealed MongoDB project in an isolated MySQL reverse candidate

- **WHEN** an operator stages the checked MongoDB reverse input against the exact isolated MySQL candidate
- **THEN** every supported typed row and the immutable receipt commit together only after target readback and the final original-source and MongoDB fence checks
- **AND** a late audit refusal or receipt write failure rolls the complete transaction back
- **AND** an exact retry can replay the committed receipt without the original sources, and the independent MySQL verifier rejects changed native records
- **AND** ordinary startup remains fenced until a separate verified writer transfer

#### Scenario: Return the original Issue dispatch ledger from a MongoDB v2 candidate

- **WHEN** an operator seals a v2 MongoDB candidate whose original Issue history remains provable
- **THEN** the reverse plan binds all original Run and Task identities, attempt generations and exact outcome timestamps to the frozen MySQL baseline and native MongoDB records
- **AND** the distinct MySQL candidate uses SQL 057 and verifies the versioned ledger rows as part of the stage and writer transfer
- **AND** changed or unaccounted Issue history blocks import, while supported settled native Run history remains part of the verified rows

#### Scenario: Return settled Issue dispatches first committed in MongoDB

- **WHEN** the approved sealed source holds a settled native Issue dispatch with a verified original Issue, Task and Run binding
- **THEN** the v3 candidate manifest preserves the exact native acknowledgement and evidence while restoring the operational MySQL Issue, Task and attempt rows
- **AND** the target retains an existing Task ID on continuation and retains the full native Task ID on a new execution
- **AND** the native sequence is preserved and no staged row bypasses the independently verified source, candidate or writer fences
- **AND** unaccounted Issue edits, incomplete Run settlement and modified native evidence prevent candidate publication

#### Scenario: Authorize or abort an isolated MySQL Worker after a MongoDB reverse stage

- **WHEN** an operator submits a terminal decision for the exact independently verified MySQL candidate stage
- **THEN** the decision checks the original MySQL freeze, the sealed MongoDB history, the durable majority write block and the unique bound destination
- **AND** an exact replay can read the committed decision without opening either source and an independent pre-activation verifier rechecks the stored candidate
- **AND** authorization permits only the bound isolated Worker identity to start with bounded grants while abort keeps the write path fenced
- **AND** a changed source or candidate, another destination or the competing decision cannot authorize writes

#### Scenario: Approve a waiting native child on the MySQL control plane

- **WHEN** an authenticated approver with access to the project submits the current approval attempt and the verified child has no live Worker lease
- **THEN** the control plane verifies the original project, candidate authority, parent chain, child attachment, Run revision, lease generation and gate attempt in one transaction
- **AND** only the selected gate, its approval evidence and the child Run's resumable state change in that transaction
- **AND** the Worker acquires the next lease before it resumes or settles the original child, including a gate at the end of the workflow
- **AND** the original parent retains its dispatch, shared workspace and child identity, and can read the approved child's result
- **AND** missing authorization, stale attempts, detached children, pending cancellation and an active Worker lease prevent the decision without changing the Run

#### Scenario: Separately authorize the native family MySQL API and Worker

- **WHEN** an operator enables the execution API for a verified native family MySQL destination
- **THEN** an independent API authorization binds the exact verified destination, project, stage and existing Worker decision without rewriting the Worker authorization
- **AND** each process uses its own exact operation grants and opens only the authorized project while the original MySQL writer and MongoDB writer remain fenced
- **AND** the API uses its isolated authority for dispatch, Runner control and human approval, while Worker registration, leases and execution remain under the Worker identity
- **AND** a changed grant set, wrong identity, revoked authorization or unexpected candidate session stops activation before writes

#### Scenario: Export settled ScyllaDB execution rows and retain their native evidence

- **WHEN** an operator supplies the exact sealed ScyllaDB history while the original MySQL source remains frozen
- **THEN** the reverse plan binds the settled SQL projection to the native records and reports required identifier widths and time precision
- **AND** exact replay reproduces the plan bytes and typed reads require the exact source digest
- **AND** approvals, sparse event coordinates, artifacts and unprojected Runner evidence retain their identities
- **AND** unsettled work and detached native index coordinates cause the export to fail before emitting a plan

#### Scenario: Stage the sealed ScyllaDB history in an isolated MySQL candidate

- **WHEN** the staged source and distinct offline MySQL candidate identities match the approved reverse plan
- **THEN** the candidate validates its audited schema, column widths and time precision before staging
- **AND** the typed history, ordered native evidence and receipt commit together after independent target readback and final source fence checks
- **AND** a changed source, receipt write failure or incomplete target rolls back the batch
- **AND** exact source-free replay and independent candidate verification return the same receipt, and archive drift is rejected
- **AND** the candidate remains fenced while native records await reconciliation

#### Scenario: Inspect reconciliation blockers without opening candidate writes

- **WHEN** an independent candidate reader provides the exact verified stage receipt SHA-256
- **THEN** the preflight rechecks the staged history, required native archive, and the authoritative terminal execution metadata without source connections
- **AND** it reports which Runner identity, payload, history, timestamp and session requirements still block reconciliation
- **AND** a changed stage receipt is refused and planning leaves the candidate data and offline fence intact

#### Scenario: Install the optional Runner history catalog on the offline candidate

- **WHEN** an operator uses the verified stage receipt to initialize the separate Runner history release on an isolated MySQL candidate
- **THEN** the installer audits the required widths, timestamp columns and exact release digest and preserves the original stage receipt
- **AND** a matching retry recovers the same release receipt, interrupted DDL can resume, and schema drift or wrong scope is rejected
- **AND** ordinary SQL Runner reads preserve cleanup fields and exact event time when available, while existing history remains readable
- **AND** installing the catalog leaves the candidate offline without materializing or enabling Runner history

#### Scenario: Materialize independently verifiable native Runner history in the offline MySQL candidate

- **WHEN** the separate reconciliation release is installed on the isolated candidate and the operator presents the exact verified stage receipt and sealed source scope
- **THEN** the staging transaction verifies the frozen original MySQL and sealed ScyllaDB source, writes the dormant Runner and settled tasks and events, and commits the exact audit receipt with the history
- **AND** cleanup payloads, sparse event sequences and exact instants survive materialization while the retired Runner session and task leases remain retired
- **AND** failure at the final source recheck or receipt insert rolls back the entire history write
- **AND** an exact replay and a separately authorized reader can verify the receipt against durable candidate rows without source connections, and changed rows are rejected
- **AND** the candidate remains offline pending separate runtime authorization

#### Scenario: Authorize or abort a scoped MySQL return from sealed ScyllaDB

- **WHEN** an operator binds the sealed source and the exact independently verified history to one MySQL candidate
- **THEN** the operator rechecks the original MySQL persistent write fence and a dedicated read-only auditor confirms the retired ScyllaDB logins, drained connections and current sealed history before the candidate commits its decision
- **AND** the installation and decision use distinct audited credentials, an exact retry recovers its receipt, and a different candidate or conflicting decision is rejected
- **AND** authorization admits only a separate Worker account with the recorded scope and limited privileges, and aborted or unrecognized candidates remain offline
- **AND** authorization and abort keep the two original datastores fenced while the independent reader verifies the recorded decision

#### Scenario: Audit a stopped MySQL return candidate after authorized writes

- **WHEN** an independent reader supplies the exact 056 authorization receipt after the candidate Worker has stopped and all three stores are fenced
- **THEN** the audit verifies the settled 055 history and the allowed net change to the candidate project's `name` column in one pinned read snapshot
- **AND** the audit records expired heartbeats separately, reproduces the same report for the unchanged state, and refuses missing fences, active heartbeats, unrelated changes and aborted authorizations
- **AND** the result describes the committed state observed in that snapshot and leaves every store fenced for a separate recovery decision

#### Scenario: Verify the fenced baseline before an ordinary MySQL return

- **WHEN** the operator presents the independently verified SQL 061 recovery receipt for an authenticated checkpoint and the original MySQL, candidate MySQL and ScyllaDB fences are in force
- **THEN** the scoped operator appends one SQL 062 receipt bound to the exact candidate, native archive, recovery decision and locked prospective runtime account
- **AND** the native archive retains the original Run times, and each MySQL time projection must match the corresponding authenticated settled checkpoint field
- **AND** an independent frozen reader reproduces the receipt byte for byte, and mixed unproved precision gaps or a modified source projection prevent the decision
- **AND** the receipt keeps ordinary runtime writes fenced until a separate authorization

#### Scenario: Prepare separate ordinary execution identities for a MySQL return

- **WHEN** the operator presents the exact independently verified SQL 062 baseline and proposes distinct locked MySQL API and Worker accounts
- **THEN** the scoped SQL 063 operation binds one immutable preparation decision to that baseline and the two account identities while the three-store fences still hold
- **AND** the accounts have no direct, inherited or proxied privileges during preparation, and changes to the baseline or a conflicting preparation decision are rejected
- **AND** an independent read-only account reproduces the decision, and both ordinary startup roles remain fenced pending separately verified runtime authorization

#### Scenario: Restore an audited project setting to the original ScyllaDB store

- **WHEN** the operator supplies the exact authorization and write audit for the sole project while both MySQL stores remain fenced
- **THEN** the restore verifies the dedicated recovery catalog for the source format, binds one project name change to the original project revision, and records an immutable receipt
- **AND** the recovery credential can update only the project and recovery tables, and the original handoff and Runner history remain intact
- **AND** a retry after an ambiguous result reads the original outcome, while changed source evidence or a conflicting project revision is refused
- **AND** an independent reader can verify the restored setting after the restoration credential is disabled, and the old Worker startup fence remains in force

#### Scenario: Check evidence before recommissioning a ScyllaDB Worker

- **WHEN** the operator supplies the exact independently verified v27 restore digest and a prospective Worker role for the sealed native Issue project
- **THEN** the plan independently revalidates the completed restore, both pinned MySQL writer fences and the auditor-only ScyllaDB inventory
- **AND** it refuses a role already present, a member of the earlier migration or restore role inventory, or any mismatched receipt, catalog or project
- **AND** identical readback produces the same plan, binding the retired role, proposed role and restore evidence while leaving runtime writes disabled

#### Scenario: Transfer the write authority to a fresh ScyllaDB Worker

- **WHEN** the operator issues a separate terminal decision for the exact verified project and recommission plan
- **THEN** the decision rechecks both MySQL fences and the post-restore ScyllaDB snapshot, and commits one durable record that the approved Worker cannot modify
- **AND** a conflicting decision or any unproved fence denies startup, while replay of the same terminal decision retains its identity
- **AND** the earlier Worker and recovery credentials remain retired and ordinary API startup stays fenced
- **AND** a Worker restart after new writes verifies the durable authority and its scope without requiring mutable execution rows to match the sealed snapshot

#### Scenario: Resolve published historical execution identities in ScyllaDB

- **WHEN** a historical Run is associated with its exact original MySQL dispatch identity in ScyllaDB
- **THEN** normal read paths require a matching original ID, dispatch authority, provenance and project publication marker
- **AND** unpublished rows and mismatched aliases cannot expose the Run, artifacts or dispatch receipts, and ordinary dispatch cannot replace a staged historical key
- **AND** valid published history keeps its original public ID, approval and terminal dispatch behavior while normal runtime writes to the historical Run are rejected

#### Scenario: Publish an independently verifiable offline MySQL stage in ScyllaDB

- **WHEN** an operator stages a frozen MySQL project into a dedicated authenticated ScyllaDB candidate with exact source and target evidence
- **THEN** the candidate records one claim and writes provisional immutable data under its batch identity
- **AND** normal readers cannot see the staged run, dispatch or artifact data until native and typed readback match and the target records the final project publication
- **AND** resuming an interrupted attempt keeps the original identities, while a competing batch cannot replace the claim
- **AND** the independent verifier checks the published evidence and refuses changes in the target data
- **AND** publication keeps ordinary candidate runtime startup fenced

#### Scenario: Operate offline ScyllaDB staging from the execution CLI

- **WHEN** an operator plans the exact MySQL project or obtains the authenticated ScyllaDB candidate identity
- **THEN** the CLI reports the scoped source plan or the candidate identity as one JSON object
- **WHEN** the operator supplies the exact project, batch and matching source and candidate digests
- **THEN** the stage command emits a receipt after publication and exact retries can recover the receipt without opening the original MySQL connection
- **AND** the independent verify command uses the verification account to check the stored evidence and emits the same receipt
- **AND** each Make target preserves the corresponding CLI scope and JSON bytes, including when a packaged binary is provided
- **AND** ordinary API and Worker startup remains fenced until a separate authorized handoff

#### Scenario: Authorize or abort a ScyllaDB candidate before runtime writes

- **WHEN** the operator requests a handoff bound to the original frozen MySQL source and independently verified stage receipt
- **THEN** the candidate checks the archived source proof and exact native records while the original source remains locked
- **AND** the staging role is drained, the business catalog is scoped to the approved project, and the authorized decision cannot coexist with an abort
- **AND** only the exact dedicated fixed Runner Worker can start against the authorized candidate, and its initial heartbeat rechecks the original MySQL fence
- **AND** a verified preauthorization abort permits restoration of the original writer while keeping the candidate fenced
- **AND** exact retries return the original terminal decision, and reversal after authorized writes requires a new reconciled handoff

#### Scenario: Seal a ScyllaDB source for reversal after authorized writes

- **WHEN** the operator stops and drains the authorized Worker and requests a reverse fence against the exact original MySQL source and v25 candidate
- **THEN** the operation verifies durable MySQL read-only fencing, revoked and disabled ScyllaDB runtime credentials, the exact authorization and a stable native snapshot
- **AND** it refuses pending mutations and live TTL-managed cells or row markers before recording one terminal source seal
- **AND** exact replay and independent read-only verification recover the same receipt and reject subsequent data drift
- **AND** previously authorized Worker startup remains fenced after credential recreation

#### Scenario: Prepare to reverse a PostgreSQL handoff after execution writes

- **WHEN** an operator takes the activated PostgreSQL writer offline and requests a reverse migration against its original batch and database
- **THEN** the export verifies the recorded activation identity and the offline boundary, and reads a consistent scoped snapshot
- **AND** the proof covers present and previously deleted run or dispatch identities, settled run families, project and workflow anchors, audit and artifact bytes, including changes after activation
- **AND** an active or unverifiable execution, a writer that remains connected or authorized to connect, or a source identity mismatch blocks the export
- **AND** subsequent imports or authorization to write require their own verified reconciliation and handoff

#### Scenario: Stage and reconcile a PostgreSQL reverse migration without enabling MySQL writers

- **WHEN** the operator stages the verified offline PostgreSQL snapshot into an isolated MySQL candidate
- **THEN** the source snapshot and original frozen MySQL baseline are bound to the same forward activation batch
- **AND** every supported row and artifact chunk retains the original identity, typed values and byte content, and unrepresentable values or unproven conflicts block staging
- **AND** destination readback, the imported rows and the immutable stage receipt form a single transaction outcome
- **AND** an interrupted or repeated request resolves by its original batch, and an independent read-only verification recomputes the destination proof
- **AND** enabling runtime writers is a separate handoff after verified target reconciliation

#### Scenario: Reverse a settled Issue dispatch ledger into a separate MySQL candidate

- **WHEN** the authorized PostgreSQL execution writer is offline and a project with retained Issue dispatch attempts is planned for reverse migration
- **THEN** the v2 manifest carries the settled ledger, original Task identities, attempt generations, and receipts together with the settled Run history
- **AND** the dedicated MySQL candidate writes the rows and the stage receipt in one transaction and verifies the stored data against the exact manifest before commit
- **AND** stage and write authorization recheck the original frozen MySQL attempts without dropping or changing their immutable outcomes, while retaining valid PostgreSQL attempts added after activation
- **AND** a missing original attempt, an active reservation or a mismatched project, Issue or Run prevents publication
- **AND** an empty ledger preserves the v1 manifest and an exact retry returns the original durable receipt

#### Scenario: Stage or verify a PostgreSQL reverse migration from the operations CLI

- **WHEN** an operator invokes reverse staging or verification with exact project, batch, source evidence and candidate identity
- **THEN** the action uses the dedicated account for that operation and returns the matching machine-readable receipt only after verification
- **AND** a committed exact replay can be returned without opening either source connection
- **AND** validation, connection or authorization errors produce no success receipt and do not expose connection credentials
- **AND** the equivalent Make targets forward the same intent to the execution binary and keep build output separate from the receipt

#### Scenario: Authorize the verified MySQL candidate as the sole runtime writer

- **WHEN** an operator authorizes an exact independently verified reverse batch while the PostgreSQL runtime is offline and the original MySQL remains frozen
- **THEN** the candidate records a durable decision bound to the candidate database, staged receipt and intended runtime account
- **AND** execution startup for the candidate verifies the decision and the current database and account before starting API or Worker services
- **AND** the operator can grant candidate runtime access only after the authorization has been recorded, with the previous sources still fenced
- **AND** repeating the exact operation recovers the original durable decision

#### Scenario: Abort reverse migration before authorizing candidate writes

- **WHEN** an operator aborts an exact staged reverse batch before the candidate has been authorized to write
- **THEN** a durable abort keeps candidate runtime access blocked and permits the operator to restore the original PostgreSQL runtime under the existing source guards
- **AND** an already authorized candidate cannot be abandoned through the preauthorization abort path
- **AND** a later move from a candidate that has accepted writes requires a new reconciled handoff

#### Scenario: Audit a migration history at startup

- **WHEN** execution starts with a pending migration, a changed checksum or an unsupported schema version
- **THEN** readiness remains blocked and the audit reports the engine, applied version and relevant migration batch
- **AND** approved upgrade and recovery commands can resume service after the migration history and schema are consistent

#### Scenario: Initialize the independent ScyllaDB execution catalog

- **WHEN** an operator initializes a dedicated, empty execution keyspace in its configured write data center
- **THEN** the catalog records the exact migration and checksum and validates the physical primary key and column schema
- **AND** another initializer or an interrupted initializer can reconcile the same migration without creating a second applied receipt
- **AND** a Hub keyspace, unrelated tables, changed checksum, or incompatible CQL metadata blocks initialization and readiness

#### Scenario: Replay a ScyllaDB run command without cross-partition authority

- **WHEN** two connections create or seal the same project dispatch key
- **THEN** exactly one outcome becomes authoritative in its run partition
- **AND** a replay can recover the original run or terminal receipt and a different request fingerprint cannot take over the key
- **AND** an approval requires the current graph revision and lease generation, and a stale owner cannot write after takeover
- **AND** a conditionally committed command can be reconciled by reading the same partition when its reply is lost

#### Scenario: Preserve project scope of existing runs

- **WHEN** a user reads or changes a run after switching the execution database
- **THEN** authorization uses the recorded project, or the linked issue's project for a legacy run with no recorded project
- **AND** a personal workspace is available only to its responsible user even if it references an issue
- **AND** a project viewer without platform administrator access can read the run and is denied approval or other writes

#### Scenario: Revalidate a shared Runner before use

- **WHEN** a project member selects a Runner owned by another user for project execution
- **THEN** the Runner is eligible only while its share is active and both users retain project write access
- **AND** removing the share invalidates defaults that reference it without modifying an in-flight task's lease owner or attempt

#### Scenario: Cancel a ScyllaDB LOOP with attached child runs

- **WHEN** an authorized project writer cancels the original LOOP while its child is running or awaits approval
- **THEN** one versioned cancellation request in the original root partition prevents new child attachments, Runner claims, starts and approval decisions
- **AND** the exact Runner claim can acknowledge that its process has stopped after Worker takeover or lease expiry without granting a new lease or replacing the outcome with success
- **AND** a replacement Worker closes the child before the parent, preserves prior completion and approval evidence, and waits for authenticated workspace cleanup before releasing the original admission slot
- **AND** an original claim that attests it never prepared the workspace can settle without inventing a cleanup witness
- **AND** the original Hub dispatch remains unsettled until slot release, then blocks its original task without checking the original checklist entry

#### Scenario: Reclaim a queued ScyllaDB Runner task

- **WHEN** a Runner registers, heartbeats, and claims a fixed-target task through the execution machine API
- **THEN** the selected ScyllaDB keyspace stores the effective Runner session and the task's original identifier
- **AND** a rotated Runner credential is rejected on the next request and a stale attempt cannot append an event or complete a reclaimed task
- **AND** an already waiting poll rechecks the Runner session before probing again and before task delivery
- **AND** only one contender acquires each eligible task attempt while a duplicate event sequence is recorded once
- **AND** a file becomes available for the original run after its chunks and immutable manifest are published, and completion verifies the uploaded reference
- **AND** a Runner disconnect or deregistration leaves the completed result and artifact intact

#### Scenario: Save and release a ScyllaDB workflow revision

- **WHEN** two editors save changes based on the same project workflow revision
- **THEN** the selected ScyllaDB keyspace applies one conditional write that retains the previous graph and makes the winner visible
- **AND** a conflicting save cannot leave a phantom revision or resurrect a deleted workflow

#### Scenario: Delete a ScyllaDB workflow while new references are being published

- **WHEN** a project writer requests deletion using the current authorized workflow revision
- **THEN** the backend freezes new reference reservations for that workflow generation before it checks active Runs and open Issue bindings
- **AND** an unresolved dispatch, Issue amendment, or child attachment must be confirmed by its original authority or durably denied before deletion can complete
- **AND** a calendar dispatch can publish its original Run only with the authorization for its recorded occurrence, and only the current lease can complete that occurrence
- **AND** an existing active reference causes the operation to record a conflict and reopen admission under a new epoch
- **AND** restarting the API can recover the original deletion outcome without reopening an obsolete epoch or deleting a replacement workflow with the same ID
- **AND** publishing the same saved graph again returns the existing published revision
- **AND** revision reads, restore and publish use the workflow scope authorized by the original request and fail when the workflow has moved to another project
- **AND** a reserved generic workflow takes precedence while preserving its independent bundle and history

#### Scenario: Approve a ScyllaDB project membership request

- **WHEN** project reviewers concurrently act on the same pending join request
- **THEN** the project's authoritative row stores one final decision and any member role it grants in the same conditional write
- **AND** a locator alone cannot reveal a request or grant access to the project
- **AND** reviewer authority and project archive state are checked against the project row at commit

#### Scenario: Resolve a credential in its current ScyllaDB project scope

- **WHEN** a member binds an enabled project credential to a workflow
- **THEN** validation reads the credential's variable names without decrypting its values
- **AND** metadata reads never return ciphertext or plaintext
- **AND** an authorized runtime read decrypts only a credential associated with that project and credential ID
- **AND** revoking membership, archiving the project or disabling the credential prevents subsequent use under the affected scope

#### Scenario: Move a ScyllaDB repository between projects

- **WHEN** an actor authorized for both projects moves a repository to another project
- **THEN** the destination is staged under its own scope while the source remains authoritative
- **AND** a conditional write in the repository partition commits the change of scope and its transfer receipt together
- **AND** reads and dispatch resolve only the committed project scope, and a source default cannot keep referring to the moved repository
- **AND** an interrupted transfer can be settled from its stored receipt, retaining the source before publication or completing cleanup after publication
- **AND** stale writes and a repository URL containing credentials are rejected

#### Scenario: Save a ScyllaDB sandbox after authorizing its current scope

- **WHEN** an editor updates or deletes a sandbox using its authorized snapshot
- **THEN** the write is conditional on that sandbox revision and ownership
- **AND** a competing save or recreation invalidates the older snapshot
- **AND** listing candidates are checked against the authoritative sandbox, and a deleted record cannot appear as an active project sandbox
- **AND** only a platform administrator can change the reserved default override, whose removal restores the built-in definition

#### Scenario: Deliver a frozen native sandbox and current credentials to a fixed Runner

- **WHEN** a native terminal task with a frozen sandbox profile and project credential IDs is queued for a specific Runner
- **THEN** the queue retains that profile and the credential IDs without storing resolved values
- **AND** the current credential values are authorized and resolved at claim time, and the claim response carrying resolved values is marked non-cacheable
- **AND** a disabled credential prevents delivery to the Runner and recorded output masks the resolved values
- **AND** editing the sandbox catalog leaves the originally frozen environment intact
- **AND** a request to enforce unsupported native network or read-only root filesystem restrictions is rejected before enqueueing

#### Scenario: Backfill ScyllaDB execution run listings on upgrade

- **WHEN** an operator advances an existing execution catalog with an audited run index migration
- **THEN** the migration builds current run headers and partitioned candidates before sealing the release receipt
- **AND** a retry can complete the original prepared batch without rewriting historical run graphs or dispatch receipts
- **AND** a sealed command or a deleted run is excluded from the list
- **AND** older active runs remain readable and their historical status alone grants no permission to a Worker to execute them

#### Scenario: List and read ScyllaDB runs under current project grants

- **WHEN** a member views a project list or an execution run by ID
- **THEN** the query uses the current project grant and reads the run scope from the authoritative command
- **AND** a listing candidate is visible only when its ID, project and creation time match a committed current run header
- **AND** candidates are ordered by committed creation time and visibility and responsible-user filters are applied before the response limit
- **AND** an authorized viewer can read the run while an unrelated user, or one whose grant is revoked, cannot
- **AND** a fixed execution route whose authorization lookup found no run returns a missing-run response even if the run is created before the handler would otherwise read it

#### Scenario: Recover a ScyllaDB fixed Runner reservation between commits

- **WHEN** a keyed dispatch is prepared and the coordinator stops before creating its Runner ticket
- **THEN** another coordinator discovers the marked run for the original Runner and enqueues its canonical run ID once
- **AND** assigning FIFO order, reserving a slot and recording the corresponding receipt use the Runner's authoritative partition
- **AND** a committed decision can be reconciled into the original run after an interrupted response or restart
- **AND** a temporarily unavailable Runner keeps its existing queue order
- **AND** a historical run without a fixed admission marker cannot be promoted by the coordinator

#### Scenario: Publish and recover a ScyllaDB Issue dispatch

- **WHEN** a project writer submits a dispatch for a supported native workflow while selecting an authorized Runner
- **THEN** the Issue partition reserves one stable Task, request fingerprint and original Run key under the authorized Issue revision
- **AND** competing requests cannot publish a second primary Run for the same Issue and workflow lane, and an exact replay returns the original Task and Run
- **AND** the service verifies current source, project and Runner authority before authorizing publication
- **AND** another API or Worker recovers accepted publication from durable evidence after an interruption before Run creation, before Issue projection or before Runner admission
- **AND** the ordinary Run dispatch and seal operations cannot override that reserved Issue key
- **AND** the verified Run result updates the original Issue Task projection, and a reader without project write access cannot dispatch work

#### Scenario: Start a due ScyllaDB Issue from its project calendar

- **WHEN** a permitted project writer schedules a pending Issue with a supported published workflow and an eligible Runner
- **THEN** the scheduler discovers due occurrences with bounded work and assigns one occurrence identity for the schedule and due time
- **AND** the occurrence passes the same current project, Issue, workflow and Runner checks as other native Issue dispatches
- **AND** the occurrence creates at most one initial Task and Run through the existing Issue dispatch authority
- **AND** an Issue already started by another valid dispatch does not get a second initial Run from a later recurrence

#### Scenario: Resume a ScyllaDB Issue calendar occurrence after interruption

- **WHEN** a Worker stops after claiming or preparing a due occurrence
- **THEN** a replacement reconciles the original occurrence and any published Task or Run before considering the next scheduled time
- **AND** a stale claim cannot overwrite the occurrence receipt or publish another Task
- **AND** missed elapsed slots follow the calendar's bounded catch-up behavior
- **AND** project readers can inspect the original occurrence result while writes and cross-project reads without the required grant are denied

#### Scenario: Fence ScyllaDB Issue deletion within the current project

- **WHEN** an authorized project writer requests deletion and no work is pending for the Issue
- **THEN** the Issue revision serializes deletion against a competing dispatch, scope move, reopen, edit, comment or image publication
- **AND** an active execution or unverified association prevents deletion, and linked history requires explicit force
- **AND** a same-project authorized exact retry resumes the accepted deletion or returns its completed result, while conflicting parameters or a revoked grant cannot advance it
- **AND** a completed tombstone prevents stale reads, writes, attachment publication and recreation with the same Issue ID

#### Scenario: Resume ScyllaDB Issue deletion with original Run evidence

- **WHEN** deletion of an Issue with linked history has been explicitly authorized
- **THEN** the service verifies ownership and settlement for the original Run, Task and dispatch associations in bounded pages
- **AND** a Run that started execution requires its original workspace cleanup and Runner queue settlement receipts, while a never-started Run requires evidence of its original unstarted admission state
- **AND** an accepted deletion awaiting existing cleanup can be retried without creating a new Runner attempt or duplicating cleanup
- **AND** a restart after a linked Run is removed resumes using its original deletion identity and cannot mutate unrelated Runs
- **AND** completed deletion hides the Issue and its removed Runs from normal queries while preserving the narrowly scoped idempotency and audit records

#### Scenario: Coalesce dispatches targeting the same ScyllaDB Runner

- **WHEN** concurrent dispatches prepare new runs for the same Runner
- **THEN** a conditional batch assigns consecutive FIFO positions and persists each original ticket and operation receipt in that Runner's partition
- **AND** a batch contains at most three dispatches and ten CQL statements
- **AND** an uncertain commit is acknowledged only for an exact durable receipt
- **AND** retrying a prepared dispatch binds its original ticket before POST can report success

#### Scenario: Read current ScyllaDB dispatch authorities concurrently

- **WHEN** concurrent dispatches read the same authoritative key and projection
- **THEN** callers admitted to a common read observe the same `LOCAL_SERIAL` result, with admission closed before the CQL read starts
- **AND** a request arriving after the read starts uses a fresh read and performs its own authorization
- **AND** each dispatch compares its opening and closing Runner version and operation ID before reserving work for that Runner
- **AND** cancelling one reader leaves other participating readers able to use the same authority query

#### Scenario: Settle a ScyllaDB fixed Runner reservation after cancellation

- **WHEN** the original run is cancelled before a Worker starts and the Runner slot is reserved concurrently
- **THEN** the late reservation cannot reopen the run
- **AND** the release frees only that exact reservation and replay does not decrement the occupied count again
- **AND** the next eligible run can reserve that slot using its original queue order
- **AND** a run that started execution requires confirmed cleanup before releasing its slot

#### Scenario: Cancel an admitted ScyllaDB native run

- **WHEN** an authorized project writer cancels a native run after its first Worker grant
- **THEN** the Run command durably records the cancellation before it can change the exact Runner task
- **AND** a replacement Worker reconciles the same task identity and the same reservation under its current generation
- **AND** an active Runner must support reporting the bound workspace on cancellation
- **AND** the stop outcome requires the original Runner terminal receipt and verified workspace cleanup when a Runner held a task lease
- **AND** a terminal zero-attempt task can release the reservation after fencing delayed task publication
- **AND** expiry alone does not complete the cancellation or release the reservation
- **AND** an approval that arrives after cancellation cannot supersede the cancelled gate
- **AND** project viewers can read the original outcome and cannot request cancellation
- **AND** Hub dispatch lookup reports settlement only once the original reservation release is durable

#### Scenario: Grant exactly one first Worker lease on a held ScyllaDB run

- **WHEN** two Worker claim operations contend for the same committed Runner reservation
- **THEN** the original run partition grants at most one first Worker generation with a durable decision
- **AND** the project actor, current Runner owner, project share, session and required capabilities are fenced before the grant
- **AND** a permission or session change that wins the decision rejects the pending claim, while a previously committed live lease remains readable by its exact operation
- **AND** revalidating a stale worker or expired lease cannot authorize work
- **AND** a healthy heartbeat can extend the same Runner session while the claim remains prepared

#### Scenario: Recover an interrupted first Worker claim on ScyllaDB

- **WHEN** a Worker stops before the grant or loses the acknowledgement after the grant
- **THEN** an expired ungranted operation can be aborted and its exact authority guards released
- **AND** a subsequent claim advances the original operation epoch and still uses the same Runner ticket
- **AND** a known committed operation replays the original lease only for the same Worker while that lease remains live
- **AND** a database upgrade can backfill held ticket discovery without issuing any Worker leases or changing an old run or reservation

#### Scenario: Renew or transfer the execution lease for a held ScyllaDB run

- **WHEN** the current Worker renews using its exact grant, generation and previously observed deadline
- **THEN** the stored deadline moves forward once using the database clock
- **AND** a retry cannot extend the deadline again under the original renewal request
- **AND** a Worker can surrender its live lease and a successor can claim the same held reservation once the prior lease has expired or been surrendered
- **AND** the successor increments the generation once and retains the original grant and reservation
- **AND** the former Worker cannot renew, surrender or commit a result for the successor's generation

#### Scenario: Recover the same native Runner attempt after a ScyllaDB Worker stops

- **WHEN** the first Worker loses its lease after a repository-free shell node has started or after its Runner receipt is durable
- **THEN** the successor reads the original run, logical node attempt and Runner task identity
- **AND** an already started Runner task continues independently of the Worker lease
- **AND** the successor reuses the exact original task and persists the terminal result, event cursor and validated artifact references in the original run
- **AND** a mismatched task payload cannot publish or start for the admitted run
- **AND** an expired Runner attempt cannot be treated as a successful result or a confirmed workspace cleanup

#### Scenario: Acknowledge an identical Runner completion after losing the HTTP response

- **WHEN** an authenticated Runner resends the completion of the exact stored attempt with the same terminal result and file references
- **THEN** the server acknowledges the stored receipt without changing it or repeating completion side effects
- **AND** a changed result or attempt, an expired Runner session, or a lease-expiry record cannot acknowledge the original completion
- **AND** uploading and downloading task files continues to require current live transfer authorization

#### Scenario: Clean the original native Runner workspace

- **WHEN** the fixed Runner receives a cleanup command for its own terminal run
- **THEN** the queued command identifies the original canonical run and its exact workspace root
- **AND** cleanup waits for ordinary workspace operations on the same Runner process before removing that workspace
- **AND** sibling workspaces remain available and the persisted attempt reports the cleanup outcome
- **AND** a replay reads the original completion receipt without rerunning cleanup

#### Scenario: Release an executed ScyllaDB Runner slot after exact workspace cleanup

- **WHEN** the run and Runner task both record the exact completed script attempt and its original workspace identity
- **THEN** reconciliation persists one cleanup task bound to that attempt, native Runner and workspace identity
- **AND** a compatible Runner verifies the original workspace before deletion and returns the same identity in its result
- **AND** a missing or replaced workspace, an older Runner, or an expired execution without a terminal acknowledgement cannot authorize slot release
- **AND** an independently confirmed cleanup result is persisted before the exact Runner reservation is released
- **AND** a lost acknowledgement between the Runner partition release and the Run update can be recovered without reducing the occupied counter twice
- **AND** the following queued run retains FIFO order and the original run retains its uploaded artifacts

#### Scenario: Recover a native script with an independently deployed ScyllaDB Worker

- **WHEN** a ScyllaDB Worker starts against a database whose execution catalog is current
- **THEN** it publishes a heartbeat for a unique process identity and discovers queued and held work through the Runner directory
- **AND** a successor acquires an expired Worker lease and resumes the same original Runner task and attempt
- **AND** the replacement projects the result, confirms cleanup and releases the original reservation before the next FIFO run proceeds
- **AND** a workflow outside the deployed Worker's execution scope keeps its existing ticket and is never claimed as a native script
- **AND** an outdated catalog prevents Worker readiness before registration

#### Scenario: Claim a frozen project Git HTTPS checkout from ScyllaDB

- **WHEN** an authorized member dispatches an eligible native workflow from an allowlisted HTTPS repository
- **THEN** the original intent and Runner task retain the frozen project repository and base branch through catalog edits and replay
- **AND** the credential is encrypted at rest and delivered only to the currently authorized Runner in the claim response
- **AND** public data and durable execution payloads omit the secret, and revoking the host before claim prevents checkout

#### Scenario: Read and update ScyllaDB issue content within its project scope

- **WHEN** a caller reads or writes a requirement from an authorized project
- **THEN** the current issue record determines which project owns the content and which project candidate can return it
- **AND** stale scope evidence cannot publish a comment after the issue moves to another project
- **AND** creation with images publishes the complete validated manifest in one issue decision
- **AND** a partial image upload cannot be presented as a published requirement attachment set

#### Scenario: Keep assistant workbench records within the selected relational account authority

- **GIVEN** the selected and primary relational databases can assign the same numeric ID to different accounts
- **WHEN** a caller authenticates with the selected account and opens or changes assistant history, an active generation, a native approval, a session setting, or a personal scheduled task
- **THEN** the account's selected database supplies and updates those records together
- **AND** a primary-only conversation is unavailable to that caller
- **AND** local attachment cleanup preserves any file still referenced by either database

#### Scenario: Claim a scheduled assistant task through the selected relational store

- **WHEN** a manual request and the scheduler race to start the same task
- **THEN** the selected datastore checks the current task and commits one durable claim
- **AND** completion and its notification outbox record commit together, while a stale result cannot change a newer task execution or its conversation
- **AND** legacy task records remain readable under their original staleness rule and the current claim records its bounded execution lease

#### Scenario: Persist ordinary project schedules through the selected store

- **WHEN** authorized project callers or schedulers access ordinary schedules during concurrent execution
- **THEN** the selected store preserves project scope, Cron and timezone semantics, and commits an accepted claim with its execution record
- **AND** a failed history write rolls back the claim, and stale callers cannot overwrite later execution results
- **AND** terminal history, statistics and notification outbox entries commit together

#### Scenario: Review an execution through the selected relational evaluation stores

- **WHEN** an authorized reader opens evaluation history or a writer starts an evaluation of a completed run
- **THEN** the route uses the selected run, project policy, account and evaluation stores, with legacy evaluation identifiers still available in their original run scope
- **AND** a separately connected API can read the same persisted evaluation without access to an unrelated application's data
- **AND** role and workflow recommendations resolve only visible catalog targets, preserve shared originals, and guard versioned edits against concurrent changes
- **AND** a failed or unsupported selected store cannot cause a read or recommendation to use the default database

#### Scenario: Dispatch a pending project Issue from a native MongoDB project schedule

- **WHEN** a project writer enables a schedule for a published project workflow and a shared Runner, and the schedule is due
- **THEN** workers scan a bounded window in that project and claim at most one eligible pending Issue for that occurrence
- **AND** the schedule generation and captured Issue and workflow versions fence the dispatch, with current project and Runner authority checked before commit
- **AND** an accepted dispatch commits the original Issue Task, Run, and occurrence receipt in the same transaction
- **AND** a replacement uses the original occurrence after a claim expires, and a stale worker cannot commit a different outcome
- **AND** a project reader can retrieve scoped history including durable skipped occurrences and the original Task and Run identifiers

#### Scenario: Upgrade MongoDB to the project schedules catalog

- **WHEN** the operator upgrades an existing MongoDB execution catalog to the release that adds project schedules
- **THEN** the installer requires the API and Worker processes to stop and records the new collection and index migration in the existing ledger
- **AND** previous Issue calendar definitions and occurrence receipts remain readable and use their existing routes

#### Scenario: Publish ScyllaDB execution assets under their current scope

- **WHEN** a caller edits an Agent role and shares rules or Skills that it can share
- **THEN** the role, its prior revision and eligible sharing changes commit in one conditional catalog write
- **AND** the write preserves the scope of personal MCP servers and private assets from other projects
- **AND** revision list, read and restore requests are bound to the authorized role snapshot and cannot expose history across a project move or role recreation
- **AND** a Skill or MCP package publishes its complete file manifest with the authorized definition, and a stale snapshot cannot read or replace the package after its scope changes

#### Scenario: Manage MCP configurations through the selected fixed execution store

- **WHEN** an authenticated caller uses the ordinary MCP configuration routes on MongoDB or ScyllaDB execution
- **THEN** the selected adapter lists only configurations visible to the caller and preserves masked credentials during edits
- **AND** read-only project members cannot change that project's configurations, personal configurations remain owner-scoped, and global changes require a platform administrator
- **AND** batch import remains atomic, an outdated configuration snapshot cannot delete a replacement, and attachment requests use the current configuration scope

#### Scenario: Read the original ScyllaDB Runner timeline and current load

- **WHEN** the run store reads a native Shell run or the load of its assigned Runner
- **THEN** logs and observations come from the original Runner task under its recorded event cursor
- **AND** the run record supplies observation scope and the stored terminal proof matches the attempt and event cursor
- **AND** a stream can publish newly recorded log and observation events while the run revision stays unchanged
- **AND** waiting tickets, held reservations and actually running work are distinguished, including terminal work still occupying a slot during cleanup

#### Scenario: Approve the terminal gate of a ScyllaDB native workflow

- **WHEN** the original Runner completes a native Shell node before its terminal approval gate
- **THEN** the run partition commits the exact Runner attempt, opens the gate and relinquishes the Worker lease in one conditional decision
- **AND** the Runner reservation stays occupied while a gate is waiting, including after Worker or API restart
- **AND** a writer in the run's project can approve the expected gate attempt and the decision retains the authenticated reviewer and the submitted note
- **AND** a stale attempt, a competing decision or a user without approval rights cannot replace that decision
- **AND** a retry of the original dispatch key resolves the same run, and the Hub can consider that dispatch settled after its original cleanup and reservation release are confirmed

#### Scenario: Continue a native ScyllaDB Shell chain through an intermediate approval

- **WHEN** a supported native Shell chain pauses at an intermediate gate and a project writer approves the current attempt
- **THEN** a Worker with the current ownership generation continues the original run from the saved workspace on the same Runner
- **AND** the earlier Runner attempt, original dispatch key, and original Hub task retain their identities
- **AND** rejection or cancellation leaves successor nodes unexecuted and follows the original cleanup and settlement path

#### Scenario: Return a ScyllaDB native Shell run to its configured predecessor

- **WHEN** a project writer rejects the current terminal gate of a supported repository-free native Shell workflow with a configured rework target
- **THEN** one run-partition decision preserves the original run, dispatch key, reservation and prior attempt evidence, and records the next Shell task for the same Runner and workspace
- **AND** the next task verifies the original workspace identity and the current Worker generation, and a stale lease or gate attempt cannot commit a result
- **AND** prior attempts remain visible with their original events and artifacts, while the next successful Shell attempt opens the next approval gate
- **AND** a live capture prevents rework, while a saved or expired capture stays bound to its original attempt and its stale lease cannot publish
- **AND** a successor may save and restore its own checkpoint after the final approval without reusing the original archive as current restore authority
- **AND** an incompatible checkpoint or Runner, a changed target, or a reached rework limit leaves the original pending run and its history intact

#### Scenario: Recover the original ScyllaDB native Runner workspace from a checkpoint

- **WHEN** a project writer captures a supported native Shell workspace while its final approval is pending
- **THEN** the original Runner verifies the physical workspace identity and exports chunks of a bounded archive
- **AND** the execution database verifies the archive and publishes one immutable reference using the live lease and original run partition
- **AND** approval waits while a capture lease is live, and an expired or replaced lease cannot publish a capture or restore result
- **WHEN** a project writer requests recovery after original approval, Runner cleanup and reservation release have succeeded
- **THEN** the original Runner recovers the exact saved archive and acknowledges its checksum-bound receipt, including on an exact retry after a lost reply
- **AND** authorized project readers can see the outcome from another API instance, while the original approval, cleanup receipt, Runner release and run identity are preserved
- **AND** archive bodies and lease coordinates are excluded from public status payloads

#### Scenario: Recover a ScyllaDB workspace through a second API instance

- **WHEN** the originating API receives a workspace request and the original Runner is only connected to its configured peer API
- **THEN** the originating API forwards the operation once before delivery and the receiving API uses the Runner socket it already owns
- **AND** a receiver verifies the service credential, current account and project access, original Runner session, and current project share before sending the operation to the Runner
- **AND** a transfer request carries its lease coordinates and bounded operation data while the receiving API resolves the Runner, workspace identity and immutable archive from the authoritative run
- **AND** a transfer opened under one lease cannot read, write, commit or close a handle opened under another lease
- **AND** a dropped response after delivery does not trigger another socket send or a further peer hop
- **AND** a project reader can browse the verified restored workspace through the originating API when the original Runner remains connected to the receiving API

#### Scenario: Settle revoked work at the front of a fixed Runner queue

- **WHEN** the scheduler considers a queued run whose project or Runner grant was revoked
- **THEN** it records the rejection without reserving a slot or changing an existing dispatch receipt's identity
- **AND** a subsequent eligible run can obtain the next available slot
- **AND** temporary loss of a Runner or database connection leaves pending work recoverable

#### Scenario: Preserve account and API token authorization

- **WHEN** an existing account signs in or presents an API token after an execution database switch
- **THEN** authentication resolves the same account ID and current role
- **AND** an expired, revoked, or unknown token cannot authenticate
- **AND** project and Runner authorization use that account's current membership

#### Scenario: Revalidate ScyllaDB execution identity and project grants

- **WHEN** another API instance reads a signed session or presents a personal token after account or project permissions change
- **THEN** auth reads the original account identity and its current platform role
- **AND** project access reads the current owner and roster even if a listing still has an older membership candidate
- **AND** a conflicting token ID or hash cannot take over an issued token, and a token candidate cannot authenticate, appear in another owner's list, or revoke the original token
- **AND** ordinary catalog migration preserves existing run IDs, run state and the already applied migration history

#### Scenario: Edit and publish an execution workflow

- **WHEN** two authorized editors update the same workflow revision
- **THEN** one save commits the new definition and its preceding revision atomically, and the competing save returns a conflict
- **AND** repeated publication of the same saved definition returns the same release version
- **AND** restoring a revision keeps its history and does not modify a generic template's bundled assets

#### Scenario: Use the execution catalog from a run

- **WHEN** a run resolves a role, rule, skill package, MCP definition, or sandbox
- **THEN** the selected backend applies the same project sharing and personal ownership rules
- **AND** file bytes match the published catalog manifest
- **AND** a failed or interrupted package replacement leaves the previous published files readable
- **AND** a shared role and the changes to its directly bound assets commit atomically

#### Scenario: Resolve a project's repository and credentials for dispatch

- **WHEN** a workflow starts against a project's configured repository and project credentials
- **THEN** the selected execution backend resolves repository ownership and the current access to each credential
- **AND** repository metadata excludes credentials, and workflow definition and management responses expose only credential identifiers and variable names
- **AND** disabled, archived, conflicting, or foreign credential bindings prevent the requested values from reaching the Runner

#### Scenario: Bind a project notification Bot to a workflow

- **WHEN** a project maintainer saves a workflow notification binding
- **THEN** the bound Bot belongs to the project and has a configured recipient eligible for that binding
- **AND** notification credentials remain separate from definition and workflow metadata

#### Scenario: Recover control of a fixed Runner execution

- **WHEN** a keyed dispatch starts on a fixed Runner and the execution control process stops heartbeating
- **THEN** a live worker can reconcile the original dispatch and find its child runs using their recorded parent ID
- **AND** a stale owner cannot use the previous lease generation to overwrite a decision
- **AND** the worker registry excludes expired entries from wakeups even before the database removes them
- **AND** the Runner's task receipt, events and artifacts stay attached to the original run

#### Scenario: Recover a queued fixed dispatch and its workspace

- **WHEN** capacity becomes available or an execution worker restarts
- **THEN** the worker finds the oldest eligible dispatch in each fixed Runner queue using the selected database
- **AND** a revoked project grant or Runner session cannot be used to start a queued run
- **AND** competing processes cannot replace an active workspace lease or publish a retired checkpoint
- **AND** a failed or interrupted checkpoint write leaves an earlier valid checkpoint available for restore

#### Scenario: Restore a fixed Runner workspace from a second execution API

- **WHEN** an authorized project writer requests async recovery of a saved workspace through a MongoDB execution API
- **THEN** the API uses the original run and a current checkpoint lease for the restore
- **AND** an API without the Runner's socket can use a configured trusted API peer, which verifies the original Runner binding and the current lease before sending a restore operation
- **AND** forwarding to a peer is limited to operations that have yet to be sent to a Runner
- **AND** either API can report the durable restore state, and ready requires confirmation from the original Runner
- **AND** authorized project readers can read the restored file while viewers and other projects cannot initiate the restore
- **AND** normal cleanup preserves the restored workspace until its idle period expires or the workspace is released

#### Scenario: Assign a queued run to an eligible project Runner

- **WHEN** a project member submits a keyed dispatch for automatic Runner assignment
- **THEN** the database records one run and keeps its original queue order and dispatch key while no compatible project Runner has a free slot
- **AND** competing workers check live Runner sessions, current project grants, execution requirements and capacity before atomically reserving a slot
- **AND** an older compatible fixed dispatch retains priority on its Runner
- **AND** the queue survives a worker restart and the chosen Runner stays attached to the original run after the first execution lease
- **AND** if the ScyllaDB placement becomes invalid before the first execution lease, a replacement worker fences the old offer and reconciles its slot before choosing another Runner
- **AND** the original dispatch receipt and queue position survive the reassignment, and a retired offer cannot grant an execution lease

#### Scenario: Automatically place a ScyllaDB LOOP with attached child runs

- **WHEN** a project writer dispatches a published, supported nested LOOP through project automatic assignment
- **THEN** the same original Run and FIFO position remain unassigned until a shared Runner supporting family tasks and recoverable workspace cleanup has a free slot
- **AND** the first authorized Worker pins that Runner, and the parent and child run on the same slot and workspace through approval and Worker recovery
- **AND** the automatic queue can retire its projection after the original command transfers its grant, without requiring the family head to exist or releasing the Runner slot
- **AND** the Hub dispatch key resolves the same Run during replay and writes back only the reviewed task after Runner cleanup and slot settlement

#### Scenario: Settle a ScyllaDB project-auto cancellation before the first execution lease

- **WHEN** the coordinator cancels an automatic placement before its first execution lease
- **THEN** the authoritative Run records cancellation before the older Runner offer is fenced or its reserved slot is released
- **AND** a replacement worker recovers the original placement and reconciles any pending receipt against the same run and dispatch identity
- **AND** a stale prepared claim cannot grant an execution lease after cancellation, and an already-issued first lease retains its runner binding and cleanup obligations

#### Scenario: Execute a nested LOOP in the parent Runner workspace

- **WHEN** an authorized run reaches a nested LOOP node in the project
- **THEN** the backend records the child and its link to the parent node attempt atomically
- **AND** the child inherits the parent's project authority, Runner and workspace without acquiring an additional run slot
- **AND** a restarted worker rejoins the same child while a stale parent lease cannot add another child to that attempt
- **AND** a stale child worker cannot enqueue Runner work for a newer lease generation or node attempt
- **AND** recovery preserves an attached approval gate and routes a detached child into cancellation without restarting its work
- **AND** the execution workbench can navigate between the child and the parent node using project-scoped access
- **AND** after any child gate is approved the original parent consumes the child artifacts and its dispatch receipt reports the outcomes to the same Hub task

#### Scenario: Dispatch and approve from the execution workbench

- **WHEN** a project member dispatches a workflow to an eligible Runner and an authorized reviewer approves the resulting gate
- **THEN** a second API instance can recover the original dispatch, run state, decision and approval artifact from the selected execution backend
- **AND** project viewers can inspect the run after authorization and cannot submit a decision
- **AND** a waiting gate can accept a decision on its exact revision when the Worker releases the same lease generation
- **AND** repeating a decision prepared for an earlier node state cannot change the recorded result

#### Scenario: Start production fixed Runner execution on the selected MongoDB catalog

- **WHEN** an operator starts the execution binary with the MongoDB runtime connection
- **THEN** it audits the selected execution catalog before opening a listener
- **AND** the process requires an explicit initialization or upgrade when catalog history is missing or pending
- **AND** authenticated fixed Runner work uses the selected MongoDB storage for dispatch, execution and approval
- **AND** unavailable operations return an explicit error without persisting a parallel SQL record

#### Scenario: Check out the project repository on the fixed Runner

- **WHEN** an authorized account dispatches a project workflow with a saved HTTPS default repository to a compatible fixed Runner
- **THEN** the execution service freezes the project's repository identity, origin and base branch at dispatch and reuses that snapshot on replay
- **AND** a live claim may resolve only the dispatch account's HTTPS credential and approved addresses for the origins in that snapshot
- **AND** the Runner verifies TLS, checks out the recorded base into the task workspace and leaves the origin unchanged
- **AND** credential plaintext stays out of queued payloads, run projections, workflow processes and artifacts
- **AND** approval and artifact download refer to the original run, and the Hub retains the association with the original task

#### Scenario: Deliver a fixed Runner workflow notification

- **WHEN** a fixed Runner workflow reaches a configured review or terminal event with an eligible notification recipient
- **THEN** the execution backend commits the event and its delivery record together
- **AND** a sender claims a lease and checks the current project membership, bot, tenant, binding and credential version before starting the provider request
- **AND** a provider receipt updates the original delivery without changing the run approval or Hub status
- **AND** a definite non-delivery can retry, and an interrupted or ambiguous send is recorded as unknown without an automatic duplicate
- **AND** an authorized manager can confirm receipt for the original generation, with the same result when a keyed confirmation is replayed
- **AND** only authorized project users can read the delivery history

#### Scenario: Link and verify a private notification recipient

- **WHEN** a project member starts binding from a private message received on the authenticated provider stream
- **THEN** the execution service validates the bot, tenant and leased receiver before issuing an expiring link scoped to the original sender
- **AND** the signed-in project member claims the link in the browser and only the same private sender can confirm that browser proof
- **AND** a newly bound recipient is selectable for a test, and only a positive provider receipt makes it eligible for workflow notifications
- **AND** repeating the same keyed trial recovers its receipt without another provider request
- **AND** revoking the account removes its notification eligibility, and a stale receiver or a replayed message cannot recreate it

#### Scenario: Save issue content with attachments and comments

- **WHEN** an authorized project member creates a requirement with images or adds a comment
- **THEN** the selected backend stores the issue and references to all verified images atomically
- **AND** the image list and downloads are scoped to that issue and project
- **AND** an interrupted write leaves no visible issue with a partial image list
- **AND** comment history is ordered by its stored timestamp and identifier, with author identity intact

#### Scenario: Read scoped MongoDB issue and timing evidence

- **WHEN** the issue workbench or a reporting adapter requests issue evidence for permitted projects
- **THEN** the MongoDB reader selects those projects before decoding documents, and preserves the issue ordering and lifecycle values used by the workbench
- **AND** an empty explicit scope returns no issues, whereas a storage failure inside a permitted project is returned to the requester
- **AND** a timing projection reads the complete selected Run event history in durable position order without loading raw output or unrelated Runs
- **AND** the timeline and future report calculations use the same timing evidence for retries, pauses, and terminal events

#### Scenario: Import and refresh a TAPD issue in MongoDB execution

- **WHEN** a project writer uses the configured project's TAPD connector to import or refresh a work item
- **THEN** the store uses the indexed workspace, item kind, and external ID to resolve the original issue, checking current project authority and connector revision at commit
- **AND** the issue change and its audit entry commit together, retries retain the original issue ID, and a competing project or ambiguous historical binding cannot claim that source item
- **AND** an offline catalog upgrade retains archived issue payloads and IDs while indexing their source evidence, without resolving duplicates by backfill order
- **AND** the first-party workbench uses Rust SDK operations and exposes the actions only when the current backend and project support them and the user can write to the project

#### Scenario: Preserve MongoDB merge request observations for business reporting

- **WHEN** the tracker records an observation from the configured code host for a registered delivery in MongoDB
- **THEN** MongoDB retains the host identity, original issue link, first registrant, and exact host merge time
- **AND** an older observation cannot replace a newer state, and a repeated merged observation without a time preserves the known host time
- **AND** business reporting resolves observations through the currently authorized issue projects, and a migration either verifies these rows are represented or rejects the export

#### Scenario: Ingest an execution observation with a project source credential

- **WHEN** a reporting client submits a completed external execution to a configured data source
- **THEN** the selected backend validates the data source inside the write transaction and records the project and user from its persisted mapping
- **AND** the source credential can submit observations only, and revocation or expiration fences further submissions
- **AND** an exact replay returns its original identity, conflicting record or execution identifiers return HTTP 409, and authorized analytics can still read historical observations after source revocation

#### Scenario: Stage a settled ScyllaDB cancellation with no Runner attempt in MySQL

- **WHEN** a fixed Run has been cancelled after its Worker grant and before a Runner ever received its script task
- **THEN** the sealed reverse export requires the matching zero-attempt terminal task, current Run command, and exact released admission ticket
- **AND** the offline MySQL candidate preserves the original Run and dispatch key, records the cancellation without a cleanup timestamp, and archives the terminal Runner task
- **AND** source-free verification reproduces the original candidate receipt and reconciliation reports the cancelled task with no cleanup receipt
- **AND** expired or claimed Runner attempts still require the corresponding terminal and workspace evidence before offline migration

#### Scenario: Read business domain aggregates from the selected execution store

- **WHEN** a user opens the business domain report by domain, unclassified projects, or all permitted domains
- **THEN** the report checks the current domain and project attribution before selecting the projects used for aggregation
- **AND** a domain manager or viewer sees only the authorized domain aggregates, while the owner of an unclassified project can see that project's aggregates
- **AND** each backend uses the same reporting rules for issue completion, execution attempts and their events, token usage, and merge request state and timing
- **AND** the completion window preserves earlier attempts that contribute to in-window delivery, and unavailable timing evidence follows the documented missing and estimated sample rules
- **AND** the report uses the selected store's data sources and an empty authorized project set yields zero results
- **AND** the report returns aggregate data with project and domain names and preserves detail permissions

### Requirement: Execution SDK coverage

All first-party execution business API requests SHALL use the Rust SDK through a native binding or browser WASM. API permission and scope decisions SHALL remain on the Go services.

#### Scenario: Use the same operation on desktop and web

- **WHEN** a user invokes the same business operation in Tauri or a browser
- **THEN** the SDK uses the same request and response contract, command ID, error mapping and stream cursor semantics
- **AND** each transport uses its authorized session and keeps backend service credentials private

#### Scenario: Check migrated application entry points

- **WHEN** the workbench, chat or a supported legacy page uses an execution operation
- **THEN** its call uses the generated Rust operation through its native or WASM binding
- **AND** CI verifies the operation inventory, generated contract and frontend call path
