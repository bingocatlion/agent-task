## ADDED Requirements

### Requirement: Replayable live task views

Hub SHALL support authorized replay of commit-ordered project events with a consistent snapshot watermark and resumable cursor. Existing polling clients SHALL retain their supported semantics.

#### Scenario: Restore a disconnected board

- **WHEN** a project member reconnects with a previously seen event cursor
- **THEN** Hub returns the subsequent visible events or the snapshot recovery path, and the board deduplicates repeated deliveries

#### Scenario: Use desktop task controls by keyboard

- **WHEN** a user uses the keyboard to perform the supported board move while the task version changes
- **THEN** the UI presents the same controls and version conflict outcome as pointer input

#### Scenario: Preserve read-only task context while the Hub is unavailable

- **WHEN** the currently authorized interface loses its connection after reading a project snapshot
- **THEN** it presents that project's cached task summaries with the last synchronization time, hides write controls, and refreshes the project before restoring those controls
- **AND** a confirmed authentication or authorization failure clears the affected snapshot

#### Scenario: Migrate an installed Mac owner's credential

- **WHEN** a signed macOS desktop build starts with an existing local Owner token file
- **THEN** the desktop stores and verifies the same token in Keychain before removing the file, and the previous credential and project data remain usable after restarting the app

#### Scenario: Notify only for new events while subscribed

- **WHEN** an authorized user enables notifications for a local project and the Hub records new review handoffs or expired leases
- **THEN** the native worker submits count-only notifications, persists the event position across restarts, and excludes previously acknowledged events and unsubscribed projects
- **AND** a poll started before unsubscribe cannot submit a notification after that change has committed

#### Scenario: Update tray totals while the desktop is running

- **WHEN** the selected local project changes its pending reviews, work in progress, or Agent presence
- **THEN** the native tray reflects those counts and exposes explicit actions to reopen the workspace and quit

### Requirement: Versioned effective project rules

Hub SHALL combine authorized rule layers deterministically, expose the active version and source, and constrain file sync to validated managed portions.

#### Scenario: Publish new rules without changing a pinned project

- **WHEN** an authorized editor saves draft revisions and an authorized publisher freezes them as the next rule set release
- **THEN** drafts are invisible to ordinary readers before publication, projects that follow the release advance together, and pinned projects retain the selected versions and source information

#### Scenario: Work with the rule library in the management interface

- **WHEN** an Owner, delegated browser editor or reader opens the rule library for an authorized project or repository
- **THEN** the interface shows only permitted draft and release selections, provides a file tree and comparison of readable versions, and exposes project binding, ordering and override operations to the authorized identities

#### Scenario: Preserve concurrent configuration and draft changes

- **WHEN** an Owner attempts to publish an inspected draft or replace or remove an inspected binding after another request changed it
- **THEN** Hub rejects the stale operation and retains the newer state for review

#### Scenario: Recheck a delegated rule mutation after revocation

- **WHEN** one Hub revokes a versioned object and channel grant while another Hub has authenticated but has yet to commit the delegated operation
- **THEN** the operation checks the current grant in the same transaction and rejects the mutation if the revocation committed first

#### Scenario: Sync to a locally edited rule file

- **WHEN** an Agent syncs a changed rule release to a locally modified managed block
- **THEN** the client shows a conflict and preserves user content until an explicit resolution

#### Scenario: Resolve a task-specific rule from the persisted task labels

- **WHEN** an authorized Agent reads a task with a matching label and the project has published a matching rule variant
- **THEN** the task-aware rules and resume context include that variant while the static workspace files retain only static rules

#### Scenario: Replace the set of scoped files in a workspace

- **WHEN** an authorized user syncs a new file manifest with a scoped rule removed or changed
- **THEN** the client generates target-appropriate scope information, preflights all managed paths, and retires only obsolete files whose ownership and content are verified or whose conflict the user explicitly resolves

#### Scenario: Confirm the installed rule manifest for a specific workspace

- **WHEN** an authorized client verifies its written workspace files and reports their manifest digest with an expected receipt revision and request ID
- **THEN** Hub checks the current scoped manifest, records the confirmation exactly once, and shows an older acknowledged manifest as out of date after a later publication

#### Scenario: Show an out-of-date workspace on the rules page

- **WHEN** a workspace has confirmed its installed files and its applicable rule content changes
- **THEN** the rules page warns authorized readers for that workspace, preserves workspace visibility boundaries, and clears the warning after a fresh confirmation

#### Scenario: Resume a task after its effective rules change

- **WHEN** an authorized Agent supplies the last effective rules digest for the same task and client target to `hub-resume`
- **THEN** Hub compares the digest to the current task rules and, if different, identifies the stale baseline and tells the Agent how to reload applicable rules

#### Scenario: Detect changed rules while claiming or renewing work

- **WHEN** an Agent claims or heartbeats a task with a rules digest previously read for the same task and target
- **THEN** Hub includes the current digest and change flag for that task when its rules can be rendered, or returns a rule status error alongside the successful lease response

#### Scenario: Render a rule with a missing variable

- **WHEN** an effective template requires a variable absent from the selected release and authorized context
- **THEN** the Hub reports a render error and preserves any previously synchronized workspace file

### Requirement: Authorized knowledge protection and recovery

Hub SHALL store versioned notes, documents, and memory with applicable access controls and encrypted protected content. A reader SHALL receive results filtered with current permissions.

#### Scenario: Restore five supported file types on a second machine

- **WHEN** a permitted operator restores a backup into a remapped workspace
- **THEN** all selected supported files are recoverable with their versions and unchecked traversal and symlinks are rejected

#### Scenario: Revoke permission when the search index is stale

- **WHEN** a stale candidate references an unreadable memory item after revocation
- **THEN** Hub omits inaccessible content and details from results

#### Scenario: Rebuild a lost projection after committed changes

- **WHEN** a Hub loses its local search projection while a peer publishes or retires a memory revision
- **THEN** the local Hub rebuilds or catches up from committed data and rechecks the current authorization and visible revision before returning text

#### Scenario: Delete and recreate a versioned memory key

- **WHEN** an authorized caller deletes a memory at the expected version and retries the same request ID
- **THEN** Hub returns the original receipt and hides the deleted revisions from direct reads and history
- **AND** a later write may recreate the key by supplying the last version and MUST allocate a higher revision

#### Scenario: Use a persistent candidate index across Hub instances

- **WHEN** a Hub searches project or task memory while another instance committed a replacement or deletion, or the candidate index uses different key material
- **THEN** Hub rechecks authorization, the current visible revision and the exact substring in decrypted authorized text
- **AND** a missing, incomplete, or mismatched projection does not exclude a matching authorized revision

#### Scenario: Continue a memory catalog or export on a peer Hub

- **WHEN** an authorized operator continues listing or exporting a page on another instance of the same Hub deployment
- **THEN** the cursor returns the next latest visible entries for the same tenant, identity, filters, and format
- **AND** the catalog and search omit retired revisions, and Agent callers cannot see other Agents' private entries
- **AND** an export page stays within 2 MiB and provides a continuation when more entries are available

#### Scenario: Retain referenced data during cleanup

- **WHEN** the Owner applies the project's retention policy in the presence of pinned revisions, review references or a graph backup in progress
- **THEN** Hub retains protected history and active graph objects, and removes only eligible file revisions and unreferenced objects beyond the protection window

#### Scenario: Submit a file from a workstation with a pruned base revision

- **WHEN** an offline workspace submits a divergent file based on an expired revision already removed from storage
- **THEN** Hub stages the incoming file for review, preserves the submitted base version number, reports the current revision, and requires the current version and its deletion state when accepting a decision

#### Scenario: Preserve a graph throughout database and object backup

- **WHEN** a backup captures SQL metadata and copies graph objects while an Owner attempts cleanup
- **THEN** Hub protects all graph objects until the backup finishes copying and verifying them
- **AND** a backup that waited for cleanup selects its database snapshot after obtaining protection

### Requirement: Versioned workspace memory synchronization

Hub SHALL synchronize supported text files against their observed versions. It SHALL preserve divergent candidates for explicit Owner review and validate the current head and deletion state before applying a decision. Clients SHALL preserve local edits and reconcile missed replies with stable request identities.

#### Scenario: Retry an offline edit across two workstations

- **WHEN** one mapped workspace is edited while Hub is unavailable and automatic synchronization is running
- **THEN** the client retries, publishes the revision once, and the other workspace applies the same revision after connectivity returns

#### Scenario: Review diverged workspace changes

- **WHEN** two workspaces submit different edits based on the same previous version
- **THEN** Hub preserves the published revision, lets the Owner inspect the base, current and incoming text, and publishes a reviewed merge only after checking the current version

#### Scenario: Preserve managed rules during memory synchronization

- **WHEN** a supported local file includes centrally managed rule content
- **THEN** workspace memory synchronization transfers only user-maintained text and keeps the managed rule content in place when applying updates

### Requirement: Versioned repository branch inventory

Hub SHALL keep a project- and repository-scoped inventory of all remote branches visible to the repository connection. Each complete observation SHALL include branch heads and the default branch declared by the bound remote. Hub SHALL publish an observation atomically after checking its expected inventory version.

#### Scenario: Discover a newly pushed development branch

- **WHEN** a development branch exists only in one Agent workspace and is later pushed to the bound remote
- **THEN** the shared inventory includes it and its exact head after the next successful observation of that remote

#### Scenario: Publish a default branch rename and rewritten branch heads together

- **WHEN** an authorized connection submits a complete observation after a default branch rename, branch deletion, or force-push
- **THEN** an authorized reader sees a single inventory version containing the new default and updated active branches

#### Scenario: Preserve inventory when collection fails or races

- **WHEN** listing Git refs fails, returns a partial result, or an observation has an outdated expected version
- **THEN** Hub retains the last committed inventory without treating absent branches as deleted

### Requirement: Commit-scoped code graph publication

Hub SHALL bind each immutable graph snapshot to an authorized repository, exact commit and indexing profile. Each repository binding SHALL have one baseline pointer to its default branch's latest ready full graph, with coverage metadata. Development heads SHALL support independent indexing.

#### Scenario: Rebuild the total graph automatically

- **WHEN** automatic default indexing is enabled and a successful observation reports a new default branch head
- **THEN** the indexer builds a complete graph for that commit within the supported scope and Hub makes it the baseline only after validation

#### Scenario: Publish the newest default branch graph after overlapping builds

- **WHEN** the default branch advances while two builds run and the older build finishes last
- **THEN** its result may be retained as historical data and the current graph continues to report the newly indexed commit

#### Scenario: Report a default graph while its replacement builds

- **WHEN** a default branch head is newer than the latest ready graph of that branch
- **THEN** Hub reports the observed head and the indexed commit separately and marks the prior graph stale

### Requirement: Explicit code graph query scope

An authorized MCP reader SHALL be able to choose a branch, exact commit, or the default branch baseline. Responses SHALL identify the graph version, source scope and indexing freshness. Branch requests without a matching graph SHALL return their known build or availability state, and readers may explicitly select the default branch baseline.

#### Scenario: Discover and query a baseline before a development branch is indexed

- **WHEN** a project reader has a project ID and works on a remote development branch whose head is known but has no indexed graph
- **THEN** the reader can discover repository bindings and the permitted branch inventory through MCP, then explicitly query the default branch graph with its actual branch and snapshot commit

#### Scenario: Compare two diverged branches from a developer worktree

- **WHEN** the Agent queries a symbol from an indexed development branch and separately selects the repository default branch baseline
- **THEN** each response cites its own exact commit, symbol locations and relationships

#### Scenario: Refresh the baseline without changing a development branch graph

- **WHEN** the default branch advances and Hub publishes its newly indexed graph while an indexed development branch keeps the same head
- **THEN** a default-scope MCP query returns the new default branch commit, a branch-scope query continues to return the development branch graph, and an authorized commit-scope query can still read the prior default commit while retained

#### Scenario: Reject graph lookups after access revocation

- **WHEN** an Agent tries a cached branch, commit or snapshot reference after losing access to that source scope
- **THEN** Hub returns no protected symbols, ref details or artifact URL
