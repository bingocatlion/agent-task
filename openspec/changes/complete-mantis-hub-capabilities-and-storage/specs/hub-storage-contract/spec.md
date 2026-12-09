## ADDED Requirements

### Requirement: Consistent domain commands and compatibility

The Go Hub SHALL use typed domain commands and reads with engine adapters, while preserving published API and SQLite data compatibility. Each protected commit SHALL enforce the applicable task, grant, dependency and lease conditions.

#### Scenario: Claim with a stale candidate view

- **WHEN** a candidate index reports ready work whose dependency or authorization has changed
- **THEN** the command consults the authoritative conditions and cannot publish an ineligible claim

#### Scenario: Run multiple clients against one task

- **WHEN** clients concurrently request the same eligible task
- **THEN** exactly one active lease is issued and all accepted results respect a consistent task version

### Requirement: Durable idempotency and side effects

The selected authority SHALL commit the applicable state, receipt, event and outbox together. An ambiguous commit SHALL preserve the stable request key for reconciliation and prevent duplicate effects.

#### Scenario: Retry a request after a transport disconnect

- **WHEN** storage commits a request and the API loses its response
- **THEN** the same request and payload return the original authorized receipt, and a different payload on that key is rejected

#### Scenario: Retry a keyed command through stdio MCP

- **WHEN** the stdio bridge loses the response or receives an unknown-commit result for a supported command with its receipt identity
- **THEN** the bridge may make one recovery call with the same tool, arguments, and authorized session
- **AND** the bridge does not automatically repeat a write whose receipt identity is missing or whose response definitively rejects the request

#### Scenario: Recover a ScyllaDB write after losing quorum

- **WHEN** a ScyllaDB tenant command cannot read the required quorum before attempting publication
- **THEN** Hub reports retryable storage unavailability without committing a task, receipt, or event for that request
- **AND** after quorum recovers the original request can commit once, and a peer can replay its receipt without duplicating the event

#### Scenario: Retry an already superseded claim

- **WHEN** an Agent replays a receipt key after its original lease has expired, been released, or been replaced
- **THEN** Hub returns the identifiable lease failure without claiming more work or returning an obsolete lease credential

#### Scenario: Replay a manual Runner selection that found no eligible task

- **WHEN** the Hub commits an empty manual Runner reservation and the Agent repeats the same request after eligible work arrives
- **THEN** the original authorized request returns its empty result without a new lease, claim event or Runner outbox entry
- **AND** a different input under the original key returns `CONFLICT`
- **AND** supported storage transfers preserve the binding to the original result

#### Scenario: Recover the original lease recovery ticket after a lost response

- **WHEN** an authorized Agent retries ticket preparation with the original credential, project, task, lease generation and request ID
- **THEN** Hub returns the original ticket and expiry while the ticket remains current, unconsumed and unexpired
- **AND** the ticket digest, encrypted receipt and issuance audit event commit together
- **AND** another task or generation under the same request ID returns `CONFLICT`
- **AND** a replaced, consumed, expired or invalidated ticket returns `LEASE_LOST` when the Agent still has request access
- **AND** supported transfers preserve the original request binding and enforce the destination lease state

#### Scenario: Recover a workspace backup after a lost response

- **WHEN** the Owner retries a workspace backup with the original project, machine, path, content, expected version and request ID
- **THEN** Hub returns the original backup version while that revision remains readable
- **AND** the backup, applicable project event and receipt commit together and survive supported transfers
- **AND** changed command parameters return `CONFLICT` and a pruned or retired revision returns `NOT_FOUND`
- **AND** after physical pruning, a supported transfer preserves the request binding and the later file head

#### Scenario: Replay a file-only retention batch after more revisions become eligible

- **WHEN** the Owner retries an applied workspace file cleanup with the original request ID and normalized policy
- **THEN** Hub returns the first batch result, including an empty result, and preserves revisions that became eligible later
- **AND** changing a policy parameter under the same project and request ID returns `CONFLICT`
- **AND** a preview reads current eligibility and leaves the identifier available for execution
- **AND** the deletions, applicable audit event and receipt commit together and survive supported transfers

#### Scenario: Replay a workspace file protection change after a later update

- **WHEN** an Owner retries pinning or unpinning a workspace file with the original request ID and exact revision coordinates
- **THEN** Hub returns the first acknowledgment and preserves the current retention protection, including after the revision is pruned
- **AND** changing the file, revision or protection flag under the same project and request ID returns `CONFLICT`
- **AND** the protection change, project audit event and acknowledgment commit together
- **AND** supported storage transfers preserve the acknowledgment and current protection

#### Scenario: Replay a repository binding by canonical coordinates

- **WHEN** an Owner retries a committed repository link with the original request ID and equivalent Git remote and OpenSpec root
- **THEN** Hub returns the original binding ID, including an existing ID preserved by a storage transfer, and does not append a second event
- **AND** reusing the same request ID in the same project with a different remote or OpenSpec root returns a conflict

#### Scenario: Replay a selective credential revocation

- **WHEN** the Owner retries a committed revocation using the same Agent, token ID and request ID
- **THEN** Hub returns the original acknowledgment without a second audit event
- **AND** using the same request ID for a different token in the same home project returns a conflict and leaves that token unchanged
- **AND** the acknowledgment and credential fence remain effective after a supported storage transfer

#### Scenario: Recover immediate primary credential rotation across API entry points

- **WHEN** the Owner retries a committed immediate rotation with the same Agent, default lifetime, zero grace and request ID through a compatible or explicit entry point
- **THEN** Hub returns the original replacement and expiry while it remains the current active credential
- **AND** rotation, immediate revocation of the prior primary, the audit event and the encrypted receipt commit together
- **AND** changing the command parameters or replacing, revoking or expiring the credential prevents recovery of the saved bearer

#### Scenario: Replay a project grant after a newer revision

- **WHEN** an Owner retries an update or revocation with the same target project, Agent, expected version, parameters and request ID
- **THEN** Hub returns the saved revision without changing the current grant, restoring access or publishing another audit event
- **AND** using the same request ID for a different Agent, operation, role or expected version in the same project returns a conflict
- **AND** a supported storage transfer preserves the historical result and the current authorization state

#### Scenario: Recover an Owner-created Agent or Reviewer

- **WHEN** an Owner retries a committed Agent or Reviewer creation with the original project, role, name and request ID
- **THEN** Hub returns the original identity, bearer and expiry while that bearer remains the current active primary credential for the original role
- **AND** the Agent, primary grant, credential, creation event and encrypted receipt belong to one commit
- **AND** changed command parameters, a different Owner credential, or a superseded, revoked or expired primary credential cannot disclose the saved bearer
- **AND** a supported storage transfer preserves the receipt without restoring an old credential

#### Scenario: Replay a single checklist import after task state advances

- **WHEN** an Owner retries a published single-file OpenSpec checklist with its original request ID, source and ordered entries
- **THEN** Hub returns the original task response while preserving the current plan revision, task state and project cursor
- **AND** reuse with a changed source digest, goal, entry order or checkbox returns a conflict
- **AND** the checklist, tasks, dependencies, project event and every response fragment are committed or rolled back together
- **AND** a supported storage transfer preserves the original response for an authorized replay

#### Scenario: Recover a project creation after a lost response

- **WHEN** an Owner replays a project creation with the same target project, dependency policy and request ID
- **THEN** Hub returns the original project and policy without another creation event
- **AND** changing the policy under the original key returns a conflict
- **AND** the project, any initial Owner grant, creation event and receipt are committed together
- **AND** supported storage transfers preserve the receipt

#### Scenario: Recover an unused Agent enrollment code

- **WHEN** the same authorized Owner retries a keyed invitation issuance with the same project, scope and approval mode
- **THEN** Hub returns exactly the original code and expiry while the invitation remains unused and unexpired
- **AND** changing scope or approval mode, authenticating with a different Owner credential, or retrying after use or expiry cannot disclose the saved code
- **AND** the invitation digest, issuance event and encrypted receipt are committed together
- **AND** supported transfers preserve the receipt and the invitation's current eligibility

#### Scenario: Recover a direct enrollment after its invitation was consumed

- **WHEN** the enrollment client retries with the original direct invitation, Agent name, request ID and independent client proof before the invitation expires
- **THEN** Hub returns the original identity and credential while that credential remains the active primary for the invitation's project and scope
- **AND** invitation consumption, initial Agent authority, credential, audit event and encrypted receipt commit together
- **AND** possession of the invitation alone or a different request ID or proof cannot recover the original credential
- **AND** approval invitations and expired, revoked or replaced credentials cannot be recovered through this flow
- **AND** a supported storage transfer preserves the enrollment receipt and the current credential fence

#### Scenario: Recover an Agent deactivation after a replacement credential was issued

- **WHEN** an Owner replays an Agent deactivation using the same Agent and request ID in its primary project
- **THEN** Hub returns the original acknowledgment without changing current credentials or publishing another audit event
- **AND** using that request ID for a different Agent in the same primary project returns a conflict
- **AND** deactivation, applicable credential or dispatch fencing, audit and receipt commit together
- **AND** supported transfers preserve the receipt without reapplying the old deactivation

#### Scenario: Recover project rule settings after a later edit

- **WHEN** an Owner retries saving project template variables, binding a published rule set, or removing an inspected binding with the original input and request ID
- **THEN** Hub returns the original revision, binding or removal acknowledgment and preserves the current settings and project event cursor
- **AND** changing the input or switching between binding and removal under the same key returns a conflict
- **AND** the settings, applicable project event and receipt belong to one commit
- **AND** supported transfers preserve the original response and the newer settings

#### Scenario: Recover a rule grant or override after a lost response

- **WHEN** the Owner retries a rule grant change or an authorized editor retries a project or repository override with the original request ID and input
- **THEN** Hub returns the original acknowledgment without applying the mutation or adding an event again
- **AND** a conflicting input under the same request ID is rejected
- **AND** delegated replay requires the original credential and a current rule grant on the requesting channel
- **AND** the rule mutation, its project event and the receipt commit together
- **AND** supported transfers preserve the original response and the current rule policy

#### Scenario: Replay an unbound rule set creation or a draft revision

- **WHEN** an Owner retries rule set creation or an authorized editor retries a draft write with the original request ID and input
- **THEN** Hub scopes the receipt to the rule set and returns the original response even after publication or a later edit
- **AND** a different input with the same rule-set-scoped request ID is rejected
- **AND** a draft replay requires its current rule authorization and, for a delegated editor, the original credential
- **AND** the mutation, applicable project event and receipt commit together
- **AND** supported transfers preserve the original acknowledgment and the current rule history

#### Scenario: Replay a literal rule publication or a project binding after later changes

- **WHEN** the Owner retries a literal rule publication or legacy project binding with the original input and request ID
- **THEN** Hub returns the original revision or binding acknowledgment without altering the current rule or effective project selection
- **AND** conflicting parameters under the same scoped key are rejected
- **AND** the publication or binding and its receipt commit together and survive supported transfers

#### Scenario: Replay Runner configuration after the project changes it again

- **WHEN** a current Owner retries a project Runner binding or automatic dispatch policy change with the original request ID and input
- **THEN** Hub returns the original binding or policy, including its assigned binding version
- **AND** the replay preserves the current binding, dispatch policy and Runner work without appending events
- **AND** different parameters under the same project and command key are rejected
- **AND** the receipt, configuration change and applicable project audit event commit together and survive supported storage transfers

#### Scenario: Replay graph build preparation or failure after the branch target changes

- **WHEN** a current Owner retries graph preparation or failure reporting with the original request ID and input
- **THEN** Hub returns the original build and response state, including the observed commit and failure code when applicable
- **AND** the replay preserves the current branch target and any later build, and appends no new audit event
- **AND** changing the repository, build or other parameters under the same project and command key is rejected
- **AND** the graph mutation, applicable project audit event and receipt commit together and survive supported storage transfers

#### Scenario: Retry a memory write after its original revision was deleted

- **WHEN** an authorized client replays a committed memory write with the original request key and payload, after the revision was retired
- **THEN** Hub rejects the replay without returning the retired content or creating another revision

#### Scenario: Retry a command after a canceled commit with an unknown outcome

- **WHEN** a keyed command reaches commit and the database driver reports no definitive outcome
- **THEN** Hub reports an unknown commit, and replay with the original key and input either returns the committed result or safely commits the command once

#### Scenario: Recover committed OpenSpec writeback after another writer starts

- **WHEN** a checklist confirmation or conflict report commits and the response is lost
- **THEN** Hub can reconcile the original confirmation ID and input without acquiring the project write lock
- **AND** an authorized Owner can read the recorded receipt during another project write
- **AND** replay with changed input is rejected without creating another writeback event
- **AND** a frozen source can return the original confirmation or conflict while continuing to reject a new report

#### Scenario: Restart during external dispatch

- **WHEN** a process terminates after the business commit and before it records the Runner response
- **THEN** recovery reconciles the original dispatch key with the Runner before attempting another dispatch

#### Scenario: Confirm an external dispatch before returning an uncertain response

- **WHEN** the Runner creation response is lost or replaced by an HTTP server error while the Hub request can still query the platform
- **THEN** Hub looks up the original dispatch key and verifies the authorized execution target before linking the run or recording its confirmed result
- **AND** if the original run cannot be confirmed, Hub retains the unresolved reservation for recovery without issuing another creation request in that attempt

#### Scenario: Recover a project notification enqueue after the response is lost

- **WHEN** the execution platform commits a Hub event notification and the relay loses the HTTP response, cannot decode it, or receives an HTTP server error in its place
- **THEN** the relay looks up the original delivery using the same source, project, cursor and destination
- **AND** the relay advances its checkpoint only after confirming the original delivery ID and event type
- **AND** a missing or mismatched receipt leaves the checkpoint available for a safe retry

#### Scenario: Change the destination of an unconfirmed project notification

- **WHEN** an authorized administrator changes a notification recipient while retryable deliveries remain in the queue
- **THEN** the new recipient and the disposition of unsent work commit together
- **AND** a delivery with an unconfirmed send keeps its original recipient and send key for reconciliation
- **AND** a worker that has yet to start a send must recheck the current recipient before publishing its send intent

### Requirement: Engine-neutral domain and protected projections

The storage contract SHALL define authoritative reads, projection lag, event order, headers and errors without exposing driver types. Search and delivery adapters SHALL recheck visibility as required.

#### Scenario: Pause an asynchronous projection

- **WHEN** event or search projections are delayed but state and receipts are committed
- **THEN** authoritative reads see the current state and projection lag cannot permit invalid commands or expose a protected record
