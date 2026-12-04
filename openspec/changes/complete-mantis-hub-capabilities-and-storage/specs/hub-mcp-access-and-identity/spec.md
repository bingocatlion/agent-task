## ADDED Requirements

### Requirement: Client configuration and discovery

Hub SHALL expose compatible MCP HTTP and stdio contracts and provide an authorized configuration flow, instructions, and applicable tools. Generated templates SHALL reference credentials through the client environment.

#### Scenario: Verify a generated client configuration

- **WHEN** an operator copies a supported transport template and loads it in a supported client
- **THEN** the client can initialize, discover scoped tools and read its own identity without changing project data

#### Scenario: Restrict tools in a read-only workspace

- **WHEN** a read-only identity requests the tool list and then calls a previously cached write tool
- **THEN** the write tool is withheld in discovery and the call is denied for the target resource

#### Scenario: Manage Agent access over either MCP transport

- **WHEN** the Owner manages Agent enrollment, credentials, project grants, or audit from Streamable HTTP or stdio
- **THEN** discovery and invocation expose the same management commands, enforce the underlying project and credential rules, and omit secrets from credential lists and audit responses
- **AND** a project administrator or read-only identity cannot discover the management tools or call them using cached tool metadata

### Requirement: Resource-scoped token authorization

Hub SHALL enforce tenant, project, resource, operation, and channel grants with credential generations. A successful revocation SHALL fence subsequent writes and terminate affected subscriptions.

#### Scenario: Revoke a credential during command execution

- **WHEN** authorization is revoked after a request reaches the API and before its protected mutation is committed
- **THEN** a mutation ordered after revocation is rejected without issuing its business event

#### Scenario: Rotate an expiring token

- **WHEN** an authorized owner sets a limited overlap for a replacement token
- **THEN** tokens work only within their respective grants and permitted lifetime, and audit records contain metadata only

#### Scenario: Recover independent issuance after a lost response

- **WHEN** the current Owner repeats the original independent issuance request with its stable ID after an interrupted response
- **THEN** Hub replays the original credential only while it and its project grant are active, with no extra generation or audit event
- **AND** the request conflicts if the input changes, and only encrypted receipt bytes carry the original secret at rest

#### Scenario: Revoke one of an Agent's project grants

- **GIVEN** an Agent has separate execution and review grants and a token pinned to each project
- **WHEN** the Owner revokes the review grant at its current version
- **THEN** the review token and its subscriptions are revoked, the execution token remains authorized for its project, and restoring the review grant requires a new token

#### Scenario: Edit an exact task with a different read channel

- **GIVEN** a token can read one task over REST and edit it over MCP
- **WHEN** the caller reads, edits, or reuses a cached tool across those channels
- **THEN** Hub permits only the exact resource and authorized operation, an edit receipt on the update-only channel omits existing task contents, and a mutation ordered after token revocation is rejected

#### Scenario: Complete the lifecycle of one authorized task

- **GIVEN** a credential can execute specific operations on one task and an independent Reviewer holds a review grant for that task
- **WHEN** the worker claims, renews, recovers, and hands off the task, and the Reviewer approves the recorded submission
- **THEN** the operations keep the ordinary holder, lease generation, and revision checks, return only authorized task data, and deny a cross-task operation or a queue-wide follow-up

#### Scenario: Attach a checkpoint during an authorized handoff

- **WHEN** a resource-scoped credential hands off a task and includes a new checkpoint
- **THEN** the same channel must allow both handoff and snapshot for the task, and a missing grant leaves the original lease and task status unchanged

#### Scenario: Share one immutable document revision

- **GIVEN** a token can read one document revision over REST and write a different task document over MCP
- **WHEN** the caller requests the pinned revision, the latest version, a document list, or a new task document revision
- **THEN** the pinned read succeeds on the authorized channel, broader reads are refused, and the write succeeds only with an active lease for the exact task

#### Scenario: Share one memory revision on a single channel

- **GIVEN** a token grants read access to one revision of a project memory on one channel
- **WHEN** the caller requests the pinned revision, the latest version, or the full history
- **THEN** only the pinned revision is readable on the authorized channel, and MCP discovery withholds history unless a logical memory key is authorized

#### Scenario: Preserve Agent ownership and task leases for memory

- **WHEN** a credential grant names another Agent's private memory or a caller modifies task memory without holding the current lease
- **THEN** Hub denies the operation without appending a revision or a deletion event

### Requirement: Agent enrollment and session continuity

Hub SHALL atomically redeem enrollment codes with an optional human approval and assign stable Agent identities. Hub SHALL present authorized active claims and the effective rules revision in the identity response.

#### Scenario: Wait for approval on a new machine

- **WHEN** an Agent redeems a one-time code configured for approval
- **THEN** Hub returns a pending reference, rejects repeated redemption and allows a single credential pickup after approval
