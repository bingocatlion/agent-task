## ADDED Requirements

### Requirement: Tenant and project isolation

Hub SHALL isolate status, credentials, graphs, knowledge, events, audit and external execution mappings by the authorized tenant and project. Exports and indexes SHALL obey the same policy.

#### Scenario: Search across a forged project reference

- **WHEN** a caller of one tenant presents a project, blob identifier or cursor owned by another tenant
- **THEN** the response exposes no protected records or mutation capabilities

### Requirement: Release evidence with real infrastructure

A support declaration MUST be backed by the shared contract suite on the actual database topology, migration proof, fault recovery and current-client acceptance. Missing engines or an all-skipped run MUST fail the applicable release gate.

#### Scenario: Run the integration matrix without ScyllaDB

- **WHEN** the release gate is asked to certify ScyllaDB and its test instance is unavailable
- **THEN** the gate fails and ScyllaDB cannot be listed as certified

#### Scenario: Demonstrate a multi-machine workflow plus external execution

- **WHEN** operators run concurrent claims, drop-off takeover, human review, OpenSpec writeback and a real Runner on the release build
- **THEN** the evidence associates cases, build, backend, topology and outcomes with their OpenSpec tasks

### Requirement: Versioned operational health and recovery

Hub SHALL expose redacted schema version, readiness, lease and dispatch diagnostics with controlled access. Backup, recovery and key material handling procedures SHALL cover each verified production adapter.

#### Scenario: Recover a backup with work in progress

- **WHEN** an authorized operator restores an audited backup containing leases, pending reviews and encrypted evidence
- **THEN** integrity checks pass before writes resume and the Hub can reconcile external links and unfinished effects
