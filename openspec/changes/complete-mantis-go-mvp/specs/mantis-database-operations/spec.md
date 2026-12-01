## ADDED Requirements

### Requirement: Audited startup migration

The Hub SHALL apply pending SQLite migrations before readiness and SHALL record each SQL version, filename, checksum, timestamp and origin. Schema, recorded success and schema version SHALL change atomically.

#### Scenario: Upgrade a supported existing database

- **WHEN** the Hub starts with a supported older SQLite database
- **THEN** it SHALL migrate and validate the schema before accepting requests
- **AND** existing projects, reviews and linked runs SHALL remain accessible

#### Scenario: Incompatible or failed upgrade

- **WHEN** the database is newer than the binary, an applied SQL checksum is inconsistent, or migration execution fails
- **THEN** the Hub SHALL decline readiness
- **AND** a failed migration SHALL leave no partial schema or success record

### Requirement: Release recovery drill

The release SHALL include a verified restoration procedure for the Hub SQLite database and referenced data, separate from execution-platform database operations.

#### Scenario: Restore a release backup

- **WHEN** a release backup is restored in an isolated directory
- **THEN** the release SHALL verify schema history, project permissions, representative task and run references, and recovered file content
- **AND** the restoration SHALL produce a traceable verification record
