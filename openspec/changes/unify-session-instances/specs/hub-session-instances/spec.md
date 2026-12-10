## ADDED Requirements

### Requirement: Unified instance lifecycle
The Hub SHALL derive project and owner from the account credential, issue independent worker identities within a shared session, and retain their lifecycle after exit.

#### Scenario: Parallel workers
- **WHEN** two Codex child instances join a registered session and claim separate tasks
- **THEN** each has a different agent ID, an independently authorized lease and a visible heartbeat

#### Scenario: Historical dashboard
- **WHEN** a worker exits after handoff
- **THEN** the dashboard retains its owner, session, instance identity and exit state while other workers continue
