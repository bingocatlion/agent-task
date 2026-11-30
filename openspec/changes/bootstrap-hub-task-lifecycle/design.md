## Context

Mantis ships in the LoopForge repository. The Hub uses its own SQLite database, API paths, and credentials. The Go process binds to loopback by default and supports a TLS listener for remote Agents. The administration frontend is shared by Web and Tauri.

## Decisions

- `mantis/hub` owns tasks, plans, events, identity, memory, rule and document operations. REST and both MCP transports use the same authorization and transaction paths. PostgreSQL and MongoDB adapters require independent validation of the same behavior and are outside Phase 1.
- SQLite serializes writes across task readiness, lease allocation, handoff and review. The lease credential is distinct from the Agent credential. A stale write fails even when the same Agent has since obtained another lease.
- Successful handoff stores the note, state and optional snapshot in one transaction. The optional next claim is resolved and recorded in a second transaction. Replaying the handoff request ID reads the same result.
- Projects choose `review` or `done` to unlock dependencies. The first task from a rework window goes to its original submitter if they remain authorized. In-flight direct dependents receive an event and a note when a prerequisite returns for rework.
- A local CLI owns access to `tasks.md`. A stable key and fingerprint guard each checkbox. A repeat after client interruption acknowledges the existing marker. Imports preserve existing dependencies and reject conflicting source content.
- Documents, rules and memory have versions. Project binding can pin a rule version. Agents can see project/task memory and their own private entries. A separate Owner-only file backup includes an origin machine and workspace-relative path. It redacts recognized secrets and preserves conflicting destination files.
- Browser and desktop share the TypeScript Hub client. Tauri starts the packaged Go binary, initializes the SQLite file, and retains the local Owner credential in app data. The WebView calls a scoped native HTTP bridge; authorization opens in memory for browser sessions. A private IPC startup channel carries the actual loopback address.

## Verification

Use separate MCP credentials and sessions for protocol integration. Verify the default lease, reaper, and heartbeat settings. For the shortened acceptance, run the Hub and stdio proxy under real process clocks with those three intervals scaled by the same factor. Observe all twelve heartbeat cycles and record the measured duration and scale. Cross-machine acceptance requires two distinct networked Agent hosts and a reachable TLS Hub. Record desktop build and launch separately from browser E2E.
