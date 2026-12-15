## Why

The execution workbench needs the same deployment backend choices as Hub and a shared Rust client for desktop and web. Existing MySQL deployments must retain their data and APIs.

## What Changes

- Add SQLite, PostgreSQL, MongoDB and ScyllaDB execution stores while retaining MySQL.
- Separate execution domain commands from database-specific transaction and query implementations.
- Audit, apply and record execution schema migrations on startup.
- Expand the existing Rust SDK to all first-party execution API operations.
- Move the desktop, browser, chat and supported legacy pages to Rust and WASM bindings.

## Capabilities

### New Capabilities

- `mantis-execution-portability`

## Impact

Execution repository, migrations, build and database operations, the Go API contract, Rust SDK, Tauri shell and execution frontend.
