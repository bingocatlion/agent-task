## 1. Inventory and compatibility

- [x] 1.1 Capture the MySQL repository contract with legacy schema fixtures.
- [x] 1.2 Inventory first-party APIs across MUI, chat and all supported legacy entry points.
- [x] 1.3 Record OpenAPI operation IDs and streaming, upload, download and session contracts.

## 2. Relational execution storage

- [ ] 2.1 Extract domain storage interfaces and keep the MySQL adapter compatible.
- [x] 2.2 Add execution-specific migration manifests, audit history, locks and Makefile operations.
- [x] 2.3 Add SQLite and PostgreSQL adapters, production startup options and backup/restore verification.
- [x] 2.4 Verify the bundled desktop install using separate execution and Hub SQLite files.

## 3. Shared Rust clients

- [x] 3.1 Generate typed Rust operations and expand the current PlatformClient.
- [x] 3.2 Implement native and WASM session, event, cancellation and binary transport contracts.
- [x] 3.3 Move workbench project, workflow, run, approval and administration calls onto generated bindings.
- [x] 3.4 Move chat and supported legacy pages to the same API bindings.
- [x] 3.5 Verify parity and reject unregistered direct first-party frontend calls in CI.

## 4. MongoDB and ScyllaDB

- [ ] 4.1 Implement MongoDB command transactions and projections.
- [ ] 4.2 Implement ScyllaDB conditional writes and partitioned projections.
- [ ] 4.3 Verify live failure recovery, consistency and server-side capacity per backend.
- [ ] 4.4 Validate export, import, audit and rollback with real MySQL source data.

See the [delivery plan](delivery-plan.md) for the dependency, deliverable, acceptance evidence and Hub MVP stage for each task.
