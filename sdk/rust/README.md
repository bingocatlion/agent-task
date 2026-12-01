# Mantis Rust SDK

This crate provides typed access to the Mantis Hub for native Rust clients. It supports isolated client credentials, projects, task details, leases, snapshots, handoff, review, plans, events and memory. Remote endpoints use HTTPS. Local development accepts HTTP on loopback. Supply the credential from the caller's environment or credential store.

```toml
[dependencies]
mantis-sdk = { path = "path/to/LoopForge/sdk/rust" }
```

```rust
let hub = mantis_sdk::HubClient::new("http://127.0.0.1:7420", token)?;
let identity = hub.whoami().await?;
let task = hub.next_task("demo", None).await?;
```

Use the lease returned by `claim.lease()` for heartbeat, snapshot and handoff. Set a stable `request_id` when submitting a handoff that may be retried. If the Hub returns `LEASE_LOST`, stop writing with that lease.

`PlatformClient` uses separate execution credentials and a configured project. Use `dispatch` with a persisted key and frozen inputs. If the reply is lost, `lookup_dispatch` reconciles the same key in that project. `get_run` checks the run's project, and `artifact` opens a download only for an artifact listed on that checked run. The host service owns local project authorization, operation persistence and the formal test verdict.

The `hub_probe` example reads `MANTIS_URL`, `MANTIS_TOKEN` and `MANTIS_PROJECT` from the environment and verifies identity, tasks, plan and event access against a running Hub.

```sh
cargo run --manifest-path sdk/rust/Cargo.toml --example hub_probe
```
