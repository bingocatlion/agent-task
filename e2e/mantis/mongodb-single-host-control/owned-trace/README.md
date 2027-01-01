# Hosted Linux MongoDB Runner trace

The `Mantis MongoDB owned Runner trace on Linux` workflow runs on the isolated
`codex/mantis-mongo-owned-trace-linux-qa` branch. It verifies the original
GitHub artifact IDs, digests, inner archive SHA-256 values and binary manifests
for the `5499a976` control and `95e5272b` candidate used by the Windows fixture.
The pinned MongoDB 8.0.32 replica has three voting data members, TLS,
authentication and majority journaling. The fixture uses a real native Runner
for the ABBA comparison, with 100 runs and concurrency 20 per measured round.

`run.sh` starts the owned watcher on `mongo1` after authenticated bootstrap.
The watcher verifies filter installation and removal with profiling disabled
before the runtime starts. In Round 3, the benchmark binds the watcher to
the active fixture Runner and waits for it to arm. After the driver returns,
the watcher restores the original profile settings before reading the owned
profile and oplog projections. On error the host signals cancellation, waits
for the watcher, verifies profiling is disabled and unfiltered independently on
all three members, then removes the owned resources.

The corrected classifier belongs at
`e2e/mantis/mongodb-single-host-control/owned-trace/trace-core.cjs`; the
fixture stages it at `/fixture-seeds/trace-core.cjs`. Both frozen binaries use
the same MongoDB appName. The classifier reads their operation signatures.

`runner-contention.json` is the sanitized Round 3 trace. If the trace fails,
`trace-failure.json`, `capacity-progress.json` and the cleanup receipts can
close the relevant checkpoints. Partial evidence depends on the stage the
fixture reached. The workflow fails without the trace, a verified comparison,
or cleanup. All output from this workflow is diagnostic evidence. The profiler
can change capacity timings. Raw command logs and identities stay in the
disposable fixture.
