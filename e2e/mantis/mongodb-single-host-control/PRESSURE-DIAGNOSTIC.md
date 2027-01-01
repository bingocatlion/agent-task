# MongoDB Linux pressure diagnostic

Run this workflow on GitHub-hosted Ubuntu 22.04. It reuses the archived Linux amd64 Execution and Runner from the two verified commits. The control is `5499a976` from run `53167398546`. The candidate is `95e5272b` from run `53173430233`. The fixture verifies each archive digest, source tree, and binary digest. Seeds, replica topology, pinned MongoDB 8.0.32 image, native Runner, ABBA order, 120-second calm periods, the 6×3 warmups, 100×20 measured rounds, settlement, and latency criteria come from the existing harness.

The new workflow changes the diagnostic client and observer only. It copies no raw logs or host identity to the evidence artifact. `capacity.json` is the existing capacity receipt. `pressure.json` contains:

- UTC nanosecond start and end times from the existing driver events.
- UTC millisecond create and replay boundaries and service/stage percentiles for each of the five waves. The fixture emits no per-request identity in this file.
- Approximately 100 ms Linux samples spanning each driver window. Host fields contain aggregate CPU ticks and PSI stall totals. Container fields cover only the three owned MongoDB members and the owned runtime container. They include CPU usage and throttling, aggregate I/O counts, memory events, and PSI totals. Cgroup paths, PIDs, device identifiers, command lines, and environments are omitted.
- One before and one after MongoDB snapshot per member. The fixture snapshots run outside the measured driver invocation. Fields include transaction counts, command failures, write conflicts, flow control wait, aggregate read and transaction latency, replication apply counters, WiredTiger journal sync, cache I/O, and checkpoint counters when present on 8.0.32. Only numeric allowlisted counters, the member's replica role, uptime, and last applied and majority-write dates are emitted. MongoDB snapshot failures are explicit. Deltas are omitted across a role change or apparent process reset.

For each round, compare the nearest bracketing Linux samples for slow waves with the other waves and rounds. Compute CPU-steal ticks, cgroup throttling increments, and increases in PSI cumulative stall time over the bracketing interval. The adjacent sample time bounds are part of the evidence. Round-level MongoDB deltas can support a diagnosis of replication, journal, or storage delay, but do not assign a specific MongoDB commit to a Linux counter. The fixture does not require a new outlier to complete successfully.

The snapshot command adds up to eight seconds outside each measured invocation. The observers do not send diagnostic database commands inside a measured driver window. Background fixture work and post-snapshot startup costs may contribute to even the compact snapshots. When no outlier recurs on another GitHub host, report the original incident as unclassified. Evidence is from a single hosted Linux VM and cannot identify the cause of a Windows capacity round.

References: [MongoDB 8.0 serverStatus](https://www.mongodb.com/docs/v8.0/reference/command/serverstatus/), [Linux cgroup v2](https://docs.kernel.org/admin-guide/cgroup-v2.html), [Linux PSI](https://docs.kernel.org/accounting/psi.html).

## Separate Windows Runner-write attribution

The Windows candidate's second measured round has one intact 20-request batch with a shared 13.696 ms Runner-stage write conflict. The current timing data identify where the writer retried. They do not identify which other operation changed the Runner. The existing `TestMongoFixedDispatchRetryTimingAttributesRunnerWriteConflict` demonstrates that a heartbeat committed after the dispatch transaction opened its snapshot can cause this retry. Worker first claim, queue promotion, release, runner tasks, and Runner registry changes also touch the Runner projection.

Use a separate diagnostic on the owned disposable Windows replica with the same archives. Give the fixture's writer, API, and Worker connections fixed `appName` labels. For a single measured round, temporarily filter the primary's database profiler to the fixture Runner write operations and the writer reservation reads that start a transaction. Restore the original filter and level regardless of the outcome. Validate profiler shape separately before narrowing the filter. Use an in-database projection to return operation class, timestamps, duration, success or error code, and write conflict count. Correlate sessions and transactions transiently within the isolated fixture and export only ordinal attempt numbers. Keep the profiling database and raw traces out of artifacts.

Use these classes:

- **Heartbeat** writes both `last_seen_at_ns` and `session_expires_at_ns` on an active Runner in a standalone majority write.
- **Worker first claim** takes an `admission_fence` and updates the first execution lease in the same transaction. **Writer dispatch** uses the same fence, with inserts for new dispatch and run rows. Validate the process label and surrounding operations before classifying either.
- **Mutable Runner write** covers preference, registration, revocation, and offline updates. A generic `write_guard` without a companion operation stays unclassified.

If a successful profiled write might have rolled back or several contender classes overlap, confirm durable same-Runner mutations from a short, fixture-scoped oplog projection restricted to direct Runner updates and matching `applyOps` entries. Project only classes and times. Distinguish a competing commit between the writer's snapshot and failed fence from a competing write with an unresolved commit. If an incident cannot be attributed, report it as unresolved. A forced race for each contender validates the classifier, but does not prove which operation caused the earlier outlier. This diagnostic changes no authorization, expiry, revocation, lease, or heartbeat behavior.

References: [MongoDB profiler fields](https://www.mongodb.com/docs/v8.0/reference/database-profiler/), [MongoDB profiling levels](https://www.mongodb.com/docs/v8.0/reference/method/db.setProfilingLevel/).
