#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-only
set -euo pipefail
shopt -s nullglob

functional_only=false
if [[ "${1:-}" == --functional-only ]]; then
  functional_only=true
  shift
fi
if [[ "$#" != 1 || "$1" == --* ]]; then
  printf 'Usage: %s [--functional-only] REPORT.json\n' "$0" >&2
  exit 2
fi

repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
migrations=("$repo_root"/mantis/hub/storage/postgres/migrations/[0-9][0-9][0-9]_*.sql)
if [[ ${#migrations[@]} == 0 ]]; then
  printf 'PostgreSQL capacity validation requires the migration catalog\n' >&2
  exit 2
fi

jq -ers --argjson schema "${#migrations[@]}" --argjson functional_only "$functional_only" '
  def require($valid; $message): if $valid then empty else $message end;
  def sha256: type == "string" and test("^[a-f0-9]{64}$");
  def duration: type == "number" and isfinite and . > 0;
  def write_latency: .p95_ms | duration and . < 100;
  def board_latency:
    .p95_ms | duration and . < 500;
  def write_counts($total):
    .attempted == $total and .passed == $total and
    ([.commands.claim, .commands.heartbeat, .commands.snapshot, .commands.handoff] |
      all(.[]; .attempted == ($total / 4) and .passed == ($total / 4)));
  def sample_p95:
    sort | .[((length * 0.95 | ceil) - 1)] | (. * 10 | round) / 10;
  def service_samples:
    .writes as $writes | $writes.service_samples as $samples |
    ($samples | type == "array" and length == 1280 and all(.[];
      (.instance == 0 or .instance == 1) and
      (.command == "claim" or .command == "heartbeat" or .command == "snapshot" or .command == "handoff") and
      (.duration_ms | duration))) and
    ([$samples[].duration_ms] | sample_p95) == $writes.system.p95_ms and
    all(range(0; 2); . as $hub |
      [$samples[] | select(.instance == $hub)] as $rows |
      ($rows | length) == 640 and
      ([$rows[].duration_ms] | sample_p95) == $writes.system.by_instance[$hub].p95_ms and
      all("claim", "heartbeat", "snapshot", "handoff"; . as $cmd |
        [$rows[] | select(.command == $cmd) | .duration_ms] as $durations |
        ($durations | length) == 160));
  def board_evidence:
    .paging_verified == true and .full_search_verified == true and
    (.first_render_done_cards | type == "number" and floor == . and . >= 1 and . <= 24) and
    (.p95_ms as $p95 | .samples |
      type == "array" and length == 5 and all(.[]; duration) and max == $p95);
  def direct_hosts:
    .topology == "two-hub-hosts-ssh-forwarded" and .peer_database_route == "direct-lan-tls" and
    (.nodes | type == "array" and length == 2 and all(.[]; .host_fingerprint | sha256) and
      ([.[].host_fingerprint] | unique | length) == 2) and
    (.peer_database_tls_evidence | .tls == true and
      (.protocols | type == "array" and length > 0 and all(.[]; . == "TLSv1.2" or . == "TLSv1.3")));

  if length != 1 or (.[0] | type) != "object" then
    "Expected one PostgreSQL capacity report\n" | halt_error(1)
  else .[0] | [
    require(.engine == "postgres" and
      (.engine_version | type == "string" and test("^16\\.[0-9]+( \\([^()\\r\\n]+\\))?$")) and
      .schema_version == $schema and (.binary_sha256 | sha256);
      "PostgreSQL version, migration level or build digest does not match the fixture"),
    require(direct_hosts; "Distinct Hub hosts and direct LAN TLS evidence are required"),
    require(.database_role == "mantis_runtime" and .database_tls == "verify-full" and
      .database_schema_mode == "audit" and .database_synchronous_commit == "on";
      "Database role, TLS verification, schema audit or synchronous commit evidence is missing"),
    require(.fixture | .tasks == 10000 and .agents == 20 and .operations_per_agent == 64 and
      .statuses == {todo:1680, doing:0, review:320, done:8000, blocked:0};
      "The standard 20-Agent and 10,000-task fixture did not finish"),
    require(.writes | .expected == 1280 and .failures == [] and write_counts(1280) and
      (.by_instance | type == "array" and length == 2 and all(.[]; write_counts(640)));
      "The report does not account for all successful writes on both Hubs"),
    require(.write_effects | .verified_tasks == 320 and .project_events == {task_claimed:320, snapshot_saved:320, task_handoff:320};
      "The report does not account for all committed task events"),
    require((.board | board_evidence) and (.peer_board | board_evidence);
      "Both Hub boards must include measured first renders, pagination and full search"),
    require(.thresholds_ms == {writeP95:100, boardP95:500}; "The fixture latency thresholds were changed"),
    require((.writes.p95_ms | duration) and (.writes.by_instance | all(.[]; .p95_ms | duration));
      "Combined and per-Hub write latency measurements are required"),
    if $functional_only then empty else
      require(.writes.system | write_counts(1280) and (.by_instance | type == "array" and length == 2 and all(.[]; write_counts(640)));
        "Complete service-side write samples are required"),
      require(service_samples; "Raw service-side samples must match the reported p95 and workload"),
      require(.writes.system | write_latency; "Combined service-side write p95 must be below 100 ms"),
      require(.writes.system.by_instance | type == "array" and length == 2 and all(.[]; write_latency);
        "Both Hub service-side write p95 values must be below 100 ms"),
      require((.board | board_latency) and (.peer_board | board_latency); "Both board p95 values must be below 500 ms")
    end
  ] | if length == 0 then
    if $functional_only then
      "PostgreSQL direct-LAN writes, events and boards verified on both Hubs. Capacity verdict requires the default mode."
    else "PostgreSQL direct-LAN capacity verified on both Hubs" end
  else
    map("PostgreSQL capacity: " + .) | join("\n") + "\n" | halt_error(1)
  end end
' "$1"
