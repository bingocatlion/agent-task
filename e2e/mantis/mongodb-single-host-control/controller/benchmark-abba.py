#!/usr/bin/env python3
"""Run the staged physical MongoDB capacity comparison on its fixture host."""

import argparse
from datetime import datetime, timezone
import fcntl
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import time
import uuid


ORDER = ("A", "B", "B", "A")
OPERATIONS = {
    "dispatch_create": 201,
    "read_run": 200,
    "dispatch_replay": 201,
    "read_dispatch_key": 200,
}
WRITE_OPERATIONS = ("dispatch_create", "dispatch_replay")
P95_LIMIT, MINIMUM = 100, 20
CALM_SECONDS = 120


class InvalidEvidence(Exception):
    """The message is a fixed, publishable failure code."""


def require(condition, code):
    if not condition:
        raise InvalidEvidence(code)


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def load_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def nearest_rank(values, fraction):
    return sorted(values)[math.ceil(len(values) * fraction) - 1]


def identities(rows, count):
    require(len(rows) == count, "unexpected_identity_count")
    keys = [row["dispatch_key"] for row in rows]
    runs = [row["run_id"] for row in rows]
    require(all(isinstance(value, str) and value for value in keys + runs), "invalid_identity")
    require(len(set(keys)) == len(set(runs)) == count, "duplicate_identity")
    return dict(zip(keys, runs))


def validate_capacity(report, returncode, fixture, batch, count, concurrency):
    target, timing = report["target"], report["timing"]
    require(report["format"] == "mantis-execution-capacity-v1" and
            target["origin"] == fixture["observer"] and
            target["backend"] == "mongodb" and target["backend_version"] == "8.0.32",
            "unexpected_capacity_target")
    require(report["fixture"] == {"project_id": fixture["project"], "workflow_id": fixture["workflow"],
                                 "runner_id": fixture["runner"], "batch": batch}, "unexpected_capacity_fixture")
    require(timing["service_metric"] == "execution_system" and timing["percentile_method"] == "nearest_rank",
            "unexpected_timing_metric")
    require(report["workload"] == {"runs": count, "concurrency": concurrency, "request_timeout_ms": 30000},
            "unexpected_workload")
    require(report["preflight"] == {"attempted": count, "verified_absent_with_timing": count},
            "batch_keys_were_not_proved_fresh")
    measured = report["operations"]
    require(not report["errors"] and set(measured) == set(OPERATIONS), "incomplete_capacity_report")
    original = identities(measured["dispatch_create"]["samples"], count)
    values = {}
    for name, status in OPERATIONS.items():
        operation = measured[name]
        samples = operation["samples"]
        require(operation["attempted"] == operation["verified"] == operation["service"]["samples"] == count,
                "unverified_operation_count")
        require(identities(samples, count) == original, "operation_changed_original_ids")
        require(all(sample["verified"] is True and sample["http_status"] == status and
                    not sample["errors"] for sample in samples), "unverified_operation_sample")
        values[name] = [sample["service_ms"] for sample in samples]
        require(all(type(value) in (int, float) and math.isfinite(value) and value > 0 for value in values[name]),
                "invalid_service_duration")

    gate = report["write_gate"]
    require(gate["service_p95_strictly_below_ms"] == P95_LIMIT and
            "service_p99_strictly_below_ms" not in gate and
            gate["minimum_samples_per_operation"] == MINIMUM and set(gate["operations"]) == set(WRITE_OPERATIONS),
            "unexpected_write_gate")
    writes = {}
    for name in WRITE_OPERATIONS:
        p95 = nearest_rank(values[name], 0.95)
        p99 = nearest_rank(values[name], 0.99)
        operation = {"service_p95_ms": p95, "passed": None if count < MINIMUM else p95 < P95_LIMIT}
        require(gate["operations"][name] == operation, "write_outcome_disagrees_with_samples")
        writes[name] = {**operation, "service_p99_ms": p99}
    expected = ("inconclusive" if count < MINIMUM else
                "passed" if all(operation["passed"] for operation in writes.values()) else "failed")
    require(gate["status"] == expected and returncode == {"passed": 0, "failed": 1, "inconclusive": 2}[expected],
            "unexpected_capacity_exit")
    return original, expected, writes


class Comparison:
    def __init__(self, job, root, switch_writer, output):
        self.job = job
        self.root = root
        self.switch_writer = switch_writer
        self.output = output
        self.raw = output / "raw"
        self.raw.mkdir(mode=0o700)
        self.fixture_path = root / "fixture/fixture.json"
        self.runner_path = root / "fixture/runner.json"
        self.node = root / "node-v22.17.0-linux-x64/bin/node"
        self.run_id = uuid.uuid4().hex[:16]
        self.phase = "startup"
        self.rounds = []
        self.warmup_settlements = 0
        self.keys = set()
        self.runs = set()
        self.continuity_checked = False
        self.continuity_intact = False
        self.trace = Path("/runner-trace") if os.getenv("MANTIS_MONGO_OWNED_TRACE") == "1" else None

    def event(self, name, **fields):
        record = {"event": name, "phase": self.phase, "comparison_id": self.run_id,
                  "time_utc": datetime.now(timezone.utc).isoformat(), **fields}
        serialized = json.dumps(record, separators=(",", ":"))
        with (self.output / "progress.jsonl").open("a", encoding="utf-8") as stream:
            stream.write(serialized + "\n")
        print(serialized, flush=True)

    def child(self, name, argv, timeout, stdout_path=None):
        self.event("child_started", child=name)
        stdout_path = stdout_path or self.raw / f"{name}.stdout"
        with stdout_path.open("xb") as out, (self.raw / f"{name}.stderr").open("xb") as err:
            try:
                result = subprocess.run(argv, cwd=self.root, stdout=out, stderr=err, timeout=timeout)
            except subprocess.TimeoutExpired:
                raise InvalidEvidence("child_timed_out") from None
        self.event("child_finished", child=name, returncode=result.returncode)
        return result.returncode

    def verify_owner(self):
        require((self.root / "fixture-owner").read_text().strip() == self.job, "fixture_owner_mismatch")

    def wait_for_fixture(self):
        require(self.fixture_path.is_file() and self.runner_path.is_file(), "fixture_not_ready")
        fixture_raw, runner_raw = self.fixture_path.read_bytes(), self.runner_path.read_bytes()
        self.fixture, runner = json.loads(fixture_raw), json.loads(runner_raw)
        require(self.fixture["api"] == "http://127.0.0.1:39961" and
                self.fixture["observer"] == "http://127.0.0.1:39962" and
                runner["runnerId"] == self.fixture["runner"] and
                all(isinstance(value, str) and value.strip() for value in
                    (runner["sessionToken"], *(self.fixture[key] for key in ("project", "workflow", "runner", "token", "proof")))),
                "fixture_runner_mismatch")
        self.fixture_digest = sha256(fixture_raw).hexdigest()
        self.runner_digest = sha256(runner_raw).hexdigest()
        self.check_continuity()

    def check_continuity(self):
        self.continuity_checked = True
        self.continuity_intact = False
        self.verify_owner()
        require(digest(self.fixture_path) == self.fixture_digest, "fixture_configuration_changed")
        require(digest(self.runner_path) == self.runner_digest, "runner_state_changed")
        self.continuity_intact = True

    def pressure_checkpoint(self, label, edge):
        markers = Path("/diagnostic")
        if not markers.is_dir() or label.endswith("-warm"):
            return
        name = f"{label}.{edge}"
        (markers / f"{name}.request").touch()
        deadline = time.monotonic() + 8
        while not (markers / f"{name}.ack").is_file():
            if time.monotonic() >= deadline:
                self.event("pressure_snapshot_unavailable", label=label, edge=edge)
                return
            time.sleep(0.05)

    def verify_trial(self, label, count, concurrency):
        batch = f"abba-{self.run_id}-{label}"
        self.phase = f"{label}.measure"
        self.check_continuity()
        path = self.raw / f"{label}.capacity.json"
        self.pressure_checkpoint(label, "before")
        trace = self.trace if label == "round-3" else None
        if trace is not None:
            pending = trace / "request.tmp"
            with pending.open("x", encoding="ascii") as marker:
                marker.write(sha256(self.fixture["runner"].encode("utf-8")).hexdigest())
            pending.rename(trace / "request")
            try:
                self.wait_for_trace(trace, "armed", 20)
            except InvalidEvidence:
                # A late observer cannot start profiling after dispatch aborts.
                (trace / "stop").touch(exist_ok=True)
                raise
        try:
            status = self.child(f"{label}.driver", [sys.executable, str(self.root / "driver.py"),
                                                   batch, str(count), str(concurrency)], 360, path)
        finally:
            if trace is not None:
                (trace / "stop").touch(exist_ok=False)
                self.wait_for_trace(trace, "restored", 30)
        self.pressure_checkpoint(label, "after")
        original, result, writes = validate_capacity(load_json(path), status, self.fixture, batch, count, concurrency)
        require(self.keys.isdisjoint(original) and self.runs.isdisjoint(original.values()),
                "reused_dispatch_identity")
        self.check_continuity()
        self.event("measured", label=label, samples=count, write_gate=result, writes=writes)
        self.phase = f"{label}.settle"
        settlement = self.raw / f"{label}.settlement.json"
        status = self.child(f"{label}.verifier", [str(self.node), str(self.root / "verify-all.mjs"),
                                                 str(self.fixture_path), str(path)], 600, settlement)
        require(status == 0, "native_settlement_failed")
        proof = load_json(settlement)
        require(proof["expected"] == proof["settled_with_native_runner_proof"] == count and
                proof["remaining"] == 0 and identities(proof["identities"], count) == original,
                "native_settlement_identity_mismatch")
        self.check_continuity()
        self.keys.update(original)
        self.runs.update(original.values())
        self.event("settled", label=label, original_runs=count, same_runner_state=True)
        return {"write_gate": result, "writes": writes, "original_runs_settled": count,
                "capacity_sha256": digest(path), "settlement_sha256": digest(settlement)}

    def run(self):
        self.verify_owner()
        with (self.root / "capacity-revised.lock").open("a") as lease:
            try:
                fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise InvalidEvidence("fixture_capacity_lock_busy") from None
            if self.trace is not None:
                self.phase = "profile-preflight"
                require(self.trace.is_dir(), "runner_trace_mount_missing")
                self.wait_for_trace(self.trace, "filter-preflight-ready", 120)
            self.wait_for_fixture()
            self.event("started", job=self.job, order=list(ORDER), calm_seconds=CALM_SECONDS)
            for index, variant in enumerate(ORDER, 1):
                label = f"round-{index}"
                self.phase = f"{label}.switch"
                self.check_continuity()
                status = self.child(f"{label}.switch", ["bash", str(self.switch_writer), self.job, label, variant], 180)
                require(status == 0, "writer_switch_failed")
                self.check_continuity()
                self.event("writer_ready", label=label, variant=variant)
                self.verify_trial(f"{label}-warm", 6, 3)
                self.warmup_settlements += 6
                self.phase = f"{label}.calm"
                self.event("calm_started", seconds=CALM_SECONDS)
                time.sleep(CALM_SECONDS)
                results = self.verify_trial(label, 100, 20)
                self.rounds.append({"label": label, "variant": variant, **results})
            self.phase = "complete"
            self.check_continuity()

    def wait_for_trace(self, directory, name, timeout):
        deadline = time.monotonic() + timeout
        while not (directory / name).is_file():
            if (directory / "failed").is_file() or time.monotonic() >= deadline:
                raise InvalidEvidence("runner_trace_checkpoint_failed")
            time.sleep(0.05)

    def finish(self, reason):
        complete = (self.phase == "complete" and len(self.rounds) == len(ORDER) and
                    self.warmup_settlements == 6 * len(ORDER) and len(self.runs) == 106 * len(ORDER) and
                    self.continuity_checked and self.continuity_intact)
        passed = complete and reason is None and all(arm["write_gate"] == "passed" for arm in self.rounds if arm["variant"] == "B")
        summary = {"job": self.job, "comparison_id": self.run_id, "container_capacity": "passed" if passed else "failed",
                   "comparison_complete": complete, "reason": reason or (None if passed else "write_gate_failed"),
                   "last_phase": self.phase, "rounds": self.rounds, "warmup_original_runs_settled": self.warmup_settlements,
                   "measured_original_runs_settled": sum(arm["original_runs_settled"] for arm in self.rounds),
                   "same_runner_state_last_checked": self.continuity_intact, "quarantine_phase": "separate"}
        if self.trace is not None:
            summary.update(formal_release_evidence=False, diagnostic_profile="mongodb_runner_contention")
        pending = self.output / "terminal.tmp"
        with pending.open("x", encoding="utf-8") as stream:
            json.dump(summary, stream, indent=2)
            stream.write("\n")
        pending.replace(self.output / "terminal.json")
        self.event("terminal", **{key: value for key, value in summary.items() if key != "comparison_id"})
        return 0 if passed else 1


def interrupted(*_):
    raise KeyboardInterrupt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("job")
    parser.add_argument("fixture_root", type=Path)
    parser.add_argument("switch_writer", type=Path)
    parser.add_argument("new_evidence_dir", type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    if not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,79}", args.job):
        parser.error("JOB must be a lowercase fixture identifier")
    root, switch, output = (path.resolve() for path in (args.fixture_root, args.switch_writer, args.new_evidence_dir))
    owner = root / "fixture-owner"
    if (root != Path("/fixture") or not owner.is_file() or owner.is_symlink() or owner.read_text().strip() != args.job
            or switch != root / "switch-writer.sh" or not switch.is_file() or output != root / "abba"):
        parser.error("the staged /fixture directory, matching ownership and comparison entry points are required")
    try:
        output.mkdir(mode=0o700)
    except OSError:
        parser.error("provide a new evidence directory with an existing parent")
    comparison = Comparison(args.job, root, switch, output)
    reason = None
    signal.signal(signal.SIGTERM, interrupted)
    try:
        comparison.run()
    except InvalidEvidence as exc:
        reason = str(exc)
    except KeyboardInterrupt:
        reason = "interrupted"
    except Exception:
        # Child errors may refer to private fixture material. Raw logs stay local.
        reason = "invalid_or_unavailable_fixture_evidence"
    return comparison.finish(reason)


if __name__ == "__main__":
    sys.exit(main())
