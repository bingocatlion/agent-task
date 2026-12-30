#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-only
"""Collect Windows benchmark capacity evidence in a new per-backend directory.

Pass the benchmark terminal.json and its raw report directory. If the original
warmup reports were exported separately, pass their directory with --warmup-dir.
The new directory contains the unchanged reports in evidence/ and the validated
capacity fields in capacity-receipt.json. These fields can be added to a backend
release receipt together with independently collected release evidence.
A successful collection exits zero even when its verified candidate latency
exceeds the gate. The capacity receipt and stdout classify that result.
"""

import argparse
import importlib.util
import json
from pathlib import Path
import shutil
import tempfile


SPEC = importlib.util.spec_from_file_location("verify_mantis_rf3_release", Path(__file__).with_name("verify-mantis-rf3-release.py"))
rf3 = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(rf3)


def capacity_round(folder, terminal_round, number, arm, backend, comparison_id):
    label = f"round-{number}"
    require = rf3.require
    require(terminal_round["label"] == label and terminal_round["variant"] == ("B" if arm == "candidate" else "A")
            and terminal_round["original_runs_settled"] == 100, "Terminal report did not prove four ordered A/B/B/A rounds")
    capacity_sha = terminal_round["capacity_sha256"]
    settlement_sha = terminal_round["settlement_sha256"]
    require(isinstance(capacity_sha, str) and isinstance(settlement_sha, str), f"{label} is missing its terminal digests")
    measured = rf3.read_json(folder / f"{label}.capacity.json", capacity_sha)
    require(measured["format"] == "mantis-execution-capacity-v1"
            and measured["target"]["backend"] == backend and measured["target"]["topology"] == rf3.WINDOWS_TOPOLOGY
            and measured["fixture"]["batch"] == f"abba-{comparison_id}-{label}",
            f"{label} is not the selected Windows comparison and database")
    require(measured["preflight"] == {"attempted": 100, "verified_absent_with_timing": 100},
            f"{label} did not prove 100 fresh dispatch keys")

    p95, p99 = rf3.SERVICE_LIMITS[backend]
    gate = measured["write_gate"]
    require(gate["service_p95_strictly_below_ms"] == p95 and gate.get("service_p99_strictly_below_ms") == p99
            and gate["minimum_samples_per_operation"] == 20, f"{label} used different capacity thresholds")
    operations = measured["operations"]
    writes, receipt_service = {}, {}
    for operation_name, receipt_name in (("dispatch_create", "create_service"), ("dispatch_replay", "replay_service")):
        service = rf3.percentiles(operations[operation_name]["samples"], "service_ms")
        passed = service["p95_ms"] < p95 and (p99 is None or service["p99_ms"] < p99)
        report = {"service_p95_ms": service["p95_ms"], "passed": passed}
        if p99 is not None:
            report["service_p99_ms"] = service["p99_ms"]
        reported = gate["operations"][operation_name]
        require(reported == report and reported["passed"] is passed, f"{label} write gate disagrees with raw service timing")
        writes[operation_name] = {**report, "service_p99_ms": service["p99_ms"]}
        receipt_service[receipt_name] = service
    passed = all(report["passed"] for report in writes.values())
    status = "passed" if passed else "failed"
    require(gate["status"] == terminal_round["write_gate"] == status and terminal_round["writes"] == writes,
            f"{label} terminal verdict disagrees with raw service timing")

    entry = {
        "round": number, "arm": arm, "passing_service_latency": passed, "terminal_original_runs": 100,
        "capacity_sha256": capacity_sha, "settlement_sha256": settlement_sha,
        "warmup_capacity_sha256": rf3.digest(folder / f"{label}-warm.capacity.json"),
        "warmup_settlement_sha256": rf3.digest(folder / f"{label}-warm.settlement.json"),
        "client_create": rf3.percentiles(operations["dispatch_create"]["samples"], "client_round_trip_ms"),
        **receipt_service,
    }
    identities = rf3.check_round(folder, entry, number, arm, backend, p95, p99, rf3.WINDOWS_TOPOLOGY,
                                 require_candidate_pass=False)
    return entry, identities


def normalize(backend, terminal_path, raw_dir, warmup_dir, output):
    """Verify and copy capacity-only evidence. A valid failed gate stays diagnostic."""
    rf3.require(not output.exists() and not output.is_symlink(), "Output directory already exists")
    with tempfile.TemporaryDirectory(prefix=".rf3-capacity-", dir=output.parent) as temp:
        bundle = Path(temp) / "bundle"
        folder = bundle / "evidence"
        folder.mkdir(parents=True, mode=0o700)
        terminal_copy = folder / "terminal.json"
        shutil.copyfile(terminal_path, terminal_copy)
        terminal = rf3.read_json(terminal_copy)
        rounds = terminal["rounds"]
        comparison_id = terminal["comparison_id"]
        rf3.require(isinstance(comparison_id, str) and comparison_id and "container_capacity" in terminal
                    and terminal["comparison_complete"] is True and terminal["last_phase"] == "complete"
                    and terminal["same_runner_state_last_checked"] is True
                    and terminal["measured_original_runs_settled"] == 400 and terminal["warmup_original_runs_settled"] == 24
                    and len(rounds) == len(rf3.ARMS), "Expected a completed Windows container capacity comparison")
        entries, all_keys, all_runs = [], set(), set()
        for number, (terminal_round, arm) in enumerate(zip(rounds, rf3.ARMS), 1):
            label = f"round-{number}"
            for name in ("capacity", "settlement"):
                measured = f"{label}.{name}.json"
                warmup = f"{label}-warm.{name}.json"
                shutil.copyfile(raw_dir / measured, folder / measured)
                shutil.copyfile(warmup_dir / warmup, folder / warmup)
            entry, created = capacity_round(folder, terminal_round, number, arm, backend, comparison_id)
            keys, runs = {key for key, _ in created}, {run for _, run in created}
            rf3.require(all_keys.isdisjoint(keys) and all_runs.isdisjoint(runs),
                        "Measured rounds reused a dispatch key or Run ID")
            all_keys.update(keys)
            all_runs.update(runs)
            entries.append(entry)
        warmups = rf3.check_windows_warmups(folder, entries, all_keys, all_runs)
        passed = all(entry["passing_service_latency"] for entry in entries if entry["arm"] == "candidate")
        rf3.require(terminal["container_capacity"] == ("passed" if passed else "failed")
                    and terminal["reason"] == (None if passed else "write_gate_failed"),
                    "Terminal comparison outcome disagrees with the candidate gates")
        p95, p99 = rf3.SERVICE_LIMITS[backend]
        fragment = {
            "backend": backend, "capacity_evidence_status": "capacity_gate_passed" if passed else "diagnostic_capacity_gate_failed",
            "capacity_terminal_sha256": rf3.digest(terminal_copy),
            "all_candidate_capacity_rounds_passed": passed,
            "p95_strictly_below_ms": p95, "p99_strictly_below_ms": p99,
            "settled_round_runs": len(all_runs), "settled_warmup_runs": len(warmups), "rounds": entries,
        }
        (bundle / "capacity-receipt.json").write_text(json.dumps(fragment, indent=2) + "\n", encoding="utf-8")
        bundle.rename(output)
    return fragment


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=rf3.SERVICE_LIMITS, required=True)
    parser.add_argument("--terminal", type=Path, required=True)
    parser.add_argument("--raw-dir", type=Path, required=True)
    parser.add_argument("--warmup-dir", type=Path)
    parser.add_argument("--output", type=Path, required=True, help="new per-backend evidence directory")
    args = parser.parse_args()
    try:
        receipt = normalize(args.backend, args.terminal, args.raw_dir, args.warmup_dir or args.raw_dir, args.output)
    except (AttributeError, KeyError, OSError, TypeError, ValueError) as problem:
        parser.exit(1, f"Windows RF3 capacity evidence rejected: {problem}\n")
    print(receipt["capacity_evidence_status"])


if __name__ == "__main__":
    main()
