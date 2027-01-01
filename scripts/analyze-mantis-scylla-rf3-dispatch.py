#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-only
"""Compare the measured server path across exact Windows RF3 A/B/B/A rounds."""

import argparse
from hashlib import sha256
from itertools import combinations
import json
import math
from pathlib import Path


TOP_LEVEL = (
    "execution_authentication",
    "execution_dispatch_prepare",
    "execution_dispatch_target",
    "execution_dispatch_command",
    "execution_dispatch_enqueue",
    "execution_dispatch_workflow_settle_join",
    "execution_dispatch_attach",
)
TARGET_COMMAND_ENQUEUE = TOP_LEVEL[2:5]
HTTP_PREPARATION = (
    "writer", "replay_lookup", "project", "workflow", "sandbox",
)
DETAIL = (
    "target_opening", "target_opening_cql", "target_opening_wait",
    "target_project_accounts", "target_closing",
    "target_closing_cql", "target_closing_wait", "target_retry",
    "command_read", "command_report_index", "command_report_bucket_read",
    "command_report_publish_wait", "command_report_cas", "command_workflow_target", "command_workflow_target_join",
    "command_workflow_guard", "command_insert_cas", "enqueue_wait", "enqueue_head", "enqueue_cas",
    "enqueue_reconcile_conflict", "enqueue_reconcile_ambiguous",
)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def percentiles(samples):
    values = sorted(samples)
    return {f"p{percent}_ms": round(values[math.ceil(len(values) * percent / 100) - 1], 3)
            for percent in (50, 95, 99)}


def duration(value):
    require(type(value) in (int, float) and math.isfinite(value) and value >= 0,
            "Invalid elapsed time in a measured sample")
    return value


def compare_round(capacity, expected, number):
    label = f"round-{number}"
    raw = (capacity / "raw" / f"{label}.capacity.json").read_bytes()
    digest = sha256(raw).hexdigest()
    require(expected["label"] == label and expected["capacity_sha256"] == digest
            and expected["original_runs_settled"] == 100, f"Incorrect capacity binding for {label}")
    report = json.loads(raw)
    workload = report["workload"]
    require(report["target"]["backend"] == "scylladb" and workload["runs"] == 100
            and workload["concurrency"] == 20 and report["timing"]["service_metric"] == "execution_system"
            and report["timing"]["percentile_method"] == "nearest_rank", f"Unexpected workload in {label}")
    writes = report["operations"]["dispatch_create"]
    samples = writes["samples"]
    require(len(samples) == writes["attempted"] == writes["verified"] == 100
            and all(sample["verified"] is True and sample["http_status"] == 201 for sample in samples),
            f"Unverified create requests in {label}")
    service = [duration(sample["service_ms"]) for sample in samples]
    actual = percentiles(service)
    recorded = expected["writes"]["dispatch_create"]
    require(actual["p95_ms"] == recorded["service_p95_ms"] and actual["p99_ms"] == recorded["service_p99_ms"],
            f"Server measurements disagree with the terminal receipt for {label}")
    stages = [sample["native_dispatch_stages_ms"] for sample in samples]
    for total, row in zip(service, stages):
        require(all(name in row for name in TOP_LEVEL), f"Incomplete server timing in {label}")
        require(sum(duration(row[name]) for name in TOP_LEVEL) <= total + 0.01,
                f"Top-level phases exceed request time in {label}")
    detail = {}
    for name in DETAIL:
        key = "execution_dispatch_" + name
        measured = [duration(row[key]) for row in stages if key in row]
        if measured:
            detail[name] = {"observed_samples": len(measured),
                            "positive_duration_samples": sum(value > 0 for value in measured),
                            **percentiles(measured)}
    # These are the foreground intervals inside preparation. Catalog fetches
    # launched as prefetches are counted here only while the request waits.
    preparation_keys = ["execution_dispatch_" + step for step in HTTP_PREPARATION]
    prepared_rows = []
    missing_preparation = invalid_preparation = 0
    preparation_other = []
    for row in stages:
        if any(key not in row for key in preparation_keys):
            missing_preparation += 1
            continue
        values = [duration(row[key]) for key in preparation_keys]
        remainder = row["execution_dispatch_prepare"] - sum(values)
        if remainder < -0.01:
            invalid_preparation += 1
            continue
        prepared_rows.append(values)
        preparation_other.append(max(0, remainder))
    preparation = {
        "complete_samples": len(prepared_rows),
        "missing_samples": missing_preparation,
        "invalid_samples": invalid_preparation,
    }
    if prepared_rows:
        preparation["measured_foreground_intervals"] = {
            step: percentiles([row[index] for row in prepared_rows])
            for index, step in enumerate(HTTP_PREPARATION)
        }
        preparation["other_preparation_time"] = percentiles(preparation_other)

    remaining = {}
    perfect_overlap = {}
    for count in range(1, len(TARGET_COMMAND_ENQUEUE) + 1):
        for phases in combinations(TARGET_COMMAND_ENQUEUE, count):
            key = "+".join(name.removeprefix("execution_dispatch_") for name in phases)
            per_request = [[row[name] for name in phases] for row in stages]
            outside = [max(0, total - sum(phase_ms)) for total, phase_ms in zip(service, per_request)]
            remaining[key] = percentiles(outside)
            if count > 1:
                perfect_overlap[key] = percentiles([rest + max(phase_ms)
                                                    for rest, phase_ms in zip(outside, per_request)])
    # These waits sit in three disjoint top-level phases. Missing optional
    # timing is unknown, including in older reports that omitted report wait.
    waits = (
        ("execution_dispatch_target_closing_wait", "execution_dispatch_target_closing"),
        ("execution_dispatch_command_report_publish_wait", "execution_dispatch_command_report_index"),
        ("execution_dispatch_enqueue_wait", "execution_dispatch_enqueue"),
    )
    observed_report = sum(waits[1][0] in row for row in stages)
    outside_waits = []
    outside_publisher_and_fifo = []
    invalid_waits = 0
    publisher_and_fifo = waits[1:]
    for total, row in zip(service, stages):
        if all(wait in row and parent in row and duration(row[wait]) <= duration(row[parent]) + 0.01
               for wait, parent in publisher_and_fifo):
            outside_publisher_and_fifo.append(max(0, total - sum(row[wait] for wait, _ in publisher_and_fifo)))
        if any(wait not in row or parent not in row for wait, parent in waits):
            continue
        if any(duration(row[wait]) > duration(row[parent]) + 0.01 for wait, parent in waits):
            invalid_waits += 1
            continue
        outside_waits.append(max(0, total - sum(row[wait] for wait, _ in waits)))
    wait_attribution = {
        "report_wait_observed_samples": observed_report,
        "samples_with_all_three_waits": len(outside_waits),
        "samples_with_publisher_and_fifo_waits": len(outside_publisher_and_fifo),
        "samples_with_invalid_parent_timing": invalid_waits,
    }
    if outside_publisher_and_fifo:
        wait_attribution["same_request_service_without_publisher_and_fifo_wait"] = percentiles(outside_publisher_and_fifo)
    if outside_waits:
        wait_attribution["same_request_service_without_recorded_waits"] = percentiles(outside_waits)

    return {"round": number, "variant": expected["variant"], "raw_capacity_sha256": digest,
            "dispatch_create_server": actual,
            "client_round_trip_minus_server": percentiles([
                duration(sample["client_round_trip_ms"]) - total
                for sample, total in zip(samples, service)]),
            "top_level_server_phases": {name: percentiles([row[name] for row in stages]) for name in TOP_LEVEL},
            "overlapping_detail": detail, "http_preparation": preparation,
            "wait_attribution": wait_attribution,
            "same_request_phase_subtraction": remaining,
            "same_request_perfect_phase_overlap": perfect_overlap}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capacity-dir", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    arguments = parser.parse_args()
    capacity = arguments.capacity_dir
    terminal_raw = (capacity / "terminal.json").read_bytes()
    terminal = json.loads(terminal_raw)
    rounds = terminal["rounds"]
    require(terminal["comparison_complete"] is True and terminal["measured_original_runs_settled"] == 400
            and terminal["warmup_original_runs_settled"] == 24
            and [row["variant"] for row in rounds] == list("ABBA"), "A complete settled A/B/B/A receipt is required")
    result = {"scope": "windows_scylladb_rf3_dispatch_server_attribution",
              "terminal_sha256": sha256(terminal_raw).hexdigest(),
              "samples_per_round": 100, "concurrency": 20,
              "phase_subtraction_is_measured_capacity": False,
              "phase_overlap_is_measured_capacity": False,
              "rounds": [compare_round(capacity, row, number) for number, row in enumerate(rounds, 1)]}
    with arguments.output.open("x", encoding="utf-8") as destination:
        json.dump(result, destination, indent=2, allow_nan=False)
        destination.write("\n")


if __name__ == "__main__":
    main()
