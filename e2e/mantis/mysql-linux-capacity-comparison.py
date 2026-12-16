#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-only

"""Run two exact application builds on one hosted runner in A, B, B, A order."""

import argparse
import hashlib
import json
from pathlib import Path
import re
import runpy
import subprocess

FIXTURE = Path(__file__).with_name("mysql-linux-capacity.py")
CONTRACT = runpy.run_path(str(FIXTURE))
ARMS = ("A", "B", "B", "A")
EXPECTED_PROCESSES = {"execution-api": 0, "execution-observer": 0, "runner-fixture": 0}
FixtureError = CONTRACT["FixtureError"]
require, dump = CONTRACT["require"], CONTRACT["dump"]


def digest(path):
    hasher = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def build_identity(directory, revision):
    require(re.fullmatch(r"[a-f0-9]{40}", revision), "A full application source revision is required")
    build = {}
    for name, package in (("execution", "agentflow/cmd/agentflow"), ("runner", "agentflow/cmd/agentflow-runner")):
        path = directory / name
        metadata = subprocess.check_output(["go", "version", "-m", str(path)], text=True).splitlines()
        require(f"\tpath\t{package}" in metadata and all(f"\tbuild\t{setting}" in metadata for setting in (
            f"vcs.revision={revision}", "vcs.modified=false", "GOOS=linux", "GOARCH=arm64",
        )), f"{name} is not the clean Linux ARM64 build of {revision}")
        build[name] = {"source_revision": revision, "sha256": digest(path)}
    return build


def read_json(path):
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        raise FixtureError(f"Could not read {path.parent.name}/{path.name}") from None
    require(isinstance(data, dict), f"{path.name} must contain a JSON object")
    return data


def verify_arm(evidence, exit_code, used_containers):
    summary = read_json(evidence / "summary.json")
    require("fixture_error" not in summary, f"Fixture reported a setup or receipt error in {evidence.name}/summary.json")
    rounds, runs = CONTRACT["ROUNDS"], CONTRACT["RUNS"]
    expected_workload = {"rounds": rounds, "runs": runs, "concurrency": CONTRACT["CONCURRENCY"]}
    require(summary.get("workload") == expected_workload and
            summary.get("service_p95_strictly_below_ms") == CONTRACT["WRITE_LIMIT_MS"] and
            summary.get("target_deployment_topology_verified") is False,
            "Fixture workload, latency gate or topology drifted")
    actual_mysql = summary.get("mysql", {})
    expected_mysql = {"version": CONTRACT["VERSION"], "image": CONTRACT["IMAGE"], "innodb_use_native_aio": "1",
                      "innodb_flush_log_at_trx_commit": "1", "sync_binlog": "1",
                      "native_aio_requested_by_flag": False, "redis_services": 0}
    require(all(actual_mysql.get(key) == value for key, value in expected_mysql.items()) and
            re.fullmatch(r"sha256:[a-f0-9]{64}", actual_mysql.get("image_id", "")),
            "Fixture did not use the pinned MySQL and its durable default AIO configuration")
    container_id = (evidence / "mysql-start.log").read_text(encoding="utf-8").partition("\n")[0]
    require(re.fullmatch(r"[a-f0-9]{64}", container_id) and container_id not in used_containers,
            "Missing or reused MySQL container identity")
    cleanup = read_json(evidence / "cleanup.json")
    require(summary.get("cleanup_passed") is True and cleanup.get("container_removed") is True and
            cleanup.get("private_runner_state_removed") is True and cleanup.get("process_exit_codes") == EXPECTED_PROCESSES and
            cleanup.get("runner") == {"runnerExit": "exited (0)", "credentialRevoked": True},
            "Fixture cleanup, process exit or Runner credential revocation could not be verified")
    recovery = read_json(evidence / "recovery.json")
    require(summary.get("outage_and_recovery_passed") is True and recovery.get("passed") is True and
            recovery.get("original_receipts_expected") == recovery.get("original_receipts_recovered") == rounds * runs,
            "Fixture did not recover every original dispatch receipt")

    metrics, gates, old_keys, old_runs = [], [], set(), set()
    config = None
    for number in range(1, rounds + 1):
        path = evidence / f"round-{number}.json"
        report = read_json(path)
        receipt = read_json(evidence / f"round-{number}-host-and-gate.json")
        fixture, target = report["fixture"], report["target"]
        arm_config = {"observer": target["origin"], "project": fixture["project_id"],
                      "workflow": fixture["workflow_id"], "runner": fixture["runner_id"]}
        if config is None:
            config = arm_config
        require(arm_config == config and receipt.get("round") == number and receipt.get("complete") is True and
                receipt.get("report_sha256") == digest(path) and receipt.get("settled_with_native_runner_proof") == runs,
                f"Round {number} changed its fixture identity or lacks verified settlement")
        cohort, measured, passed = CONTRACT["verify_round"](report, fixture["batch"], config, receipt.get("benchmark_exit"))
        require(measured == receipt.get("metrics") and passed is receipt.get("write_gate_passed") and
                not old_keys.intersection(cohort) and not old_runs.intersection(cohort.values()),
                f"Round {number} has inconsistent gate evidence or reused dispatch identities")
        old_keys.update(cohort)
        old_runs.update(cohort.values())
        metrics.append(measured)
        gates.append(passed)

    passed = all(gates)
    require(summary.get("write_gate_passed_by_round") == gates and summary.get("passed") is passed and
            exit_code == (0 if passed else 1), "Fixture exit does not agree with the strict service p95 gate")
    used_containers.add(container_id)
    return {"mysql_container_id": container_id, "mysql_image_id": actual_mysql["image_id"],
            "original_receipts_recovered": recovery["original_receipts_recovered"], "round_metrics": metrics,
            "write_gate_passed_by_round": gates, "passed": passed}


def run_comparison(build_dir, evidence, revisions):
    path = evidence / "comparison.json"
    result = {"order": list(ARMS), "target_deployment_topology_verified": False, "complete": False, "arms": []}
    dump(path, result)
    try:
        require(revisions["A"] != revisions["B"], "The comparison requires two distinct application revisions")
        builds = {variant: build_identity(build_dir / variant, revision) for variant, revision in revisions.items()}
        containers, image_id = set(), None
        for index, variant in enumerate(ARMS, 1):
            label = f"{index:02d}-{variant}"
            print(f"Starting comparison arm {label} at {revisions[variant]}", flush=True)
            arm = {"label": label, "build": builds[variant]}
            result["arms"].append(arm)
            dump(path, result)
            directory = build_dir / variant
            require(build_identity(directory, revisions[variant]) == arm["build"], f"Application build identity changed for {label}")
            arm_evidence = evidence / label
            completed = subprocess.run(["timeout", "--kill-after=60s", "22m", "python3", "-B", str(FIXTURE),
                                        "--execution", str(directory / "execution"), "--runner", str(directory / "runner"),
                                        "--evidence", str(arm_evidence)], check=False)
            arm["fixture_exit"] = completed.returncode
            require(completed.returncode in (0, 1), f"Fixture timed out or exited {completed.returncode} in {label}")
            arm.update(verify_arm(arm_evidence, completed.returncode, containers))
            if image_id is None:
                image_id = arm["mysql_image_id"]
            require(arm["mysql_image_id"] == image_id, f"MySQL image identity changed in {label}")
            dump(path, result)
    except (FixtureError, OSError, ValueError, KeyError, TypeError, subprocess.CalledProcessError) as error:
        result["comparison_error"] = str(error) if isinstance(error, FixtureError) else type(error).__name__
        dump(path, result)
        print(f"Controlled comparison failed: {result['comparison_error']}", flush=True)
        return 2
    result["complete"] = True
    result["passed"] = all(arm["passed"] for arm in result["arms"])
    dump(path, result)
    return 0 if result["passed"] else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build-dir", type=Path, required=True)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--baseline", required=True)
    parser.add_argument("--candidate", required=True)
    args = parser.parse_args()
    return run_comparison(args.build_dir.resolve(), args.evidence.resolve(), {"A": args.baseline, "B": args.candidate})


if __name__ == "__main__":
    raise SystemExit(main())
