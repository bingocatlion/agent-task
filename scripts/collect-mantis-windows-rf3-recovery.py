#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-only
"""Validate and stage original Windows Docker RF3 recovery evidence."""

import argparse
from collections import Counter
import hashlib
import importlib.util
import json
from pathlib import Path
import re
import tempfile
from uuid import UUID


spec = importlib.util.spec_from_file_location("rf3_release", Path(__file__).with_name("verify-mantis-rf3-release.py"))
rf3 = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rf3)

PHASES = {"before": 3, "degraded": 2, "quorum-lost": 1, "recovered": 3}
FIXTURE_FIELDS = ("project_id", "workflow_id", "runner_id")
TARGET_FIELDS = ("backend", "backend_version", "origin")
DOCKER_ID = re.compile(r"[0-9a-f]{64}")


def original_file(root, name):
    path = root
    for part in Path(name).parts:
        path = path / part
        rf3.require(not path.is_symlink(), f"Symlink in original evidence path {name}")
    rf3.require(path.is_file(), f"Missing original evidence file {name}")
    return path


def original_json(root, name):
    return rf3.read_json(original_file(root, name))


def source_workloads(source, backend):
    terminal = original_json(source, "capacity/terminal.json")
    rounds = terminal["rounds"]
    rf3.require(terminal["comparison_complete"] is True and terminal["same_runner_state_last_checked"] is True
                and terminal["measured_original_runs_settled"] == 400
                and len(rounds) == len(rf3.ARMS), "Recovery requires an original four-round controller receipt")
    workloads = {}
    all_keys, all_runs = set(), set()
    fixture, target = None, None
    for number, (entry, variant) in enumerate(zip(rounds, "ABBA"), 1):
        label = f"round-{number}"
        rf3.require(entry["label"] == label and entry["variant"] == variant and entry["original_runs_settled"] == 100,
                    f"Controller receipt has a different round at {label}")
        checksum = entry["capacity_sha256"]
        current = rf3.read_json(original_file(source, f"capacity/raw/{label}.capacity.json"), checksum)
        current_fixture = {field: current["fixture"][field] for field in FIXTURE_FIELDS}
        current_target = {field: current["target"][field] for field in TARGET_FIELDS}
        if fixture is None:
            fixture, target = current_fixture, current_target
        rf3.require(current["format"] == "mantis-execution-capacity-v1"
                    and current_target["backend"] == backend and current_target == target and current_fixture == fixture
                    and all(isinstance(value, str) and value for value in (*target.values(), *fixture.values()))
                    and current["workload"]["runs"] == 100 and not current["errors"],
                    f"Original workload has different fixture scope at {label}")
        samples = current["operations"]["dispatch_create"]["samples"]
        rf3.check_samples(samples, 201)
        identities = rf3.identities(samples, 100)
        keys, runs = {key for key, _ in identities}, {run for _, run in identities}
        rf3.require(all_keys.isdisjoint(keys) and all_runs.isdisjoint(runs),
                    f"Original workload reuses a prior identity at {label}")
        workloads[checksum] = identities
        all_keys.update(keys)
        all_runs.update(runs)
    return workloads, fixture, target


def check_host_phases(phases, backend, runner_id, evidence):
    before = phases["before"]
    runner, writer = before["runner"], before["writer"]
    rf3.require(DOCKER_ID.fullmatch(runner["container_id"]) and runner["instance_id"] == runner_id
                and runner["started_at"] and writer["container_id"] == runner["container_id"]
                and type(writer["process_id"]) is int and writer["process_id"] > 0 and writer["started_at"],
                "Original recovery phase is not bound to the native Runner and Writer")
    owner, network = (before["members"][0][field] for field in ("owner", "network_id"))
    rf3.require(re.fullmatch(r"mantis-rf3-[a-z0-9-]+", owner) and DOCKER_ID.fullmatch(network),
                "Original recovery phase lacks an owned Docker network identity")
    original, previous_online = None, None
    for phase, available in PHASES.items():
        data = phases[phase]
        rf3.require(data["runner"] == runner and data["writer"] == writer,
                    f"Runner or Writer identity changed in {phase}")
        members = data["members"]
        rf3.require(len(members) == 3 and all(
            DOCKER_ID.fullmatch(row["container_id"]) and row["owner"] == owner and row["network_id"] == network
            and type(row["running"]) is bool and row["published_ports"] == []
            and all(isinstance(row[key], str) and row[key] for key in ("database_member_id", "volume"))
            for row in members), f"Original Docker members are missing or outside their owned network in {phase}")
        identities = {row["container_id"]: (row["database_member_id"], row["volume"]) for row in members}
        rf3.require(len(identities) == 3 and len({item[0] for item in identities.values()}) == 3
                    and len({item[1] for item in identities.values()}) == 3,
                    f"Original Docker members repeat an identity or volume in {phase}")
        if original is None:
            original = identities
        rf3.require(identities == original, f"Original Docker member, database identity or volume changed in {phase}")
        online = {row["container_id"] for row in members if row["running"]}
        rf3.require(len(online) == available and (phase in ("before", "recovered") or online < previous_online),
                    f"Original Docker members do not prove the expected fault sequence in {phase}")
        previous_online = online
        if backend == "scylladb":
            ring, up = rf3.read_scylla_ring(evidence / f"{phase}.ring")
            rf3.require({UUID(row["database_member_id"]) for row in members} == {node for node, _ in ring.values()}
                        and {UUID(row["database_member_id"]) for row in members if row["running"]}
                        == {ring[address][0] for address in up}, f"Original Docker members disagree with nodetool in {phase}")
        else:
            primary = data.get("primary_container_id")
            if phase == "quorum-lost":
                rf3.require(primary is None, "MongoDB host snapshot retained a primary after quorum loss")
            else:
                rf3.require(primary in online, f"MongoDB host snapshot lacks an online primary in {phase}")
                if phase == "degraded":
                    rf3.require(before["primary_container_id"] not in online,
                                "MongoDB did not stop the original primary before election")


def collect_recovery(source, output, backend):
    rf3.require(not output.exists() and not output.is_symlink(), "Recovery output already exists")
    workloads, fixture, target = source_workloads(source, backend)
    with tempfile.TemporaryDirectory(prefix=".windows-rf3-recovery-", dir=output.parent) as temporary:
        staged = Path(temporary) / "overlay"
        evidence = staged / "evidence"
        snapshots = staged / "windows-recovery-original"
        staged.mkdir(mode=0o700)
        evidence.mkdir()
        snapshots.mkdir()
        host_phases, host_digests, receipt = {}, {}, {}
        for phase in PHASES:
            name = f"{phase}.json"
            original = original_file(source, name).read_bytes()
            host_phases[phase] = json.loads(original)
            host_digests[phase] = hashlib.sha256(original).hexdigest()
            (snapshots / name).write_bytes(original)
            if backend == "scylladb":
                (evidence / f"{phase}.ring").write_bytes(original_file(source, f"{phase}.ring.txt").read_bytes())
            if phase != "before":
                original = original_file(source, f"probe-{name}").read_bytes()
                probe = json.loads(original)
                rf3.require(probe["format"] == "mantis-execution-quorum-v1" and probe["fixture"] == fixture
                            and all(probe["target"].get(field) == target[field] for field in TARGET_FIELDS),
                            f"Original probe has different fixture scope in {phase}")
                (evidence / name).write_bytes(original)
                receipt[phase] = {
                    "receipt_sha256": hashlib.sha256(original).hexdigest(),
                    "verified": dict(Counter(sample["operation"] for sample in probe["samples"])),
                }
        if backend == "scylladb":
            rf3.verify_scylla_ring_recovery(evidence)
        check_host_phases(host_phases, backend, fixture["runner_id"], evidence)
        timing = rf3.check_recovery(evidence, receipt, workloads, backend)
        report = {"backend": backend, "recovery_scope": "all_rounds", "recovery": receipt,
                  "quorum_refusal_timing": timing, "original_host_phase_sha256": host_digests}
        (staged / "windows-recovery-receipt.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        rf3.require(not output.exists() and not output.is_symlink(), "Recovery output already exists")
        staged.rename(output)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=("mongodb", "scylladb"), required=True)
    parser.add_argument("--source", type=Path, required=True, help="original Windows recovery archive directory")
    parser.add_argument("--output", type=Path, required=True, help="new recovery-only overlay directory")
    args = parser.parse_args()
    try:
        collect_recovery(args.source, args.output, args.backend)
    except (KeyError, TypeError, IndexError, ValueError, OSError) as error:
        parser.exit(1, f"Windows RF3 recovery evidence rejected: {error}\n")
    print(f"windows_rf3_recovery_collected={args.backend}")


if __name__ == "__main__":
    main()
