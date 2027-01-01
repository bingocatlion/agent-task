#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-only
"""Verify the Linux binaries and both physical RF3 evidence bundles before publication."""

import argparse
from collections import Counter
import hashlib
from ipaddress import ip_address
import json
import math
import os
from pathlib import Path, PureWindowsPath
import re
import subprocess
import sys
import tarfile
from uuid import UUID


ARMS = ("control", "candidate", "candidate", "control")
HOSTS = ("Server2", "Server3", "Server4")
PHYSICAL_TOPOLOGY = "physical-vpc-rf3-tls-majority"
WINDOWS_TOPOLOGY = "windows-docker-rf3-tls-majority"
OPERATIONS = {"dispatch_create": 201, "dispatch_replay": 201, "read_run": 200, "read_dispatch_key": 200}
SERVICE_LIMITS = {"mongodb": (100, None), "scylladb": (150, 200)}
QUORUM_FAILURES = {"prior_lookup", "probe_lookup", "prior_replay", "probe_dispatch"}
QUORUM_REFUSALS = {"credential_lookup_unavailable", "dispatch_association_unavailable"}
QUORUM_TIMEOUT_MS = {"mongodb": 45_000, "scylladb": 8_000}
RELEASE_BINARY_ROLES = {"agentflow": "agentflow/cmd/agentflow", "agentflow-runner": "agentflow/cmd/agentflow-runner"}
RELEASE_METADATA = {"agentflow.buildinfo", "agentflow-runner.buildinfo", "provenance.txt", "SHA256SUMS"}
RELEASE_MEMBERS = RELEASE_BINARY_ROLES.keys() | RELEASE_METADATA


def require(condition, detail):
    if not condition:
        raise ValueError(detail)


def digest(path):
    checksum = hashlib.sha256()
    with path.open("rb") as data:
        for chunk in iter(lambda: data.read(1024 * 1024), b""):
            checksum.update(chunk)
    return checksum.hexdigest()


def read_release_tar(stream, candidate):
    metadata, hashes = {}, {}
    with tarfile.open(fileobj=stream, mode="r|") as archive:
        for entry in archive:
            name = entry.name
            require(name in RELEASE_MEMBERS and name not in hashes and entry.isfile(),
                    "Release archive contains an unexpected, repeated or non-regular member")
            limit = 512 * 1024 * 1024 if name in RELEASE_BINARY_ROLES else 64 * 1024
            require(0 < entry.size <= limit, f"Invalid release archive member size for {name}")
            with archive.extractfile(entry) as content:
                checksum = hashlib.sha256()
                if name in RELEASE_METADATA:
                    data = content.read()
                    metadata[name] = data.decode()
                    checksum.update(data)
                else:
                    for chunk in iter(lambda: content.read(1024 * 1024), b""):
                        checksum.update(chunk)
                hashes[name] = checksum.hexdigest()
    require(hashes.keys() == RELEASE_MEMBERS, "Release archive is missing a required member")
    for name, field in (("agentflow", "execution_sha256"), ("agentflow-runner", "runner_sha256")):
        require(hashes[name] == candidate[field], f"Packaged {name} differs from the physical candidate")
    expected = {f"{sha}  {name}" for name, sha in hashes.items() if name != "SHA256SUMS"}
    manifest = metadata["SHA256SUMS"].splitlines()
    require(len(manifest) == len(expected) and set(manifest) == expected, "Invalid release archive checksum manifest")
    provenance = metadata["provenance.txt"].splitlines()
    for field in ("source_commit", "source_tree"):
        require([line for line in provenance if line.startswith(f"{field}=")] == [f"{field}={candidate[field]}"],
                f"Release provenance has a missing or different {field}")
    return metadata


def go_release_metadata(info, role, commit):
    lines = [line.strip() for line in info.splitlines()]
    require([line for line in lines if line.startswith("path\t")] == [f"path\t{RELEASE_BINARY_ROLES[role]}"],
            f"{role} has an unexpected Go command path")
    settings = {}
    for line in lines:
        if not line.startswith("build\t"):
            continue
        key, sep, value = line.removeprefix("build\t").partition("=")
        require(sep and key not in settings, f"{role} has invalid or repeated Go build settings")
        settings[key] = value
    expected = {"GOOS": "linux", "GOARCH": "amd64", "vcs": "git", "vcs.revision": commit, "vcs.modified": "false"}
    require(all(settings.get(key) == value for key, value in expected.items()),
            f"{role} is not a clean Linux amd64 build of the release commit")
    require(not settings.keys() & {"-cover", "-covermode", "-coverpkg"}, f"{role} has coverage instrumentation")
    return settings


def verify_release_archive(path, candidate, execution, runner):
    with path.open("rb") as package:
        require(package.read(4) == b"\x28\xb5\x2f\xfd", "Expected the Zstandard-compressed Linux release archive")
        package.seek(0)
        checksum = hashlib.sha256()
        for chunk in iter(lambda: package.read(1024 * 1024), b""):
            checksum.update(chunk)
        require(checksum.hexdigest() == candidate["inner_archive_sha256"],
                "Linux release archive differs from the package used in physical testing")
        package.seek(0)
        with subprocess.Popen(["zstd", "-q", "-d", "-c"], stdin=package, stdout=subprocess.PIPE) as decoder:
            with decoder.stdout as stream:
                metadata = read_release_tar(stream, candidate)
                # Let zstd finish and validate the frame after tar's terminator.
                while stream.read(1024 * 1024):
                    pass
            require(decoder.wait() == 0, "Linux release archive did not decompress cleanly")
    commit = candidate["source_commit"]
    for name, binary in (("agentflow", execution), ("agentflow-runner", runner)):
        with binary.open("rb") as data:
            header = data.read(20)
        require(header.startswith(b"\x7fELF\x02\x01\x01") and header[18:20] == b"\x3e\x00",
                f"{name} is not a Linux x86-64 ELF binary")
        build = subprocess.run(["go", "version", "-m", str(binary.resolve())],
                               env={**os.environ, "GOTOOLCHAIN": "local"}, capture_output=True, text=True, timeout=20, check=True)
        require(go_release_metadata(build.stdout, name, commit) ==
                go_release_metadata(metadata[name + ".buildinfo"], name, commit),
                f"{name}'s packaged Go metadata differs from the executable")


def read_json(path, expected_digest=None):
    data = path.read_bytes()
    if expected_digest is not None:
        require(hashlib.sha256(data).hexdigest() == expected_digest, f"Digest mismatch for {path.name}")
    return json.loads(data)


def identities(samples, count):
    keys = {item["dispatch_key"] for item in samples}
    runs = {item["run_id"] for item in samples}
    require(len(samples) == len(keys) == len(runs) == count and all(isinstance(value, str) and value for value in keys | runs),
            "Missing or repeated dispatch keys or Run IDs")
    return {(item["dispatch_key"], item["run_id"]) for item in samples}


def check_samples(samples, status):
    require(all(item["verified"] is True and not item["errors"] and item["http_status"] == status for item in samples),
            f"Unverified samples or unexpected HTTP status (expected {status})")


def percentiles(samples, field):
    values = [row[field] for row in samples]
    require(all(type(value) in (int, float) and math.isfinite(value) and value >= 0 for value in values),
            f"Invalid {field} sample")
    values.sort()
    return {"samples": len(values), "p95_ms": values[math.ceil(len(values) * 0.95) - 1],
            "p99_ms": values[math.ceil(len(values) * 0.99) - 1]}


def require_formal_scope(record, detail):
    require(record.get("formal_release_evidence", True) is True and "windows_host_counter_window" not in record and
            record.get("diagnostic_profile") != "windows_host_boundary_counters",
            detail)


def check_round(folder, entry, number, arm, backend, p95, p99, topology=PHYSICAL_TOPOLOGY, *,
                require_candidate_pass=True, for_release=False):
    require(entry["round"] == number and entry["arm"] == arm, "Expected four ordered A/B/B/A rounds")
    measured = read_json(folder / f"round-{number}.capacity.json", entry["capacity_sha256"])
    if for_release:
        require_formal_scope(measured, "Diagnostic capacity measurements are ineligible for release")
    require(not measured["errors"] and measured["workload"]["runs"] == 100 and measured["workload"]["concurrency"] == 20,
            "The physical capacity round must contain 100 tasks at concurrency 20")
    require(measured["target"]["backend"] == backend and measured["target"]["topology"] == topology,
            "Capacity samples are not bound to the selected database topology")
    require(measured["timing"]["service_metric"] == "execution_system" and measured["timing"]["percentile_method"] == "nearest_rank",
            "Capacity timing must come from the Execution service")
    operations = measured["operations"]
    created = identities(operations["dispatch_create"]["samples"], 100)
    require(set(operations) == OPERATIONS.keys(), "Capacity round omitted a required operation")
    for name, status in OPERATIONS.items():
        operation = operations[name]
        require(operation["attempted"] == operation["verified"] == 100, f"Incomplete {name} operation")
        require(identities(operation["samples"], 100) == created, f"{name} reports different original Runs")
        check_samples(operation["samples"], status)

    passed = True
    for operation_name, receipt_name in (("dispatch_create", "create_service"), ("dispatch_replay", "replay_service")):
        operation = operations[operation_name]
        service = percentiles(operation["samples"], "service_ms")
        require(all(operation["service"][key] == value and entry[receipt_name][key] == value
                    for key, value in service.items()), f"Inconsistent {operation_name} service latency")
        passed = passed and service["p95_ms"] < p95 and (p99 is None or service["p99_ms"] < p99)
    client = percentiles(operations["dispatch_create"]["samples"], "client_round_trip_ms")
    require(all(entry["client_create"][key] == value for key, value in client.items()), "Inconsistent client round-trip latency")
    require(entry["passing_service_latency"] is passed and (not require_candidate_pass or arm != "candidate" or passed),
            "Candidate service latency exceeded its gate")

    if topology == WINDOWS_TOPOLOGY:
        settled = read_json(folder / f"round-{number}.settlement.json", entry["settlement_sha256"])
        settled_identity = native_settlement_identities(settled, 100, "Windows Runner did not settle 100 original Runs")
    else:
        settled = read_json(folder / f"round-{number}.settled.json", entry["settlement_sha256"])
        if backend == "scylladb":
            settled_identity = native_settlement_identities(settled, 100, "ScyllaDB Runner did not settle 100 original Runs")
        else:
            require(settled["phase"] == "settled" and settled["status"] == "passed" and not settled["errors"],
                    "MongoDB Runner settlement did not pass")
            settled_samples = settled["samples"]
            check_samples(settled_samples, 200)
            require(all(item["operation"] == "native_settlement" and item["dispatch_settled"] is True for item in settled_samples),
                    "MongoDB settlement is missing native Runner completion")
            settled_identity = identities(settled_samples, 100)
    require(entry["terminal_original_runs"] == 100 and settled_identity == created,
            "Runner settlement contains different Run IDs or dispatch keys")
    return created


def native_settlement_identities(settlement, count, detail):
    require(settlement["expected"] == settlement["settled_with_native_runner_proof"] == count and settlement["remaining"] == 0,
            detail)
    return identities(settlement["identities"], count)


def check_windows_warmups(folder, rounds, measured_keys, measured_runs):
    """Copy the benchmark's two raw round-N-warm JSON files per round into evidence/.

    Each Windows round receipt adds warmup_capacity_sha256 and
    warmup_settlement_sha256 over the unchanged bytes of those files. The
    measured capacity file also retains the original target and fixture metadata.
    """
    require(len(rounds) == len(ARMS), "Windows warmup evidence requires four rounds")
    warmups = set()
    warmup_keys, warmup_runs = set(), set()
    for number, entry in enumerate(rounds, 1):
        label = f"round-{number}-warm"
        capacity_sha = entry.get("warmup_capacity_sha256")
        settlement_sha = entry.get("warmup_settlement_sha256")
        require(all(isinstance(sha, str) and re.fullmatch(r"[0-9a-f]{64}", sha)
                    for sha in (capacity_sha, settlement_sha)), f"Missing Windows warmup digests for {label}")
        capacity = read_json(folder / f"{label}.capacity.json", capacity_sha)
        settlement = read_json(folder / f"{label}.settlement.json", settlement_sha)
        measured = read_json(folder / f"round-{number}.capacity.json", entry["capacity_sha256"])
        fixture = measured["fixture"]
        require(capacity["format"] == "mantis-execution-capacity-v1"
                and capacity["target"] == measured["target"]
                and capacity["target"]["topology"] == WINDOWS_TOPOLOGY
                and fixture["batch"].endswith(f"-round-{number}")
                and all(isinstance(fixture.get(field), str) and fixture[field]
                        for field in ("project_id", "workflow_id", "runner_id"))
                and capacity["fixture"] == {**fixture, "batch": f"{fixture['batch']}-warm"},
                f"Windows warmup {label} is not bound to its measured fixture and batch")
        require(not capacity["errors"] and capacity["workload"]["runs"] == 6 and capacity["workload"]["concurrency"] == 3
                and capacity["preflight"] == {"attempted": 6, "verified_absent_with_timing": 6},
                f"Windows warmup {label} did not prove six fresh runs at concurrency three")
        created = capacity["operations"]["dispatch_create"]
        require(created["attempted"] == created["verified"] == 6, f"Windows warmup {label} did not create six runs")
        check_samples(created["samples"], 201)
        original = identities(created["samples"], 6)
        detail = f"Windows warmup {label} settlement did not prove its six original Runs"
        require(native_settlement_identities(settlement, 6, detail) == original, detail)
        keys, runs = {key for key, _ in original}, {run for _, run in original}
        require(warmup_keys.isdisjoint(keys) and warmup_runs.isdisjoint(runs)
                and measured_keys.isdisjoint(keys) and measured_runs.isdisjoint(runs),
                f"Windows warmup {label} reused a warmup or measured dispatch key or Run ID")
        warmups.update(original)
        warmup_keys.update(keys)
        warmup_runs.update(runs)
    return warmups


def check_quorum_refusals(samples):
    check_samples(samples, 503)
    require(all(item["response_kind"] in QUORUM_REFUSALS and item["api_error"]["code"] == item["response_kind"]
                for item in samples), "Quorum loss lacks a structured storage refusal")


def quorum_refusal_timing(result, backend):
    deadline = QUORUM_TIMEOUT_MS[backend]
    require(result.get("request_timeout_ms") == deadline, f"Incorrect {backend} majority-loss deadline")
    timing = {"request_timeout_ms": deadline}
    for field in ("service_ms", "client_round_trip_ms"):
        values = [sample.get(field) for sample in result["samples"]]
        require(len(values) == len(QUORUM_FAILURES) and
                all(type(value) in (int, float) and math.isfinite(value) and 0 <= value < deadline for value in values),
                f"Missing or out-of-bounds majority-loss {field}")
        timing[f"max_{field}"] = max(values)
    return timing


def check_recovery(folder, receipt, workloads, backend, warmups=()):
    originals = set().union(*workloads.values())
    count = len(originals)
    expected_counts = {
        "degraded": {"read_run": count, "read_dispatch_key": count, "probe_absence": 1},
        "quorum-lost": dict.fromkeys(QUORUM_FAILURES, 1),
        "recovered": {"read_run": count, "read_dispatch_key": count, "probe_absence": 1, "prior_replay": 1,
                      "probe_dispatch": 1, "probe_replay": 1, "probe_read_run": 1, "probe_read_dispatch_key": 1,
                      "native_settlement": count + 1},
    }
    prior, probe_request, refusal_timing = None, None, None
    for phase, counts in expected_counts.items():
        record = receipt[phase]
        result = read_json(folder / f"{phase}.json", record["receipt_sha256"])
        require(result["phase"] == phase and result["status"] == "passed" and not result["errors"], f"{phase} did not pass")
        require(result["target"]["backend"] == backend, f"{phase} used a different database backend")
        require(Counter(item["operation"] for item in result["samples"]) == counts and record["verified"] == counts,
                f"{phase} does not cover the full expected scenario")
        groups = {name: [item for item in result["samples"] if item["operation"] == name] for name in counts}
        reported_workloads = result["prior_workloads"]
        require(len(reported_workloads) == len(workloads) and {entry["sha256"] for entry in reported_workloads} == workloads.keys(),
                f"{phase} refers to a different set of measured workloads")
        declared_prior = result["selected_prior"]
        declared_probe = result["probe"]
        request = (declared_probe["dispatch_key"], declared_probe["request_body_sha256"])
        if phase == "degraded":
            prior = declared_prior
            probe_request = request
            require((prior["dispatch_key"], prior["run_id"]) in workloads.get(prior["source_sha256"], set()) and
                    all(key != request[0] for key, _ in originals) and re.fullmatch(r"[0-9a-f]{64}", request[1]),
                    "Degraded phase did not select an original Run from its measured workload and a distinct probe")
            require(all(key != request[0] for key, _ in warmups), "Recovery probe reused a Windows warmup dispatch key")
        require(declared_prior == prior and request == probe_request, f"{phase} changed the original Run or probe request")
        if phase == "quorum-lost":
            check_quorum_refusals(result["samples"])
            refusal_timing = quorum_refusal_timing(result, backend)
            for name in ("prior_lookup", "prior_replay"):
                item = groups[name][0]
                require(item["dispatch_key"] == prior["dispatch_key"] and item["expected_run_id"] == prior["run_id"],
                        f"{name} did not exercise the selected original Run")
            for name in ("probe_lookup", "probe_dispatch"):
                require(groups[name][0]["dispatch_key"] == request[0], f"{name} did not exercise the recovery probe")
            continue
        check_samples(groups["probe_absence"], 404)
        require(groups["probe_absence"][0]["dispatch_key"] == request[0], f"{phase} checked absence for a different probe")
        for operation in ("read_run", "read_dispatch_key"):
            check_samples(groups[operation], 200)
            require(identities(groups[operation], count) == originals, f"{phase} read did not preserve all expected original Runs")
        if phase == "recovered":
            require(result["degraded_receipt_sha256"] == receipt["degraded"]["receipt_sha256"] and
                    result["failure_receipt_sha256"] == receipt["quorum-lost"]["receipt_sha256"],
                    "Recovery is not linked to the verified degraded and quorum-loss samples")
            probe = identities(groups["probe_dispatch"], 1)
            require(probe == {(request[0], declared_probe["run_id"])} and all(run != declared_probe["run_id"] for _, run in originals),
                    "Recovered probe used a different key or reused a prior Run ID")
            require(all(run != declared_probe["run_id"] for _, run in warmups), "Recovery probe reused a Windows warmup Run ID")
            for operation in ("probe_dispatch", "probe_replay", "probe_read_run", "probe_read_dispatch_key"):
                check_samples(groups[operation], 201 if operation in ("probe_dispatch", "probe_replay") else 200)
                require(identities(groups[operation], 1) == probe, f"{operation} did not preserve the single probe Run")
            check_samples(groups["prior_replay"], 201)
            require(identities(groups["prior_replay"], 1) == {(prior["dispatch_key"], prior["run_id"])},
                    "Recovery replay did not preserve the selected original Run")
            check_samples(groups["native_settlement"], 200)
            require(all(item["dispatch_settled"] is True for item in groups["native_settlement"])
                    and identities(groups["native_settlement"], count + 1) == originals | probe,
                    "Recovered Runner did not settle the expected original Runs and probe exactly")
    return refusal_timing



def read_scylla_ring(path):
    members, online = {}, set()
    for line in path.read_text().splitlines():
        columns = line.split()
        if not columns or not re.fullmatch(r"[UD][NLJM]", columns[0]):
            continue
        require(len(columns) >= 5 and columns[0] in ("UN", "DN"),
                f"ScyllaDB reported a non-normal member in {path.name}")
        address = ip_address(columns[1])
        node_id = UUID(columns[-2])
        require(address not in members, f"ScyllaDB reported a repeated member in {path.name}")
        members[address] = (node_id, columns[-1])
        if columns[0] == "UN":
            online.add(address)
    require(len(members) == len({node_id for node_id, _ in members.values()}) ==
            len({rack for _, rack in members.values()}) == len(HOSTS),
            f"ScyllaDB did not report three unique member identities and racks in {path.name}")
    return members, online


def verify_scylla_ring_recovery(folder):
    baseline, before = read_scylla_ring(folder / "before.ring")
    require(len(before) == len(HOSTS), "ScyllaDB was not healthy before the fault scenario")
    previous = before
    for phase, expected in (("degraded", 2), ("quorum-lost", 1), ("recovered", 3)):
        members, online = read_scylla_ring(folder / f"{phase}.ring")
        require(members == baseline, f"ScyllaDB member identities changed in {phase}")
        require(len(online) == expected, f"ScyllaDB membership in {phase} does not match the tested quorum")
        require(phase == "recovered" or online < previous, f"ScyllaDB restored a member before {phase}")
        previous = online


def verify_windows_database_topology(evidence, receipt, backend, *, verify_workloads=False):
    topology = receipt["topology"]
    require(topology["kind"] == WINDOWS_TOPOLOGY and topology["host_count"] == 1,
            f"{backend} requires an explicitly declared single Windows host")
    snapshot = read_json(evidence / "docker-topology.json", topology["snapshot_sha256"])
    if verify_workloads:
        require(snapshot.get("capacity_evidence_status") == "capacity_gate_passed",
                f"{backend} closure audit is ineligible for release without a passing capacity gate")
    engine = snapshot["engine"]
    require(snapshot["windows_version"] and engine["id"] and engine["os"] == "linux"
            and engine["architecture"] in {"amd64", "x86_64"}, "Expected a Windows Docker Desktop Linux amd64 engine")
    storage = snapshot["storage"]
    disk = PureWindowsPath(storage["docker_data_vhdx"])
    require(disk.is_absolute() and disk.name.lower() == "docker_data.vhdx" and disk.drive.upper() == storage["drive"].upper()
            and disk.drive.upper() != "C:" and storage["media_type"] == "ssd", "Docker database data must be on an SSD outside C:")
    network = snapshot["network"]
    owner = snapshot["fixture_owner"]
    require(re.fullmatch(r"mantis-rf3-[a-z0-9-]+", owner) and network["owner"] == owner and network["internal"] is True
            and network["name"] == owner + "_rf3" and network["owner_label"] == "mantis.acceptance.owner"
            and re.fullmatch(r"[0-9a-f]{64}", network["id"]), "Expected an owned internal Docker network")
    require(snapshot["tls_authenticated"] is True and snapshot["replication_factor"] == 3
            and snapshot["majority_durable_writes"] is True, f"{backend} requires authenticated TLS and durable RF3")

    runner = snapshot["native_runner"]
    require(re.fullmatch(r"[0-9a-f]{64}", runner["container_id"]) and runner["started_at"]
            and runner["before_instance_id"] and runner["before_instance_id"] == runner["recovered_instance_id"],
            f"{backend} recovery changed the native Runner instance")
    phases = snapshot["phases"]
    writer = phases["degraded"]["writer"]
    require(re.fullmatch(r"[0-9a-f]{64}", writer["container_id"]) and writer["process_id"] > 0 and writer["started_at"]
            and all(phases[phase]["writer"] == writer for phase in ("quorum-lost", "recovered")),
            f"{backend} recovery changed the Writer process")
    previous = None
    for phase, available in (("before", 3), ("degraded", 2), ("quorum-lost", 1), ("recovered", 3)):
        members = phases[phase]["members"]
        require(len(members) == 3 and all(member["owner"] == owner and member["network_id"] == network["id"]
                and not member["published_ports"] and type(member["running"]) is bool for member in members),
                f"{backend} {phase} escaped its isolated Docker network")
        identities = {member["container_id"]: (member["database_member_id"], member["volume"]) for member in members}
        require(len(identities) == 3 and all(re.fullmatch(r"[0-9a-f]{64}", key) for key in identities)
                and len({value[0] for value in identities.values() if value[0]}) == 3
                and len({value[1] for value in identities.values() if value[1]}) == 3,
                f"{backend} {phase} needs distinct containers, members and volumes")
        require(previous is None or identities == previous, f"{backend} {phase} changed a container, member or data volume")
        require(sum(member["running"] for member in members) == available,
                f"{backend} {phase} did not prove {available} available replicas")
        previous = identities
    if backend == "mongodb":
        before = phases["before"]["primary_container_id"]
        degraded = phases["degraded"]
        require(before in previous and degraded["primary_container_id"] in previous and before != degraded["primary_container_id"]
                and any(member["container_id"] == before and not member["running"] for member in degraded["members"])
                and any(member["container_id"] == degraded["primary_container_id"] and member["running"] for member in degraded["members"]),
                "MongoDB did not elect a different primary when its original container stopped")
    cleanup = snapshot["docker_cleanup"]
    require(cleanup["checked_absent"] is True and set(cleanup["removed_containers"]) == previous.keys()
            and set(cleanup["removed_volumes"]) == {item[1] for item in previous.values()}
            and cleanup["removed_network_id"] == network["id"], f"{backend} owned Docker resources remain")
    runtime = cleanup.get("runtime_cleanup", {})
    empty_inventory = {"containers": [], "volumes": [], "networks": []}
    require(runtime.get("checked_absent") is True and runtime["removed_container_id"] == runner["container_id"]
            and runner["container_id"] not in previous and runtime["removed_volume"] not in cleanup["removed_volumes"]
            and runtime["removed_volume"].startswith(owner + "_")
            and cleanup.get("unproven_observed_mounts") == []
            and cleanup.get("after_inventory") == cleanup.get("after_owner_inventory") == empty_inventory,
            f"{backend} original runtime absence or complete Docker inventory is missing")
    originals = evidence / "windows-closure-original"
    hashes = snapshot["closure_original_sha256"]
    names = ("host-network.json", "database-bootstrap.json", "docker-cleanup-plan.json", "docker-cleanup-raw.json")
    require(set(hashes) == set(names) and all(re.fullmatch(r"[0-9a-f]{64}", value) for value in hashes.values()),
            "Original Windows closure artifact digests are missing")
    host, bootstrap, plan, raw = (read_json(originals / name, hashes[name]) for name in names)
    require(host["format"] == "mantis-windows-rf3-host-network-v1" and all(host[key] == snapshot[key] for key in (
        "windows_version", "engine", "storage", "fixture_owner", "network")), "Original Windows host capture differs")
    require(raw == cleanup and raw["format"] == "mantis-windows-rf3-docker-cleanup-raw-v1"
            and plan["format"] == "mantis-windows-rf3-docker-cleanup-plan-v1"
            and raw["plan_sha256"] == hashes["docker-cleanup-plan.json"]
            and raw["fixture_owner"] == plan["fixture_owner"] == owner
            and raw["docker_engine_id"] == plan["docker_engine_id"] == engine["id"]
            and raw["backend"] == plan["backend"] == backend and plan["unproven_observed_mounts"] == []
            and plan["inputs_sha256"] == raw["inputs_sha256"]
            and plan["runtime"]["container_id"] == runner["container_id"]
            and plan["runtime"]["volume"] == runtime["removed_volume"],
            "Original Windows Docker cleanup and reviewed plan differ")
    require(len(plan["database"]) == 3
            and {row["container_id"]: row["volume"] for row in plan["database"]} == {
                container: identity[1] for container, identity in previous.items()}
            and plan["network"] == {"id": network["id"], "name": network["name"], "internal": True}
            and all(row["preserved_other_volumes"] == [] for row in [*plan["database"], plan["runtime"]]),
            "Reviewed Windows Docker plan changed an original resource or preserved a volume")
    if backend == "mongodb":
        require(bootstrap.get("format") == "mantis-windows-rf3-mongodb-bootstrap-v1"
                and bootstrap["fixture_owner"] == owner and bootstrap["tls_mode"] == "requireTLS"
                and bootstrap["unauthenticated_read_code"] == 13 and bootstrap["majority_journal"] is True
                and bootstrap["authenticated_app_role"] == {"role": "readWrite", "db": "mantis_execution"}
                and bootstrap["majority_vote_count"] == 2 and bootstrap["healthy_data_members"] == 3
                and {row["member_id"] for row in bootstrap["members"]} == {value[0] for value in previous.values()},
                "Live MongoDB bootstrap evidence is missing or differs")
    else:
        observed = bootstrap["topology"]
        require(observed["owner"] == owner and observed["authenticated_tls"] is True and observed["durable_writes"] is True
                and observed["replication"].get("mantis_dc") == "3"
                and {row["member_id"] for row in observed["members"]} == {value[0] for value in previous.values()},
                "Live ScyllaDB bootstrap evidence is missing or differs")
    inputs = raw["inputs_sha256"]
    for name, phase in phases.items():
        path = f"{name}.json"
        checksum = inputs[path]
        require(re.fullmatch(r"[0-9a-f]{64}", checksum) and read_json(originals / path, checksum) == phase,
                "Original Windows Docker recovery phase differs")
    require(inputs["cleanup.json"] == digest(evidence / "fixture" / "cleanup.json"),
            "Original Windows Runner shutdown receipt differs")
    if verify_workloads:
        folder = evidence / "evidence"
        paths = {"capacity/terminal.json": folder / "terminal.json"}
        for number in range(1, len(ARMS) + 1):
            for label in (f"round-{number}", f"round-{number}-warm"):
                for sample in ("capacity", "settlement"):
                    name = f"{label}.{sample}.json"
                    paths[f"capacity/raw/{name}"] = folder / name
        for phase in phases:
            if phase != "before":
                paths[f"probe-{phase}.json"] = folder / f"{phase}.json"
            if backend == "scylladb":
                paths[f"{phase}.ring.txt"] = folder / f"{phase}.ring"
        require(all(inputs[key] == digest(path) for key, path in paths.items()),
                "Release measurements differ from the original Windows cleanup inputs")
    return {"engine_id": engine["id"], "data_vhdx": str(disk), "container_count": len(previous),
            "candidate_archive_sha256": inputs["candidate.tar.zst"],
            "control_archive_sha256": inputs["control.tar.zst"]}


def verify_backend(root, receipt, backend, topology=PHYSICAL_TOPOLOGY):
    require_formal_scope(receipt, f"{backend} diagnostic backend evidence is ineligible for release")
    prefix = "mongo" if backend == "mongodb" else "scylla"
    p95, p99 = SERVICE_LIMITS[backend]
    require(receipt["p95_strictly_below_ms"] == p95 and receipt["p99_strictly_below_ms"] == p99,
            f"Incorrect {backend} release thresholds")
    require(receipt["all_candidate_capacity_rounds_passed"] is True, f"{backend} candidate capacity gate failed")
    require(receipt.get("recovery_scope") == "all_rounds",
            f"{backend} release recovery must cover all four measured rounds")
    evidence = root / f"{prefix}-evidence"
    docker = None
    if topology == PHYSICAL_TOPOLOGY:
        require(tuple(receipt["topology"]["physical_hosts"]) == HOSTS,
                f"{backend} did not pass on the three declared physical hosts")
        require(tuple(receipt["owned_fixture_directories_removed_on"]) == HOSTS, "Fixture closure lacks one or more physical hosts")
        if backend == "scylladb":
            require(receipt["owned_fixture_firewall_removed"] is True, "ScyllaDB fixture firewall was not removed")
    else:
        docker = verify_windows_database_topology(evidence, receipt, backend, verify_workloads=True)
        require(all(docker[f"{arm}_archive_sha256"] == receipt["builds"][arm]["inner_archive_sha256"]
                    for arm in ("control", "candidate")),
                f"{backend} preserved Windows release archives differ from the tested build pair")
    folder = evidence / "evidence"
    if topology == WINDOWS_TOPOLOGY:
        require_formal_scope(read_json(folder / "terminal.json"),
                             f"{backend} diagnostic comparison terminal is ineligible for release")
    if backend == "scylladb":
        verify_scylla_ring_recovery(folder)
    require(len(receipt["rounds"]) == len(ARMS), "Capacity evidence does not contain A/B/B/A rounds")
    candidate_runs = 0
    all_rounds = {}
    all_keys, all_runs = set(), set()
    for number, (round_receipt, arm) in enumerate(zip(receipt["rounds"], ARMS), 1):
        created = check_round(folder, round_receipt, number, arm, backend, p95, p99, topology, for_release=True)
        keys = {key for key, _ in created}
        runs = {run_id for _, run_id in created}
        require(all_keys.isdisjoint(keys) and all_runs.isdisjoint(runs), "Capacity rounds reused a dispatch key or Run ID")
        all_keys.update(keys)
        all_runs.update(runs)
        workload_digest = round_receipt["capacity_sha256"]
        all_rounds[workload_digest] = created
        if arm == "candidate":
            candidate_runs += len(created)
    warmups = check_windows_warmups(folder, receipt["rounds"], all_keys, all_runs) if topology == WINDOWS_TOPOLOGY else ()
    refusal_timing = check_recovery(folder, receipt["recovery"], all_rounds, backend, warmups)
    cleanup = read_json(evidence / "fixture" / "cleanup.json")
    require(cleanup == receipt["cleanup"] and cleanup["credentialRevoked"] is True and cleanup["runnerExit"] == "exited (0)",
            f"{backend} Runner shutdown or credential revocation is missing")
    result = {"settled_round_runs": len(all_runs),
              "recovered_candidate_runs_and_probe": candidate_runs + 1,
              "recovered_original_runs_and_probe": len(all_runs) + 1,
              "recovery_scope": "all_rounds", "quorum_refusal_timing": refusal_timing}
    if docker is not None:
        result["docker"] = docker
        result["settled_warmup_runs"] = len(warmups)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release-commit", required=True)
    parser.add_argument("--topology", default=PHYSICAL_TOPOLOGY, choices=(PHYSICAL_TOPOLOGY, WINDOWS_TOPOLOGY))
    for name in ("release-archive", "execution", "runner", "evidence-root", "mongodb-receipt", "scylladb-receipt"):
        parser.add_argument(f"--{name}", type=Path, required=True)
    args = parser.parse_args()
    try:
        require(re.fullmatch(r"[0-9a-f]{40}", args.release_commit), "Expected the full release commit")
        mongodb, scylladb = read_json(args.mongodb_receipt), read_json(args.scylladb_receipt)
        require(mongodb["builds"] == scylladb["builds"] and mongodb["build_run"] == scylladb["build_run"],
                "MongoDB and ScyllaDB did not use the same build pair")
        candidate = mongodb["builds"]["candidate"]
        require(candidate["source_commit"] == args.release_commit and candidate["execution_sha256"] == digest(args.execution)
                and candidate["runner_sha256"] == digest(args.runner), "Physical candidate differs from the release commit or binaries")
        tree = subprocess.run(["git", "rev-parse", "--verify", f"{args.release_commit}^{{tree}}"],
                              cwd=Path(__file__).resolve().parent.parent, capture_output=True, text=True, timeout=15, check=True)
        require(tree.stdout.strip() == candidate["source_tree"], "Attested source tree differs from the release commit's Git tree")
        verify_release_archive(args.release_archive, candidate, args.execution, args.runner)
        root = args.evidence_root
        for receipt in (mongodb, scylladb):
            require(receipt["remote_artifact_attestation_sha256"] == digest(root / "verified-builds.txt")
                    and receipt["cleanup_log_sha256"] == digest(root / "rf3-cleanup.log"),
                    "Missing or changed physical build attestation or cleanup log")
        cleanup_log = (root / "rf3-cleanup.log").read_text().splitlines()
        if args.topology == PHYSICAL_TOPOLOGY:
            require(cleanup_log == [f"remote_fixture_cleaned={host}" for host in HOSTS],
                    "Physical resource cleanup did not cover all three hosts")
        else:
            require(cleanup_log == ["owned_docker_fixture_removed=mongodb", "owned_docker_fixture_removed=scylladb"],
                    "Owned Windows Docker fixture cleanup is incomplete")
        attestation = (root / "verified-builds.txt").read_text().split("arm=project-snapshot\n")
        require(len(attestation) == 2 and {f"source_commit={args.release_commit}", f"source_tree={candidate['source_tree']}",
                f"{candidate['execution_sha256']}  agentflow", f"{candidate['runner_sha256']}  agentflow-runner",
                f"{candidate['inner_archive_sha256']}  mantis-linux-amd64-capacity.tar.zst"} <= set(attestation[1].splitlines()),
                "Physical runner host did not attest the exact release candidate")
        result = {backend: verify_backend(root, receipt, backend, args.topology)
                  for backend, receipt in (("mongodb", mongodb), ("scylladb", scylladb))}
        if args.topology == WINDOWS_TOPOLOGY:
            require(result["mongodb"]["docker"] == result["scylladb"]["docker"],
                    "MongoDB and ScyllaDB did not use the same Windows Docker engine and SSD data disk")
    except (KeyError, OSError, TypeError, ValueError, tarfile.TarError, subprocess.SubprocessError) as problem:
        parser.exit(1, f"Physical RF3 release evidence rejected: {problem}\n")
    print(json.dumps({"verified": True, "release_commit": args.release_commit,
                      "release_archive_sha256": candidate["inner_archive_sha256"], "topology": args.topology, "backends": result}))


if __name__ == "__main__":
    main()
