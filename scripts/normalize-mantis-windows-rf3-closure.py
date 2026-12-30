#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-only
"""Bind formal Windows RF3 host, bootstrap, recovery, and Docker absence evidence."""

import argparse
import importlib.util
from ipaddress import ip_address
import json
from pathlib import Path, PureWindowsPath
import re
import shutil
import tempfile
from uuid import UUID


def load_script(name):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(name + ".py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


capacity = load_script("normalize-mantis-windows-rf3-capacity")
recovery = load_script("collect-mantis-windows-rf3-recovery")
rf3 = recovery.rf3
DOCKER_ID = re.compile(r"[0-9a-f]{64}")
INPUT_NAMES = ("host-network.json", "database-bootstrap.json", "docker-cleanup-plan.json", "docker-cleanup-raw.json")


def members_by_container(phase):
    return {row["container_id"]: (row["database_member_id"], row["volume"]) for row in phase["members"]}


def check_host(host, owner, backend):
    suffix = "mongo" if backend == "mongodb" else "scylla"
    engine, network, storage = (host[field] for field in ("engine", "network", "storage"))
    rf3.require(host["format"] == "mantis-windows-rf3-host-network-v1"
                and re.fullmatch(rf"mantis-rf3-[0-9a-f]{{8}}-[0-9]+-{suffix}", owner)
                and host["fixture_owner"] == network["owner"] == owner
                and network["name"] == owner + "_rf3" and network["owner_label"] == "mantis.acceptance.owner"
                and network["internal"] is True and DOCKER_ID.fullmatch(network["id"]),
                "Host capture does not identify the original owned internal network")
    rf3.require(re.fullmatch(r"\d+\.\d+\.\d+", host["windows_version"])
                and re.fullmatch(r"[A-Za-z0-9:_-]{1,128}", engine["id"])
                and engine["os"] == "linux" and engine["architecture"] in {"amd64", "x86_64"},
                "Host capture does not identify a Windows Docker Desktop Linux amd64 engine")
    disk = PureWindowsPath(storage["docker_data_vhdx"])
    locations = [PureWindowsPath(row["path"]) for row in storage["configured_locations"]]
    rf3.require(disk.is_absolute() and re.fullmatch(r"[A-Za-z]:", disk.drive) and disk.drive.upper() != "C:"
                and disk.drive.upper() == storage["drive"].upper() and disk.name.lower() == "docker_data.vhdx"
                and storage["media_type"] == "ssd" and storage["physical_media_type"] == "SSD"
                and storage["physical_disk_match"] in {"unique_id", "serial_number"}
                and storage["configured_settings_file"] in {"settings.json", "settings-store.json"}
                and locations and all(path == disk or path in disk.parents for path in locations),
                "Host capture lacks the observed Docker data VHDX and SSD binding")


def check_bootstrap(backend, owner, initial, bootstrap, ring_path):
    members = members_by_container(initial)
    if backend == "mongodb":
        rf3.require(bootstrap.get("format") == "mantis-windows-rf3-mongodb-bootstrap-v1",
                    "MongoDB requires a live read-only bootstrap capture; the historical account receipt is insufficient")
        rf3.require(bootstrap["fixture_owner"] == owner and bootstrap["tls_mode"] == "requireTLS"
                    and bootstrap["unauthenticated_read_code"] == 13
                    and bootstrap["authenticated_app_role"] == {"role": "readWrite", "db": "mantis_execution"}
                    and bootstrap["majority_journal"] is True and bootstrap["majority_vote_count"] == 2
                    and bootstrap["healthy_data_members"] == 3,
                    "MongoDB bootstrap did not prove authenticated TLS, majority journaling, and three healthy members")
        observed = bootstrap["members"]
        rf3.require(len(observed) == 3 and all(row["votes"] == 1 and row["arbiter_only"] is False
                    and re.fullmatch(r"[0-9]+:" + re.escape(row["host"]), row["member_id"]) for row in observed)
                    and {row["host"] for row in observed} == {f"mongo{i}:27017" for i in range(1, 4)}
                    and {row["member_id"] for row in observed} == {identity for identity, _ in members.values()},
                    "MongoDB bootstrap membership differs from the original Docker phases")
    else:
        topology = bootstrap["topology"]
        rf3.require(topology["owner"] == owner and topology["keyspace"] == "mantis_test_execution_rf3"
                    and topology["authenticated_tls"] is True and topology["durable_writes"] is True
                    and topology["replication"] == {"class": "org.apache.cassandra.locator.NetworkTopologyStrategy",
                                                   "mantis_dc": "3"},
                    "ScyllaDB bootstrap did not prove authenticated TLS and durable RF3")
        bootstrap_ring = {ip_address(row["address"]): (UUID(row["member_id"]), row["rack"]) for row in topology["members"]}
        ring, online = rf3.read_scylla_ring(ring_path)
        containers = {row["name"]: (row["id"], row["volume"]) for row in bootstrap["members"]}
        rf3.require(len(topology["members"]) == len(bootstrap["members"]) == 3 and bootstrap_ring == ring
                    and len(online) == 3 and containers.keys() == {f"scylla{i}" for i in range(1, 4)},
                    "ScyllaDB bootstrap ring differs from the original nodetool and Docker phases")
        for number, member in enumerate(topology["members"], 1):
            container_id, volume = containers[f"scylla{number}"]
            rf3.require(members.get(container_id) == (member["member_id"], volume),
                        "ScyllaDB bootstrap changed a member's Docker container or volume binding")


def check_cleanup(backend, host, initial, plan, raw, plan_sha, original_digests):
    owner, engine, network = host["fixture_owner"], host["engine"]["id"], host["network"]["id"]
    ids = members_by_container(initial)
    runner_id = initial["runner"]["container_id"]
    rf3.require(plan["format"] == "mantis-windows-rf3-docker-cleanup-plan-v1"
                and raw["format"] == "mantis-windows-rf3-docker-cleanup-raw-v1"
                and plan["backend"] == raw["backend"] == backend and plan["fixture_owner"] == raw["fixture_owner"] == owner
                and plan["docker_engine_id"] == raw["docker_engine_id"] == engine and raw["plan_sha256"] == plan_sha,
                "Docker cleanup and its reviewed plan do not bind the original owner and engine")
    rf3.require(plan["network"] == {"id": network, "name": host["network"]["name"], "internal": True}
                and raw["removed_network_id"] == network, "Docker cleanup does not bind the original internal network")
    volumes = {volume for _, volume in ids.values()}
    planned = plan["database"]
    rf3.require(len(planned) == 3 and {row["container_id"]: row["volume"] for row in planned} == {
                    container: volume for container, (_, volume) in ids.items()
                } and len(raw["removed_containers"]) == len(raw["removed_volumes"]) == 3
                and set(raw["removed_containers"]) == set(ids) and set(raw["removed_volumes"]) == volumes,
                "Docker cleanup did not remove the original three member containers and volumes")
    runtime = plan["runtime"]
    runtime_volume = runtime["volume"]
    rf3.require(runner_id not in ids and runtime["service"] == "runtime" and runtime["container_id"] == runner_id
                and runtime_volume.startswith(owner + "_") and runtime_volume not in volumes
                and raw["runtime_cleanup"] == {"removed_container_id": runner_id, "removed_volume": runtime_volume,
                                               "checked_absent": True}
                and raw["runtime_cleanup"]["checked_absent"] is True, "Docker cleanup does not prove original runtime absence")
    empty = {"containers": [], "volumes": [], "networks": []}
    rf3.require(raw["checked_absent"] is True and raw["after_inventory"] == raw["after_owner_inventory"] == empty
                and raw["unproven_observed_mounts"] == plan["unproven_observed_mounts"] == []
                and all(row["preserved_other_volumes"] == [] for row in [*planned, runtime]),
                "Docker cleanup leaves unproven mounts or resources")
    digests = raw["inputs_sha256"]
    rf3.require(digests == plan["inputs_sha256"] and all(digests.get(key) == value for key, value in original_digests.items())
                and all(re.fullmatch(r"[0-9a-f]{64}", digests.get(key, "")) for key in (
                    "fixture-owner", "compose.json", "runtime-compose.json", "control.tar.zst", "candidate.tar.zst")),
                "Docker cleanup did not preserve the same raw evidence, Compose configuration, and archives")


def normalize(backend, source, inputs, output, *, allow_failed_capacity=False):
    rf3.require(not output.exists() and not output.is_symlink(), "Closure output already exists")
    with tempfile.TemporaryDirectory(prefix=".windows-rf3-closure-", dir=output.parent) as temporary:
        stage = Path(temporary)
        bundle = stage / "bundle"
        originals = bundle / "windows-closure-original"
        originals.mkdir(parents=True, mode=0o700)
        rf3.require(len(inputs) == len(INPUT_NAMES), "Expected four original closure inputs")
        for name, input_path in zip(INPUT_NAMES, inputs):
            rf3.require(input_path.is_file() and not input_path.is_symlink(), f"Missing original {name}")
            shutil.copyfile(input_path, originals / name)
        host, bootstrap, plan, raw = (rf3.read_json(originals / name) for name in INPUT_NAMES)
        owner = host["fixture_owner"]
        check_host(host, owner, backend)

        archived = source / "capacity" / "raw"
        for round_number in range(1, 5):
            for trial in (f"round-{round_number}", f"round-{round_number}-warm"):
                for kind in ("capacity", "settlement"):
                    recovery.original_file(source, f"capacity/raw/{trial}.{kind}.json")
        measured = capacity.normalize(backend, recovery.original_file(source, "capacity/terminal.json"),
                                      archived, archived, stage / "capacity")
        rf3.require(measured["all_candidate_capacity_rounds_passed"] is True or allow_failed_capacity,
                    "The capacity gate failed; use --allow-failed-capacity for a diagnostic closure audit")
        capacity_status = measured["capacity_evidence_status"]
        recovery.collect_recovery(source, stage / "recovery", backend)
        original_phases = stage / "recovery" / "windows-recovery-original"
        phases = {phase: rf3.read_json(original_phases / f"{phase}.json") for phase in recovery.PHASES}
        before = phases["before"]
        rf3.require(all(row["owner"] == owner and row["network_id"] == host["network"]["id"]
                        for row in before["members"])
                    and rf3.read_json(stage / "capacity" / "evidence" / "terminal.json")["job"] == owner,
                    "Host capture and original capacity or recovery refer to different owners or networks")
        recovery_reports = stage / "recovery" / "evidence"
        check_bootstrap(backend, owner, before, bootstrap, recovery_reports / "before.ring")

        fixture = bundle / "fixture"
        fixture.mkdir()
        shutdown = fixture / "cleanup.json"
        shutil.copyfile(recovery.original_file(source, "cleanup.json"), shutdown)
        cleanup = rf3.read_json(shutdown)
        rf3.require(cleanup["credentialRevoked"] is True and cleanup["runnerExit"] == "exited (0)",
                    "Original native Runner shutdown and credential revocation are missing")
        digests = {"cleanup.json": rf3.digest(shutdown)}
        for path in (stage / "capacity" / "evidence").iterdir():
            key = f"capacity/{path.name}" if path.name == "terminal.json" else f"capacity/raw/{path.name}"
            digests[key] = rf3.digest(path)
        for phase in recovery.PHASES:
            digests[f"{phase}.json"] = rf3.digest(original_phases / f"{phase}.json")
            shutil.copyfile(original_phases / f"{phase}.json", originals / f"{phase}.json")
            if phase != "before":
                digests[f"probe-{phase}.json"] = rf3.digest(recovery_reports / f"{phase}.json")
            if backend == "scylladb":
                digests[f"{phase}.ring.txt"] = rf3.digest(recovery_reports / f"{phase}.ring")
        check_cleanup(backend, host, before, plan, raw, rf3.digest(originals / "docker-cleanup-plan.json"), digests)

        snapshot = {field: host[field] for field in ("windows_version", "engine", "storage", "fixture_owner", "network")}
        runner = before["runner"]
        snapshot.update(tls_authenticated=True, majority_durable_writes=True, replication_factor=3,
                        capacity_evidence_status=capacity_status,
                        native_runner={"container_id": runner["container_id"], "started_at": runner["started_at"],
                                       "before_instance_id": runner["instance_id"],
                                       "recovered_instance_id": phases["recovered"]["runner"]["instance_id"]},
                        phases=phases, docker_cleanup=raw,
                        closure_original_sha256={name: rf3.digest(originals / name) for name in INPUT_NAMES})
        path = bundle / "docker-topology.json"
        path.write_text(json.dumps(snapshot, indent=2) + "\n", encoding="utf-8")
        fragment = {"backend": backend, "closure_evidence_status": "owned_docker_resources_verified_absent",
                    "capacity_evidence_status": capacity_status,
                    "topology": {"kind": rf3.WINDOWS_TOPOLOGY, "host_count": 1, "snapshot_sha256": rf3.digest(path)},
                    "cleanup": cleanup}
        rf3.verify_windows_database_topology(bundle, fragment, backend)
        (bundle / "windows-closure-receipt.json").write_text(json.dumps(fragment, indent=2) + "\n", encoding="utf-8")
        rf3.require(not output.exists() and not output.is_symlink(), "Closure output already exists")
        bundle.rename(output)
    return fragment


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=("mongodb", "scylladb"), required=True)
    parser.add_argument("--allow-failed-capacity", action="store_true",
                        help="audit closure for a complete four-round comparison that missed its latency gate")
    for name in ("source", "host-network", "bootstrap", "cleanup-plan", "cleanup-raw", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    args = parser.parse_args()
    try:
        normalize(args.backend, args.source, (args.host_network, args.bootstrap, args.cleanup_plan, args.cleanup_raw),
                  args.output, allow_failed_capacity=args.allow_failed_capacity)
    except (KeyError, TypeError, AttributeError, IndexError, ValueError, OSError) as error:
        parser.exit(1, f"Windows RF3 closure evidence rejected: {error}\n")
    print(f"windows_rf3_closure_collected={args.backend}")


if __name__ == "__main__":
    main()
