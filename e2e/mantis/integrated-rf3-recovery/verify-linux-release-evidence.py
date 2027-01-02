"""Validate Linux capacity and same-fixture recovery against original samples."""
from collections import Counter
import importlib.util
import json
from pathlib import Path
from shutil import copyfile
import sys
from tempfile import TemporaryDirectory


directory, reference_path, verifier_path, output = map(Path, sys.argv[1:])
spec = importlib.util.spec_from_file_location("rf3_release", verifier_path)
rf3 = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rf3)
read, require = rf3.read_json, rf3.require
reference = read(reference_path)
raw = directory / "raw"
capacity = read(directory / "capacity.json")
terminal = read(raw / "terminal.json")
backend = read(directory / "before.json")["backend"]
p95, p99 = rf3.SERVICE_LIMITS[backend]
require(terminal["comparison_complete"] and terminal["same_runner_state_last_checked"]
        and terminal["measured_original_runs_settled"] == 400 and terminal["warmup_original_runs_settled"] == 24,
        "Linux comparison did not preserve the original Runner through 400 runs and 24 warmups")
require([entry["label"] for entry in terminal["rounds"]] == [f"round-{i}" for i in range(1, 5)]
        and [entry["variant"] for entry in terminal["rounds"]] == list("ABBA"),
        "Linux phase order or workload labels differ")
for arm, expected in reference["builds"].items():
    actual = capacity["builds"][arm]
    for key in ("source_commit", "source_tree", "linux_amd64_archive_sha256", "execution_sha256", "runner_sha256"):
        require(actual[key] == expected[key], f"Linux {backend} {arm} {key} differs from the attested package")
candidate = reference["builds"]["candidate"]
proof = (raw / "verified-builds.txt").read_text().split("arm=project-snapshot\n")
require(len(proof) == 2 and {
    f"source_commit={candidate['source_commit']}", f"source_tree={candidate['source_tree']}",
    f"{candidate['execution_sha256']}  agentflow", f"{candidate['runner_sha256']}  agentflow-runner",
    f"{candidate['linux_amd64_archive_sha256']}  mantis-linux-amd64-capacity.tar.zst",
} <= set(proof[1].splitlines()), "Linux runtime did not verify the released binaries")

workloads, warmups, rounds = {}, set(), []
keys, runs = set(), set()
for entry in terminal["rounds"]:
    label = entry["label"]
    result = {"round": label, "arm": entry["variant"]}
    for suffix, count, concurrency in (("", 100, 20), ("-warm", 6, 3)):
        report_path = raw / f"{label}{suffix}.capacity.json"
        settlement_path = raw / f"{label}{suffix}.settlement.json"
        report = read(report_path, entry["capacity_sha256"] if not suffix else None)
        settlement = read(settlement_path, entry["settlement_sha256"] if not suffix else None)
        rf3.require_formal_scope(report, "Host diagnostic data cannot satisfy the Linux release gate")
        require(report["format"] == "mantis-execution-capacity-v1" and not report["errors"]
                and report["target"]["backend"] == backend
                and report["target"]["topology"] == "linux-docker-rf3-tls-majority"
                and report["workload"]["runs"] == count and report["workload"]["concurrency"] == concurrency
                and report["timing"]["service_metric"] == "execution_system"
                and report["timing"]["percentile_method"] == "nearest_rank",
                f"Linux workload scope differs for {label}{suffix}")
        operations = report["operations"]
        require(set(operations) == set(rf3.OPERATIONS), "Linux workload omitted a business operation")
        created = rf3.identities(operations["dispatch_create"]["samples"], count)
        require(rf3.native_settlement_identities(settlement, count, "Linux native settlement is incomplete") == created,
                "Original dispatch keys and Run IDs differ from native settlements")
        for key, status in rf3.OPERATIONS.items():
            operation = operations[key]
            require(operation["attempted"] == operation["verified"] == count
                    and rf3.identities(operation["samples"], count) == created,
                    f"Linux {key} did not exercise the same original workload")
            rf3.check_samples(operation["samples"], status)
            if suffix or key not in ("dispatch_create", "dispatch_replay"):
                continue
            service = rf3.percentiles(operation["samples"], "service_ms")
            require(all(operation["service"][field] == value for field, value in service.items()),
                    "Linux service latency differs from original Execution timings")
            if entry["variant"] == "B":
                require(service["p95_ms"] < p95 and (p99 is None or service["p99_ms"] < p99),
                        f"Linux {backend} latency gate failed in {label} {key}")
            result[key] = service
        new_keys, new_runs = {k for k, _ in created}, {r for _, r in created}
        require(keys.isdisjoint(new_keys) and runs.isdisjoint(new_runs), "Linux workloads reused keys or Run IDs")
        keys.update(new_keys)
        runs.update(new_runs)
        report_sha = rf3.digest(report_path)
        if suffix:
            warmups.update(created)
            result.update(warmup_sha256=report_sha, warmup_settlement_sha256=rf3.digest(settlement_path))
        else:
            workloads[report_sha] = created
            result.update(capacity_sha256=report_sha, settlement_sha256=rf3.digest(settlement_path))
    rounds.append(result)

phases = {"before": 3, "degraded": 2, "quorum-lost": 1, "recovered": 3}
snapshots = {phase: read(directory / f"{phase}.json") for phase in phases}
before = snapshots["before"]
identity = before["process_identity"]
require(identity["writer"]["execution_sha256"] == candidate["execution_sha256"]
        and identity["runner"]["runner_sha256"] == candidate["runner_sha256"], "Linux recovery replaced the candidate process")
members = {row["container_id"]: row["data_volume"] for row in before["members"]}
require(len(members) == len(set(members.values())) == 3, "Missing dedicated Linux RF3 volumes")
previous_online = None
for phase, size in phases.items():
    visit = snapshots[phase]
    require(visit["backend"] == backend and visit["owner"] == before["owner"] and visit["phase"] == phase
            and visit["docker_network_id"] == before["docker_network_id"] and visit["process_identity"] == identity
            and {row["container_id"]: row["data_volume"] for row in visit["members"]} == members,
            f"Linux {phase} was collected from a different fixture or process")
    online = {row["container_id"] for row in visit["members"] if row["running"]}
    require(len(online) == size and (phase in ("before", "recovered") or online < previous_online),
            f"Linux {phase} did not remove the expected replica membership")
    previous_online = online
    observation = visit["database_observation"]
    if backend == "mongodb":
        primary = observation["primary_container_id"]
        require((primary is None if size == 1 else primary in online)
                and (phase != "degraded" or before["database_observation"]["primary_container_id"] not in online),
                f"Linux MongoDB primary did not follow the RF3 fault sequence in {phase}")
    else:
        rows = observation["members"]
        require(len({row["id"] for row in rows}) == 3 and
                (phase == "quorum-lost" or sum(row["state"] == "UN" for row in rows) == size),
                f"Linux ScyllaDB ring did not match member availability in {phase}")
minority_after = directory / "after-quorum-probe.json"
if minority_after.exists():
    after = read(minority_after)
    require(all(after[key] == snapshots["quorum-lost"][key] for key in (
        "phase", "backend", "owner", "docker_network_id", "process_identity", "members",
    )), "Linux minority probe did not preserve the observed holder and fixture membership")
for filename in ("process-after-member-start.json", "process-after-recovery-settlement.json"):
    require(read(directory / filename) == identity,
            "Linux recovery changed the original Writer or Runner after member restart")

recovery = {}
with TemporaryDirectory() as name:
    scope = Path(name)
    for phase in ("degraded", "quorum-lost", "recovered"):
        original = directory / f"probe-{phase}.json"
        probe = read(original)
        require(probe["fixture"]["runner_id"] == identity["runner"]["instance_id"],
                f"Linux {phase} probe used a different Runner")
        copyfile(original, scope / f"{phase}.json")
        recovery[phase] = {"receipt_sha256": rf3.digest(original),
                           "verified": dict(Counter(item["operation"] for item in probe["samples"]))}
    rejection = rf3.check_recovery(scope, recovery, workloads, backend, warmups)
cleanup = read(raw / "cleanup.json")
require(cleanup["credentialRevoked"] and cleanup["runnerExit"] == "exited (0)", "Linux Runner exit or revocation is missing")
status = read(directory / "status.json")
require(status["fixture_exit"] == status["cleanup_exit"] == 0, "Linux owned fixture cleaning failed")
receipt = {
    "format": "mantis-linux-rf3-capacity-recovery-verified-v1",
    "release_scope": "linux_capacity_and_recovery",
    "backend": backend, "builds": reference["builds"], "rounds": rounds,
    "measured_settlements": sum(map(len, workloads.values())), "warmup_settlements": len(warmups),
    "recovered_settlements": sum(map(len, workloads.values())) + 1,
    "recovery_coverage": recovery, "quorum_refusal_timing": rejection,
    "runner_exited_and_credential_revoked": True, "owned_fixture_cleanup_verified": True,
}
output.write_text(json.dumps(receipt, indent=2, allow_nan=False) + "\n")
