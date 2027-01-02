from hashlib import sha256
import json
from math import ceil, isfinite
from pathlib import Path
import sys


build_file, work, evidence = map(Path, sys.argv[1:])
builds = json.loads(build_file.read_text())["builds"]
manifest = (work / "verified-builds.txt").read_text().splitlines()
positions = [i for i, line in enumerate(manifest) if line.startswith("arm=")]
assert [manifest[i] for i in positions] == ["arm=control", "arm=project-snapshot"]
positions.append(len(manifest))
for index, arm in enumerate(("control", "candidate")):
    build = builds[arm]
    assert {f"source_commit={build['source_commit']}", f"source_tree={build['source_tree']}",
            f"{build['execution_sha256']}  agentflow", f"{build['runner_sha256']}  agentflow-runner",
            f"{build['linux_amd64_archive_sha256']}  mantis-linux-amd64-capacity.tar.zst"} <= set(manifest[positions[index]:positions[index + 1]])

terminal_file = work / "terminal.json"
terminal = json.loads(terminal_file.read_text())
assert terminal["comparison_complete"] and terminal["same_runner_state_last_checked"]
assert (terminal["measured_original_runs_settled"], terminal["warmup_original_runs_settled"]) == (400, 24)
assert [entry["variant"] for entry in terminal["rounds"]] == list("ABBA")
assert json.loads((work / "cleanup.json").read_text()) == {"runnerExit": "exited (0)", "credentialRevoked": True}


def percentile(values, p):
    ranked = sorted(values)
    return round(ranked[ceil(len(ranked) * p / 100) - 1], 3)


def service(samples):
    values = [sample["service_ms"] for sample in samples]
    assert all(isfinite(value) and value >= 0 for value in values)
    return {"p95_ms": percentile(values, 95), "p99_ms": percentile(values, 99)}


def operation(report, name, count):
    result = report["operations"]["dispatch_" + name]
    samples = result["samples"]
    assert result["verified"] == result["attempted"] == len(samples) == count
    assert all(sample["verified"] and sample["http_status"] == 201 and not sample["errors"] for sample in samples)
    return samples


for_measurement = (
    "execution_authentication", "execution_dispatch_prepare", "execution_dispatch_engine_prepare",
    "execution_dispatch_mongo_admission_wait", "execution_dispatch_mongo_admission_batch",
    "execution_dispatch_mongo_transaction", "execution_dispatch_mongo_transaction_body",
    "execution_dispatch_mongo_transaction_commit", "execution_dispatch_mongo_retry",
    "execution_dispatch_mongo_group_reservation",
    "execution_dispatch_mongo_group_prepare",
    "execution_dispatch_mongo_group_persist",
    "execution_dispatch_mongo_runner_fence",
    "execution_dispatch_mongo_runner_clock",
    "execution_dispatch_mongo_group_admission_read",
    "execution_dispatch_mongo_write_conflict_project", "execution_dispatch_engine_finalize",
)
retry_operations = ("other", "reservation", "bucket", "project", "runner", "workflow", "admission", "insert", "commit")
request_stages = tuple(dict.fromkeys(for_measurement + ("execution_dispatch_mongo_commit_result_retry",) + tuple(
    "execution_dispatch_mongo_" + kind + "_" + operation
    for kind in ("retry", "write_conflict")
    for operation in retry_operations
)))


def request_timings(sample):
    available = sample["native_dispatch_stages_ms"]
    timings = {name: available[name] for name in request_stages if name in available}
    result = {"service_ms": sample["service_ms"], "stages_ms": timings}
    assert all(type(value) in (int, float) and isfinite(value) and value >= 0 for value in (result["service_ms"], *timings.values()))
    return result


rounds = []
paired_timings = []
keys, run_ids = set(), set()
binding = None
for number, expected in enumerate(terminal["rounds"], 1):
    for suffix, count, concurrency in (("-warm", 6, 3), ("", 100, 20)):
        label = f"round-{number}{suffix}"
        capacity = (work / "capacity" / f"{label}.capacity.json").read_bytes()
        settled = (work / "capacity" / f"{label}.settlement.json").read_bytes()
        report, proof = json.loads(capacity), json.loads(settled)
        assert report["target"]["backend"] == "mongodb" and report["target"]["topology"] == "linux-docker-rf3-tls-majority"
        assert report["target"]["backend_version"] == "8.0.32" and not report["errors"]
        assert report["workload"] == {"runs": count, "concurrency": concurrency, "request_timeout_ms": 30000}
        fixture = tuple(report["fixture"][name] for name in ("project_id", "workflow_id", "runner_id"))
        if binding is None:
            binding = fixture
        assert fixture == binding
        creates, replays = (operation(report, name, count) for name in ("create", "replay"))
        original = {sample["dispatch_key"]: sample["run_id"] for sample in creates}
        assert len(original) == len(set(original.values())) == count
        assert keys.isdisjoint(original) and run_ids.isdisjoint(original.values())
        keys.update(original)
        run_ids.update(original.values())
        assert {sample["dispatch_key"]: sample["run_id"] for sample in replays} == original
        assert proof["expected"] == proof["settled_with_native_runner_proof"] == len(proof["identities"]) == count and proof["remaining"] == 0
        assert {item["dispatch_key"]: item["run_id"] for item in proof["identities"]} == original
        if suffix:
            continue
        digest, settlement_digest = sha256(capacity).hexdigest(), sha256(settled).hexdigest()
        assert digest == expected["capacity_sha256"] and settlement_digest == expected["settlement_sha256"]
        new, same = (service(samples) for samples in (creates, replays))
        assert new["p95_ms"] == round(expected["writes"]["dispatch_create"]["service_p95_ms"], 3)
        assert same["p95_ms"] == round(expected["writes"]["dispatch_replay"]["service_p95_ms"], 3)
        stage_times = {}
        for key in for_measurement:
            values = [sample["native_dispatch_stages_ms"][key] for sample in creates if key in sample["native_dispatch_stages_ms"]]
            if values:
                assert all(isfinite(value) and value >= 0 for value in values)
                stage_times[key] = {"p95_ms": percentile(values, 95), "samples": len(values)}
        replay_by_key = {sample["dispatch_key"]: sample for sample in replays}
        paired_timings.append({
            "round": number, "variant": expected["variant"], "capacity_sha256": digest,
            "samples": [
                {"create": request_timings(sample), "replay": request_timings(replay_by_key[sample["dispatch_key"]])}
                for sample in creates
            ],
        })
        rounds.append({"round": number, "variant": expected["variant"], "new_dispatch": new, "same_key_replay": same,
                       "create_phase_p95_ms": stage_times, "capacity_sha256": digest, "settlement_sha256": settlement_digest,
                       "original_runs_settled": count})

assert len(keys) == len(run_ids) == 424
gate = all(row["new_dispatch"]["p95_ms"] < 100 and row["same_key_replay"]["p95_ms"] < 100 for row in rounds if row["variant"] == "B")
assert terminal["container_capacity"] == ("passed" if gate else "failed")
result = {"scope": "mongodb_linux_single_host_same_artifact_abba_diagnostic", "formal_release_evidence": False,
          "builds": builds, "rounds": rounds, "settled": 400, "settled_warmup": 24,
          "runner_credential_revoked": True, "all_candidate_capacity_rounds_passed": gate,
          "terminal_sha256": sha256(terminal_file.read_bytes()).hexdigest()}
(evidence / "capacity.json").write_text(json.dumps(result, indent=2) + "\n")
(evidence / "dispatch-retry-timing-samples.json").write_text(json.dumps({
    "formal_release_evidence": False, "scope": "paired_create_and_replay_server_timings",
    "terminal_sha256": result["terminal_sha256"], "rounds": paired_timings,
}, indent=2) + "\n")
print(f"Linux MongoDB comparison complete, both candidates under 100 ms: {gate}")
