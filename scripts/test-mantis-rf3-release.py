# SPDX-License-Identifier: GPL-3.0-only
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().with_name("verify-mantis-rf3-release.py")
SPEC = importlib.util.spec_from_file_location("verify_mantis_rf3_release", SCRIPT)
rf3 = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(rf3)


class PhysicalCapacityTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)

    def write_receipt(self, name, value):
        data = json.dumps(value).encode()
        (self.root / name).write_bytes(data)
        return hashlib.sha256(data).hexdigest()

    def round(self, backend, *, service=70, peak=None, different_run=False, number=2, arm="candidate"):
        operations = {}
        for name, status in rf3.OPERATIONS.items():
            samples = [{
                "dispatch_key": f"dispatch-{number}-{i}", "run_id": f"run-{number}-{i}",
                "verified": True, "errors": [], "http_status": status,
                "service_ms": peak if name == "dispatch_replay" and peak is not None and i < 2 else service,
                "client_round_trip_ms": 5000,
            } for i in range(100)]
            operations[name] = {"attempted": 100, "verified": 100, "samples": samples,
                                "service": {"samples": 100, "p95_ms": service, "p99_ms": samples[0]["service_ms"]}}
        measured = {
            "errors": [], "workload": {"runs": 100, "concurrency": 20},
            "target": {"backend": backend, "topology": "physical-vpc-rf3-tls-majority"},
            "timing": {"service_metric": "execution_system", "percentile_method": "nearest_rank"},
            "operations": operations,
        }
        created = operations["dispatch_create"]["samples"]
        settled = [{**sample, "operation": "native_settlement", "http_status": 200,
                    "dispatch_settled": True} for sample in created]
        if different_run:
            settled[0]["run_id"] = "other-successful-run"
        if backend == "scylladb":
            settlement = {"expected": 100, "settled_with_native_runner_proof": 100, "remaining": 0, "identities": settled}
        else:
            settlement = {"status": "passed", "phase": "settled", "errors": [], "samples": settled}
        return {
            "round": number, "arm": arm, "passing_service_latency": True, "terminal_original_runs": 100,
            "capacity_sha256": self.write_receipt(f"round-{number}.capacity.json", measured),
            "settlement_sha256": self.write_receipt(f"round-{number}.settled.json", settlement),
            "create_service": operations["dispatch_create"]["service"],
            "replay_service": operations["dispatch_replay"]["service"],
            "client_create": {"samples": 100, "p95_ms": 5000, "p99_ms": 5000},
        }

    def test_client_round_trip_is_separate_from_service_latency(self):
        receipt = self.round("mongodb", peak=250)
        originals = rf3.check_round(self.root, receipt, 2, "candidate", "mongodb", 100, None)
        self.assertEqual(len(originals), 100)

    def test_candidate_thresholds_are_exclusive(self):
        variants = [("mongodb", 100, None, 100, None),
                    ("scylladb", 150, None, 150, 200),
                    ("scylladb", 70, 200, 150, 200)]
        for backend, service, peak, p95, p99 in variants:
            with self.subTest(backend=backend, service=service, peak=peak):
                receipt = self.round(backend, service=service, peak=peak)
                with self.assertRaisesRegex(ValueError, "service latency exceeded"):
                    rf3.check_round(self.root, receipt, 2, "candidate", backend, p95, p99)

    def test_same_settlement_count_cannot_substitute_another_run(self):
        for backend, p95, p99 in (("mongodb", 100, None), ("scylladb", 150, 200)):
            with self.subTest(backend=backend):
                receipt = self.round(backend, different_run=True)
                with self.assertRaisesRegex(ValueError, "settlement contains different Run IDs"):
                    rf3.check_round(self.root, receipt, 2, "candidate", backend, p95, p99)

    def write_ring(self, phase, online, replaced=None):
        rows = ["Datacenter: mantis_dc", "-- Address Load Tokens Owns Host ID Rack"]
        for node in (3, 1, 2):
            identity = replaced[1] if replaced and replaced[0] == node else node
            state = "UN" if node in online else "DN"
            rows.append(f"{state} 192.0.2.{node} 6 MiB 1 ? 00000000-0000-0000-0000-{identity:012d} rack{node}")
        (self.root / f"{phase}.ring").write_text("\n".join(rows) + "\n")

    def write_ring_recovery(self):
        self.write_ring("before", {1, 2, 3})
        self.write_ring("degraded", {2, 3})
        self.write_ring("quorum-lost", {3})
        self.write_ring("recovered", {1, 2, 3})

    def test_scylla_keeps_the_original_three_members(self):
        self.write_ring_recovery()
        rf3.verify_scylla_ring_recovery(self.root)
        self.write_ring("recovered", {1, 2, 3}, replaced=(2, 4))
        with self.assertRaisesRegex(ValueError, "member identities changed in recovered"):
            rf3.verify_scylla_ring_recovery(self.root)

    def test_scylla_cannot_recover_a_member_during_majority_loss(self):
        self.write_ring_recovery()
        self.write_ring("quorum-lost", {1})
        with self.assertRaisesRegex(ValueError, "restored a member before quorum-lost"):
            rf3.verify_scylla_ring_recovery(self.root)

    def test_scylla_excludes_duplicate_hosts_even_with_three_online_rows(self):
        self.write_ring_recovery()
        recovered = self.root / "recovered.ring"
        recovered.write_text(recovered.read_text().replace("192.0.2.3", "192.0.2.1"))
        with self.assertRaisesRegex(ValueError, "repeated member"):
            rf3.verify_scylla_ring_recovery(self.root)

    def test_only_storage_unavailability_is_valid_quorum_refusal(self):
        refusal = {
            "verified": True, "errors": [], "http_status": 503,
            "response_kind": "credential_lookup_unavailable",
            "api_error": {"code": "credential_lookup_unavailable"},
        }
        rf3.check_quorum_refusals([refusal])
        unrelated = {**refusal, "response_kind": "maintenance", "api_error": {"code": "maintenance"}}
        with self.assertRaisesRegex(ValueError, "structured storage refusal"):
            rf3.check_quorum_refusals([unrelated])

    def release_tar(self, *, packaged_runner=b"runner", anomaly=None):
        candidate = {"source_commit": "1" * 40, "source_tree": "2" * 40,
                     "execution_sha256": hashlib.sha256(b"execution").hexdigest(),
                     "runner_sha256": hashlib.sha256(b"runner").hexdigest()}
        provenance = f"source_commit={candidate['source_commit']}\nsource_tree={candidate['source_tree']}\n"
        members = {"agentflow": b"execution", "agentflow-runner": packaged_runner, "agentflow.buildinfo": b"exec settings",
                   "agentflow-runner.buildinfo": b"runner settings", "provenance.txt": provenance.encode()}
        members["SHA256SUMS"] = "".join(f"{hashlib.sha256(data).hexdigest()}  {name}\n" for name, data in members.items()).encode()
        archive_data = io.BytesIO()
        with tarfile.open(fileobj=archive_data, mode="w") as archive:
            for name, data in members.items():
                member = tarfile.TarInfo(name)
                member.size = len(data)
                archive.addfile(member, io.BytesIO(data))
            if anomaly == "duplicate":
                archive.addfile(tarfile.TarInfo("agentflow"))
            if anomaly == "symlink":
                member = tarfile.TarInfo("unwanted")
                member.type, member.linkname = tarfile.SYMTYPE, "agentflow"
                archive.addfile(member)
        archive_data.seek(0)
        return archive_data, candidate

    def test_archive_requires_exact_attested_members(self):
        archive, candidate = self.release_tar()
        self.assertIn("SHA256SUMS", rf3.read_release_tar(archive, candidate))
        archive, candidate = self.release_tar(packaged_runner=b"different runner")
        with self.assertRaisesRegex(ValueError, "Packaged agentflow-runner differs"):
            rf3.read_release_tar(archive, candidate)
        for anomaly in ("duplicate", "symlink"):
            with self.subTest(anomaly=anomaly):
                archive, candidate = self.release_tar(anomaly=anomaly)
                with self.assertRaisesRegex(ValueError, "unexpected, repeated or non-regular"):
                    rf3.read_release_tar(archive, candidate)

    def test_go_build_metadata_requires_uninstrumented_linux_release_at_exact_sha(self):
        commit = "1" * 40
        info = ("agentflow: go1.26.12\n\tpath\tagentflow/cmd/agentflow\n"
                "\tbuild\tGOOS=linux\n\tbuild\tGOARCH=amd64\n\tbuild\tvcs=git\n"
                f"\tbuild\tvcs.revision={commit}\n\tbuild\tvcs.modified=false\n")
        self.assertEqual(rf3.go_release_metadata(info, "agentflow", commit)["GOARCH"], "amd64")
        for polluted in (info + "\tbuild\t-cover=true\n", info + "\tbuild\t-covermode=set\n"):
            with self.assertRaisesRegex(ValueError, "coverage instrumentation"):
                rf3.go_release_metadata(polluted, "agentflow", commit)
        for changed in (info.replace("amd64", "arm64"), info.replace("modified=false", "modified=true")):
            with self.assertRaisesRegex(ValueError, "not a clean Linux amd64 build"):
                rf3.go_release_metadata(changed, "agentflow", commit)
        with self.assertRaisesRegex(ValueError, "unexpected Go command path"):
            rf3.go_release_metadata(info, "agentflow-runner", commit)

    def configure_recovery(self, workloads, *, backend="mongodb", wrong_refusal_key=False,
                           wrong_parent_digest=False, wrong_workload=False):
        originals = set().union(*workloads.values())
        first_workload = next(iter(workloads))
        k, run = sorted(workloads[first_workload])[0]
        selected = {"dispatch_key": k, "run_id": run, "source_sha256": "a" * 64 if wrong_workload else first_workload}
        probe = {"dispatch_key": "probe", "request_body_sha256": "e" * 64}

        def sample(name, key, run_id=None, status=200, **extra):
            return {"operation": name, "dispatch_key": key, "run_id": run_id, "http_status": status,
                    "verified": True, "errors": [], **extra}

        reads = [sample(name, key, run_id) for name in ("read_run", "read_dispatch_key") for key, run_id in sorted(originals)]
        absence = sample("probe_absence", "probe", status=404)
        refusal = {"response_kind": "credential_lookup_unavailable", "api_error": {"code": "credential_lookup_unavailable"},
                   "service_ms": 10, "client_round_trip_ms": 20}
        losses = [sample(name, "different-key" if wrong_refusal_key else k, status=503, expected_run_id=run, **refusal)
                  for name in ("prior_lookup", "prior_replay")]
        losses.extend(sample(name, "probe", status=503, **refusal) for name in ("probe_lookup", "probe_dispatch"))
        recovered = reads + [absence, sample("prior_replay", k, run, status=201)]
        recovered.extend(sample(name, "probe", "new", status=status) for name, status in (
            ("probe_dispatch", 201), ("probe_replay", 201), ("probe_read_run", 200), ("probe_read_dispatch_key", 200)))
        recovered.extend(sample("native_settlement", key, run_id, dispatch_settled=True)
                         for key, run_id in sorted(originals | {("probe", "new")}))
        receipt = {}
        for phase, samples in (("degraded", reads + [absence]), ("quorum-lost", losses), ("recovered", recovered)):
            result = {"phase": phase, "status": "passed", "errors": [], "samples": samples, "selected_prior": selected,
                      "target": {"backend": backend}, "request_timeout_ms": rf3.QUORUM_TIMEOUT_MS[backend],
                      "probe": probe, "prior_workloads": [{"sha256": sha} for sha in workloads]}
            if phase == "recovered":
                result.update(probe={**probe, "run_id": "new"},
                              failure_receipt_sha256=receipt["quorum-lost"]["receipt_sha256"],
                              degraded_receipt_sha256="stale" if wrong_parent_digest else receipt["degraded"]["receipt_sha256"])
            receipt[phase] = {"verified": dict(rf3.Counter(item["operation"] for item in samples)),
                              "receipt_sha256": self.write_receipt(f"{phase}.json", result)}
        return receipt

    def test_recovery_cannot_mix_keys_or_failure_evidence_between_rounds(self):
        workloads = {f"{number:064x}": {(f"dispatch-{i}", f"run-{i}") for i in range(number * 100, (number + 1) * 100)}
                     for number in range(4)}
        rf3.check_recovery(self.root, self.configure_recovery(workloads), workloads, "mongodb")
        with self.assertRaisesRegex(ValueError, "did not exercise the selected original Run"):
            rf3.check_recovery(self.root, self.configure_recovery(workloads, wrong_refusal_key=True), workloads, "mongodb")
        with self.assertRaisesRegex(ValueError, "not linked to the verified degraded"):
            rf3.check_recovery(self.root, self.configure_recovery(workloads, wrong_parent_digest=True), workloads, "mongodb")
        with self.assertRaisesRegex(ValueError, "original Run from its measured workload"):
            rf3.check_recovery(self.root, self.configure_recovery(workloads, wrong_workload=True), workloads, "mongodb")

    def test_majority_loss_requires_real_timings_within_backend_deadline(self):
        measured = {"request_timeout_ms": 45_000,
                    "samples": [{"service_ms": 10_000.83, "client_round_trip_ms": 10_028.79} for _ in range(4)]}
        self.assertEqual(rf3.quorum_refusal_timing(measured, "mongodb")["max_client_round_trip_ms"], 10_028.79)
        for field, invalid in (("service_ms", 45_000), ("client_round_trip_ms", None), ("service_ms", -1),
                               ("client_round_trip_ms", float("inf"))):
            with self.subTest(field=field, invalid=invalid):
                altered = {**measured, "samples": [{**sample, field: invalid} for sample in measured["samples"]]}
                with self.assertRaisesRegex(ValueError, "out-of-bounds majority-loss"):
                    rf3.quorum_refusal_timing(altered, "mongodb")
        with self.assertRaisesRegex(ValueError, "Incorrect scylladb majority-loss deadline"):
            rf3.quorum_refusal_timing(measured, "scylladb")

    def test_recovery_cannot_use_samples_from_another_backend(self):
        workloads = {"1" * 64: {("dispatch", "original")}}
        receipt = self.configure_recovery(workloads, backend="scylladb")
        with self.assertRaisesRegex(ValueError, "used a different database backend"):
            rf3.check_recovery(self.root, receipt, workloads, "mongodb")

    def test_release_requires_recovery_for_all_four_rounds(self):
        root = self.root
        for backend, prefix, p95, p99 in (("mongodb", "mongo", 100, None), ("scylladb", "scylla", 150, 200)):
            with self.subTest(backend=backend):
                evidence = root / f"{prefix}-evidence"
                self.root = evidence / "evidence"
                self.root.mkdir(parents=True)
                if backend == "scylladb":
                    self.write_ring_recovery()
                cleanup = {"credentialRevoked": True, "runnerExit": "exited (0)"}
                (evidence / "fixture").mkdir()
                (evidence / "fixture" / "cleanup.json").write_text(json.dumps(cleanup))
                rounds = [self.round(backend, number=i, arm=arm) for i, arm in enumerate(rf3.ARMS, 1)]
                workloads = {entry["capacity_sha256"]: {
                    (f"dispatch-{entry['round']}-{i}", f"run-{entry['round']}-{i}") for i in range(100)
                } for entry in rounds}
                candidates = {entry["capacity_sha256"]: workloads[entry["capacity_sha256"]]
                              for entry in rounds if entry["arm"] == "candidate"}
                receipt = {"topology": {"physical_hosts": rf3.HOSTS}, "all_candidate_capacity_rounds_passed": True,
                           "p95_strictly_below_ms": p95, "p99_strictly_below_ms": p99,
                           "owned_fixture_directories_removed_on": rf3.HOSTS, "owned_fixture_firewall_removed": True,
                           "rounds": rounds, "cleanup": cleanup, "recovery": self.configure_recovery(candidates, backend=backend)}
                for scope in ({}, {"recovery_scope": "candidate_rounds"}):
                    with self.assertRaisesRegex(ValueError, "must cover all four measured rounds"):
                        rf3.verify_backend(root, {**receipt, **scope}, backend)
                receipt["recovery_scope"] = "all_rounds"
                with self.assertRaisesRegex(ValueError, "does not cover the full expected scenario"):
                    rf3.verify_backend(root, receipt, backend)
                receipt["recovery"] = self.configure_recovery(workloads, backend=backend)
                verified = rf3.verify_backend(root, receipt, backend)
                self.assertEqual(verified["recovered_original_runs_and_probe"], 401)

    def test_cli_rejects_current_commit_with_unverified_binary(self):
        commit = "1" * 40
        runner = self.root / "runner"
        runner.write_bytes(b"runner")
        execution = self.root / "execution"
        execution.write_bytes(b"new executable")
        candidate = {"source_commit": commit, "execution_sha256": hashlib.sha256(b"older executable").hexdigest(),
                     "runner_sha256": rf3.digest(runner)}
        receipt = self.root / "build.json"
        receipt.write_text(json.dumps({"build_run": 1, "builds": {"candidate": candidate}}))
        result = subprocess.run([
            sys.executable, "-B", str(SCRIPT), "--release-commit", commit, "--release-archive", str(self.root / "release.tar.zst"),
            "--execution", str(execution),
            "--runner", str(runner), "--evidence-root", str(self.root), "--mongodb-receipt", str(receipt),
            "--scylladb-receipt", str(receipt),
        ], capture_output=True, text=True, timeout=5)
        self.assertEqual(result.returncode, 1)
        self.assertIn("differs from the release commit or binaries", result.stderr)
        self.assertEqual(result.stdout, "")


if __name__ == "__main__":
    unittest.main()
