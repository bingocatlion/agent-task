# SPDX-License-Identifier: GPL-3.0-only
import hashlib
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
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

    def round(self, backend, *, service=70, peak=None, different_run=False):
        operations = {}
        for name, status in rf3.OPERATIONS.items():
            samples = [{
                "dispatch_key": f"dispatch-{i}", "run_id": f"run-{i}",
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
            "round": 2, "arm": "candidate", "passing_service_latency": True, "terminal_original_runs": 100,
            "capacity_sha256": self.write_receipt("round-2.capacity.json", measured),
            "settlement_sha256": self.write_receipt("round-2.settled.json", settlement),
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
            sys.executable, "-B", str(SCRIPT), "--release-commit", commit, "--execution", str(execution),
            "--runner", str(runner), "--evidence-root", str(self.root), "--mongodb-receipt", str(receipt),
            "--scylladb-receipt", str(receipt),
        ], capture_output=True, text=True, timeout=5)
        self.assertEqual(result.returncode, 1)
        self.assertIn("differs from the release commit or binaries", result.stderr)
        self.assertEqual(result.stdout, "")


if __name__ == "__main__":
    unittest.main()
