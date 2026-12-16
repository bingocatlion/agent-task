# SPDX-License-Identifier: GPL-3.0-only

import importlib.util
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch


def load(name, filename):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(filename))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


comparison = load("comparison", "mysql-linux-capacity-comparison.py")
capacity_test = load("capacity_test", "mysql-linux-capacity.test.py")


class ComparisonTest(unittest.TestCase):
    def test_runs_a_b_b_a_even_when_a_capacity_gate_fails(self):
        revisions = {"A": "a" * 40, "B": "b" * 40}
        called = []
        statuses = iter((1, 0, 0, 0))

        def fixture(command, **options):
            called.append(command)
            return subprocess.CompletedProcess(command, next(statuses))

        def verify(_evidence, status, _containers):
            return {"mysql_image_id": "same-image", "passed": status == 0}

        with (tempfile.TemporaryDirectory() as directory,
              patch.object(comparison, "build_identity", side_effect=lambda _directory, rev: {"revision": rev}),
              patch.object(comparison, "verify_arm", side_effect=verify),
              patch.object(comparison.subprocess, "run", side_effect=fixture)):
            root = Path(directory)
            self.assertEqual(comparison.run_comparison(root, root, revisions), 1)
            result = comparison.read_json(root / "comparison.json")
            self.assertEqual([Path(cmd[cmd.index("--execution") + 1]).parent.name for cmd in called], ["A", "B", "B", "A"])
            self.assertTrue(all(cmd[:3] == ["timeout", "--kill-after=60s", "22m"] for cmd in called))
            self.assertEqual([arm["fixture_exit"] for arm in result["arms"]], [1, 0, 0, 0])
            self.assertTrue(result["complete"])
            self.assertFalse(result["passed"])

    def test_timeout_or_setup_failure_leaves_incomplete_evidence(self):
        revisions = {"A": "a" * 40, "B": "b" * 40}
        for status in (1, 124):
            with (self.subTest(status=status), tempfile.TemporaryDirectory() as directory,
                  patch.object(comparison, "build_identity", return_value={}),
                  patch.object(comparison.subprocess, "run", return_value=subprocess.CompletedProcess([], status)) as run):
                root = Path(directory)
                self.assertEqual(comparison.run_comparison(root, root, revisions), 2)
                run.assert_called_once()
                result = comparison.read_json(root / "comparison.json")
                self.assertFalse(result["complete"])
                self.assertEqual(result["arms"][0]["fixture_exit"], status)
                self.assertIn("comparison_error", result)

    def test_requires_clean_executable_identity(self):
        revision = "a" * 40
        metadata = "\n".join(("\tpath\tagentflow/cmd/agentflow", f"\tbuild\tvcs.revision={revision}",
                              "\tbuild\tvcs.modified=true", "\tbuild\tGOOS=linux", "\tbuild\tGOARCH=arm64"))
        with patch.object(comparison.subprocess, "check_output", return_value=metadata):
            with self.assertRaisesRegex(comparison.FixtureError, "clean Linux ARM64 build"):
                comparison.build_identity(Path("."), revision)

    def test_arm_requires_strict_gate_recovery_cleanup_and_fresh_container(self):
        workload = {"rounds": 3, "runs": 100, "concurrency": 20}
        mysql = {"version": comparison.CONTRACT["VERSION"], "image": comparison.CONTRACT["IMAGE"], "innodb_use_native_aio": "1",
                 "innodb_flush_log_at_trx_commit": "1", "sync_binlog": "1", "native_aio_requested_by_flag": False,
                 "redis_services": 0, "image_id": "sha256:" + "a" * 64}
        summary = {"workload": workload, "mysql": mysql, "service_p95_strictly_below_ms": 100,
                   "target_deployment_topology_verified": False, "cleanup_passed": True, "outage_and_recovery_passed": True,
                   "write_gate_passed_by_round": [True, False, True], "passed": False}
        cleanup = {"process_exit_codes": comparison.EXPECTED_PROCESSES, "container_removed": True,
                   "private_runner_state_removed": True, "runner": {"runnerExit": "exited (0)", "credentialRevoked": True}}
        recovery = {"original_receipts_expected": 300, "original_receipts_recovered": 300, "passed": True}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            comparison.dump(root / "summary.json", summary)
            comparison.dump(root / "cleanup.json", cleanup)
            comparison.dump(root / "recovery.json", recovery)
            container_id = "a" * 64
            (root / "mysql-start.log").write_text(container_id + "\n")
            for number in range(1, 4):
                passed = number != 2
                report = capacity_test.round_report(create_p95=99.999 if passed else 100)
                batch = f"batch-{number}"
                report["fixture"]["batch"] = batch
                for operation in report["operations"].values():
                    for sample in operation["samples"]:
                        sample["dispatch_key"] = sample["dispatch_key"].replace(capacity_test.BATCH, batch)
                        sample["run_id"] += f"-{number}"
                path = root / f"round-{number}.json"
                path.write_text(json.dumps(report))
                _, metrics, _ = comparison.CONTRACT["verify_round"](report, batch, capacity_test.CONFIG, 0 if passed else 1)
                receipt = {"round": number, "complete": True, "report_sha256": comparison.digest(path),
                           "settled_with_native_runner_proof": 100, "benchmark_exit": 0 if passed else 1,
                           "write_gate_passed": passed, "metrics": metrics}
                comparison.dump(root / f"round-{number}-host-and-gate.json", receipt)
            containers = set()
            result = comparison.verify_arm(root, 1, containers)
            self.assertFalse(result["passed"])
            self.assertEqual(result["original_receipts_recovered"], 300)
            with self.assertRaisesRegex(comparison.FixtureError, "reused MySQL container"):
                comparison.verify_arm(root, 1, containers)
            with self.assertRaisesRegex(comparison.FixtureError, "exit does not agree"):
                comparison.verify_arm(root, 0, set())
            comparison.dump(root / "recovery.json", recovery | {"original_receipts_recovered": 299})
            with self.assertRaisesRegex(comparison.FixtureError, "recover every original"):
                comparison.verify_arm(root, 1, set())
            comparison.dump(root / "cleanup.json", cleanup | {"container_removed": False})
            with self.assertRaisesRegex(comparison.FixtureError, "cleanup"):
                comparison.verify_arm(root, 1, set())


if __name__ == "__main__":
    unittest.main()
