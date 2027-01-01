#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-only

import importlib.util
from pathlib import Path
import tempfile
import unittest


spec = importlib.util.spec_from_file_location("verify_combined", Path(__file__).with_name("verify-scylla-combined-return.py"))
proof = importlib.util.module_from_spec(spec)
spec.loader.exec_module(proof)


class CombinedReturnVerdictTests(unittest.TestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.root = Path(root.name)
        self.cleanup = [
            "test_exit=0 harness_exit=0 cleanup_exit=0",
            "scylla_cleanup=0",
            "owned_mysql_containers_remaining=0",
            "owned_mysql_networks_remaining=0",
            *(f"removed_mysql_container={token * 64}" for token in "abc"),
        ]

    def write_receipt(self, mode, *, extra=(), cleanup=None, status=0, omit=None):
        witnesses = proof.COMMON | proof.TERMINAL[mode]
        if omit is not None:
            del witnesses[omit]
        lines = [f"--- PASS: {proof.TEST} (1s)", *witnesses.values(), *extra]
        (self.root / "test.log").write_text("\n".join(lines), encoding="utf-8")
        (self.root / "cleanup.log").write_text("\n".join(self.cleanup if cleanup is None else cleanup), encoding="utf-8")
        return proof.verdict(mode, status, self.root)

    def test_accepts_two_distinct_terminal_proofs(self):
        for mode in proof.TERMINAL:
            with self.subTest(mode=mode):
                result = self.write_receipt(mode)
                self.assertTrue(result["passed"])
                self.assertEqual(result["proof"], mode)
                self.assertEqual(result["removed_mysql_containers"], 3)

    def test_rejects_missing_conflicting_and_failed_evidence(self):
        rollback = proof.TERMINAL["rollback"]["protected_rollback"]
        for options in (
            {"omit": "retained_history"},
            {"extra": [rollback]},
            {"extra": ["--- SKIP: missing actual fixture (1s)"]},
            {"extra": ["--- FAIL: incomplete restart (1s)"]},
            {"extra": [f"--- PASS: {proof.TEST} (2s)"]},
            {"cleanup": self.cleanup[:-1]},
            {"status": 1},
        ):
            with self.subTest(options=options):
                self.assertFalse(self.write_receipt("live-processes", **options)["passed"])

    def test_failure_receipt_retains_only_fixed_startup_diagnostics(self):
        result = self.write_receipt(
            "live-processes", omit="runtime_processes", status=1,
            extra=[
                proof.PROGRESS["directory_v30"],
                "SQL067_PHASE wrong-role-refused",
                "SQL067_PHASE api-start",
                "    execution_scylla_cutover_combined_process_test.go:141: combined SQL 067 api startup exited: source-fence placeholder-secret",
                "    execution_scylla_cutover_combined_process_test.go:179: SQL067_FAILURE historical-child status-503-expected-200 placeholder-secret",
                "    execution_scylla_cutover_combined_process_test.go:180: SCYLLA_CUTOVER_OBSERVER phase=initial state=connecting",
                "    execution_scylla_cutover_combined_process_test.go:181: SCYLLA_CUTOVER_OBSERVER phase=initial state=connected",
                "    execution_scylla_cutover_combined_process_test.go:182: SCYLLA_CUTOVER_OBSERVER phase=cutover-report-reopen state=connecting",
                "    execution_scylla_cutover_combined_process_test.go:182: SCYLLA_CUTOVER_OBSERVER phase=placeholder-secret state=connecting",
                "SQL067_FAILURE runner-share decode placeholder-secret",
                "SQL067_FAILURE runner-share mysql-1142 placeholder-secret",

                "SQL067_FAILURE run-approve conflict-stale-decision placeholder-secret",
                "SQL067_FAILURE run-approve conflict-placeholder-secret",
                "SQL067_FAILURE runner-code-from-fixture transport placeholder-secret",
                "panic: test timed out after 20m0s",
                "could not restore predecessor fixture relation run_logs (MySQL error 3105) placeholder-secret",
            ],
        )
        self.assertFalse(result["passed"])
        self.assertEqual(result["runtime_phases"], ["wrong-role-refused", "api-start"])
        self.assertIn("directory_v30", result["fixture_progress"])
        self.assertEqual(result["fixture_locations"], [
            "execution_scylla_cutover_combined_process_test.go:141",
            "execution_scylla_cutover_combined_process_test.go:179",
            "execution_scylla_cutover_combined_process_test.go:180",
            "execution_scylla_cutover_combined_process_test.go:181",
            "execution_scylla_cutover_combined_process_test.go:182",
        ])
        self.assertEqual(result["observer_phases"], [
            {"phase": "initial", "state": "connecting"},
            {"phase": "initial", "state": "connected"},
            {"phase": "cutover-report-reopen", "state": "connecting"},
        ])
        self.assertIn("combined SQL 067 api startup exited: source-fence", result["failure_categories"])
        self.assertIn("SQL067_FAILURE historical-child status-503-expected-200", result["failure_categories"])
        self.assertIn("SQL067_FAILURE runner-share decode", result["failure_categories"])
        self.assertIn("SQL067_FAILURE runner-share mysql-1142", result["failure_categories"])
        self.assertIn("SQL067_FAILURE run-approve conflict-stale-decision", result["failure_categories"])
        self.assertIn("panic: test timed out after 20m0s", result["failure_categories"])
        self.assertNotIn("runner-code-from-fixture", str(result))
        self.assertNotIn("placeholder-secret", str(result))


if __name__ == "__main__":
    unittest.main()
