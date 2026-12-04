# SPDX-License-Identifier: GPL-3.0-only
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().with_name("verify-mantis-storage-contract.sh")
ENGINES = {
    "sqlite": ("sqlite-two-process-one-host", "3.51.2"),
    "postgres": ("postgres-tls-two-process-one-host", "16.15 (Homebrew)"),
    "mongodb": ("mongodb-three-member-loopback-tls-after-loss", "8.0.32"),
    "scylladb": ("scylladb-single-node-two-process-one-host", "2025.1.17-0.test"),
}
CASES = [
    "same-task contention and lease-generation fencing",
    "authoritative dependency and stable queue order",
    "commit survives response disconnect, stable key rejects different input",
    "read-only and cross-project authorization",
    "versioned document receipt survives peers and fences stale leases",
    "memory receipt recovers the original version and respects deletion",
    "project-scoped cursor and rejected mutations publish no partial effects",
]
SOURCE_SHA = "a" * 40
RUN_ID = "123456789"
HUB = SCRIPT.parent.parent / "mantis" / "hub"
MIGRATIONS = {
    "sqlite": "migrations/*.sql",
    "postgres": "storage/postgres/migrations/*.sql",
    "mongodb": "storage/mongodb/migrations/*.json",
    "scylladb": "storage/scylladb/migrations/*.cql",
}


class StorageContractGateTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.reports = {}
        for engine, (topology, version) in ENGINES.items():
            artifact = f"mantis-{engine}-storage-contract"
            target = len(list(HUB.glob(MIGRATIONS[engine])))
            path = self.root / artifact / f"{artifact}.json"
            path.parent.mkdir()
            path.write_text(json.dumps({
                "schema": 1,
                "fixture": "b12ca71234ab",
                "topology": topology,
                "storage": {
                    "engine": engine, "engine_version": version,
                    "schema_version": target, "target_version": target,
                },
                "ci": {"source_sha": SOURCE_SHA, "run_id": RUN_ID},
                "binary_sha256": "0" * 64,
                "passed": 7, "failed": 0, "skipped": 0,
                "cases": [{"name": name, "status": "passed"} for name in CASES],
            }), encoding="utf-8")
            self.reports[engine] = path

    def verify(self, *args, **expected):
        return subprocess.run(
            ["bash", str(SCRIPT), *(str(arg) for arg in args)],
            capture_output=True, text=True, timeout=10, env={**os.environ, **expected},
        )

    def test_accepts_complete_evidence_in_both_workflow_modes(self):
        for engine, path in self.reports.items():
            with self.subTest(engine=engine):
                result = self.verify(engine, path)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn("7 passed, 0 failed, 0 skipped", result.stdout)
        result = self.verify(self.root)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(len(result.stdout.splitlines()), 4)

    def test_rejects_missing_backend(self):
        self.reports["postgres"].unlink()
        result = self.verify(self.root)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Missing storage contract report for postgres", result.stderr)

    def test_rejects_invalid_postgres_evidence_in_both_workflow_modes(self):
        path = self.reports["postgres"]
        original = path.read_text(encoding="utf-8")
        wrong_cases = [{"name": CASES[0], "status": "passed"}] * 7
        changes = {
            "all skipped": {"passed": 0, "skipped": 7},
            "partial skip": {"passed": 6, "skipped": 1},
            "failed": {"failed": 1},
            "wrong topology": {"topology": "postgres-without-tls"},
            "wrong version": {"storage.engine_version": "17.4"},
            "malformed engine version": {"storage.engine_version": "16.15 (unfinished"},
            "wrong engine": {"storage.engine": "sqlite"},
            "stale schema and target": {"storage.schema_version": 1, "storage.target_version": 1},
            "incomplete migrations": {"storage.target_version": 2},
            "duplicate cases": {"cases": wrong_cases},
            "missing build digest": {"binary_sha256": None},
        }
        for label, overrides in changes.items():
            with self.subTest(label=label):
                report = json.loads(original)
                for field, value in overrides.items():
                    target = report
                    if field.startswith("storage."):
                        target = report["storage"]
                        field = field.split(".", 1)[1]
                    target[field] = value
                path.write_text(json.dumps(report), encoding="utf-8")
                for args in [(self.root,), ("postgres", path)]:
                    result = self.verify(*args)
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn("Invalid storage contract report for postgres", result.stderr)

    def test_rejects_concatenated_reports(self):
        path = self.reports["sqlite"]
        original = path.read_text(encoding="utf-8")
        path.write_text(original + "\n" + original, encoding="utf-8")
        result = self.verify(self.root)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Invalid storage contract report for sqlite", result.stderr)

    def test_rejects_reports_from_a_different_commit_or_run(self):
        path = self.reports["sqlite"]
        original = json.loads(path.read_text(encoding="utf-8"))
        expected = {
            "MANTIS_EXPECTED_SOURCE_SHA": SOURCE_SHA,
            "MANTIS_EXPECTED_RUN_ID": RUN_ID,
        }
        self.assertEqual(self.verify(self.root, **expected).returncode, 0)
        for scope in [{"source_sha": "b" * 40, "run_id": RUN_ID},
                      {"source_sha": SOURCE_SHA, "run_id": "123456788"}, None]:
            with self.subTest(ci=scope):
                path.write_text(json.dumps({**original, "ci": scope}), encoding="utf-8")
                for args in [(self.root,), ("sqlite", path)]:
                    result = self.verify(*args, **expected)
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn("Invalid storage contract report for sqlite", result.stderr)

    def test_rejects_partial_ci_identity_configuration(self):
        result = self.verify(self.root, MANTIS_EXPECTED_SOURCE_SHA=SOURCE_SHA)
        self.assertNotEqual(result.returncode, 0)


if __name__ == "__main__":
    unittest.main()
