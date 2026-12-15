# SPDX-License-Identifier: GPL-3.0-only
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().with_name("verify-mantis-postgres-capacity.sh")
MIGRATIONS = SCRIPT.parent.parent / "mantis/hub/storage/postgres/migrations"
BINARY_DIGEST = "a" * 64
COMMANDS = ("claim", "heartbeat", "snapshot", "handoff")


def summary(p95):
    def timings(count):
        return {"attempted": count, "passed": count, "p95_ms": p95}

    def instance(count):
        return {**timings(count), "commands": {name: timings(count // 4) for name in COMMANDS}}

    return {**instance(1280), "by_instance": [instance(640), instance(640)]}


def contract_report(service_p95=99.999, client_p95=220):
    samples = []
    for instance in range(2):
        for command in COMMANDS:
            sample = {
                "instance": instance, "command": command,
                "duration_ms": service_p95, "round_trip_ms": client_p95,
                "auth_ms": 1, "request_body_read_ms": 100, "response_encode_ms": 2,
                "postgres_pool_acquire": {"duration_ms": 3, "acquisitions": 2},
            }
            if command == "heartbeat":
                sample.update(postgres_heartbeat={
                    "auth_ms": 1, "lease_ms": 8, "lease_lock_ms": 3, "rules_ms": 2,
                    "rules_lock_ms": 1, "rule_serialization_conflicts": 0, "rules_error": "",
                }, postgres_rules_digest="b" * 64)
            if command == "claim":
                sample["postgres_claim"] = {
                    "auth_ms": 1, "transaction_ms": 8, "detail_ms": 2, "mutation_ms": 5,
                    "receipt_commit_ms": 2, "project_lock_ms": 3,
                }
            samples.extend(dict(sample) for _ in range(160))
    board = {
        "paging_verified": True, "full_search_verified": True, "first_render_done_cards": 12,
        "samples": [115, 120, 125, 130, 140], "p95_ms": 140,
    }
    return {
        "engine": "postgres", "engine_version": "16.16", "schema_version": len(list(MIGRATIONS.glob("*.sql"))),
        "binary_sha256": BINARY_DIGEST, "topology": "two-hub-processes-one-host",
        "database_role": "mantis_runtime", "database_tls": "verify-full",
        "database_schema_mode": "audit", "database_synchronous_commit": "on",
        "fixture": {
            "tasks": 10000, "agents": 20, "operations_per_agent": 64,
            "statuses": {"todo": 1680, "doing": 0, "review": 320, "done": 8000, "blocked": 0},
        },
        "writes": {**summary(client_p95), "system": summary(service_p95), "service_samples": samples,
                   "expected": 1280, "failures": []},
        "write_effects": {
            "verified_tasks": 320, "project_events": {"task_claimed": 320, "snapshot_saved": 320, "task_handoff": 320},
            "handoff_replays": {"verified": 320, "by_origin_instance": [160, 160]},
        },
        "board": board, "peer_board": board, "thresholds_ms": {"writeP95": 100, "boardP95": 500},
        "write_timing_contract": "hub-processing-v1", "diagnostic_postgres_pool_timing": True,
    }


class CapacityTimingTests(unittest.TestCase):
    def verify(self, report, *, release=True):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "report.json"
            path.write_text(json.dumps(report), encoding="utf-8")
            args = ["bash", str(SCRIPT), "--postgres-local"]
            if release:
                args.append("--release-timing")
            return subprocess.run(args + [str(path)], capture_output=True, text=True,
                                  env={**os.environ, "MANTIS_EXPECTED_BINARY_SHA256": BINARY_DIGEST})

    def test_high_round_trip_does_not_close_the_write_gate(self):
        result = self.verify(contract_report())
        self.assertEqual(result.returncode, 0, result.stderr)
        result = self.verify(contract_report(service_p95=100))
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("service-side write p95 must be below 100 ms", result.stderr)

    def test_combined_p95_cannot_hide_a_slower_hub(self):
        report = contract_report()
        writes = report["writes"]
        for offset in range(640, 1280, 160):
            for sample in writes["service_samples"][offset:offset + 16]:
                sample["duration_ms"] = 100
        slow_hub = writes["system"]["by_instance"][1]
        slow_hub["p95_ms"] = 100
        for command in slow_hub["commands"].values():
            command["p95_ms"] = 100
        result = self.verify(report)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Both Hub service-side write p95 values must be below 100 ms", result.stderr)

    def test_rejects_missing_or_unpaired_samples_and_receipts(self):
        cases = {
            "missing serialization": lambda report: report["writes"]["service_samples"][0].pop("response_encode_ms"),
            "mismatched round trip p95": lambda report: report["writes"].update(p95_ms=205),
            "body read exceeds round trip": lambda report: report["writes"]["service_samples"][0].update(request_body_read_ms=125),
            "missing receipt": lambda report: report["write_effects"]["handoff_replays"].update(verified=319),
            "missing release commit measurement": lambda report: report["writes"]["service_samples"][0].pop("postgres_claim"),
            "wrong build": lambda report: report.update(binary_sha256="c" * 64),
        }
        for name, change in cases.items():
            with self.subTest(name=name):
                report = contract_report()
                change(report)
                result = self.verify(report)
                self.assertNotEqual(result.returncode, 0)

    def test_historical_evidence_cannot_close_the_new_release_gate(self):
        report = contract_report(service_p95=42.3)
        del report["write_timing_contract"]
        self.assertEqual(self.verify(report, release=False).returncode, 0)
        result = self.verify(report)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Expected the release Hub processing timing contract", result.stderr)


if __name__ == "__main__":
    unittest.main()
