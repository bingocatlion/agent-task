# SPDX-License-Identifier: GPL-3.0-only

import importlib.util
from email.message import Message
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import Mock, patch

spec = importlib.util.spec_from_file_location("mysql_capacity", Path(__file__).with_name("mysql-linux-capacity.py"))
capacity = importlib.util.module_from_spec(spec)
spec.loader.exec_module(capacity)

BATCH = "first-round"
CONFIG = {"project": "project-1", "workflow": "workflow-1", "runner": "runner-1",
          "api": "http://127.0.0.1:51", "observer": "http://127.0.0.1:52", "token": "fake-fixture-token"}


def round_report(create_p95=99.999, replay_p95=99.999):
    report = {
        "format": "mantis-execution-capacity-v1",
        "target": {"backend": "mysql", "backend_version": capacity.VERSION,
                   "topology": capacity.TOPOLOGY, "origin": CONFIG["observer"]},
        "fixture": {"project_id": CONFIG["project"], "workflow_id": CONFIG["workflow"],
                    "runner_id": CONFIG["runner"], "batch": BATCH},
        "workload": {"runs": 100, "concurrency": 20, "request_timeout_ms": 15000},
        "timing": {"service_metric": "execution_system", "percentile_method": "nearest_rank"},
        "preflight": {"attempted": 100, "verified_absent_with_timing": 100},
        "operations": {},
        "errors": [],
        "write_gate": {"service_p95_strictly_below_ms": 100, "minimum_samples_per_operation": 20,
                       "status": "passed" if max(create_p95, replay_p95) < 100 else "failed", "reason": None,
                       "operations": {"dispatch_create": {"service_p95_ms": create_p95, "passed": create_p95 < 100},
                                      "dispatch_replay": {"service_p95_ms": replay_p95, "passed": replay_p95 < 100}}},
    }
    for operation, status in capacity.OPERATIONS.items():
        p95 = {"dispatch_create": create_p95, "dispatch_replay": replay_p95}.get(operation, 20)
        samples = [{"dispatch_key": f"execution-capacity-{BATCH}-{index:04}", "run_id": f"run-{index}",
                    "service_ms": 1 if index < 95 else (p95 if index == 95 else 980),
                    "client_round_trip_ms": 200, "verified": True, "errors": [], "http_status": status}
                   for index in range(1, 101)]
        report["operations"][operation] = {"attempted": 100, "verified": 100, "service": {"samples": 100, "p95_ms": p95},
                                           "client_round_trip": {"samples": 100, "p95_ms": 200}, "samples": samples}
    return report


def run_reply(status, run_id):
    return status, {"id": run_id, "workflowId": CONFIG["workflow"], "dispatchSettled": True,
                    "executionContext": {"projectId": CONFIG["project"], "executionRunnerId": CONFIG["runner"]}}, (
                    "execution_system;dur=2.500")


class CapacityGateTest(unittest.TestCase):
    def test_validates_warmup_across_separate_server_timing_fields(self):
        response = Mock()
        response.__enter__ = Mock(return_value=response)
        response.__exit__ = Mock(return_value=False)
        response.code = 201
        response.read.return_value = json.dumps(run_reply(201, "run-1")[1]).encode()
        response.headers = Message()
        response.headers.add_header("Server-Timing", "execution_authentication;dur=0.544")
        response.headers.add_header("Server-Timing", "execution_system;dur=23.826")
        response.headers.add_header("Server-Timing", "execution_request_body_read;dur=0.007")
        with patch.object(capacity, "build_opener") as opener:
            opener.return_value.open.return_value = response
            reply = capacity.request(CONFIG["api"], "/api/runs/dispatch", CONFIG["token"], {})
        self.assertTrue(capacity.same_run(CONFIG, reply, "run-1", 201))
        for timing in ("execution_authentication;dur=0.5", "execution_system;dur=0.0",
                       "execution_system;dur=1.0, execution_system;dur=2.0"):
            with self.subTest(timing=timing):
                self.assertFalse(capacity.same_run(CONFIG, (reply[0], reply[1], timing), "run-1", 201))

    def test_strict_service_gate_and_nearest_rank(self):
        runs, metrics, passed = capacity.verify_round(round_report(), BATCH, CONFIG, 0)
        self.assertTrue(passed)
        self.assertEqual(len(runs), 100)
        self.assertEqual(metrics["dispatch_create"], {"service_p95_ms": 99.999, "client_round_trip_p95_ms": 200})
        for latencies in ((100, 1), (1, 100)):
            with self.subTest(latencies=latencies):
                report = round_report(*latencies)
                self.assertFalse(capacity.verify_round(report, BATCH, CONFIG, 1)[2])
                with self.assertRaisesRegex(capacity.FixtureError, "exit/status"):
                    capacity.verify_round(report, BATCH, CONFIG, 0)

    def test_requires_complete_preflight_and_all_original_ids(self):
        report = round_report()
        report["preflight"]["verified_absent_with_timing"] -= 1
        with self.assertRaisesRegex(capacity.FixtureError, "fresh keys"):
            capacity.verify_round(report, BATCH, CONFIG, 0)
        report = round_report()
        report["operations"]["read_run"]["samples"].pop()
        with self.assertRaisesRegex(capacity.FixtureError, "Incomplete read_run"):
            capacity.verify_round(report, BATCH, CONFIG, 0)
        report = round_report()
        report["operations"]["dispatch_replay"]["samples"][0]["run_id"] = "substituted-receipt"
        with self.assertRaisesRegex(capacity.FixtureError, "original Run ID"):
            capacity.verify_round(report, BATCH, CONFIG, 0)

    def test_rejects_p95_denominator_or_metadata_drift(self):
        report = round_report()
        report["operations"]["dispatch_create"]["service"]["p95_ms"] = 1
        with self.assertRaisesRegex(capacity.FixtureError, "wrong p95"):
            capacity.verify_round(report, BATCH, CONFIG, 0)
        report = round_report()
        report["write_gate"]["minimum_samples_per_operation"] = 1
        with self.assertRaisesRegex(capacity.FixtureError, "exit/status"):
            capacity.verify_round(report, BATCH, CONFIG, 0)


class MySQLFixtureTest(unittest.TestCase):
    def test_enforces_vendor_default_aio_value(self):
        with tempfile.TemporaryDirectory() as root:
            fixture = capacity.Fixture(Path(root), Path(root))
            fixture.port = 9901
            with (patch.object(capacity.socket, "create_connection") as connect,
                  patch.object(fixture, "command", return_value="127.0.0.1:9901"),
                  patch.object(fixture, "capture") as capture):
                connect.return_value.__enter__.return_value.recv.return_value = b"x"
                capture.return_value = subprocess.CompletedProcess([], 0, "8.4.13\t0\t1\t1\t67108864\n", "")
                with self.assertRaisesRegex(capacity.FixtureError, "innodb_use_native_aio=1"):
                    fixture.mysql_ready("test")
                capture.return_value.stdout = "8.4.13\t1\t1\t1\t67108864\n"
                self.assertEqual(fixture.mysql_ready("test")["innodb_use_native_aio"], "1")

    def test_refuses_a_changed_id_or_unlabelled_container(self):
        with tempfile.TemporaryDirectory() as root:
            fixture = capacity.Fixture(Path(root), Path(root))
            fixture.container = "a" * 64
            with patch.object(fixture, "capture") as capture, patch.object(fixture, "command") as command:
                capture.return_value = subprocess.CompletedProcess([], 0, "b" * 64 + "\n", "")
                with self.assertRaisesRegex(capacity.FixtureError, "unexpected container"):
                    fixture.owns_container()
                command.assert_not_called()
                capture.return_value.stdout = fixture.container + "\n"
                command.return_value = "another-fixture"
                with self.assertRaisesRegex(capacity.FixtureError, "ownership label"):
                    fixture.owns_container()
                command.return_value = fixture.name
                self.assertTrue(fixture.owns_container())


class OutageTest(unittest.TestCase):
    def verify_cycle(self, outage_code=capacity.OUTAGE_ERROR, replace_original=False):
        originals = {f"key-{index}": f"original-{index}" for index in range(300)}
        with tempfile.TemporaryDirectory() as directory:
            fixture = Mock(docker=["docker"], container="isolated-id", evidence=Path(directory))
            state = "initial"

            def command(args, _label):
                nonlocal state
                self.assertEqual(args[-1], "isolated-id")
                if args[1] == "stop":
                    state = "exited"
                if args[1] == "start":
                    self.assertEqual(state, "exited")
                    state = "recovered"
                return state

            fixture.command.side_effect = command
            fixture.mysql_ready.return_value = {"innodb_use_native_aio": "1"}
            outage_requests = set()

            def request(origin, route, token, payload=None):
                if state == "exited":
                    outage_requests.add("write" if payload else "read")
                    return 503, {"code": outage_code}, ""
                if token != CONFIG["token"]:
                    return 401, {}, ""
                if payload is not None:
                    self.assertEqual(state, "recovered")
                    self.assertTrue(payload["dispatchKey"].startswith("mysql-outage-"))
                    return run_reply(201, "probe-result")
                if "mysql-outage-" in route:
                    return 404, {"code": "dispatch_not_found"}, ""
                if origin == CONFIG["api"]:
                    run_id = route.rsplit("/", 1)[-1]
                    return run_reply(200, "other-id" if replace_original and run_id == "original-8" else run_id)
                key = route.split("/")[-1].split("?", 1)[0]
                return run_reply(200, originals[key])

            with patch.object(capacity, "request", side_effect=request), patch.object(capacity, "settle") as settle:
                if outage_code != capacity.OUTAGE_ERROR:
                    with self.assertRaisesRegex(capacity.FixtureError, "explicitly refuse"):
                        capacity.outage_and_recovery(fixture, CONFIG, originals)
                    settle.assert_not_called()
                elif replace_original:
                    with self.assertRaisesRegex(capacity.FixtureError, "lost an original Run ID"):
                        capacity.outage_and_recovery(fixture, CONFIG, originals)
                else:
                    capacity.outage_and_recovery(fixture, CONFIG, originals)
                    settle.assert_called_once()
            self.assertEqual(state, "recovered")
            self.assertEqual(outage_requests, {"read", "write"})
            return json.loads((fixture.evidence / "recovery.json").read_text(encoding="utf-8"))

    def test_requires_exact_outage_refusal_and_recovers_every_id(self):
        receipt = self.verify_cycle()
        self.assertEqual(receipt["original_receipts_recovered"], 300)
        self.assertEqual(receipt["recovery"]["probe_id"], receipt["recovery"]["replay_id"])
        self.assertTrue(receipt["passed"])

    def test_exact_outage_error_and_original_id_are_mandatory(self):
        receipt = self.verify_cycle(outage_code="unclassified_error")
        self.assertEqual(receipt["recovery"], {})
        receipt = self.verify_cycle(replace_original=True)
        self.assertEqual(receipt["original_receipts_recovered"], 299)
        self.assertFalse(receipt["passed"])


if __name__ == "__main__":
    unittest.main()
