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
from unittest.mock import patch


SCRIPT = Path(__file__).resolve().with_name("verify-mantis-rf3-release.py")
SPEC = importlib.util.spec_from_file_location("verify_mantis_rf3_release", SCRIPT)
rf3 = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(rf3)
NORMALIZER_SPEC = importlib.util.spec_from_file_location(
    "normalize_mantis_windows_rf3", SCRIPT.with_name("normalize-mantis-windows-rf3-capacity.py"))
normalizer = importlib.util.module_from_spec(NORMALIZER_SPEC)
NORMALIZER_SPEC.loader.exec_module(normalizer)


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

    def test_windows_capacity_samples_must_use_the_windows_topology(self):
        receipt = self.round("mongodb")
        with self.assertRaisesRegex(ValueError, "selected database topology"):
            rf3.check_round(self.root, receipt, 2, "candidate", "mongodb", 100, None, rf3.WINDOWS_TOPOLOGY)
        measured = json.loads((self.root / "round-2.capacity.json").read_text())
        measured["target"]["topology"] = rf3.WINDOWS_TOPOLOGY
        receipt["capacity_sha256"] = self.write_receipt("round-2.capacity.json", measured)
        receipt["settlement_sha256"] = self.write_receipt("round-2.settlement.json", {
            "expected": 100, "settled_with_native_runner_proof": 100, "remaining": 0,
            "identities": [{key: row[key] for key in ("dispatch_key", "run_id")}
                           for row in measured["operations"]["dispatch_create"]["samples"]],
        })
        self.assertEqual(len(rf3.check_round(self.root, receipt, 2, "candidate", "mongodb", 100, None, rf3.WINDOWS_TOPOLOGY)), 100)
        with self.assertRaisesRegex(ValueError, "selected database topology"):
            rf3.check_round(self.root, receipt, 2, "candidate", "mongodb", 100, None)

    def windows_warmups(self, backend="mongodb", reuse=None):
        measured_keys = {f"dispatch-{number}-{i}" for number in range(1, 5) for i in range(100)}
        measured_runs = {f"run-{number}-{i}" for number in range(1, 5) for i in range(100)}
        target = {"backend": backend, "backend_version": "8.0.32" if backend == "mongodb" else "2025.1.3",
                  "topology": rf3.WINDOWS_TOPOLOGY, "origin": "http://127.0.0.1:39962", "metadata_source": "driver"}
        rounds = []
        for number, arm in enumerate(rf3.ARMS, 1):
            label = f"round-{number}"
            batch = f"abba-fixture-{label}"
            fixture = {"project_id": "fixture-project", "workflow_id": "fixture-workflow",
                       "runner_id": "native-runner", "batch": batch}
            measured = {"target": target, "fixture": fixture}
            original = [{"dispatch_key": f"warm-key-{number}-{i}", "run_id": f"warm-run-{number}-{i}"} for i in range(6)]
            if reuse and number == 4:
                original[-1].update(reuse)
            warmup = {
                "format": "mantis-execution-capacity-v1", "target": target,
                "fixture": {**fixture, "batch": f"{batch}-warm"},
                "errors": [], "workload": {"runs": 6, "concurrency": 3, "request_timeout_ms": 30000},
                "preflight": {"attempted": 6, "verified_absent_with_timing": 6},
                "operations": {"dispatch_create": {"attempted": 6, "verified": 6, "samples": [
                    {**identity, "verified": True, "http_status": 201, "errors": [],
                     "service_ms": 900, "client_round_trip_ms": 1200} for identity in original]}},
                "write_gate": {"status": "inconclusive"},
            }
            settlement = {"expected": 6, "settled_with_native_runner_proof": 6, "remaining": 0, "identities": original}
            rounds.append({"round": number, "arm": arm,
                           "capacity_sha256": self.write_receipt(f"{label}.capacity.json", measured),
                           "warmup_capacity_sha256": self.write_receipt(f"{label}-warm.capacity.json", warmup),
                           "warmup_settlement_sha256": self.write_receipt(f"{label}-warm.settlement.json", settlement)})
        return rounds, measured_keys, measured_runs

    def test_windows_warmups_prove_native_settlement_separately_from_latency(self):
        for backend in ("mongodb", "scylladb"):
            with self.subTest(backend=backend):
                warmups = rf3.check_windows_warmups(self.root, *self.windows_warmups(backend))
                self.assertEqual(warmups, {(f"warm-key-{number}-{i}", f"warm-run-{number}-{i}")
                                           for number in range(1, 5) for i in range(6)})

    def test_windows_warmups_reject_missing_reports_and_missing_digests(self):
        for kind in ("capacity", "settlement"):
            with self.subTest(kind=kind):
                rounds, keys, runs = self.windows_warmups()
                (self.root / f"round-3-warm.{kind}.json").unlink()
                with self.assertRaisesRegex(FileNotFoundError, f"round-3-warm.{kind}.json"):
                    rf3.check_windows_warmups(self.root, rounds, keys, runs)
                rounds[2][f"warmup_{kind}_sha256"] = None
                with self.assertRaisesRegex(ValueError, "Missing Windows warmup digests for round-3-warm"):
                    rf3.check_windows_warmups(self.root, rounds, keys, runs)

    def test_windows_warmups_reject_reused_keys_or_runs_even_with_a_new_pair(self):
        for reuse in ({"dispatch_key": "dispatch-1-99"}, {"run_id": "run-1-99"},
                      {"dispatch_key": "warm-key-1-0"}, {"run_id": "warm-run-1-0"}):
            with self.subTest(reuse=reuse), self.assertRaisesRegex(ValueError, "reused a warmup or measured"):
                rf3.check_windows_warmups(self.root, *self.windows_warmups(reuse=reuse))

    def test_windows_warmups_reject_substituted_settlement_identity(self):
        rounds, keys, runs = self.windows_warmups()
        name = "round-2-warm.settlement.json"
        settlement = json.loads((self.root / name).read_text())
        settlement["identities"][0]["run_id"] = "different-run"
        rounds[1]["warmup_settlement_sha256"] = self.write_receipt(name, settlement)
        with self.assertRaisesRegex(ValueError, "settlement did not prove its six original Runs"):
            rf3.check_windows_warmups(self.root, rounds, keys, runs)

    def windows_capacity_bundle(self, backend, *, failed=False):
        self.windows_warmups(backend)
        p95, p99 = rf3.SERVICE_LIMITS[backend]
        terminal_rounds = []
        for number, arm in enumerate(rf3.ARMS, 1):
            label = f"round-{number}"
            capacity_name = f"{label}.capacity.json"
            measured = json.loads((self.root / capacity_name).read_text())
            passing = not failed or arm == "control"
            latency = 70 if passing else p95
            self.round(backend, number=number, arm=arm, service=latency)
            report = json.loads((self.root / capacity_name).read_text())
            report.update(measured, format="mantis-execution-capacity-v1",
                          preflight={"attempted": 100, "verified_absent_with_timing": 100})
            gate_operations = {name: {"service_p95_ms": latency, "passed": passing}
                               for name in ("dispatch_create", "dispatch_replay")}
            gate = {"status": "passed" if passing else "failed", "service_p95_strictly_below_ms": p95,
                    "minimum_samples_per_operation": 20, "operations": gate_operations}
            if p99 is not None:
                gate["service_p99_strictly_below_ms"] = p99
                for operation in gate_operations.values():
                    operation["service_p99_ms"] = latency
            report["write_gate"] = gate
            originals = [{field: row[field] for field in ("dispatch_key", "run_id")}
                         for row in report["operations"]["dispatch_create"]["samples"]]
            terminal_rounds.append({
                "label": label, "variant": "B" if arm == "candidate" else "A", "original_runs_settled": 100,
                "capacity_sha256": self.write_receipt(capacity_name, report),
                "settlement_sha256": self.write_receipt(f"{label}.settlement.json", {
                    "expected": 100, "settled_with_native_runner_proof": 100, "remaining": 0, "identities": originals,
                }),
                "write_gate": gate["status"], "writes": {name: {**row, "service_p99_ms": latency}
                                                       for name, row in gate_operations.items()},
            })
        terminal = {"comparison_id": "fixture", "comparison_complete": True, "last_phase": "complete",
                    "same_runner_state_last_checked": True, "rounds": terminal_rounds,
                    "container_capacity": "failed" if failed else "passed", "reason": "write_gate_failed" if failed else None,
                    "measured_original_runs_settled": 400, "warmup_original_runs_settled": 24}
        self.write_receipt("terminal.json", terminal)
        return terminal

    def test_normalizer_preserves_raw_bytes_and_classifies_measured_threshold(self):
        for backend, failed in (("mongodb", True), ("scylladb", False)):
            with self.subTest(backend=backend):
                self.windows_capacity_bundle(backend, failed=failed)
                output = self.root / backend
                receipt = normalizer.normalize(backend, self.root / "terminal.json", self.root, self.root, output)
                self.assertEqual(receipt["all_candidate_capacity_rounds_passed"], not failed)
                self.assertEqual(receipt["capacity_evidence_status"],
                                 "diagnostic_capacity_gate_failed" if failed else "capacity_gate_passed")
                self.assertEqual((receipt["settled_round_runs"], receipt["settled_warmup_runs"]), (400, 24))
                self.assertNotIn("recovery", receipt)
                for copied in (output / "evidence").iterdir():
                    self.assertEqual(copied.read_bytes(), (self.root / copied.name).read_bytes())
                self.assertEqual(receipt, json.loads((output / "capacity-receipt.json").read_text()))

    def test_diagnostic_scope_survives_normalization_and_is_rejected_for_release(self):
        terminal = self.windows_capacity_bundle("scylladb")
        name = "round-2.capacity.json"
        measured = json.loads((self.root / name).read_text())
        measured.update(formal_release_evidence=False, windows_host_counter_window={"scope": "diagnostic_only"})
        terminal["rounds"][1]["capacity_sha256"] = self.write_receipt(name, measured)
        terminal["formal_release_evidence"] = False
        self.write_receipt("terminal.json", terminal)
        output = self.root / "diagnostic"
        receipt = normalizer.normalize("scylladb", self.root / "terminal.json", self.root, self.root, output)
        self.assertTrue(receipt["all_candidate_capacity_rounds_passed"])
        for file in (name, "terminal.json"):
            self.assertEqual((output / "evidence" / file).read_bytes(), (self.root / file).read_bytes())
        with self.assertRaisesRegex(ValueError, "Diagnostic capacity measurements are ineligible"):
            rf3.check_round(output / "evidence", receipt["rounds"][1], 2, "candidate", "scylladb", 150, 200,
                            rf3.WINDOWS_TOPOLOGY, for_release=True)

    def test_release_scope_keeps_historical_measurements_and_rejects_invalid_scope(self):
        receipt = self.round("scylladb")
        args = (self.root, receipt, 2, "candidate", "scylladb", 150, 200)
        self.assertEqual(len(rf3.check_round(*args, for_release=True)), 100)
        name = "round-2.capacity.json"
        measured = json.loads((self.root / name).read_text())
        measured["formal_release_evidence"] = True
        receipt["capacity_sha256"] = self.write_receipt(name, measured)
        self.assertEqual(len(rf3.check_round(*args, for_release=True)), 100)
        for invalid in ({"formal_release_evidence": None}, {"formal_release_evidence": "false"},
                        {"windows_host_counter_window": {"scope": "diagnostic_only"}}):
            with self.subTest(invalid=invalid):
                receipt["capacity_sha256"] = self.write_receipt(name, {**measured, **invalid})
                with self.assertRaisesRegex(ValueError, "Diagnostic capacity measurements are ineligible"):
                    rf3.check_round(*args, for_release=True)

    def test_explicit_diagnostic_backend_receipt_cannot_enter_release_validation(self):
        with self.assertRaisesRegex(ValueError, "diagnostic backend evidence is ineligible"):
            rf3.verify_backend(self.root, {"formal_release_evidence": False}, "scylladb", rf3.WINDOWS_TOPOLOGY)

    def test_verified_windows_terminal_still_rejects_diagnostic_scope(self):
        folder = self.root / "scylla-evidence" / "evidence"
        folder.mkdir(parents=True)
        (folder / "terminal.json").write_text(json.dumps({"diagnostic_profile": "windows_host_boundary_counters"}))
        receipt = {"p95_strictly_below_ms": 150, "p99_strictly_below_ms": 200,
                   "all_candidate_capacity_rounds_passed": True, "recovery_scope": "all_rounds",
                   "builds": {"control": {"inner_archive_sha256": "a"}, "candidate": {"inner_archive_sha256": "b"}}}
        with patch.object(rf3, "verify_windows_database_topology",
                          return_value={"control_archive_sha256": "a", "candidate_archive_sha256": "b"}):
            with self.assertRaisesRegex(ValueError, "diagnostic comparison terminal is ineligible"):
                rf3.verify_backend(self.root, receipt, "scylladb", rf3.WINDOWS_TOPOLOGY)

    def test_normalizer_rejects_digest_native_identity_and_threshold_mismatches(self):
        for problem, reason in (("digest", "Digest mismatch"), ("identity", "settlement contains different Run IDs"),
                                ("threshold", "different capacity thresholds"), ("arm", "ordered A/B/B/A")):
            with self.subTest(problem=problem):
                terminal = self.windows_capacity_bundle("mongodb")
                second = terminal["rounds"][1]
                if problem == "arm":
                    second["variant"] = "A"
                elif problem == "identity":
                    name = "round-2.settlement.json"
                    report = json.loads((self.root / name).read_text())
                    report["identities"][0]["run_id"] = "different-run"
                    second["settlement_sha256"] = self.write_receipt(name, report)
                else:
                    name = "round-2.capacity.json"
                    report = json.loads((self.root / name).read_text())
                    report["write_gate"]["service_p95_strictly_below_ms"] = 101
                    checksum = self.write_receipt(name, report)
                    if problem == "threshold":
                        second["capacity_sha256"] = checksum
                self.write_receipt("terminal.json", terminal)
                output = self.root / "invalid"
                with self.assertRaisesRegex(ValueError, reason):
                    normalizer.normalize("mongodb", self.root / "terminal.json", self.root, self.root, output)
                self.assertFalse(output.exists())

    def test_windows_fixture_rejects_topology_storage_and_recovery_drift(self):
        owner = "mantis-rf3-windows-test"
        writer = {"container_id": "e" * 64, "process_id": 122, "started_at": "previous-start"}
        originals = self.root / "windows-closure-original"
        originals.mkdir()
        (self.root / "fixture").mkdir()
        shutdown_digest = self.write_receipt("fixture/cleanup.json", {"credentialRevoked": True, "runnerExit": "exited (0)"})

        def snapshot():
            phases = {}
            for phase, stopped in (("before", 0), ("degraded", 1), ("quorum-lost", 2), ("recovered", 0)):
                phases[phase] = {"members": [
                    {"owner": owner, "container_id": str(i + 1) * 64, "database_member_id": f"db-{i}",
                     "volume": f"volume-{i}", "network_id": "a" * 64, "published_ports": [], "running": i >= stopped}
                    for i in range(3)], "writer": dict(writer)}
            phases["before"]["primary_container_id"] = "1" * 64
            phases["degraded"]["primary_container_id"] = "2" * 64
            return {"windows_version": "10.0.19045", "engine": {"id": "docker-engine", "os": "linux", "architecture": "x86_64"},
                    "storage": {"docker_data_vhdx": r"H:\DockerDesktopWSL\disk\docker_data.vhdx", "drive": "H:", "media_type": "ssd"},
                    "network": {"id": "a" * 64, "owner": owner, "internal": True, "name": owner + "_rf3",
                                "owner_label": "mantis.acceptance.owner"}, "fixture_owner": owner,
                    "tls_authenticated": True, "replication_factor": 3, "majority_durable_writes": True, "phases": phases,
                    "native_runner": {"container_id": "f" * 64, "started_at": "original-start", "before_instance_id": "runner-1", "recovered_instance_id": "runner-1"},
                    "docker_cleanup": {"format": "mantis-windows-rf3-docker-cleanup-raw-v1", "backend": "mongodb",
                                       "fixture_owner": owner, "docker_engine_id": "docker-engine", "checked_absent": True,
                                       "removed_containers": [str(i + 1) * 64 for i in range(3)],
                                       "removed_volumes": [f"volume-{i}" for i in range(3)], "removed_network_id": "a" * 64,
                                       "unproven_observed_mounts": [],
                                       "after_inventory": {"containers": [], "volumes": [], "networks": []},
                                       "after_owner_inventory": {"containers": [], "volumes": [], "networks": []},
                                       "runtime_cleanup": {"removed_container_id": "f" * 64,
                                                           "removed_volume": owner + "_runtime", "checked_absent": True}}}

        def verify(proof, *, verify_workloads=False):
            def write_original(name, value):
                return self.write_receipt(f"windows-closure-original/{name}", value)

            cleanup = proof["docker_cleanup"]
            cleanup["inputs_sha256"] = {f"{phase}.json": write_original(f"{phase}.json", data)
                                        for phase, data in proof["phases"].items()}
            cleanup["inputs_sha256"].update({"cleanup.json": shutdown_digest, "candidate.tar.zst": "1" * 64,
                                             "control.tar.zst": "2" * 64})
            plan = {"format": "mantis-windows-rf3-docker-cleanup-plan-v1", "backend": "mongodb",
                    "fixture_owner": owner, "docker_engine_id": "docker-engine", "inputs_sha256": cleanup["inputs_sha256"],
                    "database": [{"container_id": str(i + 1) * 64, "volume": f"volume-{i}",
                                  "preserved_other_volumes": []} for i in range(3)],
                    "runtime": {"container_id": "f" * 64, "volume": owner + "_runtime", "preserved_other_volumes": []},
                    "network": {"id": "a" * 64, "name": owner + "_rf3", "internal": True}, "unproven_observed_mounts": []}
            cleanup["plan_sha256"] = write_original("docker-cleanup-plan.json", plan)
            host = {key: proof[key] for key in ("windows_version", "engine", "storage", "fixture_owner", "network")}
            host["format"] = "mantis-windows-rf3-host-network-v1"
            bootstrap = {"format": "mantis-windows-rf3-mongodb-bootstrap-v1", "fixture_owner": owner,
                         "tls_mode": "requireTLS", "unauthenticated_read_code": 13, "majority_journal": True,
                         "authenticated_app_role": {"role": "readWrite", "db": "mantis_execution"},
                         "majority_vote_count": 2, "healthy_data_members": 3,
                         "members": [{"member_id": f"db-{i}"} for i in range(3)]}
            proof["closure_original_sha256"] = {"host-network.json": write_original("host-network.json", host),
                                                "database-bootstrap.json": write_original("database-bootstrap.json", bootstrap),
                                                "docker-cleanup-plan.json": cleanup["plan_sha256"],
                                                "docker-cleanup-raw.json": write_original("docker-cleanup-raw.json", cleanup)}
            receipt = {"topology": {"kind": rf3.WINDOWS_TOPOLOGY, "host_count": 1,
                                    "snapshot_sha256": self.write_receipt("docker-topology.json", proof)}}
            return rf3.verify_windows_database_topology(self.root, receipt, "mongodb", verify_workloads=verify_workloads)

        self.assertEqual(verify(snapshot())["container_count"], 3)
        diagnostic = {**snapshot(), "capacity_evidence_status": "diagnostic_capacity_gate_failed"}
        self.assertEqual(verify(diagnostic)["container_count"], 3)
        with self.assertRaisesRegex(ValueError, "ineligible for release"):
            verify(diagnostic, verify_workloads=True)
        mutations = [
            (lambda value: value["storage"].update(media_type="hdd"), "SSD outside C"),
            (lambda value: value["phases"]["degraded"]["members"][1].update(published_ports=[27017]), "isolated Docker network"),
            (lambda value: value["phases"]["recovered"]["members"][0].update(volume="replacement-volume"), "changed a container, member or data volume"),
            (lambda value: value["phases"]["recovered"]["writer"].update(process_id=126), "changed the Writer process"),
            (lambda value: value["native_runner"].update(recovered_instance_id="runner-2"), "changed the native Runner instance"),
            (lambda value: value["docker_cleanup"].update(removed_volumes=[]), "Docker resources remain"),
            (lambda value: value["docker_cleanup"]["runtime_cleanup"].update(removed_container_id="b" * 64), "runtime absence"),
            (lambda value: value["docker_cleanup"].update(unproven_observed_mounts=[{"name": "unowned"}]), "complete Docker inventory"),
        ]
        for mutate, reason in mutations:
            with self.subTest(reason=reason), self.assertRaisesRegex(ValueError, reason):
                proof = snapshot()
                mutate(proof)
                verify(proof)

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

    def test_recovery_probe_cannot_reuse_windows_warmup_identity(self):
        workloads = {"1" * 64: {("dispatch", "original")}}
        receipt = self.configure_recovery(workloads)
        for warmups, field in (({("probe", "warmup-run")}, "dispatch key"), ({("warmup-key", "new")}, "Run ID")):
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, f"reused a Windows warmup {field}"):
                rf3.check_recovery(self.root, receipt, workloads, "mongodb", warmups)
        rf3.check_recovery(self.root, receipt, workloads, "mongodb", {("warmup-key", "warmup-run")})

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
