# SPDX-License-Identifier: GPL-3.0-only
import hashlib
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from uuid import UUID


def load_script(name):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(name + ".py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


collector = load_script("collect-mantis-windows-rf3-recovery")
fixtures = load_script("test-mantis-rf3-release")


class WindowsRecoveryCollectorTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.source = self.root / "original"
        self.source.mkdir()
        self.output = self.root / "overlay"
        self.fixture = {"project_id": "project", "workflow_id": "workflow", "runner_id": "runner"}

    def write_json(self, name, data):
        original = (json.dumps(data, separators=(",", ":")) + "\r\n").encode("utf-8")
        (self.source / name).write_bytes(original)
        return hashlib.sha256(original).hexdigest()

    def write_receipt(self, name, value):
        # Reuse the release verifier's recovery scenario and generate the
        # original Windows producer's filenames and fixture bindings.
        return self.write_json(f"probe-{name}", {**value, "format": "mantis-execution-quorum-v1",
                                                   "fixture": self.fixture, "target": self.target})

    def make_source(self, backend, **probe_options):
        self.target = {"backend": backend, "backend_version": "fixture-db", "origin": "http://127.0.0.1:39962"}
        (self.source / "capacity/raw").mkdir(parents=True)
        rounds, workloads = [], {}
        for number, variant in enumerate("ABBA", 1):
            identities = {(f"key-{number}-{index}", f"run-{number}-{index}") for index in range(100)}
            samples = [{"dispatch_key": key, "run_id": run, "http_status": 201, "verified": True, "errors": []}
                       for key, run in sorted(identities)]
            round_name = f"round-{number}"
            checksum = self.write_json(f"capacity/raw/{round_name}.capacity.json", {
                "format": "mantis-execution-capacity-v1",
                "target": {**self.target, "topology": collector.rf3.PHYSICAL_TOPOLOGY},
                "fixture": {**self.fixture, "batch": round_name}, "workload": {"runs": 100}, "errors": [],
                "operations": {"dispatch_create": {"samples": samples}},
            })
            workloads[checksum] = identities
            rounds.append({"label": round_name, "variant": variant, "original_runs_settled": 100, "capacity_sha256": checksum})
        self.write_json("capacity/terminal.json", {"comparison_complete": True, "same_runner_state_last_checked": True,
                                                  "rounds": rounds, "measured_original_runs_settled": 400})
        fixtures.PhysicalCapacityTests.configure_recovery(self, workloads, backend=backend, **probe_options)
        for phase, count in collector.PHASES.items():
            members = [{"container_id": str(index) * 64, "running": index >= 4 - count,
                        "database_member_id": str(UUID(int=index)) if backend == "scylladb" else str(index),
                        "owner": "mantis-rf3-fixture", "volume": f"volume-{index}", "network_id": "a" * 64,
                        "published_ports": []} for index in range(1, 4)]
            state = {"members": members, "runner": {"container_id": "b" * 64, "started_at": "date", "instance_id": "runner"},
                     "writer": {"container_id": "b" * 64, "process_id": 100, "started_at": "1000"}}
            if backend == "mongodb" and phase != "quorum-lost":
                state["primary_container_id"] = ("1" if phase == "before" else "2") * 64
            self.write_json(f"{phase}.json", state)
            if backend == "scylladb":
                lines = [f"{'UN' if row['running'] else 'DN'}  10.0.1.{index}  1KB  256  ?  "
                         f"{row['database_member_id']}  rack-{index}" for index, row in enumerate(members, 1)]
                (self.source / f"{phase}.ring.txt").write_bytes(("\r\n".join(lines) + "\r\n").encode("ascii"))

    def test_preserves_probes_topology_snapshots_and_ring_bytes(self):
        self.make_source("scylladb")
        self.write_json("cleanup.json", {"runnerExit": "exited (0)", "credentialRevoked": True})
        receipt = collector.collect_recovery(self.source, self.output, "scylladb")
        for phase in collector.PHASES:
            snapshot = (self.source / f"{phase}.json").read_bytes()
            self.assertEqual((self.output / "windows-recovery-original" / f"{phase}.json").read_bytes(), snapshot)
            self.assertEqual(receipt["original_host_phase_sha256"][phase], hashlib.sha256(snapshot).hexdigest())
            self.assertEqual((self.output / "evidence" / f"{phase}.ring").read_bytes(),
                             (self.source / f"{phase}.ring.txt").read_bytes())
            if phase != "before":
                probe = (self.source / f"probe-{phase}.json").read_bytes()
                self.assertEqual((self.output / "evidence" / f"{phase}.json").read_bytes(), probe)
                self.assertEqual(receipt["recovery"][phase]["receipt_sha256"], hashlib.sha256(probe).hexdigest())
        self.assertEqual(receipt["recovery"]["recovered"]["verified"]["native_settlement"], 401)
        self.assertFalse((self.output / "docker-topology.json").exists())
        self.assertFalse((self.output / "fixture").exists())
        self.assertFalse((self.output / "evidence" / "round-1.capacity.json").exists())

    def test_reuses_verifier_for_original_probe_links(self):
        self.make_source("mongodb", wrong_parent_digest=True)
        with self.assertRaisesRegex(ValueError, "not linked to the verified degraded"):
            collector.collect_recovery(self.source, self.output, "mongodb")
        self.assertFalse(self.output.exists())

    def test_rejects_reformatted_capacity_bytes_or_unrelated_probe_fixture(self):
        self.make_source("mongodb")
        capacity = self.source / "capacity/raw/round-3.capacity.json"
        original = capacity.read_bytes()
        capacity.write_bytes(original.replace(b"\r\n", b"\n"))
        with self.assertRaisesRegex(ValueError, "Digest mismatch"):
            collector.collect_recovery(self.source, self.output, "mongodb")
        capacity.write_bytes(original)
        probe = json.loads((self.source / "probe-degraded.json").read_bytes())
        self.write_json("probe-degraded.json", {**probe, "fixture": {**self.fixture, "runner_id": "another-runner"}})
        with self.assertRaisesRegex(ValueError, "different fixture scope"):
            collector.collect_recovery(self.source, self.output, "mongodb")
        self.assertFalse(self.output.exists())

    def test_rejects_a_different_writer_or_mongo_primary(self):
        self.make_source("mongodb")
        recovered = json.loads((self.source / "recovered.json").read_bytes())
        self.write_json("recovered.json", {**recovered, "writer": {**recovered["writer"], "process_id": 101}})
        with self.assertRaisesRegex(ValueError, "Runner or Writer identity changed"):
            collector.collect_recovery(self.source, self.output, "mongodb")
        self.write_json("recovered.json", recovered)
        degraded = json.loads((self.source / "degraded.json").read_bytes())
        self.write_json("degraded.json", {**degraded, "primary_container_id": "1" * 64})
        with self.assertRaisesRegex(ValueError, "lacks an online primary"):
            collector.collect_recovery(self.source, self.output, "mongodb")
        self.assertFalse(self.output.exists())

    def test_rejects_ring_and_docker_that_disagree_with_same_counts(self):
        self.make_source("scylladb")
        degraded = json.loads((self.source / "degraded.json").read_bytes())
        degraded["members"][0]["running"] = True
        degraded["members"][1]["running"] = False
        self.write_json("degraded.json", degraded)
        with self.assertRaisesRegex(ValueError, "disagree with nodetool"):
            collector.collect_recovery(self.source, self.output, "scylladb")
        self.assertFalse(self.output.exists())

    def test_rejects_absent_input_a_symlink_or_existing_destination(self):
        self.make_source("mongodb")
        probe = self.source / "probe-recovered.json"
        valid = self.root / "valid-recovered.json"
        probe.rename(valid)
        with self.assertRaisesRegex(ValueError, "Missing original evidence"):
            collector.collect_recovery(self.source, self.output, "mongodb")
        probe.symlink_to(valid)
        with self.assertRaisesRegex(ValueError, "Symlink in original evidence"):
            collector.collect_recovery(self.source, self.output, "mongodb")
        self.assertFalse(self.output.exists())
        self.output.mkdir()
        marker = self.output / "keep"
        marker.write_bytes(b"unchanged")
        with self.assertRaisesRegex(ValueError, "output already exists"):
            collector.collect_recovery(self.source, self.output, "mongodb")
        self.assertEqual(marker.read_bytes(), b"unchanged")


if __name__ == "__main__":
    unittest.main()
