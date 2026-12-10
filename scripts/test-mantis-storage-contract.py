# SPDX-License-Identifier: GPL-3.0-only
import json
import os
from copy import deepcopy
from pathlib import Path
import subprocess
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().with_name("verify-mantis-storage-contract.sh")
ENGINES = {
    "sqlite": ("sqlite-two-process-one-host", "3.51.2"),
    "postgres": ("postgres-tls-two-process-one-host", "16.15 (Homebrew)"),
    "mongodb": ("mongodb-three-member-loopback-tls-after-loss", "8.0.32"),
    "mongodb-auth-quorum": ("mongodb-three-member-loopback-x509-scram-after-quorum-recovery", "8.0.32"),
    "scylladb": ("scylladb-single-node-two-process-one-host", "2025.1.17-0.test"),
    "scylladb-team": ("scylladb-three-rack-tls-rf3-two-process-one-host", "2025.1.17-0.test"),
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
        for profile, (topology, version) in ENGINES.items():
            engine = profile.split("-", 1)[0]
            artifact = f"mantis-{profile}-storage-contract"
            target = len(list(HUB.glob(MIGRATIONS[engine])))
            path = self.root / artifact / f"{artifact}.json"
            path.parent.mkdir()
            report = {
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
            }
            if engine == "mongodb":
                report["storage_topology"] = {
                    "engine": "mongodb", "replica_set": "mantis-native",
                    "reported_data_members": 3, "reported_arbiters": 0, "max_wire_version": 25,
                    "tls_verified": True, "snapshot_read": True,
                }
                report["mongodb_fault"] = {
                    "stopped_primary": 0, "replacement_primary": 1, "termination": "SIGKILL",
                }
            if profile == "mongodb-auth-quorum":
                report["fixture"] = "a02345678901"
                report["mongodb_fault"]["quorum"] = {
                    "paused_member": 2, "rejected_probe_exit": 1, "rejected_elapsed_ms": 3010,
                    "rejected_http_status": 503, "rejected_code": "STORAGE_UNAVAILABLE",
                    "rejected_project_count": 0, "recovered_project_count": 1,
                    "recovered_http_status": 200, "replay_http_status": 200,
                    "member_replication": {
                        "before_retry": {"read_concern": "local", "members": [
                            {"member": member, "projects": 0, "receipts": 0, "creation_events": 0} for member in range(3)
                        ]},
                        "after_replay": {"read_concern": "majority", "members": [
                            {"member": member, "projects": 1, "receipts": 1, "creation_events": 1} for member in range(3)
                        ]},
                    },
                    "hub_read_recovery": [
                        {"hub": 0, "unavailable_responses": 0, "recovery_ms": 41},
                        {"hub": 1, "unavailable_responses": 1, "recovery_ms": 242},
                    ],
                    "rejected_probes": ["no runtime credential", "wrong SCRAM password", "wrong certificate name",
                                        "plaintext", "untrusted-CA", "skip-verification"],
                }
            if profile == "scylladb-team":
                report["fixture"] = "a12345678902"
                report["storage_topology"] = {
                    "engine": "scylladb", "engine_version": version,
                    "write_data_center": "mantis_dc", "development": False,
                    "reported_members": 3, "reported_racks": 3, "replication_factor": 3,
                    "tls_verified": True, "schema_agreement": True,
                    "keyspace_replication_verified": True,
                }
            path.write_text(json.dumps(report), encoding="utf-8")
            self.reports[profile] = path

    def verify(self, *args, **expected):
        return subprocess.run(
            ["bash", str(SCRIPT), *(str(arg) for arg in args)],
            capture_output=True, text=True, timeout=10, env={**os.environ, "MANTIS_EXPECTED_BINARY_SHA256": "", **expected},
        )

    def test_accepts_complete_evidence_in_both_workflow_modes(self):
        for engine, path in self.reports.items():
            with self.subTest(engine=engine):
                result = self.verify(engine, path)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn("7 passed, 0 failed, 0 skipped", result.stdout)
        result = self.verify(self.root)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(len(result.stdout.splitlines()), 6)

    def test_requires_the_selected_binary_when_a_digest_is_supplied(self):
        for args in [("postgres", self.reports["postgres"]), (self.root,)]:
            with self.subTest(args=args):
                match = self.verify(*args, MANTIS_EXPECTED_BINARY_SHA256="0" * 64)
                self.assertEqual(match.returncode, 0, match.stderr)
                stale = self.verify(*args, MANTIS_EXPECTED_BINARY_SHA256="1" * 64)
                self.assertNotEqual(stale.returncode, 0)
                self.assertIn("expected Hub binary", stale.stderr)
                malformed = self.verify(*args, MANTIS_EXPECTED_BINARY_SHA256="invalid")
                self.assertEqual(malformed.returncode, 2)

    def test_rejects_missing_backend(self):
        self.reports["postgres"].unlink()
        result = self.verify(self.root)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Missing storage contract report for postgres", result.stderr)

    def test_rejects_four_backends_without_mongodb_auth_quorum_evidence(self):
        self.reports["mongodb-auth-quorum"].unlink()
        result = self.verify(self.root)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("Missing storage contract report for mongodb-auth-quorum", result.stderr)

    def test_requires_scylladb_team_report_in_addition_to_development_report(self):
        self.reports["scylladb-team"].unlink()
        result = self.verify(self.root)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("Missing storage contract report for scylladb-team", result.stderr)

    def scylladb_capacity_sample(self):
        capacity = {
            "agents": 20, "hub_processes": 2, "expected": 80, "attempted": 80,
            "acknowledged": 80, "committed": 80, "replayed": 80,
            "p95_ms": 97.4, "gate_ms": 100, "faults": {}, "passed": True,
            "by_hub": [
                {"hub": 0, "attempted": 40, "acknowledged": 40, "p95_ms": 98.1},
                {"hub": 1, "attempted": 40, "acknowledged": 40, "p95_ms": 96.6},
            ],
            "coordinator_cas": {"observed_nodes": 3, "operations": 270, "reads": 90, "writes": 180},
        }
        capacity["system"] = {**{key: capacity[key] for key in ("attempted", "acknowledged", "by_hub")}, "p95_ms": 98.1}
        capacity["service_samples"] = [
            {"hub": row["hub"], "duration_ms": row["p95_ms"]}
            for row in capacity["system"]["by_hub"]
            for _ in range(40)
        ]
        return capacity

    def test_scylladb_capacity_requires_both_hubs_and_durable_replay(self):
        path = self.reports["scylladb-team"]
        report = json.loads(path.read_text(encoding="utf-8"))
        original_capacity = self.scylladb_capacity_sample()
        for label, update, accepted in [
            ("both pass", {}, True),
            ("missing hotspot", None, False),
            ("slow peer", {"by_hub": [
                original_capacity["by_hub"][0],
                {**original_capacity["by_hub"][1], "p95_ms": 100},
            ]}, True),
            ("slow aggregate", {"p95_ms": 716}, True),
            ("missing raw service samples", {"service_samples": None}, False),
            ("wrong sample count per Hub", {"service_samples": [{"hub": 0, "duration_ms": 98.1}] * 80}, False),
            ("wrong raw p95", {"service_samples": [{"hub": hub, "duration_ms": 99} for hub in (0, 1) for _ in range(40)]}, False),
            ("missing system timer", {"system": None}, False),
            ("slow system", {"system": {**original_capacity["system"], "p95_ms": 100}}, False),
            ("staggered writer start", {"diagnostic_start_order": {"first_hub": 0, "lead_ms": 20}}, False),
            ("split project workload", {"diagnostic_project_split": True}, False),
            ("invalid sample", {"p95_ms": -1}, False),
            ("missing hub", {"by_hub": original_capacity["by_hub"][:1]}, False),
            ("lost replay", {"replayed": 79}, False),
            ("incomplete CAS counters", {"coordinator_cas": {"observed_nodes": 2}}, False),
            ("changed gate", {"gate_ms": 101}, False),
        ]:
            with self.subTest(label=label):
                capacity = None if update is None else {**original_capacity, **update}
                path.write_text(json.dumps({**report, "write_capacity": capacity}), encoding="utf-8")
                result = self.verify("scylladb-capacity", path)
                self.assertEqual(result.returncode == 0, accepted, result.stderr)
                hotspot = self.verify("scylladb-hotspot", path)
                self.assertEqual(hotspot.returncode == 0, label in {"both pass", "slow peer", "slow aggregate", "missing raw service samples", "wrong sample count per Hub", "wrong raw p95", "missing system timer", "slow system", "staggered writer start", "split project workload"}, hotspot.stderr)
                # Basic correctness evidence remains independent of the capacity verdict.
                self.assertEqual(self.verify("scylladb-team", path).returncode, 0)

    def test_scylladb_three_host_capacity_checks_observed_placement_and_service_samples(self):
        path = self.reports["scylladb-team"]
        original = json.loads(path.read_text(encoding="utf-8"))
        capacity = self.scylladb_capacity_sample()
        same_host = {**original, "write_capacity": capacity}
        members = [
            {"rack": f"rack-{member}", "node_fingerprint": str(member) * 64, "host_fingerprint": str(member + 3) * 64}
            for member in range(1, 4)
        ]
        placement = {
            "method": "ssh-linux-boot-and-nodetool", "data_center": "mantis_dc",
            "hub_placement": "two-processes-one-host", "members": members,
        }
        three_hosts = {
            **same_host, "topology": "scylladb-three-database-hosts-tls-rf3-two-hub-processes",
            "scylladb_placement": placement,
        }
        for label, version, accepted in [
            ("valid", three_hosts, True),
            ("same host", same_host, False),
            ("relabelled same host", {**three_hosts, "scylladb_placement": None}, False),
            ("wrong data center", {**three_hosts, "scylladb_placement": {**placement, "data_center": "other"}}, False),
            ("shared Linux boot", {**three_hosts, "scylladb_placement": {
                **placement, "members": [members[0], members[1], {**members[2], "host_fingerprint": members[0]["host_fingerprint"]}],
            }}, False),
            ("duplicate member", {**three_hosts, "scylladb_placement": {
                **placement, "members": [members[0], members[1], {**members[2], "node_fingerprint": members[0]["node_fingerprint"]}],
            }}, False),
            ("missing timings", {**three_hosts, "write_capacity": {**capacity, "service_samples": []}}, False),
        ]:
            with self.subTest(label=label):
                path.write_text(json.dumps(version), encoding="utf-8")
                result = self.verify("scylladb-three-host-capacity", path)
                self.assertEqual(result.returncode == 0, accepted, result.stderr)
        path.write_text(json.dumps(three_hosts), encoding="utf-8")
        self.assertNotEqual(self.verify("scylladb-capacity", path).returncode, 0)

    def test_scylladb_quorum_recovery_requires_observed_outage_and_durable_replay(self):
        path = self.reports["scylladb-team"]
        report = json.loads(path.read_text(encoding="utf-8"))
        self.assertNotEqual(self.verify("scylladb-quorum-recovery", path).returncode, 0)
        quorum = {
            "active_members": [3, 2, 1, 3], "minority_http_status": 503,
            "minority_code": "STORAGE_UNAVAILABLE", "minority_elapsed_ms": 55,
            "minority_task_count_before_retry": 0, "original_receipts_replayed": 2, "created_events": 3,
        }
        for change, accepted in [
            ({}, True),
            ({"active_members": [3, 2, 2, 3]}, False),
            ({"minority_http_status": 500}, False),
            ({"minority_code": "INTERNAL"}, False),
            ({"minority_elapsed_ms": 10001}, False),
            ({"minority_task_count_before_retry": 1}, False),
            ({"original_receipts_replayed": 1}, False),
            ({"created_events": 4}, False),
        ]:
            with self.subTest(change=change):
                path.write_text(json.dumps({**report, "scylladb_quorum": {**quorum, **change}}), encoding="utf-8")
                result = self.verify("scylladb-quorum-recovery", path)
                self.assertEqual(result.returncode == 0, accepted, result.stderr)
                self.assertEqual(self.verify("scylladb-team", path).returncode, 0)

    def test_scylladb_tenant_heads_requires_four_writers_and_observed_isolation(self):
        path = self.reports["scylladb-team"]
        report = json.loads(path.read_text(encoding="utf-8"))
        by_hub = [{"hub": hub, "attempted": 20, "acknowledged": 20, "p95_ms": 90} for hub in range(4)]
        split_visibility = [[True, False], [True, False], [False, True], [False, True]]
        shared_visibility = [[True, True]] * 4
        capacity = {
            "agents": 20, "hub_processes": 4, "expected": 80, "attempted": 80,
            "acknowledged": 80, "committed": 80, "replayed": 80, "faults": {},
            "p95_ms": 95, "gate_ms": 100, "by_hub": by_hub, "passed": False,
            "project_attempts_by_hub": [[20, 20, 0, 0], [0, 0, 20, 20]],
            "system": {"attempted": 80, "acknowledged": 80, "by_hub": by_hub, "p95_ms": 90},
            "service_samples": [{"hub": hub, "duration_ms": 90} for hub in range(4) for _ in range(20)],
            "coordinator_cas": {"observed_nodes": 3, "operations": 270, "reads": 90, "writes": 180},
        }
        for layout, visibility, change, accepted in [
            ("shared", shared_visibility, {}, True),
            ("split", split_visibility, {}, True),
            ("split", shared_visibility, {}, False),
            ("split", split_visibility, {"project_attempts_by_hub": [[40, 40]]}, False),
            ("split", split_visibility, {"service_samples": capacity["service_samples"][:-1]}, False),
            ("split", split_visibility, {"passed": True}, False),
        ]:
            with self.subTest(layout=layout, visibility=visibility, change=list(change)):
                evidence = {
                    **capacity, **change,
                    "diagnostic_tenant_heads": {"layout": layout, "project_visibility_by_hub": visibility},
                }
                path.write_text(json.dumps({**report, "write_capacity": evidence}), encoding="utf-8")
                result = self.verify("scylladb-tenant-heads", path)
                self.assertEqual(result.returncode == 0, accepted, result.stderr)
                self.assertNotEqual(self.verify("scylladb-capacity", path).returncode, 0)

    def test_rejects_scylladb_team_labels_without_verified_topology(self):
        path = self.reports["scylladb-team"]
        original = json.loads(path.read_text(encoding="utf-8"))
        invalid = {
            "engine": "postgres", "engine_version": "2025.1.18",
            "write_data_center": "", "development": True,
            "reported_members": 2, "reported_racks": 1, "replication_factor": 1,
            "tls_verified": False, "schema_agreement": False,
            "keyspace_replication_verified": False,
        }
        for field, value in invalid.items():
            with self.subTest(field=field):
                topology = {**original["storage_topology"], field: value}
                path.write_text(json.dumps({**original, "storage_topology": topology}), encoding="utf-8")
                for args in [(self.root,), ("scylladb-team", path)]:
                    result = self.verify(*args)
                    self.assertNotEqual(result.returncode, 0, result.stdout)
                    self.assertIn("Invalid storage contract report for scylladb-team", result.stderr)

    def test_rejects_mongodb_labels_without_observed_topology_and_fault_evidence(self):
        for profile, field, value in [
            ("mongodb", "storage_topology.reported_data_members", 2),
            ("mongodb", "storage_topology.max_wire_version", 21),
            ("mongodb", "storage_topology.reported_arbiters", 1),
            ("mongodb", "storage_topology.tls_verified", False),
            ("mongodb", "storage_topology.snapshot_read", False),
            ("mongodb", "mongodb_fault.replacement_primary", 0),
            ("mongodb", "mongodb_fault.stopped_primary", 3),
            ("mongodb-auth-quorum", "mongodb_fault.quorum", None),
            ("mongodb-auth-quorum", "mongodb_fault.quorum.rejected_http_status", 200),
            ("mongodb-auth-quorum", "mongodb_fault.quorum.paused_member", 1),
            ("mongodb-auth-quorum", "mongodb_fault.quorum.rejected_probe_exit", 0),
            ("mongodb-auth-quorum", "mongodb_fault.quorum.rejected_elapsed_ms", 8001),
            ("mongodb-auth-quorum", "mongodb_fault.quorum.rejected_code", "INTERNAL"),
            ("mongodb-auth-quorum", "mongodb_fault.quorum.replay_http_status", 503),
            ("mongodb-auth-quorum", "mongodb_fault.quorum.recovered_project_count", 2),
            ("mongodb-auth-quorum", "mongodb_fault.quorum.hub_read_recovery", None),
            ("mongodb-auth-quorum", "mongodb_fault.quorum.hub_read_recovery",
             [{"hub": 0, "unavailable_responses": 1, "recovery_ms": 100}] * 2),
            ("mongodb-auth-quorum", "mongodb_fault.quorum.hub_read_recovery",
             [{"hub": 0, "unavailable_responses": 1, "recovery_ms": 100},
              {"hub": 1, "unavailable_responses": 4, "recovery_ms": 15001}]),
            ("mongodb-auth-quorum", "mongodb_fault.quorum.rejected_probes", ["wrong SCRAM password"] * 6),
        ]:
            with self.subTest(profile=profile, field=field, value=value):
                path = self.reports[profile]
                original = path.read_text(encoding="utf-8")
                report = json.loads(original)
                target = report
                keys = field.split(".")
                for key in keys[:-1]:
                    target = target[key]
                target[keys[-1]] = value
                path.write_text(json.dumps(report), encoding="utf-8")
                for args in [(self.root,), (profile, path)]:
                    result = self.verify(*args)
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn(f"Invalid storage contract report for {profile}", result.stderr)
                path.write_text(original, encoding="utf-8")

    def test_mongodb_ssh_profiles_check_observed_placement_and_keep_loopback_separate(self):
        path = self.reports["mongodb-auth-quorum"]
        loopback = json.loads(path.read_text(encoding="utf-8"))
        for count, labels in [(2, ["A", "B", "B"]), (3, ["A", "B", "C"])]:
            profile = f"mongodb-auth-quorum-ssh-{count}-hosts"
            topology = f"mongodb-three-member-{count}-host-ssh-x509-scram-after-quorum-recovery"
            platforms = ["Darwin arm64", "Linux x86_64", "Linux x86_64" if count == 2 else "Linux aarch64"]
            version = loopback["storage"]["engine_version"]
            fault = {
                **loopback["mongodb_fault"],
                "member_hosts": labels, "hub_hosts": ["A", "A"],
                "host_fingerprints": {label: label.lower() * 64 for label in set(labels)},
                "interhost_transport": "ssh-loopback-and-mongodb-tls",
                "member_platforms": platforms, "mongod_version": version,
            }
            for case, overrides, accepted in [
                ("measured placement", {}, True),
                ("mismatched version", {"member_platforms": platforms, "mongod_version": "8.0.0"}, False),
                ("missing version", {"mongod_version": None}, False),
                ("missing member platforms", {"member_platforms": None}, False),
                ("invalid platform", {"member_platforms": ["Darwin arm64", "invalid", "Linux x86_64"], "mongod_version": version}, False),
                ("same-host platforms disagree", {"member_platforms": ["Darwin arm64", "Linux x86_64", "Linux aarch64"], "mongod_version": version}, count == 3),
                ("labels without identities", {"host_fingerprints": None}, False),
                ("shared identity", {"host_fingerprints": {label: "a" * 64 for label in set(labels)}}, False),
                ("unhashed identity", {"host_fingerprints": {**fault["host_fingerprints"], "B": "fixture-b"}}, False),
                ("unobserved host", {"host_fingerprints": {**fault["host_fingerprints"], "D": "d" * 64}}, False),
                ("unexpected placement", {"member_hosts": ["A", "A", "A"]}, False),
                ("unexpected Hub placement", {"hub_hosts": ["A", "B"]}, False),
                ("missing quorum check", {"quorum": None}, False),
                ("wrong failed host", {"stopped_primary": 2}, False),
                ("different link type", {"interhost_transport": "direct-lan"}, False),
            ]:
                with self.subTest(profile=profile, case=case):
                    report = {**loopback, "topology": topology, "mongodb_fault": {**fault, **overrides}}
                    path.write_text(json.dumps(report), encoding="utf-8")
                    result = self.verify(profile, path)
                    self.assertEqual(result.returncode == 0, accepted, result.stderr)
                    report["topology"] = loopback["topology"]
                    path.write_text(json.dumps(report), encoding="utf-8")
                    self.assertNotEqual(self.verify("mongodb-auth-quorum", path).returncode, 0)
        path.write_text(json.dumps(loopback), encoding="utf-8")
        self.assertNotEqual(self.verify("mongodb-auth-quorum-ssh-2-hosts", path).returncode, 0)

    def test_mongodb_quorum_requires_replication_on_all_three_restored_members(self):
        profile = "mongodb-auth-quorum"
        path = self.reports[profile]
        original = path.read_text(encoding="utf-8")
        for stage, mutation in [
            ("before_retry", lambda evidence: evidence.update(read_concern="majority")),
            ("before_retry", lambda evidence: evidence["members"][1].update(projects=1)),
            ("before_retry", lambda evidence: evidence["members"][1].update(receipts=1)),
            ("after_replay", lambda evidence: evidence.update(read_concern="local")),
            ("after_replay", lambda evidence: evidence["members"].pop()),
            ("after_replay", lambda evidence: evidence["members"][2].update(member=1)),
            ("after_replay", lambda evidence: evidence["members"][0].update(receipts=0)),
            ("after_replay", lambda evidence: evidence["members"][1].update(creation_events=2)),
        ]:
            with self.subTest(stage=stage):
                report = json.loads(original)
                mutation(report["mongodb_fault"]["quorum"]["member_replication"][stage])
                path.write_text(json.dumps(report), encoding="utf-8")
                result = self.verify(profile, path)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(f"Invalid storage contract report for {profile}", result.stderr)

    def test_mongodb_authenticated_capacity_binds_contract_and_service_samples(self):
        verify_capacity = PostgresCapacityGateTests.verify
        contract = json.loads(self.reports["mongodb-auth-quorum"].read_text(encoding="utf-8"))
        report = PostgresCapacityGateTests.capacity_report()
        journal = {"member_intervals_ms": [100, 100, 100], "majority_journal_default": True}
        report.update(
            engine="mongodb", engine_version=contract["storage"]["engine_version"],
            schema_version=contract["storage"]["schema_version"], binary_sha256=contract["binary_sha256"],
            topology=contract["topology"] + "-capacity", storage_topology=deepcopy(contract["storage_topology"]),
            mongodb_fault=deepcopy(contract["mongodb_fault"]), mongodb_auth_contract=contract,
            mongodb_journal={"before_primary_loss": journal, "after_quorum_recovery": deepcopy(journal),
                             "after_election": {**journal, "member_intervals_ms": [None, 100, 100]}},
            mongodb_write_counters={"transactions_committed": 500, "transactions_aborted": 6,
                                    "write_conflicts": 6, "client_bulk_write_commands": 700},
        )
        valid = verify_capacity(report, mode="--mongodb-auth-local")
        self.assertEqual(valid.returncode, 0, valid.stderr)
        self.assertNotEqual(verify_capacity(report, mode="--mongodb-auth-quorum-ssh-3-hosts").returncode, 0)
        changed = deepcopy(report)
        changed["topology"] = "mongodb-two-hub-processes-one-host-three-member-tls-after-primary-loss"
        self.assertNotEqual(verify_capacity(changed, mongodb_local=True).returncode, 0)

        for path, value, expected in [
            (("mongodb_auth_contract", "passed"), 6, "authenticated storage contract"),
            (("mongodb_auth_contract", "binary_sha256"), "9" * 64, "must match the authenticated fixture"),
            (("mongodb_fault", "replacement_primary"), 2, "must match the authenticated fixture"),
            (("mongodb_journal", "after_quorum_recovery", "member_intervals_ms", 0), None, "restored journal settings"),
            (("writes", "service_samples"), [], "Raw service-side samples"),
        ]:
            with self.subTest(path=path):
                changed = deepcopy(report)
                target = changed
                for key in path[:-1]:
                    target = target[key]
                target[path[-1]] = value
                result = verify_capacity(changed, mode="--mongodb-auth-local", functional_only=True)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(expected, result.stderr)

        for count, hosts in ((2, ["A", "B", "B"]), (3, ["A", "B", "C"])):
            with self.subTest(physical_hosts=count):
                changed = deepcopy(report)
                contract = changed["mongodb_auth_contract"]
                contract["topology"] = f"mongodb-three-member-{count}-host-ssh-x509-scram-after-quorum-recovery"
                contract["mongodb_fault"].update(
                    member_hosts=hosts, hub_hosts=["A", "A"], member_platforms=["Linux x86_64"] * 3,
                    interhost_transport="ssh-loopback-and-mongodb-tls", mongod_version="8.0.32",
                    host_fingerprints={host: host.lower() * 64 for host in sorted(set(hosts))},
                )
                changed["topology"] = contract["topology"] + "-capacity"
                changed["mongodb_fault"] = deepcopy(contract["mongodb_fault"])
                result = verify_capacity(changed, mode=f"--mongodb-auth-quorum-ssh-{count}-hosts")
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertNotEqual(verify_capacity(changed, mode="--mongodb-auth-local").returncode, 0)

    def test_rejects_mongodb_auth_quorum_from_different_build_or_same_fixture(self):
        path = self.reports["mongodb-auth-quorum"]
        original = path.read_text(encoding="utf-8")
        for key, value in [("binary_sha256", "d" * 64), ("fixture", "b12ca71234ab")]:
            with self.subTest(key=key):
                path.write_text(json.dumps({**json.loads(original), key: value}), encoding="utf-8")
                result = self.verify(self.root)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("require one build and distinct fixtures", result.stderr)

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


class PostgresCapacityGateTests(unittest.TestCase):
    @staticmethod
    def capacity_report():
        def writes(total, latency):
            return {
                "attempted": total, "passed": total, "p95_ms": latency,
                "commands": {key: {"attempted": total // 4, "passed": total // 4, "p95_ms": latency}
                             for key in ("claim", "heartbeat", "snapshot", "handoff")},
            }

        def board(samples):
            return {
                "samples": samples, "p95_ms": max(samples), "first_render_done_cards": 12,
                "paging_verified": True, "full_search_verified": True,
            }

        return {
            "engine": "postgres", "engine_version": "16.15 (Homebrew)",
            "schema_version": len(list(HUB.glob(MIGRATIONS["postgres"]))),
            "binary_sha256": "a" * 64, "topology": "two-hub-hosts-ssh-forwarded",
            "peer_database_route": "direct-lan-tls",
            "nodes": [{"host_fingerprint": "a" * 64}, {"host_fingerprint": "b" * 64}],
            "peer_database_tls_evidence": {"tls": True, "protocols": ["TLSv1.3"]},
            "database_role": "mantis_runtime", "database_tls": "verify-full",
            "database_schema_mode": "audit", "database_synchronous_commit": "on",
            "fixture": {"tasks": 10000, "agents": 20, "operations_per_agent": 64,
                        "statuses": {"todo": 1680, "doing": 0, "review": 320, "done": 8000, "blocked": 0}},
            "writes": {**writes(1280, 85), "expected": 1280, "failures": [],
                       "by_instance": [writes(640, 70), writes(640, 95)],
                       "system": {**writes(1280, 75), "by_instance": [writes(640, 60), writes(640, 75)]},
                       "service_samples": [
                           {"instance": hub, "command": command, "duration_ms": latency,
                            **({"postgres_rules_digest": "a" * 64} if command == "heartbeat" else {})}
                           for hub, latency in enumerate((60, 75))
                           for command in ("claim", "heartbeat", "snapshot", "handoff")
                           for _ in range(160)
                       ]},
            "write_effects": {"verified_tasks": 320, "project_events":
                              {"task_claimed": 320, "snapshot_saved": 320, "task_handoff": 320}},
            "thresholds_ms": {"writeP95": 100, "boardP95": 500},
            "board": board([375, 410, 390, 400, 420]),
            "peer_board": board([390, 450, 460, 440, 490]),
        }

    @staticmethod
    def verify(*reports, functional_only=False, mongodb_local=False, postgres_docker=False, mode=None, expected_digest=""):
        script = SCRIPT.with_name("verify-mantis-postgres-capacity.sh")
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "capacity.json"
            path.write_text("\n".join(map(json.dumps, reports)), encoding="utf-8")
            args = [mode] if mode else ["--mongodb-local"] if mongodb_local else ["--postgres-docker"] if postgres_docker else []
            if functional_only:
                args.append("--functional-only")
            return subprocess.run(["bash", str(script), *args, str(path)], capture_output=True, text=True, timeout=10,
                                  env={**os.environ, "MANTIS_EXPECTED_BINARY_SHA256": expected_digest})

    def test_capacity_verifies_the_selected_binary_in_both_verdicts(self):
        report = self.capacity_report()
        for functional_only in (False, True):
            with self.subTest(functional_only=functional_only):
                match = self.verify(report, functional_only=functional_only, expected_digest="a" * 64)
                self.assertEqual(match.returncode, 0, match.stderr)
                stale = self.verify(report, functional_only=functional_only, expected_digest="b" * 64)
                self.assertNotEqual(stale.returncode, 0)
                self.assertIn("expected Hub binary", stale.stderr)
                malformed = self.verify(report, functional_only=functional_only, expected_digest="invalid")
                self.assertEqual(malformed.returncode, 2)

    def test_direct_capacity_checks_per_hub_and_committed_events(self):
        report = self.capacity_report()
        result = self.verify(report)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotEqual(self.verify(report, report).returncode, 0)
        for path, value, expected in [
            (("nodes", 1, "host_fingerprint"), "a" * 64, "Distinct Hub hosts"),
            (("peer_database_route",), "ssh-tunnel-tls", "direct LAN TLS"),
            (("peer_database_tls_evidence", "tls"), False, "direct LAN TLS"),
            (("database_synchronous_commit",), "off", "synchronous commit"),
            (("writes", "system", "by_instance", 1, "p95_ms"), 100, "Both Hub service-side write p95"),
            (("writes", "system", "p95_ms"), 100, "Combined service-side write p95"),
            (("writes", "system"), None, "Complete service-side write samples"),
            (("writes", "service_samples", 0, "instance"), 2, "Raw service-side samples"),
            (("writes", "service_samples", 0, "command"), "heartbeat", "Raw service-side samples"),
            (("writes", "system", "commands", "claim", "p95_ms"), 74, "Raw service-side samples"),
            (("writes", "system", "by_instance", 1, "commands", "handoff", "p95_ms"), 74, "Raw service-side samples"),
            (("writes", "by_instance", 1, "commands", "claim", "passed"), 159, "all successful writes"),
            (("write_effects", "project_events", "snapshot_saved"), 319, "all committed task events"),
            (("peer_board",), None, "Both Hub boards"),
            (("peer_board", "samples", 4), 500, "measured first renders"),
            (("peer_board", "full_search_verified"), False, "full search"),
            (("thresholds_ms", "writeP95"), 101, "latency thresholds"),
            (("schema_version",), 1, "migration level"),
        ]:
            with self.subTest(path=path, value=value):
                altered = self.capacity_report()
                current = altered
                for key in path[:-1]:
                    current = current[key]
                current[path[-1]] = value
                result = self.verify(altered)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(expected, result.stderr)

    def test_direct_capacity_does_not_gate_client_write_latency(self):
        report = self.capacity_report()
        report["writes"]["p95_ms"] = 530
        report["writes"]["by_instance"][1]["p95_ms"] = 600
        result = self.verify(report)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_postgres_three_host_capacity_requires_a_separate_database_and_both_tls_routes(self):
        report = dict(self.capacity_report(), topology="three-hosts-postgres-two-hubs-direct-tls",
                      database_host_fingerprint="c" * 64,
                      first_database_tls_evidence={"tls": True, "protocols": ["TLSv1.3"]})
        mode = "--postgres-three-hosts"
        result = self.verify(report, mode=mode)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotEqual(self.verify(report).returncode, 0)
        for mutation in ({"database_host_fingerprint": report["nodes"][0]["host_fingerprint"]},
                         {"first_database_tls_evidence": None}, {"topology": "two-hub-hosts-ssh-forwarded"}):
            with self.subTest(mutation=mutation):
                self.assertNotEqual(self.verify({**report, **mutation}, mode=mode).returncode, 0)

    def test_postgres_heartbeat_intervals_require_both_hubs_and_fit_the_phases(self):
        report = self.capacity_report()
        heartbeats = [sample for sample in report["writes"]["service_samples"] if sample["command"] == "heartbeat"]
        for sample in heartbeats:
            sample["postgres_heartbeat"] = {
                "auth_ms": 3, "lease_ms": 22, "rules_ms": 30, "lease_lock_ms": 1, "rules_lock_ms": 5,
                "rule_serialization_conflicts": 0, "rules_error": "",
            }
        valid = self.verify(report)
        self.assertEqual(valid.returncode, 0, valid.stderr)
        first = heartbeats[0]
        first["postgres_heartbeat"]["lease_lock_ms"] = 30
        invalid = self.verify(report)
        self.assertNotEqual(invalid.returncode, 0)
        self.assertIn("heartbeat phase measurements", invalid.stderr)
        first["postgres_heartbeat"].update(lease_lock_ms=1, rules_lock_ms=None, rules_error="INTERNAL", rule_serialization_conflicts=3)
        rejected = self.verify(report)
        self.assertNotEqual(rejected.returncode, 0)
        self.assertIn("rule digest evidence", rejected.stderr)
        partial = self.verify(report, functional_only=True)
        self.assertEqual(partial.returncode, 0, partial.stderr)
        del first["postgres_heartbeat"]
        self.assertNotEqual(self.verify(report).returncode, 0)

    def test_postgres_capacity_requires_rule_digests_without_profiling(self):
        report = self.capacity_report()
        heartbeat = next(row for row in report["writes"]["service_samples"] if row["command"] == "heartbeat")
        for value in (None, "", "invalid"):
            with self.subTest(value=value):
                heartbeat["postgres_rules_digest"] = value
                result = self.verify(report)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("rule digest evidence", result.stderr)

    def test_postgres_pool_timing_requires_a_measurement_for_every_write(self):
        report = self.capacity_report()
        report["diagnostic_postgres_pool_timing"] = True
        samples = report["writes"]["service_samples"]
        for row in samples:
            row["postgres_pool_acquire"] = {"duration_ms": 4.0, "acquisitions": 2}
        valid = self.verify(report)
        self.assertEqual(valid.returncode, 0, valid.stderr)
        for change in (
            None,
            {"duration_ms": -1, "acquisitions": 2},
            {"duration_ms": 2, "acquisitions": 0},
            {"duration_ms": 2, "acquisitions": 0.5},
        ):
            with self.subTest(change=change):
                samples[-1]["postgres_pool_acquire"] = change
                invalid = self.verify(report)
                self.assertNotEqual(invalid.returncode, 0)
                self.assertIn("pool acquisition timing", invalid.stderr)
        samples[-1]["postgres_pool_acquire"] = samples[0]["postgres_pool_acquire"]
        del report["diagnostic_postgres_pool_timing"]
        invalid = self.verify(report)
        self.assertNotEqual(invalid.returncode, 0)
        self.assertIn("pool acquisition timing", invalid.stderr)

    def test_postgres_claim_timing_checks_both_hubs_and_atomic_write_intervals(self):
        report = self.capacity_report()
        claims = [row for row in report["writes"]["service_samples"] if row["command"] == "claim"]
        for row in claims:
            row["postgres_claim"] = {
                "auth_ms": 2, "transaction_ms": 42, "detail_ms": 8,
                "mutation_ms": 27, "receipt_commit_ms": 7, "project_lock_ms": 25,
            }
        valid = self.verify(report)
        self.assertEqual(valid.returncode, 0, valid.stderr)
        claims[0]["postgres_claim"]["project_lock_ms"] = 29
        invalid = self.verify(report)
        self.assertNotEqual(invalid.returncode, 0)
        self.assertIn("claim phase measurements", invalid.stderr)
        del claims[0]["postgres_claim"]
        self.assertNotEqual(self.verify(report).returncode, 0)

    def test_docker_database_delay_requires_real_samples_and_is_diagnostic_only(self):
        report = self.capacity_report()
        del report["nodes"]
        report.update(
            topology="two-hub-network-namespaces-one-host",
            peer_database_route="direct-docker-bridge-tls",
            docker_peer={"isolated_bridge": True, "container_id": "a" * 64, "network_id": "b" * 64,
                         "host_namespace": "net:[1000]", "peer_namespace": "net:[2000]"},
        )
        unshaped = self.verify(report, postgres_docker=True)
        self.assertEqual(unshaped.returncode, 0, unshaped.stderr)
        report["diagnostic_postgres_peer_delay"] = {
            "direction": "peer-to-postgres", "configured_delay_ms": 4, "matched_packets": 2048,
        }
        full_gate = self.verify(report, postgres_docker=True)
        self.assertNotEqual(full_gate.returncode, 0)
        self.assertIn("cannot satisfy the capacity gate", full_gate.stderr)
        diagnostic = self.verify(report, postgres_docker=True, functional_only=True)
        self.assertEqual(diagnostic.returncode, 0, diagnostic.stderr)
        self.assertNotEqual(self.verify(report, functional_only=True).returncode, 0)
        report["diagnostic_postgres_peer_delay"]["matched_packets"] = 0
        self.assertNotEqual(self.verify(report, postgres_docker=True, functional_only=True).returncode, 0)
        report["diagnostic_postgres_peer_delay"]["matched_packets"] = 2048
        report["writes"]["service_samples"].pop()
        incomplete = self.verify(report, postgres_docker=True, functional_only=True)
        self.assertNotEqual(incomplete.returncode, 0)
        self.assertIn("Raw service-side samples", incomplete.stderr)

    def test_mongodb_local_capacity_requires_observed_failover_and_durability(self):
        report = self.capacity_report()
        report.update(
            engine="mongodb",
            engine_version="8.0.32",
            schema_version=len(list(HUB.glob(MIGRATIONS["mongodb"]))),
            topology="mongodb-two-hub-processes-one-host-three-member-tls-after-primary-loss",
            storage_topology={"engine": "mongodb", "tls_verified": True, "snapshot_read": True,
                              "reported_data_members": 3, "reported_arbiters": 0, "max_wire_version": 25},
            mongodb_fault={"stopped_primary": 0, "replacement_primary": 2, "termination": "SIGKILL"},
            mongodb_journal={
                "before_primary_loss": {"member_intervals_ms": [5, 5, 5], "majority_journal_default": True},
                "after_election": {"member_intervals_ms": [None, 5, 5], "majority_journal_default": True},
            },
        )
        result = self.verify(report, mongodb_local=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotEqual(self.verify(report).returncode, 0)
        report["mongodb_journal"]["after_election"]["member_intervals_ms"][1] = 100
        self.assertNotEqual(self.verify(report, mongodb_local=True).returncode, 0)
        report["mongodb_journal"]["after_election"]["member_intervals_ms"][1] = 5
        report["mongodb_journal"]["after_election"]["majority_journal_default"] = False
        self.assertNotEqual(self.verify(report, mongodb_local=True, functional_only=True).returncode, 0)

    def test_direct_capacity_preserves_the_board_threshold(self):
        report = self.capacity_report()
        report["peer_board"]["samples"][-1] = 500
        report["peer_board"]["p95_ms"] = 500
        result = self.verify(report)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Both board p95 values must be below 500 ms", result.stderr)

    def test_direct_functional_verdict_is_independent_of_latency_targets(self):
        report = self.capacity_report()
        report["writes"]["p95_ms"] = 539.7
        report["writes"]["by_instance"][1]["p95_ms"] = 621.3
        report["peer_board"]["samples"][-1] = 5077
        report["peer_board"]["p95_ms"] = 5077
        functional = self.verify(report, functional_only=True)
        self.assertEqual(functional.returncode, 0, functional.stderr)
        self.assertIn("Capacity verdict requires the default mode", functional.stdout)
        self.assertNotEqual(self.verify(report).returncode, 0)

        report["write_effects"]["project_events"]["snapshot_saved"] = 319
        invalid = self.verify(report, functional_only=True)
        self.assertNotEqual(invalid.returncode, 0)
        self.assertIn("all committed task events", invalid.stderr)

    def test_direct_functional_verdict_requires_latencies_to_be_measured(self):
        report = self.capacity_report()
        del report["writes"]["by_instance"][1]["p95_ms"]
        result = self.verify(report, functional_only=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("write latency measurements are required", result.stderr)


if __name__ == "__main__":
    unittest.main()
