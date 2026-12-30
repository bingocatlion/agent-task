# SPDX-License-Identifier: GPL-3.0-only
from copy import deepcopy
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch


path = Path(__file__).with_name("normalize-mantis-windows-rf3-closure.py")
spec = importlib.util.spec_from_file_location("windows_rf3_closure", path)
closure = importlib.util.module_from_spec(spec)
spec.loader.exec_module(closure)


class WindowsClosureTests(unittest.TestCase):
    def setUp(self):
        self.owner = "mantis-rf3-aaaaaaaa-1-mongo"
        self.network = "e" * 64
        self.host = {
            "format": "mantis-windows-rf3-host-network-v1", "fixture_owner": self.owner,
            "windows_version": "10.0.19045", "engine": {"id": "test-engine", "os": "linux", "architecture": "x86_64"},
            "network": {"owner": self.owner, "id": self.network, "internal": True,
                        "owner_label": "mantis.acceptance.owner", "name": self.owner + "_rf3"},
            "storage": {"docker_data_vhdx": r"H:\Docker\disk\docker_data.vhdx", "drive": "H:", "media_type": "ssd",
                        "physical_media_type": "SSD", "physical_disk_match": "unique_id",
                        "configured_settings_file": "settings-store.json", "configured_locations": [{"path": r"H:\Docker"}]},
        }
        self.members = [{"container_id": str(number) * 64, "database_member_id": f"{number - 1}:mongo{number}:27017",
                         "volume": f"{self.owner}_data{number}"} for number in range(1, 4)]
        self.initial = {"members": self.members, "runner": {"container_id": "4" * 64}}

    def test_a_complete_failed_latency_comparison_can_proceed_to_diagnostic_recovery(self):
        measured = {"all_candidate_capacity_rounds_passed": False,
                    "capacity_evidence_status": "diagnostic_capacity_gate_failed"}
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            raw = root / "capacity" / "raw"
            raw.mkdir(parents=True)
            (root / "capacity" / "terminal.json").touch()
            for index in range(1, 5):
                for label in (f"round-{index}", f"round-{index}-warm"):
                    for name in ("capacity", "settlement"):
                        (raw / f"{label}.{name}.json").touch()
            inputs = [root / name for name in closure.INPUT_NAMES]
            for file, data in zip(inputs, (self.host, {}, {}, {})):
                file.write_text(json.dumps(data), encoding="utf-8")
            output = root / "closure"
            with patch.object(closure.capacity, "normalize", return_value=measured), \
                    patch.object(closure.recovery, "collect_recovery", side_effect=ValueError("original recovery is missing")) as collect:
                with self.assertRaisesRegex(ValueError, "The capacity gate failed"):
                    closure.normalize("mongodb", root, inputs, output)
                collect.assert_not_called()
                with self.assertRaisesRegex(ValueError, "original recovery is missing"):
                    closure.normalize("mongodb", root, inputs, output, allow_failed_capacity=True)
                collect.assert_called_once()
            self.assertFalse(output.exists())

    def test_host_capture_is_owned_internal_and_matches_the_configured_ssd(self):
        closure.check_host(self.host, self.owner, "mongodb")
        for field, patch, error in (
            ("network", {"owner": "foreign"}, "original owned internal network"),
            ("network", {"internal": False}, "original owned internal network"),
            ("engine", {"os": "windows"}, "Linux amd64"),
            ("storage", {"configured_locations": [{"path": r"I:\Docker"}]}, "SSD binding"),
        ):
            with self.subTest(patch=patch), self.assertRaisesRegex(ValueError, error):
                host = deepcopy(self.host)
                host[field].update(patch)
                closure.check_host(host, self.owner, "mongodb")

    def test_mongodb_requires_live_authentication_durability_and_matching_members(self):
        bootstrap = {
            "format": "mantis-windows-rf3-mongodb-bootstrap-v1", "fixture_owner": self.owner, "tls_mode": "requireTLS",
            "unauthenticated_read_code": 13, "authenticated_app_role": {"role": "readWrite", "db": "mantis_execution"},
            "majority_journal": True, "majority_vote_count": 2, "healthy_data_members": 3,
            "members": [{"member_id": member["database_member_id"], "host": member["database_member_id"].split(":", 1)[1],
                         "votes": 1, "arbiter_only": False} for member in self.members],
        }
        closure.check_bootstrap("mongodb", self.owner, self.initial, bootstrap, None)
        historical = {"accounts_created": True, "majority_journal": True, "replica_size": 3}
        with self.assertRaisesRegex(ValueError, "requires a live read-only bootstrap capture"):
            closure.check_bootstrap("mongodb", self.owner, self.initial, historical, None)
        for patch in ({"tls_mode": "preferTLS"}, {"unauthenticated_read_code": 0}, {"majority_journal": False},
                      {"authenticated_app_role": {"role": "root", "db": "admin"}}):
            with self.subTest(patch=patch), self.assertRaisesRegex(ValueError, "did not prove authenticated TLS"):
                closure.check_bootstrap("mongodb", self.owner, self.initial, {**bootstrap, **patch}, None)
        bootstrap["members"][0]["member_id"] = "9:mongo1:27017"
        with self.assertRaisesRegex(ValueError, "membership differs"):
            closure.check_bootstrap("mongodb", self.owner, self.initial, bootstrap, None)

    def test_cleanup_binds_exact_owner_engine_members_runtime_and_originals(self):
        sha = "a" * 64
        original = {"cleanup.json": "b" * 64}
        inputs = {key: "b" * 64 for key in ("fixture-owner", "compose.json", "runtime-compose.json",
                                             "control.tar.zst", "candidate.tar.zst", "cleanup.json")}
        empty = {"containers": [], "volumes": [], "networks": []}
        common = {"backend": "mongodb", "fixture_owner": self.owner, "docker_engine_id": "test-engine",
                  "inputs_sha256": inputs, "unproven_observed_mounts": []}
        plan = {**common, "format": "mantis-windows-rf3-docker-cleanup-plan-v1",
                "network": {"id": self.network, "name": self.owner + "_rf3", "internal": True},
                "database": [{**member, "preserved_other_volumes": []} for member in self.members],
                "runtime": {"service": "runtime", "container_id": "4" * 64, "volume": self.owner + "_runtime",
                            "preserved_other_volumes": []}}
        raw = {**common, "format": "mantis-windows-rf3-docker-cleanup-raw-v1", "plan_sha256": sha,
               "removed_network_id": self.network, "removed_containers": [member["container_id"] for member in self.members],
               "removed_volumes": [member["volume"] for member in self.members], "checked_absent": True,
               "runtime_cleanup": {"removed_container_id": "4" * 64, "removed_volume": self.owner + "_runtime",
                                   "checked_absent": True}, "after_inventory": empty, "after_owner_inventory": empty}
        closure.check_cleanup("mongodb", self.host, self.initial, plan, raw, sha, original)
        for patch, error in (
            ({"docker_engine_id": "other-engine"}, "original owner and engine"),
            ({"fixture_owner": "other-owner"}, "original owner and engine"),
            ({"removed_network_id": "f" * 64}, "original internal network"),
            ({"removed_volumes": ["different"]}, "original three member containers and volumes"),
            ({"runtime_cleanup": {**raw["runtime_cleanup"], "checked_absent": False}}, "original runtime absence"),
            ({"unproven_observed_mounts": [{"name": "anonymous"}]}, "unproven mounts"),
            ({"after_owner_inventory": {**empty, "volumes": [self.owner + "_runtime"]}}, "unproven mounts"),
            ({"inputs_sha256": {**inputs, "cleanup.json": "c" * 64}}, "same raw evidence"),
        ):
            with self.subTest(patch=patch), self.assertRaisesRegex(ValueError, error):
                closure.check_cleanup("mongodb", self.host, self.initial, plan, {**raw, **patch}, sha, original)
        plan["runtime"]["preserved_other_volumes"] = [{"name": "anonymous"}]
        with self.assertRaisesRegex(ValueError, "unproven mounts"):
            closure.check_cleanup("mongodb", self.host, self.initial, plan, raw, sha, original)


if __name__ == "__main__":
    unittest.main()
