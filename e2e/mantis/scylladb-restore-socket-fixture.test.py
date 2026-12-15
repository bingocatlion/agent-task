# SPDX-License-Identifier: GPL-3.0-only

import copy
import json
import os
from pathlib import Path
import runpy
import subprocess
import unittest
from unittest import mock


fixture = runpy.run_path(str(Path(__file__).with_name("scylladb-restore-socket-fixture.py")))
Fixture, Refusal = fixture["Fixture"], fixture["Refusal"]


def runtime_plan_grants():
    return {service + "Grants": {"selectKeyspace": fixture["KEYSPACE"],
                                 "modifyTables": sorted("mantis_execution_" + name for name in fixture["RUNTIME_TABLES"][role])}
            for service, role in (("api", fixture["CUTOVER_API"]), ("worker", fixture["CUTOVER_WORKER"]))}


class TestFixtureAdmission(unittest.TestCase):
    def setUp(self):
        self.controller = object.__new__(Fixture)
        self.controller.name = "mantis-scylla-restore-socket-example"
        self.controller.volume = "owned-data"
        self.controller.network = "owned-edge"
        self.controller.port = 19042
        self.controller.root = Path("/tmp/mantis-scylla-restore-socket.example")
        self.controller.tls = self.controller.root / "tls"
        self.controller.state = {"nonce": "a" * 32, "image": "sha256:" + "b" * 64, "network": "c" * 64}

    def test_accepts_only_exact_resource_absence_from_docker(self):
        self.controller.docker = mock.Mock()
        for kind, detail in (
            ("container", "No such container: owned"),
            ("volume", "get owned: no such volume"),
            ("network", "network owned not found"),
        ):
            with self.subTest(kind=kind):
                self.controller.docker.return_value = subprocess.CompletedProcess(
                    [], 1, "[]", "Error response from daemon: " + detail,
                )
                self.assertIsNone(self.controller.inspect(kind, "owned", missing=True))
                with self.assertRaises(Refusal):
                    self.controller.inspect(kind, "different", missing=True)
                with self.assertRaises(Refusal):
                    self.controller.inspect(kind, "owned")
        self.controller.docker.return_value = subprocess.CompletedProcess(
            [], 1, "", "Cannot connect to the Docker daemon",
        )
        with self.assertRaises(Refusal):
            self.controller.inspect("network", "owned", missing=True)

    def test_socket_admission_requires_exact_labels_volume_and_network(self):
        inherited = {"org.opencontainers.image.version": "2025.1.17",
                     **{f"vendor.metadata.{i}": str(i) for i in range(23)}}
        self.controller.state["image_labels"] = inherited
        item = {
            "Name": "/" + self.controller.name,
            "Image": self.controller.state["image"],
            "Config": {"Labels": {**inherited, **self.controller.labels()}, "Entrypoint": ["/usr/bin/scylla"],
                       "Cmd": fixture["SCYLLA"], "User": fixture["CONTAINER_USER"]},
            "HostConfig": {"Privileged": False, "SecurityOpt": ["no-new-privileges"], "IpcMode": "private",
                           "RestartPolicy": {"Name": "no"}, "NetworkMode": "none"},
            "NetworkSettings": {"Networks": {"none": {}}, "Ports": {"9042/tcp": None}},
            "State": {"Running": True},
            "Mounts": [
                {"Destination": fixture["DATA"], "Type": "volume", "Name": self.controller.volume, "RW": True},
                {"Destination": fixture["TLS"], "Type": "bind", "Source": str(self.controller.tls), "RW": False},
                {"Destination": fixture["SETTINGS"], "Type": "bind", "Source": str(self.controller.root / "socket.yaml"), "RW": False},
            ],
        }
        self.controller.owned_container(item, "socket")
        for label, path, value in (
            ("changed image label", ("Config", "Labels", "org.opencontainers.image.version"), "other"),
            ("missing image labels", ("Config", "Labels"), self.controller.labels()),
            ("wrong owner", ("Config", "Labels", "mantis.test"), "another-fixture"),
            ("wrong nonce", ("Config", "Labels", "mantis.restore.socket-fixture"), "0" * 32),
            ("extra label", ("Config", "Labels", "foreign.owner"), "external"),
            ("wrong container user", ("Config", "User"), "scylla:scylla"),
            ("wrong volume", ("Mounts", 0, "Name"), "different-data"),
            ("wrong network", ("HostConfig", "NetworkMode"), "bridge"),
            ("published socket phase", ("NetworkSettings", "Ports", "9042/tcp"), [{"HostIp": "127.0.0.1", "HostPort": "19042"}]),
        ):
            with self.subTest(label=label):
                changed = copy.deepcopy(item)
                target = changed
                for part in path[:-1]:
                    target = target[part]
                target[path[-1]] = value
                with self.assertRaises(Refusal):
                    self.controller.owned_container(changed, "socket")

    def test_image_labels_cannot_claim_ownership_or_extend_network_and_volume_labels(self):
        for key, value in self.controller.labels().items():
            with self.subTest(key=key), self.assertRaisesRegex(Refusal, "conflict"):
                self.controller.container_labels({key: value})
        with self.assertRaisesRegex(Refusal, "exact fixture ownership"):
            self.controller.check_labels({**self.controller.labels(), "vendor.version": "2025.1.17"})

    def test_volume_must_keep_its_creation_identity_and_exclusive_holder(self):
        metadata = {"Name": self.controller.volume, "Driver": "local", "Scope": "local", "Options": None,
                    "CreatedAt": "creation time", "Mountpoint": "/var/lib/docker/volumes/owned-data/_data",
                    "Labels": self.controller.labels()}
        self.controller.inspect = mock.Mock(return_value=metadata)
        self.controller.checked = mock.Mock(return_value="")
        self.controller.state["volume"] = self.controller.owned_volume(set())
        self.controller.checked.return_value = "d" * 64
        with self.assertRaisesRegex(Refusal, "different container attachment"):
            self.controller.owned_volume(set())
        metadata["CreatedAt"] = "replacement creation time"
        with self.assertRaisesRegex(Refusal, "data volume changed"):
            self.controller.owned_volume({"d" * 64})

    def test_role_inventory_rejects_the_retired_worker_and_any_added_login(self):
        closed = {"cassandra": (True, False), "fixture_stage": (False, False)}
        rows = " role | super | login  | options\n-------+-------+--------+--------\n"
        rows += " cassandra | True | False | {}\n fixture_stage | False | False | {}\n"
        self.controller.cql = mock.Mock(return_value=rows)
        self.controller.roles(closed)
        self.controller.cql.return_value = rows + " fixture_scylla_handoff_worker | False | True | {}\n"
        with self.assertRaisesRegex(Refusal, "exact permitted fixture roles"):
            self.controller.roles(closed)
        self.controller.cql.return_value = rows.replace("fixture_stage | False | False", "fixture_stage | False | True")
        with self.assertRaisesRegex(Refusal, "exact permitted fixture roles"):
            self.controller.roles(closed)

    def test_bootstrap_requires_an_explicit_empty_role_inventory(self):
        self.controller.cql = mock.Mock(return_value="\n(0 rows)\n")
        self.controller.roles({})
        self.controller.cql.return_value = ""
        with self.assertRaisesRegex(Refusal, "unexpected role inventory"):
            self.controller.roles({})
        self.controller.cql.return_value = "role | super | login\ncassandra | True | True\n"
        with self.assertRaisesRegex(Refusal, "exact permitted fixture roles"):
            self.controller.roles({})

    def test_initial_socket_readiness_requires_no_preexisting_admin(self):
        node = self.controller
        node.state.update(phase="bootstrap-pending", mode="socket", container="b" * 64)
        node.identity = mock.Mock(return_value="host")
        node.roles = mock.Mock()
        node.check_container = mock.Mock(side_effect=Refusal("stop after initial admission"))
        with self.assertRaisesRegex(Refusal, "stop after initial admission"):
            node.ready("socket")
        node.roles.assert_called_once_with({})

    def test_boot_timeout_reports_only_bounded_events_after_ownership_check(self):
        node = self.controller
        node.state.update(phase="bootstrap-pending", mode="socket", container="b" * 64)
        node.check_container = mock.Mock()
        private = "CREATE ROLE secret WITH PASSWORD='never-print-this'"
        node.docker = mock.Mock(side_effect=[
            subprocess.CompletedProcess([], 1, "", "Connection error: No such file " + private),
            subprocess.CompletedProcess([], 0, "", ""),
            subprocess.CompletedProcess([], 0, ("WARN " + private + "\n") * 300, "ERROR permission denied " + private),
        ])
        with mock.patch("time.monotonic", side_effect=[0, 41]), self.assertRaises(Refusal) as raised:
            node.ready("socket")
        message = str(raised.exception)
        node.check_container.assert_called_once_with("socket")
        self.assertIn("last failure: fixture CQL operation failed", message)
        self.assertIn("socket=present", message)
        self.assertIn("connection error", message)
        self.assertIn("permission denied", message)
        self.assertNotRegex(message.lower(), "never-print|create role|secret|password")
        self.assertLess(len(message), 1024)
        self.assertEqual(node.docker.call_args.args, ("container", "logs", "--tail", "24", node.state["container"]))

    def test_no_boot_diagnostics_after_provisioning_or_ownership_loss(self):
        node = self.controller
        node.state.update(phase="bootstrap-pending", mode="socket", container="b" * 64)
        node.identity = mock.Mock(side_effect=OSError("private payload"))
        node.docker = mock.Mock()
        node.check_container = mock.Mock(side_effect=Refusal("ownership changed"))
        with mock.patch("time.monotonic", return_value=0), self.assertRaisesRegex(Refusal, "ownership changed"):
            node.ready("socket")
        node.check_container.side_effect = None
        node.state["host_id"] = "host"
        with mock.patch("time.monotonic", side_effect=[0, 41]), self.assertRaises(Refusal) as raised:
            node.ready("socket")
        self.assertNotIn("private payload", str(raised.exception))
        node.docker.assert_not_called()

    def test_failed_role_write_leaves_product_stopped_and_control_isolated(self):
        self.controller.state.update(mode="product", phase="catalog")
        self.controller.ready = mock.Mock()
        self.controller.roles = mock.Mock()
        self.controller.release = mock.Mock()
        self.controller.check_container = mock.Mock()
        self.controller.record = mock.Mock(side_effect=lambda **fields: self.controller.state.update(fields))
        self.controller.stop = mock.Mock()
        self.controller.start = mock.Mock(side_effect=lambda mode: self.controller.state.update(mode=mode))
        self.controller.cql = mock.Mock(side_effect=Refusal("fixture CQL operation failed"))
        environment = {
            fixture["FIXTURE"] + "KEYSPACE": fixture["KEYSPACE"],
            fixture["FIXTURE"] + "ADMIN_USERNAME": fixture["ADMIN"],
            fixture["FIXTURE"] + "ADMIN_PASSWORD": "d" * 48,
            fixture["CONTROL"] + "AUDITOR_PASSWORD": "A" * 26,
            "MANTIS_EXECUTION_TEST_RESTORE_SCYLLA_AUDITOR": fixture["AUDITOR"],
            "MANTIS_EXECUTION_TEST_RESTORE_SCYLLA_RESTORER": fixture["RESTORER"],
            "MANTIS_EXECUTION_SCYLLADB_RETURN_RESTORER_PASSWORD": "B" * 26,
        }
        with mock.patch.dict(os.environ, environment, clear=True):
            with self.assertRaisesRegex(Refusal, "fixture CQL operation failed"):
                self.controller.transition("apply")
        self.controller.stop.assert_called_once_with("product")
        self.controller.start.assert_called_once_with("socket")
        self.controller.check_container.assert_called_once_with("socket")
        self.assertEqual(self.controller.state["phase"], "apply-pending")
        self.assertEqual(self.controller.state["mode"], "socket")

    def test_recommission_refuses_replays_and_interrupted_phases_before_admission(self):
        self.controller.ready = mock.Mock()
        for phase in ("recommission-catalog", "recommission-authorize", "recommission-verify", "recommission-worker-check",
                      "cutover-catalog", "cutover-authorize", "cutover-verify", "cutover-overgrant", "cutover-runtime"):
            for previous in (phase, phase + "-pending", "apply"):
                self.controller.state.update(mode="product", phase=previous)
                with self.subTest(phase=phase, previous=previous), self.assertRaisesRegex(Refusal, "out of order"):
                    self.controller.transition(phase)
        self.controller.ready.assert_not_called()

    def test_decision_grants_and_inheritance_exclude_restore_privileges(self):
        role = fixture["DECISION"]
        table = fixture["DECISION_TABLE"]
        grants = "role | resource | permission\n" + "".join(
            f"{role} | <table {fixture['KEYSPACE']}.{table}> | {action}\n" for action in ("MODIFY", "SELECT")
        )
        self.controller.cql = mock.Mock(return_value=grants)
        self.controller.exact_grants(role, (table,))
        self.controller.cql.return_value = grants + f"{role} | <table {fixture['KEYSPACE']}.{fixture['JOURNAL']}> | MODIFY\n"
        with self.assertRaisesRegex(Refusal, "exact table scopes"):
            self.controller.exact_grants(role, (table,))
        self.controller.cql.return_value = f"role | super | login\n{role} | False | True\n{fixture['RESTORER']} | False | False\n"
        with self.assertRaisesRegex(Refusal, "exact permitted fixture roles"):
            self.controller.roles({role: (False, True)}, of=role)

    def test_worker_grants_require_scoped_reads_and_bounded_writes(self):
        role, keyspace = fixture["WORKER"], fixture["KEYSPACE"]
        tables = fixture["WORKER_TABLES"]
        self.assertEqual(len(set(tables)), 11)
        self.assertIn("mantis_execution_engine_instances", tables)
        header = "role | resource | permission\n"
        read = f"{role} | <keyspace {keyspace}> | SELECT\n"
        writes = "".join(f"{role} | <table {keyspace}.{table}> | MODIFY\n" for table in tables)
        exact = header + read + writes
        self.controller.cql = mock.Mock(return_value=exact)
        self.controller.exact_grants(role)
        for output in (header + writes, exact.replace("SELECT", "MODIFY"), exact + read,
                       exact.replace("mantis_execution_engine_instances", fixture["DECISION_TABLE"]),
                       exact + f"{role} | <table {keyspace}.{fixture['JOURNAL']}> | MODIFY\n",
                       exact.replace(role, fixture["DECISION"], 1)):
            self.controller.cql.return_value = output
            with self.assertRaises(Refusal):
                self.controller.exact_grants(role)

    def test_recommission_evidence_pins_restore_and_terminal_decision(self):
        scopes = sorted(fixture["JOURNAL_SCOPES"])
        journal = f"scope | receipt\n{scopes[0]} | 0x7b7d\n{scopes[1]} | 0x7b7d\n"
        self.controller.state.update(restore_sha256=fixture["check_journal"](journal))
        self.controller.cql = mock.Mock(return_value=journal.replace("0x7b7d", "0x00"))
        with self.assertRaisesRegex(Refusal, "v27 journal changed"):
            self.controller.recommission_evidence("recommission-catalog")
        document = {"kind": "scylladb-mysql-worker-recommission-authorized",
                    "decisionRole": fixture["DECISION"], "runtimeWriterAuthorized": True,
                    "plan": {"nextWorkerRole": fixture["WORKER"]}}
        raw = json.dumps(document).encode()
        line = f"{fixture['DECISION_SCOPE']} | 0x{raw.hex()}\n"
        rows = "scope | receipt\n" + line
        self.controller.cql.side_effect = [journal, rows]
        self.assertEqual(self.controller.recommission_evidence("recommission-verify"), fixture["sha"](raw))
        self.controller.state.update(decision_sha256=fixture["sha"](raw))
        self.controller.cql.side_effect = [journal, rows]
        self.assertEqual(self.controller.recommission_evidence("recommission-worker-check"), fixture["sha"](raw))
        self.controller.cql.side_effect = [journal, rows.replace(raw.hex(), (raw + b" ").hex())]
        with self.assertRaisesRegex(Refusal, "v28 decision changed"):
            self.controller.recommission_evidence("recommission-worker-check")
        check = fixture["check_decision"]
        other = raw.replace(fixture["WORKER"].encode(), b"unapproved_worker")
        with self.assertRaisesRegex(Refusal, "planned Worker"):
            check(rows.replace(raw.hex(), other.hex()), committed=True)
        check("(0 rows)\n", committed=False)
        for output in ("", rows):
            with self.assertRaises(Refusal):
                check(output, committed=False)
        for output in ("(0 rows)", rows + line, rows.replace(fixture["DECISION_SCOPE"], "unknown"),
                       rows.replace(raw.hex(), b"{}".hex())):
            with self.assertRaises(Refusal):
                check(output, committed=True)

    def test_cutover_requires_sealed_install_and_one_bound_permanent_decision(self):
        release, previous = fixture["CUTOVER_RELEASE"], "c" * 64
        journal_id = "01234567-aaaa-bbbb-cccc-0123456789ab"
        plan = {"kind": "scylladb-mysql-cutover-plan", "version": 1, "verifiedDecisionSha256": previous,
                "keyspace": fixture["KEYSPACE"], "cutoverRelease": release, "apiRole": "fixture_scylla_cutover_api",
                "workerRole": "fixture_scylla_cutover_worker", "runtimeWriterAuthorized": False}
        plan.update(runtime_plan_grants())
        batch = fixture["report_digest"](plan)
        installed = {"kind": "scylladb-mysql-cutover-catalog", "version": 1, "verifiedPlanSha256": batch,
                     "release": release, "journalId": journal_id, "runtimeWriterAuthorized": False}
        decision = {"kind": "scylladb-mysql-runtime-cutover-authorized", "version": 1, "decisionRole": fixture["CUTOVER"],
                    "verifiedInstallSha256": fixture["report_digest"](installed), "installed": installed, "plan": plan,
                    "runtimeWriterAuthorized": True}
        raw = json.dumps(decision, separators=(",", ":")).encode()
        row = f"{fixture['CUTOVER_SCOPE']} | 0x{raw.hex()} | null\n"
        terminal = "scope | receipt | expires\n" + row
        ledger = f"filename | sha256 | state | batch_id\n{release['filename']} | {release['sha256']} | applied | {batch}\n"
        physical = f"id | comment | default_time_to_live\n{journal_id} | mantis-execution:mysql-runtime-cutover:v29 | 0\n"
        empty = "(0 rows)\n"
        self.controller.recommission_evidence = mock.Mock(return_value=previous)
        self.controller.cql = mock.Mock(side_effect=[empty, empty, empty])
        self.assertEqual(self.controller.cutover_evidence("cutover-catalog"), {})
        self.controller.cql.side_effect = [empty, ledger, physical, empty]
        pins = self.controller.cutover_evidence("cutover-authorize")
        self.assertEqual(pins, {"cutover_plan_sha256": batch, "cutover_journal_id": journal_id})
        self.controller.state.update(pins)
        self.controller.cql.side_effect = [empty, ledger, physical, terminal]
        result = self.controller.cutover_evidence("cutover-verify")
        self.assertEqual(result["cutover_sha256"], fixture["sha"](raw + b"\n"))
        self.controller.state.update(cutover_sha256="f" * 64)
        self.controller.cql.side_effect = [empty, ledger, physical, terminal]
        with self.assertRaisesRegex(Refusal, "authorization changed"):
            self.controller.cutover_evidence("cutover-runtime")
        self.controller.state.update(result)
        self.controller.cql.side_effect = [empty, ledger, physical, terminal]
        runtime = self.controller.cutover_evidence("cutover-runtime")
        self.assertEqual(runtime["runtime_tables"], fixture["runtime_tables"](plan))
        for phase, history, table, output in (
            ("cutover-catalog", ledger, physical, empty),
            ("cutover-authorize", ledger.replace("applied", "prepared"), physical, empty),
            ("cutover-authorize", ledger, physical.replace("| 0", "| 60"), empty),
            ("cutover-authorize", ledger, physical, terminal),
            ("cutover-verify", ledger, physical.replace("aaaa", "bbbb"), terminal),
            ("cutover-verify", ledger.replace(batch, "f" * 64), physical, terminal),
            ("cutover-verify", ledger, physical, empty),
            ("cutover-verify", ledger, physical, terminal + row),
            ("cutover-verify", ledger, physical, terminal.replace("null", "20")),
            ("cutover-verify", ledger, physical, terminal.replace(fixture["CUTOVER_SCOPE"], "unknown")),
            ("cutover-verify", ledger, physical, terminal.replace(raw.hex(), raw.replace(b"cutover_api", b"other_api").hex())),
            ("cutover-verify", ledger, physical, terminal.replace(raw.hex(), raw.replace(b"cutover_decision", b"other_role").hex())),
        ):
            self.controller.cql.side_effect = [empty, history, table, output]
            with self.subTest(phase=phase), self.assertRaises(Refusal):
                self.controller.cutover_evidence(phase)
        self.controller.cql.side_effect = ["instance_id\nlive\n"]
        with self.assertRaisesRegex(Refusal, "offline"):
            self.controller.cutover_evidence("cutover-catalog")
        self.controller.cql.side_effect = [empty, f"username\n{fixture['AUDITOR']}\n{fixture['WORKER']}\n"]
        with self.assertRaisesRegex(Refusal, "only auditor clients"):
            self.controller.cutover_evidence("cutover-catalog", (fixture["AUDITOR"], "fixture"))

    def test_cutover_runtime_rejects_grant_plan_and_readback_drift(self):
        plan = runtime_plan_grants()
        tables = fixture["runtime_tables"](plan)
        keyspace = fixture["KEYSPACE"]
        for field, role, count in (("apiGrants", fixture["CUTOVER_API"], 41),
                                   ("workerGrants", fixture["CUTOVER_WORKER"], 18)):
            writes = tables[role]
            self.assertEqual(len(set(writes)), count)
            for drift in ({"selectKeyspace": "other"}, {"modifyTables": writes[1:]},
                          {"modifyTables": writes + [writes[0]]}, {"modifyTables": writes + [fixture["CUTOVER_TABLE"]]},
                          {"modifyTables": [fixture["JOURNAL"], *writes[1:]]}):
                with self.assertRaises(Refusal):
                    fixture["runtime_tables"]({**plan, field: {**plan[field], **drift}})
            read = f"{role} | <keyspace {keyspace}> | SELECT\n"
            exact = "role | resource | permission\n" + read + "".join(
                f"{role} | <table {keyspace}.{table}> | MODIFY\n" for table in writes)
            self.controller.cql = mock.Mock(return_value=exact)
            self.controller.exact_grants(role, writes)
            for changed in (exact + read, exact.replace("SELECT", "MODIFY"), exact.replace(role, fixture["WORKER"], 1),
                            exact.replace(writes[0], fixture["CUTOVER_TABLE"]), exact.replace("MODIFY", "AUTHORIZE", 1)):
                self.controller.cql.return_value = changed
                with self.assertRaises(Refusal):
                    self.controller.exact_grants(role, writes)

    def test_cutover_role_transitions_remain_isolated_and_retire_every_writer(self):
        c = self.controller
        c.state.update(mode="product", phase="recommission-seal-work")
        c.ready = mock.Mock()
        c.roles = mock.Mock()
        c.release = mock.Mock()
        c.identity = mock.Mock()
        c.exact_grants = mock.Mock()
        c.check_container = mock.Mock()
        c.record = mock.Mock(side_effect=lambda **fields: c.state.update(fields))
        c.stop = mock.Mock()
        c.start = mock.Mock(side_effect=lambda mode: c.state.update(mode=mode))
        c.cutover_evidence = mock.Mock(return_value={})
        writes, denied = [], []
        def query(statement, *, credentials=None, allow_failure=False):
            if credentials is None:
                self.assertEqual(c.state["mode"], "socket")
                writes.append(statement)
            elif allow_failure:
                self.assertEqual(c.state["mode"], "product")
                denied.append(credentials[0])
                return True
            else:
                self.assertEqual(statement, "SELECT username FROM system.clients;")
                return f"username\n{fixture['AUDITOR']}\n"
        c.cql = query
        environment = {
            fixture["FIXTURE"] + "KEYSPACE": fixture["KEYSPACE"],
            fixture["FIXTURE"] + "ADMIN_USERNAME": fixture["ADMIN"],
            fixture["FIXTURE"] + "ADMIN_PASSWORD": "d" * 48,
            fixture["CONTROL"] + "AUDITOR_PASSWORD": "A" * 26,
            "MANTIS_EXECUTION_TEST_RESTORE_SCYLLA_AUDITOR": fixture["AUDITOR"],
            "MANTIS_EXECUTION_TEST_RESTORE_SCYLLA_RESTORER": fixture["RESTORER"],
            "MANTIS_EXECUTION_SCYLLADB_RETURN_RESTORER_PASSWORD": "B" * 26,
            fixture["WORKER_PASSWORD"]: "C" * 26,
        }
        role, table = fixture["CUTOVER"], fixture["CUTOVER_TABLE"]
        with mock.patch.dict(os.environ, environment, clear=True):
            c.transition("cutover-catalog")
            self.assertEqual(writes, [f"ALTER ROLE {fixture['WORKER']} WITH LOGIN=false;\nALTER ROLE {fixture['ADMIN']} WITH LOGIN=true;"])
            with self.assertRaisesRegex(Refusal, "missing or invalid"):
                c.transition("cutover-authorize")
            os.environ[fixture["CUTOVER_PASSWORD"]] = "C" * 26
            with self.assertRaisesRegex(Refusal, "independent"):
                c.transition("cutover-authorize")
            os.environ[fixture["CUTOVER_PASSWORD"]] = "D" * 26
            c.transition("cutover-authorize")
            self.assertTrue(writes[-1].startswith(f"ALTER ROLE {fixture['ADMIN']} WITH LOGIN=false;\nCREATE ROLE {role} "))
            self.assertEqual(writes[-1].splitlines()[2:], [f"GRANT {perm} ON TABLE {fixture['KEYSPACE']}.{table} TO {role};"
                                                          for perm in ("SELECT", "MODIFY")])
            c.exact_grants.assert_called_with(role, (table,))
            c.roles.assert_any_call({role: (False, True)}, of=role)
            c.transition("cutover-verify")
            self.assertEqual(writes[-1], f"DROP ROLE {role};")
            self.assertEqual(len(writes), 3)
            self.assertEqual(denied[-4:], [fixture["ADMIN"], fixture["RESTORER"], fixture["WORKER"], role])
            final = c.roles.call_args.args[0]
            self.assertEqual([name for name, (_, login) in final.items() if login], [fixture["AUDITOR"]])
            self.assertEqual(c.state["phase"], "cutover-verify")
            self.assertEqual(c.state["mode"], "product")
            self.assertEqual(c.cutover_evidence.call_count, 9)

            tables = fixture["runtime_tables"](runtime_plan_grants())
            api = fixture["CUTOVER_API"]
            excessive = {**tables, api: [*tables[api], fixture["CUTOVER_TABLE"]]}
            c.cutover_evidence.return_value = {"runtime_tables": tables}
            with self.assertRaisesRegex(Refusal, "out of order"):
                c.transition("cutover-runtime")
            os.environ[fixture["CUTOVER_API_PASSWORD"]] = "E" * 26
            os.environ[fixture["CUTOVER_WORKER_PASSWORD"]] = "E" * 26
            with self.assertRaisesRegex(Refusal, "independent"):
                c.transition("cutover-overgrant")
            os.environ[fixture["CUTOVER_WORKER_PASSWORD"]] = "F" * 26
            with self.assertRaisesRegex(Refusal, "node identity"):
                c.transition("cutover-overgrant")
            c.state["host_id"] = "original"
            c.transition("cutover-overgrant")
            self.assertEqual(c.state["phase"], "cutover-overgrant")
            self.assertEqual(c.state["mode"], "product")
            self.assertEqual(c.cutover_evidence.call_count, 12)
            self.assertEqual(denied[-4:], [fixture["ADMIN"], fixture["RESTORER"], fixture["WORKER"], role])
            self.assertEqual(len(writes), 5)
            for statement, (name, scoped), secret in zip(writes[3:], excessive.items(), ("E", "F")):
                self.assertTrue(statement.startswith(f"CREATE ROLE {name} WITH LOGIN=true AND SUPERUSER=false"))
                self.assertEqual(statement.splitlines()[1:], [f"GRANT SELECT ON KEYSPACE {fixture['KEYSPACE']} TO {name};"] +
                                 [f"GRANT MODIFY ON TABLE {fixture['KEYSPACE']}.{table} TO {name};" for table in scoped])
                credentials = (name, secret * 26)
                c.identity.assert_any_call(credentials)
                c.exact_grants.assert_any_call(name, scoped)
                c.exact_grants.assert_any_call(name, scoped, credentials=credentials)
                c.roles.assert_any_call({name: (False, True)}, credentials, of=name)
            c.roles.assert_any_call({**final, **dict.fromkeys(tables, (False, True))}, (fixture["AUDITOR"], "A" * 26))

            self.assertEqual(c.state["runtime_tables"], fixture["runtime_tables"](runtime_plan_grants()))
            c.exact_grants.reset_mock()
            c.transition("cutover-runtime")
            self.assertEqual(writes[5:], [f"REVOKE MODIFY ON TABLE {fixture['KEYSPACE']}.{table} FROM {api};"])
            self.assertEqual(c.state["phase"], "cutover-runtime")
            self.assertEqual(c.state["mode"], "product")
            self.assertEqual(c.cutover_evidence.call_count, 15)
            self.assertEqual(denied[-4:], [fixture["ADMIN"], fixture["RESTORER"], fixture["WORKER"], role])
            self.assertEqual(c.exact_grants.call_args_list,
                             [mock.call(name, scoped) for name, scoped in excessive.items()] +
                             [mock.call(name, scoped) for name, scoped in tables.items()] +
                             [mock.call(name, scoped, credentials=(name, secret * 26))
                              for (name, scoped), secret in zip(tables.items(), ("E", "F"))])

    def test_journal_needs_both_exact_scopes_with_identical_blobs(self):
        scopes = sorted(fixture["JOURNAL_SCOPES"])
        rows = f"scope | receipt\n------+--------\n{scopes[0]} | 0x7b7d\n{scopes[1]} | 0x7b7d\n"
        fixture["check_journal"](rows)
        for changed in (rows.rsplit("\n", 2)[0], rows.replace("0x7b7d", "0x"), rows.replace("0x7b7d", "0x00", 1)):
            with self.subTest(changed=changed):
                with self.assertRaisesRegex(Refusal, "records are absent or differ"):
                    fixture["check_journal"](changed)


if __name__ == "__main__":
    unittest.main()
