#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-only
"""Own the disposable ScyllaDB node for the native Issue v27 restore, v28 Worker and v29 cutover tests.

Run bootstrap with a new private mktemp directory named
mantis-scylla-restore-socket.XXXXXX, containing tls/ca.crt, tls/node.crt,
and tls/node.key for localhost. Set RESTORE_CONTROLLER_SCRATCH and
RESTORE_CONTROLLER_PORT with the MANTIS_EXECUTION_TEST_ prefix. Use the
standard MYSQL_SCYLLADB_* fixture names for the keyspace, admin identity,
and fresh admin, stager and reader passwords. The Go test drives catalog,
apply, verify and the optional recommission and cutover phases. The harness should trap cleanup with the same scratch/port.
The pinned linux/arm64 image must already be available on the local daemon.
"""

from collections import Counter
import fcntl
import hashlib
import json
import os
from pathlib import Path
import pwd
import re
import secrets
import socket
import ssl
import stat
import subprocess
import sys
import tempfile
import time


CONTROL = "MANTIS_EXECUTION_TEST_RESTORE_CONTROLLER_"
FIXTURE = "MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_"
IMAGE = "scylladb/scylla@sha256:8b053780fac7864c5609109f1b4624427b48dd2a07884bfac0e7cf4d4c8aac5e"
VERSION = "2026.2.12"
CONTAINER_USER = "0:0"
KEYSPACE = "mantis_test_mysql_scylla_stage"
ADMIN, STAGER, READER = "cassandra", "fixture_stage", "fixture_verify"
AUDITOR = "fixture_scylla_return_auditor"
RESTORER = "fixture_scylla_post_write_restorer"
HISTORICAL_RESTORER = "fixture_historical_restorer"
HISTORICAL_PROJECT = "mysql-scylla-original-project"
HISTORICAL_PROOF = "mantis_execution_mysql_stage_rows"
HISTORICAL_TABLES = {HISTORICAL_PROOF, "mantis_execution_mysql_run_aliases", "mantis_execution_run_commands",
                     "mantis_execution_run_index", "mantis_execution_run_index_buckets", "mantis_execution_artifact_blobs",
                     "mantis_execution_artifact_chunks", "mantis_execution_workspace_checkpoint_chunks"}
HISTORICAL_PREVIOUS = {"historical-apply": "bootstrap", "historical-verify": "historical-apply",
                       "historical-publish": "historical-verify", "historical-seal": "historical-publish"}
DECISION = "fixture_scylla_recommission_decision"
DECISION_PASSWORD = "MANTIS_EXECUTION_SCYLLADB_RETURN_RECOMMISSION_DECISION_PASSWORD"
DECISION_TABLE = "mantis_execution_mysql_worker_recommission"
DECISION_SCOPE = "isolated-native-issue-worker-recommission"
WORKER = "fixture_scylla_recommission_worker"
WORKER_PASSWORD = "MANTIS_EXECUTION_SCYLLADB_RETURN_RECOMMISSION_WORKER_PASSWORD"
CUTOVER = "fixture_scylla_cutover_decision"
CUTOVER_PASSWORD = "MANTIS_EXECUTION_SCYLLADB_RETURN_CUTOVER_DECISION_PASSWORD"
CUTOVER_API = "fixture_scylla_cutover_api"
CUTOVER_WORKER = "fixture_scylla_cutover_worker"
CUTOVER_API_PASSWORD = "MANTIS_EXECUTION_SCYLLADB_TEST_CUTOVER_API_PASSWORD"
CUTOVER_WORKER_PASSWORD = "MANTIS_EXECUTION_SCYLLADB_TEST_CUTOVER_WORKER_PASSWORD"
# Independently bound the receipt before using any of its identifiers in CQL.
SHARED_RUNTIME_TABLES = (
    "engine_instances", "run_commands", "run_index", "run_index_buckets", "fixed_admission", "project_auto_queue",
    "projects", "runners", "runner_tasks", "runner_task_queue", "runner_task_active", "issues",
    "issue_dispatch_recovery", "issue_calendar", "issue_calendar_due", "issue_calendar_project",
)
RUNTIME_TABLES = {
    CUTOVER_API: SHARED_RUNTIME_TABLES + (
        "accounts", "account_bootstrap", "api_tokens", "api_token_ids", "api_tokens_by_user", "projects_by_user",
        "project_resource_ids", "repository_directory", "runner_sessions", "runners_by_scope", "workflows",
        "workflows_by_bucket", "sandboxes", "sandboxes_by_bucket", "asset_catalog", "asset_files",
        "git_https_credentials", "git_https_hosts", "issue_index", "issue_counters", "issue_image_chunks",
        "issue_comment_ids", "artifact_blobs", "artifact_chunks", "workspace_checkpoint_chunks",
    ),
    CUTOVER_WORKER: SHARED_RUNTIME_TABLES + ("runner_task_by_run", "runner_task_catalog"),
}
CUTOVER_TABLE = "mantis_execution_mysql_runtime_cutover"
CUTOVER_SCOPE = "isolated-native-issue-runtime-cutover"
CUTOVER_RELEASE = {"version": 29, "filename": "029_execution_mysql_runtime_cutover.cql",
                   "sha256": "316da89b8dd12d4a61d0f22aef3bf43a9862cb2e8fbfdf155e8cd3d2162bd4b5"}
CUTOVER_SCOPE_TABLES = ("mantis_execution_business_domains", "mantis_execution_business_domain_history",
                       "mantis_execution_projects_by_business_domain", "mantis_execution_business_report_projects",
                       "mantis_execution_business_report_issues")
CUTOVER_INSIGHT_TABLES = ("mantis_execution_insight_sources", "mantis_execution_insight_source_hashes",
                         "mantis_execution_insight_sources_by_project", "mantis_execution_insight_project_sources")
CUTOVER_NATIVE_API_TABLES = ("mantis_execution_native_mr_candidates", "mantis_execution_business_report_runs")
CUTOVER_NATIVE_WORKER_TABLES = (*CUTOVER_NATIVE_API_TABLES, "mantis_execution_native_mr_observations", "mantis_execution_native_mr_tracker")
CUTOVER_CATALOG_PREFIXES = ("cutover-report-", "cutover-scope-", "cutover-insight-", "cutover-native-report-", "cutover-run-family-")
CUTOVER_FAMILY_API_TABLES = ("mantis_execution_workflow_reference_fences", "mantis_execution_run_families")
CUTOVER_FAMILY_WORKER_TABLES = (*CUTOVER_FAMILY_API_TABLES, "mantis_execution_run_family_children")
# Mirror MySQLScyllaWorkerGrantTables, independently checked by Go admission.
WORKER_TABLES = (
    "mantis_execution_engine_instances", "mantis_execution_run_commands", "mantis_execution_run_index",
    "mantis_execution_projects", "mantis_execution_runners", "mantis_execution_fixed_admission",
    "mantis_execution_runner_tasks", "mantis_execution_runner_task_queue", "mantis_execution_runner_task_by_run",
    "mantis_execution_runner_task_catalog", "mantis_execution_runner_task_active",
)
PREVIOUS = {"catalog": "bootstrap", "apply": "catalog", "verify": "apply",
            "recommission-catalog": "verify", "recommission-authorize": "recommission-catalog",
            "recommission-verify": "recommission-authorize", "recommission-worker-check": "recommission-verify",
            "recommission-stage-work": "recommission-worker-check", "recommission-seal-work": "recommission-stage-work",
            "cutover-catalog": "recommission-seal-work", "cutover-authorize": "cutover-catalog",
            "cutover-verify": "cutover-authorize", "cutover-overgrant": "cutover-verify",
            "cutover-runtime": "cutover-overgrant", "cutover-report-install": "cutover-runtime",
            "cutover-report-verify": "cutover-report-install", "cutover-report-reopen": "cutover-report-verify",
            "cutover-scope-install": "cutover-report-reopen", "cutover-scope-verify": "cutover-scope-install",
            "cutover-scope-reopen": "cutover-scope-verify", "cutover-insight-install": "cutover-scope-reopen",
            "cutover-insight-verify": "cutover-insight-install", "cutover-insight-reopen": "cutover-insight-verify",
            "cutover-native-report-install": "cutover-insight-reopen", "cutover-native-report-verify": "cutover-native-report-install",
            "cutover-native-report-reopen": "cutover-native-report-verify",
            "cutover-run-family-install": "cutover-native-report-reopen",
            "cutover-run-family-verify": "cutover-run-family-install",
            "cutover-run-family-reopen": "cutover-run-family-verify",
            "cutover-run-family-freeze": "cutover-run-family-reopen",
            "cutover-run-family-return-seal": "cutover-run-family-freeze",
            "cutover-run-family-return-verify": "cutover-run-family-return-seal"}
JOURNAL = "mantis_execution_mysql_project_restore"
JOURNAL_SCOPES = {"isolated-settled-project-worker-restore-prepared", "isolated-settled-project-worker-restore-committed"}
TABLES = ("mantis_execution_projects", JOURNAL)
SOCKET = "/tmp/mantis-cql.m"
IDENTITY_QUERY = "SELECT host_id,cluster_name,data_center FROM system.local WHERE key='local';"
DATA = "/var/lib/scylla"
SETTINGS = "/mantis-scylla.yaml"
TLS = "/mantis-tls"
PORT = "9042/tcp"
ID = r"[0-9a-f]{64}"
GO_SECRET = r"[A-Z2-7]{26}"
BOOTSTRAP_SECRET = r"[0-9a-f]{48}"
RELEASES = {
    26: "25809e2cfc3554ae8ea97cf9eb36d3221bd73e33a8197d808d959c7785be3159",
    27: "2db9cbb51866732ab1f39a21f1ee11e174eed16bcd95107be71f1013d1545598",
    28: "9bc4293eb2b6e26dda9a7d5795b976f1f7ec7372afc478cf09baaf55a8e44373",
}
SCYLLA = ["--options-file", SETTINGS, "--smp", "1", "--memory", "1G", "--overprovisioned",
          "--developer-mode", "1", "--reactor-backend", "epoll"]

# cqlsh only receives credentials and CQL on stdin. Avoid history and put its
# short-lived credentials file inside the container's private /tmp.
AUTHENTICATED_CQL = r"""
set -eu
umask 077
dir=$(mktemp -d /dev/shm/mantis-restore-cql.XXXXXX)
trap 'rm -f "$dir/cqlshrc"; rmdir "$dir"' EXIT
IFS= read -r login
IFS= read -r password
printf '[authentication]\nusername = %s\npassword = %s\n[ssl]\ncertfile = /mantis-tls/ca.crt\nvalidate = true\n' "$login" "$password" > "$dir/cqlshrc"
unset login password
export CQL_HISTORY=/dev/null
cqlsh --ssl --cqlshrc="$dir/cqlshrc" --connect-timeout 4 --request-timeout 8 localhost 9042
"""
STATEMENT_ERROR = re.compile(r"(?im)^(?:<stdin>:\d+:|(?:connection error|invalidrequest|unauthorized|syntaxexception|authenticationfailed)\b)")
AUTH_DENIED = re.compile(r"(?i)authenticationfailed|not permitted to log in|username and/or password are incorrect")


# Project untrusted subprocess text onto fixed terms only. Never print a
# matching line, an exception payload, a query or a credential.
BOOT_TERMS = (
    "fatal", "error", "warn", "permission denied", "no such file", "not found",
    "connection refused", "connection error", "unable to connect", "timed out",
    "authenticationfailed", "unauthorized", "invalidrequest", "syntaxexception",
    "operationtimedout", "unrecognized arguments", "traceback", "exception",
    "maintenance socket", "maintenance_socket", "listening", "starting",
    "initialization completed", "ready", "cql_server", "storage_service",
    "auth_service", "raft", "failed", "aborting", "out of memory",
)


def boot_summary(result):
    lines = []
    for stream in (result.stdout, result.stderr):
        for line in stream[-8192:].lower().splitlines()[-24:]:
            terms = [term for term in BOOT_TERMS if term in line]
            if terms:
                lines.append("/".join(terms[:4]))
    return f"exit={result.returncode} " + ("; ".join(lines[-6:]) or "no recognized events")


class Refusal(Exception):
    pass


def require(condition, message):
    if not condition:
        raise Refusal(message)


def setting(name, pattern):
    value = os.getenv(name, "")
    require(re.fullmatch(pattern, value), f"missing or invalid setting {name}")
    return value


def sha(data):
    return hashlib.sha256(data).hexdigest()


def private_file(path, *, secret=False):
    info = path.lstat()
    require(stat.S_ISREG(info.st_mode) and info.st_uid == os.getuid() and info.st_nlink == 1
            and info.st_size <= 65536 and not info.st_mode & (0o077 if secret else 0o022),
            "fixture input must be an owned regular file with private write permissions")
    return path.read_bytes()


def table_rows(output, columns):
    rows = []
    for line in output.splitlines():
        line = line.strip()
        if not line or re.fullmatch(r"[-+]+|\(\d+ rows?\)", line):
            continue
        rows.append(tuple(part.strip() for part in line.split("|")))
    if not rows:
        return []
    require(rows.pop(0) == columns and all(len(row) == len(columns) for row in rows),
            "unexpected columns in fixture CQL readback")
    return rows


def check_journal(output):
    rows = table_rows(output, ("scope", "receipt"))
    require(len(rows) == 2 and {scope for scope, _ in rows} == JOURNAL_SCOPES
            and re.fullmatch(r"0x(?:[a-f0-9]{2})+", rows[0][1]) and rows[0][1] == rows[1][1],
            "fixture restore prepared and committed records are absent or differ")
    return sha(bytes.fromhex(rows[0][1][2:]))


def check_decision(output, *, committed):
    rows = table_rows(output, ("scope", "receipt"))
    if not committed:
        require(not rows and re.search(r"(?m)^\s*\(0 rows?\)\s*$", output),
                "fixture decision journal is not explicitly empty")
        return None
    require(len(rows) == 1 and rows[0][0] == DECISION_SCOPE and re.fullmatch(r"0x(?:[a-f0-9]{2})+", rows[0][1]),
            "fixture decision journal lacks its exact singleton")
    raw = bytes.fromhex(rows[0][1][2:])
    document = json.loads(raw)
    require(isinstance(document, dict) and document.get("kind") == "scylladb-mysql-worker-recommission-authorized"
            and document.get("decisionRole") == DECISION and document.get("runtimeWriterAuthorized") is True,
            "fixture decision differs from the expected authorization")
    plan = document.get("plan")
    require(isinstance(plan, dict) and plan.get("nextWorkerRole") == WORKER,
            "fixture decision is not bound to the planned Worker")
    return sha(raw)


def report_digest(document):
    # Go stores compact JSON in CQL but hashes the CLI report including its newline.
    return sha(json.dumps(document, separators=(",", ":")).encode() + b"\n")


def check_cutover(output, journal_id, batch, previous):
    rows = table_rows(output, ("scope", "receipt", "expires"))
    require(len(rows) == 1 and rows[0][0] == CUTOVER_SCOPE and rows[0][2] == "null"
            and re.fullmatch(r"0x(?:[a-f0-9]{2})+", rows[0][1]), "fixture v29 requires a permanent decision singleton")
    raw = bytes.fromhex(rows[0][1][2:])
    document = json.loads(raw)
    require(isinstance(document, dict) and document.get("kind") == "scylladb-mysql-runtime-cutover-authorized"
            and document.get("version") == 1 and document.get("decisionRole") == CUTOVER
            and document.get("runtimeWriterAuthorized") is True and report_digest(document) == sha(raw + b"\n"),
            "fixture v29 decision differs from the expected authorization")
    installed = document.get("installed")
    require(installed == {"kind": "scylladb-mysql-cutover-catalog", "version": 1, "release": CUTOVER_RELEASE,
                          "journalId": journal_id, "verifiedPlanSha256": batch, "runtimeWriterAuthorized": False}
            and document.get("verifiedInstallSha256") == report_digest(installed),
            "fixture v29 decision differs from its installation")
    plan = document.get("plan")
    require(isinstance(plan, dict) and plan.get("kind") == "scylladb-mysql-cutover-plan" and plan.get("version") == 1
            and plan.get("apiRole") == CUTOVER_API and plan.get("workerRole") == CUTOVER_WORKER
            and plan.get("verifiedDecisionSha256") == previous and plan.get("cutoverRelease") == CUTOVER_RELEASE
            and plan.get("keyspace") == KEYSPACE and plan.get("runtimeWriterAuthorized") is False and report_digest(plan) == batch,
            "fixture v29 decision differs from the pinned Worker and cutover plan")
    return sha(raw + b"\n"), plan


def runtime_tables(plan):
    tables = {}
    for service, role in (("api", CUTOVER_API), ("worker", CUTOVER_WORKER)):
        grants = plan.get(service + "Grants")
        expected = sorted("mantis_execution_" + name for name in RUNTIME_TABLES[role])
        require(grants == {"selectKeyspace": KEYSPACE, "modifyTables": expected},
                "fixture v29 runtime grants differ from the exact service scope")
        tables[role] = grants["modifyTables"]
    return tables


class Fixture:
    def __init__(self):
        root = Path(os.getenv(CONTROL + "SCRATCH", "")).resolve(strict=True)
        name = re.fullmatch(r"mantis-scylla-restore-socket\.([A-Za-z0-9]{6,24})", root.name)
        require(name and root.parent == Path("/tmp").resolve() and root.stat().st_uid == os.getuid()
                and stat.S_IMODE(root.stat().st_mode) == 0o700,
                "fixture scratch must be a dedicated owned directory created with mktemp -d")
        self.root = root
        self.name = "mantis-scylla-restore-socket-" + name[1]
        self.volume = self.name + "-data"
        self.network = self.name + "-edge"
        self.cluster = "MantisRestoreSocket-" + name[1]
        self.port = int(setting(CONTROL + "PORT", r"[1-9][0-9]{3,4}"))
        require(1024 <= self.port <= 65535, "invalid fixture loopback port")
        self.state = {}
        self.state_path = root / "state.json"
        self.tls = root / "tls"
        self.step = "fixture admission"

        # Pin a local Unix endpoint. Ignore Docker contexts, remote endpoints,
        # credential helpers, and all caller-managed Docker configuration.
        home = Path(pwd.getpwuid(os.getuid()).pw_dir)
        endpoints = (home / ".docker/run/docker.sock", home / ".docker/desktop/docker.sock", Path("/var/run/docker.sock"))
        endpoint = next((p for p in endpoints if p.exists() and stat.S_ISSOCK(p.lstat().st_mode)), None)
        require(endpoint and endpoint.stat().st_uid in (0, os.getuid()), "local Docker Unix socket is unavailable")
        paths = (home / ".docker/bin/docker", Path("/usr/local/bin/docker"), Path("/opt/homebrew/bin/docker"), Path("/usr/bin/docker"))
        binary = next((p for p in paths if p.is_file() and os.access(p, os.X_OK)), None)
        require(binary, "local Docker CLI is unavailable")
        self.argv = [str(binary), "--config", str(root / "docker-config"), "--host", f"unix://{endpoint}"]

    def docker(self, *args, source=None, timeout=10):
        return subprocess.run([*self.argv, *args], input=source, text=True, capture_output=True, timeout=timeout,
                              env={"PATH": "/usr/bin:/bin:/usr/local/bin:/opt/homebrew/bin", "LANG": "C"},
                              check=False)

    def checked(self, *args, timeout=10):
        outcome = self.docker(*args, timeout=timeout)
        require(outcome.returncode == 0, f"fixture Docker {args[0]} {args[1]} failed (exit {outcome.returncode})")
        return outcome.stdout.strip()

    def inspect(self, kind, name, *, missing=False):
        outcome = self.docker(kind, "inspect", name)
        if outcome.returncode and missing:
            message = outcome.stderr.strip().removeprefix("Error response from daemon: ").lower()
            resource = name.lower()
            absent = {f"no such object: {resource}", f"no such {kind}: {resource}"}
            if kind == "network":
                absent.add(f"network {resource} not found")
            if kind == "volume":
                absent.add(f"get {resource}: no such volume")
            if message in absent:
                return None
        require(outcome.returncode == 0, f"could not inspect the fixture {kind} (exit {outcome.returncode})")
        items = json.loads(outcome.stdout)
        require(isinstance(items, list) and len(items) == 1, f"expected one fixture {kind}")
        return items[0]

    def record(self, **fields):
        self.state.update(fields)
        with tempfile.NamedTemporaryFile("w", dir=self.root, delete=False) as stream:
            json.dump(self.state, stream, sort_keys=True)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
            temporary = Path(stream.name)
        temporary.replace(self.state_path)

    def labels(self):
        return {"mantis.test": self.name, "mantis.restore.socket-fixture": self.state["nonce"]}

    def check_labels(self, labels):
        require(labels == self.labels(), "Docker resource does not have the exact fixture ownership labels")

    def container_labels(self, inherited):
        ownership = self.labels()
        require(isinstance(inherited, dict)
                and all(isinstance(k, str) and isinstance(v, str) for k, v in inherited.items())
                and ownership.keys().isdisjoint(inherited),
                "pinned image labels are invalid or conflict with fixture ownership")
        return {**inherited, **ownership}

    def tls_identity(self):
        require(self.tls.resolve(strict=True) == self.tls and self.tls.stat().st_uid == os.getuid()
                and not self.tls.stat().st_mode & 0o022, "TLS directory must be a private fixture input")
        ca = private_file(self.tls / "ca.crt")
        certificate = private_file(self.tls / "node.crt")
        key = private_file(self.tls / "node.key", secret=True)
        return {"ca": sha(ca), "certificate": sha(ssl.PEM_cert_to_DER_cert(certificate.decode("ascii"))), "key": sha(key)}

    def config(self, mode):
        is_socket = mode == "socket"
        return f"""cluster_name: {self.cluster}
endpoint_snitch: SimpleSnitch
workdir: {DATA}
ring_delay_ms: 1000
listen_address: 127.0.0.1
broadcast_address: 127.0.0.1
rpc_address: {'127.0.0.1' if is_socket else '0.0.0.0'}
broadcast_rpc_address: 127.0.0.1
seed_provider:
  - class_name: org.apache.cassandra.locator.SimpleSeedProvider
    parameters:
      - seeds: '127.0.0.1'
api_address: 127.0.0.1
start_native_transport: {'false' if is_socket else 'true'}
native_transport_port: 9042
maintenance_socket: {SOCKET if is_socket else 'ignore'}
alternator_port: 0
alternator_https_port: 0
authenticator: PasswordAuthenticator
authorizer: CassandraAuthorizer
permissions_validity_in_ms: 0
audit: none
tablets_mode_for_new_keyspaces: disabled
client_encryption_options:
  enabled: true
  certificate: {TLS}/node.crt
  keyfile: {TLS}/node.key
""".encode("ascii")

    def owned_volume(self, holders):
        volume = self.inspect("volume", self.volume)
        self.check_labels(volume.get("Labels"))
        require(volume.get("Name") == self.volume and volume.get("Driver") == "local"
                and volume.get("Scope") == "local" and not volume.get("Options"),
                "fixture requires a plain locally owned named data volume")
        identity = {key: volume[key] for key in ("Name", "CreatedAt", "Mountpoint")}
        require(self.state.get("volume", identity) == identity, "fixture data volume changed")
        attached = self.checked("container", "ls", "--all", "--quiet", "--no-trunc", "--filter", f"volume={self.volume}")
        require(set(attached.splitlines()) == holders, "fixture data volume has a different container attachment")
        return identity

    def owned_network(self, attached):
        network = self.inspect("network", self.network)
        self.check_labels(network.get("Labels"))
        require(network.get("Name") == self.network and network.get("Driver") == "bridge"
                and network.get("Scope") == "local" and set(network.get("Containers") or {}) == attached
                and self.state.get("network", network["Id"]) == network["Id"],
                "fixture bridge identity or attached containers changed")
        return network["Id"]

    def owned_container(self, item, mode):
        require(item["Config"].get("Labels") == self.container_labels(self.state["image_labels"]),
                "container labels differ from pinned image and fixture ownership")
        host = item["HostConfig"]
        settings = item["NetworkSettings"]
        require(item["Name"] == "/" + self.name and item["Image"] == self.state["image"]
                and item["Config"]["Entrypoint"] == ["/usr/bin/scylla"]
                and item["Config"]["User"] == CONTAINER_USER
                and item["Config"]["Cmd"] == SCYLLA and not host["Privileged"]
                and not host.get("CapAdd") and not host.get("Devices") and not host.get("DeviceRequests")
                and host.get("SecurityOpt") == ["no-new-privileges"] and host.get("IpcMode") == "private"
                and host["RestartPolicy"]["Name"] == "no" and not host.get("PublishAllPorts"),
                "container image, command or isolation does not match the disposable fixture")
        published = {key: value for key, value in (settings.get("Ports") or {}).items() if value}
        requested = host.get("PortBindings") or {}
        networks = settings.get("Networks") or {}
        if mode == "socket":
            require(host["NetworkMode"] == "none" and set(networks) <= {"none"} and not published and not requested,
                    "socket control requires Docker network none and no published ports")
        else:
            loopback = {PORT: [{"HostIp": "127.0.0.1", "HostPort": str(self.port)}]}
            require(host["NetworkMode"] == self.network and set(networks) == {self.network}
                    and networks[self.network]["NetworkID"] == self.state["network"] and requested == loopback
                    and (not item["State"]["Running"] or published == loopback),
                    "product fixture requires only its owned bridge and exact loopback port")
        mounts = {entry["Destination"]: entry for entry in item["Mounts"]}
        require(len(mounts) == len(item["Mounts"]) == 3 and set(mounts) == {DATA, TLS, SETTINGS},
                "unexpected fixture mount")
        data = mounts[DATA]
        require(data["Type"] == "volume" and data["Name"] == self.volume and data["RW"],
                "container lost its exact named data volume")
        source = self.state.get("volume", {}).get("Mountpoint")
        require(source is None or data.get("Source") == source, "container data mount changed from the owned Docker volume")
        for target, path in ((TLS, self.tls), (SETTINGS, self.root / f"{mode}.yaml")):
            mount = mounts[target]
            # Docker Desktop can report the VM bind prefix for a live container.
            source = str(path)
            require(mount["Type"] == "bind" and not mount["RW"] and mount["Source"] in (source, "/host_mnt" + source),
                    "container bind is outside the expected private fixture inputs")

    def check_container(self, mode):
        container = self.state["container"]
        item = self.inspect("container", container)
        require(item["Id"] == container and item["State"]["Running"] and not item["State"]["Paused"],
                "fixture container identity or running state changed")
        self.owned_container(item, mode)
        self.owned_volume({container})
        self.owned_network(set() if mode == "socket" else {container})
        require(self.state["tls"] == self.tls_identity() and private_file(self.root / f"{mode}.yaml") == self.config(mode),
                "persisted fixture TLS assets or settings changed")

    def start(self, mode):
        self.step = f"starting {mode} container"
        require(self.inspect("container", self.name, missing=True) is None, "fixture container name already exists")
        self.owned_volume(set())
        self.owned_network(set())
        config = self.root / f"{mode}.yaml"
        require(private_file(config) == self.config(mode) and self.state["tls"] == self.tls_identity(),
                "fixture settings or TLS inputs changed before start")
        network = ["--network", "none"] if mode == "socket" else ["--network", self.network, "--publish", f"127.0.0.1:{self.port}:9042"]
        self.record(mode=mode)
        container = self.checked("container", "create", "--pull", "never", "--platform", "linux/arm64",
                                 "--name", self.name, "--hostname", self.name, *self.label_args(), *network,
                                 "--user", CONTAINER_USER,
                                 "--restart", "no", "--ipc", "private", "--security-opt", "no-new-privileges",
                                 "--ulimit", "nofile=65536:65536",
                                 "--mount", f"type=volume,source={self.volume},target={DATA},volume-nocopy",
                                 "--mount", f"type=bind,source={self.tls},target={TLS},readonly",
                                 "--mount", f"type=bind,source={config},target={SETTINGS},readonly",
                                 "--entrypoint", "/usr/bin/scylla", IMAGE, *SCYLLA)
        require(re.fullmatch(ID, container), "Docker create did not return a complete container ID")
        self.record(container=container)
        self.checked("container", "start", container)
        self.check_container(mode)

    def stop(self, mode):
        self.step = f"draining {mode} container"
        self.check_container(mode)
        container = self.state["container"]
        self.checked("container", "stop", "--time", "20", container, timeout=25)
        stopped = self.inspect("container", container)["State"]
        require(not stopped["Running"] and stopped["ExitCode"] == 0, "fixture did not stop cleanly")
        self.checked("container", "rm", container)
        self.record(container=None)

    def label_args(self):
        return [part for key, value in self.labels().items() for part in ("--label", f"{key}={value}")]

    def cql(self, statements, *, credentials=None, allow_failure=False):
        container = self.state["container"]
        source = statements + "\n"
        if credentials is None:
            require(self.state["mode"] == "socket", "local CQL requires isolated socket mode")
            result = self.docker("container", "exec", "-i", container, "env", "CQL_HISTORY=/dev/null", "cqlsh",
                                 "--connect-timeout", "4", "--request-timeout", "8", SOCKET, source=source, timeout=14)
        else:
            require(self.state["mode"] == "product", "authenticated CQL requires product TLS mode")
            role, password = credentials
            result = self.docker("container", "exec", "-i", container, "sh", "-c", AUTHENTICATED_CQL,
                                 source=f"{role}\n{password}\n{source}", timeout=14)
        failed = result.returncode or STATEMENT_ERROR.search(result.stderr)
        if failed and credentials is None and self.initial_socket() and statements in (IDENTITY_QUERY, "LIST ROLES;"):
            self.boot_cql_error = boot_summary(result)
        if allow_failure:
            return bool(failed and AUTH_DENIED.search(result.stderr))
        require(not failed, "fixture CQL operation failed")
        return result.stdout

    def identity(self, credentials):
        output = self.cql(IDENTITY_QUERY, credentials=credentials)
        rows = table_rows(output, ("host_id", "cluster_name", "data_center"))
        require(len(rows) == 1 and rows[0][1:] == (self.cluster, "datacenter1")
                and re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", rows[0][0]),
                "CQL did not return the expected single fixture node")
        host_id = rows[0][0]
        require(self.state.get("host_id", host_id) == host_id, "persisted ScyllaDB node identity changed")
        return host_id

    def initial_socket(self):
        return (self.state.get("phase") == "bootstrap-pending" and self.state.get("mode") == "socket"
                and "host_id" not in self.state)

    def boot_diagnostics(self):
        # The caller has just rechecked the live container and all its mounts.
        container = self.state["container"]
        details = [f"cqlsh={getattr(self, 'boot_cql_error', 'no captured failure')}"]
        try:
            result = self.docker("container", "exec", container, "sh", "-c",
                                 'test -S "$1"', "sh", SOCKET, timeout=3)
            details.append("socket=" + {0: "present", 1: "absent"}.get(result.returncode, "unknown"))
        except (OSError, subprocess.TimeoutExpired, UnicodeError):
            details.append("socket=unknown")
        try:
            logs = self.docker("container", "logs", "--tail", "24", container, timeout=3)
            details.append("boot-tail=" + boot_summary(logs))
        except (OSError, subprocess.TimeoutExpired, UnicodeError):
            details.append("boot-tail=unavailable")
        return ", ".join(details)

    def ready(self, mode, credentials=None):
        self.step = f"waiting for {mode} CQL"
        deadline = time.monotonic() + 40
        while True:
            try:
                if mode == "product":
                    context = ssl.create_default_context(cafile=str(self.tls / "ca.crt"))
                    with socket.create_connection(("127.0.0.1", self.port), timeout=2) as connection:
                        with context.wrap_socket(connection, server_hostname="localhost") as channel:
                            require(sha(channel.getpeercert(binary_form=True)) == self.state["tls"]["certificate"],
                                    "published TLS listener presented another certificate")
                host_id = self.identity(credentials)
                if mode == "socket" and "host_id" not in self.state:
                    # This release creates its first administrator only after
                    # readiness. Bootstrap checks the empty inventory again.
                    self.roles({})
                break
            except (Refusal, OSError, subprocess.TimeoutExpired) as error:
                self.check_container(mode)
                if time.monotonic() >= deadline:
                    reason = str(error) if isinstance(error, Refusal) else type(error).__name__
                    message = f"fixture CQL did not become ready before its deadline (last failure: {reason})"
                    if mode == "socket" and credentials is None and self.initial_socket():
                        message += " " + self.boot_diagnostics()
                    raise Refusal(message) from None
                time.sleep(1)
        self.check_container(mode)
        version = self.checked("container", "exec", self.state["container"], "scylla", "--version").split()[0]
        require(version == VERSION or version.startswith(VERSION + "-"), "ScyllaDB version does not match its pinned release")
        configuration = {"authenticator": '"PasswordAuthenticator"', "authorizer": '"CassandraAuthorizer"',
                         "maintenance_socket": f'"{SOCKET if mode == "socket" else "ignore"}"',
                         "start_native_transport": "false" if mode == "socket" else "true",
                         "alternator_port": "0", "alternator_https_port": "0", "permissions_validity_in_ms": "0", "audit": '"none"'}
        selection = ",".join(f"'{name}'" for name in configuration)
        output = self.cql(f"SELECT name,value FROM system.config WHERE name IN ({selection});", credentials=credentials)
        require(Counter(table_rows(output, ("name", "value"))) == Counter(configuration.items()),
                "live ScyllaDB authentication or exposure differs from the expected fixture mode")
        return host_id

    def roles(self, expected, credentials=None, *, of=None):
        output = self.cql(f"LIST ROLES OF {of};" if of else "LIST ROLES;", credentials=credentials)
        if (not expected or of) and re.fullmatch(r"\(0 rows?\)", output.strip()):
            return
        # The role inventory can carry an additional options column. Read and
        # compare the complete set of role/super/login rows either way.
        header = next((line for line in output.splitlines() if "|" in line), "")
        columns = tuple(part.strip() for part in header.split("|"))
        require(columns in (("role", "super", "login"), ("role", "super", "login", "options")),
                "unexpected role inventory columns")
        rows = table_rows(output, columns)
        # LIST ROLES OF may omit the subject. Its own flags are checked
        # independently by the full LIST ROLES inventory on both sides.
        if of and not rows and re.search(r"(?m)^\s*\(0 rows?\)\s*$", output):
            return
        wanted = Counter((name, str(superuser).lower(), str(login).lower()) for name, (superuser, login) in expected.items())
        observed = Counter((row[0], row[1].lower(), row[2].lower()) for row in rows)
        require(observed == wanted, "node does not have the exact permitted fixture roles and login states")

    def release(self, version, credentials=None):
        for number in range(26, version + 1):
            output = self.cql(f"SELECT sha256,state FROM {KEYSPACE}.mantis_execution_schema_history WHERE version={number};",
                              credentials=credentials)
            require(table_rows(output, ("sha256", "state")) == [(RELEASES[number], "applied")],
                    "fixture does not contain the sealed native Issue catalog release")

    def exact_grants(self, role=RESTORER, tables=TABLES, *, credentials=None):
        output = self.cql(f"LIST ALL PERMISSIONS OF {role};", credentials=credentials)
        header = next((line for line in output.splitlines() if "|" in line), "")
        columns = tuple(part.strip() for part in header.split("|"))
        require(columns in (("role", "resource", "permission"), ("role", "username", "resource", "permission")),
                "unexpected fixture grant columns")
        rows = table_rows(output, columns)
        require(all(all(part == role for part in row[:-2]) for row in rows), "unexpected role in fixture grants")
        if role == WORKER or role in RUNTIME_TABLES:
            writes = WORKER_TABLES if role == WORKER else tables
            expected = Counter((f"<table {KEYSPACE}.{table}>", "MODIFY") for table in writes)
            expected[(f"<keyspace {KEYSPACE}>", "SELECT")] = 1
        else:
            expected = Counter((f"<table {KEYSPACE}.{table}>", permission)
                               for table in tables for permission in ("SELECT", "MODIFY"))
        require(Counter(row[-2:] for row in rows) == expected, "fixture grants differ from the exact table scopes")

    def recommission_evidence(self, phase, credentials=None):
        journal = self.cql(f"SELECT scope,receipt FROM {KEYSPACE}.{JOURNAL};", credentials=credentials)
        require(check_journal(journal) == self.state["restore_sha256"], "sealed fixture v27 journal changed")
        if phase != "recommission-catalog":
            output = self.cql(f"SELECT scope,receipt FROM {KEYSPACE}.{DECISION_TABLE};", credentials=credentials)
            digest = check_decision(output, committed=phase != "recommission-authorize")
            if phase not in ("recommission-authorize", "recommission-verify"):
                require(digest == self.state["decision_sha256"], "verified fixture v28 decision changed")
            if phase.startswith("cutover-"):
                raw = bytes.fromhex(table_rows(output, ("scope", "receipt"))[0][1][2:])
                return sha(raw + b"\n")
            return digest

    def cutover_evidence(self, phase, credentials=None):
        previous = self.recommission_evidence(phase, credentials)
        output = self.cql(f"SELECT instance_id FROM {KEYSPACE}.mantis_execution_engine_instances LIMIT 1;", credentials=credentials)
        require(not table_rows(output, ("instance_id",)) and re.search(r"(?m)^\s*\(0 rows?\)\s*$", output),
                "fixture runtime cutover requires every execution process offline")
        if credentials:
            clients = self.cql("SELECT username FROM system.clients;", credentials=credentials)
            rows = table_rows(clients, ("username",))
            require(rows and all(row == (AUDITOR,) for row in rows), "fixture cutover requires only auditor clients")
        ledger = self.cql(f"SELECT filename,sha256,state,batch_id FROM {KEYSPACE}.mantis_execution_schema_history WHERE version=29;",
                          credentials=credentials)
        table = self.cql(f"SELECT id,comment,default_time_to_live FROM system_schema.tables WHERE keyspace_name='{KEYSPACE}' "
                         f"AND table_name='{CUTOVER_TABLE}';", credentials=credentials)
        history = table_rows(ledger, ("filename", "sha256", "state", "batch_id"))
        physical = table_rows(table, ("id", "comment", "default_time_to_live"))
        if phase == "cutover-catalog":
            require(not history and not physical and all(re.search(r"(?m)^\s*\(0 rows?\)\s*$", out) for out in (ledger, table)),
                    "fixture cutover requires v28 without a previous v29 installation")
            return {}
        require(len(history) == 1 and history[0][:3] == (CUTOVER_RELEASE["filename"], CUTOVER_RELEASE["sha256"], "applied")
                and re.fullmatch(ID, history[0][3]), "fixture v29 release or installation batch is invalid")
        require(len(physical) == 1 and physical[0][1:] == ("mantis-execution:mysql-runtime-cutover:v29", "0")
                and re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", physical[0][0])
                and physical[0][0] != "00000000-0000-0000-0000-000000000000", "fixture v29 physical journal differs")
        batch, journal_id = history[0][3], physical[0][0]
        evidence = {"cutover_plan_sha256": batch, "cutover_journal_id": journal_id}
        output = self.cql(f"SELECT scope,receipt,ttl(receipt) AS expires FROM {KEYSPACE}.{CUTOVER_TABLE};", credentials=credentials)
        if phase == "cutover-run-family-return-verify":
            fence_scope = "isolated-v46-family-return-source-fence"
            rows = table_rows(output, ("scope", "receipt", "expires"))
            fence_rows = [row for row in rows if row[0] == fence_scope]
            require(len(rows) == 2 and len(fence_rows) == 1 and fence_rows[0][2] == "null"
                    and re.fullmatch(r"0x(?:[a-f0-9]{2})+", fence_rows[0][1]), "fixture family source fence is missing or temporary")
            fence_raw = bytes.fromhex(fence_rows[0][1][2:])
            fence = json.loads(fence_raw)
            require(fence.get("kind") == "scylladb-mysql-cutover-family-source-fence" and fence.get("keyspace") == KEYSPACE
                    and fence.get("plan", {}).get("catalogVersion") == 46 and report_digest(fence) == sha(fence_raw + b"\n"),
                    "fixture family source fence is not the expected permanent seal")
            evidence["family_source_fence_sha256"] = sha(fence_raw + b"\n")
            output = self.cql(f"SELECT scope,receipt,ttl(receipt) AS expires FROM {KEYSPACE}.{CUTOVER_TABLE} "
                              f"WHERE scope='{CUTOVER_SCOPE}';", credentials=credentials)
        if phase == "cutover-authorize":
            require(not table_rows(output, ("scope", "receipt", "expires")) and re.search(r"(?m)^\s*\(0 rows?\)\s*$", output),
                    "fixture v29 decision journal is not explicitly empty")
        else:
            require(all(self.state[key] == evidence[key] for key in ("cutover_plan_sha256", "cutover_journal_id")),
                    "fixture v29 installation changed")
            evidence["cutover_sha256"], plan = check_cutover(output, journal_id, batch, previous)
            if phase in ("cutover-overgrant", "cutover-runtime") or phase.startswith(CUTOVER_CATALOG_PREFIXES):
                require(evidence["cutover_sha256"] == self.state.get("cutover_sha256"),
                        "fixture verified v29 authorization changed")
                evidence["runtime_tables"] = runtime_tables(plan)
        return evidence

    def bootstrap(self):
        require(not self.state_path.exists(), "fixture scratch was already used")
        for kind, name in (("container", self.name), ("volume", self.volume), ("network", self.network)):
            require(self.inspect(kind, name, missing=True) is None, "fixture Docker name already exists")
        self.step = "validating pinned image and bootstrap inputs"
        tls = self.tls_identity()
        admin_password = setting(FIXTURE + "ADMIN_PASSWORD", BOOTSTRAP_SECRET)
        stage_password = setting(FIXTURE + "STAGE_PASSWORD", BOOTSTRAP_SECRET)
        verify_password = setting(FIXTURE + "VERIFY_PASSWORD", BOOTSTRAP_SECRET)
        require(len({admin_password, stage_password, verify_password}) == 3, "fixture login secrets must be independent")
        image = self.inspect("image", IMAGE)
        require(re.fullmatch(r"sha256:" + ID, image["Id"]) and image.get("Architecture") == "arm64"
                and image.get("Os") == "linux" and any(value in (IMAGE, "docker.io/" + IMAGE) for value in image.get("RepoDigests", [])),
                "pinned linux/arm64 ScyllaDB image is unavailable on the local daemon")
        # Docker inherits image labels on containers only. Pin the snapshot to
        # the same inspected image ID used for admission and later cleanup.
        self.state["nonce"] = secrets.token_hex(16)
        inherited = image["Config"]["Labels"]
        if inherited is None:
            inherited = {}
        self.container_labels(inherited)
        for mode in ("socket", "product"):
            with (self.root / f"{mode}.yaml").open("xb") as stream:
                stream.write(self.config(mode))
        self.record(phase="bootstrap-pending", port=self.port, image=image["Id"],
                    image_labels=inherited, tls=tls)
        self.checked("network", "create", "--driver", "bridge", *self.label_args(), self.network)
        self.record(network=self.owned_network(set()))
        self.checked("volume", "create", "--driver", "local", *self.label_args(), self.volume)
        self.record(volume=self.owned_volume(set()))
        self.start("socket")
        self.record(host_id=self.ready("socket"))
        self.step = "provisioning fresh fixture login roles"
        self.roles({})
        self.cql(f"CREATE ROLE {ADMIN} WITH LOGIN=true AND SUPERUSER=true AND PASSWORD='{admin_password}';\n"
                 f"CREATE ROLE {STAGER} WITH LOGIN=true AND SUPERUSER=false AND PASSWORD='{stage_password}';\n"
                 f"CREATE ROLE {READER} WITH LOGIN=true AND SUPERUSER=false AND PASSWORD='{verify_password}';\n"
                 f"CREATE KEYSPACE {KEYSPACE} WITH replication={{'class':'NetworkTopologyStrategy','datacenter1':1}} "
                 "AND durable_writes=true;")
        self.roles({ADMIN: (True, True), STAGER: (False, True), READER: (False, True)})
        self.stop("socket")
        self.start("product")
        self.ready("product", (ADMIN, admin_password))
        self.record(phase="bootstrap")

    def transition(self, phase):
        require(self.state["phase"] == PREVIOUS[phase] and self.state["mode"] == "product",
                "fixture maintenance phase is stale, interrupted or out of order")
        require(os.getenv(FIXTURE + "KEYSPACE") == KEYSPACE and os.getenv(FIXTURE + "ADMIN_USERNAME") == ADMIN
                and os.getenv("MANTIS_EXECUTION_TEST_RESTORE_SCYLLA_AUDITOR") == AUDITOR
                and os.getenv("MANTIS_EXECUTION_TEST_RESTORE_SCYLLA_RESTORER") == RESTORER,
                "Go restore phase is bound to a different fixture keyspace or role")
        admin = (ADMIN, setting(FIXTURE + "ADMIN_PASSWORD", BOOTSTRAP_SECRET))
        auditor = (AUDITOR, setting(CONTROL + "AUDITOR_PASSWORD", GO_SECRET))
        restorer = (RESTORER, setting("MANTIS_EXECUTION_SCYLLADB_RETURN_RESTORER_PASSWORD", GO_SECRET))
        require(auditor[1] != restorer[1], "auditor and restorer credentials must be independent")
        recommission = phase.startswith("recommission-")
        cutover = phase.startswith("cutover-")
        report_catalog = phase.startswith(CUTOVER_CATALOG_PREFIXES)
        decision = None
        if phase in ("recommission-authorize", "recommission-verify"):
            decision = (DECISION, setting(DECISION_PASSWORD, GO_SECRET))
            require(decision[1] not in (auditor[1], restorer[1]), "decision credentials must be independent")
        worker = None
        if cutover or phase in ("recommission-worker-check", "recommission-stage-work", "recommission-seal-work"):
            worker = (WORKER, setting(WORKER_PASSWORD, GO_SECRET))
            require(worker[1] not in (auditor[1], restorer[1]), "Worker credentials must be independent")
        signer = None
        if phase in ("cutover-authorize", "cutover-verify", "cutover-overgrant", "cutover-runtime") or report_catalog:
            signer = (CUTOVER, setting(CUTOVER_PASSWORD, GO_SECRET))
            require(signer[1] not in (auditor[1], restorer[1], worker[1]), "cutover credentials must be independent")
        runtime = {}
        if phase in ("cutover-overgrant", "cutover-runtime") or report_catalog:
            runtime = {CUTOVER_API: setting(CUTOVER_API_PASSWORD, GO_SECRET),
                       CUTOVER_WORKER: setting(CUTOVER_WORKER_PASSWORD, GO_SECRET)}
            require(len({auditor[1], restorer[1], worker[1], signer[1], *runtime.values()}) == 6,
                    "runtime credentials must be independent")
            require(self.state.get("host_id"), "missing persisted ScyllaDB node identity")
        closed = {ADMIN: (True, False), STAGER: (False, False), READER: (False, False), AUDITOR: (False, True)}
        catalog = dict(closed, **{ADMIN: (True, True)})
        apply = dict(closed, **{RESTORER: (False, True)})
        verify = dict(closed, **{RESTORER: (False, False)})
        install = dict(verify, **{ADMIN: (True, True)})
        authorize = dict(verify, **{DECISION: (False, True)})
        commissioned = dict(verify, **{WORKER: (False, True)})
        staging = dict(commissioned, **{ADMIN: (True, True)})
        retired = dict(verify, **{WORKER: (False, False)})
        installing = dict(retired, **{ADMIN: (True, True)})
        signing = dict(retired, **{CUTOVER: (False, True)})
        active = {**retired, **dict.fromkeys(runtime, (False, True))}
        offline = {**retired, **dict.fromkeys(runtime, (False, False))}
        report_installing = {**offline, ADMIN: (True, True)}
        before, after = {"catalog": (closed, catalog), "apply": (catalog, apply), "verify": (apply, verify),
                         "recommission-catalog": (verify, install), "recommission-authorize": (install, authorize),
                         "recommission-verify": (authorize, verify), "recommission-worker-check": (verify, commissioned),
                         "recommission-stage-work": (commissioned, staging), "recommission-seal-work": (staging, commissioned),
                         "cutover-catalog": (commissioned, installing), "cutover-authorize": (installing, signing),
                         "cutover-verify": (signing, retired),
                         "cutover-overgrant": (retired, active), "cutover-runtime": (active, active),
                         "cutover-report-install": (active, report_installing), "cutover-report-verify": (report_installing, offline),
                         "cutover-report-reopen": (offline, active), "cutover-scope-install": (active, report_installing),
                         "cutover-scope-verify": (report_installing, offline), "cutover-scope-reopen": (offline, active),
                         "cutover-insight-install": (active, report_installing), "cutover-insight-verify": (report_installing, offline),
                         "cutover-insight-reopen": (offline, active), "cutover-native-report-install": (active, report_installing),
                         "cutover-native-report-verify": (report_installing, offline), "cutover-native-report-reopen": (offline, active),
                         "cutover-run-family-install": (active, report_installing), "cutover-run-family-verify": (report_installing, offline),
                         "cutover-run-family-reopen": (offline, active), "cutover-run-family-freeze": (active, offline),
                         "cutover-run-family-return-seal": (offline, report_installing),
                         "cutover-run-family-return-verify": (report_installing, offline)}[phase]
        release = 28 if decision or worker else (26 if phase == "catalog" else 27)
        self.ready("product", auditor)
        self.step = "admitting original fixture role and catalog state"
        self.roles(before, auditor)
        self.release(release, auditor)
        if phase in ("recommission-stage-work", "recommission-seal-work"):
            output = self.cql(f"SELECT instance_id FROM {KEYSPACE}.mantis_execution_engine_instances LIMIT 1;", credentials=auditor)
            require(not table_rows(output, ("instance_id",)) and re.search(r"(?m)^\s*\(0 rows?\)\s*$", output),
                    "fixture workload maintenance requires all execution processes offline")
        evidence = {}
        if recommission:
            digest = self.recommission_evidence(phase, auditor)
            if digest:
                evidence["decision_sha256"] = digest
        if cutover:
            evidence = self.cutover_evidence(phase, auditor)
        expected = evidence.get("runtime_tables", {})
        if phase.startswith(("cutover-insight-", "cutover-native-report-", "cutover-run-family-")):
            expected = {**expected, CUTOVER_API: [*expected[CUTOVER_API], *CUTOVER_SCOPE_TABLES]}
        if phase.startswith(("cutover-native-report-", "cutover-run-family-")):
            expected = {**expected, CUTOVER_API: [*expected[CUTOVER_API], *CUTOVER_INSIGHT_TABLES]}
        if phase.startswith("cutover-run-family-"):
            expected = {**expected, CUTOVER_API: [*expected[CUTOVER_API], *CUTOVER_NATIVE_API_TABLES],
                        CUTOVER_WORKER: [*expected[CUTOVER_WORKER], *CUTOVER_NATIVE_WORKER_TABLES]}
        if phase in ("cutover-run-family-freeze", "cutover-run-family-return-seal", "cutover-run-family-return-verify"):
            expected = {**expected, CUTOVER_API: [*expected[CUTOVER_API], *CUTOVER_FAMILY_API_TABLES],
                        CUTOVER_WORKER: [*expected[CUTOVER_WORKER], *CUTOVER_FAMILY_WORKER_TABLES]}
        if runtime:
            # Keep the negative control separate from the immutable decision.
            # Re-read precisely this one extra grant before revoking it.
            excessive = {**expected, CUTOVER_API: [*expected[CUTOVER_API], CUTOVER_TABLE]}
            if phase == "cutover-overgrant":
                expected = excessive
        self.record(phase=phase + "-pending")
        self.stop("product")
        self.start("socket")
        self.ready("socket")
        self.step = "checking isolated fixture role and catalog state"
        self.roles(before)
        self.release(release)
        if recommission:
            require(self.recommission_evidence(phase) == digest, "fixture decision changed before isolated maintenance")
        if cutover:
            require(self.cutover_evidence(phase) == evidence, "fixture cutover evidence changed before isolated maintenance")
        self.check_container("socket")
        self.step = f"performing isolated {phase} role changes"
        if phase in ("catalog", "recommission-catalog", "recommission-stage-work"):
            self.cql(f"ALTER ROLE {ADMIN} WITH LOGIN=true;")
        elif phase == "cutover-overgrant":
            for role, password in runtime.items():
                tables = expected[role]
                grants = "\n".join(f"GRANT MODIFY ON TABLE {KEYSPACE}.{table} TO {role};" for table in tables)
                self.cql(f"CREATE ROLE {role} WITH LOGIN=true AND SUPERUSER=false AND PASSWORD='{password}';\n"
                         f"GRANT SELECT ON KEYSPACE {KEYSPACE} TO {role};\n" + grants)
                self.exact_grants(role, tables)
                self.roles({role: (False, True)}, of=role)
        elif phase == "cutover-runtime":
            for role, tables in excessive.items():
                self.exact_grants(role, tables)
                self.roles({role: (False, True)}, of=role)
            self.cql(f"REVOKE MODIFY ON TABLE {KEYSPACE}.{CUTOVER_TABLE} FROM {CUTOVER_API};")
            for role, tables in expected.items():
                self.exact_grants(role, tables)
        elif report_catalog:
            for role, tables in expected.items():
                self.exact_grants(role, tables)
            added_grants = {"cutover-scope-reopen": {CUTOVER_API: CUTOVER_SCOPE_TABLES},
                            "cutover-insight-reopen": {CUTOVER_API: CUTOVER_INSIGHT_TABLES},
                            "cutover-native-report-reopen": {CUTOVER_API: CUTOVER_NATIVE_API_TABLES,
                                                              CUTOVER_WORKER: CUTOVER_NATIVE_WORKER_TABLES},
                            "cutover-run-family-reopen": {CUTOVER_API: CUTOVER_FAMILY_API_TABLES,
                                                           CUTOVER_WORKER: CUTOVER_FAMILY_WORKER_TABLES}}.get(phase, {})
            for role, tables in added_grants.items():
                self.cql("\n".join(f"GRANT MODIFY ON TABLE {KEYSPACE}.{table} TO {role};" for table in tables))
                expected = {**expected, role: [*expected[role], *tables]}
                self.exact_grants(role, expected[role])
            for role in (ADMIN, *runtime):
                if before[role] != after[role]:
                    self.cql(f"ALTER ROLE {role} WITH LOGIN={str(after[role][1]).lower()};")
        elif phase == "cutover-catalog":
            self.exact_grants(WORKER)
            self.roles({WORKER: (False, True)}, of=WORKER)
            self.cql(f"ALTER ROLE {WORKER} WITH LOGIN=false;\nALTER ROLE {ADMIN} WITH LOGIN=true;")
        elif phase in ("apply", "recommission-authorize", "cutover-authorize"):
            (role, password), tables = {"apply": (restorer, TABLES), "recommission-authorize": (decision, (DECISION_TABLE,)),
                                        "cutover-authorize": (signer, (CUTOVER_TABLE,))}[phase]
            grants = "\n".join(f"GRANT {permission} ON TABLE {KEYSPACE}.{table} TO {role};"
                               for table in tables for permission in ("SELECT", "MODIFY"))
            self.cql(f"ALTER ROLE {ADMIN} WITH LOGIN=false;\n"
                     f"CREATE ROLE {role} WITH LOGIN=true AND SUPERUSER=false AND PASSWORD='{password}';\n" + grants)
            self.exact_grants(role, tables)
            if decision or signer:
                self.roles({role: (False, True)}, of=role)
        elif phase == "verify":
            evidence["restore_sha256"] = check_journal(self.cql(f"SELECT scope,receipt FROM {KEYSPACE}.{JOURNAL};"))
            self.cql(f"ALTER ROLE {RESTORER} WITH LOGIN=false;")
        elif phase == "recommission-worker-check":
            grants = "\n".join(f"GRANT MODIFY ON TABLE {KEYSPACE}.{table} TO {WORKER};" for table in WORKER_TABLES)
            self.cql(f"CREATE ROLE {WORKER} WITH LOGIN=true AND SUPERUSER=false AND PASSWORD='{worker[1]}';\n"
                     f"GRANT SELECT ON KEYSPACE {KEYSPACE} TO {WORKER};\n" + grants)
            self.exact_grants(WORKER)
            self.roles({WORKER: (False, True)}, of=WORKER)
        elif phase == "recommission-seal-work":
            self.cql(f"ALTER ROLE {ADMIN} WITH LOGIN=false;")
        else:
            role, table = (CUTOVER, CUTOVER_TABLE) if cutover else (DECISION, DECISION_TABLE)
            self.exact_grants(role, (table,))
            self.roles({role: (False, True)}, of=role)
            self.cql(f"DROP ROLE {role};")
        self.roles(after)
        self.stop("socket")
        self.start("product")
        self.ready("product", auditor)
        self.step = "verifying reopened TLS fixture roles and drained clients"
        self.roles(after, auditor)
        if recommission:
            require(self.recommission_evidence(phase, auditor) == digest, "fixture decision changed across maintenance")
        if cutover:
            self.release(release, auditor)
            require(self.cutover_evidence(phase, auditor) == evidence, "fixture cutover evidence changed across maintenance")
        login = {"catalog": admin, "apply": restorer, "recommission-catalog": admin,
                 "recommission-authorize": decision, "recommission-worker-check": worker,
                 "recommission-stage-work": admin, "cutover-catalog": admin, "cutover-authorize": signer,
                 "cutover-report-install": admin, "cutover-scope-install": admin, "cutover-insight-install": admin,
                 "cutover-native-report-install": admin, "cutover-run-family-install": admin,
                 "cutover-run-family-return-seal": admin}.get(phase)
        if login is not None:
            self.identity(login)
        if worker and not cutover:
            self.exact_grants(WORKER, credentials=worker)
            self.roles({WORKER: (False, True)}, worker, of=WORKER)
        for role, password in runtime.items():
            if not after[role][1]:
                continue
            credentials = (role, password)
            self.identity(credentials)
            self.exact_grants(role, expected[role], credentials=credentials)
            self.roles({role: (False, True)}, credentials, of=role)
        denied = {"catalog": [], "apply": [admin], "verify": [admin, restorer],
                  "recommission-catalog": [restorer], "recommission-authorize": [admin, restorer],
                  "recommission-verify": [admin, restorer, decision], "recommission-worker-check": [admin, restorer],
                  "recommission-stage-work": [restorer], "recommission-seal-work": [admin, restorer],
                  "cutover-catalog": [restorer, worker], "cutover-authorize": [admin, restorer, worker],
                  "cutover-verify": [admin, restorer, worker, signer],
                  "cutover-overgrant": [admin, restorer, worker, signer],
                  "cutover-runtime": [admin, restorer, worker, signer],
                  "cutover-report-install": [restorer, worker, signer, *runtime.items()],
                  "cutover-report-verify": [admin, restorer, worker, signer, *runtime.items()],
                  "cutover-report-reopen": [admin, restorer, worker, signer],
                  "cutover-scope-install": [restorer, worker, signer, *runtime.items()],
                  "cutover-scope-verify": [admin, restorer, worker, signer, *runtime.items()],
                  "cutover-scope-reopen": [admin, restorer, worker, signer],
                  "cutover-insight-install": [restorer, worker, signer, *runtime.items()],
                  "cutover-insight-verify": [admin, restorer, worker, signer, *runtime.items()],
                  "cutover-insight-reopen": [admin, restorer, worker, signer],
                  "cutover-native-report-install": [restorer, worker, signer, *runtime.items()],
                  "cutover-native-report-verify": [admin, restorer, worker, signer, *runtime.items()],
                  "cutover-native-report-reopen": [admin, restorer, worker, signer],
                  "cutover-run-family-install": [restorer, worker, signer, *runtime.items()],
                  "cutover-run-family-verify": [admin, restorer, worker, signer, *runtime.items()],
                  "cutover-run-family-reopen": [admin, restorer, worker, signer],
                  "cutover-run-family-freeze": [admin, restorer, worker, signer, *runtime.items()],
                  "cutover-run-family-return-seal": [restorer, worker, signer, *runtime.items()],
                  "cutover-run-family-return-verify": [admin, restorer, worker, signer, *runtime.items()]}
        for credentials in denied[phase]:
            require(self.cql("SELECT host_id FROM system.local;", credentials=credentials, allow_failure=True),
                    "retired fixture credential did not return an explicit authentication refusal")
        if cutover or phase in ("verify", "recommission-verify", "recommission-worker-check", "recommission-seal-work"):
            clients = self.cql("SELECT username FROM system.clients;", credentials=auditor)
            require(all(row == (AUDITOR,) for row in table_rows(clients, ("username",))),
                    "fixture still has an authenticated non-auditor client")
        self.record(phase=phase, **evidence)

    def historical_transition(self, phase):
        require(self.state["phase"] == HISTORICAL_PREVIOUS[phase] and self.state["mode"] == "product",
                "fixture historical maintenance phase is stale, interrupted or out of order")
        require(os.getenv(FIXTURE + "KEYSPACE") == KEYSPACE and os.getenv(FIXTURE + "ADMIN_USERNAME") == ADMIN,
                "historical maintenance requires the exact disposable keyspace and administrator")
        plan_file = Path(os.getenv(CONTROL + "HISTORICAL_PLAN_FILE", "")).resolve(strict=True)
        require(plan_file.is_relative_to(self.root / "test-tmp"), "historical maintenance requires the owned fixture plan")
        raw = private_file(plan_file, secret=True)
        plan = json.loads(raw)
        require(isinstance(plan, dict), "historical maintenance requires a fixture plan object")
        counts = plan.get("nativeRowCounts")
        require(plan.get("kind") == "scylladb-mysql-runtime-restore-plan" and plan.get("version") == 3
                and plan.get("runtimeWriterAuthorized") is False and isinstance(counts, dict)
                and HISTORICAL_PROOF in counts and counts.keys() <= HISTORICAL_TABLES
                and all(type(count) is int and count > 0 for count in counts.values()),
                "historical maintenance received an unrelated plan or table inventory")
        source = plan["binding"]["source"]
        require(isinstance(source, dict) and source.get("projectId") == HISTORICAL_PROJECT and source.get("keyspace") == KEYSPACE,
                "historical maintenance plan targets another project or keyspace")
        identity = sha(raw)
        require(phase == "historical-apply" or self.state.get("historical_plan_sha256") == identity,
                "historical maintenance plan changed after provisioning")
        admin = (ADMIN, setting(FIXTURE + "ADMIN_PASSWORD", BOOTSTRAP_SECRET))
        auditor = (AUDITOR, setting(CONTROL + "AUDITOR_PASSWORD", GO_SECRET))
        restorer = (HISTORICAL_RESTORER, setting("MANTIS_EXECUTION_SCYLLADB_RUNTIME_RESTORE_RESTORER_PASSWORD", GO_SECRET))
        require(auditor[1] != restorer[1], "historical fixture credentials must be independent")
        closed = {ADMIN: (True, False), STAGER: (False, False), READER: (False, False), AUDITOR: (False, True)}
        enabled = dict(closed, **{HISTORICAL_RESTORER: (False, True)})
        locked = dict(closed, **{HISTORICAL_RESTORER: (False, False)})
        before, after = {"historical-apply": (closed, enabled), "historical-verify": (enabled, locked),
                         "historical-publish": (locked, enabled), "historical-seal": (enabled, closed)}[phase]
        tables = tuple(sorted(counts))
        self.ready("product", auditor)
        self.roles(before, auditor)
        self.record(phase=phase + "-pending", historical_plan_sha256=identity)
        self.stop("product")
        self.start("socket")
        self.ready("socket")
        self.roles(before)
        self.check_container("socket")
        self.step = f"performing isolated {phase} role change"
        if phase == "historical-apply":
            grants = "\n".join(f"GRANT {permission} ON TABLE {KEYSPACE}.{table} TO {HISTORICAL_RESTORER};"
                               for table in tables for permission in ("SELECT", "MODIFY"))
            self.cql(f"CREATE ROLE {HISTORICAL_RESTORER} WITH LOGIN=true AND SUPERUSER=false AND PASSWORD='{restorer[1]}';\n" + grants)
            self.exact_grants(HISTORICAL_RESTORER, tables)
        elif phase == "historical-verify":
            self.exact_grants(HISTORICAL_RESTORER, tables)
            self.cql(f"ALTER ROLE {HISTORICAL_RESTORER} WITH LOGIN=false;")
        elif phase == "historical-publish":
            self.exact_grants(HISTORICAL_RESTORER, tables)
            revocations = "\n".join(f"REVOKE {permission} ON TABLE {KEYSPACE}.{table} FROM {HISTORICAL_RESTORER};"
                                    for table in tables if table != HISTORICAL_PROOF for permission in ("SELECT", "MODIFY"))
            self.cql(revocations + f"\nALTER ROLE {HISTORICAL_RESTORER} WITH LOGIN=true;")
            self.exact_grants(HISTORICAL_RESTORER, (HISTORICAL_PROOF,))
        else:
            self.exact_grants(HISTORICAL_RESTORER, (HISTORICAL_PROOF,))
            self.cql(f"DROP ROLE {HISTORICAL_RESTORER};")
        self.roles(after)
        self.stop("socket")
        self.start("product")
        self.ready("product", auditor)
        self.roles(after, auditor)
        if after == enabled:
            self.identity(restorer)
            self.exact_grants(HISTORICAL_RESTORER, tables if phase == "historical-apply" else (HISTORICAL_PROOF,), credentials=restorer)
        else:
            require(self.cql("SELECT host_id FROM system.local;", credentials=restorer, allow_failure=True),
                    "retired historical restorer did not return an explicit authentication refusal")
        require(self.cql("SELECT host_id FROM system.local;", credentials=admin, allow_failure=True),
                "historical maintenance reopened the administrator login")
        clients = self.cql("SELECT username FROM system.clients;", credentials=auditor)
        require(all(row == (AUDITOR,) for row in table_rows(clients, ("username",))),
                "fixture still has an authenticated non-auditor client")
        self.record(phase=phase)

    def cleanup(self):
        item = self.inspect("container", self.name, missing=True)
        if item is not None:
            require(self.state.get("container") in (None, item["Id"]), "cleanup found a different fixture container ID")
            self.owned_container(item, self.state["mode"])
            self.checked("container", "rm", "--force", item["Id"])
        if self.inspect("network", self.network, missing=True) is not None:
            self.owned_network(set())
            self.checked("network", "rm", self.network)
        if self.inspect("volume", self.volume, missing=True) is not None:
            self.owned_volume(set())
            self.checked("volume", "rm", self.volume)
        self.record(phase="cleaned", container=None)


def main():
    require(len(sys.argv) == 2 and sys.argv[1] in ("bootstrap", *PREVIOUS, *HISTORICAL_PREVIOUS, "cleanup"),
            "expected a fixture bootstrap, restore, recommission, cutover or cleanup phase")
    phase = sys.argv[1]
    fixture = Fixture()
    with (fixture.root / "lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if phase == "cleanup" and not fixture.state_path.exists():
            return
        if phase != "bootstrap":
            fixture.state = json.loads(private_file(fixture.state_path, secret=True))
            require(re.fullmatch(r"[0-9a-f]{32}", fixture.state["nonce"]) and fixture.state["port"] == fixture.port,
                    "fixture ownership state is missing or bound to a different port")
        try:
            if phase == "bootstrap":
                fixture.bootstrap()
            elif phase == "cleanup":
                fixture.cleanup()
            elif phase in HISTORICAL_PREVIOUS:
                fixture.historical_transition(phase)
            else:
                fixture.transition(phase)
        except (Refusal, OSError, ValueError, KeyError, IndexError, subprocess.TimeoutExpired) as error:
            # Any partial maintenance phase can only be inspected and cleaned.
            # If an unverified product container was started, close its port.
            if str(fixture.state.get("phase", "")).endswith("-pending") and fixture.state.get("mode") == "product":
                try:
                    container = fixture.inspect("container", fixture.name, missing=True)
                    if container is not None and container["State"]["Running"] and container["Id"] == fixture.state.get("container"):
                        fixture.owned_container(container, "product")
                        fixture.checked("container", "stop", "--time", "20", container["Id"], timeout=25)
                except (Refusal, OSError, ValueError, KeyError, subprocess.TimeoutExpired):
                    print("fixture could not close the pending product container", file=sys.stderr)
            reason = str(error) if isinstance(error, Refusal) else type(error).__name__
            raise Refusal(f"{fixture.step} failed ({reason})") from None
        if phase == "cleanup":
            print("restore socket fixture cleanup removed owned Docker resources")
        else:
            print(f"restore socket fixture {phase} verified owned Docker resources, persistent node {fixture.state['host_id']}, and loopback TLS")


if __name__ == "__main__":
    try:
        main()
    except (Refusal, OSError, ValueError, KeyError, subprocess.TimeoutExpired) as error:
        # Only controlled diagnostics are emitted. Docker and cqlsh output and
        # exceptions may contain passwords or CQL and stay in captured streams.
        message = str(error) if isinstance(error, Refusal) else type(error).__name__
        print(f"restore socket fixture: {message}", file=sys.stderr)
        sys.exit(1)
