#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-only

"""Run the hosted Linux ARM64 default-AIO MySQL execution capacity fixture."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import re
import secrets
import shutil
import signal
import socket
import subprocess
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import build_opener, HTTPRedirectHandler, ProxyHandler, Request

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
IMAGE = "mysql@sha256:2873e8d2292fdea6a376f8abb7b09ec40f9b9a89ceb670c5a876402f74b0e61a"
VERSION = "8.4.13"
DATABASE = "mantis_test_execution_capacity"
TOPOLOGY = "GitHub-hosted Linux ARM64 single host, one MySQL container with native InnoDB AIO, two Execution APIs and one native Runner"
ROUNDS, RUNS, CONCURRENCY = 3, 100, 20
MIN_WRITE_SAMPLES = 20
WRITE_LIMIT_MS = 100
OPERATIONS = {"dispatch_create": 201, "read_run": 200, "dispatch_replay": 201, "read_dispatch_key": 200}
WRITE_OPERATIONS = ("dispatch_create", "dispatch_replay")
SAFE_ID = re.compile(r"^[a-zA-Z0-9_-]{1,128}$")
OUTAGE_ERROR = "credential_lookup_unavailable"
MYSQL_STATUS_COUNTERS = (
    "Innodb_data_fsyncs", "Innodb_os_log_fsyncs", "Innodb_os_log_written",
    "Innodb_log_waits", "Innodb_row_lock_waits", "Innodb_row_lock_time",
    "Innodb_buffer_pool_wait_free", "Innodb_buffer_pool_reads",
)
CPU_TIME_FIELDS = ("user", "nice", "system", "idle", "iowait", "irq", "softirq", "steal")
CGROUP_CPU_FIELDS = ("usage_usec", "nr_periods", "nr_throttled", "throttled_usec")


class FixtureError(RuntimeError):
    pass


def require(condition, message):
    if not condition:
        raise FixtureError(message)


def dump(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")


def free_port():
    with socket.socket() as server:
        server.bind(("127.0.0.1", 0))
        return server.getsockname()[1]


def wait_for(check, description, seconds, interval=0.35):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(interval)
    raise FixtureError(f"Timed out waiting for {description}")


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def request(origin, route, token=None, payload=None):
    headers = {"Accept": "application/json", "Origin": origin}
    if token is not None:
        headers["Authorization"] = "Bearer " + token
    data = None
    if payload is not None:
        data = json.dumps(payload).encode()
        headers["Content-Type"] = "application/json"
    try:
        response = build_opener(ProxyHandler({}), NoRedirect()).open(
            Request(origin + route, data=data, headers=headers), timeout=8)
    except HTTPError as error:
        response = error
    except (URLError, TimeoutError):
        return None, {}, ""
    with response:
        try:
            raw = json.load(response)
            body = raw if isinstance(raw, dict) else {}
        except (ValueError, OSError):
            body = {}
        # The Execution API sends each measurement in a separate header field.
        timing = ", ".join(response.headers.get_all("Server-Timing", []))
        return response.code, body, timing


def status_code(reply):
    return {"status": reply[0], "code": reply[1].get("code")}


def lookup(config, key):
    return f"/api/runs/by-dispatch-key/{quote(key, safe='')}?" + urlencode({"projectId": config["project"]})


def dispatch(config, key, title):
    return {"projectId": config["project"], "workflowId": config["workflow"], "runnerId": config["runner"],
            "dispatchKey": key, "input": title}


def same_run(config, reply, expected_id, expected_status=200):
    status, run, timing = reply
    context = run.get("executionContext", {})
    metrics = [entry.strip() for entry in timing.split(",") if entry.split(";", 1)[0].strip() == "execution_system"]
    service = re.fullmatch(r"execution_system;\s*dur\s*=\s*([0-9]+(?:\.[0-9]+)?)", metrics[0]) if len(metrics) == 1 else None
    return status == expected_status and run.get("id") == expected_id and isinstance(expected_id, str) and SAFE_ID.fullmatch(expected_id) is not None and (
        run.get("workflowId") == config["workflow"] and isinstance(context, dict) and context.get("projectId") == config["project"] and
        context.get("executionRunnerId") == config["runner"] and
        service is not None and float(service[1]) > 0
    )


def verify_round(report, batch, config, exit_code):
    """Require all four operation cohorts; independently verify the strict write gate."""
    require(report.get("format") == "mantis-execution-capacity-v1" and
            report.get("target", {}).get("backend") == "mysql" and
            report.get("target", {}).get("backend_version") == VERSION and
            report.get("target", {}).get("topology") == TOPOLOGY,
            "The harness returned the wrong backend or topology")
    expected_fixture = {"project_id": config["project"], "workflow_id": config["workflow"],
                        "runner_id": config["runner"], "batch": batch}
    require(report.get("fixture") == expected_fixture and report.get("target", {}).get("origin") == config["observer"],
            "The harness returned the wrong Runner or API fixture")
    require(report.get("workload") == {"runs": RUNS, "concurrency": CONCURRENCY, "request_timeout_ms": 15000} and
            report.get("timing", {}).get("service_metric") == "execution_system" and
            report.get("timing", {}).get("percentile_method") == "nearest_rank" and
            report.get("preflight") == {"attempted": RUNS, "verified_absent_with_timing": RUNS} and
            report.get("errors") == [], "The harness did not verify all fresh keys and the scheduled workload")
    keys = {f"execution-capacity-{batch}-{index:04}" for index in range(1, RUNS + 1)}
    identities = {}
    metrics = {}
    for operation, status in OPERATIONS.items():
        result = report.get("operations", {}).get(operation, {})
        samples = result.get("samples", [])
        require(result.get("attempted") == result.get("verified") == result.get("service", {}).get("samples") ==
                result.get("client_round_trip", {}).get("samples") == len(samples) == RUNS,
                f"Incomplete {operation} cohort")
        cohort = {}
        for sample in samples:
            key, run_id, latency = sample.get("dispatch_key"), sample.get("run_id"), sample.get("service_ms")
            round_trip = sample.get("client_round_trip_ms")
            require(key in keys and key not in cohort and SAFE_ID.fullmatch(run_id or "") and
                    sample.get("verified") is True and sample.get("errors") == [] and sample.get("http_status") == status and
                    type(latency) in (int, float) and math.isfinite(latency) and latency > 0 and
                    type(round_trip) in (int, float) and math.isfinite(round_trip) and round_trip > 0,
                    f"Invalid {operation} receipt or timing")
            cohort[key] = run_id
        if operation == "dispatch_create":
            identities = cohort
            require(len(set(cohort.values())) == RUNS, "Two fresh keys share a Run ID")
        else:
            require(cohort == identities, f"{operation} changed an original Run ID")
        service_p95 = sorted(sample["service_ms"] for sample in samples)[math.ceil(0.95 * RUNS) - 1]
        client_p95 = sorted(sample["client_round_trip_ms"] for sample in samples)[math.ceil(0.95 * RUNS) - 1]
        require(result["service"].get("p95_ms") == service_p95 and result["client_round_trip"].get("p95_ms") == client_p95,
                f"{operation} reported the wrong p95")
        metrics[operation] = {"service_p95_ms": service_p95, "client_round_trip_p95_ms": client_p95}
    gate = report.get("write_gate", {})
    expected = {operation: {"service_p95_ms": metrics[operation]["service_p95_ms"],
                            "passed": metrics[operation]["service_p95_ms"] < WRITE_LIMIT_MS}
                for operation in WRITE_OPERATIONS}
    passed = all(item["passed"] for item in expected.values())
    require(gate.get("operations") == expected and gate.get("service_p95_strictly_below_ms") == WRITE_LIMIT_MS and
            gate.get("minimum_samples_per_operation") == MIN_WRITE_SAMPLES and gate.get("reason") is None and
            gate.get("status") == ("passed" if passed else "failed") and exit_code == (0 if passed else 1),
            "Harness exit/status does not agree with the strict service p95 gate")
    return identities, metrics, passed


class Fixture:
    def __init__(self, root, evidence):
        self.root, self.evidence = root, evidence
        self.name = "mantis-mysql-capacity-" + secrets.token_hex(8)
        self.container = ""
        self.children = []
        self.secrets = []
        self.docker = ["docker", "--host", "unix:///var/run/docker.sock"]
        home = root / "home"
        home.mkdir()
        self.env = {"PATH": os.environ["PATH"], "HOME": str(home), "TMPDIR": str(root), "LC_ALL": "C",
                    "GIN_MODE": "release", "AGENTFLOW_AUTH_REQUIRED": "true", "AGENTFLOW_ALLOW_SIGNUP": "true",
                    "AGENTFLOW_SESSION_SECRET": self.secret(), "AGENTFLOW_SCHEDULER_ENABLED": "false",
                    "AGENTFLOW_DRAIN_TIMEOUT": "4s"}
        # No inherited application settings, Redis configuration, services,
        # proxies or Docker endpoint. The only backend launched is MySQL.

    def secret(self):
        value = secrets.token_hex(24)
        self.secrets.append(value)
        return value

    def capture(self, args, *, data=None, timeout=90, env=None):
        try:
            return subprocess.run(args, cwd=self.root, env={**self.env, **(env or {})}, input=data, text=True,
                                  stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=timeout)
        except (OSError, subprocess.TimeoutExpired) as error:
            raise FixtureError(f"Fixture subprocess {Path(args[0]).name} could not finish: {type(error).__name__}") from None

    def command(self, args, label, **options):
        result = self.capture(args, **options)
        (self.root / (label + ".log")).write_text(result.stdout + result.stderr, encoding="utf-8")
        require(result.returncode == 0, f"{label} exited {result.returncode}")
        return result.stdout.strip()

    def start(self, args, label, settings=None):
        with (self.root / (label + ".log")).open("wb") as stream:
            child = subprocess.Popen(args, cwd=self.root, env={**self.env, **(settings or {})}, stdout=stream, stderr=subprocess.STDOUT)
        self.children.append((label, child))
        return child

    def initialize_mysql(self):
        server = self.command(self.docker + ["info", "--format", "{{.OSType}} {{.Architecture}} {{.ServerVersion}}"], "docker-server")
        host = server.split()
        require(len(host) == 3 and host[0] == "linux" and host[1] in ("aarch64", "arm64"),
                "The Docker daemon must be the local Linux ARM64 host")
        image = self.command(self.docker + ["image", "inspect", "--format", "{{.Os}} {{.Architecture}} {{.Id}}", IMAGE], "mysql-image")
        require(image.split()[:2] == ["linux", "arm64"], "The pinned MySQL image must be Linux ARM64")
        self.port = free_port()
        self.installer_password, self.runtime_password = self.secret(), self.secret()
        password = self.root / "root.password"
        password.write_text(self.secret() + "\n", encoding="utf-8")
        password.chmod(0o600)
        values = self.root / "mysql.env"
        values.write_text(f"MYSQL_DATABASE={DATABASE}\nMYSQL_USER=fixture_installer\n"
                          f"MYSQL_PASSWORD={self.installer_password}\n"
                          "MYSQL_ROOT_PASSWORD_FILE=/run/mantis-fixture/root.password\n", encoding="utf-8")
        values.chmod(0o600)
        self.container = self.command(self.docker + ["run", "-d", "--pull=never", "--platform", "linux/arm64",
                                     "--name", self.name, "--label", f"io.mantis.fixture={self.name}",
                                     "--env-file", str(values),
                                     "--mount", f"type=bind,src={password},dst=/run/mantis-fixture/root.password,readonly",
                                     "--publish", f"127.0.0.1:{self.port}:3306", IMAGE], "mysql-start")
        require(re.fullmatch(r"[a-f0-9]{64}", self.container), "Docker did not return a container ID")
        startup = self.mysql_ready("initial")
        self.command(self.mysql_args(), "mysql-runtime-grant", data=
                     f"CREATE USER 'fixture_runtime'@'%' IDENTIFIED BY '{self.runtime_password}';\n"
                     f"GRANT SELECT, INSERT, UPDATE, DELETE ON {DATABASE}.* TO 'fixture_runtime'@'%';\n")
        return startup | {"image": IMAGE, "image_id": image.split()[2], "host": server,
                          "bind": f"127.0.0.1:{self.port}", "native_aio_requested_by_flag": False,
                          "redis_services": 0}

    def mysql_args(self):
        # Password never appears in argv or in uploaded evidence.
        return self.docker + ["exec", "-i", self.container, "sh", "-ec",
                             'export MYSQL_PWD="$(cat /run/mantis-fixture/root.password)"; '
                             'exec mysql --protocol=socket -uroot -BN']

    def mysql_ready(self, phase):
        sql = ("SELECT VERSION(), @@GLOBAL.innodb_use_native_aio, @@GLOBAL.innodb_flush_log_at_trx_commit, "
               "@@GLOBAL.sync_binlog, @@GLOBAL.max_allowed_packet;")

        def try_query():
            try:
                with socket.create_connection(("127.0.0.1", self.port), timeout=1) as client:
                    if not client.recv(1):
                        return None
            except OSError:
                return None
            out = self.capture(self.mysql_args(), data=sql, timeout=8)
            return out.stdout.strip() if out.returncode == 0 else None

        value = wait_for(try_query, f"published MySQL TCP and authenticated administrative query ({phase})", 120)
        ports = self.command(self.docker + ["port", self.container, "3306/tcp"], f"mysql-port-{phase}")
        require(ports == f"127.0.0.1:{self.port}", "MySQL did not retain the expected loopback port")
        values = value.split("\t")
        require(len(values) == 5 and values[:2] == [VERSION, "1"],
                "MySQL is not the pinned 8.4.13 runtime with innodb_use_native_aio=1")
        return dict(zip(("version", "innodb_use_native_aio", "innodb_flush_log_at_trx_commit",
                         "sync_binlog", "max_allowed_packet"), values))

    def mysql_status_counters(self):
        # Never query a database supplied by the caller. Check the immutable
        # container ID, fixture label and loopback binding before socket access.
        binding = (r'{{index .Config.Labels "io.mantis.fixture"}}'
                   r'{{range (index .NetworkSettings.Ports "3306/tcp")}}{{printf "\n%s:%s" .HostIp .HostPort}}{{end}}')
        try:
            inspected = self.capture(self.docker + ["inspect", "--type", "container", "--format", binding,
                                                     self.container], timeout=2)
            if inspected.returncode != 0 or inspected.stdout.splitlines() != [self.name, f"127.0.0.1:{self.port}"]:
                return {}
            names = ", ".join(f"'{name}'" for name in MYSQL_STATUS_COUNTERS)
            observed = self.capture(self.mysql_args(), data=f"SHOW GLOBAL STATUS WHERE Variable_name IN ({names});", timeout=2)
        except FixtureError:
            return {}
        if observed.returncode != 0:
            return {}
        return read_counters(observed.stdout, MYSQL_STATUS_COUNTERS)

    def dsn(self, installer=False):
        user = "fixture_installer" if installer else "fixture_runtime"
        password = self.installer_password if installer else self.runtime_password
        return f"{user}:{password}@tcp(127.0.0.1:{self.port})/{DATABASE}?parseTime=true&timeout=2s&readTimeout=4s&writeTimeout=4s&charset=utf8mb4"

    def owns_container(self):
        result = self.capture(self.docker + ["ps", "-aq", "--no-trunc", "--filter", f"name=^/{self.name}$"], timeout=15)
        require(result.returncode == 0, "Could not verify the fixture container identity")
        ids = result.stdout.splitlines()
        if not ids:
            return False
        require(len(ids) == 1 and (not self.container or ids[0] == self.container), "Refusing to modify an unexpected container")
        self.container = ids[0]
        label = self.command(self.docker + ["inspect", "--format", '{{index .Config.Labels "io.mantis.fixture"}}',
                                           self.container], "mysql-ownership")
        require(label == self.name, "Refusing to modify a container without this fixture's ownership label")
        return True

    def close(self, diagnostic=False):
        clean = True
        processes = {}
        for label, child in reversed(self.children):
            try:
                if child.poll() is None:
                    child.terminate()
                    try:
                        child.wait(12)
                    except subprocess.TimeoutExpired:
                        clean = False
                        child.kill()
                        child.wait(8)
            except (OSError, subprocess.TimeoutExpired):
                clean = False
            processes[label] = child.returncode
            clean &= child.returncode == 0
        private_state_removed = all(not (self.root / "runner" / name).exists()
                                    for name in ("fixture.json", ".fixture.json", "runner.json"))
        runner_receipt = None
        if "runner-fixture" in processes:
            try:
                runner_receipt = json.loads((self.root / "runner" / "cleanup.json").read_text(encoding="utf-8"))
                clean &= runner_receipt == {"runnerExit": "exited (0)", "credentialRevoked": True}
            except (OSError, ValueError):
                clean = False
        try:
            if self.owns_container():
                if diagnostic:
                    try:
                        log = self.capture(self.docker + ["logs", "--tail", "100", self.container], timeout=10)
                        (self.root / "mysql-container.log").write_text(log.stdout + log.stderr, encoding="utf-8")
                    except (FixtureError, OSError):
                        pass
                self.command(self.docker + ["rm", "--force", "--volumes", self.container], "mysql-cleanup")
            removed = not self.owns_container()
        except FixtureError:
            removed = False
        dump(self.evidence / "cleanup.json", {"process_exit_codes": processes,
             "private_runner_state_removed": private_state_removed, "runner": runner_receipt,
             "container_removed": removed})
        for log in self.root.glob("*.log"):
            data = log.read_bytes()[-2_000_000:].decode(errors="replace")
            for value in self.secrets:
                data = data.replace(value, "[fixture secret redacted]")
            data = re.sub(r"\b(?:afp_|afr_)[a-zA-Z0-9_-]+", "[fixture token redacted]", data)
            (self.evidence / log.name).write_text(data, encoding="utf-8")
        return clean and removed and private_state_removed


def start_execution(fixture, binary, runner):
    flags = [str(binary), "-db-driver", "mysql"]
    fixture.command(flags + ["-db-action", "init"], "mysql-schema", env={"AGENTFLOW_MYSQL_DSN": fixture.dsn(True)})
    audit = fixture.command(flags + ["-db-action", "status"], "mysql-audit", env={"AGENTFLOW_MYSQL_DSN": fixture.dsn()})
    audit = json.loads(audit)
    require(audit.get("driver") == "mysql" and isinstance(audit.get("version"), int) and
            audit["version"] > 0 and audit["version"] == audit.get("target_version") and not audit.get("pending"),
            "Runtime credentials did not read the complete MySQL execution catalog")
    pair = {}
    for label, role in (("api", "all"), ("observer", "api")):
        addr = f"127.0.0.1:{free_port()}"
        child = fixture.start(flags + ["-role", role, "-addr", addr, "-workspaces", str(fixture.root / label)],
                              f"execution-{label}", {"AGENTFLOW_MYSQL_DSN": fixture.dsn(), "AGENTFLOW_INSTANCE_ID": fixture.name + "-" + label})
        pair[label] = (f"http://{addr}", child)
    require(len({item[0] for item in pair.values()}) == 2, "The fixture APIs must listen on different addresses")
    for url, child in pair.values():
        def api_ready():
            require(child.poll() is None, "Execution exited before its health check")
            status, body, _ = request(url, "/api/health")
            return status == 200 and body.get("pid") == child.pid
        wait_for(api_ready, "exact Execution process", 60)
        require(request(url, "/api/runs")[0] == 401, "Execution API accepted an anonymous request")
    api, observer = pair["api"][0], pair["observer"][0]
    state = fixture.root / "runner"
    child = fixture.start(["node", str(HERE / "execution-scylladb-capacity-fixture.mjs"),
                            "--profile", "mysql-linux", "--api", api, "--observer", observer,
                            "--runner", str(runner), "--state-dir", str(state)], "runner-fixture")

    def bound():
        require(child.poll() is None, "Runner fixture exited before project binding")
        path = state / "fixture.json"
        return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else None

    config = wait_for(bound, "authenticated real Runner and project grant", 75)
    require(config.get("api") == api and config.get("observer") == observer and
            all(SAFE_ID.fullmatch(config.get(key, "")) for key in ("project", "workflow", "runner")) and
            config.get("proof") == "mysql-capacity-runner-proof" and
            re.fullmatch(r"afp_[a-zA-Z0-9_-]+", config.get("token", "")), "The Runner bootstrap returned the wrong scope")
    fixture.secrets.append(config["token"])
    for url, _ in pair.values():
        require(request(url, "/api/runs", config["token"])[0] == 200 and
                request(url, "/api/runs", "afp_fixture_invalid_token")[0] == 401, "API bearer authentication was not enforced")
    return config, {"api": pair["api"][1].pid, "observer": pair["observer"][1].pid}


def settle(config, identities):
    pending = dict(identities)
    marker = config["proof"]

    def check():
        def ready(item):
            key, run_id = item
            reply = request(config["observer"], lookup(config, key), config["token"])
            if not same_run(config, reply, run_id):
                return None
            run = reply[1]
            if run.get("dispatchSettled") is True:
                node = (run.get("nodes") or {}).get("proof") or {}
                require(run.get("status") == "succeeded" and node.get("status") == "succeeded" and
                        marker in node.get("output", ""), f"Run {run_id} settled without its native Runner proof")
                return key
            return None

        with ThreadPoolExecutor(max_workers=8) as pool:
            for key in pool.map(ready, list(pending.items())):
                if key is not None:
                    del pending[key]
        return not pending

    wait_for(check, f"all {len(identities)} real Runner completions and outstanding task settlement", 150, interval=0.8)
    return len(identities)


def measure(fixture, config, batch, round_number):
    env = {"MANTIS_EXECUTION_CAPACITY_TOKEN": config["token"]}
    command = ["node", str(HERE / "execution-capacity.mjs"), "--execute", "--url", config["observer"],
               "--project", config["project"], "--workflow", config["workflow"], "--runner", config["runner"],
               "--batch", batch, "--backend", "mysql", "--backend-version", VERSION, "--topology", TOPOLOGY,
               "--runs", str(RUNS), "--concurrency", str(CONCURRENCY)]
    mysql_before = fixture.mysql_status_counters()
    before = host_load()
    result = fixture.capture(command, env=env, timeout=180)
    after = host_load()
    mysql_after = fixture.mysql_status_counters()
    (fixture.root / f"round-{round_number}-stderr.log").write_text(result.stderr, encoding="utf-8")
    require(config["token"] not in result.stdout, "Harness accidentally returned the private bearer token")
    path = fixture.evidence / f"round-{round_number}.json"
    path.write_text(result.stdout, encoding="utf-8")
    receipt = {"round": round_number, "load_before": before, "load_after": after, "benchmark_exit": result.returncode,
               "mysql_status_before": mysql_before, "mysql_status_after": mysql_after,
               "report_sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
    meta_path = fixture.evidence / f"round-{round_number}-host-and-gate.json"
    dump(meta_path, receipt)
    original, metrics, passed = verify_round(json.loads(result.stdout), batch, config, result.returncode)
    receipt |= {"complete": True, "write_gate_passed": passed, "metrics": metrics}
    dump(meta_path, receipt)
    receipt["settled_with_native_runner_proof"] = settle(config, original)
    dump(meta_path, receipt)
    print(f"Round {round_number}: create {metrics['dispatch_create']['service_p95_ms']} ms, "
          f"replay {metrics['dispatch_replay']['service_p95_ms']} ms, gate {'passed' if passed else 'failed'}", flush=True)
    return original, passed


def read_counters(rows, names):
    counters = {}
    for line in rows.splitlines():
        fields = line.split()
        if len(fields) == 2:
            name, value = fields
            if name in names and value.isascii() and value.isdecimal():
                counters[name] = int(value)
    return counters


def read_host_file(path):
    try:
        return path.read_text(encoding="ascii")
    except (OSError, UnicodeError):
        return ""


def host_activity(proc, cgroup):
    cpu = read_host_file(proc / "stat").partition("\n")[0].split()
    cpu_ticks = {}
    if cpu and cpu[0] == "cpu":
        for name, value in zip(CPU_TIME_FIELDS, cpu[1:]):
            if value.isascii() and value.isdecimal():
                cpu_ticks[name] = int(value)

    pressure = {}
    for resource in ("cpu", "io"):
        for line in read_host_file(proc / "pressure" / resource).splitlines():
            total = re.fullmatch(r"(some|full) .* total=([0-9]+)", line)
            if total:
                pressure[f"{resource}_{total[1]}"] = int(total[2])

    groups = read_host_file(proc / "self" / "cgroup").splitlines()
    path = next((Path(line[3:]) for line in groups if line.startswith("0::/")), None)
    cgroup_cpu = {}
    if path is not None and ".." not in path.parts:
        cgroup_cpu = read_counters(read_host_file(cgroup / path.relative_to("/") / "cpu.stat"), CGROUP_CPU_FIELDS)

    return {"cpu_time_ticks": cpu_ticks, "pressure_stall_total_usec": pressure, "benchmark_cgroup_cpu": cgroup_cpu}


def host_load():
    return {"load_average_1_5_15": os.getloadavg(), "logical_cpus": os.cpu_count(),
            "affinity_cpus": len(os.sched_getaffinity(0)), "sampled_unix": time.time(),
            **host_activity(Path("/proc"), Path("/sys/fs/cgroup"))}


def outage_and_recovery(fixture, config, originals):
    api, observer, token = config["api"], config["observer"], config["token"]
    probe_key = "mysql-outage-" + secrets.token_hex(8)
    probe = dispatch(config, probe_key, "MySQL outage probe")
    before = request(observer, lookup(config, probe_key), token)
    require(status_code(before) == {"status": 404, "code": "dispatch_not_found"}, "The outage probe key was not fresh")
    old_key, old_id = next(iter(originals.items()))
    require(fixture.owns_container(), "The isolated MySQL container is missing")
    receipt = {"original_receipts_expected": len(originals), "probe_key": probe_key, "outage": {}, "recovery": {}}
    path = fixture.evidence / "recovery.json"
    stopped = False
    try:
        fixture.command(fixture.docker + ["stop", "--time", "10", fixture.container], "mysql-stop")
        stopped = True
        state = fixture.command(fixture.docker + ["inspect", "--format", "{{.State.Status}}", fixture.container], "mysql-stopped-state")
        receipt["mysql_state_during_requests"] = state
        require(state == "exited", "MySQL was still running during the fault probe")
        receipt["outage"] = {
            "read": status_code(request(observer, lookup(config, old_key), token)),
            "write": status_code(request(api, "/api/runs/dispatch", token, probe)),
        }
        expected = {"status": 503, "code": OUTAGE_ERROR}
        require(receipt["outage"] == {"read": expected, "write": expected}, "API did not explicitly refuse read and write during the MySQL outage")
    finally:
        dump(path, receipt)
        if stopped:
            fixture.command(fixture.docker + ["start", fixture.container], "mysql-restart")
            receipt["mysql_after_restart"] = fixture.mysql_ready("recovery")
            dump(path, receipt)

    wait_for(lambda: same_run(config, request(observer, lookup(config, old_key), token), old_id), "original MySQL receipt recovery", 45)
    absent = status_code(request(observer, lookup(config, probe_key), token))
    require(absent == {"status": 404, "code": "dispatch_not_found"}, "The refused probe left a dispatch in MySQL")
    created = request(api, "/api/runs/dispatch", token, probe)
    replay = request(observer, "/api/runs/dispatch", token, probe)
    probe_id = created[1].get("id")
    invalid = request(observer, lookup(config, old_key), "afp_fixture_invalid_token")
    receipt["recovery"] = {"probe_absent": absent, "create": created[0], "replay": replay[0], "probe_id": probe_id,
                           "replay_id": replay[1].get("id"), "invalid_token_status": invalid[0]}
    dump(path, receipt)
    require(same_run(config, created, probe_id, 201) and same_run(config, replay, probe_id, 201) and
            probe_id not in originals.values() and invalid[0] == 401, "Recovery did not create and replay exactly one authorized probe")
    settle(config, {probe_key: probe_id})

    def recovered(item):
        key, run_id = item
        by_key = request(observer, lookup(config, key), token)
        detail = request(api, "/api/runs/" + quote(run_id, safe=""), token)
        return same_run(config, by_key, run_id) and by_key[1].get("dispatchSettled") is True and same_run(config, detail, run_id)

    with ThreadPoolExecutor(max_workers=8) as pool:
        recovered_ids = sum(pool.map(recovered, originals.items()))
    receipt["original_receipts_recovered"] = recovered_ids
    receipt["passed"] = recovered_ids == ROUNDS * RUNS
    dump(path, receipt)
    require(receipt["passed"], "Recovery changed or lost an original Run ID or dispatch receipt")


def run(binary, runner, evidence):
    require(platform.system() == "Linux" and platform.machine() == "aarch64" and
            os.environ.get("GITHUB_ACTIONS") == "true" and os.environ.get("RUNNER_ENVIRONMENT") == "github-hosted",
            "This gate is scoped to GitHub-hosted Linux ARM64")
    evidence.mkdir(mode=0o700)
    scratch = Path(tempfile.mkdtemp(prefix="mantis-mysql-native-aio-", dir=os.environ["RUNNER_TEMP"]))
    result = {"scope": TOPOLOGY, "target_deployment_topology_verified": False,
              "workload": {"rounds": ROUNDS, "runs": RUNS, "concurrency": CONCURRENCY},
              "service_p95_strictly_below_ms": WRITE_LIMIT_MS}
    fixture = Fixture(scratch, evidence)
    try:
        result["mysql"] = fixture.initialize_mysql()
        config, result["execution_pids"] = start_execution(fixture, binary, runner)
        comparator_path = REPO / "openspec/changes/port-execution-storage-and-sdk/relational-execution-continuity-capacity-receipt.json"
        comparator = json.loads(comparator_path.read_text(encoding="utf-8"))["nativeMacOSMySQLDispatchComparator"]
        result["recorded_comparator"] = {key: comparator[key] for key in
                                         ("verifiedCommit", "fixture", "backendVersion", "workload", "verifiedOperations", "gate", "hostLoad")}
        warm_key = "mysql-native-warmup-" + secrets.token_hex(8)
        warmup = request(config["api"], "/api/runs/dispatch", config["token"], dispatch(config, warm_key, "Native Runner warmup"))
        warm_id = warmup[1].get("id")
        if not same_run(config, warmup, warm_id, 201):
            dump(evidence / "warmup-response-shape.json", {
                "status": warmup[0], "body_fields": sorted(warmup[1]),
                "timing_fields": [entry.split(";", 1)[0].strip() for entry in warmup[2].split(",") if entry.strip()],
            })
            raise FixtureError("Warmup did not return the expected native Runner dispatch receipt")
        settle(config, {warm_key: warm_id})
        result["native_runner_warmup_id"] = warm_id
        originals = {}
        gates = []
        batch = "mysql-native-aio-" + secrets.token_hex(6)
        for number in range(1, ROUNDS + 1):
            cohort, passed = measure(fixture, config, f"{batch}-{number}", number)
            require(not originals.keys() & cohort.keys() and not set(originals.values()) & set(cohort.values()),
                    "A later round reused a key or Run ID")
            originals.update(cohort)
            gates.append(passed)
        result["write_gate_passed_by_round"] = gates
        outage_and_recovery(fixture, config, originals)
        result["outage_and_recovery_passed"] = True
        result["passed"] = all(gates)
    except (ValueError, FixtureError, OSError) as error:
        result["fixture_error"] = str(error) if isinstance(error, FixtureError) else type(error).__name__
        result["passed"] = False
    finally:
        try:
            result["cleanup_passed"] = fixture.close(diagnostic=not result.get("passed"))
            result["passed"] = result.get("passed", False) and result["cleanup_passed"]
            dump(evidence / "summary.json", result)
        finally:
            # Remove only the private scratch directory created by this run.
            shutil.rmtree(scratch)
    print(f"Hosted Linux MySQL capacity {'passed' if result['passed'] else 'failed'}; see summary.json", flush=True)
    return 0 if result["passed"] else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--execution", type=Path, required=True)
    parser.add_argument("--runner", type=Path, required=True)
    parser.add_argument("--evidence", type=Path, required=True)
    args = parser.parse_args()

    def interrupted(_signal, _frame):
        raise FixtureError("Capacity fixture was interrupted")

    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGINT, interrupted)
    return run(args.execution.resolve(strict=True), args.runner.resolve(strict=True), args.evidence.resolve())


if __name__ == "__main__":
    raise SystemExit(main())
