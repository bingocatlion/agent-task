# SPDX-License-Identifier: GPL-3.0-only
"""Run the packaged Hub, execution server and prefixed portal for browser acceptance."""
from contextlib import ExitStack, contextmanager
from datetime import datetime, timedelta, timezone
import base64
import hashlib
import hmac
import http.cookiejar
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import BytesIO
import json
import os
from pathlib import Path
import re
import secrets
import select
import shlex
import shutil
import socket
import sqlite3
from socketserver import BaseRequestHandler, ThreadingTCPServer
import subprocess
import sys
import tempfile
import threading
from urllib.parse import parse_qs, urlencode, urlsplit, urlunsplit
import urllib.request
from zipfile import ZipFile

from packaged_local_dispatch import call, seed_secret, wait_for


MOUNT = "/team/mantis"
PROJECTS = ("portal-first", "portal-second")
HUB = "/api/hub/v1"


@contextmanager
def serve(command, log, pattern, env=None):
    with log.open("w") as output:
        process = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=output, stderr=output, env=env, cwd=log.parent)
    try:
        def listener():
            if process.poll() is not None:
                raise RuntimeError(f"{command[0]} exited before binding")
            match = re.search(pattern, log.read_text())
            return "http://" + match[1] if match else None
        yield wait_for(listener, f"{command[0]} did not bind")
    finally:
        process.stdin.close()
        if process.poll() is None:
            process.terminate()
        process.wait(timeout=10)


@contextmanager
def obsidian_fixture():
    token = secrets.token_hex(24)

    class Vault(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_GET(self):
            if self.headers.get("Authorization") != f"Bearer {token}":
                self.send_error(401)
                return
            if self.path == "/":
                result = {"authenticated": True, "status": "OK"}
            elif self.path == "/vault/":
                result = {"files": ["notes/"]}
            else:
                self.send_error(404)
                return
            body = json.dumps(result).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    with ThreadingHTTPServer(("127.0.0.1", 0), Vault) as server:
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", token
        finally:
            server.shutdown()
            worker.join()


@contextmanager
def legacy_knowledge_fixture():
    token = secrets.token_hex(24)
    path = "guides/验收 +100% #1.md"
    tools = ("kb_list_sources", "kb_search", "kb_fetch", "kb_write_document")
    calls = []

    class Knowledge(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_POST(self):
            if self.path != "/mcp" or self.headers.get("Authorization") != f"Bearer {token}":
                self.send_error(401)
                return
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            if request["method"] == "notifications/initialized":
                self.send_response(202)
                self.end_headers()
                return
            if request["method"] == "initialize":
                result = {"protocolVersion": "2024-11-05", "capabilities": {"tools": {}},
                          "serverInfo": {"name": "legacy-knowledge-fixture", "version": "1"}}
            elif request["method"] == "tools/list":
                result = {"tools": [{"name": tool, "inputSchema": {"type": "object"}} for tool in tools]}
            elif request["method"] == "tools/call":
                tool = request["params"]["name"]
                args = request["params"].get("arguments", {})
                calls.append((tool, args))
                if tool == "kb_list_sources":
                    payload = {"sources": [{"id": source, "name": source, "status": "ready", "doc_count": 1}
                                           for source in ("first-source", "second-source")]}
                elif tool == "kb_search":
                    payload = {"query": args["query"], "mode": "fixture", "results": [
                        {"source": "first-source", "path": path, "title": "Test handbook", "start_line": 2,
                         "end_line": 2, "citation": "handbook@fixture:2"}]}
                elif tool == "kb_fetch":
                    payload = {"source": args["source"], "path": args["path"], "commit": "fixture-source-revision",
                               "start_line": 2, "end_line": 2, "line_count": 1,
                               "lines": [{"number": 2, "text": "Reviewed handbook line"}], "citation": "handbook@fixture:2"}
                elif tool == "kb_write_document":
                    payload = {"source": args["source"], "path": args["path"], "commit": "fixture-reviewed-revision"}
                else:
                    self.send_error(400)
                    return
                result = {"content": [{"type": "text", "text": json.dumps(payload)}]}
            else:
                self.send_error(400)
                return
            body = json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": result}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    with ThreadingHTTPServer(("127.0.0.1", 0), Knowledge) as server:
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            yield dict(endpoint=f"http://127.0.0.1:{server.server_port}/mcp", token=token,
                       documentPath=path, secondProject=PROJECTS[1]), calls
        finally:
            server.shutdown()
            worker.join()


@contextmanager
def git_read_fixture(root):
    token = secrets.token_hex(24)
    expected = "Basic " + base64.b64encode(("x-access-token:" + token).encode()).decode()
    reads = []

    class Git(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_GET(self):
            if self.path.split("?", 1)[0] != "/team/app.git/info/refs":
                self.send_error(404)
                return
            if self.headers.get("Authorization") != expected:
                self.send_response(401)
                self.send_header("WWW-Authenticate", 'Basic realm="Mantis Git fixture"')
                self.end_headers()
                return
            reads.append(True)
            body = b"0123456789012345678901234567890123456789\trefs/heads/main\n"
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    key = root / "fixture-ssh"
    subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", key], check=True)
    with ThreadingHTTPServer(("127.0.0.1", 0), Git) as server:
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            yield dict(endpoint=f"http://localhost:{server.server_port}", token=token, privateKey=key.read_text()), reads
        finally:
            server.shutdown()
            worker.join()


@contextmanager
def model_catalog_fixture():
    token = secrets.token_hex(24)
    hits = []

    class Models(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_GET(self):
            if self.path != "/v1/models":
                self.send_error(404)
                return
            if self.headers.get("Authorization") != "Bearer " + token:
                self.send_error(401)
                return
            hits.append(True)
            body = json.dumps({"data": [{"id": "gpt-sdk-fixture", "name": "SDK Fixture Model"}]}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    with ThreadingHTTPServer(("127.0.0.1", 0), Models) as server:
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}/v1", token, hits
        finally:
            server.shutdown()
            worker.join()


def cli_install_fixture(root, env):
    bin_dir = root / "cli-install-fixture-bin"
    bin_dir.mkdir()
    fixture = bin_dir / "npm"
    fixture.write_text(r"""#!/usr/bin/env python3
import os
from pathlib import Path
import sys
import time

packages = {"@earendil-works/pi-coding-agent": "pi", "opencode-ai": "opencode",
            "@moonshot-ai/kimi-code": "kimi"}
runtime_dir = Path(os.environ["AGENTFLOW_RUNTIME_CLI_DIR"])
staging = Path(sys.argv[sys.argv.index("--prefix") + 1]).resolve()
engine = packages.get(sys.argv[-1])
if not engine or staging.parent != runtime_dir.resolve() / engine:
    raise SystemExit("unexpected CLI package or staging directory")
signal = Path(os.environ["MANTIS_TEST_CLI_RELEASE"])
counter = signal.with_name("cli-install-attempts")
with counter.open("a") as log:
    log.write(engine + "\n")
until = time.monotonic() + 15
while not signal.exists():
    if time.monotonic() > until:
        raise SystemExit("fixture wait timed out")
    time.sleep(0.05)
binary = staging / "node_modules" / ".bin" / engine
binary.parent.mkdir(parents=True, exist_ok=True)
binary.write_text("#!/bin/sh\nprintf 'SDK install fixture\\n'\n")
binary.chmod(0o700)
""")
    fixture.chmod(0o700)
    release = root / "cli-install-release"
    env["MANTIS_TEST_CLI_RELEASE"] = str(release)
    env["AGENTFLOW_RUNTIME_CLI_DIR"] = str(root / "test-runtime-cli")
    env["PATH"] = str(bin_dir) + os.pathsep + env.get("PATH", os.defpath)
    return release


@contextmanager
def disconnectable_portal(base, offline):
    """Relay team traffic until the native acceptance driver cuts the connection."""
    target = urlsplit(base)
    assert target.hostname == "127.0.0.1"
    class Client(BaseRequestHandler):
        def handle(self):
            if offline.exists():
                return
            try:
                with socket.create_connection((target.hostname, target.port), timeout=3) as upstream:
                    peers = {self.request: upstream, upstream: self.request}
                    while not offline.exists():
                        readable, _, _ = select.select(peers, [], [], 0.1)
                        for source in readable:
                            data = source.recv(65536)
                            if not data:
                                return
                            peers[source].sendall(data)
            except OSError:
                pass

    with ThreadingTCPServer(("127.0.0.1", 0), Client) as relay:
        relay.daemon_threads = True
        thread = threading.Thread(target=relay.serve_forever, daemon=True)
        thread.start()
        try:
            yield urlunsplit(target._replace(netloc=f"127.0.0.1:{relay.server_address[1]}"))
        finally:
            relay.shutdown()
            thread.join()


@contextmanager
def sso_provider():
    codes = set()
    lock = threading.Lock()
    class Provider(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_GET(self):
            request = urlsplit(self.path)
            query = parse_qs(request.query)
            if request.path == "/login":
                callback = urlsplit(query.get("url", [""])[0])
                if callback.hostname != "127.0.0.1" or callback.path != MOUNT + "/api/mantis-portal/sso/callback":
                    self.send_error(400)
                    return
                code = secrets.token_hex(18)
                with lock:
                    codes.add(code)
                location = urlunsplit(callback._replace(query=callback.query + "&" + urlencode({"code": code})))
                self.send_response(302)
                self.send_header("Location", location)
                self.end_headers()
                return
            if request.path == "/photo/100/portal-execution-user.png":
                photo = base64.b64decode(
                    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGMQjPf5DwAC/QG8nOuaZgAAAABJRU5ErkJggg==")
                self.send_response(200)
                self.send_header("Content-Type", "image/png")
                self.send_header("Content-Length", str(len(photo)))
                self.end_headers()
                self.wfile.write(photo)
                return
            if request.path == "/exchange":
                code = query.get("code", [""])[0]
                with lock:
                    valid = code in codes
                    if valid:
                        codes.remove(code)
                if valid:
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.end_headers()
                    self.wfile.write(json.dumps({"Ret": 0, "Data": {"LoginName": "portal-execution-user", "StaffId": 42}}).encode())
                    return
            self.send_error(404)

    with ThreadingHTTPServer(("127.0.0.1", 0), Provider) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            thread.join()


def execution_args(binary, root, env, legacy=False, *, isolated_sqlite=False):
    mysql = None if isolated_sqlite else os.environ.get("MANTIS_PORTAL_TEST_MYSQL_DSN")
    postgres = None if isolated_sqlite else os.environ.get("MANTIS_PORTAL_TEST_EXECUTION_POSTGRES_DSN")
    if mysql and postgres:
        raise ValueError("Choose one team execution test database")
    if mysql or postgres:
        if postgres:
            connection = urlsplit(postgres)
            options = parse_qs(connection.query, strict_parsing=True)
            if (legacy or connection.scheme not in ("postgres", "postgresql") or connection.hostname != "127.0.0.1"
                    or not re.fullmatch(r"/mantis_test_[a-z0-9_]+", connection.path)
                    or set(options) != {"sslmode", "sslrootcert"} or options["sslmode"] != ["verify-full"]
                    or len(options["sslrootcert"]) != 1):
                raise ValueError("Use a freshly initialized loopback mantis_test_* PostgreSQL execution database over verified TLS")
            env["MANTIS_EXECUTION_POSTGRES_DSN"] = postgres
            driver, action = "postgres", "status"
        else:
            if not re.fullmatch(r".+@tcp\(127\.0\.0\.1:[1-9]\d*\)/mantis_test_[a-z0-9_]+(?:\?[^\r\n]*)?", mysql):
                raise ValueError("Use a fresh loopback mantis_test_* database for the MySQL portal fixture")
            env["AGENTFLOW_MYSQL_DSN"] = mysql
            driver, action = "mysql", "init"
        env["AGENTFLOW_DRAIN_TIMEOUT"] = "2s"
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            address = f"127.0.0.1:{listener.getsockname()[1]}"
        if not legacy:
            execution_database_action(binary, driver, action, root / "execution-schema.log", env)
        command = [binary, "-db-driver", driver, "-role", "all", "-addr", address]
        return command, r"listening on http://(" + re.escape(address) + r")\b"
    database = root / "execution.sqlite"
    db = ["-db-driver", "sqlite", "-sqlite-path", database]
    subprocess.run([binary, "-db-action", "init", *db], check=True, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    command = [binary, "-desktop-sidecar", "-role", "all", "-addr", "127.0.0.1:0", *db]
    return command, r"(?m)^(127\.0\.0\.1:\d+)$"


def execution_database_action(binary, driver, action, log, env):
    with log.open("w") as output:
        subprocess.run([binary, "-db-driver", driver, "-db-action", action],
                       env=env, stdout=output, stderr=output, check=True)


def managed_execution(env):
    return "AGENTFLOW_MYSQL_DSN" in env or "MANTIS_EXECUTION_POSTGRES_DSN" in env


def setup_execution(url, *, stream_fixture=False, workspace_filename="context +100%.txt"):
    account, browser = register_execution_account(url, "portal-execution-user")
    password = account["password"]
    runs = {}
    for project in PROJECTS:
        call(url, "/api/projects", client=browser, method="POST",
             data={"id": project, "name": project, "ownerId": account["id"]})
        sandbox = f"{project}-native"
        call(url, "/api/sandboxes", client=browser, method="PUT", data={
            "id": sandbox, "projectId": project, "name": sandbox, "driver": "native",
        })
        flow = f"{project}-gate"
        nodes = [{"id": "gate", "name": f"{project} manual gate", "type": "approval", "maxAttempts": 1}]
        edges = []
        if stream_fixture and project == PROJECTS[0]:
            script = "\n".join([
                "set -eu", "git init -q", "file=" + shlex.quote(workspace_filename), "printf 'baseline\\n' > \"$file\"",
                "git add -- \"$file\"", "git -c user.name=Mantis -c user.email=fixture@example.invalid commit -qm baseline",
                "printf 'workspace change\\n' >> \"$file\"", "printf 'first\\nsecond\\nthird\\n'",
            ])
            script += "\nprintf '%s\\n' '{\"decision\":\"approved\",\"scope\":\"legacy-sdk\"}' > evolution-evidence.json"
            script += "\nprintf '# Runner handbook\\n\\nRetained knowledge fixture\\n' > knowledge.md"
            nodes.insert(0, {"id": "emit", "name": "Write stream evidence", "type": "script",
                             "scriptLanguage": "shell", "script": script, "maxAttempts": 1, "artifactOutputs": [{
                                 "name": "evolution-evidence.json", "path": "evolution-evidence.json",
                                 "mediaType": "application/json", "required": True,
                             }, {
                                 "name": "knowledge.md", "path": "knowledge.md",
                                 "mediaType": "text/markdown", "required": True,
                             }]})
            edges.append({"id": "review", "source": "emit", "target": "gate", "when": "success"})
        call(url, "/api/workflows", client=browser, method="PUT", data={
            "id": flow, "projectId": project, "name": f"{project} workflow", "sandboxProfileId": sandbox,
            "nodes": nodes, "edges": edges,
        })
        call(url, f"/api/workflows/{flow}/publish", client=browser, method="POST", data={})
        runs[project] = call(url, "/api/runs", client=browser, method="POST", status=201,
                             data={"projectId": project, "workflowId": flow, "input": "Portal browser acceptance"})["id"]
    return password, runs, account["id"], browser


def execution_snapshot(url, browser, runs):
    snapshots = {}
    for project, run_id in runs.items():
        project_info = call(url, f"/api/projects/{project}", client=browser)
        detail = call(url, f"/api/runs/{run_id}", client=browser)
        summary = call(url, "/api/runs?" + urlencode({"projectId": project}), client=browser)
        revisions = call(url, f"/api/workflows/{detail['workflowId']}/revisions", client=browser)
        snapshots[project] = {
            "owner": project_info["ownerId"],
            "workflow": detail["workflowId"],
            "revisions": revisions,
            "run": detail["id"],
            "runs": [item["id"] for item in summary],
            "node": detail["nodes"]["gate"]["status"],
            "attempt": detail["nodes"]["gate"]["attempt"],
        }
    return snapshots


def historical_run_snapshot(url, browser, id):
    detail = call(url, f"/api/runs/{id}", client=browser)
    telemetry = call(url, f"/api/runs/{id}/telemetry?expanded=true", client=browser)
    event = next(event for event in telemetry["events"] if event["name"] == "gate.approved")
    decision = next(artifact for artifact in detail["artifacts"] if artifact["path"] == "decision.md")
    download = browser.open(url + f"/api/runs/{id}/artifacts/{decision['id']}")
    with download:
        sha256 = hashlib.sha256(download.read()).hexdigest()
    assert detail["status"] == "succeeded" and detail["nodes"]["gate"]["status"] == "succeeded"
    assert sha256 == decision["sha256"]
    return {"run": id, "event": event["id"], "artifact": decision["id"], "sha256": sha256}


def issue_page_snapshot(url, browser, project):
    pages = []
    for offset in range(2):
        page = call(url, "/api/issues?" + urlencode({"projectId": project, "limit": 1, "offset": offset}),
                    client=browser)
        assert page["total"] == 2 and len(page["items"]) == 1
        pages.append({"issue": page["items"][0]["id"], "hasMore": page["hasMore"]})
    assert pages[0]["issue"] != pages[1]["issue"] and pages[0]["hasMore"] and not pages[1]["hasMore"]
    return pages


def register_execution_account(url, login):
    browser = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
    password = secrets.token_hex(24)
    account = call(url, "/api/auth/register", client=browser, method="POST",
                   data={"login": login, "password": password})["user"]
    return {"id": account["id"], "login": login, "password": password}, browser


def execution_dispatch_token(url, browser):
    return call(url, "/api/auth/tokens", client=browser, method="POST", status=201,
                data={"name": "Portal dispatch fixture", "expiresInDays": 1})["token"]


def runner_bind_code(url, browser):
    return call(url, "/api/runners/bind-codes", client=browser, method="POST", data={})["code"]


def share_runner(url, project, runner, workflow, browser, runner_owner):
    if runner_owner is not None:
        call(url, f"/api/runners/{runner}/shared-projects", client=runner_owner, method="PUT",
             data={"projectIds": [project]})
    else:
        call(url, f"/api/projects/{project}/desktop-runner", client=browser, method="POST",
             data={"runnerId": runner, "workflowId": workflow})


def start_runner(stack, binaries, root, execution, runner_token, name, overrides=None):
    state = root / "runner.json"
    stack.enter_context(serve(
        [binaries / "mantis-runner", "-server", execution, "-name", name,
         "-state", state, "-workspace", root / "runner-work", "-auto-update=false", "-parent-stdin"],
        root / "runner.log", r"connecting to http://(127\.0\.0\.1:\d+)",
        dict(os.environ, AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN=runner_token, **(overrides or {})),
    ))
    return wait_for(lambda: json.loads(state.read_text()).get("runnerId") if state.exists() else None,
                    "Runner registration was not recorded")


def codex_runner_environment(root, gate_binary):
    codex = shutil.which("codex")
    if not codex:
        raise RuntimeError("The team Codex fixture requires the installed Codex CLI")
    directory = root / "fixture-cli"
    directory.mkdir()
    executable = directory / "codex"
    # Plugin downloads are unrelated to the gate MCP and can delay Codex startup.
    executable.write_text(f"#!/bin/sh\nexec {shlex.quote(codex)} --disable remote_plugin \"$@\"\n")
    executable.chmod(0o700)
    return {
        "AGENTFLOW_CODEX_BIN": str(executable),
        "AGENTFLOW_GATE_MCP_BINARY": str(gate_binary),
        "PATH": str(directory) + os.pathsep + os.environ.get("PATH", os.defpath),
    }


def dispatch_links(stack, binaries, root, execution, browser, hub, owner, service, runner_token, task, worker,
                   runner_owner=None):
    project = PROJECTS[0]
    if runner_owner is not None:
        runner_token = runner_bind_code(execution, runner_owner)
    runner = start_runner(stack, binaries, root, execution, runner_token, "Portal receipt Runner")
    flow = f"{project}-dispatch"
    script = "printf '%s\\n' mantis-portal-receipt | tee receipt.txt"
    outputs = [{"name": "receipt.txt", "path": "receipt.txt", "mediaType": "text/plain", "required": True}]
    if os.environ.get("MANTIS_PORTAL_VERIFY_ARTIFACT_RANGE") == "1":
        script += " && dd if=/dev/zero of=receipt.bin bs=1048576 count=8 2>/dev/null"
        script += " && printf MANTIS42 | dd of=receipt.bin bs=1 seek=4194300 conv=notrunc 2>/dev/null"
        outputs.append({"name": "receipt.bin", "path": "receipt.bin", "mediaType": "application/octet-stream", "required": True})
    call(execution, "/api/workflows", client=browser, method="PUT", data={
        "id": flow, "projectId": project, "name": "Portal receipt workflow", "sandboxProfileId": f"{project}-native",
        "nodes": [
            {"id": "work", "name": "Receipt proof", "type": "script", "scriptLanguage": "shell",
             "script": script, "maxAttempts": 1, "artifactOutputs": outputs},
            {"id": "gate", "name": "Receipt approval", "type": "approval", "maxAttempts": 1},
            {"id": "other-gate", "name": "Other approval", "type": "approval", "maxAttempts": 1},
        ],
        "edges": [
            {"id": "review", "source": "work", "target": "gate", "when": "success"},
            {"id": "other-review", "source": "work", "target": "other-gate", "when": "success"},
        ],
    })
    call(execution, f"/api/workflows/{flow}/publish", client=browser, method="POST", data={})
    share_runner(execution, project, runner, flow, browser, runner_owner)
    candidates = call(execution, f"/api/runners?projectId={project}", token=service)
    assert any(candidate["id"] == runner and candidate["canUseInProject"] for candidate in candidates)
    binding = call(hub, HUB + "/dispatches/bindings", method="POST", token=owner, data={
        "project": project, "base_url": execution, "platform_project": project, "workflow_id": flow,
        "runner_id": runner, "enabled": True, "request_id": "portal-receipt-bind",
    })

    def dispatch(request):
        receipt = call(hub, HUB + "/dispatches/submit", method="POST", token=worker, data={
            "project": project, "task_id": task, "request_id": request, "base_url": execution,
            "platform_project": project, "workflow_id": flow, "binding_id": binding["id"],
            "binding_version": binding["version"],
        })
        run_id = receipt["run_id"]

        def waiting():
            run = call(execution, f"/api/runs/{run_id}", client=browser)
            if run["status"] in ("failed", "cancelled"):
                raise AssertionError(f"Unexpected Runner result for {run_id}: {run['nodes']!r}")
            return run if all(run["nodes"].get(gate, {}).get("status") == "waiting_approval"
                              for gate in ("gate", "other-gate")) else None

        run = wait_for(waiting, "Runner did not reach both approval gates", timeout=45)
        assert run["nodes"]["work"]["status"] == "succeeded"
        assert run["executionContext"]["executionRunnerId"] == runner
        return receipt

    original = "portal-receipt-original"
    latest = "portal-receipt-replacement"
    first_dispatch = dispatch(original)
    original_run = first_dispatch["run_id"]
    call(execution, f"/api/runs/{original_run}/cancel", client=browser, method="POST", data={})
    receipt_path = f"{HUB}/projects/{project}/dispatches/{original}"
    upstream_path = "/api/runs/by-dispatch-key/" + first_dispatch["dispatch_key"] + "?" + urlencode({"projectId": project})

    def settled():
        upstream = call(execution, upstream_path, token=service)
        if not upstream.get("dispatchSettled") or upstream["status"] != "cancelled":
            return None
        assert upstream["id"] == original_run
        receipt = call(hub, receipt_path, token=worker)
        return receipt if receipt["status"] == "cancelled" else None

    wait_for(settled, "Execution did not settle and report the cancelled Runner attempt to Hub", timeout=40)
    call(hub, HUB + "/dispatches/reconcile", method="POST", token=owner, data={
        "project": project, "request_id": original, "action": "retry", "control_request_id": "portal-receipt-retry",
    })
    replacement_run = dispatch(latest)["run_id"]
    assert original_run != replacement_run
    return {"task": task, "runner": runner, "original": original, "originalRun": original_run,
            "latest": latest, "latestRun": replacement_run}


def run(binaries, gateway, web, root, team=False, verify_receipts=False, verify_chat=False,
        verify_designer=False, verify_admin=False, chat_bootstrap_only=False):
    data = root / "hub"
    token = seed_secret(data)
    db = data / "mantis.db"
    hub_bin = binaries / "mantis-hub"
    subprocess.run([hub_bin, "init", "-db", db], check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    with ExitStack() as stack:
        execution_env = {key: val for key, val in os.environ.items() if not key.startswith(("AGENTFLOW_", "MANTIS_"))}
        execution_env["AGENTFLOW_SESSION_SECRET"] = secrets.token_hex(32)
        vault, vault_token = "", ""
        if verify_admin:
            execution_env["AGENTFLOW_PROJECT_CREDENTIAL_KEY"] = base64.b64encode(secrets.token_bytes(32)).decode("ascii")
            execution_env["AGENTFLOW_CREDENTIAL_KEYS"] = "admin-fixture:" + base64.b64encode(secrets.token_bytes(32)).decode("ascii")
            execution_env.update(AGENTFLOW_GONGFENG_OAUTH_CLIENT_ID="mantis-admin-fixture",
                                 AGENTFLOW_GONGFENG_OAUTH_CLIENT_SECRET=secrets.token_hex(24),
                                 AGENTFLOW_GONGFENG_OAUTH_REDIRECT_URI="https://mantis.example.test/team/mantis/api/auth/gongfeng/callback",
                                 AGENTFLOW_GONGFENG_HOST="gongfeng.example.test")
            vault, vault_token = stack.enter_context(obsidian_fixture())
        if verify_chat or verify_designer or verify_admin:
            execution_env["AGENTFLOW_ASSISTANT_SESSION_DIR"] = str(root / "assistant")
        service, runner_token = secrets.token_hex(32), secrets.token_hex(32)
        if verify_receipts:
            execution_env.update(MANTIS_DESKTOP_DISPATCH_TOKEN=service, AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN=runner_token)
        legacy = os.environ.get("MANTIS_PORTAL_TEST_LEGACY_EXECUTION")
        command, address_pattern = execution_args(binaries / "mantis-execution", root, execution_env, bool(legacy))
        if legacy and (not team or "AGENTFLOW_MYSQL_DSN" not in execution_env):
            raise ValueError("The legacy execution fixture requires a MySQL team deployment")
        runner_owner = None
        transfer_viewer = None
        chat_outsider = None
        admin_accounts = {}
        if team:
            seed = [Path(legacy).resolve(strict=True), *command[3:]] if legacy else command
            with serve(seed, root / "execution-init.log", address_pattern, execution_env) as initial:
                password, runs, account_id, browser = setup_execution(initial)
                if verify_chat or verify_designer:
                    chat_outsider, _ = register_execution_account(initial, "portal-chat-outsider")
                if verify_admin:
                    for role in ("member", "viewer"):
                        admin_accounts[role], _ = register_execution_account(initial, f"portal-admin-{role}")
                    project = call(initial, f"/api/projects/{PROJECTS[0]}", client=browser)
                    call(initial, "/api/projects", client=browser, method="PUT", data={
                        "id": project["id"], "name": project["name"], "membersVersion": project["membersVersion"],
                        "members": [{"userId": account["id"], "role": role} for role, account in admin_accounts.items()],
                    })
                if verify_receipts and managed_execution(execution_env):
                    member, runner_owner = register_execution_account(initial, "portal-dispatch-member")
                    project_info = call(initial, f"/api/projects/{PROJECTS[0]}", client=browser)
                    call(initial, "/api/projects", client=browser, method="PUT", data={
                        "id": project_info["id"], "name": project_info["name"],
                        "membersVersion": project_info["membersVersion"],
                        "members": [{"userId": member["id"], "role": "member"}],
                    })
                    service = execution_dispatch_token(initial, runner_owner)
                if verify_receipts and os.environ.get("MANTIS_PORTAL_VERIFY_EXECUTION_REVOKE") == "1":
                    transfer_viewer, _ = register_execution_account(initial, "portal-transfer-viewer")
                    project_info = call(initial, f"/api/projects/{PROJECTS[0]}", client=browser)
                    project_info.setdefault("members", []).append({"userId": transfer_viewer["id"], "role": "viewer"})
                    call(initial, "/api/projects", client=browser, method="PUT", data=project_info)
                if legacy:
                    project = PROJECTS[0]
                    for title in ("Old intake", "Old review"):
                        call(initial, "/api/issues", client=browser, method="POST",
                             data={"projectId": project, "title": title})
                    payload = {
                        "projectId": project, "workflowId": f"{project}-gate", "input": "Historical approval",
                    }
                    original_dispatch = None
                    if runner_owner is not None:
                        runner_root = root / "legacy-runner"
                        runner_root.mkdir()
                        with ExitStack() as original_runner:
                            runner_id = start_runner(original_runner, binaries, runner_root, initial,
                                                     runner_bind_code(initial, runner_owner),
                                                     "Legacy execution Runner")
                            share_runner(initial, project, runner_id, payload["workflowId"], browser, runner_owner)
                            original_dispatch = dict(payload, runnerId=runner_id, dispatchKey="legacy-mysql-dispatch")
                            past_run = call(initial, "/api/runs/dispatch", token=service, method="POST", status=201,
                                            data=original_dispatch)["id"]
                    else:
                        past_run = call(initial, "/api/runs", client=browser, method="POST", status=201,
                                        data=payload)["id"]
                    for run_id in (*runs.values(), past_run):
                        wait_for(lambda: call(initial, f"/api/runs/{run_id}", client=browser)["status"] == "waiting",
                                 "Legacy run did not reach its approval gate")
                    call(initial, f"/api/runs/{past_run}/approve", client=browser, method="POST",
                         data={"nodeId": "gate", "context": "Reviewed in the legacy service"})
                    wait_for(lambda: call(initial, f"/api/runs/{past_run}", client=browser)["status"] == "succeeded",
                             "Legacy approval did not settle")
                    previous_execution = execution_snapshot(initial, browser, runs)
                    previous_review = historical_run_snapshot(initial, browser, past_run)
                    previous_pages = issue_page_snapshot(initial, browser, project)
            if legacy:
                execution_database_action(command[0], "mysql", "upgrade", root / "execution-schema.log", execution_env)
            provider = stack.enter_context(sso_provider())
            execution_env.update(AGENTFLOW_SSO_PAAS_ID="mantis-portal-test", AGENTFLOW_SSO_APP_TOKEN=secrets.token_hex(20),
                                 AGENTFLOW_SSO_AUTH_HOST=provider,
                                 AGENTFLOW_SSO_AUTH_URI="/exchange", AGENTFLOW_SSO_LOGIN_URL=provider + "/login")
            if verify_chat:
                execution_env["AGENTFLOW_SSO_PHOTO_URI"] = "/photo"
            execution = stack.enter_context(serve(command, root / "execution.log", address_pattern, execution_env))
            if legacy:
                assert execution_snapshot(execution, browser, runs) == previous_execution
                assert historical_run_snapshot(execution, browser, past_run) == previous_review
                assert issue_page_snapshot(execution, browser, project) == previous_pages
                if original_dispatch is not None:
                    replay = call(execution, "/api/runs/dispatch", token=service, method="POST", status=201,
                                  data=original_dispatch)
                    assert replay["id"] == past_run and replay["status"] == "succeeded"
                    assert execution_snapshot(execution, browser, runs) == previous_execution
                print(json.dumps({"existingMySQLRuns": runs, "historicalApproval": previous_review,
                                  "issuePages": previous_pages, "executionUser": account_id,
                                  "existingDispatchKey": original_dispatch["dispatchKey"] if original_dispatch else None}),
                      flush=True)
        else:
            execution = stack.enter_context(serve(command, root / "execution.log", address_pattern, execution_env))
            password, runs, account_id, browser = setup_execution(execution)
        chat_runner = ""
        if verify_chat or verify_designer or verify_admin:
            runner_name = "Team Chat Bootstrap" if chat_bootstrap_only else "Team Chat Codex"
            overrides = None if chat_bootstrap_only else codex_runner_environment(root, binaries / "mantis-gate-mcp")
            chat_runner = start_runner(stack, binaries, root, execution, runner_bind_code(execution, browser),
                                       runner_name, overrides)
            call(execution, "/api/runners/default", client=browser, method="PUT", data={"runnerId": chat_runner})
        hub_env = {key: val for key, val in os.environ.items() if not key.startswith("MANTIS_")}
        hub_env["MANTIS_OWNER_TOKEN"] = token
        if verify_receipts:
            hub_env.update(MANTIS_LOOPFORGE_URL=execution, MANTIS_LOOPFORGE_TOKEN=service)
        hub = stack.enter_context(serve(
            [hub_bin, "serve", "-db", db, "-listen", "127.0.0.1:0", "-parent-stdin", "-print-address",
             "-dispatch-interval", "300ms"],
            root / "hub.log", r"Hub listening address=(127\.0\.0\.1:\d+)", hub_env,
        ))
        members_file = root / "members.json"
        grants = []
        issued = []
        links = {}
        for project in PROJECTS:
            call(hub, HUB + "/projects", method="POST", token=token, data={"id": project})
            task = call(hub, HUB + "/tasks/create", method="POST", token=token, data={
                "project": project, "request_id": f"{project}-task", "title": f"{project} Hub task",
            })
            if not verify_receipts or project != PROJECTS[0]:
                call(hub, HUB + "/dispatches/bindings", method="POST", token=token, data={
                    "project": project, "base_url": execution, "platform_project": project,
                    "runner_id": "portal-fixture-runner", "workflow_id": f"{project}-gate", "enabled": True,
                    "request_id": f"{project}-binding",
                })
            if team:
                credential = call(hub, HUB + "/agents", token=token, method="POST", data={
                    "project": project, "name": "Portal test member",
                    "scope": "write" if project == PROJECTS[0] else "read",
                    "request_id": f"{project}-team-credential",
                })
                path = root / f"{project}.token"
                path.write_text(credential["token"])
                path.chmod(0o600)
                grants.append({"hub_project": project, "execution_project": project, "hub_token_file": path.name})
                issued.append(credential["agent_id"])
                if verify_receipts and project == PROJECTS[0]:
                    links = dispatch_links(stack, binaries, root, execution, browser, hub, token, service, runner_token,
                                           task["id"], credential["token"], runner_owner)
                    browser_task = call(hub, HUB + "/tasks/create", method="POST", token=token, data={
                        "project": project, "request_id": "portal-browser-dispatch", "title": "Portal browser dispatch task",
                    })
                    links["webTask"] = browser_task["id"]
        flags = []
        if team:
            members = [{
                "execution_user_id": account_id, "execution_login": "portal-execution-user", "projects": grants,
            }]
            fixture_accounts = dict(admin_accounts)
            if transfer_viewer:
                fixture_accounts["transfer-viewer"] = transfer_viewer
            for role, account in fixture_accounts.items():
                project = PROJECTS[0]
                credential = call(hub, HUB + "/agents", token=token, method="POST", data={
                    "project": project, "name": f"Execution admin fixture {role}",
                    "scope": "write" if role == "member" else "read", "request_id": f"portal-admin-{role}",
                })
                path = root / f"portal-admin-{role}.token"
                path.write_text(credential["token"])
                path.chmod(0o600)
                members.append({"execution_user_id": account["id"], "execution_login": account["login"],
                                "projects": [{"hub_project": project, "execution_project": project,
                                              "hub_token_file": path.name}]})
            members_file.write_text(json.dumps({"members": members}))
            flags = ["-team-members", members_file]
        portal = stack.enter_context(serve(
            [gateway, "-listen", "127.0.0.1:0", "-mount", MOUNT, "-hub", hub, "-execution", execution, "-web-dir", web, *flags],
            root / "portal.log", r"Mantis portal listening at (127\.0\.0\.1:\d+)",
        ))
        script = Path(__file__).with_name("portal-team-session.mjs") if team else Path(__file__).with_suffix(".mjs")
        if verify_chat:
            script = Path(__file__).with_name("portal-chat.mjs")
        if verify_designer:
            script = Path(__file__).with_name("portal-designer.mjs")
        if verify_admin:
            script = Path(__file__).with_name("portal-execution-admin.mjs")
        try:
            subprocess.run(["node", script], check=True, env=dict(os.environ, PORTAL_BASE=portal + MOUNT + "/",
                PORTAL_HUB_TOKEN=token, PORTAL_EXECUTION_ADDRESS=execution, PORTAL_EXECUTION_PASSWORD=password,
                PORTAL_FIRST_RUN=runs[PROJECTS[0]], PORTAL_SECOND_RUN=runs[PROJECTS[1]],
                PORTAL_DISPATCH_LINKS=json.dumps(links),
                PORTAL_TRANSFER_VIEWER=json.dumps(transfer_viewer),
                PORTAL_MEMBER_FILE=str(members_file), PORTAL_DIRECT_HUB=hub,
                PORTAL_CHAT_RUNNER=chat_runner, PORTAL_CHAT_BOOTSTRAP_ONLY="1" if chat_bootstrap_only else "0",
                PORTAL_CHAT_OUTSIDER=json.dumps(chat_outsider),
                PORTAL_ADMIN_ACCOUNTS=json.dumps(admin_accounts),
                PORTAL_KNOWLEDGE_ADDRESS=vault, PORTAL_KNOWLEDGE_FIXTURE_TOKEN=vault_token,
                PORTAL_REVOKE_AGENT=issued[0] if issued else ""))
        except subprocess.CalledProcessError:
            for line in (root / "execution.log").read_text().splitlines():
                if "[auth]" in line or "/api/auth/exchange ->" in line:
                    print(line, file=sys.stderr)
            raise



def run_mongodb_project_schedules(gateway, web, root, tauri=False):
    execution = os.environ["PORTAL_EXECUTION_ADDRESS"]
    address = urlsplit(execution)
    if (address.scheme != "http" or not address.port or address.netloc != f"127.0.0.1:{address.port}"
            or address.path or address.query or address.fragment):
        raise ValueError("The MongoDB Portal scenario requires the disposable loopback execution API")
    fixture = json.loads(os.environ.pop("PORTAL_PROJECT_SCHEDULE_FIXTURE"))
    hub_bin = Path(os.environ["MANTIS_HUB_BIN"]).resolve(strict=True)
    wasm_assets = list((web / "assets").glob("mantis_execution_bg-*.wasm"))
    if not (web / "index.html").is_file() or len(wasm_assets) != 1:
        raise ValueError("Use the current source-built dist-portal and its execution WASM")
    wasm = wasm_assets[0]
    fixture.update(wasmAsset=wasm.name, wasmSha256=hashlib.sha256(wasm.read_bytes()).hexdigest())

    project = fixture["projectId"]
    owner_token = secrets.token_hex(32)
    # Keep application credentials and Playwright debug options from the host
    # out of the child processes. Chrome still uses the usual executable lookup.
    keys = ("PATH", "HOME", "TMPDIR", "TMP", "TEMP", "SYSTEMROOT", "USERPROFILE", "PLAYWRIGHT_BROWSERS_PATH")
    environment = {key: os.environ[key] for key in keys if key in os.environ}
    # Calls from this parent also stay on loopback, independently of proxy
    # settings in the environment that launched the Go test.
    direct = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    hub_environment = dict(environment, MANTIS_OWNER_TOKEN=owner_token)
    database = root / "hub.sqlite"
    result = subprocess.run([hub_bin, "init", "-driver", "sqlite", "-db", database],
                            cwd=root, env=hub_environment, capture_output=True, timeout=15)
    if result.returncode != 0:
        raise RuntimeError("The isolated Hub could not initialize")

    with ExitStack() as stack:
        hub = stack.enter_context(serve(
            [hub_bin, "serve", "-driver", "sqlite", "-db", database, "-listen", "127.0.0.1:0",
             "-parent-stdin", "-print-address"],
            root / "hub.log", r"Hub listening address=(127\.0\.0\.1:\d+)", hub_environment,
        ))

        def hub_post(path, data):
            try:
                return call(hub, HUB + path, client=direct, method="POST", token=owner_token, data=data)
            except (AssertionError, urllib.error.URLError, ValueError):
                # Auth failures and unexpected receipt bodies can include
                # credentials. Keep them out of the captured test output.
                raise RuntimeError(f"The isolated Hub rejected fixture setup at {path}") from None

        hub_post("/projects", {"id": project})
        hub_post("/dispatches/bindings", {
            "project": project, "base_url": execution, "platform_project": project,
            "runner_id": fixture["runnerId"], "workflow_id": fixture["workflowId"],
            "enabled": True, "request_id": "mongodb-project-schedule-portal-binding",
        })
        members = []
        for role, scope in (("owner", "write"), ("viewer", "read")):
            account = fixture[role]
            token = hub_post("/agents", {
                "project": project, "name": f"MongoDB schedule portal {role}", "scope": scope,
                "request_id": f"mongodb-project-schedule-portal-{role}",
            })["token"]
            token_path = root / f"{role}.token"
            # The real Portal requires a mode-0600 token file for each Hub grant.
            with os.fdopen(os.open(token_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as output:
                output.write(token)
            members.append({
                "execution_user_id": account["id"], "execution_login": account["login"],
                "projects": [{"hub_project": project, "execution_project": project, "hub_token_file": token_path.name}],
            })
        members_path = root / "members.json"
        members_path.write_text(json.dumps({"members": members}))
        portal = stack.enter_context(serve(
            [gateway, "-listen", "127.0.0.1:0", "-mount", MOUNT, "-hub", hub, "-execution", execution,
             "-web-dir", web, "-team-members", members_path],
            root / "portal.log", r"Mantis portal listening at (127\.0\.0\.1:\d+)", environment,
        ))
        base = portal + MOUNT + "/"
        if tauri:
            run_tauri_project_schedules(base, execution, fixture, root, environment)
        else:
            playwright = Path(os.environ["MANTIS_EXECUTION_PLAYWRIGHT"]).resolve(strict=True)
            subprocess.run(
                ["node", Path(__file__).with_name("portal-project-scheduling.mjs").resolve()],
                check=True, cwd=root, timeout=90,
                env=dict(environment, PORTAL_BASE=base, PORTAL_EXECUTION_ADDRESS=execution,
                         MANTIS_EXECUTION_PLAYWRIGHT=str(playwright), PORTAL_PROJECT_SCHEDULE_FIXTURE=json.dumps(fixture)),
            )


def run_tauri_project_schedules(base, execution, fixture, root, environment):
    desktop = Path(os.environ["MANTIS_PORTAL_NATIVE_DESKTOP"]).resolve(strict=True)
    if (sys.platform != "darwin" or desktop.name != "mantis-desktop"
            or desktop.parent.name != "MacOS" or desktop.parent.parent.name != "Contents"):
        raise ValueError("Use the macOS WKWebView acceptance bundle executable")
    params = urlencode({"hubProject": fixture["projectId"], "project": fixture["projectId"], "site": execution})
    native_fixture = dict(fixture, base=base, pageURL=base + "#/execution/admin/schedules?" + params,
                          scheduleName="WKWebView schedule " + secrets.token_hex(6))
    data = root / "desktop"
    data.mkdir(mode=0o700)
    try:
        run = subprocess.run(
            [desktop], cwd=root, text=True, capture_output=True, timeout=140, input=json.dumps(native_fixture),
            env=dict(environment, MANTIS_DESKTOP_DATA_DIR=str(data), MANTIS_PORTAL_NATIVE_SCHEDULE_FIXTURE="1"),
        )
    finally:
        # Production startup keys its local Hub credential by the canonical
        # data directory. Reclaim just this fixture's unique Keychain entry.
        suffix = hashlib.sha256(os.fsencode(data.resolve())).hexdigest()
        subprocess.run(
            ["/usr/bin/security", "delete-generic-password", "-s", "com.mantis.taskhub.local",
             "-a", "owner:" + suffix],
            env=environment, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False, timeout=8,
        )
    if run.returncode != 0:
        # The native driver emits stage names only. Suppress other application
        # output, including any local sidecar login or WebKit diagnostics.
        for line in run.stderr.splitlines():
            if line.startswith("Mantis WKWebView schedule acceptance: "):
                print(line, file=sys.stderr)
        raise RuntimeError("The native team WKWebView failed its project schedule scenario")
    prefix = "MANTIS_TAURI_PROJECT_SCHEDULE_PROOF "
    receipts = [line[len(prefix):] for line in run.stdout.splitlines() if line.startswith(prefix)]
    if len(receipts) != 1:
        raise RuntimeError("The native team WKWebView did not emit its project schedule receipt")
    print(json.dumps(json.loads(receipts[0]), separators=(",", ":")))



def codex_checkout(hub_binary, root, hub, owner, title):
    project, change = PROJECTS[0], "team-codex"
    checkout = root / "checkout"
    checklist = checkout / "openspec/changes" / change / "tasks.md"
    checklist.parent.mkdir(parents=True)
    original = f"## Runner proof\n\n- [ ] 1.1 {title}\n- [ ] 1.2 Check untouched task\n".encode()
    checklist.write_bytes(original)
    remote = "https://fixture.invalid/mantis/team-checklist.git"
    subprocess.run(["git", "init", "-q", checkout], check=True)
    subprocess.run(["git", "-C", checkout, "remote", "add", "origin", remote], check=True)

    def cli(operation, *flags):
        return subprocess.check_output(
            [hub_binary, operation, "-url", hub, "-project", project, *flags],
            env=dict(os.environ, MANTIS_TOKEN=owner, MANTIS_OWNER_TOKEN=owner), text=True,
        )

    binding = json.loads(cli("link-repo", "-remote", remote))
    tasks = json.loads(cli("import", "-change", change, "-repository", binding["id"], "-file", checklist))

    def verify_writeback():
        assert checklist.read_bytes() == original
        use_rust = os.environ.get("MANTIS_PORTAL_RUST_WRITEBACK") == "1"
        if use_rust:
            sdk = Path(__file__).resolve().parents[2] / "sdk/rust/Cargo.toml"
            env = dict(os.environ, MANTIS_WIRE_HUB_URL=hub, MANTIS_WIRE_OWNER_TOKEN=owner,
                       MANTIS_WIRE_WRITEBACK_PROJECT=project, MANTIS_WIRE_WRITEBACK_CHANGE=change,
                       MANTIS_WIRE_WRITEBACK_FILE=str(checklist), MANTIS_WIRE_WRITEBACK_TASK=tasks[0]["id"])
            subprocess.run(["cargo", "test", "--locked", "--manifest-path", sdk, "--test", "http_contract",
                            "rust_checklist_writeback_replays_on_a_live_hub", "--", "--ignored", "--exact"],
                           env=env, stdout=sys.stderr, check=True)
        else:
            cli("sync", "-change", change, "-file", checklist)
        updated = checklist.read_bytes()
        assert updated == original.replace(b"[ ] 1.1", b"[x] 1.1", 1)
        evidence = {"repository": binding["id"], "path": str(checklist.relative_to(checkout)),
                    "before": hashlib.sha256(original).hexdigest(), "after": hashlib.sha256(updated).hexdigest()}
        if use_rust:
            evidence["client"] = "rust"
        return evidence

    return tasks[0]["id"], verify_writeback


def expired_fixture_session(account, secret):
    user = {"id": account["id"], "loginName": account["login"], "isGuest": False,
            "authTime": (datetime.now(timezone.utc) - timedelta(days=8)).isoformat()}
    payload = base64.urlsafe_b64encode(json.dumps(user).encode()).rstrip(b"=")
    signature = hmac.new(secret.encode(), payload, hashlib.sha256).hexdigest()
    return payload.decode() + "." + signature


@contextmanager
def revoke_fixture_viewer(marker, hub, owner, viewer_id):
    stop = threading.Event()
    result = []
    def worker():
        while not stop.wait(0.1):
            if marker.exists():
                try:
                    call(hub, HUB + "/agents/" + viewer_id + "?request_id=native-portal-test-revoke",
                         token=owner, method="DELETE")
                    result.append(True)
                except (AssertionError, OSError) as error:
                    result.append(error)
                return
    thread = threading.Thread(target=worker)
    thread.start()
    try:
        yield result
    finally:
        stop.set()
        thread.join()


def run_codex_review(binaries, gateway, web, root):
    dsn = os.environ["MANTIS_PORTAL_TEST_POSTGRES_DSN"]
    connection = urlsplit(dsn)
    if connection.hostname not in ("127.0.0.1", "localhost") or not connection.path.startswith("/mantis_test_"):
        raise ValueError("Use a fresh local mantis_test_* database for the two-team Codex fixture")
    reconnect = os.environ.get("MANTIS_PORTAL_NATIVE_RECONNECT") == "1"
    validate_session = os.environ.get("MANTIS_PORTAL_NATIVE_SESSION") == "1"
    if (reconnect or validate_session) and not os.environ.get("MANTIS_PORTAL_NATIVE_DESKTOP"):
        raise ValueError("The native team fixtures need a WKWebView acceptance app")
    use_shell = reconnect or validate_session
    worker = "shell" if use_shell else "codex"
    gate_name = "Team shell approval" if use_shell else "Team Codex approval"
    title = "Verify 19 + 23 from shell" if use_shell else "Verify 19 + 23 with Codex"
    hub_binary = binaries / "mantis-hub"
    gate_binary = Path(os.environ.get("MANTIS_PORTAL_GATE_MCP", binaries / "mantis-gate-mcp")).resolve(strict=True)
    project, foreign_project = PROJECTS[0], "portal-foreign"
    service, runner_token = secrets.token_hex(32), secrets.token_hex(32)
    execution_env = {key: value for key, value in os.environ.items() if not key.startswith(("AGENTFLOW_", "MANTIS_"))}
    execution_env.update(AGENTFLOW_SESSION_SECRET=secrets.token_hex(32), MANTIS_DESKTOP_DISPATCH_TOKEN=service,
                         AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN=runner_token)
    hub_env = {key: value for key, value in os.environ.items() if not key.startswith("MANTIS_")}
    hub_env["MANTIS_POSTGRES_DSN"] = dsn
    subprocess.run([hub_binary, "init", "-driver", "postgres"], env=hub_env, check=True,
                   stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    hub_env["MANTIS_POSTGRES_SCHEMA_MODE"] = "audit"

    with ExitStack() as stack:
        command, address_pattern = execution_args(binaries / "mantis-execution", root, execution_env)
        accounts, browsers = {}, {}
        # Seed the accounts before starting the execution instance used by both clients.
        # Registration and login share an IP-based rate limit on the live server.
        with serve(command, root / "execution-init.log", address_pattern, execution_env) as initial:
            for role in ("admin", "member", "viewer", "foreign"):
                accounts[role], browsers[role] = register_execution_account(initial, f"portal-codex-{role}")
        execution = stack.enter_context(serve(command, root / "execution.log", address_pattern, execution_env))
        administrator = browsers["admin"]
        call(execution, "/api/projects", client=administrator, method="POST", data={
            "id": project, "name": "Codex team execution", "ownerId": accounts["admin"]["id"],
            "members": [{"userId": accounts[role]["id"], "role": role} for role in ("member", "viewer")],
        })
        call(execution, "/api/projects", client=browsers["foreign"], method="POST", data={
            "id": foreign_project, "name": "Foreign team execution", "ownerId": accounts["foreign"]["id"],
        })
        runner_owner = None
        if managed_execution(execution_env):
            runner_owner = browsers["member"]
            service = execution_dispatch_token(execution, runner_owner)
            runner_token = runner_bind_code(execution, runner_owner)
        runner_env = {} if use_shell else codex_runner_environment(root, gate_binary)
        runner = start_runner(stack, binaries, root, execution, runner_token, f"Team {worker} Runner", runner_env)
        agent = "portal-codex-role"
        flow = "portal-codex-gate"
        call(execution, "/api/sandboxes", client=administrator, method="PUT", data={
            "id": "portal-codex-native", "projectId": project, "name": "Codex native", "driver": "native",
        })
        if use_shell:
            work = {"id": "work", "name": "Shell evidence", "type": "script", "scriptLanguage": "shell",
                    "script": "echo $((19 + 23))", "maxAttempts": 1}
        else:
            call(execution, "/api/agents", client=administrator, method="PUT", data={
                "id": agent, "name": "Codex quick verification", "projectId": project, "executorId": "codex",
                "prompt": "Compute 19 + 23 and submit a passing gate result via the supplied gate tool with the sum as evidence. Do not modify files.",
            })
            work = {"id": "work", "name": "Codex evidence", "type": "agent", "agentId": agent,
                    "executorId": "codex", "maxAttempts": 1}
        call(execution, "/api/workflows", client=administrator, method="PUT", data={
            "id": flow, "projectId": project, "name": f"Team {worker} workflow", "sandboxProfileId": "portal-codex-native",
            "nodes": [work, {"id": "gate", "name": gate_name, "type": "approval", "maxAttempts": 1}],
            "edges": [{"id": "review", "source": "work", "target": "gate", "when": "success"}],
        })
        call(execution, f"/api/workflows/{flow}/publish", client=administrator, method="POST", data={})
        share_runner(execution, project, runner, flow, administrator, runner_owner)

        def start_hub(tenant, managed):
            owner = secrets.token_hex(32)
            env = dict(hub_env, MANTIS_OWNER_TOKEN=owner, MANTIS_TENANT_ID=tenant, MANTIS_INSTANCE_ID=tenant)
            if managed:
                env.update(MANTIS_LOOPFORGE_URL=execution, MANTIS_LOOPFORGE_TOKEN=service)
            hub = stack.enter_context(serve(
                [hub_binary, "serve", "-driver", "postgres", "-listen", "127.0.0.1:0", "-parent-stdin",
                 "-print-address", "-dispatch-interval", "300ms"],
                root / f"{tenant}.log", r"Hub listening address=(127\.0\.0\.1:\d+)", env,
            ))
            call(hub, HUB + "/projects", token=owner, method="POST", data={"id": project})
            return hub, owner

        hub, owner = start_hub("portal-codex-team", True)
        other_hub, other_owner = start_hub("portal-codex-other", False)
        call(hub, HUB + "/dispatches/bindings", token=owner, method="POST", data={
            "project": project, "base_url": execution, "platform_project": project, "workflow_id": flow,
            "runner_id": runner, "enabled": True, "request_id": "portal-codex-bind",
        })
        task, verify_writeback = codex_checkout(hub_binary, root, hub, owner, title)
        desktop_task = None
        if os.environ.get("MANTIS_PORTAL_NATIVE_DESKTOP"):
            desktop_task = call(hub, HUB + "/tasks/create", token=owner, method="POST", data={
                "project": project, "request_id": "team-desktop-task", "title": "Team desktop dispatch proof",
            })["id"]
        call(other_hub, HUB + "/tasks/create", token=other_owner, method="POST",
             data={"project": project, "request_id": "other-team-task", "title": "Other team own task"})

        def grant(role, endpoint, key, execution_project, scope="read"):
            body = {"project": project, "name": f"Acceptance {role}", "request_id": f"codex-credential-{role}"}
            path = "/reviewers" if role == "admin" else "/agents"
            if role != "admin":
                body["scope"] = scope
            credential = call(endpoint, HUB + path, token=key, method="POST", data=body)
            file = root / f"{role}.token"
            file.write_text(credential["token"])
            file.chmod(0o600)
            return {
                "execution_user_id": accounts[role]["id"], "execution_login": accounts[role]["login"],
                "projects": [{"hub_project": project, "execution_project": execution_project, "hub_token_file": file.name}],
            }, credential["agent_id"]

        admin, reviewer = grant("admin", hub, owner, project)
        member, _ = grant("member", hub, owner, project, "write")
        viewer, viewer_id = grant("viewer", hub, owner, project)
        foreign, _ = grant("foreign", other_hub, other_owner, foreign_project, "write")

        def start_portal(label, target, members):
            members_file = root / f"{label}-members.json"
            members_file.write_text(json.dumps({"members": members}))
            return stack.enter_context(serve(
                [gateway, "-listen", "127.0.0.1:0", "-mount", MOUNT, "-hub", target,
                 "-execution", execution, "-web-dir", web, "-team-members", members_file],
                root / f"{label}.log", r"Mantis portal listening at (127\.0\.0\.1:\d+)",
            )) + MOUNT + "/"

        base = start_portal("codex-portal", hub, [admin, member, viewer, foreign])
        foreign_base = start_portal("foreign-portal", other_hub, [foreign])
        offline = root / "team-network-offline" if reconnect else None
        if offline:
            base = stack.enter_context(disconnectable_portal(base, offline))
        revoke = root / "revoke-native-viewer" if validate_session else None
        revoked = stack.enter_context(revoke_fixture_viewer(revoke, hub, owner, viewer_id)) if revoke else None
        fixture = {"base": base, "foreignBase": foreign_base, "project": project, "task": task, "runner": runner,
                   "accounts": accounts, "reviewer": reviewer, "execution": execution, "desktopTask": desktop_task,
                   "offline": str(offline) if offline else None, "gateName": gate_name, "title": title, "worker": worker,
                   "revoke": str(revoke) if revoke else None}
        browser_env = dict(os.environ, PORTAL_CODEX_FIXTURE=json.dumps(fixture))
        if validate_session:
            browser_env["MANTIS_PORTAL_EXPIRED_COOKIE"] = expired_fixture_session(accounts["admin"], execution_env["AGENTFLOW_SESSION_SECRET"])
        proof = subprocess.check_output(["node", Path(__file__).with_name("portal-codex-review.mjs")],
                                        env=browser_env, text=True)
        if revoke:
            assert revoked == [True], revoked
        result = json.loads(proof)
        result["writeback"] = verify_writeback()
        detail = call(hub, f"{HUB}/projects/{project}/tasks/{task}", token=owner)
        assert detail["status"] == "done" and detail["spec_sync_status"] == "synced"
        print(json.dumps(result))


@contextmanager
def persisted_legacy_evaluation(db_path, marker, run_id, owner_id):
    eval_id = "legacy-sdk-evaluation"
    summary = "The persisted evaluation resumed after reconnecting."
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    stop = threading.Event()
    with sqlite3.connect(db_path, timeout=10) as db:
        db.execute(
            "INSERT INTO run_evals(id, run_id, status, score, passed, model, created_by, payload, created_at) "
            "VALUES(?, ?, 'running', 0, 0, 'codex', ?, '{}', ?)", (eval_id, run_id, owner_id, now),
        )

    def finish_after_snapshot():
        while not stop.wait(0.05):
            if not marker.exists():
                continue
            payload = json.dumps({"result": {"summary": summary, "score": 88, "passed": True}})
            with sqlite3.connect(db_path, timeout=10) as db:
                db.execute(
                    "UPDATE run_evals SET status = 'succeeded', score = 88, passed = 1, payload = ?, finished_at = ? WHERE id = ?",
                    (payload, datetime.now(timezone.utc).replace(tzinfo=None), eval_id),
                )
            return

    worker = threading.Thread(target=finish_after_snapshot)
    worker.start()
    try:
        yield {"id": eval_id, "run": run_id, "project": PROJECTS[1], "finish": str(marker), "summary": summary}
    finally:
        stop.set()
        worker.join()


def seed_legacy_evolution(origin, db_path, owner, project, original):
    # Start from a completed evaluation fixture so the browser can exercise
    # review and traffic controls without a provider credential.
    rule_id = "legacy-sdk-evolution-canary-rule"
    content = "- Keep the existing outcome"
    call(origin, "/api/rules", client=owner, method="PUT", data={
        "id": rule_id, "projectId": project, "name": "Legacy canary rule", "content": content,
    })
    source = call(origin, f"/api/runs/{original}", client=owner)
    comparison = call(origin, "/api/runs", client=owner, method="POST", status=201, data={
        "projectId": project, "workflowId": source["workflowId"], "input": "Persisted evolution comparison fixture",
    })["id"]
    wait_for(lambda: call(origin, f"/api/runs/{comparison}", client=owner)["status"] == "waiting",
             "Evolution comparison run did not reach its gate")
    call(origin, f"/api/runs/{comparison}/approve", client=owner, method="POST", data={"nodeId": "gate"})
    wait_for(lambda: call(origin, f"/api/runs/{comparison}", client=owner)["status"] == "succeeded",
             "Evolution comparison run did not finish")
    proposal_id, replay_id = "legacy-sdk-canary-proposal", "legacy-sdk-canary-replay"
    now = datetime.now(timezone.utc)
    proposal = {
        "id": proposal_id, "projectId": project, "assetKind": "rule", "assetId": rule_id,
        "title": "Legacy canary proposal", "baseContent": content, "candidateContent": "- Expand the report",
        "baseHash": hashlib.sha256(content.encode()).hexdigest()[:16], "status": "pending",
        "summary": {"total": 1, "finished": 1, "unchanged": 1, "passed": True},
        "createdAt": now.isoformat(), "updatedAt": now.isoformat(),
    }
    replay = {
        "id": replay_id, "proposalId": proposal_id, "projectId": project, "sourceRunId": original,
        "runId": comparison, "group": "holdout", "status": "succeeded", "outcome": "unchanged",
    }
    created = now.replace(tzinfo=None)
    with sqlite3.connect(db_path, timeout=10) as db:
        db.execute(
            "INSERT INTO evo_proposals(id, project_id, status, asset_kind, asset_id, revision, payload, created_at, updated_at) "
            "VALUES(?, ?, 'pending', 'rule', ?, 1, ?, ?, ?)",
            (proposal_id, project, rule_id, json.dumps(proposal), created, created),
        )
        db.execute(
            "INSERT INTO evo_replays(id, proposal_id, run_id, status, payload, created_at, updated_at) "
            "VALUES(?, ?, ?, 'succeeded', ?, ?, ?)",
            (replay_id, proposal_id, comparison, json.dumps(replay), created, created),
        )
    return {"proposal": proposal_id, "replay": replay_id, "comparison": comparison, "rule": rule_id, "liveContent": content}


@contextmanager
def skillhub_fixture():
    """Serve a test catalog and redirect files to a separate loopback origin."""
    key = secrets.token_hex(24)
    slug, namespace = "release-checklist", "fixture"
    preview_path = "ref/版本 +100%.md"
    versions = ("2.0.0", "1.0.0")
    redirects = []
    catalog_requests = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def send_payload(self, value, content_type="application/json"):
            body = json.dumps(value).encode() if content_type == "application/json" else value
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    class Files(Handler):
        def do_GET(self):
            redirects.append((self.headers.get("X-API-Key"), self.headers.get("X-Client-User-Id")))
            type_, _, version = urlsplit(self.path).path.lstrip("/").partition("/")
            if version not in (*versions, "3.0.0"):
                return self.send_error(404)
            if type_ == "preview":
                return self.send_payload(f"Preview from {version}\n".encode(), "text/plain")
            if type_ != "package":
                return self.send_error(404)
            if version == "3.0.0":
                return self.send_payload(b"invalid archive", "application/zip")
            output = BytesIO()
            with ZipFile(output, "w") as package:
                package.writestr("SKILL.md", f"---\nname: release-checklist\ndescription: Test fixture\n---\nRelease {version}\n")
                package.writestr(preview_path, f"Preview from {version}\n")
            self.send_payload(output.getvalue(), "application/zip")

    class Catalog(Handler):
        def do_GET(self):
            if self.headers.get("X-API-Key") != key or not self.headers.get("X-Client-User-Id"):
                return self.send_error(401)
            target = urlsplit(self.path)
            catalog_requests.append(target.path)
            args = parse_qs(target.query)
            version = args.get("version", [versions[0]])[0]
            if target.path == "/api/skills":
                return self.send_payload({"code": 0, "data": {"total": 1, "skills": [{
                    "slug": slug, "name": "Release checklist", "version": versions[0],
                    "category": "office", "namespace": {"handle": namespace},
                }]}})
            if target.path == "/api/v1/categories":
                return self.send_payload({"items": [{"key": "office", "name": "Office", "active": True}]})
            if args.get("namespace") != [namespace]:
                return self.send_error(400)
            if target.path == "/api/v1/download" and args.get("slug") == [slug]:
                return self.redirect_file("package", version)
            base = f"/api/v1/skills/{slug}"
            if target.path == base:
                return self.send_payload({"namespace": {"handle": namespace}, "owner": {"handle": namespace},
                    "latestVersion": {"version": versions[0]},
                    "skill": {"slug": slug, "displayName": "Release checklist", "summary": "Release checklist",
                              "category": "office", "stats": {"versions": len(versions)}}})
            if target.path == base + "/versions":
                return self.send_payload({"versions": [{"version": version} for version in versions]})
            if target.path == base + "/files":
                return self.send_payload({"files": [{"path": preview_path, "size": 19}]})
            if target.path == base + "/evaluation":
                return self.send_payload({"dimensions": {"trust": {"items": {"scan": {"score": 5}}}},
                                          "userSummary": "Reviewed fixture"})
            if target.path == base + "/file" and args.get("path") == [preview_path]:
                return self.redirect_file("preview", version)
            self.send_error(404)

        def redirect_file(self, name, version):
            self.send_response(302)
            self.send_header("Location", f"http://127.0.0.1:{files.server_port}/{name}/{version}?signature=fixture")
            self.end_headers()

    with ExitStack() as stack:
        files = stack.enter_context(ThreadingHTTPServer(("127.0.0.1", 0), Files))
        catalog = stack.enter_context(ThreadingHTTPServer(("127.0.0.1", 0), Catalog))
        for server in (files, catalog):
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            stack.callback(thread.join)
            stack.callback(server.shutdown)
        yield f"http://127.0.0.1:{catalog.server_port}", key
        assert "/api/v1/download" in catalog_requests and redirects
        assert all(headers == (None, None) for headers in redirects), "Catalog credentials reached package storage"


@contextmanager
def tracker_fixture():
    """Speak the two tracker MCP protocols on a loopback-only server."""
    token = secrets.token_hex(24)
    story = "1010000000100000955"
    foreign = "1010000000100010955"
    pushed = "1010000000888899555"
    calls = []
    lock = threading.Lock()

    class Tracker(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def do_POST(self):
            if self.headers.get("Authorization") != "Bearer " + token:
                self.send_error(401)
                return
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            method = request["method"]
            if method == "notifications/initialized":
                self.send_response(202)
                self.end_headers()
                return
            if method == "initialize":
                result = {"protocolVersion": "2024-11-05", "capabilities": {},
                          "serverInfo": {"name": "tracker-fixture", "version": "1"}}
            elif method == "tools/call":
                params = request["params"]
                args = params["arguments"]
                tool = args.get("tool_name", params["name"])
                data = args.get("tool_args", args)
                with lock:
                    calls.append((self.path, tool, data))
                    revision = sum(name == "stories_get" for _, name, _ in calls)
                if self.path == "/tapd" and tool == "stories_get":
                    if data["id"] not in (story, foreign):
                        self.send_error(400)
                        return
                    payload = {"data": [{"id": data["id"], "name": f"Tracker revision {revision}",
                                         "description": f"Remote detail {revision}", "status": "open"}]}
                elif self.path == "/tapd" and tool == "stories_create":
                    payload = {"id": pushed, "name": data["name"], "status": "open"}
                elif self.path == "/tapd" and tool == "comments_create":
                    payload = {"data": {"id": "fixture-comment"}}
                elif self.path == "/gongfeng" and tool == "create_issue":
                    payload = {"id": 9155, "iid": 42, "title": data["title"], "state": "opened"}
                else:
                    self.send_error(400)
                    return
                result = {"content": [{"type": "text", "text": json.dumps(payload)}]}
            else:
                self.send_error(400)
                return
            response = json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": result}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(response)))
            self.end_headers()
            self.wfile.write(response)

    with ThreadingHTTPServer(("127.0.0.1", 0), Tracker) as server:
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            yield {"origin": f"http://127.0.0.1:{server.server_port}", "token": token, "story": story, "foreign": foreign, "pushed": pushed}
            assert [tool for _, tool, _ in calls].count("stories_get") == 4, "Rejected or invalid submissions called TAPD"
            comments = [args for _, tool, args in calls if tool == "comments_create"]
            assert len(comments) == 1 and comments[0]["entry_id"] == story
            assert "Verify the imported requirement" in comments[0]["description"]
            pushed_stories = [args for _, tool, args in calls if tool == "stories_create"]
            assert len(pushed_stories) == 1 and pushed_stories[0]["iteration_id"] == "10000001"
            assert [tool for _, tool, _ in calls].count("create_issue") == 1
        finally:
            server.shutdown()
            worker.join()


def seed_legacy_preview(db_path, project, run_id, zip_path):
    # Preview storage uses a zstd-compressed tar. This fixture has one file,
    # index.html, containing "<h1>Mantis SDK preview fixture</h1>\n".
    bundle = base64.b64decode(
        "KLUv/QRYRQMAokQRGIDFOhEpZGOrKp4Il2CFku1tbpLLZgE6CQFDblgLZU9WNLAMWNioUSAauV87GHLrP7B1lNfzpNT/PyXi/8/CtBPmJo8DCwD8BHhALcGinpujAAAZuFAUM22oDH5uGOBYuYxNwAsLpISR"
    )
    sha = hashlib.sha256(bundle).hexdigest()
    now = datetime.now(timezone.utc)
    with sqlite3.connect(db_path, timeout=10) as db:
        db.execute("INSERT INTO preview_blobs (sha256, content, size, created_at) VALUES (?, ?, ?, ?)",
                   (sha, bundle, len(bundle), now))
        db.execute("""INSERT INTO run_previews
            (id, run_id, project_id, kind, status, source_path, storage_key, content_sha256,
             compressed_size, expanded_size, file_count, entry_file, backend_url, expires_at, created_at, updated_at)
            VALUES ('legacy-sdk-preview', ?, ?, 'static', 'ready', 'dist', ?, ?, ?, 36, 1, 'index.html', '', ?, ?, ?)""",
            (run_id, project, sha, sha, len(bundle), now + timedelta(minutes=10), now, now))
    return {"zipPath": str(zip_path)}


def seed_legacy_notification(origin, db_path, owner, project, owner_id):
    # Model states normally produced by the chat provider without sending a
    # trial notification or opening a provider connection during this test.
    now = datetime.now(timezone.utc)
    expires = now + timedelta(minutes=15)
    bot = call(origin, "/api/notification-bots", client=owner, method="POST", data={
        "projectId": project, "name": "Notification receipt fixture", "botId": "legacy-sdk-notification-bot",
        "secret": "fixture-disabled-credential", "channel": "wecom", "enabled": False, "interactionEnabled": False,
        "writeApproval": "confirm",
    })["id"]
    delivery = "legacy-sdk-notification-delivery"
    interaction = "legacy-sdk-notification-interaction"
    claim_binding = "legacy-sdk-unbound-sender"
    revoke_binding = "legacy-sdk-bound-sender"
    binding_token = secrets.token_hex(32)
    draft_ids = [secrets.token_hex(16) for _ in range(2)]
    with sqlite3.connect(db_path, timeout=10) as db:
        db.execute("""INSERT INTO notification_deliveries
            (id, project_id, bot_id, status, content, event_type, target_name, created_at, next_attempt_at)
            VALUES (?, ?, ?, 'send_unknown', 'fixture-private-content', 'succeeded', 'Fixture chat', ?, ?)""",
            (delivery, project, bot, now, now))
        db.execute("""INSERT INTO bot_interactions
            (id, bot_id, project_id, status, created_at, updated_at)
            VALUES (?, ?, ?, 'reply_unknown', ?, ?)""", (interaction, bot, project, now, now))
        db.executemany("""INSERT INTO bot_pending_drafts
            (id, config_id, project_id, user_id, status, summary, drafts, expires_at, created_at, updated_at)
            VALUES (?, ?, ?, ?, 'pending', 'Legacy SDK draft fixture', '[]', ?, ?, ?)""",
            [(draft_id, bot, project, owner_id, expires, now, now) for draft_id in draft_ids])
        db.executemany("""INSERT INTO bot_user_bindings
            (id, bot_id, config_id, channel, sender_id, user_id, created_at, updated_at)
            VALUES (?, 'fixture-wecom', '', 'wecom', ?, ?, ?, ?)""",
            [(claim_binding, "fixture-sender-pending", 0, now, now),
             (revoke_binding, "fixture-sender-bound", owner_id, now, now)])
        db.execute("""INSERT INTO bot_binding_challenges
            (id, binding_id, config_id, channel, sender_mask, status, expires_at, created_at)
            VALUES (?, ?, '', 'wecom', 'fi***ng', 'pending', ?, ?)""",
            (hashlib.sha256(binding_token.encode()).hexdigest(), claim_binding, expires, now))
    return dict(bot=bot, delivery=delivery, interaction=interaction, drafts=draft_ids,
                revokeBinding=revoke_binding, bindingToken=binding_token)


@contextmanager
def persisted_legacy_conversation_controls(db_path, root, project, owner_id, member_id):
    session_id = "legacy-sdk-live-controls"
    generation_id = "legacy-sdk-active-generation"
    begin, active = root / "begin-conversation-controls", root / "active-conversation-controls"
    stop = threading.Event()

    def seed_control_state():
        while not stop.wait(0.05):
            if not begin.exists():
                continue
            now = datetime.now(timezone.utc)
            payload = {"id": generation_id, "sessionId": session_id, "projectId": project,
                       "status": "running", "events": [], "messageCount": 1}
            approvals = []
            for key, actor in [("sdk-owner-approval", owner_id), ("sdk-member-approval", member_id)]:
                item = {"path": "offline-fixture", "apiKey": "sdk-private-placeholder"}
                approvals.append({"id": key, "generationId": generation_id, "actorId": actor,
                                  "tool": "write_fixture", "phase": "generation", "decision": "pending",
                                  "input": item, "createdAt": now.isoformat()})
            payload["nativeApprovals"] = approvals
            with sqlite3.connect(db_path, timeout=10) as db:
                db.execute("""INSERT INTO assistant_generations
                    (session_id, user_id, generation_id, status, cancel_requested, payload, updated_at)
                    VALUES (?, ?, ?, 'running', false, ?, ?)""",
                    (session_id, owner_id, generation_id, json.dumps(payload), now))
            active.write_text("ready")
            return

    worker = threading.Thread(target=seed_control_state)
    worker.start()
    try:
        yield dict(sessionId=session_id, generationId=generation_id, begin=str(begin), active=str(active),
                   ownerId=owner_id, memberId=member_id)
    finally:
        stop.set()
        worker.join()


@contextmanager
def persisted_legacy_metrics_template(db_path, root):
    workflow_id = "generic-backend-delivery"
    agent = {"id": "sdk-template-code", "name": "SDK template role", "executorId": "codex", "version": 1,
             "description": "Legacy SDK fixture role"}
    workflow = {"id": workflow_id, "name": "SDK execution fixture template", "version": 1, "revision": 1,
                "status": "published", "sandboxProfileId": f"{PROJECTS[0]}-native",
                "nodes": [{"id": "code", "name": "Fixture role", "type": "agent", "agentId": agent["id"]}], "edges": []}
    trigger = root / "seed-legacy-metrics-template"
    stopped = threading.Event()

    def seed():
        # Keep the generic catalog empty until the quick-access fallback has been tested.
        while not stopped.wait(0.05):
            if trigger.exists():
                with sqlite3.connect(db_path, timeout=10) as db:
                    db.execute("INSERT INTO generic_templates (id, name, payload, updated_at) VALUES (?, ?, ?, ?)",
                               (workflow_id, workflow["name"], json.dumps({"Workflow": workflow, "Agents": [agent]}),
                                datetime.now(timezone.utc)))
                return

    worker = threading.Thread(target=seed)
    worker.start()
    try:
        yield str(trigger)
    finally:
        stopped.set()
        worker.join()


def run_legacy_sdk(binaries, root):
    secret = secrets.token_hex(32)
    rollout = root / "rollout"
    rollout.write_text("core,workbench,admin\n")
    env = {key: value for key, value in os.environ.items() if not key.startswith(("AGENTFLOW_", "MANTIS_"))}
    env.update(AGENTFLOW_SESSION_SECRET=secret, MANTIS_EXECUTION_ROLLOUT_FILE=str(rollout))
    env.update(AGENTFLOW_GONGFENG_OAUTH_CLIENT_ID="mantis-legacy-oauth-fixture",
               AGENTFLOW_GONGFENG_OAUTH_CLIENT_SECRET=secrets.token_hex(24),
               AGENTFLOW_GONGFENG_OAUTH_REDIRECT_URI="https://mantis.example.test/api/auth/gongfeng/callback",
               AGENTFLOW_GONGFENG_HOST="gongfeng.example.test")
    env["AGENTFLOW_CREDENTIAL_KEYS"] = "fixture:" + base64.b64encode(secrets.token_bytes(32)).decode()
    clarification_cli = root / "clarification-codex"
    shutil.copyfile(Path(__file__).with_name("clarification-model-fixture.py"), clarification_cli)
    clarification_cli.chmod(0o700)
    env["AGENTFLOW_CODEX_BIN"] = str(clarification_cli)
    env["AGENTFLOW_CODEBUDDY_BIN"] = str(root / "no-external-codebuddy")
    env["AGENTFLOW_APPROVAL_EGRESS_ALLOW_CIDRS"] = "127.0.0.1/32"
    install_release = cli_install_fixture(root, env)
    command, address_pattern = execution_args(binaries / "mantis-execution", root, env, isolated_sqlite=True)
    with ExitStack() as stack:
        tracker = stack.enter_context(tracker_fixture())
        vault, vault_token = stack.enter_context(obsidian_fixture())
        legacy_knowledge, knowledge_calls = stack.enter_context(legacy_knowledge_fixture())
        git, git_reads = stack.enter_context(git_read_fixture(root))
        models_url, models_key, models_reads = stack.enter_context(model_catalog_fixture())
        other_models_url, _, other_models_reads = stack.enter_context(model_catalog_fixture())
        for key in ("NO_PROXY", "no_proxy"):
            env[key] = ",".join(filter(None, [env.get(key), "localhost,127.0.0.1"]))
        market_url, market_key = stack.enter_context(skillhub_fixture())
        env.update(SKILLHUB_BASE_URL=market_url, SKILLHUB_API_KEY=market_key)
        origin = stack.enter_context(serve(command, root / "execution.log", address_pattern, env))
        password, runs, owner_id, owner = setup_execution(origin, stream_fixture=True)
        call(origin, "/api/platform/git-http-hosts", client=owner, method="POST", status=201,
             data={"host": git["endpoint"]})
        runner = start_runner(stack, binaries, root, origin, runner_bind_code(origin, owner), "Legacy SDK Runner")
        viewer_account, viewer = register_execution_account(origin, "legacy-sdk-viewer")
        member_account, member = register_execution_account(origin, "legacy-sdk-member")
        maintainer_account, maintainer = register_execution_account(origin, "legacy-sdk-insight-maintainer")
        model_account, model_browser = register_execution_account(origin, "legacy-sdk-model-settings")
        for user_id, client in ((owner_id, owner), (member_account["id"], member)):
            call(origin, f"/api/users/{user_id}/credentials", client=client, method="PUT",
                 data={"codexApiKey": "fixture-schedule-key", "codexBaseUrl": market_url + "/unused-model",
                       "codexModels": [{"id": "gpt-5", "name": "Schedule fixture"}]})
        project, run_id = PROJECTS[0], runs[PROJECTS[0]]
        data = call(origin, f"/api/projects/{project}", client=owner)
        call(origin, "/api/projects", client=owner, method="PUT", data={
            "id": project, "name": data["name"], "membersVersion": data["membersVersion"],
            "members": [{"userId": viewer_account["id"], "role": "viewer"},
                        {"userId": maintainer_account["id"], "role": "maintainer"}],
        })
        wait_for(lambda: call(origin, f"/api/runs/{run_id}", client=owner)["status"] == "waiting",
                 "Legacy SDK run did not reach the approval gate")
        with owner.open(origin + f"/api/runs/{run_id}/stream?after=0&logsAfter=0", timeout=8) as events:
            frame = []
            for line in iter(events.readline, b""):
                frame.append(line.decode())
                if line == b"\n":
                    break
            deltas = json.loads(next(line[6:] for line in frame if line.startswith("data: ")))
            assert deltas["telemetryDelta"] and deltas["logDelta"], "Run needs both stream cursors"
        eval_run = runs[PROJECTS[1]]
        wait_for(lambda: call(origin, f"/api/runs/{eval_run}", client=owner)["status"] == "waiting",
                 "Evaluation fixture run did not reach its gate")
        call(origin, f"/api/runs/{eval_run}/approve", client=owner, method="POST", data={"nodeId": "gate"})
        wait_for(lambda: call(origin, f"/api/runs/{eval_run}", client=owner)["status"] == "succeeded",
                 "Evaluation fixture run did not finish")
        evolution_project = PROJECTS[1]
        evolution_info = call(origin, f"/api/projects/{evolution_project}", client=owner)
        call(origin, "/api/projects", client=owner, method="PUT", data={
            "id": evolution_project, "name": evolution_info["name"], "membersVersion": evolution_info["membersVersion"],
            "members": [{"userId": viewer_account["id"], "role": "viewer"},
                        {"userId": member_account["id"], "role": "member"}],
        })

        def session(browser):
            jar = next(handler.cookiejar for handler in browser.handlers
                       if isinstance(handler, urllib.request.HTTPCookieProcessor))
            return next(cookie.value for cookie in jar if cookie.name == "agentflow_user")

        fixture = dict(origin=origin, project=project, run=run_id, runner=runner, owner=session(owner), viewer=session(viewer),
                       member=session(member), maintainer=session(maintainer), password=password,
                       expired=expired_fixture_session({"id": owner_id, "login": "portal-execution-user"}, secret),
                       rollout=str(rollout), initialFrame="".join(frame))
        fixture["clarificationFixture"] = str(root)
        fixture["trackerFixture"] = tracker
        fixture["knowledgeFixture"] = dict(endpoint=vault, token=vault_token)
        fixture["legacyKnowledgeFixture"] = legacy_knowledge
        fixture["metricsTemplateSeed"] = stack.enter_context(persisted_legacy_metrics_template(root / "execution.sqlite", root))
        mcp_files = root / "sdk-mcp-files.zip"
        with ZipFile(mcp_files, "w") as bundle:
            bundle.writestr("fixture/server.txt", "Mantis SDK sample MCP content\n")
        fixture["mcpUploadZip"] = str(mcp_files)
        fixture["gitCredentialFixture"] = git
        fixture["modelFixture"] = dict(userId=model_account["id"], cookie=session(model_browser),
                                       endpoint=models_url, key=models_key, otherEndpoint=other_models_url,
                                       release=str(install_release))
        fixture["notificationFixture"] = seed_legacy_notification(origin, root / "execution.sqlite", owner, evolution_project, owner_id)
        preview_zip = root / "sdk-preview.zip"
        fixture["previewFixture"] = seed_legacy_preview(root / "execution.sqlite", project, run_id, preview_zip)
        fixture["canary"] = seed_legacy_evolution(origin, root / "execution.sqlite", owner, evolution_project, eval_run)
        with persisted_legacy_evaluation(root / "execution.sqlite", root / "finish-eval", eval_run, owner_id) as evaluation, \
                persisted_legacy_conversation_controls(root / "execution.sqlite", root, evolution_project,
                                                        owner_id, member_account["id"]) as controls:
            fixture["evaluation"] = evaluation
            connector = call(origin, "/api/knowledge/connectors", client=owner, method="POST", status=201,
                             data={"name": "SDK personal fixture", "type": "mcp",
                                   "endpoint": "https://kb-fixture.invalid/mcp", "enabled": True})
            fixture["conversationFixture"] = dict(controls, connectorId=connector["id"])
            proof = subprocess.check_output(["node", Path(__file__).with_name("legacy-execution-sdk.mjs")],
                                            env=dict(os.environ, MANTIS_LEGACY_SDK_FIXTURE=json.dumps(fixture)), text=True)
        assert len(git_reads) == 2, "Only the two authorized probes may reach the Git fixture"
        assert [args for tool, args in knowledge_calls if tool == "kb_search"] == [
            {"query": "handbook + 当前项目", "sources": ["first-source"]}]
        assert [args for tool, args in knowledge_calls if tool == "kb_fetch"] == [
            {"source": "first-source", "path": legacy_knowledge["documentPath"], "start_line": 2, "end_line": 2}]
        assert [args for tool, args in knowledge_calls if tool == "kb_write_document"] == [
            {"source": "first-source", "path": "guides/reviewed.md", "content": "# Reviewed document\n\nReady to share"}]
        assert len(models_reads) == 4 and not other_models_reads, "Model probes must keep saved keys scoped"
        assert len((root / "cli-install-attempts").read_text().splitlines()) == 1, "Retry started another installation"
        run = call(origin, f"/api/runs/{run_id}", client=owner)
        assert run["status"] == "succeeded" and run["nodes"]["gate"]["status"] == "succeeded"
        with ZipFile(preview_zip) as bundle:
            assert bundle.namelist() == ["index.html"]
            assert bundle.read("index.html") == b"<h1>Mantis SDK preview fixture</h1>\n"
        print(proof.strip())


def run_workspace_sdk(binaries, gateway, web, root):
    env = {key: value for key, value in os.environ.items() if not key.startswith(("AGENTFLOW_", "MANTIS_"))}
    env["AGENTFLOW_SESSION_SECRET"] = secrets.token_hex(32)
    data = root / "hub"
    token = seed_secret(data)
    db = data / "mantis.db"
    hub_bin = binaries / "mantis-hub"
    subprocess.run([hub_bin, "init", "-db", db], check=True, capture_output=True)
    command, pattern = execution_args(binaries / "mantis-execution", root, env, isolated_sqlite=True)
    command += ["-workspaces", root / "server-work"]
    with ExitStack() as stack:
        execution = stack.enter_context(serve(command, root / "execution.log", pattern, env))
        filename = "上下文 +100% #1.txt"
        _, _, _, owner = setup_execution(execution, stream_fixture=True, workspace_filename=filename)
        runner = start_runner(stack, binaries, root, execution, runner_bind_code(execution, owner), "Workspace SDK Runner")
        viewer_account, viewer = register_execution_account(execution, "workspace-sdk-viewer")
        project_id = PROJECTS[0]
        share_runner(execution, project_id, runner, project_id + "-gate", owner, owner)
        run_id = call(execution, "/api/runs", client=owner, method="POST", status=201, data={
            "projectId": project_id, "workflowId": project_id + "-gate", "runnerId": runner,
            "input": "Remote Runner workspace SDK acceptance",
        })["id"]
        project = call(execution, f"/api/projects/{project_id}", client=owner)
        call(execution, "/api/projects", client=owner, method="PUT", data={
            "id": project_id, "name": project["name"], "membersVersion": project["membersVersion"],
            "members": [{"userId": viewer_account["id"], "role": "viewer"}],
        })
        wait_for(lambda: call(execution, f"/api/runs/{run_id}", client=owner)["status"] == "waiting",
                 "Workspace SDK fixture did not reach approval")
        assigned = call(execution, f"/api/runs/{run_id}", client=owner)["executionContext"]
        assert assigned["executionRunnerId"] == runner
        hub = stack.enter_context(serve(
            [hub_bin, "serve", "-db", db, "-listen", "127.0.0.1:0", "-parent-stdin", "-print-address"],
            root / "hub.log", r"Hub listening address=(127\.0\.0\.1:\d+)", dict(env, MANTIS_OWNER_TOKEN=token),
        ))
        portal = stack.enter_context(serve(
            [gateway, "-listen", "127.0.0.1:0", "-mount", MOUNT,
             "-hub", hub, "-execution", execution, "-web-dir", web],
            root / "portal.log", r"Mantis portal listening at (127\.0\.0\.1:\d+)",
        ))

        def session(browser):
            jar = next(handler.cookiejar for handler in browser.handlers
                       if isinstance(handler, urllib.request.HTTPCookieProcessor))
            return next(cookie.value for cookie in jar if cookie.name == "agentflow_user")

        fixture = dict(execution=execution, portal=portal, mount=MOUNT, run=run_id, owner=session(owner),
                       viewer=session(viewer), runner=runner,
                       file=filename)
        try:
            proof = subprocess.check_output(["node", Path(__file__).with_name("workspace-sdk.mjs")],
                                            env=dict(os.environ, MANTIS_WORKSPACE_SDK_FIXTURE=json.dumps(fixture)), text=True)
        except subprocess.CalledProcessError:
            for line in (root / "execution.log").read_text().splitlines():
                if "/workspace/release" in line:
                    print(line, file=sys.stderr)
            raise
        release = f"POST /api/runs/{run_id}/workspace/release -> 200"
        wait_for(lambda: (root / "execution.log").read_text().count(release) == 2,
                 "Local and prefixed workspace releases did not reach the execution service")
        print(proof.strip())


if __name__ == "__main__" and len(sys.argv) == 4 and sys.argv[1] in (
    "--mongodb-project-schedules", "--mongodb-project-schedules-tauri",
):
    gateway, web = (Path(path).resolve(strict=True) for path in sys.argv[2:])
    with tempfile.TemporaryDirectory(prefix="mantis-mongodb-project-schedule-portal-") as temporary:
        run_mongodb_project_schedules(gateway, web, Path(temporary), tauri=sys.argv[1].endswith("-tauri"))
elif __name__ == "__main__" and len(sys.argv) == 3 and sys.argv[2] == "--legacy-sdk":
    with tempfile.TemporaryDirectory(prefix="mantis-legacy-sdk-fixture-") as temporary:
        run_legacy_sdk(Path(sys.argv[1]).resolve(strict=True), Path(temporary))
elif __name__ == "__main__":
    bundle, gateway, web = map(lambda value: Path(value).resolve(strict=True), sys.argv[1:4])
    binaries = bundle / "Contents" / "MacOS"
    if not binaries.is_dir():
        binaries = bundle
    with tempfile.TemporaryDirectory(prefix="mantis-portal-browser-") as temporary:
        receipts = "--dispatch-links" in sys.argv[4:]
        if "--workspace-sdk" in sys.argv[4:]:
            run_workspace_sdk(binaries, gateway, web, Path(temporary))
        elif "--codex-review" in sys.argv[4:]:
            run_codex_review(binaries, gateway, web, Path(temporary))
        else:
            chat_bootstrap = "--chat-bootstrap" in sys.argv[4:]
            chat = "--chat" in sys.argv[4:] or chat_bootstrap
            designer = "--designer" in sys.argv[4:]
            admin = "--execution-admin" in sys.argv[4:]
            run(binaries, gateway, web, Path(temporary), receipts or chat or designer or admin or "--team" in sys.argv[4:],
                receipts, chat, designer, admin, chat_bootstrap)
