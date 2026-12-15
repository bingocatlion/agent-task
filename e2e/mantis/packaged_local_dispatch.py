# SPDX-License-Identifier: GPL-3.0-only
"""Verify the bundled Hub, execution service and local Runner using real HTTP."""
import http.cookiejar
import json
import os
from pathlib import Path
import re
import secrets
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request


def wait_for(read, description, timeout=35):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            value = read()
            if value:
                return value
        except (FileNotFoundError, ConnectionError, urllib.error.URLError, subprocess.CalledProcessError):
            pass
        time.sleep(0.25)
    raise AssertionError(description)


def call(origin, path, *, client=urllib.request, token=None, method="GET", data=None, status=200):
    headers = {"Origin": origin, "Content-Type": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    request = urllib.request.Request(
        origin + path, data=None if data is None else json.dumps(data).encode(),
        method=method, headers=headers,
    )
    try:
        send = client.urlopen if client is urllib.request else client.open
        response = send(request, timeout=12)
    except urllib.error.HTTPError as error:
        response = error
    with response:
        body = response.read()
        if response.code != status:
            raise AssertionError(f"{method} {path}: expected {status}, got {response.code}: {body[:600]!r}")
        return json.loads(body) if body else None


def find_hub_port(log):
    match = re.search(r"Hub listening address=(127\.0\.0\.1:\d+)", log.read_text())
    return match[1] if match else None


def seed_secret(directory):
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    token = secrets.token_hex(32)
    path = directory / "owner.token"
    path.write_text(token)
    path.chmod(0o600)
    return token


def bind_loopback(listener, port):
    try:
        listener.bind(("127.0.0.1", int(port)))
        return True
    except OSError:
        return False


def schema_ledger(database, history):
    with sqlite3.connect(database) as connection:
        version, = connection.execute("PRAGMA user_version").fetchone()
        records = connection.execute("SELECT * FROM " + history + " ORDER BY version").fetchall()
        assert version > 0 and len(records) == version
        return version, records


def interrupt_schema_write(database):
    program = """
import sqlite3, sys
connection = sqlite3.connect(sys.argv[1], isolation_level=None)
connection.execute("BEGIN IMMEDIATE")
connection.execute("ALTER TABLE projects ADD COLUMN incomplete_migration TEXT")
connection.execute("UPDATE mantis_execution_schema_history SET sha256 = 'interrupted'")
print("ddl staged", flush=True)
sys.stdin.buffer.read()
"""
    unfinished = subprocess.Popen([sys.executable, "-c", program, database],
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    try:
        assert unfinished.stdout.readline().strip() == "ddl staged"
    finally:
        unfinished.kill()
        unfinished.communicate(timeout=10)


def child_pid(parent, program):
    children = subprocess.check_output(["ps", "-axo", "pid=,ppid=,comm="], text=True)
    for line in children.splitlines():
        pid, ppid, command = line.split(maxsplit=2)
        if int(ppid) == parent and Path(command).name == program:
            return int(pid)
    return None


def recover_components(parent):
    programs = ("mantis-runner", "mantis-hub", "mantis-execution")
    crashes = {}
    for program in programs:
        before = {name: child_pid(parent, name) for name in programs}
        assert all(before.values()), before
        os.kill(before[program], signal.SIGKILL)

        def replaced():
            pid = child_pid(parent, program)
            return pid if pid and pid != before[program] else None

        replacement = wait_for(replaced, f"{program} did not restart from local settings", timeout=45)
        # The execution service owns Runner connectivity; restarting it may replace its Runner.
        stable = [name for name in programs if name != program and
                  not (program == "mantis-execution" and name == "mantis-runner")]
        assert all(child_pid(parent, name) == before[name] for name in stable)
        crashes[program] = [before[program], replacement]
    return crashes


def run(bundle, codex=False, simulate_crashes=False):
    binaries = bundle / "Contents" / "MacOS"
    hub_binary = binaries / "mantis-hub"
    with tempfile.TemporaryDirectory(prefix="mantis-local-dispatch-") as temporary:
        root = Path(temporary)
        data_dir = root / "data"
        owner = seed_secret(data_dir)
        service = seed_secret(data_dir / "execution" / "hub-dispatch")
        env = dict(os.environ, MANTIS_DESKTOP_DATA_DIR=str(data_dir))
        def start(log_name, directory=data_dir):
            with (root / log_name).open("wb") as logs:
                process_env = dict(env, MANTIS_DESKTOP_DATA_DIR=str(directory))
                return subprocess.Popen([binaries / "mantis-desktop"], cwd=root, env=process_env, stdout=logs, stderr=logs)

        def stop(process):
            if process.poll() is None:
                process.terminate()
            process.wait(timeout=15)

        desktop = start("desktop.log")
        try:
            bound = wait_for(lambda: find_hub_port(root / "desktop.log"), "bundled Hub did not listen")
            hub = "http://" + bound
            local = data_dir / "execution"
            port = wait_for(lambda: (local / "listen-port").read_text().strip(), "execution port missing")
            execution = "http://127.0.0.1:" + port
            state_path = local / "runner" / "state.json"
            runner = wait_for(lambda: json.loads(state_path.read_text()).get("runnerId"), "Runner did not register")
            hub_prefix = "/api/hub/v1"
            project = "desktop-proof"
            browser = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
            account = call(execution, "/api/auth/register", client=browser, method="POST",
                           data={"login": "desktop-owner", "password": secrets.token_hex(18)})
            user = account["user"]["id"]
            for target in (project, "unrelated"):
                call(execution, "/api/projects", client=browser, method="POST",
                     data={"id": target, "name": target, "ownerId": user})
            call(execution, "/api/projects", token=service, status=403)
            call(execution, "/api/runners?projectId=" + project, token=service, status=403)
            flow = "desktop-flow"
            sandbox = "desktop-native"
            call(execution, "/api/sandboxes", client=browser, method="PUT", data={
                "id": sandbox, "name": "Desktop native", "projectId": project, "driver": "native",
            })
            work = {"id": "work", "name": "Work", "type": "script", "scriptLanguage": "shell",
                    "script": "printf '%s\\n' mantis-packaged-runner", "maxAttempts": 1}
            if codex:
                call(execution, "/api/agents", client=browser, method="PUT", data={
                    "id": "desktop-codex", "name": "Desktop Codex", "projectId": project, "executorId": "codex",
                    "prompt": "Compute 19 + 23 and submit a passing gate result with the sum as evidence. Do not modify any files.",
                })
                work = {"id": "work", "name": "Codex proof", "type": "agent", "agentId": "desktop-codex",
                        "executorId": "codex", "maxAttempts": 1}
            call(execution, "/api/workflows", client=browser, method="PUT", data={
                "id": flow, "name": "Packaged Runner proof", "projectId": project,
                "sandboxProfileId": sandbox,
                "nodes": [work, {"id": "gate", "name": "Review", "type": "approval", "maxAttempts": 1}],
                "edges": [{"id": "review", "source": "work", "target": "gate", "when": "success"}],
            })
            call(execution, f"/api/workflows/{flow}/publish", client=browser, method="POST", data={})
            call(execution, f"/api/projects/{project}/desktop-runner", token=service, method="POST",
                 data={"runnerId": runner, "workflowId": flow}, status=403)
            call(execution, f"/api/projects/{project}/desktop-runner", client=browser, method="POST",
                 data={"runnerId": runner, "workflowId": flow})
            candidates = call(execution, f"/api/runners?projectId={project}", token=service)
            assert any(slot["id"] == runner and slot["canUseInProject"] for slot in candidates)
            call(execution, "/api/runners?projectId=unrelated", token=service, status=403)
            call(hub, hub_prefix + "/projects", token=owner, method="POST", data={"id": project})
            bound_target = call(hub, hub_prefix + "/dispatches/bindings", token=owner, method="POST", data={
                "project": project, "base_url": execution, "platform_project": project,
                "workflow_id": flow, "runner_id": runner, "enabled": True,
                "request_id": "packaged-proof-bind",
            })
            agent = call(hub, hub_prefix + "/agents", token=owner, method="POST", data={
                "project": project, "name": "Packaged test dispatch", "scope": "write",
                "request_id": "packaged-proof-agent",
            })
            checklist = root / "tasks.md"
            checklist.write_text("## 1. Packaged Runner\n\n- [ ] 1.1 Execute from Hub\n")
            cli_env = dict(env, MANTIS_OWNER_TOKEN=owner)
            imported = subprocess.check_output(
                [hub_binary, "import", "-url", hub, "-project", project,
                 "-change", "packaged-proof", "-file", checklist],
                text=True, env=cli_env,
            )
            task = json.loads(imported)[0]["id"]
            receipt = call(hub, hub_prefix + "/dispatches/submit", token=agent["token"], method="POST", data={
                "project": project, "task_id": task, "request_id": "packaged-proof-submit",
                "base_url": execution, "platform_project": project, "workflow_id": flow,
                "binding_id": bound_target["id"], "binding_version": bound_target["version"],
            })
            run_id = receipt["run_id"]
            get_run = lambda: call(execution, f"/api/runs/{run_id}", client=browser)
            def approval_waiting():
                snapshot = get_run()
                if snapshot["status"] in ("failed", "cancelled"):
                    raise AssertionError(f"Runner failed: {snapshot['status']} {snapshot['nodes']!r}")
                return snapshot if snapshot["nodes"].get("gate", {}).get("status") == "waiting_approval" else None

            run = wait_for(approval_waiting, "real Runner did not reach approval", timeout=150 if codex else 50)
            assert run["executionContext"]["executionRunnerId"] == runner
            assert run["nodes"]["work"]["status"] == "succeeded"
            if codex:
                assert "42" in json.dumps(run["nodes"]["work"])
            crashes = {}
            if simulate_crashes:
                crashes = recover_components(desktop.pid)
                recovered = wait_for(approval_waiting, "approval did not survive the component crashes")
                assert recovered["id"] == run_id
                assert recovered["nodes"]["work"] == run["nodes"]["work"]
                assert call(hub, f"{hub_prefix}/projects/{project}/tasks/{task}/dispatch", token=owner)["dispatch"]["run_id"] == run_id
            call(execution, f"/api/runs/{run_id}/approve", token=service, method="POST",
                 data={"nodeId": "gate"}, status=403)
            call(execution, f"/api/runs/{run_id}/approve", client=browser, method="POST", data={"nodeId": "gate"})
            task_path = hub_prefix + f"/projects/{project}/tasks/{task}"
            def review_waiting():
                detail = call(hub, task_path, token=owner)
                return detail if detail["status"] == "review" else None

            detail = wait_for(review_waiting, "Hub did not receive the settled run")
            call(hub, hub_prefix + "/tasks/review", token=owner, method="POST", data={
                "project": project, "task_id": task, "verdict": "approve",
                "expected_submission_revision": detail["submission_revision"],
                "review_request_id": "packaged-proof-review",
            })
            subprocess.run(
                [hub_binary, "sync", "-url", hub, "-project", project, "-change", "packaged-proof",
                 "-file", checklist], env=cli_env, check=True, stdout=subprocess.DEVNULL,
            )
            assert "- [x] 1.1 Execute from Hub" in checklist.read_text()
            duplicate = start("duplicate.log")
            try:
                wait_for(lambda: "Mantis 已在运行" in (root / "duplicate.log").read_text(),
                         "second app did not report the directory lock")
                assert find_hub_port(root / "duplicate.log") is None
            finally:
                stop(duplicate)
            stop(desktop)
            hub_db = data_dir / "mantis.db"
            execution_db = local / "execution.sqlite"
            before = (
                schema_ledger(hub_db, "schema_migrations"),
                schema_ledger(execution_db, "mantis_execution_schema_history"),
            )
            interrupt_schema_write(execution_db)

            with socket.socket() as occupied:
                occupied.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                wait_for(lambda: bind_loopback(occupied, port), "old execution process retained the listening port")
                occupied.listen()
                conflict = start("conflict.log")
                try:
                    wait_for(lambda: "执行服务启动失败" in (root / "conflict.log").read_text(),
                             "occupied execution port was not diagnosed")
                    assert (local / "listen-port").read_text().strip() == port
                finally:
                    stop(conflict)

            desktop = start("restart.log")
            reopened = wait_for(lambda: find_hub_port(root / "restart.log"), "Hub did not restart")
            def runner_online():
                items = call(execution, "/api/runners?projectId=" + project, token=service)
                return any(slot["id"] == runner and slot["status"] == "online" and slot["canUseInProject"] for slot in items)

            wait_for(runner_online, "original Runner did not reconnect")
            assert call(execution, f"/api/runs/{run_id}", client=browser)["status"] == "succeeded"
            assert before == (
                schema_ledger(hub_db, "schema_migrations"),
                schema_ledger(execution_db, "mantis_execution_schema_history"),
            )
            with sqlite3.connect(execution_db) as connection:
                fields = [row[1] for row in connection.execute("PRAGMA table_info(projects)")]
                assert "incomplete_migration" not in fields
            persisted = call("http://" + reopened, task_path, token=owner)
            assert persisted["status"] == "done"
            readonly = root / "readonly"
            readonly.mkdir(mode=0o500)
            denied = start("readonly.log", readonly)
            try:
                wait_for(lambda: "Permission denied" in (root / "readonly.log").read_text(),
                         "read-only data path was not diagnosed")
                assert find_hub_port(root / "readonly.log") is None
                assert not (readonly / "execution").exists()
            finally:
                stop(denied)
                readonly.chmod(0o700)
            print(json.dumps({"task": task, "run": run_id, "runner": runner, "checklist": "synced",
                              "executor": "codex" if codex else "terminal",
                              "crash_recovery_pids": crashes,
                              "restart": "same-runner-port-and-records", "schema_versions": [before[0][0], before[1][0]],
                              "migration_recovery": "uncommitted-ddl-rolled-back", "startup_conflicts": ["directory-lock", "port", "read-only"]}))
        except BaseException:
            for log in (root / "desktop.log", data_dir / "execution" / "service.log",
                        data_dir / "execution" / "runner" / "runner.log"):
                if log.exists():
                    print(f"--- {log.name} ---\n{log.read_text()[-1800:]}", file=sys.stderr)
            raise
        finally:
            stop(desktop)


if __name__ == "__main__":
    run(Path(sys.argv[1]).resolve(), "--codex" in sys.argv[2:], "--recover-components" in sys.argv[2:])
