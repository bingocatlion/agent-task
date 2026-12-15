# SPDX-License-Identifier: GPL-3.0-only
"""Exercise native Keychain and connection changes against three real execution stores."""
from contextlib import contextmanager, ExitStack
import hashlib
import http.cookiejar
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import threading
import time
from urllib.parse import parse_qs, urlsplit
import urllib.error
import urllib.request

from packaged_local_dispatch import call, find_hub_port, seed_secret, wait_for


PREFIX = "/api/hub/v1"
PROJECT = "wk-credential-proof"


def stop(process):
    if process.poll() is None:
        process.terminate()
        process.wait(timeout=15)


@contextmanager
def open_desktop(binary, data_dir, log):
    with log.open("w") as output:
        process = subprocess.Popen(
            [binary], stdout=output, stderr=output, cwd=data_dir.parent,
            env=dict(os.environ, MANTIS_DESKTOP_DATA_DIR=str(data_dir)),
        )
    try:
        yield "http://" + wait_for(lambda: find_hub_port(log), "Desktop Hub did not start")
    finally:
        stop(process)
        time.sleep(0.5)


@contextmanager
def open_platform(binary, folder):
    folder.mkdir(mode=0o700)
    db = folder / "execution.sqlite"
    env = {k: v for k, v in os.environ.items() if not k.startswith(("AGENTFLOW_", "MANTIS_"))}
    env["AGENTFLOW_SESSION_SECRET"] = secrets.token_hex(32)
    subprocess.run([binary, "-db-action", "init", "-db-driver", "sqlite", "-sqlite-path", db],
                   env=env, check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    address = folder / "address"
    with address.open("w") as output, (folder / "service.log").open("w") as log:
        process = subprocess.Popen(
            [binary, "-desktop-sidecar", "-db-driver", "sqlite", "-sqlite-path", db,
             "-addr", "127.0.0.1:0", "-role", "all", "-workspaces", folder / "workspaces"],
            env=env, cwd=folder, stdin=subprocess.PIPE, stdout=output, stderr=log,
        )
    try:
        bound = wait_for(lambda: address.read_text().strip(), "Execution instance did not bind")
        assert bound.startswith("127.0.0.1:")
        yield "http://" + bound
    finally:
        process.stdin.close()
        stop(process)


def create_account(origin, login, name):
    browser = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
    password = secrets.token_hex(18)
    user = call(origin, "/api/auth/register", client=browser, method="POST",
                data={"login": login, "password": password})["user"]["id"]
    call(origin, "/api/projects", client=browser, method="POST", data={"id": PROJECT, "name": name, "ownerId": user})
    return browser, password


def issue_token(origin, browser, label):
    return call(origin, "/api/auth/tokens", client=browser, method="POST", data={"name": label}, status=201)


def setup_run(origin, browser):
    workflow = "wk-credential-gate"
    sandbox = "wk-credential-native"
    call(origin, "/api/sandboxes", client=browser, method="PUT", data={
        "id": sandbox, "name": "Credential fixture", "projectId": PROJECT, "driver": "native",
    })
    call(origin, "/api/workflows", client=browser, method="PUT", data={
        "id": workflow, "projectId": PROJECT, "name": "Credential isolation gate", "sandboxProfileId": sandbox,
        "nodes": [
            {"id": "emit", "name": "Write replay fixture", "type": "script", "scriptLanguage": "shell", "maxAttempts": 1,
             "script": "printf 'first\nsecond\nthird\n'; printf 'MANTIS-SSE' > replay.bin",
             "artifactOutputs": [{"name": "replay.bin", "path": "replay.bin", "mediaType": "application/octet-stream", "required": True}]},
            {"id": "gate", "name": "Check original site", "type": "approval", "maxAttempts": 1},
        ],
        "edges": [{"id": "continue", "source": "emit", "target": "gate", "when": "success"}],
    })
    call(origin, f"/api/workflows/{workflow}/publish", client=browser, method="POST", data={})
    run_id = call(origin, "/api/runs", client=browser, method="POST",
                  data={"projectId": PROJECT, "workflowId": workflow, "input": "Credential isolation fixture"}, status=201)["id"]

    def waiting():
        run = call(origin, "/api/runs/" + run_id, client=browser)
        return run if run.get("nodes", {}).get("gate", {}).get("status") == "waiting_approval" else None

    return wait_for(waiting, "Execution fixture did not reach the approval gate")


@contextmanager
def replay_first_stream(origin, run_id, artifact_id):
    """Replay one real SSE frame across a forced disconnect of the first native subscription."""
    observations = {"queries": [], "cursor": None}
    lock = threading.Lock()
    stream_path = f"/api/runs/{run_id}/stream"
    hold_artifact = f"/api/runs/{run_id}/artifacts/{artifact_id}"
    release_artifact = threading.Event()

    class Relay(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_GET(self):
            target = urlsplit(self.path)
            streaming = target.path == stream_path
            with lock:
                inject = streaming and not observations["queries"]
                if streaming:
                    observations["queries"].append(parse_qs(target.query))
            headers = {"Accept-Encoding": "identity"}
            for name in ("Authorization", "Accept", "Range"):
                if value := self.headers.get(name):
                    headers[name] = value
            try:
                response = urllib.request.urlopen(urllib.request.Request(origin + self.path, headers=headers), timeout=18)
            except urllib.error.HTTPError as err:
                response = err
            with response:
                self.send_response(response.status)
                for name in ("Content-Type", "Content-Length", "Content-Range", "Content-Disposition"):
                    if (value := response.headers.get(name)) and (name != "Content-Length" or not streaming):
                        self.send_header(name, value)
                self.end_headers()
                if target.path == hold_artifact and not self.headers.get("Range") and response.status == 200:
                    self.wfile.write(response.read(2))
                    self.wfile.flush()
                    release_artifact.wait(timeout=18)
                    return
                if not streaming or response.status != 200:
                    self.wfile.write(response.read())
                    return
                try:
                    if inject:
                        lines = []
                        for line in iter(response.readline, b""):
                            lines.append(line)
                            if line == b"\n":
                                break
                        data = json.loads(next(line[6:] for line in lines if line.startswith(b"data: ")))
                        cursor = {
                            "after": [str(max(item["sequence"] for item in data["telemetryDelta"]))],
                            "logsAfter": [str(max(item["sequence"] for item in data["logDelta"]))],
                        }
                        with lock:
                            observations["cursor"] = cursor
                        frame = b"".join(lines)
                        self.wfile.write(frame + frame)
                        self.wfile.flush()
                        return
                    for line in iter(response.readline, b""):
                        self.wfile.write(line)
                        self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError, TimeoutError):
                    pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Relay) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", observations
        finally:
            release_artifact.set()
            server.shutdown()
            thread.join()


def checkpoint(hub, owner, task, name):
    def received():
        detail = call(hub, f"{PREFIX}/projects/{PROJECT}/tasks/{task}", token=owner)
        for note in detail.get("notes") or []:
            body = note["body"]
            if body.startswith("credential-test-result:error:"):
                raise AssertionError(body)
            if body == "credential-test-result:" + name:
                return True
        return None
    wait_for(received, f"WKWebView did not report {name}", timeout=55)


def write_input(hub, owner, task, value):
    # Inputs are disposable credentials in this test's private local data directory.
    call(hub, PREFIX + "/tasks/notes", token=owner, method="POST", data={
        "project": PROJECT, "task_id": task, "kind": "decision", "body": json.dumps(value),
    })


def verify(binaries, root):
    data = root / "desktop-data"
    owner = seed_secret(data)
    with ExitStack() as platforms:
        first = platforms.enter_context(open_platform(binaries / "mantis-execution", root / "site-a"))
        second = platforms.enter_context(open_platform(binaries / "mantis-execution", root / "site-b"))
        browser_a, _ = create_account(first, "site-a-user", "Project on site A")
        browser_b, _ = create_account(second, "site-b-user", "Project on site B")
        original_a = issue_token(first, browser_a, "Initial desktop token")
        token_b = issue_token(second, browser_b, "Second desktop token")
        viewer = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
        viewer_id = call(first, "/api/auth/register", client=viewer, method="POST",
                         data={"login": "site-a-viewer", "password": secrets.token_hex(18)})["user"]["id"]
        project = call(first, "/api/projects/" + PROJECT, client=browser_a)
        project["members"] = [{"userId": viewer_id, "role": "viewer"}]
        call(first, "/api/projects", client=browser_a, method="PUT", data=project)
        token_viewer = issue_token(first, viewer, "Desktop project viewer")
        run = setup_run(first, browser_a)
        run_a = run["id"]
        artifact = next(item["id"] for item in run["artifacts"] if item["name"] == "replay.bin")
        relay, stream_proof = platforms.enter_context(replay_first_stream(first, run_a, artifact))

        with open_desktop(binaries / "mantis-desktop", data, root / "initial.log") as hub:
            port = wait_for(lambda: (data / "execution/listen-port").read_text().strip(), "Local execution did not start")
            local = "http://127.0.0.1:" + port
            wait_for(lambda: call(local, "/api/health"), "Local execution did not become ready")
            _, password = create_account(local, "native-test-user", "Project on this Mac")
            call(hub, PREFIX + "/projects", token=owner, method="POST", data={"id": PROJECT})
            task = call(hub, PREFIX + "/tasks/create", token=owner, method="POST", data={
                "project": PROJECT, "request_id": "credential-acceptance",
                "title": "Desktop credential acceptance", "human_only": True,
            })["id"]
            for index, target in enumerate((local, relay, second)):
                call(hub, PREFIX + "/dispatches/bindings", token=owner, method="POST", data={
                    "project": PROJECT, "base_url": target, "platform_project": PROJECT,
                    "runner_id": "fixture-runner", "workflow_id": "fixture-flow", "enabled": True,
                    "request_id": f"desktop-credential-binding-{index}",
                })
            write_input(hub, owner, task, {
                "type": "config", "first": relay, "second": second, "firstToken": original_a["token"],
                "secondToken": token_b["token"], "localPassword": password, "run": run_a, "local": local, "artifact": artifact,
                "viewerToken": token_viewer["token"],
            })
            checkpoint(hub, owner, task, "awaiting-reconnect")
            wait_for(lambda: len(stream_proof["queries"]) >= 2, "Tauri SDK did not reopen the SSE connection")
            assert stream_proof["queries"][:2] == [{"after": ["0"], "logsAfter": ["0"]}, stream_proof["cursor"]], stream_proof
            call(first, f"/api/runs/{run_a}/approve", client=browser_a, method="POST", data={"nodeId": "gate"})
            checkpoint(hub, owner, task, "before-rotation")
            call(first, "/api/auth/tokens/" + original_a["metadata"]["id"], client=browser_a, method="DELETE")
            replacement = issue_token(first, browser_a, "Rotated desktop token")
            call(first, "/api/auth/current", token=original_a["token"], status=401)
            write_input(hub, owner, task, {"type": "rotation", "token": replacement["token"]})
            checkpoint(hub, owner, task, "viewer-stream-open")
            project = call(first, "/api/projects/" + PROJECT, client=browser_a)
            project["members"] = []
            call(first, "/api/projects", client=browser_a, method="PUT", data=project)
            checkpoint(hub, owner, task, "rotated")

        # The native credential store should retain only the current address and its active credential.
        stored = (data / "execution-workbench.json").read_text()
        assert json.loads(stored) == relay + "/"
        assert all(secret not in stored for secret in (original_a["token"], replacement["token"], password))

        with open_desktop(binaries / "mantis-desktop", data, root / "switched.log") as hub:
            checkpoint(hub, owner, task, "switched-and-signed-out")

        with open_desktop(binaries / "mantis-desktop", data, root / "logged-out.log") as hub:
            checkpoint(hub, owner, task, "complete")

        assert f"/api/runs/{run_a}/stream" not in (root / "site-b/service.log").read_text()
        assert f"/api/runs/{run_a}/artifacts/" not in (root / "site-b/service.log").read_text()
    print(json.dumps({
        "hub_project": PROJECT, "platform_project_on_each_site": PROJECT, "run_site_a": run_a,
        "instances": {"site_a": first, "site_b": second, "local": local},
        "old_token": "revoked", "replacement": "reauthenticated-after-restart",
        "logout": "no-native-session-after-restart", "old_site_link": "rejected-on-other-instance",
        "old_native_session": "rejected",
        "stream_resume": stream_proof["cursor"], "duplicate_frame": "discarded",
        "token_revocation_stream": 401, "old_stream_after_switch": "cancelled",
        "old_artifact_after_switch": "cancelled",
        "membership_revocation": {"stream": 403, "artifact_range": 403},
    }))


def clean_keychain(data):
    accounts = [(data, "execution-workbench"), (data, "owner")]
    accounts += [(data / path, "owner") for path in ("execution", "execution/hub-dispatch", "execution/runner")]
    for directory, scope in accounts:
        if directory.is_dir():
            digest = hashlib.sha256(os.fsencode(directory.resolve())).hexdigest()
            subprocess.run(["security", "delete-generic-password", "-s", "com.mantis.taskhub.local",
                            "-a", f"{scope}:{digest}"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=6)


if __name__ == "__main__":
    binaries = Path(sys.argv[1]).resolve(strict=True) / "Contents" / "MacOS"
    with tempfile.TemporaryDirectory(prefix="mantis-wk-credentials-") as directory:
        root = Path(directory)
        try:
            verify(binaries, root)
        except BaseException:
            for name in ("initial.log", "switched.log", "logged-out.log", "site-a/service.log", "site-b/service.log"):
                log = root / name
                if log.is_file():
                    print(log.name, log.read_text()[-2200:], file=sys.stderr)
            raise
        finally:
            clean_keychain(root / "desktop-data")
