#!/usr/bin/env python3
"""Prepare catalog v43 and supervise a full RF3 comparison with one Runner."""

import importlib.util
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request

root = Path("/fixture")
job, = sys.argv[1:]
spec = importlib.util.spec_from_file_location("rf3_capacity", root / "benchmark-abba.py")
workload = importlib.util.module_from_spec(spec)
spec.loader.exec_module(workload)
workload.require((root / "fixture-owner").read_text().strip() == job, "fixture_owner_mismatch")
output = root / "catalog-v43-preflight"
output.mkdir(mode=0o700)
comparison = workload.Comparison(job, root, root / "switch-writer.sh", output)
candidate = "project-snapshot"
wrapper = root / "scylla-exec.sh"
request = urllib.request.build_opener(urllib.request.ProxyHandler({}))

schema_actions = (
    "upgrade-scylladb-business-domains",
    "upgrade-scylladb-business-domain-assignments",
    "upgrade-scylladb-business-report-project-catalog",
    "upgrade-scylladb-business-report-issue-catalog",
    "upgrade-scylladb-insight-sources",
    "upgrade-scylladb-insight-execution-write",
    "upgrade-scylladb-insight-source-history",
    "upgrade-scylladb-insight-project-history",
    "upgrade-scylladb-insight-management",
    "upgrade-scylladb-native-mr-observations",
    "upgrade-scylladb-native-mr-discovery",
    "upgrade-scylladb-business-report-run-catalog",
    "upgrade-scylladb-native-mr-tracker",
    "upgrade-scylladb-run-family",
    "upgrade-scylladb-packed-fixed-admission",
)

def interrupted(*_):
    raise KeyboardInterrupt

signal.signal(signal.SIGTERM, interrupted)
signal.signal(signal.SIGINT, interrupted)

def launch(name, command, *, start_new_session=False):
    with (root / "log" / (name+".log")).open("xb") as log:
        return subprocess.Popen(command, cwd=root, stdin=subprocess.DEVNULL, stdout=log,
                                stderr=subprocess.STDOUT, start_new_session=start_new_session)

def stop(process):
    if process is None:
        return
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=25)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
    return process.returncode

def start_api(name, binary, port):
    return launch(name, [wrapper, binary, "api", "-role=api", f"-addr=127.0.0.1:{port}", f"-workspaces={root}/work"])

def start_worker(name):
    return launch(name, [wrapper, candidate, "worker", "-role=worker", "-worker-concurrency=24", f"-workspaces={root}/work"])

def api_ready(port, process, timeout=90):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline and process.poll() is None:
        try:
            with request.open(f"http://127.0.0.1:{port}/api/health", timeout=2) as response:
                if response.status == 200:
                    return True
        except (urllib.error.URLError, TimeoutError):
            pass
        time.sleep(1)
    return False

def db_action(action, runner_id=None):
    args = os.environ.copy()
    if runner_id is not None:
        args["MANTIS_EXECUTION_SCYLLADB_PACKED_RUNNER_ID"] = runner_id
    name = action.removeprefix("upgrade-scylladb-")
    with (output / "raw" / f"{name}.stderr").open("xb") as err:
        result = subprocess.run([wrapper, candidate, "schema", "-db-action="+action],
                                stdout=subprocess.PIPE, stderr=err, env=args, timeout=180, check=True)
    data = json.loads(result.stdout)
    workload.require(type(data["version"]) is int and data["version"] > 0, "invalid_catalog_version")
    return data

def stop_active_writer():
    state = root / "current-writer"
    if not state.is_file():
        return
    pid, start_ticks, variant, _ = state.read_text().split()
    workload.require(pid.isdigit() and int(pid) > 1 and start_ticks.isdigit() and
                     variant in ("control", candidate), "invalid_writer_identity")
    process = Path("/proc") / pid
    try:
        binary = (process / "exe").readlink()
        fields = (process / "stat").read_text().rsplit(")", 1)[1].split()
        if binary == root / variant / "bin/agentflow" and fields[19] == start_ticks:
            os.kill(int(pid), signal.SIGTERM)
    except (FileNotFoundError, ProcessLookupError):
        pass


api = legacy_writer = runner = worker = benchmark = None
try:
    initial = db_action("init")["version"]
    api = start_api("legacy-observer", candidate, 39961)
    legacy_writer = start_api("legacy-writer", candidate, 39962)
    worker = start_worker("legacy-worker")
    workload.require(api_ready(39961, api) and api_ready(39962, legacy_writer), "legacy_api_unavailable")
    runner = launch("native-runner-fixture", ["bash", root / "start-runner.sh", root])
    until = time.monotonic() + 210
    while time.monotonic() < until and runner.poll() is None:
        if comparison.fixture_path.is_file() and comparison.runner_path.is_file():
            break
        time.sleep(1)
    if runner.poll() is not None:
        receipt = {
            "runner_fixture_exit": runner.returncode,
            "legacy_observer_exit": api.poll(),
            "legacy_writer_exit": legacy_writer.poll(),
            "legacy_worker_exit": worker.poll(),
            "runner_state_present": comparison.runner_path.is_file(),
        }
        for name, port in (("legacy_observer_health", 39961), ("legacy_writer_health", 39962)):
            try:
                with request.open(f"http://127.0.0.1:{port}/api/health", timeout=2) as response:
                    receipt[name] = response.status
            except urllib.error.HTTPError as error:
                receipt[name] = error.code
            except (urllib.error.URLError, TimeoutError):
                receipt[name] = None
        with (root / "log" / "native-runner-startup.json").open("x", encoding="ascii") as stream:
            json.dump(receipt, stream, indent=2)
        raise RuntimeError("native_runner_stopped_before_upgrade")
    comparison.wait_for_fixture()
    comparison.phase = "offline-upgrade"
    exits = [stop(process) for process in (legacy_writer, api, worker)]
    workload.require(exits == [0, 0, 0], "legacy_engine_did_not_drain")
    legacy_writer = api = worker = None

    upgraded = {}
    for action in schema_actions:
        upgraded[action] = db_action(action)["version"]
        comparison.event("catalog_upgrade_complete", action=action, version=upgraded[action])
    runner_id = comparison.fixture["runner"]
    workload.require(re.fullmatch(r"[A-Za-z0-9_-]{1,128}", runner_id), "invalid_runner_identity")
    version = db_action("activate-scylladb-packed-fixed-admission", runner_id)["version"]
    workload.require(initial < version == upgraded[schema_actions[-1]] == 43, "wrong_packed_catalog_version")
    workload.require(runner.poll() is None, "native_runner_stopped_during_upgrade")
    comparison.check_continuity()
    comparison.event("packed_runner_activated", version=version)
    with (output / "catalog.json").open("x", encoding="utf-8") as receipt:
        json.dump({"initial_version": initial, "packed_version": version, "catalog_upgrades": upgraded,
                   "same_runner_state": comparison.continuity_intact}, receipt, indent=2)
        receipt.write("\n")

    api = start_api("packed-observer", candidate, 39961)
    worker = start_worker("packed-worker")
    workload.require(api_ready(39961, api) and worker.poll() is None, "packed_engine_unavailable")
    benchmark = launch("formal-abba", [sys.executable, root / "benchmark-abba.py", job,
                                       root, root / "switch-writer.sh", root / "abba"], start_new_session=True)
    while benchmark.poll() is None:
        workload.require(all(process.poll() is None for process in (api, runner, worker)),
                         "formal_fixture_process_stopped")
        time.sleep(1)
    with (root / "comparison-process-exit").open("x", encoding="ascii") as receipt:
        receipt.write(f"{benchmark.returncode}\n")
    workload.require((root / "abba/terminal.json").is_file(), "capacity_terminal_missing")
    comparison.check_continuity()
    terminal = json.loads((root / "abba/terminal.json").read_text())
    workload.require(terminal["comparison_complete"], "linux_control_comparison_incomplete")
    workload.require(stop(runner) == 0, "linux_control_runner_did_not_exit")
    runner = None
    cleanup = json.loads((root / "fixture/cleanup.json").read_text())
    workload.require(cleanup["credentialRevoked"] and cleanup["runnerExit"] == "exited (0)", "linux_control_runner_revocation_missing")
finally:
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    if benchmark is not None and benchmark.poll() is None:
        try:
            os.killpg(benchmark.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        stop(benchmark)
    emergency = None
    if runner is not None and runner.poll() is None and api is None:
        emergency = start_api("cleanup-observer", candidate, 39961)
        api_ready(39961, emergency, timeout=50)
    stop(runner)
    stop_active_writer()
    stop(legacy_writer)
    stop(api)
    stop(worker)
    stop(emergency)
