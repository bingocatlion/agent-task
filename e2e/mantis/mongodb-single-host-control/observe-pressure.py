#!/usr/bin/env python3
"""Collect numeric Linux pressure and MongoDB counters for an owned CI fixture."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import json
from math import ceil
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import time


MEMBERS = ("mongo1", "mongo2", "mongo3")
CONTAINERS = (*MEMBERS, "runtime")
ROUNDS = tuple(f"round-{number}" for number in range(1, 5))
CPU_FIELDS = ("usage_usec", "user_usec", "system_usec", "nr_periods", "nr_throttled", "throttled_usec")
IO_FIELDS = ("rbytes", "wbytes", "rios", "wios", "dbytes", "dios")
MEMORY_FIELDS = ("low", "high", "max", "oom", "oom_kill")
HOST_FIELDS = ("user", "nice", "system", "idle", "iowait", "irq", "softirq", "steal")
STAGES = ("execution_dispatch_prepare", "execution_dispatch_mongo_admission_wait",
          "execution_dispatch_mongo_transaction_body", "execution_dispatch_mongo_transaction_commit",
          "execution_dispatch_mongo_retry", "execution_dispatch_mongo_write_conflict_runner",
          "execution_dispatch_mongo_write_conflict_project")
DB_PREFIXES = ("transactions_", "commit_", "write_conflicts", "flow_control_", "read_", "transaction_",
               "repl_apply_", "wt_")
PERIOD = 0.1
MAX_SAMPLES = 30_000


def read(path):
    try:
        return path.read_text().splitlines()
    except OSError:
        return []


def key_value(lines, fields):
    pairs = [line.split() for line in lines]
    return {key: int(value) for key, value in pairs if key in fields and value.isdecimal()}


def pressure(directory, suffix):
    totals = {}
    for resource in ("cpu", "memory", "io"):
        for line in read(directory / (resource + suffix)):
            kind, *fields = line.split()
            if kind not in ("some", "full"):
                continue
            for field in fields:
                key, _, value = field.partition("=")
                if key == "total" and value.isdecimal():
                    totals[f"{resource}_{kind}_us"] = int(value)
    return totals


def host():
    stat = read(Path("/proc/stat"))
    cpu = stat[0].split()[1:9] if stat and stat[0].startswith("cpu ") else []
    return {
        "cpu_ticks": {key: int(value) for key, value in zip(HOST_FIELDS, cpu) if value.isdecimal()},
        "pressure": pressure(Path("/proc/pressure"), ""),
    }


def cgroup(directory):
    io = {}
    for line in read(directory / "io.stat"):
        for field in line.split()[1:]:
            key, _, value = field.partition("=")
            if key in IO_FIELDS and value.isdecimal():
                io[key] = io.get(key, 0) + int(value)
    return {
        "cpu": key_value(read(directory / "cpu.stat"), CPU_FIELDS),
        "io": io,
        "memory_events": key_value(read(directory / "memory.events"), MEMORY_FIELDS),
        "pressure": pressure(directory, ".pressure"),
    }


def scoped_cgroup(container, owner):
    try:
        result = subprocess.run(
            ["docker", "inspect", "--format", '{{.State.Pid}} {{index .Config.Labels "mantis.acceptance.owner"}}', container],
            capture_output=True, text=True, timeout=3, check=True)
    except (OSError, subprocess.SubprocessError):
        return None
    match = re.fullmatch(r"([1-9][0-9]*) " + re.escape(owner), result.stdout.strip())
    if match is None:
        return None
    root = Path("/sys/fs/cgroup")
    for line in read(Path("/proc") / match[1] / "cgroup"):
        if line.startswith("0::/") and line != "0::/":
            location = (root / line[4:]).resolve()
            if root in location.parents and (location / "cpu.stat").is_file():
                return location
    return None


def snapshot(container):
    started = time.time_ns()
    command = [
        "timeout", "5s", "docker", "exec", container, "mongosh", "--norc", "--quiet",
        "mongodb://127.0.0.1:27017/?directConnection=true&tls=true&serverSelectionTimeoutMS=1800",
        "--tlsCAFile", "/run/mantis-tls/ca.crt", "--file", "/fixture-seeds/pressure-snapshot.js",
    ]
    try:
        result = subprocess.run(command, capture_output=True, text=True, timeout=6, check=True)
    except subprocess.TimeoutExpired:
        reason = "child_timeout"
    except subprocess.CalledProcessError as error:
        reason = {21: "auth_failed", 22: "server_status_rejected", 124: "child_timeout"}.get(error.returncode, "child_failed")
        failed = {"available": False, "reason": reason, "exit_code": error.returncode,
                  "start_unix_ns": started, "finish_unix_ns": time.time_ns()}
        if error.returncode == 23:
            try:
                diagnostic = json.loads(error.stdout)
            except (TypeError, ValueError):
                diagnostic = None
            if isinstance(diagnostic, dict) and diagnostic.get("failed_stage") in (
                "script_initialization", "database_authentication", "database_server_status",
                "counter_encoding", "replication_date_encoding", "snapshot_output",
            ):
                failed["reason"] = diagnostic["failed_stage"]
                mongo_code = diagnostic.get("known_mongo_error")
                if type(mongo_code) is int and mongo_code in (13, 18, 70, 91, 11600, 11602, 13435, 13436, 189):
                    failed["mongo_error_code"] = mongo_code
        elif error.returncode == 1:
            stderr = error.stderr or ""
            if re.search(r"MongoServerSelectionError|MongoNetworkError|MongoNetworkTimeoutError", stderr):
                failed["reason"] = "database_connection_failed"
            elif re.search(r"unrecognized option|unknown option|invalid argument", stderr, re.IGNORECASE):
                failed["reason"] = "shell_arguments_rejected"
            elif re.search(r"SyntaxError|ReferenceError|TypeError", stderr):
                failed["reason"] = "shell_script_rejected"
        return failed
    except OSError:
        reason = "child_start_failed"
    else:
        try:
            row = json.loads(result.stdout)
            counters = {key: int(value) for key, value in row["counters"].items()
                        if key.startswith(DB_PREFIXES) and type(value) is str and value.isascii() and value.isdecimal()}
            uptime = row["uptime_ms"]
            server_time = row["server_unix_ms"]
            if "transactions_committed" not in counters or type(uptime) is not int or uptime < 0:
                raise ValueError("missing transaction counter or uptime")
            if type(server_time) is not int or server_time <= 0:
                raise ValueError("invalid server clock")
            return {"available": True, "start_unix_ns": started, "finish_unix_ns": time.time_ns(),
                    "primary": row["primary"] is True, "secondary": row["secondary"] is True,
                    "uptime_ms": uptime, "server_unix_ms": server_time,
                    "dates": {key: row["dates"][key] for key in ("lastWriteDate", "majorityWriteDate")
                              if type(row["dates"].get(key)) is int}, "counters": counters}
        except (AttributeError, ValueError, TypeError, KeyError):
            reason = "snapshot_invalid"
    return {"available": False, "reason": reason, "start_unix_ns": started, "finish_unix_ns": time.time_ns()}


def preflight(destination, containers):
    with ThreadPoolExecutor(max_workers=len(MEMBERS)) as queries:
        snapshots = dict(zip(MEMBERS, queries.map(snapshot, containers)))
    report = {"scope": "linux_mongodb_pressure_preflight", "formal_release_evidence": False,
              "members": {member: {key: value for key, value in row.items()
                                   if key in ("available", "reason", "primary", "secondary", "exit_code", "mongo_error_code")}
                          for member, row in snapshots.items()}}
    report["passed"] = (all(row["available"] for row in snapshots.values())
                        and sum(row.get("primary", False) for row in snapshots.values()) == 1
                        and sum(row.get("secondary", False) for row in snapshots.values()) == 2)
    destination.write_text(json.dumps(report, indent=2) + "\n")
    return report["passed"]


def observe(work, owner, identifiers):
    paths = {role: scoped_cgroup(container, owner) for role, container in identifiers.items()}
    markers = work / "pressure-markers"
    stopped = False

    def stop(*_):
        nonlocal stopped
        stopped = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    checkpoints = {}
    clock_ticks = os.sysconf("SC_CLK_TCK")
    (work / "pressure-source.json").write_text(json.dumps({
        "clock_ticks_per_second": clock_ticks,
        "sample_interval_ms": int(PERIOD * 1000),
        "scoped_cgroup_v2_available": {role: path is not None for role, path in paths.items()},
    }))
    with (work / "pressure-samples.jsonl").open("x", buffering=1) as stream, ThreadPoolExecutor(max_workers=3) as queries:
        for _ in range(MAX_SAMPLES):
            if stopped:
                break
            record = {"unix_ns": time.time_ns(), "monotonic_ns": time.monotonic_ns(), "host": host(),
                      "containers": {role: cgroup(path) for role, path in paths.items() if path is not None}}
            stream.write(json.dumps(record, separators=(",", ":")) + "\n")
            for label in ROUNDS:
                for edge in ("before", "after"):
                    key = f"{label}.{edge}"
                    if key in checkpoints or not (markers / f"{key}.request").is_file():
                        continue
                    snapshots = queries.map(snapshot, (identifiers[member] for member in MEMBERS))
                    checkpoints[key] = dict(zip(MEMBERS, snapshots))
                    (work / "pressure-mongo.json").write_text(json.dumps(checkpoints))
                    (markers / f"{key}.ack").touch()
            time.sleep(PERIOD)


def window_bounds(progress):
    bounds = {}
    for line in read(progress):
        row = json.loads(line)
        label, _, child = row.get("child", "").partition(".")
        event = row.get("event")
        if label in ROUNDS and child == "driver" and event in ("child_started", "child_finished"):
            epoch = datetime.fromisoformat(row["time_utc"]).timestamp()
            bounds.setdefault(label, {})[event] = int(epoch * 1_000_000_000)
    return bounds


def counter_deltas(before, after):
    return {key: after[key] - value for key, value in before.items()
            if key in after and type(value) is int and type(after[key]) is int and after[key] >= value}


def wave_timings(report):
    waves = report["wave_windows_unix_ms"]
    width = report["workload"]["concurrency"]
    for index, wave in enumerate(waves):
        for operation in ("dispatch_create", "dispatch_replay"):
            samples = report["operations"][operation]["samples"][index * width:(index + 1) * width]
            service = sorted(row["service_ms"] for row in samples)
            wave[operation] = {"count": len(service), "service_p95_ms": service[ceil(len(service) * 0.95) - 1]}
            if operation != "dispatch_create":
                continue
            for stage in STAGES:
                times = sorted(sample["native_dispatch_stages_ms"][stage] for sample in samples
                               if stage in sample["native_dispatch_stages_ms"])
                if times:
                    wave[operation][stage] = {"count": len(times), "p95_ms": times[ceil(len(times) * 0.95) - 1]}
    return waves


def collect(work, destination):
    source_file = work / "pressure-source.json"
    if not source_file.exists():
        return
    mongo_file = work / "pressure-mongo.json"
    snapshots = json.loads(mongo_file.read_text()) if mongo_file.exists() else {}
    sample_rows = [json.loads(line) for line in read(work / "pressure-samples.jsonl")]
    bounds = window_bounds(work / "progress.jsonl")
    result = {"scope": "github_linux_mongodb_pressure_diagnostic", "formal_release_evidence": False,
              "linux_source": json.loads(source_file.read_text()), "rounds": []}
    for label in ROUNDS:
        if label not in bounds:
            continue
        limits = bounds[label]
        start = limits.get("child_started")
        end = limits.get("child_finished")
        if start is None or end is None or end < start:
            continue
        left = [row for row in sample_rows if row["unix_ns"] <= start]
        right = next((row for row in sample_rows if row["unix_ns"] >= end), None)
        inside = [row for row in sample_rows if start < row["unix_ns"] < end]
        timeline = ([left[-1]] if left else []) + inside + ([right] if right is not None else [])
        report_path = work / "capacity" / f"{label}.capacity.json"
        waves = wave_timings(json.loads(report_path.read_text())) if report_path.exists() else []
        round_evidence = {"label": label, "driver_start_unix_ns": start, "driver_finish_unix_ns": end,
                          "wave_windows_unix_ms": waves, "pressure_samples": timeline, "mongo": {}}
        for member in MEMBERS:
            before = snapshots.get(f"{label}.before", {}).get(member, {"available": False})
            after = snapshots.get(f"{label}.after", {}).get(member, {"available": False})
            delta = {}
            if before["available"] and after["available"] and before["primary"] == after["primary"]:
                uptime_elapsed = after["uptime_ms"] - before["uptime_ms"]
                wall_elapsed = after["server_unix_ms"] - before["server_unix_ms"]
                if uptime_elapsed >= 0 and abs(uptime_elapsed - wall_elapsed) <= 1000:
                    delta = counter_deltas(before["counters"], after["counters"])
            round_evidence["mongo"][member] = {"before": before, "after": after, "counter_delta": delta}
        result["rounds"].append(round_evidence)
    destination.write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    mode, work, *args = sys.argv[1:]
    work = Path(work)
    if mode == "observe" and len(args) == 5:
        observe(work, args[0], dict(zip(CONTAINERS, args[1:])))
    elif mode == "collect" and len(args) == 1:
        collect(work, Path(args[0]))
    elif mode == "preflight" and len(args) == len(MEMBERS):
        sys.exit(0 if preflight(work, args) else 1)
    else:
        sys.exit("invalid pressure diagnostics command")
