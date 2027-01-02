"""Exercise and record recovery of the same isolated RF3 fixture after ABBA."""
import json
from pathlib import Path
import re
import subprocess
import sys
from time import sleep


backend, owner, directory, runtime, *members = sys.argv[1:]
assert backend in ("mongodb", "scylladb") and re.fullmatch(r"mantis-rf3-[a-z0-9-]+", owner)
assert len(set(members + [runtime])) == 4
assert all(re.fullmatch(r"[a-f0-9]{64}", container) for container in [runtime] + members)
evidence = Path(directory)
assert evidence.is_dir()


def docker(*arguments, timeout=60, allow_failure=False):
    result = subprocess.run(["docker", *arguments], capture_output=True, text=True, timeout=timeout)
    if not allow_failure and result.returncode != 0:
        raise RuntimeError(f"Owned Docker operation failed: {arguments[0]}")
    return result


def inspect(container):
    item, = json.loads(docker("inspect", container).stdout)
    assert item["Id"] == container and item["Config"]["Labels"]["mantis.acceptance.owner"] == owner
    assert item["NetworkSettings"]["Ports"] is None or not any(item["NetworkSettings"]["Ports"].values())
    return item


network, = json.loads(docker("network", "inspect", owner).stdout)
assert network["Internal"] and network["Labels"]["mantis.acceptance.owner"] == owner
database = [inspect(member) for member in members]
mount_path = "/data/db" if backend == "mongodb" else "/var/lib/scylla"
volumes = []
for member in database:
    assert member["NetworkSettings"]["Networks"][owner]["NetworkID"] == network["Id"]
    volume, = [mount["Name"] for mount in member["Mounts"]
               if mount["Type"] == "volume" and mount["Destination"] == mount_path]
    volume_info, = json.loads(docker("volume", "inspect", volume).stdout)
    assert volume_info["Labels"]["mantis.acceptance.owner"] == owner
    volumes.append(volume)
assert len(set(volumes)) == 3
assert inspect(runtime)["State"]["Running"]


def observe(online, allow_pending_scylla_gossip=False):
    if backend == "scylladb":
        raw = docker("exec", online[-1], "nodetool", "status", timeout=45, allow_failure=True)
        if raw.returncode:
            return None
        rows = [line.split() for line in raw.stdout.splitlines() if re.match(r"^[UD][NLJM]\s", line)]
        if len(rows) == 3 and (allow_pending_scylla_gossip
                               or sum(row[0] == "UN" for row in rows) == len(online)):
            return {"members": [{"address": row[1], "id": row[-2], "state": row[0]} for row in rows],
                    "ring": raw.stdout}
        return None
    cluster = []
    for member in online:
        raw = docker("exec", member, "mongosh", "--quiet", "--host", "localhost", "--tls",
                     "--tlsCAFile", "/run/mantis-tls/ca.crt", "--eval",
                     'const h=db.hello(); print(JSON.stringify({name:h.me,primary:h.primary,writable:h.isWritablePrimary,secondary:h.secondary,set:h.setName}));',
                     timeout=35, allow_failure=True)
        if raw.returncode:
            return None
        peer = json.loads(raw.stdout.strip().splitlines()[-1])
        if peer.get("set") != owner or not peer.get("name"):
            return None
        cluster.append({"container_id": member, **peer})
    primaries = [peer["container_id"] for peer in cluster if peer["writable"] is True]
    primary_count = 1 if len(online) > 1 else 0
    if len(primaries) != primary_count or (primary_count and not all(
            peer["writable"] or peer.get("secondary") for peer in cluster)):
        return None
    return {"members": cluster, "primary_container_id": primaries[0] if primaries else None}


def capture(phase, expected_online, process_identity=None, artifact_name=None):
    for _attempt in range(5):
        current = [inspect(member) for member in members]
        online = [item["Id"] for item in current if item["State"]["Running"]]
        assertion = observe(online, phase == "quorum-lost") if len(online) == expected_online else None
        if assertion is not None:
            break
        sleep(120)
    else:
        raise RuntimeError(f"{backend} failed to reach the expected {phase} membership")
    for member, volume in zip(current, volumes):
        assert any(mount["Type"] == "volume" and mount["Destination"] == mount_path and
                   mount["Name"] == volume for mount in member["Mounts"])
        if member["State"]["Running"]:
            assert member["NetworkSettings"]["Networks"][owner]["NetworkID"] == network["Id"]
    identity = capture_process_identity(phase, process_identity)
    phase_record = {
        "backend": backend, "owner": owner, "phase": phase, "docker_network_id": network["Id"],
        "members": [{"container_id": member, "data_volume": volume, "running": member in online}
                    for member, volume in zip(members, volumes)],
        "process_identity": identity, "database_observation": assertion,
    }
    (evidence / (artifact_name or f"{phase}.json")).write_text(json.dumps(phase_record, indent=2) + "\n")
    return phase_record


def capture_process_identity(phase, expected=None):
    runtime_info = inspect(runtime)
    observed = docker("exec", "--user", "node", runtime, "python3", "-B",
                      "/fixture/rf3-process-identity.py", allow_failure=True)
    if observed.returncode or not runtime_info["State"]["Running"]:
        marker = observed.stderr.strip()
        allowed = {"writer-record-missing", "writer-process-missing", "runner-record-missing", "runner-process-missing"}
        (evidence / f"{phase}-process-unavailable.json").write_text(json.dumps({
            "phase": phase, "runtime_running": runtime_info["State"]["Running"],
            "runtime_exit_code": runtime_info["State"]["ExitCode"],
            "runtime_oom_killed": runtime_info["State"]["OOMKilled"],
            "process_observation": marker if marker in allowed else "identity-unavailable",
            "identity_assertion_failed": "AssertionError" in observed.stderr,
        }, indent=2) + "\n")
        if runtime_info["State"]["Running"]:
            diagnostic = docker("exec", "--user", "node", runtime, "python3", "-B",
                                "/fixture/rf3-writer-observation.py", allow_failure=True)
            if diagnostic.returncode == 0:
                (evidence / f"{phase}-writer-observation.json").write_text(
                    json.dumps(json.loads(diagnostic.stdout), indent=2) + "\n")
        raise RuntimeError(f"{backend} could not attest the original processes at {phase}")
    identity = {"runtime_id": runtime, "runtime_started_at": runtime_info["State"]["StartedAt"], **json.loads(observed.stdout)}
    assert expected is None or identity == expected
    return identity


def probe(phase):
    command = f"cd /fixture; umask 077; set -C; exec python3 -B ./quorum-driver.py {phase} > {phase}.json"
    docker("exec", "--user", "node", "--env", f"MANTIS_RF3_RECOVERY_BACKEND={backend}",
           runtime, "bash", "-lc", command, timeout=450)
    raw = docker("exec", "--user", "node", runtime, "cat", f"/fixture/{phase}.json").stdout
    decoded = json.loads(raw)
    assert decoded["phase"] == phase and decoded["format"] == "mantis-execution-quorum-v1"
    assert decoded["status"] == "passed"
    (evidence / f"probe-{phase}.json").write_text(raw)
    return decoded


for _attempt in range(20):
    if not inspect(runtime)["State"]["Running"]:
        raise RuntimeError("The Runner runtime stopped before recovery")
    ready = docker("exec", "--user", "node", runtime, "cat", "/fixture/recovery.ready", allow_failure=True)
    if ready.returncode == 0 and ready.stdout.strip() == owner:
        break
    sleep(120)
else:
    raise RuntimeError("Four measured capacity rounds did not reach the recovery barrier")

raw = evidence / "raw"
raw.mkdir()
for remote, name in (("verified-builds.txt", "verified-builds.txt"), ("abba/terminal.json", "terminal.json")):
    docker("cp", f"{runtime}:/fixture/{remote}", str(raw / name))
for number in range(1, 5):
    for suffix in ("", "-warm"):
        for kind in ("capacity", "settlement"):
            name = f"round-{number}{suffix}.{kind}.json"
            docker("cp", f"{runtime}:/fixture/abba/raw/{name}", str(raw / name))
before = capture("before", 3)
identity = before["process_identity"]
first = before["database_observation"].get("primary_container_id") or members[0]
assert first in members
stopped = []
try:
    docker("stop", "-t", "25", first, timeout=50)
    stopped.append(first)
    degraded = capture("degraded", 2, identity)
    probe("degraded")
    live = [item["container_id"] for item in degraded["members"] if item["running"]]
    primary = degraded["database_observation"].get("primary_container_id")
    second = next(member for member in live if member != primary) if primary else live[0]
    docker("stop", "-t", "25", second, timeout=50)
    stopped.append(second)
    capture("quorum-lost", 1, identity)
    probe("quorum-lost")
    capture("quorum-lost", 1, identity, "after-quorum-probe.json")
    docker("start", *stopped, timeout=60)
    stopped.clear()
    restarted = capture_process_identity("members-started", identity)
    (evidence / "process-after-member-start.json").write_text(json.dumps(restarted, indent=2) + "\n")
    recovered = capture("recovered", 3, identity)
    keys = ("address", "id") if backend == "scylladb" else ("container_id", "name")
    assert {tuple(row[key] for key in keys) for row in before["database_observation"]["members"]} == {
        tuple(row[key] for key in keys) for row in recovered["database_observation"]["members"]
    }
    probe("recovered")
    settled = capture_process_identity("recovered-settled", identity)
    (evidence / "process-after-recovery-settlement.json").write_text(json.dumps(settled, indent=2) + "\n")
    docker("exec", "--user", "node", runtime, "bash", "-c",
           'set -C; printf "%s\n" "$1" > /fixture/recovery.complete', "bash", owner)
finally:
    if stopped:
        docker("start", *stopped, timeout=60)
