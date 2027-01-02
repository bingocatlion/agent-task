"""Require exact-build Linux capacity/recovery, Windows compatibility, and Platform."""
from hashlib import sha256
import json
from pathlib import Path
import re
import sys


reference, output = map(Path, sys.argv[1:])
builds = json.loads(reference.read_text())["builds"]
commit = builds["candidate"]["source_commit"]
short = commit[:8]
fields = ("source_commit", "source_tree", "linux_amd64_archive_sha256", "execution_sha256", "runner_sha256")


def same_archive(expected, observed):
    return all(expected[key] == observed[key] for key in fields)


def consume(name):
    path = output / name
    raw = path.read_bytes()
    return json.loads(raw), {"file": path.name, "sha256": sha256(raw).hexdigest()}


qa, qa_ref = consume(f"mantis-{short}-platform-coverage-53278042487.json")
assert qa["source_commit"] == commit and qa["jobs_passed"] == 105
assert 100 * qa["covered_statements"] >= 84.8 * qa["total_statements"] > 0
assert 0 < qa["artifact"] and re.fullmatch(r"sha256:[a-f0-9]{64}", qa["artifact_digest"])
records = {}
for backend in ("mongodb", "scylladb"):
    linux, linux_ref = consume(f"mantis-{short}-linux-{backend}-capacity-recovery.json")
    windows, windows_ref = consume(f"mantis-{short}-windows-{backend}-compatibility-recovery.json")
    assert linux["format"] == "mantis-linux-rf3-capacity-recovery-verified-v1"
    assert linux["release_scope"] == "linux_capacity_and_recovery" and linux["backend"] == backend
    assert [row["arm"] for row in linux["rounds"]] == list("ABBA")
    assert (linux["measured_settlements"], linux["warmup_settlements"], linux["recovered_settlements"]) == (400, 24, 401)
    assert linux["runner_exited_and_credential_revoked"] and linux["owned_fixture_cleanup_verified"]
    for arm in ("control", "candidate"):
        assert same_archive(builds[arm], linux["builds"][arm])
    assert linux["workflow_run"] == 53279379400 and re.fullmatch(r"[a-f0-9]{64}", linux["artifact_sha256"])
    assert same_archive(builds["candidate"], windows["verified_package"])
    assert same_archive(builds["control"], windows["verified_control"])
    assert windows["scope"] == f"{backend}_windows_rf3_integrated_compatibility_recovery"
    assert windows["same_runner_exited_with_credentials_revoked"] and windows["recovered_settlements"] == 401
    assert windows["docker_removed"] == {"containers": 4, "volumes": 4, "networks": 1}
    archive = windows["evidence_archive"]
    assert re.fullmatch(rf"mantis-{short}-windows-{backend}-compatibility-recovery-evidence\.zip", archive)
    assert sha256((output / archive).read_bytes()).hexdigest() == windows["evidence_archive_sha256"]
    records[backend] = {"linux_capacity_and_recovery": linux_ref, "windows_compatibility_and_recovery": windows_ref}

result = {
    "format": "mantis-linux-windows-rf3-release-verified-v1", "verified": True, "release_commit": commit,
    "release_archive_sha256": builds["candidate"]["linux_amd64_archive_sha256"], "platform": qa_ref,
    "backends": records,
}
path = output / f"mantis-{short}-linux-windows-rf3-release-verification.json"
path.write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
