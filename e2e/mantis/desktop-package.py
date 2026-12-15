#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-only
"""Verify installed macOS release bundles, migration history and restart safety."""
import argparse
from contextlib import closing, contextmanager
import base64
import hashlib
import json
import os
from pathlib import Path
import plistlib
import runpy
import secrets
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError
from urllib.request import urlopen


fixture = runpy.run_path(str(Path(__file__).with_name("desktop-keychain.py")))
launch, stop, api = (fixture[name] for name in ("launch", "stop", "api"))
HUB = Path(__file__).resolve().parents[2] / "mantis/hub"
MIGRATIONS = sorted((HUB / "migrations").glob("[0-9][0-9][0-9]_*.sql"))
SQL9 = 9


@contextmanager
def temporary_keychain_item(data):
    account = "owner:" + hashlib.sha256(os.fsencode(data.resolve())).hexdigest()
    query = ["-s", "com.mantis.taskhub.local", "-a", account]

    def exists():
        return subprocess.run(["/usr/bin/security", "find-generic-password", *query],
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0

    assert not exists(), "Fixture Keychain item should be unused before first launch"
    try:
        yield exists
    finally:
        if exists():
            subprocess.run(["/usr/bin/security", "delete-generic-password", *query],
                           check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def read_ledger(db):
    with closing(sqlite3.connect(db)) as connection:
        version = connection.execute("PRAGMA user_version").fetchone()[0]
        migrations = connection.execute(
            "SELECT version, filename, sha256, origin, recorded_at FROM schema_migrations ORDER BY version"
        ).fetchall()
        assert not connection.execute("PRAGMA foreign_key_check").fetchall()
    return version, migrations


def assert_current_ledger(db):
    version, ledger = read_ledger(db)
    assert version == len(MIGRATIONS) == len(ledger), (version, len(ledger))
    for index, (record, script) in enumerate(zip(ledger, MIGRATIONS), start=1):
        assert record[:3] == (index, script.name, hashlib.sha256(script.read_bytes()).hexdigest()), script.name
        assert record[3] == "applied" and record[4], "Every migration must retain its origin and recorded time"
    return ledger


def seed_sql9(path):
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    os.close(fd)
    dump = (HUB / "testdata/sqlite-v9/rows.sql").read_text()
    scripts = [script.read_text() for script in MIGRATIONS[:SQL9]]
    with closing(sqlite3.connect(path)) as connection, connection:
        # The capture lists some child rows ahead of their parents.
        connection.executescript(
            "PRAGMA foreign_keys=ON;\nBEGIN;\nPRAGMA defer_foreign_keys=ON;\n" + "\n".join(scripts) + "\n"
            + dump + f"\nPRAGMA user_version={SQL9};\nCOMMIT;"
        )
    version, ledger = read_ledger(path)
    assert version == len(ledger) == SQL9
    return ledger


def wait_for_desktop_project(process, data, project):
    # Only the authenticated WebView calls select_desktop_project. Release builds omit its debug log.
    preferences = data / "desktop-monitor.json"
    deadline = time.monotonic() + 10
    while process.poll() is None and time.monotonic() < deadline:
        try:
            selected = json.loads(preferences.read_text()).get("selected_project")
        except FileNotFoundError:
            selected = None
        if selected == project:
            return
        time.sleep(0.1)
    raise AssertionError(f"The installed WebView did not select the migrated project {project!r}")


def install_from_image(image, root):
    mount = root / "mount"
    mount.mkdir()
    mounted = plistlib.loads(subprocess.check_output([
        "/usr/bin/hdiutil", "attach", "-nobrowse", "-readonly", "-mountpoint", mount, "-plist", image,
    ], timeout=60))
    installed = root / "Installed Applications" / "Mantis.app"
    try:
        installed.parent.mkdir()
        subprocess.run(["/usr/bin/ditto", mount / "Mantis.app", installed], check=True, timeout=30)
    finally:
        device = next(item["dev-entry"] for item in mounted["system-entities"] if item.get("mount-point") == str(mount))
        subprocess.run(["/usr/bin/hdiutil", "detach", device], check=True, timeout=30, stdout=subprocess.DEVNULL)
    return installed


def verify(application, root):
    binary = application / "Contents/MacOS/mantis-desktop"
    sidecar = binary.with_name("mantis-hub")
    packaged_web = application / "Contents/Resources/web/index.html"
    assert packaged_web.is_file(), "Installed bundle must contain the Hub management interface"
    isolated = {key: value for key, value in os.environ.items() if not key.startswith("MANTIS_")}
    isolated["PATH"] = "/usr/bin:/bin"
    key_file = root / "fixture-content-keys.json"
    key_material = base64.b64encode(secrets.token_bytes(32)).decode("ascii")
    fd = os.open(key_file, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    with os.fdopen(fd, "w") as stream:
        json.dump({"active": "fixture", "keys": {"fixture": key_material}}, stream)
    isolated["MANTIS_CONTENT_KEY_FILE"] = str(key_file)

    def boot(data, name):
        return launch(binary, data, root / f"{name}.log", wait_for_webview=False, fixture_env=isolated)

    fresh = root / "fresh"
    fresh.mkdir(mode=0o700)
    with temporary_keychain_item(fresh) as credential_exists:
        process, base = boot(fresh, "fresh")
        try:
            assert credential_exists() and not (fresh / "owner.token").exists()
            with urlopen(base + "/healthz", timeout=5) as response:
                assert json.load(response) == {"status": "ok"}
            with urlopen(base + "/", timeout=5) as response:
                assert response.read() == packaged_web.read_bytes()
            try:
                urlopen(base + "/api/hub/v1/projects", timeout=5)
            except HTTPError as error:
                assert error.code == 401
            else:
                raise AssertionError("An unauthenticated request reached the installed Hub")
            fresh_ledger = assert_current_ledger(fresh / "mantis.db")
        finally:
            stop(process)

    upgrade = root / "upgrade"
    upgrade.mkdir(mode=0o700)
    db = upgrade / "mantis.db"
    original_ledger = seed_sql9(db)
    token = secrets.token_hex(32)
    token_file = upgrade / "owner.token"
    fd = os.open(token_file, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    with os.fdopen(fd, "w") as stream:
        stream.write(token)

    with temporary_keychain_item(upgrade) as credential_exists:
        process, base = boot(upgrade, "upgrade")
        try:
            assert not token_file.exists() and credential_exists()
            assert api(base, token, "/whoami")["owner"]
            ledger = assert_current_ledger(db)
            assert ledger[:SQL9] == original_ledger, "Upgrade must preserve the original migration history"
            baseline_tasks = api(base, token, "/projects/baseline/tasks")
            assert {(row["title"], row["status"]) for row in baseline_tasks} == {
                ("Approved task", "done"), ("Ready downstream task", "todo"),
            }
            wait_for_desktop_project(process, upgrade, "baseline")
            api(base, token, "/projects", "POST", {"id": "desktop-package-proof"})
        finally:
            stop(process)

        process, base = boot(upgrade, "restart")
        try:
            assert assert_current_ledger(db) == ledger
            assert api(base, token, "/projects/baseline/tasks") == baseline_tasks
            projects = api(base, token, "/projects")
            assert any(project["id"] == "desktop-package-proof" for project in projects)
        finally:
            stop(process)

        # The sidecar executes this same command at desktop startup.
        with closing(sqlite3.connect(db)) as connection, connection:
            connection.execute("UPDATE schema_migrations SET sha256=? WHERE version=1", ("0" * 64,))
        for command in ("db-status", "init"):
            rejected = subprocess.run([sidecar, command, "-db", db], env=isolated,
                                       capture_output=True, text=True, timeout=15)
            assert rejected.returncode != 0 and "checksum or filename mismatch at version 1" in rejected.stderr
        observed_version, observed_ledger = read_ledger(db)
        assert observed_version == len(ledger) and observed_ledger[0][2] == "0" * 64
        assert observed_ledger[1:] == ledger[1:], "Audit rejection must preserve the remaining ledger"

    return {
        "fresh_schema": len(fresh_ledger), "upgraded_from": SQL9, "upgraded_to": len(ledger),
        "old_migrations_preserved": SQL9, "restart_ledger_unchanged": True,
        "package_served_web_assets": True, "unauthenticated_access_rejected": True,
        "checksum_mismatch_rejected": True, "keychain_upgrade": True, "restart_data_preserved": True,
        "installed_webview_selected_migrated_project": True,
    }


if __name__ == "__main__":
    if sys.platform != "darwin":
        sys.exit("This installation test requires macOS.")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("package", type=Path)
    parser.add_argument("--verify-runner", action="store_true",
                        help="Run the bundled Terminal Runner with Docker unavailable.")
    args = parser.parse_args()
    source = args.package.resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="mantis-installed-package-") as scratch:
        root = Path(scratch).resolve()
        from_image = source.suffix.lower() == ".dmg"
        app = install_from_image(source, root) if from_image else source
        subprocess.run(["/usr/bin/codesign", "--verify", "--deep", "--strict", app], check=True, timeout=20)
        report = verify(app, root)
        report["relocated_after_dmg_install"] = from_image
        if from_image:
            report["image_sha256"] = hashlib.sha256(source.read_bytes()).hexdigest()
        if args.verify_runner:
            env = {key: value for key, value in os.environ.items()
                   if not key.startswith(("AGENTFLOW_", "MANTIS_", "DOCKER_"))}
            env.update(PATH="/usr/bin:/bin", DOCKER_HOST=f"unix://{root / 'unavailable-docker.sock'}")
            assert shutil.which("docker", path=env["PATH"]) is None
            proof = subprocess.check_output(
                [sys.executable, Path(__file__).with_name("packaged_local_dispatch.py"), app],
                env=env, text=True, timeout=135,
            )
            report["docker_available"] = False
            report["runner"] = json.loads(proof)
        print(json.dumps(report, indent=2))
