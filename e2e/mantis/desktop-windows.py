#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-only
"""Install the Windows release and exercise its native WebView and SQLite Hub."""
from contextlib import closing, contextmanager
import base64
import hashlib
import json
import os
from pathlib import Path
import runpy
import secrets
import sqlite3
import subprocess
import sys
import tempfile
from urllib.error import HTTPError
from urllib.request import urlopen


fixture = runpy.run_path(str(Path(__file__).with_name("desktop-package.py")))
api, assert_current_ledger, read_ledger, seed_sql9, wait_for_desktop_project = (
    fixture[name] for name in ("api", "assert_current_ledger", "read_ledger", "seed_sql9", "wait_for_desktop_project")
)
SQL9 = fixture["SQL9"]

# The Windows subsystem has no console. Identify the bundled child by its
# parent and only accept a loopback listener owned by that child.
FIND_HUB = r"""
$ErrorActionPreference = "Stop"
$ProgressPreference = "SilentlyContinue"
$deadline = [DateTime]::UtcNow.AddSeconds(45)
$parent = [int]$env:MANTIS_FIXTURE_APP_PID
while ([DateTime]::UtcNow -lt $deadline) {
  if (-not (Get-Process -Id $parent -ErrorAction SilentlyContinue)) {
    throw "Installed Mantis exited before the bundled Hub became ready"
  }
  $child = Get-CimInstance Win32_Process -Filter "ParentProcessId = $parent AND Name = 'mantis-hub.exe'"
  if ($child) {
    $listeners = @(Get-NetTCPConnection -OwningProcess $child.ProcessId -State Listen -ErrorAction SilentlyContinue)
    if ($listeners.Count -eq 1 -and $listeners[0].LocalAddress -eq "127.0.0.1") {
      Write-Output "http://127.0.0.1:$($listeners[0].LocalPort)"
      exit 0
    }
  }
  Start-Sleep -Milliseconds 500
}
throw "Installed Mantis did not start a loopback Hub"
"""


@contextmanager
def running_desktop(binary, data, env):
    system = Path(env["SYSTEMROOT"]) / "System32"
    powershell = system / "WindowsPowerShell" / "v1.0" / "powershell.exe"
    discovery = base64.b64encode(FIND_HUB.encode("utf-16-le")).decode("ascii")
    process = subprocess.Popen([binary], cwd=binary.parent, env={**env, "MANTIS_DESKTOP_DATA_DIR": str(data)})
    try:
        base = subprocess.check_output(
            [powershell, "-NoProfile", "-NonInteractive", "-EncodedCommand", discovery],
            env={**env, "MANTIS_FIXTURE_APP_PID": str(process.pid)},
            text=True, timeout=60,
        ).strip()
        with urlopen(base + "/healthz", timeout=5) as response:
            assert json.load(response) == {"status": "ok"}
        yield process, base
    finally:
        if process.poll() is None:
            subprocess.run(
                [system / "taskkill.exe", "/PID", str(process.pid), "/T", "/F"],
                timeout=15, stdout=subprocess.DEVNULL, check=True,
            )
            process.wait(timeout=10)


def verify(installer, root):
    installed = root / "Installed Applications" / "Mantis"
    # NSIS requires the final /D argument to be unquoted even with spaces.
    command = subprocess.list2cmdline([str(installer), "/S"]) + " /D=" + str(installed)
    subprocess.run(command, check=True, timeout=120)
    binary = installed / "mantis-desktop.exe"
    sidecar = installed / "mantis-hub.exe"
    index = installed / "web" / "index.html"
    for file in (binary, sidecar, index, installed / "LICENSE", installed / "LICENSE.loopforge"):
        assert file.is_file(), f"Installer omitted {file.name}"

    env = {key: value for key, value in os.environ.items() if not key.upper().startswith("MANTIS_") and key.upper() != "PATH"}
    windows = Path(env["SYSTEMROOT"])
    env["PATH"] = f"{windows / 'System32'};{windows}"
    keyring = root / "content-keys.json"
    keyring.write_text(json.dumps({
        "active": "fixture", "keys": {"fixture": base64.b64encode(secrets.token_bytes(32)).decode("ascii")},
    }), encoding="utf-8")
    env["MANTIS_CONTENT_KEY_FILE"] = str(keyring)

    fresh = root / "Fresh Data"
    with running_desktop(binary, fresh, env) as (_, base):
        assert api(base, (fresh / "owner.token").read_text(), "/whoami")["owner"]
        with urlopen(base + "/", timeout=5) as response:
            assert response.read() == index.read_bytes()
        try:
            urlopen(base + "/api/hub/v1/projects", timeout=5)
        except HTTPError as error:
            assert error.code == 401
        else:
            raise AssertionError("An unauthenticated request reached the installed Hub")
        fresh_ledger = assert_current_ledger(fresh / "mantis.db")

    upgrade = root / "Existing Data"
    upgrade.mkdir()
    db = upgrade / "mantis.db"
    original = seed_sql9(db)
    credential = upgrade / "owner.token"
    token = secrets.token_hex(32)
    credential.write_text(token, encoding="utf-8")
    with running_desktop(binary, upgrade, env) as (process, base):
        assert credential.read_text() == token and api(base, token, "/whoami")["owner"]
        upgraded = assert_current_ledger(db)
        assert upgraded[:SQL9] == original
        tasks = api(base, token, "/projects/baseline/tasks")
        assert {(task["title"], task["status"]) for task in tasks} == {
            ("Approved task", "done"), ("Ready downstream task", "todo"),
        }
        wait_for_desktop_project(process, upgrade, "baseline")
        api(base, token, "/projects", "POST", {"id": "desktop-windows-proof"})

    with running_desktop(binary, upgrade, env) as (_, base):
        assert assert_current_ledger(db) == upgraded
        assert api(base, token, "/projects/baseline/tasks") == tasks
        assert any(project["id"] == "desktop-windows-proof" for project in api(base, token, "/projects"))

    with closing(sqlite3.connect(db)) as connection, connection:
        connection.execute("UPDATE schema_migrations SET sha256=? WHERE version=1", ("0" * 64,))
    damaged = read_ledger(db)
    for operation in ("db-status", "init"):
        rejected = subprocess.run(
            [sidecar, operation, "-db", db], env=env, capture_output=True, text=True, timeout=15,
        )
        assert rejected.returncode != 0 and "checksum or filename mismatch at version 1" in rejected.stderr
        assert read_ledger(db) == damaged

    return {
        "platform": sys.platform,
        "source_sha": os.getenv("GITHUB_SHA"),
        "run_id": os.getenv("GITHUB_RUN_ID"),
        "installer_sha256": hashlib.sha256(installer.read_bytes()).hexdigest(),
        "fresh_schema": len(fresh_ledger),
        "upgraded_from": SQL9,
        "upgraded_to": len(upgraded),
        "original_ledger_rows_preserved": len(original),
        "original_tasks_preserved": len(tasks),
        "installed_webview_selected_migrated_project": True,
        "bundled_assets_served": True,
        "anonymous_api_rejected": True,
        "owner_credential_preserved": True,
        "restart_data_preserved": True,
        "checksum_mismatch_rejected": True,
    }


if __name__ == "__main__":
    if sys.platform != "win32" or len(sys.argv) != 2:
        sys.exit("Usage: python e2e/mantis/desktop-windows.py <Tauri NSIS setup.exe> (Windows)")
    installer = Path(sys.argv[1]).resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="mantis-windows-install-") as scratch:
        report = verify(installer, Path(scratch).resolve())
    report["fixture_cleanup"] = True
    print(json.dumps(report, indent=2))
