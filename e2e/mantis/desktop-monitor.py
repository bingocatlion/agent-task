#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-only
"""Run the packaged macOS tray and notice worker against its disposable SQLite Hub."""
import hashlib
import json
import os
import runpy
import secrets
import sqlite3
import subprocess
import sys
import tempfile
import time
from datetime import datetime
from pathlib import Path


fixture = runpy.run_path(str(Path(__file__).with_name("desktop-keychain.py")))
launch, stop, api = (fixture[name] for name in ("launch", "stop", "api"))
ACTIVE = "desktop-monitor-proof"
OTHER = "desktop-unsubscribed-proof"
NOTICE = "Mantis system notification submitted:"
TRAY = "Mantis tray counts:"
BANNER_SCENARIOS = 3  # Lease expiry, task review and pending Agent registration.


def wait_for(path, needle, count=1):
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        if path.read_text().count(needle) >= count:
            return
        time.sleep(0.15)
    raise AssertionError(f"Expected {count} occurrence(s) of {needle!r} in packaged app output")


def claim(base, owner, worker, project, key):
    task = api(base, owner, "/tasks/create", "POST", {"project": project,
               "request_id": f"desktop-create-{key}", "title": f"Synthetic project body {key}"})
    return api(base, worker, "/tasks/claim", "POST", {"project": project,
                 "task_id": task["id"], "request_id": f"desktop-claim-{key}"})


def submit_review(base, owner, worker, project, key):
    lease = claim(base, owner, worker, project, key)
    api(base, worker, "/tasks/handoff", "POST", {"project": project, "task_id": lease["id"],
        "claim_token": lease["claim_token"], "lease_generation": lease["lease_generation"],
        "request_id": f"desktop-review-{key}", "to_status": "review", "note": "Fixture review evidence"})


def submit_registration(base, owner, project, name):
    invitation = api(base, owner, "/agents/enrollment/approval", "POST", {"project": project, "scope": "write"})
    reference = api(base, "", "/agents/registrations", "POST",
                    {"code": invitation["code"], "name": name, "proof": secrets.token_hex(32)})
    assert set(reference) == {"registration_id"}
    return reference["registration_id"]


def verify(app, root):
    binary = app / "Contents/MacOS/mantis-desktop"
    data = root / "hub"
    data.mkdir(mode=0o700)
    token = secrets.token_hex(32)
    legacy = data / "owner.token"
    descriptor = os.open(legacy, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    with os.fdopen(descriptor, "w") as stream:
        stream.write(token)
    account = "owner:" + hashlib.sha256(os.fsencode(data.resolve())).hexdigest()
    keychain = ["-s", "com.mantis.taskhub.local", "-a", account]
    preferences = data / "desktop-monitor.json"
    assert subprocess.run(["security", "find-generic-password", *keychain],
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode != 0

    try:
        prepare_log = root / "prepare.log"
        prepare, base = launch(binary, data, prepare_log)
        try:
            for project in (ACTIVE, OTHER):
                api(base, token, "/projects", "POST", {"id": project})
            active_token = api(base, token, "/agents", "POST", {"project": ACTIVE, "name": "Worker"})["token"]
            other_token = api(base, token, "/agents", "POST", {"project": OTHER, "name": "Worker"})["token"]
            submit_review(base, token, active_token, ACTIVE, "before-subscription")
            submit_registration(base, token, ACTIVE, "Historical private Agent name")
            watermark = api(base, token, f"/projects/{ACTIVE}/snapshot")["event_cursor"]
        finally:
            stop(prepare)

        preferences.write_text(json.dumps({"selected_project": ACTIVE, "subscriptions": {ACTIVE: watermark}}))
        active_log = root / "subscribed.log"
        running, base = launch(binary, data, active_log)
        try:
            wait_for(active_log, f"{TRAY} review=1 doing=0 working=0 idle=1")
            assert NOTICE not in active_log.read_text(), "Historical reviews must not be replayed when subscribing"
            submit_review(base, token, other_token, OTHER, "unsubscribed-project")
            submit_registration(base, token, OTHER, "Unsubscribed private Agent name")
            wait_for(active_log, TRAY, 2)
            assert NOTICE not in active_log.read_text(), "Unsubscribed projects must not notify"

            work = claim(base, token, active_token, ACTIVE, "expiry-retry-limit")
            wait_for(active_log, f"{TRAY} review=1 doing=1 working=1 idle=0")
            with sqlite3.connect(data / "mantis.db", timeout=5) as database:
                # Force the fixture lease to the retry limit without waiting on the production timer.
                database.execute("UPDATE tasks SET lease_until=0,attempt=5 WHERE id=?", (work["id"],))
            api(base, active_token, "/tasks/next", "POST", {"project": ACTIVE})
            wait_for(active_log, f"{NOTICE} review=0 expired=1 blocked=1")

            submit_review(base, token, active_token, ACTIVE, "new-review")
            wait_for(active_log, f"{NOTICE} review=1 expired=0 blocked=0")
            wait_for(active_log, f"{TRAY} review=2 doing=0 working=0 idle=1")
            assert active_log.read_text().count(NOTICE) == 2
            name = "Private Agent name only visible in the approval inbox"
            registration = submit_registration(base, token, ACTIVE, name)
            wait_for(active_log, f"{NOTICE} review=0 expired=0 blocked=0 registrations=1")
            assert name not in active_log.read_text() and registration not in active_log.read_text()
            watermark = api(base, token, f"/projects/{ACTIVE}/snapshot")["event_cursor"]
            assert json.loads(preferences.read_text())["subscriptions"] == {ACTIVE: watermark}
        finally:
            stop(running)

        restart_log = root / "restart.log"
        restarted, base = launch(binary, data, restart_log)
        try:
            wait_for(restart_log, TRAY, 2)
            assert NOTICE not in restart_log.read_text(), "Acknowledged events must not notify after restarting"
        finally:
            stop(restarted)

        preferences.write_text(json.dumps({"selected_project": ACTIVE, "subscriptions": {}}))
        off_log = root / "unsubscribed.log"
        unsubscribed, base = launch(binary, data, off_log)
        try:
            submit_review(base, token, active_token, ACTIVE, "after-unsubscribe")
            submit_registration(base, token, ACTIVE, "Registration after unsubscribe")
            wait_for(off_log, f"{TRAY} review=3 doing=0 working=0 idle=1")
            assert NOTICE not in off_log.read_text(), "A project must stop notifying after unsubscribe"
        finally:
            stop(unsubscribed)
    finally:
        if subprocess.run(["security", "find-generic-password", *keychain], stdout=subprocess.DEVNULL,
                          stderr=subprocess.DEVNULL).returncode == 0:
            subprocess.run(["security", "delete-generic-password", *keychain], check=True,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def verify_system_banners(started_at):
    predicate = 'process == "usernoted" AND eventMessage CONTAINS "com.mantis.taskhub"'
    records = subprocess.check_output(["/usr/bin/log", "show", "--start", started_at, "--style", "compact",
                                       "--info", "--predicate", predicate], text=True, timeout=25)
    banners = sum('Presenting <NotificationRecord app:"com.mantis.taskhub"' in line for line in records.splitlines())
    if banners < BANNER_SCENARIOS:
        denied = any("authorizationStatus: Denied" in line for line in records.splitlines())
        hint = "macOS denied Mantis notification permission" if denied else "no matching system banner presentation record"
        raise AssertionError(f"Expected {BANNER_SCENARIOS} Mantis system banners, saw {banners}: {hint}")
    print(f"PASS macOS notification service recorded {banners} Mantis banner presentations")


if __name__ == "__main__":
    if sys.platform != "darwin" or len(sys.argv) not in (2, 3) or (len(sys.argv) == 3 and sys.argv[2] != "--require-banner"):
        sys.exit("Usage: python3 e2e/mantis/desktop-monitor.py /path/to/debug/Mantis.app [--require-banner] (macOS)")
    bundle = Path(sys.argv[1]).resolve(strict=True)
    subprocess.run(["codesign", "--verify", "--deep", "--strict", bundle], check=True)
    started_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    with tempfile.TemporaryDirectory(prefix="mantis-desktop-monitor-") as scratch:
        verify(bundle, Path(scratch))
    print("PASS packaged macOS tray counts, pending registration notifications, replay after restart, and unsubscribe")
    if len(sys.argv) == 3:
        verify_system_banners(started_at)
