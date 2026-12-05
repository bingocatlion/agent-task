#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-only
"""Exercise an installed macOS bundle using only a disposable Hub and Keychain item."""
import hashlib
import json
import os
import re
import secrets
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from urllib.request import Request, urlopen


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=6)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGTERM)
            process.wait(timeout=4)


def launch(binary, data, log, *, wait_for_webview=True, fixture_env=None):
    with log.open("w") as stream:
        process = subprocess.Popen(
            [binary], stdout=stream, stderr=stream, start_new_session=True,
            env={**(os.environ if fixture_env is None else fixture_env), "MANTIS_DESKTOP_DATA_DIR": str(data)},
        )
    try:
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline and process.poll() is None:
            content = log.read_text(errors="replace")
            addresses = re.findall(r"Hub listening address=(127\.0\.0\.1:\d+)", content)
            if addresses and (not wait_for_webview or "Mantis desktop connected to the local Hub" in content):
                return process, "http://" + addresses[-1]
            time.sleep(0.2)
        if wait_for_webview:
            raise RuntimeError("The debug bundle did not connect its WebView to the Hub")
        raise RuntimeError("The application bundle did not start its packaged Hub")
    except BaseException:
        stop(process)
        raise


def api(base, token, endpoint, method="GET", payload=None):
    request = Request(
        base + "/api/hub/v1" + endpoint,
        method=method,
        headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"},
        data=json.dumps(payload).encode() if payload is not None else None,
    )
    with urlopen(request, timeout=5) as response:
        return json.load(response)


def verify(bundle, root):
    binary = bundle / "Contents/MacOS/mantis-desktop"
    data = root / "credential-upgrade"
    data.mkdir(mode=0o700)
    legacy = data / "owner.token"
    token = secrets.token_hex(32)
    fd = os.open(legacy, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    with os.fdopen(fd, "w") as stream:
        stream.write(token)
    account = "owner:" + hashlib.sha256(os.fsencode(data.resolve())).hexdigest()
    query = ["-s", "com.mantis.taskhub.local", "-a", account]

    def find_item():
        return subprocess.run(["security", "find-generic-password", *query],
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0

    assert not find_item(), "The isolated test account should be unused"
    try:
        first, base = launch(binary, data, root / "first.log")
        try:
            assert not legacy.exists() and find_item()
            assert api(base, token, "/whoami")["owner"]
            assert api(base, token, "/projects", "POST", {"id": "desktop-credential-proof"})["id"] == "desktop-credential-proof"
        finally:
            stop(first)

        again, base = launch(binary, data, root / "again.log")
        try:
            assert not legacy.exists() and find_item()
            assert any(row["id"] == "desktop-credential-proof" for row in api(base, token, "/projects"))
        finally:
            stop(again)
    finally:
        if find_item():
            subprocess.run(["security", "delete-generic-password", *query], check=True,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


if __name__ == "__main__":
    if sys.platform != "darwin" or len(sys.argv) != 2:
        sys.exit("Usage: python3 e2e/mantis/desktop-keychain.py /path/to/debug/Mantis.app (macOS)")
    app = Path(sys.argv[1]).resolve(strict=True)
    subprocess.run(["codesign", "--verify", "--deep", "--strict", app], check=True)
    with tempfile.TemporaryDirectory(prefix="mantis-keychain-acceptance-") as scratch:
        verify(app, Path(scratch))
    print("PASS macOS bundle: Keychain migration, WebView connection, owner authorization, and SQLite restart persistence")
