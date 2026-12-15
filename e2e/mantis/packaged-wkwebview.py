# SPDX-License-Identifier: GPL-3.0-only
"""Drive the acceptance-only WKWebView bundle and verify its real service receipts."""
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile

from packaged_local_dispatch import call, find_hub_port, seed_secret, wait_for


PROJECT = "wk-desktop-proof"
CHANGE = "wk-proof"
TITLE = "Verify Codex execution and return 19 + 23 as evidence without modifying files"
API = "/api/hub/v1"
RECOVERY_NOTE = "WKWebView recovery: local account, execution project and approved run restored"


@contextmanager
def window(binaries, root, env, log_name):
    log = root / log_name
    with log.open("w") as output:
        desktop = subprocess.Popen([binaries / "mantis-desktop"], env=env, cwd=root, stdout=output, stderr=output)
    try:
        port = wait_for(lambda: find_hub_port(log), "Hub did not start in WKWebView")
        yield "http://" + port
    finally:
        desktop.terminate()
        desktop.wait(timeout=15)


def project_settings(hub, owner):
    return next((item for item in call(hub, API + "/projects", token=owner) if item["id"] == PROJECT), None)


def read_task(hub, owner, path):
    task = call(hub, path, token=owner)
    for note in task.get("notes") or []:
        if "WKWebView ·" in note["body"]:
            raise AssertionError(note["body"])
    return task


def verify_window(binaries, root, data, owner, env):
    relative = Path("openspec/changes") / CHANGE / "tasks.md"
    original = f"## 1. Test\r\n\r\n- [ ] 1.1 {TITLE}\r\n- [ ] 1.2 Unapproved entry stays unchanged\r\n".encode()
    edited = original.replace(TITLE.encode(), b"Edited after approval", 1)
    remote = "https://fixture.invalid/mantis/desktop-checklist.git"
    for checkout, url, content in [("checkout", remote, original), ("edited-checkout", remote, edited),
                                   ("wrong-checkout", "https://fixture.invalid/mantis/wrong.git", original)]:
        repo = root / checkout
        (repo / relative).parent.mkdir(parents=True)
        subprocess.run(["git", "init", "-q", repo], check=True)
        subprocess.run(["git", "-C", repo, "remote", "add", "origin", url], check=True)
        (repo / relative).write_bytes(content)
    checklist = root / "checkout" / relative
    with window(binaries, root, env, "desktop.log") as hub:
        created = wait_for(lambda: project_settings(hub, owner), "WKWebView did not create the Hub project")
        assert created["deps_unblock_on"] == "review"
        binding = json.loads(subprocess.check_output(
            [binaries / "mantis-hub", "link-repo", "-url", hub, "-project", PROJECT, "-remote", remote], env=env,
        ))
        imported = json.loads(subprocess.check_output(
            [binaries / "mantis-hub", "import", "-url", hub, "-project", PROJECT,
             "-change", CHANGE, "-repository", binding["id"], "-file", checklist], env=env,
        ))
        task_id = imported[0]["id"]
        task_path = f"{API}/projects/{PROJECT}/tasks/{task_id}"

        def dispatched():
            read_task(hub, owner, task_path)
            view = call(hub, task_path + "/dispatch", token=owner)
            record = view.get("dispatch") or {}
            return record if record.get("request_id") and record.get("run_id") else None

        dispatch = wait_for(dispatched, "WKWebView did not dispatch the imported task", timeout=90)
        link = call(hub, f"{API}/projects/{PROJECT}/dispatches/{dispatch['request_id']}", token=owner)
        assert link["task_id"] == task_id and link["run_id"] == dispatch["run_id"]

        def approved():
            task = read_task(hub, owner, task_path)
            return task if task["status"] == "done" else None

        task = wait_for(approved, "No Hub approval from WKWebView", timeout=240)
        initialization = json.loads(next(note["body"].removeprefix("WKWebView local workflow: ")
                                         for note in task["notes"] if note["body"].startswith("WKWebView local workflow: ")))
        uploads = next(note["body"].removeprefix("WKWebView asset uploads: ")
                       for note in task["notes"] if note["body"].startswith("WKWebView asset uploads: "))
        asset_uploads = json.loads(uploads)
        assert [(asset["kind"], asset["bytes"]) for asset in asset_uploads] == [("skill", 8388608), ("mcp", 786432)]
        designer = json.loads(next(note["body"].removeprefix("WKWebView LOOP designer: ")
                                   for note in task["notes"] if note["body"].startswith("WKWebView LOOP designer: ")))
        assert designer["run"] == dispatch["run_id"] and designer["revision"] > 1
        assert initialization["workflow"] == designer["workflow"]
        assert initialization["revision"] < designer["revision"] and initialization["sandbox"] and initialization["role"]
        view = call(hub, task_path + "/dispatch", token=owner)
        record = view["dispatch"]
        assert record["status"] == "succeeded"
        assert record["platform_project"] == PROJECT
        assert all(record[key] for key in ("run_id", "runner_id", "request_id"))
        assert "42" in record["evidence"], record
        logs = (data / "execution/service.log").read_text()
        stream = f"GET /api/runs/{record['run_id']}/stream -> 200"
        approval = f"POST /api/runs/{record['run_id']}/approve -> 200"
        assert 0 <= logs.find(stream) < logs.find(approval), "Native stream did not close before approval"
        def written():
            task = read_task(hub, owner, task_path)
            displayed = any(note["body"] == "WKWebView checklist writeback: synced" for note in task.get("notes", []))
            return task if task.get("spec_sync_status") == "synced" and displayed else None

        synced = wait_for(written, "WKWebView did not confirm the local writeback", timeout=45)
        assert checklist.read_bytes() == original.replace(b"[ ] 1.1", b"[x] 1.1", 1)
        assert (root / "edited-checkout" / relative).read_bytes() == edited
        assert (root / "wrong-checkout" / relative).read_bytes() == original
        assert (call(hub, f"{API}/projects/{PROJECT}/changes/{CHANGE}/pending", token=owner) or []) == []
        with sqlite3.connect(data / "mantis.db") as database:
            writebacks = [json.loads(value) for value, in database.execute(
                "SELECT request_json FROM writeback_receipts WHERE project=? AND change_key=? ORDER BY recorded", (PROJECT, CHANGE))]
        assert len(writebacks) == 2
        confirmation = next(report for report in writebacks if not report.get("mismatches"))
        assert confirmation["tasks"][0]["task_id"] == task_id and confirmation["repository_id"] == binding["id"]
        assert confirmation["source_path"] == relative.as_posix()
        assert confirmation["file_sha256"] == hashlib.sha256(checklist.read_bytes()).hexdigest()
    settings = (data / "execution-workbench.json").read_bytes()

    with window(binaries, root, env, "reopened.log") as reopened:
        assert project_settings(reopened, owner) == created
        assert call(reopened, task_path + "/dispatch", token=owner) == view
        assert (data / "execution-workbench.json").read_bytes() == settings

        def recovered():
            stored = read_task(reopened, owner, task_path)
            assert stored["status"] == "done" and stored["spec_sync_status"] == synced["spec_sync_status"]
            return any(note["body"] == RECOVERY_NOTE for note in (stored.get("notes") or []))

        wait_for(recovered, "WKWebView did not reopen the original approved run", timeout=45)

    assert f"- [x] 1.1 {TITLE}" in checklist.read_text()
    print(json.dumps({
        "project": PROJECT, "task": task_id, "run": record["run_id"], "runner": record["runner_id"],
        "dispatch_request": record["request_id"], "task_status": task["status"],
        "asset_uploads": asset_uploads,
        "local_workflow": initialization,
        "loop_designer": designer,
        "checklist_sha256": hashlib.sha256(checklist.read_bytes()).hexdigest(),
        "writeback": {"status": synced["spec_sync_status"], "client": "tauri-native-rust",
                      "confirmation": confirmation["confirmation_id"], "repository": binding["id"],
                      "source_path": relative.as_posix(), "wrong_repository_rejected": True,
                      "edited_conflict_recorded": True, "other_entry_unchanged": True},
        "reopened": ["project", "settings", "connection", "binding", "run", "node_approval", "hub_review", "checklist"],
    }))


def main():
    binaries = Path(sys.argv[1]).resolve() / "Contents" / "MacOS"
    with tempfile.TemporaryDirectory(prefix="mantis-wk-native-") as directory:
        root = Path(directory)
        data = root / "data"
        owner = seed_secret(data)
        env = dict(os.environ, MANTIS_OWNER_TOKEN=owner, MANTIS_DESKTOP_DATA_DIR=str(data))
        try:
            verify_window(binaries, root, data, owner, env)
        except BaseException:
            for log in (root / "desktop.log", root / "reopened.log", data / "execution/service.log"):
                if log.is_file():
                    print(log.name, log.read_text()[-2500:], file=sys.stderr)
            raise


if __name__ == "__main__":
    main()
