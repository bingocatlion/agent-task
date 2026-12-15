#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-only
"""A local Codex app-server fixture for clarification stream acceptance."""
import json
from pathlib import Path
import sys
import time


def emit(message):
    print(json.dumps(message, ensure_ascii=False), flush=True)


def run():
    if "--version" in sys.argv:
        print("codex-cli 0.162.1")
        return
    root = Path(__file__).resolve().parent
    thread_id, turn_id = "sdk-clarification-thread", "sdk-clarification-turn"
    for line in sys.stdin:
        request = json.loads(line)
        method = request.get("method")
        if method == "initialize":
            emit({"id": request["id"], "result": {}})
        elif method in ("thread/start", "thread/resume"):
            emit({"id": request["id"], "result": {"thread": {"id": thread_id}}})
        elif method == "turn/start":
            params = {"threadId": thread_id, "turnId": turn_id}
            emit({"id": request["id"], "result": {"turn": {"id": turn_id}}})
            emit({"method": "turn/started", "params": {**params, "turn": {"id": turn_id}}})
            prompt = "\n".join(item.get("text", "") for item in request["params"]["input"])
            if "SDK cancel clarification" in prompt:
                (root / "clarification-cancel-started").touch()
                deadline = time.monotonic() + 25
                while time.monotonic() < deadline:
                    time.sleep(0.05)
                raise RuntimeError("Expected the clarification process to be cancelled")
            (root / "clarification-started").touch()
            deadline = time.monotonic() + 25
            while not (root / "clarification-release").exists():
                if time.monotonic() >= deadline:
                    raise RuntimeError("Browser did not release the test clarification")
                time.sleep(0.05)
            answer = {"ready": False, "summary": "SDK clarification fixture",
                      "questions": [{"id": "q1", "question": "如何验收？",
                                     "options": [], "freeText": True}]}
            emit({"method": "item/completed", "params": {**params, "item": {
                "type": "agentMessage", "id": "answer", "text": json.dumps(answer, ensure_ascii=False),
            }}})
            emit({"method": "turn/completed", "params": {**params, "turn": {"id": turn_id, "status": "completed"}}})
            return


if __name__ == "__main__":
    run()
