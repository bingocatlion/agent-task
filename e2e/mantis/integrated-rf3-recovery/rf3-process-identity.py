"""Record only the stable identity of the actual candidate Writer and Runner."""
from hashlib import sha256
import json
from pathlib import Path


root = Path("/fixture")
writer_pid, writer_started, variant, label = (root / "current-writer").read_text().split()
assert (variant, label) == ("project-snapshot", "recovery")
runner = json.loads((root / "fixture/runner.json").read_text())
assert runner["runnerId"]


def process_record(path):
    fields = (path / "stat").read_text().rsplit(")", 1)[1].split()
    return {"pid": int(path.name), "start_ticks": fields[19]}


paths = {name: root / "project-snapshot/bin" / f"agentflow{suffix}"
         for name, suffix in (("writer", ""), ("runner", "-runner"))}
writer_path = Path("/proc") / writer_pid
assert (writer_path / "exe").readlink() == paths["writer"]
writer = process_record(writer_path)
assert writer["start_ticks"] == writer_started
native_processes = []
for process in Path("/proc").glob("[0-9]*"):
    try:
        if (process / "exe").readlink() == paths["runner"]:
            native_processes.append(process_record(process))
    except (FileNotFoundError, PermissionError, ProcessLookupError):
        continue
assert len(native_processes) == 1
runner_identity = {"instance_id": runner["runnerId"], **native_processes[0]}
with paths["writer"].open("rb") as file:
    writer["execution_sha256"] = sha256(file.read()).hexdigest()
with paths["runner"].open("rb") as file:
    runner_identity["runner_sha256"] = sha256(file.read()).hexdigest()
print(json.dumps({"writer": writer, "runner": runner_identity}))
