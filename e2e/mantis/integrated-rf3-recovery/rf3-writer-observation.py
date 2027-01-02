"""Export fixed diagnostics for the owned Writer without publishing process logs."""

import json
from pathlib import Path
import re
import sys


root = Path(sys.argv[1]) if len(sys.argv) == 2 else Path("/fixture")
exit_receipt = root / "recovery-writer-exit"
exit_code = None
if exit_receipt.is_file():
    value = exit_receipt.read_text().strip()
    if re.fullmatch(r"\d{1,3}", value) and int(value) <= 255:
        exit_code = int(value)

log_file = root / "log/writer-recovery.log"
log = ""
if log_file.is_file():
    with log_file.open("rb") as stream:
        stream.seek(max(0, log_file.stat().st_size - 128 * 1024))
        log = stream.read().decode(errors="replace")

patterns = {
    "go_panic": r"(?m)^panic:",
    "go_fatal_error": r"(?m)^fatal error:",
    "nil_pointer": r"invalid memory address or nil pointer dereference",
    "closed_channel": r"(?:send on|close of) closed channel",
    "go_driver_stack": r"(?m)^github\.com/(?:gocql|scylladb)/gocql\b",
    "mantis_scylla_stack": r"(?m)^agentflow/internal/[^\n]*scylladb\.",
    "out_of_memory": r"(?i)out of memory|oom-kill",
    "termination_signal": r"(?i)received (?:shutdown )?signal|signal: (?:terminated|killed)",
}
memory_path = Path("/sys/fs/cgroup/memory.events")
memory_events = {}
if memory_path.is_file():
    counters = dict(line.split() for line in memory_path.read_text().splitlines())
    memory_events = {key: int(counters[key]) for key in ("oom", "oom_kill", "oom_group_kill") if key in counters}

print(json.dumps({
    "writer_exit_code": exit_code,
    "writer_log_present": log_file.is_file(),
    "writer_log_markers": {name: bool(re.search(pattern, log)) for name, pattern in patterns.items()},
    "runtime_memory_events": memory_events,
}))
