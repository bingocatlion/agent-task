import json
import os
from pathlib import Path
import sys

root = Path(__file__).resolve().parent
phase, = sys.argv[1:]
assert phase in ("degraded", "quorum-lost", "recovered")
config = json.loads((root / "fixture/fixture.json").read_text())
assert config["observer"] == "http://127.0.0.1:39962"
terminal = json.loads((root / "abba/terminal.json").read_text())
assert terminal["comparison_complete"] and terminal["measured_original_runs_settled"] == 400
backend = os.environ["MANTIS_RF3_RECOVERY_BACKEND"]
assert backend in ("mongodb", "scylladb")
node = str(root / "node-v22.17.0-linux-x64/bin/node")
args = [node, str(root / "execution-quorum.mjs"), "--execute", "--phase", phase, "--url", config["observer"],
        "--probe-key", f"abba-{terminal['comparison_id']}-recovery", "--concurrency", "16", "--timeout-ms", "45000" if backend == "mongodb" else "8000"]
for arm in terminal["rounds"]:
    args.extend(("--prior", str(root / "abba/raw" / f"{arm['label']}.capacity.json")))
if phase == "recovered":
    args.extend(("--failure", str(root / "quorum-lost.json"), "--degraded", str(root / "degraded.json"),
                 "--proof-output", config["proof"], "--settle-timeout-ms", "300000"))
env = dict(os.environ)
env["MANTIS_EXECUTION_CAPACITY_TOKEN"] = config["token"]
os.execve(node, args, env)
