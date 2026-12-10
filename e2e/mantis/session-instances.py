"""Run with an authenticated Codex CLI and MANTIS_TEST_HUB_BINARY. Uses a temporary SQLite Hub."""
import hashlib
import json
import os
from pathlib import Path
import secrets
import sqlite3
import subprocess
import tempfile

def main():
    binary = str(Path(os.environ["MANTIS_TEST_HUB_BINARY"]).resolve())
    authority = secrets.token_hex(32)
    access = secrets.token_hex(32)
    with tempfile.TemporaryDirectory(prefix="mantis-session-") as directory:
        root = Path(directory)
        accounts = root / "accounts.json"
        accounts.write_text(json.dumps([dict(user_id="test-owner", project="demo",
                                             token_sha256=hashlib.sha256(access.encode()).hexdigest())]))
        db = str(root / "fixture.db")
        env = {**os.environ, "MANTIS_OWNER_TOKEN": authority, "MANTIS_CONSOLE_ACCOUNTS_FILE": str(accounts),
               "MANTIS_LOOPFORGE_URL": "", "MANTIS_DB_DRIVER": "sqlite"}
        subprocess.run([binary, "init", "-db", db], env=env, check=True, stdout=subprocess.DEVNULL)
        with subprocess.Popen([binary, "serve", "-db", db, "-listen", "127.0.0.1:0", "-print-address"],
                              env=env, stdout=subprocess.PIPE, text=True) as server:
            try:
                url = "http://" + server.stdout.readline().strip()
                subprocess.run([binary, "project", "-url", url, "-project", "demo"],
                               env={**env, "MANTIS_TOKEN": authority}, check=True, stdout=subprocess.DEVNULL)
                work = root / "work"
                work.mkdir()
                tools = ["whoami", "create_tasks", "claim_task", "handoff", "exit_instance"]
                args = [binary, "codex-session", "exec", "--ignore-user-config", "--ignore-rules",
                        "--skip-git-repo-check", "-s", "read-only", "-c", "agents.max_depth=1",
                        "-c", "mcp_servers.mantis.enabled_tools=" + json.dumps(tools)]
                for tool in tools:
                    args.extend(["-c", f'mcp_servers.mantis.tools.{tool}.approval_mode="approve"'])
                args.append("Use whoami. Create two independent tasks in project demo in one create_tasks call. "
                            "Spawn two actual Codex subagents concurrently using fresh context, one per task. "
                            "Each must use whoami, claim_task its assigned task, sleep 30 seconds, "
                            "handoff its own lease to review and exit_instance. Verify distinct IDs. "
                            "Do not print credentials. Wait for both workers before returning.")
                subprocess.run(args, cwd=work, env={**os.environ, "MANTIS_ACCOUNT_TOKEN": access,
                               "MANTIS_HUB_URL": url}, check=True, timeout=420,
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            finally:
                server.terminate()
        with sqlite3.connect(db) as connection:
            rows = connection.execute("SELECT agent_id,parent_agent_id,session_id,owner_user_id,exited_at "
                                      "FROM session_instances ORDER BY started_at").fetchall()
            assert len(rows)==3 and len({r[2] for r in rows})==1 and all(r[3]=="test-owner" and r[4] for r in rows), rows
            parent, *children = rows
            assert parent[1] is None and all(r[1]==parent[0] for r in children)
            tasks = connection.execute("SELECT id,status,submitted_by FROM tasks").fetchall()
            assert len(tasks)==2 and all(t[1]=="review" for t in tasks) and {t[2] for t in tasks}=={r[0] for r in children}
            times=[]
            for child in children:
                events=connection.execute("SELECT kind,created FROM events WHERE actor=? ORDER BY cursor",(child[0],)).fetchall()
                claimed=next(t for k,t in events if k=="task_claimed")
                submitted=next(t for k,t in events if k=="task_handoff")
                assert any(claimed<t<submitted for k,t in events if k=="instance_heartbeat")
                assert any(t>=submitted for k,t in events if k=="instance_exited")
                times.append((claimed,submitted))
            overlap=min(t[1] for t in times)-max(t[0] for t in times)
            assert overlap>0
            print(json.dumps(dict(session=parent[2],parent=parent[0],workers=[r[0] for r in children],
                                  tasks=tasks,overlap_ms=overlap,all_exited=True),indent=2))
if __name__=="__main__":
    main()
