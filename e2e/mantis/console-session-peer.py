"""Run one side of the console MCP acceptance against a private fixture."""
import concurrent.futures
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import signal
import time
import uuid

class Client:
    def __init__(self, url):
        self.proc = subprocess.Popen(["./mantis-hub","stdio","-account","-url",url,"-heartbeat","2s"],stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True,
                                     env={**os.environ,"MANTIS_ACCOUNT_TOKEN":Path("account").read_text()})
        self.seq = 0
        self.pending = {}
        self.lock = threading.Lock()
        threading.Thread(target=self.read,daemon=True).start()
        self.request("initialize",{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"console-acceptance","version":"1"}})
        self.send({"method":"notifications/initialized"})
    def read(self):
        for line in self.proc.stdout:
            msg=json.loads(line)
            if "id" in msg:
                self.pending.pop(msg["id"]).set_result(msg)
    def send(self,msg):
        self.proc.stdin.write(json.dumps(dict(jsonrpc="2.0",**msg))+"\n")
        self.proc.stdin.flush()
    def request(self,method,params):
        with self.lock:
            self.seq+=1
            future=concurrent.futures.Future()
            self.pending[self.seq]=future
            self.send(dict(id=self.seq,method=method,params=params))
        return future.result(timeout=15)["result"]
    def call(self,name,**args):
        result=self.request("tools/call",dict(name=name,arguments=args))
        if result.get("isError"): raise RuntimeError(result["content"])
        return result["structuredContent"]["data"]
    def close(self):
        self.proc.terminate()
        self.proc.wait(timeout=10)

def run():
    mode,url=sys.argv[1:]
    c=Client(url)
    try:
        agent=c.call("whoami")["agent_id"]
        if mode=="first":
            created=c.call("create_tasks",project="demo",request_id="split-"+uuid.uuid4().hex,tasks=[
                dict(ref="api",title="Implement validation"),dict(ref="test",title="Verify validation"),
                dict(ref="parent",title="Deliver validation",depends_on_refs=["api","test"])])
            ids={x["ref"]:x["task"]["id"] for x in created["tasks"]}
            def execute(ref):
                claim=c.call("claim_task",project="demo",task_id=ids[ref],request_id="claim-"+ref)
                lease=dict(project="demo",task_id=ids[ref],claim_token=claim["claim_token"],lease_generation=claim["lease_generation"])
                if ref=="test":
                    c.call("handoff",**lease,to_status="review",note="Validation test specification prepared",request_id="submit-test")
                else:
                    c.call("save_snapshot",**lease,snapshot=dict(summary="Validation stub committed",next_step="Implement non-empty validation and run checks",commit=Path("revision").read_text().strip(),branch="main"),request_id="checkpoint-api")
                return lease
            with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                api,test=list(pool.map(execute,["api","test"]))
            Path("old-lease.json").write_text(json.dumps(api))
            print(json.dumps(dict(session=agent,tasks=ids,generation=api["lease_generation"])),flush=True)
            os.kill(c.proc.pid,signal.SIGSTOP)
            try:
                deadline=time.monotonic()+180
                while not Path("peer-finished").exists():
                    if time.monotonic()>deadline: raise TimeoutError("second machine")
                    time.sleep(.2)
            finally:
                os.kill(c.proc.pid,signal.SIGCONT)
            for operation,params in [
                ("save_snapshot",dict(snapshot=dict(next_step="stale"),request_id="late-snapshot")),
                ("handoff",dict(to_status="review",note="stale",request_id="late-submit"))]:
                try: c.call(operation,**api,**params)
                except RuntimeError as failure:
                    assert "LEASE_LOST" in str(failure),str(failure)
                else: raise AssertionError("stale mutation succeeded")
            final=c.call("get_task",project="demo",task_id=ids["api"])
            assert final["status"]=="review" and final["snapshot"]["next_step"]!="stale"
            assert any("Second Mac" in str(n) for n in final["notes"])
            Path("fence-result").write_text("old snapshot and handoff rejected; peer result preserved")
        else:
            fixture=json.load(sys.stdin); ids=fixture["tasks"]
            assert agent!=fixture["session"]
            claim=c.call("claim_task",project="demo",task_id=ids["api"],request_id="claim-after-interrupt")
            snapshot=claim["snapshot"]
            assert snapshot["commit"]==subprocess.check_output(["git","-C","checkout","rev-parse","HEAD"],text=True).strip()
            assert snapshot["next_step"]=="Implement non-empty validation and run checks"
            source=Path("checkout/validation.py")
            assert "NotImplementedError" in source.read_text()
            source.write_text('def valid(value):\n    return bool(value.strip())\n')
            subprocess.run([sys.executable,"-c","from validation import valid; assert valid('abc') and not valid('  ')"],cwd="checkout",check=True)
            assert claim["lease_generation"]>fixture["generation"]
            lease=dict(project="demo",task_id=ids["api"],claim_token=claim["claim_token"],lease_generation=claim["lease_generation"])
            c.call("handoff",**lease,to_status="review",note="Second Mac restored the commit and passed validation checks",request_id="submit-api")
            assert c.call("get_task",project="demo",task_id=ids["test"])["status"]=="review"
            print(json.dumps(dict(session=agent,generation=claim["lease_generation"],commit=snapshot["commit"],status="review")))
    finally:
        c.close()
if __name__=="__main__":
    run()
