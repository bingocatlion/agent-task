import fs from 'node:fs';
import assert from 'node:assert/strict';
import {setTimeout as delay} from 'node:timers/promises';
const [configPath,...paths]=process.argv.slice(2);
const config=JSON.parse(fs.readFileSync(configPath));
const rows=paths.flatMap(path=>{
 const report=JSON.parse(fs.readFileSync(path));
 if(report.probe?.run_id) return [{dispatch_key:report.probe.dispatch_key,run_id:report.probe.run_id}];
 return report.operations.dispatch_create.samples.filter(s=>s.run_id);
});
const pending=new Map(rows.map(row=>[row.dispatch_key,row.run_id]));
assert(pending.size===rows.length&&rows.length>0);
const deadline=Date.now()+540000;
const sample=[];
while(pending.size&&Date.now()<deadline){
 const entries=Array.from(pending);
 for(let i=0;i<entries.length;i+=12) await Promise.all(entries.slice(i,i+12).map(async ([key,id])=>{
  const u=new URL('/api/runs/by-dispatch-key/'+encodeURIComponent(key),config.observer);
  u.searchParams.set('projectId',config.project);
  const response=await fetch(u,{headers:{Authorization:'Bearer '+config.token},signal:AbortSignal.timeout(10000)}).catch(()=>null);
  if(!response?.ok) return;
  const run=await response.json();
  assert.equal(run.id,id);
  if(run.dispatchSettled!==true) return;
  assert.equal(run.workflowId,config.workflow);
  assert.equal(run.executionContext.executionRunnerId,config.runner);
  assert.equal(run.status,'succeeded',JSON.stringify({id,runStatus:run.status,nodeStatus:run.nodes?.proof?.status}));
  assert.equal(run.nodes?.proof?.status,'succeeded');
  assert(run.nodes.proof.output.includes(config.proof));
  sample.push({dispatch_key:key,run_id:id});
  pending.delete(key);
 }));
 if(pending.size) await delay(800);
}
console.log(JSON.stringify({expected:rows.length,settled_with_native_runner_proof:sample.length,remaining:pending.size,identities:sample},null,2));
if(pending.size) process.exitCode=1;
