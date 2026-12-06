import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import path from 'node:path';
import { loadApp, settle, WEB_ROOT } from '../lib/load-app.mjs';

test('execution entry and its compatibility fallback omit retired room assets', async () => {
  const [entry, fallback] = await Promise.all(
    ['execution-routing.html', 'index.html'].map(file => readFile(path.join(WEB_ROOT, file), 'utf8')),
  );
  assert.match(entry, /href="\/execution\/"/);
  assert.match(entry, /href="\/\?mantisLegacy=1"/);
  assert.match(fallback, /src="\/app\/start\.js"/);
  for (const shell of [entry, fallback]) {
    assert.doesNotMatch(shell, /\b(?:rooms\.js|workbench\.css)\b/);
  }
});

test('a group-mode run detail shows the existing collaboration copy', async (t) => {
  const app = await loadApp();
  t.after(app.close);
  const workflow = app.evaluate('structuredClone(state.data.workflows[0])');
  workflow.collaborationMode = 'group';
  workflow.version = 3;
  workflow.nodes = [
    { id: 'node-1', type: 'agent', name: 'Implement' },
    { id: 'task-1', type: 'agent', name: 'Room task', requestId: 'req-1' },
  ];
  const run = {
    ...app.evaluate('structuredClone(state.data.runs[0])'),
    status: 'succeeded',
    kind: 'sop',
    finishedAt: '2026-10-21T10:05:00Z',
    workflowSnapshot: workflow,
    nodes: { 'node-1': { status: 'succeeded', attempt: 1 } },
  };
  app.router.get('/api/runs/run-1', run);
  app.evaluate(`state.data.runs=[${JSON.stringify(run)}];state.selectedRun='run-1';state.activeRun=state.data.runs[0]`);
  app.evaluate(`switchView('runs');showRunDetail('run-1')`);
  await settle(6);
  app.evaluate('renderRunDetail(state.activeRun)');

  const detail = app.document.querySelector('#runDetail').textContent;
  assert.match(detail, /协作模式/);
  assert.match(detail, /历史协作记录/);
  assert.match(detail, /LOOP 主干已冷冻/);
  assert.match(detail, /1 步可展开/);
  assert.match(detail, /群内任务 1 个/);
  assert.match(detail, /冷冻 LOOP v3/);
  assert.doesNotMatch(app.evaluate(`document.querySelector('#runDetail .run-progress-cell span').textContent`), /执行进度/);
});
