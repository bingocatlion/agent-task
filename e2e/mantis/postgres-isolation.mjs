// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import { createHash, randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { readFile, readdir, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';

const digest = content => createHash('sha256').update(content).digest('hex');
const commit = 'a'.repeat(40);
const profile = { indexer_version: 'matrix-1', index_config_sha256: 'f'.repeat(64) };
const remote = 'https://fixture.invalid/example/tenant-matrix.git';
const projectNames = ['matrix-shared', 'matrix-other'];
const guard = foreign => new RegExp(foreign.title + '|' + foreign.symbol + '|' + foreign.task.id);
const onlyOwn = (peers, value) => {
  const json = JSON.stringify(value);
  for (const foreign of peers) assert.doesNotMatch(json, guard(foreign));
};

async function verifyWeb(webDir, scopes) {
  if (!webDir) return;
  const { chromium } = await import('playwright');
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage({ locale: 'zh-CN' });
    page.setDefaultTimeout(8000);
    const connect = async token => {
      await page.getByLabel('访问 Token').fill(token);
      await page.getByRole('button', { name: '连接', exact: true }).click();
    };
    for (const [index, scope] of scopes.entries()) {
      await page.goto(scope.root + '/#/hub/tasks');
      if (index > 0 && scopes[index - 1].root !== scope.root) {
        await connect(scopes[index - 1].reader.token);
        await page.getByRole('alert').waitFor();
        assert.equal(await page.getByRole('article').count(), 0);
      }
      await connect(scope.reader.token);
      await page.getByRole('article', { name: scope.title, exact: true }).waitFor();
      onlyOwn(scopes.filter(peer => peer !== scope), await page.locator('body').innerText());
      await page.getByRole('combobox', { name: '项目' }).click();
      await page.getByRole('option', { name: scope.project, exact: true }).waitFor();
      assert.equal(await page.getByRole('option').count(), 1);
      await page.keyboard.press('Escape');
      await page.getByRole('button', { name: '退出', exact: true }).click();
      await page.getByLabel('访问 Token').waitFor();
    }
    console.log('PostgreSQL isolation Web passed across four Chromium sign-ins in one browser context, including wrong-tenant sign-in.');
  } finally {
    await browser.close();
  }
}

export async function verifyTenantIsolation({ start, tenant, request, tool, mcpCall, connectEvents, webDir }) {
  const runs = new Map();
  let outbound = 0;
  const platformToken = randomBytes(32).toString('hex');
  const platform = createServer(async (req, res) => {
    outbound++;
    const path = req.url.split('?')[0];
    const respond = (status, body) => res.writeHead(status, { 'Content-Type': 'application/json' }).end(JSON.stringify(body));
    if (req.headers.authorization !== 'Bearer ' + platformToken) return respond(401, {});
    if (req.method === 'POST' && path === '/api/runs/dispatch') {
      let body = '';
      for await (const chunk of req) body += chunk;
      const { workflowId, projectId, runnerId, dispatchKey } = JSON.parse(body);
      const run = {
        id: 'run-' + runnerId, workflowId, status: 'succeeded', dispatchSettled: true,
        executionContext: { executionRunnerId: runnerId, projectId },
        nodes: { implementation: { status: 'succeeded', output: 'Evidence for ' + runnerId } },
      };
      runs.set(dispatchKey, run);
      return respond(201, run);
    }
    const run = path.startsWith('/api/runs/by-dispatch-key/') ? runs.get(path.split('/').at(-1)) :
      [...runs.values()].find(entry => path === '/api/runs/' + entry.id);
    return run ? respond(200, run) : respond(404, { code: 'dispatch_not_found' });
  }).listen(0, '127.0.0.1');
  await once(platform, 'listening');
  const base = 'http://127.0.0.1:' + platform.address().port;
  try {
    const scopes = [];
    for (const label of ['Cedar', 'Maple']) {
      const tenantID = tenant + '-matrix-' + label.toLowerCase();
      const owner = randomBytes(32).toString('hex');
      const root = await start('matrix-' + label, tenantID, owner, undefined, undefined, webDir,
        { MANTIS_LOOPFORGE_URL: base, MANTIS_LOOPFORGE_TOKEN: platformToken });
      for (const [index, project] of projectNames.entries()) {
        const part = index === 0 ? 'Common' : 'Private';
        const title = label + part + ' isolated task';
        const symbol = label + part + 'Evidence';
        await request(root, '/projects', { id: project }, owner);
        const [reader, worker] = await Promise.all([
          request(root, '/agents', { project, name: 'Matrix reader', scope: 'read' }, owner),
          request(root, '/agents', { project, name: 'Matrix writer', scope: 'write' }, owner),
        ]);
        const { event_cursor } = await request(root, '/projects/' + project + '/snapshot', undefined, reader.token);
        const stream = await connectEvents(root, project, reader.token, event_cursor);
        let task;
        try {
          task = await request(root, '/tasks/create', { project, title, request_id: 'same-request' }, worker.token);
          const event = (await stream.next()).value;
          assert.equal(event.kind, 'task_created');
          assert.equal(event.task_id, task.id);
          assert.equal(event.cursor, event_cursor + 1);
        } finally {
          await stream.return();
        }
        await request(root, '/memory', { project, scope: 'project', key: 'matrix/evidence', body: title }, owner);
        await request(root, '/memory', { project, scope: 'project', key: 'matrix/anchor', body: symbol }, owner);
        await request(root, '/memory/search/rebuild', { project }, owner);
        await request(root, '/documents', {
          project, name: 'development.md', media_type: 'text/markdown', content: Buffer.from(title).toString('base64'),
        }, owner);
        const { id } = await request(root, '/repositories', { project, remote }, owner);
        const ref = { project, repository_id: id };
        await request(root, '/repositories/branches/sync', {
          ...ref, default_branch: 'trunk', expected_version: 0, branches: [{ name: 'trunk', commit }],
        }, owner);
        const job = await request(root, '/graphs/builds', { ...ref, ...profile, expected_commit: commit }, owner);
        const artifact = {
          ...profile, commit, coverage: { scope: '.', files: 1, languages: ['Go'], unresolved: 0, exclusions: [] },
          nodes: [
            { id: 'root', name: 'MatrixEntry', kind: 'function', path: 'matrix.go', line: 1 },
            { id: 'proof', name: symbol, kind: 'function', path: 'matrix.go', line: 2 },
          ],
          edges: [{ source: 'root', target: 'proof', kind: 'call' }],
        };
        await request(root, '/projects/' + project + '/repositories/' + id + '/graphs/builds/' + job.id + '/publish',
          { artifact, content_sha256: digest(JSON.stringify(artifact)) }, owner);
        const dir = join(process.env.MANTIS_GRAPH_BLOB_DIR, 'repo_' + digest([tenantID, project, id].join('\x00')));
        const [file] = await readdir(dir);
        const runner = symbol + '-runner';
        const binding = await request(root, '/dispatches/bindings', {
          project, base_url: base, platform_project: 'same-platform-project', workflow_id: 'same-workflow',
          runner_id: runner, enabled: true,
        }, owner);
        scopes.push({ root, project, owner, reader, worker, title, symbol, task, ref, runner, binding,
          blob: join(dir, file), eventCursor: event_cursor });
      }
    }

    assert.equal(scopes[0].ref.repository_id, scopes[2].ref.repository_id);
    assert.equal(scopes[1].ref.repository_id, scopes[3].ref.repository_id);
    assert.equal(new Set(scopes.map(scope => scope.blob)).size, 4);
    const initialOutbound = outbound;

    for (const scope of scopes) {
      const { root, project, owner, reader, worker, title, symbol, task, ref, eventCursor } = scope;
      const peers = scopes.filter(peer => peer !== scope);
      const sibling = peers.find(peer => peer.root === root);
      const other = peers.find(peer => peer.root !== root && peer.project === project);
      const projectPath = '/projects/' + project;
      const foreignPath = '/projects/' + sibling.project;
      const graph = { ...ref, scope: 'default', symbol: 'MatrixEntry', depth: 1 };
      const listing = { project, scope: 'project', key_prefix: 'matrix/', limit: 1 };
      const search = { project, text: 'isolated task' };
      const snapshot = await request(root, projectPath + '/snapshot', undefined, reader.token);
      assert.deepEqual(snapshot.tasks.map(entry => entry.id), [task.id]);
      onlyOwn(peers, snapshot);
      assert.deepEqual((await tool(root, reader.token, 'list_tasks', { project })).map(entry => entry.id), [task.id]);
      const wrongMCP = await mcpCall(root, reader.token, 'tools/call', { name: 'list_tasks', arguments: { project: sibling.project } });
      assert.equal(wrongMCP.result.isError, true);
      onlyOwn(peers, wrongMCP);
      const mismatched = await fetch(other.root + '/mcp', { method: 'POST',
        headers: { Authorization: 'Bearer ' + reader.token, Accept: 'application/json, text/event-stream', 'Content-Type': 'application/json' },
        body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'tools/list' }), signal: AbortSignal.timeout(8000) });
      assert.equal(mismatched.status, 401);

      const audit = await request(root, projectPath + '/audit?after=' + eventCursor, undefined, owner);
      assert.equal(audit.items.filter(row => row.kind === 'task_created')[0].task_id, task.id);
      onlyOwn(peers, audit);
      await request(root, projectPath + '/audit', undefined, reader.token, 403);
      await request(other.root, projectPath + '/audit', undefined, owner, 401);
      await request(root, foreignPath + '/audit', undefined, reader.token, 403);
      const replay = await connectEvents(root, project, reader.token, other.eventCursor);
      try {
        assert.equal((await replay.next()).value.task_id, task.id);
      } finally {
        await replay.return();
      }
      await request(root, foreignPath + '/events/stream?after=' + eventCursor, undefined, reader.token, 403);
      await request(other.root, projectPath + '/events/stream?after=' + eventCursor, undefined, reader.token, 401);

      const catalog = await request(root, '/memory/list', listing, reader.token);
      assert.ok(catalog.next_cursor);
      const matches = await request(root, '/memory/search', search, reader.token);
      assert.deepEqual(matches.map(row => row.body), [title]);
      assert.deepEqual(await tool(root, reader.token, 'memory_search', search), matches);
      const exported = await request(root, '/memory/export', { ...listing, limit: 2 }, reader.token);
      assert.deepEqual(new Set(exported.content.trimEnd().split('\n').map(line => JSON.parse(line).body)), new Set([title, symbol]));
      for (const path of ['/memory/search', '/memory/export']) {
        await request(root, path, { project: sibling.project }, reader.token, 403);
        await request(other.root, path, { project }, reader.token, 401);
      }
      await request(root, '/memory/list', { ...listing, project: sibling.project, cursor: catalog.next_cursor }, sibling.reader.token, 400);
      await request(other.root, '/memory/list', { ...listing, cursor: catalog.next_cursor }, other.reader.token, 400);

      const document = { project, name: 'development.md' };
      const manual = await tool(root, reader.token, 'get_document', document);
      assert.equal(Buffer.from(manual.content, 'base64').toString(), title);
      await request(root, '/documents/get', { ...document, project: sibling.project }, reader.token, 403);
      await request(other.root, '/documents/get', document, reader.token, 401);

      const names = result => result.nodes.map(node => node.name);
      assert.deepEqual(names(await tool(root, reader.token, 'query_repo_graph', graph)), ['MatrixEntry', symbol]);
      assert.deepEqual(names(await request(other.root, '/graphs/query', graph, other.reader.token)), ['MatrixEntry', other.symbol]);
      await request(root, '/graphs/query', { ...graph, project: sibling.project, repository_id: sibling.ref.repository_id }, reader.token, 403);
      await request(other.root, '/graphs/query', graph, reader.token, 401);
      await request(root, '/graphs/query', { ...graph, repository_id: sibling.ref.repository_id }, owner, 404);

      const ownCiphertext = await readFile(scope.blob);
      const peerCiphertext = await readFile(other.blob);
      assert.notDeepEqual(ownCiphertext, peerCiphertext);
      assert.equal(ownCiphertext.includes(Buffer.from(symbol)), false);
      try {
        await writeFile(scope.blob, peerCiphertext);
        const failure = await request(root, '/graphs/query', graph, reader.token, 500);
        onlyOwn(peers, failure);
      } finally {
        await writeFile(scope.blob, ownCiphertext);
      }
      assert.deepEqual(names(await request(root, '/graphs/query', graph, reader.token)), ['MatrixEntry', symbol]);

      const view = projectPath + '/tasks/' + task.id + '/dispatch';
      const target = await request(root, view, undefined, worker.token);
      assert.deepEqual((await request(root, view, undefined, reader.token)).targets, []);
      assert.deepEqual(target.targets.map(entry => [entry.id, entry.runner_id]), [[scope.binding.id, scope.runner]]);
      assert.equal(Reflect.has(target, 'dispatch'), false);
      await request(other.root, view, undefined, reader.token, 401);
      await request(other.root, view, undefined, other.reader.token, 404);
      await request(root, foreignPath + '/tasks/' + sibling.task.id + '/dispatch', undefined, reader.token, 403);
      const command = {
        project, task_id: task.id, request_id: 'same-dispatch', base_url: base,
        platform_project: scope.binding.platform_project, workflow_id: scope.binding.workflow_id,
        binding_id: scope.binding.id, binding_version: scope.binding.version,
      };
      for (const peer of [sibling, other]) {
        assert.notEqual(peer.binding.id, scope.binding.id);
        await request(root, '/dispatches/submit', { ...command, binding_id: peer.binding.id }, worker.token, 409);
      }
      await request(other.root, '/dispatches/submit', command, worker.token, 401);
      scope.dispatch = command;
    }
    assert.equal(outbound, initialOutbound, 'rejected bindings must not send Runner requests');
    await verifyWeb(webDir, scopes);
    for (const scope of scopes) {
      const submit = () => request(scope.root, '/dispatches/submit', scope.dispatch, scope.worker.token);
      let result = await submit();
      const deadline = Date.now() + 8000;
      while (result.status === 'running' && Date.now() < deadline) {
        await delay(200);
        result = await submit();
      }
      assert.equal(result.status, 'succeeded');
      assert.equal(result.run_id, 'run-' + scope.runner);
      const view = await request(scope.root, '/projects/' + scope.project + '/tasks/' + scope.task.id + '/dispatch', undefined, scope.reader.token);
      assert.equal(view.dispatch.run_id, result.run_id);
      assert.match(view.dispatch.evidence, new RegExp(scope.runner));
      const projectPath = '/projects/' + scope.project;
      const snapshot = await request(scope.root, projectPath + '/snapshot', undefined, scope.reader.token);
      assert.deepEqual(snapshot.tasks.map(({ id, status }) => [id, status]), [[scope.task.id, 'review']]);
      const history = await request(scope.root, projectPath + '/dispatches', undefined, scope.reader.token);
      assert.deepEqual(history.map(({ task_id, run_id }) => [task_id, run_id]), [[scope.task.id, result.run_id]]);
      onlyOwn(scopes.filter(peer => peer !== scope), view);
    }
    assert.equal(runs.size, 4);
    console.log('PostgreSQL isolation passed with two tenants and two same-named projects per tenant: MCP, SSE, audit, search, export, encrypted Blob and Runner binding.');
    return {
      tenants: 2, scopes: scopes.length, chromium: webDir ? 'passed' : 'skipped',
      authorized_dispatches: runs.size, rejected_dispatch_outbound: 0,
    };
  } finally {
    await new Promise(resolve => platform.close(resolve));
  }
}
