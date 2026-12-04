// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdir, mkdtemp, readFile, readdir, rm, utimes, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

const digest = content => createHash('sha256').update(content).digest('hex');

export async function verifyRepositoryGraphs({ a, b, binary, tenant, owner, request, tool, fixtureSQL }) {
  const project = 'repository-graphs';
  await request(a, '/projects', { id: project });
  const { id } = await request(a, '/repositories', { project, remote: 'https://fixture.invalid/example/graphs.git' });
  const { token, agent_id } = await request(a, '/agents', { project, name: 'Graph reader', scope: 'read' });
  const ref = { project, repository_id: id };
  const repoPath = `/projects/${project}/repositories/${id}`;
  const branch = 'feature/refund';
  const [base, feature, older, newest] = ['a', 'b', 'c', 'd'].map(hex => hex.repeat(40));
  const profile = { indexer_version: 'fixture-1', index_config_sha256: 'f'.repeat(64) };
  const status = (root, selected) => request(root, repoPath + '/graphs/status' + (selected ? `?branch=${encodeURIComponent(selected)}` : ''), undefined, token);
  const query = (root, scope, coordinate = {}) => tool(root, token, 'query_repo_graph', { ...ref, scope, ...coordinate, symbol: 'Refund', depth: 1 });
  const sync = (root, version, head) => request(root, '/repositories/branches/sync', {
    ...ref, default_branch: 'trunk', expected_version: version, branches: [
      { name: 'trunk', commit: head }, { name: branch, commit: feature }, { name: 'review', commit: base },
    ],
  });
  const build = (root, commit, selected = '') => request(root, '/graphs/builds', {
    ...ref, ...profile, expected_commit: commit, branch: selected,
  });
  const artifact = (commit, symbol) => ({ commit, ...profile,
    coverage: { scope: '.', files: 1, languages: ['Go'], unresolved: 0, exclusions: [] },
    nodes: [
      { id: 'refund', name: 'Refund', kind: 'function', path: 'refund.go', line: 2 },
      { id: 'ledger', name: symbol, kind: 'function', path: 'refund.go', line: 3 },
    ],
    edges: [{ source: 'refund', target: 'ledger', kind: 'call' }],
  });
  const publish = (root, job, artifact, http = 200) => request(root, `${repoPath}/graphs/builds/${job.id}/publish`, {
    artifact, content_sha256: digest(JSON.stringify(artifact)),
  }, owner, http);
  const names = response => response.nodes.map(node => node.name);
  await sync(a, 0, base);
  assert.equal((await status(b)).state, 'pending');
  const firstJob = await build(a, base);
  assert.deepEqual(await build(b, base), firstJob);
  await publish(b, firstJob, artifact(feature, 'WrongRevision'), 409);
  const first = await publish(b, firstJob, artifact(base, 'CheckLedger'));
  assert.equal(first.current_for_branch, true);
  assert.deepEqual(await publish(a, firstJob, artifact(base, 'CheckLedger')), first);
  await publish(b, firstJob, artifact(base, 'ChangedArtifact'), 409);
  const directory = join(process.env.MANTIS_GRAPH_BLOB_DIR, 'repo_' + digest(`${tenant}\x00${project}\x00${id}`));
  const entries = await readdir(directory);
  assert.equal(entries.length, 1, 'same content replay does not create a second file');
  const original = join(directory, entries[0]);
  const encrypted = await readFile(original);
  assert.equal(entries[0], digest(encrypted) + '.json');
  assert.ok(!encrypted.includes(Buffer.from('CheckLedger')));
  await writeFile(original, Buffer.alloc(encrypted.length));
  await request(a, '/graphs/query', { ...ref, scope: 'default', symbol: 'Refund', depth: 1 }, token, 500);
  assert.deepEqual(await publish(b, firstJob, artifact(base, 'CheckLedger')), first);
  assert.deepEqual(names(await query(a, 'default')), ['Refund', 'CheckLedger']);
  const reused = await build(b, base, 'review');
  assert.equal(reused.snapshot_id, first.snapshot.id);
  assert.equal(reused.state, 'ready');
  assert.equal((await query(a, 'branch', { branch })).status.state, 'pending');
  assert.deepEqual(names(await query(b, 'default')), ['Refund', 'CheckLedger']);
  const featureJob = await build(b, feature, branch);
  await publish(a, featureJob, artifact(feature, 'CheckFeatureLedger'));

  await sync(a, 1, older);
  const late = await build(b, older);
  assert.equal((await status(a)).stale, true);
  assert.equal((await status(a)).remote_head, older);
  assert.equal((await tool(b, token, 'get_repo_graph_status', ref)).snapshot.commit, base);
  assert.deepEqual(names(await query(b, 'default')), ['Refund', 'CheckLedger']);
  const failed = await request(a, `${repoPath}/graphs/builds/${late.id}/fail`, { code: 'indexer_failed' });
  assert.equal(failed.state, 'failed');
  assert.equal((await status(b)).failure_code, 'indexer_failed');
  const retry = await build(a, older);
  assert.notEqual(retry.id, late.id);
  await sync(b, 2, newest);
  const nextJob = await build(a, newest);
  assert.equal((await publish(b, nextJob, artifact(newest, 'CheckPublishedLedger'))).current_for_branch, true);
  assert.equal((await publish(a, retry, artifact(older, 'CheckLateLedger'))).current_for_branch, false);
  assert.deepEqual(names(await query(a, 'default')), ['Refund', 'CheckPublishedLedger']);
  assert.deepEqual(names(await query(b, 'branch', { branch })), ['Refund', 'CheckFeatureLedger']);
  assert.deepEqual(names(await query(b, 'commit', { commit: base })), ['Refund', 'CheckLedger']);

  await request(a, '/repositories/branches/sync', { ...ref, default_branch: 'trunk', expected_version: 3,
    branches: [{ name: 'trunk', commit: newest }] });
  await request(b, repoPath + '/graphs/status?branch=' + encodeURIComponent(branch), undefined, token, 404);
  assert.deepEqual(names(await query(b, 'commit', { commit: feature })), ['Refund', 'CheckFeatureLedger']);
  await sync(b, 4, newest);
  assert.equal((await status(a, branch)).state, 'pending', 'a recreated ref has no current branch pointer');
  assert.equal((await build(a, feature, branch)).state, 'ready', 'the same commit reuses its retained snapshot');

  const policy = { ...ref, mode: 'restricted', expected_version: 0, grants: { [agent_id]: [branch] } };
  await request(a, '/repositories/ref-access', policy);
  await request(b, repoPath + '/graphs/status', undefined, token, 403);
  assert.deepEqual(names(await query(b, 'branch', { branch })), ['Refund', 'CheckFeatureLedger']);
  const hidden = await query(b, 'commit', { commit: newest });
  assert.equal(hidden.status.state, 'not_indexed');
  assert.deepEqual(names(hidden), []);
  await request(a, '/repositories/ref-access', { ...policy, expected_version: 1, grants: {} });
  assert.deepEqual(names(await query(b, 'commit', { commit: feature })), []);
  await request(a, `/projects/demo/repositories/${id}/graphs/status`, undefined, owner, 404);
  const cleanup = { project, blob_min_age_hours: 24, file_keep_versions: 1, file_max_age_hours: 1 };
  await request(a, '/knowledge/retention', cleanup, token, 403);
  const old = new Date(Date.now() - 48 * 60 * 60 * 1000);
  for (const name of await readdir(directory)) await utimes(join(directory, name), old, old);
  const orphanContent = 'Abandoned encrypted fixture';
  const orphan = digest(orphanContent) + '.json';
  const recent = digest('Recent upload') + '.json';
  const stage = '.stage-Abandoned';
  await writeFile(join(directory, orphan), orphanContent);
  await writeFile(join(directory, recent), 'Recent upload');
  await writeFile(join(directory, stage), 'Uncommitted stage');
  await writeFile(join(directory, 'notes.txt'), 'Operator note');
  await utimes(join(directory, orphan), old, old);
  await utimes(join(directory, stage), old, old);
  await utimes(join(directory, 'notes.txt'), old, old);
  const outside = join(process.env.MANTIS_GRAPH_BLOB_DIR, 'repo_' + digest('unbound-graph-directory'));
  await mkdir(outside, { mode: 0o700 });
  await writeFile(join(outside, orphan), orphanContent);
  await utimes(join(outside, orphan), old, old);

  const file = { project, machine: 'retention-fixture', logical_path: 'AGENTS.md' };
  await request(a, '/memory/files', { ...file, content: 'Expired file revision', expected_version: 0 });
  await request(b, '/memory/files', { ...file, content: 'Current file revision', expected_version: 1 });
  fixtureSQL(`UPDATE mantis.memory_entries SET created_at=statement_timestamp()-interval '2 hours'
    WHERE project_id='repository-graphs' AND scope='file' AND memory_key='retention-fixture/AGENTS.md'`);
  const cliPreview = JSON.parse(execFileSync(binary, ['prune-knowledge', '-url', a, '-project', project,
    '-file-keep-versions', '1', '-file-max-age-hours', '1'], { encoding: 'utf8', env: { ...process.env, MANTIS_TOKEN: owner } }));
  assert.deepEqual(cliPreview, { project, applied: false, file_versions: 1, graph_objects: 3 });
  assert.equal((await request(b, '/knowledge/retention', cleanup, owner)).graph_objects, 3);
  assert.equal((await tool(a, owner, 'prune_project_knowledge', cleanup)).graph_objects, 3);
  assert.ok((await readdir(directory)).includes(orphan), 'preview preserves aged orphans');
  const firstCleanup = await request(a, '/knowledge/retention', { ...cleanup, limit: 1, apply: true }, owner);
  assert.equal(firstCleanup.graph_objects, 1);
  assert.equal(firstCleanup.file_versions, 1);
  await request(a, '/memory/files/get', { ...file, version: 1 }, owner, 404);
  assert.equal((await request(b, '/memory/files/get', file, owner)).version, 2);
  const secondCleanup = await request(b, '/knowledge/retention', { ...cleanup, apply: true }, owner);
  assert.equal(secondCleanup.graph_objects, 2);
  const kept = await readdir(directory);
  assert.ok(kept.includes(recent) && kept.includes('notes.txt') && !kept.includes(stage) && !kept.includes(orphan));
  assert.equal(await readFile(join(outside, orphan), 'utf8'), orphanContent);
  for (const commit of [base, feature, older, newest]) {
    const graph = await tool(b, owner, 'query_repo_graph', { ...ref, commit, scope: 'commit', symbol: 'Refund', depth: 1 });
    assert.equal(graph.status.snapshot.commit, commit);
  }
  assert.equal((await request(b, '/knowledge/retention', cleanup, owner)).graph_objects, 0);
  console.log('PostgreSQL graph retention removed 3 aged unreferenced objects and preserved 4 readable commit snapshots.');
  console.log('PostgreSQL repository graphs passed across Hub processes, including current and historical snapshots and ref revocation.');
  return ref;
}

export async function verifyCodeGraphCLI({ a, b, binary, owner, request, tool }) {
  const project = 'repository-codegraph';
  const remote = 'git@fixture.invalid:example/codegraph.git';
  const branch = 'feature/refund';
  const directory = await mkdtemp(join(tmpdir(), 'mantis-pg-codegraph-'));
  const checkout = join(directory, 'checkout');
  const bare = join(directory, 'remote.git');
  const transport = join(directory, 'fixture-ssh');
  const source = join(checkout, 'refund.go');
  const quote = path => "'" + path.replaceAll("'", "'\\''") + "'";
  const git = (...args) => execFileSync('git', args, { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] }).trim();
  const local = (...args) => git('-C', checkout, ...args);
  const change = async symbol => {
    await writeFile(source, `package demo\n\nfunc Refund() bool { return ${symbol}() }\nfunc ${symbol}() bool { return true }\n`);
    local('add', '.');
    local('-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid', '-c', 'commit.gpgsign=false', 'commit', '-qm', symbol);
    return local('rev-parse', 'HEAD');
  };
  try {
    git('init', '-q', '--bare', '--initial-branch=trunk', bare);
    git('init', '-q', '--initial-branch=trunk', checkout);
    local('remote', 'add', 'origin', remote);
    await writeFile(transport, `#!/bin/sh\nexec git upload-pack ${quote(bare)}\n`, { mode: 0o700 });
    local('config', '--local', 'ssh.variant', 'simple');
    local('config', '--local', 'core.sshCommand', quote(transport));
    await writeFile(join(checkout, 'go.mod'), 'module example.invalid/refund\n\ngo 1.26\n');
    const base = await change('CheckLedger');
    local('switch', '-qc', branch);
    const feature = await change('CheckFeatureLedger');
    local('push', '-q', bare, 'trunk', branch);
    await request(a, '/projects', { id: project });
    const repository = await request(a, '/repositories', { project, remote });
    const reader = await request(b, '/agents', { project, name: 'CodeGraph reader', scope: 'read' });
    const ref = { project, repository_id: repository.id };
    const cli = (hub, command, ...flags) => JSON.parse(execFileSync(binary, [command, '-url', hub, '-project', project,
      '-repository', repository.id, '-dir', checkout, ...flags], { env: { ...process.env, MANTIS_TOKEN: owner },
      encoding: 'utf8', timeout: 120_000, stdio: ['ignore', 'pipe', 'pipe'] }));
    const query = (hub, scope, coordinate = {}) => tool(hub, reader.token, 'query_repo_graph', {
      ...ref, scope, ...coordinate, symbol: 'Refund', depth: 1, direction: 'outgoing', edge_kind: 'calls',
    });
    const expectCall = async (result, commit, callee) => {
      const graph = await result;
      assert.equal(graph.status.snapshot.commit, commit);
      const nodes = Object.fromEntries(graph.nodes.map(node => [node.id, node.name]));
      assert.ok(graph.edges.some(edge => nodes[edge.source] === 'Refund' && nodes[edge.target] === callee && edge.kind === 'calls'), callee);
    };
    const baseGraph = cli(a, 'sync-branches', '-index-default').graph;
    assert.equal(baseGraph.commit, base);
    assert.match(baseGraph.indexer_version, /^codegraph-/);
    assert.equal((await query(b, 'branch', { branch })).status.state, 'pending');
    await expectCall(query(b, 'default'), base, 'CheckLedger');
    assert.equal(cli(b, 'index-graph', '-branch', branch).commit, feature);
    local('switch', '-q', 'trunk');
    const next = await change('CheckPublishedLedger');
    local('push', '-q', bare, 'trunk');
    local('switch', '-q', branch);
    assert.equal(cli(b, 'sync-branches', '-index-default').graph.commit, next);
    await expectCall(query(a, 'default'), next, 'CheckPublishedLedger');
    await expectCall(query(a, 'branch', { branch }), feature, 'CheckFeatureLedger');
    await expectCall(query(b, 'commit', { commit: base }), base, 'CheckLedger');
    assert.equal(local('branch', '--show-current'), branch);
    assert.equal(local('status', '--porcelain'), '');
    console.log(`Real ${baseGraph.indexer_version} published default, development and historical graphs across PostgreSQL Hub processes.`);
    return { ref, reader: reader.token, branch, base, feature, next };
  } finally {
    await rm(directory, { recursive: true });
  }
}
