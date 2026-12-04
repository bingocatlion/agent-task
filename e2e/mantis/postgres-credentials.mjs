// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';

export async function verifyPostgresCredentials({ a, b, other, owner, otherOwner, request, connectEvents, fixtureSQL }) {
  const project = 'credential-lifecycle';
  await request(a, '/projects', { id: project });
  await request(other, '/projects', { id: project }, otherOwner);
  const worker = await request(a, '/agents', { project, name: 'Lifecycle operator', scope: 'write' });
  const reader = await request(a, '/agents', { project, name: 'Lifecycle observer', scope: 'read' });
  const path = '/agents/' + worker.agent_id;
  await request(a, path + '/credentials/rotate', { grace_seconds: 120, lifetime_seconds: 60 }, owner, 400);
  const expiredSoon = await request(a, path + '/credentials/rotate', { lifetime_seconds: 30 });
  assert.equal(expiredSoon.agent_id, worker.agent_id);
  assert.equal(expiredSoon.generation, 2);
  assert.ok(Math.abs(Date.parse(expiredSoon.expires_at) - Date.now() - 30_000) < 2_000);
  await request(b, '/whoami', undefined, worker.token, 401);
  await request(a, path + '/credentials/rotate', { grace_seconds: 3 }, reader.token, 403);
  await request(other, path + '/credentials/rotate', { grace_seconds: 3 }, otherOwner, 404);
  const grace = await request(b, path + '/credentials/rotate', { grace_seconds: 3, lifetime_seconds: 60 });
  assert.equal(grace.generation, 3);
  assert.ok(Math.abs(Date.parse(grace.previous_expires_at) - Date.now() - 3_000) < 2_000);
  for (const token of [expiredSoon.token, grace.token]) {
    const identity = await request(a, '/whoami', undefined, token);
    assert.equal(identity.agent_id, worker.agent_id);
    assert.equal(identity.scope, 'write');
  }
  const renewed = await request(b, path + '/credentials/renew', { lifetime_seconds: 7200 });
  assert.equal(renewed.generation, grace.generation);
  assert.equal(renewed.token_id, grace.token_id);
  assert.equal(renewed.token, undefined);
  assert.ok(Math.abs(Date.parse(renewed.expires_at) - Date.now() - 7_200_000) < 2_000);
  await request(a, path + '/credentials/renew', { lifetime_seconds: 60 }, owner, 400);
  const pause = Date.parse(grace.previous_expires_at) - Date.now() + 100;
  if (pause > 0) await delay(pause);
  await request(b, '/whoami', undefined, expiredSoon.token, 401);
  assert.equal((await request(b, '/whoami', undefined, grace.token)).agent_id, worker.agent_id);

  fixtureSQL(`ALTER TABLE mantis.project_events ADD CONSTRAINT fixture_reject_rotation
    CHECK (kind <> 'agent_credential_rotated') NOT VALID;`);
  try {
    await request(a, path + '/rotate', {}, owner, 500);
    assert.equal((await request(b, '/whoami', undefined, grace.token)).agent_id, worker.agent_id);
  } finally {
    fixtureSQL('ALTER TABLE mantis.project_events DROP CONSTRAINT fixture_reject_rotation;');
  }
  const immediate = await request(a, path + '/rotate', {}, owner);
  assert.equal(immediate.agent_id, worker.agent_id);
  assert.equal(immediate.generation, grace.generation + 1, 'audit rollback must not advance the generation');
  await request(b, '/whoami', undefined, grace.token, 401);
  const concurrent = await Promise.all([a, b].map(root =>
    request(root, path + '/credentials/rotate', { grace_seconds: 10 })));
  const ordered = concurrent.sort((left, right) => left.generation - right.generation);
  assert.equal(ordered[1].generation, ordered[0].generation + 1);
  for (const { token } of ordered) await request(b, '/whoami', undefined, token);
  await request(a, '/whoami', undefined, immediate.token, 401);
  const snapshot = await request(a, `/projects/${project}/snapshot`);
  const stream = await connectEvents(b, project, ordered[1].token, snapshot.event_cursor);
  await request(a, path, undefined, owner, 200, 'DELETE');
  assert.equal((await stream.next()).done, true, 'the revoked credential stream must close promptly');
  await request(b, path, undefined, owner, 200, 'DELETE');
  for (const { token } of ordered) await request(b, '/whoami', undefined, token, 401);
  await request(a, path + '/credentials/renew', { lifetime_seconds: 3600 }, owner, 409);
  const agents = await request(b, `/projects/${project}/agents`);
  assert.equal(agents.find(agent => agent.agent_id === worker.agent_id).state, 'disabled');
  const audit = await request(b, `/projects/${project}/audit`);
  for (const event of ['agent_credential_rotated', 'agent_credential_renewed', 'agent_revoked']) {
    assert.ok(audit.items.some(item => item.kind === event && item.actor === worker.agent_id));
  }
  assert.equal(audit.items.filter(item => item.kind === 'agent_revoked' && item.actor === worker.agent_id).length, 1);
  for (const { token } of [worker, expiredSoon, grace, immediate, ...ordered]) assert.ok(!JSON.stringify(audit).includes(token));
  assert.deepEqual(await request(other, `/projects/${project}/audit`, undefined, otherOwner), { items: [], next_cursor: 0 });
  const recovered = await request(b, path + '/rotate', {});
  assert.equal(recovered.generation, ordered[1].generation + 1);
  assert.equal((await request(a, '/whoami', undefined, recovered.token)).agent_id, worker.agent_id);
  await request(a, '/whoami', undefined, ordered[1].token, 401);
  console.log('PostgreSQL credential rotation, limited overlap, renewal, stream revocation and metadata-only audit verified.');
}
