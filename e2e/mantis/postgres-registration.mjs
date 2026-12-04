// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';

const lifetime = 24 * 60 * 60 * 1000;

export async function verifyPostgresRegistration({ a, b, other, owner, otherOwner, request, sendRequest, tool, fixtureSQL, startReaper }) {
  const project = 'registration-approval';
  const inbox = `/projects/${project}/registrations`;
  const registration = '/agents/registrations';
  await request(a, '/projects', { id: project });
  await request(a, '/projects', { id: 'registration-other-project' });
  await request(other, '/projects', { id: project }, otherOwner);
  const observer = await request(b, '/agents', { project, name: 'Registration reader', scope: 'read' });
  const invite = (approval = true) => request(a, '/agents/enrollment' + (approval ? '/approval' : ''), { project, scope: 'write' });
  const before = Date.now();
  const { code, expires_at } = await invite();
  assert.ok(Math.abs(Date.parse(expires_at) - before - lifetime) < 2000, 'approval invitation lasts one day');
  await request(a, '/agents/enroll', { code, name: 'Bypass' }, '', 401);

  const proof = randomBytes(32).toString('hex');
  const input = { code, name: 'Registration worker', proof };
  await request(other, registration, input, '', 401);
  const applications = await Promise.all([a, b].map(root => sendRequest(root, registration, input, '')));
  assert.deepEqual(applications.map(result => result.status).sort(), [200, 401]);
  const ref = await applications.find(result => result.status === 200).json();
  const id = ref.registration_id;
  assert.ok(/^a_[a-f0-9]{64}$/.test(id));
  assert.deepEqual(Object.keys(ref), ['registration_id']);
  const claim = { ...ref, proof };
  const decision = (root, key, verdict, token = owner, status = 200) =>
    request(root, inbox + '/' + key + '/decision', { decision: verdict }, token, status);
  await request(b, registration + '/claim', claim, '', 409);
  await request(b, registration + '/claim', { ...ref, proof: '0'.repeat(64) }, '', 401);
  await request(b, inbox, undefined, observer.token, 403);
  await decision(b, id, 'approve', observer.token, 403);
  await decision(other, id, 'approve', otherOwner, 404);
  await request(a, `/projects/registration-other-project/registrations/${id}/decision`, { decision: 'approve' }, owner, 404);
  await request(other, registration + '/claim', claim, '', 401);
  assert.deepEqual(await request(other, inbox, undefined, otherOwner), []);
  const pending = await request(b, inbox);
  assert.ok(pending.some(item => item.registration_id === id && item.name === input.name && item.state === 'pending'));
  assert.ok(!JSON.stringify(pending).includes(proof));
  assert.ok((await request(b, '/capabilities')).registration_approval);
  assert.ok(!(await request(b, '/capabilities', undefined, observer.token)).registration_approval);
  const approvals = await Promise.all([a, b].map(root =>
    sendRequest(root, inbox + '/' + id + '/decision', { decision: 'approve' }, owner)));
  assert.deepEqual(approvals.map(result => result.status).sort(), [200, 409]);

  // When the registration audit cannot commit, the Agent, grant and Token must all roll back.
  const beforeFailure = await request(a, `/projects/${project}/snapshot`);
  fixtureSQL(`CREATE FUNCTION mantis.reject_registration_event() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN RAISE EXCEPTION 'fixture registration audit unavailable'; END; $$;
    CREATE TRIGGER reject_registration_event BEFORE INSERT ON mantis.project_events
    FOR EACH ROW WHEN (NEW.kind='registration_claimed') EXECUTE FUNCTION mantis.reject_registration_event();`);
  try {
    await request(a, registration + '/claim', claim, '', 500);
    assert.equal((await request(b, inbox)).find(item => item.registration_id === id).state, 'approved');
    assert.ok(!(await request(b, `/projects/${project}/agents`)).some(item => item.agent_id === id));
    assert.deepEqual(await request(b, `/projects/${project}/snapshot`), beforeFailure);
  } finally {
    fixtureSQL('DROP TRIGGER reject_registration_event ON mantis.project_events; DROP FUNCTION mantis.reject_registration_event();');
  }
  const claims = await Promise.all([a, b].map(root => sendRequest(root, registration + '/claim', claim, '')));
  assert.deepEqual(claims.map(result => result.status).sort(), [200, 409]);
  const issued = await claims.find(result => result.status === 200).json();
  assert.equal(issued.agent_id, id);
  assert.equal(issued.scope, 'write');
  assert.ok(Math.abs(Date.parse(issued.expires_at) - Date.now() - 30 * lifetime) < 2000);
  assert.equal((await tool(b, issued.token, 'whoami', {})).agent_id, id);
  await request(other, '/whoami', undefined, issued.token, 401);
  const task = await request(a, '/tasks/create', { project, request_id: 'registration-task', title: 'Registered Agent task' });
  const lease = await request(b, '/tasks/claim', { project, task_id: task.id, request_id: 'registered-claim' }, issued.token);
  const annotated = await request(a, '/tasks/notes', { project, task_id: task.id,
    claim_token: lease.claim_token, lease_generation: lease.lease_generation, kind: 'decision', body: 'Registration note' }, issued.token);
  assert.ok(annotated.notes.some(item => item.kind === 'decision' && item.author === id));

  const submit = async name => {
    const next = await invite();
    const result = await request(b, registration, { code: next.code, name, proof }, '');
    assert.match(result.registration_id, /^a_[a-f0-9]{64}$/);
    return result;
  };
  const rejected = await submit('Rejected worker');
  await decision(a, rejected.registration_id, 'reject');
  await request(b, registration + '/claim', { ...rejected, proof }, '', 409);
  const expired = await submit('Expired worker');
  await decision(a, expired.registration_id, 'approve');
  fixtureSQL(`UPDATE mantis.agent_registrations SET created_at=clock_timestamp()-interval '25 hours',
    expires_at=clock_timestamp()-interval '1 second' WHERE registration_id='${expired.registration_id}'`);
  await startReaper();
  for (let attempt = 0; attempt < 20; attempt++) {
    const row = (await request(b, inbox)).find(item => item.registration_id === expired.registration_id);
    if (row.state === 'expired') break;
    assert.ok(attempt < 19, 'server expiry worker did not publish expiry');
    await delay(150);
  }
  await request(b, registration + '/claim', { ...expired, proof }, '', 409);
  const direct = await invite(false);
  await request(a, registration, { code: direct.code, name: 'Wrong route', proof }, '', 401);
  const directAgent = await request(b, '/agents/enroll', { code: direct.code, name: 'Direct worker' }, '');
  assert.equal((await request(a, '/whoami', undefined, directAgent.token)).agent_id, directAgent.agent_id);
  await request(a, '/agents/enroll', { code: direct.code, name: 'Replay' }, '', 401);
  const audit = await request(a, `/projects/${project}/audit`);
  const kinds = audit.items.map(item => item.kind);
  for (const state of ['pending', 'approved', 'claimed', 'rejected', 'expired']) {
    assert.ok(kinds.includes('registration_' + state), 'missing registration audit for ' + state);
  }
  assert.equal(audit.items.filter(item => item.actor === id && item.kind === 'registration_claimed').length, 1);
  for (const secret of [proof, code, issued.token, input.name]) assert.ok(!JSON.stringify(audit).includes(secret));
  assert.deepEqual(await request(other, `/projects/${project}/audit`, undefined, otherOwner), { items: [], next_cursor: 0 });
  console.log('PostgreSQL registration verified across Hub instances, including one-time credentials, rollback, tenant scoping and expiry.');
}
