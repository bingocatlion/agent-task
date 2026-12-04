// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict'
import { spawn, execFileSync, spawnSync } from 'node:child_process'
import { createHash, randomBytes } from 'node:crypto'
import { mkdirSync, mkdtempSync, readFileSync, readdirSync, renameSync, rmSync, writeFileSync } from 'node:fs'
import { connect, createServer } from 'node:net'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { createInterface } from 'node:readline'
import { setTimeout as delay } from 'node:timers/promises'
import { fileURLToPath } from 'node:url'

assert.equal(process.argv.length, 4, 'Usage: node e2e/mantis/mongodb-tls-fault.mjs <mongod> <mantis-hub>')
const [embedded, binary] = process.argv.slice(2).map(path => resolve(path))
const root = fileURLToPath(new URL('../../', import.meta.url))
const childProcesses = []
const work = mkdtempSync(join(tmpdir(), 'mantis-mongodb-tls-'))
let passed = false

async function verifyMongoWriteFreeze(first, second, boot, env, owner, fixtureAdmin) {
  const tenant = env.MANTIS_TENANT_ID
  const project = 'source-freeze'
  const operation = 'archive-cutover'
  const pendingPath = `/projects/${project}/changes/stage-plan/pending`
  const receiptPlanPath = `/projects/${project}/changes/receipt-plan`
  async function api(url, route, token, body, status = 200, method = body === undefined ? 'GET' : 'POST') {
    const response = await fetch(url + '/api/hub/v1' + route, {
      method,
      headers: {Authorization: 'Bearer ' + token, 'Content-Type': 'application/json'},
      body: body === undefined ? undefined : JSON.stringify(body),
      signal: AbortSignal.timeout(10_000),
    })
    const result = await response.json()
    assert.equal(response.status, status, route + ': ' + (result?.code ?? ''))
    return result
  }
  async function mcpTool(url, token, name, args) {
    const response = await fetch(url + '/mcp', {method: 'POST',
      headers: {Authorization: 'Bearer ' + token, 'Content-Type': 'application/json', Accept: 'application/json, text/event-stream'},
      body: JSON.stringify({jsonrpc: '2.0', id: 1, method: 'tools/call', params: {name, arguments: args}}),
      signal: AbortSignal.timeout(10_000),
    })
    assert.equal(response.status, 200, name)
    const reply = await response.json()
    assert.equal(reply.error, undefined, name)
    assert.ok(!reply.result.isError, name)
    return reply.result.structuredContent.data
  }
  const freezeArgs = (action, epoch, id = operation) => ['db-mongo-freeze', '-tenant', tenant, '-action', action,
    ...(action === 'status' ? [] : ['-epoch', String(epoch), '-operation', id])]
  const freeze = (...args) => JSON.parse(execFileSync(binary, freezeArgs(...args), {env, encoding: 'utf8', timeout: 30_000}))
  const cannotFreeze = (code, ...args) => {
    const outcome = spawnSync(binary, freezeArgs(...args), {env, encoding: 'utf8', timeout: 30_000})
    assert.equal(outcome.status, 1)
    assert.match(outcome.stderr, code)
    assert.equal(outcome.stdout, '')
  }

  await api(first, '/projects', owner, {id: project, deps_unblock_on: 'done'})
  await api(first, '/rules', owner, {slug: 'cutover-legacy-rule', body: 'Literal rule that can be migrated.'})
  await api(first, '/rule-sets', owner, {slug: 'cutover-standalone-draft', name: 'Unpublished rule set'})
  await api(first, '/openspec/import/preview', owner, {project, change: 'pending-cutover-preview',
    files: {'tasks.md': '## Work\n- [ ] 1.1 Check archive exclusions\n'}})
  const retentionReceipt = await api(first, '/knowledge/retention', owner,
    {project, apply: true, limit: 2, request_id: 'baseline-knowledge-retention'})
  assert.deepEqual(retentionReceipt, {project, applied: true, file_versions: 0, graph_objects: 0})
  const agent = await api(first, '/agents', owner, {project, name: 'Freeze Agent', scope: 'write'})
  await api(first, '/whoami', agent.token, {machine: 'freeze-agent-presence'})
  const create = {project, request_id: 'freeze-task', title: 'Drain before cutover'}
  const task = await api(first, '/tasks/create', agent.token, create)
  const batch = {project, request_id: 'freeze-batch', tasks: [{ref: 'first', title: 'First batch task'},
    {ref: 'second', title: 'Second batch task', depends_on_refs: ['first']}]}
  let batchResult, otherAgent
  let credentialFixture
  let receiptPlanInput, receiptTask
  let planDocumentInput, planDocument
  let planTasks = []
  if (process.env.MANTIS_MONGO_STAGE_POSTGRES_DSN) {
    await api(first, '/memory/files/sync', owner, {project, machine: 'fixture', logical_path: 'AGENTS.md', expected_version: 0,
      content: 'Protected file revision with a separate sync receipt', request_id: 'deferred-file-sync'})
    otherAgent = await api(first, '/agents', owner, {project, name: 'Other Fixture Agent', scope: 'write'})
    const credentials = `/agents/${otherAgent.agent_id}/credentials`
    const sibling = 'credential-receipt-scope'
    await api(first, '/projects', owner, {id: sibling, deps_unblock_on: 'review'})
    await api(first, `/agents/${otherAgent.agent_id}/project-grants/${sibling}`, owner, {scope: 'read', expected_version: 0}, 200, 'PUT')
    const issue = {project: sibling, label: 'Scoped fixture credential', channel: 'rest', lifetime_seconds: 3600, request_id: 'issue-before-freeze'}
    const issued = await api(first, credentials, owner, issue)
    const revoke = {...issue, label: 'Revoked fixture credential', request_id: 'issue-then-revoke'}
    const revoked = await api(first, credentials, owner, revoke)
    await api(first, `${credentials}/${revoked.token_id}`, owner, undefined, 200, 'DELETE')
    const rotate = {lifetime_seconds: 3600, request_id: 'rotate-before-freeze'}
    const superseded = {...rotate, request_id: 'superseded-rotation'}
    const previousPrimary = await api(first, `${credentials}/rotate`, owner, superseded)
    const rotated = await api(first, `${credentials}/rotate`, owner, rotate)
    const renew = {lifetime_seconds: 7200, request_id: 'renew-before-freeze'}
    const renewed = await api(first, `${credentials}/renew`, owner, renew)
    assert.equal(renewed.token, undefined)
    credentialFixture = {credentials, sibling, issue, issued, revoke, revoked, rotate, rotated, renew, renewed, superseded, previousPrimary}
    batchResult = await api(first, '/tasks/create-batch', agent.token, batch)
    const repo = await api(first, '/repositories', owner, {project, remote: 'https://fixture.invalid/example/mongo-cutover.git'})
    const digest = value => createHash('sha256').update(value).digest('hex')
    const head = 'e'.repeat(40)
    await api(first, '/repositories/branches/sync', owner, {project, repository_id: repo.id,
      expected_version: 0, default_branch: 'main', branches: [{name: 'main', commit: head}]})
    await api(first, '/graphs/builds', owner, {project, repository_id: repo.id, branch: 'main',
      expected_commit: head, indexer_version: 'cutover-fixture', index_config_sha256: digest('graph fixture configuration')})
    await api(first, '/agents/enrollment', owner, {project, name: 'Deferred enrollment fixture', scope: 'read'})
    const missingUpload = {project, change: 'pending-import-conflict'}
    const {stage_id} = await api(first, '/openspec/stages', owner, {bundle: {...missingUpload, files: {}},
      file_proofs: {'tasks.md': {sha256: digest('Pending checklist'), size: 17}}})
    assert.equal((await api(first, '/openspec/stages/preview', owner, {...missingUpload, stage_id}, 409)).code, 'CONFLICT')
    planTasks = await api(first, '/openspec/import', owner, {project, change: 'stage-plan', repository_id: repo.id,
      source_sha256: digest('staging checklist'), entries: [
        {key: '1.1', title: 'First task', fingerprint: digest('First task')},
        {key: '1.2', title: 'Second task', fingerprint: digest('Second task'), depends_on: ['1.1']},
      ]})
    assert.deepEqual(planTasks[1].dependencies.map(edge => edge.id), [planTasks[0].id])
    planDocumentInput = {project, change: 'stage-plan', name: 'development-guide', media_type: 'text/plain',
      content: Buffer.from('Plan development guide').toString('base64'), request_id: 'plan-guide-before-freeze'}
    planDocument = await api(first, '/documents', agent.token, planDocumentInput)
    receiptPlanInput = {project, change: 'receipt-plan', repository_id: repo.id, source_sha256: digest('Original receipt checklist'),
      entries: [{key: '1.1', title: 'Record the confirmed workspace writeback', fingerprint: digest('Record the confirmed workspace writeback')}]}
    receiptTask = (await api(first, '/openspec/import', owner, receiptPlanInput))[0]
  }
  const claim = {project, task_id: task.id, request_id: 'hold-before-freeze'}
  const held = await api(second, '/tasks/claim', agent.token, claim)
  assert.ok(held.claim_token && held.lease_generation >= 1)
  const heartbeat = {...claim, request_id: 'heartbeat-before-freeze', claim_token: held.claim_token, lease_generation: held.lease_generation}
  const checkpoint = {...heartbeat, request_id: 'checkpoint-before-freeze', snapshot: {next_step: 'Resume after the checkpoint'}}
  const nextCheckpoint = {...checkpoint, request_id: 'second-checkpoint-before-freeze',
    snapshot: {next_step: 'Review the persisted evidence', branch: 'test/resume', commit: 'abc1234'}}
  const taskDetail = `/projects/${project}/tasks/${task.id}`
  const emptyClaim = {project, request_id: 'empty-before-freeze', labels: ['no-fixture-match']}
  let originalHeartbeat, originalCheckpoint, handoff, originalHandoff, review, originalReview
  let pendingWritebacks, originalRework
  let writebackConfirm, writebackConflict, originalConfirm, originalConflict, confirmRecord, conflictRecord
  if (process.env.MANTIS_MONGO_STAGE_POSTGRES_DSN) {
    originalHeartbeat = await api(first, '/tasks/heartbeat', agent.token, heartbeat)
    originalCheckpoint = await api(first, '/tasks/snapshot', agent.token, checkpoint)
    await api(first, '/tasks/snapshot', agent.token, nextCheckpoint)
    assert.equal(await api(first, '/tasks/next', agent.token, emptyClaim), null)
    const handoffClaim = await api(first, '/tasks/claim', agent.token, {project, task_id: batchResult.tasks[0].task.id, request_id: 'claim-for-handoff'})
    handoff = {project, task_id: handoffClaim.id, request_id: 'handoff-before-freeze', claim_token: handoffClaim.claim_token,
      lease_generation: handoffClaim.lease_generation, note: 'Ready for review before migration', to_status: 'review', claim_next: true}
    originalHandoff = await api(first, '/tasks/handoff', agent.token, handoff)
    assert.ok(originalHandoff.next?.claim_token)
    await api(first, '/tasks/release', agent.token, {project, task_id: originalHandoff.next.id, claim_token: originalHandoff.next.claim_token,
      lease_generation: originalHandoff.next.lease_generation, request_id: 'drain-handoff-next', reason: 'Drain the follow-up claim'})
    review = {project, task_id: handoff.task_id, verdict: 'approve', expected_submission_revision: originalHandoff.task.submission_revision,
      review_request_id: 'review-before-freeze'}
    originalReview = await api(first, '/tasks/review', owner, review)
    async function reviewPlanTask(taskID, bearer, requestID, verdict) {
      const held = await api(first, '/tasks/claim', bearer, {project, task_id: taskID, request_id: requestID + '-claim'})
      const submitted = await api(first, '/tasks/handoff', bearer, {project, task_id: taskID, request_id: requestID + '-submit',
        claim_token: held.claim_token, lease_generation: held.lease_generation, note: 'Fixture checklist submission', to_status: 'review'})
      return api(first, '/tasks/review', owner, {project, task_id: taskID, verdict, note: 'Fixture checklist review',
        expected_submission_revision: submitted.task.submission_revision, review_request_id: requestID + '-review'})
    }
    assert.equal((await reviewPlanTask(planTasks[0].id, agent.token, 'approve-plan', 'approve')).status, 'done')
    originalRework = await reviewPlanTask(planTasks[1].id, credentialFixture.rotated.token, 'reject-plan', 'reject')
    assert.equal(originalRework.status, 'todo')
    const competingClaim = await api(first, '/tasks/claim', agent.token, {project, task_id: planTasks[1].id,
      request_id: 'rejected-task-peer-before-freeze'}, 409)
    assert.equal(competingClaim.code, 'NOT_CLAIMABLE')
    pendingWritebacks = await api(first, pendingPath, owner)
    assert.equal(pendingWritebacks.length, 1)
    assert.equal((await reviewPlanTask(receiptTask.id, agent.token, 'approve-receipt-plan', 'approve')).status, 'done')
    const receiptPending = await api(first, `${receiptPlanPath}/pending`, owner)
    assert.equal(receiptPending.length, 1)
    const source = receiptPending[0].source
    const completed = '- [x] 1.1 Record the confirmed workspace writeback\n'
    const completedPath = join(work, 'receipt-fixture-tasks.md')
    writeFileSync(completedPath, completed)
    writebackConfirm = {project, change: 'receipt-plan', repository_id: source.repository_id, source_path: source.path,
      tasks: receiptPending, confirmation_id: 'workspace-confirmed', file_sha256: createHash('sha256').update(readFileSync(completedPath)).digest('hex')}
    writebackConflict = {...writebackConfirm, confirmation_id: 'workspace-conflict',
      file_sha256: createHash('sha256').update('Edited workspace').digest('hex'),
      mismatches: [{task_id: receiptTask.id, reason: 'missing'}]}
    originalConflict = await api(first, '/openspec/conflict', owner, writebackConflict)
    originalConfirm = await api(first, '/openspec/ack', owner, writebackConfirm)
    assert.equal(originalConflict.acknowledged, 1)
    assert.equal(originalConfirm.acknowledged, 1)
    assert.deepEqual(await api(first, `${receiptPlanPath}/pending`, owner), [])
    confirmRecord = await api(first, `${receiptPlanPath}/writeback-receipts/${writebackConfirm.confirmation_id}`, owner)
    conflictRecord = await api(first, `${receiptPlanPath}/writeback-receipts/${writebackConflict.confirmation_id}`, owner)
    await api(first, '/openspec/import', owner, {...receiptPlanInput, source_sha256: createHash('sha256').update('Later checklist input').digest('hex')})
  }

  const writable = freeze('status')
  assert.equal(writable.phase, 'writable')
  cannotFreeze(/CONFLICT/, 'begin', writable.epoch)
  assert.deepEqual(freeze('status'), writable)
  const release = {project, task_id: task.id, claim_token: held.claim_token,
    lease_generation: held.lease_generation, request_id: 'drain-for-freeze', reason: 'Prepare the isolated migration test'}
  const released = await api(second, '/tasks/release', agent.token, release)
  const edit = {project, task_id: task.id, expected_version: released.version,
    request_id: 'edit-before-freeze', title: 'Current title after the original response'}
  let edited
  if (process.env.MANTIS_MONGO_STAGE_POSTGRES_DSN) {
    edited = await api(first, '/tasks/update', agent.token, edit)
  }

  const frozen = freeze('begin', writable.epoch)
  assert.equal(frozen.phase, 'frozen')
  assert.equal(frozen.operation, operation)
  assert.equal(frozen.epoch, writable.epoch + 1)
  assert.deepEqual(freeze('begin', writable.epoch), frozen)
  const restarted = await boot('audit')
  const neighbor = await boot('audit', 'mongo-neighbor')
  await api(neighbor, '/projects', owner, {id: project, deps_unblock_on: 'review'})
  assert.ok((await api(neighbor, '/projects', owner)).some(candidate => candidate.id === project))
  for (const url of [first, second, restarted]) {
    const denied = await api(url, '/tasks/create', agent.token, {...create, request_id: 'frozen-writer'}, 409)
    assert.equal(denied.code, 'STORAGE_FROZEN')
    const identity = await api(url, '/whoami', agent.token)
    assert.equal(identity.agent_id, agent.agent_id)
    const projects = await api(url, '/projects', owner)
    assert.ok(projects.some(candidate => candidate.id === project))
  }

  const backup = join(work, 'frozen-source-backup')
  const key = join(work, 'frozen-source-key.json')
  writeFileSync(key, JSON.stringify({active: 'archive', keys: {archive: randomBytes(32).toString('base64')}}), {mode: 0o600})
  execFileSync(binary, ['db-backup', '-driver', 'mongodb', '-out', backup, '-backup-key-file', key], {
    env, encoding: 'utf8', timeout: 30_000,
  })
  const preflightArgs = ['db-mongo-inspect', '-tenant', tenant, '-backup', backup, '-backup-key-file', key]
  const raw = execFileSync(binary, preflightArgs, {
    encoding: 'utf8', timeout: 30_000,
  })
  const preflight = JSON.parse(raw)
  assert.deepEqual(preflight.write_freeze, frozen)

  const cloneEnv = {...env, MANTIS_MONGODB_DATABASE: env.MANTIS_MONGODB_DATABASE + '_frozen_clone'}
  execFileSync(binary, ['db-restore', '-driver', 'mongodb', '-backup', backup, '-backup-key-file', key], {
    env: cloneEnv, encoding: 'utf8', timeout: 60_000,
  })
  const cloneCancel = spawnSync(binary, freezeArgs('cancel', frozen.epoch), {env: cloneEnv, encoding: 'utf8', timeout: 30_000})
  assert.equal(cloneCancel.status, 1, 'a restored copy of the frozen tenant must not accept the original thaw request')
  assert.match(cloneCancel.stderr, /SOURCE_MISMATCH/)
  assert.equal(cloneCancel.stdout, '')
  assert.match(frozen.source_id, /^[a-f0-9]{32}$/)
  assert.deepEqual(freeze('status'), frozen)

  await api(neighbor, '/projects', owner, {id: 'unrelated-after-frozen-backup', deps_unblock_on: 'done'})
  const liveArgs = [...preflightArgs, '-verify-live-source']
  const live = JSON.parse(execFileSync(binary, liveArgs, {env, encoding: 'utf8', timeout: 30_000}))
  assert.equal(live.phase, 'source_verified')
  assert.equal(live.manifest_sha256, preflight.manifest_sha256)
  assert.match(live.tenant_sha256, /^[a-f0-9]{64}$/)
  assert.equal(live.tenant_sha256, preflight.tenant_sha256)
  const cannotVerify = (sourceEnv, code) => {
    const outcome = spawnSync(binary, liveArgs, {env: sourceEnv, encoding: 'utf8', timeout: 30_000})
    assert.equal(outcome.status, 1)
    assert.match(outcome.stderr, code)
    assert.equal(outcome.stdout, '')
  }
  cannotVerify(cloneEnv, /SOURCE_MISMATCH/)
  cannotVerify({...env, MANTIS_OWNER_TOKEN: agent.token}, /FORBIDDEN/)
  fixtureAdmin('change-fixture-receipt')
  try {
    cannotVerify(env, /SNAPSHOT_MISMATCH/)
  } finally {
    fixtureAdmin('reset-fixture-receipt')
  }
  assert.deepEqual(JSON.parse(execFileSync(binary, liveArgs, {env, encoding: 'utf8', timeout: 30_000})), live)

  if (process.env.MANTIS_MONGO_STAGE_POSTGRES_DSN) {
    const targetEnv = {...env, MANTIS_POSTGRES_DSN: process.env.MANTIS_MONGO_STAGE_POSTGRES_DSN}
    const targetOptions = {env: targetEnv, encoding: 'utf8', timeout: 30_000}
    execFileSync(binary, ['init', '-driver', 'postgres'], targetOptions)
    const stageArgs = ['db-mongo-stage', '-tenant', tenant, '-operation', operation, '-backup', backup, '-backup-key-file', key]
    const status = () => JSON.parse(execFileSync(binary, ['db-cutover', 'target-status'], targetOptions))
    const database = new URL(targetEnv.MANTIS_POSTGRES_DSN)
    database.searchParams.delete('pool_max_conns')
    const sql = query => execFileSync('psql', [database.href, '-X', '-At', '-v', 'ON_ERROR_STOP=1', '-c', query], targetOptions).trim()
    const cannotStage = (args, code, sourceEnv = env) => {
      const outcome = spawnSync(binary, args, {...targetOptions, env: {...targetEnv, ...sourceEnv}})
      assert.equal(outcome.status, 1)
      assert.match(outcome.stderr, code)
      assert.equal(outcome.stdout, '')
    }
    assert.deepEqual(status(), {phase: 'unstaged'})
    cannotStage(stageArgs, /SOURCE_MISMATCH/, cloneEnv)
    cannotStage(stageArgs.map(value => value === operation ? 'different-operation' : value), /requested freeze operation/)
    sql(`CREATE FUNCTION mantis.fixture_block_stage_task() RETURNS trigger LANGUAGE plpgsql AS $$
          BEGIN RAISE EXCEPTION USING ERRCODE='P0461', MESSAGE='fixture staging failure after authority import'; END $$;
        CREATE TRIGGER fixture_block_stage_task BEFORE INSERT ON mantis.tasks
          FOR EACH STATEMENT EXECUTE FUNCTION mantis.fixture_block_stage_task()`)
    try {
      cannotStage(stageArgs, /copy tasks: PostgreSQL cutover operation failed \(SQLSTATE P0461\)/)
      assert.deepEqual(status(), {phase: 'unstaged'})
      assert.equal(sql('SELECT count(*) FROM mantis.tenants'), '0')
      assert.equal(sql('SELECT count(*) FROM mantis.agent_tokens'), '0')
    } finally {
      sql('DROP TRIGGER fixture_block_stage_task ON mantis.tasks; DROP FUNCTION mantis.fixture_block_stage_task()')
    }
    let oldStage
    if (process.env.MANTIS_MONGO_STAGE_PREVIOUS_HUB) {
      oldStage = JSON.parse(execFileSync(process.env.MANTIS_MONGO_STAGE_PREVIOUS_HUB, stageArgs, targetOptions))
      const upgradingWritebackReceipts = Boolean(oldStage.copied.mongo_task_credential_provenance)
      const upgradingCollaboration = !upgradingWritebackReceipts && Boolean(oldStage.copied.task_checkpoint_versions)
      const upgradingCheckpoints = !upgradingWritebackReceipts && !upgradingCollaboration && Boolean(oldStage.copied.mongo_credential_receipts)
      const upgradeBatch = upgradingWritebackReceipts ? 'mongo_writeback_receipts' : upgradingCheckpoints ? 'task_checkpoints' :
        oldStage.copied.mongo_task_receipts ? 'mongo_credential_receipts' : 'mongo_task_receipts'
      const upgradeTable = upgradingCollaboration ? 'cutover_target_stage' : upgradingCheckpoints ? 'task_checkpoints' : 'command_receipts'
      if (upgradingWritebackReceipts) assert.ok(oldStage.deferred.command_receipts >= 2)
      else if (upgradingCollaboration) {
        assert.equal(oldStage.deferred.task_writebacks, 1)
        assert.equal(oldStage.deferred['submissions.credential_provenance'], 4)
        assert.equal(oldStage.deferred['tasks.preference'], 1)
      } else if (upgradingCheckpoints) assert.equal(oldStage.deferred.task_checkpoints, 2)
      else assert.ok(oldStage.deferred.command_receipts >= 1)
      const beforeReceipts = sql('SELECT count(*) FROM mantis.command_receipts')
      const beforeHistory = sql('SELECT count(*) FROM mantis.task_checkpoint_versions')
      const beforeCollaboration = sql(`SELECT (SELECT count(*) FROM mantis.scylla_task_credential_provenance),
        (SELECT count(*) FROM mantis.tasks WHERE preferred_agent_id IS NOT NULL), (SELECT count(*) FROM mantis.writeback_outbox)`)
      const rowChecks = upgradingCollaboration ? `IF NOT EXISTS (SELECT 1 FROM mantis.scylla_task_credential_provenance WHERE kind='rework') OR
          NOT EXISTS (SELECT 1 FROM mantis.tasks WHERE preferred_agent_id IS NOT NULL) OR
          NOT EXISTS (SELECT 1 FROM mantis.writeback_outbox) THEN
            RAISE EXCEPTION USING ERRCODE='P0463', MESSAGE='fixture did not reach all three review projections'; END IF;` : ''
      sql(`CREATE FUNCTION mantis.fixture_block_stage_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN ${rowChecks} RAISE EXCEPTION USING ERRCODE='P0462', MESSAGE='fixture staging failure during projection upgrade'; END $$;
          CREATE TRIGGER fixture_block_stage_receipt BEFORE ${upgradingCollaboration ? 'UPDATE' : 'INSERT'} ON mantis.${upgradeTable}
            FOR EACH STATEMENT EXECUTE FUNCTION mantis.fixture_block_stage_receipt()`)
      try {
        const failure = upgradingCollaboration ? /PostgreSQL cutover operation failed \(SQLSTATE P0462\)/ :
          new RegExp(`copy ${upgradeBatch}: PostgreSQL cutover operation failed \\(SQLSTATE P0462\\)`)
        cannotStage(stageArgs, failure)
        assert.deepEqual(status(), oldStage)
        assert.equal(sql('SELECT count(*) FROM mantis.command_receipts'), beforeReceipts)
        assert.equal(sql('SELECT count(*) FROM mantis.task_checkpoint_versions'), beforeHistory)
        assert.equal(sql(`SELECT (SELECT count(*) FROM mantis.scylla_task_credential_provenance),
          (SELECT count(*) FROM mantis.tasks WHERE preferred_agent_id IS NOT NULL), (SELECT count(*) FROM mantis.writeback_outbox)`), beforeCollaboration)
      } finally {
        sql(`DROP TRIGGER fixture_block_stage_receipt ON mantis.${upgradeTable}; DROP FUNCTION mantis.fixture_block_stage_receipt()`)
      }
    }
    const stage = JSON.parse(execFileSync(binary, stageArgs, targetOptions))
    assert.equal(stage.phase, 'staged')
    assert.equal(stage.mongo_source.source_id, frozen.source_id)
    assert.equal(stage.mongo_source.tenant_sha256, live.tenant_sha256)
    assert.equal(stage.source_sha256, live.manifest_sha256)
    assert.equal(stage.source_operation, operation)
    assert.match(stage.target_id, /^[0-9a-f-]{36}$/)
    if (oldStage) assert.equal(oldStage.target_id, stage.target_id)
    assert.ok(preflight.task_receipts >= 8 && preflight.claim_receipts >= 4)
    assert.equal(stage.copied.mongo_task_receipts, preflight.task_receipts + preflight.claim_receipts)
    assert.equal(preflight.credential_receipts, 5)
    assert.equal(stage.copied.mongo_credential_receipts, preflight.credential_receipts)
    assert.equal(stage.copied.task_checkpoint_versions, 2)
    assert.equal(stage.copied.task_checkpoints, 1)
    assert.equal(stage.copied.mongo_task_credential_provenance, 5)
    assert.equal(stage.copied.writeback_outbox, 1)
    assert.equal(preflight.submissions, 4)
    assert.equal(preflight.rework_preferences, 1)
    assert.equal(preflight.pending_writebacks, 1)
    assert.equal(stage.deferred?.['submissions.credential_provenance'], undefined)
    assert.equal(stage.deferred?.['tasks.preference'], undefined)
    assert.equal(stage.deferred?.task_writebacks, undefined)
    assert.equal(stage.deferred?.['projects.lease_clock'], undefined)
    assert.ok(stage.copied.mongo_project_clock_floors >= 1)
    assert.equal(preflight.checkpoint_versions, 2)
    assert.equal(stage.deferred?.task_checkpoints, undefined)
    assert.equal(stage.copied.plan_previews, 1)
    assert.equal(stage.deferred?.plan_previews, undefined)
    assert.equal(stage.copied.repository_graph_builds, 1)
    assert.equal(stage.copied.plan_import_conflicts, 1)
    assert.equal(stage.deferred?.plan_import_conflicts, undefined)
    assert.equal(stage.deferred?.agent_enrollments, 1)
    assert.equal(sql(`SELECT string_agg(version::text || ':' || (payload->>'next_step'), ',' ORDER BY version)
      FROM mantis.task_checkpoint_versions`), '1:Resume after the checkpoint,2:Review the persisted evidence')
    assert.ok(stage.copied.projects >= 2 && stage.copied.tasks >= 1 && stage.copied.agent_tokens >= 2)
    assert.deepEqual(JSON.parse(execFileSync(binary, stageArgs, targetOptions)), stage)
    assert.deepEqual(status(), stage)
    cannotStage(['db-mongo-ready', ...stageArgs.slice(1), '-target-id', stage.target_id], /CUTOVER_INCOMPLETE/)
    cannotStage(['db-mongo-seal', ...stageArgs.slice(1), '-target-id', stage.target_id], /CUTOVER_INCOMPLETE/)
    assert.deepEqual(status(), stage)
    const differentBackup = join(work, 'second-frozen-source-backup')
    execFileSync(binary, ['db-backup', '-driver', 'mongodb', '-out', differentBackup, '-backup-key-file', key], {
      env, encoding: 'utf8', timeout: 30_000,
    })
    cannotStage(stageArgs.map(value => value === backup ? differentBackup : value), /different staged cutover/)
    assert.deepEqual(status(), stage)
    const target = await boot('audit', tenant, 'postgres', targetEnv)
    const confirmPath = `${receiptPlanPath}/writeback-receipts/${writebackConfirm.confirmation_id}`
    const conflictPath = `${receiptPlanPath}/writeback-receipts/${writebackConflict.confirmation_id}`
    assert.deepEqual(await api(target, confirmPath, owner), confirmRecord)
    assert.deepEqual(await api(target, conflictPath, owner), conflictRecord)
    assert.deepEqual(await api(target, '/openspec/ack', owner, writebackConfirm), originalConfirm)
    assert.deepEqual(await api(target, '/openspec/conflict', owner, writebackConflict), originalConflict)
    assert.equal(await mcpTool(target, owner, 'mark_spec_synced', writebackConfirm), originalConfirm.acknowledged)
    assert.equal((await api(target, confirmPath, agent.token, undefined, 403)).code, 'FORBIDDEN')
    assert.equal((await api(target, `${receiptPlanPath.replace('receipt-plan', 'stage-plan')}/writeback-receipts/${writebackConfirm.confirmation_id}`, owner, undefined, 404)).code, 'NOT_FOUND')
    const modified = await api(target, '/openspec/ack', owner, {...writebackConfirm, file_sha256: writebackConflict.file_sha256}, 409)
    assert.equal(modified.code, 'CONFLICT')
    const pendingSource = pendingWritebacks[0].source
    const freshConfirmation = await api(target, '/openspec/ack', owner, {...writebackConfirm, change: 'stage-plan',
      repository_id: pendingSource.repository_id, source_path: pendingSource.path, tasks: pendingWritebacks, confirmation_id: 'new-while-staged'}, 409)
    assert.equal(freshConfirmation.code, 'STORAGE_FROZEN')
    assert.deepEqual(await api(target, `${receiptPlanPath}/pending`, owner), [])
    assert.equal(stage.copied.mongo_writeback_receipts, 2)
    assert.equal(preflight.writeback_receipts, 2)
    console.log('MongoDB writeback receipts verified confirm and conflict replay, historical binding, Owner scope and staged write protection')
    assert.deepEqual(await api(target, pendingPath, owner), pendingWritebacks)
    assert.equal((await api(target, pendingPath, agent.token, undefined, 403)).code, 'FORBIDDEN')
    const sourceDigest = createHash('sha256').update(credentialFixture.rotated.token).digest('hex')
    assert.equal(sql(`SELECT count(*) FROM mantis.scylla_task_credential_provenance p
      JOIN mantis.agent_tokens a ON (a.tenant_id,a.token_id)=(p.tenant_id,p.token_id)
      JOIN mantis.tasks t ON (t.tenant_id,t.project_id,t.id)=(p.tenant_id,p.project_id,p.task_id)
      WHERE t.id='${planTasks[1].id}' AND p.submission_revision=${originalRework.submission_revision}
        AND a.token_hash='${sourceDigest}' AND t.preferred_agent_id=a.agent_id AND t.preferred_until>now()
        AND (p.kind='submission' AND p.valid_until IS NULL OR p.kind='rework' AND p.valid_until=t.preferred_until)`), '2')
    console.log('MongoDB review provenance verified original credential, rework preference and pending checklist writeback')
    assert.ok((await api(target, '/projects', owner)).some(candidate => candidate.id === project))
    assert.deepEqual(await api(target, '/tasks/create', agent.token, create), task)
    assert.deepEqual(await api(target, '/tasks/create-batch', agent.token, batch), batchResult)
    assert.deepEqual(await api(target, '/tasks/release', agent.token, release), released)
    assert.deepEqual(await api(target, '/tasks/update', agent.token, edit), edited)
    assert.deepEqual(await api(target, '/tasks/heartbeat', agent.token, heartbeat), originalHeartbeat)
    assert.deepEqual(await api(target, '/tasks/snapshot', agent.token, checkpoint), originalCheckpoint)
    const sourceDetail = await api(first, taskDetail, agent.token)
    const targetDetail = await api(target, taskDetail, agent.token)
    assert.deepEqual(targetDetail.snapshot, sourceDetail.snapshot)
    assert.equal(targetDetail.snapshot.next_step, nextCheckpoint.snapshot.next_step)
    assert.equal((await api(target, taskDetail, credentialFixture.issued.token, undefined, 403)).code, 'FORBIDDEN')
    const checkpointArgs = {project, task_id: task.id}
    const latest = await mcpTool(target, agent.token, 'get_latest_snapshot', checkpointArgs)
    assert.equal(latest.version, 2)
    assert.deepEqual(latest, await mcpTool(first, agent.token, 'get_latest_snapshot', checkpointArgs))
    const page = await mcpTool(target, agent.token, 'list_snapshots', {...checkpointArgs, limit: 1})
    assert.equal(page.items[0].version, 2)
    assert.equal(page.next_before_version, 2)
    const previous = await mcpTool(target, agent.token, 'list_snapshots', {...checkpointArgs, before_version: page.next_before_version})
    assert.deepEqual(previous.items.map(item => item.version), [1])
    assert.deepEqual(previous, await mcpTool(first, agent.token, 'list_snapshots', {...checkpointArgs, before_version: 2}))
    console.log('MongoDB checkpoint history verified complete versions, latest snapshot, project scope, and exact replay')
    assert.deepEqual(await api(target, '/tasks/review', owner, review), originalReview)
    const expiredClaim = await api(target, '/tasks/claim', agent.token, claim, 409)
    assert.equal(expiredClaim.code, 'LEASE_LOST')
    assert.equal(await api(target, '/tasks/next', agent.token, emptyClaim), null)
    const replayedHandoff = await api(target, '/tasks/handoff', agent.token, handoff)
    for (const field of ['id', 'status', 'version', 'submission_revision']) {
      assert.equal(replayedHandoff.task[field], originalHandoff.task[field])
    }
    assert.equal(replayedHandoff.next_lease_lost, true)
    assert.equal(replayedHandoff.next ?? null, null)
    const conflict = await api(target, '/tasks/create', agent.token, {...create, title: 'Changed original input'}, 409)
    assert.equal(conflict.code, 'CONFLICT')
    const otherPrincipal = await api(target, '/tasks/create', credentialFixture.rotated.token, create, 409)
    assert.equal(otherPrincipal.code, 'STORAGE_FROZEN')
    const snapshotPath = '/projects/' + project + '/snapshot'
    const stagedSnapshot = await api(target, snapshotPath, agent.token)
    const originalSnapshot = await api(first, snapshotPath, agent.token)
    assert.ok(Number.isSafeInteger(originalSnapshot.event_cursor))
    assert.equal(stagedSnapshot.event_cursor, originalSnapshot.event_cursor)
    const current = stagedSnapshot.tasks
    assert.ok(current.some(candidate => candidate.id === task.id && candidate.title === 'Current title after the original response'))
    const agentsPath = `/projects/${project}/agents`
    const sourcePresence = (await api(first, agentsPath, owner)).find(row => row.agent_id === agent.agent_id)
    const stagedPresence = (await api(target, agentsPath, owner)).find(row => row.agent_id === agent.agent_id)
    assert.ok(sourcePresence.last_heartbeat_at)
    assert.deepEqual([stagedPresence.machine, stagedPresence.model], [sourcePresence.machine, sourcePresence.model])
    assert.equal(Date.parse(stagedPresence.last_heartbeat_at), Date.parse(sourcePresence.last_heartbeat_at))
    assert.equal(stage.copied.agent_presence, preflight.agent_presence)
    assert.equal(stage.copied.plans, 2)
    assert.equal(stage.copied.plan_sources, 2)
    assert.equal(stage.copied.task_dependencies, 2)
    assert.equal(stage.copied.plan_documents, 1)
    assert.deepEqual(await api(target, '/documents/get', agent.token,
      {project, change: planDocumentInput.change, name: planDocumentInput.name}), {...planDocument, content: planDocumentInput.content})
    assert.equal((await api(target, '/memory/files/get', owner, {project, machine: 'fixture', logical_path: 'AGENTS.md'})).body,
      'Protected file revision with a separate sync receipt')
    assert.deepEqual(current.find(candidate => candidate.id === planTasks[1].id).dependencies.map(edge => edge.id), [planTasks[0].id])
    assert.deepEqual(current.find(candidate => candidate.id === batchResult.tasks[1].task.id).dependencies.map(edge => edge.id),
      [batchResult.tasks[0].task.id])
    const blocked = await api(target, '/tasks/create', agent.token, {...create, request_id: 'attempt-target-write'}, 409)
    assert.equal(blocked.code, 'STORAGE_FROZEN')
    const {credentials, sibling, issue, issued, revoke, revoked, rotate, rotated, renew, renewed, superseded, previousPrimary} = credentialFixture
    assert.deepEqual(await api(target, credentials, owner, issue), issued)
    assert.deepEqual(await api(target, `${credentials}/rotate`, owner, rotate), rotated)
    assert.deepEqual(await api(target, `${credentials}/renew`, owner, renew), renewed)
    assert.equal((await api(target, credentials, owner, {...issue, label: 'Different issuance'}, 409)).code, 'CONFLICT')
    assert.equal((await api(target, `${credentials}/rotate`, owner, {...rotate, lifetime_seconds: 4500}, 409)).code, 'CONFLICT')
    assert.equal((await api(target, `${credentials}/renew`, owner, {...renew, lifetime_seconds: 8000}, 409)).code, 'CONFLICT')
    assert.equal((await api(target, `${credentials}/rotate`, owner, superseded, 409)).code, 'CONFLICT')
    assert.equal((await api(target, credentials, owner, revoke, 409)).code, 'CONFLICT')
    assert.equal((await api(target, '/whoami', revoked.token, undefined, 401)).code, 'UNAUTHORIZED')
    assert.equal((await api(target, '/whoami', previousPrimary.token, undefined, 401)).code, 'UNAUTHORIZED')
    assert.equal((await api(target, '/whoami', otherAgent.token, undefined, 401)).code, 'UNAUTHORIZED')
    await api(target, `/projects/${sibling}/snapshot`, issued.token)
    assert.equal((await api(target, snapshotPath, issued.token, undefined, 403)).code, 'FORBIDDEN')
    assert.equal((await api(target, credentials, agent.token, issue, 403)).code, 'FORBIDDEN')
    assert.equal((await api(target, credentials, owner, {...issue, request_id: 'new-issue-on-staged-target'}, 409)).code, 'STORAGE_FROZEN')
    console.log('MongoDB to PostgreSQL verified atomic staging rollback, original credentials, OpenSpec dependency, exact replay and target write fence')
    console.log('MongoDB task receipts verified original responses, principal and fingerprint isolation, sealed claim outcomes, and staged write protection')
    console.log('MongoDB credential receipts verified Owner replay, project scope, superseded and revoked tokens, and staged write protection')
    if (process.env.MANTIS_MONGO_READY_POSTGRES_DSN) await verifyReadyTarget()
    if (process.env.MANTIS_MONGO_CLOCK_SKEW_DSN) await verifyClockSkew()
  }

  async function seedRepositoryRefCutover(source, owner, worker, ref) {
    const repository = {project: ref.project, repository_id: ref.repository_id}
    const branchRoute = '/repositories/branches/sync', policyRoute = '/repositories/ref-access'
    const repositoryRoute = `/projects/${ref.project}/repositories/${ref.repository_id}`
    const branchesPath = repositoryRoute + '/branches', policyPath = repositoryRoute + '/ref-access'
    const agentsPath = `/projects/${ref.project}/agents`
    const main = {name: 'main', commit: 'a'.repeat(40)}
    const feature = {name: 'feature/ref', commit: 'b'.repeat(40)}
    const review = {name: 'review', commit: 'c'.repeat(40)}
    const firstInventory = {...repository, expected_version: 0, default_branch: 'main', branches: [main, feature],
      request_id: 'refs-first-observation'}
    const secondInventory = {...firstInventory, expected_version: 1, branches: [review, feature, {...main, commit: 'd'.repeat(40)}],
      request_id: 'refs-current-observation'}
    const firstPolicy = {...repository, expected_version: 0, mode: 'restricted',
      grants: {[worker.agent_id]: ['main', 'feature/ref']}, request_id: 'refs-first-policy'}
    const secondPolicy = {...firstPolicy, expected_version: 1, grants: {[worker.agent_id]: ['feature/ref']},
      request_id: 'refs-current-policy'}
    const originalObservations = []
    const profile = {indexer_version: 'cutover-fixture', index_config_sha256: 'e'.repeat(64)}
    const prepare = (branch, commit) => api(source, '/graphs/builds', owner, {...repository, ...profile, branch, expected_commit: commit})
    const publication = (job, name, requestId) => {
      const artifact = {commit: job.commit, ...profile, coverage: {scope: '.', files: 1, languages: ['Go'], unresolved: 0, exclusions: []},
        nodes: [{id: 'entry', name: 'Entry', kind: 'function', path: 'graph.go', line: 1},
          {id: 'callee', name, kind: 'function', path: 'graph.go', line: 2}],
        edges: [{source: 'entry', target: 'callee', kind: 'call'}]}
      return {path: repositoryRoute + '/graphs/builds/' + job.id + '/publish',
        input: {artifact, content_sha256: createHash('sha256').update(JSON.stringify(artifact)).digest('hex'), request_id: requestId}}
    }
    const publish = async (branch, commit, name, requestId) => {
      const operation = publication(await prepare(branch, commit), name, requestId)
      return {...operation, result: await api(source, operation.path, owner, operation.input)}
    }
    originalObservations.push(await api(source, branchRoute, owner, firstInventory))
    const historicalGraph = await publish(main.name, main.commit, 'Historical', 'graph-historical')
    const featureGraph = await publish(feature.name, feature.commit, 'Feature', 'graph-feature')
    originalObservations.push(await api(source, branchRoute, owner, secondInventory))
    const currentGraph = await publish(main.name, 'd'.repeat(40), 'Baseline', 'graph-baseline')
    const pendingBuild = await prepare(review.name, review.commit)
    assert.equal(pendingBuild.state, 'building')
    const pendingGraph = publication(pendingBuild, 'Review', 'graph-review-after-cutover')
    const originalPolicies = []
    for (const input of [firstPolicy, secondPolicy]) originalPolicies.push(await api(source, policyRoute, owner, input))
    const workerInventory = await api(source, branchesPath, worker.token)
    assert.deepEqual(workerInventory.branches, [feature])
    assert.equal(workerInventory.default_branch, '')
    await api(source, '/whoami', worker.token, {machine: 'ready-ref-source', model: 'ready-model'})
    const presence = (await api(source, agentsPath, owner)).find(row => row.agent_id === worker.agent_id)
    assert.deepEqual([presence.machine, presence.model, presence.last_heartbeat_at, presence.state],
      ['ready-ref-source', 'ready-model', undefined, 'offline'])
    return {branchRoute, policyRoute, branchesPath, policyPath, agentsPath, presence, firstInventory, secondInventory,
      firstPolicy, secondPolicy, originalObservations, originalPolicies, workerInventory, review, repository,
      graphStatus: repositoryRoute + '/graphs/status', historicalGraph, featureGraph, currentGraph, pendingGraph}
  }

  async function queryCutoverGraph(target, token, refs, scope, coordinate = {}, status = 200) {
    return await api(target, '/graphs/query', token, {...refs.repository, scope, symbol: 'Entry', depth: 1, ...coordinate}, status)
  }

  async function verifyGraphCutover(target, owner, worker, refs) {
    const projectSnapshot = `/projects/${refs.repository.project}/snapshot`
    const cursor = (await api(target, projectSnapshot, owner)).event_cursor
    for (const {path, input, result} of [refs.historicalGraph, refs.featureGraph, refs.currentGraph]) {
      assert.deepEqual(await api(target, path, owner, input), result)
    }
    assert.equal((await api(target, projectSnapshot, owner)).event_cursor, cursor)
    assert.deepEqual((await queryCutoverGraph(target, owner, refs, 'default')).nodes.map(node => node.name), ['Entry', 'Baseline'])
    assert.deepEqual((await queryCutoverGraph(target, worker.token, refs, 'branch', {branch: 'feature/ref'})).nodes.map(node => node.name), ['Entry', 'Feature'])
    const historical = {commit: refs.historicalGraph.result.snapshot.commit}
    assert.deepEqual((await queryCutoverGraph(target, owner, refs, 'commit', historical)).nodes.map(node => node.name), ['Entry', 'Historical'])
    assert.equal((await queryCutoverGraph(target, worker.token, refs, 'commit', historical)).status.state, 'not_indexed')
    assert.equal((await queryCutoverGraph(target, worker.token, refs, 'default', {}, 403)).code, 'FORBIDDEN')
    assert.equal((await api(target, refs.graphStatus + '?branch=review', owner)).state, 'building')
  }

  async function verifyRepositoryRefCutover(target, owner, worker, retired, refs) {
    const {project} = refs.firstInventory
    assert.deepEqual(await api(target, refs.branchesPath, owner), refs.originalObservations[1])
    assert.deepEqual(await api(target, refs.branchesPath, worker.token), refs.workerInventory)
    assert.deepEqual(await api(target, refs.policyPath, owner), refs.originalPolicies[1])
    assert.equal((await api(target, refs.policyPath, worker.token, undefined, 403)).code, 'FORBIDDEN')
    assert.equal((await api(target, refs.branchesPath, retired, undefined, 401)).code, 'UNAUTHORIZED')
    const presence = (await api(target, refs.agentsPath, owner)).find(row => row.agent_id === worker.agent_id)
    assert.deepEqual([presence.machine, presence.model, presence.last_heartbeat_at, presence.state],
      [refs.presence.machine, refs.presence.model, refs.presence.last_heartbeat_at, refs.presence.state])
    const cursor = (await api(target, `/projects/${project}/snapshot`, owner)).event_cursor
    assert.deepEqual(await api(target, refs.branchRoute, owner, refs.firstInventory), refs.originalObservations[0])
    assert.deepEqual(await api(target, refs.branchRoute, owner, refs.secondInventory), refs.originalObservations[1])
    assert.deepEqual(await api(target, refs.policyRoute, owner, refs.firstPolicy), refs.originalPolicies[0])
    assert.deepEqual(await api(target, refs.policyRoute, owner, refs.secondPolicy), refs.originalPolicies[1])
    assert.equal((await api(target, refs.branchRoute, owner, {...refs.firstInventory, expected_version: 2}, 409)).code, 'CONFLICT')
    assert.equal((await api(target, refs.policyRoute, owner, {...refs.firstPolicy, expected_version: 2}, 409)).code, 'CONFLICT')
    assert.equal((await api(target, refs.policyRoute, worker.token, refs.firstPolicy, 403)).code, 'FORBIDDEN')
    assert.equal((await api(target, `/projects/${project}/snapshot`, owner)).event_cursor, cursor)
    assert.deepEqual(await api(target, refs.branchesPath, worker.token), refs.workerInventory)
    const advanced = await api(target, refs.branchRoute, owner,
      {...refs.secondInventory, expected_version: 2, request_id: 'refs-observed-after-cutover'})
    assert.equal(advanced.version, 3)
    const latestPolicy = await api(target, refs.policyRoute, owner, {...refs.secondPolicy, expected_version: 2,
      grants: {[worker.agent_id]: ['review']}, request_id: 'refs-policy-after-cutover'})
    assert.equal(latestPolicy.version, 3)
    const workerInventory = await api(target, refs.branchesPath, worker.token)
    assert.equal(workerInventory.default_branch, '')
    assert.deepEqual(workerInventory.branches, [refs.review])
    return {latestPolicy, workerInventory}
  }

  async function seedModernRuleCutover(source, owner, worker, follower, project, followingProject) {
    const ruleSet = 'migrated-rule-catalog'
    const pinnedRepo = await api(source, '/repositories', owner, {project, remote: 'https://fixture.invalid/example/pin.git'})
    const followRepo = await api(source, '/repositories', owner, {project: followingProject, remote: 'https://fixture.invalid/example/follow.git'})
    const pinned = {project, repository_id: pinnedRepo.id, target: 'codex'}
    const following = {project: followingProject, repository_id: followRepo.id, target: 'codex'}
    await api(source, '/rule-sets', owner, {slug: ruleSet, name: 'Migrated policy', default_vars: {procedure: 'check'}})
    await api(source, '/rule-sets', owner, {slug: 'unpublished-migration-draft', name: 'No publication yet'})
    const draftRoute = `/rule-sets/${ruleSet}?draft=true`
    const file = {rule_set: ruleSet, logical_path: 'policy.md', expected_version: 0, body: 'First release uses {{ procedure }}.'}
    await api(source, '/rule-sets/files', owner, file, 200, 'PUT')
    const firstInput = {rule_set: ruleSet, expected_release: 0, request_id: 'publish-first-before-cutover',
      expected_draft_digest: (await api(source, draftRoute, owner)).draft_digest}
    const first = await api(source, '/rule-sets/releases', owner, firstInput)
    const grant = {project, agent_id: worker.agent_id, resource: 'rule_set', resource_id: ruleSet,
      action: 'edit_draft', channel: 'rest', enabled: true, expected_version: 0}
    const overrideGrant = {...grant, resource: 'project_rules', resource_id: project, action: 'edit_override'}
    await api(source, '/rule-grants', owner, grant, 200, 'PUT')
    await api(source, '/rule-grants', owner, {...grant, channel: 'mcp', enabled: false}, 200, 'PUT')
    await api(source, '/rule-grants', owner, overrideGrant, 200, 'PUT')
    const edited = await api(source, '/rule-sets/files', worker.token,
      {...file, expected_version: 1, body: 'Second release uses {{ procedure }}.'}, 200, 'PUT')
    assert.equal(edited.author, worker.agent_id)
    await api(source, '/rule-sets/files', owner, {...file, logical_path: 'restricted.md', target: 'cursor',
      applies_to_labels: ['security'], body: 'Cursor security rule.'}, 200, 'PUT')
    const secondInput = {rule_set: ruleSet, expected_release: 1, request_id: 'publish-second-before-cutover',
      notes: 'Historical release', default_vars: {procedure: 'approval'}}
    const second = await api(source, '/rule-sets/releases', owner, secondInput)
    assert.equal(second.release, 2)
    await api(source, '/rule-sets/files', worker.token,
      {...file, expected_version: 2, body: 'Unpublished draft version.'}, 200, 'PUT')
    await api(source, '/rule-sets/bindings', owner, {project, repository_id: pinnedRepo.id,
      rule_set: ruleSet, pinned_release: 1, priority: -9}, 200, 'PUT')
    await api(source, '/rule-sets/bindings', owner, {project: followingProject, repository_id: followRepo.id,
      rule_set: ruleSet, priority: 12}, 200, 'PUT')
    const override = {project, repository_id: pinnedRepo.id, logical_path: 'local.md', target: 'codex',
      merge_mode: 'append', body: 'Apply the repository override.', expected_version: 0}
    const writtenOverride = await api(source, '/rule-overrides', worker.token, override, 200, 'PUT')
    const overrideQuery = {project, repository_id: pinnedRepo.id, logical_path: override.logical_path, target: override.target}
    const originalOverride = await api(source, '/rule-overrides/get', worker.token, overrideQuery)
    assert.equal(originalOverride.expected_version, writtenOverride.version)
    const pinnedSource = await api(source, '/rules/resolve', worker.token, pinned)
    const followingSource = await api(source, '/rules/resolve', follower, following)
    assert.match(pinnedSource.content, /First release uses check/)
    assert.match(pinnedSource.content, /Apply the repository override/)
    assert.match(followingSource.content, /Second release uses approval/)
    const workspace = {...pinned, machine: 'cutover-rules', workspace_id: 'a'.repeat(64)}
    const state = await api(source, '/rules/workspaces/status', worker.token, workspace)
    const reports = [0, 1].map(expected_revision => ({...workspace, expected_revision,
      manifest_digest: state.current_digest, request_id: `rules-before-cutover-${expected_revision}`}))
    const receipts = []
    for (const report of reports) receipts.push(await api(source, '/rules/workspaces/sync', worker.token, report))
    const grantsPath = `/projects/${project}/agents/${worker.agent_id}/rule-grants`
    const grants = await api(source, grantsPath, owner)
    const draft = await api(source, draftRoute, owner)
    const releaseDetails = await api(source, `/rule-sets/${ruleSet}?release=2`, owner)
    return {ruleSet, draftRoute, file, firstInput, first, secondInput, second, releaseDetails, pinned, pinnedSource,
      following, followingSource, overrideQuery, originalOverride, workspace, reports, receipts, grantsPath, grants, draft}
  }

  async function verifyModernRuleCutover(target, rules, owner, worker, follower) {
    assert.deepEqual(await api(target, rules.draftRoute, owner), rules.draft)
    assert.deepEqual(await api(target, `/rule-sets/${rules.ruleSet}?release=2`, owner), rules.releaseDetails)
    assert.deepEqual(await api(target, '/rule-sets/releases', owner, rules.firstInput), rules.first)
    assert.deepEqual(await api(target, '/rule-sets/releases', owner, rules.secondInput), rules.second)
    assert.equal((await api(target, '/rule-sets/releases', owner, {...rules.secondInput, notes: 'Different retry'}, 409)).code, 'CONFLICT')
    const effectivePinned = await api(target, '/rules/resolve', worker, rules.pinned)
    const effectiveFollowing = await api(target, '/rules/resolve', follower, rules.following)
    // The fixture publishes a new unrelated legacy rule on the following project before these checks.
    assert.deepEqual(effectivePinned, rules.pinnedSource)
    assert.deepEqual(effectiveFollowing.blocks, rules.followingSource.blocks)
    assert.match(effectiveFollowing.content, /Second release uses approval/)
    assert.equal((await api(target, '/rules/resolve', follower, rules.pinned, 403)).code, 'FORBIDDEN')
    const {project} = rules.overrideQuery
    assert.deepEqual(await api(target, '/rule-overrides/get', worker, rules.overrideQuery), rules.originalOverride)
    const grants = await api(target, rules.grantsPath, owner)
    const ordered = values => values.toSorted((a, b) => JSON.stringify(a).localeCompare(JSON.stringify(b)))
    assert.deepEqual(ordered(grants), ordered(rules.grants))
    const snapshot = await api(target, `/projects/${project}/snapshot`, owner)
    for (const [i, report] of rules.reports.entries()) {
      assert.deepEqual(await api(target, '/rules/workspaces/sync', worker, report), rules.receipts[i])
    }
    assert.equal((await api(target, '/rules/workspaces/sync', worker,
      {...rules.reports[0], expected_revision: 1}, 409)).code, 'CONFLICT')
    assert.equal((await api(target, `/projects/${project}/snapshot`, owner)).event_cursor, snapshot.event_cursor)
    const status = await api(target, '/rules/workspaces/status', worker, rules.workspace)
    assert.equal(status.state, 'current')
    assert.deepEqual(status.receipt, rules.receipts[1])
    const draft = await api(target, '/rule-sets/files', worker,
      {...rules.file, expected_version: 3, body: 'Third release uses {{ procedure }}.'}, 200, 'PUT')
    assert.equal(draft.version, 4)
    const release = await api(target, '/rule-sets/releases', owner,
      {rule_set: rules.ruleSet, expected_release: 2, request_id: 'publish-after-cutover'})
    assert.equal(release.release, 3)
    assert.deepEqual(await api(target, '/rules/resolve', worker, rules.pinned), effectivePinned)
    assert.deepEqual(await api(target, '/rules/workspaces/status', worker, rules.workspace), status)
    const following = await api(target, '/rules/resolve', follower, rules.following)
    assert.match(following.content, /Third release uses approval/)
    return {following, status}
  }

  async function seedPlanCutover(source, owner, project) {
    const applyInput = (change, preview) => ({project, change, import_id: preview.import_id,
      manifest_sha256: preview.manifest_sha256, expected_plan_version: preview.expected_plan_version})
    const proof = content => ({size: Buffer.byteLength(content), sha256: createHash('sha256').update(content).digest('hex')})
    async function stage(change, files, uploaded) {
      const bundle = {project, change, files: {}}
      const input = {bundle, file_proofs: Object.fromEntries(Object.entries(files).map(([path, content]) => [path, proof(content)]))}
      const {stage_id} = await api(source, '/openspec/stages', owner, input)
      const ref = {project, change, stage_id}
      const file = path => ({...ref, path, content_base64: Buffer.from(files[path]).toString('base64')})
      for (const path of uploaded) await api(source, '/openspec/stages/files', owner, file(path))
      return {ref, input, file}
    }
    const publishedChange = 'published-cutover-plan'
    const completed = await stage(publishedChange, {'tasks.md': '# Plan\n- [ ] 1.1 Preserve the original publication\n'}, ['tasks.md'])
    const completedView = await api(source, '/openspec/stages/preview', owner, completed.ref)
    const originalApply = applyInput(publishedChange, completedView)
    const publication = await api(source, '/openspec/import/apply', owner, originalApply)
    const partial = await stage('staged-cutover-plan', {
      'tasks.md': '# Plan\n- [ ] 1.1 Resume the original upload\n',
      'design.md': '# Retain the manifest and completed parts\n',
    }, ['tasks.md'])
    const draft = {project, change: 'preview-cutover-plan',
      files: {'tasks.md': '# Plan\n- [ ] 1.1 Apply the frozen preview\n'}}
    const draftView = await api(source, '/openspec/import/preview', owner, draft)
    return {completed, completedView, originalApply, publication, partial, draft, draftView, applyInput}
  }

  async function seedPlanConflictCutover(source, owner, project, openSpec) {
    const pendingPath = `/projects/${project}/changes/${openSpec.partial.ref.change}/import-conflicts`
    const reviewedPath = `/projects/${project}/changes/${openSpec.originalApply.change}/import-conflicts`
    const apply = '/openspec/import/apply', review = '/openspec/import/conflicts/review'
    const badApply = {...openSpec.originalApply, manifest_sha256: '0'.repeat(64)}
    assert.equal((await api(source, '/openspec/stages/preview', owner, openSpec.partial.ref, 409)).code, 'CONFLICT')
    const [pending] = await api(source, pendingPath, owner)
    assert.equal(pending.source_id, openSpec.partial.ref.stage_id)
    assert.equal((await api(source, apply, owner, badApply, 409)).code, 'CONFLICT')
    const [reviewed] = await api(source, reviewedPath, owner)
    assert.equal(reviewed.source_id, openSpec.originalApply.import_id)
    const reviewInput = {project, change: openSpec.originalApply.change, id: reviewed.id}
    await api(source, review, owner, reviewInput)
    assert.deepEqual(await api(source, reviewedPath, owner), [])
    const audit = JSON.parse(fixtureAdmin('read-fixture-conflict-review'))
    assert.equal(audit.reviewed_by, 'owner')
    assert.ok(Date.parse(audit.reviewed_at) >= Date.parse(reviewed.last_seen))
    return {pendingPath, reviewedPath, apply, review, badApply, reviewInput, pending, reviewed, audit}
  }

  async function verifyReadyTarget() {
    const readyTenant = 'ready-check-team', readyProject = 'ready-project', readyOperation = 'ready-operation'
    const owner = randomBytes(24).toString('hex')
    const targetKey = join(work, 'ready-postgres-content-keys.json')
    writeFileSync(targetKey, JSON.stringify({active: 'destination', keys: {destination: randomBytes(32).toString('base64')}}), {mode: 0o600})
    function graphStore(name) {
      const directory = join(work, name)
      mkdirSync(directory, {mode: 0o700})
      return directory
    }
    const sourceEnv = {...env, MANTIS_TENANT_ID: readyTenant, MANTIS_OWNER_TOKEN: owner}
    const readyEnv = {...sourceEnv, MANTIS_CONTENT_KEY_FILE: targetKey, MANTIS_POSTGRES_DSN: process.env.MANTIS_MONGO_READY_POSTGRES_DSN,
      MANTIS_GRAPH_BLOB_DIR: graphStore('ready-postgres-graphs')}
    const source = await boot('audit', readyTenant, 'mongodb', sourceEnv)
    await api(source, '/projects', owner, {id: readyProject, deps_unblock_on: 'done'})
    const worker = await api(source, '/agents', owner, {project: readyProject, name: 'Existing migration worker', scope: 'write'})
    const reviewProject = 'migrated-review-scope'
    await api(source, '/projects', owner, {id: reviewProject})
    const grantPath = `/agents/${worker.agent_id}/project-grants/${reviewProject}`
    const credentialPath = `/agents/${worker.agent_id}/credentials`
    const grant = await api(source, grantPath, owner, {scope: 'read', expected_version: 0}, 200, 'PUT')
    const issue = {project: reviewProject, channel: 'rest', lifetime_seconds: 3600, label: 'Review credential'}
    const retired = await api(source, credentialPath, owner, {...issue, request_id: 'review-old-token'})
    const disabled = await api(source, grantPath, owner, {expected_version: grant.version}, 200, 'DELETE')
    await api(source, grantPath, owner, {scope: 'read', expected_version: disabled.version}, 200, 'PUT')
    const current = await api(source, credentialPath, owner, {...issue, request_id: 'review-current-token'})
    const ruleSlug = 'legacy-handover-checks', appendixSlug = 'legacy-appendix'
    const fixedRule = await api(source, '/rules', owner, {slug: ruleSlug, body: 'Original checks.\u0000Keep the delimiter.'})
    const latestRule = await api(source, '/rules', owner, {slug: ruleSlug, body: 'Updated checks.'})
    const appendix = await api(source, '/rules', owner, {slug: appendixSlug, body: 'Append the handoff checklist.'})
    await api(source, '/rules/bind', owner, {project: readyProject, slug: ruleSlug, version: fixedRule.version, priority: -20})
    await api(source, '/rules/bind', owner, {project: readyProject, slug: appendixSlug, priority: 2 ** 35})
    await api(source, '/rules/bind', owner, {project: reviewProject, slug: ruleSlug})
    const pinnedRules = {project: readyProject, target: 'codex'}
    const followingRules = {project: reviewProject, target: 'codex'}
    const originalPinnedRules = await api(source, '/rules/resolve', worker.token, pinnedRules)
    const originalFollowingRules = await api(source, '/rules/resolve', current.token, followingRules)
    assert.deepEqual(originalPinnedRules.rules, [fixedRule, appendix])
    assert.deepEqual(originalFollowingRules.rules, [latestRule])
    const modern = await seedModernRuleCutover(source, owner, worker, current.token, readyProject, reviewProject)
    const refs = await seedRepositoryRefCutover(source, owner, worker, modern.pinned)
    const args = {project: readyProject, request_id: 'readiness-task', title: 'Ready target preserves original title'}
    const task = await api(source, '/tasks/create', owner, args)
    const draft = {project: readyProject, name: 'migration-notes', media_type: 'text/plain',
      content: Buffer.from('First protected notes').toString('base64'), request_id: 'migration-1'}
    const firstDoc = await api(source, '/documents', worker.token, draft)
    const latestDraft = {...draft, content: Buffer.from('Other protected notes').toString('base64'), request_id: 'migration-2'}
    const latestDoc = await api(source, '/documents', worker.token, latestDraft)
    const taskDoc = await api(source, '/documents', owner, {...draft, task_id: task.id, request_id: 'migration-task-doc'})
    assert.deepEqual([firstDoc.version, latestDoc.version, taskDoc.version], [1, 2, 1])
    const openSpec = await seedPlanCutover(source, owner, readyProject)
    const planConflicts = await seedPlanConflictCutover(source, owner, readyProject, openSpec)
    const memoryRef = {project: readyProject, scope: 'project', key: 'cutover/repair-guide'}
    const firstMemory = {...memoryRef, body: 'Retired original guidance', request_id: 'memory-before-first', expected_version: 0}
    await api(source, '/memory', worker.token, firstMemory)
    await api(source, '/memory', worker.token, {...firstMemory, body: 'Retired second guidance', request_id: 'memory-before-second', expected_version: 1})
    const removeMemory = {...memoryRef, request_id: 'memory-before-delete', expected_version: 2}
    const originalDeletion = await api(source, '/memory/delete', worker.token, removeMemory)
    const currentMemory = {...memoryRef, body: 'Active migration guidance', request_id: 'memory-before-current', expected_version: 2}
    const originalMemory = await api(source, '/memory', worker.token, currentMemory)
    const privateMemory = {project: readyProject, scope: 'agent', key: 'cutover/private',
      body: 'Private migration guidance', request_id: 'memory-private-before', expected_version: 0}
    const originalPrivate = await api(source, '/memory', worker.token, privateMemory)
    const taskMemory = {project: readyProject, scope: 'task', task_id: task.id, key: 'cutover/task',
      body: 'Task migration guidance', request_id: 'memory-task-before', expected_version: 0}
    const originalTaskMemory = await api(source, '/memory', owner, taskMemory)
    const otherMemory = {project: reviewProject, scope: 'project', key: 'cutover/only-memory',
      body: 'Separate project guidance', request_id: 'memory-other-before', expected_version: 0}
    const originalOtherMemory = await api(source, '/memory', owner, otherMemory)
    const syncedFile = {project: readyProject, machine: 'transfer', logical_path: 'AGENTS.md'}
    const firstFileEdit = {...syncedFile, content: 'Workspace guide first version', expected_version: 0, request_id: 'file-transfer-first'}
    const originalSync = await api(source, '/memory/files/sync', owner, firstFileEdit)
    await api(source, '/memory/files/sync', owner, {...firstFileEdit, content: 'Workspace guide second version', expected_version: 1, request_id: 'file-transfer-second'})
    const staleFileEdit = {...firstFileEdit, content: 'First offline candidate', expected_version: 1, request_id: 'file-transfer-stale'}
    const originalConflict = await api(source, '/memory/files/sync', owner, staleFileEdit)
    const reviewFileEdit = {project: readyProject, conflict_id: originalConflict.conflict_id, expected_version: 2, resolution: 'incoming', request_id: 'file-transfer-review'}
    const originalFileReview = await api(source, '/memory/files/conflicts/resolve', owner, reviewFileEdit)
    const pendingEdit = {...staleFileEdit, content: 'Second offline candidate', expected_version: 2, request_id: 'file-transfer-pending'}
    const pendingConflict = await api(source, '/memory/files/sync', owner, pendingEdit)
    const pinnedFile = {project: readyProject, machine: 'transfer', logical_path: 'CLAUDE.md'}
    await api(source, '/memory/files', owner, {...pinnedFile, content: 'Pinned guide', expected_version: 0})
    await api(source, '/memory/files', owner, {...pinnedFile, content: 'Latest guide', expected_version: 1})
    await api(source, '/memory/files/pin', owner, {...pinnedFile, version: 1, pinned: true})
    const reapedFile = {project: readyProject, machine: 'transfer', logical_path: 'memory/retention-fixture.md'}
    await api(source, '/memory/files', owner, {...reapedFile, content: 'Source version eligible for retention', expected_version: 0})
    await api(source, '/memory/files', owner, {...reapedFile, content: 'Source version kept by retention', expected_version: 1})
    fixtureAdmin('age-fixture-retention-file')
    const firstRetention = {project: readyProject, apply: true, file_keep_versions: 1, file_max_age_hours: 1, limit: 2,
      request_id: 'retain-original-file-versions'}
    const originalRetention = await api(source, '/knowledge/retention', owner, firstRetention)
    assert.deepEqual(originalRetention, {project: readyProject, applied: true, file_versions: 1, graph_objects: 0})
    assert.equal((await api(source, '/memory/files/get', owner, {...reapedFile, version: 1}, 404)).code, 'NOT_FOUND')
    assert.equal(originalDeletion.deleted_through_version, 2)
    assert.equal(originalMemory.version, 3)
    const options = {env: readyEnv, encoding: 'utf8', timeout: 30_000}
    const run = args => JSON.parse(execFileSync(binary, args, options))
    const dsn = new URL(readyEnv.MANTIS_POSTGRES_DSN)
    dsn.searchParams.delete('pool_max_conns')
    const sql = text => execFileSync('psql', [dsn.href, '-X', '-At', '-v', 'ON_ERROR_STOP=1', '-c', text], options).trim()
    const denied = (args, code, overrides = {}) => {
      const result = spawnSync(binary, args, {...options, env: {...readyEnv, ...overrides}})
      assert.equal(result.status, 1, code.toString())
      assert.match(result.stderr, code)
      assert.equal(result.stdout, '')
    }
    const freezeStatus = ['db-mongo-freeze', '-tenant', readyTenant]
    const writable = run(freezeStatus)
    const freezeReady = [...freezeStatus, '-action', 'begin', '-operation', readyOperation, '-epoch', String(writable.epoch)]
    fixtureAdmin('insert-fixture-pending-retention')
    try {
      denied(freezeReady, /CONFLICT.*pending knowledge retention/)
      assert.deepEqual(run(freezeStatus), writable)
      denied(['db-backup', '-driver', 'mongodb', '-out', join(work, 'blocked-pending-retention-backup'), '-backup-key-file', key],
        /finish pending knowledge retention batches/, sourceEnv)
    } finally {
      fixtureAdmin('remove-fixture-pending-retention')
    }
    const frozen = run(freezeReady)
    const readyBackup = join(work, 'complete-frozen-backup')
    execFileSync(binary, ['db-backup', '-driver', 'mongodb', '-out', readyBackup, '-backup-key-file', key], {...options, env: sourceEnv})
    const originalFlags = ['-tenant', readyTenant, '-operation', readyOperation, '-backup', readyBackup, '-backup-key-file', key]
    const base = [...originalFlags, '-source-content-key-file', sourceEnv.MANTIS_CONTENT_KEY_FILE]
    const inspected = run(['db-mongo-inspect', '-tenant', readyTenant, '-backup', readyBackup, '-backup-key-file', key])
    assert.equal(inspected.document_versions, 4)
    assert.equal(inspected.plan_previews, 2)
    assert.equal(inspected.plan_stages, 2)
    assert.equal(inspected.plan_bundle_parts, 6)
    assert.equal(inspected.plan_import_conflicts, 2)
    assert.equal(inspected.memory_versions, 12)
    assert.equal(inspected.legacy_rule_versions, 3)
    assert.equal(inspected.legacy_rule_bindings, 3)
    assert.equal(inspected.rule_sets, 2)
    assert.equal(inspected.rule_file_versions, 4)
    assert.equal(inspected.rule_set_releases, 2)
    assert.equal(inspected.project_rule_sets, 2)
    assert.equal(inspected.project_rule_overrides, 1)
    assert.equal(inspected.rule_grants, 3)
    assert.equal(inspected.rule_sync_states, 1)
    assert.equal(inspected.rule_sync_receipts, 2)
    assert.equal(inspected.repository_branch_inventories, 1)
    assert.equal(inspected.repository_ref_policies, 1)
    assert.equal(inspected.repository_ref_grants, 1)
    assert.equal(inspected.repository_receipts, 4)
    assert.equal(inspected.graph_builds, 4)
    assert.equal(inspected.graph_targets, 3)
    assert.equal(inspected.graph_snapshots, 3)
    assert.equal(inspected.graph_content_keys, 1)
    assert.equal(inspected.graph_publication_receipts, 3)
    assert.equal(inspected.agent_presence, 1)
    const previousConflictHub = process.env.MANTIS_MONGO_CONFLICTS_PREVIOUS_HUB
    const previousGraphHub = previousConflictHub ?? process.env.MANTIS_MONGO_GRAPHS_PREVIOUS_HUB
    const previousPlanHub = previousGraphHub ?? process.env.MANTIS_MONGO_PLANS_PREVIOUS_HUB
    const previousModernHub = previousPlanHub ?? process.env.MANTIS_MONGO_RULES_PREVIOUS_HUB
    const previousLegacyHub = previousModernHub ?? process.env.MANTIS_MONGO_LEGACY_RULES_PREVIOUS_HUB
    const previousRetentionHub = previousLegacyHub ?? process.env.MANTIS_MONGO_RETENTION_PREVIOUS_HUB
    const previousFilesHub = previousRetentionHub ?? process.env.MANTIS_MONGO_FILES_PREVIOUS_HUB
    const previousMemoryHub = previousFilesHub ?? process.env.MANTIS_MONGO_MEMORY_PREVIOUS_HUB
    const previousDocumentHub = previousMemoryHub ?? process.env.MANTIS_MONGO_DOCUMENT_PREVIOUS_HUB
    const previousActivationHub = previousDocumentHub ?? process.env.MANTIS_MONGO_ACTIVATION_PREVIOUS_HUB
    let priorVersion, priorStage
    if (previousActivationHub) {
      execFileSync(previousActivationHub, ['init', '-driver', 'postgres'], options)
      priorStage = JSON.parse(execFileSync(previousActivationHub, ['db-mongo-stage', ...(previousDocumentHub ? base : originalFlags)], options))
      priorVersion = JSON.parse(execFileSync(previousActivationHub, ['db-status', '-driver', 'postgres'], options))
      assert.ok([47, 48, 49, 50].includes(priorVersion.version))
      assert.equal(priorStage.deferred?.['projects.lease_clock'], priorVersion.version === 47 ? 2 : undefined)
      assert.equal(priorStage.deferred['project_grants.credential_epoch'], priorVersion.version < 49 ? 1 : undefined)
      assert.equal(priorStage.deferred['credentials.grant_epoch'], priorVersion.version < 49 ? 1 : undefined)
      assert.equal(priorStage.deferred.plan_documents, previousDocumentHub ? undefined : 4)
      assert.equal(priorStage.deferred.plan_content_keys, previousMemoryHub ? undefined : previousDocumentHub ? 1 : 2)
      const priorReceipts = previousPlanHub ? 0 : previousModernHub ? 4 : previousRetentionHub ? 6 :
        previousFilesHub ? 7 : previousMemoryHub ? 12 : previousDocumentHub ? 19 : 22
      assert.equal(priorStage.deferred.command_receipts, previousConflictHub ? undefined : priorReceipts + 3)
      assert.equal(priorStage.deferred.memory_revisions, previousMemoryHub ? undefined : 12)
      assert.equal(priorStage.deferred.memory_heads, previousMemoryHub ? undefined : 7)
      assert.equal(priorStage.deferred.memory_file_conflicts, previousFilesHub ? undefined : 2)
      assert.equal(priorStage.deferred.memory_file_pins, previousFilesHub ? undefined : 1)
      assert.equal(priorStage.deferred.legacy_rule_heads, previousLegacyHub ? undefined : 2)
      assert.equal(priorStage.deferred.legacy_rule_versions, previousLegacyHub ? undefined : 3)
      assert.equal(priorStage.deferred.legacy_rule_bindings, previousLegacyHub ? undefined : 3)
      assert.equal(priorStage.deferred.rule_sets, previousModernHub ? undefined : 2)
      assert.equal(priorStage.deferred.rule_file_versions, previousModernHub ? undefined : 4)
      assert.equal(priorStage.deferred.rule_set_releases, previousModernHub ? undefined : 2)
      assert.equal(priorStage.deferred.rule_set_release_files, previousModernHub ? undefined : 3)
      assert.equal(priorStage.deferred.project_rule_sets, previousModernHub ? undefined : 2)
      assert.equal(priorStage.deferred.project_rule_overrides, previousModernHub ? undefined : 1)
      assert.equal(priorStage.deferred.rule_grants, previousModernHub ? undefined : 3)
      assert.equal(priorStage.deferred.rule_sync_states, previousModernHub ? undefined : 1)
      assert.equal(priorStage.deferred.repository_branch_inventories, previousPlanHub ? undefined : 1)
      assert.equal(priorStage.deferred.repository_ref_policies, previousPlanHub ? undefined : 1)
      assert.equal(priorStage.deferred['agents.presence'], previousPlanHub ? undefined : 1)
      assert.equal(priorStage.deferred.plan_previews, previousGraphHub ? undefined : 2)
      assert.equal(priorStage.deferred.plan_stages, previousGraphHub ? undefined : 2)
      assert.equal(priorStage.deferred.plan_bundle_parts, previousGraphHub ? undefined : 6)
      assert.equal(priorStage.deferred.repository_graph_builds, previousConflictHub ? undefined : 4)
      assert.equal(priorStage.deferred.repository_graph_targets, previousConflictHub ? undefined : 3)
      assert.equal(priorStage.deferred.repository_graph_snapshots, previousConflictHub ? undefined : 3)
      assert.equal(priorStage.deferred.repository_graph_content_keys, previousConflictHub ? undefined : 1)
      assert.equal(priorStage.deferred.plan_import_conflicts, 2)
    }
    execFileSync(binary, ['init', '-driver', 'postgres'], options)
    if (priorVersion?.version === 47) {
      sql(`CREATE FUNCTION mantis.fixture_fail_clock_augment() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION USING ERRCODE='P0481', MESSAGE='fixture clock projection failed'; END $$;
        CREATE TRIGGER fixture_fail_clock_augment BEFORE INSERT ON mantis.mongo_project_clock_floors
        FOR EACH STATEMENT EXECUTE FUNCTION mantis.fixture_fail_clock_augment()`)
      denied(['db-mongo-stage', ...base], /SQLSTATE P0481/)
      assert.deepEqual(run(['db-cutover', 'target-status']), priorStage)
      assert.equal(sql('SELECT count(*) FROM mantis.mongo_project_clock_floors'), '0')
      sql('DROP TRIGGER fixture_fail_clock_augment ON mantis.mongo_project_clock_floors; DROP FUNCTION mantis.fixture_fail_clock_augment()')
    }
    if (priorVersion && priorVersion.version < 49) {
      sql(`CREATE FUNCTION mantis.fixture_fail_epoch_augment() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          IF (SELECT count(*) FROM mantis.mongo_project_grant_epochs) <> 1 THEN
            RAISE EXCEPTION USING ERRCODE='P0492', MESSAGE='fixture did not reach the second epoch table';
          END IF;
          RAISE EXCEPTION USING ERRCODE='P0491', MESSAGE='fixture credential epoch projection failed';
        END $$;
        CREATE TRIGGER fixture_fail_epoch_augment BEFORE INSERT ON mantis.mongo_credential_grant_epochs
        FOR EACH STATEMENT EXECUTE FUNCTION mantis.fixture_fail_epoch_augment()`)
      denied(['db-mongo-stage', ...base], /SQLSTATE P0491/)
      assert.deepEqual(run(['db-cutover', 'target-status']), priorStage)
      assert.equal(sql('SELECT count(*) FROM mantis.mongo_project_grant_epochs'), '0')
      assert.equal(sql('SELECT count(*) FROM mantis.mongo_credential_grant_epochs'), '0')
      sql('DROP TRIGGER fixture_fail_epoch_augment ON mantis.mongo_credential_grant_epochs; DROP FUNCTION mantis.fixture_fail_epoch_augment()')
    }
    const beforeDocuments = run(['db-cutover', 'target-status'])
    denied(['db-mongo-stage', ...originalFlags], /source content keyring does not match/)
    assert.deepEqual(run(['db-cutover', 'target-status']), beforeDocuments)
    if (!previousDocumentHub) {
      sql(`CREATE FUNCTION mantis.fixture_fail_document_insert() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        IF (SELECT count(*) FROM mantis.command_receipts WHERE kind='document-write') <> 3 THEN
          RAISE EXCEPTION USING ERRCODE='P0512', MESSAGE='fixture did not reach document import after receipts';
        END IF;
        RAISE EXCEPTION USING ERRCODE='P0511', MESSAGE='fixture document projection failed';
      END $$;
      CREATE TRIGGER fixture_fail_document_insert BEFORE INSERT ON mantis.plan_documents
      FOR EACH STATEMENT EXECUTE FUNCTION mantis.fixture_fail_document_insert()`)
      denied(['db-mongo-stage', ...base], /SQLSTATE P0511/)
      assert.deepEqual(run(['db-cutover', 'target-status']), beforeDocuments)
      assert.equal(sql('SELECT count(*) FROM mantis.plan_documents'), '0')
      assert.equal(sql('SELECT count(*) FROM mantis.plan_content_keys'), '0')
      assert.equal(sql("SELECT count(*) FROM mantis.command_receipts WHERE kind='document-write'"), '0')
      sql('DROP TRIGGER fixture_fail_document_insert ON mantis.plan_documents; DROP FUNCTION mantis.fixture_fail_document_insert()')
    }
    if (!previousMemoryHub) {
      sql(`CREATE FUNCTION mantis.fixture_fail_memory_marker() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        IF (SELECT count(*) FROM mantis.memory_entries) <> 12 OR
          (SELECT count(*) FROM mantis.command_receipts WHERE kind IN ('memory-write','memory-delete')) <> 7 THEN
          RAISE EXCEPTION USING ERRCODE='P0522', MESSAGE='fixture did not reach the memory marker after entries and receipts';
        END IF;
        RAISE EXCEPTION USING ERRCODE='P0521', MESSAGE='fixture memory marker projection failed';
      END $$;
      CREATE TRIGGER fixture_fail_memory_marker BEFORE INSERT ON mantis.memory_tombstones
      FOR EACH STATEMENT EXECUTE FUNCTION mantis.fixture_fail_memory_marker()`)
      denied(['db-mongo-stage', ...base], /SQLSTATE P0521/)
      assert.deepEqual(run(['db-cutover', 'target-status']), beforeDocuments)
      assert.equal(sql('SELECT count(*) FROM mantis.memory_entries'), '0')
      assert.equal(sql("SELECT count(*) FROM mantis.command_receipts WHERE kind IN ('memory-write','memory-delete')"), '0')
      assert.equal(sql('SELECT count(*) FROM mantis.memory_search_outbox'), '0')
      assert.equal(sql('SELECT count(*) FROM mantis.plan_content_keys'), previousDocumentHub ? '1' : '0')
      sql('DROP TRIGGER fixture_fail_memory_marker ON mantis.memory_tombstones; DROP FUNCTION mantis.fixture_fail_memory_marker()')
    }
    if (!previousFilesHub) {
      sql(`CREATE FUNCTION mantis.fixture_fail_file_pin() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        IF (SELECT count(*) FROM mantis.memory_file_conflicts) <> 2 OR
          (SELECT count(*) FROM mantis.command_receipts WHERE kind IN ('memory-file-sync','memory-file-resolve')) <> 5 THEN
          RAISE EXCEPTION USING ERRCODE='P0532', MESSAGE='fixture did not reach pin import after conflicts and receipts';
        END IF;
        RAISE EXCEPTION USING ERRCODE='P0531', MESSAGE='fixture pin projection failed';
      END $$;
      CREATE TRIGGER fixture_fail_file_pin BEFORE INSERT ON mantis.memory_file_pins
      FOR EACH STATEMENT EXECUTE FUNCTION mantis.fixture_fail_file_pin()`)
      denied(['db-mongo-stage', ...base], /SQLSTATE P0531/)
      assert.deepEqual(run(['db-cutover', 'target-status']), beforeDocuments)
      assert.equal(sql('SELECT count(*) FROM mantis.memory_file_conflicts'), '0')
      assert.equal(sql('SELECT count(*) FROM mantis.memory_file_pins'), '0')
      assert.equal(sql("SELECT count(*) FROM mantis.command_receipts WHERE kind IN ('memory-file-sync','memory-file-resolve')"), '0')
      assert.equal(sql('SELECT count(*) FROM mantis.memory_entries'), previousMemoryHub ? '12' : '0')
      sql('DROP TRIGGER fixture_fail_file_pin ON mantis.memory_file_pins; DROP FUNCTION mantis.fixture_fail_file_pin()')
    }
    if (!previousRetentionHub) {
      sql(`CREATE FUNCTION mantis.fixture_fail_retention_stage() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        IF (SELECT count(*) FROM mantis.command_receipts WHERE kind='knowledge-retention') <> 1
          OR NEW.copied->>'mongo_knowledge_retention_receipts' IS DISTINCT FROM '1' THEN
          RAISE EXCEPTION USING ERRCODE='P0542', MESSAGE='fixture did not reach the retention stage receipt';
        END IF;
        RAISE EXCEPTION USING ERRCODE='P0541', MESSAGE='fixture failed the retention stage receipt';
      END $$;
      CREATE TRIGGER fixture_fail_retention_stage BEFORE INSERT OR UPDATE ON mantis.cutover_target_stage
      FOR EACH ROW EXECUTE FUNCTION mantis.fixture_fail_retention_stage()`)
      denied(['db-mongo-stage', ...base], /SQLSTATE P0541/)
      assert.deepEqual(run(['db-cutover', 'target-status']), beforeDocuments)
      assert.equal(sql("SELECT count(*) FROM mantis.command_receipts WHERE kind='knowledge-retention'"), '0')
      assert.equal(sql('SELECT count(*) FROM mantis.knowledge_retention_batches'), '0')
      sql('DROP TRIGGER fixture_fail_retention_stage ON mantis.cutover_target_stage; DROP FUNCTION mantis.fixture_fail_retention_stage()')
    }
    if (!previousLegacyHub) {
      sql(`CREATE FUNCTION mantis.fixture_fail_legacy_rule_bindings() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        IF (SELECT count(*) FROM mantis.rules) <> 3 THEN
          RAISE EXCEPTION USING ERRCODE='P0552', MESSAGE='fixture did not reach the bindings after copying the rule versions';
        END IF;
        RAISE EXCEPTION USING ERRCODE='P0551', MESSAGE='fixture failed the legacy rule binding projection';
      END $$;
      CREATE TRIGGER fixture_fail_legacy_rule_bindings BEFORE INSERT ON mantis.rule_bindings
      FOR EACH STATEMENT EXECUTE FUNCTION mantis.fixture_fail_legacy_rule_bindings()`)
      denied(['db-mongo-stage', ...base], /SQLSTATE P0551/)
      assert.deepEqual(run(['db-cutover', 'target-status']), beforeDocuments)
      assert.equal(sql('SELECT count(*) FROM mantis.rules'), '0')
      assert.equal(sql('SELECT count(*) FROM mantis.rule_bindings'), '0')
      sql('DROP TRIGGER fixture_fail_legacy_rule_bindings ON mantis.rule_bindings; DROP FUNCTION mantis.fixture_fail_legacy_rule_bindings()')
    }
    if (!previousModernHub) {
      sql(`CREATE FUNCTION mantis.fixture_fail_modern_rule_stage() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        IF (SELECT count(*) FROM mantis.rule_set_release_files) <> 3
          OR (SELECT count(*) FROM mantis.rule_sync_states) <> 1
          OR (SELECT count(*) FROM mantis.command_receipts WHERE kind='report_rule_sync') <> 2 THEN
          RAISE EXCEPTION USING ERRCODE='P0562', MESSAGE='fixture did not stage modern rules and confirmations';
        END IF;
        RAISE EXCEPTION USING ERRCODE='P0561', MESSAGE='fixture failed the modern rule stage';
      END $$;
      CREATE TRIGGER fixture_fail_modern_rule_stage BEFORE INSERT OR UPDATE ON mantis.cutover_target_stage
      FOR EACH ROW EXECUTE FUNCTION mantis.fixture_fail_modern_rule_stage()`)
      denied(['db-mongo-stage', ...base], /SQLSTATE P0561/)
      assert.deepEqual(run(['db-cutover', 'target-status']), beforeDocuments)
      assert.equal(sql('SELECT count(*) FROM mantis.rule_sets'), '0')
      assert.equal(sql('SELECT count(*) FROM mantis.rule_sync_states'), '0')
      assert.equal(sql("SELECT count(*) FROM mantis.command_receipts WHERE kind='report_rule_sync'"), '0')
      sql('DROP TRIGGER fixture_fail_modern_rule_stage ON mantis.cutover_target_stage; DROP FUNCTION mantis.fixture_fail_modern_rule_stage()')
    }
    if (!previousPlanHub) {
      sql(`CREATE FUNCTION mantis.fixture_fail_ref_stage() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        IF (SELECT count(*) FROM mantis.repository_branch_inventories) <> 1
          OR (SELECT count(*) FROM mantis.repository_ref_policies) <> 1
          OR (SELECT count(*) FROM mantis.repository_ref_grants) <> 1
          OR (SELECT count(*) FROM mantis.agent_presence) <> 1
          OR (SELECT count(*) FROM mantis.command_receipts WHERE kind IN ('publish-branch-inventory','replace-ref-policy')) <> 4 THEN
          RAISE EXCEPTION USING ERRCODE='P0572', MESSAGE='fixture did not stage branch state, grants, receipts and presence';
        END IF;
        RAISE EXCEPTION USING ERRCODE='P0571', MESSAGE='fixture failed the repository and presence stage';
      END $$;
      CREATE TRIGGER fixture_fail_ref_stage BEFORE INSERT OR UPDATE ON mantis.cutover_target_stage
      FOR EACH ROW EXECUTE FUNCTION mantis.fixture_fail_ref_stage()`)
      denied(['db-mongo-stage', ...base], /SQLSTATE P0571/)
      assert.deepEqual(run(['db-cutover', 'target-status']), beforeDocuments)
      assert.equal(sql(`SELECT concat_ws(',',(SELECT count(*) FROM mantis.repository_branch_inventories),
        (SELECT count(*) FROM mantis.repository_ref_policies),(SELECT count(*) FROM mantis.repository_ref_grants),
        (SELECT count(*) FROM mantis.agent_presence),
        (SELECT count(*) FROM mantis.command_receipts WHERE kind IN ('publish-branch-inventory','replace-ref-policy')))`), '0,0,0,0,0')
      sql('DROP TRIGGER fixture_fail_ref_stage ON mantis.cutover_target_stage; DROP FUNCTION mantis.fixture_fail_ref_stage()')
    }
    if (!previousGraphHub) {
      sql(`CREATE FUNCTION mantis.fixture_fail_plan_stage() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        IF (SELECT count(*) FROM mantis.plan_previews) <> 2
          OR (SELECT count(*) FROM mantis.plan_stages) <> 2
          OR (SELECT count(*) FROM mantis.plan_stage_files) <> 1 THEN
          RAISE EXCEPTION USING ERRCODE='P0582', MESSAGE='fixture did not stage all OpenSpec rows';
        END IF;
        RAISE EXCEPTION USING ERRCODE='P0581', MESSAGE='fixture failed OpenSpec stage';
      END $$;
      CREATE TRIGGER fixture_fail_plan_stage BEFORE INSERT OR UPDATE ON mantis.cutover_target_stage
      FOR EACH ROW EXECUTE FUNCTION mantis.fixture_fail_plan_stage()`)
      denied(['db-mongo-stage', ...base], /SQLSTATE P0581/)
      assert.deepEqual(run(['db-cutover', 'target-status']), beforeDocuments)
      assert.equal(sql(`SELECT concat_ws(',',(SELECT count(*) FROM mantis.plan_previews),
        (SELECT count(*) FROM mantis.plan_stages),(SELECT count(*) FROM mantis.plan_stage_files))`), '0,0,0')
      sql('DROP TRIGGER fixture_fail_plan_stage ON mantis.cutover_target_stage; DROP FUNCTION mantis.fixture_fail_plan_stage()')
    }
    const graphObjectFiles = directory => readdirSync(directory, {recursive: true}).filter(name => /^[a-z0-9_/]+\.json$/.test(name))
    if (!previousConflictHub) {
      sql(`CREATE FUNCTION mantis.fixture_fail_graph_stage() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        IF (SELECT count(*) FROM mantis.repository_graph_builds) <> 4
          OR (SELECT count(*) FROM mantis.repository_graph_targets) <> 3
          OR (SELECT count(*) FROM mantis.repository_graph_snapshots) <> 3
          OR (SELECT count(*) FROM mantis.command_receipts WHERE kind='publish-graph') <> 3 THEN
          RAISE EXCEPTION USING ERRCODE='P0592', MESSAGE='fixture did not stage all graph rows';
        END IF;
        RAISE EXCEPTION USING ERRCODE='P0591', MESSAGE='fixture failed graph stage';
      END $$;
      CREATE TRIGGER fixture_fail_graph_stage BEFORE INSERT OR UPDATE ON mantis.cutover_target_stage
      FOR EACH ROW EXECUTE FUNCTION mantis.fixture_fail_graph_stage()`)
      denied(['db-mongo-stage', ...base], /SQLSTATE P0591/)
      assert.deepEqual(run(['db-cutover', 'target-status']), beforeDocuments)
      assert.equal(sql(`SELECT concat_ws(',',(SELECT count(*) FROM mantis.repository_graph_builds),
        (SELECT count(*) FROM mantis.repository_graph_targets),(SELECT count(*) FROM mantis.repository_graph_snapshots),
        (SELECT count(*) FROM mantis.command_receipts WHERE kind='publish-graph'))`), '0,0,0,0')
      assert.deepEqual(graphObjectFiles(readyEnv.MANTIS_GRAPH_BLOB_DIR), [])
      sql('DROP TRIGGER fixture_fail_graph_stage ON mantis.cutover_target_stage; DROP FUNCTION mantis.fixture_fail_graph_stage()')
    }
    const reviewedFilter = `id='${planConflicts.reviewed.id}'`
    sql(`CREATE FUNCTION mantis.fixture_fail_conflict_stage() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        IF (SELECT count(*) FROM mantis.plan_import_conflicts WHERE message='' AND message_ciphertext IS NOT NULL) <> 2
           OR (SELECT count(*) FROM mantis.plan_import_conflicts WHERE reviewed_by='owner' AND reviewed_at IS NOT NULL) <> 1 THEN
          RAISE EXCEPTION USING ERRCODE='P0602', MESSAGE='fixture did not stage both protected conflict rows';
        END IF;
        RAISE EXCEPTION USING ERRCODE='P0601', MESSAGE='fixture failed the conflict stage';
      END $$;
      CREATE TRIGGER fixture_fail_conflict_stage BEFORE INSERT OR UPDATE ON mantis.cutover_target_stage
      FOR EACH ROW EXECUTE FUNCTION mantis.fixture_fail_conflict_stage()`)
    denied(['db-mongo-stage', ...base], /SQLSTATE P0601/)
    assert.deepEqual(run(['db-cutover', 'target-status']), beforeDocuments)
    assert.equal(sql('SELECT count(*) FROM mantis.plan_import_conflicts'), '0')
    sql('DROP TRIGGER fixture_fail_conflict_stage ON mantis.cutover_target_stage; DROP FUNCTION mantis.fixture_fail_conflict_stage()')
    const stage = run(['db-mongo-stage', ...base])
    if (priorVersion) {
      const upgraded = run(['db-status', '-driver', 'postgres'])
      assert.equal(upgraded.version, 51)
      assert.deepEqual(upgraded.history.slice(0, priorVersion.version), priorVersion.history)
      assert.equal(stage.target_id, priorStage.target_id)
      assert.equal(stage.source_sha256, priorStage.source_sha256)
    }
    assert.equal(stage.phase, 'staged')
    assert.equal(stage.copied.mongo_project_clock_floors, 2)
    assert.equal(stage.copied.mongo_project_grant_epochs, 1)
    assert.equal(stage.copied.mongo_credential_grant_epochs, 1)
    assert.equal(stage.copied.plan_documents, 4)
    assert.equal(stage.copied.plan_previews, 2)
    assert.equal(stage.copied.plan_stages, 2)
    assert.equal(stage.copied.plan_stage_files, 1)
    assert.equal(stage.copied.plan_import_conflicts, 2)
    assert.equal(sql(`SELECT (extract(epoch FROM reviewed_at)*1000)::bigint || ',' || reviewed_by
      FROM mantis.plan_import_conflicts WHERE ${reviewedFilter}`),
    `${Date.parse(planConflicts.audit.reviewed_at)},${planConflicts.audit.reviewed_by}`)
    assert.equal(sql(`SELECT count(*) FROM mantis.plan_import_conflicts WHERE message=''
      AND substring(message_ciphertext FOR 4)=decode('4d484301','hex')`), '2')
    assert.equal(stage.copied.mongo_document_receipts, 3)
    assert.equal(stage.copied.memory_entries, 12)
    assert.equal(stage.copied.mongo_knowledge_retention_receipts, 1)
    assert.equal(stage.copied.rules, 3)
    assert.equal(stage.copied.rule_bindings, 3)
    assert.equal(stage.copied.repository_branch_inventories, 1)
    assert.equal(stage.copied.repository_ref_policies, 1)
    assert.equal(stage.copied.repository_ref_grants, 1)
    assert.equal(stage.copied.repository_command_receipts, 2)
    assert.equal(stage.copied.repository_ref_policy_receipts, 2)
    assert.equal(stage.copied.repository_graph_builds, 4)
    assert.equal(stage.copied.repository_graph_targets, 3)
    assert.equal(stage.copied.repository_graph_snapshots, 3)
    assert.equal(stage.copied.graph_publication_receipts, 3)
    assert.equal(graphObjectFiles(readyEnv.MANTIS_GRAPH_BLOB_DIR).length, 3)
    assert.equal(stage.copied.agent_presence, 1)
    assert.equal(sql('SELECT extract(epoch FROM last_heartbeat_at)::bigint FROM mantis.agent_presence'), '0')
    assert.deepEqual(Object.fromEntries(Object.entries(stage.copied).filter(([name]) =>
      ['rule_sets', 'rule_file_versions', 'rule_set_releases', 'rule_set_release_files', 'project_rule_sets',
        'project_rule_overrides', 'rule_grants', 'rule_sync_states', 'mongo_rule_sync_receipts'].includes(name))), {
      rule_sets: 2, rule_file_versions: 4, rule_set_releases: 2, rule_set_release_files: 3, project_rule_sets: 2,
      project_rule_overrides: 1, rule_grants: 3, rule_sync_states: 1, mongo_rule_sync_receipts: 2,
    })
    assert.equal(sql(`SELECT encode(body,'hex') FROM mantis.rules WHERE slug='${ruleSlug}' AND version=1`), Buffer.from(fixedRule.body).toString('hex'))
    assert.equal(inspected.knowledge_retention_receipts, 1)
    assert.equal(stage.copied.memory_file_conflicts, 2)
    assert.equal(stage.copied.memory_file_pins, 1)
    assert.equal(stage.copied.mongo_memory_file_receipts, 5)
    assert.equal(sql('SELECT pinned_by FROM mantis.memory_file_pins WHERE pinned_at IS NOT NULL'), 'owner')
    assert.equal(stage.copied.memory_tombstones, 1)
    assert.equal(stage.copied.mongo_memory_receipts, 7)
    assert.equal(stage.copied.memory_search_projection, 3)
    assert.equal(sql('SELECT DISTINCT key_id FROM mantis.plan_content_keys'), 'destination')
    assert.equal(sql("SELECT count(*) FROM mantis.memory_entries WHERE position(convert_to('migration guidance','UTF8') in body)>0"), '0')
    assert.equal(sql("SELECT count(*) FROM mantis.plan_documents WHERE position(convert_to('protected notes','UTF8') in content)>0"), '0')
    assert.equal(sql('SELECT epoch FROM mantis.mongo_project_grant_epochs'), '2')
    assert.equal(sql(`SELECT epoch FROM mantis.mongo_credential_grant_epochs WHERE token_id='${current.token_id}'`), '2')
    assert.equal(sql(`SELECT count(*) FROM mantis.mongo_credential_grant_epochs WHERE token_id='${retired.token_id}'`), '0')
    assert.deepEqual(stage.deferred ?? {}, {}, 'readiness fixture must fully map its source records')
    const check = ['db-mongo-ready', ...base, '-target-id', stage.target_id]
    denied(check.map(v => v === stage.target_id ? 'other-target' : v), /TARGET_MISMATCH/)
    denied(check, /FORBIDDEN|UNAUTHORIZED/, {MANTIS_OWNER_TOKEN: agent.token})
    const ready = run(check)
    assert.equal(ready.phase, 'ready')
    assert.deepEqual(ready.stage, stage)
    assert.deepEqual(run(check), ready)
    const originalConflictCiphertext = sql(`SELECT encode(message_ciphertext,'hex')
      FROM mantis.plan_import_conflicts WHERE ${reviewedFilter}`)
    sql(`ALTER TABLE mantis.plan_import_conflicts DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.plan_import_conflicts SET message_ciphertext=(SELECT message_ciphertext FROM mantis.plan_import_conflicts
      WHERE reviewed_at IS NULL) WHERE ${reviewedFilter};
      ALTER TABLE mantis.plan_import_conflicts ENABLE TRIGGER mantis_staged_write_fence`)
    denied(check, /TARGET_MISMATCH.*plan_import_conflicts/)
    sql(`ALTER TABLE mantis.plan_import_conflicts DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.plan_import_conflicts SET message_ciphertext=decode('${originalConflictCiphertext}','hex') WHERE ${reviewedFilter};
      ALTER TABLE mantis.plan_import_conflicts ENABLE TRIGGER mantis_staged_write_fence`)
    assert.deepEqual(run(check), ready)
    const graphFilter = `id='${refs.currentGraph.result.snapshot.id}'`
    const targetGraphDigest = sql(`SELECT object_sha256 FROM mantis.repository_graph_snapshots WHERE ${graphFilter}`)
    const graphMember = graphObjectFiles(readyEnv.MANTIS_GRAPH_BLOB_DIR).find(name => name.endsWith('/' + targetGraphDigest + '.json'))
    assert.ok(graphMember)
    const graphFile = join(readyEnv.MANTIS_GRAPH_BLOB_DIR, graphMember)
    renameSync(graphFile, graphFile + '.isolated')
    try {
      denied(check, /TARGET_MISMATCH.*repository_graph_snapshots/)
    } finally {
      renameSync(graphFile + '.isolated', graphFile)
    }
    assert.deepEqual(run(check), ready)
    const previewFilter = "change_key='preview-cutover-plan'"
    const savedView = sql(`SELECT encode(view,'hex') FROM mantis.plan_previews WHERE ${previewFilter}`)
    sql(`ALTER TABLE mantis.plan_previews DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.plan_previews SET view=(SELECT view FROM mantis.plan_previews WHERE change_key='published-cutover-plan') WHERE ${previewFilter};
      ALTER TABLE mantis.plan_previews ENABLE TRIGGER mantis_staged_write_fence`)
    denied(check, /TARGET_MISMATCH.*plan_previews/)
    sql(`ALTER TABLE mantis.plan_previews DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.plan_previews SET view=decode('${savedView}','hex') WHERE ${previewFilter};
      ALTER TABLE mantis.plan_previews ENABLE TRIGGER mantis_staged_write_fence`)
    assert.deepEqual(run(check), ready)
    sql(`ALTER TABLE mantis.repository_branch_inventories DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.repository_branch_inventories SET default_branch='review';
      ALTER TABLE mantis.repository_branch_inventories ENABLE TRIGGER mantis_staged_write_fence`)
    denied(check, /TARGET_MISMATCH.*repository_branch_inventories/)
    sql(`ALTER TABLE mantis.repository_branch_inventories DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.repository_branch_inventories SET default_branch='main';
      ALTER TABLE mantis.repository_branch_inventories ENABLE TRIGGER mantis_staged_write_fence`)
    sql(`ALTER TABLE mantis.rule_set_release_files DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.rule_set_release_files SET version=2 WHERE slug='${modern.ruleSet}' AND release=1;
      ALTER TABLE mantis.rule_set_release_files ENABLE TRIGGER mantis_staged_write_fence`)
    denied(check, /TARGET_MISMATCH.*rule_set_release_files/)
    sql(`ALTER TABLE mantis.rule_set_release_files DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.rule_set_release_files SET version=1 WHERE slug='${modern.ruleSet}' AND release=1;
      ALTER TABLE mantis.rule_set_release_files ENABLE TRIGGER mantis_staged_write_fence`)
    sql(`ALTER TABLE mantis.rule_bindings DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.rule_bindings SET version=2 WHERE project_id='${readyProject}' AND slug='${ruleSlug}';
      ALTER TABLE mantis.rule_bindings ENABLE TRIGGER mantis_staged_write_fence`)
    denied(check, /TARGET_MISMATCH.*rule_bindings/)
    sql(`ALTER TABLE mantis.rule_bindings DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.rule_bindings SET version=1 WHERE project_id='${readyProject}' AND slug='${ruleSlug}';
      ALTER TABLE mantis.rule_bindings ENABLE TRIGGER mantis_staged_write_fence`)
    assert.deepEqual(run(check), ready)
    const retentionKey = "project_id='ready-project' AND kind='knowledge-retention' AND request_id='retain-original-file-versions'"
    const originalRetentionBody = sql(`SELECT encode(body,'hex') FROM mantis.command_receipts WHERE ${retentionKey}`)
    sql(`ALTER TABLE mantis.command_receipts DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.command_receipts SET body=convert_to('{"FileVersions":2,"GraphObjects":0}','UTF8') WHERE ${retentionKey};
      ALTER TABLE mantis.command_receipts ENABLE TRIGGER mantis_staged_write_fence`)
    denied(check, /TARGET_MISMATCH.*command_receipts/)
    sql(`ALTER TABLE mantis.command_receipts DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.command_receipts SET body=decode('${originalRetentionBody}','hex') WHERE ${retentionKey};
      ALTER TABLE mantis.command_receipts ENABLE TRIGGER mantis_staged_write_fence`)
    assert.deepEqual(run(check), ready)
    const pendingCandidate = sql(`SELECT encode(incoming_body,'hex') FROM mantis.memory_file_conflicts WHERE id='${pendingConflict.conflict_id}'`)
    sql(`ALTER TABLE mantis.memory_file_conflicts DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.memory_file_conflicts SET incoming_body=(SELECT incoming_body FROM mantis.memory_file_conflicts WHERE id='${originalConflict.conflict_id}')
        WHERE id='${pendingConflict.conflict_id}';
      ALTER TABLE mantis.memory_file_conflicts ENABLE TRIGGER mantis_staged_write_fence`)
    denied(check, /TARGET_MISMATCH.*memory_file_conflicts/)
    sql(`ALTER TABLE mantis.memory_file_conflicts DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.memory_file_conflicts SET incoming_body=decode('${pendingCandidate}','hex') WHERE id='${pendingConflict.conflict_id}';
      ALTER TABLE mantis.memory_file_conflicts ENABLE TRIGGER mantis_staged_write_fence`)
    assert.deepEqual(run(check), ready)
    const indexFilter = "project_id='ready-project' AND scope='project' AND memory_key='cutover/repair-guide'"
    const originalTerms = sql(`SELECT encode(convert_to(terms::text,'UTF8'),'hex') FROM mantis.memory_search_projection WHERE ${indexFilter}`)
    sql(`ALTER TABLE mantis.memory_search_projection DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.memory_search_projection SET terms=ARRAY[]::bytea[] WHERE ${indexFilter};
      ALTER TABLE mantis.memory_search_projection ENABLE TRIGGER mantis_staged_write_fence`)
    denied(check, /TARGET_MISMATCH.*memory_search_projection/)
    sql(`ALTER TABLE mantis.memory_search_projection DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.memory_search_projection SET terms=convert_from(decode('${originalTerms}','hex'),'UTF8')::bytea[] WHERE ${indexFilter};
      ALTER TABLE mantis.memory_search_projection ENABLE TRIGGER mantis_staged_write_fence`)
    assert.deepEqual(run(check), ready)
    const historyFilter = "project_id='ready-project' AND task_id='' AND name='migration-notes'"
    const originalCipher = sql(`SELECT encode(content,'hex') FROM mantis.plan_documents WHERE ${historyFilter} AND version=1`)
    sql(`ALTER TABLE mantis.plan_documents DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.plan_documents SET content=(SELECT content FROM mantis.plan_documents WHERE ${historyFilter} AND version=2)
      WHERE ${historyFilter} AND version=1;
      ALTER TABLE mantis.plan_documents ENABLE TRIGGER mantis_staged_write_fence`)
    denied(check, /TARGET_MISMATCH.*plan_documents/)
    sql(`ALTER TABLE mantis.plan_documents DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.plan_documents SET content=decode('${originalCipher}','hex') WHERE ${historyFilter} AND version=1;
      ALTER TABLE mantis.plan_documents ENABLE TRIGGER mantis_staged_write_fence`)
    assert.deepEqual(run(check), ready)
    sql(`ALTER TABLE mantis.mongo_credential_grant_epochs DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.mongo_credential_grant_epochs SET epoch=3;
      ALTER TABLE mantis.mongo_credential_grant_epochs ENABLE TRIGGER mantis_staged_write_fence`)
    denied(check, /TARGET_MISMATCH.*mongo_credential_grant_epochs/)
    sql(`ALTER TABLE mantis.mongo_credential_grant_epochs DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.mongo_credential_grant_epochs SET epoch=2;
      ALTER TABLE mantis.mongo_credential_grant_epochs ENABLE TRIGGER mantis_staged_write_fence`)
    assert.deepEqual(run(check), ready)
    const preservedClock = sql(`SELECT extract(epoch FROM observed_at) FROM mantis.mongo_project_clock_floors WHERE project_id='ready-project'`)
    assert.ok(Number(preservedClock) * 1000 >= Date.parse(worker.expires_at) - 30 * 24 * 60 * 60 * 1000)
    const originalTaskCount = stage.copied.tasks
    sql(`UPDATE mantis.cutover_target_stage SET copied=jsonb_set(copied, '{tasks}', '${originalTaskCount + 1}')`)
    denied(check, /TARGET_MISMATCH.*report/)
    sql(`UPDATE mantis.cutover_target_stage SET copied=jsonb_set(copied, '{tasks}', '${originalTaskCount}')`)
    sql(`ALTER TABLE mantis.tasks DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.tasks SET title='Fixture target drift with unchanged row count' WHERE id='${task.id}';
      ALTER TABLE mantis.tasks ENABLE TRIGGER mantis_staged_write_fence`)
    denied(check, /TARGET_MISMATCH.*tasks/)
    assert.deepEqual(run(freezeStatus), frozen)
    assert.deepEqual(run(['db-cutover', 'target-status']), stage)
    sql(`ALTER TABLE mantis.tasks DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.tasks SET title='Ready target preserves original title' WHERE id='${task.id}';
      ALTER TABLE mantis.tasks ENABLE TRIGGER mantis_staged_write_fence`)
    assert.deepEqual(run(check), ready)
    const target = await boot('audit', readyTenant, 'postgres', readyEnv)
    assert.deepEqual(await api(target, '/tasks/create', owner, args), task)
    assert.equal((await api(target, '/tasks/create', owner, {...args, request_id: 'still-fenced'}, 409)).code, 'STORAGE_FROZEN')
    assert.deepEqual(run(freezeStatus), frozen)
    const clonedEnv = {...readyEnv, MANTIS_MONGODB_DATABASE: env.MANTIS_MONGODB_DATABASE + '_ready_clone',
      MANTIS_GRAPH_BLOB_DIR: graphStore('frozen-mongo-copy-graphs')}
    execFileSync(binary, ['db-restore', '-driver', 'mongodb', '-backup', readyBackup, '-backup-key-file', key],
      {...options, env: {...clonedEnv, MANTIS_CONTENT_KEY_FILE: sourceEnv.MANTIS_CONTENT_KEY_FILE}})
    denied(check, /SOURCE_MISMATCH/, clonedEnv)
    console.log('MongoDB seal readiness verified complete original rows, exact target and Owner, drift rejection and preserved fences')

    const sealArgs = ['db-mongo-seal', ...check.slice(1)]
    denied(['db-mongo-activate', ...check.slice(1)], /SOURCE_NOT_SEALED/)
    denied(sealArgs, /SOURCE_MISMATCH/, clonedEnv)
    denied(sealArgs.map(v => v === stage.target_id ? 'other-target' : v), /TARGET_MISMATCH/)
    const peerEnv = {...readyEnv, MANTIS_POSTGRES_DSN: process.env.MANTIS_MONGO_COMPETING_POSTGRES_DSN,
      MANTIS_GRAPH_BLOB_DIR: graphStore('competing-postgres-graphs')}
    const peerOptions = {...options, env: peerEnv}
    execFileSync(binary, ['init', '-driver', 'postgres'], peerOptions)
    const peerStage = JSON.parse(execFileSync(binary, ['db-mongo-stage', ...base], peerOptions))
    assert.notEqual(stage.target_id, peerStage.target_id)
    const competeArgs = sealArgs.map(v => v === stage.target_id ? peerStage.target_id : v)
    const runTransfer = (args, env) => new Promise((resolve, reject) => {
      const child = spawn(binary, args, {env, stdio: ['ignore', 'pipe', 'pipe'], signal: AbortSignal.timeout(30_000)})
      let stdout = '', stderr = ''
      child.stdout.on('data', chunk => stdout += chunk)
      child.stderr.on('data', chunk => stderr += chunk)
      child.once('error', reject)
      child.once('close', status => resolve({status, stdout, stderr}))
    })
    const outcomes = await Promise.all([runTransfer(sealArgs, readyEnv), runTransfer(competeArgs, peerEnv)])
    const success = outcomes.findIndex(outcome => outcome.status === 0)
    assert.notEqual(success, -1)
    assert.equal(outcomes[1 - success].status, 1)
    assert.match(outcomes[1 - success].stderr, /SOURCE_SEALED/)
    const seal = JSON.parse(outcomes[success].stdout)
    const winner = success === 0 ? stage : peerStage
    const winnerArgs = success === 0 ? sealArgs : competeArgs
    const winnerOptions = success === 0 ? options : peerOptions
    assert.equal(seal.target_id, winner.target_id)
    assert.equal(seal.operation, readyOperation)
    assert.equal(seal.source.epoch, frozen.epoch)
    assert.equal(seal.source.source_id, frozen.source_id)
    assert.equal(seal.sealed_epoch, frozen.epoch + 1)
    assert.deepEqual(JSON.parse(execFileSync(binary, winnerArgs, winnerOptions)), seal)
    assert.equal(run(freezeStatus).phase, 'sealed')
    denied([...freezeStatus, '-action', 'cancel', '-operation', readyOperation, '-epoch', String(frozen.epoch)], /SOURCE_SEALED/)
    denied([...freezeStatus, '-action', 'begin', '-operation', 'future-freeze', '-epoch', String(seal.sealed_epoch)], /SOURCE_SEALED/)
    assert.equal((await api(source, '/tasks/create', owner, {...args, request_id: 'source-after-seal'}, 409)).code, 'STORAGE_FROZEN')
    const restartedSource = await boot('audit', readyTenant, 'mongodb', sourceEnv)
    assert.equal((await api(restartedSource, '/tasks/create', owner, {...args, request_id: 'restart-after-seal'}, 409)).code, 'STORAGE_FROZEN')
    assert.deepEqual(run(['db-cutover', 'target-status']), stage)
    assert.deepEqual(JSON.parse(execFileSync(binary, ['db-cutover', 'target-status'], peerOptions)), peerStage)
    const sealedBackup = join(work, 'sealed-mongo-backup')
    execFileSync(binary, ['db-backup', '-driver', 'mongodb', '-out', sealedBackup, '-backup-key-file', key], {...options, env: sourceEnv})
    const sealedImage = run(['db-mongo-inspect', '-tenant', readyTenant, '-backup', sealedBackup, '-backup-key-file', key])
    assert.deepEqual(sealedImage.seal, seal)
    const sealedClone = {...readyEnv, MANTIS_MONGODB_DATABASE: env.MANTIS_MONGODB_DATABASE + '_sealed_clone',
      MANTIS_GRAPH_BLOB_DIR: graphStore('sealed-mongo-copy-graphs')}
    const sealedMongoEnv = {...sealedClone, MANTIS_CONTENT_KEY_FILE: sourceEnv.MANTIS_CONTENT_KEY_FILE}
    execFileSync(binary, ['db-restore', '-driver', 'mongodb', '-backup', sealedBackup, '-backup-key-file', key], {...options, env: sealedMongoEnv})
    denied(winnerArgs, /SOURCE_MISMATCH/, sealedClone)
    const restoredSource = await boot('audit', readyTenant, 'mongodb', sealedMongoEnv)
    assert.equal((await api(restoredSource, '/tasks/create', owner, {...args, request_id: 'restored-after-seal'}, 409)).code, 'STORAGE_FROZEN')
    console.log('MongoDB exclusive seal verified one competing target, exact replay, blocked thaw and writes, and native backup recovery')

    const activate = ['db-mongo-activate', ...winnerArgs.slice(1)]
    const winnerStatus = () => JSON.parse(execFileSync(binary, ['db-cutover', 'target-status'], winnerOptions))
    const winnerEnv = winnerOptions.env
    const loserOptions = success === 0 ? peerOptions : options
    const loser = success === 0 ? peerStage : stage
    denied(activate.map(v => v === winner.target_id ? loser.target_id : v), /SOURCE_SEALED/, loserOptions.env)
    denied(activate, /TARGET_MISMATCH/, loserOptions.env)
    denied(activate, /SOURCE_MISMATCH/, {...winnerEnv, MANTIS_MONGODB_DATABASE: sealedClone.MANTIS_MONGODB_DATABASE})
    const winnerDSN = new URL(winnerEnv.MANTIS_POSTGRES_DSN)
    winnerDSN.searchParams.delete('pool_max_conns')
    const winnerSQL = text => execFileSync('psql', [winnerDSN.href, '-X', '-At', '-v', 'ON_ERROR_STOP=1', '-c', text], winnerOptions).trim()
    winnerSQL(`ALTER TABLE mantis.plan_import_conflicts DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.plan_import_conflicts SET reviewed_by='different-owner' WHERE ${reviewedFilter};
      ALTER TABLE mantis.plan_import_conflicts ENABLE TRIGGER mantis_staged_write_fence`)
    denied(activate, /TARGET_MISMATCH.*plan_import_conflicts/, winnerEnv)
    winnerSQL(`ALTER TABLE mantis.plan_import_conflicts DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.plan_import_conflicts SET reviewed_by='owner' WHERE ${reviewedFilter};
      ALTER TABLE mantis.plan_import_conflicts ENABLE TRIGGER mantis_staged_write_fence`)
    const oldGraphID = refs.historicalGraph.result.snapshot.id
    const newGraphID = refs.currentGraph.result.snapshot.id
    winnerSQL(`ALTER TABLE mantis.repository_graph_targets DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.repository_graph_targets SET current_snapshot_id='${oldGraphID}' WHERE branch='main';
      ALTER TABLE mantis.repository_graph_targets ENABLE TRIGGER mantis_staged_write_fence`)
    denied(activate, /TARGET_MISMATCH.*repository_graph_targets/, winnerEnv)
    winnerSQL(`ALTER TABLE mantis.repository_graph_targets DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.repository_graph_targets SET current_snapshot_id='${newGraphID}' WHERE branch='main';
      ALTER TABLE mantis.repository_graph_targets ENABLE TRIGGER mantis_staged_write_fence`)
    winnerSQL(`ALTER TABLE mantis.memory_file_pins DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.memory_file_pins SET pinned_at=pinned_at+interval '1 second';
      ALTER TABLE mantis.memory_file_pins ENABLE TRIGGER mantis_staged_write_fence`)
    denied(activate, /TARGET_MISMATCH.*memory_file_pins/, winnerEnv)
    winnerSQL(`ALTER TABLE mantis.memory_file_pins DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.memory_file_pins SET pinned_at=pinned_at-interval '1 second';
      ALTER TABLE mantis.memory_file_pins ENABLE TRIGGER mantis_staged_write_fence`)
    winnerSQL(`ALTER TABLE mantis.memory_tombstones DISABLE TRIGGER mantis_staged_write_fence;
      ALTER TABLE mantis.memory_tombstones DISABLE TRIGGER memory_search_delete_change;
      UPDATE mantis.memory_tombstones SET through_version=1 WHERE ${indexFilter};
      ALTER TABLE mantis.memory_tombstones ENABLE TRIGGER memory_search_delete_change;
      ALTER TABLE mantis.memory_tombstones ENABLE TRIGGER mantis_staged_write_fence`)
    denied(activate, /TARGET_MISMATCH.*memory_tombstones/, winnerEnv)
    winnerSQL(`ALTER TABLE mantis.memory_tombstones DISABLE TRIGGER mantis_staged_write_fence;
      ALTER TABLE mantis.memory_tombstones DISABLE TRIGGER memory_search_delete_change;
      UPDATE mantis.memory_tombstones SET through_version=2 WHERE ${indexFilter};
      ALTER TABLE mantis.memory_tombstones ENABLE TRIGGER memory_search_delete_change;
      ALTER TABLE mantis.memory_tombstones ENABLE TRIGGER mantis_staged_write_fence`)
    winnerSQL(`ALTER TABLE mantis.plan_documents DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.plan_documents SET media_type='application/octet-stream' WHERE ${historyFilter} AND version=1;
      ALTER TABLE mantis.plan_documents ENABLE TRIGGER mantis_staged_write_fence`)
    denied(activate, /TARGET_MISMATCH.*plan_documents/, winnerEnv)
    winnerSQL(`ALTER TABLE mantis.plan_documents DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.plan_documents SET media_type='text/plain' WHERE ${historyFilter} AND version=1;
      ALTER TABLE mantis.plan_documents ENABLE TRIGGER mantis_staged_write_fence`)
    winnerSQL(`ALTER TABLE mantis.tasks DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.tasks SET title='Drift after source seal' WHERE id='${task.id}';
      ALTER TABLE mantis.tasks ENABLE TRIGGER mantis_staged_write_fence`)
    denied(activate, /TARGET_MISMATCH.*tasks/, winnerEnv)
    winnerSQL(`ALTER TABLE mantis.tasks DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.tasks SET title='Ready target preserves original title' WHERE id='${task.id}';
      ALTER TABLE mantis.tasks ENABLE TRIGGER mantis_staged_write_fence`)
    winnerSQL(`ALTER TABLE mantis.plan_stage_files DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.plan_stage_files SET path='design.md';
      ALTER TABLE mantis.plan_stage_files ENABLE TRIGGER mantis_staged_write_fence`)
    denied(activate, /TARGET_MISMATCH.*plan_stage_files/, winnerEnv)
    winnerSQL(`ALTER TABLE mantis.plan_stage_files DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.plan_stage_files SET path='tasks.md';
      ALTER TABLE mantis.plan_stage_files ENABLE TRIGGER mantis_staged_write_fence`)
    winnerSQL(`ALTER TABLE mantis.rules DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.rules SET body=convert_to('Drift after the source seal','UTF8') WHERE slug='${ruleSlug}' AND version=2;
      ALTER TABLE mantis.rules ENABLE TRIGGER mantis_staged_write_fence`)
    denied(activate, /TARGET_MISMATCH.*rules/, winnerEnv)
    winnerSQL(`ALTER TABLE mantis.rules DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.rules SET body=decode('${Buffer.from(latestRule.body).toString('hex')}','hex') WHERE slug='${ruleSlug}' AND version=2;
      ALTER TABLE mantis.rules ENABLE TRIGGER mantis_staged_write_fence`)
    winnerSQL(`ALTER TABLE mantis.rule_sync_states DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.rule_sync_states SET manifest_digest=repeat('0',64);
      ALTER TABLE mantis.rule_sync_states ENABLE TRIGGER mantis_staged_write_fence`)
    denied(activate, /TARGET_MISMATCH.*rule_sync_states/, winnerEnv)
    winnerSQL(`ALTER TABLE mantis.rule_sync_states DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.rule_sync_states SET manifest_digest='${modern.receipts[1].manifest_digest}';
      ALTER TABLE mantis.rule_sync_states ENABLE TRIGGER mantis_staged_write_fence`)
    winnerSQL(`ALTER TABLE mantis.repository_ref_grants DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.repository_ref_grants SET branch='review';
      ALTER TABLE mantis.repository_ref_grants ENABLE TRIGGER mantis_staged_write_fence`)
    denied(activate, /TARGET_MISMATCH.*repository_ref_grants/, winnerEnv)
    winnerSQL(`ALTER TABLE mantis.repository_ref_grants DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.repository_ref_grants SET branch='feature/ref';
      ALTER TABLE mantis.repository_ref_grants ENABLE TRIGGER mantis_staged_write_fence`)
    winnerSQL(`ALTER TABLE mantis.mongo_project_grant_epochs DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.mongo_project_grant_epochs SET epoch=3;
      ALTER TABLE mantis.mongo_project_grant_epochs ENABLE TRIGGER mantis_staged_write_fence`)
    denied(activate, /TARGET_MISMATCH.*mongo_project_grant_epochs/, winnerEnv)
    assert.deepEqual(winnerStatus(), winner)
    winnerSQL(`ALTER TABLE mantis.mongo_project_grant_epochs DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.mongo_project_grant_epochs SET epoch=2;
      ALTER TABLE mantis.mongo_project_grant_epochs ENABLE TRIGGER mantis_staged_write_fence`)
    const winnerHub = success === 0 ? target : await boot('audit', readyTenant, 'postgres', peerEnv)
    winnerSQL(`CREATE FUNCTION mantis.fixture_fail_activation() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        IF EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid='mantis.tasks'::regclass AND tgname='mantis_staged_write_fence') THEN
          RAISE EXCEPTION USING ERRCODE='P0472', MESSAGE='fixture did not reach the write transfer';
        END IF;
        RAISE EXCEPTION USING ERRCODE='P0471', MESSAGE='fixture failed before recording activation';
      END $$;
      CREATE TRIGGER fixture_fail_activation BEFORE UPDATE ON mantis.cutover_target_stage
      FOR EACH STATEMENT EXECUTE FUNCTION mantis.fixture_fail_activation()`)
    denied(activate, /SQLSTATE P0471/, winnerEnv)
    winnerSQL('DROP TRIGGER fixture_fail_activation ON mantis.cutover_target_stage; DROP FUNCTION mantis.fixture_fail_activation()')
    assert.deepEqual(winnerStatus(), winner)
    const afterSeal = {...args, request_id: 'new-target-write', title: 'First write after activation'}
    assert.equal((await api(winnerHub, '/tasks/create', owner, afterSeal, 409)).code, 'STORAGE_FROZEN')
    const activations = await Promise.all([runTransfer(activate, winnerEnv), runTransfer(activate, winnerEnv)])
    for (const result of activations) assert.equal(result.status, 0, result.stderr)
    const activation = JSON.parse(activations[0].stdout)
    assert.deepEqual(JSON.parse(activations[1].stdout), activation)
    assert.equal(activation.phase, 'active')
    assert.deepEqual(activation.mongo_seal, seal)
    assert.equal(activation.activation.target_id, winner.target_id)
    assert.equal(activation.activation.source_sealed_at, seal.sealed_at)
    assert.deepEqual(winnerStatus(), activation)
    assert.deepEqual(await api(winnerHub, '/tasks/create', owner, args), task)
    const newTask = await api(winnerHub, '/tasks/create', owner, afterSeal)
    assert.notEqual(newTask.id, task.id)
    assert.deepEqual(JSON.parse(execFileSync(binary, activate, winnerOptions)), activation)
    const freshHub = await boot('audit', readyTenant, 'postgres', winnerEnv)
    await verifyGraphCutover(freshHub, owner, worker, refs)
    const refTarget = await verifyRepositoryRefCutover(freshHub, owner, worker, retired.token, refs)
    const reviewGraph = await api(freshHub, refs.pendingGraph.path, owner, refs.pendingGraph.input)
    assert.equal(reviewGraph.current_for_branch, true)
    assert.deepEqual((await queryCutoverGraph(freshHub, worker.token, refs, 'branch', {branch: 'review'})).nodes.map(node => node.name), ['Entry', 'Review'])
    assert.equal((await queryCutoverGraph(freshHub, worker.token, refs, 'branch', {branch: 'feature/ref'}, 403)).code, 'FORBIDDEN')
    assert.deepEqual(await api(freshHub, '/tasks/create', owner, afterSeal), newTask)
    const ref = {project: readyProject, name: draft.name}
    assert.deepEqual(await api(freshHub, '/documents/get', worker.token, {...ref, version: 1}), {...firstDoc, content: draft.content})
    assert.deepEqual(await api(freshHub, '/documents/get', worker.token, ref), {...latestDoc, content: latestDraft.content})
    assert.deepEqual(await api(freshHub, '/documents/get', worker.token, {...ref, task_id: task.id}), {...taskDoc, content: draft.content})
    assert.equal((await api(freshHub, '/documents/get', current.token, ref, 403)).code, 'FORBIDDEN')
    const beforeReplay = await api(freshHub, `/projects/${readyProject}/snapshot`, owner)
    assert.deepEqual(await api(freshHub, '/memory/get', worker.token, memoryRef), originalMemory)
    assert.deepEqual(await api(freshHub, '/memory/history', worker.token, memoryRef), [originalMemory])
    assert.equal((await api(freshHub, '/memory/get', worker.token, {...memoryRef, version: 1}, 404)).code, 'NOT_FOUND')
    assert.equal((await api(freshHub, '/memory', worker.token, firstMemory, 404)).code, 'NOT_FOUND')
    assert.deepEqual(await api(freshHub, '/memory', worker.token, currentMemory), originalMemory)
    assert.deepEqual(await api(freshHub, '/memory/delete', worker.token, removeMemory), originalDeletion)
    assert.deepEqual(await api(freshHub, '/memory/get', worker.token,
      {project: readyProject, scope: 'agent', key: privateMemory.key}), originalPrivate)
    assert.deepEqual(await api(freshHub, '/memory/get', current.token,
      {project: reviewProject, scope: 'project', key: otherMemory.key}), originalOtherMemory)
    assert.deepEqual(await api(freshHub, '/memory/get', worker.token,
      {project: readyProject, scope: 'task', task_id: task.id, key: taskMemory.key}), originalTaskMemory)
    assert.deepEqual((await api(freshHub, '/memory/search', worker.token, {project: readyProject, scope: 'project', text: 'Active migration'})).map(row => row.key),
      [memoryRef.key])
    assert.deepEqual(await api(freshHub, '/memory/search', worker.token, {project: readyProject, scope: 'project', text: 'Retired second'}), [])
    assert.deepEqual(await api(freshHub, '/documents', worker.token, draft), firstDoc)
    assert.deepEqual(await api(freshHub, '/documents', owner, {...draft, task_id: task.id, request_id: 'migration-task-doc'}), taskDoc)
    assert.equal((await api(freshHub, '/documents', worker.token, {...draft, content: latestDraft.content}, 409)).code, 'CONFLICT')
    assert.deepEqual(await api(freshHub, '/memory/files/sync', owner, firstFileEdit), originalSync)
    assert.deepEqual(await api(freshHub, '/memory/files/sync', owner, staleFileEdit), originalConflict)
    assert.deepEqual(await api(freshHub, '/memory/files/conflicts/resolve', owner, reviewFileEdit), originalFileReview)
    assert.deepEqual(await api(freshHub, '/memory/files/sync', owner, pendingEdit), pendingConflict)
    assert.equal((await api(freshHub, '/memory/files/sync', owner, {...staleFileEdit, content: 'Different replay'}, 409)).code, 'CONFLICT')
    assert.equal((await api(freshHub, '/memory/files/sync', worker.token, staleFileEdit, 403)).code, 'FORBIDDEN')
    const pendingRef = {project: readyProject, conflict_id: pendingConflict.conflict_id}
    assert.equal((await api(freshHub, '/memory/files/conflicts/get', owner, pendingRef)).incoming, pendingEdit.content)
    const pendingList = await api(freshHub, '/memory/files/conflicts/list', owner, {project: readyProject, machine: 'transfer'})
    assert.deepEqual(pendingList.items.map(row => row.conflict_id), [pendingConflict.conflict_id])
    assert.equal((await api(freshHub, `/projects/${readyProject}/snapshot`, owner)).event_cursor, beforeReplay.event_cursor)
    const resolvedAfterCutover = await api(freshHub, '/memory/files/conflicts/resolve', owner, {...pendingRef,
      expected_version: 3, resolution: 'incoming', request_id: 'file-transfer-resolve-on-target'})
    assert.equal(resolvedAfterCutover.head.version, 4)
    assert.equal((await api(freshHub, '/memory/files/get', owner, syncedFile)).body, pendingEdit.content)
    winnerSQL(`UPDATE mantis.memory_entries SET created_at=statement_timestamp()-interval '2 hours'
      WHERE project_id='ready-project' AND scope='file' AND memory_key='transfer/CLAUDE.md' AND version=1`)
    const retention = {project: readyProject, file_keep_versions: 1, file_max_age_hours: 1, apply: true}
    assert.equal((await api(freshHub, '/memory/files/retention', owner, retention)).file_versions, 0)
    assert.equal((await api(freshHub, '/memory/files/get', owner, {...pinnedFile, version: 1})).body, 'Pinned guide')
    await api(freshHub, '/memory/files/pin', owner, {...pinnedFile, version: 1, pinned: false})
    assert.equal((await api(freshHub, '/memory/files/retention', owner, retention)).file_versions, 1)
    assert.equal((await api(freshHub, '/memory/files/get', owner, {...pinnedFile, version: 1}, 404)).code, 'NOT_FOUND')
    assert.equal((await api(freshHub, '/memory/files/get', owner, {...reapedFile, version: 1}, 404)).code, 'NOT_FOUND')
    await api(freshHub, '/memory/files', owner, {...reapedFile, content: 'New target file version', expected_version: 2})
    winnerSQL(`UPDATE mantis.memory_entries SET created_at=statement_timestamp()-interval '2 hours'
      WHERE project_id='ready-project' AND scope='file' AND memory_key='transfer/memory/retention-fixture.md' AND version=2`)
    const beforeRetentionReplay = await api(freshHub, `/projects/${readyProject}/snapshot`, owner)
    assert.equal((await api(freshHub, '/knowledge/retention', owner, {...firstRetention, apply: false})).file_versions, 1)
    assert.deepEqual(await api(freshHub, '/knowledge/retention', owner, firstRetention), originalRetention)
    assert.equal((await api(freshHub, '/knowledge/retention', owner, {...firstRetention, limit: 3}, 409)).code, 'CONFLICT')
    assert.equal((await api(freshHub, '/knowledge/retention', worker.token, firstRetention, 403)).code, 'FORBIDDEN')
    assert.equal((await api(freshHub, '/knowledge/retention', retired.token, firstRetention, 401)).code, 'UNAUTHORIZED')
    assert.equal((await api(freshHub, `/projects/${readyProject}/snapshot`, owner)).event_cursor, beforeRetentionReplay.event_cursor)
    assert.equal((await api(freshHub, '/memory/files/get', owner, {...reapedFile, version: 2})).version, 2)
    assert.equal((await api(freshHub, '/knowledge/retention', owner, {...firstRetention, request_id: 'new-target-retention'})).file_versions, 1)
    assert.equal((await api(freshHub, '/memory/files/get', owner, {...reapedFile, version: 2}, 404)).code, 'NOT_FOUND')
    assert.equal((await api(freshHub, '/whoami', retired.token, undefined, 401)).code, 'UNAUTHORIZED')
    assert.equal((await api(freshHub, '/memory/get', retired.token, memoryRef, 401)).code, 'UNAUTHORIZED')
    assert.equal((await api(freshHub, '/memory/get', current.token, memoryRef, 403)).code, 'FORBIDDEN')
    const observer = await api(freshHub, '/agents', owner, {project: readyProject, name: 'Memory privacy observer', scope: 'read'})
    assert.equal((await api(freshHub, '/memory/get', observer.token,
      {project: readyProject, scope: 'agent', key: privateMemory.key, owner: worker.agent_id}, 403)).code, 'FORBIDDEN')
    await api(freshHub, `/projects/${reviewProject}/snapshot`, current.token)
    assert.equal((await api(freshHub, `/projects/${readyProject}/snapshot`, current.token, undefined, 403)).code, 'FORBIDDEN')
    assert.equal((await api(freshHub, '/tasks/create', current.token,
      {project: reviewProject, request_id: 'read-scope-no-write', title: 'Must be rejected'}, 403)).code, 'FORBIDDEN')
    const held = await api(freshHub, '/tasks/claim', worker.token, {project: readyProject, task_id: task.id, request_id: 'target-claim'})
    assert.ok(Date.parse(held.lease_until) >= Number(preservedClock) * 1000 + 30 * 60 * 1000)
    const handed = await api(freshHub, '/tasks/handoff', worker.token, {project: readyProject, task_id: task.id,
      claim_token: held.claim_token, lease_generation: held.lease_generation, to_status: 'review', note: 'Target finished migrated task', request_id: 'target-handoff'})
    const reviewed = await api(freshHub, '/tasks/review', owner, {project: readyProject, task_id: task.id, verdict: 'approve',
      expected_submission_revision: handed.task.submission_revision, review_request_id: 'target-approval'})
    assert.equal(reviewed.status, 'done')
    assert.equal((await api(restartedSource, '/tasks/create', owner, afterSeal, 409)).code, 'STORAGE_FROZEN')
    const loserHub = success === 0 ? await boot('audit', readyTenant, 'postgres', peerEnv) : target
    assert.equal((await api(loserHub, '/tasks/create', owner, afterSeal, 409)).code, 'STORAGE_FROZEN')
    assert.deepEqual(JSON.parse(execFileSync(binary, ['db-cutover', 'target-status'], loserOptions)), loser)
    assert.deepEqual(await api(freshHub, '/rules/resolve', worker.token, pinnedRules), originalPinnedRules)
    assert.deepEqual(await api(freshHub, '/rules/resolve', current.token, followingRules), originalFollowingRules)
    assert.equal((await api(freshHub, '/rules/resolve', current.token, pinnedRules, 403)).code, 'FORBIDDEN')
    assert.equal((await api(freshHub, '/rules/resolve', retired.token, followingRules, 401)).code, 'UNAUTHORIZED')
    const newRule = await api(freshHub, '/rules', owner, {slug: ruleSlug, body: 'Checks published after migration.'})
    assert.equal(newRule.version, 3)
    assert.deepEqual(await api(freshHub, '/rules/resolve', worker.token, pinnedRules), originalPinnedRules)
    const newFollowingRules = await api(freshHub, '/rules/resolve', current.token, followingRules)
    assert.deepEqual(newFollowingRules.rules, [newRule])
    const ruleTarget = await verifyModernRuleCutover(freshHub, modern, owner, worker.token, current.token)
    const beforePlanReplay = (await api(freshHub, `/projects/${readyProject}/snapshot`, owner)).event_cursor
    assert.deepEqual(await api(freshHub, planConflicts.pendingPath, owner), [planConflicts.pending])
    assert.deepEqual(await mcpTool(freshHub, owner, 'list_openspec_import_conflicts',
      {project: readyProject, change: openSpec.partial.ref.change}), [planConflicts.pending])
    assert.equal((await api(freshHub, planConflicts.pendingPath, worker.token, undefined, 403)).code, 'FORBIDDEN')
    assert.deepEqual(await api(freshHub, planConflicts.reviewedPath, owner), [])
    assert.equal((await api(freshHub, planConflicts.apply, owner, planConflicts.badApply, 409)).code, 'CONFLICT')
    const [reopened] = await api(freshHub, planConflicts.reviewedPath, owner)
    assert.deepEqual({...reopened, last_seen: planConflicts.reviewed.last_seen}, planConflicts.reviewed)
    assert.ok(Date.parse(reopened.last_seen) >= Date.parse(planConflicts.audit.reviewed_at))
    await api(freshHub, planConflicts.review, owner, planConflicts.reviewInput)
    assert.deepEqual(await api(freshHub, '/openspec/stages/preview', owner, openSpec.completed.ref), openSpec.completedView)
    assert.deepEqual(await api(freshHub, '/openspec/import/apply', owner, openSpec.originalApply), openSpec.publication)
    assert.equal((await api(freshHub, '/openspec/import/apply', worker.token, openSpec.originalApply, 403)).code, 'FORBIDDEN')
    assert.deepEqual(await api(freshHub, '/openspec/import/preview', owner, openSpec.draft), openSpec.draftView)
    assert.equal((await api(freshHub, `/projects/${readyProject}/snapshot`, owner)).event_cursor, beforePlanReplay)
    assert.equal((await api(freshHub, '/openspec/stages', owner, openSpec.partial.input)).stage_id, openSpec.partial.ref.stage_id)
    await api(freshHub, '/openspec/stages/files', owner, openSpec.partial.file('design.md'))
    const resumedView = await api(freshHub, '/openspec/stages/preview', owner, openSpec.partial.ref)
    assert.equal(resumedView.files.length, 2)
    const resumed = await api(freshHub, '/openspec/import/apply', owner, openSpec.applyInput(openSpec.partial.ref.change, resumedView))
    assert.equal(resumed.tasks[0].title, '1.1 Resume the original upload')
    const appliedDraft = await api(freshHub, '/openspec/import/apply', owner, openSpec.applyInput(openSpec.draft.change, openSpec.draftView))
    assert.equal(appliedDraft.tasks[0].title, '1.1 Apply the frozen preview')
    const planHistory = `/projects/${readyProject}/changes/${openSpec.originalApply.change}/imports`
    const publishedHistory = await api(freshHub, planHistory, owner)
    assert.equal(publishedHistory[0].import_id, openSpec.originalApply.import_id)
    console.log('MongoDB OpenSpec migration verified rollback, target drift rejection, publication replay, and original upload continuation')
    const activeBackup = join(work, 'active-postgres-backup')
    const restoredDirectory = join(work, 'isolated-active-restore')
    execFileSync(binary, ['db-backup', '-driver', 'postgres', '-out', activeBackup], winnerOptions)
    const duplicateEnv = {...winnerEnv, MANTIS_POSTGRES_DSN: process.env.MANTIS_MONGO_ACTIVATED_COPY_DSN,
      MANTIS_GRAPH_BLOB_DIR: join(restoredDirectory, 'graphs')}
    const duplicateOptions = {...winnerOptions, env: duplicateEnv}
    execFileSync(binary, ['db-restore', '-driver', 'postgres', '-backup', activeBackup, '-out', restoredDirectory], duplicateOptions)
    assert.equal(graphObjectFiles(duplicateEnv.MANTIS_GRAPH_BLOB_DIR).length, 4)
    const restoredActivation = JSON.parse(execFileSync(binary, ['db-cutover', 'target-status'], duplicateOptions))
    assert.equal(restoredActivation.phase, 'copy-frozen')
    assert.notEqual(restoredActivation.target_id, winner.target_id)
    assert.deepEqual(restoredActivation.mongo_seal, seal)
    assert.deepEqual(restoredActivation.activation, activation.activation)
    denied(activate, /TARGET_MISMATCH/, duplicateEnv)
    const duplicateHub = await boot('audit', readyTenant, 'postgres', duplicateEnv)
    assert.deepEqual(await api(duplicateHub, planConflicts.pendingPath, owner), [planConflicts.pending])
    assert.deepEqual(await api(duplicateHub, planConflicts.reviewedPath, owner), [])
    console.log('MongoDB OpenSpec conflicts verified independent encryption, atomic augmentation, review provenance, Owner scope, reopening, and native restore')
    assert.deepEqual((await queryCutoverGraph(duplicateHub, owner, refs, 'default')).nodes.map(node => node.name), ['Entry', 'Baseline'])
    assert.deepEqual((await queryCutoverGraph(duplicateHub, worker.token, refs, 'branch', {branch: 'review'})).nodes.map(node => node.name), ['Entry', 'Review'])
    console.log('MongoDB graph migration verified atomic object cleanup, original publication replay, scoped queries, and native restore')
    assert.deepEqual(await api(duplicateHub, planHistory, owner), publishedHistory)
    assert.deepEqual(await api(duplicateHub, refs.branchesPath, worker.token), refTarget.workerInventory)
    assert.deepEqual(await api(duplicateHub, refs.policyPath, owner), refTarget.latestPolicy)
    assert.deepEqual(await api(duplicateHub, '/tasks/create', owner, afterSeal), newTask)
    assert.deepEqual(await api(duplicateHub, '/documents/get', worker.token, {...ref, version: 1}), {...firstDoc, content: draft.content})
    assert.deepEqual(await api(duplicateHub, '/knowledge/retention', owner, firstRetention), originalRetention)
    assert.deepEqual(await api(duplicateHub, '/rules/resolve', worker.token, pinnedRules), originalPinnedRules)
    assert.deepEqual(await api(duplicateHub, '/rules/resolve', current.token, followingRules), newFollowingRules)
    assert.deepEqual(await api(duplicateHub, '/rules/resolve', current.token, modern.following), ruleTarget.following)
    assert.deepEqual(await api(duplicateHub, '/rules/workspaces/status', worker.token, modern.workspace), ruleTarget.status)
    assert.equal((await api(duplicateHub, '/tasks/create', owner, {...afterSeal, request_id: 'copy-new-write'}, 409)).code, 'STORAGE_FROZEN')
    assert.equal(winnerSQL(`SELECT extract(epoch FROM observed_at) FROM mantis.mongo_project_clock_floors WHERE project_id='ready-project'`), preservedClock)
    assert.equal(winnerSQL('SELECT epoch FROM mantis.mongo_project_grant_epochs'), '2')
    assert.equal(winnerSQL('SELECT epoch FROM mantis.mongo_credential_grant_epochs'), '2')
    console.log('MongoDB grant epochs verified old-token revocation, original scope, exact epochs and staged drift rejection')
    console.log('MongoDB protected documents verified independent keys, historical content, receipt replay, rollback and write authority')
    console.log('MongoDB memory migration verified history, retirement, search, source receipts, rebuilt keys, access and atomic rollback')
    console.log('MongoDB file sync migration verified original receipts, protected conflict candidates, pin provenance and retention')
    console.log('MongoDB knowledge retention verified original completed receipt, pending fences, atomic restaging, and no repeated deletion')
    console.log('MongoDB legacy rules verified byte-exact versions, atomic restaging, pinned and following policies, authorization and native restore')
    console.log('MongoDB modern rules verified complete publication history, scoped rules, delegation, workspace replay and native restore')
    console.log('MongoDB repository refs verified historical observations and authorization receipts, branch revocation, Agent presence and native restore')
    console.log('MongoDB activation verified exact live seal, drift and transaction rollback, one writable target and native restore identity')
  }

  async function verifyClockSkew() {
    const tenant = 'clock-skew-team', project = 'clock-skew-project', operation = 'migrate-clock-skew'
    const config = {...env, MANTIS_TENANT_ID: tenant, MANTIS_POSTGRES_DSN: process.env.MANTIS_MONGO_CLOCK_SKEW_DSN}
    const options = {env: config, encoding: 'utf8', timeout: 30_000}
    const run = args => JSON.parse(execFileSync(binary, args, options))
    const source = await boot('audit', tenant, 'mongodb', config)
    await api(source, '/projects', owner, {id: project, deps_unblock_on: 'done'})
    fixtureAdmin('set-fixture-future-clock')
    const freezeArgs = ['db-mongo-freeze', '-tenant', tenant]
    const frozen = run([...freezeArgs, '-action', 'begin', '-operation', operation, '-epoch', '1'])
    const directory = join(work, 'skew-frozen-backup')
    run(['db-backup', '-driver', 'mongodb', '-out', directory, '-backup-key-file', key])
    execFileSync(binary, ['init', '-driver', 'postgres'], options)
    const base = ['-tenant', tenant, '-operation', operation, '-backup', directory, '-backup-key-file', key]
    const staged = run(['db-mongo-stage', ...base])
    assert.equal(staged.copied.mongo_project_clock_floors, 1)
    assert.equal(staged.copied.repository_graph_snapshots, undefined)
    assert.deepEqual(staged.deferred ?? {}, {})
    for (const command of ['db-mongo-ready', 'db-mongo-seal']) {
      const denied = spawnSync(binary, [command, ...base, '-target-id', staged.target_id], options)
      assert.equal(denied.status, 1)
      assert.match(denied.stderr, /TARGET_CLOCK_BEHIND/)
      assert.equal(denied.stdout, '')
    }
    assert.deepEqual(run(freezeArgs), frozen)
    assert.deepEqual(run(['db-cutover', 'target-status']), staged)
    const thawed = run([...freezeArgs, '-action', 'cancel', '-operation', operation, '-epoch', String(frozen.epoch)])
    assert.equal(thawed.phase, 'writable')
    console.log('MongoDB project clock verified preserved timestamps, existing Agent lease, and rejection of a lagging target before seal')
  }

  cannotFreeze(/VERSION_CONFLICT/, 'cancel', frozen.epoch, 'another-operation')
  const resumed = freeze('cancel', frozen.epoch)
  assert.equal(resumed.phase, 'writable')
  assert.equal(resumed.epoch, frozen.epoch + 1)
  assert.deepEqual(freeze('cancel', frozen.epoch), resumed)
  cannotFreeze(/VERSION_CONFLICT/, 'begin', writable.epoch)
  cannotVerify(env, /SOURCE_MISMATCH/)
  assert.ok((await api(restarted, '/tasks/create', agent.token, {...create, request_id: 'after-thaw'})).id)
  console.log('MongoDB frozen source verified: clone rejected, tenant digest matched, receipt drift rejected, and original epoch thawed')
}

try {
  const mongoInit = join(work, 'mongo-fixture-admin')
  execFileSync('go', ['build', '-o', mongoInit, fileURLToPath(new URL('./mongodb-fixture-admin.go', import.meta.url))], {
    cwd: join(root, 'mantis'), stdio: 'inherit',
  })
  const ca = work + '/ca.pem'
  const key = work + '/server.key'
  const cert = work + '/server.crt'
  const csr = work + '/server.csr'
  const leaf = work + '/server.pem'
  const ext = work + '/server.cnf'
  writeFileSync(ext, 'subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth,clientAuth\n')
  function openssl(args) { execFileSync('openssl', args, {stdio: 'ignore'}) }
  openssl(['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', work + '/ca.key', '-out', ca, '-days', '1', '-subj', '/CN=Mantis Test CA'])
  openssl(['req', '-new', '-newkey', 'rsa:2048', '-nodes', '-keyout', key, '-out', csr, '-subj', '/CN=mantis-fixture'])
  openssl(['x509', '-req', '-in', csr, '-CA', ca, '-CAkey', work + '/ca.key', '-CAcreateserial', '-days', '1', '-out', cert, '-extfile', ext])
  writeFileSync(leaf, Buffer.concat([readFileSync(cert), readFileSync(key)]), {mode: 0o600})
  const plainURI = 'mongodb://'
  const keyFile = work + '/content-keys.json'
  writeFileSync(keyFile, JSON.stringify({active: 'fixture-v1', keys: {'fixture-v1': randomBytes(32).toString('base64')}}), { mode: 0o600 })
  function freePort() {
    return new Promise((resolve, reject) => {
      const sock = createServer()
      sock.once('error', reject)
      sock.listen(0, '127.0.0.1', () => {
        const address = sock.address()
        sock.close(() => resolve(address.port))
      })
    })
  }
  const ports = []
  for (let i = 0; i < 3; i++) {
    let port
    do { port = await freePort() } while (ports.includes(port))
    ports.push(port)
  }
  const addresses = ports.map(port => '127.0.0.1:' + port)
  const owner = randomBytes(32).toString('hex')
  const mongoGraphDirectory = join(work, 'mongo-graphs')
  mkdirSync(mongoGraphDirectory, {mode: 0o700})
  const env = {
    ...Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.startsWith('MANTIS_'))),
    MANTIS_MONGODB_URI: plainURI + addresses.join(',') + '/?replicaSet=mantis-native&tls=true&tlsCAFile=' + encodeURIComponent(ca),
    MANTIS_FIXTURE_CA: ca,
    MANTIS_MONGODB_DATABASE: 'mantis_contract',
    MANTIS_TENANT_ID: 'mongo-contract',
    MANTIS_OWNER_TOKEN: owner,
    MANTIS_CONTENT_KEY_FILE: keyFile,
    MANTIS_GRAPH_BLOB_DIR: mongoGraphDirectory,
  }
  function start(cmd, args, options) {
    const child = spawn(cmd, args, options)
    const exit = new Promise(resolve => {
      child.once('exit', (code, signal) => resolve({code, signal}))
      child.once('error', error => resolve({error}))
    })
    childProcesses.unshift({ child, exit })
    return { child, exit }
  }
  async function boot(mode, tenant = env.MANTIS_TENANT_ID, driver = 'mongodb', baseEnv = env) {
    const { child, exit } = start(binary, ['serve', '-driver', driver, '-listen', '127.0.0.1:0', '-print-address', '-parent-stdin'], {
      env: { ...baseEnv, MANTIS_TENANT_ID: tenant, MANTIS_MONGODB_SCHEMA_MODE: mode, MANTIS_POSTGRES_SCHEMA_MODE: mode },
      stdio: ['pipe', 'pipe', 'inherit'],
    })
    const lines = createInterface({ input: child.stdout })
    try {
      const address = await Promise.race([lines[Symbol.asyncIterator]().next(), exit, delay(30_000, false, { ref: false })])
      assert.match(address?.value ?? '', /^127\.0\.0\.1:\d+$/, 'Hub could not start in ' + mode + ' mode')
      return 'http://' + address.value
    } finally {
      lines.close()
    }
  }
  function canConnect(port) {
    return new Promise(resolve => {
      const socket = connect({port, host: '127.0.0.1'})
      socket.setTimeout(500, () => { socket.destroy(); resolve(false) })
      socket.once('error', () => resolve(false))
      socket.once('connect', () => { socket.end(); resolve(true) })
    })
  }
  const members = []
  for (const [id, port] of ports.entries()) {
    const member = work + '/member-' + id
    mkdirSync(member, { mode: 0o700 })
    members.push(start(embedded, ['--dbpath', member, '--bind_ip', '127.0.0.1', '--port', String(port),
      '--replSet', 'mantis-native', '--wiredTigerCacheSizeGB', '0.25',
      '--logpath', member + '/mongod.log', '--tlsMode', 'requireTLS',
      '--tlsCertificateKeyFile', leaf, '--tlsCAFile', ca, '--tlsAllowConnectionsWithoutCertificates'], { stdio: 'ignore' }))
  }
  let ready = false
  for (let attempt = 0; attempt < 50; attempt++) {
    if ((await Promise.all(ports.map(canConnect))).every(Boolean)) {
      ready = true
      break
    }
    await delay(200)
  }
  assert.ok(ready, 'native MongoDB did not listen on loopback')
  console.log(execFileSync(mongoInit, ['configure', ...addresses], {encoding: 'utf8', env}).trim())
  console.log('Fixture directory', work)
  const probe = JSON.parse(execFileSync(binary, ['db-probe', '-driver', 'mongodb'], {env, encoding: 'utf8'}))
  assert.equal(probe.tls_verified, true)
  assert.equal(probe.snapshot_read, true)
  assert.equal(probe.reported_data_members, 3)
  console.log(probe)
  for (const [label, uri] of [
    ['plaintext', env.MANTIS_MONGODB_URI.split('&tls=true')[0]],
    ['untrusted-CA', env.MANTIS_MONGODB_URI.split('&tlsCAFile=')[0]],
    ['skip-verification', env.MANTIS_MONGODB_URI + '&tlsInsecure=true'],
  ]) {
    const result = spawnSync(binary, ['db-probe', '-driver', 'mongodb'], {
      env: {...env, MANTIS_MONGODB_URI: uri}, encoding: 'utf8', timeout: 15_000
    })
    assert.equal(result.status, 1, label + ' must be rejected by the probe')
    console.log('Rejected:', label)
  }
  const first = await boot('auto')
  const second = await boot('audit')
  const read = async (url, route) => {
    const response = await fetch(url + '/api/hub/v1' + route, {
      headers: { Authorization: 'Bearer ' + owner },
      signal: AbortSignal.timeout(10_000),
    })
    assert.equal(response.status, 200)
    return response.json()
  }
  const create = await fetch(first + '/api/hub/v1/projects', {
    method: 'POST',
    headers: { Authorization: 'Bearer ' + owner, 'Content-Type': 'application/json' },
    body: JSON.stringify({ id: 'before-primary-change', deps_unblock_on: 'done' }),
    signal: AbortSignal.timeout(10_000),
  })
  assert.equal(create.status, 200)
  assert.ok((await read(second, '/projects')).some(project => project.id === 'before-primary-change'))
  const oldPrimary = execFileSync(mongoInit, ['primary', ...addresses], {encoding: 'utf8', env}).trim()
  const id = addresses.indexOf(oldPrimary)
  assert.notEqual(id, -1)
  assert.ok(members[id].child.kill('SIGKILL'))
  assert.equal((await members[id].exit).signal, 'SIGKILL')
  const newPrimary = execFileSync(mongoInit, ['after-loss', ...addresses], {
    encoding: 'utf8', env: {...env, MANTIS_FIXTURE_OLD_PRIMARY: oldPrimary}
  }).trim()
  assert.ok(addresses.includes(newPrimary) && newPrimary !== oldPrimary)
  console.log('Abrupt primary loss and re-election verified:', oldPrimary, '→', newPrimary)
  for (const endpoint of [first, second]) {
    assert.ok((await read(endpoint, '/projects')).some(project => project.id === 'before-primary-change'))
  }
  await verifyMongoWriteFreeze(first, second, boot, env, owner, action =>
    execFileSync(mongoInit, [action, ...addresses], {env, encoding: 'utf8', timeout: 15_000}))
  execFileSync(process.execPath, ['e2e/mantis/storage-contract.mjs', '--endpoints', first, second], {
    env: {
      ...env,
      MANTIS_CONTRACT_OWNER_TOKEN: owner,
      MANTIS_CONTRACT_ENGINE: 'mongodb',
      MANTIS_CONTRACT_TOPOLOGY: 'mongodb-three-member-loopback-tls-after-loss',
      MANTIS_CONTRACT_BINARY_SHA256: createHash('sha256').update(readFileSync(binary)).digest('hex'),
      ...(process.env.MANTIS_CONTRACT_REPORT && { MANTIS_CONTRACT_REPORT: resolve(process.env.MANTIS_CONTRACT_REPORT) }),
    },
    cwd: root,
    timeout: 150_000,
    stdio: 'inherit',
  })
  const backup = join(work, 'preflight-backup')
  const backupKey = join(work, 'preflight-key.json')
  writeFileSync(backupKey, JSON.stringify({active: 'preflight', keys: {preflight: randomBytes(32).toString('base64')}}), {mode: 0o600})
  execFileSync(binary, ['db-backup', '-driver', 'mongodb', '-out', backup, '-backup-key-file', backupKey], {
    env, encoding: 'utf8', timeout: 30_000,
  })
  const offlineEnv = Object.fromEntries(Object.entries(env).filter(([name]) => !name.startsWith('MANTIS_')))
  const rawReport = execFileSync(binary, ['db-mongo-inspect', '-tenant', env.MANTIS_TENANT_ID,
    '-backup', backup, '-backup-key-file', backupKey], {env: offlineEnv, encoding: 'utf8', timeout: 30_000})
  const preflight = JSON.parse(rawReport)
  assert.equal(preflight.phase, 'preflight')
  assert.equal(preflight.tenant, env.MANTIS_TENANT_ID)
  assert.match(preflight.manifest_sha256, /^[a-f0-9]{64}$/)
  assert.ok(preflight.projects >= 2 && preflight.tasks >= 1 && preflight.events >= 1)
  assert.ok(preflight.credentials >= 2 && preflight.plan_previews >= 1)
  assert.ok(preflight.agent_presence >= 1)
  assert.equal(preflight.legacy_rule_versions, 1)
  assert.equal(preflight.rule_sets, 1)
  assert.equal(preflight.knowledge_retention_receipts, 1)
  assert.ok(!rawReport.includes(owner) && !rawReport.includes(createHash('sha256').update(owner).digest('hex')))
  console.log('Offline MongoDB cutover preflight verified the authenticated snapshot, tenant and unmapped records')
  passed = true
} catch (error) {
  console.error('Test fixture logs retained at', work)
  throw error
} finally {
  for (const {child, exit} of childProcesses) {
    if (child.stdin) child.stdin.end()
    else child.kill('SIGTERM')
    if (!await Promise.race([exit, delay(3_000, false, {ref: false})])) {
      child.kill('SIGKILL')
      await exit
    }
  }
  if (passed) rmSync(work, { recursive: true, force: true })
}
