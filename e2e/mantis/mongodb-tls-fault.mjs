// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict'
import { spawn, execFileSync, spawnSync } from 'node:child_process'
import { createHash, randomBytes } from 'node:crypto'
import { existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, renameSync, rmSync, writeFileSync } from 'node:fs'
import { createServer } from 'node:net'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { createInterface } from 'node:readline'
import { setTimeout as delay } from 'node:timers/promises'
import { connect as connectTLS } from 'node:tls'
import { fileURLToPath } from 'node:url'
import { isDeepStrictEqual } from 'node:util'
import { verifyMongoChecklist } from './mongo-checklist.mjs'
import {seedRunnerCutover, startRunnerCutoverPlatform, verifyRunnerCutover} from './mongo-runner-cutover.mjs'
import { createSSHMembers, sshFixtureOptions } from './mongodb-ssh-members.mjs'

assert.equal(process.argv.length, 4, 'Usage: node e2e/mantis/mongodb-tls-fault.mjs <mongod> <mantis-hub>')
const [embedded, binary] = process.argv.slice(2).map(path => resolve(path))
const root = fileURLToPath(new URL('../../', import.meta.url))
const expectedPostgresVersion = readdirSync(join(root, 'mantis/hub/storage/postgres/migrations')).filter(name => /^\d{3}_.+\.sql$/.test(name)).length
const childProcesses = []
const onlyChecklist = process.env.MANTIS_MONGO_CHECKLIST_ONLY === '1'
const onlyReturnSeal = process.env.MANTIS_MONGO_RETURN_SEAL_ONLY === '1'
const onlyReconciliation = process.env.MANTIS_MONGO_RECONCILIATION_ONLY === '1'
const onlyAuthQuorum = process.env.MANTIS_MONGO_AUTH_QUORUM === '1'
const sshPeers = process.env.MANTIS_MONGO_SSH_PEERS?.trim()
const sshTargets = sshPeers ? sshPeers.split(/\s+/) : []
const sshOptions = sshFixtureOptions(sshTargets, process.env)
const {privateHosts, privatePort} = sshOptions
assert.ok(!sshTargets.length || onlyAuthQuorum, 'SSH members require MANTIS_MONGO_AUTH_QUORUM=1')
const privateMigration = privateHosts.length > 0 && Boolean(process.env.MANTIS_MONGO_STAGE_POSTGRES_DSN)
if (privateMigration) {
  for (const name of ['READY_POSTGRES', 'COMPETING_POSTGRES', 'ACTIVATED_COPY', 'RETURN_COPY', 'CLOCK_SKEW', 'RETURN_SEAL', 'RETURN_SEAL_COPY']) {
    assert.ok(process.env[`MANTIS_MONGO_${name}_DSN`], `Private round trip requires MANTIS_MONGO_${name}_DSN`)
  }
}
const onlyNotificationRelay = process.env.MANTIS_MONGO_NOTIFICATION_RELAY_ONLY === '1'
const mixedLegacyMongo = process.env.MANTIS_MONGO_MIXED_LEGACY_BINARY
const capacityReport = process.env.MANTIS_MONGO_CAPACITY_REPORT
const contractOutput = process.env.MANTIS_CONTRACT_REPORT
const capacityWeb = process.env.MANTIS_CAPACITY_WEB_DIR ?? join(root, 'mantis/web/dist')
const journalOverride = process.env.MANTIS_MONGO_CAPACITY_JOURNAL_MS
if (journalOverride !== undefined) {
  assert.ok(capacityReport && /^[1-9]\d{0,2}$/.test(journalOverride) && Number(journalOverride) <= 500,
    'MANTIS_MONGO_CAPACITY_JOURNAL_MS must be 1–500 and requires a capacity report')
}
assert.ok([onlyChecklist, onlyReturnSeal, onlyReconciliation, onlyNotificationRelay, mixedLegacyMongo, onlyAuthQuorum || capacityReport].filter(Boolean).length <= 1, 'Select at most one focused fixture')
if (capacityReport) {
  assert.ok(!existsSync(capacityReport), 'Provide a new MongoDB capacity report path')
  assert.ok(!contractOutput || resolve(contractOutput) !== resolve(capacityReport), 'Capacity and contract reports require distinct paths')
}
const work = mkdtempSync(join(tmpdir(), 'mantis-mongodb-tls-'))
let passed = false
let runnerPlatform
let sshMembers

async function prepareMixedMongoClaims(first, second, owner, fixtureAdmin, evidence) {
  const project = 'mixed-version-lease'
  async function api(endpoint, route, bearer, body) {
    const result = await fetch(endpoint + '/api/hub/v1' + route, {
      method: body === undefined ? 'GET' : 'POST',
      headers: {Authorization: 'Bearer ' + bearer, 'Content-Type': 'application/json'},
      body: body === undefined ? undefined : JSON.stringify(body),
      signal: AbortSignal.timeout(12_000),
    })
    const value = await result.json()
    assert.equal(result.status, 200, `${route}: ${value.code ?? ''}`)
    return value
  }
  await api(first, '/projects', owner, {id: project, deps_unblock_on: 'done'})
  const agent = await api(first, '/agents', owner, {project, name: 'Mixed version Agent', scope: 'write'})
  const targets = []
  for (const step of ['before-election', 'after-election', 'after-fallback']) {
    const task = await api(first, '/tasks/create', agent.token, {project, title: step, request_id: 'seed-' + step})
    targets.push({project, task_id: task.id, request_id: 'claim-' + step})
  }
  const status = () => JSON.parse(fixtureAdmin('mixed-primary-status'))
  const claim = (hub, command) => api(hub, '/tasks/claim', agent.token, command)
  const eventsRoute = `/projects/${project}/events?after=`
  const before = await api(first, eventsRoute + '0', owner)
  const firstLease = await claim(first, targets[0])
  assert.ok(firstLease.claim_token)
  const afterFirst = status()
  evidence.bulk_writes_on_8 = afterFirst.bulk_writes - evidence.upgraded.bulk_writes
  assert.equal(evidence.bulk_writes_on_8, 1)
  assert.equal(afterFirst.bulk_write_failures, evidence.upgraded.bulk_write_failures)
  return async () => {
    const legacy = status()
    assert.match(legacy.version, /^7\.0\./)
    assert.equal(legacy.feature_compatibility, '7.0')
    evidence.replacement = legacy
    evidence.legacy_rejection = JSON.parse(fixtureAdmin('mixed-legacy-command'))
    assert.equal(evidence.legacy_rejection.code, 40415)
    assert.match(evidence.legacy_rejection.message, /'bulkWrite\.errorsOnly'/)
    const secondLease = await claim(first, targets[1])
    assert.ok(secondLease.claim_token)
    const afterRetry = status()
    evidence.aborted_on_first_claim = afterRetry.transactions_aborted - legacy.transactions_aborted
    assert.equal(evidence.aborted_on_first_claim, 1, 'the original Hub did not abort and retry after bulkWrite rejection')
    const lastLease = await claim(first, targets[2])
    assert.ok(lastLease.claim_token)
    evidence.aborted_on_followup = status().transactions_aborted - afterRetry.transactions_aborted
    assert.equal(evidence.aborted_on_followup, 0, 'the original Hub tried bulkWrite again after fallback')
    assert.deepEqual(await claim(second, targets[1]), secondLease)
    const events = await api(second, eventsRoute + before.next_cursor, owner)
    assert.deepEqual(events.items.map(({kind, task_id}) => [kind, task_id]), targets.map(({task_id}) => ['task_claimed', task_id]))
    assert.equal(events.next_cursor, before.next_cursor + 3)
    evidence.claims = events.items.length
    evidence.peer_replay = true
    console.log('MongoDB mixed-version lease verified', JSON.stringify(evidence))
  }
}

async function verifyMongoWriteFreeze(first, second, boot, env, owner, fixtureAdmin) {
  const tenant = env.MANTIS_TENANT_ID
  const project = 'source-freeze'
  const operation = 'archive-cutover'
  const pendingPath = `/projects/${project}/changes/stage-plan/pending`
  const receiptPlanPath = `/projects/${project}/changes/receipt-plan`
  async function api(url, route, token, body, status = 200, method = body === undefined ? 'GET' : 'POST') {
    const response = await fetch(url + '/api/hub/v1' + route, {
      method,
      headers: {Authorization: 'Bearer ' + token, Connection: 'close', 'Content-Type': 'application/json'},
      body: body === undefined ? undefined : JSON.stringify(body),
      signal: AbortSignal.timeout(10_000),
    }).catch(cause => { throw new Error(`Fixture HTTP ${method} ${route} failed`, {cause}) })
    const result = await response.json()
    assert.equal(response.status, status, route + ': ' + (result?.code ?? ''))
    return result
  }
  async function mcpTool(url, token, name, args) {
    const response = await fetch(url + '/mcp', {method: 'POST',
      headers: {Authorization: 'Bearer ' + token, Connection: 'close', 'Content-Type': 'application/json', Accept: 'application/json, text/event-stream'},
      body: JSON.stringify({jsonrpc: '2.0', id: 1, method: 'tools/call', params: {name, arguments: args}}),
      signal: AbortSignal.timeout(10_000),
    }).catch(cause => { throw new Error(`Fixture MCP tool ${name} failed`, {cause}) })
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

  if (onlyReturnSeal) {
    assert.ok(process.env.MANTIS_MONGO_RETURN_SEAL_DSN)
    assert.ok(process.env.MANTIS_MONGO_RETURN_SEAL_COPY_DSN)
    return verifyPostgresReturnSeal()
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
  let credentialFixture, repositoryLink, originalBinding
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
    const revokeRequest = '?request_id=revoke-before-freeze'
    await api(first, `${credentials}/${revoked.token_id}${revokeRequest}`, owner, undefined, 200, 'DELETE')
    assert.equal((await api(second, `${credentials}/${issued.token_id}${revokeRequest}`, owner, undefined, 409, 'DELETE')).code, 'CONFLICT')
    const rotate = {lifetime_seconds: 3600, request_id: 'rotate-before-freeze'}
    const superseded = {...rotate, request_id: 'superseded-rotation'}
    const previousPrimary = await api(first, `${credentials}/rotate`, owner, superseded)
    const rotated = await api(first, `${credentials}/rotate`, owner, rotate)
    const renew = {lifetime_seconds: 7200, request_id: 'renew-before-freeze'}
    const renewed = await api(first, `${credentials}/renew`, owner, renew)
    assert.equal(renewed.token, undefined)
    credentialFixture = {credentials, sibling, issue, issued, revoke, revoked, revokeRequest, rotate, rotated, renew, renewed, superseded, previousPrimary}
    batchResult = await api(first, '/tasks/create-batch', agent.token, batch)
    repositoryLink = {project, remote: 'https://fixture.invalid/example/mongo-cutover.git', request_id: 'link-before-freeze'}
    const repo = originalBinding = await api(first, '/repositories', owner, repositoryLink)
    const digest = value => createHash('sha256').update(value).digest('hex')
    const head = 'e'.repeat(40)
    await api(first, '/repositories/branches/sync', owner, {project, repository_id: repo.id,
      expected_version: 0, default_branch: 'main', branches: [{name: 'main', commit: head}]})
    await api(first, '/graphs/builds', owner, {project, repository_id: repo.id, branch: 'main',
      expected_commit: head, indexer_version: 'cutover-fixture', index_config_sha256: digest('graph fixture configuration')})
    await api(first, '/dispatches/bindings', owner, {project, base_url: 'https://fixture.invalid', platform_project: 'isolated',
      workflow_id: 'fixture-workflow', runner_id: 'fixture-runner', enabled: false})
    fixtureAdmin('insert-fixture-unmapped-receipt')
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
  if (writebackConfirm) {
    const before = await api(first, pendingPath, owner)
    assert.deepEqual(await api(second, '/openspec/ack', owner, writebackConfirm), originalConfirm)
    assert.deepEqual(await api(restarted, '/openspec/conflict', owner, writebackConflict), originalConflict)
    const changed = {...writebackConfirm, file_sha256: writebackConflict.file_sha256}
    assert.equal((await api(second, '/openspec/ack', owner, changed, 409)).code, 'CONFLICT')
    assert.equal((await api(restarted, '/openspec/ack', owner, {...changed, confirmation_id: 'new-frozen-confirmation'}, 409)).code, 'STORAGE_FROZEN')
    assert.equal((await api(second, '/openspec/ack', agent.token, writebackConfirm, 403)).code, 'FORBIDDEN')
    assert.deepEqual(await api(first, pendingPath, owner), before)
    assert.deepEqual(freeze('status'), frozen)
    console.log('Frozen MongoDB source replayed the exact checklist receipts across Hub processes while rejecting fresh writes')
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
    assert.equal(preflight.credential_receipts, 6)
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
    assert.equal(stage.copied.runner_bindings, 1)
    assert.equal(stage.deferred?.runner_bindings, undefined)
    assert.equal(stage.deferred?.command_receipts, 1)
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
    const {credentials, sibling, issue, issued, revoke, revoked, revokeRequest, rotate, rotated, renew, renewed, superseded, previousPrimary} = credentialFixture
    assert.deepEqual(await api(target, credentials, owner, issue), issued)
    assert.deepEqual(await api(target, `${credentials}/rotate`, owner, rotate), rotated)
    assert.deepEqual(await api(target, `${credentials}/renew`, owner, renew), renewed)
    assert.deepEqual(await api(target, '/repositories', owner, repositoryLink), originalBinding)
    assert.equal((await api(target, '/repositories', owner, {...repositoryLink, openspec_root: 'changed'}, 409)).code, 'CONFLICT')
    assert.equal((await api(target, credentials, owner, {...issue, label: 'Different issuance'}, 409)).code, 'CONFLICT')
    assert.equal((await api(target, `${credentials}/rotate`, owner, {...rotate, lifetime_seconds: 4500}, 409)).code, 'CONFLICT')
    assert.equal((await api(target, `${credentials}/renew`, owner, {...renew, lifetime_seconds: 8000}, 409)).code, 'CONFLICT')
    assert.equal((await api(target, `${credentials}/rotate`, owner, superseded, 409)).code, 'CONFLICT')
    assert.equal((await api(target, credentials, owner, revoke, 409)).code, 'CONFLICT')
    await api(target, `${credentials}/${revoked.token_id}${revokeRequest}`, owner, undefined, 200, 'DELETE')
    assert.equal((await api(target, `${credentials}/${issued.token_id}${revokeRequest}`, owner, undefined, 409, 'DELETE')).code, 'CONFLICT')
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
    if (process.env.MANTIS_MONGO_RETURN_SEAL_DSN) await verifyPostgresReturnSeal()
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

  async function seedPlanCutover(source, owner, project, prefix = '') {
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
    const publishedChange = prefix + 'published-cutover-plan'
    const completed = await stage(publishedChange, {'tasks.md': '# Plan\n- [ ] 1.1 Preserve the original publication\n'}, ['tasks.md'])
    const completedView = await api(source, '/openspec/stages/preview', owner, completed.ref)
    const originalApply = applyInput(publishedChange, completedView)
    const publication = await api(source, '/openspec/import/apply', owner, originalApply)
    const partial = await stage(prefix + 'staged-cutover-plan', {
      'tasks.md': '# Plan\n- [ ] 1.1 Resume the original upload\n',
      'design.md': '# Retain the manifest and completed parts\n',
    }, ['tasks.md'])
    const draft = {project, change: prefix + 'preview-cutover-plan',
      files: {'tasks.md': '# Plan\n- [ ] 1.1 Apply the frozen preview\n'}}
    const draftView = await api(source, '/openspec/import/preview', owner, draft)
    return {completed, completedView, originalApply, publication, partial, draft, draftView, applyInput}
  }

  async function seedPlanConflictCutover(source, owner, project, openSpec) {
    const pendingPath = `/projects/${project}/changes/${openSpec.partial.ref.change}/import-conflicts`
    const reviewedPath = `/projects/${project}/changes/${openSpec.draft.change}/import-conflicts`
    const apply = '/openspec/import/apply', review = '/openspec/import/conflicts/review'
    const badReplay = {...openSpec.originalApply, manifest_sha256: '0'.repeat(64)}
    const publishedPath = `/projects/${project}/changes/${badReplay.change}/import-conflicts`
    const badApply = {...openSpec.applyInput(openSpec.draft.change, openSpec.draftView), manifest_sha256: '0'.repeat(64)}
    assert.equal((await api(source, apply, owner, badReplay, 409)).code, 'CONFLICT')
    assert.deepEqual(await api(source, publishedPath, owner), [])
    assert.equal((await api(source, '/openspec/stages/preview', owner, openSpec.partial.ref, 409)).code, 'CONFLICT')
    const [pending] = await api(source, pendingPath, owner)
    assert.equal(pending.source_id, openSpec.partial.ref.stage_id)
    assert.equal((await api(source, apply, owner, badApply, 409)).code, 'CONFLICT')
    const [reviewed] = await api(source, reviewedPath, owner)
    assert.equal(reviewed.source_id, openSpec.draftView.import_id)
    const reviewInput = {project, change: openSpec.draft.change, id: reviewed.id}
    await api(source, review, owner, reviewInput)
    assert.deepEqual(await api(source, reviewedPath, owner), [])
    const audit = JSON.parse(fixtureAdmin('read-fixture-conflict-review'))
    assert.equal(audit.reviewed_by, 'owner')
    assert.ok(Date.parse(audit.reviewed_at) >= Date.parse(reviewed.last_seen))
    return {pendingPath, reviewedPath, publishedPath, apply, review, badApply, badReplay, reviewInput, pending, reviewed, audit}
  }

  async function seedRegistrationCutover(source, owner, project, prefix = '', unusedRequestID) {
    const route = '/agents/registrations', inbox = `/projects/${project}/registrations`
    const invite = approval => api(source, '/agents/enrollment' + (approval ? '/approval' : ''), owner, {project, scope: 'read'})
    const unusedInput = {project, scope: 'read', request_id: unusedRequestID}
    const unused = await api(source, '/agents/enrollment', owner, unusedInput)
    const consumed = await invite(false)
    if (unusedRequestID) {
      const replayed = await api(source, '/agents/enrollment', owner, unusedInput)
      assert.ok(unused.code && isDeepStrictEqual(replayed, unused), 'MongoDB changed the original invitation')
      assert.equal((await api(source, '/agents/enrollment/approval', owner, unusedInput, 409)).code, 'CONFLICT')
    }
    await api(source, '/agents/enroll', '', {code: consumed.code, name: 'Already enrolled'})
    const submit = async (key, name, decision) => {
      const {code} = await invite(true)
      const input = {code, name, proof: randomBytes(32).toString('hex'), request_id: `${prefix}register-${key}`}
      const result = await api(source, route, '', input)
      const decisionPath = `${inbox}/${result.registration_id}/decision`
      const decisionInput = {decision, request_id: `${prefix}decide-${key}`}
      const decisionResult = decision ? await api(source, decisionPath, owner, decisionInput) : null
      const claim = {...result, proof: input.proof, request_id: `${prefix}claim-${key}`}
      const agent = decision === 'approve' ? await api(source, `${route}/claim`, '', claim) : null
      return {input, result, claim, agent, decisionPath, decisionInput, decisionResult}
    }
    const pending = await submit('pending', 'Pending handoff registration')
    const claimed = await submit('claimed', 'Claimed registration', 'approve')
    const rotated = await submit('rotated', 'Registration with a superseded token', 'approve')
    const active = await api(source, `/agents/${rotated.agent.agent_id}/credentials/rotate`, owner,
      {request_id: `${prefix}rotate-migrating-enrollment`, lifetime_seconds: 3600})
    const rejected = await submit('rejected', 'Rejected registration', 'reject')
    await api(source, `${route}/claim`, '', rotated.claim, 409)
    const history = await api(source, inbox, owner)
    return {route, inbox, unused, unusedInput, consumed, pending, claimed, rotated, rejected, active, history}
  }

  async function verifyRegistrationCutover(target, owner, worker, project, registration) {
    const {route, inbox, unused, consumed, pending, claimed, rotated, rejected, active, history} = registration
    assert.deepEqual(await api(target, inbox, owner), history)
    await api(target, inbox, worker.token, undefined, 403)
    await api(target, pending.decisionPath, worker.token, {decision: 'approve'}, 403)
    const snapshot = `/projects/${project}/snapshot`
    const cursor = (await api(target, snapshot, owner)).event_cursor
    for (const {input, result} of [pending, claimed, rotated, rejected]) {
      assert.deepEqual(await api(target, route, '', input), result)
    }
    for (const {decisionPath, decisionInput, decisionResult} of [claimed, rotated, rejected]) {
      assert.deepEqual(await api(target, decisionPath, owner, decisionInput), decisionResult)
    }
    assert.deepEqual(await api(target, `${route}/claim`, '', claimed.claim), claimed.agent)
    await api(target, route, '', {...pending.input, name: 'Changed registration'}, 409)
    await api(target, claimed.decisionPath, owner, {...claimed.decisionInput, decision: 'reject'}, 409)
    await api(target, `${route}/claim`, '', {...claimed.claim, proof: randomBytes(32).toString('hex')}, 401)
    await api(target, `${route}/claim`, '', rotated.claim, 409)
    await api(target, `${route}/claim`, '', rejected.claim, 409)
    await api(target, '/whoami', rotated.agent.token, undefined, 401)
    assert.equal((await api(target, '/whoami', active.token)).agent_id, rotated.agent.agent_id)
    assert.equal((await api(target, snapshot, owner)).event_cursor, cursor)
    await api(target, '/agents/enroll', '', {code: consumed.code, name: 'Try consumed invitation'}, 401)
    const direct = await api(target, '/agents/enroll', '', {code: unused.code, name: 'Activate migrated invitation'})
    assert.equal((await api(target, '/whoami', direct.token)).scope, 'read')
    await api(target, '/agents/enroll', '', {code: unused.code, name: 'Retry direct invitation'}, 401)
    await api(target, pending.decisionPath, owner, {decision: 'approve', request_id: 'approve-migrated-pending'})
    const approved = await api(target, `${route}/claim`, '', pending.claim)
    assert.equal(approved.agent_id, pending.result.registration_id)
    assert.deepEqual(await api(target, `${route}/claim`, '', pending.claim), approved)
    return await api(target, inbox, owner)
  }

  function graphStore(name) {
    const directory = join(work, name)
    mkdirSync(directory, {mode: 0o700})
    return directory
  }

  function runTransfer(args, env) {
    return new Promise((resolve, reject) => {
      const child = spawn(binary, args, {env, stdio: ['ignore', 'pipe', 'pipe'], signal: AbortSignal.timeout(30_000)})
      let stdout = '', stderr = ''
      child.stdout.on('data', chunk => stdout += chunk)
      child.stderr.on('data', chunk => stderr += chunk)
      child.once('error', reject)
      child.once('close', status => resolve({status, stdout, stderr}))
    })
  }

  async function runPostgresTransfer(args, env) {
    for (let attempt = 1; ; attempt++) {
      const result = await runTransfer(args, env)
      const busy = result.status === 1 && result.stdout === '' &&
        result.stderr.includes('CONFLICT: PostgreSQL business tables are busy. Retry when in-flight writes finish.')
      if (!busy || attempt === 10) return result
      await delay(200)
    }
  }

  async function verifyReadyTarget() {
    const readyTenant = 'ready-check-team', readyProject = 'ready-project', readyOperation = 'ready-operation'
    const previousRunnerRetryHub = process.env.MANTIS_MONGO_RUNNER_RETRY_PREVIOUS_HUB
    const previousRunnerHub = previousRunnerRetryHub ?? process.env.MANTIS_MONGO_RUNNER_PREVIOUS_HUB
    const previousRegistrationHub = previousRunnerHub ?? process.env.MANTIS_MONGO_REGISTRATIONS_PREVIOUS_HUB
    const previousConflictHub = previousRegistrationHub ?? process.env.MANTIS_MONGO_CONFLICTS_PREVIOUS_HUB
    const previousGraphHub = previousConflictHub ?? process.env.MANTIS_MONGO_GRAPHS_PREVIOUS_HUB
    const previousPlanHub = previousGraphHub ?? process.env.MANTIS_MONGO_PLANS_PREVIOUS_HUB
    const previousModernHub = previousPlanHub ?? process.env.MANTIS_MONGO_RULES_PREVIOUS_HUB
    const previousLegacyHub = previousModernHub ?? process.env.MANTIS_MONGO_LEGACY_RULES_PREVIOUS_HUB
    const previousRetentionHub = previousLegacyHub ?? process.env.MANTIS_MONGO_RETENTION_PREVIOUS_HUB
    const previousFilesHub = previousRetentionHub ?? process.env.MANTIS_MONGO_FILES_PREVIOUS_HUB
    const previousMemoryHub = previousFilesHub ?? process.env.MANTIS_MONGO_MEMORY_PREVIOUS_HUB
    const previousDocumentHub = previousMemoryHub ?? process.env.MANTIS_MONGO_DOCUMENT_PREVIOUS_HUB
    const previousActivationHub = previousDocumentHub ?? process.env.MANTIS_MONGO_ACTIVATION_PREVIOUS_HUB
    const owner = randomBytes(24).toString('hex')
    const targetKey = join(work, 'ready-postgres-content-keys.json')
    writeFileSync(targetKey, JSON.stringify({active: 'destination', keys: {destination: randomBytes(32).toString('base64')}}), {mode: 0o600})
    runnerPlatform = await startRunnerCutoverPlatform()
    const sourceEnv = {...env, MANTIS_TENANT_ID: readyTenant, MANTIS_OWNER_TOKEN: owner,
      MANTIS_LOOPFORGE_URL: runnerPlatform.url, MANTIS_LOOPFORGE_TOKEN: randomBytes(32).toString('hex')}
    const readyEnv = {...sourceEnv, MANTIS_CONTENT_KEY_FILE: targetKey, MANTIS_POSTGRES_DSN: process.env.MANTIS_MONGO_READY_POSTGRES_DSN,
      MANTIS_GRAPH_BLOB_DIR: graphStore('ready-postgres-graphs')}
    const source = await boot('audit', readyTenant, 'mongodb', sourceEnv)
    await api(source, '/projects', owner, {id: readyProject, deps_unblock_on: 'done'})
    const workerDraft = {project: readyProject, name: 'Existing migration worker', scope: 'write', request_id: 'mongo-original-agent'}
    const worker = await api(source, '/agents', owner, workerDraft)
    const firstPresence = {machine: 'mongo-original', model: 'source-model', request_id: 'mongo-original-presence'}
    const sourcePresence = (await api(source, '/whoami', worker.token, firstPresence)).presence_receipt
    assert.equal(sourcePresence?.request_id, firstPresence.request_id)
    const reviewProject = 'migrated-review-scope'
    const provisioningProject = {id: reviewProject, request_id: previousActivationHub ? undefined : 'mongo-project-original'}
    const projectOriginal = await api(source, '/projects', owner, provisioningProject)
    if (!previousActivationHub) assert.deepEqual(await api(source, '/projects', owner, provisioningProject), projectOriginal)
    const mongoChecklist = {project: reviewProject, change: 'source-checklist-receipt', request_id: 'mongo-checklist-original',
      entries: [{key: '1.1', title: 'Keep completed source task', fingerprint: createHash('sha256').update('Keep completed source task').digest('hex'), done: true}]}
    const mongoChecklistTasks = await api(source, '/openspec/import', owner, mongoChecklist)
    const runner = await seedRunnerCutover(api, source, owner, reviewProject, runnerPlatform)
    const grantPath = `/agents/${worker.agent_id}/project-grants/${reviewProject}`
    const credentialPath = `/agents/${worker.agent_id}/credentials`
    const secondaryGrant = {scope: 'read', expected_version: 0, request_id: 'mongo-secondary-grant'}
    const grant = await api(source, grantPath, owner, secondaryGrant, 200, 'PUT')
    const issue = {project: reviewProject, channel: 'rest', lifetime_seconds: 3600, label: 'Review credential'}
    const retired = await api(source, credentialPath, owner, {...issue, request_id: 'review-old-token'})
    const revokeSecondaryGrant = {expected_version: grant.version, request_id: 'mongo-secondary-grant-revoke'}
    const disabled = await api(source, grantPath, owner, revokeSecondaryGrant, 200, 'DELETE')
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
    const sourceRecoveryLease = await api(source, '/tasks/claim', worker.token,
      {project: readyProject, task_id: task.id, request_id: 'source-recovery-claim'})
    const sourceRecovery = {project: readyProject, task_id: task.id, lease_generation: sourceRecoveryLease.lease_generation,
      request_id: 'source-recovery-preparation'}
    assert.ok((await api(source, '/tasks/resume/prepare', worker.token, sourceRecovery)).recovery_token)
    await api(source, '/tasks/release', worker.token, {...sourceRecovery, request_id: 'drain-source-recovery',
      claim_token: sourceRecoveryLease.claim_token, reason: 'Drain the source lease before migration'})
    const draft = {project: readyProject, name: 'migration-notes', media_type: 'text/plain',
      content: Buffer.from('First protected notes').toString('base64'), request_id: 'migration-1'}
    const firstDoc = await api(source, '/documents', worker.token, draft)
    const latestDraft = {...draft, content: Buffer.from('Other protected notes').toString('base64'), request_id: 'migration-2'}
    const latestDoc = await api(source, '/documents', worker.token, latestDraft)
    const taskDoc = await api(source, '/documents', owner, {...draft, task_id: task.id, request_id: 'migration-task-doc'})
    assert.deepEqual([firstDoc.version, latestDoc.version, taskDoc.version], [1, 2, 1])
    const openSpec = await seedPlanCutover(source, owner, readyProject)
    const planConflicts = await seedPlanConflictCutover(source, owner, readyProject, openSpec)
    const registration = await seedRegistrationCutover(source, owner, readyProject, '', previousActivationHub ? undefined : 'mongo-invite-original')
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
    const originalUnpin = {...pinnedFile, version: 1, pinned: false, request_id: 'mongo-original-file-unpin'}
    const unpinReceipt = previousActivationHub ? undefined : await api(source, '/memory/files/pin', owner, originalUnpin)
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
    assert.equal(inspected.agent_enrollments, 6)
    assert.equal(inspected.agent_registrations, 4)
    assert.equal(inspected.registration_receipts, 9)
    assert.equal(inspected.runner_bindings, 2)
    assert.equal(inspected.runner_auto_policies, 1)
    assert.equal(inspected.runner_dispatches, 5)
    assert.equal(inspected.unmapped?.['tasks.runner_retry_state'], undefined)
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
    let priorVersion, priorStage
    if (previousActivationHub) {
      execFileSync(previousActivationHub, ['init', '-driver', 'postgres'], options)
      priorStage = JSON.parse(execFileSync(previousActivationHub, ['db-mongo-stage', ...(previousDocumentHub ? base : originalFlags)], options))
      priorVersion = JSON.parse(execFileSync(previousActivationHub, ['db-status', '-driver', 'postgres'], options))
      assert.ok([47, 48, 49, 50, 51].includes(priorVersion.version))
      assert.equal(priorStage.deferred?.['projects.lease_clock'], priorVersion.version === 47 ? 2 : undefined)
      assert.equal(priorStage.deferred['project_grants.credential_epoch'], priorVersion.version < 49 ? 1 : undefined)
      assert.equal(priorStage.deferred['credentials.grant_epoch'], priorVersion.version < 49 ? 1 : undefined)
      assert.equal(priorStage.deferred.plan_documents, previousDocumentHub ? undefined : 4)
      assert.equal(priorStage.deferred.plan_content_keys, previousMemoryHub ? undefined : previousDocumentHub ? 1 : 2)
      const priorReceipts = previousPlanHub ? 0 : previousModernHub ? 4 : previousRetentionHub ? 6 :
        previousFilesHub ? 7 : previousMemoryHub ? 12 : previousDocumentHub ? 19 : 22
      assert.equal(priorStage.deferred.command_receipts, previousRunnerHub ? undefined : 9 + (previousConflictHub ? 0 : priorReceipts + 3))
      assert.equal(priorStage.deferred.agent_enrollments, previousRunnerHub ? undefined : 6)
      assert.equal(priorStage.deferred.agent_registrations, previousRunnerHub ? undefined : 4)
      assert.equal(priorStage.deferred.runner_bindings, previousRunnerRetryHub ? undefined : 2)
      assert.equal(priorStage.deferred.runner_dispatches, previousRunnerRetryHub ? undefined : 5)
      assert.equal(priorStage.deferred['projects.runner_policy'], previousRunnerRetryHub ? undefined : 1)
      assert.equal(priorStage.deferred['tasks.runner'], previousRunnerRetryHub ? undefined : 1)
      assert.equal(priorStage.deferred['tasks.runner_retry_state'], previousRunnerRetryHub ? 1 : undefined)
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
      assert.equal(priorStage.deferred.plan_import_conflicts, previousRegistrationHub ? undefined : 2)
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
    assert.equal(sql('SELECT count(*) FROM mantis.plan_import_conflicts'), previousRegistrationHub ? '2' : '0')
    sql('DROP TRIGGER fixture_fail_conflict_stage ON mantis.cutover_target_stage; DROP FUNCTION mantis.fixture_fail_conflict_stage()')
    sql(`CREATE FUNCTION mantis.fixture_fail_registration_stage() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        IF (SELECT count(*) FROM mantis.agent_enrollments) <> 6
          OR (SELECT count(*) FROM mantis.agent_registrations) <> 4
          OR (SELECT count(*) FROM mantis.command_receipts WHERE kind IN ('registration-submit','registration-decision','registration-claim')) <> 9 THEN
          RAISE EXCEPTION USING ERRCODE='P0612', MESSAGE='fixture did not reach the entire registration projection';
        END IF;
        RAISE EXCEPTION USING ERRCODE='P0611', MESSAGE='fixture failed the registration stage';
      END $$;
      CREATE TRIGGER fixture_fail_registration_stage BEFORE INSERT OR UPDATE ON mantis.cutover_target_stage
      FOR EACH ROW EXECUTE FUNCTION mantis.fixture_fail_registration_stage()`)
    denied(['db-mongo-stage', ...base], /SQLSTATE P0611/)
    assert.deepEqual(run(['db-cutover', 'target-status']), beforeDocuments)
    assert.equal(sql(`SELECT concat_ws(',',(SELECT count(*) FROM mantis.agent_enrollments),
      (SELECT count(*) FROM mantis.agent_registrations),
      (SELECT count(*) FROM mantis.command_receipts WHERE kind IN ('registration-submit','registration-decision','registration-claim')))`),
    previousRunnerHub ? '6,4,9' : '0,0,0')
    sql('DROP TRIGGER fixture_fail_registration_stage ON mantis.cutover_target_stage; DROP FUNCTION mantis.fixture_fail_registration_stage()')
    sql(`CREATE FUNCTION mantis.fixture_fail_runner_stage() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        IF (SELECT count(*) FROM mantis.runner_bindings) <> 2 OR (SELECT count(*) FROM mantis.runner_auto_policies) <> 1
          OR (SELECT count(*) FROM mantis.runner_dispatches) <> 5 THEN
          RAISE EXCEPTION USING ERRCODE='P0622', MESSAGE='fixture did not reach all Runner projections';
        END IF;
        RAISE EXCEPTION USING ERRCODE='P0621', MESSAGE='fixture failed the Runner stage';
      END $$;
      CREATE TRIGGER fixture_fail_runner_stage BEFORE INSERT OR UPDATE ON mantis.cutover_target_stage
      FOR EACH ROW EXECUTE FUNCTION mantis.fixture_fail_runner_stage()`)
    denied(['db-mongo-stage', ...base], /SQLSTATE P0621/)
    assert.deepEqual(run(['db-cutover', 'target-status']), beforeDocuments)
    assert.equal(sql(`SELECT concat_ws(',',(SELECT count(*) FROM mantis.runner_bindings),
      (SELECT count(*) FROM mantis.runner_auto_policies),(SELECT count(*) FROM mantis.runner_dispatches))`), previousRunnerRetryHub ? '2,1,5' : '0,0,0')
    sql('DROP TRIGGER fixture_fail_runner_stage ON mantis.cutover_target_stage; DROP FUNCTION mantis.fixture_fail_runner_stage()')
    const stage = run(['db-mongo-stage', ...base])
    if (priorVersion) {
      const upgraded = run(['db-status', '-driver', 'postgres'])
      assert.equal(upgraded.version, expectedPostgresVersion)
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
    assert.equal(stage.copied.agent_enrollments, 6)
    assert.equal(stage.copied.agent_registrations, 4)
    assert.equal(stage.copied.mongo_registration_receipts, 9)
    assert.equal(stage.copied.runner_bindings, 2)
    assert.equal(stage.copied.runner_auto_policies, 1)
    assert.equal(stage.copied.runner_dispatches, 5)
    if (previousRunnerRetryHub) assert.deepEqual(stage.copied, priorStage.copied)
    assert.equal(sql('SELECT count(*) FROM mantis.runner_dispatch_outbox'), '0')
    assert.equal(sql('SELECT count(*) FROM mantis.agent_enrollments WHERE used_at IS NOT NULL'), '5')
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
    assert.equal(stage.copied.identity_presence_receipts, 1)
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
    assert.equal(stage.copied.mongo_memory_file_receipts, unpinReceipt ? 6 : 5)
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
    sql(`ALTER TABLE mantis.runner_dispatches DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.runner_dispatches SET run_id='wrong-run' WHERE request_id='${runner.succeeded.input.request_id}';
      ALTER TABLE mantis.runner_dispatches ENABLE TRIGGER mantis_staged_write_fence`)
    denied(check, /TARGET_MISMATCH.*runner_dispatches/)
    sql(`ALTER TABLE mantis.runner_dispatches DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.runner_dispatches SET run_id='${runner.succeeded.result.run_id}' WHERE request_id='${runner.succeeded.input.request_id}';
      ALTER TABLE mantis.runner_dispatches ENABLE TRIGGER mantis_staged_write_fence`)
    sql(`ALTER TABLE mantis.project_events DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.project_events SET kind='task_updated' WHERE task_id='${runner.reblocked.task.id}' AND kind='dispatch_retry_enabled';
      ALTER TABLE mantis.project_events ENABLE TRIGGER mantis_staged_write_fence`)
    denied(check, /TARGET_MISMATCH.*project_events/)
    sql(`ALTER TABLE mantis.project_events DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.project_events SET kind='dispatch_retry_enabled'
      WHERE task_id='${runner.reblocked.task.id}' AND kind='task_updated' AND status='todo';
      ALTER TABLE mantis.project_events ENABLE TRIGGER mantis_staged_write_fence`)
    assert.deepEqual(run(check), ready)
    const unusedDigest = createHash('sha256').update(registration.unused.code).digest('hex')
    sql(`ALTER TABLE mantis.agent_enrollments DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.agent_enrollments SET approval_required=true WHERE code_hash='${unusedDigest}';
      ALTER TABLE mantis.agent_enrollments ENABLE TRIGGER mantis_staged_write_fence`)
    denied(check, /TARGET_MISMATCH.*agent_enrollments/)
    sql(`ALTER TABLE mantis.agent_enrollments DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.agent_enrollments SET approval_required=false WHERE code_hash='${unusedDigest}';
      ALTER TABLE mantis.agent_enrollments ENABLE TRIGGER mantis_staged_write_fence`)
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
    const deniedActivation = async code => {
      const result = await runPostgresTransfer(activate, winnerEnv)
      assert.equal(result.status, 1, code.toString())
      assert.match(result.stderr, code)
      assert.equal(result.stdout, '')
    }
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
    await deniedActivation(/TARGET_MISMATCH.*plan_import_conflicts/)
    winnerSQL(`ALTER TABLE mantis.plan_import_conflicts DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.plan_import_conflicts SET reviewed_by='owner' WHERE ${reviewedFilter};
      ALTER TABLE mantis.plan_import_conflicts ENABLE TRIGGER mantis_staged_write_fence`)
    const oldGraphID = refs.historicalGraph.result.snapshot.id
    const newGraphID = refs.currentGraph.result.snapshot.id
    winnerSQL(`ALTER TABLE mantis.repository_graph_targets DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.repository_graph_targets SET current_snapshot_id='${oldGraphID}' WHERE branch='main';
      ALTER TABLE mantis.repository_graph_targets ENABLE TRIGGER mantis_staged_write_fence`)
    await deniedActivation(/TARGET_MISMATCH.*repository_graph_targets/)
    winnerSQL(`ALTER TABLE mantis.repository_graph_targets DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.repository_graph_targets SET current_snapshot_id='${newGraphID}' WHERE branch='main';
      ALTER TABLE mantis.repository_graph_targets ENABLE TRIGGER mantis_staged_write_fence`)
    winnerSQL(`ALTER TABLE mantis.memory_file_pins DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.memory_file_pins SET pinned_at=pinned_at+interval '1 second';
      ALTER TABLE mantis.memory_file_pins ENABLE TRIGGER mantis_staged_write_fence`)
    await deniedActivation(/TARGET_MISMATCH.*memory_file_pins/)
    winnerSQL(`ALTER TABLE mantis.memory_file_pins DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.memory_file_pins SET pinned_at=pinned_at-interval '1 second';
      ALTER TABLE mantis.memory_file_pins ENABLE TRIGGER mantis_staged_write_fence`)
    winnerSQL(`ALTER TABLE mantis.memory_tombstones DISABLE TRIGGER mantis_staged_write_fence;
      ALTER TABLE mantis.memory_tombstones DISABLE TRIGGER memory_search_delete_change;
      UPDATE mantis.memory_tombstones SET through_version=1 WHERE ${indexFilter};
      ALTER TABLE mantis.memory_tombstones ENABLE TRIGGER memory_search_delete_change;
      ALTER TABLE mantis.memory_tombstones ENABLE TRIGGER mantis_staged_write_fence`)
    await deniedActivation(/TARGET_MISMATCH.*memory_tombstones/)
    winnerSQL(`ALTER TABLE mantis.memory_tombstones DISABLE TRIGGER mantis_staged_write_fence;
      ALTER TABLE mantis.memory_tombstones DISABLE TRIGGER memory_search_delete_change;
      UPDATE mantis.memory_tombstones SET through_version=2 WHERE ${indexFilter};
      ALTER TABLE mantis.memory_tombstones ENABLE TRIGGER memory_search_delete_change;
      ALTER TABLE mantis.memory_tombstones ENABLE TRIGGER mantis_staged_write_fence`)
    winnerSQL(`ALTER TABLE mantis.plan_documents DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.plan_documents SET media_type='application/octet-stream' WHERE ${historyFilter} AND version=1;
      ALTER TABLE mantis.plan_documents ENABLE TRIGGER mantis_staged_write_fence`)
    await deniedActivation(/TARGET_MISMATCH.*plan_documents/)
    winnerSQL(`ALTER TABLE mantis.plan_documents DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.plan_documents SET media_type='text/plain' WHERE ${historyFilter} AND version=1;
      ALTER TABLE mantis.plan_documents ENABLE TRIGGER mantis_staged_write_fence`)
    winnerSQL(`ALTER TABLE mantis.tasks DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.tasks SET title='Drift after source seal' WHERE id='${task.id}';
      ALTER TABLE mantis.tasks ENABLE TRIGGER mantis_staged_write_fence`)
    await deniedActivation(/TARGET_MISMATCH.*tasks/)
    winnerSQL(`ALTER TABLE mantis.tasks DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.tasks SET title='Ready target preserves original title' WHERE id='${task.id}';
      ALTER TABLE mantis.tasks ENABLE TRIGGER mantis_staged_write_fence`)
    winnerSQL(`ALTER TABLE mantis.plan_stage_files DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.plan_stage_files SET path='design.md';
      ALTER TABLE mantis.plan_stage_files ENABLE TRIGGER mantis_staged_write_fence`)
    await deniedActivation(/TARGET_MISMATCH.*plan_stage_files/)
    winnerSQL(`ALTER TABLE mantis.plan_stage_files DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.plan_stage_files SET path='tasks.md';
      ALTER TABLE mantis.plan_stage_files ENABLE TRIGGER mantis_staged_write_fence`)
    winnerSQL(`ALTER TABLE mantis.rules DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.rules SET body=convert_to('Drift after the source seal','UTF8') WHERE slug='${ruleSlug}' AND version=2;
      ALTER TABLE mantis.rules ENABLE TRIGGER mantis_staged_write_fence`)
    await deniedActivation(/TARGET_MISMATCH.*rules/)
    winnerSQL(`ALTER TABLE mantis.rules DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.rules SET body=decode('${Buffer.from(latestRule.body).toString('hex')}','hex') WHERE slug='${ruleSlug}' AND version=2;
      ALTER TABLE mantis.rules ENABLE TRIGGER mantis_staged_write_fence`)
    winnerSQL(`ALTER TABLE mantis.rule_sync_states DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.rule_sync_states SET manifest_digest=repeat('0',64);
      ALTER TABLE mantis.rule_sync_states ENABLE TRIGGER mantis_staged_write_fence`)
    await deniedActivation(/TARGET_MISMATCH.*rule_sync_states/)
    winnerSQL(`ALTER TABLE mantis.rule_sync_states DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.rule_sync_states SET manifest_digest='${modern.receipts[1].manifest_digest}';
      ALTER TABLE mantis.rule_sync_states ENABLE TRIGGER mantis_staged_write_fence`)
    winnerSQL(`ALTER TABLE mantis.repository_ref_grants DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.repository_ref_grants SET branch='review';
      ALTER TABLE mantis.repository_ref_grants ENABLE TRIGGER mantis_staged_write_fence`)
    await deniedActivation(/TARGET_MISMATCH.*repository_ref_grants/)
    winnerSQL(`ALTER TABLE mantis.repository_ref_grants DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.repository_ref_grants SET branch='feature/ref';
      ALTER TABLE mantis.repository_ref_grants ENABLE TRIGGER mantis_staged_write_fence`)
    winnerSQL(`ALTER TABLE mantis.mongo_project_grant_epochs DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.mongo_project_grant_epochs SET epoch=3;
      ALTER TABLE mantis.mongo_project_grant_epochs ENABLE TRIGGER mantis_staged_write_fence`)
    await deniedActivation(/TARGET_MISMATCH.*mongo_project_grant_epochs/)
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
    await deniedActivation(/SQLSTATE P0471/)
    winnerSQL('DROP TRIGGER fixture_fail_activation ON mantis.cutover_target_stage; DROP FUNCTION mantis.fixture_fail_activation()')
    assert.deepEqual(winnerStatus(), winner)
    const afterSeal = {...args, request_id: 'new-target-write', title: 'First write after activation'}
    assert.equal((await api(winnerHub, '/tasks/create', owner, afterSeal, 409)).code, 'STORAGE_FROZEN')
    const activations = await Promise.all([runPostgresTransfer(activate, winnerEnv), runPostgresTransfer(activate, winnerEnv)])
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
    if (!previousActivationHub) {
      assert.deepEqual(await api(freshHub, '/projects', owner, provisioningProject), projectOriginal)
      assert.equal((await api(freshHub, '/projects', owner, {...provisioningProject, deps_unblock_on: 'done'}, 409)).code, 'CONFLICT')
      const migratedInvite = await mcpTool(freshHub, owner, 'admin_create_enrollment', registration.unusedInput)
      assert.ok(isDeepStrictEqual(migratedInvite, registration.unused), 'PostgreSQL changed the original MongoDB invitation')
      console.log('MongoDB-to-PostgreSQL cutover preserved the project creation and encrypted invitation receipts')
    }
    assert.deepEqual(await api(freshHub, '/openspec/import', owner, mongoChecklist), mongoChecklistTasks)
    assert.equal((await api(freshHub, '/openspec/import', owner, {...mongoChecklist, goal: 'Different plan'}, 409)).code, 'CONFLICT')
    assert.deepEqual(await api(freshHub, '/agents', owner, workerDraft), worker)
    assert.equal((await api(freshHub, '/agents', owner, {...workerDraft, name: 'Different Worker'}, 409)).code, 'CONFLICT')
    const migratedRunnerHistory = await verifyRunnerCutover(api, freshHub, owner, registration.claimed.agent, reviewProject, runnerPlatform, runner)
    const migratedRegistrationHistory = await verifyRegistrationCutover(freshHub, owner, worker, readyProject, registration)
    await verifyGraphCutover(freshHub, owner, worker, refs)
    const refTarget = await verifyRepositoryRefCutover(freshHub, owner, worker, retired.token, refs)
    const nativePresence = {machine: 'postgres-newer', model: 'target-model', request_id: 'postgres-newer-presence'}
    await api(freshHub, '/whoami', worker.token, nativePresence)
    assert.deepEqual((await api(freshHub, '/whoami', worker.token, firstPresence)).presence_receipt, sourcePresence)
    const currentPresence = (await api(freshHub, `/projects/${readyProject}/agents`, owner)).find(agent => agent.agent_id === worker.agent_id)
    assert.equal(currentPresence.machine, nativePresence.machine)
    assert.equal(currentPresence.model, nativePresence.model)
    console.log('MongoDB presence receipt survived PostgreSQL activation without replacing newer metadata')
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
    if (unpinReceipt) {
      assert.deepEqual(await api(freshHub, '/memory/files/pin', owner, originalUnpin), unpinReceipt)
      assert.equal((await api(freshHub, '/memory/files/pin', owner, {...originalUnpin, pinned: true}, 409)).code, 'CONFLICT')
    }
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
    assert.deepEqual(await api(freshHub, grantPath, owner, secondaryGrant, 200, 'PUT'), grant)
    assert.deepEqual(await api(freshHub, grantPath, owner, revokeSecondaryGrant, 200, 'DELETE'), disabled)
    assert.equal((await api(freshHub, grantPath, owner, {...secondaryGrant, scope: 'admin'}, 409, 'PUT')).code, 'CONFLICT')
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
    assert.equal((await api(freshHub, '/tasks/resume/prepare', worker.token, sourceRecovery, 409)).code, 'LEASE_LOST')
    assert.equal((await api(freshHub, '/tasks/resume/prepare', worker.token,
      {...sourceRecovery, lease_generation: sourceRecovery.lease_generation + 1}, 409)).code, 'CONFLICT')
    const held = await api(freshHub, '/tasks/claim', worker.token, {project: readyProject, task_id: task.id, request_id: 'target-claim'})
    const targetRecovery = {project: readyProject, task_id: task.id, lease_generation: held.lease_generation,
      request_id: 'postgres-recovery-preparation'}
    assert.ok((await api(freshHub, '/tasks/resume/prepare', worker.token, targetRecovery)).recovery_token)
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
    assert.equal((await api(freshHub, planConflicts.apply, owner, planConflicts.badReplay, 409)).code, 'CONFLICT')
    assert.deepEqual(await api(freshHub, planConflicts.publishedPath, owner), [])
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
    assert.deepEqual(await api(duplicateHub, runner.historyPath, owner), migratedRunnerHistory)
    console.log('MongoDB Runner transfer verified original settled runs, atomic augmentation, immutable replay, authorized retry by attempt, manual reopening, new automatic work and native restore')
    assert.deepEqual(await api(duplicateHub, registration.inbox, owner), migratedRegistrationHistory)
    console.log('MongoDB Agent registrations verified atomic augmentation, original claims, superseded tokens, invitation scope, pending approval and native restore')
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

    const returnRefObserver = await api(freshHub, '/agents', owner, {project: reviewProject, name: 'Return branch scope observer', scope: 'read'})
    const returnRefGrantPath = `/agents/${returnRefObserver.agent_id}/project-grants/${readyProject}`
    const initialReturnGrant = await api(freshHub, returnRefGrantPath, owner, {scope: 'read', expected_version: 0}, 200, 'PUT')
    const returnRefTokenPath = `/agents/${returnRefObserver.agent_id}/credentials`
    const initialReturnRef = await api(freshHub, returnRefTokenPath, owner,
      {...issue, project: readyProject, request_id: 'postgres-return-refs-original'})
    const earlierReturnPolicy = {...refs.secondPolicy, expected_version: refTarget.latestPolicy.version,
      grants: {[worker.agent_id]: ['review'], [returnRefObserver.agent_id]: ['main']}, request_id: 'postgres-native-return-ref-policy'}
    const earlierRefReceipt = await api(freshHub, refs.policyRoute, owner, earlierReturnPolicy)
    assert.equal(earlierRefReceipt.version, 4)
    assert.equal((await api(freshHub, refs.branchesPath, initialReturnRef.token)).default_branch, 'main')
    const removedReturnGrant = await api(freshHub, returnRefGrantPath, owner, {expected_version: initialReturnGrant.version}, 200, 'DELETE')
    await api(freshHub, returnRefGrantPath, owner, {scope: 'read', expected_version: removedReturnGrant.version}, 200, 'PUT')
    const reissuedReturnRef = await api(freshHub, returnRefTokenPath, owner,
      {...issue, project: readyProject, request_id: 'postgres-return-refs-reissued'})
    const nativeBranch = {name: 'new-return-branch', commit: '9'.repeat(40)}
    const pendingReturnBranch = {name: 'pending-return-branch', commit: '8'.repeat(40)}
    const returnRefInput = {...refs.secondInventory, expected_version: 3, branches: [...refs.secondInventory.branches, nativeBranch, pendingReturnBranch],
      request_id: 'postgres-native-return-observation'}
    const sourceReturnInventory = await api(freshHub, refs.branchRoute, owner, returnRefInput)
    assert.equal(sourceReturnInventory.version, 4)
    const sourceReturnPolicy = await api(freshHub, refs.policyPath, owner)
    assert.deepEqual(sourceReturnPolicy.grants, {[worker.agent_id]: ['review']})
    assert.equal(sourceReturnPolicy.version, 5)
    assert.deepEqual((await api(freshHub, refs.branchesPath, reissuedReturnRef.token)).branches, [])
    const {indexer_version, index_config_sha256} = refs.pendingGraph.input.artifact
    const prepareReturnGraph = branch => api(freshHub, '/graphs/builds', owner, {...refs.repository,
      branch: branch.name, expected_commit: branch.commit, indexer_version, index_config_sha256})
    const returnGraphBuild = await prepareReturnGraph(nativeBranch)
    const pendingReturnGraph = await prepareReturnGraph(pendingReturnBranch)
    assert.equal(pendingReturnGraph.state, 'building')
    const nativeGraphArtifact = {...refs.pendingGraph.input.artifact, commit: nativeBranch.commit,
      nodes: refs.pendingGraph.input.artifact.nodes.map(node => node.id === 'callee' ? {...node, name: 'PostgreSQLNative'} : node)}
    const nativeGraphInput = {artifact: nativeGraphArtifact, content_sha256: createHash('sha256').update(JSON.stringify(nativeGraphArtifact)).digest('hex'),
      request_id: 'postgres-native-return-graph'}
    const nativeGraph = await api(freshHub, refs.pendingGraph.path.replace(/\/[^/]+\/publish$/, `/${returnGraphBuild.id}/publish`), owner, nativeGraphInput)
    assert.equal(nativeGraph.current_for_branch, true)
    const graphOnlyProject = 'return-graph-only'
    await api(freshHub, '/projects', owner, {id: graphOnlyProject})
    const graphOnlyRepo = await api(freshHub, '/repositories', owner,
      {project: graphOnlyProject, remote: 'https://fixture.invalid/example/graph-only.git'})
    const graphOnlyRef = {project: graphOnlyProject, repository_id: graphOnlyRepo.id}
    await api(freshHub, refs.branchRoute, owner, {...graphOnlyRef, expected_version: 0, default_branch: 'main',
      branches: [{name: 'main', commit: nativeBranch.commit}], request_id: 'return-graph-only-inventory'})
    const graphOnlyBuild = await api(freshHub, '/graphs/builds', owner, {...graphOnlyRef, branch: 'main',
      expected_commit: nativeBranch.commit, indexer_version, index_config_sha256})
    const graphOnlyPublished = await api(freshHub, `/projects/${graphOnlyProject}/repositories/${graphOnlyRepo.id}/graphs/builds/${graphOnlyBuild.id}/publish`,
      owner, {...nativeGraphInput, request_id: 'return-graph-only-publish'})
    assert.equal(graphOnlyPublished.current_for_branch, true)
    const nativePlan = await seedPlanCutover(freshHub, owner, readyProject, 'return-')
    const nativePendingConflictPath = `/projects/${readyProject}/changes/${nativePlan.partial.ref.change}/import-conflicts`
    const nativeReviewedConflictPath = `/projects/${readyProject}/changes/${nativePlan.originalApply.change}/import-conflicts`
    await api(freshHub, '/openspec/stages/preview', owner, nativePlan.partial.ref, 409)
    const [nativePendingConflict] = await api(freshHub, nativePendingConflictPath, owner)
    await api(freshHub, '/openspec/import/apply', owner, {...nativePlan.originalApply, manifest_sha256: '0'.repeat(64)}, 409)
    assert.deepEqual(await api(freshHub, nativeReviewedConflictPath, owner), [])
    const nativeReviewPreview = await api(freshHub, '/openspec/import/preview', owner, {
      project: readyProject, change: nativePlan.originalApply.change, goal: 'Review a pending publication',
      files: {'tasks.md': Buffer.from(nativePlan.completed.file('tasks.md').content_base64, 'base64').toString()},
    })
    const nativeReviewApply = nativePlan.applyInput(nativePlan.originalApply.change, nativeReviewPreview)
    await api(freshHub, '/openspec/import/apply', owner, {...nativeReviewApply, manifest_sha256: '0'.repeat(64)}, 409)
    const [nativeReviewedConflict] = await api(freshHub, nativeReviewedConflictPath, owner)
    assert.equal(nativeReviewedConflict.source_id, nativeReviewPreview.import_id)
    await api(freshHub, '/openspec/import/conflicts/review', owner,
      {project: readyProject, change: nativePlan.originalApply.change, id: nativeReviewedConflict.id})
    assert.deepEqual(await api(freshHub, nativeReviewedConflictPath, owner), [])
    const returnRuleDraft = await api(freshHub, modern.draftRoute, owner)
    const returnRuleRelease = await api(freshHub, `/rule-sets/${modern.ruleSet}?release=3`, owner)
    const returnWorkspace = await api(freshHub, '/rules/workspaces/status', worker.token, modern.workspace)
    const nativeRuleSync = await api(freshHub, '/rules/workspaces/sync', worker.token, {...modern.workspace,
      expected_revision: 2, manifest_digest: returnWorkspace.current_digest, request_id: 'postgres-native-return-rule-sync'})
    assert.equal(nativeRuleSync.revision, 3)
    const nativeRegistration = await seedRegistrationCutover(freshHub, owner, readyProject, 'return-')
    const nativeRunnerProject = 'postgres-native-runner'
    await api(freshHub, '/projects', owner, {id: nativeRunnerProject})
    const nativeRunner = await seedRunnerCutover(api, freshHub, owner, nativeRunnerProject, runnerPlatform)
    assert.equal(Number(winnerSQL(`
      SELECT count(*) FROM mantis.scylla_task_credential_provenance p
      JOIN mantis.agent_tokens a USING (tenant_id,token_id)
      JOIN mantis.runner_dispatches d ON (d.tenant_id,d.project_id,d.task_id,d.agent_id,d.credential_digest)=
        (p.tenant_id,p.project_id,p.task_id,a.agent_id,a.token_hash)
      WHERE p.project_id='${nativeRunnerProject}' AND p.kind='submission' AND d.status='succeeded'`)), 2)
    // Reproduce a pre-upgrade Runner result without removing the original dispatch or audit events.
    winnerSQL(`DELETE FROM mantis.scylla_task_credential_provenance
      WHERE project_id='${nativeRunnerProject}' AND task_id='${nativeRunner.automatic.id}' AND kind='submission'`)
    const legacyRunnerRework = await api(freshHub, '/tasks/review', owner,
      {project: nativeRunnerProject, task_id: nativeRunner.automatic.id, verdict: 'reject', note: 'Verify the original Runner rework assignment',
        expected_submission_revision: 1, review_request_id: 'return-historical-runner-review'})
    assert.equal(legacyRunnerRework.status, 'todo')
    const emptyReturnRepo = await api(freshHub, '/repositories', owner, {project: readyProject, remote: 'https://fixture.invalid/example/empty.git'})
    await api(freshHub, refs.branchRoute, owner, {project: readyProject, repository_id: emptyReturnRepo.id, expected_version: 0,
      default_branch: '', branches: [], request_id: 'postgres-native-empty-inventory'})
    await api(freshHub, refs.policyRoute, owner, {project: readyProject, repository_id: emptyReturnRepo.id, expected_version: 0,
      mode: 'project', grants: {}, request_id: 'postgres-native-empty-ref-policy'})
    const nativeDocumentInput = {...draft, request_id: 'postgres-native-return-document',
      content: Buffer.from('PostgreSQL authored a third protected revision').toString('base64')}
    const nativeReturnDocument = await api(freshHub, '/documents', worker.token, nativeDocumentInput)
    assert.equal(nativeReturnDocument.version, 3)
    const nativeMemoryInput = {...memoryRef, body: 'Native return guidance from PostgreSQL', expected_version: 3, request_id: 'postgres-native-return-memory'}
    const nativeReturnMemory = await api(freshHub, '/memory', worker.token, nativeMemoryInput)
    assert.equal(nativeReturnMemory.version, 4)
    const fullyRetiredMemory = {...memoryRef, key: 'cutover/fully-retired'}
    await api(freshHub, '/memory', worker.token, {...fullyRetiredMemory, body: 'Search cannot resurrect this retired guidance',
      expected_version: 0, request_id: 'postgres-native-retired-memory'})
    await api(freshHub, '/memory/delete', worker.token, {...fullyRetiredMemory, expected_version: 1, request_id: 'postgres-native-retire-memory'})
    const nativeFileEdit = {...syncedFile, content: 'Offline candidate first recorded by PostgreSQL',
      expected_version: 3, request_id: 'postgres-native-return-file'}
    const nativeFileConflict = await api(freshHub, '/memory/files/sync', owner, nativeFileEdit)
    assert.equal(nativeFileConflict.state, 'conflict')
    assert.equal(nativeFileConflict.head.version, 4)
    await api(freshHub, '/memory/files', owner, {...pinnedFile, content: 'New native file head', expected_version: 2})
    const nativePin = {...pinnedFile, version: 2}
    await api(freshHub, '/memory/files/pin', owner, {...nativePin, pinned: true, request_id: 'postgres-ready-file-pin'})
    const legacyPin = {project: readyProject, machine: 'transfer', logical_path: 'memory/legacy-pin.md', version: 1}
    const legacyFile = {project: readyProject, machine: legacyPin.machine, logical_path: legacyPin.logical_path}
    await api(freshHub, '/memory/files', owner, {...legacyFile, content: 'Legacy pinned version', expected_version: 0})
    await api(freshHub, '/memory/files', owner, {...legacyFile, content: 'Legacy file head', expected_version: 1})
    winnerSQL(`INSERT INTO mantis.memory_file_pins(tenant_id,project_id,memory_key,version)
      VALUES('ready-check-team','ready-project','transfer/memory/legacy-pin.md',1)`)
    await api(freshHub, '/memory/files', owner, {...reapedFile, content: 'Return retention control head', expected_version: 3})
    const prunedBaseConflict = await api(freshHub, '/memory/files/sync', owner, {...reapedFile, expected_version: 1,
      content: 'Candidate with a pruned source baseline', request_id: 'postgres-native-return-file-pruned-base'})
    assert.equal(prunedBaseConflict.state, 'conflict')
    winnerSQL(`UPDATE mantis.memory_entries SET created_at=statement_timestamp()-interval '2 hours'
      WHERE project_id='ready-project' AND scope='file' AND (memory_key,version) IN
      (('transfer/CLAUDE.md',2),('transfer/memory/legacy-pin.md',1),('transfer/memory/retention-fixture.md',3))`)
    const sourceReturnRetention = await api(freshHub, '/memory/files/retention', owner,
      {project: readyProject, file_keep_versions: 1, file_max_age_hours: 1, limit: 20, apply: false})
    assert.equal(sourceReturnRetention.file_versions, 1)
    const reviewReturnChange = 'return-reviewed-checklist'
    const reviewReturnDigest = title => createHash('sha256').update(title).digest('hex')
    const reviewReturnTasks = await api(freshHub, '/openspec/import', owner, {project: readyProject, change: reviewReturnChange,
      repository_id: refs.repository.repository_id, source_sha256: reviewReturnDigest(reviewReturnChange), entries: [
        {key: '1.1', title: 'Return approved checklist item', fingerprint: reviewReturnDigest('Return approved checklist item')},
        {key: '1.2', title: 'Return rejected checklist item', fingerprint: reviewReturnDigest('Return rejected checklist item')},
        {key: '1.3', title: 'Return completed checklist item', fingerprint: reviewReturnDigest('Return completed checklist item')},
      ]})
    let originalReturnHeld
    async function reviewReturnedTask(task, verdict, request = 'return-checklist-' + verdict) {
      const project = readyProject, task_id = task.id
      const held = await api(freshHub, '/tasks/claim', worker.token, {project, task_id, request_id: request + '-claim'})
      if (request === 'return-checklist-approve') {
        originalReturnHeld = held
        const lease = {project, task_id, claim_token: held.claim_token, lease_generation: held.lease_generation}
        await api(freshHub, '/tasks/snapshot', worker.token, {...lease, request_id: request + '-first-checkpoint',
          snapshot: {next_step: 'Retain the first handoff checkpoint', branch: 'first-fixture-branch'}})
        await api(freshHub, '/tasks/snapshot', worker.token, {...lease, request_id: request + '-latest-checkpoint',
          snapshot: {next_step: 'Read the review notes before changing the checklist', branch: 'return-fixture-branch',
            artifacts: ['return-fixture-report.txt']}})
      }
      const handoff = await api(freshHub, '/tasks/handoff', worker.token, {project, task_id, request_id: request + '-handoff',
        claim_token: held.claim_token, lease_generation: held.lease_generation, to_status: 'review', note: 'Original review submission'})
      return api(freshHub, '/tasks/review', owner, {project, task_id, verdict, note: 'Return checklist review',
        expected_submission_revision: handoff.task.submission_revision, review_request_id: request + '-review'})
    }
    const returnApproved = await reviewReturnedTask(reviewReturnTasks[0], 'approve')
    const returnRejected = await reviewReturnedTask(reviewReturnTasks[1], 'reject')
    const returnHistoryKey = {project: readyProject, task_id: reviewReturnTasks[0].id}
    // Seed a known microsecond remainder so precision loss cannot pass on a millisecond boundary.
    const submillisecond = column => `date_trunc('milliseconds', ${column}) + interval '347 microseconds'`
    const seededTimestamp = /\.\d{3}347Z$/
    const returnHistoryFilter = `tenant_id='${readyTenant}' AND project_id='${readyProject}' AND task_id='${returnHistoryKey.task_id}'`
    winnerSQL(`BEGIN;
      ALTER TABLE mantis.task_checkpoints DISABLE TRIGGER task_checkpoint_history;
      UPDATE mantis.task_checkpoints SET saved_at=${submillisecond('saved_at')} WHERE ${returnHistoryFilter};
      UPDATE mantis.task_checkpoint_versions SET saved_at=${submillisecond('saved_at')} WHERE ${returnHistoryFilter};
      ALTER TABLE mantis.task_checkpoints ENABLE TRIGGER task_checkpoint_history;
      COMMIT`)
    const originalReturnLatest = await mcpTool(freshHub, worker.token, 'get_latest_snapshot', returnHistoryKey)
    const originalReturnHistory = await mcpTool(freshHub, worker.token, 'list_snapshots', {...returnHistoryKey, before_version: 2, limit: 1})
    assert.equal(originalReturnLatest.version, 2)
    assert.equal(returnApproved.notes.length, 2)
    const returnPendingPath = `/projects/${readyProject}/changes/${reviewReturnChange}/pending`
    const originalReturnPending = await api(freshHub, returnPendingPath, owner)
    assert.equal(originalReturnPending.length, 1)
    await reviewReturnedTask(reviewReturnTasks[2], 'approve', 'return-checklist-complete')
    const completedReturnTask = (await api(freshHub, returnPendingPath, owner)).find(row => row.task_id === reviewReturnTasks[2].id)
    assert.ok(completedReturnTask)
    const nativeWritebackRoute = returnPendingPath.replace('/pending', '/writeback-receipts')
    const nativeWritebackInput = {project: readyProject, change: reviewReturnChange, repository_id: completedReturnTask.source.repository_id,
      source_path: completedReturnTask.source.path, tasks: [completedReturnTask]}
    const nativeWritebackConflict = {...nativeWritebackInput, confirmation_id: 'return-postgres-conflict',
      file_sha256: reviewReturnDigest('Editor changed the checklist'), mismatches: [{task_id: completedReturnTask.task_id, reason: 'missing'}]}
    const nativeWritebackConfirm = {...nativeWritebackInput, confirmation_id: 'return-postgres-confirm',
      file_sha256: reviewReturnDigest('- [x] 1.3 Return completed checklist item\n')}
    await api(freshHub, '/openspec/conflict', owner, nativeWritebackConflict)
    await api(freshHub, '/openspec/ack', owner, nativeWritebackConfirm)
    const [nativeWritebackConflictRecord, nativeWritebackConfirmRecord] = await Promise.all(
      [nativeWritebackConflict, nativeWritebackConfirm].map(item => api(freshHub, `${nativeWritebackRoute}/${item.confirmation_id}`, owner)))
    assert.deepEqual(await api(freshHub, returnPendingPath, owner), originalReturnPending)
    const nativeReturnCredential = await api(freshHub, credentialPath, owner, {...issue, request_id: 'postgres-native-return-credential'})
    const nativeReturnScoped = await api(freshHub, credentialPath, owner, {...issue, project: readyProject,
      request_id: 'postgres-native-return-scoped', permissions: [{resource: 'task', resource_id: newTask.id, action: 'read', channel: 'rest'}]})
    const authorityTimeProbe = await api(freshHub, credentialPath, owner, {...issue, request_id: 'postgres-return-authority-time-probe'})
    await api(freshHub, '/whoami', authorityTimeProbe.token)
    await api(freshHub, `${credentialPath}/${authorityTimeProbe.token_id}`, owner, undefined, 200, 'DELETE')
    const nativeRenewalRequest = 'postgres-native-return-renew'
    const nativeRenewal = await api(freshHub, `/agents/${nativeRegistration.rotated.agent.agent_id}/credentials/renew`, owner,
      {request_id: nativeRenewalRequest, lifetime_seconds: 7200})
    assert.equal(nativeRenewal.token_id, nativeRegistration.active.token_id)
    assert.ok(Date.parse(nativeRenewal.expires_at) > Date.parse(nativeRegistration.active.expires_at))
    const returnReceiptBatchInput = {project: readyProject, request_id: 'return-pg-creation-batch', tasks: [
      {ref: 'first', title: 'Preserve the first batch response'},
      {ref: 'second', title: 'Preserve the second batch response', depends_on_refs: ['first']},
    ]}
    const nativeReturnBatch = await api(freshHub, '/tasks/create-batch', owner, returnReceiptBatchInput)
    const emptyReceiptProject = 'empty-return-receipts'
    await api(freshHub, '/projects', owner, {id: emptyReceiptProject})
    const emptyReceiptAgent = await api(freshHub, '/agents', owner, {project: emptyReceiptProject, name: 'Empty receipt Agent', scope: 'write'})
    const emptyClaimInput = {project: emptyReceiptProject, request_id: 'return-pg-empty-queue'}
    assert.equal(await api(freshHub, '/tasks/next', emptyReceiptAgent.token, emptyClaimInput), null)
    await api(freshHub, '/tasks/create', owner, {project: emptyReceiptProject, request_id: 'return-pg-later-queue-item', title: 'Queued after the original empty claim'})
    assert.equal(await api(freshHub, '/tasks/next', emptyReceiptAgent.token, emptyClaimInput), null)
    const activeReturnDependent = await api(freshHub, '/tasks/create', owner, {project: readyProject,
      request_id: 'core-return-active-dependency', title: 'Keep this prerequisite active', depends_on: [newTask.id]})
    const disabledReturnDependent = await api(freshHub, '/tasks/create', owner, {project: readyProject,
      request_id: 'core-return-disabled-dependency', title: 'Keep this prerequisite disabled', depends_on: [newTask.id]})
    await api(freshHub, '/tasks/dependencies/remove', owner, {project: readyProject, task_id: disabledReturnDependent.id,
      prerequisite_id: newTask.id, expected_version: disabledReturnDependent.version, request_id: 'disable-core-return-edge'})

    const returnFlags = ['-return-driver', 'mongodb', '-id', 'prepare-mongo-return', '-target-id', winner.target_id]
    const returnArgs = (action, epoch) => ['db-cutover', action, ...returnFlags, '-expected-epoch', String(epoch)]
    const changeReturn = async (action, epoch) => {
      const result = await runPostgresTransfer(returnArgs(action, epoch), winnerEnv)
      if (result.status === 0) return JSON.parse(result.stdout)
      throw new Error(`${action} failed: ${result.stderr}`)
    }
    const freezeReturn = returnArgs('freeze-return', seal.sealed_epoch)
    denied(freezeReturn.slice(0, 2).concat(freezeReturn.slice(4)), /SQLite return protocol/, winnerEnv)
    denied(freezeReturn, /FORBIDDEN/, {...winnerEnv, MANTIS_OWNER_TOKEN: worker.token})
    denied(freezeReturn.map(value => value === winner.target_id ? restoredActivation.target_id : value), /original activated PostgreSQL target/, duplicateEnv)
    denied(returnArgs('freeze-return', seal.source.epoch), /epoch does not match/, winnerEnv)
    const heldReturn = await api(freshHub, '/tasks/claim', worker.token,
      {project: readyProject, task_id: newTask.id, request_id: 'hold-before-mongo-return'})
    denied(freezeReturn, /drain live task leases/, winnerEnv)
    assert.deepEqual(winnerStatus(), activation)
    await api(freshHub, '/tasks/release', worker.token, {project: readyProject, task_id: newTask.id,
      claim_token: heldReturn.claim_token, lease_generation: heldReturn.lease_generation,
      request_id: 'drain-before-mongo-return', reason: 'Drain the task lease before freezing the return source'})
    await api(freshHub, '/memory/search/rebuild', owner, {project: readyProject})
    const catalogSearchRef = {project: readyProject, scope: 'project', key: 'return/catalog-pending'}
    const catalogSearchText = 'Pending projection before return freeze'
    await api(freshHub, '/memory', worker.token, {...catalogSearchRef, body: catalogSearchText,
      expected_version: 0, request_id: 'return-catalog-pending-search'})
    const sourceAuthorizationVersion = 7
    winnerSQL(`UPDATE mantis.tenants SET authorization_version=${sourceAuthorizationVersion} WHERE id='${readyTenant}'`)
    winnerSQL(`UPDATE mantis.agent_tokens SET expires_at=${submillisecond('expires_at')},
      revoked_at=${submillisecond('revoked_at')}
      WHERE tenant_id='${readyTenant}' AND token_id='${authorityTimeProbe.token_id}';
      UPDATE mantis.agent_token_activity SET last_used_at=${submillisecond('last_used_at')}
      WHERE tenant_id='${readyTenant}' AND token_id='${authorityTimeProbe.token_id}';
      UPDATE mantis.agent_presence SET last_heartbeat_at=${submillisecond('last_heartbeat_at')}
      WHERE tenant_id='${readyTenant}' AND agent_id='${worker.agent_id}'`)
    const graphBeforeReturn = await queryCutoverGraph(freshHub, owner, refs, 'default')
    const returnFrozen = await changeReturn('freeze-return', seal.sealed_epoch)
    assert.equal(returnFrozen.phase, 'return-frozen')
    assert.equal(returnFrozen.postgres_return.epoch, seal.sealed_epoch + 1)
    assert.deepEqual(await changeReturn('freeze-return', seal.sealed_epoch), returnFrozen)
    assert.deepEqual(returnFrozen.mongo_seal, seal)
    assert.deepEqual(returnFrozen.activation, activation.activation)
    assert.deepEqual(await queryCutoverGraph(freshHub, owner, refs, 'default'), graphBeforeReturn)
    for (const [path, input, saved] of [
      ['/openspec/conflict', nativeWritebackConflict, nativeWritebackConflictRecord],
      ['/openspec/ack', nativeWritebackConfirm, nativeWritebackConfirmRecord],
    ]) {
      const replay = await api(freshHub, path, owner, input)
      assert.equal(replay.acknowledged, 1)
      assert.deepEqual(await api(freshHub, `${nativeWritebackRoute}/${input.confirmation_id}`, owner), saved)
    }
    const changedWriteback = await api(freshHub, '/openspec/ack', owner,
      {...nativeWritebackConfirm, file_sha256: reviewReturnDigest('different bytes after freeze')}, 409)
    assert.equal(changedWriteback.code, 'CONFLICT')
    const freshConfirmation = 'new-writeback-while-postgres-frozen'
    const frozenWriteback = await api(freshHub, '/openspec/ack', owner,
      {...nativeWritebackConfirm, confirmation_id: freshConfirmation}, 409)
    assert.equal(frozenWriteback.code, 'STORAGE_FROZEN')
    const absent = await api(freshHub, `${nativeWritebackRoute}/${freshConfirmation}`, owner, undefined, 404)
    assert.equal(absent.code, 'NOT_FOUND')
    assert.deepEqual(await api(freshHub, returnPendingPath, owner), originalReturnPending)
    console.log('Frozen PostgreSQL source replayed both original writeback receipts and rejected a fresh confirmation')
    const inspectReturn = ['db-mongo-return-inspect', '-id', 'prepare-mongo-return', '-target-id', winner.target_id,
      '-expected-epoch', String(returnFrozen.postgres_return.epoch)]
    const inspect = (flags = inspectReturn, options = winnerOptions) => JSON.parse(execFileSync(binary, flags, options))
    const returnSource = inspect()
    assert.equal(returnSource.format, 'mantis-mongo-return-source/v1')
    assert.equal(returnSource.schema_version, expectedPostgresVersion)
    assert.deepEqual(returnSource.postgres_return, returnFrozen.postgres_return)
    assert.deepEqual(returnSource.mongo_seal, seal)
    assert.ok(returnSource.rows.tasks > 0)
    assert.equal(returnSource.rows.schema_migrations, undefined)
    assert.ok(returnSource.graph_objects > 0)
    assert.match(returnSource.source_sha256, /^[a-f0-9]{64}$/)
    assert.ok(!JSON.stringify(returnSource).includes(afterSeal.title))
    assert.ok(!JSON.stringify(returnSource).includes(owner))
    assert.deepEqual(inspect([...inspectReturn, '-expected-sha256', returnSource.source_sha256]), returnSource)
    const outputSettings = new URL(winnerEnv.MANTIS_POSTGRES_DSN)
    outputSettings.searchParams.set('timezone', 'Asia/Shanghai')
    outputSettings.searchParams.set('bytea_output', 'escape')
    assert.deepEqual(inspect(inspectReturn, {...winnerOptions, env: {...winnerEnv, MANTIS_POSTGRES_DSN: outputSettings.href}}), returnSource)
    denied(inspectReturn, /FORBIDDEN/, {...winnerEnv, MANTIS_OWNER_TOKEN: worker.token})
    denied(inspectReturn.map(value => value === winner.target_id ? restoredActivation.target_id : value), /SOURCE_MISMATCH/, duplicateEnv)
    denied(inspectReturn.map(value => value === String(returnFrozen.postgres_return.epoch) ? String(seal.sealed_epoch) : value),
      /SOURCE_MISMATCH/, winnerEnv)
    denied(inspectReturn, /graph object/, {...winnerEnv, MANTIS_GRAPH_BLOB_DIR: graphStore('mongo-return-missing-graphs')})
    const rewriteTitle = title => winnerSQL(`ALTER TABLE mantis.tasks DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.tasks SET title='${title}' WHERE id='${newTask.id}';
      ALTER TABLE mantis.tasks ENABLE TRIGGER mantis_staged_write_fence`)
    rewriteTitle('Changed PostgreSQL source row with the same count')
    try {
      const drifted = inspect()
      assert.deepEqual(drifted.rows, returnSource.rows)
      assert.notEqual(drifted.source_sha256, returnSource.source_sha256)
      denied([...inspectReturn, '-expected-sha256', returnSource.source_sha256], /SOURCE_MISMATCH/, winnerEnv)
    } finally {
      rewriteTitle(afterSeal.title)
    }
    assert.deepEqual(inspect(), returnSource)
    const returnTarget = {...winnerEnv, MANTIS_MONGODB_DATABASE: env.MANTIS_MONGODB_DATABASE + '_return_target'}
    const returnTargetOptions = {...winnerOptions, env: returnTarget}
    execFileSync(binary, ['init', '-driver', 'mongodb'], returnTargetOptions)
    const reserveReturn = ['db-mongo-return-reserve', ...inspectReturn.slice(1), '-expected-sha256', returnSource.source_sha256]
    const reserve = (flags = reserveReturn, options = returnTargetOptions) => JSON.parse(execFileSync(binary, flags, options))
    const reservations = await Promise.all([runTransfer(reserveReturn, returnTarget), runTransfer(reserveReturn, returnTarget)])
    const claimed = reservations.find(result => result.status === 0)
    assert.ok(claimed, reservations.map(result => result.stderr).join('\n'))
    const reservation = JSON.parse(claimed.stdout)
    for (const result of reservations) {
      if (result.status === 0) assert.deepEqual(JSON.parse(result.stdout), reservation)
      else assert.match(result.stderr, /CONFLICT/)
    }
    assert.equal(reservation.phase, 'reserved')
    assert.equal(reservation.tenant, readyTenant)
    assert.equal(reservation.postgres_target_id, winner.target_id)
    assert.equal(reservation.return_id, returnFrozen.postgres_return.cutover_id)
    assert.equal(reservation.return_epoch, returnFrozen.postgres_return.epoch)
    assert.equal(reservation.source_sha256, returnSource.source_sha256)
    assert.match(reservation.target_id, /^[a-f0-9]{32}$/)
    assert.notEqual(reservation.target_id, seal.source.source_id)
    assert.deepEqual(reserve(), reservation)
    denied(reserveReturn, /TARGET_MISMATCH/, {...winnerEnv, MANTIS_MONGODB_DATABASE: sourceEnv.MANTIS_MONGODB_DATABASE})
    denied(reserveReturn, /FORBIDDEN/, {...returnTarget, MANTIS_OWNER_TOKEN: worker.token})
    const occupiedReturnTarget = {...winnerEnv, MANTIS_MONGODB_DATABASE: returnTarget.MANTIS_MONGODB_DATABASE + '_occupied'}
    const occupiedOptions = {...returnTargetOptions, env: occupiedReturnTarget}
    const previousReturnHub = process.env.MANTIS_MONGO_RETURN_PROOF_PREVIOUS_HUB
    let previousCatalog
    if (previousReturnHub) {
      execFileSync(previousReturnHub, ['init', '-driver', 'mongodb'], occupiedOptions)
      previousCatalog = JSON.parse(execFileSync(previousReturnHub, ['db-status', '-driver', 'mongodb'], occupiedOptions))
      assert.equal(previousCatalog.version, 28)
    }
    execFileSync(binary, ['init', '-driver', 'mongodb'], occupiedOptions)
    if (previousCatalog) {
      const upgraded = JSON.parse(execFileSync(binary, ['db-status', '-driver', 'mongodb'], occupiedOptions))
      assert.equal(upgraded.version, 30)
      assert.deepEqual(upgraded.history.slice(0, previousCatalog.version), previousCatalog.history)
      assert.equal(upgraded.history.at(-1).filename, '030_mongo_return_activation.json')
    }
    const occupiedHub = await boot('audit', readyTenant, 'mongodb', occupiedReturnTarget)
    await api(occupiedHub, '/projects', owner, {id: 'existing-mongo-tenant-project', deps_unblock_on: 'done'})
    denied(reserveReturn, /TARGET_MISMATCH/, occupiedReturnTarget)
    await api(occupiedHub, '/tasks/create', owner, {project: 'existing-mongo-tenant-project', title: 'Existing target stays writable',
      request_id: 'occupied-return-target-preserves-writes'})
    const tryServeReturnTarget = (settings, tenant) => spawnSync(binary, ['serve', '-driver', 'mongodb', '-listen', '127.0.0.1:0'],
      {...returnTargetOptions, env: {...settings, MANTIS_TENANT_ID: tenant}, timeout: 10_000})
    for (const tenant of [readyTenant, 'another-return-tenant']) {
      const blocked = tryServeReturnTarget(returnTarget, tenant)
      assert.equal(blocked.status, 1)
      assert.match(blocked.stderr, /STORAGE_FROZEN.*return/i)
    }
    rewriteTitle('Changed source with an already reserved destination')
    try {
      const changed = inspect()
      denied([...reserveReturn.slice(0, -1), changed.source_sha256], /TARGET_MISMATCH/, returnTarget)
    } finally {
      rewriteTitle(afterSeal.title)
    }
    assert.deepEqual(reserve(), reservation)
    const stageReturnCore = ['db-mongo-return-stage', ...reserveReturn.slice(1), '-mongo-target-id', reservation.target_id]
    const inspectReturnCore = (action, database = returnTarget.MANTIS_MONGODB_DATABASE) => JSON.parse(fixtureAdmin(action, {
      MANTIS_FIXTURE_RETURN_DB: database, MANTIS_FIXTURE_RETURN_TASK: newTask.id,
    }))
    inspectReturnCore('insert-fixture-mongo-return-event')
    try {
      denied(stageReturnCore, /TARGET_MISMATCH.*project_events/, returnTarget)
      const rolledBack = inspectReturnCore('read-fixture-mongo-return-core')
      assert.equal(rolledBack.counts.projects, 0)
      assert.equal(rolledBack.counts.tasks, 0)
      assert.equal(rolledBack.counts.project_events, 1)
    } finally {
      inspectReturnCore('remove-fixture-mongo-return-event')
    }
    const returnCore = JSON.parse(execFileSync(binary, stageReturnCore, returnTargetOptions))
    assert.deepEqual(returnCore.reservation, reservation)
    const coreCollections = ['projects', 'repository_bindings', 'plans', 'tasks', 'task_dependencies', 'project_events']
    for (const name of coreCollections) assert.equal(returnCore.copied[name], returnSource.rows[name], name)
    assert.ok(returnCore.copied.task_dependencies > 0)
    assert.ok(returnCore.deferred.plan_documents > 0)
    assert.equal(returnSource.rows.task_lease_recoveries, 1, 'the frozen source must contain a retired ticket digest')
    assert.equal(returnCore.deferred.task_lease_recoveries, undefined, 'drained ticket digests must not block the return')
    const stagedCore = inspectReturnCore('read-fixture-mongo-return-core')
    assert.deepEqual(stagedCore.counts, returnCore.copied)
    assert.equal(stagedCore.task.id, newTask.id)
    assert.equal(stagedCore.task.title, afterSeal.title)
    assert.equal(stagedCore.task.status, 'todo')
    assert.deepEqual(Object.fromEntries(stagedCore.dependencies.map(edge => [edge.id.task, [edge.source, edge.disabled]])), {
      [activeReturnDependent.id]: ['manual', false], [disabledReturnDependent.id]: ['manual', true],
    })
    assert.deepEqual(JSON.parse(execFileSync(binary, stageReturnCore, returnTargetOptions)), returnCore)
    inspectReturnCore('change-fixture-mongo-return-task')
    try {
      denied(stageReturnCore, /TARGET_MISMATCH.*tasks/, returnTarget)
    } finally {
      fixtureAdmin('reset-fixture-mongo-return-task', {MANTIS_FIXTURE_RETURN_DB: returnTarget.MANTIS_MONGODB_DATABASE,
        MANTIS_FIXTURE_RETURN_TASK: newTask.id, MANTIS_FIXTURE_RETURN_TITLE: afterSeal.title})
    }
    assert.deepEqual(JSON.parse(execFileSync(binary, stageReturnCore, returnTargetOptions)), returnCore)
    const stageReturnAuthority = ['db-mongo-return-authority', ...stageReturnCore.slice(1)]
    const returnAuthority = JSON.parse(execFileSync(binary, stageReturnAuthority, returnTargetOptions))
    assert.deepEqual(returnAuthority.reservation, reservation)
    assert.equal(returnAuthority.copied.agents, returnSource.rows.agents)
    assert.equal(returnAuthority.copied.credentials, returnSource.rows.agent_tokens)
    assert.ok(returnAuthority.copied.project_grants > 0)
    assert.equal(returnAuthority.deferred.agent_tokens, undefined)
    const probeReturnAuthority = (credential, channel = 'rest', project = '', db = returnTarget.MANTIS_MONGODB_DATABASE, task = '') =>
      JSON.parse(fixtureAdmin('verify-fixture-mongo-return-authority', {MANTIS_FIXTURE_RETURN_DB: db,
        MANTIS_FIXTURE_RETURN_CREDENTIAL: credential, MANTIS_FIXTURE_RETURN_CHANNEL: channel, MANTIS_FIXTURE_RETURN_PROJECT: project,
        MANTIS_FIXTURE_RETURN_SCOPE_TASK: task}))
    assert.deepEqual(probeReturnAuthority(owner), {id: 'owner', owner: true, project: '', scope: 'admin'})
    const expectedReader = {id: worker.agent_id, owner: false, project: reviewProject, scope: 'read'}
    assert.deepEqual(probeReturnAuthority(current.token, 'rest', reviewProject), expectedReader)
    assert.deepEqual(probeReturnAuthority(nativeReturnCredential.token, 'rest', reviewProject), expectedReader)
    assert.equal(probeReturnAuthority(nativeReturnCredential.token, 'mcp').code, 'FORBIDDEN')
    assert.equal(probeReturnAuthority(current.token, 'rest', readyProject).code, 'FORBIDDEN')
    assert.equal(probeReturnAuthority(retired.token).code, 'UNAUTHORIZED')
    const authorityTimes = (database = returnTarget.MANTIS_MONGODB_DATABASE) => JSON.parse(fixtureAdmin('read-fixture-mongo-return-authority-times', {
      MANTIS_FIXTURE_RETURN_DB: database, MANTIS_FIXTURE_RETURN_AGENT: worker.agent_id, MANTIS_OWNER_TOKEN: owner,
    }))
    const utcExact = value => {
      if (value == null) return value
      const fraction = (value.match(/\.(\d+)/)?.[1] ?? '').replace(/0+$/, '')
      return new Date(value).toISOString().slice(0, 19) + (fraction ? `.${fraction}` : '') + 'Z'
    }
    const selectTokenTimes = row => ({
      expires_at: utcExact(row.expires_at), revoked_at: utcExact(row.revoked_at), last_used_at: utcExact(row.last_used_at),
    })
    const credentialTimes = tokens => Object.fromEntries(tokens.map(row => [row.token_id, selectTokenTimes(row)]))
    const expectedAuthorityTimes = {
      tokens: credentialTimes((await api(freshHub, credentialPath, owner)).items),
      heartbeat: utcExact((await api(freshHub, `/projects/${readyProject}/agents`, owner))
        .find(agent => agent.agent_id === worker.agent_id).last_heartbeat_at),
    }
    for (const field of ['expires_at', 'revoked_at', 'last_used_at']) {
      assert.match(expectedAuthorityTimes.tokens[authorityTimeProbe.token_id][field], seededTimestamp)
    }
    assert.match(expectedAuthorityTimes.heartbeat, seededTimestamp)
    const restoredAuthorityTimes = authorityTimes()
    assert.deepEqual(credentialTimes(restoredAuthorityTimes.tokens), expectedAuthorityTimes.tokens)
    assert.equal(restoredAuthorityTimes.heartbeat, expectedAuthorityTimes.heartbeat)
    assert.equal(returnAuthority.deferred['agent_tokens.timestamp_precision'], undefined)
    assert.equal(returnAuthority.deferred['agent_presence.timestamp_precision'], undefined)
    const scopedRead = task => probeReturnAuthority(nativeReturnScoped.token, 'rest', readyProject, returnTarget.MANTIS_MONGODB_DATABASE, task)
    assert.deepEqual(scopedRead(newTask.id), {id: worker.agent_id, owner: false, project: readyProject, scope: 'write'})
    assert.equal(scopedRead(activeReturnDependent.id).code, 'FORBIDDEN')
    const authorityDriftArgs = {MANTIS_FIXTURE_RETURN_DB: returnTarget.MANTIS_MONGODB_DATABASE, MANTIS_FIXTURE_RETURN_AGENT: worker.agent_id}
    fixtureAdmin('change-fixture-mongo-return-grant', authorityDriftArgs)
    try {
      denied(stageReturnAuthority, /TARGET_MISMATCH.*project_grants/, returnTarget)
    } finally {
      fixtureAdmin('reset-fixture-mongo-return-grant', authorityDriftArgs)
    }
    assert.deepEqual(JSON.parse(execFileSync(binary, stageReturnAuthority, returnTargetOptions)), returnAuthority)
    const stageReturnReviews = ['db-mongo-return-reviews', ...stageReturnCore.slice(1)]
    const returnReviews = JSON.parse(execFileSync(binary, stageReturnReviews, returnTargetOptions))
    assert.deepEqual(returnReviews.reservation, reservation)
    assert.equal(returnReviews.copied.task_writebacks, returnSource.rows.writeback_outbox)
    assert.ok(returnReviews.copied.task_submissions >= 2)
    assert.ok(returnReviews.copied.task_rework_preferences >= 1)
    const probeReturnReview = (task, database = returnTarget.MANTIS_MONGODB_DATABASE, project = readyProject, credential = worker.token) =>
      JSON.parse(fixtureAdmin('verify-fixture-mongo-return-review', {
        MANTIS_FIXTURE_RETURN_DB: database, MANTIS_FIXTURE_RETURN_REVIEW_TASK: task.id, MANTIS_FIXTURE_RETURN_REVIEW_CHANGE: reviewReturnChange,
        MANTIS_FIXTURE_RETURN_PROJECT: project, MANTIS_FIXTURE_RETURN_CREDENTIAL: credential, MANTIS_OWNER_TOKEN: owner,
      }))
    const reviewedTask = probeReturnReview(reviewReturnTasks[0])
    const rejectedTask = probeReturnReview(reviewReturnTasks[1])
    assert.deepEqual(reviewedTask.submission, {agent: worker.agent_id, revision: returnApproved.submission_revision, original_credential: true})
    assert.deepEqual(rejectedTask.submission, {agent: worker.agent_id, revision: returnRejected.submission_revision, original_credential: true})
    assert.equal(rejectedTask.preferred_agent, worker.agent_id)
    const sourceReviewDeadline = (project, task) => utcExact(winnerSQL(`
      SELECT to_char(preferred_until AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"')
        FROM mantis.tasks WHERE project_id='${project}' AND id='${task}'`))
    assert.equal(rejectedTask.preferred_until, sourceReviewDeadline(readyProject, reviewReturnTasks[1].id))
    assert.equal(returnReviews.deferred['tasks.rework_timestamp_precision'], undefined)
    assert.deepEqual(reviewedTask.pending, originalReturnPending)
    const probeRunnerSubmission = (task, database = returnTarget.MANTIS_MONGODB_DATABASE) =>
      probeReturnReview(task, database, nativeRunnerProject, nativeRunner.worker.token).submission
    const expectedRunnerSubmission = {agent: nativeRunner.worker.agent_id, revision: 1, original_credential: true}
    assert.deepEqual(probeRunnerSubmission(nativeRunner.succeeded.task), expectedRunnerSubmission)
    const recoveredRunnerReview = probeReturnReview(nativeRunner.automatic, returnTarget.MANTIS_MONGODB_DATABASE, nativeRunnerProject, nativeRunner.worker.token)
    assert.deepEqual(recoveredRunnerReview.submission, expectedRunnerSubmission)
    assert.equal(recoveredRunnerReview.preferred_agent, nativeRunner.worker.agent_id)
    assert.equal(recoveredRunnerReview.preferred_until, sourceReviewDeadline(nativeRunnerProject, nativeRunner.automatic.id))
    assert.deepEqual(probeRunnerSubmission(nativeRunner.failed.task), {agent: '', revision: 0, original_credential: false})
    assert.deepEqual(probeRunnerSubmission(nativeRunner.reblocked.task), {agent: '', revision: 0, original_credential: false})
    assert.equal(returnReviews.copied.runner_submissions_recovered_from_history, 1)
    assert.equal(returnReviews.deferred['tasks.submission_provenance'], undefined)
    assert.equal(returnReviews.deferred['scylla_task_credential_provenance'], undefined)
    assert.deepEqual(JSON.parse(execFileSync(binary, stageReturnReviews, returnTargetOptions)), returnReviews)
    assert.deepEqual(JSON.parse(execFileSync(binary, stageReturnCore, returnTargetOptions)), returnCore)
    const stageReturnHistory = ['db-mongo-return-history', ...stageReturnCore.slice(1)]
    const returnHistory = JSON.parse(execFileSync(binary, stageReturnHistory, returnTargetOptions))
    assert.deepEqual(returnHistory.reservation, reservation)
    assert.equal(returnHistory.copied.task_checkpoint_versions, returnSource.rows.task_checkpoint_versions)
    assert.equal(returnHistory.copied.task_checkpoints, returnSource.rows.task_checkpoints)
    assert.equal(returnHistory.copied.task_notes, (returnSource.rows.task_notes ?? 0) + (returnSource.rows.imported_task_notes ?? 0))
    const probeReturnHistory = (database = returnTarget.MANTIS_MONGODB_DATABASE) => JSON.parse(fixtureAdmin('verify-fixture-mongo-return-history', {
      MANTIS_FIXTURE_RETURN_DB: database, MANTIS_FIXTURE_RETURN_HISTORY_TASK: returnHistoryKey.task_id,
      MANTIS_FIXTURE_RETURN_CREDENTIAL: worker.token,
    }))
    const migratedHistory = probeReturnHistory()
    assert.match(originalReturnLatest.saved_at, seededTimestamp)
    assert.deepEqual({task_id: migratedHistory.task_id, ...migratedHistory.latest}, originalReturnLatest)
    assert.deepEqual(migratedHistory.prior_versions.map(({Version, Author, SavedAt, Branch, Commit}) => ({
      task_id: migratedHistory.task_id, version: Version, author: Author, saved_at: SavedAt,
      ...(Branch && {branch: Branch}), ...(Commit && {commit: Commit}),
    })), originalReturnHistory.items)
    assert.deepEqual(migratedHistory.notes.map(({ID, Author, Kind, Body, Created}) => ({
      id: ID, author: Author, kind: Kind, body: Body, created_at: Created,
    })), returnApproved.notes)
    for (const note of returnApproved.notes) assert.equal(migratedHistory.events[note.id], note.created_at)
    for (const field of ['project_events', 'task_notes', 'task_checkpoints', 'task_checkpoint_versions']) {
      assert.equal(returnHistory.deferred[field + '.timestamp_precision'], undefined, field)
    }
    const checkpointDrift = {MANTIS_FIXTURE_RETURN_DB: returnTarget.MANTIS_MONGODB_DATABASE,
      MANTIS_FIXTURE_RETURN_HISTORY_TASK: returnHistoryKey.task_id}
    fixtureAdmin('change-fixture-mongo-return-checkpoint', checkpointDrift)
    try {
      denied(stageReturnHistory, /TARGET_MISMATCH.*task_checkpoints/, returnTarget)
    } finally {
      fixtureAdmin('reset-fixture-mongo-return-checkpoint', checkpointDrift)
    }
    fixtureAdmin('shift-fixture-mongo-return-checkpoint-time', checkpointDrift)
    try {
      denied(stageReturnHistory, /TARGET_MISMATCH.*task_checkpoints/, returnTarget)
    } finally {
      fixtureAdmin('reset-fixture-mongo-return-checkpoint-time', checkpointDrift)
    }
    assert.deepEqual(JSON.parse(execFileSync(binary, stageReturnHistory, returnTargetOptions)), returnHistory)
    assert.deepEqual(JSON.parse(execFileSync(binary, stageReturnCore, returnTargetOptions)), returnCore)
    assert.deepEqual(JSON.parse(execFileSync(binary, stageReturnReviews, returnTargetOptions)), returnReviews)
    const returnDocumentKey = join(work, 'return-mongo-content-keys.json')
    const wrongReturnDocumentKey = join(work, 'wrong-return-mongo-content-keys.json')
    for (const file of [returnDocumentKey, wrongReturnDocumentKey]) {
      writeFileSync(file, JSON.stringify({active: 'returned-docs', keys: {'returned-docs': randomBytes(32).toString('base64')}}), {mode: 0o600})
    }
    const stageReturnDocuments = ['db-mongo-return-documents', ...stageReturnCore.slice(1), '-mongo-content-key-file', returnDocumentKey]
    const returnDocuments = JSON.parse(execFileSync(binary, stageReturnDocuments, returnTargetOptions))
    denied(stageReturnDocuments, /content key/i, {...returnTarget, MANTIS_CONTENT_KEY_FILE: returnDocumentKey})
    assert.deepEqual(returnDocuments.reservation, reservation)
    assert.equal(returnDocuments.copied.plan_documents, returnSource.rows.plan_documents)
    assert.ok(returnDocuments.copied.document_write_receipts >= 4)
    const probeReturnDocument = (document, credential = worker.token, request = '', database = returnTarget.MANTIS_MONGODB_DATABASE) =>
      JSON.parse(fixtureAdmin('verify-fixture-mongo-return-document', {MANTIS_FIXTURE_RETURN_DB: database,
        MANTIS_FIXTURE_RETURN_CREDENTIAL: credential, MANTIS_FIXTURE_RETURN_DOCUMENT: document.name,
        MANTIS_FIXTURE_RETURN_DOCUMENT_VERSION: String(document.version ?? 0),
        MANTIS_FIXTURE_RETURN_DOCUMENT_TASK: document.task_id ?? '', MANTIS_FIXTURE_RETURN_DOCUMENT_CHANGE: document.change ?? '',
        MANTIS_FIXTURE_RETURN_CONTENT_KEY_FILE: returnDocumentKey, MANTIS_FIXTURE_RETURN_DOCUMENT_REQUEST: request}))
    const migratedDocument = probeReturnDocument(ref, worker.token, nativeDocumentInput.request_id)
    const exactDocumentDate = ({created_at, ...rest}) => ({created_at: utcExact(created_at), ...rest})
    assert.deepEqual(exactDocumentDate(migratedDocument.document), exactDocumentDate({...nativeReturnDocument, content: nativeDocumentInput.content}))
    assert.equal(returnDocuments.deferred['plan_documents.timestamp_precision'], undefined)
    assert.deepEqual(migratedDocument.receipt, nativeReturnDocument)
    assert.deepEqual(probeReturnDocument({...ref, version: 1}), {document: {...firstDoc, content: draft.content}, key_id: 'returned-docs', encrypted: true})
    assert.deepEqual(probeReturnDocument({...ref, task_id: task.id}), {document: {...taskDoc, content: draft.content}, key_id: 'returned-docs', encrypted: true})
    assert.deepEqual(probeReturnDocument(ref, current.token), {code: 'FORBIDDEN'})
    assert.equal(migratedDocument.key_id, 'returned-docs')
    assert.equal(migratedDocument.encrypted, true)
    denied(stageReturnDocuments.map(arg => arg === returnDocumentKey ? wrongReturnDocumentKey : arg), /TARGET_MISMATCH.*plan_content_keys/, returnTarget)
    const documentDrift = {MANTIS_FIXTURE_RETURN_DB: returnTarget.MANTIS_MONGODB_DATABASE, MANTIS_FIXTURE_RETURN_DOCUMENT: draft.name}
    fixtureAdmin('flip-fixture-mongo-return-document', documentDrift)
    try {
      denied(stageReturnDocuments, /TARGET_MISMATCH.*plan_documents/, returnTarget)
    } finally {
      fixtureAdmin('flip-fixture-mongo-return-document', documentDrift)
    }
    assert.deepEqual(JSON.parse(execFileSync(binary, stageReturnDocuments, returnTargetOptions)), returnDocuments)
    const stageReturnMemory = ['db-mongo-return-memory', ...stageReturnDocuments.slice(1)]
    const returnedMemory = JSON.parse(execFileSync(binary, stageReturnMemory, returnTargetOptions))
    assert.deepEqual(returnedMemory.reservation, reservation)
    assert.equal(returnedMemory.copied.memory_revisions, returnSource.rows.memory_entries)
    assert.equal(returnedMemory.copied.memory_tombstones, returnSource.rows.memory_tombstones)
    assert.ok(returnedMemory.copied.memory_command_receipts >= 10)
    const probeReturnMemory = (memory, credential = worker.token, search = '', request = '', database = returnTarget.MANTIS_MONGODB_DATABASE) =>
      JSON.parse(fixtureAdmin('verify-fixture-mongo-return-memory', {MANTIS_FIXTURE_RETURN_DB: database,
        MANTIS_FIXTURE_RETURN_CREDENTIAL: credential, MANTIS_FIXTURE_RETURN_MEMORY: JSON.stringify(memory),
        MANTIS_FIXTURE_RETURN_CONTENT_KEY_FILE: returnDocumentKey, MANTIS_FIXTURE_RETURN_MEMORY_SEARCH: search, MANTIS_FIXTURE_RETURN_MEMORY_REQUEST: request}))
    const migratedMemory = probeReturnMemory(memoryRef, worker.token, '', nativeMemoryInput.request_id)
    assert.deepEqual(migratedMemory.history, [4, 3])
    assert.equal(migratedMemory.record.Body, nativeReturnMemory.body)
    assert.equal(migratedMemory.record.Author, nativeReturnMemory.author)
    assert.equal(utcExact(migratedMemory.record.Created), utcExact(nativeReturnMemory.created_at))
    assert.equal(returnedMemory.deferred['memory_entries.timestamp_precision'], undefined)
    assert.equal(returnedMemory.deferred['memory_tombstones.timestamp_precision'], undefined)
    assert.deepEqual(migratedMemory.receipt, {version: 4, author: nativeReturnMemory.author, created_at: nativeReturnMemory.created_at})
    assert.equal(migratedMemory.retired, 2)
    assert.equal(migratedMemory.key_id, 'returned-docs')
    assert.equal(migratedMemory.encrypted, true)
    assert.deepEqual(migratedMemory.search, {key_id: 'returned-docs', version: 4})
    assert.deepEqual(probeReturnMemory({...memoryRef, version: 2}), {code: 'NOT_FOUND'})
    assert.deepEqual(probeReturnMemory(fullyRetiredMemory), {code: 'NOT_FOUND'})
    const sourceKnowledgeTime = (field, table, filter) => utcExact(winnerSQL(
      `SELECT to_char(${field} AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') FROM mantis.${table}
        WHERE tenant_id='${readyTenant}' AND project_id='${readyProject}' AND ${filter}`))
    const probeRetirementTime = config => JSON.parse(fixtureAdmin('read-fixture-mongo-return-memory-tombstone', {
      MANTIS_FIXTURE_RETURN_DB: config.MANTIS_MONGODB_DATABASE, MANTIS_FIXTURE_RETURN_MEMORY_KEY: fullyRetiredMemory.key,
    }))
    const retirementTime = probeRetirementTime(returnTarget)
    assert.deepEqual(retirementTime, {through: 1,
      deleted_at: sourceKnowledgeTime('deleted_at', 'memory_tombstones', `scope='project' AND memory_key='${fullyRetiredMemory.key}'`)
    })
    assert.deepEqual(probeReturnMemory(memoryRef, worker.token, 'Native return guidance'), [memoryRef.key])
    assert.deepEqual(probeReturnMemory(memoryRef, worker.token, 'cannot resurrect'), [])
    const privateRef = {project: readyProject, scope: 'agent', owner: worker.agent_id, key: privateMemory.key}
    const migratedPrivate = probeReturnMemory(privateRef)
    assert.equal(migratedPrivate.record.Body, originalPrivate.body)
    assert.equal(migratedPrivate.search, null)
    assert.deepEqual(probeReturnMemory(privateRef, observer.token), {code: 'FORBIDDEN'})
    assert.deepEqual(probeReturnMemory(memoryRef, current.token), {code: 'FORBIDDEN'})
    assert.equal(probeReturnMemory({project: readyProject, scope: 'task', key: taskMemory.key, task_id: task.id}).record.Body, originalTaskMemory.body)
    const memoryDrift = {MANTIS_FIXTURE_RETURN_DB: returnTarget.MANTIS_MONGODB_DATABASE}
    fixtureAdmin('change-fixture-mongo-return-memory-search', memoryDrift)
    try {
      denied(stageReturnMemory, /TARGET_MISMATCH.*memory_heads/, returnTarget)
    } finally {
      fixtureAdmin('reset-fixture-mongo-return-memory-search', memoryDrift)
    }
    assert.deepEqual(JSON.parse(execFileSync(binary, stageReturnMemory, returnTargetOptions)), returnedMemory)
    assert.deepEqual(JSON.parse(execFileSync(binary, stageReturnDocuments, returnTargetOptions)), returnDocuments)
    const stageReturnFiles = ['db-mongo-return-files', ...stageReturnDocuments.slice(1)]
    const returnedFiles = JSON.parse(execFileSync(binary, stageReturnFiles, returnTargetOptions))
    assert.deepEqual(returnedFiles.reservation, reservation)
    assert.equal(returnedFiles.copied.memory_file_conflicts, returnSource.rows.memory_file_conflicts)
    assert.equal(returnedFiles.copied.memory_file_pins, returnSource.rows.memory_file_pins)
    assert.ok(returnedFiles.copied.memory_file_receipts >= (unpinReceipt ? 9 : 8))
    assert.ok(returnedFiles.copied.knowledge_retention_receipts >= 2)
    const probeReturnFile = (file, conflict = nativeFileConflict.conflict_id, token = owner, database = returnTarget.MANTIS_MONGODB_DATABASE) =>
      JSON.parse(fixtureAdmin('verify-fixture-mongo-return-file', {MANTIS_FIXTURE_RETURN_DB: database,
        MANTIS_FIXTURE_RETURN_CREDENTIAL: token, MANTIS_FIXTURE_RETURN_FILE: JSON.stringify(file),
        MANTIS_FIXTURE_RETURN_FILE_CONFLICT: conflict, MANTIS_FIXTURE_RETURN_CONTENT_KEY_FILE: returnDocumentKey,
        MANTIS_FIXTURE_RETURN_FILE_REQUEST: nativeFileEdit.request_id, MANTIS_FIXTURE_RETURN_RETENTION_REQUEST: firstRetention.request_id}))
    const migratedFile = probeReturnFile(nativePin)
    assert.equal(migratedFile.conflict.ID, nativeFileConflict.conflict_id)
    assert.equal(migratedFile.conflict.Incoming, nativeFileEdit.content)
    assert.equal(migratedFile.conflict.Base.version, 3)
    assert.equal(migratedFile.conflict.Observed.version, 4)
    assert.equal(migratedFile.conflict.Resolution, '')
    assert.equal(migratedFile.pin.actor, 'owner')
    assert.notEqual(migratedFile.pin.at, '0001-01-01T00:00:00Z')
    assert.equal(migratedFile.pin.at, sourceKnowledgeTime('pinned_at', 'memory_file_pins',
      `memory_key='${nativePin.machine}/${nativePin.logical_path}' AND version=${nativePin.version}`))
    assert.equal(migratedFile.conflict.CreatedAt, sourceKnowledgeTime('created_at', 'memory_file_conflicts', `id='${nativeFileConflict.conflict_id}'`))
    assert.deepEqual(probeReturnFile(legacyPin).pin, {actor: '', at: '0001-01-01T00:00:00Z'})
    assert.equal(migratedFile.key_id, 'returned-docs')
    assert.equal(migratedFile.encrypted, true)
    assert.equal(migratedFile.candidates, 1)
    assert.deepEqual(migratedFile.sync_receipt, nativeFileConflict)
    assert.deepEqual(migratedFile.retention_receipt, {FileVersions: originalRetention.file_versions, GraphObjects: originalRetention.graph_objects})
    const migratedDecision = probeReturnFile(nativePin, pendingConflict.conflict_id).conflict
    assert.equal(migratedDecision.Resolution, 'incoming')
    assert.equal(migratedDecision.ResolvedVersion, resolvedAfterCutover.head.version)
    assert.equal(migratedDecision.ResolvedBy, 'owner')
    assert.equal(migratedDecision.ResolvedAt, sourceKnowledgeTime('resolved_at', 'memory_file_conflicts', `id='${pendingConflict.conflict_id}'`))
    for (const name of ['memory_file_conflicts.created_at_precision', 'memory_file_conflicts.resolved_at_precision', 'memory_file_pins.timestamp_precision']) {
      assert.equal(returnedFiles.deferred[name], undefined, name)
    }
    const migratedPrunedBase = probeReturnFile(nativePin, prunedBaseConflict.conflict_id).conflict
    assert.equal(migratedPrunedBase.BaseVersion, 1)
    assert.equal(migratedPrunedBase.Base, null)
    assert.equal(migratedPrunedBase.Observed.version, 4)
    assert.deepEqual(probeReturnFile(nativePin, nativeFileConflict.conflict_id, worker.token), {code: 'FORBIDDEN'})
    const conflictDrift = {MANTIS_FIXTURE_RETURN_DB: returnTarget.MANTIS_MONGODB_DATABASE,
      MANTIS_FIXTURE_RETURN_FILE_CONFLICT: nativeFileConflict.conflict_id}
    fixtureAdmin('flip-fixture-mongo-return-file-candidate', conflictDrift)
    try {
      denied(stageReturnFiles, /TARGET_MISMATCH.*memory_file_conflicts/, returnTarget)
    } finally {
      fixtureAdmin('flip-fixture-mongo-return-file-candidate', conflictDrift)
    }
    assert.deepEqual(JSON.parse(execFileSync(binary, stageReturnFiles, returnTargetOptions)), returnedFiles)
    assert.deepEqual(JSON.parse(execFileSync(binary, stageReturnMemory, returnTargetOptions)), returnedMemory)
    const stageReturnRefs = ['db-mongo-return-refs', ...stageReturnCore.slice(1)]
    const returnedRefs = JSON.parse(execFileSync(binary, stageReturnRefs, returnTargetOptions))
    assert.deepEqual(returnedRefs.reservation, reservation)
    for (const relation of ['repository_branch_inventories', 'repository_ref_policies', 'repository_ref_grants']) {
      assert.equal(returnedRefs.copied[relation], returnSource.rows[relation])
    }
    assert.ok(returnedRefs.copied.repository_ref_receipts >= 10)
    const probeReturnRefs = (token, repository = refs.repository.repository_id, database = returnTarget.MANTIS_MONGODB_DATABASE) =>
      JSON.parse(fixtureAdmin('verify-fixture-mongo-return-refs', {MANTIS_FIXTURE_RETURN_DB: database,
        MANTIS_FIXTURE_RETURN_CREDENTIAL: token, MANTIS_FIXTURE_RETURN_REPOSITORY: repository,
        MANTIS_FIXTURE_RETURN_REPOSITORY_OBSERVATION: repository === refs.repository.repository_id ? returnRefInput.request_id : '',
        MANTIS_FIXTURE_RETURN_REPOSITORY_POLICY: repository === refs.repository.repository_id ? earlierReturnPolicy.request_id : ''}))
    const migratedRefs = probeReturnRefs(owner)
    assert.equal(migratedRefs.inventory.Version, sourceReturnInventory.version)
    assert.equal(migratedRefs.inventory.DefaultBranch, sourceReturnInventory.default_branch)
    assert.deepEqual(migratedRefs.inventory.Branches, sourceReturnInventory.branches)
    assert.equal(utcExact(migratedRefs.inventory.ObservedAt), utcExact(sourceReturnInventory.observed_at))
    assert.equal(migratedRefs.policy.Version, sourceReturnPolicy.version)
    assert.deepEqual(migratedRefs.policy.Grants, sourceReturnPolicy.grants)
    assert.deepEqual(migratedRefs.earlier_policy.Policy.Grants[returnRefObserver.agent_id], ['main'])
    assert.deepEqual(migratedRefs.observation.Inventory, migratedRefs.inventory)
    const restrictedRefs = probeReturnRefs(worker.token)
    assert.equal(restrictedRefs.inventory.DefaultBranch, '')
    assert.deepEqual(restrictedRefs.inventory.Branches, [refs.review])
    assert.equal(restrictedRefs.policy_code, 'FORBIDDEN')
    assert.deepEqual(probeReturnRefs(reissuedReturnRef.token).inventory.Branches, [])
    assert.deepEqual(probeReturnRefs(initialReturnRef.token), {code: 'UNAUTHORIZED'})
    const emptyRefs = probeReturnRefs(owner, emptyReturnRepo.id)
    assert.deepEqual(emptyRefs.inventory.Branches, [])
    assert.deepEqual(emptyRefs.policy.Grants, {})
    assert.equal(emptyRefs.policy.Mode, 'project')
    const refDrift = {MANTIS_FIXTURE_RETURN_DB: returnTarget.MANTIS_MONGODB_DATABASE,
      MANTIS_FIXTURE_RETURN_REPOSITORY: refs.repository.repository_id}
    fixtureAdmin('change-fixture-mongo-return-ref-policy', refDrift)
    try {
      denied(stageReturnRefs, /TARGET_MISMATCH.*repository_ref_policies/, returnTarget)
    } finally {
      fixtureAdmin('reset-fixture-mongo-return-ref-policy', refDrift)
    }
    assert.deepEqual(JSON.parse(execFileSync(binary, stageReturnRefs, returnTargetOptions)), returnedRefs)
    assert.deepEqual(probeReturnRefs(reissuedReturnRef.token).inventory.Branches, [])
    const returnGraphDir = graphStore('mongo-return-target-graphs')
    const stageReturnGraphs = ['db-mongo-return-graphs', ...stageReturnCore.slice(1), '-mongo-content-key-file', returnDocumentKey,
      '-mongo-graph-blob-dir', returnGraphDir]
    const readyReturn = ['db-mongo-return-ready', ...stageReturnGraphs.slice(1)]
    denied(readyReturn, /CUTOVER_INCOMPLETE/, returnTarget)
    const returnedGraphs = JSON.parse(execFileSync(binary, stageReturnGraphs, returnTargetOptions))
    assert.deepEqual(returnedGraphs.reservation, reservation)
    for (const relation of ['repository_graph_builds', 'repository_graph_targets', 'repository_graph_snapshots']) {
      assert.equal(returnedGraphs.copied[relation], returnSource.rows[relation])
    }
    assert.ok(returnedGraphs.copied.graph_publication_receipts >= 5)
    const probeReturnGraph = (token, branch = '', commit = '', request = '', config = {...returnTarget, MANTIS_GRAPH_BLOB_DIR: returnGraphDir}, build = '') =>
      JSON.parse(fixtureAdmin('verify-fixture-mongo-return-graph', {MANTIS_FIXTURE_RETURN_DB: config.MANTIS_MONGODB_DATABASE,
        MANTIS_FIXTURE_RETURN_GRAPH_DIR: config.MANTIS_GRAPH_BLOB_DIR, MANTIS_FIXTURE_RETURN_CONTENT_KEY_FILE: returnDocumentKey,
        MANTIS_FIXTURE_RETURN_CREDENTIAL: token, MANTIS_FIXTURE_RETURN_REPOSITORY: refs.repository.repository_id,
        MANTIS_FIXTURE_RETURN_GRAPH_BRANCH: branch, MANTIS_FIXTURE_RETURN_GRAPH_COMMIT: commit,
        MANTIS_FIXTURE_RETURN_GRAPH_REQUEST: request, MANTIS_FIXTURE_RETURN_GRAPH_BUILD: build}))
    const migratedDefaultGraph = probeReturnGraph(owner)
    assert.equal(migratedDefaultGraph.status.snapshot.id, graphBeforeReturn.status.snapshot.id)
    assert.equal(migratedDefaultGraph.status.branch, 'main')
    const historicalCommit = refs.historicalGraph.result.snapshot.commit
    const migratedHistoricalGraph = probeReturnGraph(owner, '', historicalCommit, refs.historicalGraph.input.request_id)
    assert.equal(migratedHistoricalGraph.status.snapshot.id, refs.historicalGraph.result.snapshot.id)
    assert.deepEqual(migratedHistoricalGraph.artifact, refs.historicalGraph.input.artifact)
    assert.deepEqual(migratedHistoricalGraph.receipt.Result, refs.historicalGraph.result)
    const migratedNativeGraph = probeReturnGraph(owner, nativeBranch.name, '', nativeGraphInput.request_id)
    assert.equal(migratedNativeGraph.status.snapshot.id, nativeGraph.snapshot.id)
    assert.equal(utcExact(migratedNativeGraph.status.snapshot.created_at), utcExact(nativeGraph.snapshot.created_at))
    assert.deepEqual(migratedNativeGraph.artifact, nativeGraphArtifact)
    assert.deepEqual(migratedNativeGraph.receipt.Result, nativeGraph)
    const stagedPendingGraph = probeReturnGraph(owner, pendingReturnBranch.name, '', '', undefined, pendingReturnGraph.id)
    assert.equal(stagedPendingGraph.status.state, 'building')
    assert.equal(stagedPendingGraph.build.id, pendingReturnGraph.id)
    assert.equal(stagedPendingGraph.build.commit, pendingReturnBranch.commit)
    assert.equal(stagedPendingGraph.build_created_at, sourceKnowledgeTime('created_at', 'repository_graph_builds',
      `repository_id='${refs.repository.repository_id}' AND id='${pendingReturnGraph.id}'`))
    assert.equal(probeReturnGraph(worker.token, refs.review.name).status.branch, refs.review.name)
    assert.deepEqual(probeReturnGraph(reissuedReturnRef.token, 'main'), {code: 'FORBIDDEN'})
    const [returnGraphFile] = graphObjectFiles(returnGraphDir).map(name => join(returnGraphDir, name))
    const originalReturnEnvelope = readFileSync(returnGraphFile)
    const alteredEnvelope = Buffer.from(originalReturnEnvelope)
    alteredEnvelope[alteredEnvelope.length - 1] ^= 1
    writeFileSync(returnGraphFile, alteredEnvelope)
    try {
      denied(stageReturnGraphs, /TARGET_MISMATCH.*repository_graph_snapshots/, returnTarget)
    } finally {
      writeFileSync(returnGraphFile, originalReturnEnvelope)
    }
    const graphTargetDrift = {...refDrift, MANTIS_FIXTURE_RETURN_GRAPH_BUILD: migratedHistoricalGraph.receipt.Build}
    fixtureAdmin('change-fixture-mongo-return-graph-target', graphTargetDrift)
    try {
      denied(stageReturnGraphs, /TARGET_MISMATCH.*repository_graph_targets/, returnTarget)
    } finally {
      const mainBuild = refs.currentGraph.path.split('/').at(-2)
      fixtureAdmin('change-fixture-mongo-return-graph-target', {...graphTargetDrift, MANTIS_FIXTURE_RETURN_GRAPH_BUILD: mainBuild})
    }
    assert.deepEqual(JSON.parse(execFileSync(binary, stageReturnGraphs, returnTargetOptions)), returnedGraphs)
    const stageReturnPlans = ['db-mongo-return-plans', ...stageReturnCore.slice(1), '-mongo-content-key-file', returnDocumentKey]
    const planFixtureTarget = {MANTIS_FIXTURE_RETURN_DB: returnTarget.MANTIS_MONGODB_DATABASE}
    fixtureAdmin('insert-fixture-mongo-return-plan-sentinel', planFixtureTarget)
    try {
      denied(stageReturnPlans, /TARGET_MISMATCH.*plan_stages/, returnTarget)
      assert.deepEqual(JSON.parse(fixtureAdmin('count-fixture-mongo-return-plan-rows', planFixtureTarget)),
        {plan_previews: 0, plan_stages: 1, plan_bundle_parts: 0, plan_import_conflicts: 0})
    } finally {
      fixtureAdmin('remove-fixture-mongo-return-plan-sentinel', planFixtureTarget)
    }
    const returnedPlans = JSON.parse(execFileSync(binary, stageReturnPlans, returnTargetOptions))
    assert.deepEqual(returnedPlans.reservation, reservation)
    for (const relation of ['plan_previews', 'plan_stages', 'plan_stage_files', 'plan_import_conflicts']) {
      assert.ok(returnSource.rows[relation] > 0, relation)
      assert.equal(returnedPlans.copied[relation], returnSource.rows[relation])
    }
    assert.ok(returnedPlans.copied.plan_bundle_parts > returnedPlans.copied.plan_stage_files)
    const probeReturnPlan = ({change, stage = '', preview = '', review = '', token = owner}, config = returnTarget) =>
      JSON.parse(fixtureAdmin('verify-fixture-mongo-return-plan', {MANTIS_FIXTURE_RETURN_DB: config.MANTIS_MONGODB_DATABASE,
        MANTIS_FIXTURE_RETURN_CONTENT_KEY_FILE: returnDocumentKey, MANTIS_FIXTURE_RETURN_CREDENTIAL: token,
        MANTIS_FIXTURE_RETURN_PLAN_CHANGE: change, MANTIS_FIXTURE_RETURN_PLAN_STAGE: stage,
        MANTIS_FIXTURE_RETURN_PLAN_PREVIEW: preview, MANTIS_FIXTURE_RETURN_PLAN_REVIEW: review}))
    const planPartialSample = {change: nativePlan.partial.ref.change, stage: nativePlan.partial.ref.stage_id}
    const migratedPartialPlan = probeReturnPlan(planPartialSample)
    assert.equal(migratedPartialPlan.completed_preview, '')
    assert.deepEqual(migratedPartialPlan.manifest.file_proofs, nativePlan.partial.input.file_proofs)
    assert.deepEqual(migratedPartialPlan.uploaded, {'tasks.md': Buffer.from(nativePlan.partial.file('tasks.md').content_base64, 'base64').toString()})
    assert.equal(migratedPartialPlan.conflicts[0].id, nativePendingConflict.id)
    assert.equal(migratedPartialPlan.conflicts[0].message, nativePendingConflict.message)
    assert.equal(utcExact(migratedPartialPlan.conflicts[0].last_seen), utcExact(nativePendingConflict.last_seen))
    assert.deepEqual(probeReturnPlan({...planPartialSample, token: worker.token}), {code: 'FORBIDDEN'})
    const planPublishedSample = {change: nativePlan.originalApply.change, stage: nativePlan.completed.ref.stage_id,
      preview: nativePlan.completedView.import_id, review: nativeReviewedConflict.id}
    const migratedPublishedPlan = probeReturnPlan(planPublishedSample)
    assert.equal(migratedPublishedPlan.completed_preview, nativePlan.completedView.import_id)
    assert.deepEqual(migratedPublishedPlan.uploaded, {})
    assert.deepEqual(migratedPublishedPlan.view, nativePlan.completedView)
    assert.equal(migratedPublishedPlan.publication.ImportID, nativePlan.publication.import_id)
    assert.equal(migratedPublishedPlan.publication.PlanVersion, nativePlan.publication.plan_version)
    assert.deepEqual(migratedPublishedPlan.conflicts, [])
    assert.equal(migratedPublishedPlan.review.reviewed_by, 'owner')
    assert.equal(migratedPublishedPlan.review.last_seen, utcExact(nativeReviewedConflict.last_seen))
    assert.equal(migratedPublishedPlan.review.reviewed_at, sourceKnowledgeTime('reviewed_at', 'plan_import_conflicts',
      `change_key='${planPublishedSample.change}' AND id='${nativeReviewedConflict.id}'`))
    assert.equal(migratedPublishedPlan.updated_at, sourceKnowledgeTime('updated_at', 'plans', `change_key='${planPublishedSample.change}'`))
    const exactPreview = migratedPublishedPlan.history.find(row => row.import_id === planPublishedSample.preview)
    assert.equal(utcExact(exactPreview.created_at), sourceKnowledgeTime('created_at', 'plan_previews',
      `change_key='${planPublishedSample.change}' AND id='${planPublishedSample.preview}'`))
    const migratedDirectPreview = probeReturnPlan({change: nativePlan.draft.change, preview: nativePlan.draftView.import_id})
    assert.deepEqual(migratedDirectPreview.view, nativePlan.draftView)
    assert.equal(migratedDirectPreview.publication, undefined)
    const planFileDrift = {MANTIS_FIXTURE_RETURN_DB: returnTarget.MANTIS_MONGODB_DATABASE,
      MANTIS_FIXTURE_RETURN_PLAN_CHANGE: planPartialSample.change, MANTIS_FIXTURE_RETURN_PLAN_STAGE: planPartialSample.stage}
    fixtureAdmin('flip-fixture-mongo-return-plan-file', planFileDrift)
    try {
      denied(stageReturnPlans, /TARGET_MISMATCH.*plan_bundle_parts/, returnTarget)
    } finally {
      fixtureAdmin('flip-fixture-mongo-return-plan-file', planFileDrift)
    }
    denied(stageReturnPlans.map(arg => arg === returnDocumentKey ? wrongReturnDocumentKey : arg), /TARGET_MISMATCH.*plan_content_keys/, returnTarget)
    assert.deepEqual(JSON.parse(execFileSync(binary, stageReturnPlans, returnTargetOptions)), returnedPlans)
    const stageReturnLegacy = ['db-mongo-return-legacy-rules', ...stageReturnCore.slice(1)]
    const returnedLegacyRules = JSON.parse(execFileSync(binary, stageReturnLegacy, returnTargetOptions))
    assert.deepEqual(returnedLegacyRules.reservation, reservation)
    assert.equal(returnedLegacyRules.copied.rules, returnSource.rows.rules)
    assert.equal(returnedLegacyRules.copied.rule_bindings, returnSource.rows.rule_bindings)
    assert.ok(returnedLegacyRules.copied.legacy_rule_heads >= 2)
    assert.equal(returnedLegacyRules.deferred.rules, undefined)
    assert.equal(returnedLegacyRules.deferred.rule_bindings, undefined)
    const probeReturnLegacy = (project, token, config = returnTarget) => JSON.parse(fixtureAdmin('verify-fixture-mongo-return-legacy-rules', {
      MANTIS_FIXTURE_RETURN_DB: config.MANTIS_MONGODB_DATABASE, MANTIS_FIXTURE_RETURN_LEGACY_PROJECT: project,
      MANTIS_FIXTURE_RETURN_CREDENTIAL: token}))
    const migratedPinnedLegacy = probeReturnLegacy(readyProject, worker.token)
    const migratedFollowingLegacy = probeReturnLegacy(reviewProject, current.token)
    const ruleDates = rules => rules.map(rule => ({...rule, created_at: utcExact(rule.created_at)}))
    assert.deepEqual(ruleDates(migratedPinnedLegacy.rules), ruleDates(originalPinnedRules.rules))
    assert.deepEqual(ruleDates(migratedFollowingLegacy.rules), ruleDates(newFollowingRules.rules))
    assert.deepEqual(migratedPinnedLegacy.bindings, [
      {project: readyProject, slug: ruleSlug, version: fixedRule.version, priority: -20},
      {project: readyProject, slug: appendixSlug, priority: 2 ** 35},
    ])
    assert.deepEqual(migratedFollowingLegacy.bindings, [{project: reviewProject, slug: ruleSlug}])
    assert.deepEqual(migratedFollowingLegacy.references, [{slug: ruleSlug, version: newRule.version}])
    assert.deepEqual(probeReturnLegacy(readyProject, current.token), {code: 'FORBIDDEN'})
    assert.deepEqual(probeReturnLegacy(reviewProject, retired.token), {code: 'UNAUTHORIZED'})
    const legacyRuleDrift = {MANTIS_FIXTURE_RETURN_DB: returnTarget.MANTIS_MONGODB_DATABASE,
      MANTIS_FIXTURE_RETURN_LEGACY_VERSION: String(latestRule.version), MANTIS_FIXTURE_RETURN_LEGACY_BODY: 'Changed historical rule text'}
    fixtureAdmin('replace-fixture-mongo-return-legacy-rule', legacyRuleDrift)
    try {
      denied(stageReturnLegacy, /TARGET_MISMATCH.*legacy_rule_versions/, returnTarget)
    } finally {
      fixtureAdmin('replace-fixture-mongo-return-legacy-rule', {...legacyRuleDrift, MANTIS_FIXTURE_RETURN_LEGACY_BODY: latestRule.body})
    }
    fixtureAdmin('replace-fixture-mongo-return-legacy-head', {...legacyRuleDrift, MANTIS_FIXTURE_RETURN_LEGACY_VERSION: String(fixedRule.version)})
    try {
      denied(stageReturnLegacy, /TARGET_MISMATCH.*legacy_rule_heads/, returnTarget)
    } finally {
      fixtureAdmin('replace-fixture-mongo-return-legacy-head', {...legacyRuleDrift, MANTIS_FIXTURE_RETURN_LEGACY_VERSION: String(newRule.version)})
    }
    assert.deepEqual(JSON.parse(execFileSync(binary, stageReturnLegacy, returnTargetOptions)), returnedLegacyRules)
    const stageReturnModernRules = ['db-mongo-return-rules', ...stageReturnCore.slice(1)]
    const returnedModernRules = JSON.parse(execFileSync(binary, stageReturnModernRules, returnTargetOptions))
    assert.deepEqual(returnedModernRules.reservation, reservation)
    for (const relation of ['rule_sets', 'rule_file_versions', 'rule_set_releases', 'rule_set_release_files', 'project_rule_sets',
      'project_rule_overrides', 'rule_grants', 'rule_sync_states']) {
      assert.ok(returnSource.rows[relation] > 0, relation)
      assert.equal(returnedModernRules.copied[relation], returnSource.rows[relation])
      assert.equal(returnedModernRules.deferred[relation], undefined)
    }
    assert.equal(returnedModernRules.copied.rule_sync_receipts, 3)
    const probeReturnRules = ({project, token, repository = '', channel = 'rest', set = '', request = ''}, config = returnTarget) =>
      JSON.parse(fixtureAdmin('verify-fixture-mongo-return-rules', {MANTIS_FIXTURE_RETURN_DB: config.MANTIS_MONGODB_DATABASE,
        MANTIS_FIXTURE_RETURN_RULE_PROJECT: project, MANTIS_FIXTURE_RETURN_CREDENTIAL: token, MANTIS_FIXTURE_RETURN_REPOSITORY: repository,
        MANTIS_FIXTURE_RETURN_RULE_CHANNEL: channel, MANTIS_FIXTURE_RETURN_RULE_SET: set, MANTIS_FIXTURE_RETURN_RULE_REQUEST: request,
        MANTIS_FIXTURE_RETURN_RULE_AGENT: worker.agent_id}))
    const returnCatalogSample = {project: readyProject, token: owner, set: modern.ruleSet}
    const migratedModernCatalog = probeReturnRules(returnCatalogSample)
    assert.equal(migratedModernCatalog.draft.draft_digest, returnRuleDraft.draft_digest)
    assert.deepEqual(migratedModernCatalog.draft.files, returnRuleDraft.files)
    assert.deepEqual(migratedModernCatalog.release.files, returnRuleRelease.files)
    assert.deepEqual(migratedModernCatalog.release.default_vars, returnRuleRelease.default_vars)
    assert.equal(migratedModernCatalog.unpublished.release ?? 0, 0)
    const byGrantKey = values => values.toSorted((a, b) => `${a.resource}/${a.channel}`.localeCompare(`${b.resource}/${b.channel}`))
    assert.deepEqual(byGrantKey(migratedModernCatalog.grants), byGrantKey(modern.grants))
    const returnPinnedSample = {project: readyProject, token: worker.token, repository: modern.pinned.repository_id, request: nativeRuleSync.request_id}
    const migratedModernPinned = probeReturnRules(returnPinnedSample)
    assert.ok(migratedModernPinned.blocks.some(block => block.File.body.includes('First release uses')))
    assert.ok(migratedModernPinned.blocks.some(block => block.File.body === 'Apply the repository override.'))
    assert.equal(migratedModernPinned.edit_draft, true)
    assert.equal(migratedModernPinned.edit_override, true)
    assert.deepEqual(migratedModernPinned.workspace_states, [nativeRuleSync])
    assert.deepEqual(migratedModernPinned.workspace_receipt, nativeRuleSync)
    const earlierWorkspace = probeReturnRules({...returnPinnedSample, request: modern.reports[0].request_id})
    assert.deepEqual(earlierWorkspace.workspace_receipt, modern.receipts[0])
    const mcpDelegation = probeReturnRules({...returnPinnedSample, channel: 'mcp', request: ''})
    assert.equal(mcpDelegation.edit_draft, false)
    assert.equal(mcpDelegation.edit_override, false)
    assert.deepEqual(probeReturnRules({...returnPinnedSample, token: current.token, request: ''}), {code: 'FORBIDDEN'})
    const migratedModernFollowing = probeReturnRules({project: reviewProject, token: current.token, repository: modern.following.repository_id})
    assert.ok(migratedModernFollowing.blocks.some(block => block.File.body.includes('Third release uses')))
    const modernDrift = {MANTIS_FIXTURE_RETURN_DB: returnTarget.MANTIS_MONGODB_DATABASE, MANTIS_FIXTURE_RETURN_RULE_VERSION: '2'}
    fixtureAdmin('replace-fixture-mongo-return-frozen-rule', modernDrift)
    try {
      denied(stageReturnModernRules, /TARGET_MISMATCH.*rule_set_release_files/, returnTarget)
    } finally {
      fixtureAdmin('replace-fixture-mongo-return-frozen-rule', {...modernDrift, MANTIS_FIXTURE_RETURN_RULE_VERSION: '1'})
    }
    assert.deepEqual(JSON.parse(execFileSync(binary, stageReturnModernRules, returnTargetOptions)), returnedModernRules)
    const stageReturnRegistrations = ['db-mongo-return-registrations', ...stageReturnCore.slice(1)]
    const returnedRegistrations = JSON.parse(execFileSync(binary, stageReturnRegistrations, returnTargetOptions))
    assert.deepEqual(returnedRegistrations.reservation, reservation)
    for (const relation of ['agent_enrollments', 'agent_registrations']) {
      assert.ok(returnSource.rows[relation] > 0, relation)
      assert.equal(returnedRegistrations.copied[relation], returnSource.rows[relation])
      assert.equal(returnedRegistrations.deferred[relation], undefined)
    }
    assert.ok(returnedRegistrations.copied.registration_receipts >= 9)
    assert.deepEqual(JSON.parse(execFileSync(binary, stageReturnRegistrations, returnTargetOptions)), returnedRegistrations)
    const probeReturnRegistration = (sample, token, replacement, config = returnTarget) =>
      JSON.parse(fixtureAdmin('verify-fixture-mongo-return-registrations', {
        MANTIS_FIXTURE_RETURN_DB: config.MANTIS_MONGODB_DATABASE, MANTIS_FIXTURE_RETURN_CREDENTIAL: token,
        MANTIS_FIXTURE_RETURN_REGISTRATION_SAMPLE: JSON.stringify({
          input: sample.input, id: sample.result.registration_id, decision: sample.decisionInput,
          claim_request: sample.claim.request_id, original_credential: sample.agent.token, original_expires: sample.agent.expires_at,
          current_credential: replacement,
          unused_code: nativeRegistration.unused.code, consumed_code: nativeRegistration.consumed.code,
        }),
      }))
    const nativeRegistrationClaim = probeReturnRegistration(nativeRegistration.claimed, owner, nativeRegistration.claimed.agent.token)
    const sourceRegistrationHashes = sample => JSON.parse(winnerSQL(`
      SELECT json_object_agg(kind,encode(sha256(body),'hex')) FROM mantis.command_receipts
      WHERE tenant_id='ready-check-team' AND project_id='ready-project'
        AND request_id IN ('${sample.input.request_id}','${sample.decisionInput.request_id}','${sample.claim.request_id}')`))
    assert.deepEqual(nativeRegistrationClaim, {
      inbox: nativeRegistration.history, submission: nativeRegistration.claimed.result,
      decision: nativeRegistration.claimed.decisionResult, receipt_hashes: sourceRegistrationHashes(nativeRegistration.claimed),
      sealed_claim_exact: true, wrong_proof_denied: true,
      original_auth: 'accepted', current_auth: 'accepted', scopes: ['read', 'read'],
      unused_expires: nativeRegistration.unused.expires_at, consumed_expires: nativeRegistration.consumed.expires_at,
      unused_consumed: false, direct_consumed: true,
    })
    const nativeRegistrationRotation = probeReturnRegistration(nativeRegistration.rotated, owner, nativeRegistration.active.token)
    assert.deepEqual(nativeRegistrationRotation.receipt_hashes, sourceRegistrationHashes(nativeRegistration.rotated))
    assert.equal(nativeRegistrationRotation.sealed_claim_exact, true)
    assert.equal(nativeRegistrationRotation.original_auth, 'UNAUTHORIZED')
    assert.equal(nativeRegistrationRotation.current_auth, 'accepted')
    assert.deepEqual(probeReturnRegistration(nativeRegistration.claimed, worker.token, nativeRegistration.claimed.agent.token), {code: 'FORBIDDEN'})
    const registrationDrift = {MANTIS_FIXTURE_RETURN_DB: returnTarget.MANTIS_MONGODB_DATABASE,
      MANTIS_FIXTURE_RETURN_REGISTRATION_ID: nativeRegistration.rejected.result.registration_id}
    fixtureAdmin('flip-fixture-mongo-return-registration', registrationDrift)
    try {
      denied(stageReturnRegistrations, /TARGET_MISMATCH.*agent_registrations/, returnTarget)
    } finally {
      fixtureAdmin('flip-fixture-mongo-return-registration', registrationDrift)
    }
    const stageReturnRunner = ['db-mongo-return-runner', ...stageReturnCore.slice(1)]
    const previousRunnerStarts = runnerPlatform.starts()
    const returnedRunner = JSON.parse(execFileSync(binary, stageReturnRunner, returnTargetOptions))
    assert.deepEqual(returnedRunner.reservation, reservation)
    for (const relation of ['runner_bindings', 'runner_auto_policies', 'runner_dispatches']) {
      assert.ok(returnSource.rows[relation] > 0, relation)
      assert.equal(returnedRunner.copied[relation], returnSource.rows[relation], relation)
      assert.equal(returnedRunner.deferred[relation], undefined)
    }
    assert.equal(returnedRunner.copied['tasks.runner_retry_required'], 1)
    assert.deepEqual(JSON.parse(execFileSync(binary, stageReturnRunner, returnTargetOptions)), returnedRunner)
    const probeReturnRunner = (token, ownerCredential, config = returnTarget) =>
      JSON.parse(fixtureAdmin('verify-fixture-mongo-return-runner', {
        MANTIS_FIXTURE_RETURN_DB: config.MANTIS_MONGODB_DATABASE,
        MANTIS_FIXTURE_RETURN_CREDENTIAL: token, MANTIS_FIXTURE_RETURN_RUNNER_OWNER: ownerCredential,
        MANTIS_FIXTURE_RETURN_RUNNER_TASK: nativeRunner.succeeded.task.id,
        MANTIS_FIXTURE_RETURN_RUNNER_FAILED: nativeRunner.failed.task.id,
        MANTIS_FIXTURE_RETURN_RUNNER_REBLOCKED: nativeRunner.reblocked.task.id,
        MANTIS_FIXTURE_RETURN_RUNNER_FIRST_ATTEMPT: nativeRunner.firstFailure.input.request_id,
      }))
    const nativeReturnedRunner = probeReturnRunner(nativeRunner.worker.token, owner)
    assert.deepEqual(nativeReturnedRunner, {
      dispatch: nativeRunner.succeeded.result, targets: nativeRunner.succeededView.targets,
      request_id: nativeRunner.succeeded.input.request_id, evidence: nativeRunner.succeededView.dispatch.evidence,
      can_resume: false, policy: nativeRunner.policy, earlier_attempt: nativeRunner.firstFailure.result,
      failed_requires_retry: true, reblocked_requires_retry: false, pending: 0,
    })
    assert.deepEqual(probeReturnRunner(worker.token, owner), {code: 'FORBIDDEN'})
    assert.deepEqual(probeReturnRunner(nativeRunner.worker.token, nativeRunner.worker.token), {code: 'FORBIDDEN'})
    const runnerDrift = {MANTIS_FIXTURE_RETURN_DB: returnTarget.MANTIS_MONGODB_DATABASE,
      MANTIS_FIXTURE_RETURN_RUNNER_FIRST_ATTEMPT: nativeRunner.firstFailure.input.request_id}
    fixtureAdmin('flip-fixture-mongo-return-runner', runnerDrift)
    try {
      denied(stageReturnRunner, /TARGET_MISMATCH.*runner_dispatches/, returnTarget)
    } finally {
      fixtureAdmin('flip-fixture-mongo-return-runner', runnerDrift)
    }
    assert.deepEqual(JSON.parse(execFileSync(binary, stageReturnRunner, returnTargetOptions)), returnedRunner)
    assert.deepEqual(JSON.parse(execFileSync(binary, stageReturnHistory, returnTargetOptions)), returnHistory)
    assert.deepEqual(JSON.parse(execFileSync(binary, stageReturnCore, returnTargetOptions)), returnCore)
    assert.equal(runnerPlatform.starts(), previousRunnerStarts)
    const stageReturnControlReceipts = ['db-mongo-return-control-receipts', ...stageReturnCore.slice(1)]
    const returnedControlReceipts = JSON.parse(execFileSync(binary, stageReturnControlReceipts, returnTargetOptions))
    assert.deepEqual(returnedControlReceipts.reservation, reservation)
    assert.ok(returnedControlReceipts.copied.credential_issuance_receipts > 0)
    assert.ok(returnedControlReceipts.copied.credential_rotation_receipts > 0)
    assert.equal(returnedControlReceipts.copied.credential_renewal_receipts, 1)
    assert.equal(returnedControlReceipts.copied.writeback_receipts, 2)
    assert.equal(returnedControlReceipts.copied.task_recovery_preparation_receipts, 2)
    assert.equal(returnedControlReceipts.copied.identity_presence_receipts, 2)
    const newReceiptCount = Object.values(returnedControlReceipts.copied).reduce((sum, count) => sum + count, 0)
    assert.equal((returnedControlReceipts.deferred.command_receipts ?? 0) + newReceiptCount, returnedRunner.deferred.command_receipts)
    assert.deepEqual(JSON.parse(execFileSync(binary, stageReturnControlReceipts, returnTargetOptions)), returnedControlReceipts)
    const probeReturnControl = (kind, request, options = {}, database = returnTarget.MANTIS_MONGODB_DATABASE) =>
      JSON.parse(fixtureAdmin('verify-fixture-mongo-return-control-receipt', {
        MANTIS_FIXTURE_RETURN_DB: database, MANTIS_FIXTURE_RETURN_CREDENTIAL: options.owner ?? owner,
        MANTIS_FIXTURE_RETURN_CONTROL_SAMPLE: JSON.stringify({kind, request, ...options, owner: undefined}),
      }))
    const sourceControlHash = (kind, request) => winnerSQL(`
      SELECT encode(sha256(body),'hex') FROM mantis.command_receipts
      WHERE tenant_id='ready-check-team' AND project_id='ready-project' AND kind='${kind}' AND request_id='${request}'`)
    const controlCredentialSamples = [
      {kind: 'credential-issuance', request: 'postgres-native-return-credential', token: nativeReturnCredential.token,
        expected: nativeReturnCredential, authorized: true},
      {kind: 'credential-issuance', request: 'review-old-token', token: retired.token, expected: retired, authorized: false},
      {kind: 'credential-rotation', request: 'return-rotate-migrating-enrollment', token: nativeRegistration.active.token,
        expected: nativeRegistration.active, authorized: true},
      {kind: 'credential-renewal', request: nativeRenewalRequest, expected: nativeRenewal},
    ]
    const controlOptions = sample => ({token: sample.token, token_id: sample.expected.token_id, agent_id: sample.expected.agent_id,
      expires_at: sample.expected.expires_at, generation: sample.expected.generation})
    for (const sample of controlCredentialSamples) {
      const actual = probeReturnControl(sample.kind, sample.request, controlOptions(sample))
      const expected = {body_sha256: sourceControlHash(sample.kind, sample.request), original_matches: true}
      if (sample.token) {
        expected.wrong_owner_denied = true
        expected.original_active = sample.authorized
      }
      assert.deepEqual(actual, expected)
    }
    const writebackKind = `writeback:${reviewReturnChange}`
    const stagedControlWritebacks = [nativeWritebackConflictRecord, nativeWritebackConfirmRecord].map(
      (record, index) => {
        const request = [nativeWritebackConflict, nativeWritebackConfirm][index].confirmation_id
        const staged = probeReturnControl(writebackKind, request)
        assert.deepEqual(staged, {body_sha256: sourceControlHash(writebackKind, request), outcome: record.outcome,
          recorded_at: record.recorded_at, file_sha256: record.file_sha256, confirmation_id: request})
        return staged
      })
    assert.deepEqual(probeReturnControl(writebackKind, nativeWritebackConfirm.confirmation_id, {owner: worker.token}), {code: 'FORBIDDEN'})
    const controlDrift = {MANTIS_FIXTURE_RETURN_DB: returnTarget.MANTIS_MONGODB_DATABASE,
      MANTIS_FIXTURE_RETURN_CONTROL_REQUEST: nativeWritebackConfirm.confirmation_id}
    fixtureAdmin('flip-fixture-mongo-return-control-receipt', controlDrift)
    try {
      denied(stageReturnControlReceipts, /TARGET_MISMATCH.*command_receipts/, returnTarget)
    } finally {
      fixtureAdmin('flip-fixture-mongo-return-control-receipt', controlDrift)
    }
    assert.deepEqual(JSON.parse(execFileSync(binary, stageReturnControlReceipts, returnTargetOptions)), returnedControlReceipts)
    const stageReturnTaskReceipts = ['db-mongo-return-task-receipts', ...stageReturnCore.slice(1)]
    const returnedTaskReceipts = JSON.parse(execFileSync(binary, stageReturnTaskReceipts, returnTargetOptions))
    assert.deepEqual(returnedTaskReceipts.reservation, reservation)
    assert.equal(returnedTaskReceipts.copied.task_command_receipts + returnedTaskReceipts.copied.sealed_claim_receipts,
      returnedControlReceipts.deferred.command_receipts)
    assert.equal(returnedTaskReceipts.deferred.command_receipts, undefined)
    assert.deepEqual(JSON.parse(execFileSync(binary, stageReturnTaskReceipts, returnTargetOptions)), returnedTaskReceipts)
    const probeReturnTaskReceipt = (sample, config = returnTarget) =>
      JSON.parse(fixtureAdmin('verify-fixture-mongo-return-task-receipt', {MANTIS_FIXTURE_RETURN_DB: config.MANTIS_MONGODB_DATABASE,
        MANTIS_FIXTURE_RETURN_TASK_RECEIPT_SAMPLE: JSON.stringify(sample)}))
    const writeTaskShape = row => ({id: row.id, title: row.title, status: row.status, version: row.version})
    const pgCreationBatchSample = {kind: 'create-task', project: readyProject, principal: 'owner', request: returnReceiptBatchInput.request_id}
    const pgCreationBatch = probeReturnTaskReceipt(pgCreationBatchSample)
    assert.deepEqual(pgCreationBatch.tasks, nativeReturnBatch.tasks.map(item => writeTaskShape(item.task)))
    assert.deepEqual(probeReturnTaskReceipt({...pgCreationBatchSample, request: afterSeal.request_id}).tasks, [writeTaskShape(newTask)])
    assert.deepEqual(probeReturnTaskReceipt({...pgCreationBatchSample, request: args.request_id}).tasks, [writeTaskShape(task)])
    const nativeCheckpointSample = {kind: 'postgres-save-checkpoint', project: readyProject, principal: worker.agent_id,
      request: 'return-checklist-approve-latest-checkpoint'}
    const nativeCheckpointReceipt = probeReturnTaskReceipt(nativeCheckpointSample)
    assert.deepEqual(nativeCheckpointReceipt, {body_sha256: sourceControlHash('save-checkpoint', nativeCheckpointSample.request)})
    const drainClaimSample = {kind: 'claim-task', project: readyProject, principal: worker.agent_id, request: 'return-checklist-approve-claim',
      credential: worker.token, expected_lease: originalReturnHeld.claim_token}
    const drainedReceipt = probeReturnTaskReceipt(drainClaimSample)
    assert.deepEqual(drainedReceipt, {body_sha256: sourceControlHash('claim-task', drainClaimSample.request),
      original_lease_matches: true, lease_active: false, empty: false})
    const emptyClaimSample = {kind: 'claim-next', project: emptyReceiptProject, principal: emptyReceiptAgent.agent_id,
      request: emptyClaimInput.request_id, credential: emptyReceiptAgent.token}
    const emptyReceipt = probeReturnTaskReceipt(emptyClaimSample)
    assert.equal(emptyReceipt.empty, true)
    const taskReceiptDrift = {MANTIS_FIXTURE_RETURN_DB: returnTarget.MANTIS_MONGODB_DATABASE,
      MANTIS_FIXTURE_RETURN_TASK_RECEIPT_AGENT: worker.agent_id}
    fixtureAdmin('flip-fixture-mongo-return-task-receipt', taskReceiptDrift)
    try {
      denied(stageReturnTaskReceipts, /TARGET_MISMATCH.*command_receipts/, returnTarget)
    } finally {
      fixtureAdmin('flip-fixture-mongo-return-task-receipt', taskReceiptDrift)
    }
    assert.deepEqual(JSON.parse(execFileSync(binary, stageReturnTaskReceipts, returnTargetOptions)), returnedTaskReceipts)
    const stageReturnCatalog = ['db-mongo-return-catalog', ...stageReturnDocuments.slice(1)]
    const returnedCatalog = JSON.parse(execFileSync(binary, stageReturnCatalog, returnTargetOptions))
    assert.deepEqual(returnedCatalog.reservation, reservation)
    assert.equal(returnedCatalog.copied.tenants, 1)
    assert.equal(returnedCatalog.copied.plan_content_keys, returnSource.rows.plan_content_keys)
    assert.ok(returnSource.rows.memory_search_outbox > 0)
    assert.ok(returnSource.rows.memory_search_projection > 0)
    assert.equal(returnedCatalog.copied.memory_search_outbox, returnSource.rows.memory_search_outbox)
    assert.equal(returnedCatalog.copied.memory_search_projection, returnSource.rows.memory_search_projection)
    for (const relation of ['tenants', 'plan_content_keys', 'memory_search_outbox', 'memory_search_projection']) {
      assert.equal(returnedCatalog.deferred[relation], undefined, relation)
    }
    assert.deepEqual(JSON.parse(execFileSync(binary, stageReturnCatalog, returnTargetOptions)), returnedCatalog)
    assert.deepEqual(probeReturnMemory(catalogSearchRef, worker.token, catalogSearchText), [catalogSearchRef.key])
    denied(stageReturnCatalog.map(arg => arg === returnDocumentKey ? wrongReturnDocumentKey : arg),
      /TARGET_MISMATCH.*plan_content_keys/, returnTarget)
    fixtureAdmin('change-fixture-mongo-return-memory-search', memoryDrift)
    try {
      denied(stageReturnCatalog, /TARGET_MISMATCH.*memory_heads/, returnTarget)
    } finally {
      fixtureAdmin('reset-fixture-mongo-return-memory-search', memoryDrift)
    }
    assert.deepEqual(JSON.parse(execFileSync(binary, stageReturnCatalog, returnTargetOptions)), returnedCatalog)
    const probeReturnCatalog = config => JSON.parse(fixtureAdmin('read-fixture-mongo-return-catalog',
      {MANTIS_FIXTURE_RETURN_DB: config.MANTIS_MONGODB_DATABASE}))
    const expectedCatalog = {source_authorization_version: sourceAuthorizationVersion, graph_only_plan_keys: 0, graph_only_graph_keys: 1}
    assert.deepEqual(probeReturnCatalog(returnTarget), expectedCatalog)
    const verifyReadyReturn = () => JSON.parse(execFileSync(binary, readyReturn, returnTargetOptions))
    const returnReady = verifyReadyReturn()
    const sealReturn = ['db-mongo-return-seal', ...readyReturn.slice(1), '-expected-target-sha256', returnReady.target_sha256]
    assert.equal(returnReady.format, 'mantis-mongo-return-ready/v1')
    assert.deepEqual(returnReady.reservation, reservation)
    assert.equal(returnReady.schema_version, 30)
    assert.match(returnReady.target_sha256, /^[a-f0-9]{64}$/)
    assert.equal(returnReady.rows.mongo_return_gate, 1)
    assert.equal(returnReady.rows.tenant_write_lanes, 9)
    assert.equal(returnReady.rows.tenant_freeze_origins, 0)
    const embeddedRunnerReceipts = returnedRunner.copied.runner_terminal_receipts ?? 0
    assert.equal(returnReady.rows.command_receipts + embeddedRunnerReceipts, returnSource.rows.command_receipts)
    assert.equal(returnReady.rows.tasks, returnSource.rows.tasks)
    denied(readyReturn, /FORBIDDEN/, {...returnTarget, MANTIS_OWNER_TOKEN: worker.token})
    denied(readyReturn.map(arg => arg === returnSource.source_sha256 ? '0'.repeat(64) : arg), /SOURCE_MISMATCH/, returnTarget)
    denied(readyReturn.map(arg => arg === returnDocumentKey ? wrongReturnDocumentKey : arg),
      /TARGET_MISMATCH.*plan_content_keys/, returnTarget)
    fixtureAdmin('flip-fixture-mongo-return-control-receipt', controlDrift)
    try {
      denied(readyReturn, /TARGET_MISMATCH.*command_receipts/, returnTarget)
      denied(sealReturn, /TARGET_MISMATCH.*command_receipts/, returnTarget)
    } finally {
      fixtureAdmin('flip-fixture-mongo-return-control-receipt', controlDrift)
    }
    fixtureAdmin('insert-fixture-mongo-return-unknown-receipt', controlDrift)
    try {
      denied(readyReturn, /TARGET_MISMATCH.*command_receipts/, returnTarget)
    } finally {
      fixtureAdmin('remove-fixture-mongo-return-unknown-receipt', controlDrift)
    }
    assert.deepEqual(verifyReadyReturn(), returnReady)
    const returnTargetBackup = join(work, 'reserved-mongo-return-backup')
    execFileSync(binary, ['db-backup', '-driver', 'mongodb', '-out', returnTargetBackup, '-backup-key-file', key],
      {...returnTargetOptions, env: {...returnTarget, MANTIS_CONTENT_KEY_FILE: returnDocumentKey, MANTIS_GRAPH_BLOB_DIR: returnGraphDir}})
    const copiedReturnTarget = {...returnTarget, MANTIS_MONGODB_DATABASE: returnTarget.MANTIS_MONGODB_DATABASE + '_copy',
      MANTIS_GRAPH_BLOB_DIR: graphStore('mongo-return-target-copy-graphs')}
    execFileSync(binary, ['db-restore', '-driver', 'mongodb', '-backup', returnTargetBackup, '-backup-key-file', key],
      {...returnTargetOptions, env: {...copiedReturnTarget, MANTIS_CONTENT_KEY_FILE: returnDocumentKey}})
    denied(reserveReturn, /TARGET_MISMATCH/, {...copiedReturnTarget, MANTIS_GRAPH_BLOB_DIR: winnerEnv.MANTIS_GRAPH_BLOB_DIR})
    denied(readyReturn, /TARGET_MISMATCH/, {...copiedReturnTarget, MANTIS_GRAPH_BLOB_DIR: winnerEnv.MANTIS_GRAPH_BLOB_DIR})
    console.log('MongoDB return readiness verified complete stage replay, source and target identity, drift rejection and preserved fences',
      JSON.stringify({schema: returnReady.schema_version, collections: Object.keys(returnReady.rows).length,
        receipts: returnReady.rows.command_receipts, write_lanes: returnReady.rows.tenant_write_lanes,
        target_sha256: returnReady.target_sha256}))
    const blockedCopy = tryServeReturnTarget(copiedReturnTarget, readyTenant)
    assert.equal(blockedCopy.status, 1)
    assert.match(blockedCopy.stderr, /STORAGE_FROZEN.*return/i)
    denied(stageReturnCore, /TARGET_MISMATCH/, {...copiedReturnTarget, MANTIS_GRAPH_BLOB_DIR: winnerEnv.MANTIS_GRAPH_BLOB_DIR})
    assert.deepEqual(inspectReturnCore('read-fixture-mongo-return-core', copiedReturnTarget.MANTIS_MONGODB_DATABASE), stagedCore)
    denied(stageReturnAuthority, /TARGET_MISMATCH/, {...copiedReturnTarget, MANTIS_GRAPH_BLOB_DIR: winnerEnv.MANTIS_GRAPH_BLOB_DIR})
    assert.deepEqual(probeReturnAuthority(nativeReturnCredential.token, 'rest', reviewProject, copiedReturnTarget.MANTIS_MONGODB_DATABASE), expectedReader)
    assert.equal(probeReturnAuthority(retired.token, 'rest', '', copiedReturnTarget.MANTIS_MONGODB_DATABASE).code, 'UNAUTHORIZED')
    assert.deepEqual(authorityTimes(copiedReturnTarget.MANTIS_MONGODB_DATABASE), restoredAuthorityTimes)
    denied(stageReturnReviews, /TARGET_MISMATCH/, {...copiedReturnTarget, MANTIS_GRAPH_BLOB_DIR: winnerEnv.MANTIS_GRAPH_BLOB_DIR})
    assert.deepEqual(probeReturnReview(reviewReturnTasks[1], copiedReturnTarget.MANTIS_MONGODB_DATABASE), rejectedTask)
    assert.deepEqual(probeRunnerSubmission(nativeRunner.succeeded.task, copiedReturnTarget.MANTIS_MONGODB_DATABASE), expectedRunnerSubmission)
    assert.deepEqual(probeReturnReview(nativeRunner.automatic, copiedReturnTarget.MANTIS_MONGODB_DATABASE, nativeRunnerProject, nativeRunner.worker.token),
      recoveredRunnerReview)
    console.log('MongoDB return authority timestamps verified exact expiry, revocation, activity, heartbeat and rework after backup restore',
      JSON.stringify({credentials: restoredAuthorityTimes.tokens.length, heartbeat_samples: 1, rework_deadlines: 2}))
    console.log('MongoDB return Runner submission provenance verified atomic current credential, historical automatic rework, failed-run exclusion, and backup copy',
      JSON.stringify(returnReviews.copied))
    denied(stageReturnHistory, /TARGET_MISMATCH/, {...copiedReturnTarget, MANTIS_GRAPH_BLOB_DIR: winnerEnv.MANTIS_GRAPH_BLOB_DIR})
    assert.deepEqual(probeReturnHistory(copiedReturnTarget.MANTIS_MONGODB_DATABASE), migratedHistory)
    console.log('MongoDB return timeline verified exact event, note and checkpoint timestamps, precision-only drift rejection and native restore',
      JSON.stringify(returnHistory.copied))
    denied(stageReturnDocuments, /TARGET_MISMATCH/, {...copiedReturnTarget, MANTIS_GRAPH_BLOB_DIR: winnerEnv.MANTIS_GRAPH_BLOB_DIR})
    assert.deepEqual(probeReturnDocument(ref, worker.token, nativeDocumentInput.request_id, copiedReturnTarget.MANTIS_MONGODB_DATABASE), migratedDocument)
    denied(stageReturnMemory, /TARGET_MISMATCH/, {...copiedReturnTarget, MANTIS_GRAPH_BLOB_DIR: winnerEnv.MANTIS_GRAPH_BLOB_DIR})
    assert.deepEqual(probeReturnMemory(memoryRef, worker.token, '', nativeMemoryInput.request_id, copiedReturnTarget.MANTIS_MONGODB_DATABASE), migratedMemory)
    denied(stageReturnFiles, /TARGET_MISMATCH/, {...copiedReturnTarget, MANTIS_GRAPH_BLOB_DIR: winnerEnv.MANTIS_GRAPH_BLOB_DIR})
    assert.deepEqual(probeReturnFile(nativePin, nativeFileConflict.conflict_id, owner, copiedReturnTarget.MANTIS_MONGODB_DATABASE), migratedFile)
    assert.deepEqual(probeRetirementTime(copiedReturnTarget), retirementTime)
    assert.deepEqual(probeReturnFile(nativePin, pendingConflict.conflict_id, owner, copiedReturnTarget.MANTIS_MONGODB_DATABASE).conflict, migratedDecision)
    console.log('MongoDB return knowledge timestamps verified documents, memories, tombstones, conflicts and pins after native restore',
      JSON.stringify({documents: returnDocuments.copied.plan_documents, memories: returnedMemory.copied.memory_revisions,
        tombstones: returnedMemory.copied.memory_tombstones, conflicts: returnedFiles.copied.memory_file_conflicts,
        pins: returnedFiles.copied.memory_file_pins}))
    denied(stageReturnRefs, /TARGET_MISMATCH/, {...copiedReturnTarget, MANTIS_GRAPH_BLOB_DIR: winnerEnv.MANTIS_GRAPH_BLOB_DIR})
    assert.deepEqual(probeReturnRefs(owner, refs.repository.repository_id, copiedReturnTarget.MANTIS_MONGODB_DATABASE), migratedRefs)
    denied(stageReturnGraphs, /TARGET_MISMATCH/, {...copiedReturnTarget, MANTIS_GRAPH_BLOB_DIR: winnerEnv.MANTIS_GRAPH_BLOB_DIR})
    assert.deepEqual(probeReturnGraph(owner, nativeBranch.name, '', nativeGraphInput.request_id, copiedReturnTarget), migratedNativeGraph)
    console.log('MongoDB return graph verified native artifacts, default and historical graphs, pending builds, original receipts, ciphertext and pointer drift, and backup copy')
    denied(stageReturnPlans, /TARGET_MISMATCH/, {...copiedReturnTarget, MANTIS_GRAPH_BLOB_DIR: winnerEnv.MANTIS_GRAPH_BLOB_DIR})
    assert.deepEqual(probeReturnPlan(planPartialSample, copiedReturnTarget), migratedPartialPlan)
    assert.deepEqual(probeReturnPlan(planPublishedSample, copiedReturnTarget), migratedPublishedPlan)
    console.log('MongoDB return OpenSpec verified pending upload, exact preview and publication, scoped conflicts, metadata, encrypted file drift, and backup copy')
    denied(stageReturnLegacy, /TARGET_MISMATCH/, {...copiedReturnTarget, MANTIS_GRAPH_BLOB_DIR: winnerEnv.MANTIS_GRAPH_BLOB_DIR})
    assert.deepEqual(probeReturnLegacy(readyProject, worker.token, copiedReturnTarget), migratedPinnedLegacy)
    assert.deepEqual(probeReturnLegacy(reviewProject, current.token, copiedReturnTarget), migratedFollowingLegacy)
    console.log('MongoDB return legacy rules verified literal revisions, pinned and following bindings, priority, authorization, drift, and backup copy')
    denied(stageReturnModernRules, /TARGET_MISMATCH/, {...copiedReturnTarget, MANTIS_GRAPH_BLOB_DIR: winnerEnv.MANTIS_GRAPH_BLOB_DIR})
    assert.deepEqual(probeReturnRules(returnCatalogSample, copiedReturnTarget), migratedModernCatalog)
    assert.deepEqual(probeReturnRules(returnPinnedSample, copiedReturnTarget), migratedModernPinned)
    console.log('MongoDB return modern rules verified draft fingerprint, release snapshots, scoped bindings, overrides, delegation, exact workspace receipts, drift and backup copy')
    denied(stageReturnRegistrations, /TARGET_MISMATCH/, {...copiedReturnTarget, MANTIS_GRAPH_BLOB_DIR: winnerEnv.MANTIS_GRAPH_BLOB_DIR})
    denied(stageReturnRunner, /TARGET_MISMATCH/, {...copiedReturnTarget, MANTIS_GRAPH_BLOB_DIR: winnerEnv.MANTIS_GRAPH_BLOB_DIR})
    denied(stageReturnControlReceipts, /TARGET_MISMATCH/, {...copiedReturnTarget, MANTIS_GRAPH_BLOB_DIR: winnerEnv.MANTIS_GRAPH_BLOB_DIR})
    denied(stageReturnTaskReceipts, /TARGET_MISMATCH/, {...copiedReturnTarget, MANTIS_GRAPH_BLOB_DIR: winnerEnv.MANTIS_GRAPH_BLOB_DIR})
    denied(stageReturnCatalog, /TARGET_MISMATCH/, {...copiedReturnTarget, MANTIS_GRAPH_BLOB_DIR: winnerEnv.MANTIS_GRAPH_BLOB_DIR})
    assert.deepEqual(probeReturnTaskReceipt(pgCreationBatchSample, copiedReturnTarget), pgCreationBatch)
    assert.deepEqual(probeReturnTaskReceipt(nativeCheckpointSample, copiedReturnTarget), nativeCheckpointReceipt)
    assert.deepEqual(probeReturnTaskReceipt(drainClaimSample, copiedReturnTarget), drainedReceipt)
    assert.deepEqual(probeReturnTaskReceipt(emptyClaimSample, copiedReturnTarget), emptyReceipt)
    console.log('MongoDB return task receipts verified ordered creation, raw checkpoint, drained and empty sealed claims, drift and backup copy',
      JSON.stringify(returnedTaskReceipts.copied))
    assert.deepEqual(probeReturnControl(writebackKind, nativeWritebackConfirm.confirmation_id, {}, copiedReturnTarget.MANTIS_MONGODB_DATABASE),
      stagedControlWritebacks[1])
    const restoredControlIssuance = controlCredentialSamples[0]
    assert.deepEqual(probeReturnControl(restoredControlIssuance.kind, restoredControlIssuance.request,
      controlOptions(restoredControlIssuance), copiedReturnTarget.MANTIS_MONGODB_DATABASE),
    probeReturnControl(restoredControlIssuance.kind, restoredControlIssuance.request, controlOptions(restoredControlIssuance)))
    console.log('MongoDB return credential and writeback receipts verified byte-exact history, ciphertext binding, retired credential, target drift and backup copy',
      JSON.stringify(returnedControlReceipts.copied))
    assert.deepEqual(probeReturnMemory(catalogSearchRef, worker.token, catalogSearchText, '', copiedReturnTarget.MANTIS_MONGODB_DATABASE), [catalogSearchRef.key])
    assert.deepEqual(probeReturnCatalog(copiedReturnTarget), expectedCatalog)
    console.log('MongoDB return catalog verified source key ledger, tenant metadata, current and pending search, target drift and backup copy',
      JSON.stringify(returnedCatalog.copied))
    assert.deepEqual(returnedCatalog.deferred, {})
    console.log('MongoDB return plan, graph and rule timestamps verified through native restore',
      JSON.stringify({plans: returnCore.copied.plans, previews: returnedPlans.copied.plan_previews,
        conflicts: returnedPlans.copied.plan_import_conflicts, builds: returnedGraphs.copied.repository_graph_builds,
        snapshots: returnedGraphs.copied.repository_graph_snapshots, rules: returnedLegacyRules.copied.rules}))
    console.log('MongoDB return remaining relations and fields', JSON.stringify(returnedCatalog.deferred))
    assert.deepEqual(probeReturnRunner(nativeRunner.worker.token, owner, copiedReturnTarget), nativeReturnedRunner)
    console.log('MongoDB return Runner verified original execution, immutable attempts, policy, retry guard, target drift and native restore',
      JSON.stringify(returnedRunner.copied))
    assert.deepEqual(probeReturnRegistration(nativeRegistration.claimed, owner, nativeRegistration.claimed.agent.token, copiedReturnTarget), nativeRegistrationClaim)
    assert.deepEqual(probeReturnRegistration(nativeRegistration.rotated, owner, nativeRegistration.active.token, copiedReturnTarget), nativeRegistrationRotation)
    console.log('MongoDB return registrations verified native invitations and inbox, byte-exact receipts, revoked credential, drift and backup copy',
      JSON.stringify(returnedRegistrations.copied))
    const writeDuringReturn = {...afterSeal, request_id: 'write-after-mongo-return', title: 'Write only after aborting return'}
    assert.equal((await api(freshHub, '/tasks/create', owner, writeDuringReturn, 409)).code, 'STORAGE_FROZEN')
    assert.throws(() => winnerSQL('UPDATE mantis.projects SET event_cursor=event_cursor+1'), /PostgreSQL source is frozen for return cutover/)
    denied(activate, /TARGET_MISMATCH/, winnerEnv)
    denied(['db-cutover', 'stage-return', '-id', 'prepare-mongo-return', '-target-id', winner.target_id,
      '-expected-epoch', String(returnFrozen.postgres_return.epoch), '-out', join(work, 'wrong-sqlite-return')], /SQLite return image requires a source staged from SQLite/, winnerEnv)
    if (process.env.MANTIS_MONGO_RETURN_COPY_DSN) {
      const frozenBackup = join(work, 'frozen-mongo-derived-postgres')
      const frozenCopy = join(work, 'isolated-mongo-return-copy')
      execFileSync(binary, ['db-backup', '-driver', 'postgres', '-out', frozenBackup], winnerOptions)
      const frozenEnv = {...winnerEnv, MANTIS_POSTGRES_DSN: process.env.MANTIS_MONGO_RETURN_COPY_DSN, MANTIS_GRAPH_BLOB_DIR: join(frozenCopy, 'graphs')}
      const frozenOptions = {...winnerOptions, env: frozenEnv}
      execFileSync(binary, ['db-restore', '-driver', 'postgres', '-backup', frozenBackup, '-out', frozenCopy], frozenOptions)
      const frozenStatus = JSON.parse(execFileSync(binary, ['db-cutover', 'target-status'], frozenOptions))
      assert.equal(frozenStatus.phase, 'copy-frozen')
      assert.notEqual(frozenStatus.target_id, winner.target_id)
      assert.deepEqual(frozenStatus.postgres_return, returnFrozen.postgres_return)
      denied(returnArgs('abort-return', returnFrozen.postgres_return.epoch).map(value => value === winner.target_id ? frozenStatus.target_id : value),
        /original activated PostgreSQL target/, frozenEnv)
      denied(inspectReturn, /SOURCE_MISMATCH/, frozenEnv)
      const frozenHub = await boot('audit', readyTenant, 'postgres', frozenEnv)
      assert.equal((await api(frozenHub, '/tasks/create', owner, writeDuringReturn, 409)).code, 'STORAGE_FROZEN')
    }
    denied(returnArgs('abort-return', seal.sealed_epoch), /epoch does not match/, winnerEnv)
    const returned = await changeReturn('abort-return', returnFrozen.postgres_return.epoch)
    assert.equal(returned.phase, 'active')
    assert.equal(returned.postgres_return.epoch, seal.sealed_epoch + 2)
    assert.equal(returned.postgres_return.phase, 'aborted')
    assert.deepEqual(await changeReturn('abort-return', returnFrozen.postgres_return.epoch), returned)
    assert.deepEqual(returned.mongo_seal, seal)
    assert.ok((await api(freshHub, '/tasks/create', owner, writeDuringReturn)).id)
    assert.equal((await api(restartedSource, '/tasks/create', owner, writeDuringReturn, 409)).code, 'STORAGE_FROZEN')
    denied(inspectReturn, /SOURCE_MISMATCH/, winnerEnv)
    denied(reserveReturn, /SOURCE_MISMATCH/, returnTarget)
    const blockedAfterAbort = tryServeReturnTarget(returnTarget, readyTenant)
    assert.equal(blockedAfterAbort.status, 1)
    assert.match(blockedAfterAbort.stderr, /STORAGE_FROZEN.*return/i)
    denied(stageReturnCore, /SOURCE_MISMATCH/, returnTarget)
    denied(stageReturnAuthority, /SOURCE_MISMATCH/, returnTarget)
    denied(stageReturnReviews, /SOURCE_MISMATCH/, returnTarget)
    denied(stageReturnHistory, /SOURCE_MISMATCH/, returnTarget)
    denied(stageReturnDocuments, /SOURCE_MISMATCH/, returnTarget)
    denied(stageReturnMemory, /SOURCE_MISMATCH/, returnTarget)
    denied(stageReturnFiles, /SOURCE_MISMATCH/, returnTarget)
    denied(stageReturnRefs, /SOURCE_MISMATCH/, returnTarget)
    denied(stageReturnGraphs, /SOURCE_MISMATCH/, returnTarget)
    denied(stageReturnPlans, /SOURCE_MISMATCH/, returnTarget)
    denied(stageReturnLegacy, /SOURCE_MISMATCH/, returnTarget)
    denied(stageReturnModernRules, /SOURCE_MISMATCH/, returnTarget)
    denied(stageReturnRegistrations, /SOURCE_MISMATCH/, returnTarget)
    denied(stageReturnRunner, /SOURCE_MISMATCH/, returnTarget)
    denied(stageReturnControlReceipts, /SOURCE_MISMATCH/, returnTarget)
    denied(stageReturnTaskReceipts, /SOURCE_MISMATCH/, returnTarget)
    denied(stageReturnCatalog, /SOURCE_MISMATCH/, returnTarget)
    console.log('MongoDB return repository refs verified native heads, default branch, reissued Agent restrictions, earlier receipts, exact replay and backup copy')
    console.log('MongoDB return memory files verified encrypted candidates, review provenance, native and legacy pins, retention and sync receipts, exact replay and backup copy')
    console.log('MongoDB return memory verified sealed revisions, retirement boundaries, scoped reads, target search projections, exact receipts and backup copy')
    console.log('MongoDB return documents verified original content and receipts, independent keys, project access, exact replay and backup copy')
    console.log('MongoDB return history verified checkpoint versions, restorable context, chronological notes, exact replay and backup copy')
    console.log('MongoDB return review staging verified native credential provenance, rework preference, pending checklist writeback, prior core replay and backup copy')
    console.log('MongoDB return authority staging verified Owner identity, imported and native credentials, revocation, project and resource scope, channel isolation, grant drift, exact replay and backup copy')
    console.log('MongoDB return core staging verified original data, repeatable projection, populated target drift and fenced native restoration')
    console.log('MongoDB return target reservation verified compatible catalog, exact replay, original source and target identity, durable startup fence and isolated backup copy')
    console.log('MongoDB return inspection verified original PostgreSQL identity, Owner, stable whole-source digest, row drift, graph objects and aborted epoch rejection')
    console.log('MongoDB-derived PostgreSQL return source verified original Owner, drained writes, monotonic epochs, frozen native restore and safe abort')
  }

  async function seedPostgresReturnCommands(postgres, owner, project, anchor) {
    const worker = await api(postgres, '/agents', owner, {project, name: 'Native PostgreSQL worker', scope: 'write'})
    const receipts = []
    const record = async (route, token, input, changed) => {
      const response = await api(postgres, route, token, input)
      receipts.push({route, token, input, changed, response})
      return response
    }
    const empty = {project, labels: ['no-replay-matches'], request_id: 'native-return-empty-queue'}
    assert.equal(await record('/tasks/next', worker.token, empty, {labels: []}), null)
    const drafts = [
      {ref: 'first', title: 'Prepare commands on PostgreSQL'},
      {ref: 'second', title: 'Continue after PostgreSQL handoff'},
    ]
    const batch = await record('/tasks/create-batch', owner, {project, tasks: drafts, request_id: 'native-return-create-batch'},
      {tasks: [{...drafts[0], title: 'Changed native command'}, drafts[1]]})
    const task = batch.tasks[0].task
    const keyed = {project, task_id: task.id}
    const edited = await record('/tasks/update', owner,
      {...keyed, request_id: 'native-return-edit', expected_version: task.version, title: 'Revised on PostgreSQL'},
      {title: 'Conflicting title'})
    const linked = await record('/tasks/dependencies/add', owner,
      {...keyed, request_id: 'native-return-add', expected_version: edited.version, prerequisite_id: anchor.id},
      {prerequisite_id: batch.tasks[1].task.id})
    const unlinked = await record('/tasks/dependencies/remove', owner,
      {...keyed, request_id: 'native-return-remove', expected_version: linked.version, prerequisite_id: anchor.id},
      {prerequisite_id: batch.tasks[1].task.id})
    await record('/tasks/reorder', owner,
      {...keyed, request_id: 'native-return-reorder', expected_version: unlinked.version, anchor_id: anchor.id,
        expected_anchor_version: anchor.version, side: 'before'}, {side: 'after'})
    const claim = {...keyed, request_id: 'native-return-claim'}
    const held = await api(postgres, '/tasks/claim', worker.token, claim)
    const lease = {...keyed, claim_token: held.claim_token, lease_generation: held.lease_generation}
    await record('/tasks/notes', worker.token, {...lease, kind: 'progress', body: 'Native note', request_id: 'native-return-note'},
      {body: 'Changed note'})
    await record('/tasks/heartbeat', worker.token, {...lease, machine: 'return-fixture', request_id: 'native-return-heartbeat'},
      {machine: 'changed-fixture'})
    await record('/tasks/snapshot', worker.token,
      {...lease, request_id: 'native-return-checkpoint', snapshot: {next_step: 'Read the original review'}},
      {snapshot: {next_step: 'Changed checkpoint'}})
    const handoff = {...lease, request_id: 'native-return-handoff', to_status: 'review', note: 'Ready for review', claim_next: true}
    const submitted = await api(postgres, '/tasks/handoff', worker.token, handoff)
    assert.ok(submitted.next?.claim_token)
    await record('/tasks/release', worker.token,
      {project, task_id: submitted.next.id, claim_token: submitted.next.claim_token, lease_generation: submitted.next.lease_generation,
        reason: 'Drain the original follow-up lease', request_id: 'native-return-release'}, {reason: 'Changed release reason'})
    await record('/tasks/review', owner,
      {...keyed, expected_submission_revision: submitted.task.submission_revision, verdict: 'approve',
        note: 'Reviewed before return', review_request_id: 'native-return-review'}, {note: 'Changed review'})
    const replayedHandoff = await api(postgres, '/tasks/handoff', worker.token, handoff)
    assert.equal(replayedHandoff.next_lease_lost, true)
    assert.equal(replayedHandoff.next ?? null, null)
    const taskReceiptCount = receipts.length
    const document = {project, name: 'native-return-review-guide', media_type: 'text/plain',
      content: Buffer.from('Protected reviewer checklist').toString('base64'), request_id: 'native-return-document'}
    await record('/documents', worker.token, document, {content: Buffer.from('Changed document').toString('base64')})
    const memory = {project, scope: 'project', key: 'native-return/review-guide', expected_version: 0, body: 'Original shared guidance'}
    await record('/memory', worker.token, {...memory, request_id: 'native-return-memory'}, {body: 'Changed shared guidance'})
    const retiredMemory = {...memory, key: 'native-return/retired-guide', request_id: 'native-return-retired-memory'}
    await api(postgres, '/memory', worker.token, retiredMemory)
    await record('/memory/delete', worker.token, {project, scope: retiredMemory.scope, key: retiredMemory.key, expected_version: 1,
      request_id: 'native-return-memory-delete'}, {expected_version: 2})
    const retiredMemoryReplay = await api(postgres, '/memory', worker.token, retiredMemory, 404)
    assert.equal(retiredMemoryReplay.code, 'NOT_FOUND')
    const credential = {project, channel: 'rest', lifetime_seconds: 3600, label: 'Original return credential', request_id: 'native-return-credential'}
    const credentialPath = `/agents/${worker.agent_id}/credentials`
    const kept = await record(credentialPath, owner, credential, {label: 'Changed credential'})
    const retired = await api(postgres, credentialPath, owner, {...credential, label: 'Retired before transfer', request_id: 'native-return-issue-retired'})
    const revokeRequest = '?request_id=native-return-revoke-credential'
    const revokeRoute = `${credentialPath}/${retired.token_id}${revokeRequest}`
    const changedRevokeRoute = `${credentialPath}/${kept.token_id}${revokeRequest}`
    const revoked = await api(postgres, revokeRoute, owner, undefined, 200, 'DELETE')
    const change = 'native-return-checklist'
    const digest = value => createHash('sha256').update(value).digest('hex')
    const sourceRepo = await record('/repositories', owner,
      {project, remote: 'https://fixture.invalid/mantis/replay.git', request_id: 'native-return-repository-link'}, {openspec_root: 'changed'})
    const [checklist] = await record('/openspec/import', owner, {project, change, repository_id: sourceRepo.id,
      request_id: 'postgres-native-checklist', source_sha256: digest(change),
      entries: [{key: '1.1', title: 'Verify writeback replay', fingerprint: digest('Verify writeback replay')}]},
      {source_sha256: digest('different checklist source')})
    const leased = await api(postgres, '/tasks/claim', worker.token, {project, task_id: checklist.id, request_id: 'native-return-checklist-claim'})
    const checklistHandoff = await api(postgres, '/tasks/handoff', worker.token, {project, task_id: checklist.id, claim_token: leased.claim_token,
      lease_generation: leased.lease_generation, note: 'Ready to write back', to_status: 'review', request_id: 'native-return-checklist-handoff'})
    await api(postgres, '/tasks/review', owner, {project, task_id: checklist.id, verdict: 'approve',
      expected_submission_revision: checklistHandoff.task.submission_revision, review_request_id: 'native-return-checklist-review'})
    const pendingRoute = `/projects/${project}/changes/${change}/pending`
    const pending = await api(postgres, pendingRoute, owner)
    assert.equal(pending.length, 1)
    const writeback = {project, change, repository_id: pending[0].source.repository_id, source_path: pending[0].source.path, tasks: pending}
    await record('/openspec/conflict', owner, {...writeback, confirmation_id: 'native-return-writeback-conflict',
      file_sha256: digest('Unmatched checklist'), mismatches: [{task_id: checklist.id, reason: 'missing'}]}, {file_sha256: digest('Changed conflict')})
    await record('/openspec/ack', owner, {...writeback, confirmation_id: 'native-return-writeback-confirm',
      file_sha256: digest('- [x] 1.1 Verify writeback replay\n')}, {file_sha256: digest('Changed writeback')})
    assert.deepEqual(await api(postgres, pendingRoute, owner), [])
    const grants = `/agents/${worker.agent_id}/project-grants`
    const currentGrant = (await api(postgres, grants, owner)).items.find(item => item.project === project)
    const grantPath = `${grants}/${project}`
    const grantInput = {scope: 'read', expected_version: currentGrant.version, request_id: 'postgres-native-grant'}
    const originalGrant = await api(postgres, grantPath, owner, grantInput, 200, 'PUT')
    assert.equal(originalGrant.version, currentGrant.version + 1)
    await api(postgres, grantPath, owner, {scope: currentGrant.scope, expected_version: originalGrant.version}, 200, 'PUT')
    const reviewerDraft = {project, name: 'Native return Reviewer', request_id: 'postgres-native-reviewer'}
    const reviewer = await api(postgres, '/reviewers', owner, reviewerDraft)
    assert.equal(reviewer.reviewer, true)
    return {token: worker.token, receipts, claim, handoff, replayedHandoff, retiredMemory, retiredMemoryReplay, pendingRoute, taskReceiptCount,
      creation: {input: reviewerDraft, original: reviewer},
      grant: {grants, path: grantPath, input: grantInput, original: originalGrant, scope: currentGrant.scope},
      revocation: {route: revokeRoute, changedRoute: changedRevokeRoute, response: revoked, revokedToken: retired.token, keptToken: kept.token}}
  }

  async function verifyPostgresReturnCommands(hub, owner, project, seeded) {
    const snapshotRoute = `/projects/${project}/snapshot`
    const before = await api(hub, snapshotRoute, owner)
    for (const {route, token, input, changed, response} of seeded.receipts) {
      const replayed = await api(hub, route, token, input)
      assert.ok(isDeepStrictEqual(replayed, response), `${route}: replay response differs from the original`)
      assert.equal((await api(hub, route, token, {...input, ...changed}, 409)).code, 'CONFLICT', route)
    }
    const revocation = seeded.revocation
    const creation = seeded.creation
    assert.deepEqual(await api(hub, '/reviewers', owner, creation.input), creation.original)
    assert.equal((await api(hub, '/whoami', creation.original.token)).agent_id, creation.original.agent_id)
    assert.equal((await api(hub, '/reviewers', owner, {...creation.input, name: 'Changed Reviewer'}, 409)).code, 'CONFLICT')
    const grant = seeded.grant
    assert.deepEqual(await api(hub, grant.path, owner, grant.input, 200, 'PUT'), grant.original)
    assert.equal((await api(hub, grant.path, owner, {...grant.input, scope: 'admin'}, 409, 'PUT')).code, 'CONFLICT')
    const currentGrant = (await api(hub, grant.grants, owner)).items.find(item => item.project === project)
    assert.equal(currentGrant.scope, grant.scope)
    assert.equal(currentGrant.version, grant.original.version + 1)
    assert.deepEqual(await api(hub, revocation.route, owner, undefined, 200, 'DELETE'), revocation.response)
    assert.equal((await api(hub, revocation.changedRoute, owner, undefined, 409, 'DELETE')).code, 'CONFLICT')
    assert.equal((await api(hub, '/whoami', revocation.revokedToken, undefined, 401)).code, 'UNAUTHORIZED')
    await api(hub, '/whoami', revocation.keptToken)
    assert.deepEqual(await api(hub, '/memory', seeded.token, seeded.retiredMemory, 404), seeded.retiredMemoryReplay)
    const expired = await api(hub, '/tasks/claim', seeded.token, seeded.claim, 409)
    assert.equal(expired.code, 'LEASE_LOST')
    const handoff = await api(hub, '/tasks/handoff', seeded.token, seeded.handoff)
    assert.deepEqual(handoff, seeded.replayedHandoff)
    assert.equal(handoff.next_lease_lost, true)
    assert.equal(handoff.next ?? null, null)
    assert.equal((await api(hub, '/tasks/handoff', seeded.token, {...seeded.handoff, note: 'Changed handoff'}, 409)).code, 'CONFLICT')
    const after = await api(hub, snapshotRoute, owner)
    assert.equal(after.event_cursor, before.event_cursor)
    assert.deepEqual(after.tasks, before.tasks)
    assert.deepEqual(await api(hub, seeded.pendingRoute, owner), [])
    console.log('MongoDB return native PostgreSQL commands replayed on the writable target',
      JSON.stringify({exact_task_responses: seeded.taskReceiptCount, exact_responses: seeded.receipts.length + 1, rejected_changed_requests: seeded.receipts.length + 2,
        stale_claim_code: expired.code, stale_handoff_lease: true, event_cursor: after.event_cursor}))
  }

  async function verifyPostgresReturnSeal() {
    const tenant = 'postgres-return-seal', project = 'return-seal-project', operation = 'freeze-for-postgres'
    const previous = process.env.MANTIS_MONGO_RETURN_SEAL_PREVIOUS_HUB
    const transferPlatform = previous ? null : await startRunnerCutoverPlatform()
    const config = {...env, MANTIS_TENANT_ID: tenant, MANTIS_POSTGRES_DSN: process.env.MANTIS_MONGO_RETURN_SEAL_DSN,
      ...(transferPlatform && {MANTIS_LOOPFORGE_URL: transferPlatform.url, MANTIS_LOOPFORGE_TOKEN: randomBytes(32).toString('hex')})}
    const options = {encoding: 'utf8', timeout: 30_000}
    const sql = text => {
      const dsn = new URL(config.MANTIS_POSTGRES_DSN)
      dsn.searchParams.delete('pool_max_conns')
      return execFileSync('psql', [dsn.href, '-X', '-At', '-v', 'ON_ERROR_STOP=1', '-c', text], options).trim()
    }
    const call = (args, settings = config, hub = binary) => execFileSync(hub, args, {...options, env: settings})
    const run = (...args) => JSON.parse(call(...args))
    const deny = (args, code, settings = config) => {
      const result = spawnSync(binary, args, {...options, env: settings})
      assert.equal(result.status, 1, result.stderr)
      assert.match(result.stderr, code)
      assert.equal(result.stdout, '')
    }
    const seedDirectEnrollment = async (root, label) => {
      const invite = await api(root, '/agents/enrollment', owner, {project, scope: 'read'})
      const input = {code: invite.code, name: `${label} workstation`, request_id: `${label}-direct-enrollment`,
        proof: randomBytes(32).toString('hex')}
      const issued = await api(root, '/agents/enroll', '', input)
      assert.ok(issued.agent_id && issued.token)
      return {input, issued}
    }
    const verifyDirectEnrollment = async (root, {input, issued}) => {
      const reply = await api(root, '/agents/enroll', '', input)
      assert.equal(reply.agent_id, issued.agent_id)
      assert.ok(reply.token === issued.token, 'Replayed enrollment returned a different credential')
      assert.equal(reply.expires_at, issued.expires_at)
      assert.equal((await api(root, '/agents/enroll', '', {...input, proof: randomBytes(32).toString('hex')}, 401)).code, 'UNAUTHORIZED')
    }
    const filePinPath = '/memory/files/pin'
    const seedFilePin = async (root, machine) => {
      const file = {project, machine, logical_path: 'AGENTS.md'}
      const backup = {...file, expected_version: 0, content: 'Preserve this pinned workspace revision.', request_id: `${machine}-backup`}
      const backupReceipt = await api(root, '/memory/files', owner, backup)
      await api(root, '/memory/files', owner, {...file, expected_version: 1, content: 'Later workspace revision.'})
      await api(root, '/memory/files', owner, {...file, expected_version: 2, content: 'Current workspace revision.'})
      const cleanup = {project, file_keep_versions: 1, file_max_age_hours: 1, apply: true, request_id: `${machine}-cleanup`}
      const cleanupReceipt = await api(root, '/memory/files/retention', owner, cleanup)
      assert.equal(cleanupReceipt.file_versions, 0)
      const request = {...file, version: 1, pinned: false, request_id: `${machine}-unpin`}
      const saved = await api(root, filePinPath, owner, request)
      await api(root, filePinPath, owner, {...request, pinned: true, request_id: undefined})
      return {request, saved, backup, backupReceipt, cleanup, cleanupReceipt}
    }
    const verifyFilePins = async (root, fixtures) => {
      const events = `/projects/${project}/events?after=0`
      const prior = await api(root, events, owner)
      for (const {request, saved, backup, backupReceipt, cleanup, cleanupReceipt} of fixtures) {
        assert.deepEqual(await api(root, filePinPath, owner, request), saved)
        assert.equal((await api(root, filePinPath, owner, {...request, pinned: true}, 409)).code, 'CONFLICT')
        assert.deepEqual(await api(root, '/memory/files', owner, backup), backupReceipt)
        assert.equal((await api(root, '/memory/files', owner, {...backup, content: 'Changed migrated backup'}, 409)).code, 'CONFLICT')
        assert.deepEqual(await api(root, '/memory/files/retention', owner, cleanup), cleanupReceipt)
        assert.equal((await api(root, '/memory/files/retention', owner, {...cleanup, limit: 1}, 409)).code, 'CONFLICT')
      }
      assert.deepEqual(await api(root, events, owner), prior)
      assert.equal((await api(root, '/memory/files/retention', owner, {project, file_keep_versions: 1, file_max_age_hours: 1})).file_versions, 2)
    }
    const verifyPrunedBackup = async (root, input) => {
      assert.equal((await api(root, '/memory/files', owner, input, 404)).code, 'NOT_FOUND')
      assert.equal((await api(root, '/memory/files', owner, {...input, content: 'Different backup'}, 409)).code, 'CONFLICT')
      const file = {project: input.project, machine: input.machine, logical_path: input.logical_path}
      const latest = await api(root, '/memory/files/get', owner, file)
      assert.equal(latest.version, 2)
      assert.equal(latest.body, 'Current revision after cleanup.')
    }
    const seedDeactivation = async (root, label) => {
      const agent = await api(root, '/agents', owner, {project, name: `${label} deactivation fixture`})
      const path = `/agents/${agent.agent_id}?request_id=${label}-deactivation`
      await api(root, path, owner, undefined, 200, 'DELETE')
      assert.equal((await api(root, '/whoami', agent.token, undefined, 401)).code, 'UNAUTHORIZED')
      const replacement = await api(root, `/agents/${agent.agent_id}/credentials/rotate`, owner, {lifetime_seconds: 3600})
      return {agent, path, replacement}
    }
    const verifyDeactivation = async (root, {agent, path, replacement}) => {
      const before = await api(root, `/projects/${project}/snapshot`, owner)
      await api(root, path, owner, undefined, 200, 'DELETE')
      assert.equal((await api(root, '/whoami', replacement.token)).agent_id, agent.agent_id)
      assert.equal((await api(root, '/whoami', agent.token, undefined, 401)).code, 'UNAUTHORIZED')
      assert.deepEqual(await api(root, `/projects/${project}/snapshot`, owner), before)
    }
    const seedRuleEdits = async (root, label) => {
      const legacy = {slug: label + '-literal', body: 'Keep {{Example}} literal.', request_id: label + '-legacy-publish'}
      const originalLegacy = await api(root, '/rules', owner, legacy)
      const legacyPin = {project, slug: legacy.slug, version: originalLegacy.version, request_id: label + '-legacy-pin'}
      const originalPin = await api(root, '/rules/bind', owner, legacyPin)
      await api(root, '/rules', owner, {slug: legacy.slug, body: 'Current literal rule.'})
      await api(root, '/rules/bind', owner, {project, slug: legacy.slug})
      const rule_set = `${label}-rule-set`
      const creation = {slug: rule_set, name: rule_set, request_id: label + '-rule-create'}
      const originalSet = await api(root, '/rule-sets', owner, creation)
      const editor = await api(root, '/agents', owner, {project, name: label + ' rule editor', scope: 'write'})
      const draftGrant = {project, agent_id: editor.agent_id, resource: 'rule_set', resource_id: rule_set,
        action: 'edit_draft', channel: 'rest', enabled: true, expected_version: 0}
      await api(root, '/rule-grants', owner, draftGrant, 200, 'PUT')
      const draft = {rule_set, logical_path: 'AGENTS.md', body: 'Verify project settings after migration.',
        expected_version: 0, request_id: label + '-draft-original'}
      const originalDraft = await api(root, '/rule-sets/files', editor.token, draft, 200, 'PUT')
      await api(root, '/rule-sets/releases', owner, {rule_set, expected_release: 0, request_id: `${label}-rule-release`})
      await api(root, '/rule-sets/files', owner, {...draft, body: 'Current unpromoted edit.',
        expected_version: originalDraft.version, request_id: undefined}, 200, 'PUT')
      const binding = {project, rule_set, priority: 3, expected_binding: {exists: false}, request_id: `${label}-rule-binding`}
      const originalBinding = await api(root, '/rule-sets/bindings', owner, binding, 200, 'PUT')
      const removal = {project, rule_set, priority: 3, request_id: `${label}-rule-unbind`}
      const originalRemoval = await api(root, '/rule-sets/bindings', owner, removal, 200, 'DELETE')
      await api(root, '/rule-sets/bindings', owner, {project, rule_set, priority: 8}, 200, 'PUT')
      const current = await api(root, `/projects/${project}/rule-variables`, owner)
      const vars = {project, variables: {suite: label}, expected_revision: current.revision, request_id: `${label}-rule-variables`}
      const originalVars = await api(root, '/rule-variables', owner, vars, 200, 'PUT')
      await api(root, '/rule-variables', owner, {project, variables: {suite: label + '-current'},
        expected_revision: originalVars.revision}, 200, 'PUT')
      const permission = {project, agent_id: editor.agent_id, resource: 'project_rules', resource_id: project,
        action: 'edit_override', channel: 'rest', enabled: true, expected_version: 0, request_id: label + '-grant'}
      const originalGrant = await api(root, '/rule-grants', owner, permission, 200, 'PUT')
      const override = {project, logical_path: label + '.md', body: 'Original override for ' + label,
        expected_version: 0, request_id: label + '-override'}
      const originalOverride = await api(root, '/rule-overrides', editor.token, override, 200, 'PUT')
      const currentOverride = await api(root, '/rule-overrides', owner, {...override, body: 'Current override for ' + label,
        expected_version: originalOverride.version, request_id: undefined}, 200, 'PUT')
      return {legacy, originalLegacy, legacyPin, originalPin, creation, originalSet, draft, originalDraft, binding, originalBinding, removal, originalRemoval, vars, originalVars, editor, permission,
        originalGrant, override, originalOverride, currentOverride}
    }
    const verifyRuleEdits = async (root, saved) => {
      const path = `/projects/${project}/rule-management`
      const snapshot = `/projects/${project}/snapshot`
      const before = await api(root, path, owner)
      const cursor = (await api(root, snapshot, owner)).event_cursor
      assert.deepEqual(await api(root, '/rules', owner, saved.legacy), saved.originalLegacy)
      assert.deepEqual(await api(root, '/rules/bind', owner, saved.legacyPin), saved.originalPin)
      const effective = await api(root, '/rules/resolve', owner, {project})
      assert.equal(effective.rules.find(rule => rule.slug === saved.legacy.slug).version, 2)
      assert.deepEqual(await api(root, '/rule-sets', owner, saved.creation), saved.originalSet)
      assert.deepEqual(await api(root, '/rule-sets/files', saved.editor.token, saved.draft, 200, 'PUT'), saved.originalDraft)
      const currentDraft = await api(root, '/rule-sets/' + saved.creation.slug + '?draft=true', owner)
      assert.equal(currentDraft.files[0].version, 2)
      assert.deepEqual(await api(root, '/rule-sets/bindings', owner, saved.binding, 200, 'PUT'), saved.originalBinding)
      assert.deepEqual(await api(root, '/rule-sets/bindings', owner, saved.removal, 200, 'DELETE'), saved.originalRemoval)
      assert.deepEqual(await api(root, '/rule-variables', owner, saved.vars, 200, 'PUT'), saved.originalVars)
      assert.deepEqual(await api(root, '/rule-grants', owner, saved.permission, 200, 'PUT'), saved.originalGrant)
      assert.deepEqual(await api(root, '/rule-overrides', saved.editor.token, saved.override, 200, 'PUT'), saved.originalOverride)
      const current = await api(root, '/rule-overrides/get', saved.editor.token, {project, logical_path: saved.override.logical_path})
      assert.equal(current.version, saved.currentOverride.version)
      assert.equal(current.body, saved.currentOverride.body)
      assert.equal((await api(root, '/rule-overrides', saved.editor.token,
        {...saved.override, body: 'Changed original command'}, 409, 'PUT')).code, 'CONFLICT')
      assert.deepEqual(await api(root, path, owner), before)
      assert.equal((await api(root, snapshot, owner)).event_cursor, cursor)
    }
    const seedRunnerSettings = async (root, label) => {
      const worker = await api(root, '/agents', owner, {project, name: label + ' Runner settings worker', scope: 'write'})
      const input = {project, base_url: 'https://runner.example', platform_project: 'testing', workflow_id: label + '-workflow',
        runner_id: label + '-initial', enabled: true, request_id: label + '-runner-binding'}
      const binding = await api(root, '/dispatches/bindings', owner, input)
      const policy = {project, binding_id: binding.id, agent_id: worker.agent_id, enabled: true, request_id: label + '-runner-policy'}
      const originalPolicy = await api(root, '/dispatches/auto-policy', owner, policy)
      await api(root, '/dispatches/auto-policy', owner, {project, enabled: false})
      const current = await api(root, '/dispatches/bindings', owner, {...input, runner_id: label + '-later', request_id: undefined})
      return {worker, input, binding, policy, originalPolicy, current}
    }
    const verifyRunnerSettings = async (root, task, saved) => {
      const snapshot = `/projects/${project}/snapshot`
      const policy = `/projects/${project}/dispatch-auto`
      const dispatch = `/projects/${project}/tasks/${task.id}/dispatch`
      const cursor = (await api(root, snapshot, owner)).event_cursor
      const current = await api(root, policy, owner)
      assert.equal(current.enabled, false)
      assert.deepEqual(await api(root, '/dispatches/bindings', owner, saved.input), saved.binding)
      assert.deepEqual(await api(root, '/dispatches/auto-policy', owner, saved.policy), saved.originalPolicy)
      assert.equal((await api(root, '/dispatches/bindings', owner, {...saved.input, runner_id: 'wrong-runner'}, 409)).code, 'CONFLICT')
      assert.equal((await api(root, '/dispatches/auto-policy', owner, {...saved.policy, enabled: false}, 409)).code, 'CONFLICT')
      assert.deepEqual(await api(root, policy, owner), current)
      assert.deepEqual((await api(root, dispatch, saved.worker.token)).targets.find(item => item.id === saved.current.id), saved.current)
      assert.equal((await api(root, snapshot, owner)).event_cursor, cursor)
    }
    const seedGraphBuildReceipts = async (root, label) => {
      const binding = await api(root, '/repositories', owner, {project, remote: `https://fixture.invalid/team/${label}-graph.git`})
      const ref = {project, repository_id: binding.id}
      const commit = 'a'.repeat(40), next = 'b'.repeat(40)
      const observe = (expected_version, commit) => api(root, '/repositories/branches/sync', owner,
        {...ref, expected_version, default_branch: 'main', branches: [{name: 'main', commit}]})
      await observe(0, commit)
      const input = {...ref, expected_commit: commit, indexer_version: 'fixture', index_config_sha256: 'c'.repeat(64),
        request_id: label + '-prepare-graph'}
      const original = await api(root, '/graphs/builds', owner, input)
      const base = `/projects/${project}/repositories/${binding.id}/graphs`
      const route = `${base}/builds/${original.id}/fail`
      const failure = {code: 'indexer_failed', request_id: label + '-fail-graph'}
      const failed = await api(root, route, owner, failure)
      assert.equal(failed.state, 'failed')
      await observe(1, next)
      const replacement = {...input, expected_commit: next, request_id: undefined}
      const later = await api(root, '/graphs/builds', owner, replacement)
      assert.notEqual(later.id, original.id)
      return {input, original, route, failure, failed, replacement, later, base}
    }
    const verifyGraphBuildReceipts = async (root, graph) => {
      const snapshot = `/projects/${project}/snapshot`
      const cursor = (await api(root, snapshot, owner)).event_cursor
      assert.deepEqual(await api(root, '/graphs/builds', owner, graph.input), graph.original)
      assert.deepEqual(await api(root, graph.route, owner, graph.failure), graph.failed)
      assert.equal((await api(root, '/graphs/builds', owner, {...graph.input, expected_commit: graph.later.commit}, 409)).code, 'CONFLICT')
      assert.equal((await api(root, graph.route, owner, {...graph.failure, code: 'invalid_artifact'}, 409)).code, 'CONFLICT')
      const status = await api(root, `${graph.base}/status`, owner)
      assert.equal(status.remote_head, graph.later.commit)
      assert.equal(status.state, 'building')
      assert.deepEqual(await api(root, '/graphs/builds', owner, graph.replacement), graph.later)
      assert.equal((await api(root, snapshot, owner)).event_cursor, cursor)
    }
    const seedPlanControlReceipts = async (root, label) => {
      const change = label + '-plan-control';
      const checklist = '# Acceptance\n- [ ] 1.1 Verify plan control receipts\n';
      const input = {bundle: {project, change, files: {}}, file_proofs: {'tasks.md': {size: Buffer.byteLength(checklist),
        sha256: createHash('sha256').update(checklist).digest('hex')}}, request_id: label + '-plan-stage'};
      const stage = await api(root, '/openspec/stages', owner, input);
      const ref = {project, change, stage_id: stage.stage_id};
      await api(root, '/openspec/stages/files', owner, {...ref, path: 'tasks.md', content_base64: Buffer.from(checklist).toString('base64')});
      const preview = await api(root, '/openspec/stages/preview', owner, ref);
      const inline = {project, change, request_id: label + '-inline-preview', goal: 'Keep the original draft',
        files: {'tasks.md': checklist, 'proposal.md': 'Preserve the draft before migration.\n'}};
      const draft = await api(root, '/openspec/import/preview', owner, inline);
      assert.equal(draft.expected_plan_version, 0);
      assert.notEqual(draft.import_id, preview.import_id);
      const apply = {project, change, import_id: preview.import_id, manifest_sha256: preview.manifest_sha256,
        expected_plan_version: preview.expected_plan_version};
      const published = await api(root, '/openspec/import/apply', owner, apply);
      assert.equal(published.tasks.length, 1);
      const [task] = published.tasks;
      const path = `/projects/${project}/changes/${change}/import-conflicts`;
      const badReplay = {...apply, manifest_sha256: '0'.repeat(64)};
      assert.equal((await api(root, '/openspec/import/apply', owner, badReplay, 409)).code, 'CONFLICT');
      assert.deepEqual(await api(root, path, owner), []);
      const staleApply = {...apply, import_id: draft.import_id, manifest_sha256: draft.manifest_sha256,
        expected_plan_version: draft.expected_plan_version};
      const report = () => api(root, '/openspec/import/apply', owner, staleApply, 409);
      assert.equal((await report()).code, 'VERSION_CONFLICT');
      const [conflict] = await api(root, path, owner);
      assert.equal(conflict.source_id, draft.import_id);
      const review = {project, change, id: conflict.id, request_id: label + '-plan-review'};
      const reviewed = await api(root, '/openspec/import/conflicts/review', owner, review);
      assert.deepEqual(await api(root, path, owner), []);
      assert.equal((await report()).code, 'VERSION_CONFLICT');
      const [reopened] = await api(root, path, owner);
      assert.equal(reopened.id, conflict.id);
      const latest = await api(root, '/openspec/stages', owner, {...input, request_id: undefined});
      assert.notEqual(latest.stage_id, stage.stage_id);
      return {input, stage, ref, preview, inline, draft, apply, published, badReplay, review, reviewed, path, latest, task};
    };
    const verifyPlanControlReceipts = async (root, fixture) => {
      const snapshot = `/projects/${project}/snapshot`;
      const before = await api(root, snapshot, owner);
      assert.deepEqual(before.tasks.filter(task => task.change === fixture.input.bundle.change).map(task => task.id), [fixture.task.id]);
      const [pending] = await api(root, fixture.path, owner);
      assert.equal(pending.id, fixture.review.id);
      assert.deepEqual(await api(root, '/openspec/stages', owner, fixture.input), fixture.stage);
      assert.deepEqual(await api(root, '/openspec/stages/preview', owner, fixture.ref), fixture.preview);
      assert.deepEqual(await api(root, '/openspec/import/preview', owner, fixture.inline), fixture.draft);
      assert.deepEqual(await api(root, '/openspec/import/apply', owner, fixture.apply), fixture.published);
      assert.equal((await api(root, '/openspec/import/apply', owner, fixture.badReplay, 409)).code, 'CONFLICT');
      assert.equal((await api(root, '/openspec/import/preview', owner, {...fixture.inline, goal: 'Different goal'}, 409)).code, 'CONFLICT');
      assert.deepEqual(await api(root, '/openspec/import/conflicts/review', owner, fixture.review), fixture.reviewed);
      assert.equal((await api(root, '/openspec/stages', owner, {...fixture.input, bundle: {...fixture.input.bundle, goal: 'Different goal'}}, 409)).code, 'CONFLICT');
      assert.equal((await api(root, '/openspec/import/conflicts/review', owner, {...fixture.review, id: 'changed-conflict'}, 409)).code, 'CONFLICT');
      assert.deepEqual(await api(root, fixture.path, owner), [pending]);
      assert.deepEqual(await api(root, '/openspec/stages', owner, {...fixture.input, request_id: undefined}), fixture.latest);
      assert.deepEqual(await api(root, snapshot, owner), before);
    };
    const backupKey = join(work, 'return-seal-backup-key.json')
    writeFileSync(backupKey, JSON.stringify({active: 'archive', keys: {archive: randomBytes(32).toString('base64')}}), {mode: 0o600})
    const sourceConfig = previous ? {...config, MANTIS_MONGODB_DATABASE: 'mantis_return_source_bson_029',
      MANTIS_GRAPH_BLOB_DIR: graphStore('return-original-bson-029')} : config
    const source = await boot(previous ? 'auto' : 'audit', tenant, 'mongodb', sourceConfig, previous)
    const projectInput = {id: project, deps_unblock_on: 'done', request_id: previous ? undefined : 'return-seal-project-original'}
    const originalProject = await api(source, '/projects', owner, projectInput)
    const mongoDirect = previous ? null : await seedDirectEnrollment(source, 'mongo-source')
    const mongoDeactivation = previous ? null : await seedDeactivation(source, 'mongo-source')
    const mongoRuleEdits = previous ? null : await seedRuleEdits(source, 'mongo-source')
    const mongoRunnerSettings = previous ? null : await seedRunnerSettings(source, 'mongo-source')
    const mongoGraphBuilds = previous ? null : await seedGraphBuildReceipts(source, 'mongo-source')
    const mongoPlanControls = previous ? null : await seedPlanControlReceipts(source, 'mongo-source')
    const mongoFilePin = previous ? null : await seedFilePin(source, 'mongo-source')
    const controlProject = 'return-settled-runner'
    let sourceControl, sourceCancellation, sourceCancellationReceipt
    let mongoEmptyRunner, pgEmptyRunner, laterRunnerTask
    const emptyRunnerInput = request_id => {
      const {base_url, platform_project, workflow_id, id: binding_id, version: binding_version} = sourceControl.current
      return {project: controlProject, request_id, base_url, platform_project, workflow_id, binding_id, binding_version, labels: [request_id]}
    }
    const assertEmptyRunner = async (root, input) => {
      const out = await api(root, '/dispatches/submit', sourceControl.worker.token, input, 409)
      assert.equal(out.message, 'No eligible Hub task in the selected project or change.')
    }
    const verifyEmptyRunnerReplay = async (root, input) => {
      const taskRoute = `/projects/${controlProject}/tasks/${laterRunnerTask.id}`
      const before = await api(root, taskRoute, owner)
      const snapshot = `/projects/${controlProject}/snapshot`
      const {event_cursor: cursor} = await api(root, snapshot, owner)
      const starts = transferPlatform.starts()
      assert.equal(before.status, 'todo')
      assert.equal(before.attempt, 0)
      await assertEmptyRunner(root, input)
      const changed = await api(root, '/dispatches/submit', sourceControl.worker.token, {...input, task_id: laterRunnerTask.id}, 409)
      assert.match(changed.message, /associated with another Agent or target/)
      assert.deepEqual(await api(root, taskRoute, owner), before)
      assert.equal((await api(root, snapshot, owner)).event_cursor, cursor)
      assert.equal(transferPlatform.starts(), starts)
    }
    const replayRunnerTerminal = backend => {
      const originalDispatch = sourceControl.succeeded
      const replay = fixtureAdmin('verify-fixture-runner-terminal-replay', {
        ...backend, MANTIS_FIXTURE_RUNNER_RESULT_ID: originalDispatch.result.run_id,
        MANTIS_FIXTURE_RUNNER_RESULT_KEY: originalDispatch.result.dispatch_key,
        MANTIS_FIXTURE_RUNNER_RESULT_EVIDENCE: sourceControl.succeededView.dispatch.evidence,
      })
      assert.match(replay.trim(), /^[0-9a-f]{64}$/)
      return replay.trim()
    }
    if (transferPlatform) {
      await api(source, '/projects', owner, {id: controlProject})
      sourceControl = await seedRunnerCutover(api, source, owner, controlProject, transferPlatform, true)
      sourceCancellation = {project: controlProject, request_id: sourceControl.succeeded.input.request_id, action: 'cancel',
        control_request_id: 'original-cancel-on-mongodb'}
      sourceCancellationReceipt = await api(source, '/dispatches/reconcile', owner, sourceCancellation)
      mongoEmptyRunner = emptyRunnerInput('mongo-empty-runner-selection')
      await assertEmptyRunner(source, mongoEmptyRunner)
    }
    const searchProject = 'return-search-index';
    const searchRoute = '/memory/search/rebuild';
    const fromMongo = {project: searchProject, request_id: 'mongo-rebuild-before-cutover'};
    const fromPostgres = {project: searchProject, request_id: 'postgres-rebuild-before-return'};
    let emptyIndex;
    if (!previous) {
      await api(source, '/projects', owner, {id: searchProject});
      emptyIndex = await api(source, searchRoute, owner, fromMongo);
      assert.equal(emptyIndex.indexed, 0);
    }
    const taskInput = {project, title: 'Preserve one task across both transfers', request_id: 'return-seal-task'}
    const originalTask = await api(source, '/tasks/create', owner, taskInput)
    run(['db-mongo-freeze', '-tenant', tenant, '-action', 'begin', '-operation', operation, '-epoch', '1'], sourceConfig, previous)
    const databaseBackup = join(work, 'postgres-return-seal-forward-backup')
    run(['db-backup', '-driver', 'mongodb', '-out', databaseBackup, '-backup-key-file', backupKey], sourceConfig, previous)
    call(['init', '-driver', 'postgres'], config, previous)
    const forward = ['-tenant', tenant, '-operation', operation, '-backup', databaseBackup, '-backup-key-file', backupKey]
    const staged = run(['db-mongo-stage', ...forward], sourceConfig, previous)
    if (!previous) assert.ok(Object.keys(staged.deferred ?? {}).length === 0, JSON.stringify(staged.deferred));
    if (onlyReturnSeal && !previous) {
      const inspect = run(['db-mongo-inspect', '-tenant', tenant, '-backup', databaseBackup, '-backup-key-file', backupKey], sourceConfig)
      const ready = run(['db-mongo-ready', ...forward, '-target-id', staged.target_id], sourceConfig)
      assert.equal(ready.stage.target_id, staged.target_id)
      const target = {tenant, operation, target_id: staged.target_id, manifest_sha256: inspect.manifest_sha256,
        source: {source_id: inspect.write_freeze.source_id, tenant_sha256: inspect.tenant_sha256,
          catalog_version: inspect.schema_version, epoch: inspect.write_freeze.epoch}}
      const transitionDatabase = 'mantis_source_transition_fixture'
      call(['init', '-driver', 'mongodb'], {...sourceConfig, MANTIS_MONGODB_DATABASE: transitionDatabase})
      execFileSync('go', ['test', '-race', '-tags=mongodb_return_integration', '-count=1',
        '-timeout=90s', '-run', '^TestMongoSourceCutoverRecoversMajorityCommit$', '-v', './hub/storage/mongodb'], {
        cwd: join(root, 'mantis'),
        env: {...sourceConfig, MANTIS_OWNER_TOKEN: owner, MANTIS_TEST_SOURCE_TRANSITION_DATABASE: transitionDatabase,
          MANTIS_TEST_MONGO_CUTOVER_TARGET: JSON.stringify(target)},
        stdio: 'inherit', timeout: 180_000,
      })
    }
    const sealForward = run(['db-mongo-seal', ...forward, '-target-id', staged.target_id], sourceConfig, previous)
    run(['db-mongo-activate', ...forward, '-target-id', staged.target_id], sourceConfig, previous)
    const postgres = await boot('audit', tenant, 'postgres', config, previous)
    let pgControl, pgControlReceipt, pgCancellation, pgCancellationReceipt, terminalResponseSHA256
    if (sourceControl) {
      const before = await api(postgres, `/projects/${controlProject}/snapshot`, owner)
      terminalResponseSHA256 = replayRunnerTerminal({MANTIS_FIXTURE_RUNNER_POSTGRES_DSN: config.MANTIS_POSTGRES_DSN})
      assert.deepEqual(await api(postgres, `/projects/${controlProject}/snapshot`, owner), before)
      assert.deepEqual(await api(postgres, '/dispatches/reconcile', owner, sourceControl.control), sourceControl.originalRetry)
      pgControl = {project: controlProject, request_id: sourceControl.failed.input.request_id, action: 'retry',
        control_request_id: 'confirmed-retry-on-postgres'}
      pgControlReceipt = await api(postgres, '/dispatches/reconcile', owner, pgControl)
      assert.deepEqual(await api(postgres, '/dispatches/reconcile', owner, sourceCancellation), sourceCancellationReceipt)
      pgCancellation = {...pgControl, action: 'cancel', control_request_id: 'original-cancel-on-postgres'}
      pgCancellationReceipt = await api(postgres, '/dispatches/reconcile', owner, pgCancellation)
      pgEmptyRunner = emptyRunnerInput('postgres-empty-runner-selection')
      await assertEmptyRunner(postgres, pgEmptyRunner)
      laterRunnerTask = await api(postgres, '/tasks/create', owner, {project: controlProject,
        request_id: 'runner-task-after-empty-selections', title: 'Eligible after both empty selections',
        labels: [...mongoEmptyRunner.labels, ...pgEmptyRunner.labels]})
      await verifyEmptyRunnerReplay(postgres, mongoEmptyRunner)
      await verifyEmptyRunnerReplay(postgres, pgEmptyRunner)
    }
    let pgIndex;
    if (!previous) {
      assert.deepEqual(await api(postgres, searchRoute, owner, fromMongo), emptyIndex);
      pgIndex = await api(postgres, searchRoute, owner, fromPostgres);
      assert.equal(pgIndex.indexed, 0);
      assert.ok(pgIndex.generation > emptyIndex.generation);
    }
    const previousPostgresVersion = previous ? run(['db-status', '-driver', 'postgres'], config, previous).version : null
    const priorCatalogInput = previousPostgresVersion >= 54 ?
      {slug: 'catalog-with-frozen-receipt', name: 'Catalog with frozen receipt', request_id: 'catalog-before-legacy-upgrade'} : null
    const priorCatalog = priorCatalogInput ? await api(postgres, '/rule-sets', owner, priorCatalogInput) : null
    const priorLiteralInput = previousPostgresVersion >= 55 ?
      {slug: 'legacy-with-frozen-receipt', body: 'Keep an existing literal receipt.', request_id: 'legacy-before-runner-receipts'} : null
    const priorLiteral = priorLiteralInput ? await api(postgres, '/rules', owner, priorLiteralInput) : null
    const nativeInviteInput = {project, scope: 'read', request_id: 'return-seal-native-enrollment'}
    const nativeInvite = previous ? null : await api(postgres, '/agents/enrollment', owner, nativeInviteInput)
    if (mongoDeactivation) await verifyDeactivation(postgres, mongoDeactivation)
    const pgDeactivation = previous ? null : await seedDeactivation(postgres, 'postgres-native')
    if (mongoRuleEdits) await verifyRuleEdits(postgres, mongoRuleEdits)
    const pgRuleEdits = previous ? null : await seedRuleEdits(postgres, 'postgres-native')
    if (mongoRunnerSettings) await verifyRunnerSettings(postgres, originalTask, mongoRunnerSettings)
    const pgRunnerSettings = previous ? null : await seedRunnerSettings(postgres, 'postgres-native')
    if (mongoGraphBuilds) await verifyGraphBuildReceipts(postgres, mongoGraphBuilds)
    const pgGraphBuilds = previous ? null : await seedGraphBuildReceipts(postgres, 'postgres-native')
    if (mongoPlanControls) await verifyPlanControlReceipts(postgres, mongoPlanControls)
    const pgPlanControls = previous ? null : await seedPlanControlReceipts(postgres, 'postgres-native')
    const pgFilePin = previous ? null : await seedFilePin(postgres, 'postgres-native')
    const pgDirect = previous ? null : await seedDirectEnrollment(postgres, 'postgres-native')
    if (mongoDirect) await verifyDirectEnrollment(postgres, mongoDirect)
    const retiredBackup = previous ? null : {project, machine: 'postgres-native', logical_path: 'memory/retired.md',
      expected_version: 0, content: 'An older revision eligible for retention.', request_id: 'postgres-retired-file-backup'}
    if (pgFilePin) {
      assert.equal((await api(postgres, '/memory/files', owner, retiredBackup)).version, 1)
      await api(postgres, '/memory/files', owner, {...retiredBackup, expected_version: 1, content: 'Current revision after cleanup.', request_id: undefined})
      sql(`UPDATE mantis.memory_entries SET created_at=statement_timestamp()-interval '2 hours' WHERE project_id='return-seal-project'
        AND scope='file' AND version=1 AND memory_key='postgres-native/memory/retired.md'`)
      const removed = await api(postgres, '/memory/files/retention', owner,
        {project, file_keep_versions: 1, file_max_age_hours: 1, apply: true, request_id: 'postgres-retired-file-cleanup'})
      assert.equal(removed.file_versions, 1)
      await verifyPrunedBackup(postgres, retiredBackup)
      // Version one has a backup receipt that records its original creation time.
      sql(`UPDATE mantis.memory_entries SET created_at=statement_timestamp()-interval '2 hours' WHERE project_id='return-seal-project'
        AND scope='file' AND version=2 AND memory_key IN ('mongo-source/AGENTS.md','postgres-native/AGENTS.md')`)
      await verifyFilePins(postgres, [mongoFilePin, pgFilePin])
    }
    const seededCommands = await seedPostgresReturnCommands(postgres, owner, project, originalTask)
    const returnFlags = ['-id', 'seal-return-to-mongo', '-target-id', staged.target_id]
    const expected = epoch => [...returnFlags, '-expected-epoch', String(epoch)]
    const frozen = run(['db-cutover', 'freeze-return', '-return-driver', 'mongodb', ...expected(sealForward.sealed_epoch)], config, previous)
    const version = frozen.postgres_return.epoch
    const inspect = ['db-mongo-return-inspect', ...expected(version)]
    const original = run(inspect, config, previous)
    if (priorCatalog) assert.equal(original.rows.rule_catalog_receipts, 1)
    if (priorLiteral) assert.equal(original.rows.legacy_rule_publish_receipts, 1)
    const reserve = ['db-mongo-return-reserve', ...expected(version), '-expected-sha256', original.source_sha256]
    const targets = ['a', 'b'].map(suffix => ({...config, MANTIS_MONGODB_DATABASE: 'mantis_return_seal_' + suffix,
      MANTIS_GRAPH_BLOB_DIR: graphStore('return-seal-mongo-graphs-' + suffix)}))
    for (const target of targets) call(['init', '-driver', 'mongodb'], target, previous)
    if (onlyReturnSeal && !previous) {
      execFileSync('go', ['test', '-race', '-tags=mongodb_return_integration', '-count=1',
        '-timeout=90s', '-run', '^TestMongoReturnStagingRecoversMajorityCommit$', '-v', './hub/storage/mongodb'], {
        cwd: join(root, 'mantis'),
        env: {...targets[0], MANTIS_OWNER_TOKEN: owner, MANTIS_TEST_MONGO_RETURN_SOURCE: JSON.stringify(original),
          MANTIS_TEST_POSTGRES_GRAPH_BLOB_DIR: config.MANTIS_GRAPH_BLOB_DIR},
        stdio: 'inherit', timeout: 180_000,
      })
    }
    const reservations = targets.map(target => run(reserve, target, previous))
    const stageCommands = ['stage', 'authority', 'reviews', 'history', 'documents', 'memory', 'files', 'refs', 'graphs',
      'plans', 'legacy-rules', 'rules', 'registrations', 'runner', 'control-receipts', 'task-receipts', 'catalog']
    const protectedStages = ['documents', 'memory', 'files', 'graphs', 'plans', 'catalog', 'ready']
    const stage = (target, index, phase) => ['db-mongo-return-' + phase, ...reserve.slice(1), '-mongo-target-id', reservations[index].target_id,
      ...(protectedStages.includes(phase) ? ['-mongo-content-key-file', target.MANTIS_CONTENT_KEY_FILE] : []),
      ...(['graphs', 'ready'].includes(phase) ? ['-mongo-graph-blob-dir', target.MANTIS_GRAPH_BLOB_DIR] : [])]
    const readyReports = targets.map((target, index) => {
      for (const phase of stageCommands) assert.deepEqual(run(stage(target, index, phase), target, previous).reservation, reservations[index])
      return run(stage(target, index, 'ready'), target, previous)
    })
    if (previous) {
      const oldStatus = run(['db-status', '-driver', 'postgres'], config, previous)
      assert.ok([52, 53, 54, 55, 56, 57].includes(oldStatus.version))
      assert.equal(oldStatus.version, original.schema_version)
      call(['init', '-driver', 'postgres'])
      const upgraded = run(['db-status', '-driver', 'postgres'])
      assert.equal(upgraded.version, expectedPostgresVersion)
      assert.deepEqual(upgraded.history.slice(0, oldStatus.version), oldStatus.history)
      const verifySource = oldStatus.version >= 56 ? [...inspect, '-expected-sha256', original.source_sha256] : inspect
      assert.deepEqual(run(verifySource), {...original, schema_version: expectedPostgresVersion})
      for (const [index, target] of targets.entries()) {
        assert.equal(readyReports[index].schema_version, oldStatus.version === 52 ? 29 : 30)
        call(['init', '-driver', 'mongodb'], target)
        assert.deepEqual(run(stage(target, index, 'ready'), target), {...readyReports[index], schema_version: 30,
          rows: {...readyReports[index].rows, mongo_return_activations: 0}})
      }
    }
    const seals = targets.map((target, index) =>
      ['db-mongo-return-seal', ...stage(target, index, 'ready').slice(1), '-expected-target-sha256', readyReports[index].target_sha256])
    const activate = index => ['db-mongo-return-activate', ...seals[index].slice(1)]
    deny(activate(0), /SOURCE_NOT_SEALED/, targets[0])
    deny(seals[0].map((value, index, all) => all[index-1] === '-expected-target-sha256' ? '1'.repeat(64) : value),
      /TARGET_MISMATCH/, targets[0])
    sql(`CREATE FUNCTION mantis.reject_fixture_return_seal() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN RAISE EXCEPTION USING ERRCODE='P0631', MESSAGE='fixture prevented return seal'; END $$;
      CREATE TRIGGER fixture_reject_return_seal BEFORE UPDATE OF return_seal ON mantis.cutover_target_stage
        FOR EACH ROW EXECUTE FUNCTION mantis.reject_fixture_return_seal()`)
    try {
      deny(seals[0], /SQLSTATE P0631/, targets[0])
      assert.deepEqual(run(['db-cutover', 'target-status']), frozen)
    } finally {
      sql('DROP TRIGGER fixture_reject_return_seal ON mantis.cutover_target_stage; DROP FUNCTION mantis.reject_fixture_return_seal()')
    }
    const outcomes = await Promise.all(seals.map((args, index) => runTransfer(args, targets[index])))
    const winner = outcomes.findIndex(outcome => outcome.status === 0)
    assert.notEqual(winner, -1, JSON.stringify(outcomes))
    assert.equal(outcomes[1-winner].status, 1)
    assert.match(outcomes[1-winner].stderr, /SOURCE_SEALED/)
    const sealed = JSON.parse(outcomes[winner].stdout)
    assert.equal(sealed.phase, 'return-sealed')
    assert.equal(sealed.return_seal.target_id, 'mongodb-' + reservations[winner].target_id)
    assert.deepEqual(sealed.postgres_return, frozen.postgres_return)
    assert.deepEqual(run(seals[winner], targets[winner]), sealed)
    deny(['db-cutover', 'abort-return', '-return-driver', 'mongodb', ...expected(version)], /epoch is sealed/)
    assert.throws(() => sql('UPDATE mantis.projects SET event_cursor=event_cursor+1'), /PostgreSQL source is frozen/)
    for (const target of targets) {
      deny(['serve', '-driver', 'mongodb', '-listen', '127.0.0.1:0'], /STORAGE_FROZEN.*return/i, target)
    }

    const backup = join(work, 'sealed-mongo-derived-postgres')
    const restore = join(work, 'sealed-postgres-copy')
    run(['db-backup', '-driver', 'postgres', '-out', backup])
    const copy = {...targets[winner], MANTIS_POSTGRES_DSN: process.env.MANTIS_MONGO_RETURN_SEAL_COPY_DSN}
    call(['db-restore', '-driver', 'postgres', '-backup', backup, '-out', restore], copy)
    const copyStatus = run(['db-cutover', 'target-status'], copy)
    assert.equal(copyStatus.phase, 'copy-frozen')
    assert.deepEqual(copyStatus.return_seal, sealed.return_seal)
    assert.notEqual(copyStatus.target_id, staged.target_id)
    deny(seals[winner], /SOURCE_MISMATCH/, copy)
    deny(activate(winner), /SOURCE_MISMATCH/, copy)
    deny(activate(1-winner), /TARGET_MISMATCH/, targets[1-winner])
    const target = targets[winner]
    const mutation = {MANTIS_FIXTURE_RETURN_DB: target.MANTIS_MONGODB_DATABASE}
    fixtureAdmin('bump-fixture-mongo-activation-project', mutation)
    try {
      deny(activate(winner), /TARGET_MISMATCH.*projects/, target)
      deny(['serve', '-driver', 'mongodb', '-listen', '127.0.0.1:0'], /STORAGE_FROZEN.*return/i, target)
    } finally {
      fixtureAdmin('reset-fixture-mongo-activation-project', mutation)
    }
    const lanes = settings => JSON.parse(fixtureAdmin('inspect-fixture-mongo-activation',
      {MANTIS_FIXTURE_RETURN_DB: settings.MANTIS_MONGODB_DATABASE}))
    fixtureAdmin('fail-fixture-mongo-activation-insert')
    try {
      deny(activate(winner), /MongoDB could not complete the transaction/, target)
    } finally {
      fixtureAdmin('clear-fixture-mongo-activation-insert')
    }
    assert.deepEqual(lanes(target), {open: 0, sealed: 0, receipt: false})
    if (onlyReturnSeal && !previous) {
      execFileSync('go', ['test', '-race', '-tags=mongodb_return_integration', '-count=1',
        '-timeout=90s', '-run', '^TestMongoReturnActivationRecoversMajorityCommit$', '-v', './hub/storage/mongodb'], {
        cwd: join(root, 'mantis'),
        env: {...target, MANTIS_OWNER_TOKEN: owner, MANTIS_TEST_MONGO_RETURN_READY: JSON.stringify(readyReports[winner]),
          MANTIS_TEST_MONGO_RETURN_SEAL: JSON.stringify(sealed.return_seal)},
        stdio: 'inherit', timeout: 180_000,
      })
    }
    const operations = await Promise.all([runTransfer(activate(winner), target), runTransfer(activate(winner), target)])
    const successful = operations.find(outcome => outcome.status === 0)
    assert.ok(successful, JSON.stringify(operations))
    const active = JSON.parse(successful.stdout)
    for (const operation of operations) {
      if (operation.status === 0) assert.deepEqual(JSON.parse(operation.stdout), active)
      else assert.match(operation.stderr, /CONFLICT/)
    }
    assert.deepEqual(active.seal, sealed.return_seal)
    assert.deepEqual(active.reservation, reservations[winner])
    assert.equal(active.write_epoch, version + 1)
    const hub = await boot('audit', tenant, 'mongodb', target)
    assert.deepEqual(await api(hub, '/tasks/create', owner, taskInput), originalTask)
    if (priorCatalog) assert.deepEqual(await api(hub, '/rule-sets', owner, priorCatalogInput), priorCatalog)
    if (priorLiteral) assert.deepEqual(await api(hub, '/rules', owner, priorLiteralInput), priorLiteral)
    await verifyPostgresReturnCommands(hub, owner, project, seededCommands)
    if (sourceControl) {
      const snapshot = `/projects/${controlProject}/snapshot`
      const before = await api(hub, snapshot, owner)
      assert.equal(replayRunnerTerminal({MANTIS_FIXTURE_RETURN_DB: target.MANTIS_MONGODB_DATABASE}), terminalResponseSHA256)
      assert.deepEqual(await api(hub, '/dispatches/reconcile', owner, sourceControl.control), sourceControl.originalRetry)
      assert.deepEqual(await api(hub, '/dispatches/reconcile', owner, pgControl), pgControlReceipt)
      assert.deepEqual(await api(hub, '/dispatches/reconcile', owner, sourceCancellation), sourceCancellationReceipt)
      assert.deepEqual(await api(hub, '/dispatches/reconcile', owner, pgCancellation), pgCancellationReceipt)
      assert.equal((await api(hub, '/dispatches/reconcile', owner, {...pgControl, action: 'release'}, 409)).code, 'CONFLICT')
      assert.deepEqual(await api(hub, snapshot, owner), before)
      await verifyEmptyRunnerReplay(hub, mongoEmptyRunner)
      await verifyEmptyRunnerReplay(hub, pgEmptyRunner)
      transferPlatform.close()
      console.log('MongoDB and PostgreSQL preserved the original Runner terminal response bytes and evidence through both activated transfers')
      console.log('MongoDB and PostgreSQL replayed both settled Runner retry receipts after activated return')
      console.log('MongoDB and PostgreSQL replayed both Runner cancellation receipts after activated return')
      console.log('MongoDB and PostgreSQL replayed both empty Runner reservations through activated transfers without starting later work')
    }
    if (pgIndex) {
      const beforeIndexReplay = await api(hub, `/projects/${searchProject}/snapshot`, owner);
      assert.deepEqual(await api(hub, searchRoute, owner, fromMongo), emptyIndex);
      assert.deepEqual(await api(hub, searchRoute, owner, fromPostgres), pgIndex);
      assert.equal((await api(hub, `/projects/${searchProject}/snapshot`, owner)).event_cursor, beforeIndexReplay.event_cursor);
      console.log('MongoDB and PostgreSQL preserved both empty rebuild receipts after activated return');
    }
    if (pgDirect) {
      await verifyDirectEnrollment(hub, mongoDirect)
      await verifyDirectEnrollment(hub, pgDirect)
      console.log('MongoDB and PostgreSQL recovered both original direct enrollment credentials after activated return')
    }
    if (pgFilePin) {
      await verifyFilePins(hub, [mongoFilePin, pgFilePin])
      await verifyPrunedBackup(hub, retiredBackup)
      console.log('MongoDB and PostgreSQL replayed backups, pins and cleanup results after activated return while preserving newly eligible revisions')
      console.log('Activated MongoDB reserved the original backup request ID after PostgreSQL pruned its revision')
    }
    if (pgDeactivation) {
      await verifyDeactivation(hub, mongoDeactivation)
      await verifyDeactivation(hub, pgDeactivation)
      console.log('MongoDB and PostgreSQL preserved both Agent deactivation receipts and replacement credentials after cutover and return')
    }
    if (pgRuleEdits) {
      await verifyRuleEdits(hub, mongoRuleEdits)
      await verifyRuleEdits(hub, pgRuleEdits)
      console.log('MongoDB and PostgreSQL preserved legacy publication and pin receipts alongside rule catalog and project rule receipts')
    }
    if (pgRunnerSettings) {
      await verifyRunnerSettings(hub, originalTask, mongoRunnerSettings)
      await verifyRunnerSettings(hub, originalTask, pgRunnerSettings)
      console.log('MongoDB and PostgreSQL preserved historical Runner settings receipts without re-enabling the current disabled policy')
    }
    if (pgGraphBuilds) {
      await verifyGraphBuildReceipts(hub, mongoGraphBuilds)
      await verifyGraphBuildReceipts(hub, pgGraphBuilds)
      console.log('MongoDB and PostgreSQL preserved original graph preparation and failure receipts after the graph target advanced')
    }
    if (pgPlanControls) {
      await verifyPlanControlReceipts(hub, mongoPlanControls);
      await verifyPlanControlReceipts(hub, pgPlanControls);
      console.log('MongoDB and PostgreSQL preserved OpenSpec stage and review receipts across publication, recurring conflict and round trip');
    }
    if (nativeInvite) {
      const before = await api(hub, `/projects/${project}/snapshot`, owner)
      assert.deepEqual(await api(hub, '/projects', owner, projectInput), originalProject)
      const invitation = await api(hub, '/agents/enrollment', owner, nativeInviteInput)
      assert.ok(isDeepStrictEqual(invitation, nativeInvite), 'MongoDB changed the original PostgreSQL invitation')
      assert.equal((await api(hub, '/agents/enrollment/approval', owner, nativeInviteInput, 409)).code, 'CONFLICT')
      assert.deepEqual(await api(hub, `/projects/${project}/snapshot`, owner), before)
      console.log('PostgreSQL-to-MongoDB return preserved the original project and native direct invitation receipts')
    }
    assert.equal((await api(hub, '/tasks/create', owner, {...taskInput, title: 'Conflicting replay'}, 409)).code, 'CONFLICT')
    const newTask = await api(hub, '/tasks/create', owner, {...taskInput, request_id: 'after-activation', title: 'Write after activation'})
    assert.notEqual(newTask.id, originalTask.id)
    assert.deepEqual(run(activate(winner), target), active)
    assert.throws(() => sql('UPDATE mantis.projects SET event_cursor=event_cursor+1'), /PostgreSQL source is frozen/)

    const activatedBackup = join(work, 'activated-mongo-return-backup')
    call(['db-backup', '-driver', 'mongodb', '-out', activatedBackup, '-backup-key-file', backupKey], target)
    const restoredTarget = {...target, MANTIS_MONGODB_DATABASE: 'mantis_return_activated_copy',
      MANTIS_GRAPH_BLOB_DIR: graphStore('return-activated-copy-graphs')}
    call(['db-restore', '-driver', 'mongodb', '-backup', activatedBackup, '-backup-key-file', backupKey], restoredTarget)
    deny(activate(winner), /TARGET_MISMATCH/, restoredTarget)
    deny(['serve', '-driver', 'mongodb', '-listen', '127.0.0.1:0'], /STORAGE_FROZEN.*return/i, restoredTarget)
    assert.deepEqual(lanes(target), {open: 9, sealed: 0, receipt: true})
    assert.deepEqual(lanes(restoredTarget), {open: 0, sealed: 9, receipt: true})
    const nextFreeze = run(['db-mongo-freeze', '-tenant', tenant, '-action', 'begin', '-operation', 'next-mongo-transfer',
      '-epoch', String(active.write_epoch)], target)
    const nextBackup = join(work, 'next-mongo-transfer-backup')
    call(['db-backup', '-driver', 'mongodb', '-out', nextBackup, '-backup-key-file', backupKey], target)
    const nextArchive = run(['db-mongo-inspect', '-tenant', tenant, '-backup', nextBackup, '-backup-key-file', backupKey, '-verify-live-source'], target)
    assert.equal(nextArchive.write_freeze.epoch, nextFreeze.epoch)
    const publishedPlanTasks = [mongoPlanControls, pgPlanControls].filter(Boolean).length
    const runnerTasks = (sourceControl ? 4 : 0) + (laterRunnerTask ? 1 : 0)
    assert.equal(nextArchive.tasks, 5 + publishedPlanTasks + runnerTasks)
    assert.deepEqual(nextArchive.deferred ?? {}, {})
    run(['db-mongo-freeze', '-tenant', tenant, '-action', 'cancel', '-operation', 'next-mongo-transfer',
      '-epoch', String(nextFreeze.epoch)], target)
    console.log('MongoDB return activation verified the sealed destination, concurrent retry, original task replay and fenced restore',
      JSON.stringify({write_epoch: active.write_epoch, open_lanes: 9, restored_fenced_lanes: 9, original_create_replayed: true, receipt_rollback_verified: true, next_archive_verified: true,
        source_digest_preserved: Boolean(previous), target_digest_preserved: Boolean(previous)}))
    console.log('PostgreSQL MongoDB return seal verified one original destination, rollback, exact replay and fenced restore',
      JSON.stringify({competing_targets: 2, sealed: 1, source_schema: run(['db-status', '-driver', 'postgres']).version, preserved_pre_upgrade_digest: Boolean(previous),
        target_sha256: sealed.return_seal.target_sha256}))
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

fixture: try {
  const relayTestBinary = join(work, 'mongo-notification-relay.test')
  const relayCoverageProfile = process.env.MANTIS_HUB_RELAY_COVERAGE_PROFILE
  if (onlyNotificationRelay) {
    // A cold race build must not consume the live failover test's timeout.
    console.log('Compiling MongoDB notification relay race test before starting the fixture')
    const coverage = relayCoverageProfile ? ['-covermode=atomic', '-coverpkg=agentflow/internal/...'] : []
    execFileSync('go', ['test', '-p', '1', '-race', '-c', ...coverage, '-o', relayTestBinary, './internal/httpapi'], {
      cwd: root, timeout: 480_000, stdio: 'inherit',
    })
  }
  const mongoInit = join(work, 'mongo-fixture-admin')
  execFileSync('go', ['build', '-o', mongoInit, fileURLToPath(new URL('./mongodb-fixture-admin.go', import.meta.url))], {
    cwd: join(root, 'mantis'), stdio: 'inherit',
  })
  const ca = work + '/ca.pem'
  const ext = work + '/server.cnf'
  function openssl(args) { execFileSync('openssl', args, {stdio: 'ignore'}) }
  openssl(['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', work + '/ca.key', '-out', ca, '-days', '1', '-subj', '/CN=Mantis Test CA'])
  function memberCertificate(name, privateHost) {
    const addresses = ['127.0.0.1', ...(privateHost ? [privateHost] : [])]
    writeFileSync(ext, `subjectAltName=${addresses.map(address => 'IP:' + address).join(',')}\nextendedKeyUsage=serverAuth,clientAuth\n`)
    const [key, cert, csr, leaf] = ['key', 'crt', 'csr', 'pem'].map(ext => join(work, name + '.' + ext))
    openssl(['req', '-new', '-newkey', 'rsa:2048', '-nodes', '-keyout', key, '-out', csr, '-subj', '/O=Mantis Fixture/CN=' + name])
    openssl(['x509', '-req', '-in', csr, '-CA', ca, '-CAkey', work + '/ca.key', '-CAcreateserial', '-days', '1', '-out', cert, '-extfile', ext])
    writeFileSync(leaf, Buffer.concat([readFileSync(cert), readFileSync(key)]), {mode: 0o600})
    return leaf
  }
  const certificates = onlyAuthQuorum ? [0, 1, 2].map(id => memberCertificate('mantis-member-' + (id + 1), privateHosts[id])) :
    [memberCertificate('mantis-fixture')]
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
  const ports = privateHosts.map(() => privatePort)
  while (ports.length < 3) {
    let port
    do { port = await freePort() } while (ports.includes(port))
    ports.push(port)
  }
  const addresses = ports.map((port, id) => `${privateHosts[id] ?? '127.0.0.1'}:${port}`)
  if (sshTargets.length) {
    sshMembers = createSSHMembers(sshTargets, sshOptions)
    sshMembers.prepare(ports, embedded, ca, certificates)
  }
  const owner = randomBytes(32).toString('hex')
  const mongoGraphDirectory = join(work, 'mongo-graphs')
  mkdirSync(mongoGraphDirectory, {mode: 0o700})
  const env = {
    ...Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.startsWith('MANTIS_'))),
    MANTIS_MONGODB_URI: plainURI + addresses.join(',') + '/?replicaSet=mantis-native&tls=true&tlsCAFile=' + encodeURIComponent(ca),
    MANTIS_FIXTURE_CA: ca,
    ...(privateHosts.length ? {MANTIS_FIXTURE_MONGO_PRIVATE_ENDPOINTS: addresses.join(',')} : {}),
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
  async function boot(mode, tenant = env.MANTIS_TENANT_ID, driver = 'mongodb', baseEnv = env, hubBinary = binary) {
    const args = ['serve', '-driver', driver, '-listen', '127.0.0.1:0', '-print-address', '-parent-stdin']
    if (capacityReport) args.push('-web-dir', resolve(capacityWeb))
    const { child, exit } = start(hubBinary, args, {
      env: { ...baseEnv, MANTIS_TENANT_ID: tenant, MANTIS_MONGODB_SCHEMA_MODE: mode, MANTIS_POSTGRES_SCHEMA_MODE: mode,
        ...(capacityReport ? { MANTIS_HUB_LEASE_WRITE_TIMING: "1", MANTIS_HUB_MONGO_BACKOFF_TIMING: "1" } : {}) },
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
  const trustedCA = readFileSync(ca)
  function canConnectWithTLS(port, id) {
    return new Promise(resolve => {
      const socket = connectTLS({port, host: privateHosts[id] ?? '127.0.0.1', ca: trustedCA, rejectUnauthorized: true})
      socket.setTimeout(500, () => { socket.destroy(); resolve(false) })
      socket.once('error', () => resolve(false))
      socket.once('secureConnect', () => { socket.end(); resolve(true) })
    })
  }
  function startMember(id, mongod = embedded) {
    const member = join(work, 'member-' + id)
    mkdirSync(member, { mode: 0o700, recursive: true })
    const certificate = certificates[onlyAuthQuorum ? id : 0]
    const bind = privateHosts.length ? '127.0.0.1,' + privateHosts[id] : '127.0.0.1'
    const args = ['--dbpath', member, '--bind_ip', bind, '--port', String(ports[id]),
      '--replSet', 'mantis-native', '--wiredTigerCacheSizeGB', '0.25',
      '--setParameter', 'enableTestCommands=1', '--logpath', member + '/mongod.log', '--tlsMode', 'requireTLS',
      ...(journalOverride === undefined ? [] : ['--journalCommitInterval', journalOverride]),
      '--tlsCertificateKeyFile', certificate, '--tlsCAFile', ca, '--tlsAllowConnectionsWithoutCertificates',
      ...(onlyAuthQuorum ? ['--clusterAuthMode', 'x509'] : [])]
    if (sshMembers && id !== 0) return sshMembers.start(id, args, {member, ca, certificate}, start)
    const process = start(mongod, args, { stdio: 'ignore' })
    return {...process, signal: name => process.child.kill(name)}
  }
  const members = ports.map((_, id) => startMember(id, mixedLegacyMongo ? resolve(mixedLegacyMongo) : embedded))
  let ready = false
  for (let attempt = 0; attempt < 50; attempt++) {
    if ((await Promise.all(ports.map(canConnectWithTLS))).every(Boolean)) {
      ready = true
      break
    }
    await delay(200)
  }
  assert.ok(ready, 'native MongoDB did not complete a verified TLS handshake on the fixture endpoints')
  const anonymousURI = env.MANTIS_MONGODB_URI
  const execProbe = uri => spawnSync(binary, ['db-probe', '-driver', 'mongodb'], {
    env: {...env, MANTIS_MONGODB_URI: uri}, encoding: 'utf8', timeout: 15_000,
  })
  const authenticationRejections = []
  const monitorEnv = onlyAuthQuorum && capacityReport ? {MANTIS_FIXTURE_MONITOR_PASSWORD: randomBytes(24).toString('hex')} : {}
  let migrationEnv, migrationAdminEnv
  if (onlyAuthQuorum) {
    const passwords = {
      MANTIS_FIXTURE_ADMIN_PASSWORD: randomBytes(24).toString('hex'),
      MANTIS_FIXTURE_MIGRATION_PASSWORD: randomBytes(24).toString('hex'),
      MANTIS_FIXTURE_RUNTIME_PASSWORD: randomBytes(24).toString('hex'),
      ...(privateMigration ? {MANTIS_FIXTURE_ROUNDTRIP_PASSWORD: randomBytes(24).toString('hex')} : {}),
    }
    console.log(execFileSync(mongoInit, ['configure', ...addresses], {encoding: 'utf8', env: {...env, ...passwords, ...monitorEnv}}).trim())
    const credentialURI = (user, password, database = env.MANTIS_MONGODB_DATABASE) => anonymousURI.replace(plainURI, `${plainURI}${user}:${password}@`) +
      '&authSource=' + database + '&authMechanism=SCRAM-SHA-256&serverSelectionTimeoutMS=3000'
    env.MANTIS_MONGODB_URI = credentialURI('fixture-runtime', passwords.MANTIS_FIXTURE_RUNTIME_PASSWORD)
    if (privateMigration) {
      migrationEnv = {...env, MANTIS_MONGODB_URI: credentialURI('fixture-roundtrip', passwords.MANTIS_FIXTURE_ROUNDTRIP_PASSWORD, 'admin')}
      migrationAdminEnv = {...migrationEnv, MANTIS_FIXTURE_ADMIN_PASSWORD: passwords.MANTIS_FIXTURE_ADMIN_PASSWORD}
    }
    execFileSync(binary, ['init', '-driver', 'mongodb'], {
      env: {...env, MANTIS_MONGODB_URI: credentialURI('fixture-migration', passwords.MANTIS_FIXTURE_MIGRATION_PASSWORD)},
      stdio: 'inherit', timeout: 60_000,
    })
    authenticationRejections.push(['no runtime credential', anonymousURI], ['wrong SCRAM password', credentialURI('fixture-runtime', 'wrong-password')],
      ['wrong certificate name', env.MANTIS_MONGODB_URI.replace(addresses.join(','), 'localhost:' + ports[0])])
    execFileSync(mongoInit, ['members-ready', ...addresses], {encoding: 'utf8', env, timeout: 50_000})
  } else {
    console.log(execFileSync(mongoInit, ['configure', ...addresses], {encoding: 'utf8', env}).trim())
  }
  const fixtureAdmin = (action, overrides = {}) =>
    execFileSync(mongoInit, [action, ...addresses], {env: {...env, ...overrides}, encoding: 'utf8', timeout: mixedLegacyMongo ? 50_000 : 15_000})
  let upgradedMember
  let mixedEvidence
  if (mixedLegacyMongo) {
    fixtureAdmin('members-ready')
    const initialPrimary = fixtureAdmin('primary').trim()
    const origin = JSON.parse(fixtureAdmin('mixed-primary-status'))
    assert.match(origin.version, /^7\.0\./)
    assert.equal(origin.feature_compatibility, '7.0')
    const id = addresses.findIndex(address => address !== initialPrimary)
    assert.ok(members[id].child.kill('SIGTERM'))
    assert.equal((await members[id].exit).code, 0)
    members[id] = startMember(id)
    fixtureAdmin('members-ready')
    upgradedMember = addresses[id]
    fixtureAdmin('prefer-upgraded-member', {MANTIS_FIXTURE_UPGRADED_MEMBER: upgradedMember})
    assert.equal(fixtureAdmin('primary').trim(), upgradedMember)
    const upgraded = JSON.parse(fixtureAdmin('mixed-primary-status'))
    assert.match(upgraded.version, /^8\.0\./)
    assert.equal(upgraded.feature_compatibility, '7.0')
    mixedEvidence = {origin, upgraded}
  }
  console.log('Fixture directory', work)
  const probe = JSON.parse(execFileSync(binary, ['db-probe', '-driver', 'mongodb'], {env, encoding: 'utf8'}))
  assert.equal(probe.tls_verified, true)
  assert.equal(probe.snapshot_read, true)
  assert.equal(probe.reported_data_members, 3)
  assert.equal(probe.reported_arbiters, 0)
  console.log(probe)
  const withoutCA = env.MANTIS_MONGODB_URI.replace(/&tlsCAFile=[^&]+/, '')
  const rejectedProbes = []
  for (const [label, uri] of [
    ...authenticationRejections,
    ['plaintext', withoutCA.replace('&tls=true', '')],
    ['untrusted-CA', withoutCA],
    ['skip-verification', env.MANTIS_MONGODB_URI + '&tlsInsecure=true'],
  ]) {
    const result = execProbe(uri)
    assert.equal(result.status, 1, label + ' must be rejected by the probe')
    rejectedProbes.push(label)
    console.log('Rejected:', label)
  }
  if (!onlyChecklist && !onlyReturnSeal && !onlyAuthQuorum && !onlyNotificationRelay && !mixedLegacyMongo && !capacityReport) {
    execFileSync('go', ['test', '-tags=mongodb_integration', '-count=1', '-timeout=2m', '-run', '^TestMongoLiveReconciliation$', '-v',
      './hub/storage/mongodb'], {
      cwd: join(root, 'mantis'),
      env: {...env, MANTIS_MONGODB_TEST_URI: env.MANTIS_MONGODB_URI},
      timeout: 150_000,
      stdio: 'inherit',
    })
  }
  const first = await boot(onlyAuthQuorum ? 'audit' : 'auto')
  const second = await boot('audit')
  const fetchRead = (url, route, timeout = 10_000) => fetch(url + '/api/hub/v1' + route, {
    headers: { Authorization: 'Bearer ' + owner },
    signal: AbortSignal.timeout(timeout),
  })
  const read = async (url, route) => {
    const response = await fetchRead(url, route)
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
  let mixedClaim
  if (mixedLegacyMongo) {
    assert.equal(probe.max_wire_version, 25)
    mixedClaim = await prepareMixedMongoClaims(first, second, owner, fixtureAdmin, mixedEvidence)
  }
  const probeJournal = stopped => {
    const measured = JSON.parse(execFileSync(mongoInit, ['capacity-journal-settings', ...addresses], {
      encoding: 'utf8', env: {...env, ...monitorEnv, MANTIS_FIXTURE_OLD_PRIMARY: stopped}, timeout: 10_000,
    }))
    assert.deepEqual(measured.member_intervals_ms,
      addresses.map(address => address === stopped ? null : Number(journalOverride ?? 100)))
    assert.equal(measured.majority_journal_default, true)
    return measured
  }
  const journalBefore = capacityReport ? probeJournal('') : undefined
  const oldPrimary = execFileSync(mongoInit, ['primary', ...addresses], {encoding: 'utf8', env}).trim()
  if (mixedLegacyMongo) assert.equal(oldPrimary, upgradedMember)
  const id = addresses.indexOf(oldPrimary)
  assert.notEqual(id, -1)
  if (sshMembers) assert.equal(id, 0, 'Initial primary must be on the local host')
  assert.ok(members[id].child.kill('SIGKILL'))
  const {signal: termination} = await members[id].exit
  assert.equal(termination, 'SIGKILL')
  const newPrimary = execFileSync(mongoInit, ['after-loss', ...addresses], {
    encoding: 'utf8', env: {...env, MANTIS_FIXTURE_OLD_PRIMARY: oldPrimary}
  }).trim()
  assert.ok(addresses.includes(newPrimary) && newPrimary !== oldPrimary)
  const mongoFault = {stopped_primary: id, replacement_primary: addresses.indexOf(newPrimary), termination,
    ...(sshMembers ? sshMembers.placement() : {})}
  console.log('Abrupt primary loss and re-election verified:', oldPrimary, '→', newPrimary)
  if (mixedClaim) await mixedClaim()
  const journal = capacityReport ? {before_primary_loss: journalBefore, after_election: probeJournal(oldPrimary)} : undefined
  const runCapacity = (finalProbe, contract) => {
    if (contract) journal.after_quorum_recovery = probeJournal('')
    const result = spawnSync(process.execPath, ['e2e/mantis/hub-capacity.mjs', '--mongodb', binary, resolve(capacityWeb), resolve(capacityReport)], {
      cwd: root,
      env: {...env, ...monitorEnv, MANTIS_CAPACITY_MONGO_OWNER: owner,
        MANTIS_CAPACITY_MONGO_FIXTURE: JSON.stringify({endpoints: [first, second], probe: finalProbe, fault: mongoFault, journal, contract, admin: mongoInit, addresses})},
      timeout: 240_000,
      stdio: 'inherit',
    })
    if (result.error) throw result.error
    assert.ok(existsSync(capacityReport), 'MongoDB capacity fixture stopped before collecting its report')
    passed = true
    process.exitCode = result.status ?? 1
  }
  if (capacityReport && !onlyAuthQuorum) {
    const finalProbe = JSON.parse(execProbe(env.MANTIS_MONGODB_URI).stdout)
    assert.deepEqual(finalProbe, probe)
    runCapacity(finalProbe)
    break fixture
  }
  for (const endpoint of [first, second]) {
    assert.ok((await read(endpoint, '/projects')).some(project => project.id === 'before-primary-change'))
  }
  if (onlyNotificationRelay) {
    console.log('Running MongoDB notification relay race test after primary change')
    const output = relayCoverageProfile ? ['-test.v=test2json', '-test.coverprofile=' + resolve(relayCoverageProfile)] : ['-test.v']
    execFileSync(relayTestBinary, ['-test.count=1', '-test.timeout=4m',
      '-test.run=^TestHubNotificationRelay_MongoDBAfterFailover$', ...output], {
      cwd: join(root, 'internal/httpapi'),
      env: {...env, MANTIS_TEST_HUB_BINARY: binary, MANTIS_TEST_HUB_RELAY_MONGODB_URI: env.MANTIS_MONGODB_URI,
        MANTIS_TEST_HUB_RELAY_MYSQL_DSN: process.env.MANTIS_TEST_HUB_RELAY_MYSQL_DSN ?? ''},
      timeout: 260_000,
      stdio: 'inherit',
    })
    passed = true
    break fixture
  }
  if (onlyAuthQuorum) {
    const write = (endpoint, id, deadline = 10_000, requestId) => fetch(endpoint + '/api/hub/v1/projects', {
      method: 'POST', headers: {Authorization: 'Bearer ' + owner, 'Content-Type': 'application/json'},
      body: JSON.stringify({id, request_id: requestId}), signal: AbortSignal.timeout(deadline),
    })
    assert.equal((await write(second, 'after-primary-change')).status, 200)
    assert.ok((await read(first, '/projects')).some(project => project.id === 'after-primary-change'))
    const pausedMember = addresses.findIndex(address => address !== oldPrimary && address !== newPrimary)
    const held = members[pausedMember]
    const rejectedProject = 'rejected-without-majority'
    const requestId = 'create-during-quorum-loss'
    let rejection
    assert.ok(held.signal('SIGSTOP'))
    try {
      execFileSync(mongoInit, ['minority', ...addresses], {
        env: {...env, MANTIS_FIXTURE_SURVIVING_MEMBER: newPrimary}, encoding: 'utf8', timeout: 50_000,
      })
      const probeExit = execProbe(env.MANTIS_MONGODB_URI).status
      assert.equal(probeExit, 1, 'the read-only primary probe must fail without a majority')
      const disputedAt = performance.now()
      const denied = await write(first, rejectedProject, 8_000, requestId)
      const rejectedElapsed = Math.round(performance.now() - disputedAt)
      assert.equal(denied.status, 503, 'the Hub must report database unavailability before the client deadline')
      const {code} = await denied.json()
      assert.equal(code, 'STORAGE_UNAVAILABLE')
      rejection = {paused_member: pausedMember, rejected_probe_exit: probeExit, rejected_http_status: denied.status,
        rejected_code: code, rejected_elapsed_ms: rejectedElapsed}
      console.log('MongoDB without a majority returned HTTP 503 STORAGE_UNAVAILABLE in', rejectedElapsed, 'ms')
    } finally {
      held.signal('SIGCONT')
    }
    startMember(id)
    execFileSync(mongoInit, ['members-ready', ...addresses], {env, encoding: 'utf8', timeout: 50_000})
    // A fresh member probe can see the election before the running Hub clients do.
    // Keep both Hubs running and measure the delay until both serve reads again.
    const recoveryStarted = performance.now()
    const recoveryDeadline = recoveryStarted + 15_000
    const recoveredReads = await Promise.all([first, second].map(async (endpoint, index) => {
      let unavailableResponses = 0
      while (performance.now() < recoveryDeadline) {
        const remaining = Math.ceil(recoveryDeadline - performance.now())
        const response = await fetchRead(endpoint, '/projects', Math.max(1, remaining))
        if (response.status === 200) {
          const projects = await response.json()
          return {projects, unavailable_responses: unavailableResponses, recovery_ms: Math.round(performance.now() - recoveryStarted)}
        }
        assert.equal(response.status, 503, `Hub ${index + 1} returned an unexpected status during quorum recovery`)
        assert.equal((await response.json()).code, 'STORAGE_UNAVAILABLE')
        unavailableResponses++
        await new Promise(resolve => setTimeout(resolve, 200))
      }
      assert.fail(`Hub ${index + 1} did not recover reads within 15 seconds of reaching replica-set readiness`)
    }))
    let rejectedProjectCount = 0
    for (const {projects} of recoveredReads) {
      const ids = projects.map(project => project.id)
      assert.ok(ids.includes('before-primary-change') && ids.includes('after-primary-change'))
      rejectedProjectCount += ids.filter(id => id === rejectedProject).length
    }
    const hubReadRecovery = recoveredReads.map(({unavailable_responses, recovery_ms}, hub) => ({hub, unavailable_responses, recovery_ms}))
    console.log('Running Hubs recovered reads after MongoDB quorum returned:', JSON.stringify(hubReadRecovery))
    assert.equal(rejectedProjectCount, 0)
    const inspectReplicas = count => JSON.parse(execFileSync(mongoInit, ['project-replication', ...addresses], {
      env: {...env, MANTIS_FIXTURE_PROJECT: rejectedProject, MANTIS_FIXTURE_PROJECT_REQUEST: requestId,
        MANTIS_FIXTURE_PROJECT_COUNT: String(count)},
      encoding: 'utf8', timeout: 50_000,
    }))
    const beforeRetry = inspectReplicas(0)
    const applied = await write(second, rejectedProject, 8_000, requestId)
    assert.equal(applied.status, 200)
    const replay = await write(first, rejectedProject, 8_000, requestId)
    assert.equal(replay.status, 200)
    assert.deepEqual(await replay.json(), await applied.json())
    const recoveredProjectCount = (await read(first, '/projects')).filter(project => project.id === rejectedProject).length
    assert.equal(recoveredProjectCount, 1)
    const afterReplay = inspectReplicas(1)
    mongoFault.quorum = {...rejection, hub_read_recovery: hubReadRecovery, rejected_probes: rejectedProbes, rejected_project_count: rejectedProjectCount,
      recovered_http_status: applied.status, replay_http_status: replay.status, recovered_project_count: recoveredProjectCount,
      member_replication: {before_retry: beforeRetry, after_replay: afterReplay}}
    console.log('The original keyed project write succeeded exactly once after quorum recovery')
    console.log('Each restored MongoDB data member confirmed exactly one project, receipt and creation event:', JSON.stringify(afterReplay.members))
    console.log('MongoDB restored three authenticated members and both original Hub processes recovered without a partial minority write')
  }
  if (!onlyReturnSeal && !onlyReconciliation && !onlyAuthQuorum && !mixedLegacyMongo) {
    const checklistEnv = {...env, MANTIS_MONGODB_DATABASE: 'mantis_checklist_fixture'}
    const checklistWriter = await boot('auto', 'mongo-checklist', 'mongodb', checklistEnv)
    const checklistPeer = await boot('audit', 'mongo-checklist', 'mongodb', checklistEnv)
    await verifyMongoChecklist(checklistWriter, checklistPeer, binary, work, checklistEnv, owner,
      action => fixtureAdmin(action, {MANTIS_MONGODB_DATABASE: checklistEnv.MANTIS_MONGODB_DATABASE}))
  }
  if (!onlyAuthQuorum && process.env.MANTIS_MONGODB_VERIFY_REAL_RUNNER === '1') {
    execFileSync('go', ['test', '-p', '1', '-count=1', '-timeout', '6m', '-run', '^TestMantisMongoDBDispatch$', '-v', './internal/runner'], {
      cwd: root,
      env: {...env, GIN_MODE: 'release', MANTIS_HUB_BIN: binary, MANTIS_MONGODB_DATABASE: 'mantis_runner_fixture',
        MANTIS_MONGODB_VERIFY_REAL_RUNNER: '1'},
      timeout: 390_000,
      stdio: 'inherit',
    })
  }
  if (privateMigration) {
    const bootMigration = (mode, tenant, driver, baseEnv = migrationEnv, hubBinary) => boot(mode, tenant, driver, baseEnv, hubBinary)
    const migrationAdmin = (action, overrides) => fixtureAdmin(action, {...migrationAdminEnv, ...overrides})
    await verifyMongoWriteFreeze(first, second, bootMigration, migrationEnv, owner, migrationAdmin)
    console.log('Direct private three-host MongoDB completed the PostgreSQL round trip')
  } else if (!onlyChecklist && !onlyReconciliation && !onlyAuthQuorum && !mixedLegacyMongo) {
    await verifyMongoWriteFreeze(first, second, boot, env, owner, fixtureAdmin)
  }
  const finalProbe = JSON.parse(execProbe(env.MANTIS_MONGODB_URI).stdout)
  assert.deepEqual(finalProbe, mixedLegacyMongo ? {...probe, max_wire_version: 21} : probe)
  const contractReport = join(work, 'storage-contract.json')
  execFileSync(process.execPath, ['e2e/mantis/storage-contract.mjs', '--endpoints', first, second], {
    env: {
      ...env,
      MANTIS_CONTRACT_OWNER_TOKEN: owner,
      MANTIS_CONTRACT_ENGINE: 'mongodb',
      MANTIS_CONTRACT_TOPOLOGY: privateHosts.length ? 'mongodb-three-member-3-host-private-x509-scram-after-quorum-recovery' :
        mixedLegacyMongo ? 'mongodb-three-member-loopback-tls-mixed-v8-to-v7' :
        sshMembers ? `mongodb-three-member-${sshTargets.length + 1}-host-ssh-x509-scram-after-quorum-recovery` :
        onlyAuthQuorum ? 'mongodb-three-member-loopback-x509-scram-after-quorum-recovery' : 'mongodb-three-member-loopback-tls-after-loss',
      MANTIS_CONTRACT_BINARY_SHA256: createHash('sha256').update(readFileSync(binary)).digest('hex'),
      MANTIS_CONTRACT_REPORT: contractReport,
    },
    cwd: root,
    timeout: 150_000,
    stdio: 'inherit',
  })
  if (contractOutput || capacityReport) {
    const report = JSON.parse(readFileSync(contractReport, 'utf8'))
    report.storage_topology = finalProbe
    report.mongodb_fault = mongoFault
    if (mixedEvidence) report.mongodb_mixed_version = mixedEvidence
    if (contractOutput) {
      writeFileSync(resolve(contractOutput), JSON.stringify(report, null, 2) + '\n', {flag: 'wx', mode: 0o600})
    }
    if (capacityReport) runCapacity(finalProbe, report)
  }
  if (!onlyReturnSeal && !onlyChecklist && !onlyReconciliation && !onlyAuthQuorum && !mixedLegacyMongo) {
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
  }
  passed = true
} catch (error) {
  console.error('Test fixture logs retained at', work)
  throw error
} finally {
  try {
    for (const {child, exit} of childProcesses) {
      if (child.stdin) child.stdin.end()
      else child.kill('SIGTERM')
      if (!await Promise.race([exit, delay(3_000, false, {ref: false})])) {
        child.kill('SIGKILL')
        await exit
      }
    }
    runnerPlatform?.close()
  } finally {
    sshMembers?.close()
  }
  if (passed) rmSync(work, { recursive: true, force: true })
}
