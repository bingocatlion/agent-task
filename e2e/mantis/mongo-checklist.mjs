// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict'
import { execFileSync, spawn } from 'node:child_process'
import { createHash } from 'node:crypto'
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { createServer } from 'node:http'
import { dirname, join } from 'node:path'

export async function verifyMongoChecklist(first, second, binary, work, env, owner, admin) {
  const project = 'mongo-checklist'
  const change = 'indexed-queue'
  const remote = 'https://fixture.invalid/mantis/checklist.git'
  const checkout = join(work, 'mongo-checklist')
  const path = join(checkout, 'openspec', 'changes', change, 'tasks.md')
  const checklist = '## 1. Verify MongoDB\r\n- [ ] 1.1 Approve first\r\n- [ ] 1.2 Wait for the first approval\r\n'
  const expected = checklist.replace('[ ] 1.1', '[x] 1.1')
  mkdirSync(dirname(path), {recursive: true, mode: 0o700})
  writeFileSync(path, checklist)
  execFileSync('git', ['init', '-q', '--template=', checkout], {env})
  execFileSync('git', ['-C', checkout, 'remote', 'add', 'origin', remote], {env})

  const api = async (endpoint, route, token, input, status = 200) => {
    const response = await fetch(endpoint + '/api/hub/v1' + route, {
      method: input === undefined ? 'GET' : 'POST',
      headers: {Authorization: 'Bearer ' + token, Connection: 'close', 'Content-Type': 'application/json'},
      body: input === undefined ? undefined : JSON.stringify(input),
      signal: AbortSignal.timeout(10_000),
    })
    const result = await response.json()
    assert.equal(response.status, status, route + ': ' + (result?.code ?? ''))
    return result
  }
  const cli = (endpoint, ...args) => JSON.parse(execFileSync(binary, [
    ...args, '-project', project, '-url', endpoint,
  ], {env: {...env, MANTIS_TOKEN: owner}, encoding: 'utf8', timeout: 30_000}))

  await api(first, '/projects', owner, {id: project, deps_unblock_on: 'done'})
  const binding = cli(first, 'link-repo', '-remote', remote)
  const imported = cli(first, 'import', '-repository', binding.id, '-change', change, '-file', path, '-sequential')
  assert.deepEqual(imported.map(task => task.spec_key), ['1.1', '1.2'])

  const seed = async (scope, count, humanOnly) => {
    const batch = await api(first, '/tasks/create-batch', owner, {
      project: scope, request_id: 'noise-batch',
      tasks: Array.from({length: count}, (_, index) => ({
        ref: 'noise-' + index, title: 'Excluded candidate ' + index, human_only: humanOnly,
      })),
    })
    assert.equal(batch.tasks.length, count)
  }
  await seed(project, 80, true)
  const otherProject = 'mongo-checklist-other'
  await api(first, '/projects', owner, {id: otherProject, deps_unblock_on: 'done'})
  await seed(otherProject, 50, false)
  const worker = await api(first, '/agents', owner, {project, name: 'Checklist author', scope: 'write'})
  const peer = await api(second, '/agents', owner, {project, name: 'Checklist peer', scope: 'write'})
  const claim = (endpoint, agent, id) => api(endpoint, '/tasks/next', agent.token, {project, request_id: id})
  let explain
  let held
  admin('start-claim-profile')
  try {
    held = await claim(first, worker, 'claim-first')
    assert.equal(held.id, imported[0].id)
    assert.equal(await claim(second, peer, 'blocked-by-dependency'), null)
    explain = JSON.parse(admin('explain-profiled-claim'))
  } finally {
    admin('stop-claim-profile')
  }
  assert.ok(explain.indexes.includes('task_candidate_filter'), JSON.stringify(explain))
  assert.ok(!explain.collection_scan && explain.documents_examined > 0 && explain.documents_examined <= 3, JSON.stringify(explain))
  const submitted = await api(first, '/tasks/handoff', worker.token, {
    project, task_id: held.id, claim_token: held.claim_token, lease_generation: held.lease_generation,
    to_status: 'review', note: 'Ready for independent approval', request_id: 'submit-first',
  })
  assert.equal(await claim(second, peer, 'blocked-during-review'), null)
  const approved = cli(second, 'review', '-id', held.id, '-verdict', 'approve',
    '-expected-submission-revision', String(submitted.task.submission_revision), '-review-request-id', 'approve-first')
  assert.equal(approved.status, 'done')
  const pendingRoute = `/projects/${project}/changes/${change}/pending`
  const pending = await api(first, pendingRoute, owner)
  assert.equal(pending.length, 1)
  assert.equal(pending[0].source.repository_id, binding.id)

  const snapshotRoute = `/projects/${project}/snapshot`
  const readCursor = async () => (await api(first, snapshotRoute, owner)).event_cursor
  const confirmation = await syncWithLostConfirmation(second, binary, project, change, path, env, owner, readCursor)
  assert.deepEqual(confirmation.result, {written: 1, acknowledged: 1})
  assert.equal(confirmation.attempts, 2)
  assert.equal(confirmation.receipt.file_sha256, createHash('sha256').update(expected).digest('hex'))
  const receiptRoute = `/projects/${project}/changes/${change}/writeback-receipts/`
  const recorded = await api(first, receiptRoute + confirmation.receipt.confirmation_id, owner)
  assert.equal(recorded.confirmation_id, confirmation.receipt.confirmation_id)
  assert.equal(recorded.file_sha256, confirmation.receipt.file_sha256)
  assert.equal(recorded.outcome, 'confirmed')
  assert.deepEqual(recorded.tasks, pending)
  assert.equal((await api(first, receiptRoute + confirmation.receipt.confirmation_id, worker.token, undefined, 403)).code, 'FORBIDDEN')
  assert.equal((await api(first, receiptRoute + 'unknown-confirmation', owner, undefined, 404)).code, 'NOT_FOUND')
  assert.equal(readFileSync(path, 'utf8'), expected)
  assert.deepEqual(await api(first, pendingRoute, owner), [])
  const snapshot = await api(first, snapshotRoute, owner)
  assert.equal(snapshot.tasks.find(task => task.id === held.id).spec_sync_status, 'synced')
  assert.deepEqual(cli(first, 'sync', '-change', change, '-file', path), {written: 0, acknowledged: 0})
  assert.equal((await api(second, snapshotRoute, owner)).event_cursor, snapshot.event_cursor)
  const winners = (await Promise.all([claim(first, worker, 'race-worker'), claim(second, peer, 'race-peer')])).filter(Boolean)
  assert.deepEqual(winners.map(winner => winner.id), [imported[1].id])
  console.log('MongoDB indexed checklist verified', JSON.stringify({
    queue_plan: explain, excluded_tasks: 130, acknowledgement_attempts: confirmation.attempts,
    written_checkboxes: confirmation.result.written, dependent_claim_winners: winners.length, event_cursor: snapshot.event_cursor,
  }))
}

async function syncWithLostConfirmation(backend, binary, project, change, path, env, owner, readCursor) {
  let attempts = 0
  let originalBody
  let originalReceipt
  let originalCursor
  let failure
  const proxy = createServer(async (request, response) => {
    try {
      const chunks = []
      for await (const chunk of request) chunks.push(chunk)
      const body = Buffer.concat(chunks)
      const isConfirmation = request.method === 'POST' && request.url === '/api/hub/v1/openspec/ack'
      const reply = await fetch(backend + request.url, {
        method: request.method,
        headers: {Authorization: request.headers.authorization, 'Content-Type': 'application/json', Connection: 'close'},
        ...(body.length > 0 && {body}),
        signal: AbortSignal.timeout(10_000),
      })
      const data = await reply.text()
      if (isConfirmation) {
        assert.equal(reply.status, 200)
        const receipt = JSON.parse(data)
        attempts++
        if (attempts === 1) {
          originalBody = body
          originalReceipt = receipt
          originalCursor = await readCursor()
          request.socket.destroy()
          return
        }
        assert.ok(body.equals(originalBody), 'CLI changed the confirmation request when retrying')
        assert.deepEqual(receipt, originalReceipt)
        assert.equal(await readCursor(), originalCursor)
      }
      response.writeHead(reply.status, {'Content-Type': 'application/json'})
      response.end(data)
    } catch (error) {
      failure = error
      response.writeHead(502)
      response.end()
    }
  })
  await new Promise((resolve, reject) => {
    proxy.once('error', reject)
    proxy.listen(0, '127.0.0.1', resolve)
  })
  try {
    const result = await new Promise((resolve, reject) => {
      const child = spawn(binary, ['sync', '-project', project, '-change', change, '-file', path,
        '-url', 'http://127.0.0.1:' + proxy.address().port], {
        env: {...env, MANTIS_TOKEN: owner}, stdio: ['ignore', 'pipe', 'pipe'], timeout: 30_000,
      })
      let stdout = ''
      let stderr = ''
      child.stdout.on('data', chunk => { stdout += chunk })
      child.stderr.on('data', chunk => { stderr += chunk })
      child.once('error', reject)
      child.once('close', code => {
        if (failure) reject(failure)
        else if (code !== 0) reject(new Error('Checklist synchronization failed: ' + stderr))
        else resolve(stdout)
      })
    })
    return {result: JSON.parse(result), attempts, receipt: originalReceipt}
  } finally {
    await new Promise(resolve => proxy.close(resolve))
  }
}
