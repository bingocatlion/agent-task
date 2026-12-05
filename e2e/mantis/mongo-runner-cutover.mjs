// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict'
import {once} from 'node:events'
import {createServer} from 'node:http'
import {setTimeout as delay} from 'node:timers/promises'

export async function startRunnerCutoverPlatform() {
  const runs = new Map()
  let starts = 0
  const server = createServer(async (req, res) => {
    const respond = (status, body) => res.writeHead(status, {'Content-Type': 'application/json'}).end(JSON.stringify(body))
    const path = req.url.split('?')[0]
    if (req.method === 'GET' && req.url === '/api/runners?projectId=fixture-platform') {
      return respond(200, ['source-runner', 'updated-runner'].map(id => ({id, status: 'online', canUseInProject: true})))
    }
    if (req.method === 'POST' && path === '/api/runs/dispatch') {
      let raw = ''
      for await (const chunk of req) raw += chunk
      const {workflowId, projectId, runnerId, dispatchKey} = JSON.parse(raw)
      starts++
      if (!runs.has(dispatchKey)) {
        const status = workflowId === 'verify-failed' ? 'failed' : 'succeeded'
        runs.set(dispatchKey, {id: `runner-transfer-${runs.size + 1}`, workflowId, status, dispatchSettled: true,
          executionContext: {executionRunnerId: runnerId, projectId}, nodes: {implementation: {status, output: `Migration fixture ${status}`}}})
      }
      return respond(201, runs.get(dispatchKey))
    }
    const run = path.startsWith('/api/runs/by-dispatch-key/') ? runs.get(path.split('/').at(-1)) :
      [...runs.values()].find(current => path === '/api/runs/' + current.id)
    return run ? respond(200, run) : respond(404, {code: 'dispatch_not_found'})
  }).listen(0, '127.0.0.1')
  await once(server, 'listening')
  server.unref()
  return {url: 'http://127.0.0.1:' + server.address().port, starts: () => starts,
    close: () => { server.close(); server.closeAllConnections() }}
}

async function runnerResult(api, hub, view, token, status) {
  const deadline = Date.now() + 15_000
  while (Date.now() < deadline) {
    const result = await api(hub, view, token)
    if (result.dispatch?.status === status) return result
    await delay(100)
  }
  assert.fail(`Runner transfer fixture did not settle as ${status}`)
}

export async function seedRunnerCutover(api, source, owner, project, platform, keyedControl = false) {
  const priorStarts = platform.starts()
  const worker = await api(source, '/agents', owner, {project, name: 'Runner transfer Agent', scope: 'write'})
  const bind = (workflow_id, runner_id) => api(source, '/dispatches/bindings', owner,
    {project, base_url: platform.url, platform_project: 'fixture-platform', workflow_id, runner_id, enabled: true})
  const original = await bind('verify', 'source-runner')
  const fail = await bind('verify-failed', 'source-runner')
  const newTask = (request_id, title) => api(source, '/tasks/create', owner, {project, title, request_id})
  const view = task => `/projects/${project}/tasks/${task.id}/dispatch`
  const submit = async (task, binding, status, request_id) => {
    const input = {project, task_id: task.id, request_id, base_url: binding.base_url, platform_project: binding.platform_project,
      workflow_id: binding.workflow_id, binding_id: binding.id, binding_version: binding.version}
    await api(source, '/dispatches/submit', worker.token, input)
    await runnerResult(api, source, view(task), worker.token, status)
    return {task, input, result: await api(source, '/dispatches/submit', worker.token, input)}
  }
  const succeeded = await submit(await newTask('runner-success-task', 'Successful source task'), original, 'succeeded', 'runner-success')
  const failedTask = await newTask('runner-failed-task', 'Failed source task')
  const firstFailure = await submit(failedTask, fail, 'failed', 'runner-failed-first')
  const retryInput = failure => ({project, request_id: failure.input.request_id, action: 'retry'})
  const retry = failure => api(source, '/dispatches/reconcile', owner, retryInput(failure))
  const control = keyedControl ? {...retryInput(firstFailure), control_request_id: 'original-runner-retry'} : retryInput(firstFailure)
  const originalRetry = await api(source, '/dispatches/reconcile', owner, control)
  const failed = await submit(failedTask, fail, 'failed', 'runner-failed-again')
  assert.equal(failed.result.attempt, firstFailure.result.attempt + 1)
  const reblocked = await submit(await newTask('runner-reblocked-task', 'Manually reblocked source task'), fail, 'failed', 'runner-reblocked')
  await retry(reblocked)
  const reopened = await api(source, `/projects/${project}/tasks/${reblocked.task.id}`, owner)
  assert.equal(reopened.status, 'todo')
  await api(source, '/tasks/update', owner, {project, task_id: reblocked.task.id, expected_version: reopened.version, status: 'blocked'})
  await api(source, '/dispatches/auto-policy', owner, {project, binding_id: original.id, agent_id: worker.agent_id, enabled: true})
  const automatic = await newTask('runner-automatic-task', 'Automatic source task')
  assert.equal((await runnerResult(api, source, view(automatic), worker.token, 'succeeded')).dispatch.automatic, true)
  const policy = await api(source, '/dispatches/auto-policy', owner, {project, enabled: false})
  const current = await bind('verify', 'updated-runner')
  const historyPath = `/projects/${project}/dispatches`, policyPath = `/projects/${project}/dispatch-auto`
  const history = await api(source, historyPath, owner)
  const succeededView = await api(source, view(succeeded.task), worker.token)
  assert.equal(succeeded.result.target.version, 1)
  assert.equal(current.version, 2)
  assert.equal(platform.starts() - priorStarts, 5)
  return {worker, succeeded, firstFailure, failed, reblocked, automatic, policy, current, historyPath, policyPath, history, succeededView, view, control, originalRetry}
}

export async function verifyRunnerCutover(api, target, owner, outsider, project, platform, fixture) {
  const {worker, succeeded, failed, reblocked, policy, current, historyPath, policyPath, history, succeededView, view} = fixture
  assert.deepEqual(await api(target, historyPath, owner), history)
  assert.deepEqual(await api(target, policyPath, owner), policy)
  assert.deepEqual(await api(target, view(succeeded.task), worker.token), succeededView)
  await api(target, policyPath, worker.token, undefined, 403)
  await api(target, view(succeeded.task), outsider.token, undefined, 403)
  const snapshotPath = `/projects/${project}/snapshot`
  const cursor = (await api(target, snapshotPath, owner)).event_cursor
  assert.deepEqual(await api(target, '/dispatches/submit', worker.token, succeeded.input), succeeded.result)
  assert.deepEqual(await api(target, '/dispatches/submit', worker.token, {project, request_id: succeeded.input.request_id, resume: true}), succeeded.result)
  await api(target, '/dispatches/submit', worker.token, {...succeeded.input, labels: ['changed']}, 409)
  assert.equal((await api(target, snapshotPath, owner)).event_cursor, cursor)
  assert.equal(platform.starts(), 5)

  await api(target, '/dispatches/auto-policy', owner, {project, binding_id: current.id, agent_id: worker.agent_id, enabled: true})
  const newTask = await api(target, '/tasks/create', owner, {project, request_id: 'new-runner-task', title: 'Automatic target task'})
  const next = await runnerResult(api, target, view(newTask), worker.token, 'succeeded')
  assert.equal(next.dispatch.automatic, true)
  assert.equal(next.dispatch.runner_id, current.runner_id)
  await api(target, '/dispatches/auto-policy', owner, {project, enabled: false})
  const reblockedTask = await api(target, `/projects/${project}/tasks/${reblocked.task.id}`, owner)
  assert.equal(reblockedTask.status, 'blocked')
  const reopened = await api(target, '/tasks/update', owner,
    {project, task_id: reblockedTask.id, expected_version: reblockedTask.version, status: 'todo'})
  assert.equal(reopened.status, 'todo')
  const blocked = await api(target, `/projects/${project}/tasks/${failed.task.id}`, worker.token)
  assert.equal(blocked.status, 'blocked')
  await api(target, '/tasks/update', owner, {project, task_id: failed.task.id, expected_version: blocked.version, status: 'todo'}, 409)
  await api(target, '/dispatches/reconcile', owner, {project, request_id: failed.input.request_id, action: 'retry'})
  const retried = await api(target, `/projects/${project}/tasks/${failed.task.id}`, worker.token)
  assert.equal(retried.status, 'todo')
  const reblockedLocally = await api(target, '/tasks/update', owner,
    {project, task_id: failed.task.id, expected_version: retried.version, status: 'blocked'})
  const unblockedLocally = await api(target, '/tasks/update', owner,
    {project, task_id: failed.task.id, expected_version: reblockedLocally.version, status: 'todo'})
  assert.equal(unblockedLocally.status, 'todo')
  assert.equal(platform.starts(), 6)
  return api(target, historyPath, owner)
}
