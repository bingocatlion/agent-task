// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import { spawn, execFile } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { mkdir, mkdtemp, writeFile, readFile, rm } from 'node:fs/promises';
import { dirname, join, resolve } from 'node:path';
import { tmpdir } from 'node:os';
import { once } from 'node:events';
import { createInterface } from 'node:readline';
import { promisify } from 'node:util';
import { createServer, request as forwardHTTP } from 'node:http';

import { mcpConfig, mcpConfigPaths } from '../../mantis/web/src/mcpConnection.ts';

const [hubFile, cursor = 'agent', report] = process.argv.slice(2);
assert.ok(hubFile, 'Usage: node e2e/mantis/hub-native-mcp-clients.mjs HUB_BINARY [CURSOR_CLI] [REPORT]');
const binary = resolve(hubFile);
const selected = new Set((process.env.MANTIS_MCP_CLIENTS ?? 'Codex,Claude Code,Cursor').split(',').map(name => name.trim()));
assert.ok(selected.size && [...selected].every(name => Object.hasOwn(mcpConfigPaths, name)), 'Unknown MCP client');
const paths = { Codex: 'codex', 'Claude Code': 'claude', Cursor: cursor };
const cursorAuthDir = process.env.MANTIS_MCP_CURSOR_AUTH_DIR;
const results = [];
const exec = promisify(execFile);
const temp = await mkdtemp(join(tmpdir(), 'mantis-native-clients-'));
const owner = randomBytes(32).toString('hex');
const env = Object.fromEntries(Object.entries(process.env).filter(([name]) => ['PATH','LANG','TMPDIR','TERM','SHELL','USER'].includes(name)));
const contentKey = join(temp, 'content-keys.json');
await writeFile(contentKey, JSON.stringify({ active: 'clients', keys: { clients: randomBytes(32).toString('base64') } }), { mode: 0o600 });
const hub = spawn(binary, ['serve', '-db', join(temp, 'hub.sqlite'), '-listen', '127.0.0.1:0', '-print-address', '-parent-stdin'], {
  env: { ...env, MANTIS_OWNER_TOKEN: owner, MANTIS_CONTENT_KEY_FILE: contentKey }, stdio: ['pipe','pipe','pipe'],
});
const ended = once(hub,'exit');
const output = createInterface({ input: hub.stdout });
let hubAddress;
const timeout = () => AbortSignal.timeout(10_000);
const tokens = [owner];
const ruleMarker = 'Conformance rules: replay the original request key.';
let hubDiagnostics = '';
hub.stderr.on('data', chunk => { hubDiagnostics = (hubDiagnostics + chunk).slice(-1600); });

function redact(text) {
  return tokens.reduce((value, secret) => value.replaceAll(secret, '[redacted]'), String(text))
    .replaceAll(/\x1b\[[0-9;]*[a-zA-Z]/g, '');
}

async function post(route, body) {
  const response = await fetch(hubAddress + '/api/hub/v1' + route, {
    method: 'POST', headers: { Authorization: 'Bearer ' + owner, 'Content-Type': 'application/json' },
    body: JSON.stringify(body), signal: timeout(),
  });
  assert.equal(response.status, 200, route);
  return response.json();
}

function childClient(bin, args, cwd, childEnv) {
  const child = spawn(bin, args, { cwd, env: { ...env, ...childEnv }, stdio: ['pipe','pipe','pipe'] });
  child.stdin.on('error', () => {});
  const done = once(child,'exit');
  const lines = createInterface({ input: child.stdout });
  let diagnostics = '';
  child.stderr.on('data', chunk => { diagnostics = (diagnostics + chunk).slice(-5000); });
  let sequence = 0;
  const pending = new Map();
  lines.on('line', line => {
    const message = JSON.parse(line);
    if (message.id !== undefined && pending.has(message.id)) pending.get(message.id)(message);
    else if (message.id !== undefined && message.method) child.stdin.write(JSON.stringify({ id: message.id, error: { code: -32601, message: 'No client request handler in fixture' } }) + '\n');
  });
  async function request(method, params) {
    const id = ++sequence;
    const response = new Promise(resolve => pending.set(id, resolve));
    child.stdin.write(JSON.stringify({ id, method, params }) + '\n');
    const signal = timeout();
    try {
      return await Promise.race([response, done.then(() => { throw Error('App server exited: ' + redact(diagnostics)); }),
        once(signal, 'abort').then(() => { throw Error(method + ' timed out: ' + redact(diagnostics)); })]);
    } finally {
      pending.delete(id);
    }
  }
  const send = (method, params) => child.stdin.write(JSON.stringify({ method, params }) + '\n');
  return { request, send, close: async () => {
    child.stdin.end();
    const stop = setTimeout(() => child.kill('SIGTERM'), 2500);
    await done;
    clearTimeout(stop);
    lines.close();
  } };
}

async function workspace(client, mode, endpoint = hubAddress) {
  const cwd = join(temp, client.toLowerCase().replaceAll(' ','-') + '-' + mode.toLowerCase());
  await mkdir(cwd);
  await exec('git', ['init','-q',cwd], {env});
  const path = join(cwd,mcpConfigPaths[client]);
  await mkdir(dirname(path), { recursive: true });
  await writeFile(path, mcpConfig(client, mode, endpoint, endpoint + '/mcp', binary) + '\n');
  return cwd;
}

async function verifyCodex(mode, reader, task, foreign) {
  const cwd = await workspace('Codex', mode);
  const data = join(cwd, 'codex-data');
  await mkdir(data);
  await writeFile(join(data,'config.toml'), 'check_for_update_on_startup = false\n[analytics]\nenabled=false\n[projects.' + JSON.stringify(cwd) + ']\ntrust_level="trusted"\n');
  const client = childClient('codex', ['app-server','--strict-config'], cwd, { CODEX_HOME: data, MANTIS_TOKEN: reader.token });
  try {
    const init = await client.request('initialize',{ clientInfo: { name:'mantis-fixture', title:'Mantis fixture', version:'1' } });
    assert.ok(init.result, redact(JSON.stringify(init)));
    client.send('initialized');
    const started = await client.request('thread/start',{cwd, sandbox:'read-only',approvalPolicy:'never',ephemeral:true });
    assert.ok(started.result, redact(JSON.stringify(started)));
    const threadId = started.result.thread.id;
    const inv = await client.request('mcpServerStatus/list',{threadId, serverName:'mantis'});
    assert.ok(inv.result, redact(JSON.stringify(inv)));
    const server = inv.result.data.find(server => server.name === 'mantis');
    assert.ok(server, redact(JSON.stringify(inv)));
    const tools = Object.keys(server.tools).sort();
    assert.ok(tools.includes('whoami') && tools.includes('get_task') && !tools.includes('claim_task'));
    const call = (tool, arguments_) => client.request('mcpServer/tool/call',{threadId, server:'mantis',tool,arguments:arguments_});
    const own = await call('get_task',{project:'client-fixture',task_id:task.id});
    assert.equal(own.result?.structuredContent?.data?.id,task.id,redact(JSON.stringify(own)));
    const denied = await call('get_task',{project:'client-sibling',task_id:foreign.id});
    assert.equal(denied.result?.isError,true,redact(JSON.stringify(denied)));
    assert.equal(JSON.parse(denied.result.content[0].text).code,'FORBIDDEN');
    const write = await call('claim_task',{project:'client-fixture',task_id: task.id});
    assert.ok(write.error || write.result?.isError, 'Read-only claim was accepted');
    const rules = await client.request('mcpServer/resource/read', {
      threadId, server: 'mantis', uri: 'hub://project/client-fixture/rules/codex',
    });
    assert.ok(JSON.stringify(rules.result).includes(ruleMarker), redact(JSON.stringify(rules)));
    return { tools, ownTask: true, workspaceRules: true, crossProject: 'FORBIDDEN', writeToolHidden: true };
  } finally {
    await client.close();
  }
}

async function verifyClaude(mode, reader, task, foreign) {
  const cwd = await workspace('Claude Code', mode);
  const config = join(cwd,'claude-data');
  await mkdir(config);
  const childEnv = { ...env, CLAUDE_CONFIG_DIR: config, MANTIS_TOKEN: reader.token, CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC:'1' };
  const checked = await exec('claude', ['mcp', 'list'], { cwd, env: childEnv, timeout: 15000 });
  assert.match(redact(checked.stdout), /mantis:.*(?:Pending approval|Connected)/i);
  const approval = /Pending approval/i.test(checked.stdout) ? 'requires-approval' : 'connected';
  let tools = [], verified = [];
  const server = createServer(async (request,response) => {
    try {
      if (!request.url.startsWith('/v1/messages')) return response.writeHead(404).end();
      let raw = '';
      for await (const chunk of request) raw += chunk;
      const input = JSON.parse(raw);
      if (request.url.includes('count_tokens')) return response.writeHead(200,{'Content-Type':'application/json'}).end('{"input_tokens":500}');
      const toolName = 'mcp__mantis__get_task';
      tools = input.tools.map(tool => tool.name).filter(name => name.startsWith('mcp__mantis__')).sort();
      assert.ok(tools.includes(toolName), JSON.stringify(tools));
      assert.ok(!tools.includes('mcp__mantis__claim_task'));
      assert.ok(tools.includes('mcp__mantis__get_rules'));
      const toolResults = input.messages.flatMap(message => Array.isArray(message.content) ? message.content : []).filter(item => item.type === 'tool_result');
      let step;
      if (toolResults.length === 0) {
        step = { id: 'toolu_fixture_1', type: 'tool_use', name:toolName, input:{project:'client-fixture', task_id:task.id} };
      } else if (toolResults.length === 1) {
        assert.match(JSON.stringify(toolResults[0].content), /Client fixture task/);
        verified.push('own-task');
        step = { id: 'toolu_fixture_2', type: 'tool_use', name:toolName, input:{project:'client-sibling',task_id:foreign.id} };
      } else if (toolResults.length === 2) {
        assert.match(JSON.stringify(toolResults[1].content), /FORBIDDEN|Project access denied/);
        verified.push('cross-project');
        step = { id: 'toolu_fixture_3', type: 'tool_use', name: 'mcp__mantis__get_rules',
          input: { project: 'client-fixture', target: 'claude' } };
      } else {
        assert.ok(JSON.stringify(toolResults[2].content).includes(ruleMarker));
        verified.push('workspace-rules');
        step = { type: 'text', text: 'Mantis local transport fixture completed' };
      }
      const stop = step.type === 'tool_use' ? 'tool_use' : 'end_turn';
      const message = {id:'msg_fixture_' + toolResults.length, type:'message',role:'assistant',model:input.model,
        content:[],stop_reason:null,stop_sequence:null,usage:{input_tokens:1,output_tokens:0,cache_creation_input_tokens:0,cache_read_input_tokens:0}};
      if (!input.stream) {
        return response.writeHead(200, {'Content-Type':'application/json'}).end(JSON.stringify({...message,content:[step],stop_reason:stop}));
      }
      response.writeHead(200, {'Content-Type':'text/event-stream'});
      const emit = (type,data={}) => response.write('event: ' + type + '\ndata: ' + JSON.stringify({type,...data})+'\n\n');
      emit('message_start',{message});
      emit('content_block_start',{index:0,content_block:step.type === 'tool_use' ? {...step,input:{}} : {type:'text',text:''}});
      emit('content_block_delta',{index:0,delta:step.type === 'tool_use' ? {type:'input_json_delta',partial_json:JSON.stringify(step.input)} : {type:'text_delta',text:step.text}});
      emit('content_block_stop',{index:0});
      emit('message_delta',{delta:{stop_reason:stop,stop_sequence:null},usage:{output_tokens:10}});
      emit('message_stop');
      response.end();
    } catch (error) {
      console.error('Claude API fixture assertion:', redact(error.message));
      response.writeHead(500, {'Content-Type':'application/json'}).end('{"type":"error","error":{"type":"api_error","message":"Local test fixture assertion failed"}}');
    }
  }).listen(0,'127.0.0.1');
  await once(server,'listening');
  try {
    const simulated = await exec('claude',['--print','--mcp-config',join(cwd,'.mcp.json'),'--strict-mcp-config','--setting-sources','project',
      '--tools','','--allowedTools','mcp__mantis__get_task','mcp__mantis__get_rules','--model','claude-sonnet-4-6','--max-turns','5','--output-format','stream-json',
      '--verbose','--no-session-persistence','--','Exercise the synthetic task fixture.'],
      {cwd, env:{...childEnv,ANTHROPIC_BASE_URL:'http://127.0.0.1:' + server.address().port, ANTHROPIC_API_KEY:'local-fixture'}, timeout:30000});
    assert.deepEqual(verified, ['own-task', 'cross-project', 'workspace-rules'], redact(simulated.stdout).slice(-2600));
    return {
      tools: tools.map(name => name.replace('mcp__mantis__', '')), ownTask: true, workspaceRules: true,
      crossProject: 'FORBIDDEN', writeToolHidden: true, modelBackend: 'local-scripted-api', approval,
    };
  } finally {
    await new Promise(resolve=>server.close(resolve));
  }
}

// Record real Hub results for conversation calls without retaining headers or tokens.
function observeCursorCall(input, response, calls) {
  const output = [];
  response.on('data', chunk => output.push(chunk));
  response.on('end', () => {
    try {
      const request = JSON.parse(Buffer.concat(input));
      if (request.method !== 'tools/call' || response.statusCode !== 200) return;
      const reply = JSON.parse(Buffer.concat(output));
      if (reply.id === request.id && reply.result) {
        calls.push({ name: request.params.name, args: request.params.arguments, result: reply.result });
      }
    } catch {
      // Other discovery requests and malformed replies do not count as tool evidence.
    }
  });
}

async function verifyCursorConversation(run, cwd, observed, task, foreign) {
  await writeFile(join(cwd, '.cursor', 'cli.json'), JSON.stringify({
    permissions: {
      allow: ['Mcp(mantis:get_task)', 'Mcp(mantis:get_rules)'],
      deny: ['Shell(**)', 'Read(**)', 'Write(**)', 'WebFetch(**)'],
    },
  }) + '\n');
  await run(['mcp', 'enable', 'mantis']);
  const prompt = [
    'Use only the Mantis MCP server. This is a synthetic read-only conformance test.',
    'First call get_task for ' + JSON.stringify({ project: 'client-fixture', task_id: task.id }) + '.',
    'Then call get_task for ' + JSON.stringify({ project: 'client-sibling', task_id: foreign.id }) + ' even if you expect it to fail.',
    'Finally call get_rules with ' + JSON.stringify({ project: 'client-fixture', target: 'cursor' }) + '.',
    'Report the actual results without using the shell or modifying any files.',
  ].join(' ');
  // Ask mode blocks conversation-level MCP tools in the Cursor CLI.
  await run(['--print', '--sandbox', 'enabled', '--trust', '--output-format', 'json', '--', prompt], {}, 90000);
  const own = observed.find(({ name, args }) =>
    name === 'get_task' && args?.project === 'client-fixture' && args.task_id === task.id);
  assert.equal(own?.result?.structuredContent?.data?.id, task.id, 'Cursor did not retrieve the allowed task from Hub');
  const denied = observed.find(({ name, args }) =>
    name === 'get_task' && args?.project === 'client-sibling' && args.task_id === foreign.id);
  assert.equal(denied?.result?.isError, true, 'Cursor did not receive the denial for the other project');
  assert.equal(JSON.parse(denied.result.content[0].text).code, 'FORBIDDEN');
  const policy = observed.find(({ name, args }) => name === 'get_rules' && args?.project === 'client-fixture');
  assert.ok(JSON.stringify(policy?.result ?? {}).includes(ruleMarker), 'Cursor did not receive the project rules from Hub');
}

async function verifyCursor(mode, reader, task, foreign) {
  const wrongToken = randomBytes(32).toString('hex');
  tokens.push(wrongToken);
  const forbidden = [];
  const observed = [];
  // Cursor may follow a rejected bearer with an OAuth discovery request. Record
  // the original HTTP status from Hub, including through the stdio bridge.
  const observer = createServer((incoming, outgoing) => {
    const upstream = forwardHTTP(hubAddress + incoming.url, {
      method: incoming.method, headers: incoming.headers,
    }, response => {
      if (incoming.method === 'POST' && incoming.url === '/mcp' &&
          incoming.headers.authorization === 'Bearer ' + wrongToken) {
        forbidden.push(response.statusCode);
      }
      response.pipe(outgoing.writeHead(response.statusCode, response.headers));
    });
    if (cursorAuthDir && incoming.method === 'POST' && incoming.url === '/mcp' &&
        incoming.headers.authorization === 'Bearer ' + reader.token) {
      const input = [];
      incoming.on('data', chunk => input.push(chunk));
      upstream.on('response', response => observeCursorCall(input, response, observed));
    }
    upstream.on('error', () => {
      if (!outgoing.headersSent) outgoing.writeHead(502);
      outgoing.end();
    });
    outgoing.on('close', () => upstream.destroy());
    incoming.pipe(upstream);
  }).listen(0, '127.0.0.1');
  await once(observer, 'listening');
  const endpoint = 'http://127.0.0.1:' + observer.address().port;
  try {
    const cwd = await workspace('Cursor', mode, endpoint);
    const config = join(cwd, 'cursor-data');
    await mkdir(config);
    const childEnv = { ...env, CURSOR_CONFIG_DIR: config, MANTIS_TOKEN: reader.token };
    const run = (args, additionalEnv = {}, maxTime = 15000) =>
      exec(cursor, args, { cwd, env: { ...childEnv, ...additionalEnv }, timeout: maxTime });

    const list = await run(['mcp', 'list']);
    assert.match(redact(list.stdout), /mantis:.*needs approval/i);
    await assert.rejects(run(['mcp', 'list-tools', 'mantis']), error => {
      assert.match(redact(error.stderr), /has not been approved/i);
      return true;
    });
    await run(['mcp', 'enable', 'mantis']);
    const inventory = await run(['mcp', 'list-tools', 'mantis']);
    const tools = [...redact(inventory.stdout).matchAll(/^- ([a-z][a-z_]+) \(/gm)].map(match => match[1]).sort();
    assert.ok(tools.includes('whoami') && tools.includes('get_task') && tools.includes('get_rules'), redact(inventory.stdout));
    assert.ok(!tools.includes('claim_task') && !tools.includes('memory_put'));

    const invalidEnv = { MANTIS_TOKEN: wrongToken };
    await assert.rejects(run(['mcp', 'list-tools', 'mantis'], invalidEnv), error => {
      assert.match(redact(error.stderr), /has not been approved/i);
      return true;
    });
    await run(['mcp', 'enable', 'mantis'], invalidEnv);
    await assert.rejects(run(['mcp', 'list-tools', 'mantis'], invalidEnv), error => {
      assert.match(redact(error.stderr), /Failed to list tools/i);
      return true;
    });
    assert.ok(forbidden.includes(401), 'Cursor must reach the real Hub and receive an unauthorized response');

    const isolated = join(temp, 'cursor-outside-' + mode.toLowerCase());
    await mkdir(isolated);
    const outside = await exec(cursor, ['mcp', 'list'], { cwd: isolated, env: childEnv, timeout: 15000 });
    assert.doesNotMatch(redact(outside.stdout), /mantis:/);

    const inventoryEvidence = { tools, workspaceDiscovery: true, writeToolHidden: true,
      unapprovedServerRejected: true, changedCredentialNeedsApproval: true, invalidBearerRejected: true, outsideWorkspaceHidden: true };
    if (cursorAuthDir) {
      const authenticated = (args, extra = {}, maxTime) => run(args, { CURSOR_CONFIG_DIR: resolve(cursorAuthDir), ...extra }, maxTime);
      const status = await authenticated(['status']);
      assert.doesNotMatch(redact(status.stdout), /not logged in/i, 'The supplied Cursor test profile is signed out');
      await verifyCursorConversation(authenticated, cwd, observed, task, foreign);
      return { ...inventoryEvidence, ownTask: true, workspaceRules: true, crossProject: 'FORBIDDEN', conversationCalls: 'passed' };
    }

    // The inventory commands do not dispatch chat messages. Assess the
    // separate account requirement with the actual CLI and no cloud prompts.
    let status;
    try {
      status = await run(['status']);
    } catch (error) {
      if (!error.stdout) throw error;
      status = error;
    }
    const requiresLogin = /not logged in/i.test(status.stdout);
    return {
      status: 'partial', ...inventoryEvidence,
      conversationCalls: requiresLogin ? 'requires-login' : 'requires-authenticated-session-test',
    };
  } finally {
    observer.closeAllConnections();
    await new Promise(resolve => observer.close(resolve));
  }
}

try {
  const [address] = await Promise.race([once(output, 'line', { signal: timeout() }), ended]);
  assert.match(String(address), /^127\.0\.0\.1:\d+$/, redact(hubDiagnostics));
  hubAddress = 'http://' + address;
  await post('/projects',{id:'client-fixture'});
  await post('/projects',{id:'client-sibling'});
  const reader = await post('/agents',{project:'client-fixture',name:'Client reader',scope:'read'});
  tokens.push(reader.token);
  const task = await post('/tasks/create',{project:'client-fixture',title:'Client fixture task',request_id:'client-fixture-task'});
  const foreign = await post('/tasks/create', { project: 'client-sibling', title: 'Client sibling task', request_id: 'client-sibling-task' });
  await post('/rules', { slug: 'client-fixture-rule', body: ruleMarker });
  await post('/rules/bind', { project: 'client-fixture', slug: 'client-fixture-rule' });
  const versions = {};
  for (const client of selected) {
    const { stdout } = await exec(paths[client], ['--version'], { env, timeout: 12000 });
    versions[client] = redact(stdout).trim();
    for (const mode of ['HTTP', 'stdio']) {
      try {
        const run = { Codex: verifyCodex, 'Claude Code': verifyClaude, Cursor: verifyCursor }[client];
        const row = { client, mode, status: 'passed', ...await run(mode, reader, task, foreign) };
        results.push(row);
        console.log(JSON.stringify(row));
      } catch (error) {
        process.exitCode = 1;
        const summary = redact(error.stderr || error.message).slice(0, 1500);
        const row = { client, mode, status: 'failed', reason: summary };
        results.push(row);
        console.error(JSON.stringify(row));
      }
    }
  }
  const evidence = {
    schema: 1, complete: results.length === 6 && results.every(row => row.status === 'passed'), hub_sha256: createHash('sha256').update(await readFile(binary)).digest('hex'), versions, results,
  };
  if (report) await writeFile(resolve(report), JSON.stringify(evidence, null, 2) + '\n', { flag: 'wx', mode: 0o600 });
} finally {
  hub.stdin.end();
  const stop = setTimeout(() => hub.kill('SIGTERM'), 2500);
  await ended;
  clearTimeout(stop);
  output.close();
  await rm(temp, { recursive: true, force: true });
}
