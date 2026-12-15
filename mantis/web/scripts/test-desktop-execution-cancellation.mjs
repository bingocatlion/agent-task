// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { fileURLToPath } from "node:url";
import { createServer } from "vite";

const calls = [];
let current;
globalThis.location = new URL("http://127.0.0.1/");
globalThis.window = {
  location,
  __TAURI_INTERNALS__: {
    metadata: { currentWindow: { label: "main" } },
    transformCallback: () => 1,
    invoke(name, args) {
      calls.push({ name, ...args });
      if (name === "execution_operation" || name === "execution_stream_open") {
        return new Promise((resolve, reject) => {
          current = { ...args, resolve, reject, registered: false };
        });
      }
      if ((name === "execution_operation_close" || name === "execution_stream_close") && current.registered) {
        assert.equal(args.id, current.id);
        assert.equal(args.session, current.session);
        current.reject(new Error("cancelled upstream"));
      }
    },
  },
};

const server = await createServer({
  root: fileURLToPath(new URL("..", import.meta.url)),
  configFile: false,
  server: { middlewareMode: true },
});
try {
  const { executionOperation, executionStreamOperation, setExecutionSession } =
    await server.ssrLoadModule("/src/execution/desktop.ts");
  setExecutionSession(8, "http://127.0.0.1:7000");
  const operation = { operation: "getRun", runId: "fixture" };
  const closeCount = () => calls.filter(row => row.name === "execution_operation_close").length;
  const register = () => {
    current.registered = true;
    current.ready.onmessage(null);
  };

  const early = new AbortController();
  const opening = executionOperation(operation, early.signal);
  early.abort();
  await assert.rejects(opening, { name: "AbortError" });
  assert.equal(closeCount(), 1);
  register();
  assert.equal(closeCount(), 2);

  const late = new AbortController();
  const pending = executionOperation(operation, late.signal);
  register();
  late.abort();
  await assert.rejects(pending, { name: "AbortError" });
  assert.equal(closeCount(), 3);

  const returning = executionOperation(operation, new AbortController().signal);
  current.resolve({ status: 409, body: '{"error":"stale"}', content_type: "application/json", request_id: "trace-1" });
  const reply = await returning;
  assert.equal(reply.status, 409);
  assert.equal(reply.headers.get("x-request-id"), "trace-1");
  assert.deepEqual(await reply.json(), { error: "stale" });

  const streamSignal = new AbortController();
  const stream = executionStreamOperation({ operation: "streamRun", runId: "fixture",
    after: 1, logsAfter: 2 }, streamSignal.signal);
  streamSignal.abort();
  await assert.rejects(stream, { name: "AbortError" });
  assert.equal(calls.filter(row => row.name === "execution_stream_close").length, 1);
  register();
  assert.equal(calls.filter(row => row.name === "execution_stream_close").length, 2);
  console.log("Native execution IPC cancellation fixtures passed.");
} finally {
  await server.close();
}
