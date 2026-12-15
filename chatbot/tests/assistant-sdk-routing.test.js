// SPDX-License-Identifier: GPL-3.0-only
import { afterEach, expect, test, vi } from "vitest";
import { api } from "../src/api.js";
import { fetchAssistantOperation } from "../src/assistant-sdk.js";

afterEach(() => vi.unstubAllGlobals());

test("chat writes use the corresponding native SDK operations with the original inputs", async () => {
  const reply = { status: 200 };
  const operation = vi.fn(async () => reply);
  const transport = { operation };
  const signal = new AbortController().signal;
  const issue = { projectId: "team-a", workflowId: "flow-a", title: "团队任务", description: "保留说明" };
  const dispatch = { workflowId: "flow-a", rerun: true };
  const retry = { nodeId: "build", expected: { status: "failed", attempt: 2, reworkCount: 1 } };
  const probe = { provider: "codex", useSaved: true };
  const cases = [
    ["/api/issues", issue, { operation: "issue", call: { action: "create", input: issue } }],
    ["/api/issues/issue%2B9/dispatch", dispatch, { operation: "issue", call: { action: "dispatch", issueId: "issue+9", input: dispatch } }],
    ["/api/runs/run%231/retry", retry, { operation: "runDecision", action: "retry", preferAsync: false, runId: "run#1", input: retry }],
    ["/api/runners/runner%2B1/models/probe", probe, { operation: "admin", call: { action: "probeRunnerLoginModels", runnerId: "runner+1", input: probe } }],
  ];

  for (const [path, input, expected] of cases) {
    expect(await fetchAssistantOperation(path, {
      method: "POST", body: JSON.stringify(input), signal,
    }, transport)).toBe(reply);
    expect(operation).toHaveBeenLastCalledWith(expected, signal);
  }
  await fetchAssistantOperation("/api/auth/gongfeng", { signal }, transport);
  expect(operation).toHaveBeenLastCalledWith({
    operation: "connections", call: { action: "gongfengStatus" },
  }, signal);
});

test("unbound chat requests fail before HTTP dispatch", async () => {
  const fetch = vi.fn();
  vi.stubGlobal("fetch", fetch);
  await expect(api("/api/runs/run-1/retry?unsupported=1", {
    method: "POST", body: "{}",
  })).rejects.toThrow("不支持此聊天操作");
  expect(fetch).not.toHaveBeenCalled();
});
