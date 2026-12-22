// SPDX-License-Identifier: GPL-3.0-only
import { invoke } from "@tauri-apps/api/core";
import type { CallOptions } from "@mantis/sdk";
import { ActionInboxError } from "./actionInbox";
import type { ActionInboxExecutionReader, ActionInboxExecutionTarget } from "./actionInbox";
import { executionApi } from "./execution/api";
import { embeddedExecution, executionTransferSignal, setExecutionSession } from "./execution/desktop";
import type { DesktopConnection } from "./execution/desktop";
import { baseAddress } from "./execution/routes";
import { readPortalConfig, teamPortal, webBase } from "./portal";

async function verifyWebActor(target: ActionInboxExecutionTarget, options: CallOptions) {
  if (!target.actorId) throw new ActionInboxError("expired");
  const current = await executionApi.session(options);
  options.signal?.throwIfAborted();
  if (current.user?.isGuest !== false || current.user.id !== target.actorId) {
    throw new ActionInboxError("expired");
  }
}

async function verifyDesktopTarget(target: ActionInboxExecutionTarget, signal: AbortSignal) {
  const current = await invoke<DesktopConnection>("execution_connection");
  signal.throwIfAborted();
  if (current.session === undefined || current.session !== target.sessionKey) throw new ActionInboxError("expired");
  if (baseAddress(current.address ?? "") !== target.address) throw new ActionInboxError("unmapped");
  return current;
}

async function boundOptions(target: ActionInboxExecutionTarget, options: CallOptions): Promise<CallOptions & { signal: AbortSignal }> {
  const signal = options.signal ?? new AbortController().signal;
  signal.throwIfAborted();
  if (embeddedExecution) {
    const current = await verifyDesktopTarget(target, signal);
    // Use the already active session without replacing it with caller state.
    setExecutionSession(current.session, current.address);
  }
  const bound = { ...options, signal: executionTransferSignal(signal) };
  if (!embeddedExecution) {
    const location = teamPortal ? readPortalConfig(bound.signal).then(config => config.execution_site) : Promise.resolve(webBase);
    const [address] = await Promise.all([location, verifyWebActor(target, bound)]);
    bound.signal.throwIfAborted();
    if (baseAddress(address) !== target.address) throw new ActionInboxError("unmapped");
  }
  return bound;
}

async function scopedOperation<T>(target: ActionInboxExecutionTarget, options: CallOptions, call: (options: CallOptions) => Promise<T>) {
  const bound = await boundOptions(target, options);
  bound.signal.throwIfAborted();
  try {
    const result = await call(bound);
    if (!embeddedExecution) await verifyWebActor(target, bound);
    return result;
  } catch (error) {
    if (embeddedExecution && !bound.signal.aborted) await verifyDesktopTarget(target, bound.signal);
    throw error;
  }
}

export function workbenchActionInboxExecution(): ActionInboxExecutionReader {
  return {
    async read(target, filters, options) {
      if (filters.projectId !== target.projectId) throw new ActionInboxError("unmapped");
      return scopedOperation(target, options, bound => executionApi.runs.actionInbox(filters, bound));
    },
    async acknowledge(target, item, options) {
      if (item.projectId !== target.projectId) throw new ActionInboxError("unmapped");
      return scopedOperation(target, options, bound => executionApi.runs.acknowledgeFailure(item, bound));
    },
  };
}
