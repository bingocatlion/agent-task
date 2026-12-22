// SPDX-License-Identifier: GPL-3.0-only
import { Channel, invoke, isTauri } from "@tauri-apps/api/core";
import { getCurrentWindow } from "@tauri-apps/api/window";
import { teamPortal } from "../portal-location";

export const embeddedExecution = !teamPortal && isTauri() && getCurrentWindow().label === "main";

export type DesktopConnection = { address?: string; session?: number };
let currentSession: number | undefined;
let currentAddress = "";
let transferScope = new AbortController();
const identityListeners = new Set<() => void>();

export function subscribeExecutionIdentity(listener: () => void) {
  identityListeners.add(listener);
  return () => { identityListeners.delete(listener); };
}

export function invalidateExecutionTransfers() {
  const previous = transferScope;
  transferScope = new AbortController();
  previous.abort();
  for (const listener of identityListeners) listener();
}

export function executionTransferSignal(signal?: AbortSignal) {
  return signal ? AbortSignal.any([signal, transferScope.signal]) : transferScope.signal;
}

export function setExecutionSession(session: number | undefined, address = "") {
  const changed = currentSession !== session ||
    currentAddress.replace(/\/+$/, "") !== address.replace(/\/+$/, "");
  currentSession = session;
  currentAddress = address;
  if (changed) invalidateExecutionTransfers();
}

export function executionStorageScope() {
  return currentAddress;
}

type Frame =
  | { kind: "head"; status: number; content_type?: string; request_id?: string }
  | { kind: "chunk"; value: string }
  | { kind: "end" };

type OperationReply = { status: number; body: string; content_type?: string; request_id?: string };
type StreamReply = { status: number; headers: [string, string][] };

function executionRequestKey() {
  const session = currentSession;
  if (session === undefined) throw new Error("执行连接已过期");
  const id = Array.from(crypto.getRandomValues(new Uint8Array(16)), byte => byte.toString(16).padStart(2, "0")).join("");
  return { id, session };
}

async function openExecutionCommand<T>(command: "execution_operation" | "execution_stream_open",
  key: ReturnType<typeof executionRequestKey>, call: object, signal: AbortSignal, close: () => void) {
  signal.throwIfAborted();
  const ready = new Channel<null>();
  // Retry the close if JS aborted before Rust registered the request.
  ready.onmessage = () => { if (signal.aborted) close(); };
  let abort: () => void = () => {};
  const cancelled = new Promise<never>((_, reject) => {
    abort = () => {
      close();
      reject(signal.reason ?? new DOMException("Request aborted", "AbortError"));
    };
  });
  signal.addEventListener("abort", abort, { once: true });
  try {
    const pending = invoke<T>(command, { ...key, call, ready })
      .finally(() => { ready.onmessage = () => {}; });
    const response = await Promise.race([pending, cancelled]);
    signal.throwIfAborted();
    return response;
  } finally {
    signal.removeEventListener("abort", abort);
  }
}

export async function executionOperation(call: object, signal: AbortSignal) {
  signal.throwIfAborted();
  const key = executionRequestKey();
  const close = () => void invoke("execution_operation_close", key).catch(() => undefined);
  const reply = await openExecutionCommand<OperationReply>("execution_operation", key, call, signal, close);
  return operationResponse(reply);
}

export async function executionSaveAttachment(attachmentId: string, sessionId: string | undefined, filename: string, signal: AbortSignal) {
  signal.throwIfAborted();
  const name = await invoke<string>("execution_save_attachment", {
    session: currentSession, attachmentId, sessionId, filename,
  });
  signal.throwIfAborted();
  return name;
}

export async function executionSaveOpenFile(call: object, signal: AbortSignal, name?: string) {
  signal.throwIfAborted();
  const key = executionRequestKey();
  const close = () => void invoke("execution_stream_close", key).catch(() => undefined);
  await openExecutionCommand<StreamReply>("execution_stream_open", key, call, signal, close);
  signal.addEventListener("abort", close, { once: true });
  try {
    signal.throwIfAborted();
    const filename = await invoke<string>("execution_save_open_file", { ...key, filename: name });
    signal.throwIfAborted();
    return filename;
  } finally {
    signal.removeEventListener("abort", close);
    close();
  }
}

function operationResponse(response: OperationReply) {
  const headers = new Headers();
  if (response.content_type) headers.set("content-type", response.content_type);
  if (response.request_id) headers.set("x-request-id", response.request_id);
  const body = [204, 205, 304].includes(response.status) ? null : response.body;
  return new Response(body, { status: response.status, headers });
}

export async function executionAssetUpload(call: object, files: File[], signal: AbortSignal) {
  signal.throwIfAborted();
  const id = Array.from(crypto.getRandomValues(new Uint8Array(16)), byte => byte.toString(16).padStart(2, "0")).join("");
  const session = currentSession;
  if (session === undefined) throw new Error("执行连接已过期");
  const key = { id, session };
  const stop = () => void invoke("execution_asset_upload_close", key).catch(() => undefined);
  const ready = new Channel<null>();
  let open: () => void = () => {};
  const registered = new Promise<void>(resolve => { open = resolve; });
  ready.onmessage = () => {
    if (signal.aborted) stop();
    open();
  };
  signal.addEventListener("abort", stop, { once: true });
  let completed = false;
  const response = invoke<OperationReply>("execution_asset_upload", { ...key, call, ready })
    .finally(() => {
      completed = true;
      open();
    });
  const send = async () => {
    await registered;
    for (const [index, file] of files.entries()) {
      const step = 128 * 1024;
      for (let offset = 0; offset < file.size; offset += step) {
        if (completed) return;
        signal.throwIfAborted();
        const chunk = await file.slice(offset, offset + step).arrayBuffer();
        // The embedded chat provides File objects from its own JavaScript realm.
        // Tauri identifies raw IPC buffers using the invoking window's constructors.
        const bytes = chunk instanceof ArrayBuffer ? chunk : new Uint8Array(chunk).slice().buffer;
        if (completed) return;
        signal.throwIfAborted();
        const accepted = await invoke<boolean>("execution_asset_upload_chunk", bytes, { headers: {
          "x-mantis-upload": id,
          "x-mantis-session": String(session),
          "x-mantis-file": String(index),
          "x-mantis-offset": String(offset),
        } });
        if (!accepted) return;
      }
    }
  };
  try {
    await Promise.race([response, send()]);
    const reply = await response;
    signal.throwIfAborted();
    return operationResponse(reply);
  } catch (error) {
    stop();
    throw error;
  } finally {
    signal.removeEventListener("abort", stop);
    ready.onmessage = () => {};
  }
}

export async function executionStreamOperation(call: object, signal: AbortSignal) {
  signal.throwIfAborted();
  const key = executionRequestKey();
  const close = () => void invoke("execution_stream_close", key).catch(() => undefined);
  const reply = await openExecutionCommand<StreamReply>("execution_stream_open", key, call, signal, close);
  let ended = false;
  let body: ReadableStreamDefaultController<Uint8Array> | undefined;
  function stop() {
    if (ended) return;
    ended = true;
    signal.removeEventListener("abort", abort);
    close();
  }
  function abort() {
    body?.error(signal.reason ?? new DOMException("Request aborted", "AbortError"));
    stop();
  }
  signal.addEventListener("abort", abort, { once: true });
  try {
    signal.throwIfAborted();
    if ([204, 205, 304].includes(reply.status)) {
      stop();
      return new Response(null, reply);
    }
    const stream = new ReadableStream<Uint8Array>({
      start(controller) { body = controller; },
      async pull(controller) {
        try {
          const chunk = await invoke<string | null>("execution_stream_read", key);
          if (ended) return;
          if (chunk === null) {
            controller.close();
            stop();
          } else {
            controller.enqueue(Uint8Array.from(atob(chunk), char => char.charCodeAt(0)));
          }
        } catch (error) {
          if (!ended) controller.error(error);
          stop();
        }
      },
      cancel: stop,
    }, { highWaterMark: 0 });
    return new Response(stream, reply);
  } catch (error) {
    stop();
    throw error;
  }
}

function readExecutionFrames(open: (frames: Channel<Frame>) => Promise<unknown>, signal?: AbortSignal | null): Promise<Response> {
  signal?.throwIfAborted();
  return new Promise((resolve, reject) => {
    const frames = new Channel<Frame>();
    let body: ReadableStreamDefaultController<Uint8Array> | undefined;
    let ended = false;
    const finish = (error?: unknown) => {
      if (ended) return;
      ended = true;
      signal?.removeEventListener("abort", abort);
      frames.onmessage = () => {};
      if (error) {
        body?.error(error);
        reject(error);
      } else {
        body?.close();
      }
    };
    const abort = () => finish(signal?.reason ?? new DOMException("Request aborted", "AbortError"));
    signal?.addEventListener("abort", abort, { once: true });
    frames.onmessage = frame => {
      if (frame.kind === "chunk") {
        body?.enqueue(Uint8Array.from(atob(frame.value), character => character.charCodeAt(0)));
        return;
      }
      if (frame.kind === "end") {
        finish();
        return;
      }
      if (frame.status < 200 || frame.status > 599) {
        finish(new Error("执行平台响应状态无效"));
        return;
      }
      const headers = new Headers();
      if (frame.content_type) headers.set("content-type", frame.content_type);
      if (frame.request_id) headers.set("x-request-id", frame.request_id);
      const stream = [204, 205, 304].includes(frame.status) ? null : new ReadableStream<Uint8Array>({
        start(controller) { body = controller; },
        cancel() { body = undefined; finish(); },
      });
      resolve(new Response(stream, { status: frame.status, headers }));
    };
    void open(frames).catch(error => finish(new Error(String(error))));
  });
}
