import { abortError, MantisSdkError } from "./transport.js";

export interface SseFrame {
  readonly event: string;
  readonly data: string;
  readonly id: string;
}

const maxFrameLength = 8 * 1024 * 1024;

/** Decode event frames across arbitrary UTF-8 chunks and line endings. */
export async function* readServerEvents(response: Response): AsyncGenerator<SseFrame> {
  const contentType = response.headers.get("content-type")?.split(";")[0]?.trim().toLowerCase();
  if (contentType !== "text/event-stream" || !response.body) {
    throw new MantisSdkError("protocol", "Expected a server-sent event stream.", { status: response.status });
  }

  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let remaining = "";
  let event = "";
  let id = "";
  let data: string[] = [];
  let dataLength = 0;

  try {
    for (;;) {
      const result = await reader.read();
      remaining += decoder.decode(result.value, { stream: !result.done });
      const breaks = /\r\n|[\r\n]/g;
      let offset = 0;
      for (const br of remaining.matchAll(breaks)) {
        const end = br.index + br[0].length;
        if (!result.done && br[0] === "\r" && end === remaining.length) break;
        const line = remaining.slice(offset, br.index);
        offset = end;
        if (line.length > maxFrameLength) {
          throw new MantisSdkError("protocol", "An event line exceeded the SDK limit.");
        }
        if (line === "") {
          const frame = data.length > 0 ? { event: event || "message", data: data.join("\n"), id } : undefined;
          event = "";
          data = [];
          dataLength = 0;
          if (frame) yield frame;
          continue;
        }
        if (line.startsWith(":")) continue;
        const colon = line.indexOf(":");
        const field = colon === -1 ? line : line.slice(0, colon);
        const value = colon === -1 ? "" : line.slice(colon + 1).replace(/^ /, "");
        if (field === "data") {
          dataLength += value.length + 1;
          if (dataLength > maxFrameLength) {
            throw new MantisSdkError("protocol", "An event payload exceeded the SDK limit.");
          }
          data.push(value);
        } else if (field === "event") {
          event = value;
        } else if (field === "id" && !value.includes("\u0000")) {
          id = value;
        }
      }
      remaining = remaining.slice(offset);
      if (remaining.length > maxFrameLength) {
        throw new MantisSdkError("protocol", "An event line exceeded the SDK limit.");
      }
      // Like EventSource, discard an unfinished event block when the connection ends.
      if (result.done) return;
    }
  } finally {
    void reader.cancel().catch(() => undefined);
    reader.releaseLock();
  }
}

export function retryDelay(ms: number, signal: AbortSignal | undefined): Promise<void> {
  if (signal?.aborted) return Promise.reject(abortError());
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", cancel);
      resolve();
    }, ms);
    function cancel() {
      clearTimeout(timer);
      reject(abortError());
    }
    signal?.addEventListener("abort", cancel, { once: true });
  });
}
