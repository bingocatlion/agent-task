export type FetchTransport = (url: string, init: RequestInit) => Promise<Response>;

export type Credentials =
  | { readonly mode: "session" }
  | { readonly mode: "anonymous" }
  | {
      readonly mode: "bearer";
      readonly getToken: (signal: AbortSignal) => string | null | Promise<string | null>;
    };

export interface ClientOptions {
  /** API origin with an optional deployment prefix, such as https://example.com/mantis. */
  readonly baseUrl: string;
  readonly credentials?: Credentials;
  readonly fetch?: FetchTransport;
  readonly timeoutMs?: number;
}

export interface CallOptions {
  readonly signal?: AbortSignal;
  readonly timeoutMs?: number;
}

type QueryValue = boolean | number | string;
export type Query = Readonly<Record<string, QueryValue | readonly QueryValue[] | null | undefined>>;

export interface RequestOptions extends CallOptions {
  readonly method?: "GET" | "POST" | "PUT" | "PATCH" | "DELETE";
  readonly query?: Query | undefined;
  readonly json?: unknown;
  readonly headers?: HeadersInit;
}

export type ErrorKind = "auth" | "http" | "network" | "protocol" | "timeout" | "cancelled";

export class MantisSdkError extends Error {
  readonly kind: ErrorKind;
  readonly status: number | undefined;
  readonly code: string | number | undefined;
  readonly requestId: string | undefined;

  constructor(
    kind: ErrorKind,
    message: string,
    metadata: {
      readonly status?: number | undefined;
      readonly code?: string | number | undefined;
      readonly requestId?: string | undefined;
    } = {},
  ) {
    super(message);
    this.name = "MantisSdkError";
    this.kind = kind;
    this.status = metadata.status;
    this.code = metadata.code;
    this.requestId = metadata.requestId;
  }
}

export function encodePathSegment(value: string): string {
  if (!value.trim() || value === "." || value === "..") {
    throw new TypeError("A path parameter must identify a resource.");
  }
  return encodeURIComponent(value);
}

export function abortError(): MantisSdkError {
  return new MantisSdkError("cancelled", "The request was cancelled.");
}

function normalizeBaseUrl(value: string): URL {
  const url = new URL(value);
  if (!["http:", "https:"].includes(url.protocol) || url.username || url.password || url.search || url.hash) {
    throw new TypeError("baseUrl must be an HTTP(S) URL without credentials, query, or fragment.");
  }
  url.pathname = url.pathname.replace(/\/+$/, "") + "/";
  return url;
}

function resolveRoute(base: URL, path: string, query: Query | undefined): URL {
  if (!path.startsWith("/") || path.startsWith("//") || /[\\?#\u0000-\u0020]/u.test(path) ||
      /\/(?:\.|%2e){1,2}(?:\/|$)/iu.test(path)) {
    throw new TypeError("Expected an API path with individually encoded segments.");
  }
  const url = new URL(base);
  url.pathname = base.pathname + path.slice(1);
  for (const [key, value] of Object.entries(query ?? {})) {
    if (value == null) continue;
    for (const item of Array.isArray(value) ? value : [value]) {
      url.searchParams.append(key, String(item));
    }
  }
  return url;
}

export interface OpenResponse {
  readonly response: Response;
  /** Releases the request, including an unread response body. */
  close(): void;
  /** Normalizes body read errors with the same timeout and cancellation policy as opening. */
  failure(error: unknown): MantisSdkError;
}

function requestScope(signal: AbortSignal | undefined, timeoutMs: number) {
  const controller = new AbortController();
  let timedOut = false;
  const handleAbort = () => controller.abort();
  if (signal?.aborted) handleAbort();
  else signal?.addEventListener("abort", handleAbort, { once: true });
  const timer = setTimeout(() => {
    timedOut = true;
    controller.abort();
  }, timeoutMs);

  return {
    signal: controller.signal,
    clearDeadline: () => clearTimeout(timer),
    close() {
      clearTimeout(timer);
      signal?.removeEventListener("abort", handleAbort);
      controller.abort();
    },
    failure(error: unknown): MantisSdkError {
      if (timedOut) return new MantisSdkError("timeout", "The request timed out.");
      if (controller.signal.aborted) return abortError();
      if (error instanceof MantisSdkError) return error;
      return new MantisSdkError("network", "The connection to the API failed.");
    },
  };
}

function validTimeout(value: number): number {
  if (!Number.isSafeInteger(value) || value < 1 || value > 2_147_483_647) {
    throw new RangeError("timeoutMs must be a positive timer duration.");
  }
  return value;
}

/** Wait for a credential even when its provider cannot cancel the underlying lookup. */
function readToken(getToken: Extract<Credentials, { mode: "bearer" }>["getToken"], signal: AbortSignal) {
  return new Promise<string | null>((resolve, reject) => {
    const cancel = () => reject(abortError());
    signal.addEventListener("abort", cancel, { once: true });
    Promise.resolve().then(() => {
      signal.throwIfAborted();
      return getToken(signal);
    }).then(resolve, reject).finally(() => signal.removeEventListener("abort", cancel));
  });
}

function asRecord(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : undefined;
}

async function serverError(response: Response): Promise<MantisSdkError> {
  let payload: Record<string, unknown> | undefined;
  const mediaType = response.headers.get("content-type") ?? "";
  if (/\bjson\b/i.test(mediaType)) {
    const raw = await response.text();
    try { payload = asRecord(JSON.parse(raw)); } catch { /* A malformed error body leaves the HTTP status intact. */ }
  }
  const code = payload?.code;
  const message = typeof payload?.error === "string" ? payload.error : payload?.message;
  return new MantisSdkError(
    response.status === 401 ? "auth" : "http",
    typeof message === "string" && message ? message : `API request failed (HTTP ${response.status}).`,
    {
      status: response.status,
      code: typeof code === "string" || typeof code === "number" ? code : undefined,
      requestId: response.headers.get("x-request-id")
        ?? (typeof payload?.requestId === "string" ? payload.requestId : undefined)
        ?? (typeof payload?.request_id === "string" ? payload.request_id : undefined),
    },
  );
}

async function decodeJson<T>(response: Response): Promise<T> {
  const raw = await response.text();
  if (!raw && (response.status === 204 || response.status === 205)) return undefined as T;
  try {
    return JSON.parse(raw) as T;
  } catch {
    throw new MantisSdkError("protocol", "The API response was not valid JSON.", {
      status: response.status,
      requestId: response.headers.get("x-request-id") ?? undefined,
    });
  }
}

/** Decode a request opened by a native or WASM binding under the same abort and error policy. */
export function readBoundJson<T>(send: (signal: AbortSignal) => Promise<Response>, options: CallOptions = {}): Promise<T> {
  return readBoundBody(send, options, decodeJson<T>);
}

export function readBoundBlob(send: (signal: AbortSignal) => Promise<Response>, options: CallOptions = {}): Promise<Blob> {
  return readBoundBody(send, options, response => response.blob());
}

async function readBoundBody<T>(send: (signal: AbortSignal) => Promise<Response>, options: CallOptions, read: (response: Response) => Promise<T>) {
  const opened = await openBoundResponse(send, options, false);
  try {
    const result = await read(opened.response);
    options.signal?.throwIfAborted();
    return result;
  } catch (error) {
    throw opened.failure(error);
  } finally {
    opened.close();
  }
}

/** The open deadline bounds response headers. A stream remains live until it closes or is cancelled. */
export async function openBoundResponse(send: (signal: AbortSignal) => Promise<Response>, options: CallOptions = {}, streaming = true): Promise<OpenResponse> {
  const scope = requestScope(options.signal, validTimeout(options.timeoutMs ?? 30_000));
  try {
    scope.signal.throwIfAborted();
    const response = await send(scope.signal);
    scope.signal.throwIfAborted();
    if (!response.ok) throw await serverError(response);
    if (streaming) scope.clearDeadline();
    return { response, close: scope.close, failure: scope.failure };
  } catch (error) {
    const failure = scope.failure(error);
    scope.close();
    throw failure;
  }
}

/** The shared request layer. The selected credential and transport belong to one SDK instance. */
export function createHttpClient(options: ClientOptions) {
  const base = normalizeBaseUrl(options.baseUrl);
  const credentials = options.credentials ?? { mode: "session" };
  const send = options.fetch ?? globalThis.fetch.bind(globalThis);
  const timeoutMs = validTimeout(options.timeoutMs ?? 30_000);

  async function open(path: string, request: RequestOptions = {}, stream = false): Promise<OpenResponse> {
    const url = resolveRoute(base, path, request.query);
    const method = request.method ?? "GET";
    const headers = new Headers(request.headers);
    headers.delete("authorization");
    headers.delete("cookie");
    if (!headers.has("accept")) headers.set("accept", "application/json");

    const body = request.json === undefined ? undefined : JSON.stringify(request.json);
    if (request.json !== undefined && body === undefined) throw new TypeError("Expected a JSON request value.");
    if (body !== undefined && method === "GET") throw new TypeError("GET cannot carry a JSON body.");
    if (body !== undefined) headers.set("content-type", "application/json");

    const scope = requestScope(request.signal, validTimeout(request.timeoutMs ?? timeoutMs));
    try {
      scope.signal.throwIfAborted();
      if (credentials.mode === "bearer") {
        let token: string | null;
        try {
          token = await readToken(credentials.getToken, scope.signal);
        } catch {
          throw new MantisSdkError("auth", "The credential provider could not supply a token.");
        }
        scope.signal.throwIfAborted();
        if (!token || /\s/u.test(token)) throw new MantisSdkError("auth", "A valid access token is required.");
        headers.set("authorization", `Bearer ${token}`);
      }

      const response = await send(url.href, {
        method,
        headers,
        credentials: credentials.mode === "session" ? "same-origin" : "omit",
        // Reject redirects so a credential cannot be replayed onto another route.
        redirect: "error",
        signal: scope.signal,
        ...(body === undefined ? {} : { body }),
      });
      scope.signal.throwIfAborted();
      if (!response.ok) throw await serverError(response);
      if (stream) scope.clearDeadline();
      return { response, close: scope.close, failure: scope.failure };
    } catch (error) {
      const failure = scope.failure(error);
      scope.close();
      throw failure;
    }
  }

  async function consume<T>(
    path: string,
    request: RequestOptions,
    read: (response: Response) => Promise<T>,
  ): Promise<T> {
    const connection = await open(path, request);
    try {
      return await read(connection.response);
    } catch (error) {
      throw connection.failure(error);
    } finally {
      connection.close();
    }
  }

  return {
    baseUrl: base.href,
    /** T describes the API contract for this endpoint. Runtime JSON is decoded, not schema-validated. */
    json<T = unknown>(path: string, request: RequestOptions = {}): Promise<T> {
      return consume(path, request, decodeJson<T>);
    },
    blob(path: string, request: RequestOptions = {}): Promise<Blob> {
      return consume(path, request, (response) => response.blob());
    },
    openEventStream(path: string, request: RequestOptions = {}): Promise<OpenResponse> {
      const headers = new Headers(request.headers);
      headers.set("accept", "text/event-stream");
      return open(path, { ...request, headers }, true);
    },
  };
}

export type HttpClient = ReturnType<typeof createHttpClient>;
