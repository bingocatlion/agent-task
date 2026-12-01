import type { components, operations } from "./generated/loopforge.js";
import { readServerEvents, retryDelay } from "./sse.js";
import { abortError, encodePathSegment, MantisSdkError } from "./transport.js";
import type { CallOptions, HttpClient } from "./transport.js";

type Schemas = components["schemas"];
type Op = keyof operations;
type Body<K extends Op> =
  NonNullable<operations[K]["requestBody"]> extends { content: { "application/json": infer T } } ? T : never;
type Reply<K extends Op, Status extends keyof operations[K]["responses"]> =
  operations[K]["responses"][Status] extends { content: { "application/json": infer T } } ? T : never;
type Params<K extends Op> = NonNullable<operations[K]["parameters"]["query"]>;

export type Project = Schemas["Project"];
export type Issue = Schemas["Issue"];
export type PlatformTask = Schemas["Task"];
export type Run = Schemas["Run"];
export type RunLog = Schemas["LogRecord"];
export type RunTelemetry = Schemas["TelemetryEvent"];
export type IssueFilters = Params<"listIssues">;
export type LogFilters = Params<"listRunLogs">;
export type TelemetryFilters = Params<"listRunTelemetry">;
export type StartRunInput = Body<"startRun">;
export type DispatchRunInput = StartRunInput & {
  readonly dispatchKey: string;
  readonly projectId: string;
  readonly workflowId: string;
  readonly runnerId: string;
};
export type DispatchedRun = Run & { readonly dispatchSettled?: boolean };

export interface RunStreamOptions extends CallOptions {
  /** Last seen telemetry sequence. */
  readonly after?: number;
  /** Last seen log sequence. */
  readonly logsAfter?: number;
  /** Maximum reconnect attempts per subscription. Defaults to 3. */
  readonly maxReconnects?: number;
}

export interface RunEvent {
  readonly id: string;
  readonly run: Run;
  readonly telemetryDelta: readonly RunTelemetry[];
  readonly logDelta: readonly RunLog[];
}

const issuePath = (id: string) => `/api/issues/${encodePathSegment(id)}`;
const runPath = (id: string) => `/api/runs/${encodePathSegment(id)}`;

function requireDispatchProject(run: DispatchedRun, project: string): DispatchedRun {
  if (run.executionContext?.projectId !== project) {
    throw new MantisSdkError("protocol", "The execution returned a different project.", { code: "PROJECT_MISMATCH" });
  }
  return run;
}

function decodeRun(data: string, id: string): RunEvent {
  let event: Partial<RunEvent> | null;
  try { event = JSON.parse(data) as Partial<RunEvent> | null; }
  catch { throw new MantisSdkError("protocol", "The run event contained invalid JSON."); }
  if (typeof event?.run?.id !== "string" || typeof event.run.status !== "string" ||
      !Array.isArray(event.telemetryDelta) || !Array.isArray(event.logDelta)) {
    throw new MantisSdkError("protocol", "The run event did not match its documented shape.");
  }
  return { id, run: event.run, telemetryDelta: event.telemetryDelta, logDelta: event.logDelta };
}

function advance(cursor: number, entries: readonly { sequence?: number }[]): number {
  return entries.reduce((last, row) => {
    const next = row?.sequence;
    return next !== undefined && Number.isSafeInteger(next) && next > last ? next : last;
  }, cursor);
}

function isReconnectable(error: MantisSdkError): boolean {
  return error.kind === "network" || error.kind === "timeout" ||
    (error.status !== undefined && [408, 502, 503, 504].includes(error.status));
}

function cursorValue(value: number | undefined): number {
  if (value !== undefined && (!Number.isSafeInteger(value) || value < 0)) {
    throw new RangeError("Stream cursors must be nonnegative integers.");
  }
  return value ?? 0;
}

async function* streamRun(http: HttpClient, id: string, options: RunStreamOptions): AsyncGenerator<RunEvent> {
  const path = `${runPath(id)}/stream`;
  let after = cursorValue(options.after);
  let logsAfter = cursorValue(options.logsAfter);
  const maxReconnects = options.maxReconnects ?? 3;
  if (!Number.isSafeInteger(maxReconnects) || maxReconnects < 0) {
    throw new RangeError("maxReconnects must be a nonnegative integer.");
  }

  for (let attempt = 0; ; attempt++) {
    try {
      const connection = await http.openEventStream(path, { ...options, query: { after, logsAfter } });
      try {
        for await (const frame of readServerEvents(connection.response)) {
          options.signal?.throwIfAborted();
          if (frame.event !== "run") continue;
          const event = decodeRun(frame.data, frame.id);
          after = advance(after, event.telemetryDelta);
          logsAfter = advance(logsAfter, event.logDelta);
          yield event;
        }
      } catch (error) {
        throw connection.failure(error);
      } finally {
        connection.close();
      }
    } catch (error) {
      if (!(error instanceof MantisSdkError) || !isReconnectable(error) || attempt >= maxReconnects) throw error;
    }
    if (options.signal?.aborted) throw abortError();
    if (attempt >= maxReconnects) return;
    await retryDelay(Math.min(250 * 2 ** attempt, 4_000), options.signal);
  }
}

/** Exposes LoopForge REST operations without mixing execution records with Hub tasks. */
export function createPlatformApi(http: HttpClient) {
  return {
    system: {
      health: (options?: CallOptions) =>
        http.json<Reply<"getHealth", 200>>("/api/health", options),
      capabilities: (options?: CallOptions) =>
        http.json<Reply<"getCapabilities", 200>>("/api/capabilities", options),
    },
    projects: {
      list: (options?: CallOptions) => http.json<Reply<"listProjects", 200>>("/api/projects", options),
      get: (id: string, options?: CallOptions) =>
        http.json<Reply<"getProject", 200>>(`/api/projects/${encodePathSegment(id)}`, options),
      create: (input: Body<"createProject">, options?: CallOptions) =>
        http.json<Reply<"createProject", 200>>("/api/projects", { ...options, method: "POST", json: input }),
    },
    repositories: {
      list: (options?: CallOptions) =>
        http.json<Reply<"listRepositories", 200>>("/api/repositories", options),
    },
    issues: {
      list: (query?: IssueFilters, options?: CallOptions) =>
        http.json<Reply<"listIssues", 200>>("/api/issues", { ...options, query }),
      get: (id: string, options?: CallOptions) => http.json<Reply<"getIssue", 200>>(issuePath(id), options),
      create: (input: Body<"createIssue">, options?: CallOptions) =>
        http.json<Reply<"createIssue", 200>>("/api/issues", { ...options, method: "POST", json: input }),
      dispatch: (id: string, input: Body<"dispatchIssue"> = {}, options?: CallOptions) =>
        http.json<Reply<"dispatchIssue", 201>>(`${issuePath(id)}/dispatch`, { ...options, method: "POST", json: input }),
    },
    tasks: {
      list: (options?: CallOptions) => http.json<Reply<"listTasks", 200>>("/api/tasks", options),
      get: (id: string, options?: CallOptions) =>
        http.json<Reply<"getTask", 200>>(`/api/tasks/${encodePathSegment(id)}`, options),
    },
    workflows: {
      list: (options?: CallOptions) =>
        http.json<Reply<"listWorkflows", 200>>("/api/workflows", options),
    },
    /** These upstream routes require an authenticated browser session. */
    personalTokens: {
      list: (options?: CallOptions) => http.json<Reply<"listPersonalTokens", 200>>("/api/auth/tokens", options),
      create: (input: Body<"createPersonalToken">, options?: CallOptions) =>
        http.json<Reply<"createPersonalToken", 201>>("/api/auth/tokens", { ...options, method: "POST", json: input }),
      revoke: (id: string, options?: CallOptions) =>
        http.json<unknown>(`/api/auth/tokens/${encodePathSegment(id)}`, { ...options, method: "DELETE" }),
    },
    runs: {
      list: (options?: CallOptions) => http.json<Reply<"listRuns", 200>>("/api/runs", options),
      get: (id: string, options?: CallOptions) => http.json<Reply<"getRun", 200>>(runPath(id), options),
      start: (input: StartRunInput, options?: CallOptions) =>
        http.json<Reply<"startRun", 201>>("/api/runs", { ...options, method: "POST", json: input }),
      dispatch: async (input: DispatchRunInput, options?: CallOptions) =>
        requireDispatchProject(await http.json<DispatchedRun>("/api/runs/dispatch", {
          ...options, method: "POST", json: input,
        }), input.projectId),
      byDispatchKey: async (project: string, key: string, options?: CallOptions) =>
        requireDispatchProject(await http.json<DispatchedRun>(`/api/runs/by-dispatch-key/${encodePathSegment(key)}`, {
          ...options, query: { projectId: project },
        }), project),
      logs: (id: string, query?: LogFilters, options?: CallOptions) =>
        http.json<Reply<"listRunLogs", 200>>(`${runPath(id)}/logs`, { ...options, query }),
      telemetry: (id: string, query?: TelemetryFilters, options?: CallOptions) =>
        http.json<Reply<"listRunTelemetry", 200>>(`${runPath(id)}/telemetry`, { ...options, query }),
      artifact: (runId: string, artifactId: string, options?: CallOptions) =>
        http.blob(`${runPath(runId)}/artifacts/${encodePathSegment(artifactId)}`, options),
      events: (id: string, options: RunStreamOptions = {}) => streamRun(http, id, options),
      approve: (id: string, input: Body<"approveRunNode">, options?: CallOptions) =>
        http.json<Reply<"approveRunNode", 200>>(`${runPath(id)}/approve`, { ...options, method: "POST", json: input }),
      reject: (id: string, input: Body<"rejectRunNode">, options?: CallOptions) =>
        http.json<Reply<"rejectRunNode", 200>>(`${runPath(id)}/reject`, { ...options, method: "POST", json: input }),
      cancel: (id: string, options?: CallOptions) =>
        http.json<Reply<"cancelRun", 200>>(`${runPath(id)}/cancel`, { ...options, method: "POST" }),
    },
  };
}

export type PlatformApi = ReturnType<typeof createPlatformApi>;
