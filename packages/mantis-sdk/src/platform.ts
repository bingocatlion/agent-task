import { confirmRunFailureReceipt, normalizeRunActionInboxPage, runFailureAcknowledgement } from "./action-inbox.js";
import type { RunActionInboxFilters, RunActionInboxItem, RunActionInboxWirePage, RunFailureReceipt } from "./action-inbox.js";
import type { components, operations } from "./generated/loopforge.js";
import { readServerEvents, retryDelay } from "./sse.js";
import type { SseFrame } from "./sse.js";
import { abortError, encodePathSegment, MantisSdkError } from "./transport.js";
import type { CallOptions, HttpClient, OpenResponse } from "./transport.js";

type Schemas = components["schemas"];
type Op = keyof operations;
type Body<K extends Op> =
  NonNullable<operations[K]["requestBody"]> extends { content: { "application/json": infer T } } ? T : never;
type Reply<K extends Op, Status extends keyof operations[K]["responses"]> =
  operations[K]["responses"][Status] extends { content: { "application/json": infer T } } ? T : never;
type Params<K extends Op> = NonNullable<operations[K]["parameters"]["query"]>;

export type Project = Schemas["Project"];
// The pinned upstream schemas predate these first-party execution responses.
export type Issue = Schemas["Issue"] & {
  readonly reopenAllowed?: boolean;
  readonly deletionPending?: boolean;
  readonly deletionRequiresForce?: boolean;
};
export type IssueDeletionPending = { readonly deleting: true };
export type IssueDetail = Omit<Reply<"getIssue", 200>, "issue"> & { readonly issue: Issue };
export type ExecutionSession = {
  readonly user: {
    readonly id: number;
    readonly loginName: string;
    readonly chineseName?: string;
    readonly isGuest: boolean;
    readonly isPlatformAdmin?: boolean;
  };
  readonly authRequired?: boolean;
  readonly loginUrl?: string;
  readonly appDomain?: string;
  readonly admin?: boolean;
  readonly executionMode?: "fixed-runner";
  readonly runCancellationMode?: "unstarted";
  readonly activeRunCancellationEnabled?: boolean;
  readonly runnerAutoAssignmentEnabled?: boolean;
  readonly issueDispatchEnabled?: boolean;
  readonly issueSopsEnabled?: boolean;
  readonly issueClosureEnabled?: boolean;
  readonly issueTAPDSyncEnabled?: boolean;
  readonly issueDeletionEnabled?: boolean;
  readonly notificationsEnabled?: boolean;
  readonly notificationBindingsEnabled?: boolean;
  readonly businessDomainsEnabled?: boolean;
};
export type PlatformTask = Omit<Schemas["Task"], "status"> & {
  readonly status: Schemas["Task"]["status"] | "abandoned";
  readonly dispatchGeneration?: number;
  readonly dispatchReservedAt?: string;
};
export interface IssueDispatchAbandonInput {
  /** Dispatch generation from the Task, or zero for a legacy reservation. */
  readonly expectedGeneration: number;
  readonly reason: string;
  /** Must be true for legacy reservations once pre-generation writers have been drained. */
  readonly legacyWritersDrained?: boolean;
}
export interface IssueDispatchAbandonReceipt {
  readonly projectId: string;
  readonly issueId: string;
  readonly taskId: string;
  readonly workflowId: string;
  readonly generation: number;
  readonly actorId: number;
  readonly reason: string;
  readonly abandonedAt: string;
}
export type Run = Schemas["Run"];
export type RunLog = Schemas["LogRecord"];
export type RunTelemetry = Schemas["TelemetryEvent"];
export type IssueFilters = Params<"listIssues">;
export type LogFilters = Params<"listRunLogs">;
export type TelemetryFilters = Params<"listRunTelemetry">;
export type StartRunInput = Body<"startRun"> & { readonly assignment?: "auto" };
export type DispatchRunInput = Omit<StartRunInput, "runnerId" | "assignment"> & {
  readonly dispatchKey: string;
  readonly projectId: string;
  readonly workflowId: string;
} & ({ readonly runnerId: string; readonly assignment?: never } | { readonly assignment: "auto"; readonly runnerId?: never });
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

function unseenRows<T extends { sequence?: number }>(entries: readonly T[], cursor: number): T[] {
  const seen = new Set<number>();
  return entries.filter(row => {
    const sequence = row?.sequence;
    if (sequence === undefined) return true;
    if (!Number.isSafeInteger(sequence) || sequence <= cursor || seen.has(sequence)) return false;
    seen.add(sequence);
    return true;
  });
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

function streamRun(http: HttpClient, id: string, options: RunStreamOptions) {
  const path = `${runPath(id)}/stream`;
  return streamRunWith((after, logsAfter) => http.openEventStream(path, { ...options, query: { after, logsAfter } }), options);
}

export async function* streamRunWith(open: (after: number, logsAfter: number) => Promise<OpenResponse>, options: RunStreamOptions): AsyncGenerator<RunEvent> {
  let after = cursorValue(options.after);
  let logsAfter = cursorValue(options.logsAfter);
  let latest: { revision: number; id: string; run: Run } | undefined;
  const maxReconnects = options.maxReconnects ?? 3;
  if (!Number.isSafeInteger(maxReconnects) || maxReconnects < 0) {
    throw new RangeError("maxReconnects must be a nonnegative integer.");
  }

  for (let attempt = 0; ; attempt++) {
    try {
      const connection = await open(after, logsAfter);
      try {
        for await (const frame of readServerEvents(connection.response)) {
          options.signal?.throwIfAborted();
          if (frame.event !== "run") continue;
          const event = decodeRun(frame.data, frame.id);
          const telemetryDelta = unseenRows(event.telemetryDelta, after);
          const logDelta = unseenRows(event.logDelta, logsAfter);
          const version = event.run.revision ?? (/^\d+$/.test(event.id) ? Number(event.id) : NaN);
          const revision = Number.isSafeInteger(version) && version >= 0 ? version : undefined;
          const alreadySeen = revision !== undefined && latest !== undefined && revision <= latest.revision;
          if (alreadySeen && !telemetryDelta.length && !logDelta.length) continue;
          after = advance(after, telemetryDelta);
          logsAfter = advance(logsAfter, logDelta);
          if (revision !== undefined && (!latest || revision > latest.revision)) {
            latest = { revision, id: event.id, run: event.run };
          }
          yield alreadySeen && latest
            ? { id: latest.id, run: latest.run, telemetryDelta, logDelta }
            : { ...event, telemetryDelta, logDelta };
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

/** An evaluation can outlive the API replica serving progress. Reconnect after a snapshot. */
export async function* streamRunEvaluationWith(open: () => Promise<OpenResponse>, options: CallOptions): AsyncGenerator<SseFrame> {
  for (;;) {
    try {
      const connection = await open();
      try {
        yield { event: "open", id: "", data: "" };
        for await (const frame of readServerEvents(connection.response)) {
          options.signal?.throwIfAborted();
          yield frame;
        }
      } catch (error) {
        throw connection.failure(error);
      } finally {
        connection.close();
      }
    } catch (error) {
      if (!(error instanceof MantisSdkError) || !isReconnectable(error)) throw error;
    }
    options.signal?.throwIfAborted();
    yield { event: "reconnecting", id: "", data: "" };
    await retryDelay(3_000, options.signal);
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
      get: (id: string, options?: CallOptions) => http.json<IssueDetail>(issuePath(id), options),
      create: (input: Body<"createIssue">, options?: CallOptions) =>
        http.json<Issue>("/api/issues", { ...options, method: "POST", json: input }),
      dispatch: (id: string, input: Body<"dispatchIssue"> = {}, options?: CallOptions) =>
        http.json<PlatformTask>(`${issuePath(id)}/dispatch`, { ...options, method: "POST", json: input }),
      /** Link an existing Issue Task to its original committed Run. */
      recoverDispatch: (issueId: string, taskId: string, options?: CallOptions) =>
        http.json<PlatformTask>(`${issuePath(issueId)}/tasks/${encodePathSegment(taskId)}/recover-dispatch`, {
          ...options, method: "POST",
        }),
      /** Abandon an Issue Task reservation whose original Run never committed. */
      abandonDispatch: (issueId: string, taskId: string, input: IssueDispatchAbandonInput, options?: CallOptions) =>
        http.json<IssueDispatchAbandonReceipt>(`${issuePath(issueId)}/tasks/${encodePathSegment(taskId)}/abandon-dispatch`, {
          ...options, method: "POST", json: input,
        }),
    },
    tasks: {
      list: (options?: CallOptions) => http.json<PlatformTask[]>("/api/tasks", options),
      get: (id: string, options?: CallOptions) =>
        http.json<PlatformTask>(`/api/tasks/${encodePathSegment(id)}`, options),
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
      actionInbox: async (filters: RunActionInboxFilters, options?: CallOptions) =>
        normalizeRunActionInboxPage(await http.json<RunActionInboxWirePage>("/api/runs/action-inbox", {
          ...options, query: filters,
        }), filters.projectId),
      acknowledgeFailure: async (item: RunActionInboxItem, options?: CallOptions) => {
        const identity = runFailureAcknowledgement(item);
        if (!identity) throw new MantisSdkError("protocol", "This execution inbox item cannot be acknowledged.");
        const receipt = await http.json<RunFailureReceipt>(`${runPath(item.runId)}/acknowledge-failure`, {
          ...options, method: "POST", json: identity,
        });
        return confirmRunFailureReceipt(receipt, identity.failureId);
      },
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
