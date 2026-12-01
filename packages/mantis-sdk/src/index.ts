import { createHubApi } from "./hub.js";
import { createPlatformApi } from "./platform.js";
import { createHttpClient } from "./transport.js";
import type { ClientOptions } from "./transport.js";

/** One isolated client. Create a new instance when switching servers or identities. */
export function createMantisClient(options: ClientOptions) {
  const http = createHttpClient(options);
  return { http, hub: createHubApi(http), platform: createPlatformApi(http) };
}

export type MantisClient = ReturnType<typeof createMantisClient>;
export type { components, operations, paths } from "./generated/loopforge.js";
export type {
  DispatchedRun,
  DispatchRunInput,
  Issue,
  IssueFilters,
  LogFilters,
  PlatformApi,
  PlatformTask,
  Project,
  Run,
  RunEvent,
  RunLog,
  RunStreamOptions,
  RunTelemetry,
  StartRunInput,
  TelemetryFilters,
} from "./platform.js";
export { createHttpClient, MantisSdkError } from "./transport.js";
export type {
  CallOptions,
  ClientOptions,
  Credentials,
  ErrorKind,
  FetchTransport,
  HttpClient,
  OpenResponse,
  Query,
  RequestOptions,
} from "./transport.js";

export type {
  HubAgent,
  HubAgentScope,
  HubApi,
  HubDispatchAction,
  HubDispatchReceipt,
  HubDispatchStatus,
  HubDispatchSummary,
  HubDispatchTarget,
  HubDocument,
  HubDocumentScope,
  HubEffectiveRules,
  HubEvent,
  HubIdentity,
  HubIssuedAgent,
  HubMemory,
  HubPlan,
  HubProject,
  HubProjectDispatch,
  HubReview,
  HubRuleTarget,
  HubStatus,
  HubTask,
  HubTaskDependency,
  HubTaskDetail,
  HubTaskDispatch,
} from "./hub.js";
