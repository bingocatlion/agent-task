import { encodePathSegment, MantisSdkError } from "./transport.js";
import { readServerEvents } from "./sse.js";
import type { CallOptions, HttpClient } from "./transport.js";

export interface HubCapabilities {
  mvp_stages?: boolean;
  api_version: string;
  mcp_path: string;
  mcp_transports: string[];
  mcp_tools: string[];
  registration_approval?: boolean;
  credential_lifecycle?: boolean;
  independent_credentials?: boolean;
  credential_channels?: boolean;
  agent_project_grants?: boolean;
  credential_permissions?: boolean;
}

export interface HubIdentity {
  agent_id: string;
  name: string;
  owner: boolean;
  reviewer?: boolean;
  project?: string;
  scope?: "read" | "write" | "admin";
  active_claims?: HubLeaseReference[];
  rule_versions?: { slug: string; version: number }[];
}
export interface HubPresenceUpdate {
  request_id: string;
  machine?: string;
  model?: string;
}
export interface HubPresenceReceipt extends HubPresenceUpdate {
  reported_at: string;
}
export interface HubLeaseReference {
  task_id: string;
  attempt: number;
  lease_generation: number;
  lease_until: string;
  review_feedback?: string;
}
export interface HubProject {
  id: string;
  deps_unblock_on: "review" | "done";
}
export interface HubAgent extends HubIdentity {
  instance?: {
    owner_user_id: string;
    session_id: string;
    source: "platform" | "console";
    definition_id?: string;
    parent_agent_id?: string;
    started_at: string;
    exited_at?: string;
  };
  machine: string;
  model: string;
  state: string;
  task_id?: string;
  last_heartbeat_at?: string;
  last_used_at?: string;
  expires_at: string;
}
export type HubAgentScope = NonNullable<HubIdentity["scope"]>;
export type HubCredentialChannel = "both" | "rest" | "mcp";
export interface HubCredentialPermission {
  resource: string;
  resource_id: string;
  action: string;
  channel: HubCredentialChannel;
}
export interface HubResourceCredentialInput {
  request_id?: string;
  label: string;
  lifetime_seconds?: number;
  project?: string;
  channel?: HubCredentialChannel;
  permissions: HubCredentialPermission[];
}
export interface HubIssuedAgent extends HubIdentity {
  token: string;
  expires_at: string;
  previous_expires_at?: string;
}
export interface HubCredentialMetadata extends HubIdentity {
  token_id: string;
  generation: number;
  expires_at: string;
  previous_expires_at?: string;
  label?: string;
  channel?: HubCredentialChannel;
  independent?: boolean;
}
export interface HubCredentialRecord {
  token_id: string;
  generation: number;
  label: string;
  channel?: HubCredentialChannel;
  project?: string;
  permissions?: HubCredentialPermission[];
  independent: boolean;
  expires_at: string;
  revoked_at?: string;
  last_used_at?: string;
  state: "active" | "revoked" | "expired";
}
export interface HubCredentialPage {
  items: HubCredentialRecord[];
  next_before_generation?: number;
}
export interface HubAgentProjectGrant {
  project: string;
  scope: HubAgentScope;
  reviewer: boolean;
  enabled: boolean;
  primary: boolean;
  version: number;
}
export interface HubAgentRegistration {
  registration_id: string;
  project: string;
  name: string;
  scope: HubAgentScope;
  state: "pending" | "approved" | "rejected" | "expired" | "claimed";
  created_at: string;
  expires_at: string;
  updated_at: string;
}
export interface HubEnrollmentCode {
  code: string;
  expires_at: string;
}
export type HubStatus = "todo" | "doing" | "review" | "done" | "blocked";
export interface HubTaskDependency {
  id: string;
  change: string;
  spec_key: string;
  title: string;
  status: HubStatus;
  satisfied: boolean;
}
export interface HubMVPStage { id: string; name: string }
export interface HubTask {
  mvp_stage?: HubMVPStage;
  reviewed_done?: boolean;
  id: string;
  change: string;
  spec_key: string;
  title: string;
  status: HubStatus;
  attempt: number;
  submission_revision?: number;
  spec_sync_status?: "pending" | "conflict" | "synced";
  priority: number;
  claimed_by?: string;
  lease_until?: string;
  lease_generation?: number;
  dependencies?: HubTaskDependency[];
  version?: number;
  source?: "openspec" | "manual";
  description?: string;
  labels?: string[];
  human_only?: boolean;
}
export interface HubTaskDetail extends HubTask, HubTaskRuleNotice {
  notes: {
    id: number;
    author: string;
    kind: string;
    body: string;
    created_at: string;
  }[];
  snapshot?: {
    next_step: string;
    summary?: string;
    repo?: string;
    branch?: string;
    commit?: string;
    artifacts?: string[];
  };
  snapshot_author?: string;
  review_feedback?: string;
  workspace_revision_status?: "needs_confirmation";
  documents?: HubDocument[];
}
export interface HubClaim extends HubTaskDetail {
  project: string;
  claim_token: string;
}
export interface HubTaskCoordinates {
  project: string;
  task_id: string;
}
export interface HubClaimTaskOptions extends CallOptions {
  /** Keep the same ID and task when retrying an uncertain claim. */
  requestId?: string;
}
export interface HubTaskRuleBaseline {
  rules_target?: HubRuleTarget;
  known_rules_digest?: string;
}
export interface HubTaskRuleNotice {
  rules_target?: HubRuleTarget;
  rules_digest?: string;
  rules_changed?: boolean;
  rules_error?: { code: string; message: string };
}
export interface HubQueueInput extends HubTaskRuleBaseline {
  project: string;
  change?: string;
  labels?: string[];
  request_id?: string;
}
export interface HubLeaseInput extends HubTaskCoordinates {
  claim_token: string;
  lease_generation?: number;
}
export interface HubHeartbeatInput extends HubLeaseInput, HubTaskRuleBaseline {
  request_id?: string;
  progress?: string;
  machine?: string;
  model?: string;
}
export interface HubTaskNoteInput extends HubTaskCoordinates {
  request_id?: string;
  claim_token?: string;
  lease_generation?: number;
  kind: "progress" | "decision" | "question" | "review";
  body: string;
}
export interface HubSnapshotInput extends HubLeaseInput {
  snapshot: NonNullable<HubTaskDetail["snapshot"]>;
  request_id?: string;
}
export interface HubHandoffInput extends HubLeaseInput {
  to_status: "review" | "blocked" | "todo";
  note: string;
  snapshot?: HubSnapshotInput["snapshot"];
  claim_next?: boolean;
  request_id: string;
}
export interface HubHandoffResult {
  task: HubTaskDetail;
  next: HubClaim | null;
  next_lease_lost?: boolean;
}
export interface HubPrepareTaskResumeInput extends HubTaskCoordinates {
  lease_generation: number;
  request_id?: string;
}
export interface HubResumeCredential {
  recovery_token: string;
  expires_at: string;
}
export interface HubResumeTaskInput extends HubTaskCoordinates {
  recovery_token: string;
}
export interface HubReleaseTaskInput extends HubTaskCoordinates {
  claim_token?: string;
  lease_generation?: number;
  expected_version?: number;
  request_id: string;
  reason: string;
}
export interface HubTaskDraft {
  title: string;
  description?: string;
  priority?: number;
  labels?: string[];
  human_only?: boolean;
  depends_on?: string[];
}
export interface HubTaskCreationScope {
  project: string;
  change?: string;
  request_id: string;
}
export interface HubCreateTaskInput extends HubTaskCreationScope, HubTaskDraft {}
export interface HubBatchTaskDraft extends HubTaskDraft {
  ref: string;
  depends_on_refs?: string[];
}
export interface HubCreateTasksInput extends HubTaskCreationScope {
  tasks: HubBatchTaskDraft[];
}
export interface HubCreateTasksResult {
  tasks: { ref: string; task: HubTask }[];
}
export interface HubTaskEditInput {
  project: string;
  task_id: string;
  expected_version: number;
  request_id?: string;
}
export interface HubUpdateTaskInput extends HubTaskEditInput {
  title?: string;
  description?: string;
  priority?: number;
  labels?: string[];
  status?: "todo" | "blocked";
  human_only?: boolean;
}
export interface HubTaskReorderInput extends HubTaskEditInput {
  anchor_id: string;
  expected_anchor_version: number;
  request_id: string;
  side: "before" | "after";
}
export interface HubTaskDependencyInput extends HubTaskEditInput {
  prerequisite_id: string;
}
export interface HubChecklistEntry {
  key: string;
  title: string;
  fingerprint: string;
  done: boolean;
  priority?: number;
  depends_on?: string[];
}

export interface HubChecklistImport {
  mvp_stage?: HubMVPStage;
  project: string;
  change: string;
  entries: HubChecklistEntry[];
  goal?: string;
  repository_id?: string;
  source_sha256?: string;
  request_id?: string;
}

export interface HubPlan {
  mvp_stage?: HubMVPStage;
  change: string;
  goal: string;
  updated_at: string;
  task_count: number;
}
export interface HubEvent {
  cursor: number;
  task_id?: string;
  actor: string;
  kind: string;
  status?: HubStatus;
  at: string;
}
export interface HubMemory {
  key: string;
  body: string;
  version: number;
  author: string;
  scope: string;
  task_id?: string;
  owner?: string;
}
export interface HubMemoryKey {
  project: string;
  key: string;
  scope?: "project" | "task" | "agent" | "file";
  task_id?: string;
  owner?: string;
}
export interface HubMemoryRef extends HubMemoryKey {
  version?: number;
}
export interface HubMemoryWrite extends Omit<HubMemoryKey, "owner" | "scope"> {
  request_id?: string;
  scope?: "project" | "task" | "agent";
  body: string;
  expected_version?: number;
  claim_token?: string;
}
export interface HubMemoryDelete extends HubMemoryKey {
  expected_version: number;
  request_id: string;
  claim_token?: string;
  lease_generation?: number;
}
export interface HubMemoryDeletion extends HubMemoryKey {
  deleted_through_version: number;
  deleted_at: string;
}
export interface HubMemoryFileSync {
  project: string;
  machine: string;
  logical_path: string;
  content: string;
  expected_version: number;
  request_id: string;
}
export interface HubMemoryFileReceiptQuery {
  project: string;
  request_id: string;
  input_sha256: string;
}
export type HubMemoryFileSyncReceiptQuery = HubMemoryFileReceiptQuery;
export interface HubMemoryFileHead {
  version: number;
  digest?: string;
  deleted?: boolean;
}
export interface HubMemoryFileSyncResult {
  state: "applied" | "unchanged" | "conflict";
  head: HubMemoryFileHead;
  conflict_id?: string;
}
export interface HubMemoryFileSyncReceipt {
  result?: HubMemoryFileSyncResult;
}
export type HubMemoryFileResolution = {
  project: string;
  conflict_id: string;
  expected_version: number;
  expected_deleted?: boolean;
  request_id: string;
} & ({ resolution: "current" | "incoming"; content?: never } | { resolution: "merged"; content: string });

export interface HubMemoryFileResolutionResult {
  state: "resolved";
  head: HubMemoryFileHead;
  conflict_id: string;
}
export interface HubMemoryFileResolutionReceipt {
  result?: HubMemoryFileResolutionResult;
}

/** Prepare the original request's content-free receipt coordinates before upload. */
export async function memoryFileSyncReceiptQuery(input: HubMemoryFileSync): Promise<HubMemoryFileSyncReceiptQuery> {
  const { project, machine, logical_path, content, expected_version, request_id } = input;
  if (!Number.isSafeInteger(expected_version) || expected_version < 0) {
    throw new TypeError("Memory file synchronization requires a non-negative, safe integer version");
  }
  return memoryFileReceiptCoordinates({ project, machine, logical_path, content, expected_version, request_id });
}

/** Prepare the original decision's content-free receipt coordinates before submitting it. */
export async function memoryFileResolutionReceiptQuery(input: HubMemoryFileResolution): Promise<HubMemoryFileReceiptQuery> {
  const { project, conflict_id, expected_version, expected_deleted, request_id, resolution, content } = input;
  if (!Number.isSafeInteger(expected_version) || expected_version < 1) {
    throw new TypeError("Memory file resolution requires a positive, safe integer version");
  }
  return memoryFileReceiptCoordinates({ project, conflict_id, expected_version,
    expected_deleted: expected_deleted || undefined, request_id, resolution, content });
}

async function memoryFileReceiptCoordinates(payload: Record<string, string | number | boolean | undefined>
  & { project: string; request_id: string }): Promise<HubMemoryFileReceiptQuery> {
  if (Object.values(payload).some(value => typeof value === "string" && /[\uD800-\uDFFF]/u.test(value))) {
    throw new TypeError("Workspace file commands require valid Unicode");
  }
  // The Hub hashes the request serialized by Go's encoding/json, including its default HTML escaping.
  const json = JSON.stringify(payload)
    .replace(/[<>&\u2028\u2029]/gu, value => "\\u" + value.charCodeAt(0).toString(16).padStart(4, "0"));
  const bytes = await globalThis.crypto.subtle.digest("SHA-256", new TextEncoder().encode(json));
  const input_sha256 = Array.from(new Uint8Array(bytes), value => value.toString(16).padStart(2, "0")).join("");
  return { project: payload.project, request_id: payload.request_id, input_sha256 };
}

export type HubRuleTarget = "codex" | "claude" | "cursor";
export interface HubEffectiveRules {
  filename: string;
  content: string;
  rules: Array<{ slug: string; version: number; body: string; author: string; created_at: string }>;
  blocks?: Array<{ logical_path: string; sources: Array<{ rule_set?: string; layer: string; release: number; version: number }> }>;
}
export interface HubRuleSyncOverview {
  state: "current" | "out_of_date" | "unavailable";
  receipt: {
    principal: string;
    machine: string;
    workspace_id: string;
    repository_id?: string;
    target: HubRuleTarget;
    claude_mode?: string;
    synced_at: string;
  };
}
export interface HubRuleRepository {
  id: string;
  remote: string;
}
export interface HubRepositoryBinding extends HubRuleRepository {
  project: string;
  openspec_root: string;
}
export interface HubRuleSetSelection {
  rule_set: string;
  name: string;
  release: number;
  priority: number;
  repository_id?: string;
  global?: boolean;
}
export interface HubRuleBlockKey {
  logical_path: string;
  target: HubRuleTarget | "all";
}
export interface HubRuleBlock extends HubRuleBlockKey {
  body: string;
  merge_mode: "append" | "replace" | "remove";
  template: boolean;
  apply_mode?: "always" | "globs" | "intelligent" | "manual";
  globs?: string[];
  description?: string;
}
export interface HubRuleFile extends HubRuleBlock {
  version: number;
  applies_to_labels?: string[];
}
export interface HubRuleSetDetails extends HubRuleSetSelection {
  draft: boolean;
  draft_digest?: string;
  files: HubRuleFile[];
  default_vars?: Record<string, unknown>;
}
export interface HubRuleBinding {
  project: string;
  repository_id?: string;
  rule_set: string;
  priority?: number;
  pinned_release?: number;
}
export interface HubRuleGrant {
  project: string;
  agent_id: string;
  resource: "rule_set" | "project_rules";
  resource_id: string;
  action: "edit_draft" | "edit_override";
  channel: "mcp" | "rest";
  enabled: boolean;
  version: number;
}
export interface HubLegacyRule {
  slug: string;
  body: string;
  version: number;
  author: string;
  created_at: string;
}
export interface HubLegacyRuleBinding {
  project: string;
  slug: string;
  version?: number;
  priority?: number;
}
export interface HubRuleVariables {
  name: string;
  variables: Record<string, unknown>;
  revision: number;
}
export interface HubRuleManagement {
  published_rule_sets: HubRuleSetSelection[];
  editable_rule_sets: HubRuleSetSelection[];
  bindings: HubRuleBinding[];
  overrides: Array<HubRuleBlockKey & { version: number }>;
  can_edit_overrides: boolean;
  variables?: HubRuleVariables;
}
export interface HubDocumentScope {
  project: string;
  change?: string;
  task_id?: string;
}
export interface HubDocument extends HubDocumentScope {
  name: string;
  version: number;
  media_type: string;
  author: string;
  created_at: string;
  size: number;
}
export interface HubDocumentWrite extends HubDocumentScope {
  request_id?: string;
  name: string;
  media_type?: string;
  content: string;
  claim_token?: string;
}
export interface HubReview {
  project: string;
  task_id: string;
  verdict: "approve" | "reject";
  note?: string;
  expected_submission_revision?: number;
  review_request_id?: string;
}

export interface HubPendingReview {
  project: string;
  task_id: string;
  title: string;
  submission_revision: number;
}

export interface HubPendingReviewPage {
  items: HubPendingReview[];
  next_cursor?: string;
}

export interface HubBatchReviewInput {
  project: string;
  items: (Omit<HubReview, "project" | "expected_submission_revision" | "review_request_id"> & {
    expected_submission_revision: number;
    review_request_id: string;
  })[];
}
export interface HubBatchReviewResult {
  task_id: string;
  task?: HubTaskDetail;
  error?: { code: string; message: string };
}

export type HubDispatchStatus = "submitting" | "unresolved" | "running" | "succeeded" | "failed" | "cancelled";
export type HubDispatchAction = "inspect" | "cancel" | "release" | "retry";

export interface HubDispatchTarget {
  id: string;
  version: number;
  base_url: string;
  platform_project: string;
  workflow_id: string;
  runner_id: string;
}

export interface HubDispatchSummary {
  request_id: string;
  attempt: number;
  status: HubDispatchStatus;
  workflow_id?: string;
  runner_id?: string;
  run_id?: string;
  run_url?: string;
  platform_project?: string;
  cancel_requested?: boolean;
  release_pending?: boolean;
  automatic?: boolean;
  can_resume?: boolean;
  evidence?: string;
}

export interface HubTaskDispatch {
  targets: HubDispatchTarget[];
  dispatch?: HubDispatchSummary;
}

export interface HubProjectDispatch extends HubDispatchSummary {
  task_id: string;
  title: string;
  spec_key: string;
}

export interface HubDispatchReceipt {
  task_id: string;
  attempt: number;
  status: HubDispatchStatus;
  run_id?: string;
  target?: HubDispatchTarget;
}

const api = "/api/hub/v1";
function projectPath(project: string) {
  return `${api}/projects/${encodePathSegment(project)}`;
}

export interface HubProjectSnapshot {
  tasks: HubTask[];
  event_cursor: number;
}

export interface HubBoardBootstrap {
  identity: HubIdentity;
  projects: HubProject[];
  board?: HubProjectSnapshot;
}

/** Reads one connection. Pass the last processed cursor on reconnect. */
async function* streamProjectEvents(http: HttpClient, project: string, after: number, options?: CallOptions): AsyncGenerator<HubEvent> {
  if (!Number.isSafeInteger(after) || after < 0) {
    throw new RangeError("The project event cursor must be a nonnegative integer.");
  }
  const connection = await http.openEventStream(`${projectPath(project)}/events/stream`, {
    ...options,
    query: { after },
    headers: { "Last-Event-ID": String(after) },
  });
  try {
    for await (const frame of readServerEvents(connection.response)) {
      options?.signal?.throwIfAborted();
      let event: HubEvent;
      try {
        event = JSON.parse(frame.data);
      } catch {
        throw new MantisSdkError("protocol", "The Hub event payload was not valid JSON.");
      }
      if (!event || !Number.isSafeInteger(event.cursor) || event.cursor < 1 || String(event.cursor) !== frame.id) {
        throw new MantisSdkError("protocol", "The Hub event did not include a matching cursor.");
      }
      if (event.cursor <= after) continue;
      after = event.cursor;
      yield event;
    }
  } catch (error) {
    throw connection.failure(error);
  } finally {
    connection.close();
  }
}

export function createHubApi(http: HttpClient) {
  return {
    mvpStages: (project:string, options?:CallOptions) => http.json<{stage:HubMVPStage|null;total:number;reviewed:number;doing:number;review:number;blocked:number;synced:number}[]>(`${projectPath(project)}/mvp-stages`,options),
    previewMVPChecklist: (input:{project:string;change:string;request_id:string;files:{"tasks.md":string};mvp_stage?:HubMVPStage}) =>
      http.json<{import_id:string;manifest_sha256:string;expected_plan_version:number;tasks:unknown[]}>(`${api}/openspec/import/preview`,{method:"POST",json:input}),
    publishMVPChecklist: (input:{project:string;change:string;import_id:string;manifest_sha256:string;expected_plan_version:number}) =>
      http.json<{tasks:HubTask[]}>(`${api}/openspec/import/apply`,{method:"POST",json:input}),
    setMVPStage: (input: {project:string; change?:string; task_id?:string; stage?:HubMVPStage; inherit?:boolean}) => http.json<typeof input>(`${api}/mvp-stage`, {method:"POST",json:input}),
    capabilities: (options?: CallOptions) =>
      http.json<HubCapabilities>(`${api}/capabilities`, options),
    boardBootstrap: (options?: CallOptions) =>
      http.json<HubBoardBootstrap>(`${api}/board-bootstrap`, options),
    whoami: (options?: CallOptions) =>
      http.json<HubIdentity>(`${api}/whoami`, options),
    reportPresence: (input: HubPresenceUpdate, options?: CallOptions) =>
      http.json<HubIdentity & { presence_receipt: HubPresenceReceipt }>(`${api}/whoami`, {
        ...options, method: "POST", json: input,
      }),
    projects: (options?: CallOptions) =>
      http.json<HubProject[]>(`${api}/projects`, options),
    createProject: (input: HubProject, requestId?: string) =>
      http.json<HubProject>(`${api}/projects`, { method: "POST", json: { ...input, request_id: requestId } }),
    projectSnapshot: (project: string, options?: CallOptions) =>
      http.json<HubProjectSnapshot>(`${projectPath(project)}/snapshot`, options),
    streamProjectEvents: (project: string, after: number, options?: CallOptions) =>
      streamProjectEvents(http, project, after, options),
    tasks: (project: string, options?: CallOptions) =>
      http.json<HubTask[]>(`${projectPath(project)}/tasks`, options),
    task: (project: string, id: string, options?: CallOptions) =>
      http.json<HubTaskDetail>(
        `${projectPath(project)}/tasks/${encodePathSegment(id)}`,
        options,
      ),
    claimTask: (project: string, id: string, options?: HubClaimTaskOptions) =>
      http.json<HubClaim>(`${api}/tasks/claim`, {
        ...options,
        method: "POST",
        json: { project, task_id: id, request_id: options?.requestId },
      }),
    nextTask: (input: HubQueueInput, options?: CallOptions) =>
      http.json<HubClaim | null>(`${api}/tasks/next`, { ...options, method: "POST", json: input }),
    heartbeat: (input: HubHeartbeatInput, options?: CallOptions) =>
      http.json<HubTaskDetail>(`${api}/tasks/heartbeat`, { ...options, method: "POST", json: input }),
    addTaskNote: (input: HubTaskNoteInput, options?: CallOptions) =>
      http.json<HubTaskDetail>(`${api}/tasks/notes`, { ...options, method: "POST", json: input }),
    saveSnapshot: (input: HubSnapshotInput, options?: CallOptions) =>
      http.json<HubTaskDetail>(`${api}/tasks/snapshot`, { ...options, method: "POST", json: input }),
    handoff: (input: HubHandoffInput, options?: CallOptions) =>
      http.json<HubHandoffResult>(`${api}/tasks/handoff`, { ...options, method: "POST", json: input }),
    prepareTaskResume: (input: HubPrepareTaskResumeInput, options?: CallOptions) =>
      http.json<HubResumeCredential>(`${api}/tasks/resume/prepare`, { ...options, method: "POST", json: input }),
    resumeTask: (input: HubResumeTaskInput, options?: CallOptions) =>
      http.json<HubClaim>(`${api}/tasks/resume`, { ...options, method: "POST", json: input }),
    releaseTask: (input: HubReleaseTaskInput, options?: CallOptions) =>
      http.json<HubTaskDetail>(`${api}/tasks/release`, { ...options, method: "POST", json: input }),
    createTask: (input: HubCreateTaskInput, options?: CallOptions) =>
      http.json<HubTask>(`${api}/tasks/create`, { ...options, method: "POST", json: input }),
    createTasks: (input: HubCreateTasksInput, options?: CallOptions) =>
      http.json<HubCreateTasksResult>(`${api}/tasks/create-batch`, { ...options, method: "POST", json: input }),
    reorderTask: (input: HubTaskReorderInput, options?: CallOptions) =>
      http.json<HubTaskDetail>(`${api}/tasks/reorder`, { ...options, method: "POST", json: input }),
    updateTask: (input: HubUpdateTaskInput, options?: CallOptions) =>
      http.json<HubTaskDetail>(`${api}/tasks/update`, { ...options, method: "POST", json: input }),
    addTaskDependency: (input: HubTaskDependencyInput, options?: CallOptions) =>
      http.json<HubTaskDetail>(`${api}/tasks/dependencies/add`, { ...options, method: "POST", json: input }),
    removeTaskDependency: (input: HubTaskDependencyInput, options?: CallOptions) =>
      http.json<HubTaskDetail>(`${api}/tasks/dependencies/remove`, { ...options, method: "POST", json: input }),
    agents: (project: string, options?: CallOptions) =>
      http.json<HubAgent[]>(`${projectPath(project)}/agents`, options),
    createAgent: (project: string, name: string, scope: HubAgentScope, requestId?: string) =>
      http.json<HubIssuedAgent>(`${api}/agents`, { method: "POST", json: { project, name, scope, request_id: requestId } }),
    createEnrollment: (project: string, scope: HubAgentScope, requestId?: string) =>
      http.json<HubEnrollmentCode>(`${api}/agents/enrollment`, { method: "POST", json: { project, scope, request_id: requestId } }),
    createApprovalEnrollment: (project: string, scope: HubAgentScope, requestId?: string) =>
      http.json<HubEnrollmentCode>(`${api}/agents/enrollment/approval`, { method: "POST", json: { project, scope, request_id: requestId } }),
    agentRegistrations: (project: string, options?: CallOptions) =>
      http.json<HubAgentRegistration[]>(`${projectPath(project)}/registrations`, options),
    decideRegistration: (project: string, id: string, decision: "approve" | "reject", requestId?: string) =>
      http.json<HubAgentRegistration>(`${projectPath(project)}/registrations/${encodePathSegment(id)}/decision`,
        { method: "POST", json: { decision, request_id: requestId } }),
    createReviewer: (project: string, name: string, requestId?: string) =>
      http.json<HubIssuedAgent>(`${api}/reviewers`, { method: "POST", json: { project, name, request_id: requestId } }),
    rotateAgent: (id: string, requestId?: string) =>
      http.json<HubIssuedAgent>(`${api}/agents/${encodePathSegment(id)}/rotate`,
        { method: "POST", query: { request_id: requestId } }),
    rotateAgentCredentials: (id: string, input: { grace_seconds?: number; lifetime_seconds?: number; request_id?: string }) =>
      http.json<HubIssuedAgent & HubCredentialMetadata>(`${api}/agents/${encodePathSegment(id)}/credentials/rotate`,
        { method: "POST", json: input }),
    renewAgentCredentials: (id: string, lifetimeSeconds: number, requestId?: string) =>
      http.json<HubCredentialMetadata>(`${api}/agents/${encodePathSegment(id)}/credentials/renew`,
        { method: "POST", json: { lifetime_seconds: lifetimeSeconds, request_id: requestId } }),
    agentCredentials: (id: string, before?: number, options?: CallOptions) =>
      http.json<HubCredentialPage>(`${api}/agents/${encodePathSegment(id)}/credentials`,
        { ...options, query: { before_generation: before } }),
    issueAgentCredential: (id: string, label: string, lifetimeSeconds: number, channel?: HubCredentialChannel, project?: string, requestId?: string) =>
      http.json<HubIssuedAgent & HubCredentialMetadata>(`${api}/agents/${encodePathSegment(id)}/credentials`,
        { method: "POST", json: { label, lifetime_seconds: lifetimeSeconds, channel, project, request_id: requestId } }),
    issueResourceCredential: (id: string, input: HubResourceCredentialInput) =>
      http.json<HubIssuedAgent & HubCredentialMetadata>(`${api}/agents/${encodePathSegment(id)}/credentials`,
        { method: "POST", json: { ...input, permissions: input.permissions ?? [] } }),
    agentProjectGrants: (id: string, options?: CallOptions) =>
      http.json<{ items: HubAgentProjectGrant[] }>(`${api}/agents/${encodePathSegment(id)}/project-grants`, options),
    putAgentProjectGrant: (id: string, project: string, input: { scope: HubAgentScope; reviewer?: boolean; expected_version: number; request_id?: string }) =>
      http.json<HubAgentProjectGrant>(`${api}/agents/${encodePathSegment(id)}/project-grants/${encodePathSegment(project)}`,
        { method: "PUT", json: input }),
    revokeAgentProjectGrant: (id: string, project: string, expectedVersion: number, requestId?: string) =>
      http.json<HubAgentProjectGrant>(`${api}/agents/${encodePathSegment(id)}/project-grants/${encodePathSegment(project)}`,
        { method: "DELETE", json: { expected_version: expectedVersion, request_id: requestId } }),
    revokeAgentCredential: (id: string, tokenID: string, requestId?: string) =>
      http.json<Record<string, never>>(`${api}/agents/${encodePathSegment(id)}/credentials/${encodePathSegment(tokenID)}`,
        { method: "DELETE", query: { request_id: requestId } }),
    revokeAgent: (id: string, requestId?: string) =>
      http.json<Record<string, never>>(`${api}/agents/${encodePathSegment(id)}`, { method: "DELETE", query: { request_id: requestId } }),
    importChecklist: (input: HubChecklistImport, options?: CallOptions) =>
      http.json<HubTask[]>(`${api}/openspec/import`, { ...options, method: "POST", json: input }),
    plans: (project: string, options?: CallOptions) =>
      http.json<HubPlan[]>(`${projectPath(project)}/plans`, options),
    events: (project: string, after: number, options?: CallOptions) =>
      http.json<{ items: HubEvent[]; next_cursor: number }>(
        `${projectPath(project)}/events`,
        { ...options, query: { after } },
      ),
    projectAudit: (project: string, after: number, options?: CallOptions) =>
      http.json<{ items: HubEvent[]; next_cursor: number }>(
        `${projectPath(project)}/audit`, { ...options, query: { after } },
      ),
    pendingReviews: (project: string, page?: { cursor?: string; limit?: number }, options?: CallOptions) =>
      http.json<HubPendingReviewPage>(`${projectPath(project)}/pending-reviews`, {
        ...options, query: { cursor: page?.cursor, limit: page?.limit },
      }),
    reviewBatch: (input: HubBatchReviewInput, options?: CallOptions) =>
      http.json<{ results: HubBatchReviewResult[] }>(`${api}/tasks/review-batch`, { ...options, method: "POST", json: input }),
    review: (input: HubReview) =>
      http.json<HubTaskDetail>(`${api}/tasks/review`, {
        method: "POST",
        json: input,
      }),
    taskDispatch: (project: string, task: string, options?: CallOptions) =>
      http.json<HubTaskDispatch>(`${projectPath(project)}/tasks/${encodePathSegment(task)}/dispatch`, options),
    executionProjects: (project: string, options?: CallOptions) =>
      http.json<{ base_url: string; platform_project: string }[]>(`${projectPath(project)}/execution-projects`, options),
    projectDispatches: (project: string, options?: CallOptions) =>
      http.json<HubProjectDispatch[]>(`${projectPath(project)}/dispatches`, options),
    dispatchLink: (project: string, request: string, options?: CallOptions) =>
      http.json<HubDispatchSummary & { task_id: string }>(`${projectPath(project)}/dispatches/${encodePathSegment(request)}`, options),
    dispatchTask: (project: string, task: string, requestId: string, target: HubDispatchTarget) =>
      http.json<HubDispatchReceipt>(`${api}/dispatches/submit`, { method: "POST", json: {
        project, task_id: task, request_id: requestId, base_url: target.base_url,
        platform_project: target.platform_project, workflow_id: target.workflow_id,
        binding_id: target.id, binding_version: target.version,
      } }),
    resumeDispatch: (project: string, requestId: string, options?: CallOptions) =>
      http.json<HubDispatchReceipt>(`${api}/dispatches/submit`, { ...options, method: "POST", json: {
        project, request_id: requestId, resume: true,
      } }),
    controlDispatch: (project: string, requestId: string, action: HubDispatchAction, controlRequestId?: string) =>
      http.json<HubDispatchReceipt>(`${api}/dispatches/reconcile`, { method: "POST", json: {
        project, request_id: requestId, action, control_request_id: controlRequestId,
      } }),
    syncMemoryFile: (input: HubMemoryFileSync, options?: CallOptions) =>
      http.json<HubMemoryFileSyncResult>(`${api}/memory/files/sync`, { ...options, method: "POST", json: input }),
    memoryFileSyncReceipt: (input: HubMemoryFileSyncReceiptQuery, options?: CallOptions) =>
      http.json<HubMemoryFileSyncReceipt>(`${api}/memory/files/sync/receipt`, { ...options, method: "POST", json: input }),
    resolveMemoryFileConflict: (input: HubMemoryFileResolution, options?: CallOptions) =>
      http.json<HubMemoryFileResolutionResult>(`${api}/memory/files/conflicts/resolve`, { ...options, method: "POST", json: input }),
    memoryFileResolutionReceipt: (input: HubMemoryFileReceiptQuery, options?: CallOptions) =>
      http.json<HubMemoryFileResolutionReceipt>(`${api}/memory/files/conflicts/resolve/receipt`, { ...options, method: "POST", json: input }),
    memory: (reference: HubMemoryRef, options?: CallOptions) =>
      http.json<HubMemory>(`${api}/memory/get`, { ...options, method: "POST", json: reference }),
    putMemory: (input: HubMemoryWrite, options?: CallOptions) =>
      http.json<HubMemory>(`${api}/memory`, { ...options, method: "POST", json: input }),
    deleteMemory: (input: HubMemoryDelete, options?: CallOptions) =>
      http.json<HubMemoryDeletion>(`${api}/memory/delete`, { ...options, method: "POST", json: input }),
    searchMemory: (project: string, text: string, options?: CallOptions) =>
      http.json<HubMemory[]>(`${api}/memory/search`, {
        ...options,
        method: "POST",
        json: { project, text },
      }),
    memoryHistory: (project: string, entry: Pick<HubMemory, "scope" | "key" | "task_id">, options?: CallOptions) =>
      http.json<HubMemory[]>(`${api}/memory/history`, { ...options, method: "POST", json: {
        project, scope: entry.scope, key: entry.key, task_id: entry.task_id,
      } }),
    projectRules: (project: string, target: HubRuleTarget, options?: CallOptions) =>
      http.json<HubEffectiveRules>(`${api}/rules/resolve`, { ...options, method: "POST", json: { project, target } }),
    projectRuleSyncStatuses: (project: string, options?: CallOptions) =>
      http.json<HubRuleSyncOverview[]>(`${projectPath(project)}/rule-sync-statuses`, options),
    ruleRepositories: (project: string, options?: CallOptions) =>
      http.json<HubRuleRepository[]>(`${projectPath(project)}/repositories`, options),
    linkRepository: (input: { project: string; remote: string; openspec_root?: string; request_id?: string }, options?: CallOptions) =>
      http.json<HubRepositoryBinding>(`${api}/repositories`, { ...options, method: "POST", json: input }),
    ruleManagement: (project: string, repositoryId: string, options?: CallOptions) =>
      http.json<HubRuleManagement>(`${projectPath(project)}/rule-management`, { ...options, query: { repository_id: repositoryId || undefined } }),
    ruleSetDetails: (slug: string, query: { project?: string; repository_id?: string; release?: number; draft?: boolean }, options?: CallOptions) =>
      http.json<HubRuleSetDetails>(`${api}/rule-sets/${encodePathSegment(slug)}`, { ...options, query }),
    createRuleSet: (input: { slug: string; name: string; global: boolean; default_vars?: Record<string, unknown>; request_id?: string }) =>
      http.json<{ slug: string }>(`${api}/rule-sets`, { method: "POST", json: input }),
    saveRuleFile: (input: Omit<HubRuleFile, "version"> & { rule_set: string; expected_version: number; request_id?: string }) =>
      http.json<HubRuleFile>(`${api}/rule-sets/files`, { method: "PUT", json: input }),
    publishRuleSet: (input: { rule_set: string; expected_release: number; expected_draft_digest: string; request_id: string; notes: string; default_vars?: Record<string, unknown> }) =>
      http.json<{ release: number }>(`${api}/rule-sets/releases`, { method: "POST", json: input }),
    bindRuleSet: (input: HubRuleBinding & { request_id?: string; expected_binding?: { exists: boolean; priority?: number; pinned_release?: number } }) =>
      http.json<HubRuleBinding>(`${api}/rule-sets/bindings`, { method: "PUT", json: input }),
    unbindRuleSet: (input: HubRuleBinding & { request_id?: string }) =>
      http.json<Record<string, never>>(`${api}/rule-sets/bindings`, { method: "DELETE", json: input }),
    projectRuleOverride: (input: HubRuleBlockKey & { project: string; repository_id?: string }, options?: CallOptions) =>
      http.json<HubRuleBlock & { version: number }>(`${api}/rule-overrides/get`, { ...options, method: "POST", json: input }),
    saveRuleOverride: (input: HubRuleBlock & { project: string; repository_id?: string; expected_version: number; request_id?: string }) =>
      http.json<HubRuleBlock & { version: number }>(`${api}/rule-overrides`, { method: "PUT", json: input }),
    putRuleGrant: (input: Omit<HubRuleGrant, "version"> & { expected_version: number; request_id?: string }) =>
      http.json<HubRuleGrant>(`${api}/rule-grants`, { method: "PUT", json: input }),
    publishLegacyRule: (input: Pick<HubLegacyRule, "slug" | "body"> & { request_id?: string }) =>
      http.json<HubLegacyRule>(`${api}/rules`, { method: "POST", json: input }),
    bindLegacyRule: (input: HubLegacyRuleBinding & { request_id?: string }) =>
      http.json<HubLegacyRuleBinding>(`${api}/rules/bind`, { method: "POST", json: input }),
    updateRuleVariables: (input: Omit<HubRuleVariables, "revision"> & { project: string; expected_revision: number; request_id?: string }) =>
      http.json<HubRuleVariables>(`${api}/rule-variables`, { method: "PUT", json: input }),
    documents: (scope: HubDocumentScope, options?: CallOptions) =>
      http.json<HubDocument[]>(`${api}/documents/list`, { ...options, method: "POST", json: scope }),
    putDocument: (input: HubDocumentWrite, options?: CallOptions) =>
      http.json<HubDocument>(`${api}/documents`, { ...options, method: "POST", json: input }),
    document: (ref: HubDocumentScope & { name: string; version?: number }, options?: CallOptions) =>
      http.json<HubDocument & { content: string }>(`${api}/documents/get`, { ...options, method: "POST", json: {
        project: ref.project, change: ref.change, task_id: ref.task_id, name: ref.name, version: ref.version,
      } }),
  };
}
export type HubApi = ReturnType<typeof createHubApi>;
