// SPDX-License-Identifier: GPL-3.0-only
import type { CallOptions, RunActionInboxFilters, RunActionInboxItem, RunActionInboxPage, RunFailureReceipt } from "@mantis/sdk";
import type { HubPendingReview, HubTaskQuestion, HubTaskQuestionReceipt, HubTaskQuestionSummary, hubWorkbench } from "./hubWorkbench";
import { baseAddress } from "./execution/routes.js";

export type ActionInboxSource = "questions" | "reviews" | "execution";
type SessionKey = string | number;

export type ActionInboxScope = {
  readonly project: string;
  readonly hubSessionKey: SessionKey;
  readonly execution?: { readonly address: string; readonly sessionKey: SessionKey; readonly projectId?: string; readonly actorId?: number };
};

export type ActionInboxExecutionTarget = { readonly address: string; readonly projectId: string; readonly sessionKey: SessionKey; readonly actorId?: number };
type InboxIdentity = { readonly key: string; readonly project: string };
export type ActionInboxQuestionItem = InboxIdentity & { readonly kind: "agent_question"; readonly question: HubTaskQuestionSummary };
export type ActionInboxReviewItem = InboxIdentity & { readonly kind: "hub_review"; readonly review: HubPendingReview };
export type ActionInboxExecutionItem = InboxIdentity & {
  readonly kind: "execution_approval" | "failed_run";
  readonly run: RunActionInboxItem;
  readonly target: ActionInboxExecutionTarget;
};
export type ActionInboxItem = ActionInboxQuestionItem | ActionInboxReviewItem | ActionInboxExecutionItem;

export type ActionInboxStatus = "disabled" | "loading" | "ready" | "failed" | "expired" | "denied" | "unmapped" | "selection_required";
export type ActionInboxSourceState = {
  readonly status: ActionInboxStatus;
  readonly hasMore: boolean;
  readonly loaded: number;
  readonly projects?: readonly string[];
};
export type ActionInboxSnapshot = {
  readonly scope: ActionInboxScope | null;
  readonly items: readonly ActionInboxItem[];
  readonly sources: Readonly<Record<ActionInboxSource, ActionInboxSourceState>>;
  readonly count: { readonly loaded: number; readonly total: null };
};

export type ActionInboxHubReader = Pick<ReturnType<typeof hubWorkbench>,
  "listOpenTaskQuestions" | "pendingReviews" | "executionProjects" | "listTaskQuestions" | "answerTaskQuestion">;

export interface ActionInboxExecutionReader {
  read(target: ActionInboxExecutionTarget, filters: RunActionInboxFilters, options: CallOptions): Promise<RunActionInboxPage>;
  acknowledge(target: ActionInboxExecutionTarget, item: RunActionInboxItem, options: CallOptions): Promise<RunFailureReceipt>;
}

type InboxErrorKind = Exclude<ActionInboxStatus, "disabled" | "loading" | "ready"> | "stale";
export class ActionInboxError extends Error {
  constructor(readonly kind: InboxErrorKind, readonly projects?: readonly string[]) {
    super(kind);
    this.name = "ActionInboxError";
  }
}

type Entry = { family: string; order: readonly number[]; item: ActionInboxItem };
type SourcePage = { entries: Entry[]; cursor?: string; target?: ActionInboxExecutionTarget; projects?: readonly string[] };
type ActiveRead = { abort: AbortController; promise: Promise<void> };
type Source = {
  entries: Map<string, Entry>;
  cursors: Set<string>;
  status: ActionInboxStatus;
  cursor?: string;
  target?: ActionInboxExecutionTarget;
  projects?: readonly string[];
  active?: ActiveRead;
};

const sourceNames = ["questions", "reviews", "execution"] as const;

function newSource(): Source {
  return { entries: new Map(), cursors: new Set(), status: "disabled" };
}

function sameScope(left: ActionInboxScope | null, right: ActionInboxScope | null) {
  return left === right || !!left && !!right &&
    left.project === right.project && left.hubSessionKey === right.hubSessionKey &&
    left.execution?.address === right.execution?.address && left.execution?.sessionKey === right.execution?.sessionKey &&
    left.execution?.projectId === right.execution?.projectId && left.execution?.actorId === right.execution?.actorId;
}

function sameTarget(left: ActionInboxExecutionTarget | undefined, right: ActionInboxExecutionTarget) {
  return left?.address === right.address && left.sessionKey === right.sessionKey && left.projectId === right.projectId &&
    left.actorId === right.actorId;
}

function compareOrder(left: readonly number[], right: readonly number[]) {
  for (let i = 0; i < left.length; i++) {
    const order = left[i] - right[i];
    if (order) return order;
  }
  return 0;
}

function classify(error: unknown): ActionInboxError {
  if (error instanceof ActionInboxError) return error;
  if (typeof error === "object" && error !== null) {
    const fault = error as { status?: number; kind?: string };
    if (fault.status === 401 || fault.kind === "auth") return new ActionInboxError("expired");
    if (fault.status === 403) return new ActionInboxError("denied");
    if (fault.status === 409) return new ActionInboxError("stale");
  }
  return new ActionInboxError("failed");
}

function validRevision(value: number) {
  return Number.isSafeInteger(value) && value >= 0;
}

function questionEntry(project: string, question: HubTaskQuestionSummary): Entry {
  if (question.project !== project || !question.task_id || !question.question_id ||
      ![question.attempt, question.lease_generation, question.version].every(validRevision)) {
    throw new ActionInboxError("failed");
  }
  const order = [question.attempt, question.lease_generation, question.version];
  const family = ["agent_question", project, question.task_id, question.question_id];
  return {
    order, family: JSON.stringify(family),
    item: { kind: "agent_question", project, key: JSON.stringify([...family, ...order]), question: Object.freeze({ ...question }) },
  };
}

function reviewEntry(project: string, review: HubPendingReview): Entry {
  if (review.project !== project || !review.task_id || !validRevision(review.submission_revision)) {
    throw new ActionInboxError("failed");
  }
  const family = ["hub_review", project, review.task_id];
  return {
    family: JSON.stringify(family), order: [review.submission_revision],
    item: { kind: "hub_review", project, key: JSON.stringify([...family, review.submission_revision]), review: Object.freeze({ ...review }) },
  };
}

function executionEntry(project: string, target: ActionInboxExecutionTarget, run: RunActionInboxItem): Entry {
  if (run.projectId !== target.projectId || !run.runId || !validRevision(run.runRevision) || !validRevision(run.executionGeneration) ||
      (run.kind !== "execution_approval" && run.kind !== "failed_run")) {
    throw new ActionInboxError("failed");
  }
  const expected = run.expected;
  const measured = expected && validRevision(expected.attempt) && validRevision(expected.reworkCount);
  if ((expected && !measured) || (run.kind === "execution_approval" && (!run.nodeId || !measured || expected.status !== "waiting_approval")) ||
      (run.kind === "failed_run" && ((Boolean(run.nodeId) !== Boolean(expected)) || (expected && expected.status !== "failed")))) {
    throw new ActionInboxError("failed");
  }
  const family = [run.kind, project, target.address, target.projectId, run.runId];
  if (run.kind === "execution_approval") family.push(run.nodeId!);
  const order = [run.executionGeneration, run.runRevision, expected?.attempt ?? 0, expected?.reworkCount ?? 0];
  const identity = [run.executionGeneration, run.nodeId ?? "", expected?.status ?? "", expected?.attempt ?? 0, expected?.reworkCount ?? 0];
  if (run.kind === "failed_run") identity.push(run.failureId ? run.failureId : run.runRevision);
  const allowedActions = [...(run.allowedActions ?? [])];
  Object.freeze(allowedActions);
  return {
    family: JSON.stringify(family), order,
    item: {
      kind: run.kind, project, target, key: JSON.stringify([...family, ...identity]),
      run: Object.freeze({ ...run, allowedActions, ...(expected ? { expected: Object.freeze({ ...expected }) } : {}) }),
    },
  };
}

export function createActionInboxController(dependencies: { hub: ActionInboxHubReader; execution?: ActionInboxExecutionReader }) {
  const { hub, execution } = dependencies;
  let scope: ActionInboxScope | null = null;
  let lifetime = new AbortController();
  let disposed = false;
  let scopeSequence = 0;
  let sources = { questions: newSource(), reviews: newSource(), execution: newSource() };
  const listeners = new Set<() => void>();
  let snapshot: ActionInboxSnapshot;

  function publish() {
    const items = sourceNames.flatMap(source => Array.from(sources[source].entries.values(), entry => entry.item));
    function view(source: Source): ActionInboxSourceState {
      return {
        status: source.status, loaded: source.entries.size,
        hasMore: source.status === "ready" && !!source.cursor,
        ...(source.projects ? { projects: source.projects } : {}),
      };
    }
    snapshot = {
      scope, items, sources: { questions: view(sources.questions), reviews: view(sources.reviews), execution: view(sources.execution) },
      count: { loaded: items.length, total: null },
    };
    for (const listener of listeners) listener();
  }

  async function mappedTarget(current: ActionInboxScope, signal: AbortSignal) {
    const connection = current.execution;
    if (!connection || !execution) throw new ActionInboxError("unmapped");
    const address = baseAddress(connection.address);
    if (!address) throw new ActionInboxError("unmapped");
    const mappings = await hub.executionProjects(current.project, { signal });
    signal.throwIfAborted();
    const projects = Array.from(new Set((mappings ?? [])
      .filter(binding => baseAddress(binding.base_url) === address)
      .map(binding => binding.platform_project)
      .filter(Boolean))).sort();
    if (!projects.length || (connection.projectId && !projects.includes(connection.projectId))) {
      throw new ActionInboxError("unmapped", projects);
    }
    if (!connection.projectId && projects.length !== 1) throw new ActionInboxError("selection_required", projects);
    return {
      target: Object.freeze({ address, projectId: connection.projectId ?? projects[0], sessionKey: connection.sessionKey,
        ...(connection.actorId === undefined ? {} : { actorId: connection.actorId }) }),
      projects,
    };
  }

  async function fetchPage(name: ActionInboxSource, current: ActionInboxScope, before: Source, signal: AbortSignal): Promise<SourcePage> {
    const cursor = before.cursor;
    if (name === "questions") {
      const page = await hub.listOpenTaskQuestions({ project: current.project, ...(cursor ? { after: cursor } : {}) }, { signal });
      return { entries: (page.items ?? []).map(item => questionEntry(current.project, item)), cursor: page.next_cursor };
    }
    if (name === "reviews") {
      const page = await hub.pendingReviews(current.project, cursor ? { cursor } : {}, { signal });
      return { entries: (page.items ?? []).map(item => reviewEntry(current.project, item)), cursor: page.next_cursor };
    }
    const first = await mappedTarget(current, signal);
    if (cursor && !sameTarget(before.target, first.target)) throw new ActionInboxError("unmapped", first.projects);
    const page = await execution!.read(first.target, { projectId: first.target.projectId, ...(cursor ? { cursor } : {}) }, { signal });
    signal.throwIfAborted();
    const latest = await mappedTarget(current, signal);
    if (!sameTarget(first.target, latest.target)) throw new ActionInboxError("unmapped", latest.projects);
    return {
      entries: (page.items ?? []).map(item => executionEntry(current.project, first.target, item)),
      cursor: page.nextCursor, target: first.target, projects: latest.projects,
    };
  }

  function load(name: ActionInboxSource, replace: boolean): Promise<void> {
    const current = scope;
    let source = sources[name];
    if (!current || disposed || (name === "execution" && !current.execution)) return Promise.resolve();
    if (!replace && source.active) return source.active.promise;
    if (!replace && !source.cursor) return Promise.resolve();
    if (replace) {
      source.active?.abort.abort();
      source = sources[name] = newSource();
    }
    const sequence = scopeSequence;
    const abort = new AbortController();
    const signal = AbortSignal.any([lifetime.signal, abort.signal]);
    const active = { abort, promise: Promise.resolve() };
    source.active = active;
    source.status = "loading";
    active.promise = transfer();
    publish();
    return active.promise;

    async function transfer() {
      try {
        const page = await fetchPage(name, current!, source, signal);
        if (signal.aborted || sources[name] !== source) return;
        if (page.cursor && source.cursors.has(page.cursor)) throw new ActionInboxError("failed");
        for (const entry of page.entries) {
          const prior = source.entries.get(entry.family);
          if (!prior || compareOrder(entry.order, prior.order) >= 0) {
            source.entries.set(entry.family, { ...entry, item: Object.freeze({ ...entry.item, key: `${sequence}:${entry.item.key}` }) });
          }
        }
        if (page.cursor) source.cursors.add(page.cursor);
        source.cursor = page.cursor;
        source.target = page.target;
        source.projects = page.projects;
        source.status = "ready";
      } catch (error) {
        if (signal.aborted || sources[name] !== source) return;
        const problem = classify(error);
        source.entries.clear();
        source.cursors.clear();
        source.cursor = undefined;
        source.projects = problem.projects;
        source.status = problem.kind === "stale" ? "failed" : problem.kind;
      } finally {
        if (!signal.aborted && sources[name] === source) {
          source.active = undefined;
          publish();
        }
      }
    }
  }

  async function refresh(source?: ActionInboxSource) {
    await Promise.all((source ? [source] : sourceNames).map(name => load(name, true)));
  }

  function currentAction<T extends ActionInboxItem>(item: T, source: ActionInboxSource, external?: AbortSignal) {
    const current = scope;
    const signal = external ? AbortSignal.any([lifetime.signal, external]) : lifetime.signal;
    signal.throwIfAborted();
    const row = Array.from(sources[source].entries.values()).find(entry => entry.item.key === item.key)?.item as T | undefined;
    if (!current || !row || row.project !== current.project || row.kind !== item.kind) throw new ActionInboxError("stale");
    return { current, item: row, signal };
  }

  async function action<T>(source: ActionInboxSource, signal: AbortSignal, perform: () => Promise<T>) {
    try {
      return await perform();
    } catch (error) {
      signal.throwIfAborted();
      const problem = classify(error);
      if (problem.kind === "expired" || problem.kind === "denied") {
        sources[source].active?.abort.abort();
        sources[source] = { ...newSource(), status: problem.kind };
        publish();
      } else if (problem.kind === "stale") {
        await refresh(source);
      }
      throw problem;
    }
  }

  publish();
  return {
    getSnapshot: () => snapshot,
    subscribe(listener: () => void) {
      listeners.add(listener);
      return () => { listeners.delete(listener); };
    },
    setScope(next: ActionInboxScope | null) {
      if (disposed) return Promise.resolve();
      const normalized = next?.project && next.hubSessionKey !== "" ? Object.freeze({
        ...next, ...(next.execution ? { execution: Object.freeze({ ...next.execution, address: baseAddress(next.execution.address) }) } : {}),
      }) : null;
      if (sameScope(scope, normalized)) return Promise.resolve();
      lifetime.abort();
      lifetime = new AbortController();
      scopeSequence++;
      scope = normalized;
      sources = { questions: newSource(), reviews: newSource(), execution: newSource() };
      publish();
      return refresh();
    },
    refresh,
    loadMore(source: ActionInboxSource) { return load(source, false); },
    async readQuestion(item: ActionInboxQuestionItem, signal?: AbortSignal): Promise<HubTaskQuestion> {
      const exact = currentAction(item, "questions", signal);
      return action("questions", exact.signal, async () => {
        const question = exact.item.question;
        const page = await hub.listTaskQuestions({
          project: exact.current.project, task_id: question.task_id, question_id: question.question_id, limit: 1,
        }, { signal: exact.signal });
        exact.signal.throwIfAborted();
        const current = page.items?.[0];
        if (!current || current.state !== "open" ||
            questionEntry(exact.current.project, current).item.key !== questionEntry(exact.current.project, question).item.key) {
          throw new ActionInboxError("stale");
        }
        return current;
      });
    },
    async answerQuestion(item: ActionInboxQuestionItem, body: string, requestId: string, signal?: AbortSignal): Promise<HubTaskQuestionReceipt> {
      const exact = currentAction(item, "questions", signal);
      return action("questions", exact.signal, async () => {
        const question = exact.item.question;
        const receipt = await hub.answerTaskQuestion({
          project: exact.current.project, task_id: question.task_id, question_id: question.question_id,
          attempt: question.attempt, lease_generation: question.lease_generation, expected_version: question.version,
          body, request_id: requestId,
        }, { signal: exact.signal });
        exact.signal.throwIfAborted();
        if (receipt.project !== question.project || receipt.task_id !== question.task_id || receipt.question_id !== question.question_id ||
            receipt.attempt !== question.attempt || receipt.lease_generation !== question.lease_generation ||
            !validRevision(receipt.version) || receipt.version <= question.version) {
          throw new ActionInboxError("failed");
        }
        await refresh("questions");
        exact.signal.throwIfAborted();
        return receipt;
      });
    },
    async acknowledgeFailure(item: ActionInboxExecutionItem, signal?: AbortSignal): Promise<RunFailureReceipt> {
      const exact = currentAction(item, "execution", signal);
      if (!execution || exact.item.kind !== "failed_run" || !exact.item.run.failureId ||
          !exact.item.run.allowedActions.includes("acknowledge_failure")) throw new ActionInboxError("stale");
      return action("execution", exact.signal, async () => {
        const current = await mappedTarget(exact.current, exact.signal);
        if (!sameTarget(exact.item.target, current.target)) throw new ActionInboxError("stale");
        const receipt = await execution.acknowledge(current.target, exact.item.run, { signal: exact.signal });
        exact.signal.throwIfAborted();
        if (receipt.failureId !== exact.item.run.failureId) throw new ActionInboxError("failed");
        await refresh("execution");
        exact.signal.throwIfAborted();
        return receipt;
      });
    },
    dispose() {
      disposed = true;
      lifetime.abort();
      listeners.clear();
    },
  };
}
