import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import type { FormEvent } from "react";
import { createRoot } from "react-dom/client";
import { invoke } from "@tauri-apps/api/core";
import {
  Alert,
  Box,
  Button,
  Card,
  CardActionArea,
  CardContent,
  Chip,
  CircularProgress,
  Dialog,
  DialogActions,
  DialogContent,
  DialogTitle,
  Divider,
  MenuItem,
  Stack,
  Tab,
  Tabs,
  TextField,
  Typography,
} from "@mui/material";
import { createMantisClient, MantisSdkError } from "@mantis/sdk";
import { TaskDispatchPanel } from "./TaskDispatchPanel";
import { ActionInboxPage } from "./ActionInboxPage";
import type { InboxViewState } from "./ActionInboxPage";
import { useActionInbox } from "./ActionInboxRuntime";
import type { InboxController } from "./ActionInboxRuntime";
import type { ActionInboxItem } from "./actionInbox";
import { inboxHref, inboxHubTaskHref, inboxRunHref, isInboxDestination } from "./actionInboxNavigation";
import { InboxQuestionPanel } from "./InboxQuestionPanel";
import { errorText, useQuery } from "./execution/query";
import { DesktopDispatchCredential, desktopDispatchApi } from "./DesktopDispatchCredential";
import { DesktopChecklistWriteback } from "./DesktopChecklistWriteback";
import { hubWorkbench } from "./hubWorkbench";
import { DesktopExecution } from "./DesktopExecution";
import { PortalExecution } from "./PortalExecution";
import { PortalSession } from "./PortalSession";
import { PortalConsoleSessions } from "./PortalConsoleSessions";
import type { TeamWorkspaceContext } from "./PortalSession";
import { teamPortal, webBase } from "./portal";
import { embeddedExecution as desktop } from "./execution/desktop";
import { muiRunHref, parseRoute, workbenchHref } from "./execution/navigation";
import { ExecutionOverview } from "./ExecutionOverview";
import { TeamWorkspace } from "./TeamWorkspace";
import { LocalConnectionSettings } from "./LocalConnectionSettings";
import { LoadFeedback, MantisTheme, MantisHeader, useShell } from "./Shell";
import { AgentPanel, presenceLabels } from "./AgentPanel";
import { StageProgress } from "./StageProgress";
import { TaskBoard } from "./TaskBoard";
import { clearBoardCommand, loadBoardWrites, storeBoardCommand } from "./boardWriteJournal";
import type { BoardCommand, BoardWrites, PendingBoardWrite } from "./boardWriteJournal";
import { ProjectAudit, ProjectEventLog } from "./ProjectEventLog";
import { TaskLinkActivity } from "./TaskLinkActivity";
import { parseTaskLink } from "./taskLinks";
import type { TaskLinkRef, LinkedTaskDetail } from "./taskLinks";
import { clearPendingProjectCreation, projectIDPattern, readPendingProjectCreation, storePendingProjectCreation } from "./projectWriteJournal";
import type { PendingProjectCreation } from "./projectWriteJournal";
import { ReviewQueue } from "./ReviewQueue";
import { clearPendingTaskReview, readPendingTaskReview, storePendingTaskReview } from "./reviewWriteJournal";
import type { PendingTaskReview, ReviewScope } from "./reviewWriteJournal";
import { TaskDependencyGraph } from "./TaskDependencyGraph";
import { dateTime, labels, message, newRequestID, taskTitle, timelineLabels, writeMayHaveCommitted } from "./taskPresentation";
import { DocumentsPanel, RulesPanel } from "./ProjectResources";
import type {
  HubAgent,
  HubApi,
  HubEvent,
  HubIdentity,
  HubMemory,
  HubPlan,
  HubProject,
  HubProjectSnapshot,
  HubProjectDispatch,
  HubDispatchSummary,
  HubTask,
  HubTaskDetail,
} from "@mantis/sdk";

const combinedExecution = desktop || teamPortal;
function clientFor(token: string, teamProject?: string) {
  if (teamProject) {
    const base = webBase + "/api/mantis-portal/hub/" + encodeURIComponent(teamProject);
    const { hub } = createMantisClient({
      baseUrl: base,
      credentials: { mode: "session" },
    });
    return { ...hub, ...hubWorkbench({ base, scope: teamProject }) };
  }
  if (!desktop) {
    const { hub } = createMantisClient({
      baseUrl: webBase,
      credentials: { mode: "bearer", getToken: () => token },
    });
    return { ...hub, ...hubWorkbench({ base: webBase, bearer: token }) };
  }
  const { hub } = createMantisClient({
    baseUrl: "http://127.0.0.1",
    credentials: { mode: "anonymous" },
    async fetch(url, init) {
      const route = new URL(url);
      const reply = await invoke<{ status: number; body: string }>(
        "local_request",
        {
          path: route.pathname + route.search,
          method: init.method ?? "GET",
          body: init.body ?? null,
        },
      );
      return new Response(reply.body, {
        status: reply.status,
        headers: { "content-type": "application/json" },
      });
    },
  });
  return { ...hub, ...hubWorkbench({}) };
}

type View = {
  tasks: HubTask[];
  agents: HubAgent[];
  plans: HubPlan[];
  events: HubEvent[];
  runs: HubProjectDispatch[];
};
const emptyView: View = { tasks: [], agents: [], plans: [], events: [], runs: [] };

const viewRoutes = {
  inbox: "#/hub/inbox",
  tasks: "#/hub/tasks",
  agents: "#/hub/agents",
  plans: "#/hub/plans",
  rules: "#/hub/rules",
  documents: "#/hub/documents",
  memory: "#/hub/memory",
  execution: "#/execution",
  activity: "#/hub/activity",
  audit: "#/hub/audit",
  review: "#/hub/review",
} as const;

type ProjectView = keyof typeof viewRoutes;

function currentView(): ProjectView {
  const hash = window.location.hash.split("?")[0];
  if (hash.startsWith("#/execution/")) return "execution";
  return (Object.keys(viewRoutes) as ProjectView[]).find((view) => viewRoutes[view] === hash) ?? "tasks";
}

function viewHref(view: ProjectView, project: string) {
  if (view === "inbox") return inboxHref(project);
  return teamPortal && project
    ? viewRoutes[view] + "?" + new URLSearchParams({ hubProject: project })
    : viewRoutes[view];
}

type HubInboxItem = Extract<ActionInboxItem, { kind: "agent_question" | "hub_review" }>;
type InboxDestination = { href: string; hubSessionKey: string; item: ActionInboxItem };
const emptyInboxView: InboxViewState = { filter: "all", scrollY: 0 };

type InitialBoard = { api: HubApi; project: string; board: HubProjectSnapshot };

function useProject(api: HubApi | null, id: string, initialBoard: React.RefObject<InitialBoard | undefined>) {
  const refreshRef = useRef<() => void>(undefined);
  const refresh = useCallback(() => refreshRef.current?.(), []);
  const [snapshot, setSnapshot] = useState<{
    api: HubApi; id: string; view: View; error: string; denied: boolean; syncedAt?: string; loadingDetails?: boolean;
  }>();
  useEffect(() => {
    if (!api || !id) return;
    const client = api;
    const controller = new AbortController();
    const signal = controller.signal;
    let timer: number | undefined;
    let streamTimer: number | undefined;
    let pending = false;
    let refreshRequested = false;
    let resetHistory = false;
    let listening = false;
    let useRealtime = !desktop;
    let loadedBoard = false;
    let liveCursor: number | undefined;
    let historyThrough: number | undefined;
    let details: Omit<View, "events"> | undefined;
    let boardSyncedAt: string | undefined;
    let cursor = 0;
    const events: HubEvent[] = [];

    function markOffline() {
      setSnapshot((old) => {
        const current = old?.api === client && old.id === id ? old : undefined;
        if (current?.denied) return current;
        return { api: client, id, view: current?.view ?? emptyView, syncedAt: current?.syncedAt, error: "网络连接已断开", denied: false };
      });
    }

    async function readBoard(): Promise<{ tasks: HubTask[]; event_cursor?: number }> {
      if (useRealtime && liveCursor === undefined) {
        try {
          const initial = initialBoard.current;
          if (initial?.api === client && initial.project === id) {
            initialBoard.current = undefined;
            return initial.board;
          }
          return await client.projectSnapshot(id, { signal });
        } catch (error) {
          if (!(error instanceof MantisSdkError) || error.status !== 404) throw error;
          useRealtime = false;
        }
      }
      return { tasks: await client.tasks(id, { signal }) };
    }

    async function listen() {
      if (signal.aborted || !navigator.onLine || listening || streamTimer !== undefined || liveCursor === undefined) return;
      listening = true;
      try {
        for await (const event of client.streamProjectEvents(id, liveCursor, { signal })) {
          liveCursor = event.cursor;
          void poll();
        }
      } catch (error) {
        if (error instanceof MantisSdkError) {
          if (error.code === "CURSOR_RESET") {
            liveCursor = undefined;
            resetHistory = true;
          }
          if (error.status === 401 || error.status === 403) liveCursor = undefined;
          if (error.status === 404) useRealtime = false;
        }
      } finally {
        listening = false;
      }
      if (signal.aborted) return;
      if (useRealtime && liveCursor !== undefined) {
        streamTimer = window.setTimeout(() => {
          streamTimer = undefined;
          void listen();
        }, 1000);
      }
      void poll();
    }

    async function poll(historyOnly = false) {
      if (signal.aborted) return;
      if (!desktop && !navigator.onLine) {
        markOffline();
        return;
      }
      if (pending) {
        refreshRequested = true;
        return;
      }
      window.clearTimeout(timer);
      pending = true;
      if (resetHistory) {
        cursor = 0;
        historyThrough = undefined;
        events.length = 0;
        resetHistory = false;
      }
      try {
        const firstBoard = useRealtime && !loadedBoard ? await readBoard() : undefined;
        if (firstBoard) {
          if (signal.aborted || !navigator.onLine) return;
          loadedBoard = true;
          setSnapshot({
            api: client, id, view: { ...emptyView, tasks: firstBoard.tasks },
            error: "", denied: false, syncedAt: new Date().toISOString(), loadingDetails: true,
          });
        }
        const readEvents = client.events(id, cursor, { signal });
        const cached = historyOnly && historyThrough !== undefined ? details : undefined;
        let page: Awaited<typeof readEvents>;
        if (cached) {
          // Historical events populate the audit view. The board already
          // includes their changes through the initial snapshot's cursor.
          page = await readEvents;
        } else {
          const [nextPage, board, agents, plans, runs] = await Promise.all([
            readEvents,
            firstBoard ?? readBoard(),
            client.agents(id, { signal }),
            client.plans(id, { signal }),
            client.projectDispatches(id, { signal }),
          ]);
          page = nextPage;
          details = { tasks: board.tasks, agents, plans, runs };
          if (board.event_cursor !== undefined) {
            historyThrough = board.event_cursor;
            if (liveCursor === undefined) liveCursor = board.event_cursor;
          }
        }
        if (signal.aborted || (!desktop && !navigator.onLine)) return;
        events.push(...page.items);
        cursor = page.next_cursor;
        if (!cached) boardSyncedAt = new Date().toISOString();
        setSnapshot({
          api: client,
          id,
          view: { ...(details ?? emptyView), events: [...events] },
          error: "",
          denied: false,
          syncedAt: boardSyncedAt,
        });
        if (useRealtime) void listen();
        const fullPage = page.items.length === 200;
        const fillingHistory = historyThrough !== undefined && cursor < historyThrough && fullPage;
        const reachedSnapshot = historyThrough !== undefined && cursor === historyThrough;
        if (!fillingHistory && historyThrough !== undefined) {
          if (cursor > historyThrough && (cached || firstBoard)) refreshRequested = true;
          historyThrough = undefined;
        }
        timer = window.setTimeout(() => void poll(fillingHistory), fullPage && !reachedSnapshot ? 0 : 2500);
      } catch (err) {
        if (signal.aborted) return;
        const denied = err instanceof MantisSdkError && (err.status === 401 || err.status === 403);
        if (denied) {
          cursor = 0;
          liveCursor = undefined;
          historyThrough = undefined;
          details = undefined;
          boardSyncedAt = undefined;
          loadedBoard = false;
          events.length = 0;
        }
        setSnapshot((old) => ({
          api: client,
          id,
          view: !denied && old?.api === client && old.id === id ? old.view : emptyView,
          syncedAt: !denied && old?.api === client && old.id === id ? old.syncedAt : undefined,
          error: message(err),
          denied,
        }));
        timer = window.setTimeout(poll, 5000);
      } finally {
        pending = false;
        if (refreshRequested && !signal.aborted) {
          refreshRequested = false;
          window.clearTimeout(timer);
          timer = window.setTimeout(poll, 0);
        }
      }
    }
    const refreshBoard = () => void poll();
    refreshRef.current = refreshBoard;
    refreshBoard();
    window.addEventListener("online", refreshBoard);
    if (!desktop) window.addEventListener("offline", markOffline);
    return () => {
      refreshRef.current = undefined;
      controller.abort();
      window.clearTimeout(timer);
      window.clearTimeout(streamTimer);
      window.removeEventListener("online", refreshBoard);
      if (!desktop) window.removeEventListener("offline", markOffline);
    };
  }, [api, id, initialBoard]);
  const current = snapshot?.api === api && snapshot.id === id ? snapshot : undefined;
  return {
    view: current?.view ?? emptyView,
    loading: !!api && !!id && !current,
    loadingDetails: current?.loadingDetails ?? false,
    error: current?.error ?? "",
    denied: current?.denied ?? false,
    syncedAt: current?.syncedAt,
    refresh,
  };
}

function OfflineTaskSnapshot({ tasks, syncedAt }: { tasks: HubTask[]; syncedAt?: string }) {
  return <Stack component="section" aria-label="只读任务缓存" spacing={1.5}>
    <Typography variant="h6">只读任务缓存</Typography>
    {syncedAt ? <Typography variant="body2" color="text.secondary">最后同步 {dateTime(syncedAt)}。连接恢复后自动更新。</Typography>
      : <Typography color="text.secondary">尚无可显示的任务缓存。</Typography>}
    {tasks.length > 0 && <Stack component="ul" spacing={1} sx={{ listStyle: "none", p: 0, m: 0 }}>
      {tasks.map((task) => <Card component="li" variant="outlined" key={task.id}>
        <CardContent>
          <Stack direction="row" spacing={1} useFlexGap sx={{ alignItems: "baseline", flexWrap: "wrap" }}>
            <Typography variant="subtitle2" sx={{ overflowWrap: "anywhere" }}>{taskTitle(task)}</Typography>
            <Typography variant="caption" color="text.secondary">{labels[task.status]}</Typography>
          </Stack>
        </CardContent>
      </Card>)}
    </Stack>}
  </Stack>;
}

function TaskDialog({
  api,
  project,
  scope,
  task,
  plan,
  timeline,
  canReview,
  canDispatch,
  owner,
  agents,
  tasks,
  onSelect,
  onClose,
  onReview,
  refresh,
  openRun,
  inbox,
}: {
  api: HubApi;
  project: string;
  scope: ReviewScope;
  task: HubTask;
  plan?: HubPlan;
  timeline: HubEvent[];
  canReview: boolean;
  canDispatch: boolean;
  owner: boolean;
  agents: HubAgent[];
  tasks: HubTask[];
  onSelect(id: string): void;
  onClose(): void;
  onReview(): void;
  refresh(): void;
  openRun?: (run: HubDispatchSummary) => void;
  inbox?: { item: HubInboxItem; controller: InboxController; actorId: string; settled(): void };
}) {
  const { t } = useShell();
  const inboxPanel = useRef<HTMLDivElement>(null);
  const [dispatchAgent, setDispatchAgent] = useState<string | null>();
  const dispatchApi = useMemo(() => dispatchAgent ? desktopDispatchApi(project, dispatchAgent) : undefined, [project, dispatchAgent]);
  const [detailState, setDetailState] = useState<{
    version: number | undefined;
    value: HubTaskDetail;
  }>();
  const [note, setNote] = useState("");
  const [error, setError] = useState("");
  const [saving, setSaving] = useState(false);
  const [pendingReview, setPendingReview] = useState(() => canReview ? readPendingTaskReview(scope, project, task.id) : undefined);
  const reviewing = useRef(false);
  const lastEvent = timeline.at(-1)?.cursor;
  const detail =
    detailState?.version === lastEvent &&
    detailState?.value.id === task.id &&
    detailState.value.attempt === task.attempt
      ? detailState.value
      : undefined;
  const submissionRevision =
    detail?.status === "review" ? detail.submission_revision : undefined;
  const linkedReview = inbox?.item.kind === "hub_review" ? inbox.item.review : undefined;
  const currentReview = !linkedReview || submissionRevision === linkedReview.submission_revision;
  const canSubmitReview = canReview && currentReview;
  const authorName = (id: string) =>
    agents.find((agent) => agent.agent_id === id)?.name ??
    (id === "system" ? "系统" : id);
  const claimant = agents.find((item) => item.agent_id === task.claimed_by);
  useEffect(() => {
    const controller = new AbortController();
    api
      .task(project, task.id, { signal: controller.signal })
      .then((value) => setDetailState({ version: lastEvent, value }))
      .catch((err: unknown) => {
        if (!controller.signal.aborted) setError(message(err));
      });
    return () => controller.abort();
  }, [api, project, task.id, task.attempt, task.status, lastEvent]);
  useEffect(() => {
    if (inbox) inboxPanel.current?.scrollIntoView({ block: "nearest" });
  }, [inbox?.item.key, submissionRevision]);
  function review(verdict: "approve" | "reject") {
    const feedback = note.trim();
    if (!canSubmitReview || !submissionRevision || pendingReview || reviewing.current || (verdict === "reject" && !feedback)) return;
    const command: PendingTaskReview = {
      project, task_id: task.id, verdict, note: feedback, expected_submission_revision: submissionRevision,
      review_request_id: newRequestID("review"),
    };
    storePendingTaskReview(scope, command);
    setPendingReview(command);
    void submitReview(command);
  }

  async function submitReview(command: PendingTaskReview) {
    if (!canSubmitReview || reviewing.current ||
        linkedReview && command.expected_submission_revision !== linkedReview.submission_revision) return;
    reviewing.current = true;
    setSaving(true);
    setError("");
    try {
      const receipt = await api.review(command);
      if (receipt?.id !== command.task_id || receipt.status !== (command.verdict === "approve" ? "done" : "todo")) {
        throw new MantisSdkError("protocol", "审核应答与原请求不一致。");
      }
      clearPendingTaskReview(scope, command);
      setPendingReview(undefined);
      if (inbox?.item.kind === "hub_review") inbox.settled();
      else onReview();
    } catch (err) {
      if (!writeMayHaveCommitted(err)) {
        clearPendingTaskReview(scope, command);
        setPendingReview(undefined);
      }
      setError(message(err));
    } finally {
      reviewing.current = false;
      setSaving(false);
    }
  }
  return (
    <Dialog
      open
      onClose={onClose}
      maxWidth="sm"
      fullWidth
      aria-labelledby="task-title"
    >
      <DialogTitle id="task-title">{taskTitle(task)}</DialogTitle>
      <DialogContent dividers>
        <Stack spacing={2}>
          {error && <Alert severity="error">{error}</Alert>}
          {inbox?.item.kind === "agent_question" && <Box ref={inboxPanel}>
            <InboxQuestionPanel controller={inbox.controller} item={inbox.item}
              canAnswer={inbox.actorId === inbox.item.question.recipient_id} settled={inbox.settled} />
          </Box>}
          {linkedReview && <Box ref={inboxPanel}>
            <Typography variant="subtitle2">{t("Hub 审核", "Hub review")}</Typography>
            <Typography variant="body2" color="text.secondary">
              {t(`提交修订 ${linkedReview.submission_revision}`, `Submission revision ${linkedReview.submission_revision}`)}
            </Typography>
            {detail && !currentReview && <Alert severity="info">{t("此提交修订已变更或完成。", "This submission revision has changed or been reviewed.")}</Alert>}
          </Box>}
          {canSubmitReview && pendingReview && (
            <Alert severity="warning" action={(
              <Button color="inherit" size="small" disabled={saving} onClick={() => void submitReview(pendingReview)}>重试原审核</Button>
            )}>提交版本 {pendingReview.expected_submission_revision} 的{pendingReview.verdict === "approve" ? "批准" : "打回"}决定待核对。</Alert>
          )}
          {task.spec_sync_status === "conflict" && (
            <Alert severity="warning">tasks.md 与已批准的任务不匹配。请核对工作区后重新同步。</Alert>
          )}
          <Box>
            <Chip label={labels[task.status]} size="small" />{" "}
            <Typography component="span" variant="body2">
              {task.mvp_stage?.name ?? "未分配阶段"} · {task.change} · {task.spec_key} · 尝试 {task.attempt}
            </Typography>
          </Box>
          {plan?.goal && (
            <Box>
              <Typography variant="subtitle2">计划目标</Typography>
              <Typography variant="body2" sx={{ whiteSpace: "pre-wrap" }}>{plan.goal}</Typography>
            </Box>
          )}
          {task.claimed_by && (
            <Box>
              <Typography variant="subtitle2">当前认领</Typography>
              <Typography variant="body2">
                {authorName(task.claimed_by)}
                {claimant && ` · ${presenceLabels[claimant.state] ?? claimant.state}`}
              </Typography>
              {task.lease_until && <Typography variant="caption">租约截止 {dateTime(task.lease_until)}</Typography>}
            </Box>
          )}
          <TaskDependencyGraph task={task} tasks={tasks} onSelect={onSelect} />
          {task.spec_sync_status === "pending" && <Typography variant="body2">等待回写 tasks.md</Typography>}
          {task.spec_sync_status === "synced" && <Typography variant="body2">已同步 tasks.md</Typography>}
          {desktop && owner && (task.spec_sync_status === "pending" || task.spec_sync_status === "conflict") && (
            <DesktopChecklistWriteback project={project} change={task.change} taskId={task.id} refresh={refresh} />
          )}
          {desktop && owner && <DesktopDispatchCredential project={project} agent={dispatchAgent} onChange={setDispatchAgent} />}
          <TaskDispatchPanel key={dispatchAgent ?? "default"} api={api} dispatchApi={dispatchApi}
            dispatchScope={dispatchAgent ? [scope[0], dispatchAgent] : scope}
            project={project} task={task} owner={owner} canDispatch={canDispatch || Boolean(dispatchApi)} scope={scope} openRun={openRun} />
          {detail?.documents?.some((doc) => doc.task_id === task.id) && (
            <Stack spacing={1}>
              <Typography variant="subtitle2">任务文档</Typography>
              <DocumentsPanel api={api} project={project} initialTask={task.id} plans={[]} tasks={[]} />
            </Stack>
          )}
          {detail?.snapshot && (
            <Box>
              <Typography variant="subtitle2">交接快照{detail.snapshot_author && ` · ${authorName(detail.snapshot_author)}`}</Typography>
              {detail.snapshot.summary && <Typography variant="body2" sx={{ whiteSpace: "pre-wrap" }}>{detail.snapshot.summary}</Typography>}
              <Typography variant="body2" sx={{ whiteSpace: "pre-wrap" }}>
                下一步 · {" "}
                {detail.snapshot.next_step}
              </Typography>
              {detail.snapshot.repo && <Typography variant="caption" sx={{ display: "block", overflowWrap: "anywhere" }}>{detail.snapshot.repo}</Typography>}
              {(detail.snapshot.branch || detail.snapshot.commit) && (
                <Typography variant="caption" sx={{ display: "block", overflowWrap: "anywhere" }}>
                  {[detail.snapshot.branch, detail.snapshot.commit].filter(Boolean).join(" · ")}
                </Typography>
              )}
              {detail.snapshot.artifacts?.map((path, index) => (
                <Typography key={`${index}:${path}`} variant="caption" sx={{ display: "block", overflowWrap: "anywhere" }}>{path}</Typography>
              ))}
            </Box>
          )}
          {!!detail?.notes.length && (
            <Box>
              <Typography variant="subtitle2" gutterBottom>
                交接与审核笔记
              </Typography>
              {detail.notes.map((entry) => (
                <Box key={entry.id} sx={{ mb: 1 }}>
                  <Typography variant="caption" color="text.secondary">
                    {authorName(entry.author)} · {dateTime(entry.created_at)}
                  </Typography>
                  <Typography sx={{ whiteSpace: "pre-wrap" }}>
                    {entry.body}
                  </Typography>
                </Box>
              ))}
            </Box>
          )}
          <Box>
            <Typography variant="subtitle2" gutterBottom>
              任务时间线
            </Typography>
            {timeline.length ? (
              [...timeline].reverse().map((event) => (
                <Typography
                  variant="body2"
                  key={event.cursor}
                  color="text.secondary"
                >
                  {dateTime(event.at)} ·{" "}
                  {timelineLabels[event.kind] ?? event.kind} ·{" "}
                  {authorName(event.actor)}
                </Typography>
              ))
            ) : (
              <Typography variant="body2" color="text.secondary">
                暂无事件
              </Typography>
            )}
          </Box>
          {canSubmitReview && task.status === "review" && !pendingReview && (
            <TextField
              label="审核意见"
              multiline
              minRows={2}
              value={note}
              onChange={(event) => setNote(event.target.value)}
              fullWidth
            />
          )}
        </Stack>
      </DialogContent>
      <DialogActions>
        <Button onClick={onClose}>{inbox ? t("返回待处理", "Back to action inbox") : t("关闭", "Close")}</Button>
        {canSubmitReview && task.status === "review" && !pendingReview && (
          <>
            <Button
              color="error"
              disabled={saving || !submissionRevision || !note.trim()}
              onClick={() => void review("reject")}
            >
              打回
            </Button>
            <Button
              variant="contained"
              disabled={saving || !submissionRevision}
              onClick={() => void review("approve")}
            >
              审核通过
            </Button>
          </>
        )}
      </DialogActions>
    </Dialog>
  );
}

function MemoryPanel({ api, project }: { api: HubApi; project: string }) {
  const [query, setQuery] = useState("");
  const [entries, setEntries] = useState<HubMemory[] | null>(null);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const [history, setHistory] = useState<{ key: string; items: HubMemory[] }>();
  async function search(event: FormEvent) {
    event.preventDefault();
    setError("");
    setHistory(undefined);
    setPending(true);
    try {
      setEntries(await api.searchMemory(project, query));
    } catch (err) {
      setError(message(err));
    } finally {
      setPending(false);
    }
  }
  async function openHistory(entry: HubMemory) {
    setError("");
    setPending(true);
    try {
      const items = await api.memoryHistory(project, entry);
      setHistory({ key: entry.key, items: items.filter((item) => item.owner === entry.owner && item.task_id === entry.task_id) });
    } catch (err) {
      setError(message(err));
    } finally {
      setPending(false);
    }
  }
  return (
    <Stack spacing={2}>
      <Stack component="form" direction="row" spacing={1} onSubmit={search}>
        <TextField
          size="small"
          label="搜索项目记忆"
          value={query}
          onChange={(event) => setQuery(event.target.value)}
        />
        <Button variant="contained" type="submit" disabled={pending}>
          搜索
        </Button>
      </Stack>
      {error && <Alert severity="error">{error}</Alert>}
      {entries?.length === 0 && (
        <Typography color="text.secondary">没有匹配的记忆</Typography>
      )}
      {entries?.map((entry) => (
        <Card
          variant="outlined"
          key={`${entry.scope}/${entry.task_id}/${entry.key}/${entry.owner}`}
        >
          <CardContent>
            <Typography variant="subtitle2">{entry.key}</Typography>
            <Typography variant="caption" color="text.secondary">
              {entry.scope} · v{entry.version} · {entry.author}
            </Typography>
            <Typography
              sx={{ whiteSpace: "pre-wrap", overflowWrap: "anywhere", mt: 1 }}
            >
              {entry.body}
            </Typography>
            <Button size="small" disabled={pending} sx={{ mt: 0.5 }} onClick={() => openHistory(entry)}>查看历史</Button>
          </CardContent>
        </Card>
      ))}
      <Dialog open={!!history} onClose={() => setHistory(undefined)} fullWidth maxWidth="sm" aria-labelledby="memory-history-title">
        <DialogTitle id="memory-history-title">记忆历史 · {history?.key}</DialogTitle>
        <DialogContent dividers>
          <Stack spacing={1.5}>
            {history?.items.map((item) => (
              <Box key={item.version}>
                <Typography variant="subtitle2">v{item.version} · {item.author}</Typography>
                <Typography variant="body2" sx={{ whiteSpace: "pre-wrap", overflowWrap: "anywhere" }}>{item.body}</Typography>
              </Box>
            ))}
          </Stack>
        </DialogContent>
        <DialogActions><Button onClick={() => setHistory(undefined)}>关闭</Button></DialogActions>
      </Dialog>
    </Stack>
  );
}

function App({ team }: { team?: TeamWorkspaceContext } = {}) {
  const teamContext = useRef(team);
  teamContext.current = team;
  const { t } = useShell();
  const [token, setToken] = useState("");
  const [api, setApi] = useState<ReturnType<typeof clientFor> | null>(null);
  const [boardWrites, setBoardWrites] = useState<BoardWrites>();
  const [who, setWho] = useState<HubIdentity>();
  const [projects, setProjects] = useState<HubProject[]>([]);
  const [project, setProject] = useState("");
  const [connecting, setConnecting] = useState(desktop);
  const [endpoint, setEndpoint] = useState("");
  const [error, setError] = useState("");
  const [tab, setTab] = useState(currentView);
  const [routeHash, setRouteHash] = useState(() => location.hash);
  const [linkedTask, setLinkedTask] = useState<{ ref: TaskLinkRef; href: string; scope: string }>();
  const [inboxDestination, setInboxDestination] = useState<InboxDestination>();
  const [inboxView, setInboxView] = useState<{ scope: string; value: InboxViewState }>();
  const [inboxError, setInboxError] = useState("");
  const [hubConnectionRevision, setHubConnectionRevision] = useState(0);
  useEffect(() => {
    const update = () => { setTab(currentView()); setRouteHash(location.hash); };
    window.addEventListener("hashchange", update);
    return () => window.removeEventListener("hashchange", update);
  }, []);
  const [selected, setSelected] = useState("");
  const [add, setAdd] = useState(false);
  const [id, setID] = useState("");
  const [unblock, setUnblock] = useState<HubProject["deps_unblock_on"]>("done");
  const [creating, setCreating] = useState(false);
  const [pendingProject, setPendingProject] = useState<PendingProjectCreation>();
  const projectWriteInFlight = useRef(false);
  const initialBoard = useRef<InitialBoard>(undefined);
  const { view, loading, loadingDetails, error: syncError, denied, syncedAt, refresh } = useProject(api, project, initialBoard);
  const offline = Boolean(syncError) && !denied;
  useEffect(() => {
    if (offline || denied) { setSelected(""); setAdd(false); }
  }, [offline, denied]);
  useEffect(() => {
    if (desktop && api && project) void invoke("select_desktop_project", { project }).catch(() => undefined);
  }, [api, project]);
  const inbox = useActionInbox(api, project, !!api && !!who && !connecting && !denied &&
    (!team || team.project === project), hubConnectionRevision);
  const inboxScope = JSON.stringify([inbox.hubSessionKey, project, inbox.scope?.execution?.address,
    inbox.scope?.execution?.sessionKey, inbox.scope?.execution?.actorId, inbox.scope?.execution?.projectId]);
  const liveInboxScope = useRef(inboxScope);
  liveInboxScope.current = inboxScope;
  const fromInbox = isInboxDestination(routeHash);
  const opened = inboxDestination?.href === routeHash ? inboxDestination : undefined;
  const openedItem = opened?.item;
  const destinationMatches = !!opened && !!inbox.scope && opened.hubSessionKey === inbox.scope.hubSessionKey && opened.item.project === project &&
    (!("target" in opened.item) || (opened.item.target.address === inbox.scope.execution?.address &&
      opened.item.target.sessionKey === inbox.scope.execution?.sessionKey &&
      opened.item.target.actorId === inbox.scope.execution?.actorId &&
      (!inbox.scope.execution?.projectId || opened.item.target.projectId === inbox.scope.execution.projectId)));
  const focusedTask = destinationMatches && openedItem && !("target" in openedItem) ? openedItem : undefined;
  const taskId = focusedTask ? (focusedTask.kind === "agent_question" ? focusedTask.question.task_id : focusedTask.review.task_id) : "";
  const originalTask = useQuery(useCallback(async (signal: AbortSignal) => {
    if (!api || !taskId || offline) return;
    const result: HubTaskDetail & { project?: string } = await api.task(project, taskId, { signal });
    if (result.id !== taskId || result.project !== project) throw new Error("Task scope changed");
    return result;
  }, [api, project, taskId, offline, inbox.hubSessionKey]));
  const scopedLinks = !!team;
  const linkAudience = team?.projects ?? projects;
  const linkProjects = useMemo(() => linkAudience.map(item => item.id), [linkAudience]);
  const linkScope = JSON.stringify([boardWrites?.scope, hubConnectionRevision]);
  const canReadLinks = !!api && !!who && !connecting && !offline && !denied && boardWrites?.api === api &&
    linkProjects.includes(project) && (team ? team.project === project : who.owner);
  const currentLinks = useRef({ canReadLinks, api, scope: linkScope, project, teamProject: team?.project });
  currentLinks.current = { canReadLinks, api, scope: linkScope, project, teamProject: team?.project };
  const readLinkTarget = useCallback(async (ref: TaskLinkRef, signal: AbortSignal): Promise<LinkedTaskDetail> => {
    if (!api) throw new Error("Hub connection changed");
    return (scopedLinks ? clientFor("", ref.project) : api).task(ref.project, ref.task_id, { signal });
  }, [api, scopedLinks]);
  const openLinkTarget = useCallback((ref: TaskLinkRef, sourceHash: string) => {
    const live = currentLinks.current;
    if (!live.canReadLinks || live.api !== api || live.scope !== linkScope || live.project !== project ||
      location.hash !== sourceHash || !linkProjects.includes(ref.project)) return;
    const href = viewHref("tasks", ref.project);
    setLinkedTask({ ref, href, scope: linkScope });
    setSelected("");
    if (!live.teamProject) setProject(ref.project);
    setRouteHash(href);
    setTab("tasks");
    location.hash = href;
  }, [api, linkScope, linkProjects, project]);
  useEffect(() => {
    if (linkedTask && (linkedTask.href !== routeHash || linkedTask.scope !== linkScope)) setLinkedTask(undefined);
  }, [linkedTask, routeHash, linkScope]);
  const openedLink = canReadLinks && linkedTask?.href === routeHash &&
    linkedTask.ref.project === project && linkedTask.scope === linkScope ? linkedTask.ref : undefined;
  const linkedOriginal = useQuery(useCallback(async (signal: AbortSignal) => {
    if (!api || !openedLink) return;
    const result: LinkedTaskDetail = await api.task(project, openedLink.task_id, { signal });
    if (result.project !== project || result.id !== openedLink.task_id) throw new Error("Task scope changed");
    return result;
  }, [api, project, openedLink]));
  const task = focusedTask ? originalTask.value : openedLink ? linkedOriginal.value :
    fromInbox ? undefined : view.tasks.find((entry) => entry.id === selected);
  const owner = who?.owner ?? false;
  const canEdit = owner || who?.scope === "write" || who?.scope === "admin";
  const canReview = owner || who?.reviewer === true;
  const selectedTab = (tab === "audit" && !owner) || (tab === "review" && !canReview) ? "tasks" : tab;
  const taskEvents = useMemo(
    () => view.events.filter((entry) => entry.task_id === (taskId || openedLink?.task_id || selected)),
    [view.events, selected, taskId, openedLink],
  );
  const ruleEvent = useMemo(() => view.events.reduce<number | undefined>((latest, { kind, cursor }) =>
    kind === "rule.released" || kind === "rule.synced" || kind === "project.rules_changed" || kind === "rule.grant_changed" || kind === "rule.draft_changed" ? cursor : latest,
  undefined), [view.events]);
  const registrationEvent = useMemo(() => view.events.reduce<number | undefined>((latest, event) =>
    event.kind.startsWith("registration_") ? event.cursor : latest, undefined), [view.events]);

  const connect = useCallback(async (secret: string) => {
    setConnecting(true);
    setError("");
    try {
      const context = teamContext.current;
      const next = clientFor(secret, context?.project);
      initialBoard.current = undefined;
      if (!desktop) {
        try {
          const { identity, projects: audience, board } = await next.boardBootstrap();
          const visible = context?.projects ?? audience;
          const first = audience[0]?.id ?? "";
          if (first && board) initialBoard.current = { api: next, project: first, board };
          setWho(identity);
          setProjects(visible);
          const linked = parseTaskLink(location.hash)?.project ?? (teamPortal ? parseRoute(location.hash).hubProject : "");
          setProject(context?.project ?? visible.find(item => item.id === linked)?.id ?? first);
          setSelected("");
          const writes = loadBoardWrites(next, webBase, identity, visible);
          setBoardWrites(writes);
          setPendingProject(identity.owner ? readPendingProjectCreation(writes.scope) : undefined);
          setApi(next);
          setToken("");
          return;
        } catch (err) {
          if (!(err instanceof MantisSdkError) || err.status !== 404) throw err;
        }
      }
      let hubScope = webBase;
      if (desktop) {
        const info = await invoke<{ address: string; data_dir: string }>("local_connection_info");
        setEndpoint(info.address);
        hubScope = `desktop:${info.data_dir}`;
      }
      const [identity, audience, savedProject] = await Promise.all([
        next.whoami(),
        next.projects(),
        desktop ? invoke<string | null>("desktop_selected_project").catch(() => null) : null,
      ]);
      const visible = context?.projects ?? audience;
      setWho(identity);
      setProjects(visible);
      const linked = parseTaskLink(location.hash)?.project ?? (combinedExecution ? parseRoute(location.hash).hubProject : "");
      setProject(context?.project ?? visible.find(item => item.id === linked)?.id ?? visible.find(item => item.id === savedProject)?.id ?? visible[0]?.id ?? "");
      setSelected("");
      const writes = loadBoardWrites(next, hubScope, identity, visible);
      setBoardWrites(writes);
      setPendingProject(identity.owner ? readPendingProjectCreation(writes.scope) : undefined);
      setApi(next);
      setToken("");
    } catch (err) {
      setError(message(err));
    } finally {
      setConnecting(false);
    }
  }, []);
  useEffect(() => {
    if (desktop || team?.project) void connect("");
  }, [connect, team?.project]);

  useEffect(() => {
    if (team || !api) return;
    const sync = () => {
      const scoped = parseTaskLink(location.hash)?.project ?? (teamPortal ? parseRoute(location.hash).hubProject : "");
      if (scoped && scoped !== project && projects.some(item => item.id === scoped)) {
        setProject(scoped);
        setSelected("");
      }
    };
    window.addEventListener("hashchange", sync);
    return () => window.removeEventListener("hashchange", sync);
  }, [api, project, projects, team]);

  function rememberBoardWrite(command: BoardCommand, next?: PendingBoardWrite) {
    if (!boardWrites || boardWrites.api !== api) return;
    const requestID = command.input.request_id;
    const commandProject = command.input.project;
    if (next?.status === "sending") storeBoardCommand(boardWrites.scope, command);
    if (!next) clearBoardCommand(boardWrites.scope, commandProject, requestID);
    setBoardWrites((current) => {
      if (!current || current.api !== api) return current;
      if (next?.status !== "sending" && current.projects.get(commandProject)?.command.input.request_id !== requestID) return current;
      const projects = new Map(current.projects);
      if (next) projects.set(commandProject, next);
      else projects.delete(commandProject);
      return { ...current, projects };
    });
  }

  function createProject(event: FormEvent) {
    event.preventDefault();
    if (pendingProject || !projectIDPattern.test(id.trim())) return;
    void submitProjectCreation({ project: { id: id.trim(), deps_unblock_on: unblock }, requestId: newRequestID("project") });
  }

  async function submitProjectCreation(command: PendingProjectCreation) {
    if (!owner || !api || boardWrites?.api !== api || offline || denied || projectWriteInFlight.current) return;
    projectWriteInFlight.current = true;
    const { scope } = boardWrites;
    storePendingProjectCreation(scope, command);
    setPendingProject(command);
    setCreating(true);
    setError("");
    try {
      const item = await api.createProject(command.project, command.requestId);
      if (item?.id !== command.project.id || item.deps_unblock_on !== command.project.deps_unblock_on) {
        throw new MantisSdkError("protocol", "项目创建应答与原请求不一致。");
      }
      clearPendingProjectCreation(scope, command.requestId);
      setPendingProject(undefined);
      const visible = await api.projects().catch(() => undefined);
      setProjects((current) => {
        const projects = visible ?? current;
        return projects.some((entry) => entry.id === item.id) ? projects : [...projects, item];
      });
      setProject(item.id);
      setSelected("");
      setAdd(false);
      setID("");
    } catch (err) {
      if (writeMayHaveCommitted(err)) {
        setAdd(false);
      } else {
        clearPendingProjectCreation(scope, command.requestId);
        setPendingProject(undefined);
      }
      setError(message(err));
    } finally {
      projectWriteInFlight.current = false;
      setCreating(false);
    }
  }

  function openInboxItem(item: ActionInboxItem) {
    setInboxError("");
    if (!inbox.scope || item.project !== project) return;
    let href: string | undefined;
    if ("target" in item) {
      const execution = inbox.scope.execution;
      if (execution?.address === item.target.address && execution.sessionKey === item.target.sessionKey && execution.actorId === item.target.actorId &&
          (!execution.projectId || item.target.projectId === execution.projectId)) {
        href = inboxRunHref(project, item.target.projectId, item.target.address, item.run.runId,
          item.run.nodeId ?? "", item.kind === "execution_approval");
      }
    } else {
      href = item.kind === "agent_question" ? inboxHubTaskHref(project, item.question.task_id, item.question.question_id)
        : inboxHubTaskHref(project, item.review.task_id);
    }
    if (!href) {
      setInboxError(t("无法定位该事项，请刷新收件箱。", "This item could not be located. Refresh the inbox."));
      return;
    }
    setSelected("");
    setInboxDestination({ href, item, hubSessionKey: inbox.hubSessionKey });
    location.hash = href;
  }

  function returnToInbox() {
    setSelected("");
    location.hash = inboxHref(project);
  }

  function inboxActionSettled() {
    if (liveInboxScope.current !== inboxScope || location.hash !== opened?.href) return;
    refresh();
    void inbox.controller?.refresh().catch(() => undefined);
    returnToInbox();
  }

  const runInboxFocus = destinationMatches && openedItem && "target" in openedItem && inbox.controller ? {
    kind: openedItem.kind,
    actorId: openedItem.target.actorId,
    runRevision: openedItem.run.runRevision,
    executionGeneration: openedItem.run.executionGeneration,
    node: openedItem.run.nodeId,
    expected: openedItem.run.expected,
    returnToInbox,
    settled: inboxActionSettled,
    acknowledge: openedItem.kind === "failed_run" && openedItem.run.allowedActions.includes("acknowledge_failure") ?
      (signal: AbortSignal) => inbox.controller!.acknowledgeFailure(openedItem, signal) : undefined,
  } : undefined;

  function openRun(run: HubDispatchSummary) {
    if (!run.run_url || !run.run_id || !run.platform_project || !muiRunHref(run.run_url, run.run_id, run.platform_project)) return;
    setSelected("");
    refresh();
    window.location.hash = workbenchHref(project, run.platform_project, "runs", run.run_id, run.request_id, run.run_url);
  }

  return (
    <>
      <MantisHeader
        active={tab === "execution" ? "execution" : tab === "inbox" ? "inbox" : "hub"}
        hubHref={viewHref("tasks", project)}
        executionHref={viewHref("execution", project)}
        inbox={api && project && !denied ? { href: inboxHref(project), loaded: inbox.state?.count.loaded } : undefined}
      >
          {desktop && <TeamWorkspace />}
          {team?.consoleSessions && team.login && <PortalConsoleSessions key={`${team.login}:${team.project}`} project={team.project} />}
          {desktop && <LocalConnectionSettings project={project || undefined} onHubRestart={() => {
            if (api) { setHubConnectionRevision(value => value + 1); refresh(); }
            else void connect("");
          }} />}
          {api && (
            <>
              {endpoint && (
                <Typography
                  variant="caption"
                  sx={{ display: { xs: "none", sm: "block" } }}
                  color="text.secondary"
                >
                  {endpoint}
                </Typography>
              )}
              <Typography variant="body2" color="text.secondary">
                {who?.name}
              </Typography>
              {!desktop && (
                <Button
                  disabled={creating}
                  onClick={() => {
                    if (team) {
                      void team.logout().catch(() => undefined);
                      return;
                    }
                    setApi(null);
                    setBoardWrites(undefined);
                    setPendingProject(undefined);
                    setAdd(false);
                    setID("");
                    setProject("");
                    setWho(undefined);
                    setError("");
                  }}
                >
                  {t("退出", "Sign out")}
                </Button>
              )}
            </>
          )}
      </MantisHeader>
      {!api ? (
        <Card
          variant="outlined"
          sx={{
            maxWidth: 420,
            mx: "auto",
            my: { xs: 4, md: 10 },
            width: "calc(100% - 32px)",
          }}
        >
          <CardContent>
            <Stack
              component="form"
              spacing={2}
              onSubmit={(event) => {
                event.preventDefault();
                void connect(token);
              }}
            >
              <Typography variant="h6">
                {desktop ? "本地 Hub" : "连接 Hub"}
              </Typography>
              {error && <Alert severity="error">{error}</Alert>}
              {desktop || team ? (
                connecting ? (
                  <CircularProgress size={24} />
                ) : (
                  <Button variant="contained" onClick={() => void connect("")}>
                    重试连接
                  </Button>
                )
              ) : (
                <>
                  <TextField
                    label="访问 Token"
                    type="password"
                    value={token}
                    onChange={(event) => setToken(event.target.value)}
                    autoComplete="off"
                    required
                  />
                  <Button
                    type="submit"
                    variant="contained"
                    disabled={connecting || !token.trim()}
                  >
                    连接
                  </Button>
                </>
              )}
            </Stack>
          </CardContent>
        </Card>
      ) : (
        <Box
          component="main"
          sx={{ maxWidth: 1720, mx: "auto", px: { xs: 2, md: 4 }, py: 3 }}
        >
          <Stack
            direction="row"
            spacing={1.5}
            useFlexGap
            sx={{ alignItems: "center", mb: 2, flexWrap: "wrap" }}
          >
            {projects.length > 0 && (
              <TextField
                select
                label="项目"
                size="small"
                value={project}
                sx={{ minWidth: 155 }}
                onChange={(event) => {
                  const target = event.target.value;
                  if (!team) setProject(target);
                  setSelected("");
                  setLinkedTask(undefined);
                  if (teamPortal || selectedTab === "execution" || parseTaskLink(routeHash)) window.location.hash = viewHref(selectedTab, target);
                }}
              >
                {projects.map((item) => (
                  <MenuItem value={item.id} key={item.id}>
                    {item.id}
                  </MenuItem>
                ))}
              </TextField>
            )}
            {owner && !offline && !denied && !loading && (
              <Button
                variant="outlined"
                disabled={creating || !!pendingProject}
                onClick={() => {
                  setError("");
                  setAdd(true);
                }}
              >
                新建项目
              </Button>
            )}
            {syncError && (
              <Alert severity="warning" action={offline && <Button size="small" onClick={refresh}>重试</Button>}>同步中断 · {syncError}</Alert>
            )}
          </Stack>
          {!add && error && <Alert severity="error" sx={{ mb: 2 }}>{error}</Alert>}
          {owner && pendingProject && !add && (
            <Alert severity="warning" sx={{ mb: 2 }} action={(
              <Button color="inherit" size="small" disabled={creating || offline || denied}
                onClick={() => void submitProjectCreation(pendingProject)}>重试原创建</Button>
            )}>项目 {pendingProject.project.id} 的创建结果待核对。</Alert>
          )}
          {!project && <Alert severity="info">暂无可访问项目</Alert>}
          {project && offline && selectedTab !== "inbox" && <OfflineTaskSnapshot tasks={view.tasks} syncedAt={syncedAt} />}
          {project && !denied && selectedTab === "inbox" && <>
            {inboxError && <Alert severity="warning" sx={{ mb: 2 }} onClose={() => setInboxError("")}>{inboxError}</Alert>}
            <ActionInboxPage key={inboxScope} snapshot={inbox.state} controller={inbox.controller} tasks={offline ? [] : view.tasks}
              view={inboxView?.scope === inboxScope ? inboxView.value : emptyInboxView}
              changeView={value => setInboxView({ scope: inboxScope, value })}
              open={openInboxItem} chooseProject={inbox.selectExecutionProject}
              retryExecutionConnection={inbox.retryExecutionConnection} />
          </>}
          {fromInbox && !destinationMatches && <Alert severity="info" action={
            <Button color="inherit" onClick={returnToInbox}>{t("返回待处理", "Back to action inbox")}</Button>
          }>{t("账号或项目范围已变更，请从待处理列表重新打开。", "The account or project scope changed. Reopen this item from the inbox.")}</Alert>}
          {focusedTask && !task && <LoadFeedback loading={originalTask.loading && !offline}
            error={originalTask.error || offline ? t("无法访问原任务。", "The original task is no longer available.") : undefined}
            retry={originalTask.refresh} />}
          {openedLink && !task && <LoadFeedback loading={linkedOriginal.loading}
            error={linkedOriginal.error ? t("无法访问原任务。", "The original task is unavailable.") : undefined}
            retry={linkedOriginal.refresh} />}
          {project && !denied && !offline && selectedTab !== "inbox" && (
            <>
              <Tabs
                value={selectedTab}
                onChange={(_event, next: ProjectView) => {
                  setTab(next);
                  window.location.hash = viewHref(next, project);
                }}
                variant="scrollable"
                scrollButtons="auto"
                sx={{ mb: 2, borderBottom: 1, borderColor: "divider" }}
                aria-label="项目视图"
              >
                <Tab value="tasks" label={t("任务看板", "Task board")} />
                <Tab value="agents" label="Agent" />
                <Tab value="plans" label={t("计划", "Plans")} />
                <Tab value="rules" label={t("规则", "Rules")} />
                <Tab value="documents" label={t("文档", "Documents")} />
                <Tab value="memory" label={t("项目记忆", "Memory")} />
                <Tab value="execution" label={t("执行平台", "Execution overview")} />
                <Tab value="activity" label={t("活动", "Activity")} />
                {owner && <Tab value="audit" label={t("审计", "Audit")} />}
                {canReview && <Tab value="review" label={t("审核队列", "Review queue")} />}
              </Tabs>
              {loading || (loadingDetails && selectedTab !== "tasks") ? (
                <LoadFeedback loading />
              ) : (
                <>
                  {selectedTab === "tasks" && (
                    <TaskBoard
                      key={project}
                      api={api}
                      project={project}
                      tasks={view.tasks}
                      plans={view.plans}
                      agents={view.agents}
                      owner={owner}
                      canEdit={canEdit}
                      pendingWrite={boardWrites?.api === api ? boardWrites.projects.get(project) : undefined}
                      onPendingWrite={rememberBoardWrite}
                      onSelect={setSelected}
                      refresh={refresh}
                    />
                  )}
                  {selectedTab === "agents" && boardWrites?.api === api && (
                    <AgentPanel key={JSON.stringify([...boardWrites.scope, project])} api={api} project={project} owner={owner} agents={view.agents}
                      session={boardWrites.scope} tasks={view.tasks} endpoint={desktop ? endpoint : webBase}
                      desktop={desktop} registrationEvent={registrationEvent} refresh={refresh} />
                  )}
                  {selectedTab === "plans" && (
                    <Stack spacing={1.25}>
                      <StageProgress key={project} tasks={view.tasks} plans={view.plans} api={api} owner={owner} project={project} refresh={refresh} />
                      {view.plans.length === 0 && (
                        <Typography color="text.secondary">
                          尚未导入计划
                        </Typography>
                      )}
                      {view.plans.map((plan) => (
                        <Card variant="outlined" key={plan.change}>
                          <CardContent>
                            <Typography variant="subtitle2">
                              {plan.change} · {plan.mvp_stage?.name ?? "未分配阶段"}
                            </Typography>
                            {plan.goal && (
                              <Typography sx={{ whiteSpace: "pre-wrap" }}>
                                {plan.goal}
                              </Typography>
                            )}
                            <Typography
                              variant="caption"
                              color="text.secondary"
                            >
                              {plan.task_count} 项任务 ·{" "}
                              {dateTime(plan.updated_at)}
                            </Typography>
                          </CardContent>
                        </Card>
                      ))}
                    </Stack>
                  )}
                  {selectedTab === "memory" && (
                    <MemoryPanel key={project} api={api} project={project} />
                  )}
                  {selectedTab === "rules" && <RulesPanel key={project} api={api} project={project}
                    owner={owner} ruleEvent={ruleEvent} />}
                  {selectedTab === "documents" && <DocumentsPanel key={project} api={api} project={project} plans={view.plans} tasks={view.tasks} />}
                  {selectedTab === "execution" && (!fromInbox || destinationMatches) && (combinedExecution ? (
                    desktop ? <DesktopExecution key={project} api={api} project={project} runs={view.runs} inboxFocus={runInboxFocus}
                      showBoard={() => { location.hash = viewHref("tasks", project); }}
                      openTask={id => { location.hash = viewHref("tasks", project); setSelected(id); }} />
                      : <PortalExecution key={project} api={api} project={project} runs={view.runs} sharedSession={Boolean(team)} inboxFocus={runInboxFocus}
                        showBoard={() => { location.hash = viewHref("tasks", project); }}
                        openTask={id => { location.hash = viewHref("tasks", project); setSelected(id); }} />
                  ) : <ExecutionOverview runs={view.runs} openTask={setSelected} />)}
                  {selectedTab === "review" && boardWrites?.api === api && (
                    <ReviewQueue key={JSON.stringify([...boardWrites.scope, project])} api={api} project={project}
                      scope={boardWrites.scope} tasks={view.tasks} onSelect={setSelected} refresh={refresh} />
                  )}
                  {selectedTab === "activity" && <>
                    {canReadLinks && <TaskLinkActivity key={JSON.stringify([linkScope, project])} api={api}
                      project={project} projects={linkProjects} scoped={scopedLinks} hash={routeHash}
                      readTask={readLinkTarget} openTask={openLinkTarget} />}
                    <ProjectEventLog key={project} audit={false} events={view.events} tasks={view.tasks} agents={view.agents} onSelect={setSelected} />
                  </>}
                  {selectedTab === "audit" && (
                    <ProjectAudit key={project} api={api} project={project} eventHead={view.events.at(-1)?.cursor} tasks={view.tasks}
                      agents={view.agents} onSelect={setSelected} />
                  )}
                </>
              )}
            </>
          )}
          {task && !offline && !denied && boardWrites?.api === api && (
            <TaskDialog
              key={JSON.stringify([...boardWrites.scope, project, task.id, focusedTask?.key])}
              api={api}
              project={project}
              scope={boardWrites.scope}
              task={task}
              plan={view.plans.find((entry) => entry.change === task.change)}
              timeline={taskEvents}
              agents={view.agents}
              canReview={canReview}
              canDispatch={!owner && canEdit}
              owner={owner}
              tasks={view.tasks}
              onSelect={id => { if (focusedTask) location.hash = viewHref("tasks", project); setLinkedTask(undefined); setSelected(id); }}
              openRun={combinedExecution ? openRun : undefined}
              inbox={focusedTask && inbox.controller && who ? { item: focusedTask, controller: inbox.controller, actorId: who.agent_id, settled: inboxActionSettled } : undefined}
              onClose={focusedTask ? returnToInbox : () => { setLinkedTask(undefined); setSelected(""); }}
              onReview={() => { setLinkedTask(undefined); setSelected((current) => current === task.id ? "" : current); refresh(); }}
              refresh={refresh}
            />
          )}
          <Dialog
            open={owner && add && !offline && !denied}
            onClose={() => { if (!creating) setAdd(false); }}
            aria-labelledby="new-project-title"
          >
            <Box component="form" onSubmit={createProject}>
              <DialogTitle id="new-project-title">新建项目</DialogTitle>
              <DialogContent>
                <Stack spacing={2} sx={{ pt: 1 }}>
                  {error && <Alert severity="error">{error}</Alert>}
                  <TextField
                    label="项目 ID"
                    required
                    disabled={creating}
                    error={id.trim() !== "" && !projectIDPattern.test(id.trim())}
                    value={id}
                    onChange={(event) => setID(event.target.value)}
                  />
                  <TextField
                    select
                    disabled={creating}
                    label="下游任务解锁时机"
                    value={unblock}
                    onChange={(event) =>
                      setUnblock(
                        event.target.value === "review" ? "review" : "done",
                      )
                    }
                  >
                    <MenuItem value="done">审核通过后</MenuItem>
                    <MenuItem value="review">提交审核后</MenuItem>
                  </TextField>
                </Stack>
              </DialogContent>
              <DialogActions>
                <Button disabled={creating} onClick={() => setAdd(false)}>取消</Button>
                <Button type="submit" variant="contained" disabled={creating || !projectIDPattern.test(id.trim())}>
                  创建
                </Button>
              </DialogActions>
            </Box>
          </Dialog>
        </Box>
      )}
    </>
  );
}

const root = document.getElementById("root");
if (!root) throw new Error("Missing Mantis application root");
createRoot(root).render(
  <MantisTheme>
    {teamPortal
      ? <PortalSession render={team => <App key={team?.project} team={team} />} />
      : <App />}
  </MantisTheme>,
);
