// SPDX-License-Identifier: GPL-3.0-only
import { useCallback, useEffect, useId, useRef, useState } from "react";
import { ExecutionDownload } from "./ExecutionDownload";
import { inboxRunIsCurrent } from "../actionInboxNavigation";
import type { InboxRunFocus } from "../actionInboxNavigation";
import type { FormEvent } from "react";
import type { Project, Run, RunLog, RunTelemetry, components } from "@mantis/sdk";
import {
  Alert, Box, Button, Chip, Dialog, DialogActions, DialogContent, DialogTitle, Divider,
  Link, MenuItem, Paper, Stack, Tab, Tabs, TextField, Typography,
} from "@mui/material";
import { DataTable, LoadFeedback, useShell } from "../Shell";
import { canWrite, executionApi, isDenied, runProject } from "./api";
import { adminJson, getRunnerDefaults } from "./admin/sdk";
import type { RunAction, Session } from "./api";
import { executionTransferSignal } from "./desktop";
import { clearDispatchAttempt, prepareDispatchAttempt } from "./dispatch-attempt";
import type { DispatchAttempt } from "./dispatch-attempt";
import { routeHref } from "./navigation";
import type { RunHref } from "./navigation";
import { errorText, useQuery } from "./query";

type Node = components["schemas"]["NodeRun"];
type Definition = components["schemas"]["WorkflowNode"];
type Artifact = components["schemas"]["Artifact"];
type Translate = ReturnType<typeof useShell>["t"];

const statuses: Record<string, [string, string]> = {
  queued: ["排队中", "Queued"], running: ["运行中", "Running"], waiting: ["等待中", "Waiting"],
  succeeded: ["已成功", "Succeeded"], failed: ["失败", "Failed"], cancelled: ["已取消", "Cancelled"],
  waiting_approval: ["待人工审批", "Awaiting approval"], waiting_retry: ["待重试", "Awaiting retry"],
  pending: ["待执行", "Pending"], skipped: ["已跳过", "Skipped"], paused: ["已暂停", "Paused"],
};
const terminal = (status: string) => ["succeeded", "failed", "cancelled"].includes(status);
const timestamp = (value?: string) => value && Number.isFinite(Date.parse(value)) ? new Date(value).toLocaleString() : "—";
function Status({ status }: { status?: string }) {
  const { t } = useShell();
  const pair = status ? statuses[status] : undefined;
  return <Chip size="small" label={pair ? t(...pair) : status || "—"}
    color={status === "failed" ? "error" : status === "succeeded" ? "success" :
      status === "running" ? "primary" : status?.startsWith("waiting") ? "warning" : "default"} variant="outlined" />;
}

export function Runs({ id, project, projects, session, approvals = false, expectedProject, node = "", runHref = routeHref, inboxFocus }: {
  id: string; project: string; projects: Project[]; session: Session; approvals?: boolean;
  expectedProject?: string; node?: string; runHref?: RunHref; inboxFocus?: InboxRunFocus;
}) {
  const { t } = useShell();
  const [search, setSearch] = useState("");
  const [status, setStatus] = useState("");
  const [create, setCreate] = useState(false);
  const [dispatch, setDispatch] = useState(false);
  const hubURL = document.querySelector<HTMLMetaElement>('meta[name="mantis-hub-web"]')?.content;
  const editable = projects.filter(item => canWrite(session, item));
  const runs = useQuery(useCallback((signal: AbortSignal) => id ? Promise.resolve([]) : executionApi.runsIn(project, { signal }), [id, project]), id ? 0 : 4000);
  const items = (runs.value ?? []).filter(run => (!approvals || run.status === "waiting") &&
    (!status || run.status === status) && [run.id, run.workflowId, run.workflowSnapshot?.name, run.input]
      .some(value => value?.toLocaleLowerCase().includes(search.trim().toLocaleLowerCase())));
  if (id) return <RunDetail key={JSON.stringify([id, expectedProject, node, session.user?.id, inboxFocus?.runRevision])} id={id} projects={projects}
    session={session} approvals={approvals} expectedProject={expectedProject} node={node} runHref={runHref} inboxFocus={inboxFocus} />;
  return (
    <Stack spacing={2}>
      {approvals && <Alert severity="info">{t("这里处理工作流人工关卡。Hub 任务审核在任务中心完成。", "Workflow gates are handled here. Hub task reviews stay in the Hub.")}</Alert>}
      <Stack direction={{ xs: "column", sm: "row" }} spacing={1}>
        <TextField size="small" type="search" label={t("搜索运行", "Search runs")} value={search} onChange={e => setSearch(e.target.value)} />
        {!approvals && <>
          <TextField select size="small" label={t("运行状态", "Run status")} value={status} sx={{ minWidth: 140 }} onChange={e => setStatus(e.target.value)}>
            <MenuItem value="">{t("全部状态", "All statuses")}</MenuItem>
            {["queued", "running", "waiting", "succeeded", "failed", "cancelled"].map(value =>
              <MenuItem key={value} value={value}>{t(...statuses[value])}</MenuItem>)}
          </TextField>
          {hubURL && <Button variant="outlined" onClick={() => setDispatch(true)}>{t("派发 Hub 任务", "Dispatch Hub task")}</Button>}
          {(project ? editable.some(item => item.id === project) : editable.length > 0) &&
            <Button variant="contained" onClick={() => setCreate(true)}>{t("发起运行", "Start run")}</Button>}
        </>}
      </Stack>
      <LoadFeedback loading={runs.loading} error={errorText(runs.error)} retry={runs.refresh} />
      {runs.value && (approvals ? <ApprovalQueue items={items} runHref={runHref} /> :
        <DataTable label={t("运行记录", "Runs")} items={items} rowKey={run => run.id} empty={t("没有匹配的运行", "No matching runs")} columns={[
          { label: t("运行", "Run"), render: run => <Link href={runHref("runs", run.id, runProject(run))}>{run.workflowSnapshot?.name || run.workflowId || run.id}</Link> },
          { label: t("运行编号", "Run ID"), render: run => <Typography variant="caption">{run.id}</Typography> },
          { label: t("状态", "Status"), render: run => <Status status={run.status} /> },
          { label: t("更新时间", "Updated"), render: run => timestamp(run.updatedAt) },
        ]} />)}
      {dispatch && hubURL && <Dialog open fullScreen onClose={() => setDispatch(false)} aria-labelledby="hub-dispatch-title">
        <DialogTitle id="hub-dispatch-title">{t("派发 Hub 任务", "Dispatch Hub task")}</DialogTitle>
        <Box component="iframe" src={hubURL} title={t("Hub 任务看板", "Hub task board")} sx={{ flex: 1, border: 0 }} />
        <DialogActions><Button onClick={() => setDispatch(false)}>{t("关闭", "Close")}</Button></DialogActions>
      </Dialog>}
      {create && <StartRun projects={editable} project={project} session={session} close={() => setCreate(false)} started={run => {
        setCreate(false); location.hash = routeHref("runs", run.id, runProject(run));
      }} />}
    </Stack>
  );
}

function ApprovalQueue({ items, runHref }: { items: Run[]; runHref: RunHref }) {
  const { t } = useShell();
  const ids = items.map(run => run.id).join("\n");
  const detail = useQuery(useCallback(async (signal: AbortSignal) => {
    const result = await Promise.allSettled(ids.split("\n").filter(Boolean).map(id => executionApi.runs.get(id, { signal })));
    const failure = result.find(row => row.status === "rejected" && !isDenied(row.reason));
    if (failure?.status === "rejected") throw failure.reason;
    return result.flatMap(row => row.status === "fulfilled" ? [row.value] : [])
      .flatMap(run => Object.entries(run.nodes ?? {}).flatMap(([id, node]) =>
        node?.status === "waiting_approval" ? [{ run, id, node }] : []));
  }, [ids]), 5000);
  return (
    <Stack spacing={2}>
      <LoadFeedback loading={detail.loading} error={errorText(detail.error)} retry={detail.refresh} />
      {detail.value && <DataTable label={t("工作流审批", "Workflow approvals")} items={detail.value}
        rowKey={row => row.run.id + "/" + row.id} empty={t("没有待审批的工作流节点", "No workflow gates awaiting approval")} columns={[
          { label: t("运行", "Run"), render: ({ run, id }) => <Link href={runHref("approvals", run.id, runProject(run), id)}>{run.workflowSnapshot?.name || run.id}</Link> },
          { label: t("人工关卡", "Human gate"), render: ({ run, id }) => <Link href={runHref("approvals", run.id, runProject(run), id)}>
            {run.workflowSnapshot?.nodes?.find(node => node.id === id)?.name || id}
          </Link> },
          { label: t("状态", "Status"), render: ({ node }) => <Status status={node.status} /> },
        ]} />}
    </Stack>
  );
}

export function StartRun({ projects, project, workflowId, session, close, started }: {
  projects: Project[]; project: string; workflowId?: string; session: Session; close(): void; started(run: Run): void;
}) {
  const { t } = useShell();
  const [projectId, setProject] = useState(project || projects[0]?.id || "");
  const [workflow, setWorkflow] = useState(workflowId ?? "");
  const [runnerChoice, setRunnerChoice] = useState<string>();
  const [input, setInput] = useState("");
  const [busy, setBusy] = useState(false);
  const latch = useRef(false);
  const pending = useRef<DispatchAttempt | undefined>(undefined);
  const fixedRunner = session.executionMode === "fixed-runner";

  const pendingStorageKey = "mantis.execution.pending-dispatch." + session.user?.id;
  const [error, setError] = useState("");
  const workflows = useQuery(useCallback((signal: AbortSignal) => executionApi.workflows.list({ signal }), []));
  const runners = useQuery(useCallback((signal: AbortSignal) =>
    adminJson<{ id: string; name?: string; status?: string; canUseInProject?: boolean }[]>({ action: "listRunners", projectId }, signal), [projectId]));
  const defaults = useQuery(useCallback((signal: AbortSignal) =>
    fixedRunner && projectId && session.user?.id ? getRunnerDefaults(projectId, signal) : Promise.resolve(undefined),
  [fixedRunner, projectId, session.user?.id]));
  const available = (workflows.value ?? []).filter(item => item.id &&
    (item.generic || item.shared || item.projectId === projectId || item.id === projects.find(p => p.id === projectId)?.workflowId) &&
    (!fixedRunner || (!item.generic && !item.autoSelectSandbox && item.sandboxProfileId)));
  const onlineRunners = (runners.value ?? []).filter(item =>
    item.status === "online" && (!fixedRunner || item.canUseInProject));
  const preferred = defaults.value?.projectRunnerMode === "auto" && session.runnerAutoAssignmentEnabled
    ? "project-auto" : onlineRunners.find(item => item.id === defaults.value?.runnerId)?.id ?? "";
  const runner = runnerChoice ?? preferred;
  const auto = fixedRunner && session.runnerAutoAssignmentEnabled && runner === "project-auto";
  const validWorkflow = available.some(item => item.id === workflow);
  const validRunner = onlineRunners.some(item => item.id === runner);
  const validTarget = validRunner || auto;
  async function submit(event: FormEvent) {
    event.preventDefault();
    if (latch.current || !projectId || !validWorkflow || (fixedRunner && !validTarget)) return;
    latch.current = true; setBusy(true); setError("");
    const request = auto ? { projectId, workflowId: workflow, assignment: "auto" as const, input } :
      { projectId, workflowId: workflow, runnerId: runner || undefined, input };
    try {
      let dispatchKey: string | undefined;
      if (fixedRunner) {
        pending.current = await prepareDispatchAttempt(pendingStorageKey, JSON.stringify(request), pending.current);
        dispatchKey = pending.current.dispatchKey;
      }
      const run = await executionApi.startRun(dispatchKey ? { ...request, dispatchKey } : request);
      if (dispatchKey) {
        pending.current = undefined;
        clearDispatchAttempt(pendingStorageKey, dispatchKey);
      }
      started(run);
    }
    catch (error) { setError(errorText(error) ?? ""); }
    finally { latch.current = false; setBusy(false); }
  }
  return (
    <Dialog open fullWidth onClose={busy ? undefined : close}>
      <Stack component="form" onSubmit={submit}>
        <DialogTitle>{t("发起运行", "Start run")}</DialogTitle>
        <DialogContent sx={{ display: "grid", gap: 2, pt: "12px !important" }}>
          {error && <Alert severity="error">{error}</Alert>}
          <LoadFeedback loading={workflows.loading} error={errorText(workflows.error)} retry={workflows.refresh} />
          <TextField select label={t("项目", "Project")} value={projectId} onChange={e => { setProject(e.target.value); setWorkflow(""); setRunnerChoice(undefined); }}>
            {projects.map(item => <MenuItem key={item.id} value={item.id}>{item.name}</MenuItem>)}
          </TextField>
          <TextField select label="LOOP" value={available.some(item => item.id === workflow) ? workflow : ""} onChange={e => setWorkflow(e.target.value)}>
            <MenuItem value="">{t("选择工作流", "Choose a workflow")}</MenuItem>
            {available.map(item => <MenuItem key={item.id} value={item.id}>{item.name}</MenuItem>)}
          </TextField>
          {fixedRunner && <LoadFeedback loading={runners.loading} error={errorText(runners.error)} retry={runners.refresh} />}
          <TextField required={fixedRunner} select label="Runner" value={fixedRunner && !validTarget ? "" : runner} onChange={e => setRunnerChoice(e.target.value)}>
            <MenuItem value="">{fixedRunner ? t("选择在线 Runner", "Choose an online Runner") : t("平台自动分配", "Automatic assignment")}</MenuItem>
            {fixedRunner && session.runnerAutoAssignmentEnabled && <MenuItem value="project-auto">{t("项目自动分配", "Project automatic assignment")}</MenuItem>}
            {onlineRunners.map(item => <MenuItem key={item.id} value={item.id}>{item.name || item.id}</MenuItem>)}
          </TextField>
          <TextField multiline minRows={3} label={t("运行输入", "Run input")} value={input} onChange={e => setInput(e.target.value)} />
        </DialogContent>
        <DialogActions>
          <Button disabled={busy} onClick={close}>{t("取消", "Cancel")}</Button>
          <Button disabled={busy || !validWorkflow || (fixedRunner && !validTarget)} type="submit" variant="contained">{t("确认发起", "Start execution")}</Button>
        </DialogActions>
      </Stack>
    </Dialog>
  );
}

type History = { logs: RunLog[]; telemetry: RunTelemetry[]; logsBefore?: number; telemetryBefore?: number };
type LiveState = History & { run?: Run; error?: unknown; reconnecting?: boolean; scopeRejected?: "project" | "node" };
const initial: LiveState = { logs: [], telemetry: [] };

function mergeRows<T extends { sequence?: number; id?: string }>(previous: T[], incoming: readonly T[]) {
  const rows = new Map(previous.map((item, index) => [item.sequence || item.id || `previous-${index}`, item]));
  incoming.forEach((item, index) => rows.set(item.sequence || item.id || `incoming-${index}`, item));
  return [...rows.values()].sort((a, b) => (a.sequence ?? 0) - (b.sequence ?? 0));
}
const latest = (rows: { sequence?: number }[]) => rows.reduce((last, item) => Math.max(last, item.sequence ?? 0), 0);

async function fillHistoryGap<T extends { sequence?: number }>(
  delta: readonly T[], cursor: number, load: (after: number) => Promise<{ rows: T[]; hasMore?: boolean; nextAfter?: number }>,
) {
  const before = delta.reduce((first, row) => row.sequence && row.sequence > cursor ? Math.min(first, row.sequence) : first, Infinity);
  if (!Number.isFinite(before) || before <= cursor + 1) return delta;
  const missing: T[] = [];
  let after = cursor;
  while (after < before - 1) {
    const page = await load(after);
    missing.push(...page.rows.filter(row => row.sequence !== undefined && row.sequence < before));
    if (!page.hasMore || !page.nextAfter || page.nextAfter <= after) break;
    after = page.nextAfter;
  }
  return [...missing, ...delta];
}

function newer(current: Run | undefined, incoming: Run) {
  if (!current) return incoming;
  if (current.revision !== undefined && incoming.revision !== undefined && incoming.revision < current.revision) return current;
  if (current.updatedAt && incoming.updatedAt && incoming.updatedAt < current.updatedAt) return current;
  return incoming;
}

function effectiveRunProject(run: Run) {
  const { effectiveProjectId } = run as Run & { effectiveProjectId?: unknown };
  return typeof effectiveProjectId === "string" ? effectiveProjectId : runProject(run);
}

function useLiveRun(id: string, expectedProject?: string, node = "") {
  const [view, update] = useState<LiveState>(initial);
  const [refresh, renew] = useState(0);
  const controller = useRef<AbortController | null>(null);
  useEffect(() => {
    const active = new AbortController();
    controller.current = active;
    const signal = executionTransferSignal(active.signal);
    let expiry: number | undefined;
    let run: Run | undefined;
    let logsAfter = 0;
    let after = 0;
    update(initial);
    function clearOldIdentity() {
      clearTimeout(expiry);
      if (!active.signal.aborted) update(initial);
    }
    signal.addEventListener("abort", clearOldIdentity, { once: true });
    function verifyScope(candidate: Run) {
      const scopeRejected = expectedProject && effectiveRunProject(candidate) !== expectedProject ? "project" :
        node && !Object.hasOwn(candidate.nodes ?? {}, node) && !candidate.workflowSnapshot?.nodes?.some(definition => definition.id === node)
          ? "node" : undefined;
      if (!scopeRejected) return true;
      if (!signal.aborted) update({ ...initial, scopeRejected });
      active.abort();
      return false;
    }
    async function authorize() {
      try {
        const candidate = await executionApi.runs.get(id, { signal });
        if (!signal.aborted && verifyScope(candidate)) {
          run = newer(run, candidate);
          update(prev => ({ ...prev, run }));
        }
      } catch (error) {
        if (!signal.aborted && isDenied(error)) {
          update({ ...initial, error });
          active.abort();
        }
      } finally {
        if (!signal.aborted) expiry = window.setTimeout(authorize, 4000);
      }
    }
    async function listen() {
      try {
        const initialRun = await executionApi.runs.get(id, { signal });
        if (signal.aborted || !verifyScope(initialRun)) return;
        const [logs, telemetry] = await Promise.all([
          executionApi.runs.logs(id, { limit: 200 }, { signal }),
          executionApi.runs.telemetry(id, { limit: 200 }, { signal }),
        ]);
        if (signal.aborted) return;
        run = initialRun;
        logsAfter = latest(logs.logs);
        after = latest(telemetry.events);
        update({
          run, logs: logs.logs, telemetry: telemetry.events,
          logsBefore: logs.hasMore ? logs.nextBefore : undefined,
          telemetryBefore: telemetry.hasMore ? telemetry.nextBefore : undefined,
        });
        expiry = window.setTimeout(authorize, 4000);
        for (;;) {
          try {
            for await (const frame of executionApi.runs.events(id, { signal, after, logsAfter, maxReconnects: 0 })) {
              if (signal.aborted || !verifyScope(frame.run)) return;
              const updated = newer(run, frame.run);
              const [logs, telemetry] = await Promise.all([
                fillHistoryGap(frame.logDelta, logsAfter, async after => {
                  const page = await executionApi.runs.logs(id, { after, limit: 200 }, { signal });
                  return { ...page, rows: page.logs };
                }),
                fillHistoryGap(frame.telemetryDelta, after, async after => {
                  const page = await executionApi.runs.telemetry(id, { after, limit: 200 }, { signal });
                  return { ...page, rows: page.events };
                }),
              ]);
              run = newer(run, updated);
              logsAfter = Math.max(logsAfter, latest([...logs]));
              after = Math.max(after, latest([...telemetry]));
              if (!signal.aborted) update(prev => ({
                ...prev, run, error: undefined, reconnecting: false,
                logs: mergeRows(prev.logs, logs), telemetry: mergeRows(prev.telemetry, telemetry),
              }));
            }
          } catch (error) {
            if (signal.aborted) return;
            if (isDenied(error)) { update({ ...initial, error }); active.abort(); return; }
          }
          if (signal.aborted) return;
          if (!terminal(run.status)) update(prev => ({ ...prev, reconnecting: true }));
          await new Promise(resolve => window.setTimeout(resolve, terminal(run!.status) ? 4000 : 1000));
          if (signal.aborted) return;
        }
      } catch (error) {
        if (!signal.aborted) update({ ...initial, error });
      }
    }
    void listen();
    return () => {
      signal.removeEventListener("abort", clearOldIdentity);
      active.abort();
      clearTimeout(expiry);
    };
  }, [id, expectedProject, node, refresh]);
  async function earlier(type: "logs" | "telemetry") {
    const signal = controller.current?.signal;
    if (!signal || signal.aborted) return;
    try {
      if (type === "logs" && view.logsBefore) {
        const page = await executionApi.runs.logs(id, { before: view.logsBefore, limit: 200 }, { signal });
        if (!signal.aborted) update(prev => ({ ...prev, logs: mergeRows(prev.logs, page.logs), logsBefore: page.hasMore ? page.nextBefore : undefined }));
      } else if (type === "telemetry" && view.telemetryBefore) {
        const page = await executionApi.runs.telemetry(id, { before: view.telemetryBefore, limit: 200 }, { signal });
        if (!signal.aborted) update(prev => ({ ...prev, telemetry: mergeRows(prev.telemetry, page.events), telemetryBefore: page.hasMore ? page.nextBefore : undefined }));
      }
    } catch (error) {
      if (signal.aborted) return;
      if (isDenied(error)) { update({ ...initial, error }); controller.current?.abort(); }
      else update(prev => ({ ...prev, error }));
    }
  }
  return { ...view, earlier, refresh: () => renew(value => value + 1) };
}

type Decision = { action: RunAction; node?: Node; nodeId?: string; targetId?: string };

function RunDetail({ id, projects, session, approvals, expectedProject, node, runHref, inboxFocus }: {
  id: string; projects: Project[]; session: Session; approvals: boolean; expectedProject?: string; node: string; runHref: RunHref;
  inboxFocus?: InboxRunFocus;
}) {
  const { t } = useShell();
  const live = useLiveRun(id, expectedProject, node);
  const [tab, setTab] = useState("nodes");
  const [decision, decide] = useState<Decision>();
  const [artifact, setArtifact] = useState<Artifact>();
  const [confirmFailure, setConfirmFailure] = useState(false);
  const run = live.run;
  const projectId = run ? effectiveRunProject(run) : "";
  const inboxCurrent = !inboxFocus || !!run && inboxRunIsCurrent(inboxFocus, run);
  const project = projects.find(project => project.id === projectId);
  const editable = !!run && (projectId ? canWrite(session, project) :
    session.authRequired === false || session.user?.isPlatformAdmin ||
    session.user?.id === run.executionContext?.responsibleUserId) && run.kind !== "workspace" && inboxCurrent;
  const fixedRunner = session.executionMode === "fixed-runner";
  const activeCancellation = session.activeRunCancellationEnabled === true;
  const scopedCancellation = session.runCancellationMode === "unstarted" || activeCancellation;
  const checkCancel = scopedCancellation && editable && !!run && !run.cancelRequested &&
    (run.status === "queued" || (activeCancellation
      ? run.status === "running" || run.status === "waiting"
      : run.status === "running" && Object.values(run.nodes ?? {}).every(node => !node?.attempt)));
  const checkRework = fixedRunner && editable && run?.status === "waiting" && run.admissionState === "held" &&
    !run.pauseRequested && !run.cancelRequested &&
    run.workflowSnapshot?.nodes?.some(definition =>
      definition.type === "approval" && !!definition.rejectTo && run.nodes?.[definition.id]?.status === "waiting_approval");
  const revision = run?.revision;
  const workspaceCleanedAt = run?.workspaceCleanedAt;
  const control = useQuery(useCallback((signal: AbortSignal) => checkRework || checkCancel
    ? executionApi.runs.control(id, { signal: executionTransferSignal(signal) })
    : Promise.resolve(undefined), [checkRework, checkCancel, id, revision, workspaceCleanedAt]));
  const fixedRework = !!checkRework && control.value?.runId === id && control.value.projectId === projectId &&
    control.value.status === "waiting" && Array.isArray(control.value.allowedActions) && control.value.allowedActions.includes("runs_reject");
  const backToInbox = inboxFocus && <Button onClick={inboxFocus.returnToInbox} sx={{ alignSelf: "flex-start" }}>
    {t("返回待处理", "Back to action inbox")}
  </Button>;
  if (live.scopeRejected) return <Stack spacing={1}>{backToInbox}<LoadFeedback error={live.scopeRejected === "project"
    ? t("运行不属于当前项目。", "This run belongs to a different project.")
    : t("该节点不属于当前运行。", "This node belongs to a different run.")} /></Stack>;
  if (!run) return <Stack spacing={1}>{backToInbox}<LoadFeedback loading={!live.error} error={isDenied(live.error)
    ? t("当前账号无法访问该运行。", "This run is no longer available to your account.")
    : errorText(live.error)} retry={live.refresh} /></Stack>;
  const definitions = run.workflowSnapshot?.nodes ?? [];
  const ordered = new Set([...definitions.map(node => node.id), ...Object.keys(run.nodes ?? {})]);
  const selectedNodes = [...ordered].flatMap(nodeID => {
    const record = run.nodes?.[nodeID];
    return record && (!node || node === nodeID) ? [{ nodeID, node: record, definition: definitions.find(item => item.id === nodeID) }] : [];
  });
  const active = !terminal(run.status);
  const canCancel = active && !run.cancelRequested && (!scopedCancellation ||
    (checkCancel && control.value?.runId === id && control.value.projectId === projectId &&
      control.value.allowedActions?.includes("runs_cancel")));
  const { parentRunId, parentNodeId } = run.executionContext ?? {};
  return (
    <Stack spacing={2}>
      {backToInbox ?? <Link href={routeHref(approvals ? "approvals" : "runs", "", projectId)}>{approvals ? t("返回审批队列", "Back to approvals") : t("返回运行列表", "Back to runs")}</Link>}
      {inboxFocus && !inboxCurrent && <Alert severity="info">
        {t("此事项对应的运行或节点尝试已变更。请返回待处理列表刷新。", "The run or node attempt has changed. Refresh the action inbox.")}
      </Alert>}
      <Paper variant="outlined" sx={{ p: 2.5 }}>
        <Stack spacing={1.25}>
          <Stack direction="row" spacing={1} useFlexGap sx={{ alignItems: "center", flexWrap: "wrap" }}>
            <Typography component="h2" variant="h5">{run.workflowSnapshot?.name || run.workflowId || run.id}</Typography>
            <Status status={run.pauseRequested ? "paused" : run.status} />
            {run.cancelRequested === true && <Typography color="text.secondary" variant="body2" role="status">
              {t("取消处理中", "Cancellation requested")}
            </Typography>}
          </Stack>
          <Typography color="text.secondary" variant="body2" sx={{ overflowWrap: "anywhere" }}>{run.id} · {timestamp(run.createdAt)}</Typography>
          {typeof parentRunId === "string" && parentRunId && <Link href={runHref("runs", parentRunId, projectId,
            typeof parentNodeId === "string" ? parentNodeId : undefined)}>{t("返回父工作流节点", "Back to parent workflow node")}</Link>}
          {project && <Stack direction="row" spacing={1}>
            <Link href={routeHref("projects", project.id, project.id)}>{project.name}</Link>
            {typeof run.executionContext?.issueId === "string" && run.executionContext.issueId &&
              <Link href={routeHref("issues", run.executionContext.issueId, project.id)}>{t("关联需求", "Related requirement")}</Link>}
          </Stack>}
          {run.input && <Typography variant="body2" sx={{ whiteSpace: "pre-wrap", overflowWrap: "anywhere" }}>{run.input}</Typography>}
          {editable && <Stack direction="row" spacing={0.5} useFlexGap sx={{ flexWrap: "wrap" }}>
            {!fixedRunner && active && run.status !== "queued" && <Button onClick={() => decide({ action: run.pauseRequested ? "resume" : "pause" })}>
              {run.pauseRequested ? t("恢复运行", "Resume run") : t("暂停运行", "Pause run")}
            </Button>}
            {canCancel && <Button color="error" onClick={() => decide({ action: "cancel" })}>
              {scopedCancellation && run.status === "queued" ? t("取消排队", "Cancel queued run") : t("取消运行", "Cancel run")}
            </Button>}
            {!fixedRunner && active && run.status !== "queued" && <Button onClick={() => decide({ action: "refresh-sop" })}>{t("刷新 LOOP 版本", "Refresh LOOP version")}</Button>}
            {!fixedRunner && !active && <Button color="error" onClick={() => decide({ action: "delete" })}>{t("删除运行", "Delete run")}</Button>}
            {inboxFocus?.acknowledge && <Button variant="outlined" onClick={() => setConfirmFailure(true)}>
              {t("确认已处理失败", "Acknowledge failure")}
            </Button>}
          </Stack>}
        </Stack>
      </Paper>
      {live.reconnecting && <Alert severity="warning">{t("更新中断，正按已有位置重新连接。", "Live updates disconnected. Reconnecting from the last position.")}</Alert>}
      <LoadFeedback error={errorText(live.error)} retry={live.refresh} />
      <Tabs value={tab} onChange={(_, value) => setTab(value)} variant="scrollable" scrollButtons="auto" aria-label={t("运行详情视图", "Run detail views")}>
        <Tab value="nodes" label={t("节点时间线", "Node timeline")} />
        <Tab value="logs" label={t("日志", "Logs")} />
        <Tab value="telemetry" label={t("遥测", "Telemetry")} />
        <Tab value="artifacts" label={t("产物", "Artifacts")} />
      </Tabs>
      {tab === "nodes" && <Stack spacing={1.25}>
        {selectedNodes.length === 0 && <Alert severity="info">{t("暂无节点记录", "No node records")}</Alert>}
        {selectedNodes.map(({ nodeID, node, definition }) =>
          <NodeCard key={nodeID} id={nodeID} node={node} definition={definition} editable={editable && run.status !== "queued"}
            childHref={typeof node.childRunId === "string" && node.childRunId ? runHref("runs", node.childRunId, projectId) : undefined}
            fixedRunner={fixedRunner} fixedRework={fixedRework} decide={decide} />)}
      </Stack>}
      {tab === "logs" && <Evidence kind="logs" id={id} view={live} />}
      {tab === "telemetry" && <Evidence kind="telemetry" id={id} view={live} />}
      {tab === "artifacts" && <DataTable label={t("产物", "Artifacts")} items={run.artifacts ?? []} rowKey={item => item.id}
        empty={t("此运行尚无产物", "No artifacts for this run")} columns={[
          { label: t("文件", "File"), render: item => <Button onClick={() => setArtifact(item)}>{item.name}</Button> },
          { label: t("大小", "Size"), render: item => `${item.size.toLocaleString()} B` },
          { label: "SHA-256", render: item => <Typography variant="caption" sx={{ overflowWrap: "anywhere" }}>{item.sha256}</Typography> },
          { label: t("操作", "Action"), render: item => <ExecutionDownload runId={id} artifactId={item.id} filename={item.name} /> },
        ]} />}
      {decision && editable && <DecisionDialog id={id} decision={decision} inboxActorId={inboxFocus?.actorId} close={() => decide(undefined)}
        done={() => {
          decide(undefined);
          live.refresh();
          if (inboxFocus && ["approve", "reject", "retry", "delete"].includes(decision.action)) inboxFocus.settled();
          else if (decision.action === "delete") location.hash = routeHref("runs", "", projectId);
        }} />}
      {confirmFailure && editable && inboxFocus?.acknowledge &&
        <InboxFailureDialog acknowledge={inboxFocus.acknowledge} close={() => setConfirmFailure(false)} done={inboxFocus.settled} />}
      {artifact && <ArtifactDialog id={id} artifact={artifact} close={() => setArtifact(undefined)} />}
    </Stack>
  );
}

function NodeCard({ id, node, definition, editable, childHref, fixedRunner, fixedRework, decide }: {
  id: string; node: Node; definition?: Definition; editable: boolean; childHref?: string;
  fixedRunner: boolean; fixedRework: boolean; decide(value: Decision): void;
}) {
  const { t } = useShell();
  const approval = node.approval;
  const approver = approval && typeof approval === "object" && "login" in approval &&
    typeof approval.login === "string" ? approval.login : "";
  const buttons: { action: RunAction; label: string; targetId?: string }[] = [];
  const rejectTo = typeof definition?.rejectTo === "string" ? definition.rejectTo : undefined;
  const exhausted = /max turns|轮次用尽|是否重试/i.test(`${node.error ?? ""} ${node.activity ?? ""}`);
  if (node.status === "waiting_approval" && !exhausted) {
    buttons.push({ action: "approve", label: t("批准节点", "Approve node") });
    if (!fixedRunner) buttons.push({ action: "retry", label: t("补充信息并重跑", "Retry with notes") });
    if (rejectTo && (!fixedRunner || fixedRework && definition?.type === "approval")) {
      buttons.push({ action: "reject", label: t("打回节点", "Reject node"), targetId: rejectTo });
    }
  }
  if (!fixedRunner && (["failed", "waiting_retry"].includes(node.status ?? "") || (node.status === "waiting_approval" && exhausted))) {
    buttons.push({ action: "retry", label: t("重试节点", "Retry node") });
    if (node.status === "failed") buttons.push({ action: "pass", label: t("标记通过", "Mark passed") });
    else buttons.push({ action: "decline-retry", label: t("放弃重试", "Decline retry") });
  }
  return (
    <Paper variant="outlined" component="article" sx={{ px: 2, py: 1.5 }}>
      <Stack spacing={1}>
        <Stack direction="row" spacing={1} sx={{ alignItems: "center", flexWrap: "wrap" }}>
          <Typography variant="subtitle1" component="h3">{definition?.name || id}</Typography><Status status={node.status} />
          <Typography color="text.secondary" variant="caption">{t("尝试", "Attempt")} {node.attempt ?? 0}</Typography>
        </Stack>
        <Typography variant="caption" color="text.secondary">{timestamp(typeof node.startedAt === "string" ? node.startedAt : undefined)} · {timestamp(typeof node.finishedAt === "string" ? node.finishedAt : undefined)}</Typography>
        {approver && <Typography variant="body2">{t("审批人", "Approved by")} {approver}</Typography>}
        {node.error && <Alert severity="error">{node.error}</Alert>}
        {node.activity && <Typography variant="body2">{node.activity}</Typography>}
        {childHref && <Link href={childHref}>{t("查看子工作流运行", "Open child workflow run")}</Link>}
        {node.feedback && <Typography variant="body2">{node.feedback}</Typography>}
        {node.output && <Typography variant="body2" sx={{ whiteSpace: "pre-wrap", overflowWrap: "anywhere", maxHeight: 160, overflowY: "auto" }}>{node.output}</Typography>}
        {editable && buttons.length > 0 && <Stack direction="row" spacing={0.5} sx={{ flexWrap: "wrap" }}>
          {buttons.map(button => <Button key={button.action} onClick={() => decide({ action: button.action, node, nodeId: id, targetId: button.targetId })}>{button.label}</Button>)}
        </Stack>}
      </Stack>
    </Paper>
  );
}

function Evidence({ kind, id, view }: { kind: "logs" | "telemetry"; id: string; view: ReturnType<typeof useLiveRun> }) {
  const { t } = useShell();
  const [search, setSearch] = useState("");
  const [busy, setBusy] = useState(false);
  const rows = kind === "logs" ? view.logs.map(log => ({
    key: log.sequence || log.id, at: log.timestamp, type: log.stream, text: log.body || "",
  })) : view.telemetry.map(event => ({
    key: event.sequence || event.id, at: event.timestamp, type: event.category,
    text: event.message || event.name || "",
  }));
  return (
    <Stack spacing={1.5}>
      <Stack direction={{ xs: "column", sm: "row" }} spacing={1}>
        <TextField type="search" size="small" label={t("筛选已加载记录", "Filter loaded records")} value={search} onChange={e => setSearch(e.target.value)} />
        {(kind === "logs" ? view.logsBefore : view.telemetryBefore) && <Button disabled={busy} onClick={async () => {
          setBusy(true); try { await view.earlier(kind); } finally { setBusy(false); }
        }}>{t("加载更早记录", "Load earlier records")}</Button>}
        {kind === "logs" && <ExecutionDownload runId={id} filename={`${id}-logs.txt`} label={t("下载完整日志", "Download all logs")} />}
      </Stack>
      <Paper variant="outlined" sx={{ maxHeight: 520, overflowY: "auto", p: 1 }}>
        {rows.filter(row => `${row.type ?? ""} ${row.text}`.toLowerCase().includes(search.toLowerCase())).map(row => (
          <Box key={row.key} sx={{ py: 0.6, px: 1, borderBottom: 1, borderColor: "divider" }}>
            <Typography variant="caption" color="text.secondary">{timestamp(row.at)} · {row.type || "—"}</Typography>
            <Box component="pre" sx={{ m: 0, whiteSpace: "pre-wrap", overflowWrap: "anywhere" }}>{row.text}</Box>
          </Box>
        ))}
        {rows.length === 0 && <Typography color="text.secondary" sx={{ p: 2 }}>{t("暂无记录", "No records")}</Typography>}
      </Paper>
    </Stack>
  );
}

function actionName(action: RunAction, t: Translate) {
  const labels: Record<RunAction, [string, string]> = {
    approve: ["批准节点", "Approve node"], reject: ["打回节点", "Reject node"], pause: ["暂停运行", "Pause run"],
    resume: ["恢复运行", "Resume run"], cancel: ["取消运行", "Cancel run"], retry: ["重试节点", "Retry node"],
    "decline-retry": ["放弃重试", "Decline retry"], pass: ["标记通过", "Mark passed"],
    "refresh-sop": ["刷新 LOOP 版本", "Refresh LOOP version"], delete: ["删除运行", "Delete run"],
  };
  return t(...labels[action]);
}

function DecisionDialog({ id, decision, inboxActorId, close, done }: {
  id: string; decision: Decision; inboxActorId?: number; close(): void; done(): void;
}) {
  const { t } = useShell();
  const titleId = useId();
  const [comment, setComment] = useState("");
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const [restoring, setRestoring] = useState(false);
  const latch = useRef(false);
  const request = useRef<AbortController | null>(null);
  useEffect(() => () => request.current?.abort(), []);
  const reject = decision.action === "reject";
  const context = ["approve", "reject", "retry", "resume", "pass"].includes(decision.action);
  async function submit(event: FormEvent) {
    event.preventDefault();
    if (latch.current || (reject && !comment.trim())) return;
    const controller = new AbortController();
    request.current = controller;
    latch.current = true; setBusy(true); setError("");
    const node = decision.node;
    const signal = executionTransferSignal(controller.signal);
    try {
      if (inboxActorId !== undefined && (await executionApi.session({ signal })).user?.id !== inboxActorId) {
        setError(t("账号已变更。请返回待处理列表。", "The account changed. Return to the action inbox."));
        return;
      }
      signal.throwIfAborted();
      await executionApi.runAction(id, decision.action, {
        nodeId: decision.nodeId, targetId: decision.targetId, reason: reject ? comment.trim() : undefined,
        context: context && !reject ? comment.trim() : undefined,
        expected: node?.status ? { status: node.status, attempt: node.attempt ?? 0, reworkCount: node.reworkCount ?? 0 } : undefined,
      }, signal, setRestoring);
      if (inboxActorId !== undefined && (await executionApi.session({ signal })).user?.id !== inboxActorId) {
        setError(t("账号已变更。请返回待处理列表。", "The account changed. Return to the action inbox."));
        return;
      }
      if (!signal.aborted) done();
    } catch (error) { if (!signal.aborted) setError(errorText(error) ?? ""); }
    finally {
      latch.current = false;
      if (!controller.signal.aborted) { setBusy(false); setRestoring(false); }
    }
  }
  return (
    <Dialog open fullWidth aria-labelledby={titleId} onClose={busy ? undefined : close}>
      <Stack component="form" onSubmit={submit}>
        <DialogTitle id={titleId}>{actionName(decision.action, t)}</DialogTitle>
        <DialogContent sx={{ display: "grid", gap: 1.5, pt: "10px !important" }}>
          {error && <Alert severity="error">{error}</Alert>}
          {restoring && <Alert severity="info">{t("正在恢复工作区，完成后继续。", "Restoring the workspace before continuing.")}</Alert>}
          <Typography>{t("确认执行此操作？", "Confirm this operation?")}</Typography>
          {context && <TextField autoFocus multiline minRows={2} value={comment} onChange={e => setComment(e.target.value)} required={reject}
            label={reject ? t("打回原因", "Rejection reason") : t("补充说明", "Notes")} />}
        </DialogContent>
        <DialogActions>
          <Button disabled={busy} onClick={close}>{t("返回", "Back")}</Button>
          <Button disabled={busy || (reject && !comment.trim())} variant="contained" type="submit">{t("确认", "Confirm")}</Button>
        </DialogActions>
      </Stack>
    </Dialog>
  );
}

function ArtifactDialog({ id, artifact, close }: { id: string; artifact: Artifact; close(): void }) {
  const { t } = useShell();
  const canPreview = artifact.size <= 5 * 1024 * 1024 && /^(text\/|application\/(json|xml))/i.test(artifact.mediaType);
  const preview = useQuery(useCallback(async (signal: AbortSignal) => canPreview
    ? (await executionApi.runs.artifact(id, artifact.id, { signal })).text() : "", [id, artifact.id, canPreview]));
  return (
    <Dialog open fullWidth maxWidth="md" onClose={close}>
      <DialogTitle>{artifact.name}</DialogTitle>
      <DialogContent>
        <Typography variant="caption" sx={{ overflowWrap: "anywhere" }}>SHA-256 · {artifact.sha256}</Typography>
        <Divider sx={{ my: 1.5 }} />
        <LoadFeedback loading={canPreview && preview.loading} error={errorText(preview.error)} retry={preview.refresh} />
        {canPreview && preview.value !== undefined && <Box component="pre" sx={{ whiteSpace: "pre-wrap", overflowWrap: "anywhere" }}>{preview.value}</Box>}
        {!canPreview && <Typography>{t("下载此文件以查看内容。", "Download the file to view its contents.")}</Typography>}
      </DialogContent>
      <DialogActions>
        <Button onClick={close}>{t("关闭", "Close")}</Button>
        <ExecutionDownload runId={id} artifactId={artifact.id} filename={artifact.name} />
      </DialogActions>
    </Dialog>
  );
}

function InboxFailureDialog({ acknowledge, close, done }: {
  acknowledge(signal: AbortSignal): Promise<unknown>;
  close(): void;
  done(): void;
}) {
  const { t } = useShell();
  const title = useId();
  const active = useRef<AbortController | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  useEffect(() => () => active.current?.abort(), []);
  async function submit(event: FormEvent) {
    event.preventDefault();
    if (active.current) return;
    const request = new AbortController();
    active.current = request;
    setBusy(true);
    setError("");
    const signal = executionTransferSignal(request.signal);
    try {
      await acknowledge(signal);
      if (!signal.aborted) done();
    } catch {
      if (!signal.aborted) setError(t("无法确认此失败。请刷新并核对当前尝试。", "Could not acknowledge this failure. Refresh to check the current attempt."));
    } finally {
      if (!request.signal.aborted) {
        active.current = null;
        setBusy(false);
      }
    }
  }
  return <Dialog open fullWidth maxWidth="xs" aria-labelledby={title} onClose={busy ? undefined : close}>
    <Stack component="form" onSubmit={submit}>
      <DialogTitle id={title}>{t("确认已处理失败", "Acknowledge failure")}</DialogTitle>
      <DialogContent>
        <Typography>{t("确认后，此失败事项会从待处理列表移除。", "Confirm to remove this failure from the action inbox.")}</Typography>
        {error && <Alert severity="error" sx={{ mt: 1 }}>{error}</Alert>}
      </DialogContent>
      <DialogActions>
        <Button onClick={close} disabled={busy}>{t("取消", "Cancel")}</Button>
        <Button type="submit" variant="contained" disabled={busy}>{t("确认", "Confirm")}</Button>
      </DialogActions>
    </Stack>
  </Dialog>;
}
