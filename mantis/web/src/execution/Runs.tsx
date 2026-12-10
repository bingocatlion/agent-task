// SPDX-License-Identifier: GPL-3.0-only
import { useCallback, useEffect, useId, useRef, useState } from "react";
import type { FormEvent } from "react";
import type { Project, Run, RunLog, RunTelemetry, components } from "@mantis/sdk";
import {
  Alert, Box, Button, Chip, Dialog, DialogActions, DialogContent, DialogTitle, Divider,
  Link, MenuItem, Paper, Stack, Tab, Tabs, TextField, Typography,
} from "@mui/material";
import { DataTable, LoadFeedback, useShell } from "../Shell";
import { canWrite, client, executionApi, isDenied, runPath, runProject } from "./api";
import type { RunAction, Session } from "./api";
import { routeHref } from "./navigation";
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

export function Runs({ id, project, projects, session, approvals = false }: {
  id: string; project: string; projects: Project[]; session: Session; approvals?: boolean;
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
  if (id) return <RunDetail key={id} id={id} projects={projects} session={session} approvals={approvals} />;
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
      {runs.value && (approvals ? <ApprovalQueue items={items} /> :
        <DataTable label={t("运行记录", "Runs")} items={items} rowKey={run => run.id} empty={t("没有匹配的运行", "No matching runs")} columns={[
          { label: t("运行", "Run"), render: run => <Link href={routeHref("runs", run.id, runProject(run))}>{run.workflowSnapshot?.name || run.workflowId || run.id}</Link> },
          { label: t("运行编号", "Run ID"), render: run => <Typography variant="caption">{run.id}</Typography> },
          { label: t("状态", "Status"), render: run => <Status status={run.status} /> },
          { label: t("更新时间", "Updated"), render: run => timestamp(run.updatedAt) },
        ]} />)}
      {dispatch && hubURL && <Dialog open fullScreen onClose={() => setDispatch(false)} aria-labelledby="hub-dispatch-title">
        <DialogTitle id="hub-dispatch-title">{t("派发 Hub 任务", "Dispatch Hub task")}</DialogTitle>
        <Box component="iframe" src={hubURL} title={t("Hub 任务看板", "Hub task board")} sx={{ flex: 1, border: 0 }} />
        <DialogActions><Button onClick={() => setDispatch(false)}>{t("关闭", "Close")}</Button></DialogActions>
      </Dialog>}
      {create && <StartRun projects={editable} project={project} close={() => setCreate(false)} started={run => {
        setCreate(false); location.hash = routeHref("runs", run.id, runProject(run));
      }} />}
    </Stack>
  );
}

function ApprovalQueue({ items }: { items: Run[] }) {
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
          { label: t("运行", "Run"), render: ({ run }) => <Link href={routeHref("approvals", run.id, runProject(run))}>{run.workflowSnapshot?.name || run.id}</Link> },
          { label: t("人工关卡", "Human gate"), render: ({ run, id }) => run.workflowSnapshot?.nodes?.find(node => node.id === id)?.name || id },
          { label: t("状态", "Status"), render: ({ node }) => <Status status={node.status} /> },
        ]} />}
    </Stack>
  );
}

export function StartRun({ projects, project, workflowId, close, started }: { projects: Project[]; project: string; workflowId?: string; close(): void; started(run: Run): void }) {
  const { t } = useShell();
  const [projectId, setProject] = useState(project || projects[0]?.id || "");
  const [workflow, setWorkflow] = useState(workflowId ?? "");
  const [runner, setRunner] = useState("");
  const [input, setInput] = useState("");
  const [busy, setBusy] = useState(false);
  const latch = useRef(false);
  const [error, setError] = useState("");
  const workflows = useQuery(useCallback((signal: AbortSignal) => executionApi.workflows.list({ signal }), []));
  const runners = useQuery(useCallback((signal: AbortSignal) => client.http.json<{ id: string; name?: string; status?: string }[]>("/api/runners", {
    signal, query: { projectId },
  }), [projectId]));
  const available = (workflows.value ?? []).filter(item => item.id &&
    (item.generic || item.shared || item.projectId === projectId || item.id === projects.find(p => p.id === projectId)?.workflowId));
  async function submit(event: FormEvent) {
    event.preventDefault();
    if (latch.current || !projectId || !workflow) return;
    latch.current = true; setBusy(true); setError("");
    try { started(await executionApi.startRun({ projectId, workflowId: workflow, runnerId: runner || undefined, input })); }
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
          <TextField select label={t("项目", "Project")} value={projectId} onChange={e => { setProject(e.target.value); setWorkflow(""); setRunner(""); }}>
            {projects.map(item => <MenuItem key={item.id} value={item.id}>{item.name}</MenuItem>)}
          </TextField>
          <TextField select label="LOOP" value={available.some(item => item.id === workflow) ? workflow : ""} onChange={e => setWorkflow(e.target.value)}>
            <MenuItem value="">{t("选择工作流", "Choose a workflow")}</MenuItem>
            {available.map(item => <MenuItem key={item.id} value={item.id}>{item.name}</MenuItem>)}
          </TextField>
          <TextField select label="Runner" value={runner} onChange={e => setRunner(e.target.value)}>
            <MenuItem value="">{t("平台自动分配", "Automatic assignment")}</MenuItem>
            {(runners.value ?? []).filter(item => item.status === "online").map(item => <MenuItem key={item.id} value={item.id}>{item.name || item.id}</MenuItem>)}
          </TextField>
          <TextField multiline minRows={3} label={t("运行输入", "Run input")} value={input} onChange={e => setInput(e.target.value)} />
        </DialogContent>
        <DialogActions>
          <Button disabled={busy} onClick={close}>{t("取消", "Cancel")}</Button>
          <Button disabled={busy || !available.some(item => item.id === workflow)} type="submit" variant="contained">{t("确认发起", "Start execution")}</Button>
        </DialogActions>
      </Stack>
    </Dialog>
  );
}

type History = { logs: RunLog[]; telemetry: RunTelemetry[]; logsBefore?: number; telemetryBefore?: number };
type LiveState = History & { run?: Run; error?: unknown; reconnecting?: boolean };
const initial: LiveState = { logs: [], telemetry: [] };

function mergeRows<T extends { sequence?: number; id?: string }>(previous: T[], incoming: readonly T[]) {
  const rows = new Map(previous.map((item, index) => [item.sequence || item.id || `previous-${index}`, item]));
  incoming.forEach((item, index) => rows.set(item.sequence || item.id || `incoming-${index}`, item));
  return [...rows.values()].sort((a, b) => (a.sequence ?? 0) - (b.sequence ?? 0));
}
const latest = (rows: { sequence?: number }[]) => rows.reduce((last, item) => Math.max(last, item.sequence ?? 0), 0);
function newer(current: Run | undefined, incoming: Run) {
  if (!current) return incoming;
  if (current.revision !== undefined && incoming.revision !== undefined && incoming.revision < current.revision) return current;
  if (current.updatedAt && incoming.updatedAt && incoming.updatedAt < current.updatedAt) return current;
  return incoming;
}

function useLiveRun(id: string) {
  const [view, update] = useState<LiveState>(initial);
  const [refresh, renew] = useState(0);
  const controller = useRef<AbortController | null>(null);
  useEffect(() => {
    const active = new AbortController();
    controller.current = active;
    const signal = active.signal;
    let expiry: number | undefined;
    let run: Run | undefined;
    let logsAfter = 0;
    let after = 0;
    update(initial);
    async function authorize() {
      try {
        run = newer(run, await executionApi.runs.get(id, { signal }));
        if (!signal.aborted) update(prev => ({ ...prev, run }));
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
        const [initialRun, logs, telemetry] = await Promise.all([
          executionApi.runs.get(id, { signal }),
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
              run = newer(run, frame.run);
              logsAfter = Math.max(logsAfter, latest([...frame.logDelta]));
              after = Math.max(after, latest([...frame.telemetryDelta]));
              if (!signal.aborted) update(prev => ({
                ...prev, run, error: undefined, reconnecting: false,
                logs: mergeRows(prev.logs, frame.logDelta), telemetry: mergeRows(prev.telemetry, frame.telemetryDelta),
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
    return () => { active.abort(); clearTimeout(expiry); };
  }, [id, refresh]);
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

function RunDetail({ id, projects, session, approvals }: { id: string; projects: Project[]; session: Session; approvals: boolean }) {
  const { t } = useShell();
  const live = useLiveRun(id);
  const [tab, setTab] = useState("nodes");
  const [decision, decide] = useState<Decision>();
  const [artifact, setArtifact] = useState<Artifact>();
  const run = live.run;
  if (!run) return <LoadFeedback loading={!live.error} error={isDenied(live.error)
    ? t("当前账号无法访问该运行。", "This run is no longer available to your account.")
    : errorText(live.error)} retry={live.refresh} />;
  const project = projects.find(project => project.id === runProject(run));
  const editable = (runProject(run) ? canWrite(session, project) :
    session.authRequired === false || session.user?.isPlatformAdmin ||
    session.user?.id === run.executionContext?.responsibleUserId) && run.kind !== "workspace";
  const definitions = run.workflowSnapshot?.nodes ?? [];
  const ordered = new Set([...definitions.map(node => node.id), ...Object.keys(run.nodes ?? {})]);
  const selectedNodes = [...ordered].flatMap(nodeID => {
    const node = run.nodes?.[nodeID];
    return node ? [{ nodeID, node, definition: definitions.find(item => item.id === nodeID) }] : [];
  });
  const active = !terminal(run.status);
  return (
    <Stack spacing={2}>
      <Link href={routeHref(approvals ? "approvals" : "runs", "", runProject(run))}>{approvals ? t("返回审批队列", "Back to approvals") : t("返回运行列表", "Back to runs")}</Link>
      <Paper variant="outlined" sx={{ p: 2.5 }}>
        <Stack spacing={1.25}>
          <Stack direction="row" spacing={1} useFlexGap sx={{ alignItems: "center", flexWrap: "wrap" }}>
            <Typography component="h2" variant="h5">{run.workflowSnapshot?.name || run.workflowId || run.id}</Typography>
            <Status status={run.pauseRequested ? "paused" : run.status} />
          </Stack>
          <Typography color="text.secondary" variant="body2" sx={{ overflowWrap: "anywhere" }}>{run.id} · {timestamp(run.createdAt)}</Typography>
          {project && <Stack direction="row" spacing={1}>
            <Link href={routeHref("projects", project.id, project.id)}>{project.name}</Link>
            {typeof run.executionContext?.issueId === "string" && run.executionContext.issueId &&
              <Link href={routeHref("issues", run.executionContext.issueId, project.id)}>{t("关联需求", "Related requirement")}</Link>}
          </Stack>}
          {run.input && <Typography variant="body2" sx={{ whiteSpace: "pre-wrap", overflowWrap: "anywhere" }}>{run.input}</Typography>}
          {editable && <Stack direction="row" spacing={0.5} useFlexGap sx={{ flexWrap: "wrap" }}>
            {active && run.status !== "queued" && <Button onClick={() => decide({ action: run.pauseRequested ? "resume" : "pause" })}>
              {run.pauseRequested ? t("恢复运行", "Resume run") : t("暂停运行", "Pause run")}
            </Button>}
            {active && !run.cancelRequested && <Button color="error" onClick={() => decide({ action: "cancel" })}>{t("取消运行", "Cancel run")}</Button>}
            {active && run.status !== "queued" && <Button onClick={() => decide({ action: "refresh-sop" })}>{t("刷新 LOOP 版本", "Refresh LOOP version")}</Button>}
            {!active && <Button color="error" onClick={() => decide({ action: "delete" })}>{t("删除运行", "Delete run")}</Button>}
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
          <NodeCard key={nodeID} id={nodeID} node={node} definition={definition} editable={editable && run.status !== "queued"} decide={decide} />)}
      </Stack>}
      {tab === "logs" && <Evidence kind="logs" id={id} view={live} />}
      {tab === "telemetry" && <Evidence kind="telemetry" id={id} view={live} />}
      {tab === "artifacts" && <DataTable label={t("产物", "Artifacts")} items={run.artifacts ?? []} rowKey={item => item.id}
        empty={t("此运行尚无产物", "No artifacts for this run")} columns={[
          { label: t("文件", "File"), render: item => <Button onClick={() => setArtifact(item)}>{item.name}</Button> },
          { label: t("大小", "Size"), render: item => `${item.size.toLocaleString()} B` },
          { label: "SHA-256", render: item => <Typography variant="caption" sx={{ overflowWrap: "anywhere" }}>{item.sha256}</Typography> },
          { label: t("操作", "Action"), render: item => <Button href={`${runPath(id)}/artifacts/${encodeURIComponent(item.id)}`} download={item.name}>{t("下载", "Download")}</Button> },
        ]} />}
      {decision && editable && <DecisionDialog id={id} decision={decision} close={() => decide(undefined)}
        done={() => { decide(undefined); live.refresh(); if (decision.action === "delete") location.hash = routeHref("runs", "", runProject(run)); }} />}
      {artifact && <ArtifactDialog id={id} artifact={artifact} close={() => setArtifact(undefined)} />}
    </Stack>
  );
}

function NodeCard({ id, node, definition, editable, decide }: {
  id: string; node: Node; definition?: Definition; editable: boolean; decide(value: Decision): void;
}) {
  const { t } = useShell();
  const buttons: { action: RunAction; label: string; targetId?: string }[] = [];
  const rejectTo = typeof definition?.rejectTo === "string" ? definition.rejectTo : undefined;
  const exhausted = /max turns|轮次用尽|是否重试/i.test(`${node.error ?? ""} ${node.activity ?? ""}`);
  if (node.status === "waiting_approval" && !exhausted) {
    buttons.push({ action: "approve", label: t("批准节点", "Approve node") });
    buttons.push({ action: "retry", label: t("补充信息并重跑", "Retry with notes") });
    if (rejectTo) buttons.push({ action: "reject", label: t("打回节点", "Reject node"), targetId: rejectTo });
  }
  if (["failed", "waiting_retry"].includes(node.status ?? "") || (node.status === "waiting_approval" && exhausted)) {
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
        {node.error && <Alert severity="error">{node.error}</Alert>}
        {node.activity && <Typography variant="body2">{node.activity}</Typography>}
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
        {kind === "logs" && <Button href={runPath(id) + "/logs.txt"} download>{t("下载完整日志", "Download all logs")}</Button>}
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

function DecisionDialog({ id, decision, close, done }: { id: string; decision: Decision; close(): void; done(): void }) {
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
    try {
      await executionApi.runAction(id, decision.action, {
        nodeId: decision.nodeId, targetId: decision.targetId, reason: reject ? comment.trim() : undefined,
        context: context && !reject ? comment.trim() : undefined,
        expected: node?.status ? { status: node.status, attempt: node.attempt ?? 0, reworkCount: node.reworkCount ?? 0 } : undefined,
      }, controller.signal, setRestoring);
      done();
    } catch (error) { setError(errorText(error) ?? ""); }
    finally { latch.current = false; setBusy(false); setRestoring(false); }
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
        <Button href={`${runPath(id)}/artifacts/${encodeURIComponent(artifact.id)}`} download={artifact.name}>{t("下载", "Download")}</Button>
      </DialogActions>
    </Dialog>
  );
}
