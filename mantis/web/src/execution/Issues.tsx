// SPDX-License-Identifier: GPL-3.0-only
import { useCallback, useRef, useState } from "react";
import { embeddedExecution } from "./desktop";
import type { FormEvent } from "react";
import type { Issue, Project } from "@mantis/sdk";
import { Alert, Button, Chip, Dialog, DialogActions, DialogContent, DialogTitle, Link, MenuItem, Paper, Stack, TextField, Typography } from "@mui/material";
import { DataTable, LoadFeedback, useShell } from "../Shell";
import { canWrite, executionApi } from "./api";
import type { Session } from "./api";
import { adminJson } from "./admin/sdk";
import { clearDispatchAttempt, pendingIssueDispatch, prepareDispatchAttempt } from "./dispatch-attempt";
import type { DispatchAttempt } from "./dispatch-attempt";
import { routeHref } from "./navigation";
import { errorText, useQuery } from "./query";
import { TAPDImport, useTAPDConnector } from "./TAPDImport";

const issueStatuses = ["backlog", "todo", "in_progress", "in_review", "done", "blocked", "cancelled", "closed"] as const;
const priorities = ["low", "normal", "high", "urgent"] as const;
type IssueOperation = "dispatch" | "close" | "reopen" | "delete" | "resyncTapd";

function issueStatus(status: Issue["status"], t: ReturnType<typeof useShell>["t"]) {
  const names = ["待规划", "待办", "进行中", "待审核", "已完成", "阻塞", "已取消", "已关闭"];
  return status ? t(names[issueStatuses.indexOf(status)] ?? status, status.replaceAll("_", " ")) : "—";
}

export function Issues({ id, project, projects, session }: {
  id: string; project: string; projects: Project[]; session: Session;
}) {
  const { t } = useShell();
  const [search, setSearch] = useState("");
  const [status, setStatus] = useState<Issue["status"]>();
  const [priority, setPriority] = useState("");
  const [create, setCreate] = useState(false);
  const [tapdProjectId, setTAPDProjectId] = useState("");
  const tapdProject = id ? undefined : projects.find(item => item.id === project);
  const tapdConnector = useTAPDConnector(session, tapdProject);
  const editableProjects = projects.filter(item => canWrite(session, item));
  const load = useCallback((signal: AbortSignal) => id ? Promise.resolve([]) :
    executionApi.issuesIn(project, { signal }), [id, project]);
  const issues = useQuery(load, id ? 0 : 5000);
  if (id) return <IssueDetail key={JSON.stringify([id, session.user?.id])} id={id} projects={projects} session={session} />;
  const matches = (issues.value ?? []).filter(item => item.id &&
    (!status || item.status === status) && (!priority || item.priority === priority) &&
    [item.id, item.title, item.description, String(item.number ?? "")]
      .some(text => text?.toLocaleLowerCase().includes(search.trim().toLocaleLowerCase())));
  return (
    <Stack spacing={2}>
      <Stack direction={{ xs: "column", md: "row" }} spacing={1} sx={{ flexWrap: "wrap" }}>
        <TextField type="search" size="small" label={t("搜索需求", "Search requirements")} value={search} onChange={e => setSearch(e.target.value)} />
        <TextField select size="small" label={t("需求状态", "Status")} value={status ?? ""} sx={{ minWidth: 135 }}
          onChange={e => setStatus((e.target.value || undefined) as Issue["status"])}>
          <MenuItem value="">{t("全部状态", "All statuses")}</MenuItem>
          {issueStatuses.map(value => <MenuItem key={value} value={value}>{issueStatus(value, t)}</MenuItem>)}
        </TextField>
        <TextField select size="small" label={t("优先级", "Priority")} value={priority} sx={{ minWidth: 130 }} onChange={e => setPriority(e.target.value)}>
          <MenuItem value="">{t("全部优先级", "All priorities")}</MenuItem>
          {Array.from(new Set([...priorities, ...(issues.value ?? []).flatMap(issue => issue.priority || [])])).map(value => <MenuItem key={value} value={value}>{value}</MenuItem>)}
        </TextField>
        {(project ? editableProjects.some(item => item.id === project) : editableProjects.length > 0) &&
          <Button variant="contained" onClick={() => setCreate(true)}>{t("新建需求", "New requirement")}</Button>}
        {tapdProject && tapdConnector.value && <Button onClick={() => setTAPDProjectId(tapdProject.id)}>{t("导入 TAPD", "Import TAPD")}</Button>}
      </Stack>
      <LoadFeedback loading={issues.loading} error={errorText(issues.error)} retry={issues.refresh} />
      {issues.value && <DataTable label={t("需求", "Requirements")} items={matches} rowKey={item => item.id!}
        empty={t("没有匹配的需求", "No matching requirements")} columns={[
          { label: t("需求", "Requirement"), render: item => <Link href={routeHref("issues", item.id, item.projectId)}>
            {item.number ? `#${item.number} ` : ""}{item.title}</Link> },
          { label: t("项目", "Project"), render: item => projects.find(project => project.id === item.projectId)?.name ?? item.projectId },
          { label: t("状态", "Status"), render: item => <Chip size="small" label={issueStatus(item.status, t)} /> },
          { label: t("优先级", "Priority"), render: item => item.priority || "—" },
        ]} />}
      {tapdProject && tapdConnector.value && tapdProjectId === tapdProject.id &&
        <TAPDImport project={tapdProject} onClose={() => setTAPDProjectId("")} onSaved={value => {
          setTAPDProjectId(""); issues.refresh();
          location.hash = routeHref("issues", value.id, value.projectId);
        }} />}
      {create && <IssueEditor projects={editableProjects} project={project} onClose={() => setCreate(false)} onSaved={value => {
        setCreate(false); issues.refresh();
        location.hash = routeHref("issues", value.id, value.projectId);
      }} />}
    </Stack>
  );
}

function IssueDetail({ id, projects, session }: { id: string; projects: Project[]; session: Session }) {
  const { t } = useShell();
  const details = useQuery(useCallback((signal: AbortSignal) => executionApi.issue(id, { signal }), [id]), 5000);
  const fixedRunner = session.executionMode === "fixed-runner";
  const fixedDispatch = fixedRunner && session.issueDispatchEnabled === true;
  const fixedClosure = fixedRunner && session.issueClosureEnabled === true;
  const issueDeletion = !fixedRunner || session.issueDeletionEnabled === true;
  const linked = useQuery(useCallback((signal: AbortSignal) =>
    !fixedRunner || fixedDispatch ? executionApi.issueRuns(id, { signal }) : Promise.resolve([]), [id, fixedRunner, fixedDispatch]), 5500);
  const [edit, setEdit] = useState(false);
  const [action, setAction] = useState<IssueOperation>();
  const [pending, setPending] = useState(false);
  const [acceptedDeletion, setAcceptedDeletion] = useState<boolean>();
  const [error, setError] = useState("");
  const inFlight = useRef(false);
  const keyStorage = `mantis.execution.pending-issue-dispatch.${session.user?.id}.${id}`;
  const [runner, setRunner] = useState(() => pendingIssueDispatch(keyStorage)?.runnerId ?? "");
  const attempt = useRef<(DispatchAttempt & { runnerId: string; rerun: boolean }) | undefined>(undefined);
  const issue = details.value;
  const projectId = issue?.projectId;
  const selectRunner = fixedDispatch && action === "dispatch";
  const runners = useQuery(useCallback((signal: AbortSignal) => selectRunner && projectId
    ? adminJson<{ id: string; name?: string; status?: string }[]>({ action: "listRunners", projectId }, signal)
    : Promise.resolve([]), [selectRunner, projectId]));
  const project = projects.find(project => project.id === issue?.projectId);
  const tapdConnector = useTAPDConnector(session, issue?.source === "tapd" && issue.externalRef?.externalId ? project : undefined);
  if (!issue) return <LoadFeedback loading={details.loading} error={errorText(details.error)} retry={details.refresh} />;
  if (embeddedExecution && !project) return <LoadFeedback error={t("需求不属于当前项目。", "This requirement belongs to a different project.")} />;
  const writable = canWrite(session, project);
  const deleting = issue.deletionPending === true || acceptedDeletion !== undefined;
  const forceDeletion = acceptedDeletion ?? issue.deletionRequiresForce === true;
  const finished = ["done", "closed", "cancelled"].includes(issue.status ?? "");
  const previousSelection = attempt.current ?? pendingIssueDispatch(keyStorage);
  const replay = fixedDispatch && !!previousSelection && runner === previousSelection.runnerId;
  const rerun = replay ? previousSelection.rerun : Boolean(issue.latestTaskId || linked.value?.length);
  const onlineRunners = (runners.value ?? []).filter(item => item.status === "online");
  const availableRunner = replay || onlineRunners.some(item => item.id === runner);
  const actionLabels: Record<IssueOperation, string> = {
    dispatch: t("启动 LOOP", "Start LOOP"), close: t("关闭需求", "Close requirement"),
    resyncTapd: t("从 TAPD 同步", "Resync from TAPD"),
    reopen: t("重新打开", "Reopen"), delete: deleting ? t("继续删除", "Continue deletion") : t("删除需求", "Delete requirement"),
  };
  async function submit() {
    if (!action || inFlight.current || action === "resyncTapd" && !tapdConnector.value) return;
    inFlight.current = true;
    setPending(true);
    setError("");
    try {
      if (action === "dispatch") {
        let fixed: { runnerId: string; dispatchKey: string } | undefined;
        if (fixedDispatch) {
          if (!runner || !availableRunner) return;
          const choice = { runnerId: runner, rerun };
          const key = await prepareDispatchAttempt(keyStorage, JSON.stringify(choice), attempt.current, choice);
          attempt.current = { ...key, ...choice };
          fixed = { runnerId: runner, dispatchKey: key.dispatchKey };
        }
        const task = await executionApi.dispatchIssue(id, rerun, fixed);
        if (fixed) {
          clearDispatchAttempt(keyStorage, fixed.dispatchKey);
          attempt.current = undefined;
        }
        if (task.runId) location.hash = routeHref("runs", task.runId, issue?.projectId);
      } else if (action === "delete") {
        const receipt = await executionApi.deleteIssue(id, forceDeletion);
        if (receipt?.deleting) setAcceptedDeletion(forceDeletion);
        else location.hash = routeHref("issues", "", issue?.projectId);
      } else {
        await executionApi.issueAction(id, action);
      }
      setAction(undefined);
      details.refresh(); linked.refresh();
    } catch (error) {
      setError(errorText(error) ?? "");
      if (action === "delete") details.refresh();
    }
    finally { inFlight.current = false; setPending(false); }
  }
  return (
    <Stack spacing={2}>
      <Link href={routeHref("issues", "", issue.projectId)}>{t("返回需求列表", "Back to requirements")}</Link>
      <Paper variant="outlined" sx={{ p: 2.5 }}>
        <Stack spacing={1.75}>
          <Stack direction="row" spacing={1} useFlexGap sx={{ alignItems: "center", flexWrap: "wrap" }}>
            <Typography variant="h5" component="h2">{issue.title}</Typography>
            <Chip size="small" label={issueStatus(issue.status, t)} />
          </Stack>
          <Typography sx={{ whiteSpace: "pre-wrap", overflowWrap: "anywhere" }}>{issue.description || t("没有需求描述", "No requirement description")}</Typography>
          {deleting && <Alert severity="info">{t("正在清理关联运行。清理完成后，继续删除以移除需求。", "Related runs are being cleaned up. Continue deletion to remove the requirement once cleanup finishes.")}</Alert>}
          {writable && <Stack direction="row" spacing={1} useFlexGap sx={{ flexWrap: "wrap" }}>
            {!deleting && <Button onClick={() => setEdit(true)}>{t("编辑需求", "Edit requirement")}</Button>}
            {!deleting && tapdConnector.value && <Button onClick={() => setAction("resyncTapd")}>{actionLabels.resyncTapd}</Button>}
            {!deleting && (!fixedRunner || fixedDispatch) && ((!finished && issue.sopMode !== "none") || replay) &&
              <Button variant="contained" onClick={() => setAction("dispatch")}>{actionLabels.dispatch}</Button>}
            {!deleting && (!fixedRunner || fixedClosure) && issue.closureAllowed && <Button onClick={() => setAction("close")}>{actionLabels.close}</Button>}
            {!deleting && (fixedRunner ? fixedClosure && issue.reopenAllowed : finished) && <Button onClick={() => setAction("reopen")}>{actionLabels.reopen}</Button>}
            {issueDeletion && (issue.deletionAllowed || deleting) && <Button color="error" onClick={() => setAction("delete")}>{actionLabels.delete}</Button>}
          </Stack>}
        </Stack>
      </Paper>
      <Typography variant="h6">{t("关联运行", "Related runs")}</Typography>
      <LoadFeedback loading={linked.loading} error={errorText(linked.error)} retry={linked.refresh} />
      {linked.value && <DataTable label={t("关联运行", "Related runs")} items={linked.value} rowKey={run => run.id}
        empty={t("没有关联运行", "No linked runs")} columns={[
          { label: t("运行", "Run"), render: run => <Link href={routeHref("runs", run.id, issue.projectId)}>{run.workflowSnapshot?.name || run.id}</Link> },
          { label: t("状态", "Status"), render: run => run.status },
        ]} />}
      {edit && !deleting && <IssueEditor issue={issue} project={issue.projectId} projects={projects} onClose={() => setEdit(false)} onSaved={() => { setEdit(false); details.refresh(); }} />}
      <Dialog open={Boolean(action) && writable} onClose={pending ? undefined : () => { setAction(undefined); setError(""); }}>
        <DialogTitle>{action && actionLabels[action]}</DialogTitle>
        <DialogContent>
          {error && <Alert severity="error">{error}</Alert>}
          <Typography>{action === "resyncTapd"
            ? t("从 TAPD 读取最新标题、描述和优先级。", "Refresh the title, description and priority from TAPD.")
            : action === "delete" && deleting
            ? t("继续已确认的需求删除。", "Continue the previously confirmed deletion.")
            : action === "delete" && forceDeletion
              ? t("需求及其已结束的运行历史将永久删除。", "This requirement and its settled run history will be permanently deleted.")
              : action === "dispatch" && replay
            ? t("恢复上次派发的回执。", "Recover the previous dispatch receipt.")
            : action === "dispatch" && rerun
              ? t("此需求已有执行记录。确认发起另一次运行？", "This requirement already has an execution. Start another?")
              : t("确认对这条需求执行所选操作？", "Confirm this action on the requirement?")}</Typography>
          {selectRunner && <Stack spacing={1} sx={{ pt: 1.5 }}>
            <LoadFeedback loading={runners.loading} error={errorText(runners.error)} retry={runners.refresh} />
            <TextField select label={t("执行机器", "Runner")} value={availableRunner ? runner : ""}
              disabled={pending} onChange={event => setRunner(event.target.value)}>
              <MenuItem value="">{t("选择执行机器", "Choose a Runner")}</MenuItem>
              {replay && !onlineRunners.some(item => item.id === runner) && <MenuItem value={runner}>{runner}</MenuItem>}
              {onlineRunners.map(item => <MenuItem key={item.id} value={item.id}>{item.name || item.id}</MenuItem>)}
            </TextField>
          </Stack>}
        </DialogContent>
        <DialogActions>
          <Button disabled={pending} onClick={() => { setAction(undefined); setError(""); }}>{t("取消", "Cancel")}</Button>
          <Button variant="contained" color={action === "delete" ? "error" : "primary"}
            disabled={pending || selectRunner && !availableRunner} onClick={() => void submit()}>{t("确认", "Confirm")}</Button>
        </DialogActions>
      </Dialog>
    </Stack>
  );
}

function IssueEditor({ issue, project, projects, onClose, onSaved }: {
  issue?: Issue; project: string; projects: Project[]; onClose(): void; onSaved(issue: Issue): void;
}) {
  const { t } = useShell();
  const [title, setTitle] = useState(issue?.title ?? "");
  const [description, setDescription] = useState(issue?.description ?? "");
  const [priority, setPriority] = useState(issue?.priority || "normal");
  const [projectId, setProject] = useState(project || projects[0]?.id || "");
  const [workflow, setWorkflow] = useState(issue?.workflowId ?? "");
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const workflows = useQuery(useCallback((signal: AbortSignal) => executionApi.workflows.list({ signal }), []));
  const available = (workflows.value ?? []).filter(item => item.generic || item.shared || item.projectId === projectId || item.id === workflow);
  async function save(event: FormEvent) {
    event.preventDefault();
    if (pending || !title.trim() || !projectId) return;
    setPending(true);
    setError("");
    try { onSaved(await executionApi.saveIssue({ ...issue, projectId, title: title.trim(), description, priority, workflowId: workflow })); }
    catch (error) { setError(errorText(error) ?? ""); }
    finally { setPending(false); }
  }
  return (
    <Dialog open fullWidth onClose={pending ? undefined : onClose}>
      <Stack component="form" onSubmit={save}>
        <DialogTitle>{issue ? t("编辑需求", "Edit requirement") : t("新建需求", "New requirement")}</DialogTitle>
        <DialogContent sx={{ display: "grid", gap: 2, pt: "12px !important" }}>
          {error && <Alert severity="error">{error}</Alert>}
          <TextField autoFocus required label={t("标题", "Title")} value={title} onChange={e => setTitle(e.target.value)} />
          <TextField select required disabled={!!issue} label={t("项目", "Project")} value={projectId} onChange={e => { setProject(e.target.value); setWorkflow(""); }}>
            {projects.map(item => <MenuItem key={item.id} value={item.id}>{item.name}</MenuItem>)}
          </TextField>
          <TextField multiline minRows={4} label={t("描述", "Description")} value={description} onChange={e => setDescription(e.target.value)} />
          <TextField select label={t("优先级", "Priority")} value={priority} onChange={e => setPriority(e.target.value)}>
            {Array.from(new Set([...priorities, priority])).map(value => <MenuItem key={value} value={value}>{value}</MenuItem>)}
          </TextField>
          <TextField select label="LOOP" value={available.some(item => item.id === workflow) ? workflow : ""} onChange={e => setWorkflow(e.target.value)}>
            <MenuItem value="">{t("项目默认 LOOP", "Project default LOOP")}</MenuItem>
            {available.map(item => <MenuItem key={item.id} value={item.id}>{item.name}</MenuItem>)}
          </TextField>
        </DialogContent>
        <DialogActions>
          <Button onClick={onClose} disabled={pending}>{t("取消", "Cancel")}</Button>
          <Button type="submit" variant="contained" disabled={pending}>{t("保存需求", "Save requirement")}</Button>
        </DialogActions>
      </Stack>
    </Dialog>
  );
}
