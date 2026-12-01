// SPDX-License-Identifier: GPL-3.0-only
import { useCallback, useState } from "react";
import type { FormEvent } from "react";
import type { Issue, Project } from "@mantis/sdk";
import { Alert, Button, Chip, Dialog, DialogActions, DialogContent, DialogTitle, Link, MenuItem, Paper, Stack, TextField, Typography } from "@mui/material";
import { DataTable, LoadFeedback, useShell } from "../Shell";
import { canWrite, client, executionApi, issuePath } from "./api";
import type { Session } from "./api";
import { routeHref } from "./navigation";
import { errorText, useQuery } from "./query";

const issueStatuses = ["backlog", "todo", "in_progress", "in_review", "done", "blocked", "cancelled", "closed"] as const;
const priorities = ["low", "normal", "high", "urgent"] as const;
type IssueOperation = "dispatch" | "close" | "reopen" | "delete";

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
  const editableProjects = projects.filter(item => canWrite(session, item));
  const load = useCallback((signal: AbortSignal) => id ? Promise.resolve([]) :
    executionApi.issuesIn(project, { signal }), [id, project]);
  const issues = useQuery(load, id ? 0 : 5000);
  if (id) return <IssueDetail key={id} id={id} projects={projects} session={session} />;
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
  const linked = useQuery(useCallback((signal: AbortSignal) => executionApi.issueRuns(id, { signal }), [id]), 5500);
  const [edit, setEdit] = useState(false);
  const [action, setAction] = useState<IssueOperation>();
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const issue = details.value;
  if (!issue) return <LoadFeedback loading={details.loading} error={errorText(details.error)} retry={details.refresh} />;
  const writable = canWrite(session, projects.find(project => project.id === issue.projectId));
  const finished = ["done", "closed", "cancelled"].includes(issue.status ?? "");
  const actionLabels: Record<IssueOperation, string> = {
    dispatch: t("启动 LOOP", "Start LOOP"), close: t("关闭需求", "Close requirement"),
    reopen: t("重新打开", "Reopen"), delete: t("删除需求", "Delete requirement"),
  };
  async function submit() {
    if (!action || pending) return;
    setPending(true);
    setError("");
    try {
      if (action === "dispatch") {
        const task = await executionApi.issues.dispatch(id, { rerun: Boolean(issue?.latestTaskId || linked.value?.length) });
        if (task.runId) location.hash = routeHref("runs", task.runId, issue?.projectId);
      } else {
        await executionApi.issueAction(id, action);
        if (action === "delete") location.hash = routeHref("issues", "", issue?.projectId);
      }
      setAction(undefined);
      details.refresh(); linked.refresh();
    } catch (error) { setError(errorText(error) ?? ""); }
    finally { setPending(false); }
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
          {writable && <Stack direction="row" spacing={1} useFlexGap sx={{ flexWrap: "wrap" }}>
            <Button onClick={() => setEdit(true)}>{t("编辑需求", "Edit requirement")}</Button>
            {!finished && issue.sopMode !== "none" && <Button variant="contained" onClick={() => setAction("dispatch")}>{actionLabels.dispatch}</Button>}
            {issue.closureAllowed && <Button onClick={() => setAction("close")}>{actionLabels.close}</Button>}
            {finished && <Button onClick={() => setAction("reopen")}>{actionLabels.reopen}</Button>}
            {issue.deletionAllowed && <Button color="error" onClick={() => setAction("delete")}>{actionLabels.delete}</Button>}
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
      {edit && <IssueEditor issue={issue} project={issue.projectId} projects={projects} onClose={() => setEdit(false)} onSaved={() => { setEdit(false); details.refresh(); }} />}
      <Dialog open={Boolean(action) && writable} onClose={pending ? undefined : () => { setAction(undefined); setError(""); }}>
        <DialogTitle>{action && actionLabels[action]}</DialogTitle>
        <DialogContent>
          {error && <Alert severity="error">{error}</Alert>}
          <Typography>{action === "dispatch" && (issue.latestTaskId || linked.value?.length)
            ? t("此需求已有执行记录。确认发起另一次运行？", "This requirement already has an execution. Start another?")
            : t("确认对这条需求执行所选操作？", "Confirm this action on the requirement?")}</Typography>
        </DialogContent>
        <DialogActions>
          <Button disabled={pending} onClick={() => { setAction(undefined); setError(""); }}>{t("取消", "Cancel")}</Button>
          <Button variant="contained" color={action === "delete" ? "error" : "primary"} disabled={pending} onClick={() => void submit()}>{t("确认", "Confirm")}</Button>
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
