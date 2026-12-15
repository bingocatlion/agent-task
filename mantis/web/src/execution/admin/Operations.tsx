// SPDX-License-Identifier: GPL-3.0-only
import { useCallback, useState } from "react";
import { Alert, Button, Chip, FormControlLabel, Stack, Switch, TextField, Typography } from "@mui/material";
import { useShell } from "../../Shell";
import { canWrite } from "../api";
import { legacyHref, routeHref } from "../navigation";
import { useQuery } from "../query";
import { workflows } from "../workflow-api";
import { AdminDialog, Confirm, LegacyAction, LoadRows, RowTable, SelectField, SettingsCard } from "./Controls";
import { operationsJson } from "./operations-api";
import type { AnalyticsOrigin, Preferences, ScheduleCapabilities } from "./operations-api";
import { ProjectSchedules } from "./ProjectSchedules";
import { Connections } from "./Connections";
import { PlatformSettings } from "./PlatformSettings";
import { asRows, assetId, object, pathId, text } from "./types";
import type { Row, Scope } from "./types";

export type OperationPage = "settings" | "bots" | "knowledge" | "collaboration" | "integrations" | "schedules" | "evolution" | "observability" | "usage" | "platform";

export function Operations({ page, scope }: { page: OperationPage; scope: Scope }) {
  switch (page) {
    case "settings": return <Personal />;
    case "collaboration": return <Collaboration scope={scope} />;
    case "schedules": return <Scheduling scope={scope} />;
    case "evolution": return <Evolution scope={scope} />;
    case "observability":
    case "usage": return <Analytics scope={scope} page={page} />;
    case "platform": return <PlatformSettings />;
    default: return <Connections page={page} scope={scope} />;
  }
}

const previous = (id: string) => legacyHref({ section: "admin", id, project: "" });

function loadPreferences(signal: AbortSignal) {
  return operationsJson<Preferences>({ action: "getPreferences" }, signal);
}

function Personal() {
  const { t } = useShell();
  const result = useQuery(loadPreferences);
  const [editing, setEditing] = useState(false);
  return <SettingsCard title={t("对话偏好", "Conversation preferences")}>
    <LoadRows result={result} />
    {result.value && <>
      <RowTable title={t("对话偏好", "Conversation preferences")} rows={[
        { name: t("工作区驱动", "Workspace driver"), value: result.value.workspaceDriver || t("自动", "Automatic") },
        { name: t("推荐角色", "Suggest roles"), value: result.value.proactiveRoles === true },
        { name: t("推荐 LOOP", "Suggest LOOPs"), value: result.value.proactiveSops === true },
        { name: t("运行时引导", "Steer active turns"), value: result.value.steerOnSend === true },
      ]} columns={[["name", t("配置项", "Setting")], ["value", t("当前值", "Value")]]} />
      <Button onClick={() => setEditing(true)}>{t("编辑偏好", "Edit preferences")}</Button>
      {editing && <PersonalEdit row={result.value} close={() => setEditing(false)} refresh={result.refresh} />}
    </>}
    <LegacyAction href={previous("settings")} label={t("审查模型、Git 凭据和高级个人设置", "Review model, Git credentials and advanced preferences")} />
  </SettingsCard>;
}

function PersonalEdit({ row, close, refresh }: { row: Preferences; close(): void; refresh(): void }) {
  const { t } = useShell();
  const [draft, setDraft] = useState(row);
  const set = (key: string, value: unknown) => setDraft(current => ({ ...current, [key]: value }));
  return <AdminDialog title={t("编辑偏好", "Edit preferences")} close={close} submit={async () => {
    await operationsJson({ action: "savePreferences", input: draft });
    refresh();
  }}>
    <SelectField label={t("工作区驱动", "Workspace driver")} value={text(draft.workspaceDriver)}
      options={[["", t("自动", "Automatic")], ["docker", "Docker"], ["native", "Native"]]} change={value => set("workspaceDriver", value)} />
    <TextField label={t("自定义指令", "Custom instructions")} multiline minRows={4} value={text(draft.instructions)}
      onChange={event => set("instructions", event.target.value)} />
    {([
      ["proactiveRoles", t("推荐角色", "Suggest roles")], ["proactiveSops", t("推荐 LOOP", "Suggest LOOPs")],
      ["steerOnSend", t("向运行中的对话发送引导", "Steer active turns when sending")],
    ] as const).map(([key, label]) => <FormControlLabel key={key} label={label} control={
      <Switch checked={draft[key] === true} onChange={event => set(key, event.target.checked)} />} />)}
  </AdminDialog>;
}

function Collaboration({ scope }: { scope: Scope }) {
  const { t } = useShell();
  const projectId = scope.project;
  const list = useQuery(useCallback(async (signal: AbortSignal) => projectId
    ? asRows(await operationsJson({ action: "listSpaces", projectId }, signal)) : [], [projectId]));
  const [create, setCreate] = useState(false);
  const [name, setName] = useState("");
  const [summary, setSummary] = useState("");
  if (!scope.project) return <Alert severity="info">{t("在顶部选择项目以查看协作空间。", "Select a project above to view collaboration spaces.")}</Alert>;
  const writable = canWrite(scope.session, scope.projects.find(project => project.id === scope.project));
  return <SettingsCard title={t("协作空间", "Collaboration spaces")}>
    {writable && <Button variant="contained" onClick={() => { setName(""); setSummary(""); setCreate(true); }}>{t("新建协作空间", "Create space")}</Button>}
    <LoadRows result={list} />
    <RowTable title={t("协作空间", "Collaboration spaces")} rows={list.value ?? []} columns={[
      ["title", t("标题", "Title")], ["summary", t("说明", "Summary")], ["updatedAt", t("更新时间", "Updated")],
    ]} actions={row => <Button href={previous("collaboration") + "/" + pathId(text(row.id))}>{t("打开空间", "Open space")}</Button>} />
    {create && <AdminDialog title={t("新建协作空间", "Create space")} close={() => setCreate(false)}
      submit={async () => { await operationsJson({ action: "createSpace", input: { projectId, title: name, summary } }); list.refresh(); }}>
      <TextField required label={t("标题", "Title")} value={name} onChange={event => setName(event.target.value)} />
      <TextField label={t("说明", "Summary")} multiline minRows={3} value={summary} onChange={event => setSummary(event.target.value)} />
    </AdminDialog>}
  </SettingsCard>;
}

async function loadSchedules(signal: AbortSignal) {
  return asRows(await operationsJson({ action: "listSchedules" }, signal));
}

function loadSchedulerFlags(signal: AbortSignal) {
  return operationsJson<ScheduleCapabilities>({ action: "schedulerBootstrap" }, signal);
}

function Scheduling({ scope }: { scope: Scope }) {
  const { t } = useShell();
  const flags = useQuery(loadSchedulerFlags);
  if (flags.value?.projectSchedulesEnabled === true) {
    return <ProjectSchedules key={scope.project} scope={scope} />;
  }
  if (flags.loading || flags.error) return <LoadRows result={flags} />;
  if (flags.value?.executionMode === "fixed-runner") {
    return <Alert severity="info">{t("此执行后端未提供项目调度。", "This execution backend does not offer project schedules.")}</Alert>;
  }
  return <LegacyScheduling scope={scope} schedulerEnabled={flags.value?.schedulerEnabled} />;
}

function LegacyScheduling({ scope, schedulerEnabled }: { scope: Scope; schedulerEnabled?: boolean }) {
  const { t } = useShell();
  const list = useQuery(loadSchedules, 8000);
  const [edit, setEdit] = useState<Row>();
  const [action, setAction] = useState<{ kind: "run" | "toggle" | "delete"; row: Row }>();
  const [history, setHistory] = useState("");
  const rows = (list.value ?? []).filter(row => !scope.project || scope.project === row.projectId);
  const writable = (id: string) => id === "platform" ? scope.session.user?.isPlatformAdmin === true :
    scope.projects.some(project => project.id === id && canWrite(scope.session, project));
  return <Stack spacing={2}>
    <SettingsCard title={t("定时任务", "Scheduled jobs")}>
      {schedulerEnabled === false && <Alert severity="warning">{t("此实例的调度器已禁用。", "The scheduler is disabled on this instance.")}</Alert>}
      {scope.project && writable(scope.project) && <Button variant="contained" onClick={() => setEdit({
        id: assetId(), projectId: scope.project, skipDispatch: false, enabled: false, intervalSec: 300,
      })}>{t("新建调度", "Create schedule")}</Button>}
      <LoadRows result={list} />
      <RowTable title={t("定时任务", "Scheduled jobs")} rows={rows} columns={[
        ["name", t("名称", "Name")], ["enabled", t("启用", "Enabled")], ["cron", "Cron"],
        ["intervalSec", t("间隔（秒）", "Interval (seconds)")], ["lastStatus", t("上次执行", "Last execution")],
      ]} actions={row => <Stack direction="row" spacing={0.5} useFlexGap sx={{ flexWrap: "wrap" }}>
        <Button onClick={() => setHistory(text(row.id))}>{t("历史", "History")}</Button>
        {writable(text(row.projectId)) && <>
          {!row.sharedTaskId && <Button onClick={() => setEdit(row)}>{t("编辑", "Edit")}</Button>}
          <Button onClick={() => setAction({ kind: "toggle", row })}>{row.enabled ? t("停用", "Disable") : t("启用", "Enable")}</Button>
          {schedulerEnabled === true && <Button onClick={() => setAction({ kind: "run", row })}>{t("立即运行", "Run now")}</Button>}
          <Button color="error" onClick={() => setAction({ kind: "delete", row })}>{t("删除", "Delete")}</Button>
        </>}
      </Stack>} />
      <LegacyAction href={previous("schedules")} label={t("共享调度、引用与通知配置", "Shared schedules, references and notifications")} />
    </SettingsCard>
    {history && <ScheduleHistory job={history} project={scope.project} close={() => setHistory("")} />}
    {edit && <ScheduleEdit row={edit} close={() => setEdit(undefined)} refresh={list.refresh} />}
    {action && <Confirm close={() => setAction(undefined)} title={action.kind === "run" ? t("立即运行", "Run now") :
      action.kind === "delete" ? t("删除调度", "Delete schedule") : t("更改调度状态", "Change schedule status")}
      message={text(action.row.name)} submit={async () => {
        const jobId = text(action.row.id);
        if (action.kind === "delete") await operationsJson({ action: "deleteSchedule", jobId });
        else if (action.kind === "run") await operationsJson({ action: "runSchedule", jobId });
        else await operationsJson({ action: "setScheduleEnabled", jobId, enabled: action.row.enabled !== true });
        list.refresh();
      }} />}
  </Stack>;
}

function ScheduleEdit({ row, refresh, close }: { row: Row; refresh(): void; close(): void }) {
  const { t } = useShell();
  const [draft, setDraft] = useState(row);
  const set = (key: string, value: unknown) => setDraft(current => ({ ...current, [key]: value }));
  const projectId = text(row.projectId);
  const workflowCatalog = useQuery(useCallback((signal: AbortSignal) => workflows.list(projectId, { signal }), [projectId]));
  return <AdminDialog title={t("调度配置", "Schedule configuration")} close={close} submit={async () => {
    await operationsJson({ action: "saveSchedule", input: { ...draft, id: text(draft.id), name: text(draft.name), projectId } });
    refresh();
  }}>
    <TextField label={t("名称", "Name")} value={text(draft.name)} required onChange={event => set("name", event.target.value)} />
    <SelectField label={t("任务类别", "Job type")} value={draft.skipDispatch ? "assistant" : "workflows"}
      options={[["workflows", t("需求触发", "Requirement trigger")], ["assistant", t("AI 定时任务", "Scheduled AI task")]]}
      change={value => set("skipDispatch", value === "assistant")} />
    {draft.skipDispatch ? <>
      <TextField label={t("提示词", "Prompt")} required multiline minRows={3} value={text(draft.assistantPrompt)} onChange={event => set("assistantPrompt", event.target.value)} />
      <TextField label={t("模型", "Model")} value={text(draft.assistantModel)} onChange={event => set("assistantModel", event.target.value)} />
    </> : <>
      <SelectField label={t("默认 LOOP", "Default LOOP")} value={text(draft.workflowId)} required
        options={[["", t("选择 LOOP", "Select LOOP")],
          ...(workflowCatalog.value ?? []).map(workflow => [workflow.id, workflow.name] as [string, string]),
          ...(draft.workflowId && !workflowCatalog.value?.some(workflow => workflow.id === draft.workflowId)
            ? [[text(draft.workflowId), text(draft.workflowId)] as [string, string]] : [])]}
        change={value => set("workflowId", value)} />
      <FormControlLabel label={t("优先使用需求绑定的 LOOP", "Prefer the requirement's LOOP")}
        control={<Switch checked={draft.useIssueWorkflow === true} onChange={event => set("useIssueWorkflow", event.target.checked)} />} />
    </>}
    <TextField label="Cron" value={text(draft.cron)} onChange={event => set("cron", event.target.value)} />
    {!draft.cron && <TextField label={t("间隔（秒）", "Interval (seconds)")} type="number" value={text(draft.intervalSec)}
      slotProps={{ htmlInput: { min: 60, step: 1 } }} onChange={event => set("intervalSec", Number(event.target.value))} />}
  </AdminDialog>;
}

function ScheduleHistory({ job, project, close }: { job: string; project: string; close(): void }) {
  const { t } = useShell();
  const result = useQuery(useCallback(async (signal: AbortSignal) => {
    const response = await operationsJson({ action: "scheduleHistory", jobId: job, projectId: project || undefined }, signal);
    return Array.isArray(response) ? asRows(response) : asRows(object(response).executions);
  }, [job, project]), 4000);
  return <SettingsCard title={t("调度历史", "Schedule history")}>
    <LoadRows result={result} />
    <RowTable title={t("调度历史", "Schedule history")} rows={result.value ?? []} columns={[
      ["status", t("状态", "Status")], ["startedAt", t("开始时间", "Started")], ["finishedAt", t("结束时间", "Finished")],
    ]} />
    <Button onClick={close}>{t("关闭", "Close")}</Button>
  </SettingsCard>;
}

function Evolution({ scope }: { scope: Scope }) {
  const { t } = useShell();
  const result = useQuery(useCallback((signal: AbortSignal) => scope.project
    ? operationsJson<Row>({ action: "getEvolutionOverview", projectId: scope.project }, signal) : Promise.resolve(undefined), [scope.project]));
  if (!scope.project) return <Alert severity="info">{t("在顶部选择项目以查看进化状态。", "Select a project above to view evolution.")}</Alert>;
  return <SettingsCard title={t("进化状态", "Evolution status")}>
    <LoadRows result={result} />
    {result.value && <>
      <Stack direction="row" spacing={1} useFlexGap sx={{ flexWrap: "wrap" }}>
        <Chip label={t("问题", "Findings") + " · " + asRows(result.value.findings).length} />
        <Chip label={t("待审核", "Pending review") + " · " + asRows(result.value.pending).length} />
        <Chip label={result.value.autoEnabled ? t("自动进化已启用", "Automatic evolution enabled") : t("自动进化已停用", "Automatic evolution disabled")} />
      </Stack>
      <RowTable title={t("待审核提案", "Pending proposals")} rows={asRows(result.value.pending)} columns={[
        ["title", t("标题", "Title")], ["assetId", t("资产", "Asset")], ["status", t("状态", "Status")],
      ]} />
    </>}
    <LegacyAction href={previous("evolution")} label={t("打开进化提案、试用与策略", "Open proposals, trials and policies")} />
  </SettingsCard>;
}

function Analytics({ scope, page }: { scope: Scope; page: "observability" | "usage" }) {
  const { t } = useShell();
  const [origin, setOrigin] = useState<AnalyticsOrigin>("all");
  const result = useQuery(useCallback((signal: AbortSignal) =>
    operationsJson<Row>({ action: "getAnalytics", projectId: scope.project || undefined, origin }, signal), [scope.project, origin]));
  const summary = object(result.value?.summary);
  const columns: [string, string][] = page === "usage" ? [
    ["totalTokens", t("总 Token", "Total tokens")], ["inputTokens", t("输入 Token", "Input tokens")],
    ["outputTokens", t("输出 Token", "Output tokens")], ["cacheReadTokens", t("缓存读取 Token", "Cache reads")],
    ["totalCostUsd", t("费用（USD）", "Cost (USD)")], ["toolCalls", t("工具调用", "Tool calls")],
  ] : [
    ["totalRuns", t("运行数", "Total runs")], ["succeededRuns", t("成功", "Succeeded")],
    ["failedRuns", t("失败", "Failed")], ["waitingRuns", t("等待", "Waiting")],
    ["p95DurationMs", t("P95 时长（毫秒）", "P95 duration (ms)")],
  ];
  const title = page === "usage" ? t("用量", "Usage") : t("运行观测", "Execution observability");
  return <SettingsCard title={title}>
    <SelectField label={t("来源", "Origin")} value={origin} options={[
      ["all", t("全部", "All")], ["internal", t("内部", "Internal")], ["external", t("外部", "External")],
    ]} change={value => setOrigin(value as AnalyticsOrigin)} />
    <LoadRows result={result} />
    {result.value && <RowTable title={title} rows={columns.map(([key, label]) => ({ id: key, name: label, value: summary[key] }))}
      columns={[["name", t("指标", "Metric")], ["value", t("数值", "Value")]]} />}
    <Typography color="text.secondary" variant="body2">{t("统计范围取决于当前账号可访问的项目。", "Statistics cover projects accessible to your account.")}</Typography>
    <Button href={routeHref("runs", "", scope.project)}>{t("查看运行", "View runs")}</Button>
    <LegacyAction href={previous("observability")} label={t("趋势图与详细统计", "Trends and detailed statistics")} />
  </SettingsCard>;
}
