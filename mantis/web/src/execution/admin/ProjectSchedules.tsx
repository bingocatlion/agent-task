// SPDX-License-Identifier: GPL-3.0-only
import { useCallback, useState } from "react";
import { Alert, Button, FormControlLabel, Stack, Switch, TextField } from "@mui/material";
import { DataTable, useShell } from "../../Shell";
import { canWrite } from "../api";
import { routeHref } from "../navigation";
import { useQuery } from "../query";
import { workflows } from "../workflow-api";
import { AdminDialog, Confirm, LoadRows, SelectField, SettingsCard } from "./Controls";
import { nativeProjectSchedules } from "./operations-api";
import type { NativeProjectOccurrence, NativeProjectSchedule, NativeProjectScheduleInput } from "./operations-api";
import { adminJson } from "./sdk";
import { assetId } from "./types";
import type { Scope } from "./types";

const beijing = new Intl.DateTimeFormat(undefined, {
  timeZone: "Asia/Shanghai", dateStyle: "short", timeStyle: "short",
});

function displayTime(value?: string) {
  const date = value ? new Date(value) : undefined;
  return date && Number.isFinite(date.valueOf()) ? beijing.format(date) : "—";
}

function definition(schedule: NativeProjectSchedule): NativeProjectScheduleInput {
  const { name, workflowId, runnerId, cron, enabled, version } = schedule;
  return { name, workflowId, runnerId, cron, enabled, version };
}

export function ProjectSchedules({ scope }: { scope: Scope }) {
  const { t } = useShell();
  const projectId = scope.project;
  const list = useQuery(useCallback((signal: AbortSignal) => projectId
    ? nativeProjectSchedules.list(projectId, signal) : Promise.resolve([]), [projectId]), 8000);
  const [editing, setEditing] = useState<NativeProjectSchedule>();
  const [toggling, setToggling] = useState<NativeProjectSchedule>();
  const [history, setHistory] = useState<NativeProjectSchedule>();
  if (!projectId) return <Alert severity="info">{t("选择项目以查看定时触发。", "Select a project to view its schedule triggers.")}</Alert>;
  const project = scope.projects.find(row => row.id === projectId);
  const writable = Boolean(project && canWrite(scope.session, project));
  const title = t("项目定时触发", "Project schedule triggers");
  return <Stack spacing={2}>
    <SettingsCard title={title}>
      {writable && <Button variant="contained" onClick={() => setEditing({
        id: assetId(), projectId, name: "", workflowId: "", runnerId: "", cron: "", enabled: false, version: 0,
      })}>{t("新建调度", "Create schedule")}</Button>}
      <LoadRows result={list} />
      {list.value && <DataTable label={title} items={list.value.filter(row => row.projectId === projectId)}
        rowKey={row => row.id} empty={t("没有调度", "No schedules")} columns={[
          { label: t("名称", "Name"), render: row => row.name },
          { label: t("状态", "Status"), render: row => row.enabled ? t("已启用", "Enabled") : t("已停用", "Disabled") },
          { label: "Cron", render: row => row.cron },
          { label: t("下次触发（北京时间）", "Next trigger (Beijing)"), render: row => displayTime(row.nextRunAt) },
          { label: t("操作", "Actions"), render: row => <Stack direction="row" spacing={0.5} useFlexGap sx={{ flexWrap: "wrap" }}>
            <Button onClick={() => setHistory(row)}>{t("历史", "History")}</Button>
            {writable && <>
              <Button onClick={() => setEditing(row)}>{t("编辑", "Edit")}</Button>
              <Button onClick={() => setToggling(row)}>{row.enabled ? t("停用", "Disable") : t("启用", "Enable")}</Button>
            </>}
          </Stack> },
        ]} />}
    </SettingsCard>
    {history && <ProjectScheduleHistory key={history.id} schedule={history} close={() => setHistory(undefined)} />}
    {writable && editing && <ProjectScheduleEditor schedule={editing} saved={list.refresh} close={() => setEditing(undefined)} />}
    {writable && toggling && <Confirm
      title={toggling.enabled ? t("停用调度", "Disable schedule") : t("启用调度", "Enable schedule")}
      message={toggling.name} close={() => setToggling(undefined)} submit={async () => {
        await nativeProjectSchedules.save(projectId, toggling.id, { ...definition(toggling), enabled: !toggling.enabled });
        list.refresh();
      }} />}
  </Stack>;
}

type RunnerChoice = { id: string; name?: string; canUseInProject?: boolean };

function ProjectScheduleEditor({ schedule, close, saved }: {
  schedule: NativeProjectSchedule; close(): void; saved(): void;
}) {
  const { t } = useShell();
  const [draft, setDraft] = useState(() => definition(schedule));
  const projectId = schedule.projectId;
  const flows = useQuery(useCallback((signal: AbortSignal) => workflows.list(projectId, { signal }), [projectId]));
  const runners = useQuery(useCallback((signal: AbortSignal) => adminJson<RunnerChoice[]>({ action: "listRunners", projectId }, signal), [projectId]));
  const set = <K extends keyof NativeProjectScheduleInput>(key: K, value: NativeProjectScheduleInput[K]) =>
    setDraft(current => ({ ...current, [key]: value }));
  const flowOptions: [string, string][] = (flows.value ?? []).filter(flow => (
    flow.projectId === projectId && flow.status === "published" && !flow.generic
  )).map(flow => [flow.id, flow.name]);
  if (draft.workflowId && !flowOptions.some(([id]) => id === draft.workflowId)) {
    flowOptions.push([draft.workflowId, draft.workflowId]);
  }
  const runnerOptions: [string, string][] = (runners.value ?? []).filter(row => row.canUseInProject === true)
    .map(row => [row.id, row.name || row.id]);
  if (draft.runnerId && !runnerOptions.some(([id]) => id === draft.runnerId)) {
    runnerOptions.push([draft.runnerId, draft.runnerId]);
  }

  return <AdminDialog title={t("项目调度配置", "Project schedule configuration")} close={close} submit={async signal => {
    if (!Number.isSafeInteger(draft.version) || draft.version < 0) {
      throw new Error(t("无法确认调度版本，请刷新后重试。", "The schedule version is invalid. Refresh and try again."));
    }
    await nativeProjectSchedules.save(projectId, schedule.id, draft, signal);
    saved();
  }}>
    <TextField label={t("名称", "Name")} required value={draft.name} onChange={event => set("name", event.target.value)} />
    <LoadRows result={flows} />
    <SelectField label={t("已发布 LOOP", "Published LOOP")} required value={draft.workflowId}
      options={[["", t("选择 LOOP", "Select LOOP")], ...flowOptions]} change={value => set("workflowId", String(value))} />
    <LoadRows result={runners} />
    <SelectField label={t("共享 Runner", "Shared Runner")} required value={draft.runnerId}
      options={[["", t("选择 Runner", "Select Runner")], ...runnerOptions]} change={value => set("runnerId", String(value))} />
    <TextField label={t("Cron（北京时间）", "Cron (Beijing)")} required placeholder="15 8 * * 1"
      value={draft.cron} onChange={event => set("cron", event.target.value)} />
    <FormControlLabel label={t("启用", "Enabled")}
      control={<Switch checked={draft.enabled} onChange={event => set("enabled", event.target.checked)} />} />
  </AdminDialog>;
}

const statuses: Record<NativeProjectOccurrence["status"], [string, string]> = {
  claimed: ["已认领", "Claimed"],
  succeeded: ["已派发", "Dispatched"],
  failed: ["失败", "Failed"],
  skipped: ["已跳过", "Skipped"],
  canceled: ["已取消", "Canceled"],
};
const reasons: Record<string, [string, string]> = {
  no_eligible_issue: ["没有符合条件的待办需求", "No eligible pending issue"],
  scan_window_exhausted: ["本次扫描未找到候选需求", "No eligible issue in this scan"],
  already_started: ["需求已有执行", "Issue already dispatched"],
  issue_ineligible: ["需求当前不可派发", "Issue no longer eligible"],
  schedule_changed: ["调度配置已修改", "Schedule changed"],
  authority_revoked: ["项目或 Runner 权限已变更", "Project or Runner permission changed"],
  runner_unavailable: ["Runner 当前不可用", "Runner unavailable"],
  intent_changed: ["需求、LOOP 或仓库配置已修改", "Issue, LOOP or repository changed"],
  unsupported_execution: ["当前 LOOP 无法通过固定 Runner 执行", "LOOP cannot run on the fixed Runner"],
};

function ProjectScheduleHistory({ schedule, close }: { schedule: NativeProjectSchedule; close(): void }) {
  const { t } = useShell();
  const result = useQuery(useCallback((signal: AbortSignal) => (
    nativeProjectSchedules.history(schedule.projectId, schedule.id, signal)
  ), [schedule.projectId, schedule.id]), 4000);
  const title = t("调度历史", "Schedule history");
  return <SettingsCard title={title + " · " + schedule.name}>
    <LoadRows result={result} />
    {result.value && <DataTable label={title} items={result.value.filter(row => (
      row.id.schedule.projectId === schedule.projectId && row.id.schedule.scheduleId === schedule.id
    ))} rowKey={row => row.id.dueAt} empty={t("没有触发记录", "No occurrences")} columns={[
      { label: t("计划时间（北京时间）", "Due time (Beijing)"), render: row => displayTime(row.id.dueAt) },
      { label: t("状态", "Status"), render: row => statuses[row.status] ? t(...statuses[row.status]) : row.status },
      { label: t("说明", "Details"), render: row => row.reason && reasons[row.reason] ? t(...reasons[row.reason]) : row.reason || "—" },
      { label: t("需求", "Issue"), render: row => row.issueId || "—" },
      { label: t("任务", "Task"), render: row => row.taskId || "—" },
      { label: t("运行", "Run"), render: row => row.runId
        ? <Button href={routeHref("runs", row.runId, schedule.projectId)}>{t("查看运行", "View run")}</Button> : "—" },
    ]} />}
    <Button onClick={close}>{t("关闭", "Close")}</Button>
  </SettingsCard>;
}
