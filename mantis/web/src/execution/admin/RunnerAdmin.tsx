// SPDX-License-Identifier: GPL-3.0-only
import { useCallback, useState } from "react";
import { Alert, Button, Chip, FormControlLabel, Stack, Switch, TextField, Typography } from "@mui/material";
import { useShell } from "../../Shell";
import { canWrite } from "../api";
import { useQuery } from "../query";
import { AdminDialog, Confirm, LegacyAction, LoadRows, RowTable, SecretOnce, SelectField, SettingsCard } from "./Controls";
import { adminJson, getRunnerDefaults } from "./sdk";
import type { AdminCall } from "./sdk";
import { asRows, object, strings, text } from "./types";
import type { Row, Scope } from "./types";

type Action = { type: "bind" | "default" | "limit" | "share" | "details" | "remove" | "privileged"; row?: Row };

export function RunnerAdmin({ scope }: { scope: Scope }) {
  const { t } = useShell();
  const { project, projects, session } = scope;
  const results = useQuery(useCallback(async (signal: AbortSignal) => {
    const projectId = project || undefined;
    const [machines, defaults] = await Promise.all([
      adminJson<Row[]>({ action: "listRunners", projectId }, signal),
      session.user?.id ? getRunnerDefaults(projectId, signal) : Promise.resolve(undefined),
    ]);
    return { machines: asRows(machines), defaults };
  }, [project, session.user?.id]), 8000);
  const [action, setAction] = useState<Action>();
  const [issued, setIssued] = useState<{ code: string; expiresAt: string }>();
  const canChoose = !!session.user?.id && (!project || canWrite(session, projects.find(item => item.id === project)));
  const fixedRunner = session.executionMode === "fixed-runner";
  const defaults = results.value?.defaults ?? {};
  const platform = object(defaults.platformRunner);
  const machines = results.value?.machines ?? [];
  const defaultId = text(project ? defaults.projectRunnerId : defaults.runnerId);
  const defaultName = text(machines.find(row => row.id === defaultId)?.name) || defaultId;
  const defaultMode = project && (defaults.projectRunnerMode === "auto" ? t("自动选择", "Automatic") :
    defaults.projectRunnerMode === "platform" ? t("平台 Runner", "Platform Runner") : "");
  const owns = (row: Row) => !!session.user?.id && text(row.ownerUserId) === String(session.user.id);
  const saved = () => { setAction(undefined); results.refresh(); };
  const actions = (row: Row) => <Stack direction="row" spacing={0.5} useFlexGap sx={{ flexWrap: "wrap" }}>
    <Button size="small" onClick={() => setAction({ type: "details", row })}>{t("详情", "Details")}</Button>
    {owns(row) && <>
      <Button size="small" onClick={() => setAction({ type: "limit", row })}>{t("并发上限", "Run limit")}</Button>
      <Button size="small" onClick={() => setAction({ type: "share", row })}>{t("共享项目", "Share projects")}</Button>
      {!fixedRunner && <Button size="small" onClick={() => setAction({ type: "privileged", row })}>{t("特权沙箱", "Privileged sandbox")}</Button>}
      {row.status === "offline" && <Button color="error" size="small" onClick={() => setAction({ type: "remove", row })}>{t("解绑", "Remove")}</Button>}
    </>}
  </Stack>;
  return <Stack spacing={2}>
    <SettingsCard title={t("执行机器", "Execution machines")}>
      <Stack direction="row" spacing={1}>
        {session.user?.id && <Button variant="contained" onClick={() => setAction({ type: "bind" })}>{t("绑定 Runner", "Bind Runner")}</Button>}
        <Button onClick={results.refresh}>{t("刷新", "Refresh")}</Button>
      </Stack>
      <LoadRows result={results} />
      <RowTable title={t("执行机器", "Execution machines")} rows={machines} columns={[
        ["name", t("名称", "Name")], ["status", t("状态", "Status")], ["os", t("系统", "System")],
        ["runnerVersion", t("版本", "Version")], ["runLimit", t("并发上限", "Run limit")],
      ]} actions={actions} />
    </SettingsCard>
    {results.value?.defaults && <SettingsCard title={fixedRunner ? t("默认执行机器", "Default Runner") : t("默认执行与平台 Runner", "Default execution and platform Runner")}>
      <Stack direction="row" spacing={1} useFlexGap sx={{ flexWrap: "wrap" }}>
        <Chip label={defaultMode || defaultName || t("继承默认", "Inherited default")} />
        {!!platform.status && <Chip variant="outlined" label={t("平台", "Platform") + " · " + text(platform.status) + " · " + text(platform.runLimit)} />}
      </Stack>
      <Stack direction="row" spacing={1} useFlexGap sx={{ flexWrap: "wrap" }}>
        {canChoose && results.value && <Button onClick={() => setAction({ type: "default" })}>{t("设置默认机器", "Set default machine")}</Button>}
        {platform.canEditLimit === true && <>
          <Button onClick={() => setAction({ type: "limit", row: platform })}>{t("平台并发上限", "Platform run limit")}</Button>
          <Button onClick={() => setAction({ type: "privileged", row: platform })}>{t("平台特权沙箱", "Platform privileged sandbox")}</Button>
        </>}
      </Stack>
    </SettingsCard>}
    {action && <RunnerAction action={action} scope={scope} machines={machines} defaults={defaults} save={saved}
      close={() => setAction(undefined)} issued={setIssued} />}
    {issued && <SecretOnce title={t("Runner 绑定码", "Runner binding code")} value={issued.code} expires={issued.expiresAt} close={() => setIssued(undefined)} />}
  </Stack>;
}

function RunnerAction({ action, scope, machines, defaults, save, close, issued }: {
  action: Action; scope: Scope; machines: Row[]; defaults: Row; save(): void; close(): void;
  issued(value: { code: string; expiresAt: string }): void;
}) {
  const { t } = useShell();
  const { project, projects, session } = scope;
  const row = machines.find(machine => action.row?.id && machine.id === action.row.id) ?? action.row ?? {};
  const runnerId = text(row.id) || "platform";
  const options = projects.filter(item => canWrite(session, item));
  const [shares, setShares] = useState(() => strings(row.sharedProjectIds).filter(id => options.some(item => item.id === id)));
  const [limit, setLimit] = useState(text(row.runLimit) || "1");
  const [privileged, setPrivileged] = useState(row.allowPrivilegedSandbox === true);
  const [selection, setSelection] = useState(() => {
    if (project && defaults.projectRunnerMode) return "mode:" + text(defaults.projectRunnerMode);
    const id = text(project ? defaults.projectRunnerId : defaults.runnerId);
    return id ? "runner:" + id : "";
  });
  const choices: [string, string][] = [["", t("继承默认", "Inherited default")]];
  const fixedRunner = session.executionMode === "fixed-runner";
  if (project && (!fixedRunner || session.runnerAutoAssignmentEnabled)) choices.push(["mode:auto", t("自动选择", "Automatic")]);
  if (project && !fixedRunner) choices.push(["mode:platform", t("平台 Runner", "Platform Runner")]);
  for (const machine of machines) {
    const canAssign = project ? machine.canUseInProject === true : text(machine.ownerUserId) === String(session.user?.id);
    if (canAssign && (machine.status === "online" || selection === "runner:" + text(machine.id))) {
      choices.push(["runner:" + text(machine.id), text(machine.name) || text(machine.id)]);
    }
  }
  const update = async (call: AdminCall) => { await adminJson(call); save(); };
  switch (action.type) {
    case "bind":
      return <AdminDialog title={t("绑定 Runner", "Bind Runner")} close={close} action={t("生成绑定码", "Generate code")} secret
        submit={async () => { issued(await adminJson({ action: "issueRunnerBindCode" })); save(); }}>
        <Typography>{t("在要绑定的机器上安装 Runner，再输入一次性绑定码。", "Install Runner on your machine and enter the one-time binding code.")}</Typography>
        <LegacyAction href="/runners/install.sh" label={t("下载 Runner 安装脚本", "Download the Runner installer")} />
      </AdminDialog>;
    case "default":
      return <AdminDialog title={t("设置默认机器", "Set default machine")} close={close} submit={async () => {
        const [kind, value] = selection.split(/:(.*)/s);
        await update({ action: "setRunnerDefault", projectId: project || undefined, input: {
          runnerId: kind === "runner" ? value : "", mode: kind === "mode" ? value : "",
        } });
      }}>
        <SelectField label={t("执行目标", "Execution target")} value={choices.some(choice => choice[0] === selection) ? selection : ""} options={choices} change={value => setSelection(String(value))} />
      </AdminDialog>;
    case "limit":
      return <AdminDialog title={t("并发上限", "Run limit")} close={close} submit={() => update({ action: "setRunnerRunLimit", runnerId, runLimit: Number(limit) })}>
        <TextField required label={t("任务数", "Maximum runs")} type="number" helperText={t("0 表示不设上限", "0 for unlimited")} value={limit} onChange={event => setLimit(event.target.value)}
          slotProps={{ htmlInput: { min: 0, step: 1 } }} />
      </AdminDialog>;
    case "share":
      return <AdminDialog title={t("共享项目", "Share projects")} close={close} submit={() => update({ action: "setRunnerSharedProjects", runnerId,
        projectIds: [...shares, ...strings(row.sharedProjectIds).filter(id => !options.some(item => item.id === id))],
      })}>
        <SelectField label={t("项目", "Projects")} value={shares} multiple options={options.map(item => [item.id, item.name])} change={value => setShares(strings(value))} />
      </AdminDialog>;
    case "privileged":
      return <AdminDialog title={t("特权沙箱", "Privileged sandbox")} close={close} submit={() => update({ action: "setRunnerPrivilegedSandbox", runnerId, allowed: privileged })}>
        <FormControlLabel control={<Switch checked={privileged} onChange={event => setPrivileged(event.target.checked)} />}
          label={t("允许以特权模式运行 Docker 沙箱", "Allow Docker sandboxes to run in privileged mode")} />
      </AdminDialog>;
    case "remove":
      return <Confirm title={t("解绑机器", "Remove Runner")} message={text(row.name)} close={close}
        submit={() => update({ action: "removeRunner", runnerId })} />;
    case "details":
      return <RunnerDetails row={row} close={close} owns={text(row.ownerUserId) === String(session.user?.id)} />;
  }
}

function RunnerDetails({ row, close, owns }: { row: Row; close(): void; owns: boolean }) {
  const { t } = useShell();
  const [runtimes, setRuntimes] = useState(() => asRows(row.runtimes));
  const [edit, setEdit] = useState<Row>();
  const [checking, setChecking] = useState(false);
  const [retry, setRetry] = useState(false);
  const [maintenance, setMaintenance] = useState<Row>();
  const [result, setResult] = useState<{ success: boolean; message: string }>();
  const id = text(row.id);
  const inspect = async () => {
    setChecking(true);
    setResult(undefined);
    try {
      const status = await adminJson<Row>({ action: "getRunnerMaintenance", runnerId: id, statusOnly: retry });
      setMaintenance(status);
    } catch {
      setResult({ success: false, message: t("暂时无法读取更新状态。", "Update status is unavailable.") });
    } finally {
      setChecking(false);
    }
  };
  return <SettingsCard title={text(row.name) || "Runner"}>
    <RowTable title={t("运行环境", "Runtimes")} rows={runtimes.map(runtime => ({ ...runtime, id: runtime.provider }))}
      columns={[["provider", t("执行器", "Executor")], ["version", t("版本", "Version")], ["status", t("状态", "Status")],
        ["authMode", t("认证方式", "Authentication")]]}
      actions={owns ? runtime => <Button size="small" onClick={() => setEdit(runtime)}>{t("配置运行环境", "Configure runtime")}</Button> : undefined} />
    {owns && <>
      {result && <Alert severity={result.success ? "success" : "error"} onClose={() => setResult(undefined)}>{result.message}</Alert>}
      {maintenance && <Typography>{[maintenance.status, maintenance.current, maintenance.version].map(text).filter(Boolean).join(" · ")}</Typography>}
      <Stack direction="row" spacing={1} useFlexGap sx={{ flexWrap: "wrap" }}>
        <Button disabled={checking || row.status !== "online"} onClick={inspect}>{retry ? t("刷新更新状态", "Refresh update status") : t("检查 Runner 更新", "Check for Runner update")}</Button>
        {maintenance?.status === "available" && maintenance.canUpdate === true &&
          <Button color="warning" onClick={() => setEdit({ maintenance: true })}>{t("更新 Runner", "Update Runner")}</Button>}
      </Stack>
      <LegacyAction href="/?mantisLegacy=1#/runners" label={t("已登录账号的模型和 CLI 更新", "Signed-in account models and CLI updates")} />
    </>}
    {edit?.maintenance === true && <Confirm title={t("更新 Runner", "Update Runner")}
      message={t("更新会在机器空闲时重启 Runner。", "Updating restarts the Runner when it is idle.")} close={() => setEdit(undefined)}
      submit={async () => { setMaintenance(await adminJson<Row>({ action: "applyRunnerMaintenance", runnerId: id })); setRetry(true); }} />}
    {edit && !!edit.provider && <RuntimeEdit key={text(edit.provider)} runnerId={id} row={edit} close={() => setEdit(undefined)}
      onUpdate={setRuntimes} onProbe={success => setResult({ success, message: success ? t("检查通过", "Runtime check passed") : t("检查失败", "Runtime check failed") })} />}
    <Button onClick={close}>{t("关闭", "Close")}</Button>
  </SettingsCard>;
}

function RuntimeEdit({ runnerId, row, close, onUpdate, onProbe }: {
  runnerId: string; row: Row; close(): void; onUpdate(value: Row[]): void; onProbe(success: boolean): void;
}) {
  const { t } = useShell();
  const provider = text(row.provider);
  const supportsLogin = ["codex", "claude-code", "agy"].includes(provider);
  const [authMode, setAuthMode] = useState(text(row.authMode) || "local");
  const [enabled, setEnabled] = useState(row.status !== "disabled");
  const [probe, setProbe] = useState(false);
  return <AdminDialog title={provider} close={close} submit={async () => {
    const saved = await adminJson<Row>({ action: "setRunnerRuntime", input: {
      runnerId, provider, status: enabled ? "online" : "disabled", authMode: supportsLogin ? authMode : undefined,
    } });
    onUpdate(asRows(saved.runtimes));
    if (probe && enabled) {
      try { await adminJson({ action: "testRunnerRuntime", runnerId, provider }); onProbe(true); }
      catch { onProbe(false); }
    }
  }}>
    <FormControlLabel label={t("已启用", "Enabled")} control={<Switch checked={enabled} onChange={event => setEnabled(event.target.checked)} />} />
    {supportsLogin && <SelectField label={t("认证方式", "Authentication")} value={authMode}
      options={[["local", t("使用机器登录状态", "Use machine login")], ["personal", t("使用个人凭据", "Use personal credentials")]]}
      change={value => setAuthMode(String(value))} />}
    <FormControlLabel label={t("保存后检查运行环境", "Check the runtime after saving")}
      control={<Switch checked={probe && enabled} disabled={!enabled} onChange={event => setProbe(event.target.checked)} />} />
  </AdminDialog>;
}
