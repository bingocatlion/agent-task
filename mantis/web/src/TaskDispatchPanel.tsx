import { useEffect, useRef, useState } from "react";
import { Alert, Box, Button, Chip, Link, MenuItem, Stack, TextField, Typography } from "@mui/material";
import { MantisSdkError } from "@mantis/sdk";
import type { HubApi, HubDispatchAction, HubDispatchStatus, HubTask, HubTaskDispatch } from "@mantis/sdk";
import { legacyRunHref, muiRunHref } from "./execution/navigation";
import type { ReviewScope } from "./reviewWriteJournal";
import {
  clearPendingRunnerControl, clearPendingRunnerDispatch, readPendingRunnerControl,
  readPendingRunnerDispatch, storePendingRunnerControl, storePendingRunnerDispatch,
} from "./runnerWriteJournal";
import type { PendingRunnerControl, PendingRunnerDispatch } from "./runnerWriteJournal";
import { newRequestID, writeMayHaveCommitted } from "./taskPresentation";

export const dispatchStatusLabels: Record<HubDispatchStatus, string> = {
  submitting: "正在提交",
  unresolved: "待对账",
  running: "执行中",
  succeeded: "运行成功",
  failed: "运行失败",
  cancelled: "已取消",
};

const terminal = (status: HubDispatchStatus) => ["succeeded", "failed", "cancelled"].includes(status);
const describe = (error: unknown) => error instanceof Error ? error.message : "操作未完成，请重试。";
export const dispatchTargetLabel = (runnerId?: string) => runnerId === "project-auto" ? "项目自动分配" : runnerId;
const controlLabels: Record<PendingRunnerControl["action"], string> = {
  cancel: "取消运行",
  release: "释放占用",
  retry: "恢复待领",
};

export function TaskDispatchPanel({ api, dispatchApi = api, project, task, owner, canDispatch, scope, dispatchScope = scope, openRun }: {
  api: HubApi;
  dispatchApi?: Pick<HubApi, "taskDispatch" | "dispatchTask" | "resumeDispatch">;
  dispatchScope?: ReviewScope;
  project: string;
  task: HubTask;
  owner: boolean;
  canDispatch: boolean;
  scope: ReviewScope;
  openRun?: (run: NonNullable<HubTaskDispatch["dispatch"]>) => void;
}) {
  const [view, setView] = useState<HubTaskDispatch>();
  const [selected, setSelected] = useState("");
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const [pendingControl, setPendingControl] = useState(() => owner ? readPendingRunnerControl(scope, project, task.id) : undefined);
  const [pendingDispatch, setPendingDispatch] = useState(() => canDispatch ? readPendingRunnerDispatch(dispatchScope, project, task.id, Boolean(openRun)) : undefined);
  const working = useRef(false);

  useEffect(() => {
    const controller = new AbortController();
    const options = { signal: controller.signal };
    let refreshing = false;
    async function refresh() {
      if (refreshing || working.current) return;
      refreshing = true;
      try {
        const next = await dispatchApi.taskDispatch(project, task.id, options);
        if (controller.signal.aborted) return;
        setView(next);
        if (next.dispatch?.can_resume && next.dispatch.status === "running") {
          await dispatchApi.resumeDispatch(project, next.dispatch.request_id, options);
          const updated = await dispatchApi.taskDispatch(project, task.id, options);
          if (!controller.signal.aborted) setView(updated);
        }
      } catch (err) {
        if (!controller.signal.aborted) {
          if (err instanceof MantisSdkError && (err.status === 401 || err.status === 403)) {
            setView(undefined);
            if (dispatchApi !== api) {
              const original = await api.taskDispatch(project, task.id, options).catch(() => undefined);
              if (!controller.signal.aborted) setView(original);
            }
          }
          setError(describe(err));
        }
      } finally {
        refreshing = false;
      }
    }
    void refresh();
    const timer = window.setInterval(refresh, 3000);
    return () => {
      controller.abort();
      window.clearInterval(timer);
    };
  }, [api, dispatchApi, project, task.id]);

  async function respond(action: () => Promise<unknown>) {
    if (working.current) return;
    working.current = true;
    setBusy(true);
    setError("");
    try {
      await action();
      setView(await dispatchApi.taskDispatch(project, task.id));
    } catch (err) {
      setError(describe(err));
    } finally {
      working.current = false;
      setBusy(false);
    }
  }

  const d = view?.dispatch;
  const targets = view?.targets ?? [];
  const target = targets.find((item) => item.id === selected) ?? targets[0];
  const canStart = canDispatch && task.status === "todo" && target && (!d || terminal(d.status));
  const unresolvedControl = owner ? pendingControl : undefined;
  const unresolvedDispatch = canDispatch ? pendingDispatch : undefined;
  const unresolvedWrite = unresolvedControl || unresolvedDispatch;
  const controlsDisabled = busy || Boolean(unresolvedWrite);
  if (!d && !canStart && !error && !unresolvedWrite) return null;

  function dispatch() {
    if (!target || !canStart || unresolvedWrite || working.current) return;
    const { id, version, base_url, platform_project, workflow_id, runner_id } = target;
    const command: PendingRunnerDispatch = {
      project, taskId: task.id, requestId: newRequestID("runner-dispatch"),
      target: { id, version, base_url, platform_project, workflow_id, runner_id },
    };
    storePendingRunnerDispatch(dispatchScope, command, Boolean(openRun));
    setPendingDispatch(command);
    return submitDispatch(command);
  }

  function submitDispatch(command: PendingRunnerDispatch) {
    if (!canDispatch) return;
    function settle() {
      clearPendingRunnerDispatch(dispatchScope, command, Boolean(openRun));
      setPendingDispatch(undefined);
    }
    return respond(async () => {
      try {
        const receipt = await dispatchApi.dispatchTask(command.project, command.taskId, command.requestId, command.target);
        const pinned = receipt?.target;
        const original = command.target;
        if (receipt?.task_id !== command.taskId || !Number.isSafeInteger(receipt.attempt) || receipt.attempt < 1 ||
          !Object.hasOwn(dispatchStatusLabels, receipt.status) || pinned?.id !== original.id ||
          pinned.version !== original.version || pinned.base_url !== original.base_url ||
          pinned.platform_project !== original.platform_project || pinned.workflow_id !== original.workflow_id ||
          pinned.runner_id !== original.runner_id) {
          throw new MantisSdkError("protocol", "执行派发应答与原请求不一致。");
        }
      } catch (error) {
        if (!writeMayHaveCommitted(error)) settle();
        throw error;
      }
      settle();
    });
  }

  function control(action: HubDispatchAction) {
    if (!d || !owner || working.current) return;
    if (action === "inspect") return respond(() => api.controlDispatch(project, d.request_id, action));
    if (unresolvedControl) return;
    const command = {
      project, taskId: task.id, dispatchId: d.request_id, attempt: d.attempt, action,
      requestId: newRequestID("runner-control"),
    };
    storePendingRunnerControl(scope, command);
    setPendingControl(command);
    return submitControl(command);
  }

  function submitControl(command: PendingRunnerControl) {
    if (!owner) return;
    function settle() {
      clearPendingRunnerControl(scope, command);
      setPendingControl(undefined);
    }
    return respond(async () => {
      try {
        const receipt = await api.controlDispatch(command.project, command.dispatchId, command.action, command.requestId);
        if (receipt?.task_id !== command.taskId || receipt.attempt !== command.attempt ||
          !Object.hasOwn(dispatchStatusLabels, receipt.status)) {
          throw new MantisSdkError("protocol", "执行控制应答与原请求不一致。");
        }
      } catch (error) {
        if (!writeMayHaveCommitted(error)) settle();
        throw error;
      }
      settle();
    });
  }

  return (
    <Stack component="section" spacing={1} aria-label="执行派发">
      <Typography variant="subtitle2">执行派发</Typography>
      {error && <Alert severity="error">{error}</Alert>}
      {unresolvedDispatch && (
        <Alert severity="warning" action={
          <Button color="inherit" size="small" disabled={busy} onClick={() => submitDispatch(unresolvedDispatch)}>重试原派发</Button>
        }>
          「{unresolvedDispatch.target.workflow_id} · {dispatchTargetLabel(unresolvedDispatch.target.runner_id)}」的派发等待确认。
        </Alert>
      )}
      {unresolvedControl && (
        <Alert severity="warning" action={
          <Button color="inherit" size="small" disabled={busy} onClick={() => submitControl(unresolvedControl)}>重试原控制</Button>
        }>
          第 {unresolvedControl.attempt} 次尝试的「{controlLabels[unresolvedControl.action]}」等待确认。
        </Alert>
      )}
      {d && (
        <>
          <Stack direction="row" useFlexGap spacing={1} sx={{ alignItems: "center", flexWrap: "wrap" }}>
            <Chip size="small" label={d.cancel_requested && !terminal(d.status) ? "正在取消" : dispatchStatusLabels[d.status]} />
            <Typography variant="caption">尝试 {d.attempt}{d.automatic ? " · 自动派发" : ""}</Typography>
          </Stack>
          {d.workflow_id && <Typography variant="body2">工作流 {d.workflow_id} · {dispatchTargetLabel(d.runner_id)}</Typography>}
          {d.run_url && d.run_id && <>
            {openRun ? <Button size="small" onClick={() => openRun(d)}>查看运行 {d.run_id}</Button> : <Link href={muiRunHref(d.run_url, d.run_id, d.platform_project) ?? d.run_url} target="_blank" rel="noopener noreferrer" variant="body2">查看运行 {d.run_id}</Link>}
            <Link href={legacyRunHref(d.run_url, d.run_id, d.platform_project) ?? d.run_url} target="_blank" rel="noopener noreferrer" variant="body2" color="text.secondary">旧版运行</Link>
          </>}
          {d.release_pending && <Alert severity="warning">运行已结束，等待负责人释放任务占用。</Alert>}
          {d.evidence && (
            <Box>
              <Typography variant="caption" color="text.secondary">执行证据</Typography>
              <Typography variant="body2" sx={{ whiteSpace: "pre-wrap", overflowWrap: "anywhere", maxHeight: 160, overflowY: "auto" }}>
                {d.evidence}
              </Typography>
            </Box>
          )}
          <Stack direction="row" useFlexGap spacing={1} sx={{ flexWrap: "wrap" }}>
            {d.can_resume && d.status !== "running" && (
              <Button size="small" disabled={busy} onClick={() => respond(() => api.resumeDispatch(project, d.request_id))}>继续对账</Button>
            )}
            {owner && !terminal(d.status) && <Button size="small" disabled={busy} onClick={() => control("inspect")}>检查平台状态</Button>}
            {owner && !terminal(d.status) && !d.cancel_requested && (
              <Button size="small" color="error" disabled={controlsDisabled} onClick={() => control("cancel")}>取消运行</Button>
            )}
            {owner && d.release_pending && <Button size="small" disabled={controlsDisabled} onClick={() => control("release")}>释放占用</Button>}
            {owner && !d.release_pending && d.attempt === task.attempt && task.status === "blocked" &&
              (d.status === "failed" || d.status === "cancelled") && (
                <Button size="small" disabled={controlsDisabled} onClick={() => control("retry")}>恢复待领</Button>
            )}
          </Stack>
        </>
      )}
      {canStart && (
        <Stack direction={{ xs: "column", sm: "row" }} spacing={1} sx={{ alignItems: { sm: "center" } }}>
          <TextField select fullWidth size="small" label="工作流与 Runner" value={target.id} disabled={controlsDisabled} onChange={(event) => setSelected(event.target.value)}>
            {targets.map((binding) => <MenuItem key={binding.id} value={binding.id}>{binding.workflow_id} · {dispatchTargetLabel(binding.runner_id)}</MenuItem>)}
          </TextField>
          <Button variant="contained" disabled={controlsDisabled} sx={{ whiteSpace: "nowrap" }} onClick={dispatch}>派发此任务</Button>
        </Stack>
      )}
    </Stack>
  );
}
