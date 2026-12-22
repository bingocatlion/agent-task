// SPDX-License-Identifier: GPL-3.0-only
import { lazy, Suspense, useCallback, useEffect, useState } from "react";
import type { FormEvent } from "react";
import { Alert, Button, MenuItem, Paper, Stack, TextField, Typography } from "@mui/material";
import { invoke } from "@tauri-apps/api/core";
import type { HubApi, HubProjectDispatch } from "@mantis/sdk";
import type { InboxRunFocus } from "./actionInboxNavigation";
import { LoadFeedback } from "./Shell";
import { message } from "./taskPresentation";
import { setExecutionSession } from "./execution/desktop";
import type { DesktopConnection } from "./execution/desktop";
import { baseAddress, useRoute, workbenchHref } from "./execution/navigation";
import { errorText, useQuery } from "./execution/query";
import type { RunHref } from "./execution/navigation";
import { useExecutionScope } from "./execution/scope";
import { LocalExecutionBinding } from "./execution/LocalExecutionBinding";

const ExecutionWorkspace = lazy(() => import("./execution/ExecutionWorkspace")
  .then(module => ({ default: module.ExecutionWorkspace })));
const readConnection = () => invoke<DesktopConnection>("execution_connection");
type LocalStatus = { address?: string; error?: string; runner_error?: string };
const readLocalStatus = () => invoke<LocalStatus>("local_execution_status");

export function DesktopExecution({ api, project, runs, openTask, showBoard, inboxFocus }: {
  api: HubApi;
  project: string;
  runs: HubProjectDispatch[];
  inboxFocus?: InboxRunFocus;
  openTask(id: string): void;
  showBoard(): void;
}) {
  const route = useRoute();
  const settings = useQuery(readConnection);
  const localStatus = useQuery(readLocalStatus, 5000);
  const bindings = useQuery(useCallback((signal: AbortSignal) => api.executionProjects(project, { signal }), [api, project]), 5000);
  const [changed, setChanged] = useState<DesktopConnection>();
  const [editing, setEditing] = useState(false);
  const [configuring, setConfiguring] = useState(false);
  const [address, setAddress] = useState("");
  const [token, setToken] = useState("");
  const [localLogin, setLocalLogin] = useState<"sign-in" | "register">();
  const [login, setLogin] = useState("");
  const [password, setPassword] = useState("");
  const [busy, setBusy] = useState(false);
  const [restarting, setRestarting] = useState(false);
  const [error, setError] = useState("");
  const connection = changed ?? settings.value ?? (settings.error ? {} : undefined);
  const origin = baseAddress(connection?.address ?? "");
  const { projects: platformProjects, rightSite, linkedRun, selected, runHref, receiptLoading } =
    useExecutionScope(api, route, project, origin, bindings.value, runs);
  const onlyProject = platformProjects.length === 1 ? platformProjects[0] : "";
  const canBrowse = Boolean(connection?.session && bindings.value && !editing);
  const local = Boolean(connection?.session && origin && origin === baseAddress(localStatus.value?.address ?? "") && !editing);
  if (configuring && local) setExecutionSession(connection?.session, connection?.address);

  useEffect(() => {
    if (canBrowse && !route.id && !route.project && onlyProject) {
      location.hash = workbenchHref(project, onlyProject, "runs", "", "", origin);
    }
  }, [canBrowse, onlyProject, origin, project, route.id, route.project]);

  async function connect(event: FormEvent) {
    event.preventDefault();
    setBusy(true);
    setError("");
    try {
      const next = localLogin
        ? await invoke<DesktopConnection>("connect_local_execution", { login, password, register: localLogin === "register" })
        : await invoke<DesktopConnection>("connect_execution", { address: editing ? address : address || connection?.address || "", token });
      setExecutionSession(next.session, next.address);
      setChanged(next);
      setEditing(false);
      setAddress("");
      setToken("");
      setPassword("");
      setLocalLogin(undefined);
    } catch (err) {
      setError(typeof err === "string" ? err : message(err));
    } finally {
      setBusy(false);
    }
  }

  async function disconnect() {
    setBusy(true);
    setError("");
    try {
      await invoke("disconnect_execution");
      setExecutionSession(undefined);
      setChanged({ address: connection?.address });
      setEditing(false);
      setAddress("");
      setToken("");
    } catch (err) {
      setError(typeof err === "string" ? err : message(err));
    } finally {
      setBusy(false);
    }
  }

  async function restartLocal() {
    setRestarting(true);
    setError("");
    try {
      await invoke("restart_local_execution", {
        component: localStatus.value?.error ? "service" : "runner",
      });
    } catch (err) {
      setError(typeof err === "string" ? err : message(err));
    } finally {
      setRestarting(false);
      localStatus.refresh();
    }
  }

  if (!connection) return <LoadFeedback loading={settings.loading} error={errorText(settings.error)} retry={settings.refresh} />;

  return <Stack spacing={2.5}>
    <Stack direction="row" spacing={1} sx={{ alignItems: "center", flexWrap: "wrap" }} useFlexGap>
      {connection.session && !editing && <>
        <Typography color="text.secondary" variant="body2">{origin}</Typography>
        <Button onClick={() => { setAddress(connection.address ?? ""); setEditing(true); }}>更换执行连接</Button>
        <Button onClick={() => void disconnect()} disabled={busy}>退出执行账号</Button>
      </>}
      {local && <Button onClick={() => setConfiguring(true)}>配置本机派发</Button>}
      {canBrowse && platformProjects.length > 1 && <TextField
        select size="small" label="执行项目" value={platformProjects.includes(selected) ? selected : ""}
        sx={{ minWidth: 160 }}
        onChange={event => { location.hash = workbenchHref(project, event.target.value, "runs", "", "", origin); }}>
        <MenuItem value="" disabled>选择执行项目</MenuItem>
        {platformProjects.map(id => <MenuItem key={id} value={id}>{id}</MenuItem>)}
      </TextField>}
    </Stack>
    {(localStatus.value?.error || localStatus.value?.runner_error) && <Alert severity="warning"
      action={<Button color="inherit" disabled={restarting} onClick={() => void restartLocal()}>重试</Button>}>
      {localStatus.value.error
        ? `本地执行服务 · ${localStatus.value.error}`
        : `本地 Runner · ${localStatus.value.runner_error}`}
    </Alert>}
    {(error || (!changed && settings.error != null)) && <Alert severity="error">{error || errorText(settings.error)}</Alert>}
    {(!connection.session || editing) && <Paper variant="outlined" sx={{ maxWidth: 520, p: 2.5 }}>
      <Stack component="form" spacing={1.5} onSubmit={connect}>
        <Typography variant="h6">连接执行平台</Typography>
        {localStatus.value?.address && <Stack direction="row" spacing={1} useFlexGap sx={{ flexWrap: "wrap" }}>
          <Button size="small" disabled={busy} onClick={() => { setLocalLogin("sign-in"); setToken(""); setError(""); }}>登录本机</Button>
          <Button size="small" disabled={busy} onClick={() => { setLocalLogin("register"); setToken(""); setError(""); }}>创建本机账号</Button>
          {localLogin && <Button size="small" disabled={busy} onClick={() => { setLocalLogin(undefined); setPassword(""); setError(""); }}>使用团队连接</Button>}
        </Stack>}
        {localLogin ? <>
          <TextField label="用户名" autoComplete="username" required value={login} disabled={busy} onChange={event => setLogin(event.target.value)} />
          <TextField label="密码" autoComplete={localLogin === "register" ? "new-password" : "current-password"}
            type="password" required value={password} disabled={busy} onChange={event => setPassword(event.target.value)} />
        </> : <>
          <TextField label="执行平台地址" required value={editing ? address : address || connection.address || ""}
            placeholder="https://mantis.example.com" disabled={busy}
            onChange={event => { setEditing(true); setAddress(event.target.value); }} />
          <TextField label="执行平台个人访问 Token" type="password" autoComplete="off" value={token} disabled={busy}
            onChange={event => setToken(event.target.value)} />
        </>}
        <Stack direction="row" spacing={1}>
          <Button variant="contained" type="submit" disabled={busy}>{localLogin === "register" ? "创建并登录" : localLogin ? "登录" : "连接"}</Button>
          {connection.session && <Button disabled={busy} onClick={() => { setEditing(false); setToken(""); setLocalLogin(undefined); setPassword(""); }}>取消</Button>}
        </Stack>
      </Stack>
    </Paper>}
    {canBrowse && receiptLoading && <LoadFeedback loading />}
    {canBrowse && !selected && !receiptLoading && <Alert severity="info" action={onlyProject && <Button color="inherit"
      onClick={() => { location.hash = workbenchHref(project, onlyProject, "runs", "", "", origin); }}>
      打开当前连接的运行
    </Button>}>
      {route.id || !rightSite ? "此链接不属于当前 Hub 项目或执行连接。" : platformProjects.length
        ? "请选择此 Hub 项目对应的执行项目。" : "当前 Hub 项目没有指向此执行平台的启用派发绑定。"}
    </Alert>}
    {connection.session && !editing && <LoadFeedback loading={bindings.loading} error={errorText(bindings.error)} retry={bindings.refresh} />}
    {configuring && local && <LocalExecutionBinding hubProject={project} sessionId={connection.session!}
      close={() => setConfiguring(false)} bound={platformProject => {
        setConfiguring(false);
        bindings.refresh();
        location.hash = workbenchHref(project, platformProject, "runs", "", "", origin);
      }} />}
    {canBrowse && selected && <Suspense fallback={<LoadFeedback loading />}>
      <ConnectedWorkspace key={`${connection.session}:${selected}`} session={connection.session!} project={selected} address={origin}
        runHref={runHref} inboxFocus={inboxFocus} backToTask={linkedRun ? () => openTask(linkedRun.task_id) : undefined} showTaskBoard={showBoard} />
    </Suspense>}
  </Stack>;
}

function ConnectedWorkspace({ session, project, address, backToTask, showTaskBoard, runHref, inboxFocus }: {
  session: number;
  project: string;
  address: string;
  backToTask?: () => void;
  runHref: RunHref;
  inboxFocus?: InboxRunFocus;
  showTaskBoard(): void;
}) {
  setExecutionSession(session, address);
  return <ExecutionWorkspace embeddedProject={project} backToTask={backToTask} showTaskBoard={showTaskBoard} runHref={runHref} inboxFocus={inboxFocus} />;
}
