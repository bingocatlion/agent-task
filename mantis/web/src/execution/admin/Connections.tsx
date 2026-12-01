// SPDX-License-Identifier: GPL-3.0-only
import { useCallback, useEffect, useState } from "react";
import { Alert, Button, FormControlLabel, Link, Stack, Switch, TextField, Typography } from "@mui/material";
import { useShell } from "../../Shell";
import { canManage, canWrite } from "../api";
import { useQuery } from "../query";
import { AdminDialog, Confirm, LegacyAction, LoadRows, RowTable, SelectField, SettingsCard, useRows } from "./Controls";
import { asRows, get, object, pathId, send, text } from "./types";
import type { Row, Scope } from "./types";

export function Connections({ page, scope }: { page: "bots" | "knowledge" | "integrations"; scope: Scope }) {
  if (page === "bots") return <Bots scope={scope} />;
  if (page === "knowledge") return <Knowledge />;
  return <Integrations scope={scope} />;
}

const botsPath = "/api/notification-bots";

function Bots({ scope }: { scope: Scope }) {
  const { t } = useShell();
  const list = useQuery(useCallback((signal: AbortSignal) => scope.project
    ? get<Row[]>(botsPath, signal, { projectId: scope.project }) : Promise.resolve([]), [scope.project]));
  const [edit, setEdit] = useState<Row>();
  const [deleteRow, setDelete] = useState<Row>();
  const [sessions, setSessions] = useState("");
  const project = scope.projects.find(item => item.id === scope.project);
  if (!project) return <Alert severity="info">{t("在顶部选择项目以管理机器人。", "Select a project above to manage bots.")}</Alert>;
  const userId = scope.session.user?.id;
  const canMaintain = project.members?.some(member => member.userId === userId && member.role === "maintainer");
  const managed = (row: Row) => canManage(scope.session, project) ||
    (canWrite(scope.session, project) && (row.ownerId === userId || canMaintain));
  return <Stack spacing={2}>
    <SettingsCard title={t("通知机器人", "Notification bots")}>
      {canWrite(scope.session, project) && <Button variant="contained" onClick={() => setEdit({ channel: "wecom" })}>{t("新建机器人", "Create bot")}</Button>}
      <LoadRows result={list} />
      <RowTable title={t("通知机器人", "Notification bots")} rows={asRows(list.value)} columns={[
        ["name", t("名称", "Name")], ["channel", t("渠道", "Channel")], ["enabled", t("已启用", "Enabled")],
        ["interactionEnabled", t("对话接收", "Conversation receiving")], ["health", t("健康状态", "Health")],
        ["tenantState", t("租户状态", "Tenant status")],
      ]} actions={row => managed(row) && <Stack direction="row" spacing={0.5} useFlexGap sx={{ flexWrap: "wrap" }}>
        <Button onClick={() => setSessions(text(row.id))}>{t("目标会话", "Sessions")}</Button>
        <Button onClick={() => setEdit(row)}>{t("编辑", "Edit")}</Button>
        <Button color="error" onClick={() => setDelete(row)}>{t("删除", "Delete")}</Button>
      </Stack>} />
      <LegacyAction href="/?mantisLegacy=1#/bots" label={t("目标验证、租户确认与交互历史", "Target verification, tenant confirmation and interaction history")} />
    </SettingsCard>
    {edit && <BotEdit row={edit} project={scope.project} close={() => setEdit(undefined)} refresh={list.refresh} />}
    {deleteRow && <Confirm title={t("删除机器人", "Delete bot")} message={text(deleteRow.name)} close={() => setDelete(undefined)}
      submit={async () => { await send(botsPath + "/" + pathId(text(deleteRow.id)), "DELETE"); list.refresh(); }} />}
    {sessions && <BotSessions id={sessions} close={() => setSessions("")} />}
  </Stack>;
}

function BotSessions({ id, close }: { id: string; close(): void }) {
  const { t } = useShell();
  const list = useQuery(useCallback(async (signal: AbortSignal) => {
    const items = await get<unknown>(botsPath + "/" + pathId(id) + "/sessions", signal);
    return asRows(Array.isArray(items) ? items : object(items).sessions);
  }, [id]));
  return <SettingsCard title={t("目标会话", "Sessions")}>
    <LoadRows result={list} />
    <RowTable title={t("目标会话", "Sessions")} rows={list.value ?? []}
      columns={[["name", t("名称", "Name")], ["chatId", t("会话 ID", "Chat ID")], ["type", t("类型", "Type")]]} />
    <Button onClick={close}>{t("关闭", "Close")}</Button>
  </SettingsCard>;
}

function BotEdit({ row, project, close, refresh }: { row: Row; project: string; close(): void; refresh(): void }) {
  const { t } = useShell();
  const [name, setName] = useState(text(row.name));
  const [channel, setChannel] = useState(text(row.channel) || "wecom");
  const [botId, setBotId] = useState(text(row.botId));
  const [tenantKey, setTenantKey] = useState(text(row.tenantExpected));
  const [secret, setSecret] = useState("");
  const [enabled, setEnabled] = useState(row.enabled === true);
  const [interactionEnabled, setInteractionEnabled] = useState(row.interactionEnabled === true);
  return <AdminDialog title={row.id ? t("编辑机器人", "Edit bot") : t("新建机器人", "Create bot")} close={close} secret submit={async () => {
    await send(row.id ? botsPath + "/" + pathId(text(row.id)) : botsPath, row.id ? "PUT" : "POST", {
      projectId: project, name, channel, botId, secret, enabled, interactionEnabled, configVersion: row.configVersion,
      tenantKey: channel === "dingtalk" && !row.id ? tenantKey : undefined,
    });
    refresh();
  }}>
    <TextField label={t("名称", "Name")} required value={name} onChange={event => setName(event.target.value)} />
    {!row.id && <SelectField label={t("渠道", "Channel")} value={channel} options={[["wecom", t("企业微信", "WeCom")], ["feishu", t("飞书", "Feishu")], ["dingtalk", t("钉钉", "DingTalk")]]}
      change={value => setChannel(String(value))} />}
    <TextField label={t("应用 ID", "Application ID")} required value={botId} onChange={event => setBotId(event.target.value)}
      slotProps={{ input: { readOnly: !!row.id } }} />
    {channel === "dingtalk" && !row.id && <TextField label="CorpId" required value={tenantKey} onChange={event => setTenantKey(event.target.value)} />}
    <TextField label="Secret" type="password" required={!row.id} value={secret} autoComplete="new-password" onChange={event => setSecret(event.target.value)}
      helperText={row.id ? t("留空保留原值", "Leave blank to keep the stored value") : undefined} />
    <FormControlLabel control={<Switch checked={enabled} onChange={event => setEnabled(event.target.checked)} />} label={t("启用", "Enabled")} />
    <FormControlLabel control={<Switch checked={interactionEnabled} onChange={event => setInteractionEnabled(event.target.checked)} />}
      label={t("启用对话", "Enable conversations")} />
    {channel === "dingtalk" && <Typography variant="body2" color="text.secondary">
      {t("同时启用机器人和对话即可连接钉钉 Stream。验证连接和绑定账号无需选择模型。", "Enable the bot and conversations to connect to DingTalk Stream. Verifying the connection and linking an account do not require a model.")}
    </Typography>}
  </AdminDialog>;
}

const knowledgePath = "/api/knowledge/connectors";

function Knowledge() {
  const { t } = useShell();
  const list = useRows(knowledgePath);
  const types = useRows("/api/knowledge/connector-types");
  const refresh = list.refresh;
  useEffect(() => {
    if (typeof BroadcastChannel === "undefined") return;
    const channel = new BroadcastChannel("agentflow-knowledge-oauth");
    channel.onmessage = event => { if (event.data?.type === "knowledge-oauth-completed") refresh(); };
    return () => channel.close();
  }, [refresh]);
  const [edit, setEdit] = useState<Row>();
  const [action, setAction] = useState<{ kind: "delete" | "check" | "authorize"; row: Row }>();
  const [status, setStatus] = useState<{ ok: boolean; ms?: number }>();
  const [auth, setAuth] = useState("");
  return <SettingsCard title={t("个人知识源", "Personal knowledge sources")}>
    <Stack direction="row" spacing={1}>
      <Button variant="contained" disabled={!types.value?.length} onClick={() => setEdit({ type: types.value?.[0].type, enabled: true })}>{t("添加知识源", "Add source")}</Button>
      <Button onClick={refresh}>{t("刷新", "Refresh")}</Button>
    </Stack>
    <LoadRows result={list} />
    <LoadRows result={types} />
    {status && <Alert severity={status.ok ? "success" : "error"} onClose={() => setStatus(undefined)}>
      {status.ok ? t("连接成功", "Connection verified") + (status.ms === undefined ? "" : " · " + status.ms + " ms") : t("连接失败。请检查地址和认证配置。", "Connection failed. Check the address and credentials.")}
    </Alert>}
    {auth && <Alert onClose={() => setAuth("")}><Link href={auth} target="_blank" rel="noopener noreferrer"
      onClick={() => setAuth("")}>{t("在提供方完成授权", "Continue authorization at the provider")}</Link></Alert>}
    <RowTable title={t("个人知识源", "Personal knowledge sources")} rows={list.value ?? []} columns={[
      ["name", t("名称", "Name")], ["type", t("类型", "Type")], ["enabled", t("已启用", "Enabled")],
      ["secretConfigured", t("已配置凭证", "Credential configured")], ["oauthStatus", t("OAuth 状态", "OAuth status")],
    ]} actions={row => <Stack direction="row" spacing={0.5} useFlexGap sx={{ flexWrap: "wrap" }}>
      <Button onClick={() => setEdit(row)}>{t("编辑", "Edit")}</Button>
      <Button onClick={() => setAction({ kind: "check", row })}>{t("检查连接", "Check connection")}</Button>
      {!!text(row.oauthMode) && <Button onClick={() => setAction({ kind: "authorize", row })}>{t("授权", "Authorize")}</Button>}
      <Button color="error" onClick={() => setAction({ kind: "delete", row })}>{t("删除", "Delete")}</Button>
    </Stack>} />
    <LegacyAction href="/?mantisLegacy=1#/knowledge" label={t("OAuth 预设、子来源与高级知识设置", "OAuth presets, sub-sources and advanced knowledge settings")} />
    {edit && <ConnectorEdit row={edit} types={types.value ?? []} close={() => setEdit(undefined)} refresh={refresh} />}
    {action && <Confirm close={() => setAction(undefined)} title={action.kind === "delete" ? t("删除知识源", "Delete source") :
      action.kind === "check" ? t("检查连接", "Check connection") : t("授权知识源", "Authorize source")} message={text(action.row.name)}
      submit={async () => {
        const path = knowledgePath + "/" + pathId(text(action.row.id));
        if (action.kind === "delete") await send(path, "DELETE");
        if (action.kind === "check") {
          const result = await send<{ ok: boolean; latencyMs?: number }>(path + "/check", "POST", {});
          setStatus({ ok: result.ok, ms: result.latencyMs });
        }
        if (action.kind === "authorize") {
          const result = await send<{ authorizeUrl: string }>("/api/knowledge/oauth/" + pathId(text(action.row.type)) + "/authorize", "POST", { connectorId: action.row.id });
          const url = new URL(result.authorizeUrl);
          if (!["https:", "http:"].includes(url.protocol) || url.username || url.password) throw new Error(t("授权地址无效。", "Invalid authorization address."));
          setAuth(url.href);
        }
        refresh();
      }} />}
  </SettingsCard>;
}

function ConnectorEdit({ row, types, close, refresh }: { row: Row; types: Row[]; close(): void; refresh(): void }) {
  const { t } = useShell();
  const [name, setName] = useState(text(row.name));
  const [type, setType] = useState(text(row.type));
  const [endpoint, setEndpoint] = useState(text(row.endpoint));
  const [token, setToken] = useState("");
  const [enabled, setEnabled] = useState(row.enabled === true);
  const [clearSecret, setClearSecret] = useState(false);
  const metadata = types.find(item => item.type === type);
  return <AdminDialog title={row.id ? t("编辑知识源", "Edit source") : t("添加知识源", "Add source")} close={close} secret submit={async () => {
    await send(row.id ? knowledgePath + "/" + pathId(text(row.id)) : knowledgePath, row.id ? "PUT" : "POST", {
      name, type, endpoint, enabled, clearSecret,
      secret: token && !clearSecret ? { token, authType: metadata?.defaultAuthType || "bearer" } : undefined,
    });
    refresh();
  }}>
    <TextField label={t("名称", "Name")} required value={name} onChange={event => setName(event.target.value)} />
    {!row.id && <SelectField label={t("类型", "Type")} value={type} options={types.map(item => [text(item.type), text(item.name)])}
      change={value => setType(String(value))} />}
    <TextField label={t("服务地址", "Endpoint")} required type="url" value={endpoint} onChange={event => setEndpoint(event.target.value)} />
    <TextField label={t("新的令牌", "New token")} type="password" autoComplete="new-password" disabled={clearSecret}
      value={token} onChange={event => setToken(event.target.value)} />
    {row.secretConfigured === true && <FormControlLabel control={<Switch checked={clearSecret} onChange={event => setClearSecret(event.target.checked)} />}
      label={t("清除保存的凭证", "Clear stored credential")} />}
    <FormControlLabel control={<Switch checked={enabled} onChange={event => setEnabled(event.target.checked)} />} label={t("启用", "Enabled")} />
  </AdminDialog>;
}

function Integrations({ scope }: { scope: Scope }) {
  const { t } = useShell();
  const isAdmin = scope.session.user?.isPlatformAdmin === true;
  const result = useQuery(useCallback(async (signal: AbortSignal) => {
    const [github, gongfeng, sync] = await Promise.all([
      get<Row>("/api/auth/github", signal), get<Row>("/api/auth/gongfeng", signal),
      isAdmin ? get<Row>("/api/sync/status", signal) : Promise.resolve({} as Row),
    ]);
    return { github, gongfeng, sync };
  }, [isAdmin]));
  const [edit, setEdit] = useState<"github" | "sync">();
  const [syncNow, setSyncNow] = useState(false);
  const [github, setGithub] = useState(false);
  const [githubLogin, setGithubLogin] = useState("");
  const status = result.value;
  const config = object(status?.sync.config);
  return <SettingsCard title={t("外部集成", "External integrations")}>
    <LoadRows result={result} />
    {status && <>
      <RowTable title={t("认证服务", "Authentication providers")} rows={[
        { name: "GitHub", enabled: status.github.enabled }, { name: t("工蜂", "Gongfeng"), enabled: status.gongfeng.enabled },
      ]} columns={[["name", t("提供方", "Provider")], ["enabled", t("认证可用", "Authorization available")]]} />
      <Stack direction="row" spacing={1} useFlexGap sx={{ flexWrap: "wrap" }}>
        {status.gongfeng.enabled === true && <Button href="/api/auth/gongfeng/start" target="_blank" rel="noopener noreferrer">
          {t("授权工蜂", "Authorize Gongfeng")}
        </Button>}
        {status.github.enabled === true && <Button onClick={() => setGithub(true)}>{t("授权 GitHub", "Authorize GitHub")}</Button>}
        {status.github.canConfigure === true && status.github.managed !== true && <Button onClick={() => setEdit("github")}>{t("配置 GitHub OAuth", "Configure GitHub OAuth")}</Button>}
        {isAdmin && <>
          <Button onClick={() => setEdit("sync")}>{t("配置同步", "Configure sync")}</Button>
          <Button disabled={status.sync.syncing === true} onClick={() => setSyncNow(true)}>{t("立即同步", "Sync now")}</Button>
        </>}
        <Button onClick={result.refresh}>{t("刷新状态", "Refresh status")}</Button>
      </Stack>
      {isAdmin && <Typography color="text.secondary">{status.sync.syncing ? t("正在同步", "Sync in progress") :
        (text(config.lastSyncStatus) || t("暂无同步记录", "No sync recorded"))}</Typography>}
    </>}
    {githubLogin && <Alert severity="success">{t("GitHub 账号已连接", "GitHub account connected")} · {githubLogin}</Alert>}
    {github && <GitHubDevice close={() => setGithub(false)} connected={setGithubLogin} />}
    <LegacyAction href="/?mantisLegacy=1#/settings/executors/quick-access" label={t("仓库访问配置", "Repository access configuration")} />
    {edit && status && <IntegrationEdit kind={edit} config={edit === "github" ? status.github : config}
      close={() => setEdit(undefined)} refresh={result.refresh} />}
    {syncNow && <Confirm title={t("立即同步", "Sync now")} message={t("立即向配置的外部服务发起同步。", "Start a sync with the configured providers now.")}
      close={() => setSyncNow(false)} submit={async () => { await send("/api/sync/now", "POST", {}); result.refresh(); }} />}
  </SettingsCard>;
}

type GitHubGrant = { flowId: string; userCode: string; verificationUri: string; expiresIn: number; interval: number };

function GitHubDevice({ close, connected }: { close(): void; connected(login: string): void }) {
  const { t } = useShell();
  const [grant, setGrant] = useState<GitHubGrant>();
  const [allowedAt, setAllowedAt] = useState(0);
  const [notice, setNotice] = useState("");
  const [complete, setComplete] = useState(false);
  const begin = async () => {
    const response = await send<GitHubGrant>("/api/auth/github/device", "POST", {});
    if (response.verificationUri !== "https://github.com/login/device") throw new Error(t("授权地址无效。", "Invalid authorization address."));
    setGrant(response);
    setAllowedAt(Date.now() + response.interval * 1000);
  };
  return <AdminDialog title={t("授权 GitHub", "Authorize GitHub")} close={close} secret
    action={grant ? t("关闭", "Close") : t("生成授权码", "Generate authorization code")}
    submit={grant ? async () => {} : async () => { await begin(); return false; }}>
    {!grant ? <Typography>{t("将打开 GitHub 的设备授权流程。", "Start GitHub device authorization.")}</Typography> : <>
      <TextField label={t("设备授权码", "Device authorization code")} value={grant.userCode}
        slotProps={{ input: { readOnly: true } }} autoComplete="off" onFocus={event => event.target.select()} />
      <Link href={grant.verificationUri} target="_blank" rel="noopener noreferrer">{t("打开 GitHub", "Open GitHub")}</Link>
      {notice && <Alert severity={complete ? "success" : "info"}>{notice}</Alert>}
      <GitHubCheck grant={grant} allowedAt={allowedAt} setAllowedAt={setAllowedAt} done={complete}
        success={login => { connected(login); setComplete(true); setNotice(t("授权成功", "Authorization succeeded")); }}
        status={setNotice} />
    </>}
  </AdminDialog>;
}

function GitHubCheck({ grant, allowedAt, setAllowedAt, done, success, status }: {
  grant: GitHubGrant; allowedAt: number; setAllowedAt(value: number): void; done: boolean;
  success(login: string): void; status(value: string): void;
}) {
  const { t } = useShell();
  const [pending, setPending] = useState(false);
  const check = async () => {
    if (Date.now() < allowedAt) {
      status(t("请稍候，再检查授权。", "Wait a moment before checking authorization."));
      return;
    }
    setPending(true);
    try {
      const response = await send<{ status: string; interval?: number; login?: string }>("/api/auth/github/poll", "POST", { flowId: grant.flowId });
      if (response.status === "connected") success(response.login || "");
      else {
        setAllowedAt(Date.now() + (response.interval ?? grant.interval) * 1000);
        status(t("等待在 GitHub 完成授权。", "Waiting for approval in GitHub."));
      }
    } catch {
      status(t("授权查询失败。请检查是否已授权或重新生成授权码。", "Authorization check failed. Check GitHub or generate a fresh code."));
    } finally {
      setPending(false);
    }
  };
  return <Button disabled={pending || done} onClick={check}>{t("检查授权", "Check authorization")}</Button>;
}

function IntegrationEdit({ kind, config, close, refresh }: { kind: "github" | "sync"; config: Row; close(): void; refresh(): void }) {
  const { t } = useShell();
  const [id, setID] = useState(text(config.clientId));
  const [interval, setInterval] = useState(text(config.autoSyncIntervalSec) || "300");
  const [enabled, setEnabled] = useState(config.autoSyncEnabled === true);
  return <AdminDialog title={kind === "github" ? t("配置 GitHub OAuth", "Configure GitHub OAuth") : t("配置同步", "Configure sync")}
    close={close} submit={async () => {
      if (kind === "github") await send("/api/auth/github/config", "PUT", { clientId: id });
      else await send("/api/sync/config", "PUT", { ...config, autoSyncEnabled: enabled, autoSyncIntervalSec: Number(interval) });
      refresh();
    }}>
    {kind === "github" ? <TextField label="Client ID" value={id} onChange={event => setID(event.target.value)} /> : <>
      <TextField required label={t("同步间隔（秒）", "Sync interval (seconds)")} type="number" value={interval}
        slotProps={{ htmlInput: { min: 1, step: 1 } }} onChange={event => setInterval(event.target.value)} />
      <FormControlLabel control={<Switch checked={enabled} onChange={event => setEnabled(event.target.checked)} />} label={t("自动同步", "Automatic sync")} />
    </>}
  </AdminDialog>;
}
