// SPDX-License-Identifier: GPL-3.0-only
import { useCallback, useEffect, useState } from "react";
import { Alert, Button, FormControlLabel, Link, Stack, Switch, TextField, Typography } from "@mui/material";
import { useShell } from "../../Shell";
import { canManage, canWrite } from "../api";
import { routeHref } from "../navigation";
import { useQuery } from "../query";
import { AdminDialog, Confirm, LegacyAction, LoadRows, RowTable, SelectField, SettingsCard } from "./Controls";
import { connectionsJson, gongfengAuthorizationHref, notificationJson } from "./connections-api";
import { asRows, assetId, object, text } from "./types";
import type { Row, Scope } from "./types";

export function Connections({ page, scope }: { page: "bots" | "knowledge" | "integrations"; scope: Scope }) {
  if (page === "bots") return <Bots scope={scope} />;
  if (page === "knowledge") return <Knowledge />;
  return <Integrations scope={scope} />;
}

function Bots({ scope }: { scope: Scope }) {
  const { t } = useShell();
  const list = useQuery(useCallback((signal: AbortSignal) => scope.project
    ? connectionsJson<Row[]>({ action: "listBots", projectId: scope.project }, signal) : Promise.resolve([]), [scope.project]));
  const [edit, setEdit] = useState<Row>();
  const [deleteRow, setDelete] = useState<Row>();
  const [sessions, setSessions] = useState("");
  const [tenant, setTenant] = useState<Row>();
  const fixed = scope.session.executionMode === "fixed-runner";
  const bindingEnabled = scope.session.notificationBindingsEnabled === true;
  const project = scope.projects.find(item => item.id === scope.project);
  if (!project) return <Alert severity="info">{t("在顶部选择项目以管理机器人。", "Select a project above to manage bots.")}</Alert>;
  const userId = scope.session.user?.id;
  const canMaintain = project.members?.some(member => member.userId === userId && member.role === "maintainer");
  const managed = (row: Row) => Boolean(canManage(scope.session, project) ||
    (canWrite(scope.session, project) && (row.ownerId === userId || canMaintain)));
  return <Stack spacing={2}>
    <SettingsCard title={t("通知机器人", "Notification bots")}>
      {canWrite(scope.session, project) && <Button variant="contained" onClick={() => setEdit({ channel: fixed ? "dingtalk" : "wecom" })}>{t("新建机器人", "Create bot")}</Button>}
      <LoadRows result={list} />
      <RowTable title={t("通知机器人", "Notification bots")} rows={asRows(list.value).map(row => ({ ...row, recipient: object(row.target).name }))} columns={[
        ["name", t("名称", "Name")], ["channel", t("渠道", "Channel")], ["enabled", t("已启用", "Enabled")],
        fixed ? ["recipient", t("接收人", "Recipient")] : ["interactionEnabled", t("对话接收", "Conversation receiving")],
        ["health", t("健康状态", "Health")],
        ["tenantState", t("租户状态", "Tenant status")],
      ]} actions={row => managed(row) && <Stack direction="row" spacing={0.5} useFlexGap sx={{ flexWrap: "wrap" }}>
        <Button onClick={() => setSessions(text(row.id))}>{t("目标会话", "Sessions")}</Button>
        {fixed && row.tenantState !== "locked" && text(object(row.tenantCandidate).tenantKey) &&
          <Button onClick={() => setTenant(row)}>{t("确认企业", "Confirm enterprise")}</Button>}
        <Button onClick={() => setEdit(row)}>{t("编辑", "Edit")}</Button>
        <Button color="error" onClick={() => setDelete(row)}>{t("删除", "Delete")}</Button>
      </Stack>} />
      {!fixed && <LegacyAction href="/?mantisLegacy=1#/bots" label={t("目标验证、租户确认与交互历史", "Target verification, tenant confirmation and interaction history")} />}
    </SettingsCard>
    {scope.session.notificationsEnabled && <BotDeliveries project={scope.project} bots={asRows(list.value)} managed={managed} />}
    {bindingEnabled && <MyNotificationBindings />}
    {edit && <BotEdit row={edit} project={scope.project} fixed={fixed} bindingEnabled={bindingEnabled}
      close={() => setEdit(undefined)} refresh={list.refresh} />}
    {tenant && <Confirm title={t("确认通知企业", "Confirm notification enterprise")} message={text(object(tenant.tenantCandidate).tenantKey)}
      close={() => setTenant(undefined)} submit={async () => {
        await notificationJson({ action: "confirmTenant", id: text(tenant.id), input: {
          tenantKey: text(object(tenant.tenantCandidate).tenantKey), configVersion: Number(tenant.configVersion),
        } });
        list.refresh();
      }} />}
    {deleteRow && <Confirm title={t("删除机器人", "Delete bot")} message={text(deleteRow.name)} close={() => setDelete(undefined)}
      submit={async () => { await connectionsJson({ action: "deleteBot", id: text(deleteRow.id) }); list.refresh(); }} />}
    {sessions && <BotSessions id={sessions} bindingEnabled={bindingEnabled} close={() => setSessions("")} />}
  </Stack>;
}

function BotDeliveries({ project, bots, managed }: { project: string; bots: Row[]; managed(row: Row): boolean }) {
  const { t } = useShell();
  const list = useQuery(useCallback((signal: AbortSignal) =>
    notificationJson<Row[]>({ action: "listDeliveries", projectId: project }, signal), [project]), 5000);
  const [action, setAction] = useState<{ row: Row; kind: "retry" | "confirm"; requestId: string }>();
  const title = action?.kind === "confirm" ? t("确认已收到通知", "Confirm receipt") : t("重试发送", "Retry delivery");
  return <SettingsCard title={t("工作流通知记录", "Workflow notifications")}>
    <LoadRows result={list} />
    <RowTable title={t("工作流通知记录", "Workflow notifications")} rows={asRows(list.value)} columns={[
      ["sourceName", "LOOP"], ["eventType", t("事件", "Event")], ["status", t("送达状态", "Delivery status")],
      ["attempts", t("尝试次数", "Attempts")], ["createdAt", t("时间", "Time")],
    ]} actions={row => {
      const bot = bots.find(item => item.id === row.botId);
      const kind = row.status === "send_unknown" ? "confirm" : row.status === "failed" ? "retry" : undefined;
      return <Stack direction="row" spacing={1} sx={{ alignItems: "center" }}>
        {row.runId ? <Link href={routeHref("runs", text(row.runId), project)}>{t("原运行", "Run")}</Link> : null}
        {bot && managed(bot) && kind && <Button onClick={() => setAction({ row, kind, requestId: assetId() })}>
          {kind === "confirm" ? t("确认收到", "Confirm receipt") : t("重试", "Retry")}
        </Button>}
      </Stack>;
    }} />
    {action && <Confirm title={title}
      message={action.kind === "confirm" ? t("请确认接收成员已经看到该消息。", "Confirm that the recipient received this message.") : text(action.row.sourceName)}
      close={() => setAction(undefined)} submit={async () => {
        await notificationJson({ action: "deliveryAction", projectId: project, deliveryId: text(action.row.id),
          kind: action.kind, requestId: action.requestId, expectedGeneration: text(action.row.deliveryGeneration ?? 0) });
        list.refresh();
      }} />}
  </SettingsCard>;
}

function MyNotificationBindings() {
  const { t } = useShell();
  const list = useQuery(useCallback((signal: AbortSignal) => notificationJson<Row[]>({ action: "listBindings" }, signal), []));
  const [revoke, setRevoke] = useState<Row>();
  return <SettingsCard title={t("我的通知账号", "My notification accounts")}>
    <LoadRows result={list} />
    <RowTable title={t("我的通知账号", "My notification accounts")} rows={asRows(list.value)}
      columns={[["botName", t("机器人", "Bot")], ["channel", t("渠道", "Channel")], ["senderName", t("成员", "Member")]]}
      actions={row => <Button color="error" onClick={() => setRevoke(row)}>{t("解除绑定", "Unlink")}</Button>} />
    {revoke && <Confirm title={t("解除通知账号绑定", "Unlink notification account")} message={text(revoke.botName)}
      close={() => setRevoke(undefined)} submit={async () => {
        await notificationJson({ action: "revokeBinding", id: text(revoke.id) });
        list.refresh();
      }} />}
  </SettingsCard>;
}

function BotSessions({ id, bindingEnabled, close }: { id: string; bindingEnabled: boolean; close(): void }) {
  const { t } = useShell();
  const [trial, setTrial] = useState<{ row: Row; requestId: string }>();
  const [sent, setSent] = useState(false);
  const list = useQuery(useCallback(async (signal: AbortSignal) => {
    const items = await connectionsJson({ action: "listBotSessions", id }, signal);
    return asRows(Array.isArray(items) ? items : object(items).sessions);
  }, [id]));
  return <SettingsCard title={t("目标会话", "Sessions")}>
    <LoadRows result={list} />
    {sent && <Alert severity="success">{t("渠道已确认接收试发。现在可以在编辑机器人时选择该成员。", "The channel accepted the test. You can now select this member when editing the bot.")}</Alert>}
    <RowTable title={t("目标会话", "Sessions")} rows={(list.value ?? []).map(row => ({ ...row, verified: row.verifiedAt ? t("已验证", "Verified") : t("待试发", "Needs test") }))}
      columns={[["name", t("名称", "Name")], ["id", t("会话 ID", "Chat ID")],
        bindingEnabled ? ["verified", t("试发状态", "Test status")] : ["type", t("类型", "Type")]]}
      actions={row => bindingEnabled && !row.verifiedAt &&
        <Button onClick={() => { setSent(false); setTrial({ row, requestId: assetId() }); }}>{t("发送试发通知", "Send test notification")}</Button>} />
    {trial && <Confirm title={t("发送试发通知", "Send test notification")} message={text(trial.row.name) || text(trial.row.id)}
      close={() => setTrial(undefined)} submit={async () => {
        await notificationJson({ action: "verifyTarget", id, requestId: trial.requestId, targetId: text(trial.row.id) });
        list.refresh();
        setSent(true);
      }} />}
    <Button onClick={close}>{t("关闭", "Close")}</Button>
  </SettingsCard>;
}

function BotEdit({ row, project, fixed, bindingEnabled, close, refresh }: {
  row: Row; project: string; fixed: boolean; bindingEnabled: boolean; close(): void; refresh(): void;
}) {
  const { t } = useShell();
  const [name, setName] = useState(text(row.name));
  const [channel, setChannel] = useState(text(row.channel) || "wecom");
  const [botId, setBotId] = useState(text(row.botId));
  const [tenantKey, setTenantKey] = useState(text(row.tenantExpected));
  const [secret, setSecret] = useState("");
  const [enabled, setEnabled] = useState(row.enabled === true);
  const [interactionEnabled, setInteractionEnabled] = useState(row.interactionEnabled === true);
  const initialTarget = text(object(row.target).id);
  const [target, setTarget] = useState(initialTarget);
  const bot = text(row.id);
  const canSelectTarget = fixed && !!bot && row.enabled === true && row.tenantState === "locked";
  const targets = useQuery(useCallback(async (signal: AbortSignal) => {
    if (!canSelectTarget) return [];
    const result = await connectionsJson({ action: "listBotSessions", id: bot }, signal);
    return asRows(object(result).sessions).filter(item => item.verifiedAt);
  }, [canSelectTarget, bot]));
  return <AdminDialog title={row.id ? t("编辑机器人", "Edit bot") : t("新建机器人", "Create bot")} close={close} secret submit={async () => {
    const input = {
      projectId: project, name, channel, botId, secret, enabled, interactionEnabled,
      configVersion: typeof row.configVersion === "number" ? row.configVersion : undefined,
      tenantKey: channel === "dingtalk" && !row.id ? tenantKey : undefined,
      targetId: fixed && target !== initialTarget ? target : undefined,
    };
    await connectionsJson(row.id ? { action: "updateBot", id: text(row.id), input } : { action: "createBot", input });
    refresh();
  }}>
    <TextField label={t("名称", "Name")} required value={name} onChange={event => setName(event.target.value)} />
    {!row.id && <SelectField label={t("渠道", "Channel")} value={channel} options={[
      ...(!fixed ? [["wecom", t("企业微信", "WeCom")] as [string, string]] : []),
      ["feishu", t("飞书", "Feishu")], ["dingtalk", t("钉钉", "DingTalk")],
    ]}
      change={value => setChannel(String(value))} />}
    <TextField label={t("应用 ID", "Application ID")} required value={botId} onChange={event => setBotId(event.target.value)}
      slotProps={{ input: { readOnly: !!row.id } }} />
    {channel === "dingtalk" && !row.id && <TextField label="CorpId" required value={tenantKey} onChange={event => setTenantKey(event.target.value)} />}
    <TextField label="Secret" type="password" required={!row.id} value={secret} autoComplete="new-password" onChange={event => setSecret(event.target.value)}
      helperText={row.id ? t("留空保留原值", "Leave blank to keep the stored value") : undefined} />
    <FormControlLabel control={<Switch checked={enabled} onChange={event => setEnabled(event.target.checked)} />} label={t("启用", "Enabled")} />
    {(!fixed || bindingEnabled) && <FormControlLabel
      control={<Switch checked={interactionEnabled} onChange={event => setInteractionEnabled(event.target.checked)} />}
      label={fixed ? t("启用账号绑定", "Enable account linking") : t("启用对话", "Enable conversations")} />}
    {bindingEnabled && interactionEnabled && <Typography variant="body2" color="text.secondary">
      {t("保存并启用后，请成员在机器人单聊中发送「绑定账号」。成员完成关联后，管理员可在「目标会话」中试发。", "After enabling the bot, ask members to send /bind in a private chat. Managers can then test delivery from Sessions.")}
    </Typography>}
    {canSelectTarget && <>
      <LoadRows result={targets} />
      {targets.value && <SelectField label={t("接收人", "Recipient")} value={target}
        options={[["", t("未选择", "None")], ...targets.value.map(item => [text(item.id), text(item.name) || text(item.id)] as [string, string])]}
        change={value => setTarget(String(value))} />}
    </>}
    {!fixed && channel === "dingtalk" && <Typography variant="body2" color="text.secondary">
      {t("同时启用机器人和对话即可连接钉钉 Stream。验证连接和绑定账号无需选择模型。", "Enable the bot and conversations to connect to DingTalk Stream. Verifying the connection and linking an account do not require a model.")}
    </Typography>}
  </AdminDialog>;
}

async function loadKnowledgeSources(signal: AbortSignal) {
  return asRows(await connectionsJson({ action: "listConnectors" }, signal));
}

async function loadKnowledgeTypes(signal: AbortSignal) {
  return asRows(await connectionsJson({ action: "listConnectorTypes" }, signal));
}

function Knowledge() {
  const { t } = useShell();
  const list = useQuery(loadKnowledgeSources);
  const types = useQuery(loadKnowledgeTypes);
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
        const id = text(action.row.id);
        if (action.kind === "delete") await connectionsJson({ action: "deleteConnector", id });
        if (action.kind === "check") {
          const result = await connectionsJson<{ ok: boolean; latencyMs?: number }>({ action: "checkConnector", id });
          setStatus({ ok: result.ok, ms: result.latencyMs });
        }
        if (action.kind === "authorize") {
          const result = await connectionsJson<{ authorizeUrl: string }>({ action: "authorizeConnector", kind: text(action.row.type), id });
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
    const input = {
      name, type, endpoint, enabled, clearSecret,
      secret: token && !clearSecret ? { token, authType: text(metadata?.defaultAuthType) || "bearer" } : undefined,
    };
    await connectionsJson(row.id ? { action: "updateConnector", id: text(row.id), input } : { action: "createConnector", input });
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
      connectionsJson<Row>({ action: "gitHubStatus" }, signal), connectionsJson<Row>({ action: "gongfengStatus" }, signal),
      isAdmin ? connectionsJson<Row>({ action: "syncStatus" }, signal) : Promise.resolve({} as Row),
    ]);
    const gongfengHref = gongfeng.enabled === true ? await gongfengAuthorizationHref() : undefined;
    return { github, gongfeng, sync, gongfengHref };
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
        {status.gongfengHref && <Button href={status.gongfengHref} target="_blank" rel="noopener noreferrer">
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
      close={() => setSyncNow(false)} submit={async () => { await connectionsJson({ action: "startSync" }); result.refresh(); }} />}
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
    const response = await connectionsJson<GitHubGrant>({ action: "startGitHubDeviceGrant" });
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
      const response = await connectionsJson<{ status: string; interval?: number; login?: string }>({ action: "pollGitHubDeviceGrant", flowId: grant.flowId });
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
      if (kind === "github") await connectionsJson({ action: "configureGitHub", clientId: id });
      else await connectionsJson({ action: "saveSyncSettings", input: { ...config, autoSyncEnabled: enabled, autoSyncIntervalSec: Number(interval) } });
      refresh();
    }}>
    {kind === "github" ? <TextField label="Client ID" value={id} onChange={event => setID(event.target.value)} /> : <>
      <TextField required label={t("同步间隔（秒）", "Sync interval (seconds)")} type="number" value={interval}
        slotProps={{ htmlInput: { min: 1, step: 1 } }} onChange={event => setInterval(event.target.value)} />
      <FormControlLabel control={<Switch checked={enabled} onChange={event => setEnabled(event.target.checked)} />} label={t("自动同步", "Automatic sync")} />
    </>}
  </AdminDialog>;
}
