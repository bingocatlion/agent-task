import { lazy, Suspense, useEffect, useRef, useState } from "react";
import type { FormEvent } from "react";
import { Alert, Box, Button, Card, CardContent, Checkbox, Chip, Dialog, DialogActions, DialogContent, DialogTitle, FormControlLabel, MenuItem, Stack, TextField, Typography } from "@mui/material";
import { MantisSdkError } from "@mantis/sdk";
import type { HubAgent, HubAgentProjectGrant, HubAgentScope, HubApi, HubCapabilities, HubCredentialChannel, HubCredentialPage, HubCredentialPermission, HubCredentialRecord, HubIssuedAgent, HubProject, HubTask } from "@mantis/sdk";
import { MCPConnectionWizard } from "./MCPConnectionWizard";
import { AgentRegistrationDialog } from "./AgentRegistrationDialog";
import { credentialChannelLabels as credentialChannels, credentialPermissionLabel } from "./credentialPermissions";
import { clearCredentialWrite, readCredentialWrite, secondsPerDay, secondsPerMinute, storeCredentialWrite } from "./credentialWriteJournal";
import type { CredentialWrite } from "./credentialWriteJournal";
import type { ReviewScope } from "./reviewWriteJournal";
import { message, newRequestID, writeMayHaveCommitted } from "./taskPresentation";

const CredentialPermissionEditor = lazy(() => import("./CredentialPermissionEditor"));

type Intent = { action: "issue" } | { action: "rotate" | "renew" | "revoke"; agent: HubAgent };
const dateTime = (value?: string) => value ? new Date(value).toLocaleString("zh-CN") : "—";
const credentialActions = {
  issue: { title: "签发 Agent 凭证", submit: "签发" },
  rotate: { title: "轮换凭证", submit: "确认轮换" },
  renew: { title: "续期凭证", submit: "确认续期" },
  revoke: { title: "撤销凭证", submit: "确认撤销" },
};

function confirmedCredential(issued: HubIssuedAgent, command: Pick<HubIssuedAgent, "agent_id"> | { project: string; name: string; scope: HubAgentScope }) {
  const valid = typeof issued?.agent_id === "string" && !!issued.agent_id &&
    typeof issued.token === "string" && issued.token.startsWith("mt_") && Number.isFinite(Date.parse(issued.expires_at));
  const matched = valid && ("agent_id" in command ? issued.agent_id === command.agent_id :
    issued.project === command.project && issued.name === command.name && issued.scope === command.scope);
  if (!matched) throw new MantisSdkError("protocol", "凭证应答与原请求不一致。");
  return issued;
}

export const presenceLabels: Record<string, string> = {
  online: "在线",
  exited: "已退出",
  doing: "执行中",
  offline: "离线",
  disabled: "已停用",
};

export function AgentPanel({ api, project, owner, agents, tasks, endpoint, desktop, session, registrationEvent, refresh }: {
  api: HubApi;
  project: string;
  owner: boolean;
  agents: HubAgent[];
  tasks: HubTask[];
  endpoint: string;
  desktop: boolean;
  session: ReviewScope;
  registrationEvent?: number;
  refresh: () => void;
}) {
  const [ownerFilter, setOwnerFilter] = useState("");
  const [sessionFilter, setSessionFilter] = useState("");
  const [wizard, setWizard] = useState(false);
  const [registrations, setRegistrations] = useState(false);
  const [capabilities, setCapabilities] = useState<HubCapabilities>();
  const [inventoryAgent, setInventoryAgent] = useState<HubAgent>();
  const [intent, setIntent] = useState<Intent>();
  const [issued, setIssued] = useState<HubIssuedAgent>();
  const [name, setName] = useState("");
  const [scope, setScope] = useState<HubAgentScope>("write");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");
  const [graceMinutes, setGraceMinutes] = useState("0");
  const [validityDays, setValidityDays] = useState("30");
  const [pending, setPending] = useState(() => owner ? readCredentialWrite(session, project) : undefined);
  const inFlight = useRef(false);
  const mounted = useRef(false);
  const credentialLifecycle = capabilities?.credential_lifecycle === true;
  useEffect(() => {
    mounted.current = true;
    return () => { mounted.current = false; };
  }, []);
  useEffect(() => {
    if (!owner) return;
    const controller = new AbortController();
    void api.capabilities({ signal: controller.signal }).then(capabilities => {
      if (!controller.signal.aborted) setCapabilities(capabilities);
    }).catch(() => {
      if (!controller.signal.aborted) setCapabilities(undefined);
    });
    return () => controller.abort();
  }, [api, owner]);

  function begin(next: Intent) {
    setError("");
    setNotice("");
    setGraceMinutes("0");
    setValidityDays("30");
    setIntent(next);
  }
  function confirm(event: FormEvent) {
    event.preventDefault();
    if (!owner || !intent || pending || inFlight.current) return;
    const requestId = newRequestID("credential");
    if (intent.action === "issue") {
      void submit({ action: "issue", name: name.trim(), scope, requestId });
      return;
    }
    const agent = intent.agent.agent_id;
    const lifetime = Number(validityDays) * secondsPerDay;
    switch (intent.action) {
      case "rotate":
        void submit(credentialLifecycle ? { action: "rotate", agent, grace: Number(graceMinutes) * secondsPerMinute, lifetime, requestId }
          : { action: "rotate-legacy", agent, requestId });
        break;
      case "renew":
        void submit({ action: "renew", agent, lifetime, requestId });
        break;
      case "revoke":
        void submit({ action: "revoke", agent, requestId });
        break;
    }
  }

  async function submit(command: CredentialWrite) {
    if (!owner || inFlight.current) return;
    inFlight.current = true;
    storeCredentialWrite(session, project, command);
    setPending(command);
    setError("");
    setNotice("");
    setBusy(true);
    const { requestId } = command;
    function complete() {
      clearCredentialWrite(session, project, requestId);
      setPending(undefined);
    }
    try {
      switch (command.action) {
        case "issue": {
          const result = await api.createAgent(project, command.name, command.scope, requestId);
          if (!mounted.current) return;
          setIssued(confirmedCredential(result, { ...command, project }));
          setName("");
          break;
        }
        case "rotate":
        case "rotate-legacy": {
          const result = command.action === "rotate" ? await api.rotateAgentCredentials(command.agent, {
            grace_seconds: command.grace, lifetime_seconds: command.lifetime, request_id: requestId,
          }) : await api.rotateAgent(command.agent, requestId);
          if (!mounted.current) return;
          setIssued(confirmedCredential(result, { agent_id: command.agent }));
          break;
        }
        case "renew": {
          const result = await api.renewAgentCredentials(command.agent, command.lifetime, requestId);
          if (!mounted.current) return;
          if (result?.agent_id !== command.agent || !Number.isFinite(Date.parse(result.expires_at))) {
            throw new MantisSdkError("protocol", "续期应答与原请求不一致。");
          }
          setNotice("凭证到期时间已更新");
          break;
        }
        case "revoke": {
          const result = await api.revokeAgent(command.agent, requestId);
          if (!mounted.current) return;
          if (!result || typeof result !== "object" || Array.isArray(result) || Object.keys(result).length !== 0) {
            throw new MantisSdkError("protocol", "撤销应答与原请求不一致。");
          }
          setNotice("已确认原凭证撤销结果");
          break;
        }
      }
      complete();
      setIntent(undefined);
      refresh();
    } catch (err) {
      if (!mounted.current) return;
      if (writeMayHaveCommitted(err)) setIntent(undefined);
      else complete();
      setError(message(err));
    } finally {
      inFlight.current = false;
      if (mounted.current) setBusy(false);
    }
  }
  const action = intent && credentialActions[intent.action];
  const offerLifetime = intent?.action === "renew" || (intent?.action === "rotate" && credentialLifecycle);
  const pendingAction = pending && credentialActions[pending.action === "rotate-legacy" ? "rotate" : pending.action].title;
  const pendingAgent = pending && (pending.action === "issue" ? pending.name :
    agents.find(agent => agent.agent_id === pending.agent)?.name ?? pending.agent);

  const owners = new Set(agents.flatMap(agent => agent.instance ? [agent.instance.owner_user_id] : []));
  const ownedAgents = agents.filter(agent => !ownerFilter || agent.instance?.owner_user_id === ownerFilter);
  const sessions = new Set(ownedAgents.flatMap(agent => agent.instance ? [agent.instance.session_id] : []));
  const visibleAgents = ownedAgents.filter(agent => !sessionFilter || agent.instance?.session_id === sessionFilter);
  const activeTasks = new Map<string, string[]>();
  for (const task of tasks) {
    if (task.status === "doing" && task.claimed_by) {
      const titles = activeTasks.get(task.claimed_by) ?? [];
      titles.push(task.title);
      activeTasks.set(task.claimed_by, titles);
    }
  }

  return (
    <Stack spacing={1.25}>
      {owner && (
        <Stack direction="row" spacing={1} useFlexGap sx={{ flexWrap: "wrap" }}>
          <Button variant="contained" onClick={() => setWizard(true)}>MCP 接入向导</Button>
          <Button variant="outlined" disabled={busy || !!pending} onClick={() => begin({ action: "issue" })}>签发凭证</Button>
          {capabilities?.registration_approval && <Button variant="outlined" onClick={() => setRegistrations(true)}>注册审批</Button>}
        </Stack>
      )}
      {owner && !intent && error && <Alert severity="error" onClose={() => setError("")}>{error}</Alert>}
      {owner && pending && !intent && <Alert severity="warning" action={(
        <Button size="small" color="inherit" disabled={busy} onClick={() => void submit(pending)}>重试原凭证操作</Button>
      )}>{pendingAgent} 的{pendingAction}结果待核对。</Alert>}
      {notice && <Alert severity="success" onClose={() => setNotice("")}>{notice}</Alert>}
      {agents.length === 0 && <Typography color="text.secondary">暂无 Agent</Typography>}
      <Stack direction="row" spacing={1} useFlexGap sx={{ flexWrap: "wrap" }}>
        <TextField select label="归属人" size="small" value={ownerFilter} sx={{ minWidth: 160 }}
          onChange={event => { setOwnerFilter(event.target.value); setSessionFilter(""); }}>
          <MenuItem value="">全部</MenuItem>
          {Array.from(owners, id => <MenuItem key={id} value={id}>{id}</MenuItem>)}
        </TextField>
        <TextField select label="会话" size="small" value={sessionFilter} sx={{ minWidth: 160 }}
          onChange={event => setSessionFilter(event.target.value)}>
          <MenuItem value="">全部</MenuItem>
          {Array.from(sessions, id => <MenuItem key={id} value={id}>{id}</MenuItem>)}
        </TextField>
      </Stack>
      {visibleAgents.map(agent => (
        <Card component="article" aria-label={agent.name} variant="outlined" key={agent.agent_id}>
          <CardContent>
            <Stack direction="row" spacing={1} sx={{ alignItems: "center" }}>
              <Typography variant="subtitle2">{agent.name}</Typography>
              <Chip label={presenceLabels[agent.state] ?? agent.state} size="small" />
            </Stack>
            <Typography variant="body2" color="text.secondary">
              {[agent.machine, agent.model, agent.scope].filter(Boolean).join(" · ")}
            </Typography>
            {agent.instance && (
              <Typography variant="body2" sx={{ overflowWrap: "anywhere" }}>
                归属人 {agent.instance.owner_user_id} · {agent.instance.source === "platform" ? "执行平台" : "控制台"}
                {agent.instance.definition_id && " · " + agent.instance.definition_id} · {agent.instance.parent_agent_id ? "子实例" : "主实例"} {agent.agent_id}
                <br />会话 {agent.instance.session_id}{agent.instance.exited_at && " · 退出 " + dateTime(agent.instance.exited_at)}
              </Typography>
            )}
            <Typography variant="body2">当前任务 {activeTasks.get(agent.agent_id)?.join("、") || agent.task_id || "—"}</Typography>
            <Typography variant="caption" color="text.secondary">
              最后心跳 {dateTime(agent.last_heartbeat_at)} · 最近访问 {dateTime(agent.last_used_at)} · 到期 {dateTime(agent.expires_at)}
            </Typography>
            {owner && agent.state !== "exited" && (
              <Stack direction="row" spacing={1} useFlexGap sx={{ mt: 1, flexWrap: "wrap" }}>
                {capabilities?.independent_credentials &&
                  <Button size="small" onClick={() => setInventoryAgent(agent)}>管理 Token</Button>}
                <Button size="small" disabled={busy || !!pending} onClick={() => begin({ action: "rotate", agent })}>轮换</Button>
                {credentialLifecycle && <Button size="small" disabled={busy || !!pending || agent.state === "disabled"} onClick={() => begin({ action: "renew", agent })}>续期</Button>}
                <Button color="error" size="small" disabled={busy || !!pending || agent.state === "disabled"} onClick={() => begin({ action: "revoke", agent })}>撤销</Button>
              </Stack>
            )}
          </CardContent>
        </Card>
      ))}
      <Dialog open={!!intent} onClose={() => !busy && setIntent(undefined)} fullWidth maxWidth="xs" aria-labelledby="credential-action-title">
        <Box component="form" onSubmit={confirm}>
          <DialogTitle id="credential-action-title">{action?.title}</DialogTitle>
          <DialogContent dividers>
            <Stack spacing={1.25}>
              {error && <Alert severity="error">{error}</Alert>}
              {intent?.action === "issue" ? (
                <>
                  <TextField required label="Agent 名称" value={name} onChange={(event) => setName(event.target.value)} />
                  <TextField select label="凭证权限" value={scope} onChange={(event) => setScope(event.target.value as HubAgentScope)}>
                    <MenuItem value="read">只读</MenuItem>
                    <MenuItem value="write">读写</MenuItem>
                    <MenuItem value="admin">项目管理</MenuItem>
                  </TextField>
                </>
              ) : offerLifetime ? (
                <>
                  {intent?.action === "rotate" && (
                    <TextField type="number" required label="宽限期（分钟）" value={graceMinutes}
                      slotProps={{ htmlInput: { min: 0, max: 1440, step: 1 } }}
                      helperText="填 0 可立即让旧凭证失效"
                      onChange={event => setGraceMinutes(event.target.value)} />
                  )}
                  <TextField type="number" required label="新有效期（天）" value={validityDays}
                    slotProps={{ htmlInput: { min: 1, max: 90, step: 1 } }}
                    onChange={event => setValidityDays(event.target.value)} />
                  {intent?.action === "rotate" && intent.agent.state === "disabled" &&
                    <Typography variant="body2">签发新凭证后会启用该 Agent。</Typography>}
                </>
              ) : intent && (
                <Typography variant="body2">
                  {intent.agent.name} 的凭证将立即失效。{intent.action === "revoke" &&
                    (credentialLifecycle ? "该 Agent 将停用。" : "该 Agent 的在途派发将进入取消确认。")}
                </Typography>
              )}
            </Stack>
          </DialogContent>
          <DialogActions>
            <Button onClick={() => setIntent(undefined)} disabled={busy}>取消</Button>
            <Button type="submit" color={intent?.action === "revoke" ? "error" : "primary"} disabled={busy || (intent?.action === "issue" && !name.trim())}>
              {action?.submit}
            </Button>
          </DialogActions>
        </Box>
      </Dialog>
      <Dialog open={!!issued} onClose={() => setIssued(undefined)} fullWidth maxWidth="sm" aria-labelledby="issued-credential-title">
        <DialogTitle id="issued-credential-title">保存访问 Token</DialogTitle>
        <DialogContent dividers>
          <Stack spacing={1.5}>
            <Typography variant="body2">关闭窗口后无法再次查看这份凭证。</Typography>
            {issued?.previous_expires_at && <Typography variant="body2">上一代凭证有效至 {dateTime(issued.previous_expires_at)}</Typography>}
            <TextField label="访问 Token" value={issued?.token ?? ""} fullWidth slotProps={{ input: { readOnly: true } }} />
          </Stack>
        </DialogContent>
        <DialogActions>
          <Button onClick={() => setIssued(undefined)}>关闭</Button>
        </DialogActions>
      </Dialog>
      {owner && wizard && (
        <MCPConnectionWizard api={api} base={endpoint} desktop={desktop} project={project} agents={agents} session={session}
          close={() => setWizard(false)} onIssued={refresh} />
      )}
      {owner && capabilities?.registration_approval && registrations && (
        <AgentRegistrationDialog api={api} project={project} session={session} eventHead={registrationEvent} close={() => setRegistrations(false)} />
      )}
      {owner && capabilities?.independent_credentials && inventoryAgent && (
        <CredentialInventory api={api} agent={inventoryAgent} tasks={tasks} channels={capabilities.credential_channels === true}
          projectGrants={capabilities.agent_project_grants === true} exactGrants={capabilities.credential_permissions === true}
          close={() => setInventoryAgent(undefined)}
          onChanged={refresh} onIssued={credential => {
            setInventoryAgent(undefined);
            setIssued(credential);
            refresh();
          }} />
      )}
    </Stack>
  );
}

const projectRoles = { read: "只读", write: "执行", admin: "项目管理", reviewer: "审核" };
type ProjectRole = keyof typeof projectRoles;

function CredentialInventory({ api, agent, tasks, channels, projectGrants, exactGrants, close, onChanged, onIssued }: {
  api: HubApi;
  agent: HubAgent;
  tasks: HubTask[];
  channels: boolean;
  projectGrants: boolean;
  exactGrants: boolean;
  close: () => void;
  onChanged: () => void;
  onIssued: (credential: HubIssuedAgent) => void;
}) {
  const [page, setPage] = useState<HubCredentialPage>();
  const pendingIssuances = useRef(new Map<string, string>());
  const pendingRevocations = useRef(new Map<string, string>());
  const pendingProjectGrants = useRef(new Map<string, string>());
  const [label, setLabel] = useState("");
  const [days, setDays] = useState("30");
  const [channel, setChannel] = useState<HubCredentialChannel>("both");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [revoking, setRevoking] = useState<HubCredentialRecord>();
  const [projects, setProjects] = useState<HubProject[]>([]);
  const [grants, setGrants] = useState<HubAgentProjectGrant[]>([]);
  const [grantProject, setGrantProject] = useState("");
  const [role, setRole] = useState<ProjectRole>("read");
  const [tokenProject, setTokenProject] = useState(agent.project ?? "");
  const [permissions, setPermissions] = useState<HubCredentialPermission[]>();
  const [revokingProject, setRevokingProject] = useState<HubAgentProjectGrant>();
  const id = agent.agent_id;
  const grant = grants.find(item => item.project === grantProject);
  const enabledProjects = grants.filter(item => item.enabled);
  const tokenGrant = enabledProjects.find(item => item.project === tokenProject);
  const reviewer = tokenGrant?.reviewer ?? agent.reviewer ?? false;
  const tokenScope = tokenGrant?.scope ?? agent.scope;
  const writer = !reviewer && (tokenScope === "write" || tokenScope === "admin");
  const wrongChannel = channel !== "both" && permissions?.some(item => item.channel !== "both" && item.channel !== channel);
  const wrongRole = permissions?.some(item => item.action !== "read" && (item.action === "review" ? !reviewer : !writer));
  const canIssue = !busy && !!label.trim() && (!permissions || (permissions.length > 0 && !!tokenProject && !wrongChannel && !wrongRole));

  function selectTokenProject(project: string) {
    setTokenProject(project);
    setPermissions(previous => previous ? [] : undefined);
  }

  useEffect(() => {
    const controller = new AbortController();
    const options = { signal: controller.signal };
    void Promise.all([api.agentCredentials(id, undefined, options),
      projectGrants ? api.agentProjectGrants(id, options) : undefined,
      projectGrants ? api.projects(options) : undefined]).then(([page, grantPage, availableProjects]) => {
      if (controller.signal.aborted) return;
      setPage(page);
      setGrants(grantPage?.items ?? []);
      setProjects(availableProjects ?? []);
    }).catch(error => {
      if (!controller.signal.aborted) setError(error instanceof Error ? error.message : "无法读取凭证。");
    });
    return () => controller.abort();
  }, [api, id, projectGrants]);

  async function apply(operation: () => Promise<void>) {
    setError("");
    setBusy(true);
    try {
      await operation();
    } catch (error) {
      setError(error instanceof Error ? error.message : "凭证操作失败。");
    } finally {
      setBusy(false);
    }
  }

  const credentialName = (record: HubCredentialRecord) => record.label || "主凭证";
  const stateLabel = { active: "有效", expired: "已过期", revoked: "已撤销" };
  async function refreshGrants() {
    const [grantPage, credentialPage] = await Promise.all([api.agentProjectGrants(id), api.agentCredentials(id)]);
    setGrants(grantPage.items);
    setPage(credentialPage);
    if (!grantPage.items.some(item => item.enabled && item.project === tokenProject)) {
      selectTokenProject(grantPage.items.find(item => item.primary)?.project ?? "");
    }
    onChanged();
  }

  async function updateProjectGrant(key: string, submitGrant: (requestId: string) => Promise<HubAgentProjectGrant>) {
    const requestId = pendingProjectGrants.current.get(key) ?? crypto.randomUUID();
    pendingProjectGrants.current.set(key, requestId);
    await submitGrant(requestId);
    await refreshGrants();
    pendingProjectGrants.current.delete(key);
  }

  return (
    <Dialog open onClose={() => !busy && close()} fullWidth maxWidth="sm" aria-labelledby="agent-token-inventory">
      <DialogTitle id="agent-token-inventory">管理 Agent Token</DialogTitle>
      <DialogContent dividers>
        <Stack spacing={1.5}>
          <Typography variant="body2" color="text.secondary">{agent.name}的每个 Token 使用绑定项目的角色。</Typography>
          {error && <Alert severity="error">{error}</Alert>}
          {projectGrants && page && <Stack spacing={1} component="section" aria-label="项目授权">
            <Typography variant="subtitle2">项目授权</Typography>
            {grants.map(item => <Typography key={item.project} variant="body2" sx={{ overflowWrap: "anywhere" }}>
              {item.project} · {item.primary ? "主项目 · " : ""}{item.enabled ? projectRoles[item.reviewer ? "reviewer" : item.scope] : "已撤销"}
            </Typography>)}
            <TextField select label="授权项目" value={grantProject} onChange={event => {
              const project = event.target.value;
              const existing = grants.find(item => item.project === project);
              setGrantProject(project);
              setRole(existing?.reviewer ? "reviewer" : existing?.scope ?? "read");
              setRevokingProject(undefined);
            }}>
              {projects.map(project => <MenuItem key={project.id} value={project.id}>{project.id}</MenuItem>)}
            </TextField>
            <TextField select label="项目角色" value={role} onChange={event => setRole(event.target.value as ProjectRole)}>
              {Object.entries(projectRoles).map(([value, text]) => <MenuItem key={value} value={value}>{text}</MenuItem>)}
            </TextField>
            <Stack direction="row" sx={{ flexWrap: "wrap", gap: 1 }}>
              <Button disabled={busy || !grantProject} onClick={() => void apply(async () => {
                const expected = grant?.version ?? 0;
                await updateProjectGrant(JSON.stringify(["put", grantProject, expected, role]), request_id =>
                  api.putAgentProjectGrant(id, grantProject, {
                    scope: role === "reviewer" ? "read" : role, reviewer: role === "reviewer", expected_version: expected, request_id,
                  }));
              })}>保存项目授权</Button>
              {grant?.enabled && !grant.primary && <Button disabled={busy} color="error"
                onClick={() => setRevokingProject(grant)}>撤销项目授权</Button>}
            </Stack>
            {revokingProject && <Alert severity="warning">
              撤销「{revokingProject.project}」会停用绑定此项目的所有 Token。
              <Stack direction="row" sx={{ flexWrap: "wrap", gap: 1 }}>
                <Button disabled={busy} onClick={() => setRevokingProject(undefined)}>取消</Button>
                <Button disabled={busy} color="error" onClick={() => void apply(async () => {
                  const { project, version } = revokingProject;
                  await updateProjectGrant(JSON.stringify(["revoke", project, version]), requestId =>
                    api.revokeAgentProjectGrant(id, project, version, requestId));
                  setRevokingProject(undefined);
                })}>确认撤销项目授权</Button>
              </Stack>
            </Alert>}
          </Stack>}
          {!page && !error && <Typography variant="body2">正在读取凭证…</Typography>}
          {page?.items.map(record => (
            <Card key={record.token_id} variant="outlined" component="article" aria-label={credentialName(record)}>
              <CardContent>
                <Stack direction="row" spacing={1} sx={{ alignItems: "center" }}>
                  <Typography variant="subtitle2" sx={{ overflowWrap: "anywhere" }}>{credentialName(record)}</Typography>
                  <Chip label={stateLabel[record.state]} size="small" />
                </Stack>
                <Typography variant="body2" color="text.secondary">
                  第 {record.generation} 代 · 到期 {dateTime(record.expires_at)} · 最近活动 {dateTime(record.last_used_at)}
                </Typography>
                {projectGrants && record.project && <Typography variant="body2" color="text.secondary">项目 {record.project}</Typography>}
                {channels && record.channel &&
                  <Typography variant="body2" color="text.secondary">{credentialChannels[record.channel]}</Typography>}
                {!!record.permissions?.length && <Box component="details">
                  <Typography component="summary" variant="body2">资源权限（{record.permissions.length}）</Typography>
                  {record.permissions.map(item => <Typography key={`${item.resource}/${item.resource_id}/${item.action}/${item.channel}`}
                    variant="body2" sx={{ overflowWrap: "anywhere" }}>
                    {credentialPermissionLabel(item, { agent: id, taskTitle: taskID => tasks.find(task => task.id === taskID)?.title })}
                  </Typography>)}
                </Box>}
                {record.state !== "revoked" && <Button color="error" size="small" disabled={busy}
                  onClick={() => setRevoking(record)}>撤销此 Token</Button>}
              </CardContent>
            </Card>
          ))}
          {revoking && <Alert severity="warning">
            撤销「{credentialName(revoking)}」后，使用此 Token 的请求和订阅将失效。
            <Stack direction="row" spacing={1}>
              <Button disabled={busy} onClick={() => setRevoking(undefined)}>取消撤销</Button>
              <Button color="error" disabled={busy} onClick={() => void apply(async () => {
                const target = `${id}/${revoking.token_id}`;
                const requestId = pendingRevocations.current.get(target) ?? crypto.randomUUID();
                pendingRevocations.current.set(target, requestId);
                await api.revokeAgentCredential(id, revoking.token_id, requestId);
                pendingRevocations.current.delete(target);
                setRevoking(undefined);
                setPage(await api.agentCredentials(id));
                onChanged();
              })}>确认撤销此 Token</Button>
            </Stack>
          </Alert>}
          {page?.next_before_generation && <Button disabled={busy} onClick={() => void apply(async () => {
            const older = await api.agentCredentials(id, page.next_before_generation);
            setPage({ ...older, items: [...page.items, ...older.items] });
          })}>加载更早记录</Button>}
          {agent.state !== "disabled" && (
            <Box component="form" onSubmit={(event: FormEvent) => {
              event.preventDefault();
              if (!canIssue) return;
              const project = projectGrants ? tokenProject || undefined : undefined;
              const lifetime = Number(days) * secondsPerDay;
              const selectedChannel = channels ? channel : undefined;
              const draft = { label: label.trim(), lifetime_seconds: lifetime, channel: selectedChannel, project, permissions };
              const signature = JSON.stringify(draft);
              const requestId = pendingIssuances.current.get(signature) ?? crypto.randomUUID();
              pendingIssuances.current.set(signature, requestId);
              void apply(async () => {
                const issued = permissions
                  ? await api.issueResourceCredential(id, { ...draft, permissions, request_id: requestId })
                  : await api.issueAgentCredential(id, draft.label, lifetime, selectedChannel, project, requestId);
                pendingIssuances.current.delete(signature);
                onIssued(issued);
              });
            }}>
              <Stack spacing={1.25}>
                <TextField required label="Token 名称" value={label} onChange={event => setLabel(event.target.value)}
                  slotProps={{ htmlInput: { maxLength: 96 } }} />
                <TextField required label="有效期（天）" type="number" value={days} onChange={event => setDays(event.target.value)}
                  slotProps={{ htmlInput: { min: 1, max: 90, step: 1 } }} />
                {projectGrants && enabledProjects.length > 0 && <TextField select label="Token 所属项目" value={tokenProject}
                  onChange={event => selectTokenProject(event.target.value)}>
                  {enabledProjects.map(item => <MenuItem value={item.project} key={item.project}>{item.project}</MenuItem>)}
                </TextField>}
                {channels && <TextField select label="访问通道" value={channel}
                  onChange={event => setChannel(event.target.value as HubCredentialChannel)}>
                  {Object.entries(credentialChannels).map(([value, text]) =>
                    <MenuItem value={value} key={value}>{text}</MenuItem>)}
                </TextField>}
                {exactGrants && tokenProject && <FormControlLabel label="限制到指定资源"
                  control={<Checkbox checked={permissions !== undefined} onChange={event => setPermissions(event.target.checked ? [] : undefined)} />} />}
                {permissions && tokenProject && <Suspense fallback={<Typography variant="body2">正在加载权限编辑器…</Typography>}>
                  <CredentialPermissionEditor key={`${tokenProject}/${writer}/${reviewer}`} api={api}
                    project={tokenProject} agent={id} channel={channel} writer={writer} reviewer={reviewer} permissions={permissions} onChange={setPermissions} />
                </Suspense>}
                {wrongChannel && <Alert severity="error">移除与 Token 通道冲突的权限后再签发。</Alert>}
                {wrongRole && <Alert severity="error">移除超出当前项目角色的动作后再签发。</Alert>}
                <Button type="submit" variant="contained" disabled={!canIssue}>签发独立 Token</Button>
              </Stack>
            </Box>
          )}
        </Stack>
      </DialogContent>
      <DialogActions><Button onClick={close} disabled={busy}>关闭</Button></DialogActions>
    </Dialog>
  );
}
