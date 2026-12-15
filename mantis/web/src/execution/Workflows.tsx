// SPDX-License-Identifier: GPL-3.0-only
import { useCallback, useEffect, useId, useRef, useState } from "react";
import { embeddedExecution, executionStorageScope } from "./desktop";
import {
  Alert, Box, Button, Chip, Dialog, DialogActions, DialogContent, DialogTitle, Link,
  MenuItem, Paper, Stack, TextField, Typography,
} from "@mui/material";
import type { Project } from "@mantis/sdk";
import { DataTable, LoadFeedback, useShell } from "../Shell";
import { canWrite } from "./api";
import type { Session } from "./api";
import { connectionsJson } from "./admin/connections-api";
import { object, text } from "./admin/types";
import type { Row } from "./admin/types";
import { routeHref } from "./navigation";
import { errorText, useQuery } from "./query";
import { StartRun } from "./Runs";
import { WorkflowAssistant } from "./WorkflowAssistant";
import { NodeProperties, WorkflowCanvas, WorkflowEdges, nodeTypes, workflowPosition } from "./WorkflowCanvas";
import { applyWorkflowOutline, workflowGraphProblem, workflowId, workflowOutline, workflows } from "./workflow-api";
import type { Node, Workflow } from "./workflow-api";

const normalize = (flow: Workflow): Workflow => ({ ...flow, nodes: flow.nodes ?? [], edges: flow.edges ?? [] });
const hasCurrentPublication = (flow: Workflow) => flow.status === "published" &&
  (flow.publishedRevision ?? flow.revision) === flow.revision;
const draftKey = (actor: number | undefined, flow: Workflow) => embeddedExecution
  ? `mantis.loop.draft:${JSON.stringify([executionStorageScope(), actor, flow.projectId, flow.id])}`
  : `mantis.loop.draft:${actor ?? "local"}:${flow.id}`;

function savedDraft(actor: number | undefined, flow: Workflow): { base: Workflow; draft: Workflow } {
  try {
    const value = JSON.parse(sessionStorage.getItem(draftKey(actor, flow)) ?? "null") as { base?: unknown; draft?: unknown } | null;
    const valid = (item: unknown): item is Workflow =>
      workflowOutline(item) && item.id === flow.id && item.projectId === flow.projectId;
    if (valid(value?.base) && valid(value?.draft) && value.base.revision === value.draft.revision) {
      return { base: value.base, draft: value.draft };
    }
  } catch { /* Corrupt or unavailable local storage has no effect on server drafts. */ }
  return { base: flow, draft: flow };
}

export function Workflows({ id, project, projects, session }: {
  id: string; project: string; projects: Project[]; session: Session;
}) {
  const { t } = useShell();
  const [search, setSearch] = useState("");
  const [kind, setKind] = useState("");
  const [creation, setCreation] = useState<Workflow | "new">();
  const writable = projects.filter(item => canWrite(session, item));
  const scope = writable.some(item => item.id === project) ? project : "";
  const query = useQuery(useCallback((signal: AbortSignal) => workflows.list(project, { signal }), [project]), id ? 0 : 5000);
  const detail = useQuery(useCallback((signal: AbortSignal) => id ? workflows.get(id, signal) : Promise.resolve(null), [id]), id ? 5000 : 0);
  const flows = query.value ?? [];
  const start = (flow: Workflow) => {
    setCreation(undefined);
    location.hash = routeHref("workflows", flow.id, flow.projectId || project);
    query.refresh();
  };
  if (id) {
    return <Stack spacing={2}>
      <Link href={routeHref("workflows", "", project)}>{t("返回 LOOP 列表", "Back to LOOPs")}</Link>
      <LoadFeedback loading={detail.loading} error={errorText(detail.error)} retry={detail.refresh} />
      {embeddedExecution && detail.value && detail.value.projectId !== project && <LoadFeedback error={t("LOOP 不属于当前项目。", "This LOOP belongs to a different project.")} />}
      {detail.value && (!embeddedExecution || detail.value.projectId === project) && <WorkflowEditor key={detail.value.id} server={detail.value} session={session} list={flows} projects={projects}
        scope={project} onCopy={() => setCreation(detail.value!)} />}
      {creation && <WorkflowCopy source={creation === "new" ? undefined : creation} projects={writable} scope={scope}
        close={() => setCreation(undefined)} done={start} />}
    </Stack>;
  }
  const filtered = flows.filter(flow => (!kind || (kind === "template") === Boolean(flow.generic)) &&
    [flow.name, flow.description, flow.id].some(value => value?.toLowerCase().includes(search.trim().toLowerCase())));
  return <Stack spacing={2}>
    <Stack direction={{ xs: "column", sm: "row" }} spacing={1}>
      <TextField size="small" type="search" label={t("搜索 LOOP", "Search LOOPs")} value={search} onChange={e => setSearch(e.target.value)} />
      <TextField size="small" select label={t("来源", "Source")} value={kind} onChange={e => setKind(e.target.value)} sx={{ minWidth: 145 }}>
        <MenuItem value="">{t("全部", "All")}</MenuItem><MenuItem value="project">{t("项目 LOOP", "Project LOOPs")}</MenuItem>
        <MenuItem value="template">{t("内置模板", "Built-in templates")}</MenuItem>
      </TextField>
      {writable.length > 0 && <Button variant="contained" onClick={() => setCreation("new")}>{t("创建 LOOP", "Create LOOP")}</Button>}
    </Stack>
    <LoadFeedback loading={query.loading} error={errorText(query.error)} retry={query.refresh} />
    {query.value && <DataTable label={t("LOOP 列表", "LOOP catalog")} items={filtered} rowKey={flow => flow.id} empty={t("没有匹配的 LOOP", "No matching LOOPs")} columns={[
      { label: "LOOP", render: flow => <Link href={routeHref("workflows", flow.id, flow.projectId || project)}>{flow.name}</Link> },
      { label: t("状态", "Status"), render: flow => <Chip size="small" label={flow.generic ? t("内置", "Built-in") : hasCurrentPublication(flow) ? t("已发布", "Published") : t("草稿", "Draft")} /> },
      { label: t("版本", "Version"), render: flow => flow.version ? `v${flow.version}` : "—" },
      { label: t("项目", "Project"), render: flow => projects.find(item => item.id === flow.projectId)?.name || "—" },
      { label: t("操作", "Actions"), render: flow => writable.length > 0 &&
        <Button size="small" onClick={() => setCreation(flow)}>{t("复制到项目", "Copy to project")}</Button> },
    ]} />}
    {creation && <WorkflowCopy source={creation === "new" ? undefined : creation} projects={writable} scope={scope}
      close={() => setCreation(undefined)} done={start} />}
  </Stack>;
}

function WorkflowCopy({ source, projects, scope, close, done }: {
  source?: Workflow; projects: Project[]; scope: string; close(): void; done(value: Workflow): void;
}) {
  const { t } = useShell();
  const titleId = useId();
  const [name, setName] = useState(source?.name ?? "");
  const [target, setTarget] = useState(scope || projects[0]?.id || "");
  const [busy, setBusy] = useState(false);
  const pending = useRef(false);
  const [error, setError] = useState("");
  const title = source ? t("复制 LOOP", "Copy LOOP") : t("创建 LOOP", "Create LOOP");
  return <Dialog open onClose={busy ? undefined : close} fullWidth maxWidth="xs" aria-labelledby={titleId}>
    <Stack component="form" onSubmit={async e => {
      e.preventDefault();
      if (pending.current || !name.trim() || !target) return;
      pending.current = true;
      setBusy(true);
      setError("");
      try {
        done(source ? await workflows.clone(source.id, target, name.trim()) :
          await workflows.save({ id: workflowId(), name: name.trim(), projectId: target, status: "draft", autoSelectSandbox: true, nodes: [], edges: [] }));
      } catch (error) { setError(errorText(error) ?? ""); }
      finally { pending.current = false; setBusy(false); }
    }}>
      <DialogTitle id={titleId}>{title}</DialogTitle>
      <DialogContent>
        <Stack spacing={2} sx={{ pt: 1 }}>
          {error && <Alert severity="error">{error}</Alert>}
          <TextField required autoFocus label={t("LOOP 名称", "LOOP name")} value={name} onChange={e => setName(e.target.value)} />
          <TextField required select label={t("目标项目", "Destination project")} value={target} onChange={e => setTarget(e.target.value)}>
            {projects.map(item => <MenuItem value={item.id} key={item.id}>{item.name}</MenuItem>)}
          </TextField>
        </Stack>
      </DialogContent>
      <DialogActions><Button onClick={close} disabled={busy}>{t("取消", "Cancel")}</Button>
        <Button type="submit" variant="contained" disabled={busy || !target || !name.trim()}>{title}</Button></DialogActions>
    </Stack>
  </Dialog>;
}

function WorkflowEditor({ server, session, list, projects, scope, onCopy }: {
  server: Workflow; session: Session; list: Workflow[]; projects: Project[]; scope: string; onCopy(): void;
}) {
  const { t } = useShell();
  const [initial] = useState(() => savedDraft(session.user?.id, normalize(server)));
  const [base, setBase] = useState(initial.base);
  const [draft, setDraft] = useState(initial.draft);
  const [active, setActive] = useState("");
  const [newType, setNewType] = useState<Node["type"]>("script");
  const [busy, setBusy] = useState(false);
  const pending = useRef(false);
  const [error, setError] = useState("");
  const [history, setHistory] = useState(false);
  const [startRun, setStartRun] = useState(false);
  const [advanced, setAdvanced] = useState(false);
  const [assistant, setAssistant] = useState(false);
  const ownerProject = projects.find(project => project.id === base.projectId);
  const editable = base.generic ? Boolean(session.user?.isPlatformAdmin) : canWrite(session, ownerProject);
  const writable = projects.filter(project => canWrite(session, project));
  const matchingProject = writable.find(project => project.id === (scope || base.projectId));
  const dirty = JSON.stringify(draft) !== JSON.stringify(base);
  const conflict = (server.revision ?? 0) > (base.revision ?? 0);
  const notificationProject = session.notificationsEnabled && !base.generic ? base.projectId : undefined;
  const notificationBots = useQuery(useCallback((signal: AbortSignal) => notificationProject ?
    connectionsJson<Row[]>({ action: "listBots", projectId: notificationProject }, signal) : Promise.resolve([]), [notificationProject]));
  const legacyBindings = draft.nodes.flatMap(node => node.notifications ?? []);
  const notificationBot = draft.notifications?.[0]?.botId ??
    (legacyBindings.find(binding => binding.scope === "run") ?? legacyBindings[0])?.botId ?? "";
  const availableBots = notificationBots.value?.filter(bot => bot.enabled === true && object(bot.target).verifiedAt) ?? [];
  const key = draftKey(session.user?.id, base);
  const selected = draft.nodes.find(node => node.id === active) ?? draft.nodes[0];
  const catalogProject = base.projectId || scope || undefined;
  const roles = useQuery(useCallback((signal: AbortSignal) => base.generic
    ? workflows.templateAgents(base.id, signal)
    : workflows.resources("agents", catalogProject, signal), [base.id, base.generic, catalogProject]));
  const sandboxes = useQuery(useCallback((signal: AbortSignal) => workflows.resources("sandboxes", catalogProject, signal), [catalogProject]));

  useEffect(() => {
    if (!editable) return;
    try {
      if (dirty) sessionStorage.setItem(key, JSON.stringify({ base, draft }));
      else sessionStorage.removeItem(key);
    } catch { /* The editor can still save directly to the platform. */ }
  }, [base, dirty, draft, editable, key]);
  useEffect(() => {
    if (!dirty && conflict && !busy) {
      const next = normalize(server);
      setBase(next);
      setDraft(next);
    }
  }, [dirty, busy, conflict, server]);
  function apply(next: Workflow) {
    const normalized = normalize(next);
    setBase(normalized);
    setDraft(normalized);
  }
  async function mutate(action: () => Promise<Workflow>, readCurrent = false) {
    if (pending.current) return;
    pending.current = true;
    setBusy(true);
    setError("");
    try {
      const result = await action();
      apply(readCurrent ? await workflows.get(result.id) : result);
    } catch (error) { setError(errorText(error) ?? ""); }
    finally { pending.current = false; setBusy(false); }
  }
  async function requireCurrentRevision() {
    const current = await workflows.get(base.id);
    if (current.revision !== base.revision) throw new Error(t("修订已变更，请加载最新版本。", "The revision changed. Load the current version first."));
  }
  function changeNode(id: string, patch: Partial<Node>) {
    setDraft(current => ({ ...current, nodes: current.nodes.map(node => node.id === id ? { ...node, ...patch } : node) }));
  }
  function removeNode(node: Node) {
    setDraft(current => ({
      ...current,
      nodes: current.nodes.filter(item => item.id !== node.id).map(item => item.rejectTo === node.id ? { ...item, rejectTo: undefined } : item),
      edges: current.edges.filter(edge => edge.source !== node.id && edge.target !== node.id),
    }));
  }
  function addNode() {
    const index = draft.nodes.length;
    const node: Node = { id: workflowId("node"), name: t("新节点", "New node") + ` ${index + 1}`,
      type: newType, maxAttempts: 1, position: { x: 32 + index % 3 * 196, y: 32 + Math.floor(index / 3) * 104 } };
    if (newType === "script") Object.assign(node, { scriptLanguage: "shell", executionScope: "run" });
    setDraft(current => ({ ...current, nodes: [...current.nodes, node] }));
    setActive(node.id);
  }
  function move(id: string, position: { x: number; y: number }) {
    const positions = draft.nodes.map(workflowPosition);
    if (positions.length > 1 && positions.every(pos => pos.x === positions[0].x && pos.y === positions[0].y)) {
      setDraft(current => ({ ...current, nodes: current.nodes.map((node, index) => ({
        ...node, position: node.id === id ? position : workflowPosition({ ...node, position: undefined }, index),
      })) }));
    } else changeNode(id, { position });
  }
  const canEdit = editable && !busy && !conflict;
  const problem = workflowGraphProblem(draft);
  const issues = {
    empty: t("发布前至少添加一个节点。", "Add at least one node before publishing."),
    node: t("节点名称和 ID 必须完整，ID 必须唯一。", "Give every node a name and a unique ID."),
    connection: t("连线必须指向画布中的节点。", "Connections must reference nodes on the canvas."),
    cycle: t("画布中存在循环连线。请移除循环后发布。", "Remove the cycle in the workflow before publishing."),
  };
  return <Stack spacing={2}>
    {conflict && <Alert severity="warning" action={<Button onClick={() => apply(server)} disabled={busy}>
      {t("放弃草稿并载入", "Discard draft and load")}
    </Button>}>{t("服务端有较新的修订。本地草稿已保留。", "The server has a newer revision. The local draft is preserved.")}</Alert>}
    {error && <Alert severity="error">{error}</Alert>}
    {editable && problem && <Alert severity="warning">{issues[problem]}</Alert>}
    <Paper variant="outlined" sx={{ p: 2 }}>
      <Stack spacing={2}>
        <Stack direction="row" spacing={1} useFlexGap sx={{ alignItems: "center", flexWrap: "wrap" }}>
          <Typography component="h2" variant="h5" sx={{ overflowWrap: "anywhere" }}>{base.name}</Typography>
          <Chip size="small" label={`v${base.version ?? 1} · r${base.revision ?? 0}`} />
          <Chip size="small" color={dirty ? "warning" : hasCurrentPublication(base) ? "success" : "default"}
            label={dirty ? t("未保存修改", "Unsaved changes") : hasCurrentPublication(base) ? t("已发布", "Published") : t("草稿", "Draft")} />
          <Box sx={{ flex: 1 }} />
          {writable.length > 0 && <Button disabled={busy} onClick={onCopy}>{t("复制到项目", "Copy to project")}</Button>}
          <Button onClick={() => setHistory(true)} disabled={busy}>{t("版本历史", "Revision history")}</Button>
          {editable && <>
            {dirty && <Button onClick={() => setDraft(base)} disabled={busy}>{t("放弃修改", "Discard changes")}</Button>}
            <Button variant="outlined" disabled={!canEdit || !dirty || !draft.name.trim()}
              onClick={() => void mutate(() => workflows.save(draft))}>{t("保存草稿", "Save draft")}</Button>
            <Button variant="contained" disabled={!canEdit || dirty || !!problem || hasCurrentPublication(base)}
              onClick={() => void mutate(async () => { await requireCurrentRevision(); return workflows.publish(base.id); })}>{t("发布 LOOP", "Publish LOOP")}</Button>
          </>}
          {matchingProject && <Button disabled={busy || dirty || !hasCurrentPublication(base)} onClick={() => setStartRun(true)}>
            {t("运行此 LOOP", "Run this LOOP")}
          </Button>}
        </Stack>
        <Stack direction={{ xs: "column", lg: "row" }} spacing={1.5}>
          <TextField size="small" fullWidth label={t("LOOP 名称", "LOOP name")} value={draft.name} disabled={!canEdit}
            onChange={e => setDraft({ ...draft, name: e.target.value })} />
          <TextField size="small" fullWidth label={t("描述", "Description")} value={draft.description ?? ""} disabled={!canEdit}
            onChange={e => setDraft({ ...draft, description: e.target.value })} />
          <TextField select size="small" label={t("运行沙箱", "Runtime sandbox")} disabled={!canEdit} sx={{ minWidth: 165 }}
            value={draft.autoSelectSandbox ? "" : draft.sandboxProfileId ?? ""} onChange={e => setDraft({
              ...draft, autoSelectSandbox: !e.target.value, sandboxProfileId: e.target.value,
            })}>
            <MenuItem value="">{t("按项目自动选择", "Automatic by project")}</MenuItem>
            {draft.sandboxProfileId && !sandboxes.value?.some(item => item.id === draft.sandboxProfileId) &&
              <MenuItem value={draft.sandboxProfileId}>{draft.sandboxProfileId}</MenuItem>}
            {(sandboxes.value ?? []).map(item => <MenuItem value={item.id} key={item.id}>{item.name}</MenuItem>)}
          </TextField>
        </Stack>
        {notificationProject && <>
          <LoadFeedback loading={notificationBots.loading} error={errorText(notificationBots.error)} retry={notificationBots.refresh} />
          <TextField select size="small" label={t("工作流通知", "Workflow notification")} value={notificationBot}
            disabled={!canEdit || !notificationBots.value} sx={{ width: { xs: "100%", sm: 320 } }}
            onChange={e => {
              const id = e.target.value;
              setDraft(current => ({
                ...current,
                notifications: id ? [{ botId: id, events: ["succeeded"], scope: "run" }] : [],
                nodes: current.nodes.map(node => node.notifications?.length ? { ...node, notifications: [] } : node),
              }));
            }}>
            <MenuItem value="">{t("关闭通知", "Notifications off")}</MenuItem>
            {notificationBot && !availableBots.some(bot => bot.id === notificationBot) &&
              <MenuItem value={notificationBot} disabled>{t("已绑定的机器人不可用", "Bound bot unavailable")}</MenuItem>}
            {availableBots.map(bot => <MenuItem key={text(bot.id)} value={text(bot.id)}>{text(bot.name)}</MenuItem>)}
          </TextField>
        </>}
      </Stack>
    </Paper>
    <Box sx={{ display: "grid", gridTemplateColumns: { xs: "minmax(0,1fr)", md: "minmax(0,1fr) 325px" }, gap: 2 }}>
      <Stack spacing={1.5} sx={{ minWidth: 0 }}>
        {editable && <Stack direction="row" spacing={1} useFlexGap sx={{ flexWrap: "wrap" }}>
          <TextField select size="small" label={t("节点类型", "Node type")} value={newType} disabled={!canEdit} sx={{ minWidth: 130 }}
            onChange={e => setNewType(e.target.value as Node["type"])}>
            {nodeTypes.map((type, index) => <MenuItem key={type} value={type}>
              {[t("脚本", "Script"), t("人工审批", "Human gate"), t("Agent 角色", "Agent role"), t("子 LOOP", "Nested LOOP")][index]}
            </MenuItem>)}
          </TextField>
          <Button variant="outlined" onClick={addNode} disabled={!canEdit}>{t("添加节点", "Add node")}</Button>
          <Button onClick={() => setAdvanced(true)} disabled={!canEdit}>{t("高级配置", "Advanced configuration")}</Button>
          {catalogProject && <Button onClick={() => setAssistant(true)} disabled={!canEdit}>{t("AI 编排", "AI design")}</Button>}
        </Stack>}
        <WorkflowCanvas flow={draft} selected={selected?.id} select={setActive} move={canEdit ? move : undefined} />
        <WorkflowEdges flow={draft} editable={canEdit} change={edges => setDraft(current => ({ ...current, edges }))} />
      </Stack>
      {selected && <NodeProperties flow={draft} node={selected} roles={roles.value ?? []} availableLoops={list} editable={canEdit}
        change={patch => changeNode(selected.id, patch)} remove={() => removeNode(selected)} />}
    </Box>
    {history && <WorkflowHistory flow={base} allowRestore={canEdit && !dirty} close={() => setHistory(false)}
      restore={revision => { setHistory(false); void mutate(async () => { await requireCurrentRevision(); return workflows.restore(base.id, revision); }, true); }} />}
    {matchingProject && startRun && <StartRun projects={[matchingProject]} project={matchingProject.id} workflowId={base.id} session={session}
      close={() => setStartRun(false)} started={run => { location.hash = routeHref("runs", run.id, matchingProject.id); }} />}
    {assistant && catalogProject && <WorkflowAssistant flow={draft} projectId={catalogProject} editable={canEdit}
      close={() => setAssistant(false)} apply={next => { setDraft(next); setAssistant(false); }} />}
    {advanced && <WorkflowAdvanced draft={draft} close={() => setAdvanced(false)} change={next => { setDraft(next); setAdvanced(false); }} />}
  </Stack>;
}

function WorkflowHistory({ flow, allowRestore, close, restore }: {
  flow: Workflow; allowRestore: boolean; close(): void; restore(id: string): void;
}) {
  const { t } = useShell();
  const title = useId();
  const [selected, setSelected] = useState("");
  const [confirm, setConfirm] = useState(false);
  const catalog = useQuery(useCallback((signal: AbortSignal) => workflows.revisions(flow.id, signal), [flow.id]));
  const revision = useQuery(useCallback((signal: AbortSignal) => selected ?
    workflows.revision(flow.id, selected, signal) : Promise.resolve(null), [flow.id, selected]));
  return <Dialog fullWidth open maxWidth="md" onClose={close} aria-labelledby={title}>
    <DialogTitle id={title}>{t("版本历史", "Revision history")}</DialogTitle>
    <DialogContent>
      <Stack spacing={2} sx={{ pt: 1 }}>
        <LoadFeedback loading={catalog.loading || revision.loading} error={errorText(catalog.error || revision.error)} />
        {!!catalog.value?.length && <TextField select label={t("修订", "Revision")} value={selected}
          onChange={e => { setSelected(e.target.value); setConfirm(false); }}>
          <MenuItem value="">{t("选择修订", "Select a revision")}</MenuItem>
          {catalog.value.map(row => <MenuItem key={row.id} value={row.id}>v{row.version} · r{row.revision} · {row.name}</MenuItem>)}
        </TextField>}
        {catalog.value?.length === 0 && <Typography>{t("还没有修订记录。", "No revisions yet.")}</Typography>}
        {revision.value && <Paper variant="outlined" component="pre" sx={{ p: 1.5, maxHeight: 360, overflow: "auto", m: 0 }}>
          {JSON.stringify(revision.value.payload, null, 2)}
        </Paper>}
        {confirm && <Alert severity="warning">{t("恢复会用所选修订建立新草稿，发布版本须单独更新。", "Restoring creates a new draft from the selected revision. Publish it separately.")}</Alert>}
      </Stack>
    </DialogContent>
    <DialogActions><Button onClick={close}>{t("关闭", "Close")}</Button>
      {allowRestore && <Button color={confirm ? "warning" : "primary"} variant="contained" disabled={!revision.value} onClick={() =>
        confirm ? restore(selected) : setConfirm(true)}>{confirm ? t("确认恢复", "Confirm restore") : t("恢复为草稿", "Restore as draft")}</Button>}
    </DialogActions>
  </Dialog>;
}

function WorkflowAdvanced({ draft, close, change }: { draft: Workflow; close(): void; change(draft: Workflow): void }) {
  const { t } = useShell();
  const title = useId();
  const [source, setSource] = useState(() => JSON.stringify(draft, null, 2));
  const [error, setError] = useState("");
  return <Dialog open onClose={close} fullWidth maxWidth="md" aria-labelledby={title}>
    <DialogTitle id={title}>{t("高级配置", "Advanced configuration")}</DialogTitle>
    <DialogContent>
      <Stack spacing={1} sx={{ pt: 1 }}>
        {error && <Alert severity="error">{error}</Alert>}
        <TextField multiline minRows={12} maxRows={22} fullWidth label={t("LOOP 定义", "LOOP definition")} value={source}
          slotProps={{ input: { sx: { fontFamily: "monospace" } } }} onChange={e => setSource(e.target.value)} />
      </Stack>
    </DialogContent>
    <DialogActions><Button onClick={close}>{t("取消", "Cancel")}</Button><Button variant="contained" onClick={() => {
      try {
        const parsed: unknown = JSON.parse(source);
        if (!workflowOutline(parsed)) {
          throw new Error(t("定义须包含有效的名称、节点和连线。", "The definition requires a valid name, nodes and connections."));
        }
        change(applyWorkflowOutline(draft, parsed));
      } catch (error) { setError(errorText(error) ?? ""); }
    }}>{t("应用到草稿", "Apply to draft")}</Button></DialogActions>
  </Dialog>;
}
