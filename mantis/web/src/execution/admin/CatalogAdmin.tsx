// SPDX-License-Identifier: GPL-3.0-only
import { useCallback, useEffect, useRef, useState } from "react";
import { Alert, Button, FormControlLabel, Stack, Switch, TextField, Typography } from "@mui/material";
import { useShell } from "../../Shell";
import { canWrite } from "../api";
import { errorText, useQuery } from "../query";
import { downloadExecutionAssetFile, executionJson, uploadExecutionAssetFiles } from "../sdk";
import { adminJson } from "./sdk";
import type { CatalogKind } from "./sdk";
import { AdminDialog, Confirm, LegacyAction, LoadRows, RowTable, SelectField, SettingsCard } from "./Controls";
import type { Label } from "./Controls";
import { asRows, assetId, object, strings, text } from "./types";
import type { Row, Scope } from "./types";

export const catalog = {
  sandboxes: ["沙箱", "Sandboxes"],
  agents: ["Agent 角色", "Agent roles"],
  rules: ["规则", "Rules"],
  skills: ["Skills", "Skills"],
  mcp: ["MCP 服务", "MCP servers"],
} satisfies Record<CatalogKind, Label>;
export type Catalog = CatalogKind;
function useCatalogRows(kind: Catalog, projectId?: string) {
  return useQuery(useCallback(async (signal: AbortSignal) =>
    asRows(await adminJson({ action: "listCatalog", kind, projectId }, signal)), [kind, projectId]));
}
type Change = { kind: "edit" | "delete" | "files" | "revisions"; row: Row };

function assetVisible(row: Row, scope: Scope) {
  const { project, projects, session } = scope;
  if (row.scope === "personal") return text(row.ownerUserId) === text(session.user?.id);
  const owner = text(row.projectId);
  return !owner || row.shared === true || owner === "platform" ||
    (project ? owner === project : projects.some(item => item.id === owner));
}

function assetWritable(kind: Catalog, row: Row, scope: Scope) {
  const { projects, session } = scope;
  if (row.scope === "personal") return text(row.ownerUserId) === text(session.user?.id);
  const project = projects.find(item => item.id === row.projectId);
  if (project) return canWrite(session, project);
  return (kind === "mcp" && !row.projectId || kind === "sandboxes" && row.projectId === "platform") && session.user?.isPlatformAdmin === true;
}

function initial(kind: Catalog, scope: Scope, projects: Scope["projects"]): Row {
  const common = { id: assetId(), projectId: scope.project || projects[0]?.id || "", name: "", description: "" };
  switch (kind) {
    case "sandboxes": return { ...common, driver: "native" };
    case "agents": return { ...common, rules: [], skills: [], mcpServers: [], loop: {}, verification: [] };
    case "rules": return { ...common, priority: 0, content: "" };
    case "skills": return { ...common, content: "" };
    case "mcp": return { ...common, projectId: projects.length ? common.projectId : "", scope: projects.length ? "project" : "personal", transport: "http", timeoutSec: 30 };
  }
}

export function CatalogAdmin({ kind, scope }: { kind: Catalog; scope: Scope }) {
  const { t } = useShell();
  const projects = scope.projects.filter(project => (!scope.project || project.id === scope.project) && canWrite(scope.session, project));
  const result = useCatalogRows(kind, kind === "mcp" ? undefined : scope.project);
  const rows = (result.value ?? []).filter(row => assetVisible(row, scope));
  const [change, setChange] = useState<Change>();
  const title = t(...catalog[kind]);
  const close = () => setChange(undefined);
  const refresh = () => { close(); result.refresh(); };
  const writable = projects.length > 0 || kind === "mcp" && !!scope.session.user?.id;
  const actions = (row: Row) => {
    const edit = assetWritable(kind, row, scope);
    return <Stack direction="row" spacing={0.5} useFlexGap sx={{ flexWrap: "wrap" }}>
      <Button size="small" onClick={() => setChange({ kind: "edit", row })}>{edit && !row.marketId ? t("编辑", "Edit") : t("查看", "View")}</Button>
      {(kind === "skills" || kind === "mcp") && <Button size="small" onClick={() => setChange({ kind: "files", row })}>{t("文件", "Files")}</Button>}
      {kind === "agents" && <Button size="small" onClick={() => setChange({ kind: "revisions", row })}>{t("版本", "Revisions")}</Button>}
      {edit && row.projectId !== "platform" && <Button size="small" color="error" onClick={() => setChange({ kind: "delete", row })}>{t("删除", "Delete")}</Button>}
    </Stack>;
  };
  return <SettingsCard title={title}>
    <Stack direction="row" spacing={1}>
      {writable && <Button variant="contained" onClick={() => setChange({ kind: "edit", row: initial(kind, scope, projects) })}>{t("新建", "Create")}</Button>}
      <Button onClick={result.refresh}>{t("刷新", "Refresh")}</Button>
    </Stack>
    {!writable && <Alert severity="info">{t("当前项目为只读。", "This project is read-only.")}</Alert>}
    <LoadRows result={result} />
    <RowTable rows={rows.map(row => ({
      ...row, owner: row.scope === "personal" ? t("个人", "Personal") :
        scope.projects.find(project => project.id === row.projectId)?.name || text(row.projectId) || t("共享目录", "Shared catalog"),
    }))} title={title} columns={[
      ["name", t("名称", "Name")], ["owner", t("归属", "Scope")], ["description", t("描述", "Description")],
      ...(kind === "sandboxes" ? [["driver", t("驱动", "Driver")] as [string, string]] : []),
      ...(kind === "mcp" ? [["transport", t("传输", "Transport")] as [string, string]] : []),
    ]} actions={actions} />
    {kind === "skills" && <LegacyAction href="/?mantisLegacy=1#/skills" label={t("打开 SkillHub 市场", "Open SkillHub marketplace")} />}
    {kind === "mcp" && <LegacyAction href="/?mantisLegacy=1#/mcp" label={t("打开市场与批量导入", "Open marketplace and bulk import")} />}
    {change?.kind === "edit" && <CatalogEdit kind={kind} row={change.row} existing={rows.some(row => row.id === change.row.id)}
      scope={scope} projects={projects} done={refresh} close={close} />}
    {change?.kind === "delete" && <Confirm title={t("删除资产", "Delete asset")} message={text(change.row.name)} close={close}
      submit={async () => {
        await adminJson({ action: "deleteCatalog", kind, assetId: text(change.row.id) });
        refresh();
      }} />}
    {change?.kind === "files" && (kind === "skills" || kind === "mcp") && <AssetFiles kind={kind} row={change.row} close={close} done={refresh} writable={
      assetWritable(kind, change.row, scope) && !change.row.source && !change.row.marketId
    } />}
    {change?.kind === "revisions" && <AgentRevisions row={change.row} close={close} done={refresh} writable={assetWritable(kind, change.row, scope)} />}
  </SettingsCard>;
}

function CatalogEdit({ kind, row, existing, scope, projects, done, close }: {
  kind: Catalog; row: Row; existing: boolean; scope: Scope; projects: Scope["projects"]; done(): void; close(): void;
}) {
  const { t } = useShell();
  const [draft, setDraft] = useState(row);
  const readonly = existing && (!assetWritable(kind, row, scope) || Boolean(row.marketId));
  const update = (key: string, value: unknown) => setDraft(previous => ({ ...previous, [key]: value }));
  const field = (key: string, label: string, options?: { multiline?: boolean; required?: boolean; numeric?: boolean }) =>
    <TextField size="small" fullWidth label={label} value={text(draft[key])} required={options?.required}
      multiline={options?.multiline} minRows={options?.multiline ? 3 : undefined} type={options?.numeric ? "number" : "text"}
      slotProps={{ input: { readOnly: readonly }, htmlInput: options?.numeric ? { min: 0 } : undefined }}
      onChange={event => update(key, options?.numeric ? Number(event.target.value) : event.target.value)} />;
  const toggle = (key: string, label: string) => <FormControlLabel label={label} control={
    <Switch checked={draft[key] === true} disabled={readonly} onChange={event => update(key, event.target.checked)} />} />;
  const pick = (key: string, label: string, options: [string, string][]) => readonly
    ? field(key, label)
    : <SelectField label={label} value={text(draft[key])} options={options} change={value => update(key, value)} />;
  const title = (existing ? readonly ? t("查看", "View") : t("编辑", "Edit") : t("新建", "Create")) + " · " + t(...catalog[kind]);
  const fields = <Stack spacing={2}>
    {!existing && kind === "mcp" && pick("scope", t("类型", "Scope"), [
      ...(projects.length ? [["project", t("项目", "Project")] as [string, string]] : []), ["personal", t("个人", "Personal")],
    ])}
    {!existing && draft.scope !== "personal" && pick("projectId", t("所属项目", "Owning project"), projects.map(item => [item.id, item.name]))}
    {field("name", t("名称", "Name"), { required: true })}
    {field("description", t("描述", "Description"), { multiline: true })}
    {kind !== "mcp" && row.projectId !== "platform" && toggle("shared", t("共享给其他项目", "Share with other projects"))}
    {kind === "sandboxes" && <>
      {pick("driver", t("驱动", "Driver"), [["native", "Native"], ["docker", "Docker"], ...(["seatbelt", "bwrap"].includes(text(draft.driver)) ? [[text(draft.driver), text(draft.driver)] as [string, string]] : [])])}
      {toggle("readOnlyRootFS", t("根文件系统只读", "Read-only root filesystem"))}
      {toggle("networkDisabled", t("关闭网络", "Disable networking"))}
      {draft.driver === "docker" && <>
        {toggle("privileged", t("特权模式", "Privileged mode"))}
        {field("cpuMillicores", t("CPU（毫核）", "CPU (millicores)"), { numeric: true })}
        {field("memoryMiB", t("内存（MiB）", "Memory (MiB)"), { numeric: true })}
        {field("storageMiB", t("存储（MiB）", "Storage (MiB)"), { numeric: true })}
        <TextField label="Dockerfile" multiline minRows={3} value={text(object(draft.dockerfile).content)}
          onChange={event => update("dockerfile", { ...object(draft.dockerfile), content: event.target.value })}
          slotProps={{ input: { readOnly: readonly } }} />
        {!readonly && existing && <LegacyAction href="/?mantisLegacy=1#/sandboxes" label={t("构建上下文与环境变量", "Build context and environment variables")} />}
      </>}
    </>}
    {kind === "agents" && <AgentFields scope={scope} draft={draft} readonly={readonly} update={update}>
      {field("prompt", t("角色提示词", "Role prompt"), { multiline: true })}
      {field("model", t("模型", "Model"))}
      {field("effort", t("推理强度", "Reasoning effort"))}
      <AgentLoop value={object(draft.loop)} readonly={readonly} update={value => update("loop", value)} />
      {toggle("platformMcp", t("启用平台 MCP", "Enable platform MCP"))}
      {toggle("knowledgeBase", t("启用知识库", "Enable knowledge base"))}
      {!readonly && existing && <LegacyAction href="/?mantisLegacy=1#/agents" label={t("Hooks、交付物、人工干预与校验", "Hooks, deliverables, interventions and verification")} />}
    </AgentFields>}
    {kind === "rules" && <>
      {field("content", t("规则正文", "Rule content"), { multiline: true })}
      {field("priority", t("优先级", "Priority"), { numeric: true })}
      {toggle("global", t("应用到所选 LOOP 的全部节点", "Apply to all nodes in selected LOOPs"))}
      {draft.global === true && <TextField label={t("LOOP ID（每行一个）", "LOOP IDs (one per line)")} multiline minRows={2}
        value={strings(draft.workflowIds).join("\n")} onChange={event => update("workflowIds", lines(event.target.value))}
        slotProps={{ input: { readOnly: readonly } }} />}
    </>}
    {kind === "skills" && !existing && field("content", "SKILL.md", { multiline: true })}
    {kind === "mcp" && <>
      {pick("transport", t("传输", "Transport"), [["http", "HTTP"], ["stdio", "stdio"]])}
      {draft.transport === "stdio" ? <>
        {field("command", t("命令", "Command"), { required: true })}
        <ListField label={t("参数（每行一个）", "Arguments (one per line)")} value={strings(draft.args)} readonly={readonly} change={value => update("args", value)} />
      </> : <>
        {field("url", "URL", { required: true })}
        {pick("authType", t("认证", "Authentication"), [["", t("无", "None")], ["github-token", "GitHub token"], ["credential", t("平台凭证", "Platform credential")]])}
        {draft.authType === "credential" && field("credentialKind", t("凭证引用", "Credential reference"), { required: true })}
      </>}
      {field("timeoutSec", t("超时秒数", "Timeout (seconds)"), { numeric: true })}
      {!readonly && <SecretMap key={text(draft.transport)} label={draft.transport === "stdio" ? t("环境变量", "Environment") : t("请求头", "Headers")}
        value={object(draft[draft.transport === "stdio" ? "environment" : "headers"])}
        change={value => update(draft.transport === "stdio" ? "environment" : "headers", value)} />}
    </>}
  </Stack>;
  if (readonly) return <SettingsCard title={title}>{fields}<Button onClick={close}>{t("关闭", "Close")}</Button></SettingsCard>;
  return <AdminDialog title={title} close={close} secret={kind === "mcp"} submit={async () => {
    const payload: Row & { id: string; name: string } = { ...draft, id: text(draft.id), name: text(draft.name) };
    if (payload.scope === "personal") payload.projectId = "";
    if (kind === "mcp") {
      if (payload.transport === "stdio") {
        delete payload.url;
        delete payload.headers;
        delete payload.authType;
        delete payload.credentialKind;
      } else {
        delete payload.command;
        delete payload.args;
        delete payload.environment;
      }
    }
    await adminJson({ action: "saveCatalog", kind, input: payload });
    done();
  }}>{fields}</AdminDialog>;
}

const lines = (value: string) => value.split(/\r?\n/).map(item => item.trim()).filter(Boolean);

function ListField({ label, value, readonly, change }: { label: string; value: string[]; readonly: boolean; change(value: string[]): void }) {
  return <TextField label={label} multiline minRows={2} defaultValue={value.join("\n")}
    onChange={event => change(lines(event.target.value))} slotProps={{ input: { readOnly: readonly } }} />;
}

function SecretMap({ label, value, change }: { label: string; value: Row; change(value: Row): void }) {
  const { t } = useShell();
  const [entries, setEntries] = useState(() => Object.keys(value).map(key => ({ id: assetId(), key, value: "******" })));
  const update = (next: typeof entries) => {
    setEntries(next);
    change(Object.fromEntries(next.filter(entry => entry.key.trim()).map(entry => [entry.key.trim(), entry.value])));
  };
  return <Stack spacing={1}>
    <Typography variant="subtitle2">{label}</Typography>
    {entries.map((entry, index) => <Stack key={entry.id} direction={{ xs: "column", sm: "row" }} spacing={1}>
      <TextField required fullWidth size="small" label={t("名称", "Key")} value={entry.key}
        slotProps={{ input: { readOnly: entry.value === "******" } }}
        onChange={event => update(entries.map((item, position) => position === index ? { ...item, key: event.target.value } : item))} />
      <TextField fullWidth size="small" label={t("值", "Value")} type="password" autoComplete="new-password" value={entry.value}
        onChange={event => update(entries.map((item, position) => position === index ? { ...item, value: event.target.value } : item))} />
      <Button onClick={() => update(entries.filter((_, position) => position !== index))}>{t("移除", "Remove")}</Button>
    </Stack>)}
    <Button onClick={() => update([...entries, { id: assetId(), key: "", value: "" }])}>{t("添加", "Add")}</Button>
  </Stack>;
}

function AgentLoop({ value, readonly, update }: { value: Row; readonly: boolean; update(value: Row): void }) {
  const { t } = useShell();
  const set = (key: string, next: unknown) => update({ ...value, [key]: next });
  const enabled = value.enabled === true;
  return <>
    <FormControlLabel label={t("允许角色自我修正", "Enable role self-correction")} control={<Switch checked={enabled}
      disabled={readonly} onChange={event => set("enabled", event.target.checked)} />} />
    {enabled && <>
      <TextField label={t("最大迭代次数", "Maximum iterations")} type="number" value={text(value.maxIterations) || "2"}
        slotProps={{ input: { readOnly: readonly }, htmlInput: { min: 1, step: 1 } }} onChange={event => set("maxIterations", Number(event.target.value))} />
      {!readonly && <>
        <SelectField label={t("结束条件", "Exit condition")} value={text(value.exitCondition) || "all_gates_pass"}
          options={[["all_gates_pass", t("全部门禁通过", "All gates passed")], ["executor_success", t("执行器成功", "Executor success")]]} change={next => set("exitCondition", next)} />
        <SelectField label={t("达到上限", "When exhausted")} value={text(value.onExhausted) || "fail"}
          options={[["fail", t("失败", "Fail")], ["human", t("交给人工", "Human intervention")]]} change={next => set("onExhausted", next)} />
      </>}
      <TextField label={t("修正提示词", "Feedback prompt")} multiline minRows={2} value={text(value.feedbackPrompt)}
        slotProps={{ input: { readOnly: readonly } }} onChange={event => set("feedbackPrompt", event.target.value)} />
    </>}
  </>;
}

async function loadExecutors(signal: AbortSignal) {
  return asRows(await adminJson({ action: "listExecutors" }, signal));
}

function AgentFields({ scope, draft, readonly, update, children }: {
  scope: Scope; draft: Row; readonly: boolean; update(key: string, value: unknown): void; children: React.ReactNode;
}) {
  const { t } = useShell();
  const roles = { ...scope, project: text(draft.projectId) };
  const executors = useQuery(loadExecutors);
  const rules = useCatalogRows("rules");
  const skills = useCatalogRows("skills");
  const mcp = useCatalogRows("mcp");
  const current = text(draft.executorId);
  const engines: [string, string][] = [["", t("继承默认", "Inherit default")], ...(executors.value ?? []).map(item => [text(item.id), text(item.name || item.id)] as [string, string])];
  if (current && !engines.some(engine => engine[0] === current)) engines.push([current, current]);
  const bindings = (key: string, label: string, rows: Row[]) => {
    const selected = strings(draft[key]);
    const options: [string, string][] = rows.filter(row => assetVisible(row, roles)).map(row => [text(row.id), text(row.name)]);
    for (const id of selected) if (!options.some(option => option[0] === id)) options.push([id, id]);
    return readonly ? <Typography>{label} · {selected.map(id => options.find(option => option[0] === id)?.[1]).join(", ") || "—"}</Typography> :
      <SelectField label={label} multiple value={selected} options={options} change={value => update(key, strings(value))} />;
  };
  return <>
    {readonly ? <Typography>{t("执行器", "Executor")} · {current || "—"}</Typography> :
      <SelectField label={t("执行器", "Executor")} value={current} options={engines} change={value => update("executorId", value)} />}
    {children}
    {bindings("rules", t("绑定规则", "Bound rules"), rules.value ?? [])}
    {bindings("skills", t("绑定 Skills", "Bound skills"), skills.value ?? [])}
    {bindings("mcpServers", t("绑定 MCP", "Bound MCP"), mcp.value ?? [])}
  </>;
}

function AssetFiles({ kind, row, close, done, writable }: {
  kind: "skills" | "mcp"; row: Row; close(): void; done(): void; writable: boolean;
}) {
  const { t } = useShell();
  const [files, setFiles] = useState<File[]>([]);
  const [replace, setReplace] = useState(false);
  const [remove, setRemove] = useState("");
  const asset = kind === "skills" ? "skill" : "mcp";
  const id = text(row.id);
  const transfer = useRef<AbortController | undefined>(undefined);
  const [downloading, setDownloading] = useState("");
  const [downloadResult, setDownloadResult] = useState<{ filename?: string; error?: string }>();
  useEffect(() => () => transfer.current?.abort(), [asset, id]);

  async function download(path: string) {
    if (transfer.current) return;
    const request = new AbortController();
    transfer.current = request;
    setDownloading(path);
    setDownloadResult(undefined);
    try {
      const result = await downloadExecutionAssetFile({ asset, assetId: id, path }, request.signal);
      if (result.blob) {
        const url = URL.createObjectURL(result.blob);
        const link = document.createElement("a");
        link.href = url;
        link.download = result.filename;
        link.click();
        window.setTimeout(() => URL.revokeObjectURL(url), 1000);
      } else {
        setDownloadResult({ filename: result.filename });
      }
    } catch (error) {
      if (!request.signal.aborted) setDownloadResult({ error: errorText(error) });
    } finally {
      transfer.current = undefined;
      setDownloading("");
    }
  }

  return <SettingsCard title={text(row.name) + " · " + t("文件", "Files")}>
    {downloadResult?.filename && <Alert severity="success">
      {t("已保存到下载目录", "Saved to Downloads")} · {downloadResult.filename}
    </Alert>}
    {downloadResult?.error && <Alert severity="error">{downloadResult.error}</Alert>}
    <RowTable title={t("文件", "Files")} rows={asRows(row.fileRefs).map(file => ({ ...file, id: file.path }))}
      columns={[["path", t("文件", "File")], ["size", t("字节", "Bytes")]]}
      actions={file => <Stack direction="row" spacing={1} sx={{ alignItems: "center" }}>
        <Button size="small" disabled={!!downloading} onClick={() => void download(text(file.path))}>{t("下载", "Download")}</Button>
        {downloading === text(file.path) && <Button size="small" onClick={() => transfer.current?.abort()}>
          {t("取消下载", "Cancel download")}
        </Button>}
        {writable && <Button size="small" color="error" onClick={() => setRemove(text(file.path))}>{t("删除", "Delete")}</Button>}
      </Stack>} />
    {writable && <Button onClick={() => setReplace(true)}>{t("替换文件", "Replace files")}</Button>}
    {replace && <AdminDialog title={t("替换文件", "Replace files")} close={() => setReplace(false)}
      action={t("上传", "Upload")} cancelPending={t("取消上传", "Cancel upload")}
      submit={async signal => {
        await uploadExecutionAssetFiles(asset, id, files, { signal });
        if (!signal.aborted) done();
      }}>
      <Typography>{t("上传会替换保存的文件。", "Upload replaces the saved files.")}</Typography>
      <TextField required type="file" label={t("选择文件", "Choose files")}
        slotProps={{ htmlInput: { multiple: true }, inputLabel: { shrink: true } }}
        onChange={event => setFiles(Array.from((event.target as HTMLInputElement).files ?? []))} />
    </AdminDialog>}
    {remove && <Confirm title={t("删除文件", "Delete file")} message={remove} close={() => setRemove("")}
      submit={async () => {
        await executionJson({ operation: "deleteAssetFile", file: { asset, assetId: id, path: remove } });
        done();
      }} />}
    <Button onClick={close}>{t("关闭", "Close")}</Button>
  </SettingsCard>;
}

function AgentRevisions({ row, close, done, writable }: { row: Row; close(): void; done(): void; writable: boolean }) {
  const { t } = useShell();
  const agentId = text(row.id);
  const revisions = useQuery(useCallback(async (signal: AbortSignal) =>
    asRows(await adminJson({ action: "listAgentRevisions", agentId }, signal)), [agentId]));
  const [restore, setRestore] = useState("");
  return <SettingsCard title={t("角色版本", "Role revisions")}>
    <LoadRows result={revisions} />
    <RowTable title={t("角色版本", "Role revisions")} rows={(revisions.value ?? []).map(revision => ({ ...revision, id: revision.id, revision: revision.version || revision.revision || revision.id }))}
      columns={[["revision", t("版本", "Revision")], ["createdAt", t("时间", "Created")]]} actions={revision => writable &&
        <Button onClick={() => setRestore(text(revision.id))}>{t("恢复", "Restore")}</Button>} />
    {restore && <Confirm title={t("恢复角色版本", "Restore role revision")} message={restore} close={() => setRestore("")}
      submit={async () => { await adminJson({ action: "restoreAgentRevision", agentId, revisionId: restore }); done(); }} />}
    <Button onClick={close}>{t("关闭", "Close")}</Button>
  </SettingsCard>;
}
