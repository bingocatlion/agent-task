// SPDX-License-Identifier: GPL-3.0-only
import { useEffect, useState } from "react";
import { Alert, Box, Button, Checkbox, Dialog, DialogActions, DialogContent, DialogTitle, FormControlLabel, List, ListItemButton, ListItemText, MenuItem, Stack, Tab, Tabs, TextField, Typography } from "@mui/material";
import type { HubApi, HubRuleFile, HubRuleManagement, HubRuleRepository, HubRuleSetDetails, HubRuleSetSelection } from "@mantis/sdk";
import { errorMessage, parseRuleRelease, RuleBlockForm, ruleVariableObject } from "./RuleBlockForm";
import { RuleProjectSettings, useRuleEditRequestIDs } from "./RuleProjectSettings";

const title = "规则库与项目配置";

export const ruleManagementLabel = title;

export function RuleManagementPanel({ api, project, owner, ruleEvent, close }: {
  api: HubApi; project: string; owner: boolean; ruleEvent?: number; close(): void;
}) {
  const [repo, setRepo] = useState("");
  const [repositories, setRepositories] = useState<HubRuleRepository[]>([]);
  const [management, setManagement] = useState<HubRuleManagement>();
  const [loadedRepo, setLoadedRepo] = useState<string>();
  const [tab, setTab] = useState<"library" | "settings">("library");
  const [selection, select] = useState("");
  const [newSet, setNewSet] = useState(false);
  const [refresh, setRefresh] = useState(0);
  const [error, setError] = useState("");
  const reload = () => setRefresh((value) => value + 1);

  useEffect(() => {
    const controller = new AbortController();
    void api.ruleRepositories(project, { signal: controller.signal }).then((list) => {
      if (!controller.signal.aborted) setRepositories(list);
    }).catch((err: unknown) => { if (!controller.signal.aborted) setError(errorMessage(err)); });
    return () => controller.abort();
  }, [api, project]);
  useEffect(() => {
    const controller = new AbortController();
    void api.ruleManagement(project, repo, { signal: controller.signal }).then((data) => {
      if (!controller.signal.aborted) { setManagement(data); setLoadedRepo(repo); setError(""); }
    }).catch((err: unknown) => {
      if (!controller.signal.aborted) { setManagement(undefined); setError(errorMessage(err)); }
    });
    return () => controller.abort();
  }, [api, project, repo, ruleEvent, refresh]);

  const active = loadedRepo === repo ? management : undefined;
  const published = new Map(active?.published_rule_sets.map((item) => [item.rule_set, item]));
  const editable = new Map(active?.editable_rule_sets.map((item) => [item.rule_set, item]));
  const sets = [...new Map([...published, ...editable]).values()].sort((a, b) => a.name.localeCompare(b.name));
  const chosen = selection ? sets.find(({ rule_set }) => rule_set === selection) : sets[0];
  const canConfigure = !!active && (owner || active.can_edit_overrides);

  return (
    <Dialog open fullWidth maxWidth="lg" onClose={close} aria-labelledby="rule-management-title">
      <DialogTitle id="rule-management-title">{title}</DialogTitle>
      <DialogContent dividers>
        <Stack spacing={2}>
          {error && <Alert severity="error" action={<Button onClick={reload}>重试</Button>}>{error}</Alert>}
          {repositories.length > 0 && <TextField select label="规则作用域" value={repo} size="small" onChange={(event) => setRepo(event.target.value)} sx={{ maxWidth: 520 }}>
            <MenuItem value="">整个项目</MenuItem>
            {repositories.map((item) => <MenuItem key={item.id} value={item.id}>{item.remote}</MenuItem>)}
          </TextField>}
          {active && <>
            {canConfigure && <Tabs aria-label="规则管理视图" value={tab} onChange={(_event, next: typeof tab) => setTab(next)}>
              <Tab value="library" label="规则集" id="rule-library-tab" aria-controls="rule-library-content" />
              <Tab value="settings" label="项目配置" id="rule-settings-tab" aria-controls="rule-settings-content" />
            </Tabs>}
            {canConfigure && tab === "settings" ? (
              <Box role="tabpanel" id="rule-settings-content" aria-labelledby="rule-settings-tab">
                <RuleProjectSettings key={repo} api={api} project={project} repository={repo} management={active} owner={owner} reload={reload} />
              </Box>
            ) : (
              <Stack spacing={2} id="rule-library-content" role={canConfigure ? "tabpanel" : undefined} aria-labelledby={canConfigure ? "rule-library-tab" : undefined}>
                <Stack direction={{ xs: "column", sm: "row" }} spacing={1} sx={{ alignItems: { sm: "center" } }}>
                  {sets.length ? <TextField select label="规则集" value={chosen?.rule_set ?? ""} size="small" sx={{ flex: 1 }} onChange={(event) => select(event.target.value)}>
                    {!chosen && <MenuItem value="" disabled>请选择规则集</MenuItem>}
                    {sets.map((item) => <MenuItem key={item.rule_set} value={item.rule_set}>{item.name}</MenuItem>)}
                  </TextField> : <Typography color="text.secondary">暂无可查看的规则集。</Typography>}
                  {owner && <Button variant="outlined" onClick={() => setNewSet(true)}>新建规则集</Button>}
                </Stack>
                {chosen && <RuleLibrary key={`${repo}:${chosen.rule_set}:${editable.has(chosen.rule_set)}`} api={api} project={project} repository={repo}
                  selection={chosen} published={published.get(chosen.rule_set)} canEdit={editable.has(chosen.rule_set)} owner={owner}
                  refresh={ruleEvent} onPublished={reload} />}
              </Stack>
            )}
          </>}
        </Stack>
      </DialogContent>
      <DialogActions><Button onClick={close}>关闭</Button></DialogActions>
      {newSet && owner && <CreateRuleSet api={api} close={() => setNewSet(false)} created={(slug) => { select(slug); reload(); }} />}
    </Dialog>
  );
}

function CreateRuleSet({ api, close, created }: { api: HubApi; close(): void; created(slug: string): void }) {
  const [slug, setSlug] = useState("");
  const [name, setName] = useState("");
  const [global, setGlobal] = useState(false);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const requestID = useRuleEditRequestIDs();
  return <Dialog open fullWidth maxWidth="sm" onClose={pending ? undefined : close} aria-labelledby="create-rule-set-title">
    <DialogTitle id="create-rule-set-title">新建规则集</DialogTitle>
    <DialogContent dividers>
      <Stack component="form" id="create-rule-set" spacing={2} onSubmit={async (event) => {
        event.preventDefault(); setPending(true); setError("");
        try {
          const input = { slug: slug.trim(), name: name.trim(), global };
          const result = await api.createRuleSet({ ...input, request_id: requestID("create", input) });
          created(result.slug); close();
        }
        catch (err) { setError(errorMessage(err)); } finally { setPending(false); }
      }}>
        {error && <Alert severity="error">{error}</Alert>}
        <TextField autoFocus required label="标识" value={slug} onChange={(event) => setSlug(event.target.value)} disabled={pending} />
        <TextField required label="规则集名称" value={name} onChange={(event) => setName(event.target.value)} disabled={pending} />
        <FormControlLabel label="作为所有项目的默认规则" control={<Checkbox checked={global} onChange={(event) => setGlobal(event.target.checked)} disabled={pending} />} />
      </Stack>
    </DialogContent>
    <DialogActions><Button onClick={close} disabled={pending}>取消</Button><Button type="submit" form="create-rule-set" variant="contained" disabled={pending}>创建</Button></DialogActions>
  </Dialog>;
}

function RuleLibrary({ api, project, repository, selection, published, canEdit, owner, refresh, onPublished }: {
  api: HubApi; project: string; repository: string; selection: HubRuleSetSelection; published?: HubRuleSetSelection;
  canEdit: boolean; owner: boolean; refresh?: number; onPublished(): void;
}) {
  const slug = selection.rule_set;
  const [mode, setMode] = useState(canEdit ? "draft" : "published");
  const [details, setDetails] = useState<HubRuleSetDetails>();
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");
  const [revision, setRevision] = useState(0);
  const [file, setFile] = useState("");
  const [editing, setEditing] = useState<HubRuleFile | "new">();
  const [publish, setPublish] = useState<HubRuleSetDetails>();
  const [compare, setCompare] = useState(false);
  const requestID = useRuleEditRequestIDs();
  const draftViewed = mode === "draft";
  const availableRelease = owner ? selection.release : published?.release ?? 0;
  useEffect(() => {
    const controller = new AbortController();
    if (!draftViewed && availableRelease === 0) return () => controller.abort();
    const coords = owner ? {} : { project, repository_id: repository || undefined };
    const query = draftViewed ? { ...coords, draft: true } : { ...coords, release: availableRelease };
    void api.ruleSetDetails(slug, query, { signal: controller.signal }).then((data) => {
      if (!controller.signal.aborted) { setDetails(data); setError(""); }
    }).catch((err: unknown) => {
      if (!controller.signal.aborted) { setDetails(undefined); setError(errorMessage(err)); }
    });
    return () => controller.abort();
  }, [api, project, repository, slug, draftViewed, availableRelease, owner, refresh, revision]);
  const active = details?.draft === draftViewed ? details : undefined;
  const selected = active?.files.find((item) => ruleFileID(item) === file);

  async function saveFile(block: Omit<HubRuleFile, "version">, expectedVersion: number) {
    const input = { ...block, rule_set: slug, expected_version: expectedVersion };
    const saved = await api.saveRuleFile({ ...input, request_id: requestID("draft", input) });
    setFile(ruleFileID(saved));
    setNotice(`草稿已保存 · v${saved.version}`);
    setRevision((value) => value + 1);
  }

  return <Stack spacing={1.5}>
    <Stack direction="row" spacing={1} sx={{ alignItems: "center", flexWrap: "wrap" }}>
      {canEdit && <TextField select label="查看规则" value={mode} size="small" onChange={(event) => { setFile(""); setMode(event.target.value); }}>
        <MenuItem value="draft">草稿</MenuItem><MenuItem value="published" disabled={availableRelease === 0}>最近发布版本</MenuItem>
      </TextField>}
      {availableRelease > 0 && <Typography variant="body2">当前可见发布版本 {availableRelease}</Typography>}
      {active?.draft && canEdit && <Button onClick={() => setEditing("new")}>新建规则文件</Button>}
      {active?.draft && owner && <Button variant="contained" disabled={!active.files.length || !active.draft_digest} onClick={() => setPublish(active)}>发布规则集</Button>}
      {availableRelease > 0 && (canEdit || availableRelease > 1) && <Button onClick={() => setCompare(true)}>对比版本</Button>}
    </Stack>
    {error && <Alert severity="error" action={<Button onClick={() => setRevision((value) => value + 1)}>重新读取</Button>}>{error}</Alert>}
    {notice && <Alert severity="success" onClose={() => setNotice("")}>{notice}</Alert>}
    {active?.files.length === 0 && <Typography color="text.secondary">此规则集暂无文件。</Typography>}
    {!!active?.files.length && <Box sx={{ display: "grid", gridTemplateColumns: { xs: "1fr", md: "minmax(220px, 1fr) minmax(0, 2fr)" }, gap: 2 }}>
      <RuleFileList files={active.files} selected={file} select={setFile} />
      {selected && <Stack spacing={1}>
        <Stack direction="row" sx={{ alignItems: "center", justifyContent: "space-between", gap: 1 }}>
          <Typography variant="subtitle2" sx={{ overflowWrap: "anywhere" }}>{selected.logical_path} · v{selected.version}</Typography>
          {active.draft && canEdit && <Button onClick={() => setEditing(selected)}>编辑规则文件</Button>}
        </Stack>
        <RuleText body={selected.body} />
      </Stack>}
    </Box>}
    {editing && canEdit && <RuleBlockForm source={editing === "new" ? undefined : editing} save={saveFile} close={() => setEditing(undefined)} />}
    {publish && owner && <PublishRuleSet api={api} draft={publish} close={() => setPublish(undefined)} published={(version) => {
      setNotice(`已发布版本 ${version}`); setRevision((value) => value + 1); onPublished();
    }} />}
    {compare && <RuleVersionCompare api={api} slug={slug} latest={availableRelease} canEdit={canEdit} owner={owner}
      project={project} repository={repository} close={() => setCompare(false)} />}
  </Stack>;
}

function ruleFileID(file: HubRuleFile): string {
  return JSON.stringify([file.logical_path, file.target, file.applies_to_labels ?? []]);
}

function RuleFileList({ files, selected, select }: { files: HubRuleFile[]; selected: string; select(id: string): void }) {
  return <List dense aria-label="规则文件树" sx={{ border: 1, borderColor: "divider", borderRadius: 1, maxHeight: 360, overflowY: "auto" }}>
    {files.map((file, index) => {
      const parts = file.logical_path.split("/");
      const previous = files[index - 1]?.logical_path.split("/") ?? [];
      const id = ruleFileID(file);
      return <Box component="li" key={id} sx={{ listStyle: "none" }}>
        {parts.slice(0, -1).map((part, depth) => previous.length > depth + 1 && parts.slice(0, depth + 1).every((item, itemIndex) => item === previous[itemIndex])
          ? null : <Typography key={depth} variant="caption" color="text.secondary" sx={{ display: "block", pl: Math.min(depth, 6) * 1.5 + 2, py: 0.5 }}>{part}/</Typography>)}
        <ListItemButton selected={id === selected} aria-label={file.logical_path + " · " + file.target + (file.applies_to_labels?.length ? ` · ${file.applies_to_labels.join(", ")}` : "")}
          onClick={() => select(id)} sx={{ pl: Math.min(parts.length - 1, 6) * 1.5 + 2 }}>
          <ListItemText primary={parts.at(-1)} secondary={[file.target, ...(file.applies_to_labels ?? [])].join(" · ")} />
        </ListItemButton>
      </Box>;
    })}
  </List>;
}

function RuleText({ body }: { body: string }) {
  return <Box component="pre" sx={{ m: 0, p: 1.5, border: 1, borderColor: "divider", borderRadius: 1, whiteSpace: "pre-wrap", overflowWrap: "anywhere", maxHeight: 460, overflow: "auto" }}>{body}</Box>;
}

function PublishRuleSet({ api, draft, close, published }: { api: HubApi; draft: HubRuleSetDetails; close(): void; published(release: number): void }) {
  const [notes, setNotes] = useState("");
  const [variables, setVariables] = useState("");
  const [requestID] = useState(() => crypto.randomUUID());
  const [error, setError] = useState("");
  const [pending, setPending] = useState(false);
  return <Dialog open fullWidth maxWidth="sm" onClose={pending ? undefined : close} aria-labelledby="publish-rule-set-title">
    <DialogTitle id="publish-rule-set-title">发布规则集</DialogTitle>
    <DialogContent dividers><Stack spacing={2}>
      {error && <Alert severity="error">{error}</Alert>}
      <Typography>{draft.name} 将发布为版本 {draft.release + 1}，包含 {draft.files.length} 个规则文件。</Typography>
      <TextField label="发布说明" multiline minRows={2} value={notes} onChange={(event) => setNotes(event.target.value)} disabled={pending} />
      <TextField label="默认模板变量" helperText="可输入 JSON 对象。留空沿用当前默认值。" multiline minRows={2} value={variables} onChange={(event) => setVariables(event.target.value)} disabled={pending} />
    </Stack></DialogContent>
    <DialogActions><Button onClick={close} disabled={pending}>取消</Button><Button disabled={pending || !draft.draft_digest} variant="contained" onClick={async () => {
      setPending(true); setError("");
      try {
        const result = await api.publishRuleSet({ rule_set: draft.rule_set, expected_release: draft.release,
          expected_draft_digest: draft.draft_digest!, request_id: requestID, notes, default_vars: variables.trim() ? ruleVariableObject(variables) : undefined });
        published(result.release); close();
      } catch (err) { setError(errorMessage(err)); } finally { setPending(false); }
    }}>确认发布</Button></DialogActions>
  </Dialog>;
}

function RuleVersionCompare({ api, slug, latest, canEdit, owner, project, repository, close }: {
  api: HubApi; slug: string; latest: number; canEdit: boolean; owner: boolean; project: string; repository: string; close(): void;
}) {
  const [before, setBefore] = useState(String(canEdit ? latest : latest - 1));
  const [after, setAfter] = useState(canEdit ? "draft" : String(latest));
  const [diff, setDiff] = useState<{ left: HubRuleSetDetails; right: HubRuleSetDetails }>();
  const [error, setError] = useState("");
  useEffect(() => {
    setDiff(undefined);
    const from = parseRuleRelease(before, latest);
    const to = after === "draft" ? undefined : parseRuleRelease(after, latest);
    if (from === undefined || (after !== "draft" && to === undefined)) return;
    const controller = new AbortController();
    const scope = owner ? {} : { project, repository_id: repository || undefined };
    void Promise.all([
      api.ruleSetDetails(slug, { ...scope, release: from }, { signal: controller.signal }),
      api.ruleSetDetails(slug, after === "draft" ? { ...scope, draft: true } : { ...scope, release: to }, { signal: controller.signal }),
    ]).then(([left, right]) => { if (!controller.signal.aborted) { setDiff({ left, right }); setError(""); } })
      .catch((err: unknown) => { if (!controller.signal.aborted) setError(errorMessage(err)); });
    return () => controller.abort();
  }, [api, slug, latest, before, after, owner, project, repository]);
  const leftFiles = new Map(diff?.left.files.map((file) => [ruleFileID(file), file]));
  const rightFiles = new Map(diff?.right.files.map((file) => [ruleFileID(file), file]));
  const changed = [...new Set([...leftFiles.keys(), ...rightFiles.keys()])].sort().filter((id) => leftFiles.get(id)?.version !== rightFiles.get(id)?.version);
  const beforeVars = JSON.stringify(diff?.left.default_vars ?? {}, null, 2);
  const afterVars = JSON.stringify(diff?.right.default_vars ?? {}, null, 2);
  const columns = { display: "grid", gridTemplateColumns: { xs: "minmax(0, 1fr)", md: "repeat(2, minmax(0, 1fr))" }, gap: 1 };
  return <Dialog open fullWidth maxWidth="lg" onClose={close} aria-labelledby="compare-rule-versions">
    <DialogTitle id="compare-rule-versions">对比规则版本</DialogTitle>
    <DialogContent dividers><Stack spacing={2}>
      <Box sx={columns}>
        <TextField label="左侧发布版本" type="number" value={before} onChange={(event) => { setError(""); setBefore(event.target.value); }} slotProps={{ htmlInput: { min: 1, max: latest, step: 1 } }} />
        <Stack spacing={1}>
          {canEdit && <FormControlLabel label="右侧使用草稿" control={<Checkbox checked={after === "draft"} onChange={(event) => { setError(""); setAfter(event.target.checked ? "draft" : String(latest)); }} />} />}
          {after !== "draft" && <TextField label="右侧发布版本" type="number" value={after} onChange={(event) => { setError(""); setAfter(event.target.value); }} slotProps={{ htmlInput: { min: 1, max: latest, step: 1 } }} />}
        </Stack>
      </Box>
      {error && <Alert severity="error">{error}</Alert>}
      {diff && changed.length === 0 && beforeVars === afterVars && <Typography>这两个版本的规则一致。</Typography>}
      {diff && beforeVars !== afterVars && <Stack spacing={1}><Typography variant="subtitle2">默认模板变量</Typography><Box sx={columns}><RuleText body={beforeVars} /><RuleText body={afterVars} /></Box></Stack>}
      {changed.map((id) => {
        const left = leftFiles.get(id), right = rightFiles.get(id);
        const file = right ?? left!;
        return <Stack key={id} spacing={1}><Typography variant="subtitle2">{file.logical_path} · {file.target}</Typography><Box sx={columns}>
          <RuleDifference file={left} missing="此版本尚无该文件" />
          <RuleDifference file={right} missing="此版本已移除该文件" />
        </Box></Stack>;
      })}
    </Stack></DialogContent>
    <DialogActions><Button onClick={close}>关闭</Button></DialogActions>
  </Dialog>;
}

function RuleDifference({ file, missing }: { file?: HubRuleFile; missing: string }) {
  if (!file) return <Typography color="text.secondary">{missing}</Typography>;
  return <Stack spacing={0.5}><Typography variant="caption" color="text.secondary">
    v{file.version} · {file.merge_mode} · {file.apply_mode ?? "默认"}{file.template ? " · 模板" : ""}
    {file.globs?.length ? ` · ${file.globs.join(", ")}` : ""}{file.description ? ` · ${file.description}` : ""}
    {file.applies_to_labels?.length ? ` · ${file.applies_to_labels.join(", ")}` : ""}
  </Typography><RuleText body={file.body} /></Stack>;
}
