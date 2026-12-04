import { useEffect, useMemo, useState } from "react";
import { Alert, Box, Button, Card, CardContent, Chip, Dialog, DialogActions, DialogContent, DialogTitle, MenuItem, Stack, TextField, Typography } from "@mui/material";
import type { HubApi, HubDocument, HubDocumentScope, HubEffectiveRules, HubPlan, HubRuleSyncOverview, HubRuleTarget, HubTask } from "@mantis/sdk";
import { RuleManagementPanel, ruleManagementLabel } from "./RuleManagementPanel";

const syncStates = {
  current: { label: "已同步", color: "success" },
  out_of_date: { label: "规则已过期", color: "warning" },
  unavailable: { label: "无法核对", color: "default" },
} as const;

export function RulesPanel({ api, project, owner, ruleEvent }: { api: HubApi; project: string; owner: boolean; ruleEvent?: number }) {
  const [target, setTarget] = useState<HubRuleTarget>("codex");
  const [rules, setRules] = useState<HubEffectiveRules>();
  const [error, setError] = useState("");
  const [statuses, setStatuses] = useState<HubRuleSyncOverview[]>();
  const [statusError, setStatusError] = useState("");
  const [manage, setManage] = useState(false);
  useEffect(() => {
    const controller = new AbortController();
    const { signal } = controller;
    let timer: number | undefined;
    async function refresh() {
      await Promise.all([
        api.projectRules(project, target, { signal }).then((result) => {
          if (!signal.aborted) { setRules(result); setError(""); }
        }).catch((err: unknown) => {
          if (!signal.aborted) { setRules(undefined); setError(message(err)); }
        }),
        api.projectRuleSyncStatuses(project, { signal }).then((result) => {
          if (!signal.aborted) { setStatuses(result); setStatusError(""); }
        }).catch((err: unknown) => {
          if (!signal.aborted) { setStatuses(undefined); setStatusError(message(err)); }
        }),
      ]);
      if (!signal.aborted) timer = window.setTimeout(refresh, 10_000);
    }
    void refresh();
    return () => { controller.abort(); window.clearTimeout(timer); };
  }, [api, project, ruleEvent, target]);
  const workspaces = statuses?.filter(({ receipt }) => receipt.target === target);
  const staleCount = workspaces?.filter(({ state }) => state === "out_of_date").length ?? 0;

  return (
    <Stack spacing={1.5}>
      <Stack direction="row" spacing={1.5} sx={{ alignItems: "center" }}>
        <TextField select label="规则目标" size="small" value={target} onChange={(event) => {
          setRules(undefined);
          setError("");
          setTarget(event.target.value as HubRuleTarget);
        }}>
          <MenuItem value="codex">Codex</MenuItem>
          <MenuItem value="claude">Claude Code</MenuItem>
          <MenuItem value="cursor">Cursor</MenuItem>
        </TextField>
        {rules && <Typography variant="body2">{rules.filename}</Typography>}
        <Button size="small" onClick={() => setManage(true)} sx={{ ml: "auto" }}>{ruleManagementLabel}</Button>
      </Stack>
      {error && <Alert severity="error">{error}</Alert>}
      {staleCount > 0 && <Alert severity="warning">{staleCount} 个工作区的规则已过期。请在对应工作区运行 <code>mantis-hub rules-sync -project {project} -target {target}</code>。</Alert>}
      <Stack spacing={1} component="section" aria-label="工作区规则同步">
        {statusError && <Alert severity="error">无法读取工作区规则同步状态。{statusError}</Alert>}
        {workspaces?.length === 0 && <Typography color="text.secondary">此客户端暂无工作区同步回执。</Typography>}
        {workspaces?.map(({ receipt, state }) => (
          <Card variant="outlined" key={JSON.stringify([receipt.principal, receipt.machine, receipt.workspace_id, receipt.repository_id])}>
            <CardContent>
              <Stack direction={{ xs: "column", sm: "row" }} spacing={1} sx={{ alignItems: { sm: "center" }, justifyContent: "space-between" }}>
                <Box>
                  <Typography variant="subtitle2">{receipt.machine}</Typography>
                  <Typography variant="caption" color="text.secondary" sx={{ overflowWrap: "anywhere" }}>
                    {receipt.principal} · {receipt.workspace_id.slice(0, 12)} · {new Date(receipt.synced_at).toLocaleString()}
                    {receipt.repository_id && <> · {receipt.repository_id}</>}
                    {receipt.claude_mode && <> · {receipt.claude_mode}</>}
                  </Typography>
                </Box>
                <Chip label={syncStates[state].label} color={syncStates[state].color} size="small" />
              </Stack>
            </CardContent>
          </Card>
        ))}
      </Stack>
      {rules && !rules.blocks?.length && rules.rules.length === 0 && <Typography color="text.secondary">本项目尚未绑定规则。</Typography>}
      {rules?.blocks?.length ? (
        <Card variant="outlined">
          <CardContent>
            <Typography variant="subtitle2">生效规则</Typography>
            <Typography variant="body2" sx={{ whiteSpace: "pre-wrap", overflowWrap: "anywhere", my: 0.5 }}>{rules.content}</Typography>
            {rules.blocks.map((block) => (
              <Typography key={block.logical_path} variant="caption" color="text.secondary" sx={{ display: "block" }}>
                {block.logical_path} · {block.sources.map((source) => source.rule_set ? `${source.rule_set}@${source.release} / v${source.version}` : `项目覆盖 v${source.version}`).join(" · ")}
              </Typography>
            ))}
          </CardContent>
        </Card>
      ) : rules?.rules.map((rule) => (
        <Card variant="outlined" key={rule.slug}>
          <CardContent>
            <Typography variant="subtitle2">{rule.slug} · v{rule.version}</Typography>
            <Typography variant="body2" sx={{ whiteSpace: "pre-wrap", overflowWrap: "anywhere", mt: 0.5 }}>{rule.body}</Typography>
          </CardContent>
        </Card>
      ))}
      {manage && <RuleManagementPanel api={api} project={project} owner={owner} ruleEvent={ruleEvent} close={() => setManage(false)} />}
    </Stack>
  );
}

export function DocumentsPanel({ api, project, plans, tasks, initialTask }: {
  api: HubApi;
  project: string;
  plans: HubPlan[];
  tasks: HubTask[];
  initialTask?: string;
}) {
  const [selection, selectScope] = useState(initialTask ? `task:${initialTask}` : "project");
  const [docs, setDocs] = useState<HubDocument[]>();
  const [selected, setSelected] = useState<HubDocument>();
  const [error, setError] = useState("");
  const scope = useMemo<HubDocumentScope>(() => {
    if (selection.startsWith("plan:")) return { project, change: selection.slice(5) };
    if (selection.startsWith("task:")) return { project, task_id: selection.slice(5) };
    return { project };
  }, [project, selection]);
  useEffect(() => {
    const controller = new AbortController();
    setDocs(undefined);
    setSelected(undefined);
    setError("");
    api.documents(scope, { signal: controller.signal })
      .then((result) => { if (!controller.signal.aborted) setDocs(result); })
      .catch((err: unknown) => { if (!controller.signal.aborted) setError(message(err)); });
    return () => controller.abort();
  }, [api, scope]);

  return (
    <Stack spacing={1.5}>
      {!initialTask && (
        <TextField select label="文档范围" size="small" value={selection} onChange={(event) => selectScope(event.target.value)} sx={{ maxWidth: 520 }}>
          <MenuItem value="project">项目文档</MenuItem>
          {plans.map((plan) => <MenuItem key={`plan:${plan.change}`} value={`plan:${plan.change}`}>计划 · {plan.change}</MenuItem>)}
          {tasks.map((task) => <MenuItem key={`task:${task.id}`} value={`task:${task.id}`}>任务 · {task.change} · {task.title}</MenuItem>)}
        </TextField>
      )}
      {error && <Alert severity="error">{error}</Alert>}
      {docs?.length === 0 && <Typography color="text.secondary">此范围暂无文档。</Typography>}
      {docs?.map((doc) => (
        <Card variant="outlined" key={doc.name}>
          <CardContent>
            <Stack direction="row" spacing={1} sx={{ alignItems: "center", justifyContent: "space-between" }}>
              <Box sx={{ overflowWrap: "anywhere" }}>
                <Typography variant="subtitle2">{doc.name}</Typography>
                <Typography variant="caption" color="text.secondary">v{doc.version} · {doc.size.toLocaleString()} B</Typography>
              </Box>
              <Button size="small" aria-label={`查看 ${doc.name}`} onClick={() => setSelected(doc)}>查看</Button>
            </Stack>
          </CardContent>
        </Card>
      ))}
      {selected && <DocumentPreview api={api} latest={selected} close={() => setSelected(undefined)} />}
    </Stack>
  );
}

function DocumentPreview({ api, latest, close }: { api: HubApi; latest: HubDocument; close(): void }) {
  const [version, setVersion] = useState(latest.version);
  const [loaded, setLoaded] = useState<(HubDocument & { content: string })>();
  const [error, setError] = useState("");
  useEffect(() => {
    const controller = new AbortController();
    setLoaded(undefined);
    setError("");
    api.document({ ...latest, version }, { signal: controller.signal })
      .then((doc) => { if (!controller.signal.aborted) setLoaded(doc); })
      .catch((err: unknown) => { if (!controller.signal.aborted) setError(message(err)); });
    return () => controller.abort();
  }, [api, latest, version]);
  function download() {
    if (!loaded || loaded.version !== version) return;
    const url = URL.createObjectURL(new Blob([documentBytes(loaded.content)], { type: "application/octet-stream" }));
    const link = document.createElement("a");
    link.href = url;
    link.download = loaded.name;
    link.click();
    window.setTimeout(() => URL.revokeObjectURL(url), 1000);
  }
  const current = loaded?.version === version ? loaded : undefined;
  const text = current && /^(text\/|application\/(json|xml)\b)/.test(current.media_type)
    ? new TextDecoder().decode(documentBytes(current.content)) : undefined;
  return (
    <Dialog open onClose={close} fullWidth maxWidth="sm" aria-labelledby="document-preview-name">
      <DialogTitle id="document-preview-name">{latest.name}</DialogTitle>
      <DialogContent dividers>
        <Stack spacing={1.5}>
          <TextField
            select label="文档版本" size="small" value={version} onChange={(event) => setVersion(Number(event.target.value))}
            sx={{ maxWidth: 160 }}
          >
            {Array.from({ length: latest.version }, (_, index) => latest.version - index).map((v) => <MenuItem value={v} key={v}>v{v}</MenuItem>)}
          </TextField>
          {error && <Alert severity="error">{error}</Alert>}
          {current && <Typography variant="caption" color="text.secondary">{current.media_type} · {current.size.toLocaleString()} B</Typography>}
          {text !== undefined && <Box component="pre" sx={{ m: 0, whiteSpace: "pre-wrap", overflowWrap: "anywhere" }}>{text}</Box>}
        </Stack>
      </DialogContent>
      <DialogActions>
        <Button onClick={close}>关闭</Button>
        <Button disabled={!current} onClick={download}>下载此版本</Button>
      </DialogActions>
    </Dialog>
  );
}

function documentBytes(content: string): Uint8Array<ArrayBuffer> {
  return Uint8Array.from(atob(content), (item) => item.charCodeAt(0));
}

function message(err: unknown) {
  return err instanceof Error ? err.message : "读取失败。";
}
