import { useEffect, useMemo, useState } from "react";
import { Alert, Box, Button, Card, CardContent, Dialog, DialogActions, DialogContent, DialogTitle, MenuItem, Stack, TextField, Typography } from "@mui/material";
import type { HubApi, HubDocument, HubDocumentScope, HubEffectiveRules, HubPlan, HubRuleTarget, HubTask } from "@mantis/sdk";

export function RulesPanel({ api, project }: { api: HubApi; project: string }) {
  const [target, setTarget] = useState<HubRuleTarget>("codex");
  const [rules, setRules] = useState<HubEffectiveRules>();
  const [error, setError] = useState("");
  useEffect(() => {
    const controller = new AbortController();
    setRules(undefined);
    setError("");
    api.projectRules(project, target, { signal: controller.signal })
      .then((result) => { if (!controller.signal.aborted) setRules(result); })
      .catch((err: unknown) => { if (!controller.signal.aborted) setError(message(err)); });
    return () => controller.abort();
  }, [api, project, target]);

  return (
    <Stack spacing={1.5}>
      <Stack direction="row" spacing={1.5} sx={{ alignItems: "center" }}>
        <TextField select label="规则目标" size="small" value={target} onChange={(event) => setTarget(event.target.value as HubRuleTarget)}>
          <MenuItem value="codex">Codex</MenuItem>
          <MenuItem value="claude">Claude Code</MenuItem>
          <MenuItem value="cursor">Cursor</MenuItem>
        </TextField>
        {rules && <Typography variant="body2">{rules.filename}</Typography>}
      </Stack>
      {error && <Alert severity="error">{error}</Alert>}
      {rules?.rules.length === 0 && <Typography color="text.secondary">本项目尚未绑定规则。</Typography>}
      {rules?.rules.map((rule) => (
        <Card variant="outlined" key={rule.slug}>
          <CardContent>
            <Typography variant="subtitle2">{rule.slug} · v{rule.version}</Typography>
            <Typography variant="body2" sx={{ whiteSpace: "pre-wrap", overflowWrap: "anywhere", mt: 0.5 }}>{rule.body}</Typography>
          </CardContent>
        </Card>
      ))}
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
