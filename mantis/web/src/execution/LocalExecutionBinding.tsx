// SPDX-License-Identifier: GPL-3.0-only
import { useCallback, useState } from "react";
import type { FormEvent } from "react";
import { invoke } from "@tauri-apps/api/core";
import { Alert, Button, Dialog, DialogActions, DialogContent, DialogTitle, MenuItem, Stack, TextField } from "@mui/material";
import { LoadFeedback } from "../Shell";
import { newRequestID } from "../taskPresentation";
import { executionApi } from "./api";
import { adminJson } from "./admin/sdk";
import { errorText, useQuery } from "./query";
import { workflowId, workflows } from "./workflow-api";

const listProjects = (signal: AbortSignal) => executionApi.projects.list({ signal });
const getSession = (signal: AbortSignal) => executionApi.session({ signal });

export function LocalExecutionBinding({ hubProject, sessionId, close, bound }: {
  hubProject: string;
  sessionId: number;
  close(): void;
  bound(project: string): void;
}) {
  const projects = useQuery(listProjects);
  const session = useQuery(getSession);
  const [selected, setSelected] = useState(hubProject);
  const [workflow, setWorkflow] = useState("");
  const [createProject, setCreateProject] = useState(false);
  const [name, setName] = useState(hubProject);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const [request, setRequest] = useState<{ project: string; workflow: string; id: string }>();
  const [draft, setDraft] = useState<{ project: string; id: string }>();
  const owned = projects.value?.filter(project => project.ownerId === session.value?.user?.id) ?? [];
  const validProject = owned.find(project => project.id === selected);
  const flows = useQuery(useCallback((signal: AbortSignal) => validProject
    ? workflows.list(selected, { signal }) : Promise.resolve([]), [selected, Boolean(validProject)]));
  const available = flows.value?.filter(flow => flow.status !== "draft" && flow.status !== "archived") ?? [];
  const canCreate = Boolean(projects.value && session.value?.user && !session.value.user.isGuest &&
    !projects.value.some(project => project.id === hubProject));

  async function submit(event: FormEvent) {
    event.preventDefault();
    setError("");
    setPending(true);
    try {
      if (createProject) {
        const project = await executionApi.saveProject({ id: hubProject, key: hubProject, name: name.trim(), ownerId: session.value?.user?.id }, true);
        setSelected(project.id);
        setWorkflow("");
        projects.refresh();
        setCreateProject(false);
      } else {
        const id = request?.project === selected && request.workflow === workflow ? request.id : newRequestID("desktop");
        setRequest({ project: selected, workflow, id });
        await invoke("bind_local_execution", { binding: { hubProject, platformProject: selected, workflowId: workflow, requestId: id, sessionId } });
        bound(selected);
      }
    } catch (err) {
      setError(errorText(err) ?? "本机派发配置失败");
    } finally {
      setPending(false);
    }
  }

  async function addCodexWorkflow() {
    const id = draft?.project === selected ? draft.id : workflowId("local-codex");
    setDraft({ project: selected, id });
    setError("");
    setPending(true);
    try {
      const [sandboxId, agentId] = [id + "-native", id + "-agent"];
      await adminJson({
        action: "saveCatalog",
        kind: "sandboxes",
        input: { id: sandboxId, name: "本机原生沙箱", projectId: selected, driver: "native" },
      });
      await adminJson({
        action: "saveCatalog",
        kind: "agents",
        input: {
          id: agentId, name: "本机 Codex", projectId: selected, executorId: "codex",
          prompt: "执行当前派发的 Hub 任务。在项目工作区完成所需更改并验证结果。汇报实际变更和验证结果。",
        },
      });
      await workflows.save({
        id, name: "本机 Codex 与人工审批", status: "draft", projectId: selected, sandboxProfileId: sandboxId,
        nodes: [
          { id: "work", name: "Codex 执行", type: "agent", agentId, executorId: "codex", maxAttempts: 1 },
          { id: "review", name: "人工审批", type: "approval", maxAttempts: 1 },
        ],
        edges: [{ id: "approval", source: "work", target: "review", when: "success" }],
      });
      await workflows.publish(id);
      setDraft(undefined);
      setWorkflow(id);
      flows.refresh();
    } catch (err) {
      setError(errorText(err) ?? "创建本机工作流失败");
    } finally {
      setPending(false);
    }
  }

  return <Dialog open onClose={() => { if (!pending) close(); }} aria-labelledby="local-binding-title" fullWidth maxWidth="sm">
    <Stack component="form" onSubmit={submit}>
      <DialogTitle id="local-binding-title">配置本机派发</DialogTitle>
      <DialogContent>
        <Stack spacing={1.5} sx={{ pt: 1 }}>
          <LoadFeedback loading={projects.loading || session.loading} error={errorText(projects.error || session.error)} />
          {error && <Alert severity="error">{error}</Alert>}
          {createProject ? <TextField label="本机执行项目名称" value={name} required disabled={pending}
            onChange={event => setName(event.target.value)} /> : <>
            <Alert severity="info">绑定后，本机 Runner 可以为该执行项目领取 Hub 任务。</Alert>
            <TextField select label="本机执行项目" value={validProject ? selected : ""} disabled={pending}
              onChange={event => { setSelected(event.target.value); setWorkflow(""); }}>
              <MenuItem value="" disabled>选择你负责的项目</MenuItem>
              {owned.map(project => <MenuItem key={project.id} value={project.id}>{project.name}</MenuItem>)}
            </TextField>
            {validProject && <TextField select label="派发工作流" value={available.some(flow => flow.id === workflow) ? workflow : ""}
              disabled={pending || flows.loading} onChange={event => setWorkflow(event.target.value)}>
              <MenuItem value="" disabled>选择工作流</MenuItem>
              {available.map(flow => <MenuItem key={flow.id} value={flow.id}>{flow.name}</MenuItem>)}
            </TextField>}
            <LoadFeedback loading={!!validProject && flows.loading} error={errorText(flows.error)} />
            {validProject && <Button sx={{ alignSelf: "start" }} disabled={pending}
              onClick={() => void addCodexWorkflow()}>创建本机 Codex 工作流</Button>}
            {canCreate && <Button sx={{ alignSelf: "start" }} disabled={pending} onClick={() => setCreateProject(true)}>创建同名执行项目</Button>}
          </>}
        </Stack>
      </DialogContent>
      <DialogActions>
        <Button disabled={pending} onClick={() => createProject ? setCreateProject(false) : close()}>取消</Button>
        <Button type="submit" disabled={pending || (createProject ? !name.trim() : !validProject || !available.some(flow => flow.id === workflow))}>
          {createProject ? "创建项目" : "保存绑定"}
        </Button>
      </DialogActions>
    </Stack>
  </Dialog>;
}
