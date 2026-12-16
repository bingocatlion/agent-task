// SPDX-License-Identifier: GPL-3.0-only
import { useCallback, useRef, useState } from "react";
import type { FormEvent } from "react";
import type { components, Issue, Project } from "@mantis/sdk";
import { Alert, Autocomplete, Button, Checkbox, Dialog, DialogActions, DialogContent, DialogTitle, FormControlLabel, MenuItem, Stack, TextField } from "@mui/material";
import { LoadFeedback, useShell } from "../Shell";
import { adminJson } from "./admin/sdk";
import { canWrite, executionApi } from "./api";
import type { Session } from "./api";
import { errorText, useQuery } from "./query";

type Repository = components["schemas"]["Repository"] & { id: string };
type Connector = components["schemas"]["MCPServerAsset"];
type CurrentProject = Project & { archivedAt?: string; restricted?: boolean };

function tapdConnector(servers: Connector[], id: string) {
  const projectServers = servers.filter(server => server.scope === "project" && server.projectId === id &&
    server.transport?.trim().toLowerCase() === "http" &&
    (server.marketId === "70" || [server.id, server.name, server.url, server.marketId].join(" ").toLowerCase().includes("tapd")));
  const selected = projectServers.find(server => server.id === "tapd-delivery") ?? projectServers.find(server => server.id === "tapd") ??
    projectServers.filter(server => [server.id, server.name, server.url].join(" ").toLowerCase().includes("tapd"))
      .sort((a, b) => (a.id ?? "").localeCompare(b.id ?? ""))[0];
  // The catalog returns masked headers. Actual credential resolution and
  // project authority are checked again by the server.
  return !!selected?.url?.trim() && Object.entries(selected.headers ?? {}).some(
    ([key, value]) => key.trim().toLowerCase() === "authorization" && value.trim() !== "",
  );
}

export function useTAPDConnector(session: Session, project?: CurrentProject) {
  const available = !!(project?.id && project.ownerId && !project.archivedAt && !project.restricted && canWrite(session, project) &&
    (session.executionMode !== "fixed-runner" || session.issueTAPDSyncEnabled === true));
  const id = available ? project?.id : undefined;
  const actor = available ? session.user?.id : undefined;
  const load = useCallback(async (signal: AbortSignal) => {
    if (!id || actor === undefined) return false;
    const servers = await adminJson<Connector[]>({ action: "listCatalog", kind: "mcp", projectId: id }, signal);
    return tapdConnector(servers, id);
  }, [id, actor]);
  return useQuery(load);
}

export function TAPDImport({ project, onClose, onSaved }: {
  project: Project; onClose(): void; onSaved(issue: Issue): void;
}) {
  const { t } = useShell();
  const [url, setUrl] = useState("");
  const [workflow, setWorkflow] = useState("");
  const [choices, setChoices] = useState<string[]>();
  const [overrideBranches, setOverrideBranches] = useState(false);
  const [branches, setBranches] = useState<Record<string, string>>({});
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const inFlight = useRef(false);
  const repositories = useQuery(useCallback((signal: AbortSignal) => executionApi.repositories({ signal }), []));
  const workflows = useQuery(useCallback((signal: AbortSignal) => executionApi.workflows.list({ signal }), []));
  const options = (repositories.value ?? []).filter((repo): repo is Repository => !!repo.id && repo.projectId === project.id);
  const active = (choices ?? [project.defaultRepositoryId]).flatMap(id => {
    const repository = options.find(repo => repo.id === id);
    return repository ? [repository] : [];
  });
  const flows = (workflows.value ?? []).filter(item => item.id && (item.generic || item.shared || item.projectId === project.id));
  const selectedWorkflow = flows.some(item => item.id === workflow) ? workflow : "";
  async function submit(event: FormEvent) {
    event.preventDefault();
    if (inFlight.current || !url.trim() || active.length === 0) return;
    inFlight.current = true;
    setPending(true);
    setError("");
    try {
      const issue = await executionApi.importTAPD({
        projectId: project.id, url: url.trim(), repositoryIds: active.map(repo => repo.id),
        ...(selectedWorkflow ? { workflowId: selectedWorkflow } : {}),
        ...(overrideBranches ? { repositoryBranches: Object.fromEntries(active.map(repo => [repo.id, (branches[repo.id] ?? "").trim()])) } : {}),
      });
      if (!issue.id || issue.projectId !== project.id) throw new Error(t("导入结果不属于当前项目。", "The imported requirement does not belong to this project."));
      onSaved(issue);
    } catch (error) {
      setError(errorText(error) ?? "");
    } finally {
      inFlight.current = false;
      setPending(false);
    }
  }
  return <Dialog open fullWidth onClose={pending ? undefined : onClose}>
    <Stack component="form" onSubmit={submit}>
      <DialogTitle>{t("导入 TAPD 工作项", "Import TAPD work item")}</DialogTitle>
      <DialogContent sx={{ display: "grid", gap: 2, pt: "12px !important" }}>
        {error && <Alert severity="error">{error}</Alert>}
        <TextField label={t("项目", "Project")} value={project.name} slotProps={{ input: { readOnly: true } }} />
        <TextField autoFocus required multiline minRows={2} disabled={pending} label={t("TAPD 链接或分享文本", "TAPD link or shared text")}
          value={url} onChange={e => setUrl(e.target.value)} />
        <LoadFeedback loading={repositories.loading} error={errorText(repositories.error)} retry={repositories.refresh} />
        <Autocomplete multiple options={options} value={active} disabled={pending} getOptionLabel={repo => repo.name}
          isOptionEqualToValue={(option, value) => option.id === value.id} onChange={(_, value) => setChoices(value.map(repo => repo.id))}
          renderInput={params => <TextField {...params} label={t("代码仓库", "Repositories")} />}
          noOptionsText={t("当前项目没有可选仓库", "This project has no repositories to select")} />
        <LoadFeedback loading={workflows.loading} error={errorText(workflows.error)} retry={workflows.refresh} />
        <TextField select label="LOOP" value={selectedWorkflow} disabled={pending} onChange={e => setWorkflow(e.target.value)}>
          <MenuItem value="">{t("项目默认 LOOP", "Project default LOOP")}</MenuItem>
          {flows.map(item => <MenuItem key={item.id} value={item.id}>{item.name}</MenuItem>)}
        </TextField>
        {active.length > 0 && <FormControlLabel control={<Checkbox checked={overrideBranches} disabled={pending}
          onChange={e => setOverrideBranches(e.target.checked)} />} label={t("指定各仓库的工作分支", "Set repository work branches")} />}
        {overrideBranches && active.map(repo => <TextField key={repo.id}
          label={t(`${repo.name} 工作分支`, `${repo.name} work branch`)} disabled={pending}
          helperText={t("留空将新建工作分支", "Leave blank to create a new work branch")}
          value={branches[repo.id] ?? ""} onChange={e => setBranches({ ...branches, [repo.id]: e.target.value })} />)}
      </DialogContent>
      <DialogActions>
        <Button disabled={pending} onClick={onClose}>{t("取消", "Cancel")}</Button>
        <Button type="submit" variant="contained" disabled={pending || !url.trim() || active.length === 0 || !!workflows.error}>{t("导入", "Import")}</Button>
      </DialogActions>
    </Stack>
  </Dialog>;
}
