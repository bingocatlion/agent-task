// SPDX-License-Identifier: GPL-3.0-only
import { lazy, Suspense, useCallback, useEffect } from "react";
import { Alert, Button, MenuItem, Stack, TextField } from "@mui/material";
import type { HubApi, HubProjectDispatch } from "@mantis/sdk";
import type { InboxRunFocus } from "./actionInboxNavigation";
import { LoadFeedback, useShell } from "./Shell";
import { readPortalConfig } from "./portal";
import { baseAddress, useRoute, workbenchHref } from "./execution/navigation";
import { errorText, useQuery } from "./execution/query";
import { useExecutionScope } from "./execution/scope";

const ExecutionWorkspace = lazy(() => import("./execution/ExecutionWorkspace")
  .then(module => ({ default: module.ExecutionWorkspace })));

export function PortalExecution({ api, project, runs, showBoard, openTask, sharedSession, inboxFocus }: {
  api: HubApi;
  project: string;
  runs: HubProjectDispatch[];
  sharedSession?: boolean;
  inboxFocus?: InboxRunFocus;
  showBoard(): void;
  openTask(id: string): void;
}) {
  const { t } = useShell();
  const route = useRoute();
  const config = useQuery(readPortalConfig);
  const mappings = useQuery(useCallback((signal: AbortSignal) => api.executionProjects(project, { signal }), [api, project]), 5000);
  const site = baseAddress(config.value?.execution_site ?? "");
  const { projects, linkedRun, selected, runHref, receiptLoading } = useExecutionScope(api, route, project, site, mappings.value, runs);
  const defaultProject = projects.length === 1 ? projects[0] : "";

  useEffect(() => {
    if (site && !route.id && !route.project && defaultProject) {
      // Refine the entry route in place. Back still returns to the Hub view.
      history.replaceState(history.state, "", workbenchHref(project, defaultProject, "runs", "", "", site));
      window.dispatchEvent(new HashChangeEvent("hashchange"));
    }
  }, [site, route.id, route.project, defaultProject, project]);

  if (config.loading || config.error) {
    return <LoadFeedback loading={config.loading} error={errorText(config.error)} retry={config.refresh} />;
  }
  if (!site) return <Alert severity="error">{t("执行实例地址无效。", "The execution site address is invalid.")}</Alert>;
  if (mappings.loading || mappings.error) {
    return <LoadFeedback loading={mappings.loading} error={errorText(mappings.error)} retry={mappings.refresh} />;
  }
  return <Stack spacing={2.5}>
    {projects.length > 1 && <TextField select size="small" label={t("执行项目", "Execution project")} value={projects.includes(selected) ? selected : ""}
      sx={{ minWidth: 180, alignSelf: "flex-start" }} onChange={event => {
        location.hash = workbenchHref(project, event.target.value, "runs", "", "", site);
      }}>
      <MenuItem value="" disabled>{t("选择执行项目", "Select an execution project")}</MenuItem>
      {projects.map(id => <MenuItem key={id} value={id}>{id}</MenuItem>)}
    </TextField>}
    {receiptLoading && <LoadFeedback loading />}
    {!selected && !receiptLoading && <Alert severity="info" action={defaultProject && <Button color="inherit" onClick={() => {
      location.hash = workbenchHref(project, defaultProject, "runs", "", "", site);
    }}>{t("打开当前实例的运行", "Open runs on this site")}</Button>}>
      {route.id ? t("此链接不属于当前 Hub 项目或执行实例。", "This link belongs to a different Hub project or execution site.") :
        projects.length ? t("请选择当前 Hub 项目的执行目标。", "Select the execution target for this Hub project.") :
          t("当前 Hub 项目没有绑定本门户的执行实例。", "This Hub project has no binding to the portal execution site.")}
    </Alert>}
    {selected && <Suspense fallback={<LoadFeedback loading />}>
      <ExecutionWorkspace key={selected} embeddedProject={selected} showTaskBoard={showBoard} sharedSession={sharedSession}
        runHref={runHref} inboxFocus={inboxFocus} backToTask={linkedRun ? () => openTask(linkedRun.task_id) : undefined} />
    </Suspense>}
  </Stack>;
}
