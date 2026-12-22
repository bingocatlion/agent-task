// SPDX-License-Identifier: GPL-3.0-only
import { useCallback, useEffect, useMemo, useState } from "react";
import { Alert, Button, MenuItem, Paper, Stack, TextField, Typography } from "@mui/material";
import type { hubWorkbench } from "./hubWorkbench";
import { LoadFeedback, useShell } from "./Shell";
import { dateTime } from "./taskPresentation";
import { useQuery } from "./execution/query";
import { parseTaskLink, readLinkedOriginal, visibleTaskLink } from "./taskLinks";
import type { LinkedTaskDetail, TaskLinkRef } from "./taskLinks";

type LinksApi = Pick<ReturnType<typeof hubWorkbench>, "taskLinkActivity" | "resolveTaskLink">;

export function TaskLinkActivity({ api, project, projects, scoped, hash, readTask, openTask }: {
  api: LinksApi;
  project: string;
  projects: readonly string[];
  scoped: boolean;
  hash: string;
  readTask(ref: TaskLinkRef, signal: AbortSignal): Promise<LinkedTaskDetail>;
  openTask(ref: TaskLinkRef, hash: string): void;
}) {
  const { t } = useShell();
  const audience = useMemo(() => new Set(projects), [projects]);
  const otherProjects = projects.filter(id => id !== project);
  const [selectedPeer, setSelectedPeer] = useState("");
  const defaultPeer = otherProjects.length === 1 ? otherProjects[0] : undefined;
  const peer = scoped ? (otherProjects.includes(selectedPeer) ? selectedPeer : defaultPeer) : undefined;
  const enabled = audience.has(project) && (!scoped || !!peer);
  const [page, setPage] = useState<{ peer?: string; after: string }>();
  const after = page?.peer === peer ? page?.after : undefined;
  const load = useCallback(async (signal: AbortSignal) => {
    if (enabled) return api.taskLinkActivity({ project, peerProject: peer, after, limit: 20 }, { signal });
  }, [api, project, peer, after, enabled]);
  const activity = useQuery(load);
  const anchor = useMemo(() => parseTaskLink(hash), [hash]);
  const resolve = useCallback(async (signal: AbortSignal) => {
    if (enabled && anchor?.project === project) {
      return readLinkedOriginal(anchor, peer, audience, signal,
        (ref, peerProject, signal) => api.resolveTaskLink(ref, peerProject, { signal }), readTask);
    }
  }, [api, anchor, project, peer, audience, readTask, enabled]);
  const original = useQuery(resolve);
  useEffect(() => {
    if (original.value && location.hash === hash) openTask(original.value, hash);
  }, [original.value, openTask, hash]);

  const rows = Array.isArray(activity.value?.items) ? activity.value.items.flatMap(entry => {
    const visible = visibleTaskLink(entry, project, peer);
    return visible && audience.has(visible.destination.project) ? [{ entry, ...visible }] : [];
  }) : [];
  const invalidPage = !!activity.value && rows.length !== activity.value.items?.length;
  const cursor = !invalidPage ? activity.value?.next_cursor : undefined;
  return <Paper variant="outlined" sx={{ p: 2, mb: 2 }}>
    <Stack spacing={2} component="section" aria-label={t("跨项目关联", "Cross-project links")}>
      <Typography variant="h6">{t("跨项目关联", "Cross-project links")}</Typography>
      {scoped && otherProjects.length > 1 && <TextField select size="small" value={peer ?? ""}
        label={t("关联项目", "Related project")}
        onChange={event => { setSelectedPeer(event.target.value); setPage(undefined); }}>
        <MenuItem value="">{t("选择项目", "Select a project")}</MenuItem>
        {otherProjects.map(id => <MenuItem key={id} value={id}>{id}</MenuItem>)}
      </TextField>}
      {anchor && (!enabled || anchor.project !== project || (!original.loading && !original.value)) &&
        <Alert severity="info">{t("无法访问此关联。", "This link is unavailable.")}</Alert>}
      {anchor && enabled && anchor.project === project && original.loading && <LoadFeedback loading />}
      {enabled && <>
        <LoadFeedback loading={activity.loading} retry={activity.refresh} error={activity.error || invalidPage ?
          t("跨项目关联暂不可用。", "Cross-project links are unavailable.") : undefined} />
        {!activity.loading && !activity.error && !invalidPage && rows.length === 0 &&
          <Typography color="text.secondary">{t("暂无可查看的关联。", "No visible links.")}</Typography>}
        {!invalidPage && rows.map(({ entry, destination, href, anchor: source }) => <Stack key={entry.link_id}
          direction="row" sx={{ gap: 2, alignItems: "center", flexWrap: "wrap" }}>
          <Button href={href} size="small" onClick={() => { if (location.hash === href) original.refresh(); }}>
            {source.task_id} → {destination.project}/{destination.task_id}
          </Button>
          <Typography variant="body2" color="text.secondary">{dateTime(entry.created_at)}</Typography>
        </Stack>)}
        <Stack direction="row" spacing={1}>
          <Button size="small" onClick={() => { setPage(undefined); activity.refresh(); }}>{t("刷新", "Refresh")}</Button>
          {cursor && <Button size="small" onClick={() => setPage({ peer, after: cursor })}>
            {t("下一页", "Next page")}
          </Button>}
        </Stack>
      </>}
    </Stack>
  </Paper>;
}
