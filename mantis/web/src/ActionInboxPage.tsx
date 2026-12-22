// SPDX-License-Identifier: GPL-3.0-only
import { useLayoutEffect, useRef } from "react";
import {
  Alert, Box, Button, Card, CardActionArea, CardContent, Chip, MenuItem,
  Stack, Tab, Tabs, TextField, Typography,
} from "@mui/material";
import type { HubTask } from "@mantis/sdk";
import type { ActionInboxItem, ActionInboxSnapshot, ActionInboxSource } from "./actionInbox";
import type { InboxController } from "./ActionInboxRuntime";
import { LoadFeedback, useShell } from "./Shell";
import { dateTime, taskTitle } from "./taskPresentation";

export type InboxFilter = "all" | ActionInboxItem["kind"];
export type InboxViewState = { filter: InboxFilter; scrollY: number; row?: string };
const kinds: Record<ActionInboxItem["kind"], [string, string]> = {
  agent_question: ["Agent 提问", "Agent questions"],
  hub_review: ["Hub 审核", "Hub reviews"],
  execution_approval: ["执行审批", "Execution approvals"],
  failed_run: ["失败运行", "Failed runs"],
};
const sources: Record<ActionInboxSource, [string, string]> = {
  questions: ["Agent 提问", "Agent questions"],
  reviews: ["Hub 审核", "Hub reviews"],
  execution: ["执行平台", "Execution"],
};

function sourceKind(kind: InboxFilter, source: ActionInboxSource) {
  return kind === "all" || source === "questions" && kind === "agent_question" ||
    source === "reviews" && kind === "hub_review" ||
    source === "execution" && (kind === "execution_approval" || kind === "failed_run");
}

export function ActionInboxPage({
  snapshot, controller, tasks, view, changeView, open, chooseProject, retryExecutionConnection,
}: {
  snapshot?: ActionInboxSnapshot;
  controller?: InboxController;
  tasks: HubTask[];
  view: InboxViewState;
  changeView(view: InboxViewState): void;
  open(item: ActionInboxItem): void;
  chooseProject(id: string): void;
  retryExecutionConnection(): void;
}) {
  const { t } = useShell();
  const section = useRef<HTMLElement>(null);
  const title = useRef<HTMLHeadingElement>(null);
  const restored = useRef(false);
  const relevant = (Object.keys(sources) as ActionInboxSource[]).filter(source => sourceKind(view.filter, source));
  const items = snapshot?.items.filter(item => view.filter === "all" || view.filter === item.kind) ?? [];
  const loading = !snapshot || relevant.some(source => snapshot.sources[source].status === "loading");

  useLayoutEffect(() => {
    if (!snapshot || loading || restored.current || !view.row) return;
    restored.current = true;
    const buttons = section.current?.querySelectorAll<HTMLButtonElement>("button[data-inbox-key]");
    const focus = buttons && Array.from(buttons).find(button => button.dataset.inboxKey === view.row);
    (focus ?? title.current)?.focus({ preventScroll: true });
    window.scrollTo({ top: view.scrollY });
  }, [snapshot, loading, view.row, view.scrollY]);

  const refresh = (source?: ActionInboxSource) => { void controller?.refresh(source).catch(() => undefined); };
  const titleFor = (item: ActionInboxItem) => {
    if (item.kind === "hub_review") return item.review.title || item.review.task_id;
    if (item.kind !== "agent_question") return item.run.runId;
    const task = tasks.find(task => task.id === item.question.task_id);
    return task ? taskTitle(task) : item.question.task_id;
  };
  return <Stack component="section" ref={section} spacing={2} aria-labelledby="action-inbox-title" sx={{ minWidth: 0 }}>
    <Stack direction={{ xs: "column", sm: "row" }} spacing={1} sx={{ justifyContent: "space-between", alignItems: { sm: "center" } }}>
      <Box sx={{ minWidth: 0 }}>
        <Typography id="action-inbox-title" component="h1" tabIndex={-1} ref={title} variant="h4">{t("待处理", "Action inbox")}</Typography>
        {snapshot && <Typography color="text.secondary" variant="body2" role="status">
          {t(`已加载 ${snapshot.count.loaded} 项，总数暂不可用`, `${snapshot.count.loaded} loaded · total unavailable`)}
        </Typography>}
      </Box>
      <Button variant="outlined" onClick={() => refresh()} disabled={!controller || loading}
        sx={{ alignSelf: { xs: "flex-start", sm: "center" } }}>{t("刷新", "Refresh")}</Button>
    </Stack>
    <Box sx={{ borderBottom: 1, borderColor: "divider" }}>
      <Tabs value={view.filter} variant="scrollable" scrollButtons="auto" aria-label={t("事项筛选", "Filter items")}
        onChange={(_, filter: InboxFilter) => { restored.current = true; changeView({ filter, scrollY: 0 }); }}>
        <Tab value="all" label={t("全部", "All")} />
        {(Object.keys(kinds) as ActionInboxItem["kind"][]).map(kind => <Tab key={kind} value={kind} label={t(...kinds[kind])} />)}
      </Tabs>
    </Box>
    {snapshot?.sources.execution.projects && snapshot.sources.execution.projects.length > 1 &&
      <TextField select size="small" label={t("执行项目", "Execution project")}
        value={snapshot.scope?.execution?.projectId ?? ""} onChange={event => chooseProject(event.target.value)}
        sx={{ minWidth: { sm: 230 }, alignSelf: { sm: "flex-start" } }}>
        <MenuItem value="" disabled>{t("选择执行项目", "Select an execution project")}</MenuItem>
        {snapshot.sources.execution.projects.map(id => <MenuItem key={id} value={id}>{id}</MenuItem>)}
      </TextField>}
    {snapshot && relevant.map(source => {
      const state = snapshot.sources[source];
      const problem = ({
        expired: t("登录已失效，请重新连接相应平台。", "The session expired. Reconnect to this platform."),
        denied: t("当前账号没有查看权限。", "Your account cannot view these items."),
        unmapped: t("当前 Hub 项目没有匹配的执行项目。", "No execution project is mapped to this Hub project."),
        selection_required: t("请选择执行项目。", "Select an execution project."),
        failed: t("读取失败。", "Could not load items."),
        disabled: source === "execution" ? t("没有可用的执行登录。", "No execution session is available.") : undefined,
      } as Partial<Record<typeof state.status, string>>)[state.status];
      return problem && <Alert key={source} severity={state.status === "denied" || state.status === "failed" ? "warning" : "info"} action={
        <Button color="inherit" size="small" onClick={() => {
          if (source === "execution") retryExecutionConnection();
          refresh(source);
        }}>{t("重试", "Retry")}</Button>
      }>{t(...sources[source])} · {problem}</Alert>;
    })}
    {loading && <LoadFeedback loading />}
    {!loading && !items.length && <Typography color="text.secondary">{t("当前筛选没有已加载的事项。", "There are no loaded items for this filter.")}</Typography>}
    <Stack spacing={1} component="ul" sx={{ m: 0, p: 0, listStyle: "none" }}>
      {items.map(item => {
        const routeInfo = item.kind === "agent_question" ? [
          t(`尝试 ${item.question.attempt}`, `Attempt ${item.question.attempt}`), dateTime(item.question.created_at),
        ] : item.kind === "hub_review" ? [
          t(`提交修订 ${item.review.submission_revision}`, `Submission revision ${item.review.submission_revision}`),
        ] : [item.run.nodeId, item.run.summary, dateTime(item.run.updatedAt)].filter(Boolean);
        return <Card key={item.key} variant="outlined" component="li">
          <CardActionArea data-inbox-key={item.key} onClick={() => {
            changeView({ filter: view.filter, scrollY: window.scrollY, row: item.key });
            open(item);
          }}>
            <CardContent sx={{ py: 1.5, "&:last-child": { pb: 1.5 } }}>
              <Stack spacing={0.5}>
                <Stack direction="row" useFlexGap spacing={1} sx={{ flexWrap: "wrap", alignItems: "center" }}>
                  <Chip size="small" variant="outlined" label={t(...kinds[item.kind])} />
                  <Typography component="span" variant="subtitle2" sx={{ overflowWrap: "anywhere" }}>{titleFor(item)}</Typography>
                </Stack>
                <Typography variant="body2" color="text.secondary" sx={{ overflowWrap: "anywhere" }}>{routeInfo.join(" · ")}</Typography>
              </Stack>
            </CardContent>
          </CardActionArea>
        </Card>;
      })}
    </Stack>
    {snapshot && <Stack direction="row" spacing={1} useFlexGap sx={{ flexWrap: "wrap" }}>
      {relevant.flatMap(source => snapshot.sources[source].hasMore ? [
        <Button key={source} variant="outlined" disabled={snapshot.sources[source].status === "loading"}
          onClick={() => { void controller?.loadMore(source).catch(() => undefined); }}>
          {t(`加载更多 · ${sources[source][0]}`, `Load more · ${sources[source][1]}`)}
        </Button>,
      ] : [])}
    </Stack>}
  </Stack>;
}
