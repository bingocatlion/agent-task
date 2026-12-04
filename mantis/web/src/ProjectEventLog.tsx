import { useEffect, useRef, useState } from "react";
import { Alert, Box, Button, MenuItem, Paper, Stack, TextField, Typography } from "@mui/material";
import type { HubAgent, HubApi, HubEvent, HubTask } from "@mantis/sdk";
import { dateTime, labels, message, taskTitle, timelineLabels } from "./taskPresentation";

const categories = [
  ["all", "全部操作"],
  ["review", "审核与回写"],
  ["task", "任务与依赖"],
  ["access", "权限与凭证"],
  ["dispatch", "执行派发"],
] as const;

function eventCategory(kind: string) {
  if (kind.startsWith("review_") || kind.startsWith("spec_sync")) return "review";
  if (kind === "dispatch_authority_revoked" || kind === "dispatch_target_denied" ||
      kind.startsWith("agent_") || kind.startsWith("registration_") || kind.endsWith(".permission")) return "access";
  if (kind.startsWith("dispatch_")) return "dispatch";
  return "task";
}

export function ProjectAudit({ api, project, eventHead, tasks, agents, onSelect }: {
  api: HubApi;
  project: string;
  eventHead?: number;
  tasks: HubTask[];
  agents: HubAgent[];
  onSelect(id: string): void;
}) {
  const cursor = useRef(0);
  const [records, setRecords] = useState<HubEvent[]>([]);
  const [error, setError] = useState("");
  useEffect(() => {
    const abort = new AbortController();
    async function pull() {
      try {
        for (;;) {
          const page = await api.projectAudit(project, cursor.current, { signal: abort.signal });
          if (abort.signal.aborted) return;
          cursor.current = page.next_cursor;
          if (page.items.length) setRecords((items) => [...items, ...page.items]);
          setError("");
          if (page.items.length < 200) return;
        }
      } catch (failure) {
        if (!abort.signal.aborted) setError(message(failure));
      }
    }
    void pull();
    return () => abort.abort();
  }, [api, project, eventHead]);
  return (
    <Stack spacing={1}>
      {error && <Alert severity="error">{error}</Alert>}
      <ProjectEventLog audit events={records} tasks={tasks} agents={agents} onSelect={onSelect} />
    </Stack>
  );
}

export function ProjectEventLog({ audit, events, tasks, agents, onSelect }: {
  audit: boolean;
  events: HubEvent[];
  tasks: HubTask[];
  agents: HubAgent[];
  onSelect(id: string): void;
}) {
  const [category, setCategory] = useState("all");
  const [limit, setLimit] = useState(50);
  const taskByID = new Map(tasks.map((task) => [task.id, task]));
  const agentByID = new Map(agents.map((agent) => [agent.agent_id, agent.name]));
  const available = events.filter((event) => category === "all" || eventCategory(event.kind) === category);
  return (
    <Stack spacing={1.25} component="section" aria-label={audit ? "项目审计" : "项目活动"}>
      <TextField select size="small" label="操作类别" value={category}
        onChange={(event) => { setCategory(event.target.value); setLimit(50); }} sx={{ alignSelf: "start", minWidth: 160 }}
      >
        {categories.map(([value, name]) => <MenuItem key={value} value={value}>{name}</MenuItem>)}
      </TextField>
      {!available.length && <Typography color="text.secondary">暂无符合条件的记录</Typography>}
      {available.slice(-limit).reverse().map((event) => {
        const task = event.task_id ? taskByID.get(event.task_id) : undefined;
        const actor = agentByID.get(event.actor) ?? (event.actor === "owner" ? "负责人" : event.actor === "system" ? "系统" : event.actor);
        return (
          <Paper key={event.cursor} component="article" variant="outlined" sx={{ p: 1.5 }}>
            <Stack direction={{ xs: "column", sm: "row" }} spacing={{ xs: 0.5, sm: 1.5 }} sx={{ justifyContent: "space-between" }}>
              <Box sx={{ minWidth: 0 }}>
                <Typography variant="subtitle2">{timelineLabels[event.kind] ?? event.kind}</Typography>
                <Typography variant="caption" color="text.secondary" sx={{ overflowWrap: "anywhere" }}>
                  {actor}{audit && ` · 事件 ${event.cursor}`}{event.status && ` · ${labels[event.status] ?? event.status}`}
                </Typography>
                {task && <Button size="small" sx={{ display: "block", pl: 0, textAlign: "start" }} onClick={() => onSelect(task.id)}>{taskTitle(task)}</Button>}
              </Box>
              <Typography variant="caption" color="text.secondary">{dateTime(event.at)}</Typography>
            </Stack>
          </Paper>
        );
      })}
      {available.length > limit && <Button onClick={() => setLimit((value) => value + 50)} sx={{ alignSelf: "start" }}>显示更早的记录</Button>}
    </Stack>
  );
}
