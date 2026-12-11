import { useMemo, useRef, useState } from "react";
import type { DragEvent } from "react";
import {
  Alert, Box, Button, Card, CardActionArea, CardContent, Chip, MenuItem, Stack, TextField, Typography,
} from "@mui/material";
import type { HubAgent, HubApi, HubPlan, HubStatus, HubTask } from "@mantis/sdk";
import type { BoardCommand, PendingBoardWrite } from "./boardWriteJournal";
import { labels, message, newRequestID, syncLabels, taskTitle, writeMayHaveCommitted } from "./taskPresentation";

const tasksPerColumnPage = 12;

function sortable(task: HubTask, owner: boolean, canEdit: boolean) {
  return canEdit && (!task.human_only || owner) && !!task.version && (task.status === "todo" || task.status === "blocked");
}

function queueGroup(task: HubTask) {
  return JSON.stringify([task.change, task.status, task.priority, task.attempt > 0, !!task.human_only]);
}

function queueNeighbors(tasks: HubTask[], owner: boolean, canEdit: boolean) {
  const previous = new Map<string, HubTask>();
  const next = new Map<string, HubTask>();
  const last = new Map<string, HubTask>();
  for (const task of tasks) {
    if (!sortable(task, owner, canEdit)) continue;
    const group = queueGroup(task);
    const prior = last.get(group);
    if (prior) {
      previous.set(task.id, prior);
      next.set(prior.id, task);
    }
    last.set(group, task);
  }
  return { previous, next };
}

export function TaskBoard({ api, project, tasks, plans, agents, owner, canEdit, pendingWrite, onPendingWrite, onSelect, refresh }: {
  api: HubApi;
  project: string;
  tasks: HubTask[];
  plans: HubPlan[];
  agents: HubAgent[];
  owner: boolean;
  canEdit: boolean;
  pendingWrite: PendingBoardWrite | undefined;
  onPendingWrite(command: BoardCommand, next?: PendingBoardWrite): void;
  onSelect(id: string): void;
  refresh(): void;
}) {
  const [filter, setFilter] = useState("");
  const [stage,setStage]=useState("");
  const stages = new Map(tasks.flatMap(task => task.mvp_stage ? [[task.mvp_stage.id, task.mvp_stage.name] as const] : []));
  const [query, setQuery] = useState("");
  const [groupByPlan, setGroupByPlan] = useState(true);
  const [pages, setPages] = useState<Partial<Record<HubStatus, number>>>({});
  const [feedback, setFeedback] = useState<{ error: boolean; text: string }>();
  const [dragged, setDragged] = useState<HubTask>();
  const inFlight = useRef(false);
  const writesBlocked = pendingWrite !== undefined;
  const selectedPlan = plans.find((plan) => plan.change === filter);
  const term = query.trim().toLocaleLowerCase();
  const visible = useMemo(() => tasks.filter((task) =>
    (!stage || (task.mvp_stage?.id ?? "@none")===stage) && (!selectedPlan || task.change === selectedPlan.change) &&
    (!term || [task.title, task.spec_key, task.change, ...(task.labels ?? [])].some((value) => value.toLocaleLowerCase().includes(term))),
  ).sort((a, b) => b.priority - a.priority || Number(b.attempt > 0) - Number(a.attempt > 0)), [tasks, selectedPlan, term,stage]);
  const neighbors = useMemo(() => queueNeighbors(visible, owner, canEdit), [visible, owner, canEdit]);

  async function send(command: BoardCommand) {
    if (inFlight.current || !canEdit) return;
    inFlight.current = true;
    onPendingWrite(command, { status: "sending", command });
    setFeedback(undefined);
    try {
      if (command.kind === "reorder") {
        await api.reorderTask(command.input);
        setFeedback({ error: false, text: "任务顺序已保存" });
      } else {
        await api.updateTask(command.input);
        setFeedback({ error: false, text: "任务状态已保存" });
      }
      onPendingWrite(command);
    } catch (error) {
      if (writeMayHaveCommitted(error)) {
        onPendingWrite(command, { status: "unconfirmed", command, detail: message(error) });
      } else {
        onPendingWrite(command);
        setFeedback({ error: true, text: message(error) });
      }
    } finally {
      inFlight.current = false;
      refresh();
    }
  }

  function move(task: HubTask, anchor: HubTask, side: "before" | "after") {
    if (writesBlocked || !task.version || !anchor.version || queueGroup(task) !== queueGroup(anchor) || task.id === anchor.id) return;
    void send({ kind: "reorder", input: {
      project, task_id: task.id, expected_version: task.version,
      anchor_id: anchor.id, expected_anchor_version: anchor.version, side, request_id: newRequestID("board"),
    } });
  }

  function changeStatus(task: HubTask, status: "todo" | "blocked") {
    if (writesBlocked || !owner || !task.version || !sortable(task, owner, canEdit) || task.status === status) return;
    void send({ kind: "update", input: {
      project, task_id: task.id, expected_version: task.version, status, request_id: newRequestID("board"),
    } });
  }

  function permitsDrop(event: DragEvent<HTMLElement>) {
    event.preventDefault();
    event.dataTransfer.dropEffect = "move";
  }

  return (
    <Stack spacing={2}>
      <Stack direction={{ xs: "column", sm: "row" }} spacing={1.25}>
        <TextField select size="small" label="MVP 阶段" value={stage} sx={{minWidth:150}} onChange={e=>{setStage(e.target.value);setPages({})}}>
          <MenuItem value="">全部阶段</MenuItem><MenuItem value="@none">未分配阶段</MenuItem>
          {Array.from(stages,([id,name])=><MenuItem key={id} value={id}>{name}</MenuItem>)}</TextField>
        <TextField size="small" label="搜索任务" value={query} onChange={(event) => { setQuery(event.target.value); setPages({}); }} />
        {plans.length > 0 && (
          <TextField select size="small" label="计划筛选" value={selectedPlan?.change ?? ""} onChange={(event) => { setFilter(event.target.value); setPages({}); }} sx={{ minWidth: 166 }}>
            <MenuItem value="">全部计划</MenuItem>
            {plans.map((plan) => <MenuItem key={plan.change} value={plan.change}>{plan.change}</MenuItem>)}
          </TextField>
        )}
        <TextField select size="small" label="分组方式" value={groupByPlan ? "plan" : "none"} onChange={(event) => { setGroupByPlan(event.target.value === "plan"); setPages({}); }} sx={{ minWidth: 138 }}>
          <MenuItem value="plan">按计划分组</MenuItem>
          <MenuItem value="none">只按状态</MenuItem>
        </TextField>
      </Stack>
      {selectedPlan?.goal && <Typography variant="body2" sx={{ whiteSpace: "pre-wrap" }}>{selectedPlan.goal}</Typography>}
      {feedback && <Alert severity={feedback.error ? "error" : "success"}>{feedback.text}</Alert>}
      {pendingWrite?.status === "unconfirmed" && (
        <Alert severity="warning" action={(
          <Button color="inherit" size="small" disabled={!canEdit} onClick={() => void send(pendingWrite.command)}>重试原操作</Button>
        )}>
          上次任务操作待核对。{pendingWrite.detail}
        </Alert>
      )}
      <Box sx={{ display: "grid", gap: 1.5, gridTemplateColumns: { xs: "1fr", sm: "repeat(2, minmax(0, 1fr))", lg: "repeat(5, minmax(0, 1fr))" } }}>
        {(Object.keys(labels) as HubStatus[]).map((status) => {
          const column = visible.filter((task) => task.status === status);
          const sections = new Map<string, HubTask[]>();
          for (const task of column) {
            const name = groupByPlan ? task.change || "独立任务" : "";
            const section = sections.get(name) ?? [];
            section.push(task);
            sections.set(name, section);
          }
          const pageCount = Math.max(1, Math.ceil(column.length / tasksPerColumnPage));
          const page = Math.min(pages[status] ?? 1, pageCount);
          const pageStart = (page - 1) * tasksPerColumnPage;
          const pageEnd = pageStart + tasksPerColumnPage;
          const pageSections = new Map<string, HubTask[]>();
          let position = 0;
          for (const [name, members] of sections) {
            const first = Math.max(0, pageStart - position);
            const last = Math.min(members.length, pageEnd - position);
            if (last > first) pageSections.set(name, members.slice(first, last));
            position += members.length;
            if (position >= pageEnd) break;
          }
          const acceptsStatus = !writesBlocked && !!dragged && owner && (status === "todo" || status === "blocked") && dragged.status !== status;
          return (
            <Box component="section" aria-label={labels[status]} key={status}
              onDragOver={acceptsStatus ? permitsDrop : undefined}
              onDrop={acceptsStatus ? (event) => { event.preventDefault(); changeStatus(dragged, status); setDragged(undefined); } : undefined}
              sx={{ p: 1.25, bgcolor: "background.default", border: 1, borderColor: "divider", borderRadius: 2, minHeight: { lg: 220 } }}
            >
              <Stack direction="row" sx={{ justifyContent: "space-between", p: 0.5, mb: 1 }}>
                <Typography variant="subtitle2">{labels[status]}</Typography>
                <Typography variant="caption" color="text.secondary">{column.length}</Typography>
              </Stack>
              <Stack spacing={1.5}>
                {[...pageSections].map(([name, members]) => (
                  <Stack key={name} spacing={0.75}>
                    {name && <Typography variant="caption" color="text.secondary">{name}</Typography>}
                    {members.map((task, index) => {
                      const title = taskTitle(task);
                      const canMove = sortable(task, owner, canEdit);
                      const before = neighbors.previous.get(task.id);
                      const after = neighbors.next.get(task.id);
                      const acceptsOrder = !writesBlocked && !!dragged && canMove && dragged.id !== task.id && queueGroup(dragged) === queueGroup(task);
                      const unmet = task.dependencies?.filter((dep) => !dep.satisfied).length ?? 0;
                      return (
                        <Card component="article" aria-label={title} variant="outlined" key={task.id}
                          draggable={canMove && !writesBlocked}
                          onDragStart={canMove && !writesBlocked ? (event) => {
                            event.dataTransfer.effectAllowed = "move";
                            event.dataTransfer.setData("text/plain", task.id);
                            setDragged(task);
                          } : undefined}
                          onDragEnd={() => setDragged(undefined)}
                          onDragOver={acceptsOrder ? permitsDrop : undefined}
                          onDrop={acceptsOrder ? (event) => {
                            event.preventDefault();
                            event.stopPropagation();
                            const original = members.findIndex((row) => row.id === dragged.id);
                            move(dragged, task, original < index ? "after" : "before");
                            setDragged(undefined);
                          } : undefined}
                          sx={{ opacity: dragged?.id === task.id ? 0.55 : 1 }}
                        >
                          <CardActionArea aria-label={`查看 ${title}`} onClick={() => onSelect(task.id)}>
                            <CardContent sx={{ p: 1.25 }}>
                              <Typography variant="caption" color="text.secondary">{task.spec_key}{task.priority !== 0 && ` · 优先级 ${task.priority}`}</Typography>
                              <Typography variant="body2" sx={{ fontWeight: 650, overflowWrap: "anywhere" }}>{title}</Typography>
                              {task.claimed_by && <Typography variant="caption" color="primary" sx={{ display: "block" }}>{agents.find((a) => a.agent_id === task.claimed_by)?.name ?? task.claimed_by}</Typography>}
                              {unmet > 0 && <Typography variant="caption" color="text.secondary" sx={{ display: "block" }}>等待 {unmet} 项依赖</Typography>}
                              {task.spec_sync_status && <Typography variant="caption" color="text.secondary" sx={{ display: "block" }}>{syncLabels[task.spec_sync_status]}</Typography>}
                              {!!task.labels?.length && <Stack direction="row" spacing={0.5} useFlexGap sx={{ mt: 0.75, flexWrap: "wrap" }}>{task.labels.map((label) => <Chip key={label} label={label} size="small" />)}</Stack>}
                            </CardContent>
                          </CardActionArea>
                          {canMove && (
                            <Stack direction="row" useFlexGap sx={{ flexWrap: "wrap", px: 0.5, pb: 0.5 }}>
                              {before && <Button size="small" aria-label={`将 ${title} 上移`} disabled={writesBlocked} onClick={() => move(task, before, "before")}>上移</Button>}
                              {after && <Button size="small" aria-label={`将 ${title} 下移`} disabled={writesBlocked} onClick={() => move(task, after, "after")}>下移</Button>}
                              {owner && <Button size="small" aria-label={`${status === "todo" ? "阻塞" : "恢复待办"} ${title}`} disabled={writesBlocked} onClick={() => changeStatus(task, status === "todo" ? "blocked" : "todo")}>{status === "todo" ? "阻塞" : "恢复待办"}</Button>}
                            </Stack>
                          )}
                        </Card>
                      );
                    })}
                  </Stack>
                ))}
              </Stack>
              {pageCount > 1 && (
                <Stack direction="row" sx={{ mt: 1.5, alignItems: "center", justifyContent: "space-between" }}>
                  <Button size="small" aria-label={`${labels[status]}上一页`} disabled={page === 1}
                    onClick={() => setPages((current) => ({ ...current, [status]: page - 1 }))}>上一页</Button>
                  <Typography variant="caption" color="text.secondary" aria-live="polite">{page} / {pageCount}</Typography>
                  <Button size="small" aria-label={`${labels[status]}下一页`} disabled={page === pageCount}
                    onClick={() => setPages((current) => ({ ...current, [status]: page + 1 }))}>下一页</Button>
                </Stack>
              )}
            </Box>
          );
        })}
      </Box>
    </Stack>
  );
}
