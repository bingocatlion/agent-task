import { useCallback, useEffect, useMemo, useState } from "react";
import type { FormEvent } from "react";
import { createRoot } from "react-dom/client";
import { invoke, isTauri } from "@tauri-apps/api/core";
import {
  Alert,
  AppBar,
  Box,
  Button,
  Card,
  CardActionArea,
  CardContent,
  Chip,
  CircularProgress,
  CssBaseline,
  Dialog,
  DialogActions,
  DialogContent,
  DialogTitle,
  Divider,
  MenuItem,
  Stack,
  Tab,
  Tabs,
  TextField,
  ThemeProvider,
  Toolbar,
  Typography,
  createTheme,
} from "@mui/material";
import { createMantisClient } from "@mantis/sdk";
import type {
  HubAgent,
  HubApi,
  HubEvent,
  HubIdentity,
  HubMemory,
  HubPlan,
  HubProject,
  HubStatus,
  HubTask,
  HubTaskDetail,
} from "@mantis/sdk";

const theme = createTheme({
  palette: {
    primary: { main: "#216248" },
    background: { default: "#f5f7f5", paper: "#ffffff" },
  },
  shape: { borderRadius: 10 },
  typography: {
    fontFamily: "Inter, system-ui, -apple-system, sans-serif",
    button: { textTransform: "none" },
  },
});
const labels: Record<HubStatus, string> = {
  todo: "待办",
  doing: "进行中",
  review: "待审核",
  done: "已完成",
  blocked: "已阻塞",
};
const timelineLabels: Record<string, string> = {
  task_claimed: "领取任务",
  lease_expired: "租约过期",
  task_handoff: "提交交接",
  snapshot_saved: "保存快照",
  review_approve: "审核通过",
  review_reject: "打回返工",
  dependency_reopened: "依赖重新打开",
};
const presenceLabels: Record<string, string> = {
  online: "在线",
  doing: "执行中",
  offline: "离线",
  disabled: "已停用",
};
const message = (error: unknown) =>
  error instanceof Error ? error.message : "连接 Hub 失败";
const dateTime = (time?: string) =>
  time ? new Date(time).toLocaleString("zh-CN") : "—";
const taskTitle = (task: HubTask) =>
  task.title.startsWith(`${task.spec_key} `)
    ? task.title.slice(task.spec_key.length + 1)
    : task.title;

const desktop = isTauri();
function clientFor(token: string) {
  if (!desktop) {
    return createMantisClient({
      baseUrl: window.location.origin,
      credentials: { mode: "bearer", getToken: () => token },
    }).hub;
  }
  return createMantisClient({
    baseUrl: "http://127.0.0.1",
    credentials: { mode: "anonymous" },
    async fetch(url, init) {
      const route = new URL(url);
      const reply = await invoke<{ status: number; body: string }>(
        "local_request",
        {
          path: route.pathname + route.search,
          method: init.method ?? "GET",
          body: init.body ?? null,
        },
      );
      return new Response(reply.body, {
        status: reply.status,
        headers: { "content-type": "application/json" },
      });
    },
  }).hub;
}

type View = {
  tasks: HubTask[];
  agents: HubAgent[];
  plans: HubPlan[];
  events: HubEvent[];
};
const emptyView: View = { tasks: [], agents: [], plans: [], events: [] };

function useProject(api: HubApi | null, id: string) {
  const [snapshot, setSnapshot] = useState<{ id: string; view: View }>({
    id: "",
    view: emptyView,
  });
  const [error, setError] = useState("");
  useEffect(() => {
    if (!api || !id) return;
    const controller = new AbortController();
    const signal = controller.signal;
    let timer: number | undefined;
    let cursor = 0;
    const events: HubEvent[] = [];
    async function poll() {
      if (!api) return;
      try {
        const [tasks, agents, plans, page] = await Promise.all([
          api.tasks(id, { signal }),
          api.agents(id, { signal }),
          api.plans(id, { signal }),
          api.events(id, cursor, { signal }),
        ]);
        if (signal.aborted) return;
        events.push(...page.items);
        cursor = page.next_cursor;
        setSnapshot({
          id,
          view: { tasks, agents, plans, events: [...events] },
        });
        setError("");
        timer = window.setTimeout(poll, page.items.length === 200 ? 0 : 2500);
      } catch (err) {
        if (signal.aborted) return;
        setError(message(err));
        timer = window.setTimeout(poll, 5000);
      }
    }
    void poll();
    return () => {
      controller.abort();
      window.clearTimeout(timer);
    };
  }, [api, id]);
  return {
    view: snapshot.id === id ? snapshot.view : emptyView,
    loading: !!id && snapshot.id !== id && !error,
    error,
  };
}

function TaskDialog({
  api,
  project,
  task,
  timeline,
  canReview,
  agents,
  onClose,
  onReview,
}: {
  api: HubApi;
  project: string;
  task: HubTask;
  timeline: HubEvent[];
  canReview: boolean;
  agents: HubAgent[];
  onClose(): void;
  onReview(): void;
}) {
  const [detailState, setDetailState] = useState<{
    version: number | undefined;
    value: HubTaskDetail;
  }>();
  const [note, setNote] = useState("");
  const [error, setError] = useState("");
  const [saving, setSaving] = useState(false);
  const lastEvent = timeline.at(-1)?.cursor;
  const detail =
    detailState?.version === lastEvent ? detailState?.value : undefined;
  const authorName = (id: string) =>
    agents.find((agent) => agent.agent_id === id)?.name ??
    (id === "system" ? "系统" : id);
  useEffect(() => {
    const controller = new AbortController();
    api
      .task(project, task.id, { signal: controller.signal })
      .then((value) => setDetailState({ version: lastEvent, value }))
      .catch((err: unknown) => {
        if (!controller.signal.aborted) setError(message(err));
      });
    return () => controller.abort();
  }, [api, project, task.id, lastEvent]);
  async function review(verdict: "approve" | "reject") {
    setSaving(true);
    setError("");
    try {
      await api.review({
        project,
        task_id: task.id,
        verdict,
        note: note.trim(),
      });
      onReview();
    } catch (err) {
      setError(message(err));
    } finally {
      setSaving(false);
    }
  }
  return (
    <Dialog
      open
      onClose={onClose}
      maxWidth="sm"
      fullWidth
      aria-labelledby="task-title"
    >
      <DialogTitle id="task-title">{taskTitle(task)}</DialogTitle>
      <DialogContent dividers>
        <Stack spacing={2}>
          {error && <Alert severity="error">{error}</Alert>}
          <Box>
            <Chip label={labels[task.status]} size="small" />{" "}
            <Typography component="span" variant="body2">
              {task.change} · {task.spec_key} · 尝试 {task.attempt}
            </Typography>
          </Box>
          {detail?.snapshot && (
            <Box>
              <Typography variant="subtitle2">下一步</Typography>
              <Typography sx={{ whiteSpace: "pre-wrap" }}>
                {detail.snapshot.next_step}
              </Typography>
            </Box>
          )}
          {!!detail?.notes.length && (
            <Box>
              <Typography variant="subtitle2" gutterBottom>
                交接与审核笔记
              </Typography>
              {detail.notes.map((entry) => (
                <Box key={entry.id} sx={{ mb: 1 }}>
                  <Typography variant="caption" color="text.secondary">
                    {authorName(entry.author)} · {dateTime(entry.created_at)}
                  </Typography>
                  <Typography sx={{ whiteSpace: "pre-wrap" }}>
                    {entry.body}
                  </Typography>
                </Box>
              ))}
            </Box>
          )}
          <Box>
            <Typography variant="subtitle2" gutterBottom>
              任务时间线
            </Typography>
            {timeline.length ? (
              [...timeline].reverse().map((event) => (
                <Typography
                  variant="body2"
                  key={event.cursor}
                  color="text.secondary"
                >
                  {dateTime(event.at)} ·{" "}
                  {timelineLabels[event.kind] ?? event.kind} ·{" "}
                  {authorName(event.actor)}
                </Typography>
              ))
            ) : (
              <Typography variant="body2" color="text.secondary">
                暂无事件
              </Typography>
            )}
          </Box>
          {canReview && task.status === "review" && (
            <TextField
              label="审核意见"
              multiline
              minRows={2}
              value={note}
              onChange={(event) => setNote(event.target.value)}
              fullWidth
            />
          )}
        </Stack>
      </DialogContent>
      <DialogActions>
        <Button onClick={onClose}>关闭</Button>
        {canReview && task.status === "review" && (
          <>
            <Button
              color="error"
              disabled={saving || !note.trim()}
              onClick={() => void review("reject")}
            >
              打回
            </Button>
            <Button
              variant="contained"
              disabled={saving}
              onClick={() => void review("approve")}
            >
              审核通过
            </Button>
          </>
        )}
      </DialogActions>
    </Dialog>
  );
}

function Board({
  tasks,
  onSelect,
  agents,
}: {
  tasks: HubTask[];
  onSelect(id: string): void;
  agents: HubAgent[];
}) {
  return (
    <Box
      sx={{
        display: "grid",
        gap: 2,
        gridTemplateColumns: {
          xs: "1fr",
          sm: "repeat(2, 1fr)",
          lg: "repeat(5, minmax(0, 1fr))",
        },
      }}
    >
      {(Object.keys(labels) as HubStatus[]).map((status) => {
        const group = tasks.filter((task) => task.status === status);
        return (
          <Box
            key={status}
            component="section"
            aria-label={labels[status]}
            sx={{
              p: 1.5,
              backgroundColor: "#ecf0ec",
              borderRadius: 2,
              minHeight: { lg: 250 },
            }}
          >
            <Stack
              direction="row"
              sx={{
                alignItems: "center",
                justifyContent: "space-between",
                px: 0.5,
                pb: 1.5,
              }}
            >
              <Typography variant="subtitle2">{labels[status]}</Typography>
              <Typography variant="caption" color="text.secondary">
                {group.length}
              </Typography>
            </Stack>
            <Stack spacing={1}>
              {group.map((task) => (
                <Card variant="outlined" key={task.id}>
                  <CardActionArea onClick={() => onSelect(task.id)}>
                    <CardContent sx={{ p: 1.5 }}>
                      <Typography variant="caption" color="text.secondary">
                        {task.change} · {task.spec_key}
                      </Typography>
                      <Typography
                        variant="body2"
                        sx={{
                          fontWeight: 650,
                          overflowWrap: "anywhere",
                          display: "block",
                        }}
                      >
                        {taskTitle(task)}
                      </Typography>
                      {task.claimed_by && (
                        <Typography variant="caption" color="primary">
                          {agents.find((a) => a.agent_id === task.claimed_by)
                            ?.name ?? task.claimed_by}
                        </Typography>
                      )}
                    </CardContent>
                  </CardActionArea>
                </Card>
              ))}
            </Stack>
          </Box>
        );
      })}
    </Box>
  );
}

function MemoryPanel({ api, project }: { api: HubApi; project: string }) {
  const [query, setQuery] = useState("");
  const [entries, setEntries] = useState<HubMemory[] | null>(null);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  async function search(event: FormEvent) {
    event.preventDefault();
    setError("");
    setPending(true);
    try {
      setEntries(await api.searchMemory(project, query));
    } catch (err) {
      setError(message(err));
    } finally {
      setPending(false);
    }
  }
  return (
    <Stack spacing={2}>
      <Stack component="form" direction="row" spacing={1} onSubmit={search}>
        <TextField
          size="small"
          label="搜索项目记忆"
          value={query}
          onChange={(event) => setQuery(event.target.value)}
        />
        <Button variant="contained" type="submit" disabled={pending}>
          搜索
        </Button>
      </Stack>
      {error && <Alert severity="error">{error}</Alert>}
      {entries?.length === 0 && (
        <Typography color="text.secondary">没有匹配的记忆</Typography>
      )}
      {entries?.map((entry) => (
        <Card
          variant="outlined"
          key={`${entry.scope}/${entry.key}/${entry.author}`}
        >
          <CardContent>
            <Typography variant="subtitle2">{entry.key}</Typography>
            <Typography variant="caption" color="text.secondary">
              {entry.scope} · v{entry.version} · {entry.author}
            </Typography>
            <Typography
              sx={{ whiteSpace: "pre-wrap", overflowWrap: "anywhere", mt: 1 }}
            >
              {entry.body}
            </Typography>
          </CardContent>
        </Card>
      ))}
    </Stack>
  );
}

function App() {
  const [token, setToken] = useState("");
  const [api, setApi] = useState<HubApi | null>(null);
  const [who, setWho] = useState<HubIdentity>();
  const [projects, setProjects] = useState<HubProject[]>([]);
  const [project, setProject] = useState("");
  const [connecting, setConnecting] = useState(desktop);
  const [endpoint, setEndpoint] = useState("");
  const [error, setError] = useState("");
  const [tab, setTab] = useState("tasks");
  const [selected, setSelected] = useState("");
  const [add, setAdd] = useState(false);
  const [id, setID] = useState("");
  const [unblock, setUnblock] = useState<HubProject["deps_unblock_on"]>("done");
  const [creating, setCreating] = useState(false);
  const { view, loading, error: syncError } = useProject(api, project);
  const task = view.tasks.find((entry) => entry.id === selected);
  const owner = who?.owner ?? false;
  const taskEvents = useMemo(
    () => view.events.filter((entry) => entry.task_id === selected),
    [view.events, selected],
  );

  const connect = useCallback(async (secret: string) => {
    setConnecting(true);
    setError("");
    try {
      const next = clientFor(secret);
      if (desktop) setEndpoint(await invoke<string>("local_address"));
      const [identity, visible] = await Promise.all([
        next.whoami(),
        next.projects(),
      ]);
      setWho(identity);
      setProjects(visible);
      setProject(visible[0]?.id ?? "");
      setApi(next);
      setToken("");
    } catch (err) {
      setError(message(err));
    } finally {
      setConnecting(false);
    }
  }, []);
  useEffect(() => {
    if (desktop) void connect("");
  }, [connect]);

  async function createProject(event: FormEvent) {
    event.preventDefault();
    if (!api) return;
    setCreating(true);
    setError("");
    try {
      const item = await api.createProject({
        id: id.trim(),
        deps_unblock_on: unblock,
      });
      setProjects(await api.projects());
      setProject(item.id);
      setAdd(false);
      setID("");
    } catch (err) {
      setError(message(err));
    } finally {
      setCreating(false);
    }
  }

  return (
    <>
      <AppBar
        position="static"
        color="inherit"
        elevation={0}
        sx={{ borderBottom: "1px solid #e1e6e1" }}
      >
        <Toolbar sx={{ gap: 2, maxWidth: 1720, width: "100%", mx: "auto" }}>
          <Typography color="primary" sx={{ fontWeight: 850, fontSize: 21 }}>
            Mantis
          </Typography>
          <Divider orientation="vertical" flexItem sx={{ my: 2 }} />
          <Typography variant="body2" sx={{ flex: 1 }}>
            任务中心
          </Typography>
          {api && (
            <>
              {endpoint && (
                <Typography
                  variant="caption"
                  sx={{ display: { xs: "none", sm: "block" } }}
                  color="text.secondary"
                >
                  {endpoint}
                </Typography>
              )}
              <Typography variant="body2" color="text.secondary">
                {who?.name}
              </Typography>
              {!desktop && (
                <Button
                  onClick={() => {
                    setApi(null);
                    setProject("");
                    setWho(undefined);
                    setError("");
                  }}
                >
                  退出
                </Button>
              )}
            </>
          )}
        </Toolbar>
      </AppBar>
      {!api ? (
        <Card
          variant="outlined"
          sx={{
            maxWidth: 420,
            mx: "auto",
            my: { xs: 4, md: 10 },
            width: "calc(100% - 32px)",
          }}
        >
          <CardContent>
            <Stack
              component="form"
              spacing={2}
              onSubmit={(event) => {
                event.preventDefault();
                void connect(token);
              }}
            >
              <Typography variant="h6">
                {desktop ? "本地 Hub" : "连接 Hub"}
              </Typography>
              {error && <Alert severity="error">{error}</Alert>}
              {desktop ? (
                connecting ? (
                  <CircularProgress size={24} />
                ) : (
                  <Button variant="contained" onClick={() => void connect("")}>
                    重试连接
                  </Button>
                )
              ) : (
                <>
                  <TextField
                    label="访问 Token"
                    type="password"
                    value={token}
                    onChange={(event) => setToken(event.target.value)}
                    autoComplete="off"
                    required
                  />
                  <Button
                    type="submit"
                    variant="contained"
                    disabled={connecting || !token.trim()}
                  >
                    连接
                  </Button>
                </>
              )}
            </Stack>
          </CardContent>
        </Card>
      ) : (
        <Box
          component="main"
          sx={{ maxWidth: 1720, mx: "auto", px: { xs: 2, md: 4 }, py: 3 }}
        >
          <Stack
            direction="row"
            spacing={1.5}
            useFlexGap
            sx={{ alignItems: "center", mb: 2, flexWrap: "wrap" }}
          >
            {projects.length > 0 && (
              <TextField
                select
                label="项目"
                size="small"
                value={project}
                sx={{ minWidth: 155 }}
                onChange={(event) => {
                  setProject(event.target.value);
                  setSelected("");
                }}
              >
                {projects.map((item) => (
                  <MenuItem value={item.id} key={item.id}>
                    {item.id}
                  </MenuItem>
                ))}
              </TextField>
            )}
            {owner && (
              <Button
                variant="outlined"
                onClick={() => {
                  setError("");
                  setAdd(true);
                }}
              >
                新建项目
              </Button>
            )}
            {syncError && (
              <Alert severity="warning">同步中断 · {syncError}</Alert>
            )}
          </Stack>
          {!project && <Alert severity="info">暂无可访问项目</Alert>}
          {project && (
            <>
              <Tabs
                value={tab}
                onChange={(_event, next: string) => setTab(next)}
                sx={{ mb: 2, borderBottom: "1px solid #e1e6e1" }}
                aria-label="项目视图"
              >
                <Tab value="tasks" label="任务看板" />
                <Tab value="agents" label="Agent" />
                <Tab value="plans" label="计划" />
                <Tab value="memory" label="项目记忆" />
              </Tabs>
              {loading ? (
                <CircularProgress size={24} />
              ) : (
                <>
                  {tab === "tasks" && (
                    <Board
                      tasks={view.tasks}
                      agents={view.agents}
                      onSelect={setSelected}
                    />
                  )}
                  {tab === "agents" && (
                    <Stack spacing={1.25}>
                      {view.agents.length === 0 && (
                        <Typography color="text.secondary">
                          暂无 Agent
                        </Typography>
                      )}
                      {view.agents.map((agent) => (
                        <Card variant="outlined" key={agent.agent_id}>
                          <CardContent>
                            <Stack
                              direction="row"
                              spacing={1}
                              sx={{ alignItems: "center" }}
                            >
                              <Typography variant="subtitle2">
                                {agent.name}
                              </Typography>
                              <Chip
                                label={
                                  presenceLabels[agent.state] ?? agent.state
                                }
                                size="small"
                              />
                            </Stack>
                            <Typography variant="body2" color="text.secondary">
                              {agent.machine || "未知机器"} ·{" "}
                              {agent.model || "未知模型"} · {agent.scope}
                            </Typography>
                            <Typography variant="body2">
                              当前任务{" "}
                              {view.tasks.find(
                                (entry) => entry.id === agent.task_id,
                              )?.title ?? "—"}
                            </Typography>
                            <Typography
                              variant="caption"
                              color="text.secondary"
                            >
                              最后心跳 {dateTime(agent.last_heartbeat_at)} ·
                              最近访问 {dateTime(agent.last_used_at)}
                            </Typography>
                          </CardContent>
                        </Card>
                      ))}
                    </Stack>
                  )}
                  {tab === "plans" && (
                    <Stack spacing={1.25}>
                      {view.plans.length === 0 && (
                        <Typography color="text.secondary">
                          尚未导入计划
                        </Typography>
                      )}
                      {view.plans.map((plan) => (
                        <Card variant="outlined" key={plan.change}>
                          <CardContent>
                            <Typography variant="subtitle2">
                              {plan.change}
                            </Typography>
                            {plan.goal && (
                              <Typography sx={{ whiteSpace: "pre-wrap" }}>
                                {plan.goal}
                              </Typography>
                            )}
                            <Typography
                              variant="caption"
                              color="text.secondary"
                            >
                              {plan.task_count} 项任务 ·{" "}
                              {dateTime(plan.updated_at)}
                            </Typography>
                          </CardContent>
                        </Card>
                      ))}
                    </Stack>
                  )}
                  {tab === "memory" && (
                    <MemoryPanel key={project} api={api} project={project} />
                  )}
                </>
              )}
            </>
          )}
          {task && (
            <TaskDialog
              key={task.id}
              api={api}
              project={project}
              task={task}
              timeline={taskEvents}
              agents={view.agents}
              canReview={owner || who?.scope === "admin"}
              onClose={() => setSelected("")}
              onReview={() => setSelected("")}
            />
          )}
          <Dialog
            open={add}
            onClose={() => setAdd(false)}
            aria-labelledby="new-project-title"
          >
            <Box component="form" onSubmit={createProject}>
              <DialogTitle id="new-project-title">新建项目</DialogTitle>
              <DialogContent>
                <Stack spacing={2} sx={{ pt: 1 }}>
                  {error && <Alert severity="error">{error}</Alert>}
                  <TextField
                    label="项目 ID"
                    required
                    value={id}
                    onChange={(event) => setID(event.target.value)}
                  />
                  <TextField
                    select
                    label="下游任务解锁时机"
                    value={unblock}
                    onChange={(event) =>
                      setUnblock(
                        event.target.value === "review" ? "review" : "done",
                      )
                    }
                  >
                    <MenuItem value="done">审核通过后</MenuItem>
                    <MenuItem value="review">提交审核后</MenuItem>
                  </TextField>
                </Stack>
              </DialogContent>
              <DialogActions>
                <Button onClick={() => setAdd(false)}>取消</Button>
                <Button type="submit" variant="contained" disabled={creating}>
                  创建
                </Button>
              </DialogActions>
            </Box>
          </Dialog>
        </Box>
      )}
    </>
  );
}

const root = document.getElementById("root");
if (!root) throw new Error("Missing Mantis application root");
createRoot(root).render(
  <ThemeProvider theme={theme}>
    <CssBaseline />
    <App />
  </ThemeProvider>,
);
