import { Box, Button, Chip, Paper, Stack, Typography } from "@mui/material";
import type { HubTask } from "@mantis/sdk";
import { labels, taskTitle } from "./taskPresentation";

export function TaskDependencyGraph({ task, tasks, onSelect }: { task: HubTask; tasks: HubTask[]; onSelect(id: string): void }) {
  const upstream = task.dependencies ?? [];
  const downstream = tasks.filter((candidate) => candidate.dependencies?.some((edge) => edge.id === task.id));
  if (!upstream.length && !downstream.length) return null;

  return (
    <Box component="section" aria-label="任务依赖图">
      <Typography variant="subtitle2" gutterBottom>任务依赖图</Typography>
      <Box sx={{ display: "grid", gap: 1, gridTemplateColumns: { xs: "1fr", sm: "repeat(3, minmax(0, 1fr))" } }}>
        <Stack spacing={0.5}>
          <Typography variant="caption" color="text.secondary">前置任务 →</Typography>
          {upstream.map((item) => (
            <Paper key={item.id} variant="outlined" sx={{ p: 0.5 }}>
              <Button size="small" sx={{ textAlign: "start", overflowWrap: "anywhere" }} onClick={() => onSelect(item.id)}>{taskTitle(item)}</Button>
              <Typography variant="caption" color="text.secondary" sx={{ display: "block", px: 0.75 }}>{item.change || "独立任务"} · {item.satisfied ? "依赖已满足" : "等待依赖"}</Typography>
            </Paper>
          ))}
          {!upstream.length && <Typography variant="caption" color="text.secondary">无前置任务</Typography>}
        </Stack>
        <Stack spacing={0.5}>
          <Typography variant="caption" color="text.secondary">当前任务</Typography>
          <Paper variant="outlined" sx={{ p: 1, borderColor: "primary.main" }}>
            <Typography variant="body2" sx={{ overflowWrap: "anywhere" }}>{taskTitle(task)}</Typography>
            <Chip size="small" label={labels[task.status]} sx={{ mt: 0.5 }} />
          </Paper>
        </Stack>
        <Stack spacing={0.5}>
          <Typography variant="caption" color="text.secondary">→ 后续任务</Typography>
          {downstream.map((item) => (
            <Paper key={item.id} variant="outlined" sx={{ p: 0.5 }}>
              <Button size="small" sx={{ textAlign: "start", overflowWrap: "anywhere" }} onClick={() => onSelect(item.id)}>{taskTitle(item)}</Button>
              <Typography variant="caption" color="text.secondary" sx={{ display: "block", px: 0.75 }}>{item.change || "独立任务"} · {labels[item.status]}</Typography>
            </Paper>
          ))}
          {!downstream.length && <Typography variant="caption" color="text.secondary">无后续任务</Typography>}
        </Stack>
      </Box>
    </Box>
  );
}
