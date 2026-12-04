import { useRef, useState } from "react";
import {
  Alert, Box, Button, Checkbox, Dialog, DialogActions, DialogContent, DialogTitle, FormControlLabel,
  Paper, Stack, TextField, Typography,
} from "@mui/material";
import type { HubApi, HubBatchReviewResult, HubTask, HubTaskDetail } from "@mantis/sdk";
import { message, newRequestID, taskTitle } from "./taskPresentation";

type InspectedTask = { task: HubTaskDetail; revision: number };
type ReviewOutcome = HubBatchReviewResult & { title: string };

export function ReviewQueue({ api, project, tasks, onSelect, refresh }: {
  api: HubApi;
  project: string;
  tasks: HubTask[];
  onSelect(id: string): void;
  refresh(): void;
}) {
  const [selected, setSelected] = useState<Set<string>>(() => new Set());
  const [inspection, setInspection] = useState<InspectedTask[]>();
  const [outcome, setOutcome] = useState<ReviewOutcome[]>([]);
  const [verdict, setVerdict] = useState<"approve" | "reject">("approve");
  const [note, setNote] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const lastDecision = useRef<{ key: string; id: string }>(undefined);
  const waiting = tasks.filter((item) => item.status === "review");
  const queued = waiting.filter((task) => selected.has(task.id));

  function toggle(id: string) {
    setSelected((before) => {
      const next = new Set(before);
      if (next.has(id)) next.delete(id);
      else next.add(id);
      return next;
    });
  }

  async function inspect() {
    if (!queued.length || busy) return;
    setBusy(true);
    setError("");
    try {
      const details = await Promise.all(queued.map((item) => api.task(project, item.id)));
      const staged = details.map((task, index) => {
        if (task.status !== "review" || !task.submission_revision || task.attempt !== queued[index].attempt) {
          throw new Error("选中的提交已更新，请刷新后重新选择。");
        }
        return { task, revision: task.submission_revision };
      });
      setInspection(staged);
      setOutcome([]);
      setVerdict("approve");
      setNote("");
    } catch (error) {
      setError(message(error));
      refresh();
    } finally {
      setBusy(false);
    }
  }

  function closeInspection() {
    if (busy) return;
    setError("");
    setInspection(undefined);
  }

  async function decide() {
    const feedback = note.trim();
    if (!inspection?.length || busy || (verdict === "reject" && !feedback)) return;
    const items = inspection.map(({ task, revision }) => ({
      task_id: task.id, verdict, note: feedback, expected_submission_revision: revision,
    }));
    const key = JSON.stringify([project, items]);
    if (lastDecision.current?.key !== key) lastDecision.current = { key, id: newRequestID("review-batch") };
    const requestID = lastDecision.current.id;
    setBusy(true);
    setError("");
    try {
      const reply = await api.reviewBatch({
        project,
        items: items.map((item, index) => ({ ...item, review_request_id: `${requestID}-${index}` })),
      });
      const titles = new Map(inspection.map(({ task }) => [task.id, taskTitle(task)]));
      setOutcome(reply.results.map((result) => ({ ...result, title: titles.get(result.task_id) ?? result.task_id })));
      setInspection(undefined);
      setSelected(new Set());
      lastDecision.current = undefined;
    } catch (error) {
      setError(message(error));
    } finally {
      refresh();
      setBusy(false);
    }
  }

  return (
    <Stack spacing={1.25}>
      {error && !inspection && <Alert severity="error">{error}</Alert>}
      {outcome.length > 0 && (
        <Stack spacing={0.75} component="section" aria-label="批量审核结果">
          <Typography variant="subtitle2">批量审核结果</Typography>
          {outcome.map((item) => (
            <Box component="article" aria-label={item.title} key={item.task_id}>
              <Alert severity={item.error ? "warning" : "success"}>
                {item.title} · {item.error ? `${item.error.code} · ${item.error.message}` : item.task?.status === "done" ? "审核通过" : "已打回"}
              </Alert>
            </Box>
          ))}
        </Stack>
      )}
      {waiting.length === 0 && <Typography color="text.secondary">暂无待审核任务</Typography>}
      {waiting.map((task) => (
        <Paper key={task.id} variant="outlined" sx={{ p: 1.25 }}>
          <Stack direction={{ xs: "column", sm: "row" }} sx={{ justifyContent: "space-between", alignItems: { sm: "center" } }}>
            <Box sx={{ minWidth: 0 }}>
              <FormControlLabel label={taskTitle(task)} control={
                <Checkbox checked={selected.has(task.id)} onChange={() => toggle(task.id)}
                  disabled={busy || (!selected.has(task.id) && queued.length >= 100)}
                  slotProps={{ input: { "aria-label": `选择 ${taskTitle(task)}` } }} />
              } />
              <Typography variant="caption" color="text.secondary" sx={{ display: "block", pl: 1 }}>
                {task.change || "独立任务"} · 提交版本 {task.submission_revision ?? task.attempt}
              </Typography>
            </Box>
            <Button size="small" onClick={() => onSelect(task.id)}>查看任务</Button>
          </Stack>
        </Paper>
      ))}
      {waiting.length > 0 && (
        <Button variant="contained" sx={{ alignSelf: "start" }} disabled={busy || !queued.length} onClick={() => void inspect()}>
          查看并审核 {queued.length} 项
        </Button>
      )}
      {inspection && (
        <Dialog open onClose={closeInspection} fullWidth maxWidth="sm" aria-labelledby="batch-review-title">
          <DialogTitle id="batch-review-title">批量审核</DialogTitle>
          <DialogContent dividers>
            <Stack spacing={1.5}>
              {error && <Alert severity="error">{error}</Alert>}
              {inspection.map(({ task, revision }) => (
                <Paper key={task.id} variant="outlined" sx={{ p: 1 }}>
                  <Typography variant="subtitle2">{taskTitle(task)}</Typography>
                  <Typography variant="caption" color="text.secondary">提交版本 {revision}</Typography>
                  {task.snapshot?.summary && <Typography variant="body2" sx={{ whiteSpace: "pre-wrap" }}>{task.snapshot.summary}</Typography>}
                  {task.notes.slice(-3).map((entry) => (
                    <Typography key={entry.id} variant="body2" sx={{ whiteSpace: "pre-wrap", overflowWrap: "anywhere" }}>{entry.body}</Typography>
                  ))}
                </Paper>
              ))}
              <TextField label="审核意见" value={note} onChange={(event) => setNote(event.target.value)} multiline minRows={2} disabled={busy} required={verdict === "reject"} />
            </Stack>
          </DialogContent>
          <DialogActions>
            <Button onClick={closeInspection} disabled={busy}>取消</Button>
            {verdict === "approve" ? (
              <>
                <Button color="error" onClick={() => setVerdict("reject")} disabled={busy}>打回处理</Button>
                <Button variant="contained" disabled={busy} onClick={() => void decide()}>确认全部通过</Button>
              </>
            ) : (
              <>
                <Button onClick={() => setVerdict("approve")} disabled={busy}>返回</Button>
                <Button color="error" variant="contained" disabled={busy || !note.trim()} onClick={() => void decide()}>确认全部打回</Button>
              </>
            )}
          </DialogActions>
        </Dialog>
      )}
    </Stack>
  );
}
