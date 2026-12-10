import { useRef, useState } from "react";
import {
  Alert, Box, Button, Checkbox, Dialog, DialogActions, DialogContent, DialogTitle, FormControlLabel,
  Paper, Stack, TextField, Typography,
} from "@mui/material";
import { MantisSdkError } from "@mantis/sdk";
import type { HubApi, HubTask, HubTaskDetail } from "@mantis/sdk";
import { readPendingReview, settlePendingReview, storePendingReview } from "./reviewWriteJournal";
import type { PendingReview, PendingReviewItem, ReviewOutcome, ReviewScope } from "./reviewWriteJournal";
import { message, newRequestID, taskTitle, writeMayHaveCommitted } from "./taskPresentation";

type InspectedTask = { task: HubTaskDetail; revision: number };
const uncertainReviewCodes = new Set(["COMMIT_UNKNOWN", "INTERNAL", "STORAGE_UNAVAILABLE"]);

export function ReviewQueue({ api, project, scope, tasks, onSelect, refresh }: {
  api: HubApi;
  project: string;
  scope: ReviewScope;
  tasks: HubTask[];
  onSelect(id: string): void;
  refresh(): void;
}) {
  const [selected, setSelected] = useState<Set<string>>(() => new Set());
  const [inspection, setInspection] = useState<InspectedTask[]>();
  const [pending, setPending] = useState(() => readPendingReview(scope, project));
  const [outcome, setOutcome] = useState<ReviewOutcome[]>(() => pending?.confirmed ?? []);
  const [verdict, setVerdict] = useState<"approve" | "reject">("approve");
  const [note, setNote] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const submitting = useRef(false);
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
    if (!queued.length || busy || pending) return;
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

  function decide() {
    const feedback = note.trim();
    if (!inspection?.length || busy || submitting.current || pending || (verdict === "reject" && !feedback)) return;
    const requestID = newRequestID("review-batch");
    const items = inspection.map(({ task, revision }, index) => ({
      input: { task_id: task.id, verdict, note: feedback, expected_submission_revision: revision, review_request_id: `${requestID}-${index}` },
      title: taskTitle(task),
    }));
    const command = { items, confirmed: [] };
    storePendingReview(scope, project, command);
    setInspection(undefined);
    setSelected(new Set());
    void submit(command);
  }

  async function submit(command: PendingReview) {
    if (submitting.current) return;
    submitting.current = true;
    setPending(command);
    setBusy(true);
    setError("");
    try {
      const input = { project, items: command.items.map(({ input }) => input) };
      const reply = await api.reviewBatch(input);
      const results = reply?.results;
      if (!Array.isArray(results) || results.length !== input.items.length || results.some((result, index) =>
        result?.task_id !== input.items[index].task_id || (result.error
          ? Boolean(result.task) || typeof result.error.code !== "string" || typeof result.error.message !== "string"
          : result.task?.id !== result.task_id || (result.task.status !== "done" && result.task.status !== "todo")))) {
        throw new MantisSdkError("protocol", "审核应答与原请求不一致。");
      }
      const confirmed = [...command.confirmed];
      const retry: PendingReviewItem[] = [];
      for (const [index, result] of results.entries()) {
        const item = command.items[index];
        if (result.error && uncertainReviewCodes.has(result.error.code)) retry.push(item);
        else confirmed.push({
          task_id: result.task_id, title: item.title, failed: Boolean(result.error),
          detail: result.error ? `${result.error.code} · ${result.error.message}` : result.task?.status === "done" ? "审核通过" : "已打回",
        });
      }
      const next = retry.length ? { items: retry, confirmed } : undefined;
      settlePendingReview(scope, project, command, next);
      setOutcome(confirmed);
      setPending(next);
    } catch (error) {
      if (!writeMayHaveCommitted(error)) {
        settlePendingReview(scope, project, command);
        setPending(undefined);
      }
      setError(message(error));
    } finally {
      submitting.current = false;
      refresh();
      setBusy(false);
    }
  }

  return (
    <Stack spacing={1.25}>
      {error && !inspection && <Alert severity="error">{error}</Alert>}
      {pending && (
        <Alert severity="warning" action={(
          <Button color="inherit" size="small" disabled={busy} onClick={() => void submit(pending)}>重试原审核</Button>
        )}>
          {pending.items.length} 项审核尚待核对。
        </Alert>
      )}
      {outcome.length > 0 && (
        <Stack spacing={0.75} component="section" aria-label="批量审核结果">
          <Typography variant="subtitle2">批量审核结果</Typography>
          {outcome.map((item) => (
            <Box component="article" aria-label={item.title} key={item.task_id}>
              <Alert severity={item.failed ? "warning" : "success"}>
                {item.title} · {item.detail}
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
                  disabled={busy || Boolean(pending) || (!selected.has(task.id) && queued.length >= 100)}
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
        <Button variant="contained" sx={{ alignSelf: "start" }} disabled={busy || Boolean(pending) || !queued.length} onClick={() => void inspect()}>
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
