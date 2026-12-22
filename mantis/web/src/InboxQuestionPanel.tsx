// SPDX-License-Identifier: GPL-3.0-only
import { useEffect, useRef, useState } from "react";
import { Alert, Button, Stack, TextField, Typography } from "@mui/material";
import { ActionInboxError } from "./actionInbox";
import type { ActionInboxItem } from "./actionInbox";
import type { InboxController } from "./ActionInboxRuntime";
import type { HubTaskQuestion } from "./hubWorkbench";
import { LoadFeedback, useShell } from "./Shell";
import { newRequestID, writeMayHaveCommitted } from "./taskPresentation";

export function InboxQuestionPanel({ controller, item, canAnswer, settled }: {
  controller: InboxController;
  item: Extract<ActionInboxItem, { kind: "agent_question" }>;
  canAnswer: boolean;
  settled(): void;
}) {
  const { t } = useShell();
  const [question, setQuestion] = useState<HubTaskQuestion>();
  const [answer, setAnswer] = useState("");
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const [retry, setRetry] = useState(0);
  const sending = useRef(false);
  const unread = useRef<AbortController | undefined>(undefined);
  const pending = useRef<{ id: string; body: string } | undefined>(undefined);
  useEffect(() => {
    const active = new AbortController();
    unread.current = active;
    setQuestion(undefined);
    setError("");
    controller.readQuestion(item, active.signal).then(value => {
      if (!active.signal.aborted) setQuestion(value);
    }).catch(() => {
      if (!active.signal.aborted) setError(t("无法读取此提问，可能已失效。", "This question could not be loaded and may have expired."));
    });
    return () => active.abort();
  }, [controller, item, retry, t]);

  async function submit() {
    const request = unread.current;
    if (!request || request.signal.aborted || sending.current || !canAnswer || question?.state !== "open") return;
    const body = pending.current?.body ?? answer.trim();
    if (!body || new TextEncoder().encode(body).length > 16 * 1024) return;
    const queued = pending.current ?? { id: newRequestID("answer"), body };
    pending.current = queued;
    sending.current = true;
    setBusy(true);
    setError("");
    try {
      await controller.answerQuestion(item, queued.body, queued.id, request.signal);
      if (!request.signal.aborted) settled();
    } catch (failure) {
      // An unavailable response can follow a committed write. Retry with the same request ID.
      if (!(failure instanceof ActionInboxError && failure.kind === "failed") &&
          !writeMayHaveCommitted(failure)) pending.current = undefined;
      if (!request.signal.aborted) setError(pending.current
        ? t("答复结果待确认。可使用原请求重试。", "The answer may have been saved. Retry the original request.")
        : t("无法提交答复。请确认提问仍可处理。", "Could not save the answer. Check that the question is still actionable."));
    } finally {
      sending.current = false;
      if (!request.signal.aborted) setBusy(false);
    }
  }
  return <Stack component="section" spacing={1.25}>
    <Typography variant="subtitle2">{t("Agent 提问", "Agent question")}</Typography>
    <LoadFeedback loading={!question && !error} error={error || undefined} retry={!question ? () => setRetry(value => value + 1) : undefined} />
    {question && <>
      <Typography variant="body2" sx={{ whiteSpace: "pre-wrap", overflowWrap: "anywhere" }}>{question.body}</Typography>
      {question.answer && <Typography variant="body2" sx={{ whiteSpace: "pre-wrap", overflowWrap: "anywhere" }}>{question.answer}</Typography>}
      {question.state !== "open" && <Alert severity="info">{t("此提问已处理或失效。", "This question is resolved or no longer actionable.")}</Alert>}
      {canAnswer && question.state === "open" && <>
        <TextField label={t("答复", "Answer")} multiline minRows={3} value={answer} disabled={busy || Boolean(pending.current)}
          onChange={event => setAnswer(event.target.value)} />
        <Button variant="contained" sx={{ alignSelf: "flex-start" }} disabled={busy || !answer.trim()}
          onClick={() => void submit()}>{pending.current ? t("重试原答复", "Retry original answer") : t("提交答复", "Submit answer")}</Button>
      </>}
    </>}
  </Stack>;
}
