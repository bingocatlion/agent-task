// SPDX-License-Identifier: GPL-3.0-only
import { useEffect, useRef, useState } from "react";
import { Alert, Button, Card, CardContent, Chip, Dialog, DialogActions, DialogContent, DialogTitle, MenuItem, Stack, TextField, Typography } from "@mui/material";
import { MantisSdkError } from "@mantis/sdk";
import type { HubAgentRegistration, HubAgentScope, HubApi, HubEnrollmentCode } from "@mantis/sdk";
import { clearRegistrationWrite, loadRegistrationWrites, storeRegistrationWrite } from "./registrationWriteJournal";
import type { RegistrationWrite } from "./registrationWriteJournal";
import type { ReviewScope } from "./reviewWriteJournal";
import { message, newRequestID, writeMayHaveCommitted } from "./taskPresentation";

const stateLabels: Record<HubAgentRegistration["state"], string> = {
  pending: "待批准",
  approved: "已批准",
  rejected: "已拒绝",
  expired: "已过期",
  claimed: "已领取凭证",
};
const scopeLabels: Record<HubAgentScope, string> = { read: "只读", write: "读写", admin: "项目管理" };

export function AgentRegistrationDialog({ api, project, session, eventHead, close }: {
  api: HubApi;
  project: string;
  session: ReviewScope;
  eventHead?: number;
  close: () => void;
}) {
  const [records, setRecords] = useState<HubAgentRegistration[]>();
  const [pending, setPending] = useState(() => loadRegistrationWrites(session, project));
  const [scope, setScope] = useState<HubAgentScope>(pending.invite?.scope ?? "write");
  const [invitation, setInvitation] = useState<HubEnrollmentCode>();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [revision, setRevision] = useState(0);
  const inFlight = useRef(false);

  useEffect(() => {
    const controller = new AbortController();
    void api.agentRegistrations(project, { signal: controller.signal }).then(items => {
      if (!controller.signal.aborted) setRecords(items);
    }).catch(failure => {
      if (!controller.signal.aborted) setError(failure instanceof Error ? failure.message : "读取待批准注册失败。");
    });
    return () => controller.abort();
  }, [api, project, eventHead, revision]);

  async function submit(command: RegistrationWrite) {
    if (inFlight.current) return;
    inFlight.current = true;
    storeRegistrationWrite(session, project, command);
    setPending(previous => ({ ...previous, [command.kind]: command }));
    setBusy(true);
    setError("");
    function complete() {
      clearRegistrationWrite(session, project, command);
      setPending(previous => ({ ...previous, [command.kind]: undefined }));
    }
    try {
      if (command.kind === "invite") {
        setInvitation(undefined);
        const issued = await api.createApprovalEnrollment(project, command.scope, command.requestId);
        if (typeof issued?.code !== "string" || !issued.code.startsWith("enroll_") ||
          typeof issued.expires_at !== "string" || !Number.isFinite(Date.parse(issued.expires_at))) {
          throw new MantisSdkError("protocol", "注册码应答不完整。");
        }
        setInvitation(issued);
      } else {
        const updated = await api.decideRegistration(project, command.registration, command.decision, command.requestId);
        if (updated?.registration_id !== command.registration || updated.project !== project ||
          updated.state !== (command.decision === "approve" ? "approved" : "rejected")) {
          throw new MantisSdkError("protocol", "注册审批应答与原请求不一致。");
        }
        setRecords(previous => previous?.map(item => item.registration_id === command.registration && item.state === "pending" ? updated : item));
        setRevision(previous => previous + 1);
      }
      complete();
    } catch (failure) {
      if (!writeMayHaveCommitted(failure)) complete();
      setError(message(failure));
    } finally {
      inFlight.current = false;
      setBusy(false);
    }
  }

  const retryInvitation = pending.invite;
  const retryDecision = pending.decision;
  const applicant = records?.find(item => item.registration_id === retryDecision?.registration)?.name ?? retryDecision?.registration;

  return (
    <Dialog open onClose={busy ? undefined : close} fullWidth maxWidth="sm" aria-labelledby="agent-registration-title">
      <DialogTitle id="agent-registration-title">Agent 注册审批</DialogTitle>
      <DialogContent dividers>
        <Stack spacing={1.5}>
          {error && <Alert severity="error">{error}</Alert>}
          <Stack direction={{ xs: "column", sm: "row" }} spacing={1}>
            <TextField id="registration-scope" select fullWidth label="注册权限" value={scope}
              disabled={busy || !!retryInvitation} onChange={event => setScope(event.target.value as HubAgentScope)}>
              {Object.entries(scopeLabels).map(([value, label]) => <MenuItem key={value} value={value}>{label}</MenuItem>)}
            </TextField>
            <Button variant="contained" sx={{ flexShrink: 0 }} disabled={busy || !!retryInvitation}
              onClick={() => void submit({ kind: "invite", scope, requestId: newRequestID("registration") })}>
              生成注册码
            </Button>
          </Stack>
          {retryInvitation && <Alert severity="warning" action={(
            <Button color="inherit" size="small" disabled={busy} onClick={() => void submit(retryInvitation)}>取回原注册码</Button>
          )}>{scopeLabels[retryInvitation.scope]}注册码的签发结果待核对。</Alert>}
          {invitation && <Stack spacing={0.5}>
            <TextField label="一次性注册码" value={invitation.code} slotProps={{ input: { readOnly: true } }} />
            <Typography variant="caption">到期时间 {new Date(invitation.expires_at).toLocaleString("zh-CN")}</Typography>
          </Stack>}
          {retryDecision && <Alert severity="warning" action={(
            <Button color="inherit" size="small" disabled={busy} onClick={() => void submit(retryDecision)}>重试原审批</Button>
          )}>申请 {applicant} 的{retryDecision.decision === "approve" ? "批准" : "拒绝"}结果待核对。</Alert>}
          {records?.length === 0 && <Typography color="text.secondary">暂无注册申请</Typography>}
          {records?.map(item => (
            <Card key={item.registration_id} component="article" aria-label={item.name} variant="outlined">
              <CardContent>
                <Stack spacing={1}>
                  <Stack direction="row" spacing={1} sx={{ alignItems: "center", flexWrap: "wrap" }}>
                    <Typography variant="subtitle2" sx={{ overflowWrap: "anywhere" }}>{item.name}</Typography>
                    <Chip label={stateLabels[item.state]} size="small" />
                  </Stack>
                  <Typography variant="caption">{scopeLabels[item.scope]} · 到期 {new Date(item.expires_at).toLocaleString("zh-CN")}</Typography>
                  {item.state === "pending" && <Stack direction="row" spacing={1}>
                    <Button size="small" disabled={busy || !!retryDecision} onClick={() => void submit({ kind: "decision",
                      registration: item.registration_id, decision: "approve", requestId: newRequestID("registration") })}>批准</Button>
                    <Button size="small" color="error" disabled={busy || !!retryDecision} onClick={() => void submit({ kind: "decision",
                      registration: item.registration_id, decision: "reject", requestId: newRequestID("registration") })}>拒绝</Button>
                  </Stack>}
                </Stack>
              </CardContent>
            </Card>
          ))}
        </Stack>
      </DialogContent>
      <DialogActions><Button disabled={busy} onClick={close}>关闭</Button></DialogActions>
    </Dialog>
  );
}
