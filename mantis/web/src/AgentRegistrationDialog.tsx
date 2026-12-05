// SPDX-License-Identifier: GPL-3.0-only
import { useEffect, useRef, useState } from "react";
import { Alert, Button, Card, CardContent, Chip, Dialog, DialogActions, DialogContent, DialogTitle, MenuItem, Stack, TextField, Typography } from "@mui/material";
import { MantisSdkError } from "@mantis/sdk";
import type { HubAgentRegistration, HubAgentScope, HubApi, HubEnrollmentCode } from "@mantis/sdk";

const stateLabels: Record<HubAgentRegistration["state"], string> = {
  pending: "待批准",
  approved: "已批准",
  rejected: "已拒绝",
  expired: "已过期",
  claimed: "已领取凭证",
};
const scopeLabels: Record<HubAgentScope, string> = { read: "只读", write: "读写", admin: "项目管理" };

export function AgentRegistrationDialog({ api, project, eventHead, close }: {
  api: HubApi;
  project: string;
  eventHead?: number;
  close: () => void;
}) {
  const [records, setRecords] = useState<HubAgentRegistration[]>();
  const [scope, setScope] = useState<HubAgentScope>("write");
  const [invitation, setInvitation] = useState<HubEnrollmentCode>();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [revision, setRevision] = useState(0);
  const decisionRequests = useRef(new Map<string, string>());
  const invitationRequests = useRef(new Map<string, string>());

  useEffect(() => {
    const controller = new AbortController();
    void api.agentRegistrations(project, { signal: controller.signal }).then(items => {
      if (!controller.signal.aborted) setRecords(items);
    }).catch(failure => {
      if (!controller.signal.aborted) setError(failure instanceof Error ? failure.message : "读取待批准注册失败。");
    });
    return () => controller.abort();
  }, [api, project, eventHead, revision]);

  async function run(action: () => Promise<void>) {
    if (busy) return;
    setBusy(true);
    setError("");
    try {
      await action();
    } catch (failure) {
      setError(failure instanceof Error ? failure.message : "注册操作失败。");
    } finally {
      setBusy(false);
    }
  }

  function decide(id: string, decision: "approve" | "reject") {
    void run(async () => {
      const key = `${project}/${id}/${decision}`;
      const requestId = decisionRequests.current.get(key) ?? crypto.randomUUID();
      decisionRequests.current.set(key, requestId);
      const updated = await api.decideRegistration(project, id, decision, requestId);
      decisionRequests.current.delete(key);
      setRecords(previous => previous?.map(item => item.registration_id === id ? updated : item));
      setRevision(previous => previous + 1);
    });
  }

  function issueInvitation() {
    void run(async () => {
      const key = `${project}/${scope}`;
      const requestId = invitationRequests.current.get(key) ?? crypto.randomUUID();
      invitationRequests.current.set(key, requestId);
      setInvitation(undefined);
      try {
        setInvitation(await api.createApprovalEnrollment(project, scope, requestId));
        invitationRequests.current.delete(key);
      } catch (failure) {
        if (failure instanceof MantisSdkError && failure.code === "CONFLICT") {
          invitationRequests.current.delete(key);
        }
        throw failure;
      }
    });
  }

  return (
    <Dialog open onClose={busy ? undefined : close} fullWidth maxWidth="sm" aria-labelledby="agent-registration-title">
      <DialogTitle id="agent-registration-title">Agent 注册审批</DialogTitle>
      <DialogContent dividers>
        <Stack spacing={1.5}>
          {error && <Alert severity="error">{error}</Alert>}
          <Stack direction={{ xs: "column", sm: "row" }} spacing={1}>
            <TextField id="registration-scope" select fullWidth label="注册权限" value={scope}
              disabled={busy} onChange={event => setScope(event.target.value as HubAgentScope)}>
              {Object.entries(scopeLabels).map(([value, label]) => <MenuItem key={value} value={value}>{label}</MenuItem>)}
            </TextField>
            <Button variant="contained" sx={{ flexShrink: 0 }} disabled={busy}
              onClick={issueInvitation}>
              生成注册码
            </Button>
          </Stack>
          {invitation && <Stack spacing={0.5}>
            <TextField label="一次性注册码" value={invitation.code} slotProps={{ input: { readOnly: true } }} />
            <Typography variant="caption">到期时间 {new Date(invitation.expires_at).toLocaleString("zh-CN")}</Typography>
          </Stack>}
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
                    <Button size="small" disabled={busy} onClick={() => decide(item.registration_id, "approve")}>批准</Button>
                    <Button size="small" color="error" disabled={busy} onClick={() => decide(item.registration_id, "reject")}>拒绝</Button>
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
