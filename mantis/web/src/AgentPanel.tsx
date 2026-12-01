import { useState } from "react";
import type { FormEvent } from "react";
import { Alert, Box, Button, Card, CardContent, Chip, Dialog, DialogActions, DialogContent, DialogTitle, MenuItem, Stack, TextField, Typography } from "@mui/material";
import type { HubAgent, HubAgentScope, HubApi, HubIssuedAgent, HubTask } from "@mantis/sdk";

type Intent = { action: "issue" } | { action: "rotate" | "revoke"; agent: HubAgent };
const dateTime = (value?: string) => value ? new Date(value).toLocaleString("zh-CN") : "—";

export const presenceLabels: Record<string, string> = {
  online: "在线",
  doing: "执行中",
  offline: "离线",
  disabled: "已停用",
};

export function AgentPanel({ api, project, owner, agents, tasks }: {
  api: HubApi;
  project: string;
  owner: boolean;
  agents: HubAgent[];
  tasks: HubTask[];
}) {
  const [intent, setIntent] = useState<Intent>();
  const [issued, setIssued] = useState<HubIssuedAgent>();
  const [name, setName] = useState("");
  const [scope, setScope] = useState<HubAgentScope>("write");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");

  function begin(next: Intent) {
    setError("");
    setIntent(next);
  }
  async function confirm(event: FormEvent) {
    event.preventDefault();
    if (!owner || !intent || busy) return;
    setError("");
    setBusy(true);
    try {
      switch (intent.action) {
        case "issue":
          setIssued(await api.createAgent(project, name.trim(), scope));
          setName("");
          break;
        case "rotate":
          setIssued(await api.rotateAgent(intent.agent.agent_id));
          break;
        case "revoke":
          await api.revokeAgent(intent.agent.agent_id);
          break;
      }
      setIntent(undefined);
    } catch (err) {
      setError(err instanceof Error ? err.message : "凭证操作失败。");
    } finally {
      setBusy(false);
    }
  }
  const title = intent?.action === "issue" ? "签发 Agent 凭证" : intent?.action === "rotate" ? "轮换凭证" : "撤销凭证";

  return (
    <Stack spacing={1.25}>
      {owner && <Box><Button variant="outlined" onClick={() => begin({ action: "issue" })}>签发凭证</Button></Box>}
      {agents.length === 0 && <Typography color="text.secondary">暂无 Agent</Typography>}
      {agents.map((agent) => (
        <Card component="article" aria-label={agent.name} variant="outlined" key={agent.agent_id}>
          <CardContent>
            <Stack direction="row" spacing={1} sx={{ alignItems: "center" }}>
              <Typography variant="subtitle2">{agent.name}</Typography>
              <Chip label={presenceLabels[agent.state] ?? agent.state} size="small" />
            </Stack>
            <Typography variant="body2" color="text.secondary">
              {[agent.machine, agent.model, agent.scope].filter(Boolean).join(" · ")}
            </Typography>
            <Typography variant="body2">当前任务 {tasks.find((item) => item.id === agent.task_id)?.title ?? "—"}</Typography>
            <Typography variant="caption" color="text.secondary">
              最后心跳 {dateTime(agent.last_heartbeat_at)} · 最近访问 {dateTime(agent.last_used_at)} · 到期 {dateTime(agent.expires_at)}
            </Typography>
            {owner && (
              <Stack direction="row" spacing={1} sx={{ mt: 1 }}>
                <Button size="small" onClick={() => begin({ action: "rotate", agent })}>轮换</Button>
                <Button color="error" size="small" disabled={agent.state === "disabled"} onClick={() => begin({ action: "revoke", agent })}>撤销</Button>
              </Stack>
            )}
          </CardContent>
        </Card>
      ))}
      <Dialog open={!!intent} onClose={() => !busy && setIntent(undefined)} fullWidth maxWidth="xs" aria-labelledby="credential-action-title">
        <Box component="form" onSubmit={confirm}>
          <DialogTitle id="credential-action-title">{title}</DialogTitle>
          <DialogContent dividers>
            <Stack spacing={1.25}>
              {error && <Alert severity="error">{error}</Alert>}
              {intent?.action === "issue" ? (
                <>
                  <TextField required label="Agent 名称" value={name} onChange={(event) => setName(event.target.value)} />
                  <TextField select label="凭证权限" value={scope} onChange={(event) => setScope(event.target.value as HubAgentScope)}>
                    <MenuItem value="read">只读</MenuItem>
                    <MenuItem value="write">读写</MenuItem>
                    <MenuItem value="admin">项目管理</MenuItem>
                  </TextField>
                </>
              ) : intent && (
                <Typography variant="body2">
                  {intent.agent.name} 的旧 Token 将立即失效。{intent.action === "revoke" && "该 Agent 的在途派发将进入取消确认。"}
                </Typography>
              )}
            </Stack>
          </DialogContent>
          <DialogActions>
            <Button onClick={() => setIntent(undefined)} disabled={busy}>取消</Button>
            <Button type="submit" color={intent?.action === "revoke" ? "error" : "primary"} disabled={busy || (intent?.action === "issue" && !name.trim())}>
              {intent?.action === "issue" ? "签发" : intent?.action === "rotate" ? "确认轮换" : "确认撤销"}
            </Button>
          </DialogActions>
        </Box>
      </Dialog>
      <Dialog open={!!issued} onClose={() => setIssued(undefined)} fullWidth maxWidth="sm" aria-labelledby="issued-credential-title">
        <DialogTitle id="issued-credential-title">保存访问 Token</DialogTitle>
        <DialogContent dividers>
          <Stack spacing={1.5}>
            <Typography variant="body2">关闭窗口后无法再次查看这份凭证。</Typography>
            <TextField label="访问 Token" value={issued?.token ?? ""} fullWidth slotProps={{ input: { readOnly: true } }} />
          </Stack>
        </DialogContent>
        <DialogActions>
          <Button onClick={() => setIssued(undefined)}>关闭</Button>
        </DialogActions>
      </Dialog>
    </Stack>
  );
}
