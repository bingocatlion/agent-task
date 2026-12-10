import { useEffect, useRef, useState } from "react";
import type { FormEvent } from "react";
import {
  Alert,
  Box,
  Button,
  Dialog,
  DialogActions,
  DialogContent,
  DialogTitle,
  MenuItem,
  Stack,
  TextField,
  Typography,
} from "@mui/material";
import { invoke } from "@tauri-apps/api/core";
import { MantisSdkError } from "@mantis/sdk";
import type { HubAgent, HubAgentScope, HubApi, HubIdentity } from "@mantis/sdk";
import { hubConnection, hubMCPURL, mcpConfig, mcpConfigPaths, probeMCP } from "./mcpConnection";
import type { MCPClient, MCPMode } from "./mcpConnection";
import { clearPendingMCPIdentity, readPendingMCPIdentity, storePendingMCPIdentity } from "./mcpIdentityJournal";
import type { PendingMCPIdentity } from "./mcpIdentityJournal";
import type { ReviewScope } from "./reviewWriteJournal";
import { newRequestID, writeMayHaveCommitted } from "./taskPresentation";

const scopes: Record<HubAgentScope, string> = { read: "只读", write: "读写", admin: "项目管理" };

export function MCPConnectionWizard({
  api,
  base,
  desktop,
  project,
  agents,
  session,
  close,
  onIssued,
}: {
  api: HubApi;
  base: string;
  desktop: boolean;
  project: string;
  agents: HubAgent[];
  session: ReviewScope;
  close: () => void;
  onIssued: () => void;
}) {
  const connection = hubConnection(base);
  const [target, setTarget] = useState("new");
  const [name, setName] = useState("");
  const [role, setRole] = useState<"agent" | "reviewer">("agent");
  const [scope, setScope] = useState<HubAgentScope>("read");
  const existing = agents.find((item) => item.agent_id === target && item.state !== "disabled");
  const [identity, setIdentity] = useState<HubIdentity>();
  const [issued, setIssued] = useState<PendingMCPIdentity>();
  const [pendingIdentity, setPendingIdentity] = useState(() => readPendingMCPIdentity(session, project));
  const [exposed, setExposed] = useState(false);
  const [token, setToken] = useState("");
  const [client, setClient] = useState<MCPClient>("Codex");
  const [mode, setMode] = useState<MCPMode>("HTTP");
  const [transports, setTransports] = useState<string[]>([]);
  const [mcpURL, setMCPURL] = useState("");
  const [command, setCommand] = useState("mantis-hub");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [result, setResult] = useState("");
  const [copied, setCopied] = useState(false);
  const check = useRef<AbortController | null>(null);
  const testButton = useRef<HTMLButtonElement>(null);
  const restoreTestFocus = useRef(false);

  useEffect(() => {
    const pending = new AbortController();
    if (connection.safe) {
      void api
        .capabilities({ signal: pending.signal })
        .then((capabilities) => {
          if (pending.signal.aborted) return;
          const offersHTTP = capabilities.mcp_transports.includes("streamable-http");
          setMCPURL(hubMCPURL(connection.base, capabilities));
          setTransports(capabilities.mcp_transports);
          if (!offersHTTP && capabilities.mcp_transports.includes("stdio")) setMode("stdio");
        })
        .catch(() => {
          if (!pending.signal.aborted) setError("无法读取 Hub MCP 能力。请关闭向导后重试。");
        });
      if (desktop) {
        void invoke<string>("local_cli_path")
          .then((path) => {
            if (!pending.signal.aborted) setCommand(path);
          })
          .catch(() => {});
      }
    }
    return () => {
      pending.abort();
      check.current?.abort();
    };
  }, [api, connection.base, connection.safe, desktop]);

  useEffect(() => {
    if (!busy && restoreTestFocus.current) {
      restoreTestFocus.current = false;
      testButton.current?.focus({ preventScroll: true });
    }
  }, [busy]);

  const snippet = mcpURL ? mcpConfig(client, mode, connection.base, mcpURL, command) : "";
  const available = transports.includes("streamable-http") || transports.includes("stdio");
  const ready = connection.safe && available && !!mcpURL;
  const canContinue = ready && (target === "new" ? !!name.trim() : !!existing);

  async function next(event: FormEvent) {
    event.preventDefault();
    if (!canContinue || busy || pendingIdentity) return;
    setError("");
    if (existing) {
      setIdentity(existing);
      return;
    }
    const command: PendingMCPIdentity = {
      project, name: name.trim(), reviewer: role === "reviewer", scope: role === "reviewer" ? "read" : scope,
      requestId: newRequestID("mcp-identity"),
    };
    storePendingMCPIdentity(session, command);
    setPendingIdentity(command);
    await issue(command);
  }

  async function issue(command: PendingMCPIdentity) {
    if (busy || !ready) return;
    setError("");
    setBusy(true);
    try {
      const created =
        command.reviewer
          ? await api.createReviewer(command.project, command.name, command.requestId)
          : await api.createAgent(command.project, command.name, command.scope, command.requestId);
      if (created?.project !== command.project || created.name !== command.name || created.owner ||
        created.scope !== command.scope || Boolean(created.reviewer) !== command.reviewer ||
        typeof created.agent_id !== "string" || !created.agent_id ||
        typeof created.token !== "string" || !created.token || !Number.isFinite(Date.parse(created.expires_at))) {
        throw new MantisSdkError("protocol", "签发应答与原身份请求不一致。");
      }
      const { token: credential, ...createdIdentity } = created;
      setIdentity(createdIdentity);
      setToken(credential);
      setIssued(command);
      onIssued();
    } catch (err) {
      if (writeMayHaveCommitted(err)) {
        setError("凭证签发结果待确认。请重试原签发请求。");
      } else {
        clearPendingMCPIdentity(session, command);
        setPendingIdentity(undefined);
        setError(err instanceof Error ? err.message : "凭证签发失败。");
      }
    } finally {
      setBusy(false);
    }
  }

  function closeWizard() {
    if (issued) clearPendingMCPIdentity(session, issued);
    close();
  }

  async function testConnection() {
    if (!identity || !token.trim() || !connection.safe || !mcpURL || busy) return;
    const pending = new AbortController();
    const timeout = window.setTimeout(() => pending.abort(), 10000);
    check.current = pending;
    setBusy(true);
    setError("");
    setResult("");
    try {
      const info = await probeMCP(
        mcpURL,
        desktop,
        token.trim(),
        {
          agentID: identity.agent_id,
          project,
          scope: identity.scope,
          reviewer: Boolean(identity.reviewer),
        },
        pending.signal,
      );
      const access = identity.reviewer ? "Reviewer · 只读与独立审核" : scopes[identity.scope ?? "read"];
      setResult(`HTTP MCP 已连通 · ${access} · ${info.tools} 个可用工具`);
    } catch (err) {
      setError(
        pending.signal.aborted ? "Hub MCP 检查超时。" : err instanceof Error ? err.message : "Hub MCP 检查失败。",
      );
    } finally {
      window.clearTimeout(timeout);
      check.current = null;
      restoreTestFocus.current = true;
      setBusy(false);
    }
  }

  async function copyConfig() {
    setCopied(false);
    try {
      await navigator.clipboard.writeText(snippet);
      setCopied(true);
    } catch {
      setError("浏览器无法写入剪贴板。可手动选择并复制配置片段。");
    }
  }

  function changeClient(value: MCPClient) {
    setClient(value);
    setCopied(false);
  }

  function changeMode(value: MCPMode) {
    setMode(value);
    setCopied(false);
  }

  return (
    <Dialog
      open
      onClose={() => !busy && closeWizard()}
      fullWidth
      maxWidth="sm"
      aria-labelledby="mcp-connection-title"
      slotProps={{ paper: { sx: { m: { xs: 2, sm: 4 }, width: { xs: "calc(100% - 32px)", sm: undefined } } } }}
    >
      <DialogTitle id="mcp-connection-title">MCP 接入向导</DialogTitle>
      {!identity ? (
        <Box component="form" onSubmit={next} sx={{ display: "flex", flexDirection: "column", minHeight: 0 }}>
          <DialogContent dividers>
            <Stack spacing={2} sx={{ pt: 0.5 }}>
              {error && <Alert severity="error">{error}</Alert>}
              {!connection.safe && <Alert severity="warning">远程 Hub 需要 HTTPS 才能传输 Agent 凭证。</Alert>}
              <TextField label="接入项目" value={project} slotProps={{ input: { readOnly: true } }} />
              <Typography variant="body2" color="text.secondary" sx={{ overflowWrap: "anywhere" }}>
                {connection.base} · {connection.security}
              </Typography>
              {pendingIdentity ? (
                <Alert severity="warning">
                  等待确认「{pendingIdentity.name}」的凭证签发 · {pendingIdentity.reviewer ? "Reviewer" : scopes[pendingIdentity.scope]}
                </Alert>
              ) : (
                <>
                  <TextField
                    select
                    label="选择身份"
                    value={target}
                    disabled={busy}
                    onChange={(event) => setTarget(event.target.value)}
                  >
                    <MenuItem value="new">新建身份</MenuItem>
                    {agents
                      .filter((item) => item.state !== "disabled")
                      .map((item) => (
                        <MenuItem key={item.agent_id} value={item.agent_id}>
                          {item.name}
                        </MenuItem>
                      ))}
                  </TextField>
                  {target === "new" ? (
                    <>
                      <TextField
                        required
                        label="身份名称"
                        value={name}
                        autoComplete="off"
                        disabled={busy}
                        onChange={(event) => setName(event.target.value)}
                        slotProps={{ htmlInput: { maxLength: 128 } }}
                      />
                      <TextField
                        select
                        label="角色"
                        value={role}
                        disabled={busy}
                        onChange={(event) => setRole(event.target.value as typeof role)}
                      >
                        <MenuItem value="agent">Agent</MenuItem>
                        <MenuItem value="reviewer">Reviewer</MenuItem>
                      </TextField>
                      {role === "agent" ? (
                        <TextField
                          select
                          label="权限"
                          value={scope}
                          disabled={busy}
                          onChange={(event) => setScope(event.target.value as HubAgentScope)}
                        >
                          {Object.entries(scopes).map(([key, label]) => (
                            <MenuItem key={key} value={key}>
                              {label}
                            </MenuItem>
                          ))}
                        </TextField>
                      ) : (
                        <Typography variant="body2" color="text.secondary">
                          Reviewer 可读取项目并独立审核提交。
                        </Typography>
                      )}
                    </>
                  ) : (
                    <TextField
                      label="当前权限"
                      value={
                        existing?.reviewer ? "Reviewer · 只读与独立审核" : existing?.scope ? scopes[existing.scope] : ""
                      }
                      slotProps={{ input: { readOnly: true } }}
                    />
                  )}
                </>
              )}
            </Stack>
          </DialogContent>
          <DialogActions>
            <Button onClick={closeWizard} disabled={busy}>
              关闭
            </Button>
            {pendingIdentity ? (
              <Button variant="contained" loading={busy} disabled={!ready} onClick={() => void issue(pendingIdentity)}>
                重试原签发请求
              </Button>
            ) : (
              <Button type="submit" variant="contained" loading={busy} disabled={!canContinue}>
                {target === "new" ? "签发并生成配置" : "生成配置"}
              </Button>
            )}
          </DialogActions>
        </Box>
      ) : (
        <>
          <DialogContent dividers>
            <Stack spacing={2} sx={{ pt: 0.5 }}>
              {error && <Alert severity="error">{error}</Alert>}
              <Typography variant="body2">
                {project} · {identity.name} · {identity.reviewer ? "Reviewer" : scopes[identity.scope ?? "read"]}
              </Typography>
              <Stack direction={{ xs: "column", sm: "row" }} spacing={1.5}>
                <TextField
                  select
                  fullWidth
                  label="客户端"
                  value={client}
                  onChange={(event) => changeClient(event.target.value as MCPClient)}
                >
                  {Object.keys(mcpConfigPaths).map((item) => (
                    <MenuItem value={item} key={item}>
                      {item}
                    </MenuItem>
                  ))}
                </TextField>
                <TextField
                  select
                  fullWidth
                  label="连接方式"
                  value={mode}
                  onChange={(event) => changeMode(event.target.value as MCPMode)}
                >
                  <MenuItem value="HTTP" disabled={!transports.includes("streamable-http")}>
                    HTTP
                  </MenuItem>
                  <MenuItem value="stdio" disabled={!transports.includes("stdio")}>
                    stdio
                  </MenuItem>
                </TextField>
              </Stack>
              <Stack spacing={0.5}>
                <Typography variant="body2" sx={{ overflowWrap: "anywhere" }}>
                  {mode === "HTTP" ? mcpURL : connection.base} · {connection.security}
                </Typography>
                <Typography variant="body2" color="text.secondary">
                  合并到 <code>{mcpConfigPaths[client]}</code>，并在客户端环境设置 <code>MANTIS_TOKEN</code>。
                </Typography>
                {desktop && (
                  <Typography variant="body2" color="text.secondary">
                    桌面服务重启后可能更换端口。届时请重新生成配置。
                  </Typography>
                )}
              </Stack>
              <TextField
                label="MCP 配置片段"
                multiline
                minRows={4}
                maxRows={10}
                value={snippet}
                slotProps={{ input: { readOnly: true, sx: { fontFamily: "monospace", fontSize: "0.8rem" } } }}
              />
              <Stack direction="row" spacing={1} sx={{ alignItems: "center", flexWrap: "wrap" }}>
                <Button variant="outlined" onClick={() => void copyConfig()}>
                  复制配置
                </Button>
                {copied && (
                  <Typography variant="body2" role="status" color="success.main">
                    配置已复制
                  </Typography>
                )}
              </Stack>
              {issued ? (
                <>
                  <Typography variant="body2">新 Token 仅在此处显示</Typography>
                  <Stack direction={{ xs: "column", sm: "row" }} spacing={1}>
                    <TextField
                      fullWidth
                      label="新 Agent Token"
                      type={exposed ? "text" : "password"}
                      value={token}
                      autoComplete="off"
                      slotProps={{ input: { readOnly: true } }}
                    />
                    <Button onClick={() => setExposed(!exposed)} sx={{ flexShrink: 0 }}>
                      {exposed ? "隐藏 Token" : "显示 Token"}
                    </Button>
                  </Stack>
                </>
              ) : (
                <TextField
                  label="测试用 Agent Token"
                  type="password"
                  value={token}
                  autoComplete="off"
                  disabled={busy}
                  onChange={(event) => {
                    setToken(event.target.value);
                    setResult("");
                    setError("");
                  }}
                />
              )}
              {result && (
                <Alert severity="success" role="status">
                  {result}
                </Alert>
              )}
              {mode === "stdio" && (
                <Typography variant="body2" color="text.secondary">
                  只读测试检查 Hub 的 HTTP MCP。stdio 由客户端启动。
                </Typography>
              )}
            </Stack>
          </DialogContent>
          <DialogActions>
            <Button onClick={closeWizard} disabled={busy}>
              关闭
            </Button>
            <Button
              ref={testButton}
              variant="contained"
              loading={busy}
              disabled={!token.trim() || !transports.includes("streamable-http")}
              onClick={() => void testConnection()}
            >
              测试 Hub 连接
            </Button>
          </DialogActions>
        </>
      )}
    </Dialog>
  );
}
