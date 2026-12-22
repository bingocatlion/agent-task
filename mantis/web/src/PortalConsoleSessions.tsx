// SPDX-License-Identifier: GPL-3.0-only
import { useCallback, useEffect, useId, useRef, useState } from "react";
import {
  Alert, Box, Button, Chip, Dialog, DialogActions, DialogContent, DialogTitle, List, ListItem,
  Stack, TextField, Typography,
} from "@mui/material";
import { LoadFeedback, useShell } from "./Shell";
import { errorText, useQuery } from "./execution/query";
import {
  issuePortalConsoleSession, listPortalConsoleSessions, revokePortalConsoleSession, webBase,
} from "./portal";
import type { PortalConsoleSession } from "./portal";

export function PortalConsoleSessions({ project }: { project: string }) {
  const { t } = useShell();
  const [open, setOpen] = useState(false);
  return <>
    <Button onClick={() => setOpen(true)}>{t("控制台凭据", "Console credentials")}</Button>
    {open && <ConsoleSessionDialog project={project} close={() => setOpen(false)} />}
  </>;
}

function ConsoleSessionDialog({ project, close }: { project: string; close(): void }) {
  const { t } = useShell();
  const title = useId();
  const [pages, setPages] = useState<(string | undefined)[]>([undefined]);
  const after = pages.at(-1);
  const load = useCallback((signal: AbortSignal) => listPortalConsoleSessions(project, after, signal), [project, after]);
  const page = useQuery(load);
  const pending = useRef<AbortController | undefined>(undefined);
  const requestId = useRef<string | undefined>(undefined);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");
  const [credential, setCredential] = useState<{ id: string; token: string }>();
  useEffect(() => () => pending.current?.abort(), []);

  async function mutate(action: (signal: AbortSignal) => Promise<void>) {
    if (pending.current) return;
    const controller = new AbortController();
    pending.current = controller;
    setBusy(true);
    setError("");
    setNotice("");
    try {
      await action(controller.signal);
      if (controller.signal.aborted) return;
      setPages([undefined]);
      page.refresh();
    } catch (failure) {
      if (!controller.signal.aborted) setError(errorText(failure) ?? t("操作失败，请重试。", "The request failed. Try again."));
    } finally {
      pending.current = undefined;
      if (!controller.signal.aborted) setBusy(false);
    }
  }

  function issue() {
    void mutate(async signal => {
      setCredential(undefined);
      const id = requestId.current ?? crypto.randomUUID();
      requestId.current = id;
      const issued = await issuePortalConsoleSession(project, id, signal);
      signal.throwIfAborted();
      requestId.current = undefined;
      if (issued.token) setCredential({ id: issued.session.id, token: issued.token });
      else setNotice(t("此凭据已签发。如未保存，可以撤销对应会话并重新签发。", "This credential was already issued. If you did not save it, revoke its session and issue a new one."));
    });
  }

  function revoke(id: string) {
    void mutate(async signal => {
      await revokePortalConsoleSession(project, id, signal);
      signal.throwIfAborted();
      setCredential(value => value?.id === id ? undefined : value);
      setNotice(t("凭据已撤销。", "Credential revoked."));
    });
  }

  const labels: Record<PortalConsoleSession["state"], string> = {
    active: t("有效", "Active"),
    expired: t("已到期", "Expired"),
    revoked: t("已撤销", "Revoked"),
    inactive: t("已失效", "Inactive"),
  };
  const next = page.value?.next_cursor;
  return <Dialog open fullWidth maxWidth="sm" onClose={close} aria-labelledby={title}>
    <DialogTitle id={title}>{t("控制台凭据", "Console credentials")}</DialogTitle>
    <DialogContent dividers>
      <Stack spacing={2}>
        <Typography variant="body2" color="text.secondary">
          {t("为当前项目签发短期凭据。关闭窗口后，凭据不会再次显示。", "Issue a short-lived credential for this project. It will no longer be shown after you close this window.")}
        </Typography>
        <Box><Button variant="contained" onClick={issue} disabled={busy || !page.value}>{t("签发凭据", "Issue credential")}</Button></Box>
        {error && <Alert severity="error">{error}</Alert>}
        {notice && <Alert severity="info">{notice}</Alert>}
        {credential && <Stack spacing={1}>
          <TextField label={t("MCP 地址", "MCP URL")} value={`${webBase}/mcp`} slotProps={{ input: { readOnly: true } }} />
          <TextField label={t("新凭据", "New credential")} value={credential.token} type="password"
            autoComplete="off" slotProps={{ input: { readOnly: true } }} />
          <Box><Button onClick={async () => {
            try {
              await navigator.clipboard.writeText(credential.token);
              setNotice(t("凭据已复制。", "Credential copied."));
            } catch {
              setError(t("复制失败，请检查浏览器的剪贴板权限。", "Copy failed. Check the browser clipboard permissions."));
            }
          }}>{t("复制凭据", "Copy credential")}</Button></Box>
        </Stack>}
        <LoadFeedback loading={page.loading} error={errorText(page.error)} retry={page.refresh} />
        {page.value?.sessions.length === 0 && <Typography variant="body2" color="text.secondary">
          {t("当前项目暂无控制台会话。", "No console sessions in this project.")}
        </Typography>}
        {page.value && page.value.sessions.length > 0 && <List disablePadding>
          {page.value.sessions.map(item => <ListItem key={item.id} disableGutters divider>
            <Stack direction="row" spacing={1.5} sx={{ alignItems: "center", width: "100%" }}>
              <Box sx={{ flex: 1, minWidth: 0 }}>
                <Typography noWrap title={item.session_id}>{item.session_id}</Typography>
                <Typography variant="caption" color="text.secondary">
                  {t("到期", "Expires")} {new Date(item.expires_at).toLocaleString()}
                </Typography>
              </Box>
              <Chip size="small" label={labels[item.state]} />
              {item.state === "active" && <Button size="small" disabled={busy} onClick={() => revoke(item.id)}>{t("撤销", "Revoke")}</Button>}
            </Stack>
          </ListItem>)}
        </List>}
        {(pages.length > 1 || next) && <Stack direction="row" sx={{ justifyContent: "space-between" }}>
          <Button disabled={busy || pages.length <= 1} onClick={() => setPages(value => value.slice(0, -1))}>{t("上一页", "Previous")}</Button>
          <Button disabled={busy || !next} onClick={() => { if (next) setPages(value => [...value, next]); }}>{t("下一页", "Next")}</Button>
        </Stack>}
      </Stack>
    </DialogContent>
    <DialogActions><Button onClick={close}>{t("关闭", "Close")}</Button></DialogActions>
  </Dialog>;
}
