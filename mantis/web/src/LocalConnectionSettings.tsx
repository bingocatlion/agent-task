// SPDX-License-Identifier: GPL-3.0-only
import { invoke } from "@tauri-apps/api/core";
import { useEffect, useState } from "react";
import { Alert, Button, Dialog, DialogActions, DialogContent, DialogTitle, Divider, FormControlLabel, Stack, Switch, TextField, Typography } from "@mui/material";
import { useShell } from "./Shell";

type ConnectionInfo = { address: string; data_dir: string; credential_store: "keychain" | "file" };

export function LocalConnectionSettings({ project }: { project?: string }) {
  const { t } = useShell();
  const [open, setOpen] = useState(false);
  return <>
    <Button onClick={() => setOpen(true)}>{t("本地连接", "Local connection")}</Button>
    {open && <LocalConnectionDetails project={project} close={() => setOpen(false)} />}
  </>;
}

function LocalConnectionDetails({ project, close }: { project?: string; close: () => void }) {
  const { t } = useShell();
  const [info, setInfo] = useState<ConnectionInfo>();
  const [token, setToken] = useState("");
  const [error, setError] = useState("");
  const [loading, setLoading] = useState(false);
  useEffect(() => {
    let cancelled = false;
    void invoke<ConnectionInfo>("local_connection_info").then((value) => {
      if (!cancelled) setInfo(value);
    }).catch((failure: unknown) => { if (!cancelled) setError(String(failure)); });
    return () => { cancelled = true; };
  }, []);

  return <Dialog open fullWidth maxWidth="sm" onClose={close} aria-labelledby="local-connection-title">
    <DialogTitle id="local-connection-title">{t("本地连接", "Local connection")}</DialogTitle>
    <DialogContent dividers>
      <Stack spacing={2}>
        {error && <Alert severity="error">{error}</Alert>}
        {info && <>
          <TextField label={t("本地 Hub 地址", "Local Hub address")} value={info.address} slotProps={{ htmlInput: { readOnly: true } }} />
          <TextField label={t("数据目录", "Data directory")} value={info.data_dir} slotProps={{ htmlInput: { readOnly: true } }} />
          <Typography variant="body2" color="text.secondary">
            {info.credential_store === "keychain" ? t("本地访问 Token 存放在 macOS 钥匙串。", "The local access token is stored in macOS Keychain.")
              : t("本地访问 Token 存放在当前用户的数据目录。", "The local access token is stored in the current user's data directory.")}
          </Typography>
          {token && <TextField label={t("本地访问 Token", "Local access token")} value={token} autoFocus
            autoComplete="off" slotProps={{ htmlInput: { readOnly: true, spellCheck: false } }} onFocus={(event) => event.target.select()} />}
          <Button disabled={loading} onClick={async () => {
            if (token) { setToken(""); return; }
            setLoading(true);
            setError("");
            try { setToken(await invoke<string>("local_access_token")); }
            catch (failure) { setError(String(failure)); } finally { setLoading(false); }
          }} sx={{ alignSelf: "flex-start" }}>{token ? t("隐藏 Token", "Hide token") : t("显示本地访问 Token", "Show local access token")}</Button>
        </>}
        {project && <><Divider /><ProjectNotifications key={project} project={project} /></>}
      </Stack>
    </DialogContent>
    <DialogActions><Button onClick={close}>{t("关闭", "Close")}</Button></DialogActions>
  </Dialog>;
}

function ProjectNotifications({ project }: { project: string }) {
  const { t } = useShell();
  const [enabled, setEnabled] = useState<boolean>();
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  useEffect(() => {
    let cancelled = false;
    void invoke<boolean>("desktop_notification_enabled", { project }).then((active) => {
      if (!cancelled) setEnabled(active);
    }).catch((failure: unknown) => { if (!cancelled) setError(String(failure)); });
    return () => { cancelled = true; };
  }, [project]);
  return <Stack spacing={0.75}>
    {error && <Alert severity="error">{error}</Alert>}
    <FormControlLabel label={t(`订阅 ${project} 的系统通知`, `System notifications for ${project}`)}
      control={<Switch checked={enabled ?? false} disabled={pending || enabled === undefined} onChange={async (_event, next) => {
        setPending(true);
        setError("");
        try { await invoke("set_desktop_notification", { project, enabled: next }); setEnabled(next); }
        catch (failure) { setError(String(failure)); } finally { setPending(false); }
      }} />} />
    <Typography variant="caption" color="text.secondary">{t("通知汇总新增待审核、租约过期与阻塞数量。横幅显示由系统通知权限控制。", "Notifications summarize new reviews, expired leases and blocked tasks. The system notification permission controls banner display.")}</Typography>
  </Stack>;
}
