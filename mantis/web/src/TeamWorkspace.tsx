// SPDX-License-Identifier: GPL-3.0-only
import { useRef, useState } from "react";
import { invoke } from "@tauri-apps/api/core";
import { Alert, Button, Dialog, DialogActions, DialogContent, DialogTitle, Stack, TextField, Typography } from "@mui/material";
import { useShell } from "./Shell";

export function TeamWorkspace() {
  const { t } = useShell();
  const [open, setOpen] = useState(false);
  const [address, setAddress] = useState("");
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const [reading, setReading] = useState(false);
  const opening = useRef(false);
  const title = t("团队工作台", "Team workspace");
  return <>
    <Button disabled={reading} onClick={async () => {
      setError("");
      setReading(true);
      try { setAddress((await invoke<string | null>("stored_team_workspace")) ?? ""); }
      catch (failure) { setAddress(""); setError(String(failure)); }
      finally { setReading(false); setOpen(true); }
    }}>{title}</Button>
    <Dialog open={open} fullWidth maxWidth="sm" aria-labelledby="team-workspace-title" onClose={busy ? undefined : () => setOpen(false)}>
      <Stack component="form" onSubmit={async event => {
        event.preventDefault();
        if (opening.current) return;
        opening.current = true;
        setBusy(true);
        setError("");
        try {
          await invoke("open_team_workspace", { address: address.trim() });
          setOpen(false);
        } catch (failure) {
          setError(String(failure));
        } finally {
          opening.current = false;
          setBusy(false);
        }
      }}>
        <DialogTitle id="team-workspace-title">{title}</DialogTitle>
        <DialogContent>
          <Stack spacing={1.5} sx={{ pt: 1 }}>
            {error && <Alert severity="error">{error}</Alert>}
            <TextField autoFocus required type="url" label={t("团队地址", "Team address")} value={address}
              disabled={busy} onChange={event => setAddress(event.target.value)} />
            <Typography variant="body2" color="text.secondary">
              {t("从应用菜单「工作台」可返回本地。", "Use the Workspace menu to return to your local workspace.")}
            </Typography>
          </Stack>
        </DialogContent>
        <DialogActions>
          <Button disabled={busy} onClick={() => setOpen(false)}>{t("取消", "Cancel")}</Button>
          <Button disabled={busy} variant="contained" type="submit">{t("打开", "Open")}</Button>
        </DialogActions>
      </Stack>
    </Dialog>
  </>;
}
