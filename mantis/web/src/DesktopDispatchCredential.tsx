// SPDX-License-Identifier: GPL-3.0-only
import { useEffect, useState } from "react";
import type { FormEvent } from "react";
import { Alert, Button, Stack, TextField } from "@mui/material";
import { invoke } from "@tauri-apps/api/core";
import { hubWorkbench } from "./hubWorkbench";
import { message } from "./taskPresentation";

export function desktopDispatchApi(project: string, agent: string) {
  const { taskDispatch, dispatchTask, resumeDispatch } = hubWorkbench({ dispatcher: { project, agent } });
  return { taskDispatch, dispatchTask, resumeDispatch };
}

export function DesktopDispatchCredential({ project, agent, onChange }: {
  project: string;
  agent: string | null | undefined;
  onChange(agent: string | null): void;
}) {
  const [open, setOpen] = useState(false);
  const [token, setToken] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  useEffect(() => {
    let cancelled = false;
    invoke<string | null>("desktop_dispatch_credential", { project }).then(value => {
      if (!cancelled) onChange(value);
    }).catch(err => { if (!cancelled) setError(typeof err === "string" ? err : message(err)); });
    return () => { cancelled = true; };
  }, [project, onChange]);

  async function save(value: string, event?: FormEvent) {
    event?.preventDefault();
    setBusy(true);
    setError("");
    try {
      onChange(await invoke<string | null>("save_desktop_dispatch_credential", { project, token: value }));
      setOpen(false);
      setToken("");
    } catch (err) {
      setError(typeof err === "string" ? err : message(err));
    } finally {
      setBusy(false);
    }
  }

  return <Stack spacing={1} sx={{ alignItems: "start" }}>
    {error && <Alert severity="error">{error}</Alert>}
    {!open ? <Button size="small" onClick={() => setOpen(true)}>{agent ? "管理派发凭证" : "配置项目派发凭证"}</Button>
      : <Stack component="form" spacing={1} onSubmit={event => void save(token, event)} sx={{ width: "100%" }}>
        <TextField size="small" label="项目可写 Agent Token" type="password" autoComplete="off"
          required disabled={busy} value={token} onChange={event => setToken(event.target.value)} />
        <Stack direction="row" spacing={1}>
          <Button size="small" type="submit" disabled={busy || !token.trim()}>保存</Button>
          {agent && <Button size="small" disabled={busy} onClick={() => void save("")}>移除</Button>}
          <Button size="small" disabled={busy} onClick={() => { setOpen(false); setToken(""); }}>取消</Button>
        </Stack>
      </Stack>}
  </Stack>;
}
