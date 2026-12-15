// SPDX-License-Identifier: GPL-3.0-only
import { useState } from "react";
import type { FormEvent } from "react";
import { invoke } from "@tauri-apps/api/core";
import { Alert, Button, Stack, TextField } from "@mui/material";
import { message } from "./taskPresentation";

export function DesktopChecklistWriteback({ project, change, taskId, refresh }: {
  project: string; change: string; taskId: string; refresh(): void;
}) {
  const [open, setOpen] = useState(false);
  const [file, setFile] = useState("");
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");

  async function submit(event: FormEvent) {
    event.preventDefault();
    if (!file.trim() || pending) return;
    setPending(true);
    setError("");
    try {
      const result = await invoke<{ conflict: string | null }>("write_desktop_checklist", {
        project, change, taskId, file: file.trim(),
      });
      if (result.conflict) setError(result.conflict);
      else setOpen(false);
      refresh();
    } catch (err) {
      setError(typeof err === "string" ? err : message(err));
    } finally {
      setPending(false);
    }
  }

  if (!open) return <Button sx={{ alignSelf: "start" }} onClick={() => setOpen(true)}>回写 tasks.md</Button>;
  return (
    <Stack component="form" spacing={1} onSubmit={submit}>
      {error && <Alert severity="error">{error}</Alert>}
      <TextField size="small" label="本地 tasks.md 路径" value={file} required disabled={pending}
        onChange={event => setFile(event.target.value)} helperText="输入原工作区的绝对路径，仅勾选当前已批准任务。" />
      <Stack direction="row" spacing={1}>
        <Button type="submit" variant="outlined" disabled={pending || !file.trim()}>确认回写</Button>
        <Button disabled={pending} onClick={() => { setOpen(false); setError(""); }}>取消回写</Button>
      </Stack>
    </Stack>
  );
}
