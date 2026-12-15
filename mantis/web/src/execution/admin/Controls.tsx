// SPDX-License-Identifier: GPL-3.0-only
import { teamPortal } from "../../portal";
import { useEffect, useId, useRef, useState } from "react";
import type { ReactNode } from "react";
import {
  Alert, Button, Dialog, DialogActions, DialogContent, DialogTitle, Link,
  MenuItem, Paper, Stack, TextField, Typography,
} from "@mui/material";
import { DataTable, LoadFeedback, useShell } from "../../Shell";
import { parseRoute } from "../navigation";
import { errorText } from "../query";
import { text } from "./types";
import type { Row } from "./types";

export type Label = [zh: string, en: string];

export function AdminDialog({ title, children, submit, close, action, secret = false, cancelPending }: {
  title: string; children: ReactNode; submit(signal: AbortSignal): Promise<void | false>; close(): void;
  action?: string; secret?: boolean; cancelPending?: string;
}) {
  const { t } = useShell();
  const id = useId();
  const pending = useRef<AbortController | undefined>(undefined);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const cancellable = Boolean(cancelPending);
  useEffect(() => () => { if (cancellable) pending.current?.abort(); }, [cancellable]);
  return <Dialog open aria-labelledby={id} fullWidth maxWidth="sm" onClose={busy ? undefined : close}>
    <Stack component="form" onSubmit={async event => {
      event.preventDefault();
      if (pending.current) return;
      const request = new AbortController();
      pending.current = request;
      setBusy(true);
      setError("");
      try { if (await submit(request.signal) !== false && !request.signal.aborted) close(); }
      catch (error) {
        if (!request.signal.aborted) {
          setError(secret ? t("提交失败。请检查输入或权限后重试。", "Submission failed. Check the values and your permissions.") : errorText(error) || "Request failed");
        }
      } finally {
        setBusy(false);
        pending.current = undefined;
      }
    }} autoComplete="off">
      <DialogTitle id={id}>{title}</DialogTitle>
      <DialogContent>
        <Stack spacing={2} sx={{ pt: 1 }}>
          {error && <Alert severity="error">{error}</Alert>}
          <fieldset disabled={busy} style={{ border: 0, padding: 0, margin: 0, minWidth: 0 }}>
            <Stack spacing={2}>{children}</Stack>
          </fieldset>
        </Stack>
      </DialogContent>
      <DialogActions>
        <Button onClick={busy ? () => pending.current?.abort() : close} disabled={busy && !cancelPending}>
          {busy && cancelPending ? cancelPending : t("取消", "Cancel")}
        </Button>
        <Button type="submit" variant="contained" disabled={busy}>{action || t("保存", "Save")}</Button>
      </DialogActions>
    </Stack>
  </Dialog>;
}

export function Confirm({ title, message, submit, close }: { title: string; message: string; submit(): Promise<void>; close(): void }) {
  const { t } = useShell();
  return <AdminDialog title={title} submit={submit} close={close} action={t("确认", "Confirm")}><Typography>{message}</Typography></AdminDialog>;
}

export function SelectField({ label, value, change, options, multiple = false, required = false }: {
  label: string; value: string | string[]; change(value: string | string[]): void;
  options: [value: string, name: string][]; multiple?: boolean; required?: boolean;
}) {
  return <TextField select size="small" fullWidth required={required} label={label} value={value}
    slotProps={{ select: { multiple } }} onChange={e => change(e.target.value)}>
    {options.map(([value, name]) => <MenuItem value={value} key={value}>{name}</MenuItem>)}
  </TextField>;
}

export function SecretOnce({ title, value, expires, close }: { title: string; value: string; expires?: string; close(): void }) {
  const { t } = useShell();
  const id = useId();
  const [visible, setVisible] = useState(false);
  return <Dialog open onClose={close} aria-labelledby={id} fullWidth maxWidth="sm">
    <DialogTitle id={id}>{title}</DialogTitle>
    <DialogContent>
      <Stack spacing={1} sx={{ pt: 1 }}>
        <Typography variant="body2">{t("此值仅显示一次。", "This value is shown only once.")}</Typography>
        {expires && <Typography variant="body2" color="text.secondary">{new Date(expires).toLocaleString()}</Typography>}
        <TextField label={t("一次性值", "One-time value")} fullWidth type={visible ? "text" : "password"} value={value}
          autoComplete="off" slotProps={{ input: { readOnly: true } }} onFocus={e => e.target.select()} />
        <Button onClick={() => setVisible(!visible)}>{visible ? t("隐藏", "Hide") : t("显示", "Reveal")}</Button>
      </Stack>
    </DialogContent>
    <DialogActions><Button onClick={close}>{t("完成", "Done")}</Button></DialogActions>
  </Dialog>;
}

export function SettingsCard({ title, children }: { title: string; children: ReactNode }) {
  return <Paper variant="outlined" sx={{ p: 2 }}>
    <Stack spacing={1.5}><Typography component="h2" variant="h6">{title}</Typography>{children}</Stack>
  </Paper>;
}

export function LegacyAction({ href, label }: { href: string; label: string }) {
  const route = parseRoute(location.hash);
  const site = teamPortal ? route.site : "";
  const target = site ? new URL(href.replace(/^\//, ""), site + "/") : new URL(href, location.origin);
  if (route.project && target.searchParams.get("mantisLegacy") === "1" && !target.searchParams.has("projectId")) {
    target.searchParams.set("projectId", route.project);
  }
  return <Link href={site ? target.href : target.pathname + target.search + target.hash}
    target={site ? "_blank" : undefined} rel={site ? "noopener" : undefined} variant="body2">{label}</Link>;
}

export function RowTable({ title, rows, columns, actions, empty }: {
  title: string; rows: Row[]; columns: [field: string, label: string][]; actions?: (row: Row) => ReactNode;
  empty?: string;
}) {
  const { t } = useShell();
  return <DataTable label={title} items={rows} rowKey={row => text(row.id || row.loginName || row.host || row.slug || row.key || row.name) || rows.indexOf(row)}
    empty={empty || t("没有记录", "No records")}
    columns={[...columns.map(([field, label]) => ({ label, render: (row: Row) => {
      const value = row[field];
      return typeof value === "boolean" ? (value ? t("是", "Yes") : t("否", "No")) : text(value) || "—";
    } })), ...(actions ? [{ label: t("操作", "Actions"), render: actions }] : [])]} />;
}

export function LoadRows({ result }: { result: { loading: boolean; error?: unknown; refresh(): void } }) {
  return <LoadFeedback loading={result.loading} error={errorText(result.error)} retry={result.refresh} />;
}
