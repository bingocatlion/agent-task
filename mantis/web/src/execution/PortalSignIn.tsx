// SPDX-License-Identifier: GPL-3.0-only
import { useState } from "react";
import type { FormEvent } from "react";
import { Alert, Button, Paper, Stack, TextField, Typography } from "@mui/material";
import { useShell } from "../Shell";
import { executionApi } from "./api";
import { errorText } from "./query";

export function PortalSignIn({ refresh, enterpriseHref }: { refresh(): void; enterpriseHref?: string }) {
  const { t } = useShell();
  const [login, setLogin] = useState("");
  const [password, setPassword] = useState("");
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  async function signIn(event: FormEvent) {
    event.preventDefault();
    if (pending) return;
    setPending(true);
    setError("");
    try {
      await executionApi.passwordSignIn(login, password);
      setPassword("");
      refresh();
    } catch (failure) {
      setError(errorText(failure) ?? t("登录失败。", "Sign-in failed."));
    } finally {
      setPending(false);
    }
  }
  return <Paper variant="outlined" sx={{ maxWidth: 420, p: 2.5 }}>
    <Stack component="form" spacing={1.5} onSubmit={signIn}>
      <Typography component="h2" variant="h6">{t("登录执行平台", "Sign in to Execution")}</Typography>
      {error && <Alert severity="error">{error}</Alert>}
      <TextField label={t("执行账号", "Execution account")} required autoComplete="username" value={login}
        disabled={pending} onChange={event => setLogin(event.target.value)} />
      <TextField label={t("密码", "Password")} required autoComplete="current-password" type="password" value={password}
        disabled={pending} onChange={event => setPassword(event.target.value)} />
      <Button type="submit" variant="contained" disabled={pending}>{t("登录", "Sign in")}</Button>
      {enterpriseHref && <Button href={enterpriseHref}>{t("企业单点登录", "Enterprise sign-in")}</Button>}
    </Stack>
  </Paper>;
}
