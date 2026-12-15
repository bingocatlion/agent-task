// SPDX-License-Identifier: GPL-3.0-only
import { useState } from "react";
import { Alert, Button, FormControlLabel, Stack, Switch, TextField } from "@mui/material";
import { useShell } from "../../Shell";
import { useQuery } from "../query";
import { AdminDialog, Confirm, LegacyAction, LoadRows, RowTable, SettingsCard } from "./Controls";
import { connectionsJson } from "./connections-api";
import { asRows, text } from "./types";
import type { Row } from "./types";

export function PlatformSettings() {
  const { t } = useShell();
  return <Stack spacing={2}>
    <PublicAddress />
    <Accounts />
    <LegacyAction href="/?mantisLegacy=1#/platform" label={t("Git 信任、共享密钥与部署配置", "Git trust, shared keys and deployment settings")} />
  </Stack>;
}

function loadPublicAddress(signal: AbortSignal) {
  return connectionsJson<Row>({ action: "getPublicAddress" }, signal);
}

function PublicAddress() {
  const { t } = useShell();
  const result = useQuery(loadPublicAddress);
  const [edit, setEdit] = useState(false);
  const [address, setAddress] = useState("");
  const [reset, setReset] = useState(false);
  return <SettingsCard title={t("对外访问地址", "Public service address")}>
    <LoadRows result={result} />
    {result.value && <>
      {typeof result.value.warning === "string" && !!result.value.warning && <Alert severity="warning">{result.value.warning}</Alert>}
      <RowTable title={t("对外访问地址", "Public service address")} rows={[{ ...result.value, id: "public-url" }]} columns={[
        ["value", t("当前地址", "Effective address")], ["source", t("来源", "Source")],
        ["updatedBy", t("更新者", "Updated by")], ["updatedAt", t("更新时间", "Updated")],
      ]} />
      <Stack direction="row" spacing={1} useFlexGap sx={{ flexWrap: "wrap" }}>
        <Button onClick={() => { setAddress(text(result.value?.stored || result.value?.value)); setEdit(true); }}>{t("编辑地址", "Edit address")}</Button>
        {!!result.value.stored && <Button color="error" onClick={() => setReset(true)}>{t("清除保存的地址", "Clear saved address")}</Button>}
      </Stack>
    </>}
    {edit && <AdminDialog title={t("编辑地址", "Edit address")} close={() => setEdit(false)} submit={async () => { await connectionsJson({ action: "setPublicAddress", value: address }); result.refresh(); }}>
      <TextField required label={t("对外地址", "Public address")} value={address} type="url" onChange={event => setAddress(event.target.value)} />
    </AdminDialog>}
    {reset && <Confirm title={t("清除保存的地址", "Clear saved address")}
      message={t("清除后将使用部署环境配置的地址。", "The instance will use the address from its deployment configuration.")}
      close={() => setReset(false)} submit={async () => { await connectionsJson({ action: "clearPublicAddress" }); result.refresh(); }} />}
  </SettingsCard>;
}

async function loadPlatformAccounts(signal: AbortSignal) {
  const result = await connectionsJson<{ accounts: Row[] }>({ action: "listPlatformAccounts" }, signal);
  return asRows(result.accounts);
}

function Accounts() {
  const { t } = useShell();
  const accounts = useQuery(loadPlatformAccounts);
  const [edit, setEdit] = useState<Row>();
  return <SettingsCard title={t("成员账号", "User accounts")}>
    <Button variant="contained" onClick={() => setEdit({})}>{t("创建账号", "Create account")}</Button>
    <LoadRows result={accounts} />
    <RowTable title={t("成员账号", "User accounts")} rows={(accounts.value ?? []).map(row => ({ ...row, id: row.userId }))} columns={[
      ["loginName", t("账号", "Account")], ["chineseName", t("显示名", "Display name")],
      ["admin", t("管理员", "Administrator")], ["password", t("本地密码", "Local password")],
    ]} actions={row => row.password === true && <Button onClick={() => setEdit(row)}>{t("重置密码", "Reset password")}</Button>} />
    {edit && <AccountEdit row={edit} close={() => setEdit(undefined)} refresh={accounts.refresh} />}
  </SettingsCard>;
}

function AccountEdit({ row, close, refresh }: { row: Row; close(): void; refresh(): void }) {
  const { t } = useShell();
  const [loginName, setLoginName] = useState(text(row.loginName));
  const [password, setPassword] = useState("");
  const [admin, setAdmin] = useState(false);
  return <AdminDialog secret title={row.id ? t("重置密码", "Reset password") : t("创建账号", "Create account")} close={close} submit={async () => {
    if (row.id) await connectionsJson({ action: "resetPlatformAccountPassword", userId: Number(row.id), password });
    else await connectionsJson({ action: "createPlatformAccount", input: { loginName, password, admin } });
    refresh();
  }}>
    <TextField required label={t("账号", "Account")} value={loginName} onChange={event => setLoginName(event.target.value)}
      slotProps={{ input: { readOnly: !!row.id } }} />
    <TextField required label={t("新密码", "New password")} type="password" autoComplete="new-password" value={password}
      onChange={event => setPassword(event.target.value)} />
    {!row.id && <FormControlLabel control={<Switch checked={admin} onChange={event => setAdmin(event.target.checked)} />} label={t("平台管理员", "Platform administrator")} />}
  </AdminDialog>;
}
