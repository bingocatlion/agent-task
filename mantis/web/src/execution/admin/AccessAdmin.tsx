// SPDX-License-Identifier: GPL-3.0-only
import { useCallback, useState } from "react";
import { Alert, Button, FormControlLabel, Stack, Switch, TextField, Typography } from "@mui/material";
import { useShell } from "../../Shell";
import { canManage } from "../api";
import { routeHref } from "../navigation";
import { useQuery } from "../query";
import { accessJson } from "./access-api";
import type { ProjectCredentialInput } from "./access-api";
import { AdminDialog, Confirm, LegacyAction, LoadRows, RowTable, SecretOnce, SelectField, SettingsCard } from "./Controls";
import { asRows, assetId, object, strings, text } from "./types";
import type { Row, Scope } from "./types";

export function ProjectAccess({ scope }: { scope: Scope }) {
  const { t } = useShell();
  const project = scope.projects.find(item => item.id === scope.project);
  if (!project) return <Alert severity="info">{t("在顶部选择项目以管理权限。", "Select a project above to manage access.")}</Alert>;
  return <SettingsCard title={t("项目权限", "Project access")}>
    <RowTable title={t("项目权限", "Project access")} rows={[
      ...(project.ownerId ? [{ userId: project.ownerId, role: "owner" }] : []), ...(project.members ?? []),
    ].map(member => ({ ...member, id: member.userId }))} columns={[["userId", t("用户 ID", "User ID")], ["role", t("角色", "Role")]]} />
    <Button href={routeHref("projects", project.id, project.id)}>{canManage(scope.session, project) ? t("管理项目成员", "Manage project members") : t("查看项目", "View project")}</Button>
  </SettingsCard>;
}

export function ProjectCredentials({ scope }: { scope: Scope }) {
  const { t } = useShell();
  const projectId = scope.project;
  const result = useQuery(useCallback((signal: AbortSignal) => projectId
    ? accessJson<{ credentials: Row[]; canManage: boolean }>({ action: "listProjectCredentials", projectId }, signal)
    : Promise.resolve(undefined), [projectId]));
  const [edit, setEdit] = useState<Row>();
  const [remove, setRemove] = useState<Row>();
  const canChange = result.value?.canManage === true;
  if (!scope.project) return <Alert severity="info">{t("在顶部选择项目以查看凭证。", "Select a project above to view credentials.")}</Alert>;
  return <SettingsCard title={t("项目凭证", "Project credentials")}>
    {canChange && <Button variant="contained" onClick={() => setEdit({})}>{t("新建凭证", "Create credential")}</Button>}
    {result.value && !canChange && <Alert severity="info">{t("当前账号可查看凭证元数据。", "You can view credential metadata.")}</Alert>}
    <LoadRows result={result} />
    {result.value && <RowTable title={t("项目凭证", "Project credentials")} rows={asRows(result.value.credentials).map(row => ({ ...row, variables: strings(row.variables).join(", ") }))}
      columns={[["name", t("名称", "Name")], ["kind", t("类型", "Type")], ["variables", t("变量", "Variables")],
        ["disabled", t("已停用", "Disabled")], ["updatedAt", t("更新时间", "Updated")]]}
      actions={canChange ? row => <Stack direction="row" spacing={0.5}>
        <Button onClick={() => setEdit(result.value?.credentials.find(item => item.id === row.id))}>{t("编辑", "Edit")}</Button>
        <Button color="error" onClick={() => setRemove(row)}>{t("删除", "Delete")}</Button>
      </Stack> : undefined} />}
    {edit && <CredentialEdit row={edit} projectId={projectId} close={() => setEdit(undefined)} refresh={result.refresh} />}
    {remove && <Confirm title={t("删除凭证", "Delete credential")} message={text(remove.name)} close={() => setRemove(undefined)}
      submit={async () => { await accessJson({ action: "deleteProjectCredential", projectId, credentialId: text(remove.id) }); result.refresh(); }} />}
  </SettingsCard>;
}

type CredentialKind = ProjectCredentialInput["kind"];
const variableNames: Record<CredentialKind, string[]> = {
  token: ["SERVICE_TOKEN"],
  "username-password": ["SERVICE_USERNAME", "SERVICE_PASSWORD"],
  aksk: ["SERVICE_ACCESS_KEY", "SERVICE_SECRET_KEY"],
  custom: ["SERVICE_VALUE"],
};
const credentialFields = (names: string[], existing: boolean) =>
  names.map(name => ({ id: assetId(), name, previousName: existing ? name : "", value: "" }));

function CredentialEdit({ row, projectId, close, refresh }: { row: Row; projectId: string; close(): void; refresh(): void }) {
  const { t } = useShell();
  const existing = !!row.id;
  const [name, setName] = useState(text(row.name));
  const [kind, setKind] = useState<CredentialKind>(() =>
    Object.hasOwn(variableNames, text(row.kind)) ? text(row.kind) as CredentialKind : "token");
  const [disabled, setDisabled] = useState(row.disabled === true);
  const [fields, setFields] = useState(() => credentialFields(existing ? strings(row.variables) : variableNames.token, existing));
  const update = (id: string, values: Partial<(typeof fields)[number]>) =>
    setFields(current => current.map(field => field.id === id ? { ...field, ...values } : field));
  return <AdminDialog secret close={close} title={existing ? t("编辑凭证", "Edit credential") : t("新建凭证", "Create credential")}
    submit={async () => {
      const input: ProjectCredentialInput = {
        name, kind, disabled, fields: fields.map(({ name, value, previousName }) => ({
          name, previousName: previousName || undefined, value: value || (previousName ? undefined : ""),
        })),
      };
      await accessJson(existing
        ? { action: "updateProjectCredential", projectId, credentialId: text(row.id), input }
        : { action: "createProjectCredential", projectId, input });
      refresh();
    }}>
    <TextField required label={t("凭证名称", "Credential name")} value={name} onChange={event => setName(event.target.value)} />
    <SelectField label={t("类型", "Type")} value={kind} options={[
      ["token", "Token"], ["username-password", t("用户名和密码", "Username and password")],
      ["aksk", "AK/SK"], ["custom", t("自定义", "Custom")],
    ]} change={value => {
      const selected = value as CredentialKind;
      setKind(selected);
      setFields(credentialFields(variableNames[selected], false));
    }} />
    {fields.map(field => <Stack key={field.id} direction={{ xs: "column", sm: "row" }} spacing={1}>
      <TextField required size="small" fullWidth label={t("变量名", "Variable name")} value={field.name}
        slotProps={{ htmlInput: { pattern: "[A-Za-z_][A-Za-z0-9_]*" } }}
        onChange={event => update(field.id, { name: event.target.value })} />
      <TextField required={!field.previousName} size="small" fullWidth label={t("凭证值", "Credential value")} type="password"
        autoComplete="new-password" value={field.value} onChange={event => update(field.id, { value: event.target.value })}
        helperText={field.previousName ? t("留空保留原值", "Leave blank to keep the stored value") : undefined} />
      {kind === "custom" && fields.length > 1 &&
        <Button onClick={() => setFields(current => current.filter(item => item.id !== field.id))}>{t("移除", "Remove")}</Button>}
    </Stack>)}
    {kind === "custom" && <Button onClick={() => setFields(current => [...current, ...credentialFields([""], false)])}>{t("添加变量", "Add variable")}</Button>}
    <FormControlLabel control={<Switch checked={disabled} onChange={event => setDisabled(event.target.checked)} />} label={t("停用此凭证", "Disable this credential")} />
  </AdminDialog>;
}

function useAccessRows(action: "listPersonalTokens" | "listUsers" | "listPlatformAdmins") {
  return useQuery(useCallback(async (signal: AbortSignal) =>
    asRows(await accessJson({ action }, signal)), [action]));
}

export function Tokens({ scope }: { scope: Scope }) {
  const { t } = useShell();
  const list = useAccessRows("listPersonalTokens");
  const [create, setCreate] = useState(false);
  const [name, setName] = useState("");
  const [days, setDays] = useState("90");
  const [remove, setRemove] = useState<Row>();
  const [token, setToken] = useState<{ token: string; metadata: Row }>();
  if (!scope.session.user?.id) return <Alert severity="info">{t("登录后可管理个人令牌。", "Sign in to manage personal tokens.")}</Alert>;
  return <SettingsCard title={t("个人 API 令牌", "Personal API tokens")}>
    <Button variant="contained" onClick={() => { setName(""); setDays("90"); setCreate(true); }}>{t("创建令牌", "Create token")}</Button>
    <LoadRows result={list} />
    <RowTable title={t("个人 API 令牌", "Personal API tokens")} rows={list.value ?? []} columns={[
      ["name", t("名称", "Name")], ["prefix", t("前缀", "Prefix")], ["expiresAt", t("有效期", "Expires")],
    ]} actions={row => !row.revokedAt && <Button color="error" onClick={() => setRemove(row)}>{t("撤销", "Revoke")}</Button>} />
    {create && <AdminDialog secret title={t("创建令牌", "Create token")} close={() => setCreate(false)} submit={async () => {
      setToken(await accessJson<{ token: string; metadata: Row }>({ action: "createPersonalToken", input: { name, expiresInDays: Number(days) } }));
      list.refresh();
    }}>
      <TextField required label={t("名称", "Name")} value={name} onChange={event => setName(event.target.value)} />
      <TextField required label={t("有效天数", "Expires in days")} type="number" value={days}
        slotProps={{ htmlInput: { min: 1, max: 365, step: 1 } }} onChange={event => setDays(event.target.value)} />
    </AdminDialog>}
    {token && <SecretOnce title={t("个人 API 令牌", "Personal API token")} value={token.token} expires={text(token.metadata.expiresAt)} close={() => setToken(undefined)} />}
    {remove && <Confirm title={t("撤销令牌", "Revoke token")} message={text(remove.name)} close={() => setRemove(undefined)}
      submit={async () => { await accessJson({ action: "revokePersonalToken", tokenId: text(remove.id) }); list.refresh(); }} />}
  </SettingsCard>;
}

const nativeProviders: Record<string, [string, string]> = {
  codex: ["Codex", "codex"],
  "claude-code": ["Claude Code", "claudeCode"],
  codebuddy: ["CodeBuddy", "codeBuddy"],
};
const otherProviders = ["cursor", "gemini", "zcode", "agy", "kimi", "opencode", "deepseek", "dsh", "pi"];

export function ModelCredentials({ scope }: { scope: Scope }) {
  const { t } = useShell();
  const result = useAccessRows("listUsers");
  const [edit, setEdit] = useState("");
  const id = scope.session.user?.id;
  const user = result.value?.find(item => item.id === id);
  const credentials = object(user?.agentCliCredentials);
  const configured = (provider: string) => {
    const native = nativeProviders[provider]?.[1];
    return native ? user?.[native + "ApiKeyConfigured"] === true : object(credentials[provider]).apiKeyConfigured === true;
  };
  const providers = [...Object.keys(nativeProviders), ...new Set([...otherProviders, ...Object.keys(credentials)])];
  if (!id) return <Alert severity="info">{t("登录后可配置模型。", "Sign in to configure models.")}</Alert>;
  return <SettingsCard title={t("模型与个人凭据", "Models and personal credentials")}>
    <LoadRows result={result} />
    {user && <RowTable title={t("模型与个人凭据", "Models and personal credentials")} rows={providers.map(provider => ({
      id: provider, name: nativeProviders[provider]?.[0] || provider, configured: configured(provider),
    }))} columns={[["name", t("提供方", "Provider")], ["configured", t("已配置密钥", "Key configured")]]}
      actions={row => <Button onClick={() => setEdit(text(row.id))}>{t("配置", "Configure")}</Button>} />}
    <LegacyAction href="/?mantisLegacy=1#/settings" label={t("Git 凭证、模型探测与其他个人设置", "Git credentials, model probes and other personal settings")} />
    {edit && user && <ModelEdit provider={edit} user={user} id={id} configured={configured(edit)} close={() => setEdit("")} refresh={result.refresh} />}
  </SettingsCard>;
}

function ModelEdit({ provider, user, id, configured, close, refresh }: {
  provider: string; user: Row; id: number; configured: boolean; close(): void; refresh(): void;
}) {
  const { t } = useShell();
  const [label, native] = nativeProviders[provider] ?? [provider, ""];
  const saved = object(object(user.agentCliCredentials)[provider]);
  const originalModels = asRows(native ? user[native + "Models"] : saved.models);
  const [models, setModels] = useState(originalModels.map(model => text(model.id)).join("\n"));
  const [baseUrl, setBaseUrl] = useState(text(native ? user[native + "BaseUrl"] : saved.baseUrl));
  const [apiKey, setAPIKey] = useState("");
  const [apiKeyClear, setAPIKeyClear] = useState(false);
  return <AdminDialog title={label} secret close={close} submit={async () => {
    const ids = [...new Set(models.split(/\r?\n/).map(value => value.trim()).filter(Boolean))];
    const updates = ids.map(id => ({ ...originalModels.find(model => model.id === id), id }));
    const changed = ids.join("\n") !== originalModels.map(model => text(model.id)).join("\n");
    await accessJson({ action: "updateModelCredential", userId: id, provider, input: {
      apiKey: apiKeyClear ? undefined : apiKey || undefined, apiKeyClear, baseUrl, models: changed ? updates : undefined,
    } });
    refresh();
  }}>
    <TextField label={t("服务地址", "Base URL")} type="url" value={baseUrl} onChange={event => setBaseUrl(event.target.value)} />
    <TextField label={t("模型 ID（每行一个）", "Model IDs (one per line)")} multiline minRows={3} value={models} onChange={event => setModels(event.target.value)} />
    <TextField label={t("新的 API 密钥", "New API key")} type="password" autoComplete="new-password" value={apiKey}
      disabled={apiKeyClear} onChange={event => setAPIKey(event.target.value)} />
    {configured && <FormControlLabel control={<Switch checked={apiKeyClear} onChange={event => setAPIKeyClear(event.target.checked)} />} label={t("清除已保存的密钥", "Clear saved key")} />}
  </AdminDialog>;
}

export function PlatformAccess() {
  const { t } = useShell();
  const admins = useAccessRows("listPlatformAdmins");
  const [grant, setGrant] = useState(false);
  const [name, setName] = useState("");
  const [revoke, setRevoke] = useState("");
  const write = async (loginName: string, enabled: boolean) => {
    await accessJson({ action: "setPlatformAdmin", loginName, enabled });
    admins.refresh();
  };
  return <SettingsCard title={t("平台权限", "Platform access")}>
    <Button variant="contained" onClick={() => { setName(""); setGrant(true); }}>{t("添加管理员", "Add administrator")}</Button>
    <LoadRows result={admins} />
    <RowTable title={t("平台权限", "Platform access")} rows={admins.value ?? []} columns={[
      ["loginName", t("账号", "Account")], ["role", t("角色", "Role")], ["createdAt", t("创建时间", "Created")],
    ]} actions={row => <Button color="error" onClick={() => setRevoke(text(row.loginName))}>{t("撤销管理员", "Revoke administrator")}</Button>} />
    {grant && <AdminDialog title={t("添加管理员", "Add administrator")} close={() => setGrant(false)} submit={() => write(name, true)}>
      <Typography>{t("此账号将获得平台管理权限。", "This account will receive platform administrator access.")}</Typography>
      <TextField label={t("账号", "Account")} required value={name} onChange={event => setName(event.target.value)} />
    </AdminDialog>}
    {revoke && <Confirm title={t("撤销管理员", "Revoke administrator")} message={revoke} close={() => setRevoke("")} submit={() => write(revoke, false)} />}
  </SettingsCard>;
}
