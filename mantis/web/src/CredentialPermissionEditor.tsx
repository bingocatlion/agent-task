import { useEffect, useState } from "react";
import { Alert, Autocomplete, Button, MenuItem, Stack, TextField, Typography } from "@mui/material";
import { createFilterOptions } from "@mui/material/Autocomplete";
import type { HubApi, HubCredentialChannel, HubCredentialPermission, HubTask } from "@mantis/sdk";
import { credentialActions, credentialChannelLabels, credentialPermissionLabel, documentScopeLabels, memoryScopeLabels,
  permissionResourceID, permissionVersionValid, resourceLabels } from "./credentialPermissions";
import type { PermissionResource, PermissionScope } from "./credentialPermissions";

const matchTask = createFilterOptions<HubTask>({ limit: 50, stringify: task => `${task.title} ${task.id}` });

export default function CredentialPermissionEditor({ api, project, agent, channel, writer, reviewer, permissions, onChange }: {
  api: HubApi;
  project: string;
  agent: string;
  channel: HubCredentialChannel;
  writer: boolean;
  reviewer: boolean;
  permissions: HubCredentialPermission[];
  onChange: (permissions: HubCredentialPermission[]) => void;
}) {
  const [tasks, setTasks] = useState<HubTask[]>();
  const [task, setTask] = useState<HubTask | null>(null);
  const [resource, setResource] = useState<PermissionResource>("task");
  const [scope, setScope] = useState<PermissionScope>("project");
  const [action, setAction] = useState("read");
  const [name, setName] = useState("");
  const [change, setChange] = useState("");
  const [version, setVersion] = useState("");
  const [permissionChannel, setPermissionChannel] = useState<HubCredentialChannel>("both");
  const [error, setError] = useState("");
  const channels = channel === "both" ? ["both", "rest", "mcp"] as const : [channel];
  const activeChannel = channel === "both" ? permissionChannel : channel;
  const actions = Object.entries(credentialActions[resource]).filter(([key]) => key === "read" || (key === "review" ? reviewer : writer));
  const needsTask = resource === "task" || scope === "task";
  const pinsVersion = resource !== "task" && action === "read";
  const id = permissionResourceID(resource, scope, name, task?.id ?? "", change, agent, pinsVersion ? version : "");
  const duplicate = permissions.some(item => item.resource === resource && item.resource_id === id && item.action === action && item.channel === activeChannel);
  const scopes = resource === "document" ? documentScopeLabels : memoryScopeLabels;

  useEffect(() => {
    const controller = new AbortController();
    void api.tasks(project, { signal: controller.signal }).then(result => {
      if (!controller.signal.aborted) setTasks(result);
    }).catch(error => {
      if (!controller.signal.aborted) setError(error instanceof Error ? error.message : "无法读取项目任务。");
    });
    return () => controller.abort();
  }, [api, project]);

  function changeResource(next: PermissionResource) {
    setResource(next);
    setScope("project");
    setName("");
    setChange("");
    setVersion("");
    setTask(null);
    setAction("read");
  }

  return <Stack spacing={1.25} component="section" aria-label="指定资源权限">
    {needsTask && error && <Alert severity="error">{error}</Alert>}
    {permissions.map((item, index) => <Stack key={`${item.resource}/${item.resource_id}/${item.action}/${item.channel}`} direction="row" spacing={1}
      sx={{ alignItems: "start", justifyContent: "space-between" }}>
      <Typography variant="body2" sx={{ overflowWrap: "anywhere" }}>
        {credentialPermissionLabel(item, { agent, taskTitle: id => tasks?.find(task => task.id === id)?.title })}
      </Typography>
      <Button type="button" size="small" aria-label={`移除第 ${index + 1} 项权限`} onClick={() => onChange(permissions.filter((_, i) => i !== index))}>移除</Button>
    </Stack>)}
    <TextField select label="资源类型" value={resource} onChange={event => changeResource(event.target.value as PermissionResource)}>
      {Object.entries(resourceLabels).map(([value, label]) => <MenuItem key={value} value={value}>{label}</MenuItem>)}
    </TextField>
    {resource !== "task" && <TextField select label={`${resourceLabels[resource]}范围`} value={scope} onChange={event => {
      setScope(event.target.value as PermissionScope);
      setTask(null);
      setVersion("");
    }}>
      {Object.entries(scopes).map(([value, label]) => <MenuItem key={value} value={value}>{label}</MenuItem>)}
    </TextField>}
    {needsTask && <Autocomplete options={tasks ?? []} loading={!tasks && !error} noOptionsText="没有匹配的任务" loadingText="正在加载任务…"
      value={task} onChange={(_, value) => setTask(value)} filterOptions={matchTask} isOptionEqualToValue={(a, b) => a.id === b.id}
      getOptionKey={option => option.id} getOptionLabel={option => `${option.title} (${option.id})`}
      renderInput={params => <TextField {...params} label="目标任务" />} />}
    {resource === "document" && scope === "change" &&
      <TextField label="变更键" value={change} onChange={event => setChange(event.target.value)} />}
    {resource !== "task" && <TextField label={resource === "document" ? "文档名称" : "记忆键"}
      value={name} onChange={event => setName(event.target.value)}
      helperText={resource === "memory" ? "填写项目中使用的键，例如 bugfix/retry。" : "填写项目中使用的文件名，例如 onboarding.md。"} />}
    <TextField select label={`${resourceLabels[resource]}动作`} value={action} onChange={event => setAction(event.target.value)}>
      {actions.map(([key, label]) => <MenuItem key={key} value={key}>{label}</MenuItem>)}
    </TextField>
    {pinsVersion && <TextField label="读取版本" value={version} onChange={event => setVersion(event.target.value)}
      error={!permissionVersionValid(version)} helperText="填写正整数以限定版本。留空允许读取此对象的各个版本。"
      slotProps={{ htmlInput: { inputMode: "numeric" } }} />}
    <TextField select label="权限通道" value={activeChannel} onChange={event => setPermissionChannel(event.target.value as HubCredentialChannel)}>
      {channels.map(value => <MenuItem key={value} value={value}>{credentialChannelLabels[value]}</MenuItem>)}
    </TextField>
    <Button type="button" variant="outlined" disabled={!id || duplicate || permissions.length >= 64 || !actions.some(([key]) => key === action)}
      onClick={() => onChange([...permissions, { resource, resource_id: id, action, channel: activeChannel }])}>
      添加权限
    </Button>
  </Stack>;
}
