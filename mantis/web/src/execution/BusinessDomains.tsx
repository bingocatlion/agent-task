// SPDX-License-Identifier: GPL-3.0-only
import { useCallback, useState } from "react";
import { Button, FormControlLabel, Stack, Switch, TextField, Typography } from "@mui/material";
import type { Project } from "@mantis/sdk";
import { DataTable, LoadFeedback, useShell } from "../Shell";
import { AdminDialog, SelectField } from "./admin/Controls";
import type { Session } from "./api";
import { businessDomains } from "./business-domains-api";
import type { BusinessDomain } from "./business-domains-api";
import { errorText, useQuery } from "./query";

export function supportsBusinessDomains(session: Session) {
  return session.executionMode !== "fixed-runner" || session.businessDomainsEnabled === true;
}

export function BusinessDomainCatalog() {
  const { t } = useShell();
  const directory = useQuery(businessDomains.list);
  const [editing, setEditing] = useState<{ domain?: BusinessDomain }>();
  const admin = directory.value?.canAdmin === true;
  return (
    <Stack spacing={1.5}>
      {admin && <Button variant="contained" sx={{ alignSelf: "flex-start" }} onClick={() => setEditing({})}>
        {t("新建业务域", "New business domain")}
      </Button>}
      <LoadFeedback loading={directory.loading} error={errorText(directory.error)} retry={directory.refresh} />
      {directory.value && <DataTable label={t("业务域", "Business domains")} items={directory.value.items ?? []}
        rowKey={item => item.domain.id} empty={t("暂无业务域", "No business domains")} columns={[
          { label: t("名称", "Name"), render: item => item.domain.name },
          { label: t("标识", "ID"), render: item => item.domain.id },
          { label: t("状态", "Status"), render: item => item.domain.active ? t("启用", "Active") : t("停用", "Inactive") },
          { label: t("操作", "Actions"), render: item => item.canManage
            ? <Button onClick={() => setEditing({ domain: item.domain })}>{t("编辑", "Edit")}</Button>
            : "—" },
        ]} />}
      {editing && <BusinessDomainEditor domain={editing.domain} admin={admin} close={() => setEditing(undefined)} refresh={directory.refresh} />}
    </Stack>
  );
}

function BusinessDomainEditor({ domain, admin, close, refresh }: {
  domain?: BusinessDomain; admin: boolean; close(): void; refresh(): void;
}) {
  const { t } = useShell();
  const [id, setId] = useState(domain?.id ?? "");
  const [name, setName] = useState(domain?.name ?? "");
  const [description, setDescription] = useState(domain?.description ?? "");
  const [active, setActive] = useState(domain?.active ?? true);
  const [managers, setManagers] = useState(domain?.managerIds?.join(", ") ?? "");
  const [viewers, setViewers] = useState(domain?.viewerIds?.join(", ") ?? "");
  function userIDs(value: string) {
    const entries = value.split(/[,，\s]+/).filter(Boolean);
    const ids = entries.map(Number);
    if (entries.some(id => !/^[1-9][0-9]*$/.test(id)) || ids.some(id => !Number.isSafeInteger(id))) {
      throw new Error(t("用户编号须为正整数。", "User IDs must be positive integers."));
    }
    return ids.length ? ids : null;
  }
  return <AdminDialog title={domain ? t("编辑业务域", "Edit business domain") : t("新建业务域", "New business domain")}
    close={close} submit={async signal => {
      await businessDomains.save({ id: id.trim(), name: name.trim(), description: description.trim(), active,
        managerIds: admin ? userIDs(managers) : domain?.managerIds ?? null, viewerIds: userIDs(viewers) }, !domain, signal);
      refresh();
    }}>
    <TextField required disabled={!!domain} label={t("标识", "ID")} value={id} onChange={event => setId(event.target.value)}
      slotProps={{ htmlInput: { maxLength: 64, pattern: "[A-Za-z0-9][A-Za-z0-9_\\-]{0,63}" } }} />
    <TextField required label={t("名称", "Name")} value={name} onChange={event => setName(event.target.value)}
      slotProps={{ htmlInput: { maxLength: 100 } }} />
    <TextField multiline label={t("说明", "Description")} value={description} onChange={event => setDescription(event.target.value)}
      slotProps={{ htmlInput: { maxLength: 2000 } }} />
    <TextField disabled={!admin} label={t("管理员编号（逗号分隔）", "Manager IDs (comma separated)")} value={managers}
      onChange={event => setManagers(event.target.value)} />
    <TextField label={t("查看者编号（逗号分隔）", "Viewer IDs (comma separated)")} value={viewers}
      onChange={event => setViewers(event.target.value)} />
    <FormControlLabel control={<Switch checked={active} disabled={!admin} onChange={event => setActive(event.target.checked)} />}
      label={t("启用", "Active")} />
  </AdminDialog>;
}

export function ProjectBusinessDomain({ project, session, refresh }: {
  project: Project; session: Session; refresh(): void;
}) {
  const { t } = useShell();
  const directory = useQuery(businessDomains.list);
  const [initialDomain, setInitialDomain] = useState<string>();
  const [history, setHistory] = useState(false);
  const domainID = project.businessDomainId ?? "";
  const admin = session.authRequired === false || session.user?.isPlatformAdmin === true;
  const owner = !!session.user?.id && session.user.id === project.ownerId;
  const domains = (directory.value?.items ?? []).map(item => item.domain);
  const domainName = domains.find(domain => domain.id === domainID)?.name ?? domainID;
  return (
    <Stack spacing={1}>
      <Stack direction="row" spacing={1} useFlexGap sx={{ alignItems: "center", flexWrap: "wrap" }}>
        <Typography variant="body2">{t("业务域", "Business domain")} · {domainName || t("未归类", "Unassigned")}</Typography>
        {(admin || owner && !domainID) && directory.value &&
          <Button size="small" onClick={() => setInitialDomain(domainID)}>{t("调整归属", "Change assignment")}</Button>}
        {(admin || owner) && <Button size="small" onClick={() => setHistory(value => !value)}>
          {history ? t("收起归属历史", "Hide assignment history") : t("归属历史", "Assignment history")}
        </Button>}
      </Stack>
      <LoadFeedback error={errorText(directory.error)} retry={directory.refresh} />
      {initialDomain !== undefined && <AssignmentEditor projectId={project.id} expectedDomainId={initialDomain}
        domains={domains} allowClear={admin} close={() => setInitialDomain(undefined)} refresh={refresh} />}
      {history && <AssignmentHistory key={project.id + "/" + domainID} projectId={project.id} />}
    </Stack>
  );
}

function AssignmentEditor({ projectId, expectedDomainId, domains, allowClear, close, refresh }: {
  projectId: string; expectedDomainId: string; domains: BusinessDomain[]; allowClear: boolean; close(): void; refresh(): void;
}) {
  const { t } = useShell();
  const [selected, setSelected] = useState(expectedDomainId || (allowClear ? "" : domains.find(domain => domain.active)?.id ?? ""));
  const [reason, setReason] = useState("");
  const options: [string, string][] = domains.filter(domain => domain.active || domain.id === expectedDomainId)
    .map(domain => [domain.id, domain.name]);
  if (allowClear) options.unshift(["", t("未归类", "Unassigned")]);
  return <AdminDialog title={t("调整业务域归属", "Change business domain assignment")} close={close} submit={async signal => {
    if (selected !== expectedDomainId) {
      await businessDomains.assign(projectId, { businessDomainId: selected, expectedDomainId, reason: reason.trim() }, signal);
      refresh();
    }
  }}>
    <SelectField label={t("业务域", "Business domain")} value={selected} options={options} required={!allowClear}
      change={value => setSelected(String(value))} />
    <TextField multiline label={t("调整原因", "Reason")} value={reason} onChange={event => setReason(event.target.value)}
      slotProps={{ htmlInput: { maxLength: 500 } }} />
  </AdminDialog>;
}

function AssignmentHistory({ projectId }: { projectId: string }) {
  const { t } = useShell();
  const result = useQuery(useCallback((signal: AbortSignal) => businessDomains.history(projectId, signal), [projectId]));
  return <Stack spacing={1}>
    <LoadFeedback loading={result.loading} error={errorText(result.error)} retry={result.refresh} />
    {result.value && <DataTable label={t("业务域归属历史", "Business domain assignment history")} items={result.value}
      rowKey={row => row.id ?? String(row.createdAt)} empty={t("暂无归属变更", "No assignment changes")} columns={[
        { label: t("原业务域", "Previous domain"), render: row => row.fromDomainId || "—" },
        { label: t("新业务域", "New domain"), render: row => row.toDomainId || "—" },
        { label: t("调整人", "Changed by"), render: row => row.actorId ?? "—" },
        { label: t("原因", "Reason"), render: row => row.reason || "—" },
        { label: t("时间", "Time"), render: row => row.createdAt ? new Date(row.createdAt).toLocaleString() : "—" },
      ]} />}
  </Stack>;
}
