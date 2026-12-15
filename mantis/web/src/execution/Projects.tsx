// SPDX-License-Identifier: GPL-3.0-only
import { useCallback, useState } from "react";
import type { FormEvent } from "react";
import type { Project } from "@mantis/sdk";
import { newRequestID } from "../taskPresentation";
import { Alert, Button, Chip, Dialog, DialogActions, DialogContent, DialogTitle, Link, MenuItem, Paper, Stack, TextField, Typography } from "@mui/material";
import { DataTable, LoadFeedback, useShell } from "../Shell";
import { canManage, executionApi } from "./api";
import type { Session } from "./api";
import { ProjectBusinessDomain, supportsBusinessDomains } from "./BusinessDomains";
import { routeHref } from "./navigation";
import { errorText, useQuery } from "./query";

type Member = NonNullable<Project["members"]>[number];

export function Projects({ projects, id, session, refresh }: {
  projects: Project[]; id: string; session: Session; refresh(): void;
}) {
  const { t } = useShell();
  const [search, setSearch] = useState("");
  const [create, setCreate] = useState(false);
  const matches = projects.filter(item => [item.name, item.id, item.key, item.description]
    .some(value => value?.toLocaleLowerCase().includes(search.trim().toLocaleLowerCase())));
  if (id) return <ProjectDetail key={id} id={id} session={session} refresh={refresh} />;
  return (
    <Stack spacing={2}>
      <Stack direction={{ xs: "column", sm: "row" }} spacing={1} sx={{ justifyContent: "space-between" }}>
        <TextField type="search" size="small" label={t("搜索项目", "Search projects")} value={search}
          onChange={(event) => setSearch(event.target.value)} />
        {(!session.authRequired || (session.user && !session.user.isGuest)) &&
          <Button variant="contained" onClick={() => setCreate(true)}>{t("新建项目", "New project")}</Button>}
      </Stack>
      <DataTable label={t("项目", "Projects")} items={matches} rowKey={item => item.id}
        empty={t("没有匹配的项目", "No matching projects")} columns={[
          { label: t("项目", "Project"), render: item => <Link href={routeHref("projects", item.id, item.id)}>{item.name}</Link> },
          { label: t("标识", "Key"), render: item => item.key || item.id },
          { label: t("描述", "Description"), render: item => item.description || "—" },
        ]} />
      {create && <ProjectEditor onClose={() => setCreate(false)} onSaved={project => {
        setCreate(false);
        refresh();
        location.hash = routeHref("projects", project.id, project.id);
      }} />}
    </Stack>
  );
}

function ProjectDetail({ id, session, refresh }: { id: string; session: Session; refresh(): void }) {
  const { t } = useShell();
  const load = useCallback((signal: AbortSignal) => executionApi.projects.get(id, { signal }), [id]);
  const details = useQuery(load, 5000);
  const [edit, setEdit] = useState(false);
  const [membership, setMembership] = useState(false);
  if (!details.value) return <LoadFeedback loading={details.loading} error={errorText(details.error)} retry={details.refresh} />;
  const project = details.value;
  const editable = canManage(session, project);
  function saved() {
    setEdit(false); setMembership(false); refresh(); details.refresh();
  }
  return (
    <Stack spacing={2}>
      <Link href={routeHref("projects")}>{t("所有项目", "All projects")}</Link>
      <Paper variant="outlined" sx={{ p: 2.5 }}>
        <Stack spacing={1.5}>
          <Stack direction="row" spacing={1.5} sx={{ alignItems: "center", flexWrap: "wrap" }}>
            <Typography component="h2" variant="h5">{project.name}</Typography>
            <Chip size="small" label={project.key || project.id} />
            {editable && <Button onClick={() => setEdit(true)}>{t("编辑项目", "Edit project")}</Button>}
          </Stack>
          <Typography color="text.secondary" sx={{ whiteSpace: "pre-wrap" }}>{project.description || t("暂无描述", "No description")}</Typography>
          {supportsBusinessDomains(session) && <ProjectBusinessDomain project={project} session={session} refresh={saved} />}
          <Stack direction="row" spacing={1}>
            <Button href={routeHref("issues", "", id)}>{t("项目需求", "Project requirements")}</Button>
            <Button href={routeHref("runs", "", id)}>{t("项目运行", "Project runs")}</Button>
          </Stack>
        </Stack>
      </Paper>
      <Stack direction="row" sx={{ justifyContent: "space-between", alignItems: "center" }}>
        <Typography variant="h6" component="h2">{t("成员", "Members")}</Typography>
        {editable && <Button onClick={() => setMembership(true)}>{t("管理成员", "Manage members")}</Button>}
      </Stack>
      <DataTable label={t("成员", "Members")} items={project.members ?? []} rowKey={item => item.userId}
        empty={t("暂无额外成员", "No additional members")} columns={[
          { label: t("用户编号", "User ID"), render: item => item.userId },
          { label: t("权限", "Role"), render: item => memberRole(item.role, t) },
        ]} />
      {project.ownerId && <Typography variant="body2" color="text.secondary">{t("负责人", "Owner")} · {project.ownerId}</Typography>}
      {edit && <ProjectEditor project={project} onClose={() => setEdit(false)} onSaved={saved} />}
      {membership && <MemberEditor project={project} onClose={() => setMembership(false)} onSaved={saved} />}
    </Stack>
  );
}

function memberRole(role: Member["role"], t: ReturnType<typeof useShell>["t"]) {
  return role === "maintainer" ? t("维护者", "Maintainer") : role === "member" ? t("成员", "Member") : t("只读", "Viewer");
}

function ProjectEditor({ project, onClose, onSaved }: {
  project?: Project; onClose(): void; onSaved(project: Project): void;
}) {
  const { t } = useShell();
  const [id] = useState(() => project?.id ?? newRequestID("project"));
  const [name, setName] = useState(project?.name ?? "");
  const [key, setKey] = useState(project?.key ?? "");
  const [description, setDescription] = useState(project?.description ?? "");
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  async function save(event: FormEvent) {
    event.preventDefault();
    if (pending || !name.trim()) return;
    setPending(true);
    setError("");
    try {
      const value = { ...project, id, name: name.trim(), key: key.trim(), description };
      if (project) delete value.members; // A basic edit does not replace the roster.
      onSaved(await executionApi.saveProject(value, !project));
    } catch (error) { setError(errorText(error) ?? ""); }
    finally { setPending(false); }
  }
  return (
    <Dialog open fullWidth onClose={pending ? undefined : onClose}>
      <Stack component="form" onSubmit={save}>
        <DialogTitle>{project ? t("编辑项目", "Edit project") : t("新建项目", "New project")}</DialogTitle>
        <DialogContent sx={{ display: "grid", gap: 2, pt: "12px !important" }}>
          {error && <Alert severity="error">{error}</Alert>}
          <TextField label={t("项目名称", "Project name")} autoFocus required value={name} onChange={e => setName(e.target.value)} />
          <TextField label={t("项目标识", "Project key")} value={key} onChange={e => setKey(e.target.value)} />
          <TextField label={t("项目描述", "Description")} multiline minRows={3} value={description} onChange={e => setDescription(e.target.value)} />
        </DialogContent>
        <DialogActions>
          <Button onClick={onClose} disabled={pending}>{t("取消", "Cancel")}</Button>
          <Button type="submit" variant="contained" disabled={pending}>{t("保存", "Save")}</Button>
        </DialogActions>
      </Stack>
    </Dialog>
  );
}

function MemberEditor({ project, onClose, onSaved }: { project: Project; onClose(): void; onSaved(): void }) {
  const { t } = useShell();
  const [base] = useState(project);
  const [members, setMembers] = useState(project.members ?? []);
  const [memberID, setMemberID] = useState("");
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const nextMember = Number(memberID);
  async function save(event: FormEvent) {
    event.preventDefault();
    if (pending) return;
    setPending(true);
    setError("");
    try { await executionApi.saveProject({ ...base, members }, false); onSaved(); }
    catch (error) { setError(errorText(error) ?? ""); }
    finally { setPending(false); }
  }
  return (
    <Dialog open fullWidth onClose={pending ? undefined : onClose}>
      <Stack component="form" onSubmit={save}>
        <DialogTitle>{t("管理项目成员", "Manage project members")}</DialogTitle>
        <DialogContent sx={{ display: "grid", gap: 1.5, pt: "12px !important" }}>
          {error && <Alert severity="error">{error}</Alert>}
          {members.map(member => (
            <Stack key={member.userId} direction="row" spacing={1} sx={{ alignItems: "center" }}>
              <Typography sx={{ minWidth: 74 }}>#{member.userId}</Typography>
              <TextField size="small" select label={t("权限", "Role")} value={member.role} sx={{ flex: 1 }}
                onChange={event => setMembers(items => items.map(item => item.userId === member.userId
                  ? { ...item, role: event.target.value as Member["role"] } : item))}>
                {(["maintainer", "member", "viewer"] as const).map(role => <MenuItem key={role} value={role}>{memberRole(role, t)}</MenuItem>)}
              </TextField>
              <Button color="error" onClick={() => setMembers(items => items.filter(item => item.userId !== member.userId))}>{t("移除", "Remove")}</Button>
            </Stack>
          ))}
          <Stack direction="row" spacing={1}>
            <TextField size="small" type="number" label={t("用户编号", "User ID")} value={memberID} onChange={e => setMemberID(e.target.value)} />
            <Button disabled={!Number.isSafeInteger(nextMember) || nextMember <= 0 || nextMember === project.ownerId || members.some(item => item.userId === nextMember)}
              onClick={() => { setMembers([...members, { userId: nextMember, role: "viewer" }]); setMemberID(""); }}>{t("添加", "Add")}</Button>
          </Stack>
        </DialogContent>
        <DialogActions>
          <Button disabled={pending} onClick={onClose}>{t("取消", "Cancel")}</Button>
          <Button type="submit" variant="contained" disabled={pending}>{t("保存成员", "Save members")}</Button>
        </DialogActions>
      </Stack>
    </Dialog>
  );
}
