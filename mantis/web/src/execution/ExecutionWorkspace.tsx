// SPDX-License-Identifier: GPL-3.0-only
import { lazy, Suspense, useCallback, useEffect } from "react";
import {
  Box, Button, Container, MenuItem, Paper, Stack, Tabs, Tab, TextField, Typography,
} from "@mui/material";
import { LoadFeedback, MantisHeader, useShell } from "../Shell";
import { teamPortal } from "../portal";
import type { InboxRunFocus } from "../actionInboxNavigation";
import { ChatWorkspace } from "./ChatWorkspace";
import { executionApi } from "./api";
import { PortalSignIn } from "./PortalSignIn";
import { Projects } from "./Projects";
import { Issues } from "./Issues";
import { Runs } from "./Runs";
import { Workflows } from "./Workflows";
import { legacyHref, routeHref, sections, useRoute } from "./navigation";
import type { RunHref } from "./navigation";
import { errorText, useQuery } from "./query";

const Administration = lazy(() => import("./admin/Administration").then(module => ({ default: module.Administration })));

const hubHref = document.querySelector<HTMLMetaElement>('meta[name="mantis-hub-web"]')?.content;
const sessionLoad = async (signal: AbortSignal) => {
  const url = new URL(location.href);
  const code = url.searchParams.get("code");
  if (code) {
    url.searchParams.delete("code");
    history.replaceState(history.state, "", url);
    await executionApi.exchangeCode(code, { signal });
  }
  return executionApi.session({ signal });
};

const loadEmbeddedSession = (signal: AbortSignal) => executionApi.session({ signal });

export function ExecutionWorkspace({ embeddedProject, backToTask, showTaskBoard, sharedSession = false, runHref, inboxFocus }: {
  embeddedProject?: string;
  backToTask?: () => void;
  showTaskBoard?: () => void;
  sharedSession?: boolean;
  runHref?: RunHref;
  inboxFocus?: InboxRunFocus;
} = {}) {
  const { t } = useShell();
  const route = useRoute();
  const embedded = embeddedProject !== undefined;
  const session = useQuery(embedded && !teamPortal ? loadEmbeddedSession : sessionLoad, 6000);
  const signedIn = Boolean(session.value?.user && !session.value.user.isGuest);
  const allowed = session.value && (session.value.authRequired === false || signedIn);
  const inboxActorChanged = inboxFocus?.actorId !== undefined && session.value?.user?.id !== inboxFocus.actorId;
  const sessionKey = allowed ? String(session.value?.user?.id ?? "local") : "";
  const projects = useQuery(useCallback((signal: AbortSignal) => sessionKey
    ? executionApi.projects.list({ signal }) : Promise.resolve([]), [sessionKey]), sessionKey ? 4000 : 0);
  const nav = {
    projects: t("项目", "Projects"), issues: t("需求", "Requirements"), workflows: t("LOOP 工作流", "LOOPs"),
    runs: t("运行", "Runs"), approvals: t("审批", "Approvals"), admin: t("管理", "Administration"),
    chat: t("聊天工作台", "Chat workbench"),
  };
  const requestedProject = embeddedProject ?? route.project;
  const project = projects.value?.some(item => item.id === requestedProject) ? requestedProject : "";
  const visibleProjects = embedded ? projects.value?.filter(item => item.id === project) : projects.value;
  const unavailableScope = Boolean(projects.value && route.project && !project &&
    (!route.id || route.section === "admin" || route.section === "chat") && route.section !== "projects");
  useEffect(() => {
    if (!embedded) document.title = nav[route.section] + " · Mantis";
  }, [embedded, nav, route.section]);
  return (
    <>
      {!embedded && <MantisHeader active="execution" hubHref={hubHref} executionHref={"/execution/" + routeHref("projects")}>
        {signedIn && <Stack direction="row" spacing={0.5} sx={{ alignItems: "center" }}>
          <Typography color="text.secondary" variant="body2">{session.value?.user?.chineseName || session.value?.user?.loginName}</Typography>
          <Button onClick={async () => { try { await executionApi.logout(); } finally { session.refresh(); } }}>{t("退出", "Sign out")}</Button>
        </Stack>}
      </MantisHeader>}
      <Container component="main" maxWidth="xl" disableGutters={embedded} sx={{ py: embedded ? 0 : { xs: 2.5, md: 4 } }}>
        <Stack spacing={2.5}>
          {!allowed && <LoadFeedback loading={session.loading} error={errorText(session.error)} retry={session.refresh} />}
          {!allowed && session.value && embedded && (teamPortal && !sharedSession
            ? <PortalSignIn refresh={session.refresh} />
            : <LoadFeedback error={t("执行登录已失效。请重新连接。", "Execution sign-in expired. Reconnect to continue.")} />)}
          {!allowed && session.value && !embedded && (
            <Paper variant="outlined" sx={{ maxWidth: 440, p: 3, mt: 3, mx: "auto" }}>
              <Stack spacing={2}>
                <Typography variant="h5" component="h1">{t("登录执行平台", "Sign in to Execution")}</Typography>
                <Button variant="contained" href={"/login.html?return_url=" + encodeURIComponent(location.pathname + location.hash)}>
                  {t("使用账号登录", "Sign in with an account")}
                </Button>
                {session.value.loginUrl && <Button href={session.value.loginUrl}>{t("企业登录", "Enterprise sign-in")}</Button>}
              </Stack>
            </Paper>
          )}
          {allowed && inboxActorChanged && <Stack spacing={1}>
            <LoadFeedback error={t("账号已变更。请返回待处理列表。", "The account changed. Return to the action inbox.")} />
            <Button onClick={inboxFocus?.returnToInbox} sx={{ alignSelf: "flex-start" }}>{t("返回待处理", "Back to action inbox")}</Button>
          </Stack>}
          {allowed && !inboxActorChanged && (
            <>
              <Stack direction={{ xs: "column", md: "row" }} spacing={1.5}
                sx={{ justifyContent: "space-between", alignItems: { md: "end" } }}>
                <Typography variant="h4" component="h1">{nav[route.section]}</Typography>
                <Stack direction="row" spacing={1} useFlexGap sx={{ alignItems: "center", flexWrap: "wrap" }}>
                  {embedded && backToTask && <Button onClick={backToTask}>{t("返回 Hub 任务", "Back to Hub task")}</Button>}
                  {embedded && showTaskBoard && <Button onClick={showTaskBoard}>{t("Hub 任务看板", "Hub task board")}</Button>}
                  {teamPortal && !sharedSession && signedIn && <Button onClick={async () => {
                    try { await executionApi.logout(); } finally { session.refresh(); }
                  }}>{t("退出执行账号", "Sign out of Execution")}</Button>}
                  {!embedded && projects.value && <TextField select size="small" label={t("项目范围", "Project scope")}
                    value={project} sx={{ minWidth: 172 }}
                    onChange={event => {
                      const id = event.target.value;
                      location.hash = routeHref(route.section, route.section === "projects" ? id : route.section === "admin" ? route.id : "", id);
                    }}>
                    <MenuItem value="">{t("全部项目", "All projects")}</MenuItem>
                    {projects.value.map(item => <MenuItem key={item.id} value={item.id}>{item.name}</MenuItem>)}
                  </TextField>}
                  {!embedded && <Button color="inherit" href={legacyHref(route)}>{t("旧版界面", "Legacy view")}</Button>}
                </Stack>
              </Stack>
              <Box sx={{ borderBottom: 1, borderColor: "divider" }}>
                <Tabs value={route.section} variant="scrollable" scrollButtons="auto" aria-label={t("执行导航", "Execution navigation")}>
                  {sections.map(section => <Tab key={section} id={`execution-tab-${section}`}
                    aria-controls={`execution-panel-${section}`} value={section} label={nav[section]}
                    href={routeHref(section, "", project)} />)}
                </Tabs>
              </Box>
              <Box role="tabpanel" id={`execution-panel-${route.section}`} aria-labelledby={`execution-tab-${route.section}`}>
                <LoadFeedback loading={projects.loading} error={errorText(projects.error)} retry={projects.refresh} />
                {(unavailableScope || (embedded && visibleProjects?.length === 0)) && <LoadFeedback error={t("当前账号无法访问该项目。", "This project is no longer available to your account.")} />}
                {(visibleProjects && (!embedded || project)) && session.value && route.section === "projects" &&
                  <Projects id={embedded ? project : route.id} session={session.value} projects={visibleProjects} refresh={projects.refresh} />}
                {!unavailableScope && visibleProjects && (!embedded || project) && session.value && route.section === "admin" &&
                  <Suspense fallback={<LoadFeedback loading />}><Administration id={route.id} scope={{ project, projects: visibleProjects, session: session.value }} /></Suspense>}
                {!unavailableScope && visibleProjects && (!embedded || project) && session.value && route.section === "workflows" &&
                  <Workflows key={sessionKey} id={route.id} project={project} projects={visibleProjects} session={session.value} />}
                {!unavailableScope && visibleProjects && (!embedded || project) && route.section === "chat" &&
                  <ChatWorkspace key={`${sessionKey}:${project}`} project={project} session={route.id} />}
                {!unavailableScope && visibleProjects && (!embedded || project) && session.value && route.section === "issues" &&
                  <Issues id={route.id} session={session.value} project={project} projects={visibleProjects} />}
                {!unavailableScope && visibleProjects && (!embedded || project) && session.value && (route.section === "runs" || route.section === "approvals") &&
                  <Runs key={route.section} approvals={route.section === "approvals"} id={route.id}
                    session={session.value} project={project} projects={visibleProjects}
                    expectedProject={embeddedProject} node={route.node} runHref={runHref} inboxFocus={inboxFocus} />}
              </Box>
            </>
          )}
        </Stack>
      </Container>
    </>
  );
}
