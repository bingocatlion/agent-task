// SPDX-License-Identifier: GPL-3.0-only
import { useCallback, useEffect, useState } from "react";
import { Alert, Button, Container, Stack } from "@mui/material";
import type { HubProject } from "@mantis/sdk";
import { MantisHeader, LoadFeedback, useShell } from "./Shell";
import { executionApi } from "./execution/api";
import { PortalSignIn } from "./execution/PortalSignIn";
import { parseRoute } from "./execution/routes";
import { errorText, useQuery } from "./execution/query";
import { portalSignInHref, readPortalConfig, readPortalSession, teamPortalProtocol } from "./portal";

export type TeamWorkspaceContext = {
  project: string;
  projects: HubProject[];
  login: string;
  consoleSessions: boolean;
  logout(): Promise<void>;
};

export function PortalSession({ render }: { render(team?: TeamWorkspaceContext): React.ReactNode }) {
  const { t } = useShell();
  const setup = useQuery(readPortalConfig);
  if (!setup.value) return <LoadFeedback loading={setup.loading} error={errorText(setup.error)} retry={setup.refresh} />;
  if (setup.value.protocol_version !== teamPortalProtocol) {
    return <LoadFeedback error={t(
      "团队工作台协议版本不兼容，请核对网页与服务端版本。",
      "This team workbench uses an incompatible protocol. Check the web and server versions.",
    )} retry={setup.refresh} />;
  }
  return setup.value.team_session ? <SignedPortal render={render} consoleSessions={setup.value.console_sessions === true} /> : render();
}

function SignedPortal({ render, consoleSessions }: {
  render(team: TeamWorkspaceContext): React.ReactNode;
  consoleSessions: boolean;
}) {
  const { t } = useShell();
  const session = useQuery(readPortalSession, 5000);
  const [hash, setHash] = useState(location.hash);
  const enterpriseEnabled = session.value?.enterprise_login === true && !session.value.authenticated;
  const enterprise = useQuery(useCallback(async () => {
    if (enterpriseEnabled) return portalSignInHref(hash);
  }, [enterpriseEnabled, hash]));
  const enterpriseError = errorText(enterprise.error);
  const [signingOut, setSigningOut] = useState(false);
  const [error, setError] = useState("");
  useEffect(() => {
    const update = () => setHash(location.hash);
    window.addEventListener("hashchange", update);
    return () => window.removeEventListener("hashchange", update);
  }, []);

  async function logout() {
    setSigningOut(true);
    setError("");
    try {
      await executionApi.logout();
      session.refresh();
    } catch (failure) {
      setError(errorText(failure) ?? t("退出登录失败。", "Sign-out failed."));
      throw failure;
    } finally {
      setSigningOut(false);
    }
  }

  const requested = parseRoute(hash).hubProject;
  const projects = session.value?.projects ?? [];
  const project = requested ? projects.find(item => item.id === requested)?.id : projects[0]?.id;
  if (session.value?.authenticated && project && !signingOut && !error) {
    return render({ project, projects, login: session.value.login ?? "", consoleSessions, logout });
  }

  return <>
    <MantisHeader active="hub">
      {session.value?.authenticated && <Button disabled={signingOut} onClick={() => void logout().catch(() => undefined)}>
        {t("退出", "Sign out")}
      </Button>}
    </MantisHeader>
    <Container component="main" maxWidth="sm" sx={{ py: 6 }}>
      <Stack spacing={2}>
        {error && <Alert severity="error" action={<Button color="inherit" onClick={() => setError("")}>
          {t("继续", "Continue")}
        </Button>}>{error}</Alert>}
        <LoadFeedback loading={session.loading || signingOut} error={errorText(session.error)} retry={session.refresh} />
        {session.value && !session.value.authenticated && <PortalSignIn refresh={session.refresh}
          enterpriseHref={enterprise.value} />}
        {enterpriseError && <LoadFeedback error={enterpriseError} retry={enterprise.refresh} />}
        {session.value?.authenticated && !project && <Alert severity="info" action={requested && projects.length > 0 &&
          <Button color="inherit" onClick={() => { location.hash = "#/hub/tasks"; }}>
            {t("打开任务看板", "Open task board")}
          </Button>}>
          {requested ? t("当前账号没有该项目的访问权限。", "Your account cannot access this project.") :
            t("当前账号暂无可访问的团队项目。", "Your account has no accessible team projects.")}
        </Alert>}
      </Stack>
    </Container>
  </>;
}
