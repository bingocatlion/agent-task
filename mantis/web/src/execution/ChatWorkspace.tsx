// SPDX-License-Identifier: GPL-3.0-only
import { useCallback, useEffect, useRef } from "react";
import { Box } from "@mui/material";
import { publicPath, teamPortal } from "../portal";
import { useShell } from "../Shell";
import { routeHref } from "./navigation";
import { embeddedExecution } from "./desktop";
import { registerDesktopChat } from "./desktop-chat";

export function chatWorkspaceURL(params: URLSearchParams) {
  if (embeddedExecution) {
    params.set("platform", "desktop");
    return "/chatbot/index.html?" + params;
  }
  if (teamPortal) params.set("platform", "team");
  return publicPath("/chatbot/?" + params);
}

export function useChatFrame() {
  const frame = useRef<HTMLIFrameElement>(null);
  const unregister = useRef<() => void>(undefined);
  const attach = useCallback((element: HTMLIFrameElement | null) => {
    unregister.current?.();
    frame.current = element;
    unregister.current = element && embeddedExecution ? registerDesktopChat(element) : undefined;
  }, []);
  return { frame, attach };
}

const adminRoutes = new Set(["runners", "sandboxes", "agents", "settings", "skills", "mcp", "knowledge"]);

export function ChatWorkspace({ project, session }: { project: string; session: string }) {
  const { t } = useShell();
  const { frame, attach } = useChatFrame();
  const params = new URLSearchParams();
  if (project) {
    params.set("embedded", "1");
    params.set("projectId", project);
  }
  if (session) params.set("session", session);
  const source = chatWorkspaceURL(params);

  useEffect(() => {
    const receive = (event: MessageEvent) => {
      if (event.origin !== location.origin || !frame.current || event.source !== frame.current.contentWindow) return;
      const data = event.data;
      if (data?.type === "agentflow-chat-session" && typeof data.sessionId === "string" &&
          (!data.sessionId || /^[A-Za-z0-9_-]{1,64}$/.test(data.sessionId))) {
        history.replaceState(history.state, "", routeHref("chat", data.sessionId, project));
      }
      if (data?.type === "agentflow-chat-open-view") {
        if (adminRoutes.has(data.view)) location.hash = routeHref("admin", data.view, project);
        if (data.view === "runs" || data.view === "issues" || data.view === "projects") {
          location.hash = routeHref(data.view, "", project);
        }
      }
    };
    window.addEventListener("message", receive);
    return () => window.removeEventListener("message", receive);
  }, [project]);

  return <Box component="iframe" ref={attach} src={source} title={t("聊天工作台", "Chat workbench")}
    sx={{ display: "block", width: "100%", height: "max(520px, calc(100dvh - 240px))", border: 0, borderRadius: 1 }} />;
}
