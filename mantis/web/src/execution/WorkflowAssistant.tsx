// SPDX-License-Identifier: GPL-3.0-only
import { useEffect, useId, useState } from "react";
import { Alert, Box, Button, Dialog, DialogActions, DialogContent, DialogTitle, Stack } from "@mui/material";
import { useShell } from "../Shell";
import { chatWorkspaceURL, useChatFrame } from "./ChatWorkspace";
import { applyWorkflowOutline, workflowOutline } from "./workflow-api";
import { routeHref } from "./navigation";
import type { Workflow } from "./workflow-api";

const protocol = "agentflow-sop-designer-";

export function WorkflowAssistant({ flow, projectId, editable, close, apply }: {
  flow: Workflow; projectId: string; editable: boolean; close(): void; apply(next: Workflow): void;
}) {
  const { t } = useShell();
  const title = useId();
  const { frame, attach } = useChatFrame();
  const [proposal, setProposal] = useState<Workflow>();
  const [roleNotice, setRoleNotice] = useState(false);
  useEffect(() => {
    const receive = (event: MessageEvent) => {
      const target = frame.current?.contentWindow;
      if (!target || event.source !== target || event.origin !== location.origin || !event.data) return;
      const data = event.data as { type?: string; requestId?: string; draft?: unknown; projectId?: string; workflowId?: string };
      if (data.type === protocol + "begin" && typeof data.requestId === "string") {
        setProposal(undefined);
        setRoleNotice(false);
        target.postMessage({ type: protocol + "begun", requestId: data.requestId, ok: editable,
          error: editable ? undefined : t("请先加载最新画布。", "Load the current canvas first."),
          projectId, workflowId: flow.id, canvas: editable ? flow : undefined }, location.origin);
      }
      const reply = data.type === protocol + "reply" && data.draft && typeof data.draft === "object"
        ? data.draft as { tool?: string; body?: unknown } : undefined;
      const outline = reply?.tool === "workflows_save" ? reply.body
        : data.type === protocol + "place" ? data.draft : undefined;
      if (editable && workflowOutline(outline)) {
        const existing = new Map(flow.nodes.map(node => [node.id, node]));
        setProposal(applyWorkflowOutline(flow, { ...outline,
          nodes: outline.nodes.map(node => ({ ...existing.get(node.id), ...node })),
        }));
      }
      if (data.type === protocol + "role" && data.projectId === projectId && data.workflowId === flow.id) setRoleNotice(true);
      if (data.type === protocol + "reset") {
        setProposal(undefined);
        setRoleNotice(false);
      }
    };
    window.addEventListener("message", receive);
    return () => window.removeEventListener("message", receive);
  }, [editable, flow, frame, projectId, t]);
  const src = chatWorkspaceURL(new URLSearchParams({ surface: "sop-designer", projectId, workflowId: flow.id }));
  return <Dialog open fullWidth maxWidth="md" onClose={close} aria-labelledby={title}>
    <DialogTitle id={title}>{t("AI 编排助手", "AI workflow assistant")}</DialogTitle>
    <DialogContent>
      <Stack spacing={1}>
        {proposal && <Alert severity="warning" action={<Button color="inherit" disabled={!editable} onClick={() => apply(proposal)}>
          {t("替换画布草稿", "Replace canvas draft")}
        </Button>}>{t("确认将建议应用到当前画布草稿。", "Confirm applying the proposed changes to this canvas draft.")}</Alert>}
        {roleNotice && <Alert severity="info" action={<Button color="inherit" onClick={() => {
          close();
          location.hash = routeHref("admin", "agents", projectId);
        }}>
          {t("打开角色管理", "Open role management")}
        </Button>}>{t("角色配置可在角色管理中复核。", "Review role configuration in role management.")}</Alert>}
        <Box component="iframe" ref={attach} title={t("AI 编排对话", "AI workflow conversation")} src={src}
          sx={{ width: "100%", height: "min(58vh, 540px)", border: 1, borderColor: "divider", borderRadius: 1 }} />
      </Stack>
    </DialogContent>
    <DialogActions><Button onClick={close}>{t("关闭", "Close")}</Button></DialogActions>
  </Dialog>;
}
